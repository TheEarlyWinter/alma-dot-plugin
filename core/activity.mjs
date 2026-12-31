// Real-time activity tracker for AlmaDot:
// - Translates local MCP tool calls into human-readable Chinese status lines with zero extra cloud RTT.
// - Surfaces live status via three channels simultaneously so Alma's autoCollapseReasoning never hides it:
//   1. Native desktop loading toast (`context.ui.withProgress`, cancellable)
//   2. Per-thread dynamic StatusBarItem (`啥子龙 · 正在看你发来的图片… (7s)`)
//   3. SSE `reasoning_content` timeline (only before body streaming starts, so text parts never fragment)

const TOOL_LABELS = {
  dot_read_inbox: '正在翻看完整上下文…',
  dot_read_attachment: '正在看你发来的图片/文件…',
  alma_list_threads: '正在翻看本地对话列表…',
  alma_thread_read: '正在翻看本地对话记录…',
  alma_thread_search: '正在搜索本地对话记录…',
  alma_read_message: '正在回读历史消息原文…',
  alma_list_workspaces: '正在查看本机工作区…',
  alma_list_models: '正在查看本机可用模型…',
  alma_usage_summary: '正在查看本机用量统计…',
  alma_herdr_dispatch: '正在安排本机编码 Agent 干活…',
  alma_herdr_send: '正在给本机编码 Agent 发后续指令…',
  alma_herdr_read: '正在查看本机终端输出…',
  alma_thread_dispatch: '正在向本地会话派发任务…',
  alma_send_file: '正在把文件发到聊天里…',
  alma_task_status: '正在核对后台任务状态…',
  alma_cancel_watch: '正在调整后台任务监听…',
  alma_thread_notify: '正在推送消息通知…',
  dot_message_user: '正在给你发消息…',
  dot_delivery_status: '正在检查消息投递状态…',
  dot_retry_reply: '正在重试补发消息…',
}

export function describeToolActivity(toolName) {
  return TOOL_LABELS[toolName] || null
}

function fmtElapsedSec(ms) {
  const sec = Math.max(1, Math.floor(ms / 1000))
  if (sec < 60) return `${sec}s`
  const m = Math.floor(sec / 60)
  const s = sec % 60
  return s ? `${m}m${s}s` : `${m}m`
}

export class ActivityTracker {
  #active = new Map() // requestId -> state
  #ui
  #getName
  #onCancel
  #onStatusChange
  #onLabelChange
  #delayMs
  #heartbeatMs
  #disposed = false

  constructor({
    ui = null,
    getDisplayName = () => 'ChatGPT Dot',
    onCancel = null,
    onStatusChange = null,
    onLabelChange = null,
    progressToastDelayMs = 1200,
    heartbeatMs = 3000,
  } = {}) {
    this.#ui = ui
    this.#getName = typeof getDisplayName === 'function' ? getDisplayName : () => 'ChatGPT Dot'
    this.#onCancel = typeof onCancel === 'function' ? onCancel : null
    this.#onStatusChange = typeof onStatusChange === 'function' ? onStatusChange : null
    this.#onLabelChange = typeof onLabelChange === 'function' ? onLabelChange : null
    this.#delayMs = Number.isFinite(Number(progressToastDelayMs)) && Number(progressToastDelayMs) >= 0
      ? Number(progressToastDelayMs) : 1200
    this.#heartbeatMs = Number.isFinite(Number(heartbeatMs)) && Number(heartbeatMs) >= 500
      ? Number(heartbeatMs) : 3000
  }

  #displayName() {
    try { return String(this.#getName() || 'ChatGPT Dot').trim() || 'ChatGPT Dot' } catch { return 'ChatGPT Dot' }
  }

  #emitStatus() {
    if (this.#disposed || !this.#onStatusChange) return
    try { this.#onStatusChange(this.currentSummary()) } catch {}
  }

  #ensureToast(state) {
    if (this.#disposed || state.closed || state.toastStarted || typeof this.#ui?.withProgress !== 'function') return
    state.toastStarted = true
    const title = this.#displayName()
    let finishToast
    const donePromise = new Promise((resolve) => { finishToast = resolve })
    state.finishToast = finishToast
    void Promise.resolve().then(() => this.#ui.withProgress(
      { title, cancellable: Boolean(this.#onCancel) },
      async (progress, token) => {
        state.progressReporter = progress
        this.#reportToast(state)
        // Poll cancellation token cheaply while active so Cancel button works promptly.
        const check = setInterval(() => {
          if (state.closed) { clearInterval(check); return }
          if (token?.isCancellationRequested) {
            clearInterval(check)
            state.cancelledByUser = true
            this.#onCancel?.(state.requestId)
            finishToast()
          }
        }, 150)
        check.unref?.()
        try {
          await donePromise
        } finally {
          clearInterval(check)
          state.progressReporter = null
        }
      },
    )).catch(() => {})
  }

  #reportToast(state) {
    if (!state.progressReporter || state.closed) return
    const elapsed = Date.now() - state.startedAt
    const suffix = elapsed >= 3000 ? ` (${fmtElapsedSec(elapsed)})` : ''
    try {
      state.progressReporter.report({ message: `${state.label}${suffix}` })
    } catch {}
  }

  start(requestId, { threadId } = {}) {
    if (this.#disposed || !requestId) return
    this.finish(requestId)
    const state = {
      requestId,
      threadId: threadId || null,
      startedAt: Date.now(),
      label: '正在发给云端…',
      explicit: false,
      firstBody: false,
      closed: false,
      toastStarted: false,
      progressReporter: null,
      finishToast: null,
      delayTimer: null,
      heartbeatTimer: null,
    }
    this.#active.set(requestId, state)
    if (this.#delayMs === 0) {
      this.#ensureToast(state)
    } else {
      state.delayTimer = setTimeout(() => {
        state.delayTimer = null
        if (!state.closed && !state.firstBody) this.#ensureToast(state)
      }, this.#delayMs)
      state.delayTimer.unref?.()
    }
    state.heartbeatTimer = setInterval(() => {
      if (state.closed || state.firstBody) return
      const elapsed = Date.now() - state.startedAt
      const prevLabel = state.label
      if (!state.explicit) {
        if (elapsed >= 18_000) state.label = '正在云端查资料或深度处理…'
        else if (elapsed >= 6_000) state.label = '正在思考…'
      }
      if (state.label !== prevLabel && this.#onLabelChange) {
        try { this.#onLabelChange(state.requestId, state.label) } catch {}
      }
      this.#reportToast(state)
      this.#emitStatus()
    }, this.#heartbeatMs)
    state.heartbeatTimer.unref?.()
    this.#emitStatus()
  }

  update(requestId, label, { explicit = true, showToastNow = false } = {}) {
    const state = this.#active.get(requestId)
    if (!state || state.closed) return
    const clean = String(label || '').trim().slice(0, 120)
    if (!clean) return
    state.label = clean
    if (explicit) state.explicit = true
    if (showToastNow && !state.firstBody) this.#ensureToast(state)
    this.#reportToast(state)
    this.#emitStatus()
  }

  markAccepted(requestId) {
    this.update(requestId, '已收到，正在看消息…', { explicit: false })
  }

  markToolCall({ toolName, requestId } = {}) {
    const label = describeToolActivity(toolName)
    if (!label) return null
    let targetId = requestId && this.#active.has(requestId) ? requestId : null
    // When an unattributed helper tool (e.g. alma_thread_read) runs while exactly one
    // chat request is waiting for its reply, safely attribute the visual label only.
    if (!targetId && this.#active.size === 1) {
      targetId = this.#active.keys().next().value
    }
    if (!targetId) return null
    this.update(targetId, label, { explicit: true, showToastNow: true })
    return { requestId: targetId, label }
  }

  markFirstBody(requestId) {
    const state = this.#active.get(requestId)
    if (!state || state.closed) return
    state.firstBody = true
    state.label = '正在回复中…'
    if (state.delayTimer) { clearTimeout(state.delayTimer); state.delayTimer = null }
    if (state.finishToast) { state.finishToast(); state.finishToast = null }
    this.#emitStatus()
  }

  finish(requestId) {
    const state = this.#active.get(requestId)
    if (!state) return
    state.closed = true
    if (state.delayTimer) { clearTimeout(state.delayTimer); state.delayTimer = null }
    if (state.heartbeatTimer) { clearInterval(state.heartbeatTimer); state.heartbeatTimer = null }
    if (state.finishToast) { state.finishToast(); state.finishToast = null }
    this.#active.delete(requestId)
    this.#emitStatus()
  }

  currentSummary() {
    if (this.#active.size === 0) return null
    const latest = [...this.#active.values()].at(-1)
    const elapsed = Date.now() - latest.startedAt
    const suffix = elapsed >= 3000 ? ` (${fmtElapsedSec(elapsed)})` : ''
    return {
      count: this.#active.size,
      requestId: latest.requestId,
      threadId: latest.threadId,
      label: latest.label,
      text: `${this.#displayName()} · ${latest.label}${suffix}`,
    }
  }

  dispose() {
    this.#disposed = true
    for (const id of [...this.#active.keys()]) this.finish(id)
  }
}
