// Real-time activity tracker for AlmaDot:
// - Translates local MCP tool calls into human-readable Chinese status lines with zero extra cloud RTT.
// - Surfaces live status via non-intrusive channels (zero floating progress popups):
//   Dynamic StatusBarItem text/tooltip (shown only in Dot chat threads)
//   Dot's own progress messages are separate, user-facing reply paragraphs.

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
  #getName
  #onStatusChange
  #heartbeatMs
  #disposed = false

  constructor({
    getDisplayName = () => 'ChatGPT Dot',
    onStatusChange = null,
    heartbeatMs = 3000,
  } = {}) {
    this.#getName = typeof getDisplayName === 'function' ? getDisplayName : () => 'ChatGPT Dot'
    this.#onStatusChange = typeof onStatusChange === 'function' ? onStatusChange : null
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
      heartbeatTimer: null,
    }
    this.#active.set(requestId, state)
    state.heartbeatTimer = setInterval(() => {
      if (state.closed || state.firstBody) return
      // Elapsed time alone tells us nothing about what the cloud is doing.
      this.#emitStatus()
    }, this.#heartbeatMs)
    state.heartbeatTimer.unref?.()
    this.#emitStatus()
  }

  update(requestId, label, { explicit = true } = {}) {
    const state = this.#active.get(requestId)
    if (!state || state.closed) return
    const clean = String(label || '').trim().slice(0, 120)
    if (!clean) return
    state.label = clean
    if (explicit) state.explicit = true
    this.#emitStatus()
  }

  markAccepted(requestId, instantAck = true) {
    const state = this.#active.get(requestId)
    if (state && !state.explicit && !state.firstBody) {
      this.update(requestId, instantAck ? '等待云端回复…' : '正在处理…', { explicit: false })
    }
  }

  markToolCall({ toolName, requestId } = {}) {
    const label = describeToolActivity(toolName)
    if (!label) return null
    let targetId = requestId && this.#active.has(requestId) ? requestId : null
    // When an unattributed helper tool (e.g. alma_thread_read) runs while exactly one
    // chat request is waiting for its reply, safely attribute the visual label only.
    if (requestId == null && this.#active.size === 1) {
      targetId = this.#active.keys().next().value
    }
    if (!targetId) return null
    this.update(targetId, label, { explicit: true })
    return { requestId: targetId, label }
  }

  markFirstBody(requestId) {
    const state = this.#active.get(requestId)
    if (!state || state.closed) return
    state.firstBody = true
    state.label = '正在回复中…'
    this.#emitStatus()
  }

  finish(requestId) {
    const state = this.#active.get(requestId)
    if (!state) return
    state.closed = true
    if (state.heartbeatTimer) { clearInterval(state.heartbeatTimer); state.heartbeatTimer = null }
    this.#active.delete(requestId)
    this.#emitStatus()
  }

  currentSummary(threadId) {
    if (this.#active.size === 0) return null
    // No argument is the server-wide diagnostic view. An unknown UI thread
    // must never fall back to a different conversation or an unbound request.
    const entries = [...this.#active.values()]
    const matches = threadId === undefined ? entries : entries.filter(s => threadId && s.threadId === threadId)
    const latest = matches.at(-1)
    if (!latest) return null
    const elapsed = Date.now() - latest.startedAt
    const suffix = elapsed >= 3000 ? ` (${fmtElapsedSec(elapsed)})` : ''
    return {
      count: matches.length,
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
