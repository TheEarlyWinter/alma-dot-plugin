// Proactive user messaging (P1) & local high-risk action approval gate (P2).
// - Proactive messaging routes naturally to Dot's dedicated DM, queues automatically on 409 busy,
//   and puts replies in context by default so the user can follow up seamlessly (zero automatic popups).
// - Approval gate wraps local write/dispatch MCP tools with Alma's native showConfirmDialog
//   when enabled (`approvalMode: 'dispatch' | 'all_write'`), keeping default `'off'` frictionless.

import { isNotifyThreadId } from './state.mjs'

const MAX_BUSY_QUEUE = 32
const BUSY_RETRY_INTERVAL_MS = 2000
const BUSY_MAX_ATTEMPTS = 15
// Same validator as `alma_thread_notify` in alma-cli.mjs: a malformed
// idempotency key must fail with TypeError before any HTTP/CLI traffic.
const IDEMPOTENCY_KEY_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/
const DIRECT_HTTP_MAX_TEXT = 8000

const DISPATCH_TOOLS = new Set([
  'alma_herdr_dispatch',
  'alma_herdr_send',
  'alma_thread_dispatch',
  'alma_send_file',
])

const ALL_WRITE_TOOLS = new Set([
  ...DISPATCH_TOOLS,
  'alma_cancel_watch',
])

function compactPreview(text, max = 90) {
  const clean = String(text || '').replace(/\s+/g, ' ').trim()
  return clean.length <= max ? clean : `${clean.slice(0, max - 1)}…`
}

function summarizeToolAction(toolName, args = {}) {
  switch (toolName) {
    case 'alma_herdr_dispatch':
      return `在工作区 ${args.workspace || args.cwd || '(默认)'} 拉起 ${args.agent || 'Agent'} 执行：\n${compactPreview(args.task, 220)}`
    case 'alma_herdr_send':
      return `向 Herdr 面板 ${args.pane || '?'} 发送指令：\n${compactPreview(args.task, 220)}`
    case 'alma_thread_dispatch':
      return `${args.thread_id ? `向会话 ${args.thread_id}` : `新建会话「${compactPreview(args.title || args.prompt, 40)}」`} 发送任务：\n${compactPreview(args.prompt, 220)}`
    case 'alma_send_file':
      return `向会话 ${args.thread_id || '?'} 发送文件 ${args.file?.file_name || args.file?.file_id || ''}。`
    case 'alma_cancel_watch':
      return `停止监听任务 ${args.task_id || '?'}。`
    default:
      return `执行本机工具 ${toolName}。`
  }
}

export class ApprovalGate {
  #mode
  #ui
  #getName
  #sessionApproved = new Set()

  constructor({ mode = 'off', ui = null, getDisplayName = () => '啥子龙' } = {}) {
    this.#mode = ['off', 'dispatch', 'all_write'].includes(mode) ? mode : 'off'
    this.#ui = ui
    this.#getName = typeof getDisplayName === 'function' ? getDisplayName : () => '啥子龙'
  }

  get mode() { return this.#mode }

  setMode(mode) {
    if (!['off', 'dispatch', 'all_write'].includes(mode)) return false
    this.#mode = mode
    if (mode === 'off') this.#sessionApproved.clear()
    return true
  }

  requiresApproval(toolName) {
    if (this.#mode === 'off') return false
    if (this.#sessionApproved.has(toolName)) return false
    if (this.#mode === 'dispatch') return DISPATCH_TOOLS.has(toolName)
    return ALL_WRITE_TOOLS.has(toolName)
  }

  async guard(toolName, args, execute) {
    if (!this.requiresApproval(toolName) || typeof this.#ui?.showConfirmDialog !== 'function') {
      return execute()
    }
    const name = String(this.#getName() || '啥子龙')
    const ok = await this.#ui.showConfirmDialog(
      `${name}请求执行本机操作：\n\n${summarizeToolAction(toolName, args)}`,
      {
        title: `${name} · 操作审批`,
        confirmLabel: '允许执行',
        cancelLabel: '拒绝',
        type: 'warning',
      },
    )
    if (!ok) {
      throw Object.assign(
        new Error(`User denied local action "${toolName}" in Alma approval dialog.`),
        { rpcCode: -32016, code: 'user_denied' },
      )
    }
    return execute()
  }
}

export class ProactiveMessenger {
  #almaNotify
  #resolveDefaultThread
  #continuity
  #ui
  #getName
  #almaApiBase
  #fetchImpl
  #store
  #inflight = new Map()
  #queue = []
  #timer = null
  #flushing = false
  #disposed = false

  constructor({
    almaNotify,
    resolveDefaultThread,
    continuity = null,
    ui = null,
    getDisplayName = () => '啥子龙',
    almaApiBase = process.env.ALMA_API_URL || 'http://127.0.0.1:23001',
    fetchImpl = globalThis.fetch,
    store = null,
  } = {}) {
    this.#almaNotify = almaNotify
    this.#resolveDefaultThread = resolveDefaultThread
    this.#continuity = continuity
    this.#ui = ui
    this.#getName = typeof getDisplayName === 'function' ? getDisplayName : () => '啥子龙'
    this.#almaApiBase = almaApiBase
    this.#fetchImpl = fetchImpl
    this.#store = store && typeof store.findNotifyIdempotency === 'function' && typeof store.recordNotifyIdempotency === 'function' ? store : null
  }

  #validateIdempotencyKey(key) {
    if (key !== undefined && (typeof key !== 'string' || !IDEMPOTENCY_KEY_PATTERN.test(key))) {
      throw new TypeError('Invalid idempotency_key: expected 1–128 letters, digits, dots, underscores, colons or hyphens.')
    }
  }

  async #findIdempotencyRecord(key, threadId) {
    if (!key || !this.#store) return undefined
    return this.#store.findNotifyIdempotency(key, threadId)
  }

  async #recordIdempotency(key, threadId, messageId) {
    if (!key || !this.#store) return
    await this.#store.recordNotifyIdempotency(key, threadId, messageId)
  }

  onThreadIdle(threadId) {
    if (this.#disposed || !threadId) return
    if (this.#queue.some((q) => q.threadId === threadId)) {
      setTimeout(() => { void this.flushQueue(threadId) }, 150).unref?.()
    }
  }

  // Automatic popup notifications are intentionally disabled so proactive messages
  // appear cleanly inside the thread without interrupting other chats.
  notifyToast() {}

  // Try direct loopback HTTP notify first; transparently falls back to
  // alma_thread_notify CLI on unmodified hosts or tests. Idempotency is owned
  // by the caller (`sendMessage`/`flushQueue`): the `notifyIdempotency` store
  // is checked/recorded there so a 409-queued retry records only after a
  // successful replay — this helper stays a pure HTTP attempt. The
  // `naturalAssistant` flag was removed: official 0.4.3244 silently ignores
  // unknown fields and returns 200. `alert` keeps forward-compatible mapping:
  // `'notify'` ⇒ `'notify'`, truthy ⇒ `'unread'`, falsy ⇒ omitted.
  async #tryDirectHttpNotify({ threadId, text, noContext, alert }) {
    if (!this.#fetchImpl || !this.#almaApiBase || text.length > DIRECT_HTTP_MAX_TEXT) return null
    try {
      const url = new URL(`/api/threads/${encodeURIComponent(threadId)}/notify`, this.#almaApiBase)
      if (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname)) return null
      const alertValue = alert === 'notify' ? 'notify' : (alert ? 'unread' : undefined)
      const res = await this.#fetchImpl(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          text,
          noContext,
          ...(alertValue ? { alert: alertValue } : {}),
        }),
        signal: AbortSignal.timeout(10_000),
        redirect: 'error',
      })
      if (res.status === 409) {
        const err = new Error('Alma thread is busy (409).')
        err.status = 409
        throw err
      }
      if (!res.ok) return null
      const body = await res.json().catch(() => null)
      if (!body?.ok) return null
      return {
        ok: true,
        thread_id: threadId,
        message_id: body.messageId ?? null,
        deduplicated: body.deduplicated === true,
        no_context: noContext,
        visible: true,
        delivery: 'alma_http_notify',
      }
    } catch (error) {
      if (error?.status === 409) throw error
      return null
    }
  }

  async sendMessage({ text, thread_id, in_context = true, alert = true, idempotency_key, timeout_ms, preferDirectHttp = false } = {}) {
    if (typeof text !== 'string' || !text.trim()) throw new TypeError('text must not be empty')
    this.#validateIdempotencyKey(idempotency_key)
    const cleanText = text.trim()
    const targetThread = thread_id !== undefined
      ? (isNotifyThreadId(thread_id) ? thread_id : (() => { throw new TypeError('Invalid thread_id') })())
      : await this.#resolveDefaultThread()
    const noContext = in_context === false
    // Concurrent same-key sends share one in-flight delivery (mirrors the CLI
    // path's `pendingNotices`): without this, two racing calls could both
    // pass the store check before either records, double-posting the notice.
    const inflightKey = idempotency_key ? `${targetThread}:${idempotency_key}` : null
    if (inflightKey) {
      const pending = this.#inflight.get(inflightKey)
      if (pending) {
        const shared = await pending
        if (shared && typeof shared === 'object' && !shared.queued) {
          return { ...shared, deduplicated: true }
        }
        return shared
      }
    }
    // Direct-HTTP eligibility: only when the caller opted in via
    // `preferDirectHttp`, an API base exists, and the body fits the direct
    // limit. An idempotency key no longer forces the CLI path (which blocks
    // for up to 120s on a busy thread with 409 retries): the shared
    // `notifyIdempotency` store owns dedupe here just like the CLI path.
    const directEligible = preferDirectHttp && Boolean(this.#almaApiBase) && cleanText.length <= DIRECT_HTTP_MAX_TEXT

    const deliverNow = async () => {
      // Dedupe before any HTTP: a recorded key short-circuits the post.
      if (idempotency_key) {
        const cached = await this.#findIdempotencyRecord(idempotency_key, targetThread)
        if (cached) {
          return {
            ok: true,
            thread_id: targetThread,
            message_id: cached.message_id ?? null,
            deduplicated: true,
            no_context: noContext,
            visible: true,
            delivery: 'alma_http_notify',
          }
        }
      }
      let result = null
      if (directEligible) {
        result = await this.#tryDirectHttpNotify({
          threadId: targetThread,
          text: cleanText,
          noContext,
          alert: alert === 'notify' ? 'notify' : (alert !== false),
        })
        if (result && idempotency_key) {
          await this.#recordIdempotency(idempotency_key, targetThread, result.message_id ?? null)
        }
      }
      if (!result) {
        result = await this.#almaNotify({
          thread_id: targetThread,
          text: cleanText,
          no_context: noContext,
          ...(idempotency_key ? { idempotency_key } : {}),
          ...(timeout_ms ? { timeout_ms } : {}),
        })
      }
      if (!noContext && this.#continuity) {
        await this.#continuity.recordExchange({
          threadId: targetThread,
          assistantText: cleanText,
          kind: 'proactive',
        })
      }
      if (alert !== false && !result.deduplicated) this.notifyToast(cleanText)
      return result
    }

    const operation = (async () => {
      try {
        return await deliverNow()
      } catch (error) {
      const busy = error?.status === 409 || /\b(?:409|busy)\b/i.test(String(error?.message || ''))
      if (!busy) throw error
      // Target thread is currently streaming: enqueue and deliver right after the turn settles.
      if (this.#queue.length >= MAX_BUSY_QUEUE) this.#queue.shift()
      this.#queue.push({
        threadId: targetThread,
        text: cleanText,
        noContext,
        alert: alert === 'notify' ? 'notify' : (alert !== false),
        idempotencyKey: idempotency_key,
        preferDirectHttp,
        attempts: 0,
        queuedAt: Date.now(),
      })
      this.#armTimer()
        return {
          ok: true,
          queued: true,
          thread_id: targetThread,
          no_context: noContext,
          reason: 'thread_busy_queued',
          note: 'Target thread is currently generating; message is queued and will be delivered automatically once the turn completes.',
        }
      }
    })()
    if (!inflightKey) return operation
    this.#inflight.set(inflightKey, operation)
    try {
      return await operation
    } finally {
      if (this.#inflight.get(inflightKey) === operation) this.#inflight.delete(inflightKey)
    }
  }

  #armTimer() {
    if (this.#disposed || this.#timer || this.#queue.length === 0) return
    this.#timer = setInterval(() => { void this.flushQueue() }, BUSY_RETRY_INTERVAL_MS)
    this.#timer.unref?.()
  }

  async flushQueue(onlyThreadId = null) {
    if (this.#disposed || this.#flushing || this.#queue.length === 0) return
    this.#flushing = true
    try {
      const remaining = []
      for (const item of this.#queue) {
        if (onlyThreadId && item.threadId !== onlyThreadId) {
          remaining.push(item)
          continue
        }
        item.attempts++
        try {
          // Queue replay re-checks dedupe first: a key recorded by a racing
          // successful send must not post twice. Recording happens only
          // after a successful delivery below.
          if (item.idempotencyKey) {
            const cached = await this.#findIdempotencyRecord(item.idempotencyKey, item.threadId)
            if (cached) continue
          }
          let result = null
          if (item.preferDirectHttp && this.#almaApiBase && item.text.length <= DIRECT_HTTP_MAX_TEXT) {
            result = await this.#tryDirectHttpNotify({
              threadId: item.threadId,
              text: item.text,
              noContext: item.noContext,
              alert: item.alert === 'notify' ? 'notify' : item.alert,
            })
            if (result && item.idempotencyKey) {
              await this.#recordIdempotency(item.idempotencyKey, item.threadId, result.message_id ?? null)
            }
          }
          if (!result) {
            result = await this.#almaNotify({
              thread_id: item.threadId,
              text: item.text,
              no_context: item.noContext,
              ...(item.idempotencyKey ? { idempotency_key: item.idempotencyKey } : {}),
            })
          }
          if (!item.noContext && this.#continuity) {
            await this.#continuity.recordExchange({
              threadId: item.threadId,
              assistantText: item.text,
              kind: 'proactive',
            })
          }
          if (item.alert && !result.deduplicated) this.notifyToast(item.text)
        } catch (error) {
          const busy = error?.status === 409 || /\b(?:409|busy)\b/i.test(String(error?.message || ''))
          if (busy && item.attempts < BUSY_MAX_ATTEMPTS) remaining.push(item)
        }
      }
      this.#queue = remaining
      if (this.#queue.length === 0 && this.#timer) {
        clearInterval(this.#timer)
        this.#timer = null
      }
    } finally {
      this.#flushing = false
    }
  }

  queuedCount() { return this.#queue.length }

  dispose() {
    this.#disposed = true
    if (this.#timer) { clearInterval(this.#timer); this.#timer = null }
    this.#queue = []
  }
}
