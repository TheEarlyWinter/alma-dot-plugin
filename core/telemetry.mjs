import fs from 'node:fs/promises'
import path from 'node:path'
import { performance } from 'node:perf_hooks'

const MAX_RECENT = 50
const ALLOWED_KEYS = [
  'ts', 'stage', 'kind', 'request_id', 'task_id', 'event_id',
  'stream', 'elapsed_ms', 'webhook_rtt_ms', 'elapsed_since_event_ms',
  'elapsed_since_webhook_done_ms', 'first_mcp_ms', 'total_ms',
  'http_status', 'delivered_count', 'rpc_method', 'tool_name',
  'sequence', 'progress_count', 'first_body_ms', 'context_removed', 'text_length', 'status', 'ok', 'error',
  'hold_ms', 'hold_outcome', 'relay_outcome', 'chain_depth', 'payload_bytes',
]

function roundMs(value) {
  return typeof value === 'number' && Number.isFinite(value) ? Math.max(0, Math.round(value)) : undefined
}

function sanitizeRecord(raw) {
  const clean = { ts: new Date().toISOString() }
  for (const key of ALLOWED_KEYS) {
    if (key === 'ts') continue
    const val = raw[key]
    if (val === undefined || val === null) continue
    if (typeof val === 'string') clean[key] = val.slice(0, 120)
    else if (typeof val === 'number' && Number.isFinite(val)) clean[key] = Math.round(val)
    else if (typeof val === 'boolean') clean[key] = val
  }
  return clean
}

export class LatencyLogger {
  #queue = Promise.resolve()
  #recent = []
  #tracked = new Map()
  #latestEvent = null

  constructor({ filePath, maxBytes = 2 * 1024 * 1024, enabled = true } = {}) {
    this.filePath = filePath ? path.resolve(filePath) : null
    this.maxBytes = maxBytes
    this.enabled = Boolean(enabled)
  }

  nowMono() { return performance.now() }

  record(raw) {
    if (!this.enabled) return null
    const entry = sanitizeRecord(raw)
    this.#recent.push(entry)
    if (this.#recent.length > MAX_RECENT) this.#recent.shift()
    if (this.filePath) {
      const line = `${JSON.stringify(entry)}\n`
      this.#queue = this.#queue.then(() => this.#append(line)).catch(() => {})
    }
    return entry
  }

  async #append(line) {
    await fs.mkdir(path.dirname(this.filePath), { recursive: true, mode: 0o700 })
    try {
      const stat = await fs.stat(this.filePath)
      if (stat.size >= this.maxBytes) {
        await fs.rename(this.filePath, `${this.filePath}.1`).catch(() => fs.truncate(this.filePath, 0).catch(() => {}))
      }
    } catch {}
    await fs.appendFile(this.filePath, line, { encoding: 'utf8', mode: 0o600 })
  }

  markChatRequestIn({ requestId, stream, contextRemoved, textLength, t0Mono = this.nowMono() }) {
    this.#tracked.set(requestId, { t0Mono, requestId, webhookRttMs: undefined, firstMcpMs: undefined })
    this.#pruneTracked()
    return this.record({ stage: 'chat_request_in', kind: 'chat', request_id: requestId, stream: Boolean(stream),
      context_removed: contextRemoved, text_length: textLength })
  }

  markWebhookStart({ eventId, kind, requestId, taskId, t0Mono, payload_bytes, postStartMono = this.nowMono() }) {
    const state = requestId ? (this.#tracked.get(requestId) || { t0Mono: t0Mono ?? postStartMono, requestId }) : { t0Mono: t0Mono ?? postStartMono, taskId }
    state.eventId = eventId
    state.kind = kind
    state.postStartMono = postStartMono
    state.webhookDoneMono = undefined
    state.firstMcpRecorded = false
    if (requestId) this.#tracked.set(requestId, state)
    this.#latestEvent = state
    this.#pruneTracked()
    return this.record({
      stage: 'webhook_post_start',
      kind,
      request_id: requestId,
      task_id: taskId,
      event_id: eventId,
      payload_bytes,
      elapsed_ms: t0Mono != null ? roundMs(postStartMono - t0Mono) : undefined,
    })
  }

  markWebhookDone({ eventId, kind, requestId, taskId, postStartMono, results }) {
    const now = this.nowMono()
    const rttMs = postStartMono != null ? roundMs(now - postStartMono) : undefined
    const list = Array.isArray(results) ? results : []
    const ok = list.some((r) => Boolean(r?.ok))
    const first = list.find((r) => r?.ok) || list[0]
    const state = (requestId && this.#tracked.get(requestId)) || (this.#latestEvent?.eventId === eventId ? this.#latestEvent : null)
    if (state) {
      state.webhookRttMs = rttMs
      state.webhookDoneMono = now
    }
    return this.record({
      stage: 'webhook_post_done',
      kind,
      request_id: requestId,
      task_id: taskId,
      event_id: eventId,
      webhook_rtt_ms: rttMs,
      http_status: typeof first?.status === 'number' ? first.status : undefined,
      delivered_count: list.filter((r) => r?.ok).length,
      ok,
    })
  }

  markMcpCall({ method, toolName, requestId }) {
    const now = this.nowMono()
    const state = requestId && this.#tracked.get(requestId)
    // A tool invocation without an explicit request id may belong to a different chat.
    if (!state) return this.record({ stage: 'mcp_unattributed', rpc_method: method, tool_name: toolName })
    const sinceEvent = state.postStartMono != null ? roundMs(now - state.postStartMono) : undefined
    const sinceWebhookDone = state.webhookDoneMono != null ? roundMs(now - state.webhookDoneMono) : undefined
    if (!state.firstMcpRecorded) {
      state.firstMcpRecorded = true
      state.firstMcpMs = sinceEvent
    }
    return this.record({
      stage: 'mcp_call_after_event',
      kind: state.kind,
      request_id: state.requestId,
      task_id: state.taskId,
      event_id: state.eventId,
      rpc_method: method,
      tool_name: toolName,
      elapsed_since_event_ms: sinceEvent,
      elapsed_since_webhook_done_ms: sinceWebhookDone,
    })
  }

  markProgress({ requestId, sequence }) {
    const now = this.nowMono()
    const state = this.#tracked.get(requestId)
    return this.record({
      stage: 'dot_progress',
      kind: 'chat',
      request_id: requestId,
      sequence,
      elapsed_ms: state?.t0Mono != null ? roundMs(now - state.t0Mono) : undefined,
    })
  }

  markFirstBody(requestId) {
    const state = this.#tracked.get(requestId)
    if (!state || state.firstBodyMs != null) return
    state.firstBodyMs = roundMs(this.nowMono() - state.t0Mono)
    this.record({ stage: 'first_body', kind: 'chat', request_id: requestId, first_body_ms: state.firstBodyMs })
  }

  markFinished({ requestId, status, error, progressCount }) {
    const now = this.nowMono()
    const state = this.#tracked.get(requestId)
    this.#tracked.delete(requestId)
    return this.record({
      stage: 'chat_finished',
      kind: 'chat',
      request_id: requestId,
      event_id: state?.eventId,
      status,
      error,
      progress_count: progressCount,
      first_body_ms: state?.firstBodyMs,
      webhook_rtt_ms: state?.webhookRttMs,
      first_mcp_ms: state?.firstMcpMs,
      total_ms: state?.t0Mono != null ? roundMs(now - state.t0Mono) : undefined,
    })
  }

  recent(limit = 20) { return this.#recent.slice(-limit) }

  lastSummary() {
    const last = [...this.#recent].reverse().find((r) => r.stage === 'chat_finished')
    if (!last) return null
    return {
      request_id: last.request_id,
      status: last.status,
      webhook_rtt_ms: last.webhook_rtt_ms,
      first_mcp_ms: last.first_mcp_ms,
      total_ms: last.total_ms,
      first_body_ms: last.first_body_ms,
    }
  }

  #pruneTracked() {
    if (this.#tracked.size <= 64) return
    const oldest = [...this.#tracked.keys()].slice(0, this.#tracked.size - 64)
    for (const key of oldest) this.#tracked.delete(key)
  }

  async flush() { await this.#queue }
}
