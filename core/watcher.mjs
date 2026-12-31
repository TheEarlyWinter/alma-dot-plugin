import { createHash, randomBytes } from 'node:crypto'

const ACTIVE_WATCH_STATUSES = new Set(['reserved', 'watching'])
const TERMINAL_TASK_STATUSES = new Set(['completed', 'failed', 'cancelled', 'awaiting_input'])
const NON_STALE_IMMEDIATE_STATUSES = new Set(['done', 'failed', 'cancelled', 'awaiting_input'])
const HERDR_WORKING_WORDS = new Set(['working', 'busy', 'running', 'executing', 'active', 'in progress', 'thinking', 'generating', 'streaming', 'queued', 'starting', 'initializing', 'pending'])
const HERDR_AWAITING_INPUT_WORDS = new Set([
  'awaiting input', 'waiting input', 'waiting for input', 'needs input', 'need input',
  'input needed', 'input required', 'awaiting approval', 'waiting approval',
  'waiting for approval', 'needs approval', 'approval required', 'awaiting confirmation',
  'awaiting permission', 'waiting for permission', 'needs permission', 'awaiting user',
  'waiting for user', 'waiting', 'paused', 'prompting', 'blocked', 'interactive',
  'idle awaiting input', 'asking', 'permission', 'approval', 'question', 'needs-input',
])
const HERDR_FAILED_WORDS = new Set([
  'failed', 'failure', 'error', 'errored', 'crashed', 'crash', 'fatal',
  'exception', 'timeout', 'timed out', 'dead', 'unhealthy', 'exit error',
])
const HERDR_CANCELLED_WORDS = new Set([
  'cancelled', 'canceled', 'cancel', 'aborted', 'abort', 'interrupted',
  'stopped', 'killed', 'terminated', 'dismissed',
])
const HERDR_DONE_WORDS = new Set(['done', 'finished', 'complete', 'completed', 'succeeded', 'success', 'ok'])
const HERDR_IDLE_WORDS = new Set(['idle', 'ready', 'inactive'])
const HEADER_PANE_NAMES = new Set(['pane', 'pane_id', 'pane id', 'id', 'chat', 'target'])
const HEADER_STATUS_NAMES = new Set(['status', 'state'])
const MAX_BUFFERED_EVENTS = 100
const MAX_CONSUMED_EVENTS = 500
const MAX_SETTLED_OUTBOX = 200
const MAX_BASELINE_PANES = 500
const CONSUMED_EVENT_TTL_MS = 24 * 60 * 60 * 1000
const SETTLED_OUTBOX_TTL_MS = 24 * 60 * 60 * 1000
const CLOCK_SKEW_MS = 1000

const ANSI_PATTERN = /\x1b\[[0-9;?]*[ -/]*[@-~]/g
const SEPARATOR_LINE_PATTERN = /^[\s|+\-─═┼┴┬┌┐└┘├┤:]+$/

function hasOwn(obj, key) {
  return obj != null && Object.prototype.hasOwnProperty.call(obj, key)
}
function taskKey(taskId, round) { return `${taskId}:${round}` }
function tokenId() { return `watch_${Date.now().toString(36)}_${randomBytes(5).toString('hex')}` }
function newEventId() { return `evt_${randomBytes(18).toString('base64url')}` }
function hashText(value) { return createHash('sha256').update(String(value ?? '')).digest('hex') }
function stripAnsi(value) { return String(value ?? '').replace(ANSI_PATTERN, '').replace(/\r/g, '') }
function cleanSummary(value, max = 2000) {
  return String(value || '')
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, '[redacted bearer]')
    .replace(/\b(?:xox[baprs]-)[A-Za-z0-9-]+/gi, '[redacted slack token]')
    .replace(/whsec_[A-Za-z0-9+/=]+/g, '[redacted webhook secret]')
    .replace(/(password|secret|api[_-]?key)\s*[:=]\s*\S+/gi, '$1=[redacted]')
    .slice(-max)
}
function parseTimestampMs(value) {
  if (typeof value === 'number' && Number.isFinite(value) && value > 0) {
    return value < 1e12 ? value * 1000 : value
  }
  if (typeof value === 'string' && value.trim()) {
    const num = Number(value)
    if (Number.isFinite(num) && num > 0) return num < 1e12 ? num * 1000 : num
    const parsed = Date.parse(value)
    return Number.isFinite(parsed) ? parsed : null
  }
  return null
}
function normalizeWord(raw) {
  return String(raw ?? '').trim().toLowerCase().replace(/[_-]+/g, ' ').replace(/\s+/g, ' ')
}
function normalizeHerdrStatus(raw) {
  const norm = normalizeWord(raw)
  if (!norm) return null
  if (HERDR_WORKING_WORDS.has(norm)) return 'working'
  if (HERDR_AWAITING_INPUT_WORDS.has(norm)) return 'awaiting_input'
  if (HERDR_FAILED_WORDS.has(norm)) return 'failed'
  if (HERDR_CANCELLED_WORDS.has(norm)) return 'cancelled'
  if (HERDR_DONE_WORDS.has(norm)) return 'done'
  if (HERDR_IDLE_WORDS.has(norm)) return 'idle'
  const exited = /^(?:exited|exit)(?:\s*\(\s*(\d+)\s*\)|\s+(\d+))$/.exec(norm)
  if (exited) {
    const code = Number(exited[1] ?? exited[2])
    return code === 0 ? 'done' : 'failed'
  }
  const failedCode = /^(?:failed|error)(?:\s*\(\s*\d+\s*\)|\s+\d+)$/.exec(norm)
  if (failedCode) return 'failed'
  return null
}
function normalizeCompletionStatus(raw) {
  if (raw == null || raw === '') return 'completed'
  const norm = normalizeWord(raw)
  if (norm === 'done' || norm === 'completed' || norm === 'complete' || norm === 'succeeded' || norm === 'success' || norm === 'ok' || norm === 'finished' || norm === 'stop' || norm === 'end turn' || norm === 'idle') return 'completed'
  if (HERDR_FAILED_WORDS.has(norm) || norm === 'max retries exceeded') return 'failed'
  if (HERDR_CANCELLED_WORDS.has(norm) || norm === 'user cancelled' || norm === 'user canceled') return 'cancelled'
  if (HERDR_AWAITING_INPUT_WORDS.has(norm) || norm === 'ask user' || norm === 'requires action') return 'awaiting_input'
  if (norm === 'watch error') return 'watch_error'
  return 'completed'
}
function normalizeOptionalString(value) {
  return typeof value === 'string' && value.trim() ? value.trim() : null
}
function normalizePaneToken(raw) {
  return String(raw ?? '').trim().replace(/^[,:;]+|[,:;]+$/g, '')
}
function rowFromJson(item) {
  if (!item || typeof item !== 'object' || Array.isArray(item)) return null
  const pane = normalizeOptionalString(item.pane ?? item.pane_id ?? item.paneId ?? item.target ?? item.id)
  if (!pane) return null
  const rawStatus = item.status ?? item.state ?? null
  return {
    pane,
    status: rawStatus != null ? normalizeHerdrStatus(rawStatus) : null,
    rawStatus: rawStatus != null ? String(rawStatus) : null,
    title: normalizeOptionalString(item.title ?? item.name),
    agent: normalizeOptionalString(item.agent),
    workspace: normalizeOptionalString(item.workspace),
    cwd: normalizeOptionalString(item.cwd),
    sessionId: normalizeOptionalString(item.sessionId ?? item.session_id ?? item.runId ?? item.run_id ?? item.turnId ?? item.turn_id),
    pid: item.pid != null && Number.isFinite(Number(item.pid)) ? Number(item.pid) : null,
    createdAt: item.createdAt ?? item.created_at ?? null,
    updatedAt: item.updatedAt ?? item.updated_at ?? item.lastActivityAt ?? item.last_activity_at ?? null,
    createdAtMs: parseTimestampMs(item.createdAt ?? item.created_at),
    updatedAtMs: parseTimestampMs(item.updatedAt ?? item.updated_at ?? item.lastActivityAt ?? item.last_activity_at),
  }
}
function headerFieldKey(label) {
  const norm = normalizeWord(label)
  if (HEADER_PANE_NAMES.has(norm)) return 'pane'
  if (HEADER_STATUS_NAMES.has(norm)) return 'status'
  if (norm === 'title' || norm === 'name' || norm === 'prompt') return 'title'
  if (norm === 'agent') return 'agent'
  if (norm === 'workspace') return 'workspace'
  if (norm === 'cwd' || norm === 'dir' || norm === 'directory') return 'cwd'
  if (norm === 'session id' || norm === 'session' || norm === 'run id' || norm === 'turn id') return 'sessionId'
  if (norm === 'pid') return 'pid'
  if (norm === 'created' || norm === 'created at' || norm === 'started' || norm === 'started at') return 'createdAt'
  if (norm === 'updated' || norm === 'updated at' || norm === 'last activity' || norm === 'modified') return 'updatedAt'
  return norm || null
}
function buildRowFromCells(headers, cells) {
  const record = {}
  for (let i = 0; i < headers.length; i++) {
    const key = headers[i].key
    if (!key) continue
    let value = cells[i] ?? ''
    if (i === headers.length - 1 && cells.length > headers.length && ['title', 'cwd'].includes(key)) {
      value = cells.slice(i).join(' ')
    }
    record[key] = typeof value === 'string' ? value.trim() : value
  }
  const pane = normalizePaneToken(record.pane)
  if (!pane) return null
  const rawStatus = record.status ?? ''
  return {
    pane,
    status: normalizeHerdrStatus(rawStatus),
    rawStatus: rawStatus || null,
    title: normalizeOptionalString(record.title),
    agent: normalizeOptionalString(record.agent),
    workspace: normalizeOptionalString(record.workspace),
    cwd: normalizeOptionalString(record.cwd),
    sessionId: normalizeOptionalString(record.sessionId),
    pid: record.pid != null && /^\d+$/.test(String(record.pid)) ? Number(record.pid) : null,
    createdAt: normalizeOptionalString(record.createdAt),
    updatedAt: normalizeOptionalString(record.updatedAt),
    createdAtMs: parseTimestampMs(record.createdAt),
    updatedAtMs: parseTimestampMs(record.updatedAt),
  }
}
function splitPipeRow(line) {
  let trimmed = line.trim()
  if (/^[|│]/.test(trimmed)) trimmed = trimmed.slice(1)
  if (/[|│]$/.test(trimmed)) trimmed = trimmed.slice(0, -1)
  return trimmed.split(/[|│]/).map((cell) => cell.trim())
}
function normalizeTableHeaders(headers) {
  if (!headers.some((h) => h.key === 'pane') && headers.some((h) => h.key === 'sessionId')) {
    return headers.map((h) => (h.key === 'sessionId' ? { ...h, key: 'pane' } : h))
  }
  return headers
}
function parseHeaderSpans(line) {
  const matches = [...line.matchAll(/\S+(?: \S+)*/g)]
  // Split single-space gaps if header words are separated by 2+ spaces; otherwise single tokens.
  const groups = line.includes('  ') || line.includes('\t')
    ? [...line.matchAll(/[^\t\s]+(?: [^\t\s]+)*/g)]
    : [...line.matchAll(/\S+/g)]
  const headers = normalizeTableHeaders((groups.length >= 2 ? groups : matches).map((match) => ({
    label: match[0].trim(),
    key: headerFieldKey(match[0]),
    start: match.index ?? 0,
  })))
  const hasPane = headers.some((h) => h.key === 'pane')
  const hasStatus = headers.some((h) => h.key === 'status')
  if (!hasPane || !hasStatus) return null
  return headers.map((h, i) => ({
    ...h,
    sliceStart: i === 0 ? 0 : h.start,
    sliceEnd: i === headers.length - 1 ? Infinity : headers[i + 1].start,
  }))
}
function boundariesAligned(line, headers) {
  for (let i = 1; i < headers.length; i++) {
    const pos = headers[i].sliceStart
    if (pos >= line.length) continue
    const before = line[pos - 1]
    const at = line[pos]
    if (!/\s/.test(before) && !/\s/.test(at)) return false
  }
  return true
}
function parseKeyValueLine(line) {
  const fields = {}
  const pattern = /([A-Za-z_][A-Za-z0-9_-]*)=(?:"([^"]*)"|'([^']*)'|(\S+))/g
  let count = 0
  for (const match of line.matchAll(pattern)) {
    count++
    fields[headerFieldKey(match[1]) || match[1].toLowerCase()] = match[2] ?? match[3] ?? match[4] ?? ''
  }
  if (count < 2 || !fields.pane || !hasOwn(fields, 'status')) return null
  return {
    pane: normalizePaneToken(fields.pane),
    status: normalizeHerdrStatus(fields.status),
    rawStatus: fields.status || null,
    title: normalizeOptionalString(fields.title),
    agent: normalizeOptionalString(fields.agent),
    workspace: normalizeOptionalString(fields.workspace),
    cwd: normalizeOptionalString(fields.cwd),
    sessionId: normalizeOptionalString(fields.sessionId),
    pid: fields.pid != null && /^\d+$/.test(String(fields.pid)) ? Number(fields.pid) : null,
    createdAt: normalizeOptionalString(fields.createdAt),
    updatedAt: normalizeOptionalString(fields.updatedAt),
    createdAtMs: parseTimestampMs(fields.createdAt),
    updatedAtMs: parseTimestampMs(fields.updatedAt),
  }
}
function parseCompactLine(line) {
  const trimmed = line.trim()
  if (!trimmed || SEPARATOR_LINE_PATTERN.test(trimmed)) return null
  // Actual Alma 0.4.3219: no header, then pane, agent, state, free-form title.
  // Parse this before the generic pipe parser: OpenCode titles include " | ".
  const native = /^(hc:t[\w-]+)\s+(agy|codex|claude|opencode|pi|omp|amp|devin|hermes|grok|codebuddy|none)\s+(.+)$/i.exec(trimmed)
  if (native) {
    const [, pane, agent, rest] = native
    const match = /^(waiting for (?:input|approval|permission)|awaiting (?:input|approval|permission)|needs (?:input|approval|permission)|\S+)(?:\s+(.*))?$/i.exec(rest)
    const rawStatus = match?.[1]
    const status = normalizeHerdrStatus(rawStatus)
    if (!status) return null
    return { pane, agent, status, rawStatus, title: match[2] || null }
  }
  const kv = parseKeyValueLine(trimmed)
  if (kv) return kv
  if (/[|│]/.test(trimmed)) {
    const cells = splitPipeRow(trimmed)
    if (cells.length >= 2) {
      const pane = normalizePaneToken(cells[0])
      const status = normalizeHerdrStatus(cells[1])
      if (pane && status) {
        return { pane, status, rawStatus: cells[1], title: normalizeOptionalString(cells[2]), agent: null, workspace: null, cwd: null, sessionId: null, pid: null, createdAt: null, updatedAt: null, createdAtMs: null, updatedAtMs: null }
      }
    }
    return null
  }
  if (trimmed.includes('\t')) {
    const cells = trimmed.split('\t').map((cell) => cell.trim())
    if (cells.length >= 2) {
      const pane = normalizePaneToken(cells[0])
      const status = normalizeHerdrStatus(cells[1])
      if (pane && status) {
        return { pane, status, rawStatus: cells[1], title: normalizeOptionalString(cells[2]), agent: null, workspace: null, cwd: null, sessionId: null, pid: null, createdAt: null, updatedAt: null, createdAtMs: null, updatedAtMs: null }
      }
    }
    return null
  }
  const tokens = trimmed.split(/\s+/)
  if (tokens.length < 2) return null
  const pane = normalizePaneToken(tokens[0])
  if (!pane) return null
  // Check only the status slot directly following the pane ID (1–3 words), never scanning the title.
  for (let len = Math.min(3, tokens.length - 1); len >= 1; len--) {
    const candidate = tokens.slice(1, 1 + len).join(' ')
    const status = normalizeHerdrStatus(candidate)
    if (status) {
      return {
        pane,
        status,
        rawStatus: candidate,
        title: normalizeOptionalString(tokens.slice(1 + len).join(' ')),
        agent: null,
        workspace: null,
        cwd: null,
        sessionId: null,
        pid: null,
        createdAt: null,
        updatedAt: null,
        createdAtMs: null,
        updatedAtMs: null,
      }
    }
  }
  return null
}

function parseHerdrChats(output) {
  const cleaned = stripAnsi(output)
  const trimmed = cleaned.trim()
  if (!trimmed) return []
  if (trimmed.startsWith('[') || trimmed.startsWith('{')) {
    try {
      const parsed = JSON.parse(trimmed)
      const list = Array.isArray(parsed)
        ? parsed
        : (parsed.chats ?? parsed.panes ?? parsed.items ?? parsed.sessions ?? null)
      if (Array.isArray(list)) return list.map(rowFromJson).filter(Boolean)
    } catch {}
  }
  const lines = cleaned.split(/\r?\n/)
  const rows = []
  let tableMode = null
  let headers = null
  for (const rawLine of lines) {
    const line = rawLine.replace(/\s+$/, '')
    const lineTrimmed = line.trim()
    if (!lineTrimmed || SEPARATOR_LINE_PATTERN.test(lineTrimmed)) continue
    if (!headers) {
      if (/[|│]/.test(lineTrimmed)) {
        const cells = splitPipeRow(lineTrimmed)
        const parsedHeaders = normalizeTableHeaders(cells.map((cell) => ({ label: cell, key: headerFieldKey(cell) })))
        if (parsedHeaders.some((h) => h.key === 'pane') && parsedHeaders.some((h) => h.key === 'status')) {
          tableMode = 'pipe'
          headers = parsedHeaders
          continue
        }
      } else {
        const spanHeaders = parseHeaderSpans(line)
        if (spanHeaders) {
          tableMode = line.includes('\t') ? 'tab' : 'fixed'
          headers = spanHeaders
          continue
        }
      }
      const compact = parseCompactLine(lineTrimmed)
      if (compact) rows.push(compact)
      continue
    }
    let cells = null
    if (tableMode === 'pipe') {
      cells = splitPipeRow(lineTrimmed)
    } else if (tableMode === 'tab') {
      cells = line.split('\t').map((cell) => cell.trim())
    } else if (boundariesAligned(line, headers)) {
      cells = headers.map((h) => line.slice(h.sliceStart, h.sliceEnd).trim())
    } else {
      const wide = lineTrimmed.split(/\s{2,}/).map((cell) => cell.trim())
      if (wide.length >= headers.length) cells = wide
      else cells = lineTrimmed.split(/\s+/)
    }
    if (!cells || cells.length < 2) continue
    const row = buildRowFromCells(headers, cells)
    if (row) rows.push(row)
  }
  return rows
}

function parseHerdrPaneInfo(output, pane) {
  if (typeof pane !== 'string' || !pane.trim()) return null
  const target = pane.trim()
  const rows = parseHerdrChats(output)
  return rows.find((row) => row.pane === target) || null
}

function statusForPane(output, pane) {
  return parseHerdrPaneInfo(output, pane)?.status ?? null
}

function completionHintForStatus(status, kind) {
  if (status === 'awaiting_input') {
    return kind === 'herdr'
      ? 'Task is awaiting input or approval. Inspect the pane with alma_herdr_read and reply with alma_herdr_send (or ask the user) to continue.'
      : 'Task is awaiting input or approval. Inspect the thread with alma_thread_read before replying.'
  }
  if (status === 'failed') {
    return 'Task failed. Inspect output with the matching read/status tool before reporting or retrying.'
  }
  if (status === 'cancelled') {
    return 'Task was cancelled. Inspect output with the matching read/status tool before deciding next steps.'
  }
  return 'Use alma_task_status or the matching read tool to inspect this task before reporting completion.'
}

function extractThreadId(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  return obj.threadId || obj.thread_id || obj.thread?.id || obj.message?.threadId || out.threadId || out.thread_id || null
}
function isDotContext(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const value = [obj.providerId, obj.provider_id, obj.model, obj.modelId, obj.model_id, out.providerId, out.model]
    .filter(Boolean).join(' ').toLowerCase()
  return value.includes('chatgpt-dot') || value.includes('chatgpt_dot')
}
function partsText(parts) {
  if (!Array.isArray(parts)) return null
  const texts = parts.filter((part) => part && part.type === 'text' && typeof part.text === 'string').map((part) => part.text)
  return texts.length ? texts.join('\n') : null
}
function extractMessageText(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  if (typeof obj.response?.content === 'string') return obj.response.content
  if (typeof out.response?.content === 'string') return out.response.content
  const fromInputParts = partsText(obj.message?.parts)
  if (fromInputParts !== null) return fromInputParts
  const fromOutputParts = partsText(out.message?.parts)
  if (fromOutputParts !== null) return fromOutputParts
  const candidate = obj.message?.text ?? obj.message?.content ?? obj.text ?? out.message?.text ?? out.message?.content ?? out.text
  return typeof candidate === 'string' ? candidate : null
}
function errorTextOf(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const raw = obj.error ?? obj.message?.error ?? obj.response?.error ?? out.error ?? out.response?.error
  if (!raw) return null
  if (typeof raw === 'string') return raw
  if (typeof raw?.message === 'string') return raw.message
  try { return JSON.stringify(raw) } catch { return String(raw) }
}
function classifyThreadEventStatus(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const msg = obj.message || out.message || {}
  if (obj.cancelled === true || obj.canceled === true || obj.aborted === true || msg.cancelled === true || msg.canceled === true || out.cancelled === true || out.canceled === true) {
    return 'cancelled'
  }
  if (obj.awaitingInput === true || obj.awaiting_input === true || obj.needsInput === true || obj.needs_input === true || obj.requiresInput === true || msg.awaitingInput === true || msg.awaiting_input === true || out.awaitingInput === true || out.awaiting_input === true) {
    return 'awaiting_input'
  }
  const candidates = [
    obj.status, obj.state, obj.outcome, obj.stopReason, obj.stop_reason, obj.finishReason, obj.finish_reason,
    msg.status, msg.state, msg.stopReason, msg.stop_reason, msg.finishReason, msg.finish_reason,
    out.status, out.state, out.outcome, out.stopReason, out.stop_reason, out.finishReason, out.finish_reason,
  ]
  for (const raw of candidates) {
    if (typeof raw !== 'string' || !raw.trim()) continue
    const norm = normalizeWord(raw)
    if (HERDR_CANCELLED_WORDS.has(norm) || norm === 'user cancelled' || norm === 'user canceled') return 'cancelled'
    if (HERDR_AWAITING_INPUT_WORDS.has(norm) || norm === 'ask user' || norm === 'requires action') return 'awaiting_input'
    if (HERDR_FAILED_WORDS.has(norm) || norm === 'max retries exceeded') return 'failed'
    if (norm === 'completed' || norm === 'complete' || norm === 'done' || norm === 'succeeded' || norm === 'success' || norm === 'stop' || norm === 'end turn' || norm === 'finished') return 'completed'
  }
  if (errorTextOf(obj, out)) return 'failed'
  return 'completed'
}
function assistantFinal(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const message = obj.message || out.message || obj
  const role = String(message?.role || obj.role || '').toLowerCase()
  const explicitFinal = message?.isFinal ?? message?.is_final ?? obj.isFinal ?? obj.is_final ?? out.isFinal ?? out.is_final
  if (explicitFinal === false || message?.streaming === true || obj.streaming === true) return false
  if (explicitFinal === true) return role === 'assistant' || !role
  // chat.message.didReceive is delivered after a whole assistant message (with response.content or message.parts).
  const text = extractMessageText(obj, out)
  return (role === 'assistant' || (!role && typeof obj.response?.content === 'string')) && typeof text === 'string'
}
function shouldHandleThreadMessage(input, output) {
  if (assistantFinal(input, output)) return true
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const message = obj.message || out.message || {}
  const role = String(message?.role || obj.role || '').toLowerCase()
  if (role === 'user' || role === 'system' || role === 'tool') return false
  const explicitFinal = message?.isFinal ?? message?.is_final ?? obj.isFinal ?? obj.is_final ?? out.isFinal ?? out.is_final
  if (explicitFinal === false || message?.streaming === true || obj.streaming === true) return false
  const status = classifyThreadEventStatus(obj, out)
  return status !== 'completed'
}
function extractThreadEventMeta(input, output, source, nowMs) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const msg = obj.message || out.message || {}
  const threadId = extractThreadId(obj, out)
  const eventId = normalizeOptionalString(obj.eventId ?? obj.event_id ?? out.eventId ?? out.event_id)
  const messageId = normalizeOptionalString(msg.id ?? msg.messageId ?? msg.message_id ?? obj.messageId ?? obj.message_id ?? obj.response?.id ?? out.messageId ?? out.message_id ?? out.response?.id)
  const runId = normalizeOptionalString(obj.runId ?? obj.run_id ?? msg.runId ?? msg.run_id ?? out.runId ?? out.run_id)
  const status = classifyThreadEventStatus(obj, out)
  const rawText = extractMessageText(obj, out)
  const errText = errorTextOf(obj, out)
  const summary = rawText ?? errText ?? (status === 'completed' ? '' : `Task ${status}`)
  const eventTimestampMs = parseTimestampMs(
    obj.timestamp ?? obj.createdAt ?? obj.created_at ?? msg.createdAt ?? msg.created_at ?? msg.timestamp ?? out.timestamp ?? out.createdAt ?? out.created_at,
  )
  const explicitKey = eventId
    ? `event:${eventId}`
    : runId
      ? `run:${threadId || ''}:${runId}:${status}`
      : messageId
        ? `msg:${threadId || ''}:${messageId}`
        : null
  return {
    threadId,
    source,
    status,
    summary: cleanSummary(summary),
    eventId,
    messageId,
    runId,
    eventKey: explicitKey,
    eventTimestampMs,
    receivedAtMs: nowMs,
  }
}

function ensureWatcherState(state) {
  if (!state.tasks || typeof state.tasks !== 'object') state.tasks = {}
  if (!state.taskCursor || typeof state.taskCursor !== 'object') state.taskCursor = {}
  if (!state.watcherOutbox || typeof state.watcherOutbox !== 'object') state.watcherOutbox = {}
  if (!Array.isArray(state.watcherEventBuffer)) state.watcherEventBuffer = []
  if (!state.consumedThreadEvents || typeof state.consumedThreadEvents !== 'object') state.consumedThreadEvents = {}
  if (!state.watcherHealth || typeof state.watcherHealth !== 'object') state.watcherHealth = {}
  if (!state.watcherHealth.herdr || typeof state.watcherHealth.herdr !== 'object') {
    state.watcherHealth.herdr = {
      consecutiveErrors: 0,
      lastError: null,
      lastErrorAt: null,
      nextPollAt: 0,
      episodeId: 1,
      alertCount: 0,
      lastAlertAt: null,
      identityUnavailable: 0,
    }
  } else if (!Number.isFinite(Number(state.watcherHealth.herdr.identityUnavailable))) {
    state.watcherHealth.herdr.identityUnavailable = 0
  }
}

function isRecordActive(task) {
  return Boolean(task && ACTIVE_WATCH_STATUSES.has(task.status))
}
function findWatchConflict(state, candidate) {
  const kind = candidate.kind
  const target = kind === 'thread' ? candidate.thread_id : kind === 'herdr' ? candidate.pane : null
  if (!target) return null
  for (const [id, other] of Object.entries(state.tasks)) {
    if (id === candidate.task_id) continue
    if (!isRecordActive(other) || other.kind !== kind) continue
    const otherTarget = kind === 'thread' ? other.thread_id : other.pane
    if (otherTarget === target) return { existingTaskId: id, kind, target }
  }
  return null
}
function watchConflictError(conflict) {
  return Object.assign(
    new Error(`Active watch already exists for ${conflict.kind} ${conflict.target} (task ${conflict.existingTaskId})`),
    { code: 'WATCH_CONFLICT', ...conflict },
  )
}
function isBaselineIdHit(list, value) {
  return Boolean(value && Array.isArray(list) && list.includes(value))
}
function mergeIdList(a, b) {
  const items = []
  for (const src of [a, b]) {
    if (!Array.isArray(src)) continue
    for (const item of src) {
      if (typeof item === 'string' && item && !items.includes(item)) items.push(item)
    }
  }
  return items
}
function taskMinEventTimeMs(task) {
  if (typeof task?.min_event_time_ms === 'number' && Number.isFinite(task.min_event_time_ms)) return task.min_event_time_ms
  if (typeof task?.dispatched_at_ms === 'number' && Number.isFinite(task.dispatched_at_ms)) return task.dispatched_at_ms
  const dispatched = parseTimestampMs(task?.dispatched_at)
  if (dispatched !== null) return dispatched
  if (typeof task?.reserved_at_ms === 'number' && Number.isFinite(task.reserved_at_ms)) return task.reserved_at_ms
  const reserved = parseTimestampMs(task?.reserved_at)
  if (reserved !== null) return reserved
  return parseTimestampMs(task?.created_at)
}
function isHistoricalThreadEvent(meta, task, consumedEvents) {
  if (!meta) return true
  if (meta.isHistorical === true) return true
  if (meta.eventKey && hasOwn(consumedEvents, meta.eventKey)) return true
  if (isBaselineIdHit(task.baseline_event_ids, meta.eventId)) return true
  if (isBaselineIdHit(task.baseline_message_ids, meta.messageId)) return true
  if (isBaselineIdHit(task.baseline_run_ids, meta.runId)) return true
  if (task.run_id && meta.runId && meta.runId !== task.run_id) return true
  const minTime = taskMinEventTimeMs(task)
  if (minTime !== null) {
    if (meta.eventTimestampMs !== null && meta.eventTimestampMs < minTime) return true
    if (typeof meta.receivedAtMs === 'number' && meta.receivedAtMs < minTime) return true
  }
  return false
}
function pruneConsumedEvents(map, nowMs) {
  const entries = Object.entries(map).filter(([, rec]) => {
    const at = parseTimestampMs(rec?.consumedAt)
    return at !== null && nowMs - at < CONSUMED_EVENT_TTL_MS
  })
  entries.sort((a, b) => (parseTimestampMs(b[1]?.consumedAt) || 0) - (parseTimestampMs(a[1]?.consumedAt) || 0))
  return Object.fromEntries(entries.slice(0, MAX_CONSUMED_EVENTS))
}
function pruneOutbox(outbox, nowMs) {
  const pending = []
  const settled = []
  for (const [id, entry] of Object.entries(outbox)) {
    if (entry?.status === 'pending') pending.push([id, entry])
    else {
      const at = parseTimestampMs(entry?.delivered_at ?? entry?.dropped_at ?? entry?.created_at) || 0
      if (nowMs - at < SETTLED_OUTBOX_TTL_MS) settled.push([id, entry])
    }
  }
  settled.sort((a, b) => (parseTimestampMs(b[1]?.delivered_at ?? b[1]?.dropped_at ?? b[1]?.created_at) || 0) - (parseTimestampMs(a[1]?.delivered_at ?? a[1]?.dropped_at ?? a[1]?.created_at) || 0))
  return Object.fromEntries([...pending, ...settled.slice(0, MAX_SETTLED_OUTBOX)])
}
function pruneEventBuffer(state, nowMs, ttlMs, limit) {
  const hasReservedThread = Object.values(state.tasks).some((task) => task?.kind === 'thread' && (task.status === 'reserved' || task.status === 'dispatch_unknown'))
  if (!hasReservedThread) {
    state.watcherEventBuffer = []
    return
  }
  const kept = state.watcherEventBuffer.filter((entry) => entry && !entry.consumed && (nowMs - (entry.receivedAtMs || 0) < ttlMs))
  state.watcherEventBuffer = kept.slice(-limit)
}
function activeStoreSubscriptionIds(state, nowMs, kind = 'task_completed') {
  const subs = state.subscriptions
  if (!subs || typeof subs !== 'object') return { hasMap: false, activeIds: [], allKeys: new Set() }
  const keys = Object.keys(subs)
  const activeIds = []
  for (const id of keys) {
    const sub = subs[id]
    if (!sub || sub.name !== 'dot.event') continue
    if (sub.expiresAt !== null && !(sub.expiresAt > nowMs)) continue
    if (sub.filters?.kind && sub.filters.kind !== kind) continue
    activeIds.push(id)
  }
  return { hasMap: keys.length > 0, activeIds, allKeys: new Set(keys) }
}
function makePayload({ task_id, thread_id, from, status, summary, created_at, hint }) {
  return {
    kind: 'task_completed',
    task_id,
    ...(thread_id ? { thread_id } : {}),
    from,
    status,
    summary,
    created_at,
    hint,
  }
}
function pickMatchingThreadTask(tasks, threadId) {
  const matches = tasks
    .filter((task) => task?.kind === 'thread' && task?.status === 'watching' && task?.thread_id === threadId)
    .sort((a, b) => (taskMinEventTimeMs(a) ?? 0) - (taskMinEventTimeMs(b) ?? 0) || String(a.task_id).localeCompare(String(b.task_id)))
  return matches[0] || null
}
function runnerFailureMessage(result) {
  if (!result || typeof result !== 'object') return null
  if (result.code && result.code !== 0) {
    return cleanSummary(result.stderr || result.stdout || `CLI exited with code ${result.code}`, 400)
  }
  if (result.signal) {
    return cleanSummary(result.stderr || result.stdout || `CLI terminated by signal ${result.signal}`, 400)
  }
  return null
}

function samePaneIdentity(a, b) {
  if (!a || !b) return false
  if (a.sessionId && b.sessionId && a.sessionId === b.sessionId) return true
  if (a.createdAtMs != null && b.createdAtMs != null && a.createdAtMs === b.createdAtMs && a.pid != null && b.pid != null && a.pid === b.pid) return true
  return false
}
function isPaneRowStaleOrReused(task, row, currentHash) {
  if (!row || !row.status || row.status === 'working') return false
  const baseline = task.baseline || null
  const reservedMs = taskMinEventTimeMs(task)
  const existedBefore = task.existedBeforeDispatch ?? baseline?.existed ?? null

  if (!baseline?.existed && task.previousPaneIdentity && samePaneIdentity(task.previousPaneIdentity, row)) {
    if (baseline?.outputHash && currentHash !== undefined) return currentHash === baseline.outputHash
    return true
  }
  if (existedBefore === false) {
    if (row.createdAtMs !== null && reservedMs !== null && row.createdAtMs < reservedMs - CLOCK_SKEW_MS) {
      return true
    }
    // A brand-new pane reporting idle before ever working may still be initializing.
    if (row.status === 'idle') return true
    return false
  }
  if (baseline?.existed === true) {
    if (row.updatedAtMs !== null && baseline.updatedAtMs !== null && row.updatedAtMs > baseline.updatedAtMs) {
      return false
    }
    if (baseline.status && row.status !== baseline.status && NON_STALE_IMMEDIATE_STATUSES.has(row.status) && baseline.status !== 'working') {
      if (row.updatedAtMs !== null && baseline.updatedAtMs !== null && row.updatedAtMs === baseline.updatedAtMs) {
        return true
      }
      return false
    }
    if (baseline.outputHash && currentHash !== undefined) {
      return currentHash === baseline.outputHash
    }
    return true
  }
  // No baseline snapshot (e.g., legacy registerTask): require observing working first.
  return true
}

export class CompletionWatcher {
  #threadTimers = new Map()
  #timer = null
  #outboxTimer = null
  #disposed = false
  #hookDisposables = []
  #polling = false
  #pollRequested = false
  #drainingOutbox = false
  #drainRequested = false
  #inFlightOutbox = new Set()

  constructor({
    store,
    runner,
    publishEvent,
    context,
    pollIntervalMs = 5000,
    parseStatus = statusForPane,
    readLines = 120,
    now = () => Date.now(),
    retryBaseMs = 2000,
    retryMaxMs = 60_000,
    cliBackoffBaseMs,
    cliBackoffMaxMs = 60_000,
    cliErrorAlertThreshold = 3,
    cliAlertCooldownMs = 300_000,
    cliMaxAlertsPerEpisode = 3,
    eventBufferTtlMs = 60_000,
    eventBufferLimit = MAX_BUFFERED_EVENTS,
    runStatusCheck = null,
    getActiveSubscriptionIds = null,
    onAlert = null,
  }) {
    this.store = store
    this.runner = runner
    this.publishEvent = publishEvent || (async () => {})
    this.context = context
    this.pollIntervalMs = Math.max(1, Number(pollIntervalMs) || 5000)
    this.parseStatus = parseStatus
    this.readLines = readLines
    this.now = now
    this.retryBaseMs = Math.max(1, Number(retryBaseMs) || 2000)
    this.retryMaxMs = Math.max(this.retryBaseMs, Number(retryMaxMs) || 60_000)
    this.cliBackoffBaseMs = Math.max(1, Number(cliBackoffBaseMs ?? this.pollIntervalMs) || this.pollIntervalMs)
    this.cliBackoffMaxMs = Math.max(this.cliBackoffBaseMs, Number(cliBackoffMaxMs) || 60_000)
    this.cliErrorAlertThreshold = Math.max(1, Number(cliErrorAlertThreshold) || 3)
    this.cliAlertCooldownMs = Math.max(0, Number(cliAlertCooldownMs) || 0)
    this.cliMaxAlertsPerEpisode = Math.max(1, Number(cliMaxAlertsPerEpisode) || 3)
    this.eventBufferTtlMs = Math.max(1, Number(eventBufferTtlMs) || 60_000)
    this.eventBufferLimit = Math.max(1, Number(eventBufferLimit) || MAX_BUFFERED_EVENTS)
    this.runStatusCheck = typeof runStatusCheck === 'function' ? runStatusCheck : null
    this.getActiveSubscriptionIds = typeof getActiveSubscriptionIds === 'function' ? getActiveSubscriptionIds : null
    this.onAlert = typeof onAlert === 'function' ? onAlert : null
  }

  async start() {
    this.#disposed = false
    await this.store.init()
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const nowMs = this.now()
      // A reservation left by a previous process may already have launched.
      // Never re-dispatch. Inspect known targets, surface ambiguous launches.
      for (const task of Object.values(state.tasks)) {
        if (task.status !== 'reserved') continue
        task.dispatch_uncertain = true
        task.status = task.pane || task.thread_id ? 'watching' : 'dispatch_unknown'
      }
      state.consumedThreadEvents = pruneConsumedEvents(state.consumedThreadEvents, nowMs)
      state.watcherOutbox = pruneOutbox(state.watcherOutbox, nowMs)
      pruneEventBuffer(state, nowMs, this.eventBufferTtlMs, this.eventBufferLimit)
    })
    if (this.context?.events?.on) {
      this.#registerHook('chat.message.willSend', (input, output) => {
        if (!this.#disposed && isDotContext(input, output)) return this.store.recordDotThread(extractThreadId(input, output))
      })
      this.#registerHook('chat.message.didReceive', (input, output) => this.#onMessage(input, output))
      this.#registerHook('chat.subagent.didComplete', (input, output) => this.#onSubagentComplete(input, output))
    }
    await this.#syncOutbox()
    // Reconcile interrupted dispatches using the same fast-result matching path.
    const interrupted = await this.store.read(s => Object.values(s.tasks).filter(t => t.dispatch_uncertain && t.status === 'watching' && t.thread_id))
    for (const task of interrupted) await this.bindTask(task.task_id, { thread_id: task.thread_id }, { recovering: true })
    await this.#syncPoller()
    if (this.runStatusCheck) await this.#recoverThreadStatusChecks()
    return this
  }

  #registerHook(name, handler) {
    const disposable = this.context.events.on(name, handler)
    if (typeof disposable === 'function') this.#hookDisposables.push(disposable)
    else if (disposable?.dispose) this.#hookDisposables.push(() => disposable.dispose())
  }

  async #recoverThreadStatusChecks() {
    if (!this.runStatusCheck || this.#disposed) return
    const watchingThreads = await this.store.read((state) => Object.values(state.tasks || {}).filter((task) => task?.kind === 'thread' && task?.status === 'watching' && task?.thread_id))
    for (const task of watchingThreads) this.#scheduleThreadCheck(task, 0)
  }

  #stopThreadCheck(id) {
    clearTimeout(this.#threadTimers.get(id))
    this.#threadTimers.delete(id)
  }

  #scheduleThreadCheck(task, delay) {
    if (!this.runStatusCheck || this.#disposed) return
    const id = task.task_id
    this.#stopThreadCheck(id)
    const timer = setTimeout(async () => {
      if (this.#threadTimers.get(id) !== timer || this.#disposed) return
      try {
        const current = await this.store.read(s => s.tasks?.[id])
        if (!this.#sameWatch(current, task)) {
          if (this.#threadTimers.get(id) === timer) this.#stopThreadCheck(id)
          return
        }
        await this.#checkThreadRunStatus(current)
      } catch {
        // A temporary store failure should not lose the fallback check.
      }
      if (this.#threadTimers.get(id) === timer) {
        this.#scheduleThreadCheck(task, Math.min(this.cliBackoffMaxMs, Math.max(this.cliBackoffBaseMs, delay * 2)))
      }
    }, delay)
    timer.unref?.()
    this.#threadTimers.set(id, timer)
  }

  #sameWatch(current, expected) {
    return current?.status === 'watching' && current.kind === 'thread'
      && current.thread_id === expected.thread_id
      && (current.round ?? 1) === (expected.round ?? 1)
      && current.reserved_at_ms === expected.reserved_at_ms
  }

  async #checkThreadRunStatus(task) {
    if (!this.runStatusCheck || !task?.thread_id || this.#disposed) return false
    let result
    try { result = await this.runStatusCheck(task) } catch { return false }
    if (this.#disposed || !result || typeof result !== 'object') return false
    const rawStatus = result.status ?? result.state ?? result.outcome
    if (!rawStatus) return false
    const norm = normalizeWord(rawStatus)
    if (HERDR_WORKING_WORDS.has(norm) || norm === 'watching' || norm === 'reserved') return false
    const status = normalizeCompletionStatus(rawStatus)
    const nowMs = this.now()
    const meta = {
      threadId: task.thread_id,
      source: result.source || 'runStatusCheck',
      status,
      summary: cleanSummary(result.summary ?? result.text ?? result.error ?? ''),
      eventId: normalizeOptionalString(result.eventId ?? result.event_id),
      messageId: normalizeOptionalString(result.messageId ?? result.message_id),
      runId: normalizeOptionalString(result.runId ?? result.run_id),
      eventTimestampMs: parseTimestampMs(result.eventTimestamp ?? result.timestamp ?? result.createdAt ?? result.created_at),
      receivedAtMs: nowMs,
      isHistorical: result.isHistorical === true,
    }
    if (meta.eventId) meta.eventKey = `event:${meta.eventId}`
    else if (meta.runId) meta.eventKey = `run:${task.thread_id}:${meta.runId}:${status}`
    else if (meta.messageId) meta.eventKey = `msg:${task.thread_id}:${meta.messageId}`
    return this.#completeTask(task.task_id, meta.summary, {
      source: meta.source,
      status,
      expectedWatch: task,
      threadMeta: meta,
      requireNonHistorical: true,
    })
  }

  async #captureHerdrBaseline(pane, captureBaseline) {
    if (!this.runner || captureBaseline === false) return null
    try {
      const chats = await this.runner(['herdr', 'chats'])
      if (runnerFailureMessage(chats)) return null
      const output = chats?.stdout || ''
      const rows = parseHerdrChats(output)
      const paneIds = rows.map((row) => row.pane).slice(0, MAX_BASELINE_PANES)
      if (!pane) return { existed: false, paneIds, capturedAt: new Date(this.now()).toISOString() }
      const row = rows.find((item) => item.pane === pane) || null
      if (!row) return { existed: false, paneIds, capturedAt: new Date(this.now()).toISOString() }
      let outputHash = null
      if (row.status && row.status !== 'working') {
        try {
          const read = await this.runner(['herdr', 'read', '--pane', pane, '--lines', String(this.readLines)])
          if (!runnerFailureMessage(read)) outputHash = hashText(read?.stdout || '')
        } catch {}
      }
      return {
        existed: true,
        paneIds,
        status: row.status,
        rawStatus: row.rawStatus,
        sessionId: row.sessionId,
        pid: row.pid,
        title: row.title,
        createdAt: row.createdAt,
        updatedAt: row.updatedAt,
        createdAtMs: row.createdAtMs,
        updatedAtMs: row.updatedAtMs,
        outputHash,
        capturedAt: new Date(this.now()).toISOString(),
      }
    } catch {
      return null
    }
  }

  #findPreviousPaneIdentity(state, pane, excludeTaskId) {
    if (!pane) return null
    let latest = null
    for (const [id, task] of Object.entries(state.tasks)) {
      if (id === excludeTaskId || task?.kind !== 'herdr' || task?.pane !== pane) continue
      if (!TERMINAL_TASK_STATUSES.has(task.status) || !task.lastPaneIdentity) continue
      const at = parseTimestampMs(task.completed_at ?? task.created_at) || 0
      if (!latest || at > latest.at) latest = { at, identity: task.lastPaneIdentity }
    }
    return latest?.identity || null
  }

  async reserveTask(task) {
    if (!task || typeof task !== 'object') throw new TypeError('task must be an object')
    if (typeof task.task_id !== 'string' || !task.task_id.trim()) throw new TypeError('task_id is required')
    const taskId = task.task_id.trim()
    if (task.kind !== 'herdr' && task.kind !== 'thread') throw new TypeError('task.kind must be "herdr" or "thread"')
    const pane = task.kind === 'herdr' ? normalizeOptionalString(task.pane) : undefined
    const threadId = task.kind === 'thread' ? normalizeOptionalString(task.thread_id) : undefined
    const capturedBaseline = task.kind === 'herdr' ? await this.#captureHerdrBaseline(pane, task.captureBaseline) : null
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()

    const saved = await this.store.transaction((state) => {
      ensureWatcherState(state)
      const previous = hasOwn(state.tasks, taskId) ? state.tasks[taskId] : null
      const round = Number(task.round || (previous ? Number(previous.round || 1) : 1))
      if (!Number.isInteger(round) || round < 1) throw new TypeError('task.round must be a positive integer')
      if (previous && round === Number(previous.round || 1)) {
        if (hasOwn(state.taskCursor, taskKey(taskId, round))) {
          throw Object.assign(new Error(`Task ${taskId} round ${round} already completed`), { code: 'TASK_ALREADY_FINISHED' })
        }
        if (isRecordActive(previous)) {
          throw Object.assign(new Error(`Task ${taskId} round ${round} is already ${previous.status}`), { code: 'WATCH_CONFLICT', existingTaskId: taskId, kind: previous.kind, target: previous.kind === 'thread' ? previous.thread_id : previous.pane })
        }
      }
      const conflict = findWatchConflict(state, { task_id: taskId, kind: task.kind, pane, thread_id: threadId })
      if (conflict) throw watchConflictError(conflict)
      const baseline = task.baseline !== undefined ? { ...(capturedBaseline || {}), ...task.baseline } : capturedBaseline
      const previousPaneIdentity = task.kind === 'herdr' ? this.#findPreviousPaneIdentity(state, pane, taskId) : null
      const record = {
        ...task,
        task_id: taskId,
        kind: task.kind,
        round,
        ...(task.kind === 'herdr' ? { pane: pane ?? null } : { thread_id: threadId ?? null }),
        status: 'reserved',
        reserved_at: task.reserved_at || nowIso,
        reserved_at_ms: typeof task.reserved_at_ms === 'number' ? task.reserved_at_ms : (parseTimestampMs(task.reserved_at) ?? nowMs),
        created_at: task.created_at || nowIso,
        lastObservedStatus: null,
        sawWorking: false,
        ...(baseline ? { baseline, existedBeforeDispatch: baseline.existed ?? null } : { existedBeforeDispatch: pane ? true : null }),
        ...(previousPaneIdentity ? { previousPaneIdentity } : {}),
        ...(task.baseline_message_ids ? { baseline_message_ids: mergeIdList([], task.baseline_message_ids) } : {}),
        ...(task.baseline_run_ids ? { baseline_run_ids: mergeIdList([], task.baseline_run_ids) } : {}),
        ...(task.baseline_event_ids ? { baseline_event_ids: mergeIdList([], task.baseline_event_ids) } : {}),
      }
      state.tasks[taskId] = record
      return record
    })
    return saved
  }

  async bindTask(taskId, patch = {}, { recovering = false } = {}) {
    if (typeof taskId !== 'string' || !taskId.trim()) throw new TypeError('task_id is required')
    if (patch !== null && typeof patch !== 'object') throw new TypeError('patch must be an object')
    const id = taskId.trim()
    const updates = patch || {}
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    let bufferedOutboxId = null
    let boundTask = null
    let alreadyTerminal = false

    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const task = hasOwn(state.tasks, id) ? state.tasks[id] : null
      if (!task) throw Object.assign(new Error(`Unknown task: ${id}`), { code: 'TASK_NOT_FOUND' })
      if (task.status === 'released') throw Object.assign(new Error(`Task already released: ${id}`), { code: 'TASK_RELEASED' })
      const nextRound = Number(updates.round ?? task.round ?? 1)
      if (!Number.isInteger(nextRound) || nextRound < 1) throw new TypeError('round must be a positive integer')
      if (TERMINAL_TASK_STATUSES.has(task.status) && nextRound <= Number(task.round || 1)) {
        boundTask = task
        alreadyTerminal = true
        return
      }
      const kind = updates.kind || task.kind
      if (kind !== 'herdr' && kind !== 'thread') throw new TypeError('task.kind must be "herdr" or "thread"')
      const nextPane = kind === 'herdr' ? normalizeOptionalString(updates.pane !== undefined ? updates.pane : task.pane) : undefined
      const nextThreadId = kind === 'thread' ? normalizeOptionalString(updates.thread_id !== undefined ? updates.thread_id : task.thread_id) : undefined
      const nextStatus = updates.status || (['reserved', 'dispatch_unknown'].includes(task.status) ? 'watching' : task.status)
      if (ACTIVE_WATCH_STATUSES.has(nextStatus)) {
        const conflict = findWatchConflict(state, { task_id: id, kind, pane: nextPane, thread_id: nextThreadId })
        if (conflict) throw watchConflictError(conflict)
      }
      const isNewRound = nextRound > Number(task.round || 1)
      const baseline = updates.baseline ? { ...(task.baseline || {}), ...updates.baseline } : task.baseline
      let existedBeforeDispatch = task.existedBeforeDispatch ?? null
      if (kind === 'herdr' && nextPane && !task.pane) {
        existedBeforeDispatch = Array.isArray(baseline?.paneIds) ? baseline.paneIds.includes(nextPane) : (baseline?.existed ?? null)
      }
      const previousPaneIdentity = kind === 'herdr' && nextPane
        ? (task.previousPaneIdentity || this.#findPreviousPaneIdentity(state, nextPane, id))
        : task.previousPaneIdentity
      const updated = {
        ...task,
        ...updates,
        task_id: id,
        kind,
        round: nextRound,
        ...(kind === 'herdr' ? { pane: nextPane ?? null } : { thread_id: nextThreadId ?? null }),
        status: nextStatus,
        bound_at: updates.bound_at || nowIso,
        reserved_at: task.reserved_at || updates.reserved_at || nowIso,
        reserved_at_ms: typeof task.reserved_at_ms === 'number' ? task.reserved_at_ms : (parseTimestampMs(task.reserved_at) ?? nowMs),
        lastObservedStatus: isNewRound ? null : (task.lastObservedStatus ?? null),
        sawWorking: isNewRound ? false : Boolean(task.sawWorking),
        ...(baseline ? { baseline } : {}),
        ...(kind === 'herdr' ? { existedBeforeDispatch } : {}),
        ...(previousPaneIdentity ? { previousPaneIdentity } : {}),
      }
      if (task.baseline_message_ids || updates.baseline_message_ids) {
        updated.baseline_message_ids = mergeIdList(task.baseline_message_ids, updates.baseline_message_ids)
      }
      if (task.baseline_run_ids || updates.baseline_run_ids) {
        updated.baseline_run_ids = mergeIdList(task.baseline_run_ids, updates.baseline_run_ids)
      }
      if (task.baseline_event_ids || updates.baseline_event_ids) {
        updated.baseline_event_ids = mergeIdList(task.baseline_event_ids, updates.baseline_event_ids)
      }
      state.tasks[id] = updated
      boundTask = updated

      if (kind === 'thread' && nextStatus === 'watching' && nextThreadId) {
        state.consumedThreadEvents = pruneConsumedEvents(state.consumedThreadEvents, nowMs)
        const key = taskKey(id, nextRound)
        if (!hasOwn(state.taskCursor, key)) {
          const candidates = state.watcherEventBuffer
            .filter((entry) => entry && !entry.consumed && entry.threadId === nextThreadId && (nowMs - (entry.receivedAtMs || 0) < this.eventBufferTtlMs))
            .sort((a, b) => (a.receivedAtMs || 0) - (b.receivedAtMs || 0))
          const match = candidates.find((entry) => !isHistoricalThreadEvent(entry, updated, state.consumedThreadEvents))
          if (match) {
            match.consumed = true
            match.consumedBy = id
            if (match.eventKey) {
              state.consumedThreadEvents[match.eventKey] = { consumedAt: nowIso, taskId: id, round: nextRound }
            }
            bufferedOutboxId = this.#applyCompletionInTx(state, updated, match.summary, {
              source: match.source || 'buffered_event',
              status: match.status || 'completed',
              nowMs,
            })
            boundTask = state.tasks[id]
          }
        }
      }
      pruneEventBuffer(state, nowMs, this.eventBufferTtlMs, this.eventBufferLimit)
    })

    if (alreadyTerminal) return boundTask
    if (bufferedOutboxId) {
      if (!recovering) await this.#deliverOutboxEntry(bufferedOutboxId)
      await this.#syncOutbox()
    } else if (!recovering && boundTask?.kind === 'thread' && boundTask?.status === 'watching' && boundTask?.thread_id && this.runStatusCheck) {
      await this.#checkThreadRunStatus(boundTask)
      const current = await this.store.read(s => s.tasks?.[id])
      if (this.#sameWatch(current, boundTask)) this.#scheduleThreadCheck(current, this.cliBackoffBaseMs)
    }
    await this.#syncPoller()
    return this.store.read((state) => (hasOwn(state.tasks || {}, id) ? state.tasks[id] : boundTask))
  }

  async releaseTask(taskId, reason = 'dispatch_failed') {
    if (typeof taskId !== 'string' || !taskId.trim()) throw new TypeError('task_id is required')
    const id = taskId.trim()
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    let released = false
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const task = hasOwn(state.tasks, id) ? state.tasks[id] : null
      if (!task || task.status !== 'reserved') return
      task.status = 'released'
      task.released_at = nowIso
      task.release_reason = cleanSummary(reason, 200)
      released = true
      pruneEventBuffer(state, nowMs, this.eventBufferTtlMs, this.eventBufferLimit)
    })
    if (released) await this.#syncPoller()
    return released
  }

  async registerTask(task) {
    if (!task || typeof task.task_id !== 'string' || !task.task_id) throw new TypeError('task_id is required')
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    let saved
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const previous = hasOwn(state.tasks, task.task_id) ? state.tasks[task.task_id] : null
      const round = Number(task.round || previous?.round || 1)
      if (!Number.isInteger(round) || round < 1) throw new TypeError('task.round must be a positive integer')
      const prevRound = Number(previous?.round || 0)
      if (previous && round === prevRound && hasOwn(state.taskCursor, taskKey(task.task_id, round))) {
        saved = previous
        return
      }
      const nextStatus = task.status || 'watching'
      const kind = task.kind || previous?.kind
      const nextPane = kind === 'herdr' ? (task.pane !== undefined ? normalizeOptionalString(task.pane) : previous?.pane ?? null) : undefined
      const nextThreadId = kind === 'thread' ? (task.thread_id !== undefined ? normalizeOptionalString(task.thread_id) : previous?.thread_id ?? null) : undefined
      if (ACTIVE_WATCH_STATUSES.has(nextStatus)) {
        const conflict = findWatchConflict(state, { task_id: task.task_id, kind, pane: nextPane, thread_id: nextThreadId })
        if (conflict) throw watchConflictError(conflict)
      }
      const sameRound = previous && round === prevRound
      const record = {
        ...(sameRound ? previous : {}),
        ...task,
        round,
        ...(kind === 'herdr' ? { pane: nextPane } : {}),
        ...(kind === 'thread' ? { thread_id: nextThreadId } : {}),
        status: nextStatus,
        lastObservedStatus: sameRound ? (previous.lastObservedStatus ?? null) : null,
        sawWorking: sameRound ? Boolean(previous.sawWorking) : false,
        reserved_at: task.reserved_at || (sameRound ? previous.reserved_at : null) || task.created_at || nowIso,
        reserved_at_ms: typeof task.reserved_at_ms === 'number'
          ? task.reserved_at_ms
          : (sameRound && typeof previous.reserved_at_ms === 'number'
            ? previous.reserved_at_ms
            : (parseTimestampMs(task.reserved_at || task.created_at) ?? nowMs)),
        created_at: task.created_at || (sameRound ? previous.created_at : null) || nowIso,
      }
      state.tasks[task.task_id] = record
      saved = record
    })
    if (saved?.kind === 'thread' && saved.thread_id && saved.status === 'watching') this.#scheduleThreadCheck(saved, this.cliBackoffBaseMs)
    await this.#syncPoller()
    return saved
  }

  async listTasks(taskId) {
    const tasks = await this.store.read((state) => Object.values(state.tasks || {}))
    return tasks.filter((task) => !taskId || task.task_id === taskId)
  }

  async listPendingEvents() {
    return this.store.read((state) => Object.values(state.watcherOutbox || {}).filter((entry) => entry?.status === 'pending'))
  }

  async getWatcherHealth() {
    return this.store.read((state) => {
      const health = state.watcherHealth?.herdr || {}
      const pendingOutbox = Object.values(state.watcherOutbox || {}).filter((entry) => entry?.status === 'pending').length
      const bufferedEvents = Array.isArray(state.watcherEventBuffer) ? state.watcherEventBuffer.filter((e) => e && !e.consumed).length : 0
      return {
        herdr: {
          ...health,
          identityUnavailable: Number.isFinite(Number(health.identityUnavailable)) ? Number(health.identityUnavailable) : 0,
        },
        pendingOutbox,
        bufferedEvents,
      }
    })
  }

  async cancelWatch(id) {
    if (typeof id !== 'string' || !id.trim()) throw new TypeError('task_id is required')
    const result = { ok: false, task_id: id, dropped: 0, agent_stopped: false }
    await this.store.transaction(state => {
      ensureWatcherState(state)
      if (!hasOwn(state.tasks, id)) return
      const task = state.tasks[id]
      const at = new Date(this.now()).toISOString()
      if (['reserved', 'watching', 'dispatch_unknown'].includes(task.status)) {
        task.status = 'released'
        task.release_reason = 'watch_cancelled'
        task.released_at = at
      }
      result.ok = true
      result.status = task.status
      for (const rec of Object.values(state.watcherOutbox)) {
        if (rec?.task_id !== id || rec.status !== 'pending') continue
        Object.assign(rec, { status: 'dropped', dropped_at: at, drop_reason: 'watch_cancelled' })
        result.dropped++
      }
    })
    this.#stopThreadCheck(id)
    await this.#syncOutbox()
    await this.#syncPoller()
    return result
  }

  async markSubscriptionRemoved(subscriptionId) {
    if (typeof subscriptionId !== 'string' || !subscriptionId) return 0
    let droppedCount = 0
    const nowIso = new Date(this.now()).toISOString()
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      for (const entry of Object.values(state.watcherOutbox)) {
        if (!entry || entry.status !== 'pending') continue
        if (!Array.isArray(entry.target_subscription_ids)) continue
        if (!entry.target_subscription_ids.includes(subscriptionId)) continue
        if (!entry.dropped_subscription_ids.includes(subscriptionId)) entry.dropped_subscription_ids.push(subscriptionId)
        const remaining = entry.target_subscription_ids.filter(
          (id) => !entry.delivered_subscription_ids.includes(id) && !entry.dropped_subscription_ids.includes(id) && !entry.gone_subscription_ids.includes(id),
        )
        if (!remaining.length) {
          entry.status = 'dropped'
          entry.dropped_at = nowIso
          entry.drop_reason = 'unsubscribed'
          droppedCount++
        }
      }
      state.watcherOutbox = pruneOutbox(state.watcherOutbox, this.now())
    })
    await this.#syncOutbox()
    return droppedCount
  }

  #applyCompletionInTx(state, task, summary, { source, status = 'completed', paneIdentity = null, readError = null, nowMs = this.now() } = {}) {
    const taskId = task.task_id
    const round = Number(task.round || 1)
    const key = taskKey(taskId, round)
    if (hasOwn(state.taskCursor, key)) return null
    const finalStatus = normalizeCompletionStatus(status)
    const nowIso = new Date(nowMs).toISOString()
    state.taskCursor[key] = { completedAt: nowIso, source: source || task.kind || 'unknown', status: finalStatus }
    task.status = finalStatus
    task.completed_at = nowIso
    task.summary = cleanSummary(summary)
    if (paneIdentity) task.lastPaneIdentity = paneIdentity
    if (readError) task.read_error = cleanSummary(readError, 400)
    const payload = makePayload({
      task_id: taskId,
      thread_id: task.thread_id || undefined,
      from: task.kind === 'herdr' ? `Herdr ${task.pane || ''}`.trim() : 'Alma thread',
      status: finalStatus,
      summary: task.summary,
      created_at: nowIso,
      hint: completionHintForStatus(finalStatus, task.kind),
    })
    return this.#enqueueOutboxInTx(state, {
      outboxId: `task:${taskId}:${round}`,
      taskId,
      round,
      isAlert: false,
      payload,
      nowMs,
    })
  }

  #enqueueOutboxInTx(state, { outboxId, taskId, round = null, isAlert = false, payload, nowMs = this.now() }) {
    if (hasOwn(state.watcherOutbox, outboxId)) return null
    const storeSubs = activeStoreSubscriptionIds(state, nowMs, payload.kind)
    const hasCallback = Boolean(this.getActiveSubscriptionIds)
    const subIds = !hasCallback && storeSubs.activeIds.length ? storeSubs.activeIds : null
    const nowIso = new Date(nowMs).toISOString()
    state.watcherOutbox[outboxId] = {
      outbox_id: outboxId,
      event_id: newEventId(),
      kind: payload.kind,
      task_id: taskId,
      round,
      is_alert: isAlert,
      payload,
      status: 'pending',
      target_subscription_ids: subIds,
      subscription_source: !hasCallback && storeSubs.hasMap ? 'store' : 'none',
      delivered_subscription_ids: [],
      gone_subscription_ids: [],
      dropped_subscription_ids: [],
      attempts: 0,
      last_attempt_at: null,
      next_attempt_at: nowMs,
      last_error: null,
      created_at: nowIso,
      delivered_at: null,
      dropped_at: null,
      drop_reason: null,
    }
    return outboxId
  }

  async #completeTask(taskId, summary, { expectedWatch, source, status = 'completed', paneIdentity = null, readError = null, threadMeta = null, requireNonHistorical = false } = {}) {
    let outboxId = null
    const nowMs = this.now()
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const task = hasOwn(state.tasks, taskId) ? state.tasks[taskId] : null
      if (!task || TERMINAL_TASK_STATUSES.has(task.status) || task.status === 'released') return
      if (this.#disposed || (expectedWatch && !this.#sameWatch(task, expectedWatch))) return
      if (requireNonHistorical && threadMeta) {
        state.consumedThreadEvents = pruneConsumedEvents(state.consumedThreadEvents, nowMs)
        if (isHistoricalThreadEvent(threadMeta, task, state.consumedThreadEvents)) return
      } else if (threadMeta?.eventKey) {
        state.consumedThreadEvents = pruneConsumedEvents(state.consumedThreadEvents, nowMs)
        if (hasOwn(state.consumedThreadEvents, threadMeta.eventKey)) return
      }
      outboxId = this.#applyCompletionInTx(state, task, summary, { source, status, paneIdentity, readError, nowMs })
      if (outboxId && threadMeta?.eventKey) {
        state.consumedThreadEvents[threadMeta.eventKey] = {
          consumedAt: new Date(nowMs).toISOString(),
          taskId,
          round: Number(task.round || 1),
        }
      }
    })
    if (!outboxId) return false
    this.#stopThreadCheck(taskId)
    await this.#deliverOutboxEntry(outboxId)
    await this.#syncOutbox()
    await this.#syncPoller()
    return true
  }

  async markCompleted(taskId, summary, details = {}) {
    return this.#completeTask(taskId, summary, {
      source: details.source,
      status: details.status || 'completed',
      paneIdentity: details.paneIdentity || null,
      readError: details.readError || null,
    })
  }

  async flushOutbox() {
    await this.#drainOutbox({ force: true })
    return (await this.listPendingEvents()).length
  }

  async #resolveSubscriptionState(kind) {
    if (this.getActiveSubscriptionIds) {
      const ids = await this.getActiveSubscriptionIds(kind)
      if (Array.isArray(ids)) {
        return { source: 'callback', activeIds: ids.filter((x) => typeof x === 'string' && x), allKeys: new Set(ids), hasMap: true }
      }
    }
    return this.store.read((state) => {
      const info = activeStoreSubscriptionIds(state, this.now(), kind)
      return { source: info.hasMap ? 'store' : 'none', ...info }
    })
  }

  async #deliverOutboxEntry(outboxId) {
    if (this.#disposed || this.#inFlightOutbox.has(outboxId)) return false
    this.#inFlightOutbox.add(outboxId)
    try {
      const entry = await this.store.read((state) => (hasOwn(state.watcherOutbox || {}, outboxId) ? state.watcherOutbox[outboxId] : null))
      if (!entry || entry.status !== 'pending') return false

      const subInfo = await this.#resolveSubscriptionState(entry.kind)
      let targetIds = Array.isArray(entry.target_subscription_ids) ? [...entry.target_subscription_ids] : null
      let subSource = entry.subscription_source || 'none'
      if (targetIds === null && subInfo.activeIds.length > 0 && (subInfo.source === 'store' || subInfo.source === 'callback')) {
        targetIds = [...subInfo.activeIds]
        subSource = subInfo.source
      }
      const delivered = new Set(entry.delivered_subscription_ids || [])
      const gone = new Set(entry.gone_subscription_ids || [])
      const dropped = new Set(entry.dropped_subscription_ids || [])

      // Explicit unsubscribe detection: if a tracked subscription ID disappeared from the authoritative map without HTTP 410.
      if (Array.isArray(targetIds) && (subSource === 'store' || subSource === 'callback')) {
        for (const id of targetIds) {
          if (delivered.has(id) || gone.has(id) || dropped.has(id)) continue
          if (!subInfo.allKeys.has(id)) dropped.add(id)
        }
        const remainingActive = targetIds.filter((id) => !delivered.has(id) && !gone.has(id) && !dropped.has(id))
        const allGoneAndNewActive = !remainingActive.length && gone.size > 0 && subInfo.activeIds.some((id) => !delivered.has(id) && !gone.has(id) && !dropped.has(id))
        if (!remainingActive.length && !allGoneAndNewActive) {
          const allExplicitlyDropped = gone.size === 0 && dropped.size > 0 && delivered.size === 0
          const someDeliveredRestDropped = delivered.size > 0 && gone.size === 0
          if (allExplicitlyDropped || someDeliveredRestDropped) {
            if (this.#disposed) return false
            await this.store.transaction((state) => {
              ensureWatcherState(state)
              const rec = state.watcherOutbox[outboxId]
              if (!rec || rec.status !== 'pending') return
              const nowIso = new Date(this.now()).toISOString()
              rec.target_subscription_ids = targetIds
              rec.subscription_source = subSource
              rec.dropped_subscription_ids = [...dropped]
              rec.status = someDeliveredRestDropped ? 'delivered' : 'dropped'
              if (someDeliveredRestDropped) rec.delivered_at = nowIso
              else { rec.dropped_at = nowIso; rec.drop_reason = 'unsubscribed' }
              state.watcherOutbox = pruneOutbox(state.watcherOutbox, this.now())
            })
            return someDeliveredRestDropped
          }
          // All remaining targets returned 410 Gone and no replacement subscription exists yet; wait with backoff.
          if (this.#disposed) return false
          await this.#recordOutboxFailure(outboxId, 'no active subscriptions after 410', { targetIds, subSource, delivered, gone, dropped })
          return false
        }
      }

      const sendSubscriptionIds = Array.isArray(targetIds)
        ? targetIds.filter((id) => !delivered.has(id) && !dropped.has(id) && (!gone.has(id) || subInfo.activeIds.includes(id)))
        : undefined
      const effectiveSendIds = sendSubscriptionIds && sendSubscriptionIds.length
        ? sendSubscriptionIds
        : (gone.size > 0 && subInfo.activeIds.some((id) => !delivered.has(id) && !gone.has(id) && !dropped.has(id))
          ? subInfo.activeIds.filter((id) => !delivered.has(id) && !gone.has(id) && !dropped.has(id))
          : sendSubscriptionIds)
      if (effectiveSendIds && targetIds) {
        for (const id of effectiveSendIds) if (!targetIds.includes(id)) targetIds.push(id)
      }

      const opts = {
        eventId: entry.event_id,
        outboxId,
        attempt: Number(entry.attempts || 0) + 1,
        ...(Array.isArray(effectiveSendIds) && effectiveSendIds.length ? { subscriptionIds: effectiveSendIds } : {}),
      }
      let result
      let errorMsg = null
      try {
        result = await this.publishEvent(entry.payload, opts)
      } catch (error) {
        errorMsg = cleanSummary(error?.message || String(error), 400)
      }
      if (this.#disposed) return false

      if (errorMsg !== null) {
        await this.#recordOutboxFailure(outboxId, errorMsg, { targetIds, subSource, delivered, gone, dropped })
        return false
      }
      // Void/undefined return from legacy mock callbacks signals success.
      if (result === undefined) {
        await this.#recordOutboxDelivered(outboxId, { targetIds, subSource, delivered, gone, dropped })
        return true
      }
      if (Array.isArray(result)) {
        if (!result.length) {
          await this.#recordOutboxFailure(outboxId, 'no active subscriptions', { targetIds, subSource, delivered, gone, dropped })
          return false
        }
        const discovered = []
        let failedReason = null
        for (const item of result) {
          if (!item || typeof item !== 'object') continue
          const subId = typeof item.id === 'string' && item.id ? item.id : null
          if (subId) discovered.push(subId)
          if (item.ok) {
            if (subId) delivered.add(subId)
          } else if (item.status === 410) {
            if (subId) gone.add(subId)
            failedReason ||= 'status 410'
          } else {
            failedReason ||= cleanSummary(item.reason || (item.status != null ? `status ${item.status}` : 'delivery failed'), 400)
          }
        }
        if (targetIds === null && discovered.length) {
          targetIds = [...new Set(discovered)]
          if (subSource === 'none') subSource = 'result'
        } else if (targetIds && discovered.length) {
          for (const subId of discovered) {
            if (!targetIds.includes(subId) && subSource === 'result') targetIds.push(subId)
          }
        }
        const allSucceeded = result.every((item) => Boolean(item?.ok))
        const remaining = Array.isArray(targetIds)
          ? targetIds.filter((id) => !delivered.has(id) && !dropped.has(id) && !gone.has(id))
          : (allSucceeded ? [] : ['unknown'])
        if (allSucceeded || (Array.isArray(targetIds) && targetIds.length > 0 && delivered.size > 0 && remaining.length === 0)) {
          await this.#recordOutboxDelivered(outboxId, { targetIds, subSource, delivered, gone, dropped })
          return true
        }
        await this.#recordOutboxFailure(outboxId, failedReason || 'delivery failed', { targetIds, subSource, delivered, gone, dropped })
        return false
      }
      if (result && typeof result === 'object') {
        if (result.ok) {
          if (typeof result.id === 'string' && result.id) delivered.add(result.id)
          await this.#recordOutboxDelivered(outboxId, { targetIds, subSource, delivered, gone, dropped })
          return true
        }
        const reason = cleanSummary(result.reason || (result.status != null ? `status ${result.status}` : 'delivery failed'), 400)
        await this.#recordOutboxFailure(outboxId, reason, { targetIds, subSource, delivered, gone, dropped })
        return false
      }
      await this.#recordOutboxDelivered(outboxId, { targetIds, subSource, delivered, gone, dropped })
      return true
    } finally {
      this.#inFlightOutbox.delete(outboxId)
    }
  }

  async #recordOutboxDelivered(outboxId, { targetIds, subSource, delivered, gone, dropped }) {
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const rec = state.watcherOutbox[outboxId]
      if (!rec || rec.status !== 'pending') return
      rec.attempts = Number(rec.attempts || 0) + 1
      rec.last_attempt_at = nowIso
      rec.delivered_at = nowIso
      rec.status = 'delivered'
      rec.last_error = null
      rec.target_subscription_ids = targetIds
      rec.subscription_source = subSource
      rec.delivered_subscription_ids = [...delivered]
      rec.gone_subscription_ids = [...gone]
      rec.dropped_subscription_ids = [...dropped]
      state.watcherOutbox = pruneOutbox(state.watcherOutbox, nowMs)
    })
  }

  async #recordOutboxFailure(outboxId, errorMsg, { targetIds, subSource, delivered, gone, dropped }) {
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const rec = state.watcherOutbox[outboxId]
      if (!rec || rec.status !== 'pending') return
      const attempts = Number(rec.attempts || 0) + 1
      const delay = Math.min(this.retryMaxMs, this.retryBaseMs * (2 ** Math.min(20, Math.max(0, attempts - 1))))
      rec.attempts = attempts
      rec.last_attempt_at = nowIso
      rec.next_attempt_at = nowMs + delay
      rec.last_error = cleanSummary(errorMsg, 400)
      rec.target_subscription_ids = targetIds
      rec.subscription_source = subSource
      rec.delivered_subscription_ids = [...delivered]
      rec.gone_subscription_ids = [...gone]
      rec.dropped_subscription_ids = [...dropped]
    })
  }

  async #drainOutbox({ force = false } = {}) {
    if (this.#disposed) return
    if (this.#drainingOutbox) {
      this.#drainRequested = true
      return
    }
    this.#drainingOutbox = true
    try {
      do {
        this.#drainRequested = false
        const nowMs = this.now()
        const dueIds = await this.store.read((state) => Object.values(state.watcherOutbox || {})
          .filter((entry) => entry?.status === 'pending' && (force || (entry.next_attempt_at ?? 0) <= nowMs))
          .sort((a, b) => (a.next_attempt_at ?? 0) - (b.next_attempt_at ?? 0))
          .map((entry) => entry.outbox_id))
        for (const id of dueIds) {
          if (this.#disposed) return
          await this.#deliverOutboxEntry(id)
        }
        force = false
      } while (this.#drainRequested && !this.#disposed)
    } finally {
      this.#drainingOutbox = false
      await this.#syncOutbox()
    }
  }

  async #syncOutbox() {
    if (this.#outboxTimer) {
      clearTimeout(this.#outboxTimer)
      this.#outboxTimer = null
    }
    if (this.#disposed) return
    const nextDue = await this.store.read((state) => {
      const pending = Object.values(state.watcherOutbox || {}).filter((entry) => entry?.status === 'pending')
      if (!pending.length) return null
      return Math.min(...pending.map((entry) => entry.next_attempt_at ?? 0))
    })
    if (nextDue === null) return
    const delay = Math.max(0, nextDue - this.now())
    if (delay === 0 && !this.#drainingOutbox) {
      this.#outboxTimer = setTimeout(() => { void this.#drainOutbox() }, 0)
      this.#outboxTimer.unref?.()
      return
    }
    this.#outboxTimer = setTimeout(() => { void this.#drainOutbox() }, delay)
    this.#outboxTimer.unref?.()
  }

  async #bufferThreadEvent(meta) {
    const nowMs = this.now()
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const hasReservedThread = Object.values(state.tasks).some((task) => task?.kind === 'thread' && task?.status === 'reserved')
      if (!hasReservedThread) return
      if (meta.eventKey && hasOwn(state.consumedThreadEvents, meta.eventKey)) return
      if (meta.eventKey && state.watcherEventBuffer.some((entry) => entry?.eventKey === meta.eventKey)) return
      state.watcherEventBuffer.push({ ...meta, receivedAtMs: nowMs, consumed: false })
      pruneEventBuffer(state, nowMs, this.eventBufferTtlMs, this.eventBufferLimit)
    })
  }

  async #handleThreadEvent(input, output, source) {
    if (this.#disposed) return
    const threadId = extractThreadId(input, output)
    if (!threadId) return
    const meta = extractThreadEventMeta(input, output, source, this.now())
    const snapshot = await this.store.read((state) => ({
      tasks: Object.values(state.tasks || {}),
      hasReservedThread: Object.values(state.tasks || {}).some((task) => task?.kind === 'thread' && task?.status === 'reserved'),
    }))
    const matched = pickMatchingThreadTask(snapshot.tasks, threadId)
    if (!matched) {
      if (snapshot.hasReservedThread) await this.#bufferThreadEvent(meta)
      return
    }
    await this.#completeTask(matched.task_id, meta.summary, {
      source,
      status: meta.status,
      threadMeta: meta,
      requireNonHistorical: true,
    })
  }

  async #onMessage(input, output) {
    if (this.#disposed) return
    if (isDotContext(input, output)) return this.store.recordDotThread(extractThreadId(input, output))
    if (!shouldHandleThreadMessage(input, output)) return
    await this.#handleThreadEvent(input, output, 'chat.message.didReceive')
  }

  async #onSubagentComplete(input, output) {
    if (this.#disposed || isDotContext(input, output)) return
    const enriched = {
      ...(input && typeof input === 'object' ? input : {}),
      ...(input?.response?.content === undefined && input?.summary !== undefined ? { response: { content: input.summary } } : {}),
    }
    await this.#handleThreadEvent(enriched, output, 'chat.subagent.didComplete')
  }

  async #syncPoller() {
    if (this.#timer) {
      clearTimeout(this.#timer)
      this.#timer = null
    }
    if (this.#disposed) return
    const info = await this.store.read((state) => ({
      active: Object.values(state.tasks || {}).some((task) => task?.kind === 'herdr' && task?.status === 'watching' && task?.pane),
      nextPollAt: state.watcherHealth?.herdr?.nextPollAt || 0,
      consecutiveErrors: state.watcherHealth?.herdr?.consecutiveErrors || 0,
    }))
    if (!info.active) return
    if (this.#polling) {
      this.#pollRequested = true
      return
    }
    const nowMs = this.now()
    const delay = info.nextPollAt > nowMs ? info.nextPollAt - nowMs : 0
    this.#timer = setTimeout(() => { void this.#pollHerdr() }, delay)
    this.#timer.unref?.()
  }

  #parseHerdrRow(output, pane) {
    if (this.parseStatus === statusForPane) {
      return parseHerdrPaneInfo(output, pane)
    }
    const parsed = this.parseStatus(output, pane)
    if (!parsed) return null
    if (typeof parsed === 'string') {
      const status = normalizeHerdrStatus(parsed)
      return status ? { pane, status, rawStatus: parsed, sessionId: null, pid: null, createdAt: null, updatedAt: null, createdAtMs: null, updatedAtMs: null } : null
    }
    if (typeof parsed === 'object') {
      const status = normalizeHerdrStatus(parsed.status ?? parsed.state ?? parsed.rawStatus)
      return status ? { pane, ...parsed, status, createdAtMs: parsed.createdAtMs ?? parseTimestampMs(parsed.createdAt), updatedAtMs: parsed.updatedAtMs ?? parseTimestampMs(parsed.updatedAt) } : null
    }
    return null
  }

  async #recordHerdrCliError(message, activeTasks) {
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    let alertOutboxId = null
    let alertPayload = null
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const health = state.watcherHealth.herdr
      const count = Number(health.consecutiveErrors || 0) + 1
      const delay = Math.min(this.cliBackoffMaxMs, this.cliBackoffBaseMs * (2 ** Math.min(20, Math.max(0, count - 1))))
      health.consecutiveErrors = count
      health.lastError = cleanSummary(message, 400)
      health.lastErrorAt = nowIso
      health.nextPollAt = nowMs + delay
      const episodeId = Number(health.episodeId || 1)
      const alertCount = Number(health.alertCount || 0)
      const lastAlertMs = parseTimestampMs(health.lastAlertAt)
      const cooldownOk = lastAlertMs === null || nowMs - lastAlertMs >= this.cliAlertCooldownMs
      if (count >= this.cliErrorAlertThreshold && alertCount < this.cliMaxAlertsPerEpisode && cooldownOk) {
        const nextSeq = alertCount + 1
        health.alertCount = nextSeq
        health.lastAlertAt = nowIso
        const leadTask = activeTasks[0]
        const summary = cleanSummary(
          `Herdr CLI poll failed ${count} consecutive times (${activeTasks.length} watched task${activeTasks.length === 1 ? '' : 's'} affected; next retry in ${delay}ms): ${health.lastError}`,
        )
        alertPayload = makePayload({
          task_id: leadTask?.task_id || 'herdr_watcher',
          from: 'AlmaDot watcher',
          status: 'watch_error',
          summary,
          created_at: nowIso,
          hint: 'Herdr CLI polling failed repeatedly. Watched tasks remain active with exponential backoff. Inspect Alma/Herdr CLI health.',
        })
        alertOutboxId = this.#enqueueOutboxInTx(state, {
          outboxId: `alert:herdr:${episodeId}:${nextSeq}`,
          taskId: leadTask?.task_id || 'herdr_watcher',
          isAlert: true,
          payload: alertPayload,
          nowMs,
        })
      }
    })
    if (alertPayload && this.onAlert) {
      try { this.onAlert(alertPayload) } catch {}
    }
    if (alertOutboxId && !this.#disposed) {
      await this.#deliverOutboxEntry(alertOutboxId)
      await this.#syncOutbox()
    }
  }

  async #noteHerdrIdentityUnknown(count = 1) {
    if (!Number.isFinite(count) || count <= 0) return
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      // Gauge, not a cumulative counter: reflects THIS round's unknown-identity
      // task count, so a recovered or cancelled task never leaves a stale
      // ever-growing value behind.
      state.watcherHealth.herdr.identityUnavailable = count
    })
  }

  async #clearHerdrIdentityUnknown() {
    const needsClear = await this.store.read((state) => {
      const h = state.watcherHealth?.herdr
      return Boolean(h && Number(h.identityUnavailable || 0) > 0)
    })
    if (!needsClear) return
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      state.watcherHealth.herdr.identityUnavailable = 0
    })
  }

  async #resetHerdrCliHealth() {
    const needsReset = await this.store.read((state) => {
      const h = state.watcherHealth?.herdr
      return Boolean(h && (h.consecutiveErrors > 0 || h.alertCount > 0 || h.nextPollAt > 0))
    })
    if (!needsReset) return
    await this.store.transaction((state) => {
      ensureWatcherState(state)
      const h = state.watcherHealth.herdr
      h.consecutiveErrors = 0
      h.lastError = null
      h.lastErrorAt = null
      h.nextPollAt = 0
      h.alertCount = 0
      h.lastAlertAt = null
      // The CLI recovered. Retrying an old outage alert would ask Dot to
      // troubleshoot a healthy watcher. Keep actual completion events intact.
      const episode = Number(h.episodeId || 1)
      const prefix = 'alert:herdr:' + episode + ':'
      for (const rec of Object.values(state.watcherOutbox)) {
        if (rec?.is_alert && rec.status === 'pending' && rec.outbox_id?.startsWith(prefix)) {
          rec.status = 'dropped'
          rec.drop_reason = 'watcher_recovered'
          rec.dropped_at = new Date(this.now()).toISOString()
        }
      }
      h.episodeId = episode + 1
    })
    await this.#syncOutbox()
  }

  async #pollHerdr() {
    if (this.#disposed || this.#polling) return
    this.#polling = true
    let hadError = false
    try {
      const watchingTasks = await this.store.read((state) => Object.values(state.tasks || {}).filter((task) => task?.kind === 'herdr' && task?.status === 'watching' && task?.pane))
      if (!watchingTasks.length) {
        // No watched panes left (e.g. all cancelled): the gauge must not
        // linger at its last value forever.
        await this.#clearHerdrIdentityUnknown()
        return
      }
      let result
      try {
        result = await this.runner(['herdr', 'chats'])
      } catch (error) {
        hadError = true
        if (!this.#disposed) await this.#recordHerdrCliError(error?.message || String(error), watchingTasks)
        return
      }
      if (this.#disposed) return
      const cliErr = runnerFailureMessage(result)
      if (cliErr) {
        hadError = true
        await this.#recordHerdrCliError(cliErr, watchingTasks)
        return
      }
      const output = result?.stdout || ''
      const unavailable = []
      // Third state (identityUnknown): the pane row exists and carries a status,
      // the task has an expected session id, but the row itself has no session
      // id (text-CLI fallback lost identity). That is neither "confirmed match"
      // nor "confirmed reuse": skip this task for this round without counting
      // an error, without alerting, and without completing — just set the
      // observable `identityUnavailable` gauge for this round until a later
      // yields a real session id again.
      let identityUnknownCount = 0
      let sawKnownIdentity = false
      for (const task of watchingTasks) {
        if (this.#disposed) return
        const row = this.#parseHerdrRow(output, task.pane)
        const expected = task.paneSessionId || task.baseline?.sessionId
        if (row?.status && expected && !row.sessionId) {
          identityUnknownCount++
          continue
        }
        if (!row?.status || (expected && expected !== row.sessionId)) {
          unavailable.push(task)
          continue
        }
        if (row.sessionId) sawKnownIdentity = true
        if (row.sessionId && !expected && row.status === 'working') {
          await this.store.transaction(state => {
            const current = state.tasks[task.task_id]
            if (current?.status === 'watching' && current.pane === task.pane) current.paneSessionId = row.sessionId
          })
        }
        if (row.status === 'working') {
          if (task.lastObservedStatus !== 'working' || !task.sawWorking) {
            await this.store.transaction((state) => {
              ensureWatcherState(state)
              const rec = hasOwn(state.tasks, task.task_id) ? state.tasks[task.task_id] : null
              if (rec?.status === 'watching') {
                rec.lastObservedStatus = 'working'
                rec.sawWorking = true
              }
            })
          }
          continue
        }
        let summary = null
        let readError = null
        let currentHash
        const sawWorking = Boolean(task.sawWorking || task.lastObservedStatus === 'working')
        if (!sawWorking) {
          // Avoid false completions from stale idle/done or reused panes; read tail hash only when needed for baseline comparison.
          const needsHashCheck = Boolean(
            task.baseline?.outputHash
            && (row.status === 'idle' || row.status === 'done' || (task.baseline.status && row.status === task.baseline.status)),
          )
          if (needsHashCheck) {
            try {
              const read = await this.runner(['herdr', 'read', '--pane', task.pane, '--lines', String(this.readLines)])
              const rErr = runnerFailureMessage(read)
              if (rErr) continue
              summary = read?.stdout || ''
              currentHash = hashText(summary)
            } catch {
              continue
            }
          }
          if (isPaneRowStaleOrReused(task, row, currentHash)) {
            if (task.lastObservedStatus !== row.status) {
              await this.store.transaction((state) => {
                ensureWatcherState(state)
                const rec = hasOwn(state.tasks, task.task_id) ? state.tasks[task.task_id] : null
                if (rec?.status === 'watching') rec.lastObservedStatus = row.status
              })
            }
            continue
          }
        }
        const payloadStatus = row.status === 'done' || row.status === 'idle' ? 'completed' : row.status
        if (summary === null) {
          try {
            const read = await this.runner(['herdr', 'read', '--pane', task.pane, '--lines', String(this.readLines)])
            const rErr = runnerFailureMessage(read)
            if (rErr) {
              readError = rErr
              summary = `Status '${payloadStatus}' observed; output read failed (${rErr})`
            } else {
              summary = read?.stdout || ''
            }
          } catch (error) {
            readError = error?.message || String(error)
            summary = `Status '${payloadStatus}' observed; output read failed (${readError})`
          }
        }
        if (this.#disposed) return
        const paneIdentity = {
          sessionId: row.sessionId ?? null,
          pid: row.pid ?? null,
          createdAtMs: row.createdAtMs ?? null,
          updatedAtMs: row.updatedAtMs ?? null,
        }
        await this.#completeTask(task.task_id, summary, {
          source: sawWorking ? `herdr working→${row.status}` : `herdr ${row.status}`,
          status: payloadStatus,
          paneIdentity,
          readError,
        })
      }
      if (unavailable.length) {
        hadError = true
        await this.#recordHerdrCliError('Pane missing, unrecognized or session changed. Verify before resuming.', unavailable)
      } else {
        // No confirmed reuse/missing pane this round. Identity-unknown tasks
        // alone never trigger error backoff or alerts; a round that produced a
        // known session id anywhere clears the counter.
        await this.#resetHerdrCliHealth()
        // NOTE before CLEAR would wipe the just-incremented counter in a
        // mixed round (one known + one unknown task): unknown evidence wins.
        if (identityUnknownCount > 0) await this.#noteHerdrIdentityUnknown(identityUnknownCount)
        else if (sawKnownIdentity) await this.#clearHerdrIdentityUnknown()
      }
    } finally {
      this.#polling = false
      if (!this.#disposed) {
        if (this.#pollRequested && !hadError) {
          this.#pollRequested = false
          this.#timer = setTimeout(() => { void this.#pollHerdr() }, 0)
          this.#timer.unref?.()
        } else {
          this.#pollRequested = false
          const nextDue = await this.store.read((state) => ({
            active: Object.values(state.tasks || {}).some((task) => task?.kind === 'herdr' && task?.status === 'watching' && task?.pane),
            nextPollAt: state.watcherHealth?.herdr?.nextPollAt || 0,
          }))
          if (nextDue.active && !this.#disposed) {
            const delay = hadError ? Math.max(0, nextDue.nextPollAt - this.now()) : this.pollIntervalMs
            this.#timer = setTimeout(() => { void this.#pollHerdr() }, delay)
            this.#timer.unref?.()
          }
        }
      }
    }
  }

  async dispose() {
    this.#disposed = true
    for (const timer of this.#threadTimers.values()) clearTimeout(timer)
    this.#threadTimers.clear()
    if (this.#timer) clearTimeout(this.#timer)
    this.#timer = null
    if (this.#outboxTimer) clearTimeout(this.#outboxTimer)
    this.#outboxTimer = null
    for (const dispose of this.#hookDisposables.splice(0)) {
      try { dispose() } catch {}
    }
  }
}

export {
  ACTIVE_WATCH_STATUSES,
  TERMINAL_TASK_STATUSES,
  assistantFinal,
  classifyThreadEventStatus,
  cleanSummary,
  extractMessageText,
  extractThreadId,
  isDotContext,
  normalizeCompletionStatus,
  normalizeHerdrStatus,
  parseHerdrChats,
  parseHerdrPaneInfo,
  statusForPane,
  tokenId,
}
