import { createHash } from 'node:crypto'

export const MAX_REPLY_LENGTH = 100000
export const MAX_PARTS = 256
const MAX_STEERS = 12
const MAX_RECENT = 20
const ACTIVE = new Set(['queued', 'accepted', 'running', 'needs_input'])

export function session(raw = {}) {
  return {
    phase: ACTIVE.has(raw.phase) ? raw.phase : 'queued',
    progress: typeof raw.progress === 'string' ? raw.progress.slice(0, 1000) : '',
    parts: Array.isArray(raw.parts) ? raw.parts.slice(0, MAX_PARTS) : [],
    steers: Array.isArray(raw.steers) ? raw.steers.slice(0, MAX_STEERS) : [],
    acknowledged: Number.isSafeInteger(raw.acknowledged) ? raw.acknowledged : 0,
  }
}

// A panel update is a user message for this exact request. Do not start a
// second cloud turn, reinterpret the text as a routing directive, or claim
// that an in-flight model generation has stopped.
export function queueSteer(flow, text, version) {
  if (version !== flow.steers.length) return { ok: false, reason: 'stale_version' }
  if (typeof text !== 'string' || !text.trim() || text.length > 2000) return { ok: false, reason: 'invalid_steer' }
  if (version >= MAX_STEERS) return { ok: false, reason: 'too_many_steers' }
  flow.steers.push(text.trim())
  return { ok: true, steer_version: flow.steers.length }
}

export function direction(flow) {
  const version = flow.steers.length
  return {
    steer_version: version,
    ...(flow.acknowledged < version ? {
      updates: flow.steers.slice(flow.acknowledged),
      hint: 'The user added instructions for this request. Apply them subject to existing permissions. Pass the latest steer_version on every subsequent progress, chunk and reply. Do not repeat already displayed paragraphs.',
    } : {}),
  }
}

export function checkVersion(flow, version) {
  if (version === undefined && flow.steers.length === 0) return null
  if (version !== flow.steers.length) return { ok: false, reason: 'steering_required', ...direction(flow) }
  return null
}

export function receiptKey(sequence, mode, text) {
  return createHash('sha256').update(JSON.stringify([sequence, mode, text])).digest('hex')
}

// Bounded, local-only terminal summaries. Never retain transcripts here.
export class ChatSessions {
  #recent = new Map()
  #listeners = new Set()

  observe(fn) {
    this.#listeners.add(fn)
    return { dispose: () => this.#listeners.delete(fn) }
  }

  changed() {
    for (const fn of this.#listeners) {
      try { fn() } catch { /* a closed panel must never break chat delivery */ }
    }
  }

  snapshot(entry) {
    const flow = entry.flow
    return {
      request_id: entry.request_id,
      thread_id: entry.thread_id,
      created_at: entry.created_at,
      phase: flow.phase,
      detached: entry.detached,
      paragraphs: flow.parts.length,
      progress: flow.progress,
      steer_version: flow.steers.length,
      acknowledged: flow.acknowledged,
    }
  }

  finish(entry, status, receipt) {
    const phase = status === 'replied' ? 'completed' : status
    const { progress, ...summary } = this.snapshot(entry)
    const row = { ...summary, phase, finished_at: new Date().toISOString() }
    this.#recent.set(entry.request_id, { row, receipt })
    if (this.#recent.size > MAX_RECENT) this.#recent.delete(this.#recent.keys().next().value)
    this.changed()
  }

  duplicate(id, key) {
    return this.#recent.get(id)?.receipt === key
  }

  list(entries) {
    const active = Array.from(entries, e => this.snapshot(e)).reverse()
    return active.concat(Array.from(this.#recent.values(), x => x.row).reverse())
  }
}
