const MAX_TIMEOUT_MS = 2_147_483_647
const FORBIDDEN_KEYS = new Set(['__proto__', 'constructor', 'prototype'])

export const DEFAULT_RETRY_BASE_MS = 1000
export const DEFAULT_RETRY_MAX_MS = 60000
export const DEFAULT_MAX_DELIVERY_ATTEMPTS = Infinity

export function isSafeRequestId(value) {
  return typeof value === 'string' && value.length > 0 && value.length <= 120 && !FORBIDDEN_KEYS.has(value)
}

export function normalizeReplyTimeoutSec(value) {
  if (value === undefined || value === null || value === '' || value === false) return null
  const num = Number(value)
  if (!Number.isFinite(num) || num <= 0) return null
  return num
}

export function normalizePositiveInt(value, fallback, min = 1) {
  if (value === undefined || value === null || value === '') return fallback
  const num = Number(value)
  if (!Number.isFinite(num) || num < min) return fallback
  return Math.floor(num)
}

export function armTimeout(timeoutAt, onExpire) {
  if (timeoutAt == null || !Number.isFinite(timeoutAt)) return null
  let currentTimer = null
  let cancelled = false

  const schedule = () => {
    if (cancelled) return
    const remaining = timeoutAt - Date.now()
    if (remaining <= 0) {
      currentTimer = setTimeout(() => {
        if (!cancelled) onExpire()
      }, 0)
      currentTimer.unref?.()
      return
    }
    const delay = Math.min(remaining, MAX_TIMEOUT_MS)
    currentTimer = setTimeout(() => {
      if (cancelled) return
      if (timeoutAt - Date.now() > 0) schedule()
      else onExpire()
    }, delay)
    currentTimer.unref?.()
  }

  schedule()
  return {
    cancel() {
      cancelled = true
      if (currentTimer) clearTimeout(currentTimer)
      currentTimer = null
    },
  }
}

export function computeRetryDelayMs(attempt, baseMs = DEFAULT_RETRY_BASE_MS, maxMs = DEFAULT_RETRY_MAX_MS) {
  const safeBase = Math.max(1, Number.isFinite(baseMs) ? baseMs : DEFAULT_RETRY_BASE_MS)
  const safeMax = Math.max(safeBase, Number.isFinite(maxMs) ? maxMs : DEFAULT_RETRY_MAX_MS)
  const exp = Math.min(30, Math.max(0, attempt - 1))
  return Math.min(safeMax, safeBase * (2 ** exp))
}

export function isDeliverySuccess(result) {
  if (result === false) return false
  if (result && typeof result === 'object' && result.ok === false) return false
  return true
}

export function errorMessageOf(error, result) {
  if (error) {
    const raw = typeof error?.message === 'string' ? error.message : String(error)
    return raw.slice(0, 300) || 'delivery_error'
  }
  if (result && typeof result === 'object') {
    const raw = result.error ?? result.reason ?? 'delivery_returned_false'
    return String(raw).slice(0, 300)
  }
  return 'delivery_returned_false'
}

export function serializePendingRecord(entry) {
  return {
    request_id: entry.request_id,
    ...(entry.thread_id ? { thread_id: entry.thread_id } : {}),
    status: 'pending',
    webhook_confirmed: entry.webhookConfirmed === true,
    ...(entry.handoffMode ? { handoff_mode: entry.handoffMode } : {}),
    detached: Boolean(entry.detached),
    ...(entry.detached_at ? { detached_at: entry.detached_at } : {}),
    ...(entry.disconnect_reason ? { disconnect_reason: entry.disconnect_reason } : {}),
    text: entry.text,
    history: Array.isArray(entry.history) ? entry.history : [],
    omitted_system_messages: entry.omitted_system_messages || 0,
    ...(entry.source_message_count !== undefined ? { source_message_count: entry.source_message_count } : {}),
    ...(entry.has_images ? { has_images: true, image_count: entry.image_count || 1 } : {}),
    ...(Array.isArray(entry.attachments) && entry.attachments.length > 0 ? { attachments: entry.attachments } : {}),
    completion_id: entry.completionId,
    model: entry.model,
    progress_count: entry.progressCount || 0,
    flow: structuredClone(entry.flow),
    created_at: entry.created_at,
    timeout_at: entry.timeoutAt ?? null,
  }
}

export function serializeDeliveryRecord(record) {
  return {
    request_id: record.request_id,
    ...(record.thread_id ? { thread_id: record.thread_id } : {}),
    status: record.status,
    detached: true,
    reply_text: record.reply_text,
    delivery_attempts: record.delivery_attempts || 0,
    last_delivery_error: record.last_delivery_error || null,
    next_retry_at: record.next_retry_at ?? null,
    created_at: record.created_at,
    replied_at: record.replied_at,
    ...(record.detached_at ? { detached_at: record.detached_at } : {}),
  }
}

export class PendingChatStoreAdapter {
  #store
  #chain = Promise.resolve()

  constructor(store = null) {
    this.#store = store && typeof store.read === 'function' && typeof store.transaction === 'function' ? store : null
  }

  get enabled() {
    return this.#store !== null
  }

  #enqueue(task) {
    if (!this.#store) return Promise.resolve()
    const next = this.#chain.then(task, task)
    this.#chain = next.catch(() => {})
    return next
  }

  upsert(record) {
    if (!this.#store || !isSafeRequestId(record?.request_id)) return Promise.resolve()
    const id = record.request_id
    return this.#enqueue(() => this.#store.transaction((state) => {
      if (!state.pendingChats || typeof state.pendingChats !== 'object' || Array.isArray(state.pendingChats)) {
        state.pendingChats = {}
      }
      state.pendingChats[id] = record
    }))
  }

  remove(requestId) {
    if (!this.#store || !isSafeRequestId(requestId)) return Promise.resolve()
    return this.#enqueue(() => this.#store.transaction((state) => {
      if (!state.pendingChats || typeof state.pendingChats !== 'object' || Array.isArray(state.pendingChats)) return
      if (Object.hasOwn(state.pendingChats, requestId)) delete state.pendingChats[requestId]
    }))
  }

  async loadAll() {
    if (!this.#store) return []
    await this.#chain
    const records = await this.#store.read((state) => {
      const map = state?.pendingChats
      if (!map || typeof map !== 'object' || Array.isArray(map)) return []
      return Object.keys(map)
        .filter((key) => isSafeRequestId(key))
        .map((key) => map[key])
    })
    return Array.isArray(records) ? records : []
  }

  async flush() {
    await this.#chain
  }
}
