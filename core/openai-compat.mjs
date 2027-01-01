import crypto from 'node:crypto'
import {
  DEFAULT_MAX_BODY_BYTES,
  countMediaParts,
  hasImagePart,
  isTrustedThreadId,
  resolveThreadId,
  sanitizeAttachments,
} from './chat-attachments.mjs'
import {
  DEFAULT_INBOX_LIST_LIMIT,
  DEFAULT_PAGE_LIMIT,
  DOT_READ_INBOX_SCHEMA,
  MAX_INBOX_LIST_LIMIT,
  MAX_PAGE_LIMIT,
  buildChatEvent,
  cleanAlmaTurns,
  buildInboxSummary,
  messageText,
  normalizeHistory,
  parsePaginationArgs,
  readInboxEntryPage,
} from './chat-history.mjs'
import {
  DEFAULT_MAX_DELIVERY_ATTEMPTS,
  DEFAULT_RETRY_BASE_MS,
  DEFAULT_RETRY_MAX_MS,
  PendingChatStoreAdapter,
  armTimeout,
  computeRetryDelayMs,
  errorMessageOf,
  isDeliverySuccess,
  isSafeRequestId,
  normalizePositiveInt,
  normalizeReplyTimeoutSec,
  serializeDeliveryRecord,
  serializePendingRecord,
} from './chat-pending.mjs'

import {
  ChatSessions, MAX_PARTS, MAX_REPLY_LENGTH, session, queueSteer,
  checkVersion, direction, receiptKey,
} from './chat-session.mjs'

const MAX_CANCELLED_IDS = 256

function safeEqual(a, b) {
  const aa = Buffer.from(String(a))
  const bb = Buffer.from(String(b))
  return aa.length === bb.length && crypto.timingSafeEqual(aa, bb)
}

function completion(id, model, text) {
  return {
    id,
    object: 'chat.completion',
    created: Math.floor(Date.now() / 1000),
    model,
    choices: [{ index: 0, message: { role: 'assistant', content: text }, finish_reason: 'stop' }],
  }
}

function sseChunk(id, model, content, finishReason = null) {
  return `data: ${JSON.stringify({
    id,
    object: 'chat.completion.chunk',
    created: Math.floor(Date.now() / 1000),
    model,
    choices: [{ index: 0, delta: content === null ? {} : { role: 'assistant', content }, finish_reason: finishReason }],
  })}\n\n`
}

const CJK_SENTENCE_END_RE = /[。！？…]["'”’）)\]]*$/
const ASCII_SENTENCE_END_RE = /[.!?]["'”’）)\]]*$/
const CONTINUATION_PUNCT_RE = /^[.,!?;:，。！？；：、…"'”’）)\]]/

// Only strip complete opening paragraphs or sentences, never a shared word.
// Until the first distinct text arrives, recheck the combined raw chunks so
// a repeated opening split across chunk boundaries is displayed just once.
function answerAfterProgress(prefix, answer, final) {
  if (!prefix) return answer
  const segments = prefix.trimEnd().split(/\n[ \t]*\n+/).filter(Boolean)
  let rest = answer.replace(/^(?:[ \t]*\r?\n)+/, '')
  while (rest) {
    const candidate = rest.trimStart()
    if (!final && segments.some(seg => seg.startsWith(candidate))) return ''
    const match = segments.find(seg => {
      if (!candidate.startsWith(seg)) return false
      const after = candidate.slice(seg.length)
      if (!after.trim() || /^[ \t]*\r?\n/.test(after)) return true
      if (CONTINUATION_PUNCT_RE.test(after.trimStart())) return false
      return CJK_SENTENCE_END_RE.test(seg) || (ASCII_SENTENCE_END_RE.test(seg) && /^[ \t]/.test(after))
    })
    if (!match) break
    const after = candidate.slice(match.length)
    rest = /^[ \t]*\r?\n/.test(after) ? after.replace(/^(?:[ \t]*\r?\n)+/, '') : after.trimStart()
  }
  return rest
}

export function visibleReply(progressPrefix, answer) {
  if (!progressPrefix) return answer
  const suffix = answerAfterProgress(progressPrefix, answer, true)
  return suffix ? progressPrefix + suffix : progressPrefix.trimEnd()
}

function streamDelta(entry, output, delta, final) {
  if (!entry.progressPrefix || entry.answerStarted) return delta
  const next = answerAfterProgress(entry.progressPrefix, output, final)
  if (next) entry.answerStarted = true
  return next
}

// Split a long arriving paragraph into fast micro-slices for smooth native-feeling SSE rendering.
// The first slice writes immediately (0ms delay), and total drip is capped at ~240ms.
function sliceForSmoothStream(text) {
  if (typeof text !== 'string' || text.length <= 80) return [text]
  const targetChunks = Math.min(18, Math.max(4, Math.ceil(text.length / 40)))
  const step = Math.max(24, Math.ceil(text.length / targetChunks))
  const slices = []
  let i = 0
  while (i < text.length) {
    let end = Math.min(text.length, i + step)
    if (end < text.length && text.charCodeAt(end - 1) >= 0xd800 && text.charCodeAt(end - 1) <= 0xdbff) {
      end += 1
    }
    slices.push(text.slice(i, end))
    i = end
  }
  return slices
}

function friendlyNoSubscription(baseUrl) {
  return `ChatGPT Dot 还没有订阅 AlmaDot 的 dot.event 事件，暂时无法收到这条消息。请先在 ChatGPT 中让 Dot 订阅 ${baseUrl}/mcp 的 dot.event，然后再试一次。`
}

function friendlyErrorText(errorCode) {
  if (errorCode === 'webhook_delivery_failed') {
    return '向 ChatGPT Dot 推送唤醒事件失败（webhook 未送达或订阅已失效）。请检查网络与公网隧道状态，或在 ChatGPT 中让 Dot 重新订阅 dot.event 后再试。'
  }
  if (errorCode === 'cancelled') {
    return '这条 ChatGPT Dot 请求已取消。'
  }
  if (errorCode === 'followup_unconfirmed') {
    return '这条补充消息尚未收到 ChatGPT Dot 确认回复（为避免重复执行操作，未自动重发）。请确认云端状态后再继续或手动重发。'
  }
  return `ChatGPT Dot 暂时没有返回回复（${errorCode}）。请检查 Dot 状态并重试。`
}

function findLastUserIndex(messages) {
  for (let i = messages.length - 1; i >= 0; i--) {
    if (messages[i]?.role === 'user') return i
  }
  return -1
}

function parseCancelRoute(pathname, method) {
  let raw = null
  if (method === 'DELETE') {
    const match = /^\/v1\/chat\/completions\/([^/]+)$/.exec(pathname)
    if (match) raw = match[1]
  } else if (method === 'POST') {
    const match = /^\/v1\/chat\/completions\/([^/]+)\/cancel$/.exec(pathname)
    if (match) raw = match[1]
  }
  if (raw === null) return null
  try {
    return decodeURIComponent(raw)
  } catch {
    return ''
  }
}

function isResponseDead(res) {
  return !res || res.destroyed || res.writableEnded || Boolean(res.socket?.destroyed)
}

function safeWrite(res, chunk) {
  if (isResponseDead(res)) return false
  try {
    res.write(chunk)
    return true
  } catch {
    return false
  }
}

export class OpenAICompatServer {
  sessions = new ChatSessions()
  #pending = new Map()
  #deliveries = new Map()
  #inFlightDeliveries = new Set()
  #cancelledIds = new Set()
  #answeredIds = new Set()
  #storeAdapter
  #closed = false

  constructor({
    apiKey,
    port,
    replyTimeoutSec = null,
    hasActiveSubscriptions = async () => false,
    publishEvent = async () => [],
    publicBaseUrl = 'https://dot.example.com',
    cleanContext = true,
    telemetry = null,
    store = null,
    deliverReply = null,
    prepareAttachments = null,
    maxBodyBytes = DEFAULT_MAX_BODY_BYTES,
    deliveryRetryBaseMs = DEFAULT_RETRY_BASE_MS,
    deliveryRetryMaxMs = DEFAULT_RETRY_MAX_MS,
    deliveryMaxAttempts = DEFAULT_MAX_DELIVERY_ATTEMPTS,
    origins,
    trustBodyMetadata = true,
    validateThreadId = null,
    keepaliveIntervalMs = 5000,
    smoothStream = true,
    detachedTtlMs = 0,
    continuity = null,
    onActivity = null,
    isManagedSteerLocal = null,
    overlaySessionStatus = null,
    onControl = null,
    onCancel = null,
  }) {
    this.apiKey = apiKey
    this.port = port
    this.replyTimeoutSec = normalizeReplyTimeoutSec(replyTimeoutSec)
    this.hasActiveSubscriptions = hasActiveSubscriptions
    this.publishEvent = publishEvent
    this.publicBaseUrl = String(publicBaseUrl).replace(/\/+$/, '')
    this.cleanContext = cleanContext !== false
    this.telemetry = telemetry
    this.store = store
    this.#storeAdapter = new PendingChatStoreAdapter(store)
    this.deliverReply = typeof deliverReply === 'function' ? deliverReply : null
    this.prepareAttachments = typeof prepareAttachments === 'function' ? prepareAttachments : null
    this.maxBodyBytes = normalizePositiveInt(maxBodyBytes, DEFAULT_MAX_BODY_BYTES, 1)
    this.deliveryRetryBaseMs = normalizePositiveInt(deliveryRetryBaseMs, DEFAULT_RETRY_BASE_MS, 1)
    this.deliveryRetryMaxMs = Math.max(
      this.deliveryRetryBaseMs,
      normalizePositiveInt(deliveryRetryMaxMs, DEFAULT_RETRY_MAX_MS, 1),
    )
    this.deliveryMaxAttempts = normalizePositiveInt(deliveryMaxAttempts, DEFAULT_MAX_DELIVERY_ATTEMPTS, 1)
    this.origins = origins
    this.trustBodyMetadata = trustBodyMetadata !== false
    this.validateThreadId = typeof validateThreadId === 'function' ? validateThreadId : null
    this.keepaliveIntervalMs = normalizePositiveInt(keepaliveIntervalMs, 5000, 10)
    this.smoothStream = smoothStream !== false
    this.detachedTtlMs = Number.isFinite(Number(detachedTtlMs)) && Number(detachedTtlMs) > 0 ? Number(detachedTtlMs) : 0
    this.continuity = continuity || null
    this.onActivity = typeof onActivity === 'function' ? onActivity : null
    this.isManagedSteerLocal = typeof isManagedSteerLocal === 'function' ? isManagedSteerLocal : null
    this.overlaySessionStatus = typeof overlaySessionStatus === 'function' ? overlaySessionStatus : null
    this.onControl = typeof onControl === 'function' ? onControl : null
    this.onCancel = typeof onCancel === 'function' ? onCancel : null
  }

  #emitActivity(kind, payload) {
    if (!this.onActivity) return
    try { this.onActivity(kind, payload) } catch {}
  }

  #pruneExpiredDetached() {
    if (!this.detachedTtlMs) return
    const cutoff = Date.now() - this.detachedTtlMs
    for (const [id, entry] of this.#pending) {
      if (entry.status !== 'pending' || !entry.detached) continue
      const at = Date.parse(entry.detached_at || entry.created_at || 0)
      if (Number.isFinite(at) && at < cutoff) {
        this.#clearEntryResources(entry)
        this.#pending.delete(id)
        void this.#storeAdapter.remove(id)
      }
    }
  }

  #authorized(req) {
    const match = /^Bearer\s+(.+)$/i.exec(String(req.headers.authorization || ''))
    return Boolean(match && safeEqual(match[1], this.apiKey))
  }

  #sendJson(res, status, body, extraHeaders = {}) {
    const raw = JSON.stringify(body)
    res.writeHead(status, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'content-length': Buffer.byteLength(raw),
      ...extraHeaders,
    })
    res.end(raw)
  }

  #rememberCancelled(requestId) {
    this.#cancelledIds.delete(requestId)
    this.#cancelledIds.add(requestId)
    while (this.#cancelledIds.size > MAX_CANCELLED_IDS) {
      const oldest = this.#cancelledIds.values().next().value
      this.#cancelledIds.delete(oldest)
    }
  }

  #rememberAnswered(requestId) {
    this.#answeredIds.delete(requestId)
    this.#answeredIds.add(requestId)
    while (this.#answeredIds.size > MAX_CANCELLED_IDS) {
      const oldest = this.#answeredIds.values().next().value
      this.#answeredIds.delete(oldest)
    }
  }

  #clearEntryResources(entry) {
    clearTimeout(entry.recoveryTimer)
    if (entry.timer) {
      entry.timer.cancel()
      entry.timer = null
    }
    if (entry.keepalive) {
      clearInterval(entry.keepalive)
      entry.keepalive = null
    }
    if (entry.cleanupListeners) {
      entry.cleanupListeners()
      entry.cleanupListeners = null
    }
  }

  #clearDeliveryTimer(record) {
    if (record.retryTimer) {
      clearTimeout(record.retryTimer)
      record.retryTimer = null
    }
  }

  #armEntryTimeout(entry) {
    if (entry.timer) {
      entry.timer.cancel()
      entry.timer = null
    }
    if (entry.timeoutAt == null || !Number.isFinite(entry.timeoutAt)) return
    entry.timer = armTimeout(entry.timeoutAt, () => {
      if (this.#closed) return
      if (this.#pending.get(entry.request_id) === entry && entry.status === 'pending') {
        this.#finish(entry.request_id, { error: 'timeout' })
        try { this.onCancel?.(entry.request_id, 'timeout') } catch {}
      }
    })
  }

  #detach(requestId, reason = 'client_disconnected') {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending' || entry.detached) return false
    entry.detached = true
    // Stop foreground UI only. The pending entry still owns any late reply.
    this.#emitActivity('detached', { requestId, threadId: entry.thread_id })
    this.sessions.changed()
    entry.detached_at = new Date().toISOString()
    entry.disconnect_reason = reason
    if (entry.keepalive) {
      clearInterval(entry.keepalive)
      entry.keepalive = null
    }
    if (entry.cleanupListeners) {
      entry.cleanupListeners()
      entry.cleanupListeners = null
    }
    entry.streamResponse = null
    entry.httpResponse = null
    const resolver = entry.resolveReply
    entry.resolveReply = null
    entry.replyPromise = null
    if (resolver) resolver({ detached: true, reason })
    this.telemetry?.record?.({
      stage: 'chat_detached',
      kind: 'chat',
      request_id: requestId,
      status: 'detached',
      error: reason,
    })
    void this.#storeAdapter.upsert(serializePendingRecord(entry))
    return true
  }

  async handle(req, res, pathname) {
    if (!this.#authorized(req)) {
      return this.#sendJson(res, 401, { error: { message: 'Unauthorized', type: 'authentication_error' } })
    }
    if (pathname === '/v1/models' && req.method === 'GET') {
      return this.#sendJson(res, 200, { object: 'list', data: [{ id: 'dot', object: 'model', owned_by: 'chatgpt-dot' }] })
    }
    if (pathname === '/v1/chat/completions' && req.method === 'POST') {
      return this.#chatCompletions(req, res)
    }
    const cancelId = parseCancelRoute(pathname, req.method)
    if (cancelId !== null) {
      const result = await this.cancel(cancelId, { reason: 'cancelled' })
      return this.#sendJson(res, result.ok ? 200 : 404, result)
    }
    this.#sendJson(res, 404, { error: { message: 'Not found', type: 'invalid_request_error' } })
  }

  async #readBody(req, maxBytes = this.maxBodyBytes) {
    const chunks = []
    let size = 0
    for await (const chunk of req) {
      size += chunk.length
      if (size > maxBytes) {
        throw Object.assign(new Error('Request body too large'), { statusCode: 413 })
      }
      chunks.push(chunk)
    }
    return Buffer.concat(chunks).toString('utf8')
  }

  async #chatCompletions(req, res) {
    let body
    try {
      body = JSON.parse(await this.#readBody(req))
    } catch (error) {
      const status = error.statusCode || 400
      const message = status === 413 ? 'Request body too large' : 'Invalid JSON request'
      return this.#sendJson(res, status, { error: { message, type: 'invalid_request_error' } })
    }
    if (!body || typeof body !== 'object' || Array.isArray(body) || !Array.isArray(body.messages)) {
      return this.#sendJson(res, 400, { error: { message: 'messages must be an array', type: 'invalid_request_error' } })
    }
    const origin = this.origins?.consume(body.messages)
    if (origin && this.cleanContext) {
      const before = body.messages
      body.messages = cleanAlmaTurns(before)
      body.removedContextChars = body.messages.reduce((n, msg, i) => n + (msg === before[i] ? 0 :
        messageText(before[i].content).length - messageText(msg.content).length), 0)
    } else {
      body.removedContextChars = 0
    }
    const model = typeof body.model === 'string' ? body.model : 'dot'
    const currentUserIndex = findLastUserIndex(body.messages)
    const userMessage = currentUserIndex >= 0 ? body.messages[currentUserIndex] : undefined
    const text = messageText(userMessage?.content)
    const { imageCount, otherAttachmentCount } = countMediaParts(userMessage?.content)
    const hasImages = imageCount > 0 || hasImagePart(userMessage?.content)
    if (!text.trim() && !hasImages && !(otherAttachmentCount && this.prepareAttachments)) {
      return this.#sendJson(res, 400, {
        error: { message: 'A non-empty user message or image is required', type: 'invalid_request_error' },
      })
    }
    if (this.#closed) {
      return this.#sendJson(res, 503, { error: { message: 'Alma Dot provider is shutting down', type: 'server_error' } })
    }
    const active = await this.hasActiveSubscriptions('chat')
    if (!active) {
      const answer = friendlyNoSubscription(this.publicBaseUrl)
      const id = `chatcmpl_${crypto.randomBytes(12).toString('hex')}`
      if (body.stream === true) return this.#writeImmediateStream(res, id, model, answer)
      return this.#sendJson(res, 200, completion(id, model, answer))
    }

    const requestId = `req_${crypto.randomBytes(16).toString('hex')}`
    const id = `chatcmpl_${crypto.randomBytes(12).toString('hex')}`
    const threadId = origin ?? resolveThreadId(req, body, {
      trustBodyMetadata: this.trustBodyMetadata,
      validateThreadId: this.validateThreadId,
    })

    let attachments = []
    if (this.prepareAttachments) {
      try {
        const prepared = await this.prepareAttachments({
          requestId,
          messages: body.messages,
          allowMissingImages: Boolean(text.trim()),
          threadId,
        })
        attachments = sanitizeAttachments(prepared)
        if (attachments.length < imageCount + otherAttachmentCount) {
          return this.#sendJson(res, 422, { error: { message: 'Some attachments cannot be transferred. Reattach the original files.', type: 'invalid_request_error' } })
        }
      } catch {
        return this.#sendJson(res, 500, {
          error: { message: 'Failed to prepare attachments. Use original PNG, JPEG, WebP, GIF or an inline file within the configured size limit.', type: 'server_error' },
        })
      }
    }

    if (this.#closed) {
      return this.#sendJson(res, 503, { error: { message: 'Alma Dot provider is shutting down', type: 'server_error' } })
    }

    const t0Mono = this.telemetry?.nowMono()
    this.telemetry?.markChatRequestIn({ requestId, stream: body.stream === true, t0Mono,
      contextRemoved: body.removedContextChars, textLength: text.length })
    const normalized = normalizeHistory(body.messages, {
      currentUserIndex,
      currentAttachments: attachments,
    })
    const createdAt = new Date().toISOString()
    const timeoutAt = this.replyTimeoutSec != null ? Date.now() + this.replyTimeoutSec * 1000 : null

    let resolveReply
    const replyPromise = new Promise((resolve) => { resolveReply = resolve })
    const isStream = body.stream === true
    const entry = {
      request_id: requestId,
      thread_id: threadId,
      text,
      history: normalized.history,
      omitted_system_messages: normalized.omittedSystemMessages,
      source_message_count: normalized.sourceMessageCount,
      has_images: hasImages,
      image_count: imageCount,
      attachments,
      created_at: createdAt,
      status: 'pending',
      detached: false,
      detached_at: null,
      disconnect_reason: null,
      timeoutAt,
      resolveReply,
      replyPromise,
      timer: null,
      keepalive: null,
      cleanupListeners: null,
      streamResponse: isStream ? res : null,
      httpResponse: res,
      isStream,
      completionId: id,
      model,
      progressCount: 0,
      progressPrefix: '',
      progressLines: new Set(),
      answerStarted: false,
      flow: session(),
    }

    const onDisconnect = () => {
      if (!res.writableEnded && this.#pending.get(requestId) === entry && entry.status === 'pending') {
        this.#detach(requestId, 'client_disconnected')
      }
    }
    const onError = () => {
      if (!res.writableEnded && this.#pending.get(requestId) === entry && entry.status === 'pending') {
        this.#detach(requestId, 'client_disconnected')
      }
    }
    res.once('close', onDisconnect)
    res.once('error', onError)
    entry.cleanupListeners = () => {
      res.off('close', onDisconnect)
      res.off('error', onError)
    }

    this.#pending.set(requestId, entry)
    this.#armEntryTimeout(entry)
    this.sessions.changed()
    this.#emitActivity('start', { requestId, threadId })

    // Persist before emitting the webhook so a restart or crash never loses a request Dot has already seen.
    await this.#storeAdapter.upsert(serializePendingRecord(entry))

    if (this.#closed) {
      this.#clearEntryResources(entry)
      this.#pending.delete(requestId)
      await this.#storeAdapter.remove(requestId)
      return this.#sendJson(res, 503, { error: { message: 'Alma Dot provider is shutting down', type: 'server_error' } })
    }
    if (isResponseDead(res)) {
      this.#detach(requestId, 'client_disconnected')
    }

    const continuityMeta = this.continuity
      ? await this.continuity.buildContextForTurn({ threadId, historyLength: normalized.history.length }).catch(() => null)
      : null

    const event = buildChatEvent({
      requestId,
      threadId,
      threadTitle: continuityMeta?.thread_title,
      isBotDm: Boolean(continuityMeta?.is_bot_dm),
      crossThreadContext: continuityMeta?.cross_thread_context || '',
      text,
      history: normalized.history,
      attachments,
      hasImages,
      imageCount,
      omittedSystemMessages: normalized.omittedSystemMessages,
      createdAt,
    })

    const dispatchWebhook = () => {
      if (this.#closed || !this.#pending.has(requestId)) return
      void Promise.resolve()
        .then(() => this.publishEvent(event, { t0Mono, stableEventId: 'evt_' + requestId }))
        .then((results) => {
          if (Array.isArray(results) && (results.length === 0 || results.every((r) => !r?.ok))) {
            this.#finish(requestId, { error: 'webhook_delivery_failed' })
            return
          }
          if (!this.#closed && this.#pending.get(requestId) === entry && entry.status === 'pending') {
            entry.webhookConfirmed = true
            if (entry.flow.phase === 'queued') {
              entry.flow.phase = 'accepted'
              this.sessions.changed()
            }
            this.#emitActivity('accepted', { requestId, threadId })
            void this.#storeAdapter.upsert(serializePendingRecord(entry)).catch(() => {})
          }
        })
        .catch(() => {
          this.#finish(requestId, { error: 'webhook_delivery_failed' })
        })
    }

    if (isStream) {
      if (!entry.detached && !isResponseDead(res)) {
        res.writeHead(200, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache, no-transform',
          connection: 'keep-alive',
          'x-accel-buffering': 'no',
          'x-alma-request-id': requestId,
        })
        res.flushHeaders?.()
        const keepalive = setInterval(() => {
          if (entry.detached || entry.status !== 'pending') return
          if (!safeWrite(res, ': keepalive\n\n')) {
            this.#detach(requestId, 'client_disconnected')
          }
        }, this.keepaliveIntervalMs)
        keepalive.unref?.()
        entry.keepalive = keepalive
      }
      dispatchWebhook()
      const result = await replyPromise
      if (entry.keepalive) {
        clearInterval(entry.keepalive)
        entry.keepalive = null
      }
      if (result.detached || result.written || res.destroyed || res.writableEnded) return
      const needsErrorSep = entry.progressPrefix ? entry.answerStarted : entry.flow.parts.length > 0
      const output = result.error ? (needsErrorSep ? '\n\n' : '') + friendlyErrorText(result.error) : result.text
      safeWrite(res, sseChunk(id, model, output))
      safeWrite(res, sseChunk(id, model, null, 'stop'))
      try { res.end('data: [DONE]\n\n') } catch {}
      return
    }

    dispatchWebhook()
    const result = await replyPromise
    if (result.detached || result.written || res.destroyed || res.writableEnded) return
    if (result.error) {
      return this.#sendJson(res, 200, completion(id, model, friendlyErrorText(result.error)), { 'x-alma-request-id': requestId })
    }
    this.#sendJson(res, 200, completion(id, model, result.text), { 'x-alma-request-id': requestId })
  }

  #writeImmediateStream(res, id, model, text) {
    res.writeHead(200, {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      connection: 'keep-alive',
      'x-accel-buffering': 'no',
    })
    res.write(sseChunk(id, model, text))
    res.write(sseChunk(id, model, null, 'stop'))
    res.end('data: [DONE]\n\n')
  }

  #finish(requestId, result, { persistRemove = true } = {}) {
    const entry = this.#pending.get(requestId)
    if (!entry || (entry.status !== 'pending' && entry.status !== 'delivering')) return false
    if (result.text) this.#rememberAnswered(requestId)
    const status = result.status || (result.error === 'cancelled' ? 'cancelled' : result.error ? 'failed' : 'replied')
    entry.status = status
    this.#clearEntryResources(entry)
    this.#pending.delete(requestId)
    this.sessions.finish(entry, status, entry.receipt)
    this.#emitActivity('finish', { requestId, threadId: entry.thread_id, status })
    if (status === 'replied' && this.continuity && result.text) {
      void this.continuity.recordExchange({
        threadId: entry.thread_id,
        userText: entry.text,
        assistantText: result.text,
        kind: 'chat',
      })
    }
    if (persistRemove) {
      void this.#storeAdapter.remove(requestId)
    }
    this.telemetry?.markFinished({
      requestId,
      status: entry.status,
      error: result.error,
      progressCount: entry.progressCount,
    })
    const resolver = entry.resolveReply
    entry.resolveReply = null
    entry.replyPromise = null
    if (resolver) resolver(result)
    return true
  }

  #scheduleDeliveryRetry(record, delayMs) {
    this.#clearDeliveryTimer(record)
    if (this.#closed) return
    record.next_retry_at = Date.now() + delayMs
    record.retryTimer = setTimeout(() => {
      record.retryTimer = null
      if (this.#closed) return
      void this.#attemptDelivery(record.request_id)
    }, delayMs)
    record.retryTimer.unref?.()
  }

  async #attemptDelivery(requestId) {
    const record = this.#deliveries.get(requestId)
    if (!record) return { delivered: false, delivery: 'not_found', reason: 'delivery_not_found' }
    if (!isTrustedThreadId(record.thread_id, this.validateThreadId)) {
      record.status = 'missing_thread_id'
      record.last_delivery_error = 'missing_thread_id'
      record.next_retry_at = null
      this.#clearDeliveryTimer(record)
      await this.#storeAdapter.upsert(serializeDeliveryRecord(record))
      return { delivered: false, delivery: 'missing_thread_id', reason: 'missing_thread_id' }
    }
    if (!this.deliverReply) {
      record.status = 'delivery_pending'
      record.last_delivery_error = 'no_delivery_callback'
      record.next_retry_at = null
      this.#clearDeliveryTimer(record)
      await this.#storeAdapter.upsert(serializeDeliveryRecord(record))
      return { delivered: false, delivery: 'pending_callback', reason: 'no_delivery_callback' }
    }
    if (this.#inFlightDeliveries.has(requestId)) {
      return { delivered: false, delivery: 'in_flight' }
    }

    this.#clearDeliveryTimer(record)
    this.#inFlightDeliveries.add(requestId)
    record.delivery_attempts = (record.delivery_attempts || 0) + 1
    let deliveryError = null
    let result
    try {
      result = await this.deliverReply({
        request_id: record.request_id,
        thread_id: record.thread_id,
        text: record.reply_text,
      })
      if (!isDeliverySuccess(result)) {
        deliveryError = errorMessageOf(null, result)
      }
    } catch (error) {
      deliveryError = errorMessageOf(error, null)
    } finally {
      this.#inFlightDeliveries.delete(requestId)
    }

    // If explicitly cancelled while deliverReply was in flight, do not restore or retry it.
    if (this.#cancelledIds.has(requestId) || this.#deliveries.get(requestId) !== record) {
      return { delivered: !deliveryError, delivery: deliveryError ? 'cancelled' : 'delivered' }
    }

    if (!deliveryError) {
      this.#clearDeliveryTimer(record)
      this.#deliveries.delete(requestId)
      this.sessions.changed()
      await this.#storeAdapter.remove(requestId)
      this.telemetry?.record?.({
        stage: 'detached_reply_delivered',
        kind: 'chat',
        request_id: requestId,
        status: 'delivered',
        sequence: record.delivery_attempts,
      })
      return { delivered: true, delivery: 'delivered', attempts: record.delivery_attempts }
    }

    record.last_delivery_error = deliveryError
    if (record.delivery_attempts >= this.deliveryMaxAttempts) {
      record.status = 'delivery_failed'
      this.sessions.changed()
      record.next_retry_at = null
      this.#clearDeliveryTimer(record)
      await this.#storeAdapter.upsert(serializeDeliveryRecord(record))
      this.telemetry?.record?.({
        stage: 'detached_reply_failed',
        kind: 'chat',
        request_id: requestId,
        status: 'delivery_failed',
        error: deliveryError,
        sequence: record.delivery_attempts,
      })
      return {
        delivered: false,
        delivery: 'failed',
        reason: 'delivery_failed',
        error: deliveryError,
        attempts: record.delivery_attempts,
      }
    }

    record.status = 'delivery_pending'
    const delayMs = computeRetryDelayMs(record.delivery_attempts, this.deliveryRetryBaseMs, this.deliveryRetryMaxMs)
    if (!this.#closed) {
      this.#scheduleDeliveryRetry(record, delayMs)
    } else {
      record.next_retry_at = Date.now() + delayMs
    }
    await this.#storeAdapter.upsert(serializeDeliveryRecord(record))
    return {
      delivered: false,
      delivery: 'retrying',
      error: deliveryError,
      attempts: record.delivery_attempts,
      next_retry_ms: delayMs,
    }
  }

  async #routeDetachedReply(entry, output) {
    const requestId = entry.request_id
    const threadId = isTrustedThreadId(entry.thread_id, this.validateThreadId) ? entry.thread_id : undefined
    const repliedAt = new Date().toISOString()
    const record = {
      request_id: requestId,
      thread_id: threadId,
      status: threadId ? 'delivery_pending' : 'missing_thread_id',
      detached: true,
      reply_text: output,
      delivery_attempts: 0,
      last_delivery_error: threadId ? null : 'missing_thread_id',
      next_retry_at: null,
      created_at: entry.created_at,
      replied_at: repliedAt,
      detached_at: entry.detached_at || repliedAt,
      retryTimer: null,
    }

    // Move atomically from #pending -> #deliveries before any await to prevent duplicate dot_reply acceptance.
    this.#deliveries.set(requestId, record)
    this.#finish(requestId, { text: output, detached: true }, { persistRemove: false })
    await this.#storeAdapter.upsert(serializeDeliveryRecord(record))

    const outcome = await this.#attemptDelivery(requestId)
    return {
      ok: true,
      request_id: requestId,
      detached: true,
      ...outcome,
    }
  }

  async #writeStreamText(entry, text) {
    if (!text) return true
    const res = entry.streamResponse || entry.httpResponse
    if (isResponseDead(res)) return false
    const slices = this.smoothStream ? sliceForSmoothStream(text) : [text]
    for (let i = 0; i < slices.length; i++) {
      if (isResponseDead(res)) return false
      if (!safeWrite(res, sseChunk(entry.completionId, entry.model, slices[i]))) return false
      if (i + 1 < slices.length) {
        await new Promise((r) => { const t = setTimeout(r, 12); t.unref?.() })
      }
    }
    return true
  }

  async #tryWriteConnectedReply(entry, output, streamSuffix) {
    const res = entry.httpResponse
    if (isResponseDead(res)) return false
    if (entry.isStream) {
      try {
        if (!res.headersSent) {
          res.writeHead(200, {
            'content-type': 'text/event-stream; charset=utf-8',
            'cache-control': 'no-cache, no-transform',
            connection: 'keep-alive',
            'x-accel-buffering': 'no',
            'x-alma-request-id': entry.request_id,
          })
          res.flushHeaders?.()
        }
        if (streamSuffix) {
          const ok = await this.#writeStreamText(entry, streamSuffix)
          if (!ok) return false
        }
        if (isResponseDead(res)) return false
        res.write(sseChunk(entry.completionId, entry.model, null, 'stop'))
        res.end('data: [DONE]\n\n')
        return true
      } catch {
        return false
      }
    }
    try {
      this.#sendJson(res, 200, completion(entry.completionId, entry.model, output), { 'x-alma-request-id': entry.request_id })
      return true
    } catch {
      return false
    }
  }

  #recoverUnconfirmed(entry, attempt = 0) {
    const id = entry.request_id
    if (this.#closed || this.#pending.get(id) !== entry || entry.webhookConfirmed) return
    const event = buildChatEvent({
      requestId: id, threadId: entry.thread_id, text: entry.text, history: entry.history,
      attachments: entry.attachments, createdAt: entry.created_at, hasImages: entry.has_images,
      imageCount: entry.image_count, omittedSystemMessages: entry.omitted_system_messages,
    })
    const retry = () => {
      if (this.#closed || this.#pending.get(id) !== entry) return
      entry.recoveryTimer = setTimeout(() => this.#recoverUnconfirmed(entry, attempt + 1),
        Math.min(60000, 2000 * 2 ** Math.min(attempt, 5)))
      entry.recoveryTimer.unref?.()
    }
    Promise.resolve().then(() => this.publishEvent(event, { stableEventId: 'evt_' + id })).then(results => {
      if (this.#closed || this.#pending.get(id) !== entry || entry.status !== 'pending') return
      if (Array.isArray(results) && !results.some(x => x.ok)) {
        if (!results.length || results.every(x => x.status === 410)) return
        retry()
        return
      }
      entry.webhookConfirmed = true
      if (entry.flow.phase === 'queued') entry.flow.phase = 'accepted'
      this.sessions.changed()
      void this.#storeAdapter.upsert(serializePendingRecord(entry)).catch(() => {})
    }, retry)
  }

  async restore({ deferDelivery = false } = {}) {
    if (!this.#storeAdapter.enabled) {
      return {
        restored_pending: 0,
        restored_deliveries: 0,
        delivered: 0,
        retrying: 0,
        failed_deliveries: 0,
        missing_thread: 0,
        expired_pending: 0,
        skipped: 0,
      }
    }
    const records = await this.#storeAdapter.loadAll()
    const stats = {
      restored_pending: 0,
      restored_deliveries: 0,
      delivered: 0,
      retrying: 0,
      failed_deliveries: 0,
      missing_thread: 0,
      expired_pending: 0,
      skipped: 0,
    }

    const deliveryIdsToAttempt = []

    for (const raw of records) {
      if (!raw || typeof raw !== 'object' || !isSafeRequestId(raw.request_id)) {
        stats.skipped++
        continue
      }
      const requestId = raw.request_id
      if (this.#cancelledIds.has(requestId)) {
        await this.#storeAdapter.remove(requestId)
        continue
      }
      if (this.#pending.has(requestId) || this.#deliveries.has(requestId)) continue

      if (raw.status === 'pending') {
        // A quick follow-up request already handed off via steering_required must never
        // be treated as an unpublished webhook after restart (prevents duplicate side effects).
        if (raw.handoff_mode === 'steer_hold') {
          await this.#storeAdapter.remove(requestId)
          stats.expired_pending++
          continue
        }
        const timeoutAt = typeof raw.timeout_at === 'number' && Number.isFinite(raw.timeout_at)
          ? raw.timeout_at
          : this.replyTimeoutSec != null
            ? Date.now() + this.replyTimeoutSec * 1000
            : null
        if (timeoutAt != null && timeoutAt <= Date.now()) {
          await this.#storeAdapter.remove(requestId)
          stats.expired_pending++
          continue
        }
        if (this.detachedTtlMs > 0 && raw.detached) {
          const detachedAtMs = Date.parse(raw.detached_at || raw.created_at || 0)
          if (Number.isFinite(detachedAtMs) && Date.now() - detachedAtMs > this.detachedTtlMs) {
            await this.#storeAdapter.remove(requestId)
            stats.expired_pending++
            continue
          }
        }
        const safeThreadId = isTrustedThreadId(raw.thread_id, this.validateThreadId) ? raw.thread_id : undefined
        const entry = {
          request_id: requestId,
          webhookConfirmed: raw.webhook_confirmed !== false,
          flow: session(raw.flow ?? { phase: raw.webhook_confirmed === false ? 'queued' : 'accepted' }),
          thread_id: safeThreadId,
          text: typeof raw.text === 'string' ? raw.text : '',
          history: Array.isArray(raw.history) ? raw.history : [],
          omitted_system_messages: Number.isInteger(raw.omitted_system_messages) ? raw.omitted_system_messages : 0,
          source_message_count: Number.isInteger(raw.source_message_count) ? raw.source_message_count : undefined,
          has_images: Boolean(raw.has_images),
          image_count: Number.isInteger(raw.image_count) ? raw.image_count : 0,
          attachments: sanitizeAttachments(raw.attachments),
          created_at: typeof raw.created_at === 'string' ? raw.created_at : new Date().toISOString(),
          status: 'pending',
          detached: true,
          detached_at: typeof raw.detached_at === 'string' ? raw.detached_at : new Date().toISOString(),
          disconnect_reason: typeof raw.disconnect_reason === 'string' ? raw.disconnect_reason : 'server_restart',
          timeoutAt,
          resolveReply: null,
          replyPromise: null,
          timer: null,
          keepalive: null,
          cleanupListeners: null,
          streamResponse: null,
          httpResponse: null,
          isStream: false,
          completionId: typeof raw.completion_id === 'string' ? raw.completion_id : `chatcmpl_${crypto.randomBytes(12).toString('hex')}`,
          model: typeof raw.model === 'string' ? raw.model : 'dot',
          progressCount: Number.isInteger(raw.progress_count) ? raw.progress_count : 0,
          progressPrefix: '',
          progressLines: new Set(),
          answerStarted: false,
        }
        this.#pending.set(requestId, entry)
        this.#armEntryTimeout(entry)
        this.#recoverUnconfirmed(entry)
        stats.restored_pending++
        continue
      }

      if (raw.status === 'delivery_pending' || raw.status === 'delivery_failed' || raw.status === 'missing_thread_id') {
        const replyText = typeof raw.reply_text === 'string' ? raw.reply_text : ''
        const safeThreadId = isTrustedThreadId(raw.thread_id, this.validateThreadId) ? raw.thread_id : undefined
        const record = {
          request_id: requestId,
          thread_id: safeThreadId,
          status: !safeThreadId ? 'missing_thread_id' : raw.status,
          detached: true,
          reply_text: replyText,
          delivery_attempts: Number.isInteger(raw.delivery_attempts) && raw.delivery_attempts >= 0 ? raw.delivery_attempts : 0,
          last_delivery_error: typeof raw.last_delivery_error === 'string' ? raw.last_delivery_error : null,
          next_retry_at: typeof raw.next_retry_at === 'number' && Number.isFinite(raw.next_retry_at) ? raw.next_retry_at : null,
          created_at: typeof raw.created_at === 'string' ? raw.created_at : new Date().toISOString(),
          replied_at: typeof raw.replied_at === 'string' ? raw.replied_at : new Date().toISOString(),
          detached_at: typeof raw.detached_at === 'string' ? raw.detached_at : undefined,
          retryTimer: null,
        }
        this.#deliveries.set(requestId, record)
        stats.restored_deliveries++
        if (!safeThreadId) {
          stats.missing_thread++
        } else if (record.status === 'delivery_failed') {
          stats.failed_deliveries++
        } else if (this.deliverReply) {
          deliveryIdsToAttempt.push(requestId)
        }
        continue
      }

      stats.skipped++
    }

    for (const requestId of deliveryIdsToAttempt) {
      if (this.#closed) break
      if (deferDelivery) {
        const timer = setTimeout(() => { if (!this.#closed) void this.#attemptDelivery(requestId).catch(() => {}) }, 0)
        timer.unref?.()
        continue
      }
      const outcome = await this.#attemptDelivery(requestId)
      if (outcome.delivered) stats.delivered++
      else if (outcome.delivery === 'retrying') stats.retrying++
      else if (outcome.delivery === 'failed') stats.failed_deliveries++
      else if (outcome.delivery === 'missing_thread_id') stats.missing_thread++
    }

    return stats
  }

  readInbox() {
    this.#pruneExpiredDetached()
    return [...this.#pending.values()]
      .filter((entry) => entry.status === 'pending' && !this.isManagedSteerLocal?.(entry.request_id))
      .map((entry) => buildInboxSummary(entry))
  }

  readInboxPage(args = {}) {
    const params = args && typeof args === 'object' && !Array.isArray(args) ? args : {}
    if (params.request_id !== undefined) {
      if (!isSafeRequestId(params.request_id)) {
        return { ok: false, found: false, reason: 'invalid_request_id' }
      }
      if (this.isManagedSteerLocal?.(params.request_id)) {
        return { ok: false, found: false, reason: 'request_not_found', request_id: params.request_id }
      }
      const paging = parsePaginationArgs(params, DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT)
      if (!paging.ok) return { ok: false, found: false, reason: paging.reason }
      const entry = this.#pending.get(params.request_id)
      if (!entry || entry.status !== 'pending') {
        const reason = this.#cancelledIds.has(params.request_id)
          ? 'request_cancelled'
          : this.#deliveries.has(params.request_id)
            ? 'already_replied'
            : 'request_not_found'
        return { ok: false, found: false, reason, request_id: params.request_id }
      }
      return { ...readInboxEntryPage(entry, paging), phase: entry.flow.phase,
        next_sequence: entry.flow.parts.length + 1, ...direction(entry.flow) }
    }

    const paging = parsePaginationArgs(params, DEFAULT_INBOX_LIST_LIMIT, MAX_INBOX_LIST_LIMIT)
    if (!paging.ok) return { ok: false, reason: paging.reason }
    const all = this.readInbox()
    const slice = all.slice(paging.offset, paging.offset + paging.limit)
    const nextOffset = paging.offset + slice.length < all.length ? paging.offset + slice.length : null
    return {
      ok: true,
      pending: slice,
      total: all.length,
      offset: paging.offset,
      limit: paging.limit,
      has_more: nextOffset !== null,
      next_offset: nextOffset,
      truncated: nextOffset !== null,
    }
  }

  listPendingDeliveries() {
    return [...this.#deliveries.values()].map((record) => ({
      request_id: record.request_id,
      ...(record.thread_id ? { thread_id: record.thread_id } : {}),
      status: record.status,
      text: record.reply_text,
      delivery_attempts: record.delivery_attempts || 0,
      last_delivery_error: record.last_delivery_error || null,
      next_retry_at: record.next_retry_at ?? null,
      created_at: record.created_at,
      replied_at: record.replied_at,
    }))
  }

  async retryDelivery(requestId) {
    if (!isSafeRequestId(requestId)) return { ok: false, reason: 'invalid_request_id' }
    const record = this.#deliveries.get(requestId)
    if (!record) return { ok: false, reason: 'delivery_not_found', request_id: requestId }
    if (!isTrustedThreadId(record.thread_id, this.validateThreadId)) {
      return { ok: false, request_id: requestId, delivery: 'missing_thread_id', reason: 'missing_thread_id' }
    }
    if (!this.deliverReply) {
      return { ok: false, request_id: requestId, delivery: 'pending_callback', reason: 'no_delivery_callback' }
    }
    // Reset attempt budget only when caller explicitly invokes retry on a previously exhausted delivery.
    if (record.status === 'delivery_failed') {
      record.delivery_attempts = 0
      record.status = 'delivery_pending'
    }
    const outcome = await this.#attemptDelivery(requestId)
    return { ok: true, request_id: requestId, ...outcome }
  }

  chatStatus() {
    return this.sessions.list(this.#pending.values()).map(item => {
      const overlaid = this.overlaySessionStatus ? this.overlaySessionStatus(item) : item
      const record = this.#deliveries.get(item.request_id)
      return record ? { ...overlaid, delivery: record.status } : overlaid
    })
  }

  async control({ request_id: id, thread_id: thread, action, text, steer_version: version }) {
    if (this.onControl) {
      const intercepted = await this.onControl({ request_id: id, thread_id: thread, action, text, steer_version: version })
      if (intercepted) return intercepted
    }
    const entry = this.#pending.get(id)
    if (!entry || !entry.thread_id || entry.thread_id !== thread) return { ok: false, reason: 'target_unavailable' }
    if (action === 'cancel') return this.cancel(id)
    if (action !== 'steer') return { ok: false, reason: 'unknown_action' }
    const result = queueSteer(entry.flow, text, version)
    if (!result.ok) return result
    this.sessions.changed()
    this.#emitActivity('status', { requestId: id, threadId: entry.thread_id, label: '已记录你的补充要求，正转告云端…' })
    await this.#storeAdapter.upsert(serializePendingRecord(entry))
    return result
  }

  // Native host chat-box steering entry point: queue a mid-turn follow-up for the
  // sole active connected request on `threadId` without needing a manual steer_version.
  async steerByThread(threadId, text) {
    if (!isTrustedThreadId(threadId, this.validateThreadId)) return { ok: false, reason: 'invalid_thread' }
    const active = [...this.#pending.values()].filter((e) => e.status === 'pending' && !e.detached && e.thread_id === threadId)
    if (active.length !== 1) return { ok: false, reason: active.length ? 'ambiguous_active_request' : 'no_active_request' }
    const entry = active[0]
    let result
    if (this.onControl) {
      const overlaid = this.overlaySessionStatus ? this.overlaySessionStatus(this.sessions.snapshot(entry)) : this.sessions.snapshot(entry)
      result = await this.onControl({ request_id: entry.request_id, thread_id: threadId, action: 'steer', text, steer_version: overlaid.steer_version })
    }
    if (!result) result = queueSteer(entry.flow, text, entry.flow.steers.length)
    if (!result.ok) return result
    this.sessions.changed()
    const label = '已收到你的补充要求，正转告云端…'
    this.#emitActivity('status', { requestId: entry.request_id, threadId, label })
    await this.#storeAdapter.upsert(serializePendingRecord(entry))
    return { ...result, request_id: entry.request_id }
  }

  // Record a local status label (e.g. from MCP tool telemetry) for session/status-bar
  // tracking without fabricating reasoning or injecting text into the chat body.
  emitLiveStatus(requestId, label) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending' || entry.detached || !entry.streamResponse || isResponseDead(entry.streamResponse)) return false
    const clean = String(label || '').trim().slice(0, 120)
    if (!clean) return false
    entry.flow.progress = clean
    this.sessions.changed()
    return true
  }

  progress(requestId, text, { phase = 'running', steer_version } = {}) {
    if (this.#cancelledIds.has(requestId)) return { ok: false, reason: 'request_cancelled' }
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return { ok: false, reason: 'request_not_pending' }
    if (!['running', 'needs_input'].includes(phase)) return { ok: false, reason: 'invalid_phase' }
    const progress = String(text || '').replace(/\r\n/g, '\n').trim().slice(0, 1000)
    if (!progress) return { ok: false, reason: 'empty_progress' }
    const gate = checkVersion(entry.flow, steer_version)
    if (gate) return gate
    entry.flow.acknowledged = entry.flow.steers.length
    entry.flow.progress = progress
    entry.flow.phase = phase
    entry.progressCount++
    this.sessions.changed()
    this.#emitActivity(phase === 'needs_input' ? 'needs_input' : 'progress', {
      requestId, threadId: entry.thread_id, label: progress, phase,
    })
    this.telemetry?.markProgress({ requestId, sequence: entry.progressCount })
    const stream = entry.streamResponse
    // Stream dot_progress as natural body paragraphs only before formal body chunks start.
    if (!entry.detached && stream && !isResponseDead(stream) && entry.flow.parts.length === 0) {
      if (!entry.progressLines.has(progress) && entry.progressPrefix.length + progress.length + 2 <= MAX_REPLY_LENGTH) {
        const segment = `${progress}\n\n`
        if (safeWrite(stream, sseChunk(entry.completionId, entry.model, segment))) {
          entry.progressLines.add(progress)
          entry.progressPrefix += segment
        } else {
          this.#detach(requestId, 'client_disconnected')
        }
      }
    }
    const sequence = entry.progressCount
    void this.#storeAdapter.upsert(serializePendingRecord(entry)).catch(() => {})
    return { ok: true, request_id: requestId, sequence, ...direction(entry.flow), ...(entry.detached ? { detached: true } : {}) }
  }

  async chunk({ request_id: id, sequence, text = '', mode = 'append', steer_version }) {
    if (!Number.isSafeInteger(sequence) || sequence < 1 || sequence > MAX_PARTS ||
        !['append', 'final', 'abort'].includes(mode) || typeof text !== 'string' ||
        text.length > MAX_REPLY_LENGTH || (mode === 'append' && !text) || (mode === 'abort' && text)) {
      return { ok: false, reason: 'invalid_chunk' }
    }
    const key = receiptKey(sequence, mode, text)
    const entry = this.#pending.get(id)
    const duplicate = { ok: true, request_id: id, sequence, duplicate: true }
    if (!entry) {
      if (this.sessions.duplicate(id, key)) return duplicate
      return { ok: false, reason: this.#cancelledIds.has(id) ? 'request_cancelled' : 'request_not_pending' }
    }
    if (entry.status === 'delivering') {
      return entry.receipt === key ? duplicate : { ok: false, reason: 'request_not_pending' }
    }
    const flow = entry.flow
    const next = flow.parts.length + 1
    const gate = checkVersion(flow, steer_version)
    if (gate) return { ...gate, next_sequence: next }
    if (sequence < next && mode === 'append' && flow.parts[sequence - 1] === text) {
      return { ...duplicate, next_sequence: next }
    }
    if (sequence !== next) return { ok: false, reason: 'sequence_conflict', next_sequence: next }
    if (mode === 'abort') {
      entry.receipt = key
      return this.cancel(id)
    }
    const output = flow.parts.join('') + text
    if (output.length > MAX_REPLY_LENGTH) return { ok: false, reason: 'reply_too_long' }
    if (mode === 'final') {
      if (!output.trim()) return { ok: false, reason: 'empty_reply' }
      entry.receipt = key
      return this.reply(id, output, { steer_version, exact: true })
    }
    if (sequence === MAX_PARTS) return { ok: false, reason: 'final_required' }
    flow.acknowledged = flow.steers.length
    flow.phase = 'running'
    flow.parts.push(text)
    this.sessions.changed()
    if (!entry.detached && entry.isStream) {
      if (sequence === 1) {
        this.telemetry?.markFirstBody?.(id)
        this.#emitActivity('first_body', { requestId: id, threadId: entry.thread_id })
      }
      const streamText = streamDelta(entry, output, text, false)
      if (!(await this.#writeStreamText(entry, streamText))) {
        this.#detach(id)
      }
    }
    await this.#storeAdapter.upsert(serializePendingRecord(entry))
    return { ok: true, request_id: id, sequence, next_sequence: next + 1, ...direction(flow) }
  }

  async reply(requestId, text, { steer_version, exact = false } = {}) {
    if (this.#cancelledIds.has(requestId)) return { ok: false, reason: 'request_cancelled' }
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') {
      // Idempotent re-send: an upstream that timed out and retries the same
      // dot_reply must neither write a second copy nor open a hold window.
      // ok stays false (the request is no longer pending and existing
      // callers already handle that shape), while idempotent_duplicate
      // marks this specific case safe: the first accepted reply already
      // streamed / queued the answer to Alma exactly once, so the relay
      // wrapper treats it as a successful no-op instead of an error.
      if (this.#deliveries.has(requestId)) return { ok: false, request_id: requestId, reason: 'already_replied', duplicate: true, idempotent_duplicate: true }
      if (this.#answeredIds?.has(requestId)) return { ok: false, request_id: requestId, reason: 'already_replied', duplicate: true, idempotent_duplicate: true }
      return { ok: false, reason: 'request_not_pending' }
    }
    const gate = checkVersion(entry.flow, steer_version)
    if (gate) return gate
    const prefix = entry.flow.parts.join('')
    const output = (prefix || exact) ? String(text || '') : String(text || '').trim()
    if (!output.startsWith(prefix)) return { ok: false, reason: 'prefix_mismatch', next_sequence: entry.flow.parts.length + 1 }
    if (!output.trim()) return { ok: false, reason: 'empty_reply' }
    if (output.length > MAX_REPLY_LENGTH) return { ok: false, reason: 'reply_too_long' }

    entry.flow.acknowledged = entry.flow.steers.length
    if (entry.detached) {
      return this.#routeDetachedReply(entry, output)
    }

    // Reserve this entry synchronously before any async smooth-stream ticks so concurrent
    // duplicate final calls cannot pass through and race on the same SSE response.
    entry.status = 'delivering'
    this.telemetry?.markFirstBody?.(requestId)
    this.#emitActivity('first_body', { requestId, threadId: entry.thread_id })
    const res = entry.httpResponse
    const rawSuffix = output.slice(prefix.length)
    const streamSuffix = entry.isStream ? streamDelta(entry, output, rawSuffix, true) : rawSuffix
    const fastSync = !entry.isStream || !this.smoothStream || !streamSuffix || streamSuffix.length <= 80
    let wrote = false
    if (fastSync) {
      if (!isResponseDead(res)) {
        if (entry.isStream) {
          try {
            if (!res.headersSent) {
              res.writeHead(200, {
                'content-type': 'text/event-stream; charset=utf-8',
                'cache-control': 'no-cache, no-transform',
                connection: 'keep-alive',
                'x-accel-buffering': 'no',
                'x-alma-request-id': entry.request_id,
              })
              res.flushHeaders?.()
            }
            if (streamSuffix) res.write(sseChunk(entry.completionId, entry.model, streamSuffix))
            res.write(sseChunk(entry.completionId, entry.model, null, 'stop'))
            res.end('data: [DONE]\n\n')
            wrote = true
          } catch { wrote = false }
        } else {
          try {
            this.#sendJson(res, 200, completion(entry.completionId, entry.model, output), { 'x-alma-request-id': entry.request_id })
            wrote = true
          } catch { wrote = false }
        }
      }
    } else {
      wrote = await this.#tryWriteConnectedReply(entry, output, streamSuffix)
    }
    if (wrote) {
      this.#finish(requestId, { text: output, written: true })
      return { ok: true, request_id: requestId, thread_id: entry.thread_id }
    }

    // Response socket dropped right before/during write: preserve reply and deliver detached.
    entry.status = 'pending'
    entry.detached = true
    entry.detached_at = new Date().toISOString()
    entry.disconnect_reason = 'client_disconnected'
    return this.#routeDetachedReply(entry, output)
  }

  async cancel(requestId, reasonOrOptions = 'cancelled') {
    if (!isSafeRequestId(requestId)) return { ok: false, reason: 'invalid_request_id' }
    const reason = typeof reasonOrOptions === 'string'
      ? reasonOrOptions
      : typeof reasonOrOptions?.reason === 'string'
        ? reasonOrOptions.reason
        : 'cancelled'

    const entry = this.#pending.get(requestId)
    if (entry && entry.status === 'pending') {
      this.#rememberCancelled(requestId)
      this.#finish(requestId, { error: 'cancelled', status: 'cancelled', cancel_reason: reason })
      try { this.onCancel?.(requestId) } catch {}
      await this.#storeAdapter.flush()
      return { ok: true, request_id: requestId, status: 'cancelled', reason }
    }

    const delivery = this.#deliveries.get(requestId)
    if (delivery) {
      this.#rememberCancelled(requestId)
      this.#clearDeliveryTimer(delivery)
      this.#deliveries.delete(requestId)
      await this.#storeAdapter.remove(requestId)
      this.telemetry?.record?.({
        stage: 'detached_reply_cancelled',
        kind: 'chat',
        request_id: requestId,
        status: 'cancelled',
        error: reason,
      })
      return { ok: true, request_id: requestId, status: 'cancelled', had_reply: true, reason }
    }

    if (this.#cancelledIds.has(requestId)) {
      return { ok: true, request_id: requestId, status: 'cancelled', already_cancelled: true }
    }
    return { ok: false, reason: 'request_not_pending', request_id: requestId }
  }

  pendingCount() {
    return this.#pending.size
  }

  isPending(requestId) {
    const entry = this.#pending.get(requestId)
    return Boolean(entry && entry.status === 'pending')
  }

  pendingCountForThread(threadId) {
    if (!threadId) return 0
    let count = 0
    for (const entry of this.#pending.values()) {
      if (entry.status === 'pending' && entry.thread_id === threadId) count++
    }
    return count
  }

  getPendingMeta(requestId) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return null
    return {
      request_id: entry.request_id,
      thread_id: entry.thread_id,
      isStream: Boolean(entry.isStream),
      text: entry.text,
      history: entry.history,
      partsCount: entry.flow.parts.length,
      partsPrefix: entry.flow.parts.join(''),
      progressPrefix: entry.progressPrefix || '',
      flow: { steers: entry.flow.steers.slice(), acknowledged: entry.flow.acknowledged },
    }
  }

  async commitSteerHandoff(requestId) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return false
    entry.webhookConfirmed = true
    entry.handoffMode = 'steer_hold'
    await this.#storeAdapter.upsert(serializePendingRecord(entry))
    return this.#pending.get(requestId) === entry && entry.status === 'pending'
  }

  async revertSteerHandoff(requestId) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return false
    entry.webhookConfirmed = false
    entry.handoffMode = null
    await this.#storeAdapter.upsert(serializePendingRecord(entry))
    return true
  }

  async fail(requestId, errorCode = 'followup_unconfirmed') {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return false
    this.#finish(requestId, { error: errorCode, status: 'failed' })
    await this.#storeAdapter.flush()
    return true
  }

  async flush() {
    await this.#storeAdapter.flush()
  }

  close() {
    this.#closed = true
    const persist = this.#storeAdapter.enabled
    for (const id of [...this.#pending.keys()]) {
      const entry = this.#pending.get(id)
      if (!entry) continue
      if (persist) {
        // Keep persisted pending chats in StateStore for restore() after restart; release sockets & timers now.
        this.#clearEntryResources(entry)
        this.#pending.delete(id)
        const resolver = entry.resolveReply
        entry.resolveReply = null
        entry.replyPromise = null
        if (resolver) resolver({ error: 'provider_shutdown' })
      } else {
        this.#finish(id, { error: 'provider_shutdown' }, { persistRemove: false })
      }
    }
    for (const record of this.#deliveries.values()) {
      this.#clearDeliveryTimer(record)
    }
    if (persist) {
      this.#deliveries.clear()
    }
    return this.#storeAdapter.flush()
  }
}

export { DEFAULT_MAX_BODY_BYTES, DOT_READ_INBOX_SCHEMA, friendlyNoSubscription, safeEqual }
