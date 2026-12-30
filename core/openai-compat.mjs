import crypto from 'node:crypto'

function safeEqual(a, b) {
  const aa = Buffer.from(String(a))
  const bb = Buffer.from(String(b))
  return aa.length === bb.length && crypto.timingSafeEqual(aa, bb)
}
function messageText(value) {
  if (typeof value === 'string') return value
  if (Array.isArray(value)) return value.map((item) => typeof item?.text === 'string' ? item.text : '').filter(Boolean).join('\n')
  return ''
}
function completion(id, model, text) {
  return { id, object: 'chat.completion', created: Math.floor(Date.now() / 1000), model, choices: [{ index: 0, message: { role: 'assistant', content: text }, finish_reason: 'stop' }] }
}
function sseChunk(id, model, content, finishReason = null) {
  return `data: ${JSON.stringify({ id, object: 'chat.completion.chunk', created: Math.floor(Date.now() / 1000), model, choices: [{ index: 0, delta: content === null ? {} : { role: 'assistant', content }, finish_reason: finishReason }] })}\n\n`
}
function sseReasoningChunk(id, model, reasoningContent) {
  return `data: ${JSON.stringify({ id, object: 'chat.completion.chunk', created: Math.floor(Date.now() / 1000), model, choices: [{ index: 0, delta: { role: 'assistant', reasoning_content: reasoningContent }, finish_reason: null }] })}\n\n`
}
function friendlyNoSubscription(baseUrl) {
  return `ChatGPT Dot 还没有订阅 AlmaDot 的 dot.event 事件，暂时无法收到这条消息。请先在 ChatGPT 中让 Dot 订阅 ${baseUrl}/mcp 的 dot.event，然后再试一次。`
}
function friendlyErrorText(errorCode) {
  if (errorCode === 'webhook_delivery_failed') {
    return '向 ChatGPT Dot 推送唤醒事件失败（webhook 未送达或订阅已失效）。请检查网络与公网隧道状态，或在 ChatGPT 中让 Dot 重新订阅 dot.event 后再试。'
  }
  return `ChatGPT Dot 暂时没有返回回复（${errorCode}）。请检查 Dot 状态并重试。`
}

export class OpenAICompatServer {
  #pending = new Map()
  #closed = false

  constructor({ apiKey, port, replyTimeoutSec = 240, hasActiveSubscriptions = async () => false, publishEvent = async () => [], publicBaseUrl = 'https://dot.example.com', instantAck = true, telemetry = null }) {
    this.apiKey = apiKey
    this.port = port
    this.replyTimeoutSec = replyTimeoutSec
    this.hasActiveSubscriptions = hasActiveSubscriptions
    this.publishEvent = publishEvent
    this.publicBaseUrl = String(publicBaseUrl).replace(/\/+$/, '')
    this.instantAck = instantAck !== false
    this.telemetry = telemetry
  }

  #authorized(req) {
    const match = /^Bearer\s+(.+)$/i.exec(String(req.headers.authorization || ''))
    return Boolean(match && safeEqual(match[1], this.apiKey))
  }

  #sendJson(res, status, body) {
    const raw = JSON.stringify(body)
    res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'content-length': Buffer.byteLength(raw) })
    res.end(raw)
  }

  async handle(req, res, pathname) {
    if (!this.#authorized(req)) return this.#sendJson(res, 401, { error: { message: 'Unauthorized', type: 'authentication_error' } })
    if (pathname === '/v1/models' && req.method === 'GET') {
      return this.#sendJson(res, 200, { object: 'list', data: [{ id: 'dot', object: 'model', owned_by: 'chatgpt-dot' }] })
    }
    if (pathname === '/v1/chat/completions' && req.method === 'POST') return this.#chatCompletions(req, res)
    this.#sendJson(res, 404, { error: { message: 'Not found', type: 'invalid_request_error' } })
  }

  async #readBody(req, maxBytes = 1024 * 1024) {
    const chunks = []
    let size = 0
    for await (const chunk of req) {
      size += chunk.length
      if (size > maxBytes) throw Object.assign(new Error('Request body too large'), { statusCode: 413 })
      chunks.push(chunk)
    }
    return Buffer.concat(chunks).toString('utf8')
  }

  async #chatCompletions(req, res) {
    let body
    try { body = JSON.parse(await this.#readBody(req)) }
    catch (error) { return this.#sendJson(res, error.statusCode || 400, { error: { message: 'Invalid JSON request', type: 'invalid_request_error' } }) }
    if (!Array.isArray(body.messages)) return this.#sendJson(res, 400, { error: { message: 'messages must be an array', type: 'invalid_request_error' } })
    const model = typeof body.model === 'string' ? body.model : 'dot'
    const userMessage = [...body.messages].reverse().find((message) => message?.role === 'user')
    const text = messageText(userMessage?.content)
    if (!text.trim()) return this.#sendJson(res, 400, { error: { message: 'A non-empty user message is required', type: 'invalid_request_error' } })
    if (this.#closed) return this.#sendJson(res, 503, { error: { message: 'Alma Dot provider is shutting down', type: 'server_error' } })
    const active = await this.hasActiveSubscriptions('chat')
    if (!active) {
      const answer = friendlyNoSubscription(this.publicBaseUrl)
      const id = `chatcmpl_${crypto.randomBytes(12).toString('hex')}`
      if (body.stream === true) return this.#writeImmediateStream(res, id, model, answer)
      return this.#sendJson(res, 200, completion(id, model, answer))
    }

    const requestId = `req_${crypto.randomBytes(16).toString('hex')}`
    const id = `chatcmpl_${crypto.randomBytes(12).toString('hex')}`
    const t0Mono = this.telemetry?.nowMono()
    this.telemetry?.markChatRequestIn({ requestId, stream: body.stream === true, t0Mono })
    const recent = body.messages.slice(-8).filter((message) => {
      if (!message || typeof message !== 'object' || message.role === 'system') return false
      return messageText(message.content).length <= 6000
    }).map((message) => ({ role: String(message.role || 'user').slice(0, 24), text: messageText(message.content).slice(0, 6000) }))
    const threadId = typeof req.headers['x-alma-thread-id'] === 'string' ? req.headers['x-alma-thread-id'].slice(0, 120) : undefined
    let resolveReply
    const replyPromise = new Promise((resolve) => { resolveReply = resolve })
    const entry = {
      request_id: requestId,
      thread_id: threadId,
      text,
      recent,
      created_at: new Date().toISOString(),
      status: 'pending',
      resolveReply,
      replyPromise,
      timer: null,
      streamResponse: body.stream === true ? res : null,
      completionId: id,
      model,
      progressCount: 0,
    }
    entry.timer = setTimeout(() => this.#finish(requestId, { error: 'timeout' }), this.replyTimeoutSec * 1000)
    entry.timer.unref?.()
    this.#pending.set(requestId, entry)

    const onDisconnect = () => {
      if (!res.writableEnded && this.#pending.get(requestId) === entry) this.#finish(requestId, { error: 'client_disconnected' })
    }
    res.once('close', onDisconnect)

    const event = {
      kind: 'chat',
      request_id: requestId,
      ...(threadId ? { thread_id: threadId } : {}),
      from: 'Alma chat',
      text: text.slice(0, 12000),
      recent: recent.map((message) => `${message.role}: ${message.text}`).join('\n').slice(-16000),
      created_at: entry.created_at,
      hint: `This is a request from an Alma user. The full message and request_id (${requestId}) are already in this event payload—reply directly with dot_reply(request_id="${requestId}", text=...) without calling dot_read_inbox first unless checking concurrent requests. Use dot_progress(request_id="${requestId}", text=...) only for longer tasks.`,
    }
    const dispatchWebhook = () => {
      const dispatchStartedAt = Date.now()
      void Promise.resolve(this.publishEvent(event, { t0Mono })).then((results) => {
        if (Array.isArray(results) && (results.length === 0 || results.every((r) => !r?.ok))) {
          this.#finish(requestId, { error: 'webhook_delivery_failed' })
          return
        }
        if (this.instantAck && entry.status === 'pending' && entry.streamResponse && !entry.streamResponse.destroyed && !entry.streamResponse.writableEnded) {
          const rttMs = Math.max(1, Date.now() - dispatchStartedAt)
          entry.streamResponse.write(sseReasoningChunk(id, model, `已送达 ChatGPT Dot（${rttMs}ms），等待云端唤醒回复…\n`))
        }
      }).catch(() => {
        this.#finish(requestId, { error: 'webhook_delivery_failed' })
      })
    }
    if (body.stream === true) {
      res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8', 'cache-control': 'no-cache, no-transform', connection: 'keep-alive', 'x-accel-buffering': 'no' })
      res.flushHeaders?.()
      const keepalive = setInterval(() => { if (!res.destroyed) res.write(': keepalive\n\n') }, 5000)
      keepalive.unref?.()
      entry.keepalive = keepalive
      dispatchWebhook()
      const result = await replyPromise
      if (entry.keepalive) clearInterval(entry.keepalive)
      if (res.destroyed || res.writableEnded) return
      const output = result.error ? friendlyErrorText(result.error) : result.text
      res.write(sseChunk(id, model, output))
      res.write(sseChunk(id, model, null, 'stop'))
      res.end('data: [DONE]\n\n')
      return
    }
    dispatchWebhook()
    const result = await replyPromise
    if (result.error) return this.#sendJson(res, 200, completion(id, model, friendlyErrorText(result.error)))
    this.#sendJson(res, 200, completion(id, model, result.text))
  }

  #writeImmediateStream(res, id, model, text) {
    res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8', 'cache-control': 'no-cache, no-transform', connection: 'keep-alive', 'x-accel-buffering': 'no' })
    res.write(sseChunk(id, model, text))
    res.write(sseChunk(id, model, null, 'stop'))
    res.end('data: [DONE]\n\n')
  }

  #finish(requestId, result) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return false
    entry.status = result.error ? 'failed' : 'replied'
    clearTimeout(entry.timer)
    if (entry.keepalive) clearInterval(entry.keepalive)
    this.#pending.delete(requestId)
    this.telemetry?.markFinished({
      requestId,
      status: entry.status,
      error: result.error,
      progressCount: entry.progressCount,
    })
    entry.resolveReply(result)
    return true
  }

  readInbox() {
    return [...this.#pending.values()].filter((entry) => entry.status === 'pending').map((entry) => ({
      request_id: entry.request_id,
      ...(entry.thread_id ? { thread_id: entry.thread_id } : {}),
      text: entry.text,
      recent: entry.recent,
      created_at: entry.created_at,
    }))
  }

  progress(requestId, text) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return { ok: false, reason: 'request_not_pending' }
    const progress = String(text || '').trim().slice(0, 1000)
    if (!progress) return { ok: false, reason: 'empty_progress' }
    entry.progressCount++
    this.telemetry?.markProgress({ requestId, sequence: entry.progressCount })
    const stream = entry.streamResponse
    if (stream && !stream.destroyed && !stream.writableEnded) stream.write(sseReasoningChunk(entry.completionId, entry.model, `[进度] ${progress}\n`))
    return { ok: true, request_id: requestId, sequence: entry.progressCount }
  }

  reply(requestId, text) {
    const entry = this.#pending.get(requestId)
    if (!entry || entry.status !== 'pending') return { ok: false, reason: 'request_not_pending' }
    const output = String(text || '').trim()
    if (!output) return { ok: false, reason: 'empty_reply' }
    if (output.length > 100000) return { ok: false, reason: 'reply_too_long' }
    this.#finish(requestId, { text: output })
    return { ok: true, request_id: requestId }
  }

  pendingCount() { return this.#pending.size }
  close() {
    this.#closed = true
    for (const id of [...this.#pending.keys()]) this.#finish(id, { error: 'provider_shutdown' })
  }
}

export { friendlyNoSubscription, safeEqual }
