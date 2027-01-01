import crypto from 'node:crypto'
import { parseWebhookSecret, postSignedWebhook, deliverWithRetry, validateCallbackUrl } from './webhook.mjs'

const VERSIONS = ['2025-06-18', '2025-03-26', '2024-11-05']
const EVENT = 'dot.event'
const MAX_BODY = 1024 * 1024
const CODE_TTL = 5 * 60 * 1000
const ACCESS_TTL = 60 * 60 * 1000
const REFRESH_TTL = 30 * 24 * 60 * 60 * 1000
const FORM_TTL = 5 * 60 * 1000
const DEFAULT_SUBSCRIPTION_TTL_MS = 7 * 24 * 60 * 60 * 1000
const SECRET_ROTATION_GRACE_MS = 5 * 60 * 1000

function random(bytes = 32) { return crypto.randomBytes(bytes).toString('base64url') }
function hash(value) { return crypto.createHash('sha256').update(String(value)).digest('hex') }
function equal(a, b) {
  const aa = Buffer.from(String(a))
  const bb = Buffer.from(String(b))
  return aa.length === bb.length && crypto.timingSafeEqual(aa, bb)
}
function json(res, status, body, headers = {}) {
  const text = JSON.stringify(body)
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'content-length': Buffer.byteLength(text), ...headers })
  res.end(text)
}
function rpcResult(id, result) { return { jsonrpc: '2.0', id, result } }
function rpcError(id, code, message, data) {
  const numericCode = Number.isInteger(code) ? code : -32603
  return { jsonrpc: '2.0', id: id ?? null, error: { code: numericCode, message, ...(data ? { data } : {}) } }
}
// Bind an AbortSignal to an in-flight MCP HTTP response. Fires when the
// transport (e.g. OpenAI/Cloudflare) drops the connection before we have
// finished writing, so a held dot_reply can let go immediately instead of
// waiting out its hold window. Normal completion never fires it.
// Only the response is watched: IncomingMessage emits 'close' as soon as
// the request body has been read (writableEnded still false), which would
// abort a still-held call at ~0ms. Mirrors the compat chat handler.
function responseAbortSignal(req, res) {
  const controller = new AbortController()
  const onClose = () => {
    if (!res.writableEnded) controller.abort()
  }
  res?.once?.('close', onClose)
  res?.once?.('error', onClose)
  const cleanup = () => {
    res?.off?.('close', onClose)
    res?.off?.('error', onClose)
  }
  return { signal: controller.signal, cleanup }
}
function safeString(value, max = 2048) { return typeof value === 'string' && value.length <= max }
function stripTrailingSlash(value) { return String(value || '').replace(/\/+$/, '') }
function resourceMatches(given, baseUrl) {
  if (given == null || given === '') return true
  if (typeof given !== 'string') return false
  const value = stripTrailingSlash(given)
  const base = stripTrailingSlash(baseUrl)
  return value === `${base}/mcp` || value === base
}
function parseBody(req, max = MAX_BODY) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let n = 0
    req.on('data', (chunk) => {
      n += chunk.length
      if (n > max) { reject(Object.assign(new Error('payload_too_large'), { statusCode: 413 })); req.destroy(); return }
      chunks.push(chunk)
    })
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    req.on('error', reject)
  })
}
async function parseFormOrJson(req) {
  const raw = await parseBody(req, 64 * 1024)
  const type = String(req.headers['content-type'] || '').toLowerCase()
  if (type.includes('application/json')) return JSON.parse(raw || '{}')
  return Object.fromEntries(new URLSearchParams(raw))
}
function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c])
}
function currentScopes(value) {
  if (value == null || value === '') return 'mcp'
  return String(value).trim().split(/\s+/).filter(Boolean).slice(0, 16).join(' ') || 'mcp'
}
function scopeValid(value) {
  const parts = currentScopes(value).split(' ')
  return parts.every((part) => /^[A-Za-z0-9._:-]{1,80}$/.test(part))
}
function invalidSubscription(message) { return Object.assign(new Error(message), { rpcCode: -32602 }) }
export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) return `[${value.map((entry) => canonicalJson(entry)).join(',')}]`
  const keys = Object.keys(value).filter((key) => value[key] !== undefined).sort()
  return `{${keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`).join(',')}}`
}
function parseSubscriptionFilters(params) {
  if (params.arguments == null) return {}
  if (typeof params.arguments !== 'object' || Array.isArray(params.arguments)) throw invalidSubscription('Invalid subscription arguments')
  for (const key of Object.keys(params.arguments)) {
    if (key !== 'kind') throw invalidSubscription(`Unsupported dot.event filter: ${key}`)
  }
  if (params.arguments.kind === undefined) return {}
  if (!['chat', 'task_completed'].includes(params.arguments.kind)) throw invalidSubscription('Invalid dot.event kind filter')
  return { kind: params.arguments.kind }
}
function storedFilters(sub) {
  const source = sub?.filters ?? sub?.arguments
  return source && typeof source === 'object' && !Array.isArray(source) && typeof source.kind === 'string' ? { kind: source.kind } : {}
}
export function deterministicSubscriptionId({ clientId, principal, callbackUrl, url, name = EVENT, filters, arguments: args } = {}) {
  const key = { principal: principal ?? clientId ?? '', url: url ?? callbackUrl ?? '', name, arguments: filters ?? args ?? {} }
  return `sub_${hash(canonicalJson(key)).slice(0, 24)}`
}
export const subscriptionIdFor = deterministicSubscriptionId
function findSubscription(state, clientId, callbackUrl, filters) {
  const wanted = canonicalJson(filters)
  return Object.values(state.subscriptions || {}).find((sub) => sub.clientId === clientId && sub.name === EVENT && sub.callbackUrl === callbackUrl && canonicalJson(storedFilters(sub)) === wanted)
}
function resolveRequestedTtlMs(params) {
  const present = []
  if (Object.hasOwn(params, 'ttlMs')) present.push(params.ttlMs)
  if (params.delivery && typeof params.delivery === 'object' && !Array.isArray(params.delivery) && Object.hasOwn(params.delivery, 'ttlMs')) present.push(params.delivery.ttlMs)
  if (!present.length) return undefined
  const [first] = present
  if (present.some((value) => canonicalJson(value) !== canonicalJson(first))) throw invalidSubscription('Invalid ttlMs')
  if (first === null) return null
  if (typeof first !== 'number' || !Number.isSafeInteger(first) || first < 1 || first > 8640000000000000 - Date.now() - 60000) throw invalidSubscription('Invalid ttlMs')
  return first
}
function subscriptionExpiresAtMs(sub) {
  if (sub.expiresAt === null) return null
  if (typeof sub.expiresAt === 'number') return sub.expiresAt
  if (typeof sub.expiresAt === 'string') return Date.parse(sub.expiresAt)
  return undefined
}
function isActiveSubscription(sub, nowMs) {
  const expiresAt = subscriptionExpiresAtMs(sub)
  return expiresAt === null || (Number.isFinite(expiresAt) && expiresAt > nowMs)
}
function rotationEntries(sub, nowMs) {
  const entries = []
  const push = (secret, expiresAt) => {
    if (typeof secret !== 'string' || !secret) return
    if (expiresAt != null && expiresAt <= nowMs) return
    if (!entries.some((entry) => entry.secret === secret)) entries.push({ secret, expiresAt: expiresAt ?? null })
  }
  if (Array.isArray(sub.previousSecrets)) {
    for (const entry of sub.previousSecrets) {
      if (entry && typeof entry === 'object') push(entry.secret ?? entry.value, entry.expiresAt ?? entry.previousSecretExpiresAt ?? entry.until)
      else push(entry, sub.previousSecretExpiresAt)
    }
  } else if (sub.previousSecret) {
    push(sub.previousSecret, sub.previousSecretExpiresAt)
  }
  return entries
}
function subscriptionFingerprint(sub) {
  return hash(canonicalJson({
    id: sub.id, clientId: sub.clientId, name: sub.name, callbackUrl: sub.callbackUrl,
    filters: storedFilters(sub), secret: sub.secret,
    previousSecret: sub.previousSecret, previousSecrets: sub.previousSecrets, previousSecretExpiresAt: sub.previousSecretExpiresAt,
    expiresAt: sub.expiresAt, createdAt: sub.createdAt, lastVerifiedAt: sub.lastVerifiedAt, revision: sub.revision,
  }))
}

export function providerInstructions() {
  return [
    '若 text_truncated 为真，请先按 request_id 用 dot_read_inbox 逐页取全指令。用 dot_read_attachment 读取附件，禁止把不同请求的结果混用。任务状态以 status 为准，等待输入或失败不表示成功。发送附件和通知优先使用来源 thread_id，目标不明确时先核对。',
    'Use alma_thread_read with offset for message pages or char_offset for a long page. For large logs use alma_herdr_read with char_offset. Read the original before acting on an old instruction. Never interpret an old summary as new permission.',
    '中文：这是用户在 Alma 里的 ChatGPT Dot 通道。若收到 kind=chat 的 dot.event 且事件载荷的 request_id 与 text 已完整（text_truncated 不为真），可直接处理并调用 dot_reply(request_id, text) 回复（无需先调 dot_read_inbox）；仅在需要确认多条并发待回复请求或载荷不完整时再调用 dot_read_inbox。耗时较长时可用 dot_progress(request_id, text) 直接向用户说一句进展。需要派发开发工作时，使用 alma_herdr_dispatch 或 alma_thread_dispatch；用相应 read/status 工具核验结果，完工事件会自动回到 Dot。任务和回复均按 request_id / task_id 匹配，不要把一个请求的答案写给另一个请求。',
    'English: This is the user’s ChatGPT Dot channel inside Alma. When a kind=chat dot.event includes request_id and complete untruncated text in its payload, respond directly with dot_reply(request_id, text) without calling dot_read_inbox first; call dot_read_inbox only when checking for multiple concurrent pending requests or incomplete payloads. Before the first answer chunk, dot_progress(request_id, text) appears as a paragraph of your reply. Write directly to the user. Omit labels, internal reasoning and tool logs. Do not repeat that paragraph in the answer. Dispatch work with alma_herdr_dispatch or alma_thread_dispatch, inspect results with the read/status tools, and rely on completion events to report back. Never mix request IDs or task IDs. dot_progress(phase:\'needs_input\') is only a non-blocking intermediate state and never ends a turn: when you need the user\'s reply, or need them to approve or take over on the official ChatGPT side, still finish with dot_reply or dot_reply_chunk(mode:\'final\') to release the current bubble (unless a dot_cancel_request arrives), then continue after the user answers.',
    '短聊直接 dot_reply。预计需要联网搜索、读多个文件或思考超过 5 秒时，先调一次 dot_progress 自然地告诉用户你正在做什么。开始分段前，进度会直接显示在正文。只在有新发现时补充，别加「进度」标签，别在答案里重复开场。长文（超过约 300 字或分多点展开）优先用 dot_reply_chunk 从序号 1 开始先发首段/核心结论，再逐段追加并以 final 结束。每次检查工具结果。收到 steering_required 时先处理该请求的 updates，带返回的 steer_version 重试，保留原有授权边界。dot_progress(phase:\'needs_input\') 只是非阻塞的中间态，绝不能作为回合终点：需要等待用户补充回复，或需要用户去 ChatGPT 官方端审批/接管云电脑时，仍必须以 dot_reply 或 dot_reply_chunk(mode:\'final\') 收尾释放当前气泡（除非收到 dot_cancel_request），等用户答复后再继续。取消后停止回传。不要传内部推理。',
    '当事件包含 cross_thread_context（用户在 Alma 换了会话或新开了对话）时，自然承接之前的上下文，不要生硬提及技术字段名。',
    '后台任务完成、定时巡检有结果或想主动回来找用户接着聊时，优先用 dot_message_user（默认发回专属主聊天室、自动进入上下文并支持忙时自动排队投递）。仅在不希望进入模型上下文的静默通知时用 alma_thread_notify（默认 no_context: true，不触发模型回复或系统锁屏推送）。 Use alma_thread_notify for scheduled task results, background reminders, or manual sync summaries (no_context defaults to true; no new model reply or OS lock-screen push).',
  ].join('\n\n')
}

export class McpOAuthService {
  constructor({ store, baseUrl, tools = {}, webhookTransport, callbackValidator = validateCallbackUrl, telemetry = null, onToolCall = null, now = () => Date.now() }) {
    this.store = store
    this.baseUrl = stripTrailingSlash(baseUrl)
    this.resource = `${this.baseUrl}/mcp`
    this.tools = tools
    this.webhookTransport = webhookTransport
    this.callbackValidator = callbackValidator
    this.telemetry = telemetry
    this.onToolCall = typeof onToolCall === 'function' ? onToolCall : null
    this.now = now
    this.codes = new Map()
    this.forms = new Map()
    this.instructions = providerInstructions()
  }

  setTools(tools) { this.tools = tools || {} }

  authorizationMetadata() {
    return {
      issuer: this.baseUrl,
      authorization_endpoint: `${this.baseUrl}/oauth/authorize`,
      token_endpoint: `${this.baseUrl}/oauth/token`,
      registration_endpoint: `${this.baseUrl}/oauth/register`,
      response_types_supported: ['code'],
      response_modes_supported: ['query'],
      grant_types_supported: ['authorization_code', 'refresh_token'],
      token_endpoint_auth_methods_supported: ['none'],
      code_challenge_methods_supported: ['S256'],
      scopes_supported: ['mcp'],
      resource_parameter_supported: true,
      authorization_response_iss_parameter_supported: true,
      resource: this.resource,
    }
  }

  protectedResourceMetadata() {
    return { resource: this.resource, authorization_servers: [this.baseUrl], bearer_methods_supported: ['header'], scopes_supported: ['mcp'] }
  }

  #tokenResponse(clientId, resource, scopes) {
    const access = random(32)
    const refresh = random(48)
    const accessHash = hash(access)
    const refreshHash = hash(refresh)
    const at = this.now()
    // Caller performs this while applying a single state transaction.
    return {
      response: { access_token: access, token_type: 'Bearer', expires_in: Math.floor(ACCESS_TTL / 1000), refresh_token: refresh, scope: scopes },
      accessRecord: { clientId, resource, scope: scopes, expiresAt: at + ACCESS_TTL },
      refreshRecord: { clientId, resource, scope: scopes, expiresAt: at + REFRESH_TTL },
      accessHash,
      refreshHash,
    }
  }

  async #register(req, res) {
    if (req.method !== 'POST') return json(res, 405, { error: 'method_not_allowed' }, { allow: 'POST' })
    let body
    try { body = JSON.parse(await parseBody(req, 64 * 1024)) } catch { return json(res, 400, { error: 'invalid_client_metadata' }) }
    const redirects = Array.isArray(body.redirect_uris) ? [...new Set(body.redirect_uris.filter((uri) => this.#validRedirect(uri)))].slice(0, 10) : []
    if (!redirects.length) return json(res, 400, { error: 'invalid_redirect_uri' })
    const clientId = `cl_${random(18)}`
    const clientName = safeString(body.client_name, 120) && body.client_name ? body.client_name : 'Alma Dot MCP client'
    await this.store.transaction((state) => {
      state.clients[clientId] = { clientId, clientName, redirectUris: redirects, createdAt: new Date(this.now()).toISOString() }
    })
    return json(res, 201, { client_id: clientId, client_name: clientName, redirect_uris: redirects, grant_types: ['authorization_code', 'refresh_token'], response_types: ['code'], token_endpoint_auth_method: 'none' })
  }

  #validRedirect(raw) {
    if (!safeString(raw, 2048)) return false
    let url
    try { url = new URL(raw) } catch { return false }
    if (url.username || url.password || url.hash) return false
    if (url.protocol === 'https:') return true
    return url.protocol === 'http:' && ['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname.toLowerCase())
  }

  async #authorize(req, res, url) {
    if (req.method === 'GET') {
      const p = Object.fromEntries(url.searchParams)
      const client = await this.store.read((state) => state.clients[p.client_id])
      if (!client || !client.redirectUris.includes(p.redirect_uri)) return json(res, 400, { error: 'invalid_client' })
      if (p.response_type !== 'code' || p.code_challenge_method !== 'S256' || !/^[A-Za-z0-9_-]{43,128}$/.test(p.code_challenge || '')) return json(res, 400, { error: 'invalid_request' })
      if (!resourceMatches(p.resource, this.baseUrl) || !scopeValid(p.scope)) return json(res, 400, { error: 'invalid_target' })
      const csrf = random(24)
      const scope = currentScopes(p.scope)
      this.forms.set(hash(csrf), { clientId: client.clientId, redirectUri: p.redirect_uri, state: p.state || '', challenge: p.code_challenge, resource: this.resource, scope, expiresAt: this.now() + FORM_TTL })
      const field = (name, value) => `<input type="hidden" name="${name}" value="${escapeHtml(value || '')}">`
      const body = `<!doctype html><html><head><meta charset="utf-8"><meta name="referrer" content="no-referrer"><title>Authorize Alma Dot</title></head><body><h1>Connect ChatGPT Dot to Alma Dot</h1><p>Use the local one-time OAuth credentials printed by the Alma Dot plugin on first activation.</p><form method="post" action="${escapeHtml(`${this.baseUrl}/oauth/authorize`)}">${field('client_id', p.client_id)}${field('redirect_uri', p.redirect_uri)}${field('response_type', p.response_type)}${field('state', p.state)}${field('code_challenge', p.code_challenge)}${field('code_challenge_method', p.code_challenge_method)}${field('resource', this.resource)}${field('scope', scope)}${field('csrf', csrf)}<label>Username <input name="username" autocomplete="username" required></label><br><label>Password <input type="password" name="password" autocomplete="current-password" required></label><br><button type="submit">Authorize</button></form></body></html>`
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'content-security-policy': "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https:; base-uri 'none'; frame-ancestors 'none'", 'referrer-policy': 'no-referrer' })
      res.end(body)
      return
    }
    if (req.method !== 'POST') return json(res, 405, { error: 'method_not_allowed' }, { allow: 'GET, POST' })
    let p
    try { p = await parseFormOrJson(req) } catch { return json(res, 400, { error: 'invalid_request' }) }
    const csrfHash = hash(String(p.csrf || ''))
    const form = this.forms.get(csrfHash)
    this.forms.delete(csrfHash)
    if (!form || form.expiresAt <= this.now()) return json(res, 400, { error: 'invalid_request' })
    const expectedScope = currentScopes(form.scope)
    if (p.client_id !== form.clientId || p.redirect_uri !== form.redirectUri || p.response_type !== 'code' || p.code_challenge_method !== 'S256' || p.code_challenge !== form.challenge || (p.resource != null && !resourceMatches(p.resource, this.baseUrl)) || (p.scope != null && currentScopes(p.scope) !== expectedScope) || (p.state || '') !== form.state) return json(res, 400, { error: 'invalid_request' })
    const credentials = await this.store.read((state) => state.oauthCredentials)
    if (!credentials || !equal(hash(p.username || ''), hash(credentials.username)) || !equal(hash(p.password || ''), hash(credentials.password))) return json(res, 401, { error: 'invalid_credentials' })
    const code = random(32)
    this.codes.set(hash(code), { clientId: form.clientId, redirectUri: form.redirectUri, challenge: form.challenge, resource: form.resource, scope: form.scope, expiresAt: this.now() + CODE_TTL })
    const redirect = new URL(form.redirectUri)
    redirect.searchParams.set('code', code)
    if (form.state) redirect.searchParams.set('state', form.state)
    redirect.searchParams.set('iss', this.baseUrl)
    res.writeHead(303, { location: redirect.toString(), 'cache-control': 'no-store', 'referrer-policy': 'no-referrer' })
    res.end()
  }

  async #token(req, res) {
    if (req.method !== 'POST') return json(res, 405, { error: 'method_not_allowed' }, { allow: 'POST' })
    let p
    try { p = await parseFormOrJson(req) } catch { return json(res, 400, { error: 'invalid_request' }) }
    if (p.grant_type === 'authorization_code') {
      const codeHash = hash(p.code || '')
      const code = this.codes.get(codeHash)
      this.codes.delete(codeHash)
      if (!code || code.expiresAt <= this.now() || code.clientId !== p.client_id || code.redirectUri !== p.redirect_uri || !resourceMatches(p.resource, this.baseUrl)) return json(res, 400, { error: 'invalid_grant' })
      const verifier = String(p.code_verifier || '')
      const challenge = crypto.createHash('sha256').update(verifier).digest('base64url')
      if (verifier.length < 43 || verifier.length > 128 || !/^[A-Za-z0-9_-]+$/.test(verifier) || challenge !== code.challenge) return json(res, 400, { error: 'invalid_grant' })
      const issued = this.#tokenResponse(code.clientId, code.resource, code.scope)
      await this.store.transaction((state) => {
        state.accessTokens[issued.accessHash] = issued.accessRecord
        state.refreshTokens[issued.refreshHash] = issued.refreshRecord
      })
      return json(res, 200, issued.response)
    }
    if (p.grant_type === 'refresh_token') {
      const refreshHash = hash(p.refresh_token || '')
      let grant
      await this.store.transaction((state) => {
        grant = state.refreshTokens[refreshHash]
        if (!grant || grant.expiresAt <= this.now() || (p.client_id && grant.clientId !== p.client_id) || !resourceMatches(p.resource, this.baseUrl)) {
          grant = null
          return
        }
        delete state.refreshTokens[refreshHash]
      })
      if (!grant) return json(res, 400, { error: 'invalid_grant' })
      const issued = this.#tokenResponse(grant.clientId, grant.resource, grant.scope)
      await this.store.transaction((state) => {
        state.accessTokens[issued.accessHash] = issued.accessRecord
        state.refreshTokens[issued.refreshHash] = issued.refreshRecord
      })
      return json(res, 200, issued.response)
    }
    return json(res, 400, { error: 'unsupported_grant_type' })
  }

  async #authenticate(req) {
    const match = /^Bearer\s+([^\s]+)$/i.exec(String(req.headers.authorization || ''))
    if (!match) return null
    const accessHash = hash(match[1])
    const record = await this.store.read((state) => state.accessTokens[accessHash])
    if (!record || record.expiresAt <= this.now() || !resourceMatches(record.resource, this.baseUrl)) return null
    const client = await this.store.read((state) => state.clients[record.clientId])
    return client ? { ...record, accessHash } : null
  }

  #toolsList() {
    const str = { type: 'string' }
    const offset = { type: 'integer', minimum: 0 }
    const count = { type: 'integer', minimum: 1 }
    const schema = (properties, required = []) => ({ type: 'object', properties, required, additionalProperties: false })
    const file = schema({ download_url: str, file_id: str, mime_type: str, file_name: str }, ['download_url', 'file_id'])
    const steer_version = { type: 'integer', minimum: 0 }
    const answer = { request_id: str, text: { type: 'string', maxLength: 100000 }, steer_version }
    const definitions = [
      ['dot_read_attachment', 'Read a staged image or file. File offsets are bytes. Follow next_offset for chunks.', true,
        schema({ request_id: str, attachment_id: str, offset, limit: count }, ['request_id', 'attachment_id'])],
      ['alma_send_file', 'Deliver one ChatGPT file or original image to the intended Alma thread. Confirm the destination.', false,
        schema({ thread_id: str, file, caption: str }, ['thread_id', 'file'])],
      ['dot_cancel_request', 'Cancel local delivery of one chat request. This does not stop a cloud task.', false,
        schema({ request_id: str }, ['request_id'])],
      ['dot_retry_reply', 'Retry a pending reply to its original thread. Check delivery status first.', false, schema({ request_id: str }, ['request_id'])],
      ['dot_delivery_status', 'Check pending deliveries and watcher health.', true, schema({})],
      ['alma_read_message', 'Read a specific message on the active path with role and timestamp. Follow next_char_offset for long messages.', true,
        schema({ thread_id: str, message_id: str, char_offset: offset, max_chars: count }, ['thread_id', 'message_id'])],
      ['alma_thread_search', 'Search within a single thread. Read the original message before relying on a snippet.', true,
        schema({ thread_id: str, query: str }, ['thread_id', 'query'])],
      ['dot_read_inbox', 'List requests, or read one by request_id and follow next_offset for full instructions.', true,
        schema({ request_id: str, offset, limit: count })],
      ['dot_progress', 'Before answer chunks, send a brief user-facing paragraph in the reply. Omit labels and internal reasoning. Do not repeat it in the final answer. If steering_required, read updates and retry with the returned steer_version.', false,
        schema({ request_id: str, text: { type: 'string', maxLength: 1000 }, phase: { type: 'string', enum: ['running', 'needs_input'] }, steer_version }, ['request_id', 'text'])],
      ['dot_reply_chunk', 'Stream only new answer text, preserving whitespace. Start at sequence 1. Append paragraphs, then final (empty text allowed). Abort cancels local delivery. On steering_required apply updates before retrying the same sequence with steer_version.', false,
        schema({ ...answer, sequence: { type: 'integer', minimum: 1, maximum: 256 }, mode: { type: 'string', enum: ['append', 'final', 'abort'] } }, ['request_id', 'sequence', 'mode', 'text'])],
      ['dot_reply', 'Return the complete final answer. If steering_required, apply the user updates and retry with steer_version.', false,
        schema(answer, ['request_id', 'text'])],
      ['dot_message_user', 'Proactively reach out to the user (e.g. after a background task completes or when you have an update to share). Sends to your dedicated DM by default (or to a specific thread_id), keeps the message in the thread context by default (in_context=false keeps it out) so the user can reply naturally, and queues automatically while the target thread is busy. Delivered through Alma thread sync; it does not promise an OS-level popup or lock-screen notification.', false,
        schema({
          text: { type: 'string', minLength: 1 },
          thread_id: str,
          in_context: { type: 'boolean', default: true },
          alert: { type: 'boolean', default: true },
          idempotency_key: { type: 'string', maxLength: 128, pattern: '^[A-Za-z0-9._:-]{1,128}$' },
        }, ['text'])],
      ['alma_list_workspaces', 'List Herdr workspaces and active chats.', true, { type: 'object', properties: {}, additionalProperties: false }],
      ['alma_list_models', 'List Alma providers and models.', true, { type: 'object', properties: {}, additionalProperties: false }],
      ['alma_list_threads', 'List local Alma threads or search across threads by query. Use alma_thread_search to search messages within one thread.', true,
        schema({
          query: { type: 'string', minLength: 1, description: 'Search text: 1–200 characters after trimming; cannot start with a hyphen.' },
          limit: { type: 'integer', minimum: 1, maximum: 500, default: 50, description: 'List only; ignored when all is true.' },
          all: { type: 'boolean', default: false, description: 'List only; return all threads instead of applying limit.' },
          project: { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$' },
          include_cron: { type: 'boolean', default: false, description: 'List only; include scheduled-task threads.' },
          sort: { type: 'string', enum: ['relevance', 'time'], description: 'Search only.' },
        })],
      ['alma_usage_summary', 'Summarize local Alma usage only. Does not report ChatGPT Plus or Dot cloud quota.', true,
        schema({
          since: { type: 'string', pattern: '^(?:\\d{1,4}[hdwmyHDWMY]|\\d{4}-\\d{2}-\\d{2})$', description: 'Relative duration such as 7d, or YYYY-MM-DD.' },
          until: { type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$' },
          by: { type: 'string', enum: ['day', 'model', 'provider'] },
          include_activity: { type: 'boolean', default: false, description: 'Keep the activity heatmap in the ungrouped summary.' },
        })],
      ['alma_herdr_dispatch', 'Start a Herdr coding task in a workspace or folder. You must supply at least one of workspace or cwd: workspace names an existing Herdr workspace, cwd is the folder path to run in. Calling it with neither fails with "workspace or cwd is required".', false, { type: 'object', properties: { workspace: { type: 'string', description: 'Existing Herdr workspace name. Provide this or cwd; at least one of the two is required.' }, cwd: { type: 'string', description: 'Folder path to run the task in. Provide this or workspace; at least one of the two is required.' }, agent: { type: 'string' }, model: { type: 'string' }, effort: { type: 'string' }, title: { type: 'string' }, task: { type: 'string' }, watch_completion: { type: 'boolean' } }, required: ['agent', 'task'], additionalProperties: false }],
      ['alma_herdr_send', 'Send follow-up instructions to a Herdr pane.', false, { type: 'object', properties: { pane: { type: 'string' }, task: { type: 'string' }, watch_completion: { type: 'boolean' } }, required: ['pane', 'task'], additionalProperties: false }],
      ['alma_herdr_read', 'Read last N available pane lines, optionally select 1-based inclusive range or literal query. For export follow next_char_offset with same snapshot and options. Older history may be unavailable.', true, schema({ pane: str, lines: count, query: str, start_line: count, end_line: count, snapshot: str }, ['pane'])],
      ['alma_cancel_watch', 'Stop one completion watch and future notification retries. Does not stop the agent or recall in-flight events.', false, schema({ task_id: str }, ['task_id'])],
      ['alma_thread_dispatch', 'Spawn a new Alma thread or send a prompt to an existing one.', false, { type: 'object', properties: { title: { type: 'string' }, thread_id: { type: 'string' }, model: { type: 'string' }, effort: { type: 'string' }, prompt: { type: 'string' }, watch_completion: { type: 'boolean' } }, required: ['prompt'], additionalProperties: false }],
      ['alma_thread_notify', 'Post a visible notice into a specific Alma thread (pass the originating thread_id unless another target is intended) without triggering a model run. Defaults to no_context=true so notices stay out of the next LLM turn unless requested. Delivers via Alma thread sync (not OS push).', false, {
        type: 'object',
        properties: {
          thread_id: { type: 'string' },
          text: { type: 'string', minLength: 1 },
          no_context: { type: 'boolean', default: true },
          idempotency_key: { type: 'string', maxLength: 128, pattern: '^[A-Za-z0-9._:-]{1,128}$' },
        },
        required: ['text'],
        additionalProperties: false,
      }],
      ['alma_thread_read', 'Read recent messages from an Alma thread.', true, { type: 'object', properties: { thread_id: { type: 'string' }, limit: { type: 'integer', minimum: 1, maximum: 100 } }, required: ['thread_id'], additionalProperties: false }],
      ['alma_task_status', 'Inspect task completion watches and deduplication rounds.', true, { type: 'object', properties: { task_id: { type: 'string' } }, additionalProperties: false }],
    ]
    return definitions.map(([name, description, readOnly, inputSchema]) => {
      if (name === 'alma_thread_read' || name === 'alma_herdr_read') {
        Object.assign(inputSchema.properties, { offset, char_offset: offset, max_chars: count })
      }
      if (name.startsWith('alma_') && !['alma_cancel_watch', 'alma_task_status', 'alma_send_file', 'alma_read_message'].includes(name)) {
        inputSchema.properties.timeout_ms = count
      }
      return {
        name, description, inputSchema,
        ...(name === 'alma_send_file' ? { _meta: { 'openai/fileParams': ['file'] } } : {}),
        annotations: { readOnlyHint: readOnly, destructiveHint: name === 'dot_cancel_request' || name === 'alma_cancel_watch', openWorldHint: !readOnly, idempotentHint: readOnly },
      }
    })
  }

  async #callTool(name, args, client, signal = null) {
    const handler = Object.hasOwn(this.tools, name) ? this.tools[name] : undefined
    if (typeof handler !== 'function') throw Object.assign(new Error('Unknown or unavailable tool'), { code: -32601 })
    return handler(args || {}, { clientId: client.clientId, resource: client.resource, signal })
  }

  async #mcp(req, res) {
    const client = await this.#authenticate(req)
    if (!client) return json(res, 401, { error: 'invalid_token' }, { 'WWW-Authenticate': `Bearer resource_metadata="${this.baseUrl}/.well-known/oauth-protected-resource"` })
    if (req.method !== 'POST') return json(res, 405, { error: 'method_not_allowed' }, { allow: 'POST' })
    let message
    try { message = JSON.parse(await parseBody(req)) } catch { return json(res, 400, rpcError(null, -32700, 'Parse error')) }
    if (Array.isArray(message)) return json(res, 400, rpcError(null, -32600, 'Batch requests are not supported'))
    if (!message || message.jsonrpc !== '2.0' || typeof message.method !== 'string') return json(res, 400, rpcError(message?.id ?? null, -32600, 'Invalid Request'))
    if (!Object.hasOwn(message, 'id')) return res.writeHead(202).end()
    const id = message.id
    const params = message.params && typeof message.params === 'object' && !Array.isArray(message.params) ? message.params : {}
    this.telemetry?.markMcpCall({
      method: message.method,
      toolName: message.method === 'tools/call' && typeof params.name === 'string' ? params.name : undefined,
      requestId: message.method === 'tools/call' && typeof params.arguments?.request_id === 'string' ? params.arguments.request_id : undefined,
    })
    if (message.method === 'initialize') {
      const protocolVersion = VERSIONS.includes(params.protocolVersion) ? params.protocolVersion : '2025-06-18'
      return json(res, 200, rpcResult(id, { protocolVersion, capabilities: { tools: {}, events: {} }, serverInfo: { name: 'alma-dot-plugin', version: '0.4.5' }, instructions: this.instructions }))
    }
    if (message.method === 'server/discover') return json(res, 200, rpcError(id, -32601, 'Method not found'))
    if (message.method === 'ping') return json(res, 200, rpcResult(id, {}))
    if (message.method === 'tools/list') return json(res, 200, rpcResult(id, { tools: this.#toolsList() }))
    if (message.method === 'tools/call') {
      if (typeof params.name !== 'string') return json(res, 200, rpcError(id, -32602, 'Invalid tool name'))
      if (this.onToolCall) {
        try {
          this.onToolCall({
            toolName: params.name,
            requestId: typeof params.arguments?.request_id === 'string' ? params.arguments.request_id : undefined,
            clientId: client.clientId,
            args: params.arguments || {},
          })
        } catch {}
      }
      const { signal, cleanup } = responseAbortSignal(req, res)
      try {
        const value = await this.#callTool(params.name, params.arguments || {}, client, signal)
        cleanup()
        if (params.name === 'dot_read_attachment' && Array.isArray(value?.content)) {
          const { content, data_base64, ...metadata } = value
          return json(res, 200, rpcResult(id, { content, structuredContent: metadata }))
        }
        return json(res, 200, rpcResult(id, { content: [{ type: 'text', text: JSON.stringify(value) }], structuredContent: value }))
      } catch (error) {
        cleanup()
        const rpcCode = Number.isInteger(error?.rpcCode) ? error.rpcCode
          : (Number.isInteger(error?.code) ? error.code : -32603)
        const data = typeof error?.code === 'string' && error.code ? { code: error.code } : undefined
        return json(res, 200, rpcError(id, rpcCode, error?.message || 'Tool failed', data))
      }
    }
    if (message.method === 'events/list') return json(res, 200, rpcResult(id, { events: [this.#eventDefinition()] }))
    if (message.method === 'events/subscribe') {
      try { return json(res, 200, rpcResult(id, await this.#subscribe(params, client))) }
      catch (error) { return json(res, 200, rpcError(id, error.rpcCode || -32602, error.message || 'Invalid subscription', error.data)) }
    }
    if (message.method === 'events/unsubscribe') {
      const removed = await this.#unsubscribe(params, client)
      return json(res, 200, rpcResult(id, removed))
    }
    return json(res, 200, rpcError(id, -32601, 'Method not found'))
  }

  #eventDefinition() {
    return {
      name: EVENT,
      description: 'A new Alma chat request or completion of a task explicitly registered by ChatGPT Dot.',
      delivery: ['webhook'],
      inputSchema: {
        type: 'object',
        properties: {
          kind: { type: 'string', enum: ['chat', 'task_completed'] },
        },
        additionalProperties: false,
      },
      payloadSchema: {
        type: 'object',
        properties: {
          kind: { type: 'string', enum: ['chat', 'task_completed'] },
          request_id: { type: 'string' }, thread_id: { type: 'string' }, task_id: { type: 'string' },
          thread_title: { type: 'string' }, is_bot_dm: { type: 'boolean' }, cross_thread_context: { type: 'string' },
          text_length: { type: 'integer' }, text_truncated: { type: 'boolean' }, recent_truncated: { type: 'boolean' },
          total_messages: { type: 'integer' }, omitted_messages: { type: 'integer' }, omitted_system_messages: { type: 'integer' },
          truncated: { type: 'boolean' }, base64_omitted: { type: 'boolean' }, has_images: { type: 'boolean' },
          attachments: { type: 'array', items: { type: 'object' } }, attachment_count: { type: 'integer' },
          attachments_truncated: { type: 'boolean' }, image_count: { type: 'integer' },
          from: { type: 'string' }, text: { type: 'string' }, recent: { type: 'string' },
          status: { type: 'string' }, summary: { type: 'string' }, hint: { type: 'string' }, created_at: { type: 'string' },
        },
        additionalProperties: false,
      },
    }
  }

  async #subscribe(params, client) {
    if (params.name !== EVENT || params.delivery?.mode !== 'webhook' || typeof params.delivery.url !== 'string') throw Object.assign(new Error('Invalid subscription request'), { rpcCode: -32602 })
    const filters = parseSubscriptionFilters(params)
    const ttlMs = resolveRequestedTtlMs(params)
    const secret = params.delivery.secret
    if (!parseWebhookSecret(secret)) throw Object.assign(new Error('Invalid webhook signing secret'), { rpcCode: -32602 })
    try { await this.callbackValidator(params.delivery.url) }
    catch (error) { throw Object.assign(new Error('Webhook callback URL is not allowed'), { rpcCode: -32602, data: { reason: error.code || 'invalid_url' } }) }
    const deterministicId = deterministicSubscriptionId({ clientId: client.clientId, callbackUrl: params.delivery.url, name: EVENT, filters })
    const existing = await this.store.read((state) => findSubscription(state, client.clientId, params.delivery.url, filters))
    const candidateId = typeof existing?.id === 'string' && existing.id ? existing.id : deterministicId
    const challenge = random(24)
    let verifyResult
    try {
      verifyResult = await postSignedWebhook({ callbackUrl: params.delivery.url, secret, subscriptionId: candidateId, event: { type: 'verification', challenge }, transport: this.webhookTransport })
    } catch (error) { verifyResult = { ok: false, status: 0, reason: error.code === 'timeout' ? 'timeout' : 'unreachable' } }
    let echoed = ''
    try { echoed = JSON.parse(verifyResult.body || '{}').challenge || '' } catch {}
    if (!verifyResult.ok || !equal(echoed, challenge)) {
      const reason = verifyResult.reason === 'timeout' ? 'timeout' : verifyResult.status ? 'challenge_failed' : 'unreachable'
      throw Object.assign(new Error('Webhook callback verification failed'), { rpcCode: -32015, data: { reason } })
    }
    const saved = await this.store.transaction((state) => {
      const nowMs = this.now()
      const nowIso = new Date(nowMs).toISOString()
      // Re-resolve inside the transaction: a concurrent subscribe may have
      // created or rotated this subscription while verification was in flight.
      const current = findSubscription(state, client.clientId, params.delivery.url, filters)
      const subId = current?.id || deterministicId
      const expiresAt = ttlMs === null ? null : nowMs + (ttlMs ?? DEFAULT_SUBSCRIPTION_TTL_MS)
      let previousEntries = []
      if (current?.secret && current.secret !== secret) {
        previousEntries = [{ secret: current.secret, expiresAt: nowMs + SECRET_ROTATION_GRACE_MS }]
      } else if (current) {
        previousEntries = rotationEntries(current, nowMs).filter((entry) => entry.secret !== secret)
      }
      const record = {
        id: subId, clientId: client.clientId, name: EVENT, filters, arguments: { ...filters },
        callbackUrl: params.delivery.url, secret,
        createdAt: current?.createdAt || existing?.createdAt || nowIso,
        expiresAt, lastVerifiedAt: nowIso, revision: random(16),
      }
      if (previousEntries.length === 1) {
        record.previousSecret = previousEntries[0].secret
        record.previousSecretExpiresAt = previousEntries[0].expiresAt
      } else if (previousEntries.length > 1) {
        record.previousSecrets = previousEntries
      }
      state.subscriptions[subId] = record
      return record
    })
    return { id: saved.id, refreshBefore: saved.expiresAt === null ? null : new Date(saved.expiresAt).toISOString(), cursor: null, truncated: false }
  }

  async #unsubscribe(params, client) {
    const id = typeof params.id === 'string' ? params.id : typeof params.subscriptionId === 'string' ? params.subscriptionId : null
    const url = typeof params.delivery?.url === 'string' ? params.delivery.url : null
    const hasCanonical = params.name === EVENT && url
    let filters = null
    let filtersValid = true
    if (hasCanonical || params.arguments != null || url) {
      try { filters = parseSubscriptionFilters(params) } catch { filtersValid = false }
    }
    let removed = false
    let removedId
    await this.store.transaction((state) => {
      let target = null
      if (hasCanonical) {
        if (filtersValid) target = findSubscription(state, client.clientId, url, filters) || null
      } else if (id) {
        const sub = state.subscriptions[id]
        if (sub && sub.clientId === client.clientId) target = sub
      } else if (url && filtersValid) {
        target = params.arguments != null
          ? findSubscription(state, client.clientId, url, filters) || null
          : Object.values(state.subscriptions || {}).find((sub) => sub.clientId === client.clientId && sub.name === EVENT && sub.callbackUrl === url) || null
      }
      if (target) { removedId = target.id; delete state.subscriptions[target.id]; removed = true }
    })
    if (removedId) await this.onUnsubscribe?.(removedId)
    return { ok: true, removed }
  }

  async subscriptionWindows() {
    return this.store.read(state => Object.values(state.subscriptions || {})
      .filter(sub => sub?.name === EVENT)
      .map(sub => ({ kind: storedFilters(sub).kind, expiresAt: subscriptionExpiresAtMs(sub) })))
  }
  async hasActiveSubscriptions(kind) { return (await this.activeSubscriptions(kind)).length > 0 }
  async activeSubscriptions(kind) {
    const nowMs = this.now()
    return this.store.read((state) => Object.values(state.subscriptions || {}).filter((sub) => sub.name === EVENT && isActiveSubscription(sub, nowMs) && (!kind || !storedFilters(sub).kind || storedFilters(sub).kind === kind)))
  }

  async publishEvent(payload, { t0Mono, stableEventId, subscriptionIds } = {}) {
    const kind = payload?.kind
    if (!['chat', 'task_completed'].includes(kind)) throw new TypeError('dot.event kind must be chat or task_completed')
    const nowIso = new Date(this.now()).toISOString()
    const eventId = stableEventId || `evt_${random(18)}`
    const event = { eventId, name: EVENT, timestamp: nowIso, data: { ...payload, kind, created_at: payload.created_at || nowIso }, cursor: null }
    const subscriptions = (await this.activeSubscriptions(kind)).filter(sub => !subscriptionIds || subscriptionIds.includes(sub.id))
    const postStartMono = this.telemetry?.nowMono()
    this.telemetry?.markWebhookStart({
      eventId,
      kind,
      requestId: payload.request_id,
      taskId: payload.task_id,
      t0Mono,
      postStartMono,
    })
    const results = await Promise.all(subscriptions.map(async (sub) => {
      const fingerprint = subscriptionFingerprint(sub)
      const result = await deliverWithRetry({
        callbackUrl: sub.callbackUrl,
        secret: sub.secret,
        previousSecrets: rotationEntries(sub, this.now()),
        subscriptionId: sub.id,
        event,
        transport: this.webhookTransport,
        // A 410 for this snapshot must not delete a subscription that was
        // refreshed or rotated while delivery/retry was in flight.
        onGone: async (id) => {
          const removed = await this.store.transaction((state) => {
            const current = state.subscriptions[id]
            if (!current || subscriptionFingerprint(current) !== fingerprint) return false
            delete state.subscriptions[id]
            return true
          })
          if (removed) await this.onUnsubscribe?.(id)
        },
      })
      return { id: sub.id, ...result }
    }))
    this.telemetry?.markWebhookDone({
      eventId,
      kind,
      requestId: payload.request_id,
      taskId: payload.task_id,
      postStartMono,
      results,
    })
    return results
  }

  async handle(req, res, pathname) {
    if (pathname === '/.well-known/oauth-protected-resource' || pathname === '/.well-known/oauth-protected-resource/mcp') return json(res, 200, this.protectedResourceMetadata())
    if (pathname === '/.well-known/oauth-authorization-server' || pathname === '/.well-known/openid-configuration' || pathname === '/mcp/.well-known/oauth-authorization-server' || pathname === '/mcp/.well-known/openid-configuration') return json(res, 200, this.authorizationMetadata())
    if (pathname === '/oauth/register') return this.#register(req, res)
    if (pathname === '/oauth/authorize') return this.#authorize(req, res, new URL(req.url, this.baseUrl))
    if (pathname === '/oauth/token') return this.#token(req, res)
    if (pathname === '/mcp') return this.#mcp(req, res)
    return false
  }
}

export { EVENT as DOT_EVENT_NAME, hash as hashToken, resourceMatches }
