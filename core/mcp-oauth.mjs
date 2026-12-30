import crypto from 'node:crypto'
import { parseWebhookSecret, postSignedWebhook, deliverWithRetry, validateCallbackUrl } from './webhook.mjs'

const VERSIONS = ['2025-06-18', '2025-03-26', '2024-11-05']
const EVENT = 'dot.event'
const MAX_BODY = 1024 * 1024
const CODE_TTL = 5 * 60 * 1000
const ACCESS_TTL = 60 * 60 * 1000
const REFRESH_TTL = 30 * 24 * 60 * 60 * 1000
const FORM_TTL = 5 * 60 * 1000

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
function rpcError(id, code, message, data) { return { jsonrpc: '2.0', id: id ?? null, error: { code, message, ...(data ? { data } : {}) } } }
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

export function providerInstructions() {
  return [
    '中文：这是用户在 Alma 里的 ChatGPT Dot 通道。若收到 kind=chat 的 dot.event 且事件载荷已包含 request_id 与 text，可直接处理并调用 dot_reply(request_id, text) 回复（无需先调 dot_read_inbox）；仅在需要确认多条并发待回复请求或载荷不完整时再调用 dot_read_inbox。耗时较长时可用 dot_progress(request_id, text) 报告简短进度。需要派发开发工作时，使用 alma_herdr_dispatch 或 alma_thread_dispatch；用相应 read/status 工具核验结果，完工事件会自动回到 Dot。任务和回复均按 request_id / task_id 匹配，不要把一个请求的答案写给另一个请求。',
    'English: This is the user’s ChatGPT Dot channel inside Alma. When a kind=chat dot.event already includes request_id and text in its payload, respond directly with dot_reply(request_id, text) without calling dot_read_inbox first; call dot_read_inbox only when checking for multiple concurrent pending requests or incomplete payloads. Use dot_progress(request_id, text) for brief updates on longer tasks. Dispatch work with alma_herdr_dispatch or alma_thread_dispatch, inspect results with the read/status tools, and rely on completion events to report back. Never mix request IDs or task IDs.',
    '主动汇报定时任务结果、后台提醒或手动同步摘要时，使用 alma_thread_notify（默认 no_context: true，不触发模型回复或系统锁屏推送）。 Use alma_thread_notify for scheduled task results, background reminders, or manual sync summaries (no_context defaults to true; no new model reply or OS lock-screen push).',
  ].join('\n\n')
}

export class McpOAuthService {
  constructor({ store, baseUrl, tools = {}, webhookTransport, callbackValidator = validateCallbackUrl, telemetry = null, now = () => Date.now() }) {
    this.store = store
    this.baseUrl = stripTrailingSlash(baseUrl)
    this.resource = `${this.baseUrl}/mcp`
    this.tools = tools
    this.webhookTransport = webhookTransport
    this.callbackValidator = callbackValidator
    this.telemetry = telemetry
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
    return [
      ['dot_read_inbox', 'Read pending Alma user messages awaiting a Dot reply.', true, { type: 'object', properties: {}, additionalProperties: false }],
      ['dot_progress', 'Send a brief progress update to one waiting Alma chat request.', false, { type: 'object', properties: { request_id: { type: 'string' }, text: { type: 'string', maxLength: 1000 } }, required: ['request_id', 'text'], additionalProperties: false }],
      ['dot_reply', 'Return the final response to one waiting Alma chat request.', false, { type: 'object', properties: { request_id: { type: 'string' }, text: { type: 'string', maxLength: 100000 } }, required: ['request_id', 'text'], additionalProperties: false }],
      ['alma_list_workspaces', 'List Herdr workspaces and active chats.', true, { type: 'object', properties: {}, additionalProperties: false }],
      ['alma_list_models', 'List Alma providers and models.', true, { type: 'object', properties: {}, additionalProperties: false }],
      ['alma_herdr_dispatch', 'Start a Herdr coding task in a workspace or folder.', false, { type: 'object', properties: { workspace: { type: 'string' }, cwd: { type: 'string' }, agent: { type: 'string' }, model: { type: 'string' }, effort: { type: 'string' }, title: { type: 'string' }, task: { type: 'string' }, watch_completion: { type: 'boolean' } }, required: ['agent', 'task'], additionalProperties: false }],
      ['alma_herdr_send', 'Send follow-up instructions to a Herdr pane.', false, { type: 'object', properties: { pane: { type: 'string' }, task: { type: 'string' }, watch_completion: { type: 'boolean' } }, required: ['pane', 'task'], additionalProperties: false }],
      ['alma_herdr_read', 'Read recent output from a Herdr pane.', true, { type: 'object', properties: { pane: { type: 'string' }, lines: { type: 'integer', minimum: 1, maximum: 500 } }, required: ['pane'], additionalProperties: false }],
      ['alma_thread_dispatch', 'Spawn a new Alma thread or send a prompt to an existing one.', false, { type: 'object', properties: { title: { type: 'string' }, thread_id: { type: 'string' }, model: { type: 'string' }, effort: { type: 'string' }, prompt: { type: 'string' }, watch_completion: { type: 'boolean' } }, required: ['prompt'], additionalProperties: false }],
      ['alma_thread_notify', 'Post a visible notice into an authorized Alma thread (such as a bound Dot DM or dispatched thread) without triggering a model run. Defaults to no_context=true so notices stay out of the next LLM turn unless requested. Delivers via Alma thread sync (not OS push).', false, {
        type: 'object',
        properties: {
          thread_id: { type: 'string' },
          text: { type: 'string', minLength: 1, maxLength: 8000 },
          no_context: { type: 'boolean', default: true },
          idempotency_key: { type: 'string', maxLength: 128 },
        },
        required: ['text'],
        additionalProperties: false,
      }],
      ['alma_thread_read', 'Read recent messages from an Alma thread.', true, { type: 'object', properties: { thread_id: { type: 'string' }, limit: { type: 'integer', minimum: 1, maximum: 100 } }, required: ['thread_id'], additionalProperties: false }],
      ['alma_task_status', 'Inspect task completion watches and deduplication rounds.', true, { type: 'object', properties: { task_id: { type: 'string' } }, additionalProperties: false }],
    ].map(([name, description, readOnly, inputSchema]) => ({ name, description, inputSchema, annotations: { readOnlyHint: readOnly, destructiveHint: false, openWorldHint: !readOnly, idempotentHint: readOnly } }))
  }

  async #callTool(name, args, client) {
    const handler = this.tools[name]
    if (typeof handler !== 'function') throw Object.assign(new Error('Unknown or unavailable tool'), { code: -32601 })
    return handler(args || {}, { clientId: client.clientId, resource: client.resource })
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
      return json(res, 200, rpcResult(id, { protocolVersion, capabilities: { tools: {}, events: {} }, serverInfo: { name: 'alma-dot-plugin', version: '0.1.0' }, instructions: this.instructions }))
    }
    if (message.method === 'server/discover') return json(res, 200, rpcError(id, -32601, 'Method not found'))
    if (message.method === 'ping') return json(res, 200, rpcResult(id, {}))
    if (message.method === 'tools/list') return json(res, 200, rpcResult(id, { tools: this.#toolsList() }))
    if (message.method === 'tools/call') {
      if (typeof params.name !== 'string') return json(res, 200, rpcError(id, -32602, 'Invalid tool name'))
      try {
        const value = await this.#callTool(params.name, params.arguments || {}, client)
        return json(res, 200, rpcResult(id, { content: [{ type: 'text', text: JSON.stringify(value) }], structuredContent: value }))
      } catch (error) {
        return json(res, 200, rpcError(id, error.code || -32603, error.message || 'Tool failed'))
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
          request_id: { type: 'string' }, thread_id: { type: 'string' }, task_id: { type: 'string' },
        },
        additionalProperties: false,
      },
      payloadSchema: {
        type: 'object',
        properties: {
          kind: { type: 'string', enum: ['chat', 'task_completed'] },
          request_id: { type: 'string' }, thread_id: { type: 'string' }, task_id: { type: 'string' },
          from: { type: 'string' }, text: { type: 'string' }, recent: { type: 'string' },
          status: { type: 'string' }, summary: { type: 'string' }, hint: { type: 'string' }, created_at: { type: 'string' },
        },
        additionalProperties: false,
      },
    }
  }

  async #subscribe(params, client) {
    if (params.name !== EVENT || params.delivery?.mode !== 'webhook' || typeof params.delivery.url !== 'string') throw Object.assign(new Error('Invalid subscription request'), { rpcCode: -32602 })
    let filters = {}
    if (params.arguments != null) {
      if (typeof params.arguments !== 'object' || Array.isArray(params.arguments)) throw Object.assign(new Error('Invalid subscription arguments'), { rpcCode: -32602 })
      const keys = Object.keys(params.arguments)
      for (const key of keys) {
        if (key !== 'kind') throw Object.assign(new Error(`Unsupported dot.event filter: ${key}`), { rpcCode: -32602 })
      }
      if (params.arguments.kind !== undefined) {
        if (!['chat', 'task_completed'].includes(params.arguments.kind)) throw Object.assign(new Error('Invalid dot.event kind filter'), { rpcCode: -32602 })
        filters = { kind: params.arguments.kind }
      }
    }
    const secret = params.delivery.secret
    if (!parseWebhookSecret(secret)) throw Object.assign(new Error('Invalid webhook signing secret'), { rpcCode: -32602 })
    try { await this.callbackValidator(params.delivery.url) }
    catch (error) { throw Object.assign(new Error('Webhook callback URL is not allowed'), { rpcCode: -32602, data: { reason: error.code || 'invalid_url' } }) }
    const existing = await this.store.read((state) => Object.values(state.subscriptions).find((sub) => sub.clientId === client.clientId && sub.name === EVENT && sub.callbackUrl === params.delivery.url))
    const subId = existing?.id || `sub_${random(18)}`
    const challenge = random(24)
    let verifyResult
    try {
      verifyResult = await postSignedWebhook({ callbackUrl: params.delivery.url, secret, subscriptionId: subId, event: { type: 'verification', challenge }, transport: this.webhookTransport })
    } catch (error) { verifyResult = { ok: false, status: 0, reason: error.code === 'timeout' ? 'timeout' : 'unreachable' } }
    let echoed = ''
    try { echoed = JSON.parse(verifyResult.body || '{}').challenge || '' } catch {}
    if (!verifyResult.ok || !equal(echoed, challenge)) {
      const reason = verifyResult.reason === 'timeout' ? 'timeout' : verifyResult.status ? 'challenge_failed' : 'unreachable'
      throw Object.assign(new Error('Webhook callback verification failed'), { rpcCode: -32015, data: { reason } })
    }
    const nowMs = this.now()
    const nowIso = new Date(nowMs).toISOString()
    const expiresAt = nowMs + 7 * 24 * 60 * 60 * 1000
    await this.store.transaction((state) => {
      state.subscriptions[subId] = { id: subId, clientId: client.clientId, name: EVENT, filters, callbackUrl: params.delivery.url, secret, createdAt: existing?.createdAt || nowIso, expiresAt, lastVerifiedAt: nowIso }
    })
    return { id: subId, refreshBefore: new Date(expiresAt).toISOString(), cursor: null, truncated: false }
  }

  async #unsubscribe(params, client) {
    const id = params.id || params.subscriptionId
    let removed = false
    await this.store.transaction((state) => {
      let targetId = typeof id === 'string' ? id : null
      if (!targetId && params.name === EVENT && typeof params.delivery?.url === 'string') {
        targetId = Object.values(state.subscriptions).find((sub) => sub.clientId === client.clientId && sub.name === EVENT && sub.callbackUrl === params.delivery.url)?.id || null
      }
      const sub = targetId ? state.subscriptions[targetId] : null
      if (sub && sub.clientId === client.clientId) { delete state.subscriptions[targetId]; removed = true }
    })
    return { ok: true, removed }
  }

  async hasActiveSubscriptions(kind) { return (await this.activeSubscriptions(kind)).length > 0 }
  async activeSubscriptions(kind) {
    const nowMs = this.now()
    return this.store.read((state) => Object.values(state.subscriptions).filter((sub) => sub.name === EVENT && sub.expiresAt > nowMs && (!kind || !sub.filters?.kind || sub.filters.kind === kind)))
  }

  async publishEvent(payload, { t0Mono } = {}) {
    const kind = payload?.kind
    if (!['chat', 'task_completed'].includes(kind)) throw new TypeError('dot.event kind must be chat or task_completed')
    const nowIso = new Date(this.now()).toISOString()
    const eventId = `evt_${random(18)}`
    const event = { eventId, name: EVENT, timestamp: nowIso, data: { ...payload, kind, created_at: payload.created_at || nowIso }, cursor: null }
    const subscriptions = await this.activeSubscriptions(kind)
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
      const result = await deliverWithRetry({
        callbackUrl: sub.callbackUrl,
        secret: sub.secret,
        subscriptionId: sub.id,
        event,
        transport: this.webhookTransport,
        onGone: async (id) => this.store.transaction((state) => { delete state.subscriptions[id] }),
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
