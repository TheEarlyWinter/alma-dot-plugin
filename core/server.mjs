import http from 'node:http'
import crypto from 'node:crypto'
import os from 'node:os'
import path from 'node:path'
import { StateStore, defaultStatePath, isNotifyThreadId, latestKnownDotThread } from './state.mjs'
import { McpOAuthService } from './mcp-oauth.mjs'
import { OpenAICompatServer } from './openai-compat.mjs'
import { CompletionWatcher } from './watcher.mjs'
import { createAlmaRunner, createAlmaTools } from './alma-cli.mjs'
import { LatencyLogger } from './telemetry.mjs'

function loopbackHost(host) { return ['127.0.0.1', '::1', 'localhost'].includes(String(host).replace(/^\[|\]$/g, '').toLowerCase()) }
function json(res, status, body) {
  const text = JSON.stringify(body)
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'content-length': Buffer.byteLength(text) })
  res.end(text)
}
function basePathOf(baseUrl) {
  const url = new URL(baseUrl)
  const pathname = url.pathname.replace(/\/+$/, '')
  return pathname === '/' ? '' : pathname
}
function routePath(pathname, prefix) {
  if (prefix && (pathname === prefix || pathname.startsWith(`${prefix}/`))) return pathname.slice(prefix.length) || '/'
  return pathname
}

export async function createDotServer({
  host = '127.0.0.1',
  port = 49725,
  baseUrl = process.env.DOT_PUBLIC_BASE_URL || 'https://dot.example.com',
  statePath = process.env.ALMA_DOT_STATE_PATH || defaultStatePath(),
  replyTimeoutSec = 240,
  pollIntervalMs = 5000,
  instantAck = true,
  defaultNotifyThreadId = '',
  allowedNotifyThreadIds = [],
  latencyLogPath,
  telemetryEnabled = true,
  localApiKey = process.env.ALMA_DOT_LOCAL_API_KEY || crypto.randomBytes(32).toString('base64url'),
  runner = createAlmaRunner(),
  webhookTransport,
  callbackValidator,
  parseHerdrStatus,
  context,
  watch = true,
} = {}) {
  if (!loopbackHost(host)) throw new Error('Alma Dot local server must bind only to loopback (127.0.0.1 or ::1)')
  if (!Number.isInteger(Number(port)) || Number(port) < 0 || Number(port) > 65535) throw new Error('Invalid local provider port')
  const publicBaseUrl = String(baseUrl).replace(/\/+$/, '')
  const basePath = basePathOf(publicBaseUrl)
  const store = await new StateStore(statePath).init()
  const hadCredentials = Boolean(await store.read((state) => state.oauthCredentials))
  const oauthCredentials = await store.ensureOAuthCredentials()
  const resolvedLatencyPath = latencyLogPath ?? path.join(path.dirname(store.path), 'latency.jsonl')
  const telemetry = new LatencyLogger({ filePath: resolvedLatencyPath, enabled: telemetryEnabled })
  let watcher
  let compat
  const mcp = new McpOAuthService({ store, baseUrl: publicBaseUrl, webhookTransport, callbackValidator, telemetry })
  compat = new OpenAICompatServer({
    apiKey: localApiKey,
    port: Number(port),
    replyTimeoutSec: Number(replyTimeoutSec),
    hasActiveSubscriptions: (kind) => mcp.hasActiveSubscriptions(kind),
    publishEvent: (event, opts) => mcp.publishEvent(event, opts),
    publicBaseUrl,
    instantAck,
    telemetry,
  })
  if (watch) {
    watcher = new CompletionWatcher({
      store,
      runner,
      context,
      pollIntervalMs: Number(pollIntervalMs),
      ...(parseHerdrStatus ? { parseStatus: parseHerdrStatus } : {}),
      publishEvent: (event) => mcp.publishEvent(event),
    })
    await watcher.start()
  }
  const allowedThreads = Array.isArray(allowedNotifyThreadIds) ? [...allowedNotifyThreadIds] : []
  async function resolveAuthorizedNotifyThread(requestedThreadId) {
    if (requestedThreadId === undefined) {
      const configured = defaultNotifyThreadId || allowedThreads[0]
      if (configured !== undefined) {
        if (!isNotifyThreadId(configured)) throw new Error('Configured notification thread ID is invalid. Check defaultNotifyThreadId and allowedNotifyThreadIds.')
        return configured
      }
      const recent = await store.read((state) => latestKnownDotThread(state.knownDotThreads))
      if (recent) return recent
      throw new Error('No authorized default notification thread. Set defaultNotifyThreadId or allowedNotifyThreadIds, or chat with ChatGPT Dot in the target thread first.')
    }
    if (!isNotifyThreadId(requestedThreadId)) throw new TypeError('Invalid thread_id: expected 6–101 letters, digits, underscores or hyphens, starting with a letter or digit.')
    if (requestedThreadId === defaultNotifyThreadId || allowedThreads.includes(requestedThreadId)) return requestedThreadId
    const authorized = await store.read((state) => Object.hasOwn(state.knownDotThreads ?? {}, requestedThreadId)
      || Object.values(state.tasks ?? {}).some((task) => task?.thread_id === requestedThreadId))
    if (!authorized) throw new Error('Notification thread is not authorized. Configure the thread ID or chat with ChatGPT Dot in the target thread first.')
    return requestedThreadId
  }
  const almaTools = createAlmaTools({ runner, watcher, context, store, resolveAuthorizedNotifyThread })
  mcp.setTools({
    ...almaTools,
    dot_read_inbox: async () => ({ pending: compat.readInbox() }),
    dot_progress: async ({ request_id, text }) => compat.progress(request_id, text),
    dot_reply: async ({ request_id, text }) => compat.reply(request_id, text),
  })
  const server = http.createServer(async (req, res) => {
    let pathname = '/'
    try { pathname = new URL(req.url || '/', 'http://127.0.0.1').pathname } catch {}
    if (pathname === '/health' && req.method === 'GET') return json(res, 200, { ok: true, provider: 'chatgpt-dot' })
    if (pathname.startsWith('/v1/')) {
      if (req.headers['cf-connecting-ip'] || req.headers['x-forwarded-for'] || req.headers['x-real-ip']) {
        return json(res, 403, { error: { message: 'Loopback direct access only', type: 'permission_error' } })
      }
      return compat.handle(req, res, pathname)
    }
    const publicPath = routePath(pathname, basePath)
    try {
      const handled = await mcp.handle(req, res, publicPath)
      if (handled !== false) return handled
      return json(res, 404, { error: 'not_found' })
    } catch (error) {
      if (!res.headersSent) return json(res, error.statusCode || 500, { error: 'internal_error' })
      res.destroy()
    }
  })
  let listening = false
  let actualPort = Number(port)
  return {
    host,
    get port() { return actualPort },
    baseUrl: publicBaseUrl,
    statePath: store.path,
    latencyLogPath: telemetry.filePath,
    localApiKey,
    oauthCredentials,
    credentialsCreated: !hadCredentials,
    store,
    telemetry,
    mcp,
    compat,
    watcher,
    server,
    async listen() {
      if (listening) return this
      await new Promise((resolve, reject) => {
        const onError = (error) => { server.off('listening', onListen); reject(error) }
        const onListen = () => { server.off('error', onError); resolve() }
        server.once('error', onError)
        server.once('listening', onListen)
        server.listen(Number(port), host)
      })
      const address = server.address()
      actualPort = typeof address === 'object' && address ? address.port : Number(port)
      compat.port = actualPort
      listening = true
      return this
    },
    async close() {
      if (watcher) await watcher.dispose()
      compat.close()
      await telemetry.flush()
      if (server.listening) {
        const closed = new Promise((resolve) => server.close(resolve))
        server.closeIdleConnections?.()
        server.closeAllConnections?.()
        await closed
      }
      listening = false
    },
  }
}

export { basePathOf, routePath }
