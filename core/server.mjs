import http from 'node:http'
import crypto from 'node:crypto'
import os from 'node:os'
import path from 'node:path'
import { createAttachments } from './attachments.mjs'
import { checkThread, readMessage } from './thread-page.mjs'
import { bindOrigins } from './origin.mjs'
import { StateStore, defaultStatePath, isNotifyThreadId } from './state.mjs'
import { McpOAuthService } from './mcp-oauth.mjs'
import { OpenAICompatServer } from './openai-compat.mjs'
import { CompletionWatcher } from './watcher.mjs'
import { createAlmaRunner, createAlmaTools } from './alma-cli.mjs'
import { LatencyLogger } from './telemetry.mjs'
import { ActivityTracker } from './activity.mjs'
import { ContinuityManager } from './continuity.mjs'
import { ApprovalGate, ProactiveMessenger } from './proactive.mjs'
import { QuickFollowUpBridge, MAX_CONCURRENT_HOLD_SESSIONS, isOfficialChatSubscription } from './quick-followup.mjs'
import { destroyWebhookAgent } from './webhook.mjs'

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
  replyTimeoutSec = 0,
  pollIntervalMs = 5000,
  instantAck = true,
  cleanContext = true,
  smoothStream = true,
  crossThreadContinuity = true,
  progressToastDelayMs = 1200,
  detachedTtlMs = 0,
  approvalMode = 'off',
  dotWebUrl = 'https://chatgpt.com',
  almaApiBase = null,
  defaultNotifyThreadId = '',
  allowedNotifyThreadIds = [],
  quickFollowUpSeconds = 0,
  quickFollowUpThreadId = '',
  quickFollowUpMaxChain = 8,
  quickFollowUpMaxConcurrent = MAX_CONCURRENT_HOLD_SESSIONS,
  quickFollowUpPickupTimeoutMs = 60000,
  latencyLogPath,
  telemetryEnabled = true,
  localApiKey = process.env.ALMA_DOT_LOCAL_API_KEY || crypto.randomBytes(32).toString('base64url'),
  runner = createAlmaRunner(),
  watcherRunner = runner,
  attachmentOptions,
  webhookTransport,
  callbackValidator,
  parseHerdrStatus,
  onActivityStatusChange = null,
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
  let proactive
  let quickFollowUp
  const continuity = new ContinuityManager({
    store,
    almaApiBase: almaApiBase || '',
    enabled: crossThreadContinuity !== false,
  })
  let cachedDisplayName = 'ChatGPT Dot'
  if (almaApiBase) {
    void continuity.discoverDotBot().then((info) => {
      if (info?.name) cachedDisplayName = info.name
    }).catch(() => {})
  }
  const getDisplayName = () => cachedDisplayName
  const approval = new ApprovalGate({
    mode: approvalMode,
    ui: context?.ui || null,
    getDisplayName,
  })
  const activity = new ActivityTracker({
    ui: context?.ui || null,
    getDisplayName,
    progressToastDelayMs,
    onCancel: (reqId) => { void compat?.cancel(reqId) },
    onStatusChange: onActivityStatusChange,
    onLabelChange: (reqId, label) => { compat?.emitLiveStatus(reqId, label, { reasoning: false }) },
  })
  const mcp = new McpOAuthService({
    store,
    baseUrl: publicBaseUrl,
    webhookTransport,
    callbackValidator,
    telemetry,
    onToolCall: ({ toolName, requestId, clientId, args }) => {
      const toolThreadId = typeof args?.thread_id === 'string' && args.thread_id.trim() ? args.thread_id.trim() : undefined
      quickFollowUp?.noteClientToolActivity(clientId, toolName, requestId, toolThreadId)
      const hit = activity.markToolCall({ toolName, requestId })
      if (hit?.requestId && hit.label && toolName !== 'dot_progress' && toolName !== 'dot_reply' && toolName !== 'dot_reply_chunk') {
        compat?.emitLiveStatus(hit.requestId, hit.label)
      }
    },
  })
  const origins = bindOrigins(context)
  let notifyThreadId = defaultNotifyThreadId
  const files = createAttachments({ runner, dir: path.join(path.dirname(store.path), 'attachments'), ...attachmentOptions })
  await files.ready
  const verifySoleOfficialClient = async (expectedClientId = null, expectedSubId = null) => {
    const subs = await mcp.activeSubscriptions('chat')
    if (subs.length !== 1) return { ok: false, reason: 'subscription_count' }
    const [sub] = subs
    if (!isOfficialChatSubscription(sub)) return { ok: false, reason: 'not_official_subscription' }
    if (expectedClientId && sub.clientId !== expectedClientId) return { ok: false, reason: 'client_mismatch' }
    if (expectedSubId && sub.id !== expectedSubId) return { ok: false, reason: 'subscription_mismatch' }
    const bound = await store.read((s) => Boolean(sub.clientId) &&
      Object.hasOwn(s.clients || {}, sub.clientId) &&
      s.clients[sub.clientId]?.clientId === sub.clientId)
    if (!bound) return { ok: false, reason: 'client_unbound' }
    return { ok: true, clientId: sub.clientId, subscriptionId: sub.id }
  }
  const publishChatEvent = async (event, opts) => {
    const results = await mcp.publishEvent(event, opts)
    if (event?.kind === 'chat' && Array.isArray(results)) {
      const okResults = results.filter((r) => r?.ok && typeof r.id === 'string')
      if (okResults.length === 1) {
        const subs = await mcp.activeSubscriptions('chat')
        const deliveredSub = subs.length === 1 && subs[0]?.id === okResults[0].id ? subs[0] : null
        if (deliveredSub && isOfficialChatSubscription(deliveredSub)) {
          quickFollowUp?.recordTurnSubscription(event.request_id, {
            subscriptionId: deliveredSub.id,
            clientId: deliveredSub.clientId,
          })
        }
      }
    }
    return results
  }
  compat = new OpenAICompatServer({
    store,
    origins,
    maxBodyBytes: 72 * 1024 * 1024,
    validateThreadId: isNotifyThreadId,
    prepareAttachments: async (input) => (await files.prepareAttachments(input)).attachments,
    deliverReply: async ({ request_id, thread_id, text }) => {
      if (!isNotifyThreadId(thread_id)) throw new Error('Missing originating thread')
      return almaTools.alma_thread_notify({ thread_id, text, no_context: false, timeout_ms: 30000, idempotency_key: 'reply.' + request_id })
    },
    apiKey: localApiKey,
    port: Number(port),
    replyTimeoutSec: Number(replyTimeoutSec),
    hasActiveSubscriptions: (kind) => mcp.hasActiveSubscriptions(kind),
    publishEvent: (event, opts) => quickFollowUp ? quickFollowUp.interceptPublishEvent(event, opts) : publishChatEvent(event, opts),
    publicBaseUrl,
    instantAck,
    cleanContext,
    smoothStream,
    detachedTtlMs,
    continuity,
    isManagedSteerLocal: (requestId) => quickFollowUp?.isManagedLocalId(requestId) || false,
    overlaySessionStatus: (item) => quickFollowUp ? quickFollowUp.overlaySessionStatus(item) : item,
    onControl: (msg) => quickFollowUp ? quickFollowUp.handleLocalControl(msg) : null,
    onCancel: (requestId, reason) => quickFollowUp?.noteLocalCancelled(requestId, reason),
    onActivity: (kind, payload) => {
      if (kind === 'start') activity.start(payload.requestId, { threadId: payload.threadId })
      else if (kind === 'accepted') activity.markAccepted(payload.requestId)
      else if (kind === 'progress' || kind === 'status') activity.update(payload.requestId, payload.label, { explicit: true })
      else if (kind === 'needs_input') {
        activity.update(payload.requestId, `等你补充：${payload.label}`, { explicit: true })
      } else if (kind === 'first_body') activity.markFirstBody(payload.requestId)
      else if (kind === 'finish') {
        activity.finish(payload.requestId)
        if (payload.threadId) proactive?.onThreadIdle(payload.threadId)
      }
    },
    telemetry,
  })
  quickFollowUp = new QuickFollowUpBridge({
    publishEvent: publishChatEvent,
    verifySoleOfficialClient,
    compat,
    telemetry,
    config: {
      quickFollowUpSeconds,
      quickFollowUpThreadId,
      quickFollowUpMaxChain,
      quickFollowUpMaxConcurrent,
      quickFollowUpPickupTimeoutMs,
    },
  })
  if (watch) {
    watcher = new CompletionWatcher({
      store,
      runner: watcherRunner,
      runStatusCheck: task => checkThread(runner, task),
      context,
      pollIntervalMs: Number(pollIntervalMs),
      ...(parseHerdrStatus ? { parseStatus: parseHerdrStatus } : {}),
      publishEvent: (event, options = {}) => mcp.publishEvent(event, {
        stableEventId: options.eventId, subscriptionIds: options.subscriptionIds,
      }),
    })
    mcp.onUnsubscribe = (id) => watcher.markSubscriptionRemoved(id)
    await watcher.start()
  }
  const allowedThreads = Array.isArray(allowedNotifyThreadIds) ? [...allowedNotifyThreadIds] : []
  async function resolveAuthorizedNotifyThread(requestedThreadId) {
    if (requestedThreadId === undefined) {
      const configured = notifyThreadId || allowedThreads[0]
      if (configured !== undefined) {
        if (!isNotifyThreadId(configured)) throw new Error('Configured notification thread ID is invalid. Check defaultNotifyThreadId and allowedNotifyThreadIds.')
        return configured
      }
      const known = await store.read((state) => Object.keys(state.knownDotThreads || {}))
      if (known.length === 1 && isNotifyThreadId(known[0])) return known[0]
      if (almaApiBase) {
        const bot = await continuity.discoverDotBot().catch(() => null)
        if (bot?.dmThreadId && isNotifyThreadId(bot.dmThreadId)) return bot.dmThreadId
      }
      throw new Error('Specify thread_id or set defaultNotifyThreadId. No unambiguous notification target.')
    }
    if (!isNotifyThreadId(requestedThreadId)) throw new TypeError('Invalid thread_id: expected 6–101 letters, digits, underscores or hyphens, starting with a letter or digit.')
    // Explicit targets are authorized by the user's Alma account. No plugin allowlist.
    if (Object.hasOwn(Object.prototype, requestedThreadId)) throw new Error('Invalid thread_id')
    return requestedThreadId
  }
  async function resolveProactiveThread() {
    const configured = notifyThreadId || allowedThreads[0]
    if (configured && isNotifyThreadId(configured)) return configured
    if (almaApiBase) {
      const bot = await continuity.discoverDotBot().catch(() => null)
      if (bot?.dmThreadId && isNotifyThreadId(bot.dmThreadId)) return bot.dmThreadId
    }
    const latest = await store.read((state) => {
      const entries = Object.entries(state.knownDotThreads || {})
        .filter(([id, rec]) => isNotifyThreadId(id) && Number.isFinite(Number(rec?.lastSeenAt)))
        .sort((a, b) => Number(b[1].lastSeenAt) - Number(a[1].lastSeenAt))
      return entries[0]?.[0]
    })
    if (latest) return latest
    throw new Error('Specify thread_id or set defaultNotifyThreadId. No Dot thread found yet.')
  }
  const almaTools = createAlmaTools({ runner, watcher, context, store, resolveAuthorizedNotifyThread })
  proactive = new ProactiveMessenger({
    almaNotify: almaTools.alma_thread_notify,
    resolveDefaultThread: resolveProactiveThread,
    continuity,
    ui: context?.ui || null,
    getDisplayName,
    almaApiBase: almaApiBase || '',
    store,
  })
  const gated = (name, fn) => async (args) => approval.guard(name, args, () => fn(args))
  const wrappedAlmaTools = {
    ...almaTools,
    alma_herdr_dispatch: gated('alma_herdr_dispatch', almaTools.alma_herdr_dispatch),
    alma_herdr_send: gated('alma_herdr_send', almaTools.alma_herdr_send),
    alma_thread_dispatch: gated('alma_thread_dispatch', almaTools.alma_thread_dispatch),
    alma_thread_notify: async (args) => {
      // Direct HTTP first whenever an API base exists and the trimmed body
      // fits (≤8000) — including calls carrying an idempotency_key, whose
      // dedupe is now owned by ProactiveMessenger via the shared
      // `notifyIdempotency` store. This avoids the CLI path blocking for up
      // to ~120s retrying on a busy (409) thread. Bodies >8000, a missing
      // base, or a non-2xx direct response fall back to the CLI tool below.
      if (almaApiBase && typeof args?.text === 'string' && args.text.trim().length > 0 && args.text.trim().length <= 8000) {
        const targetThread = await resolveAuthorizedNotifyThread(args.thread_id)
        return proactive.sendMessage({
          text: args.text,
          thread_id: targetThread,
          in_context: args.no_context === false,
          alert: true,
          idempotency_key: args.idempotency_key,
          preferDirectHttp: true,
          timeout_ms: args.timeout_ms,
        })
      }
      const result = await almaTools.alma_thread_notify(args)
      if (result?.ok) {
        if (result.no_context === false) {
          void continuity.recordExchange({ threadId: result.thread_id, assistantText: args?.text || '', kind: 'proactive' })
        }
        if (!result.deduplicated) proactive.notifyToast(args?.text || '')
      }
      return result
    },
  }
  mcp.setTools({
    ...wrappedAlmaTools,
    alma_cancel_watch: gated('alma_cancel_watch', async ({ task_id }) => watcher ? watcher.cancelWatch(task_id) : { ok: false, reason: 'watcher_disabled' }),
    alma_read_message: args => readMessage(runner, args),
    dot_read_inbox: (args) => compat.readInboxPage(args),
    dot_read_attachment: async (args) => files.read(args),
    dot_retry_reply: async ({ request_id }) => compat.retryDelivery(request_id),
    alma_send_file: gated('alma_send_file', async (args) => {
      if (!args.thread_id) throw new Error('Specify thread_id for the attachment')
      return files.send({ ...args, thread_id: await resolveAuthorizedNotifyThread(args.thread_id) })
    }),
    dot_cancel_request: async (args, ctx) => quickFollowUp.handleDotCancel(args, ctx),
    dot_delivery_status: async () => ({
      pending: compat.listPendingDeliveries().map(({ text, ...metadata }) => metadata),
      queued_proactive: proactive.queuedCount(),
      watcher: await watcher?.getWatcherHealth(),
      undelivered_events: (await watcher?.listPendingEvents())?.length ?? 0,
    }),
    dot_progress: (args, ctx) => quickFollowUp.handleDotProgress(args, ctx),
    dot_reply_chunk: (args, ctx) => quickFollowUp.handleDotReplyChunk(args, ctx),
    dot_reply: (args, ctx) => quickFollowUp.handleDotReply(args, ctx),
    dot_message_user: (args) => proactive.sendMessage({ ...args, preferDirectHttp: Boolean(almaApiBase) }),
  })
  await compat.restore({ deferDelivery: true })
  const server = http.createServer(async (req, res) => {
    let pathname = '/'
    try { pathname = new URL(req.url || '/', 'http://127.0.0.1').pathname } catch {}
    if (pathname === '/health' && req.method === 'GET') return json(res, 200, { ok: true, provider: 'chatgpt-dot', version: '0.4.3', toolCount: Object.keys(mcp.tools).length })
    if (pathname.startsWith('/v1/')) {
      if (req.headers['cf-connecting-ip'] || req.headers['x-forwarded-for'] || req.headers['x-real-ip']) {
        return json(res, 403, { error: { message: 'Loopback direct access only', type: 'permission_error' } })
      }
      try {
        return await compat.handle(req, res, pathname)
      } catch {
        if (!res.headersSent) return json(res, 500, { error: { message: 'Local request handling failed', type: 'server_error' } })
        res.destroy()
        return
      }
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
    activity,
    continuity,
    proactive,
    approval,
    quickFollowUp,
    dotWebUrl,
    getDisplayName,
    server,
    setDefaultNotifyThreadId: (value) => { notifyThreadId = typeof value === 'string' ? value : '' },
    getDefaultNotifyThreadId: () => notifyThreadId,
    setQuickFollowUpConfig: (patch = {}) => quickFollowUp.setConfig(patch),
    getQuickFollowUpConfig: () => quickFollowUp.getConfig(),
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
      quickFollowUp.dispose()
      if (watcher) await watcher.dispose()
      origins.dispose()
      activity.dispose()
      proactive.dispose()
      await compat.close()
      await compat.flush()
      await store.read(() => null).catch(() => {})
      await files.dispose()
      await telemetry.flush()
      destroyWebhookAgent()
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
