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
import { destroyWebhookAgent } from './webhook.mjs'
import { FollowUpRelay, NEXT_INSTRUCTION, normalizeFollowUpConfig } from './followup-relay.mjs'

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
  followUpHoldSec = 0,
  followUpThreadId = '',
  followUpClaimSec = 10,
  followUpMaxChain = 4,
  replyWatchdogMs = 15000,
  slimChatEvent = false,
  handleServerDiscover = false,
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
  const origins = bindOrigins(context)
  const mcp = new McpOAuthService({
    store,
    baseUrl: publicBaseUrl,
    webhookTransport,
    callbackValidator,
    telemetry,
    onToolCall: ({ toolName, requestId }) => {
      const hit = activity.markToolCall({ toolName, requestId })
      if (hit?.requestId && hit.label && toolName !== 'dot_progress' && toolName !== 'dot_reply' && toolName !== 'dot_reply_chunk') {
        compat?.emitLiveStatus(hit.requestId, hit.label)
      }
    },
  })
  mcp.handleServerDiscover = handleServerDiscover === true
  const latencyTelemetry = telemetry
  let followUpConfig = normalizeFollowUpConfig({
    followUpHoldSec,
    followUpThreadId,
    followUpClaimSec,
    followUpMaxChain,
    replyWatchdogMs,
  })
  let notifyThreadId = defaultNotifyThreadId
  const applyFollowUpConfig = (patch = {}) => {
    followUpConfig = normalizeFollowUpConfig({
      followUpHoldSec: patch.followUpHoldSec ?? followUpConfig.followUpHoldSec,
      followUpThreadId: patch.followUpThreadId ?? followUpConfig.followUpThreadId,
      followUpClaimSec: patch.followUpClaimSec ?? followUpConfig.followUpClaimSec,
      followUpMaxChain: patch.followUpMaxChain ?? followUpConfig.followUpMaxChain,
      replyWatchdogMs: patch.replyWatchdogMs ?? followUpConfig.watchdogMs,
    })
    followUpRelay.setConfig(followUpConfig)
    compat?.setSlimChatEvent(slimChatEventEnabled, followUpConfig.followUpThreadId)
    return followUpConfig
  }
  const followUpRelay = new FollowUpRelay({
    publishEvent: (event, opts) => mcp.publishEvent(event, opts),
    claimPage: (args) => compat?.readInboxPage(args),
    pendingStatus: (requestId) => compat?.pendingStatus(requestId) ?? 'unknown',
    telemetry: latencyTelemetry,
    config: followUpConfig,
  })
  const files = createAttachments({ runner, dir: path.join(path.dirname(store.path), 'attachments'), ...attachmentOptions })
  let slimChatEventEnabled = slimChatEvent === true
  let discoverEnabled = handleServerDiscover === true
  const applyExperimentConfig = (patch = {}) => {
    if (Object.hasOwn(patch, 'slimChatEvent')) slimChatEventEnabled = patch.slimChatEvent === true
    if (Object.hasOwn(patch, 'handleServerDiscover')) discoverEnabled = patch.handleServerDiscover === true
    compat?.setSlimChatEvent(slimChatEventEnabled, followUpConfig.followUpThreadId)
    mcp.handleServerDiscover = discoverEnabled
  }
  await files.ready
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
    publishEvent: (event, opts) =>
      followUpRelay.enabled ? followUpRelay.publish(event, opts) : mcp.publishEvent(event, opts),
    publicBaseUrl,
    instantAck,
    cleanContext,
    smoothStream,
    detachedTtlMs,
    continuity,
    slimChatEvent,
    followUpThreadId,
    onActivity: (kind, payload) => {
      if (kind === 'start') activity.start(payload.requestId, { threadId: payload.threadId })
      else if (kind === 'accepted') activity.markAccepted(payload.requestId)
      else if (kind === 'progress' || kind === 'status') activity.update(payload.requestId, payload.label, { explicit: true, showToastNow: true })
      else if (kind === 'needs_input') {
        activity.update(payload.requestId, `等你补充：${payload.label}`, { explicit: true, showToastNow: true })
        context?.ui?.showNotification?.(`${getDisplayName()}需要你补充或确认：${String(payload.label || '').slice(0, 100)}`, { type: 'warning', duration: 12000 })
      } else if (kind === 'first_body') activity.markFirstBody(payload.requestId)
      else if (kind === 'finish') {
        activity.finish(payload.requestId)
        if (payload.threadId) proactive?.onThreadIdle(payload.threadId)
      }
    },
    telemetry,
  })
  compat.setSlimChatEvent(slimChatEventEnabled, followUpConfig.followUpThreadId)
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
  })
  const gated = (name, fn) => async (args) => approval.guard(name, args, () => fn(args))
  const wrappedAlmaTools = {
    ...almaTools,
    alma_herdr_dispatch: gated('alma_herdr_dispatch', almaTools.alma_herdr_dispatch),
    alma_herdr_send: gated('alma_herdr_send', almaTools.alma_herdr_send),
    alma_thread_dispatch: gated('alma_thread_dispatch', almaTools.alma_thread_dispatch),
    alma_thread_notify: async (args) => {
      if (almaApiBase && !args?.idempotency_key && typeof args?.text === 'string' && args.text.trim().length > 0 && args.text.trim().length <= 8000) {
        const targetThread = await resolveAuthorizedNotifyThread(args.thread_id)
        return proactive.sendMessage({
          text: args.text,
          thread_id: targetThread,
          in_context: args.no_context === false,
          alert: true,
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
  // dot_reply with the opt-in same-turn follow-up relay. The SSE for the
  // current request is fully finished by compat.reply() before this
  // wrapper considers holding the MCP HTTP response open. A duplicate
  // dot_reply returns { ok:true, duplicate:true } from compat and never
  // opens a hold window (the `next` payload is only attached to the first
  // accepted reply).
  const dotReplyWithRelay = async ({ request_id, text, steer_version }, { clientId, signal } = {}) => {
    const result = await compat.reply(request_id, text, { steer_version })
    // A retry of an already-accepted dot_reply (upstream hold timed out and
    // resent the same request_id) is a safe no-op: report success to the
    // cloud, never write a second copy, never open another hold window.
    if (result?.idempotent_duplicate) {
      // The upstream resent this dot_reply, which means it gave up on the
      // original held HTTP response: kill that (now dead) window so the
      // next user message can never be routed into a dead connection.
      followUpRelay.abortWindow(request_id, 'duplicate_retry')
      return { ok: true, request_id, duplicate: true }
    }
    if (!result?.ok || result.duplicate) return result
    // A claimed follow-up answered with a real dot_reply disarms its
    // watchdog exactly like progress / chunk / cancel do. Passing clientId
    // also settles a still-open claim (cloud replied straight to `next`
    // without calling dot_read_inbox first).
    followUpRelay.noteProgress(request_id, { clientId })
    if (!followUpRelay.enabled) return result
    // compat.reply has already removed the pending entry by now; the
    // accepted result carries thread_id for exactly this handoff.
    const threadId = result.thread_id
    const chainDepth = result.chainDepth ?? 0
    if (!threadId) return result
    const ticket = await followUpRelay.wait(request_id, { thread_id: threadId, chainDepth }, { signal, clientId, chainDepth: followUpRelay.depthOf(request_id) ?? chainDepth })
    if (!ticket) return result
    return {
      ...result,
      follow_up_available: true,
      next: {
        request_id: ticket.request_id,
        thread_id: ticket.thread_id,
        text: ticket.text,
        instruction: NEXT_INSTRUCTION,
      },
    }
  }
  mcp.setTools({
    ...wrappedAlmaTools,
    alma_cancel_watch: gated('alma_cancel_watch', async ({ task_id }) => watcher ? watcher.cancelWatch(task_id) : { ok: false, reason: 'watcher_disabled' }),
    alma_read_message: args => readMessage(runner, args),
    dot_read_inbox: async (args, { clientId } = {}) => {
      // One readInboxPage call only: a second call for the claim would drop
      // the caller's offset/limit paging and could return a different page.
      const page = compat.readInboxPage(args)
      if (page?.ok && page?.found) {
        followUpRelay.claim({ request_id: args?.request_id, thread_id: page.thread_id, clientId })
      }
      return page
    },
    dot_read_attachment: async (args) => files.read(args),
    dot_retry_reply: async ({ request_id }) => compat.retryDelivery(request_id),
    alma_send_file: gated('alma_send_file', async (args) => {
      if (!args.thread_id) throw new Error('Specify thread_id for the attachment')
      return files.send({ ...args, thread_id: await resolveAuthorizedNotifyThread(args.thread_id) })
    }),
    dot_cancel_request: async ({ request_id }) => {
      const result = await compat.cancel(request_id)
      followUpRelay.noteCancelled(request_id)
      return result
    },
    dot_delivery_status: async () => ({
      pending: compat.listPendingDeliveries().map(({ text, ...metadata }) => metadata),
      queued_proactive: proactive.queuedCount(),
      watcher: await watcher?.getWatcherHealth(),
      undelivered_events: (await watcher?.listPendingEvents())?.length ?? 0,
    }),
    dot_progress: async ({ request_id, text, phase, steer_version }, { clientId } = {}) => {
      const result = compat.progress(request_id, text, { phase, steer_version })
      if (result?.ok) followUpRelay.noteProgress(request_id, { clientId })
      return result
    },
    dot_reply_chunk: async (args, { clientId } = {}) => {
      const result = await compat.chunk(args)
      if (result?.ok && !result.duplicate) followUpRelay.noteProgress(args?.request_id, { clientId })
      return result
    },
    dot_reply: dotReplyWithRelay,
    dot_message_user: (args) => proactive.sendMessage({ ...args, preferDirectHttp: Boolean(almaApiBase) }),
  })
  await compat.restore({ deferDelivery: true })
  const server = http.createServer(async (req, res) => {
    let pathname = '/'
    try { pathname = new URL(req.url || '/', 'http://127.0.0.1').pathname } catch {}
    if (pathname === '/health' && req.method === 'GET') return json(res, 200, { ok: true, provider: 'chatgpt-dot', version: '0.4.0', toolCount: Object.keys(mcp.tools).length })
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
    dotWebUrl,
    getDisplayName,
    server,
    followUpRelay,
    getFollowUpConfig: () => followUpConfig,
    setFollowUpConfig: (patch = {}) => applyFollowUpConfig(patch),
    setExperimentConfig: (patch) => applyExperimentConfig(patch),
    setDefaultNotifyThreadId: (value) => { notifyThreadId = typeof value === 'string' ? value : '' },
    getDefaultNotifyThreadId: () => notifyThreadId,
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
      followUpRelay.dispose()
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

export { basePathOf, routePath, normalizeFollowUpConfig, FollowUpRelay }
