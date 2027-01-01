import { createAlmaRunner } from './alma-cli.mjs'
import { bindChatPanel, panelPage } from './panel.mjs'
import { createDotServer } from './server.mjs'

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c])
}
function disposeOf(value) {
  if (typeof value === 'function') return value
  if (value?.dispose) return () => value.dispose()
  return () => {}
}

export function isDotChatTarget(target = {}) {
  if (!target || typeof target !== 'object') return false
  const providerId = typeof target.providerId === 'string' ? target.providerId.trim() : ''
  if (providerId === 'chatgpt-dot' || providerId === 'plugin:alma-dot-plugin:chatgpt-dot') {
    return true
  }
  const model = typeof target.model === 'string' ? target.model.trim() : ''
  if (model === 'plugin:alma-dot-plugin:chatgpt-dot:dot' || model.startsWith('plugin:alma-dot-plugin:chatgpt-dot:')) {
    return true
  }
  // Alma host's thread.activated splits "plugin:alma-dot-plugin:chatgpt-dot:dot" at the first ":",
  // yielding { providerId: "plugin", model: "alma-dot-plugin:chatgpt-dot:dot" }.
  if ((!providerId || providerId === 'plugin') && (model === 'alma-dot-plugin:chatgpt-dot:dot' || model.startsWith('alma-dot-plugin:chatgpt-dot:'))) {
    return true
  }
  return false
}

// The text CLI omits tab_id. Only the watcher needs this identity, not the
// public chat list. Fall back to the CLI for older versions of Alma.
export function createWatcherRunner(runner, base = process.env.ALMA_API_URL || 'http://127.0.0.1:23001') {
  return async (args, options) => {
    if (args[0] === 'herdr' && args[1] === 'chats') {
      try {
        const url = new URL('/api/herdr/workspaces', base)
        if (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname)) throw new Error('Non-local Alma')
        const res = await fetch(url, { signal: AbortSignal.timeout(5000), redirect: 'error' })
        if (res.ok) {
          const { workspaces } = await res.json()
          const rows = workspaces.flatMap(ws => (ws.chats || []).map(c => ({
            pane: c.pane_id, status: c.status, agent: c.agent, title: c.title,
            sessionId: c.tab_id ? [ws.workspace_id, c.tab_id, c.agent].join('/') : null,
          })))
          if (rows.length && rows.every(row => row.pane && row.status)) return { stdout: JSON.stringify(rows), code: 0 }
        }
      } catch { /* older hosts may only provide the CLI */ }
    }
    return runner(args, { timeoutMs: 30000, ...options })
  }
}

// A filterless subscription covers both routes. Warn only when the last
// subscription covering a given route is about to expire.
export function subscriptionStatus(records, now = Date.now()) {
  const format = ms => new Date(ms).toLocaleString('zh-CN', { hour12: false })
  const routes = [['chat', '聊天'], ['task_completed', '完工通知']].map(([kind, label]) => {
    let end
    for (const sub of records) {
      if (sub.kind && sub.kind !== kind) continue
      if (sub.expiresAt === null) { end = null; break }
      if (Number.isFinite(sub.expiresAt)) end = Math.max(end ?? -Infinity, sub.expiresAt)
    }
    const state = end === undefined ? 'missing' : end === null ? 'unlimited'
      : end <= now ? 'expired' : end - now <= 86400000 ? 'soon' : 'active'
    const detail = end === undefined ? '未订阅' : end === null ? '本地无期限'
      : format(end) + (state === 'expired' ? ' 已过期' : ' 到期')
    return { kind, end, state, detail: label + ' ' + detail }
  })
  const alerts = routes.filter(r => ['expired','soon'].includes(r.state))
  const label = routes.some(r => r.state === 'expired') ? '订阅已过期'
    : alerts.length ? '订阅即将到期' : routes.every(r => r.state === 'missing') ? '未订阅'
    : routes.some(r => r.state === 'missing') ? '部分订阅' : '已订阅'
  return { label, details: routes.map(r => r.detail).join(' ｜ '), alerts }
}

export function monitorSubscriptions({ server, status, logger, getActiveThreadId = () => null, now = Date.now, intervalMs = 60000 }) {
  let stopped = false, inFlight, lastText, latestSummary = null
  const baseLabel = (summary) => {
    const name = server.getDisplayName?.() || 'Dot'
    const friendly = summary.label === '已订阅' ? '在线' : summary.label
    return `${name} · ${friendly}`
  }
  function renderStatus() {
    if (stopped || !latestSummary) return
    const live = server.activity?.currentSummary?.(getActiveThreadId() || null)
    if (live) {
      status.text = live.text
      status.tooltip = `AlmaDot · 127.0.0.1:${server.port}\n${live.label}\n${latestSummary.details}`
      return
    }
    status.text = baseLabel(latestSummary)
    status.tooltip = 'AlmaDot · 127.0.0.1:' + server.port + '\n' + latestSummary.details
  }
  async function tick() {
    const records = await server.mcp.subscriptionWindows()
    if (stopped) return
    const summary = subscriptionStatus(records, now())
    latestSummary = summary
    if (lastText !== summary.details || !server.activity?.currentSummary?.(getActiveThreadId() || null)) {
      renderStatus()
      lastText = summary.details
    }
    return summary
  }
  function refresh() {
    if (!stopped && !inFlight) {
      inFlight = tick().catch(() => { if (!stopped) logger.warn('[alma-dot-plugin] Subscription status unavailable') })
        .finally(() => { inFlight = undefined })
    }
    return inFlight
  }
  const timer = setInterval(refresh, intervalMs)
  timer.unref?.()
  return { refresh, renderStatus, dispose() { stopped = true; clearInterval(timer) } }
}

export async function activate(context) {
  const enabled = await context.settings.get('enabled', true)
  if (!enabled) return { dispose() {} }
  const almaApiBase = process.env.ALMA_API_URL || 'http://127.0.0.1:23001'
  const rawQuickFollowUpSec = await context.settings.get('quickFollowUpSeconds', 90)
  const config = {
    baseUrl: await context.settings.get('baseUrl', 'https://dot.example.com'),
    port: Number(await context.settings.get('port', 49725)),
    replyTimeoutSec: Number(await context.settings.get('replyTimeoutSec', 0)),
    pollIntervalMs: Number(await context.settings.get('pollIntervalMs', 5000)),
    cleanContext: await context.settings.get('cleanContext', true),
    instantAck: await context.settings.get('instantAck', true),
    smoothStream: await context.settings.get('smoothStream', true),
    crossThreadContinuity: await context.settings.get('crossThreadContinuity', true),
    progressToastDelayMs: Number(await context.settings.get('progressToastDelayMs', 1200)),
    detachedTtlMs: Math.max(0, Number(await context.settings.get('detachedTtlMin', 30))) * 60 * 1000,
    approvalMode: await context.settings.get('approvalMode', 'off'),
    dotWebUrl: await context.settings.get('dotWebUrl', 'https://chatgpt.com'),
    defaultNotifyThreadId: await context.settings.get('defaultNotifyThreadId', ''),
    allowedNotifyThreadIds: await context.settings.get('allowedNotifyThreadIds', []),
    quickFollowUpSeconds: rawQuickFollowUpSec === '' || rawQuickFollowUpSec == null ? 90 : Number(rawQuickFollowUpSec),
    quickFollowUpThreadId: await context.settings.get('quickFollowUpThreadId', ''),
    almaApiBase,
  }
  const runner = createAlmaRunner()
  let monitorRef = null
  const server = await createDotServer({
    ...config,
    context,
    runner,
    watcherRunner: createWatcherRunner(runner),
    watch: true,
    onActivityStatusChange: () => monitorRef?.renderStatus?.(),
  })
  await server.listen()
  await server.continuity?.discoverDotBot?.().catch(() => null)
  context.logger.info(`[alma-dot-plugin] loopback server listening at 127.0.0.1:${server.port}; issuer=${server.baseUrl}`)

  const provider = context.providers.register({
    id: 'chatgpt-dot',
    name: 'ChatGPT Dot',
    authType: 'none',
    sdkType: 'openai-compatible',
    isAuthenticated: async () => true,
    getModels: async () => [{
      id: 'dot',
      name: 'ChatGPT Dot',
      capabilities: { streaming: true, reasoning: false, functionCalling: false, vision: true },
    }],
    getSDKConfig: async () => ({ apiKey: server.localApiKey, baseURL: `http://127.0.0.1:${server.port}/v1` }),
  })

  let disposed = false
  const status = context.ui.createStatusBarItem({ id: 'status', alignment: 'left', priority: 70 })
  status.text = `${server.getDisplayName?.() || 'Dot'} · 连接中`
  status.tooltip = `ChatGPT Dot loopback provider on 127.0.0.1:${server.port}`
  status.command = `${context.id}.openPanel`
  // Hide immediately so Dot chrome never flashes on non-Dot chats.
  status.hide?.()

  const p = server.oauthCredentials
  const displayName = server.getDisplayName?.() || 'ChatGPT Dot'
  const panelHtml = panelPage(`<p>本地 Provider：<code>chatgpt-dot / dot</code></p><p>本地兼容接口：<code>http://127.0.0.1:${server.port}/v1</code></p><p>公网 MCP 地址：<code>${escapeHtml(server.baseUrl)}/mcp</code></p><p>OAuth 用户名：<code>${escapeHtml(p.username)}</code></p><p>OAuth 强口令：<code>${escapeHtml(p.password)}</code></p><p>状态文件：<code>${escapeHtml(server.statePath)}</code></p><p class="note">Cloudflare Named Tunnel 由你单独配置到本地 loopback；不要把 /v1/* 转发到公网。</p><p class="note">在 ChatGPT 端添加 MCP 后，让 Dot 订阅 <code>dot.event</code>。没有活跃订阅时，Alma Provider 会立即提示，不会挂起等待。</p>`, { title: displayName })
  const panelIcon = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="5"/></svg>'
  const panel = context.ui.createPanel({ id: 'control', title: displayName, icon: panelIcon, html: panelHtml })

  const toolbarBtn = typeof context.ui.createToolbarButton === 'function'
    ? context.ui.createToolbarButton({
        id: 'dot-controls',
        icon: panelIcon,
        tooltip: `${displayName}：实时状态 / 补充要求 / 审批控制`,
        onClick: () => (panel.toggle ? panel.toggle() : panel.show()),
      })
    : null
  // createToolbarButton starts visible:true in Alma host; explicitly hide until a Dot chat is active.
  toolbarBtn?.hide?.()

  let activeThreadId = null
  const monitor = monitorSubscriptions({ server, status, logger: context.logger, getActiveThreadId: () => activeThreadId })
  monitorRef = monitor
  await monitor.refresh()

  let visibilitySeq = 0
  const applyDotUiVisibility = (visible) => {
    if (disposed) return
    if (visible) {
      monitor.renderStatus()
      status.show?.()
      toolbarBtn?.show?.()
    } else {
      status.hide?.()
      toolbarBtn?.hide?.()
    }
  }
  const syncVisibilityFromHook = (input, { trackThread = false, requireActiveMatch = false } = {}) => {
    if (disposed) return
    const threadId = typeof input?.threadId === 'string' && input.threadId ? input.threadId : null
    if (requireActiveMatch && (!activeThreadId || !threadId || threadId !== activeThreadId)) return
    if (trackThread) activeThreadId = threadId
    const hasModel = typeof input?.model === 'string' && input.model.trim().length > 0
    const hasProvider = typeof input?.providerId === 'string' && input.providerId.trim().length > 0
    if (hasModel || hasProvider) {
      visibilitySeq++
      applyDotUiVisibility(isDotChatTarget({ model: input?.model, providerId: input?.providerId }))
      return
    }
    if (requireActiveMatch) return
    const seq = ++visibilitySeq
    applyDotUiVisibility(false)
    if (!threadId || typeof context.chat?.getThread !== 'function') {
      return
    }
    void Promise.resolve()
      .then(() => context.chat.getThread(threadId))
      .catch(() => null)
      .then((thread) => {
        if (disposed || seq !== visibilitySeq) return
        applyDotUiVisibility(Boolean(thread && isDotChatTarget(thread)))
      })
  }

  const extraHooks = []
  if (typeof context.events?.on === 'function') {
    extraHooks.push(context.events.on('thread.activated', (input) => {
      if (input?.threadId && input?.title) server.continuity?.rememberThreadTitle(input.threadId, input.title)
      syncVisibilityFromHook(input, { trackThread: true })
    }))
    extraHooks.push(context.events.on('thread.created', (input) => {
      if (input?.threadId && input?.title) server.continuity?.rememberThreadTitle(input.threadId, input.title)
      const createdId = typeof input?.threadId === 'string' && input.threadId ? input.threadId : null
      if (!createdId || typeof context.chat?.getActiveThread !== 'function') return
      const observedSeq = visibilitySeq
      void Promise.resolve()
        .then(() => context.chat.getActiveThread())
        .catch(() => null)
        .then((active) => {
          if (disposed || observedSeq !== visibilitySeq) return
          if (active?.id === createdId) {
            syncVisibilityFromHook(input, { trackThread: true })
          }
        })
    }))
    extraHooks.push(context.events.on('thread.deleted', (input) => {
      const deletedId = typeof input?.threadId === 'string' && input.threadId ? input.threadId : null
      if (!deletedId || deletedId !== activeThreadId) return
      activeThreadId = null
      const seq = ++visibilitySeq
      applyDotUiVisibility(false)
      if (typeof context.chat?.getActiveThread !== 'function') return
      void Promise.resolve()
        .then(() => context.chat.getActiveThread())
        .catch(() => null)
        .then((active) => {
          if (disposed || seq !== visibilitySeq) return
          if (active?.id && active.id !== deletedId) {
            activeThreadId = active.id
            applyDotUiVisibility(isDotChatTarget(active))
          }
        })
    }))
    for (const evName of ['chat.message.willSend', 'chat.system.transform']) {
      extraHooks.push(context.events.on(evName, (input) => {
        syncVisibilityFromHook(input, { requireActiveMatch: true })
      }))
    }
    // Optional native chat-box steering hook (activated automatically when Alma host supports `chat.steer`).
    try {
      extraHooks.push(context.events.on('chat.steer', async (input, output) => {
        const providerId = String(input?.providerId ?? '')
        if (providerId && providerId !== 'chatgpt-dot' && providerId !== 'plugin:alma-dot-plugin:chatgpt-dot') return
        if (!input?.threadId || typeof input?.text !== 'string' || !input.text.trim()) return
        const res = await server.compat.steerByThread(input.threadId, input.text)
        if (res.ok && output && typeof output === 'object') output.handled = true
      }))
    } catch {}
  }

  const initSeq = ++visibilitySeq
  const initialThread = typeof context.chat?.getActiveThread === 'function'
    ? await context.chat.getActiveThread().catch(() => null)
    : null
  if (!disposed && initSeq === visibilitySeq) {
    if (initialThread?.id) activeThreadId = initialThread.id
    applyDotUiVisibility(Boolean(initialThread && isDotChatTarget(initialThread)))
  }

  const binding = bindChatPanel(panel, server.compat, {
    approval: server.approval,
    proactive: server.proactive,
    listTasks: () => server.watcher?.listTasks() || Promise.resolve([]),
    openCloud: () => typeof context.ui.openExternal === 'function' ? context.ui.openExternal(server.dotWebUrl || 'https://chatgpt.com') : Promise.resolve(false),
  })
  const commandStatus = context.commands.register('status', async () => {
    const [subscriptions, tasks, inbox] = await Promise.all([
      server.mcp.activeSubscriptions(),
      server.watcher?.listTasks() || Promise.resolve([]),
      Promise.resolve(server.compat.readInbox()),
    ])
    const coverage = await monitor.refresh()
    const lastLatency = server.telemetry?.lastSummary()
    const latencyHint = lastLatency ? ` Last turn: webhook=${lastLatency.webhook_rtt_ms ?? '?'}ms, firstMcp=${lastLatency.first_mcp_ms ?? '?'}ms, firstBody=${lastLatency.first_body_ms ?? '?'}ms, total=${lastLatency.total_ms ?? '?'}ms.` : ''
    const message = (coverage ? coverage.details + "\n" : "") + `Provider listening on 127.0.0.1:${server.port}; active Dot subscriptions: ${subscriptions.length}; watched tasks: ${tasks.filter((task) => task.status === 'watching').length}; pending Alma chats: ${inbox.length}.${latencyHint}`
    context.ui.showNotification(message, { type: 'info', duration: 10000 })
    return { port: server.port, activeSubscriptions: subscriptions.length, watchedTasks: tasks.length, pendingRequests: inbox.length, lastLatency }
  })
  const commandPanel = context.commands.register('openPanel', async () => panel.show())

  // Live default notification target can be changed without restarting.
  const onSettingsChange = typeof context.settings?.onDidChange === 'function'
    ? context.settings.onDidChange(async (event) => {
        try {
          const changed = new Set()
          if (event && typeof event === 'object') {
            if (typeof event.key === 'string') changed.add(event.key)
            else for (const key of Object.keys(event)) changed.add(key)
          }
          if (changed.has('defaultNotifyThreadId')) {
            server.setDefaultNotifyThreadId(await context.settings.get('defaultNotifyThreadId', ''))
          }
          if (changed.has('quickFollowUpSeconds') || changed.has('quickFollowUpThreadId')) {
            const patch = {}
            if (changed.has('quickFollowUpSeconds')) {
              const rawSec = await context.settings.get('quickFollowUpSeconds', 90)
              patch.quickFollowUpSeconds = rawSec === '' || rawSec == null ? 90 : Number(rawSec)
            }
            if (changed.has('quickFollowUpThreadId')) {
              patch.quickFollowUpThreadId = await context.settings.get('quickFollowUpThreadId', '')
            }
            server.setQuickFollowUpConfig(patch)
          }
        } catch {}
      })
    : null

  return {
    server,
    provider,
    async dispose() {
      if (disposed) return
      disposed = true
      if (onSettingsChange) {
        try { disposeOf(onSettingsChange)() } catch {}
      }
      monitor.dispose()
      for (const item of [provider, status, toolbarBtn, binding, panel, commandStatus, commandPanel, ...extraHooks]) {
        try { disposeOf(item)() } catch (error) { context.logger.warn(`[alma-dot-plugin] dispose failed: ${error.message}`) }
      }
      await server.close()
      context.logger.info('[alma-dot-plugin] disposed')
    },
  }
}

export default { activate }
