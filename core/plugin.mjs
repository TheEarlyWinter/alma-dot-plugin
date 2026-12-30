import { createAlmaRunner } from './alma-cli.mjs'
import { createDotServer } from './server.mjs'

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c])
}
function disposeOf(value) {
  if (typeof value === 'function') return value
  if (value?.dispose) return () => value.dispose()
  return () => {}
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

export function monitorSubscriptions({ server, status, ui, logger, now = Date.now, intervalMs = 60000 }) {
  let stopped = false, inFlight, lastText
  let notified = new Set()
  async function tick() {
    const records = await server.mcp.subscriptionWindows()
    if (stopped) return
    const summary = subscriptionStatus(records, now())
    if (lastText !== summary.details) {
      status.text = 'Dot · ' + summary.label
      status.tooltip = 'AlmaDot · 127.0.0.1:' + server.port + '\n' + summary.details
      lastText = summary.details
    }
    const key = r => [r.kind, r.end, r.state].join('/')
    const fresh = summary.alerts.filter(r => !notified.has(key(r)))
    if (fresh.length) {
      await ui.showNotification('AlmaDot · ' + fresh.map(r => r.detail).join(' ｜ ') +
        '。请在 ChatGPT 的 Dot 中核对 dot.event 续订状态。', { type: 'warning', duration: 15000 })
    }
    notified = new Set(summary.alerts.map(key))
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
  return { refresh, dispose() { stopped = true; clearInterval(timer) } }
}

export async function activate(context) {
  const enabled = await context.settings.get('enabled', true)
  if (!enabled) return { dispose() {} }
  const config = {
    baseUrl: await context.settings.get('baseUrl', 'https://dot.example.com'),
    port: Number(await context.settings.get('port', 49725)),
    replyTimeoutSec: Number(await context.settings.get('replyTimeoutSec', 0)),
    pollIntervalMs: Number(await context.settings.get('pollIntervalMs', 5000)),
    instantAck: await context.settings.get('instantAck', true),
    defaultNotifyThreadId: await context.settings.get('defaultNotifyThreadId', ''),
    allowedNotifyThreadIds: await context.settings.get('allowedNotifyThreadIds', []),
  }
  const runner = createAlmaRunner()
  const server = await createDotServer({ ...config, context, runner, watcherRunner: createWatcherRunner(runner), watch: true })
  await server.listen()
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

  const status = context.ui.createStatusBarItem({ id: 'status', alignment: 'left', priority: 70 })
  status.text = 'Dot: 本地桥已连接'
  status.tooltip = `ChatGPT Dot loopback provider on 127.0.0.1:${server.port}`
  status.command = `${context.id}.openPanel`
  const monitor = monitorSubscriptions({ server, status, ui: context.ui, logger: context.logger })
  await monitor.refresh()
  status.show()

  const p = server.oauthCredentials
  const panelHtml = `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style>body{font:14px system-ui,sans-serif;padding:24px;line-height:1.6;color:#202124}code{word-break:break-all;background:#f3f4f6;padding:3px 6px;border-radius:5px}h2{margin-top:0}.note{color:#555}</style></head><body><h2>ChatGPT Dot · Alma 本地桥</h2><p>本地 Provider：<code>chatgpt-dot / dot</code></p><p>本地兼容接口：<code>http://127.0.0.1:${server.port}/v1</code></p><p>公网 MCP 地址：<code>${escapeHtml(server.baseUrl)}/mcp</code></p><p>OAuth 用户名：<code>${escapeHtml(p.username)}</code></p><p>OAuth 强口令：<code>${escapeHtml(p.password)}</code></p><p>状态文件：<code>${escapeHtml(server.statePath)}</code></p><p class="note">Cloudflare Named Tunnel 由你单独配置到本地 loopback；不要把 /v1/* 转发到公网。</p><p class="note">在 ChatGPT 端添加 MCP 后，让 Dot 订阅 <code>dot.event</code>。没有活跃订阅时，Alma Provider 会立即提示，不会挂起等待。</p></body></html>`
  const panelIcon = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="5"/></svg>'
  const panel = context.ui.createPanel({ id: 'control', title: 'ChatGPT Dot', icon: panelIcon, html: panelHtml })

  const commandStatus = context.commands.register('status', async () => {
    const [subscriptions, tasks, inbox] = await Promise.all([
      server.mcp.activeSubscriptions(),
      server.watcher?.listTasks() || Promise.resolve([]),
      Promise.resolve(server.compat.readInbox()),
    ])
    const coverage = await monitor.refresh()
    const lastLatency = server.telemetry?.lastSummary()
    const latencyHint = lastLatency ? ` Last turn: webhook=${lastLatency.webhook_rtt_ms ?? '?'}ms, firstMcp=${lastLatency.first_mcp_ms ?? '?'}ms, total=${lastLatency.total_ms ?? '?'}ms.` : ''
    const message = (coverage ? coverage.details + "\n" : "") + `Provider listening on 127.0.0.1:${server.port}; active Dot subscriptions: ${subscriptions.length}; watched tasks: ${tasks.filter((task) => task.status === 'watching').length}; pending Alma chats: ${inbox.length}.${latencyHint}`
    context.ui.showNotification(message, { type: 'info', duration: 10000 })
    return { port: server.port, activeSubscriptions: subscriptions.length, watchedTasks: tasks.length, pendingRequests: inbox.length, lastLatency }
  })
  const commandPanel = context.commands.register('openPanel', async () => panel.show())

  let disposed = false
  return {
    server,
    provider,
    async dispose() {
      if (disposed) return
      disposed = true
      monitor.dispose()
      for (const item of [provider, status, panel, commandStatus, commandPanel]) {
        try { disposeOf(item)() } catch (error) { context.logger.warn(`[alma-dot-plugin] dispose failed: ${error.message}`) }
      }
      await server.close()
      context.logger.info('[alma-dot-plugin] disposed')
    },
  }
}

export default { activate }
