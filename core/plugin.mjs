import { createDotServer } from './server.mjs'

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c])
}
function disposeOf(value) {
  if (typeof value === 'function') return value
  if (value?.dispose) return () => value.dispose()
  return () => {}
}

export async function activate(context) {
  const enabled = await context.settings.get('enabled', true)
  if (!enabled) return { dispose() {} }
  const config = {
    baseUrl: await context.settings.get('baseUrl', 'https://dot.example.com'),
    port: Number(await context.settings.get('port', 49725)),
    replyTimeoutSec: Number(await context.settings.get('replyTimeoutSec', 240)),
    pollIntervalMs: Number(await context.settings.get('pollIntervalMs', 5000)),
    instantAck: await context.settings.get('instantAck', true),
    defaultNotifyThreadId: await context.settings.get('defaultNotifyThreadId', ''),
    allowedNotifyThreadIds: await context.settings.get('allowedNotifyThreadIds', []),
  }
  const server = await createDotServer({ ...config, context, watch: true })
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
      capabilities: { streaming: true, reasoning: false, functionCalling: false, vision: false },
    }],
    getSDKConfig: async () => ({ apiKey: server.localApiKey, baseURL: `http://127.0.0.1:${server.port}/v1` }),
  })

  const status = context.ui.createStatusBarItem({ id: 'status', alignment: 'left', priority: 70 })
  status.text = 'Dot: 本地桥已连接'
  status.tooltip = `ChatGPT Dot loopback provider on 127.0.0.1:${server.port}`
  status.command = `${context.id}.openPanel`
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
    const lastLatency = server.telemetry?.lastSummary()
    const latencyHint = lastLatency ? ` Last turn: webhook=${lastLatency.webhook_rtt_ms ?? '?'}ms, firstMcp=${lastLatency.first_mcp_ms ?? '?'}ms, total=${lastLatency.total_ms ?? '?'}ms.` : ''
    const message = `Provider listening on 127.0.0.1:${server.port}; active Dot subscriptions: ${subscriptions.length}; watched tasks: ${tasks.filter((task) => task.status === 'watching').length}; pending Alma chats: ${inbox.length}.${latencyHint}`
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
      for (const item of [provider, status, panel, commandStatus, commandPanel]) {
        try { disposeOf(item)() } catch (error) { context.logger.warn(`[alma-dot-plugin] dispose failed: ${error.message}`) }
      }
      await server.close()
      context.logger.info('[alma-dot-plugin] disposed')
    },
  }
}

export default { activate }
