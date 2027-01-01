import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { bindOrigins } from '../core/origin.mjs'
import { cleanAlmaTurns } from '../core/chat-history.mjs'
import { createDotServer } from '../core/server.mjs'
import { activate, isDotChatTarget } from '../core/plugin.mjs'
import { ActivityTracker } from '../core/activity.mjs'
import { hashToken } from '../core/mcp-oauth.mjs'

const SECRET = 'whsec_MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY='

async function makeTempDir() {
  return fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-v040-test-'))
}

function registerCleanup(t, dir, ...servers) {
  t.after(async () => {
    for (const s of servers) {
      if (s) await s.close().catch(() => {})
    }
    await fs.rm(dir, { recursive: true, force: true })
  })
}

async function seedAuth(server) {
  const token = 'tok_v040_test'
  await server.store.transaction((state) => {
    state.clients.cl_v040 = { clientId: 'cl_v040', clientName: 'Test', redirectUris: ['https://chatgpt.com/cb'], createdAt: new Date().toISOString() }
    state.accessTokens[hashToken(token)] = { clientId: 'cl_v040', resource: `${server.baseUrl}/mcp`, scope: 'mcp', expiresAt: Date.now() + 3_600_000 }
    state.subscriptions.sub_v040 = {
      id: 'sub_v040', clientId: 'cl_v040', name: 'dot.event', filters: {},
      callbackUrl: 'https://connectors.api.openai.com/hooks/v040', secret: SECRET,
      createdAt: new Date().toISOString(), expiresAt: null,
    }
  })
  return token
}

async function callMcpTool(server, token, name, args = {}) {
  const res = await fetch(`http://127.0.0.1:${server.port}/mcp`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } }),
  })
  const body = await res.json()
  if (body.error) throw Object.assign(new Error(body.error.message), { rpcCode: body.error.code, data: body.error.data })
  return body.result.structuredContent
}

async function waitFor(predicate, timeoutMs = 3000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const val = await predicate()
    if (val) return val
    await new Promise((r) => setTimeout(r, 10))
  }
  throw new Error('waitFor timeout')
}

test('v0.4.0 P0: origin ticket survives multi-step steerFold continuations and restores thread notices naturally', () => {
  const hooks = new Map()
  const origins = bindOrigins({ events: { on(name, fn) { hooks.set(name, fn); return () => hooks.delete(name) } } })
  const out = {}
  hooks.get('chat.system.transform')({
    threadId: 'thread_steer_fold_1',
    providerId: 'plugin:alma-dot-plugin:chatgpt-dot',
    systemPrompt: 'BASE_SYSTEM',
  }, out)
  const msgs = [{ role: 'system', content: out.systemPrompt }, { role: 'user', content: 'first' }]
  // First step consumes ticket; second step (steerFold in same turn) MUST still resolve threadId!
  assert.equal(origins.consume(msgs), 'thread_steer_fold_1')
  assert.equal(origins.consume(msgs), 'thread_steer_fold_1')
  origins.dispose()

  const noticeWrapped = '[Thread notice — posted by an outside process with `alma thread notify`, not typed by the user]\n\n任务搞定了，PR 已准备好。'
  const cleaned = cleanAlmaTurns([{ role: 'user', content: noticeWrapped }])
  assert.equal(cleaned[0].role, 'assistant')
  assert.equal(cleaned[0].content, '任务搞定了，PR 已准备好。')
})

test('v0.4.0 P0: live activity tracker keeps tool labels in the status bar and user-facing progress in the reply with zero automatic popups', async (t) => {
  const dir = await makeTempDir()
  const events = []
  let withProgressCalls = 0
  const notifications = []
  const statusUpdates = []
  const ui = {
    async withProgress() {
      withProgressCalls++
    },
    showNotification(msg) { notifications.push(msg) },
  }
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    progressToastDelayMs: 0,
    webhookTransport: async ({ body }) => { events.push(JSON.parse(body)); return { ok: true, status: 204, body: '' } },
    runner: async (args) => args[0] === 'threads' ? { stdout: '[]', code: 0 } : { stdout: '', code: 0 },
    onActivityStatusChange: (summary) => statusUpdates.push(summary?.label || null),
    context: { ui, events: { on() { return () => {} } } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const token = await seedAuth(server)

  const resPromise = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': 'thread_live_act' },
    body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: '查一下本地线程' }] }),
  })
  const ev = await waitFor(() => events.find((e) => e.data?.kind === 'chat'))
  const reqId = ev.data.request_id

  // Dot invokes a read-only local MCP tool AND sends needs_input progress: status & SSE update, ZERO popups!
  await callMcpTool(server, token, 'alma_list_threads', {})
  await waitFor(() => statusUpdates.includes('正在翻看本地对话列表…'))
  await callMcpTool(server, token, 'dot_progress', { request_id: reqId, text: '需要确认分支名', phase: 'needs_input' })
  assert.ok(statusUpdates.some((s) => s && s === '等你补充…'))

  // Stream a long (>80 chars) answer via dot_reply to verify smooth micro-streaming & zero popups.
  const longReply = '第一段结论：所有检查都已通过。'.repeat(6)
  await callMcpTool(server, token, 'dot_reply', { request_id: reqId, text: longReply })
  const sse = await (await resPromise).text()
  const contentChunks = sse.split('\n')
    .filter((l) => l.startsWith('data: {'))
    .map((l) => JSON.parse(l.slice(6)).choices[0].delta.content)
    .filter(Boolean)
  assert.ok(contentChunks.length >= 2, 'long answer should smoothly stream across multiple SSE chunks')
  assert.equal(contentChunks.join(''), '需要确认分支名\n\n' + longReply)
  assert.doesNotMatch(sse, /reasoning_content|正在翻看本地对话列表|\[进度\]/)
  assert.doesNotMatch(sse, /"alma_status"/, 'SSE must not carry the removed alma_status delta')
  assert.equal(withProgressCalls, 0, 'ActivityTracker must NEVER invoke context.ui.withProgress')
  assert.equal(notifications.length, 0, 'needs_input / progress must NEVER trigger showNotification popups')
})

test('disconnect stops the status timer without losing a late reply to its original thread', async (t) => {
  const dir = await makeTempDir()
  const notices = []
  const server = await createDotServer({
    port: 0, statePath: path.join(dir, 'state.json'), watch: false,
    baseUrl: 'https://dot.example.com', instantAck: true, quickFollowUpSeconds: 0,
    webhookTransport: async () => ({ ok: true, status: 204, body: '' }),
    runner: async (args) => {
      if (args[0] === 'thread' && args[1] === 'notify') notices.push(args)
      return { stdout: 'Notice added to thread thread_old (message delivered)', code: 0 }
    },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const token = await seedAuth(server)
  const controller = new AbortController()
  const res = await fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST', signal: controller.signal,
    headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': 'thread_old' },
    body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: 'hello' }] }),
  })
  assert.equal(res.status, 200)
  const { requestId } = server.activity.currentSummary()
  controller.abort()
  await waitFor(() => server.compat.readInbox().some(x => x.request_id === requestId && x.detached))
  assert.equal(server.activity.currentSummary(), null)
  await callMcpTool(server, token, 'dot_progress', { request_id: requestId, text: 'still working' })
  assert.equal(server.activity.currentSummary(), null)
  const reply = await callMcpTool(server, token, 'dot_reply', { request_id: requestId, text: 'late answer' })
  assert.equal(reply.delivered, true)
  assert.deepEqual(notices, [['thread', 'notify', 'thread_old', 'late answer']])
})

test('a stale tool call cannot relabel a different live request', (t) => {
  const activity = new ActivityTracker()
  t.after(() => activity.dispose())
  activity.start('new', { threadId: 'thread_new' })
  activity.markAccepted('new')
  assert.equal(activity.markToolCall({ toolName: 'dot_read_inbox', requestId: 'old' }), null)
  assert.equal(activity.currentSummary().label, '等待云端回复…')
  activity.update('new', 'real progress')
  activity.markAccepted('new')
  assert.equal(activity.currentSummary().label, 'real progress')
})

test('v0.4.0 P0: detached zombie TTL prunes stale unanswered requests while keeping fresh ones and deliveries', async (t) => {
  const dir = await makeTempDir()
  const statePath = path.join(dir, 'state.json')
  const server = await createDotServer({
    port: 0,
    statePath,
    watch: false,
    detachedTtlMs: 60_000,
    webhookTransport: async () => ({ ok: true, status: 204, body: '' }),
  })
  await server.store.transaction((state) => {
    state.pendingChats = {
      req_stale_zombie: {
        request_id: 'req_stale_zombie', thread_id: 'thread_zombie_1', status: 'pending', detached: true,
        text: 'old check-in', history: [], created_at: new Date(Date.now() - 3_600_000).toISOString(),
        detached_at: new Date(Date.now() - 3_600_000).toISOString(),
      },
      req_fresh_detached: {
        request_id: 'req_fresh_detached', thread_id: 'thread_fresh_1', status: 'pending', detached: true,
        text: 'recent question', history: [], created_at: new Date().toISOString(),
        detached_at: new Date().toISOString(),
      },
    }
  })
  await server.close()

  const server2 = await createDotServer({
    port: 0,
    statePath,
    watch: false,
    detachedTtlMs: 60_000,
    webhookTransport: async () => ({ ok: true, status: 204, body: '' }),
  })
  registerCleanup(t, dir, server2)
  const inbox = server2.compat.readInbox()
  assert.deepEqual(inbox.map((x) => x.request_id), ['req_fresh_detached'])
})

test('v0.4.0 P1: cross-thread continuity bridges new sessions naturally & steerByThread queues mid-turn steers', async (t) => {
  const dir = await makeTempDir()
  const events = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    watch: false,
    webhookTransport: async ({ body }) => { events.push(JSON.parse(body)); return { ok: true, status: 204, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const token = await seedAuth(server)
  server.continuity.rememberThreadTitle('thread_alpha_1', 'AlmaDot 架构讨论')
  server.continuity.rememberThreadTitle('thread_beta_2', '新开的随手聊')

  // Turn 1 in thread_alpha_1
  const r1 = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': 'thread_alpha_1' },
    body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: '先把 P0 响应速度方案记一下' }] }),
  })
  const ev1 = await waitFor(() => events.find((e) => e.data?.thread_id === 'thread_alpha_1'))
  assert.equal(ev1.data.thread_title, 'AlmaDot 架构讨论')

  // Native mid-turn steer by threadId (as called by host `chat.steer` hook)
  const steerRes = await server.compat.steerByThread('thread_alpha_1', '顺便补上 Keep-Alive')
  assert.equal(steerRes.ok, true)
  assert.equal(steerRes.steer_version, 1)
  const blocked = await callMcpTool(server, token, 'dot_reply', { request_id: ev1.data.request_id, text: 'old draft' })
  assert.equal(blocked.reason, 'steering_required')
  assert.deepEqual(blocked.updates, ['顺便补上 Keep-Alive'])
  await callMcpTool(server, token, 'dot_reply', { request_id: ev1.data.request_id, text: '已记下 P0 方案和 Keep-Alive', steer_version: 1 })
  await (await r1).text()

  // Turn 2 in a brand-new thread_beta_2: MUST automatically carry cross_thread_context from thread_alpha_1!
  const r2 = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': 'thread_beta_2' },
    body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: '刚才那个方案继续' }] }),
  })
  const ev2 = await waitFor(() => events.find((e) => e.data?.thread_id === 'thread_beta_2'))
  assert.equal(ev2.data.thread_title, '新开的随手聊')
  assert.match(ev2.data.cross_thread_context, /AlmaDot 架构讨论/)
  assert.match(ev2.data.cross_thread_context, /Keep-Alive/)
  await callMcpTool(server, token, 'dot_reply', { request_id: ev2.data.request_id, text: '好，接着 Keep-Alive 往下做' })
  await (await r2).json()
})

test('v0.4.0 P1/P2: dot_message_user queues on 409 busy and flushes automatically; ApprovalGate guards local dispatch tools', async (t) => {
  const dir = await makeTempDir()
  const runnerCalls = []
  const toasts = []
  const confirms = []
  let busyOnce = true
  let allowAction = false

  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    watch: false,
    defaultNotifyThreadId: 'thread_dot_dm_01',
    approvalMode: 'dispatch',
    webhookTransport: async () => ({ ok: true, status: 204, body: '' }),
    runner: async (args) => {
      runnerCalls.push(args)
      if (args[0] === 'thread' && args[1] === 'notify' && busyOnce) {
        busyOnce = false
        const err = new Error('busy')
        err.status = 409
        throw err
      }
      if (args[0] === 'thread' && args[1] === 'notify') {
        return { stdout: `Notice added to thread ${args[2]} (message msg_proactive_1)\n`, code: 0 }
      }
      if (args[0] === 'herdr' && args[1] === 'new') {
        return { stdout: 'pane: hc:t999\n', code: 0 }
      }
      return { stdout: '', code: 0 }
    },
    context: {
      ui: {
        showNotification: (msg) => toasts.push(msg),
        showConfirmDialog: async (msg, opts) => {
          confirms.push({ msg, title: opts.title })
          return allowAction
        },
      },
      events: { on() { return () => {} } },
    },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const token = await seedAuth(server)

  // 1. Proactive message hits 409 busy -> queued automatically, then delivered once thread goes idle!
  const first = await callMcpTool(server, token, 'dot_message_user', { text: '你的重构任务跑完啦，测试全绿！' })
  assert.equal(first.ok, true)
  assert.equal(first.queued, true)
  assert.equal(first.no_context, false)
  assert.equal(server.proactive.queuedCount(), 1)
  server.proactive.onThreadIdle('thread_dot_dm_01')
  await waitFor(() => server.proactive.queuedCount() === 0)
  assert.equal(toasts.length, 0, 'ProactiveMessenger must emit zero automatic showNotification popups')
  // Recorded into continuity ring buffer as proactive assistant message!
  const exchanges = await server.store.read((s) => s.recentExchanges || [])
  assert.ok(exchanges.some((x) => x.kind === 'proactive' && x.assistant.includes('重构任务跑完啦')))

  // 2. P2 ApprovalGate denies then allows local dispatch tool.
  await assert.rejects(
    callMcpTool(server, token, 'alma_herdr_dispatch', { agent: 'codex', cwd: '/tmp', task: 'run tests' }),
    /User denied local action/,
  )
  assert.equal(confirms.length, 1)
  allowAction = true
  const okDispatch = await callMcpTool(server, token, 'alma_herdr_dispatch', { agent: 'codex', cwd: '/tmp', task: 'run tests' })
  assert.equal(okDispatch.pane, 'hc:t999')
  assert.equal(confirms.length, 2)
})


test('v0.4.2 UI visibility: isDotChatTarget matches only ChatGPT Dot provider/model', () => {
  assert.equal(isDotChatTarget({ providerId: 'chatgpt-dot' }), true)
  assert.equal(isDotChatTarget({ providerId: 'plugin:alma-dot-plugin:chatgpt-dot' }), true)
  assert.equal(isDotChatTarget({ model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' }), true)
  assert.equal(isDotChatTarget({ model: 'plugin:alma-dot-plugin:chatgpt-dot:custom' }), true)
  // Real Alma host thread.activated splits on the first ":": providerId="plugin", model="alma-dot-plugin:chatgpt-dot:dot".
  assert.equal(isDotChatTarget({ providerId: 'plugin', model: 'alma-dot-plugin:chatgpt-dot:dot' }), true)
  assert.equal(isDotChatTarget({ providerId: 'plugin', model: 'alma-dot-plugin:chatgpt-dot:custom' }), true)
  assert.equal(isDotChatTarget({ model: 'alma-dot-plugin:chatgpt-dot:dot' }), true)
  assert.equal(isDotChatTarget({ providerId: 'plugin', model: 'other-plugin:foo:bar' }), false)
  assert.equal(isDotChatTarget({ providerId: 'openai', model: 'alma-dot-plugin:chatgpt-dot:dot' }), false)
  assert.equal(isDotChatTarget({ model: 'deepseek:deepseek-chat', providerId: 'deepseek' }), false)
  assert.equal(isDotChatTarget({ model: 'gpt-4o', providerId: 'openai' }), false)
  assert.equal(isDotChatTarget({ model: 'dot' }), false)
  assert.equal(isDotChatTarget({}), false)
  assert.equal(isDotChatTarget(null), false)
})

test('v0.4.2 UI visibility & 0 popups: status bar and toolbar button show ONLY in Dot chats, handle model switches, background updates, and async getThread races', async (t) => {
  const dir = await makeTempDir()
  const prevStatePath = process.env.ALMA_DOT_STATE_PATH
  process.env.ALMA_DOT_STATE_PATH = path.join(dir, 'state.json')
  t.after(async () => {
    if (prevStatePath === undefined) delete process.env.ALMA_DOT_STATE_PATH
    else process.env.ALMA_DOT_STATE_PATH = prevStatePath
    await fs.rm(dir, { recursive: true, force: true })
  })

  function createHarness({ activeThread = null, getActiveThreadImpl = null, getThreadImpl = async () => null } = {}) {
    const eventListeners = new Map()
    const notifications = []
    let withProgressCalls = 0
    let currentActive = activeThread
    const status = {
      visible: false,
      showCalls: 0,
      hideCalls: 0,
      text: '',
      tooltip: '',
      show() { this.visible = true; this.showCalls++ },
      hide() { this.visible = false; this.hideCalls++ },
      dispose() {},
    }
    // Mirror real Alma host where createToolbarButton starts visible: true!
    const toolbar = {
      visible: true,
      showCalls: 0,
      hideCalls: 0,
      show() { this.visible = true; this.showCalls++ },
      hide() { this.visible = false; this.hideCalls++ },
      dispose() {},
    }
    const context = {
      id: 'alma-dot-plugin',
      logger: { info() {}, warn() {}, error() {} },
      settings: {
        get: async (k, d) => ({ enabled: true, port: 0, baseUrl: 'https://dot.example.com', quickFollowUpSeconds: 0 })[k] ?? d,
      },
      providers: { register: () => ({ dispose() {} }) },
      commands: { register: () => ({ dispose() {} }) },
      events: {
        on(name, fn) {
          if (!eventListeners.has(name)) eventListeners.set(name, new Set())
          eventListeners.get(name).add(fn)
          return { dispose: () => eventListeners.get(name)?.delete(fn) }
        },
      },
      chat: {
        getActiveThread: async () => (getActiveThreadImpl ? getActiveThreadImpl() : currentActive),
        getThread: (id) => getThreadImpl(id),
      },
      ui: {
        createStatusBarItem: () => status,
        createToolbarButton: () => toolbar,
        createPanel: () => ({ show() {}, toggle() {}, postMessage() {}, onMessage: () => ({ dispose() {} }), dispose() {} }),
        showNotification: (msg) => notifications.push(msg),
        withProgress: async () => { withProgressCalls++ },
      },
    }
    const emit = (name, input, output = {}) => {
      for (const fn of eventListeners.get(name) || []) fn(input, output)
    }
    return {
      context,
      status,
      toolbar,
      notifications,
      getWithProgressCalls: () => withProgressCalls,
      setActiveThread: (t) => { currentActive = t },
      emit,
    }
  }

  // Case A: Startup on a non-Dot (deepseek) thread keeps BOTH status bar and toolbar button hidden from the start.
  let resolveSlowDot = null
  const slowDotPromise = new Promise((r) => { resolveSlowDot = r })
  const harness = createHarness({
    activeThread: { id: 'thread_deepseek_1', title: 'DeepSeek Chat', model: 'deepseek:deepseek-chat' },
    getThreadImpl: async (id) => {
      if (id === 'thread_slow_dot') return slowDotPromise
      if (id === 'thread_dot_lookup') return { id, title: 'Dot Lookup', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' }
      return null
    },
  })
  const handle = await activate(harness.context)
  t.after(async () => { await handle.dispose().catch(() => {}) })

  assert.equal(harness.status.visible, false, 'status bar must stay hidden on non-Dot startup')
  assert.equal(harness.toolbar.visible, false, 'toolbar button (default visible:true in host) must be explicitly hidden on non-Dot startup')
  assert.equal(harness.status.showCalls, 0, 'status.show() must never be called on non-Dot startup')
  assert.equal(harness.toolbar.showCalls, 0, 'toolbarBtn.show() must never be called on non-Dot startup')

  // Case B: While on a non-Dot thread, ActivityTracker updates MUST NOT re-show status bar or trigger popups!
  handle.server.activity.start('req_bg_1', { threadId: 'thread_dot_dm' })
  handle.server.activity.update('req_bg_1', '正在翻看本地对话列表…', { explicit: true })
  assert.equal(harness.status.visible, false, 'ActivityTracker update must never call status.show() on non-Dot chat')
  assert.equal(harness.toolbar.visible, false)
  assert.equal(harness.status.showCalls, 0)
  assert.equal(harness.getWithProgressCalls(), 0)
  assert.equal(harness.notifications.length, 0)
  handle.server.activity.finish('req_bg_1')

  // Case C: Switching to Dot via thread.activated shows both (including real Alma split payload);
  // switching to another plugin or deepseek hides both immediately.
  harness.emit('thread.activated', { threadId: 'thread_dot_host_split', title: 'Dot Split', providerId: 'plugin', model: 'alma-dot-plugin:chatgpt-dot:dot' })
  assert.equal(harness.status.visible, true, 'real Alma thread.activated split payload must show status bar immediately')
  assert.equal(harness.toolbar.visible, true, 'real Alma thread.activated split payload must show toolbar button immediately')

  const dot = (threadId) => harness.emit('thread.activated', { threadId, model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  const { activity } = handle.server
  const idle = harness.status.text
  activity.start('old', { threadId: 'thread_dot_host_split' })
  activity.update('old', 'older thread')
  dot('thread_dot_2')
  assert.equal(harness.status.text, idle)
  assert.doesNotMatch(harness.status.tooltip, /older thread/)
  activity.start('new', { threadId: 'thread_dot_2' })
  activity.update('new', 'new thread')
  dot('thread_dot_host_split')
  assert.match(harness.status.text, /older thread/)
  dot('thread_dot_2')
  assert.match(harness.status.text, /new thread/)
  activity.finish('new')
  assert.equal(harness.status.text, idle)
  activity.start('unbound')
  assert.equal(harness.status.text, idle)
  dot('thread_dot_host_split')
  assert.match(harness.status.text, /older thread/)
  dot(undefined)
  assert.equal(harness.status.text, idle)
  activity.finish('unbound')
  activity.finish('old')

  harness.emit('thread.activated', { threadId: 'thread_other_plugin', title: 'Other Plugin', providerId: 'plugin', model: 'other-plugin:foo:bar' })
  assert.equal(harness.status.visible, false, 'other plugin thread.activated split payload must hide status bar')
  assert.equal(harness.toolbar.visible, false, 'other plugin thread.activated split payload must hide toolbar button')

  harness.emit('thread.activated', { threadId: 'thread_dot_1', title: 'Dot DM', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  assert.equal(harness.status.visible, true)
  assert.equal(harness.toolbar.visible, true)

  harness.emit('thread.activated', { threadId: 'thread_deepseek_1', title: 'DeepSeek Chat', model: 'deepseek:deepseek-chat' })
  assert.equal(harness.status.visible, false)
  assert.equal(harness.toolbar.visible, false)

  // Case D: Same-thread model switch via chat.message.willSend & chat.system.transform updates visibility;
  // background messages on OTHER threads do NOT hijack current thread visibility!
  harness.emit('chat.message.willSend', { threadId: 'thread_bg_other', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot', providerId: 'chatgpt-dot' })
  assert.equal(harness.status.visible, false, 'background Dot turn on another thread must not show chrome in active deepseek thread')
  assert.equal(harness.toolbar.visible, false)

  harness.emit('chat.message.willSend', { threadId: 'thread_deepseek_1', model: 'dot', providerId: 'plugin:alma-dot-plugin:chatgpt-dot' })
  assert.equal(harness.status.visible, true, 'switching current thread model to Dot via willSend must show chrome')
  assert.equal(harness.toolbar.visible, true)

  harness.emit('chat.system.transform', { threadId: 'thread_deepseek_1', model: 'deepseek-reasoner', providerId: 'deepseek' })
  assert.equal(harness.status.visible, false, 'switching current thread model back to deepseek must hide chrome')
  assert.equal(harness.toolbar.visible, false)

  // Case E: thread.activated without model/providerId resolves via getThread(id) with async race protection!
  // 1. Unknown thread -> conservatively hidden.
  harness.emit('thread.activated', { threadId: 'thread_dot_1', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  assert.equal(harness.status.visible, true)
  harness.emit('thread.activated', { threadId: 'thread_missing_unknown' })
  await waitFor(() => harness.status.visible === false)
  assert.equal(harness.toolbar.visible, false)

  // 2. Lookup finds Dot thread -> shows both.
  harness.emit('thread.activated', { threadId: 'thread_dot_lookup' })
  await waitFor(() => harness.status.visible === true)
  assert.equal(harness.toolbar.visible, true)

  // 3. Slow getThread returning Dot MUST NOT overwrite a subsequent switch to deepseek!
  harness.emit('thread.activated', { threadId: 'thread_slow_dot' })
  harness.emit('thread.activated', { threadId: 'thread_deepseek_2', model: 'deepseek:deepseek-chat' })
  assert.equal(harness.status.visible, false)
  assert.equal(harness.toolbar.visible, false)
  resolveSlowDot({ id: 'thread_slow_dot', title: 'Slow Dot', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  await new Promise((r) => setTimeout(r, 40))
  assert.equal(harness.status.visible, false, 'stale async getThread response must not re-show Dot chrome after switching away')
  assert.equal(harness.toolbar.visible, false)

  // Case F: Background thread.created must NOT flash Dot chrome on a non-Dot window;
  // thread.deleted on the active Dot thread hides chrome (and syncs if host switches active thread);
  // chat.message.willSend while activeThreadId is null never flashes Dot chrome.
  harness.setActiveThread({ id: 'thread_deepseek_2', title: 'DeepSeek 2', model: 'deepseek:deepseek-chat' })
  harness.emit('thread.created', { threadId: 'thread_bg_temp_dot', title: 'Temp API Dot', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  await new Promise((r) => setTimeout(r, 30))
  assert.equal(harness.status.visible, false, 'background thread.created for Dot must not show chrome while viewing deepseek')
  assert.equal(harness.toolbar.visible, false)

  // Foreground thread.created (where host active thread IS the newly created Dot thread) shows chrome.
  harness.setActiveThread({ id: 'thread_fg_new_dot', title: 'New Dot UI', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  harness.emit('thread.created', { threadId: 'thread_fg_new_dot', title: 'New Dot UI', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' })
  await waitFor(() => harness.status.visible === true)
  assert.equal(harness.toolbar.visible, true)

  // Deleting a DIFFERENT thread does not hide active Dot chrome.
  harness.emit('thread.deleted', { threadId: 'thread_bg_temp_dot' })
  assert.equal(harness.status.visible, true)
  assert.equal(harness.toolbar.visible, true)

  // Deleting the ACTIVE Dot thread hides chrome immediately (and stays hidden when host has no active Dot thread).
  harness.setActiveThread(null)
  harness.emit('thread.deleted', { threadId: 'thread_fg_new_dot' })
  assert.equal(harness.status.visible, false, 'deleting active Dot thread must immediately hide status bar')
  assert.equal(harness.toolbar.visible, false, 'deleting active Dot thread must immediately hide toolbar button')

  // With activeThreadId === null, a background chat.message.willSend must NOT show Dot chrome!
  harness.emit('chat.message.willSend', { threadId: 'thread_cron_dot', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot', providerId: 'chatgpt-dot' })
  assert.equal(harness.status.visible, false, 'chat.message.willSend with activeThreadId=null must not show Dot chrome')
  assert.equal(harness.toolbar.visible, false)

  // Case G: Startup directly on a Dot thread shows BOTH status bar and toolbar button.
  const dotStartup = createHarness({
    activeThread: { id: 'thread_dot_home', title: 'Dot Home', model: 'plugin:alma-dot-plugin:chatgpt-dot:dot' },
  })
  const handle2 = await activate(dotStartup.context)
  t.after(async () => { await handle2.dispose().catch(() => {}) })
  assert.equal(dotStartup.status.visible, true)
  assert.equal(dotStartup.toolbar.visible, true)
  assert.equal(dotStartup.notifications.length, 0)
  assert.equal(dotStartup.getWithProgressCalls(), 0)
})
