import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { bindOrigins } from '../core/origin.mjs'
import { cleanAlmaTurns } from '../core/chat-history.mjs'
import { createDotServer } from '../core/server.mjs'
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

test('v0.4.0 P0: live activity tracker broadcasts local MCP tool calls via withProgress, status, and SSE without extra cloud RTT', async (t) => {
  const dir = await makeTempDir()
  const events = []
  const progressReports = []
  let progressClosed = false
  const statusUpdates = []
  const ui = {
    async withProgress(opts, task) {
      progressReports.push({ type: 'start', title: opts.title, cancellable: opts.cancellable })
      await task({ report: (v) => progressReports.push({ type: 'report', message: v.message }) }, { isCancellationRequested: false })
      progressClosed = true
    },
    showNotification() {},
  }
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    progressToastDelayMs: 5000,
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

  // Dot invokes a read-only local MCP tool WITHOUT calling dot_progress -> activity tracker auto-surfaces it!
  await callMcpTool(server, token, 'alma_list_threads', {})
  await waitFor(() => progressReports.some((r) => r.message?.includes('正在翻看本地对话列表')))
  assert.ok(statusUpdates.includes('正在翻看本地对话列表…'))

  // Stream a long (>80 chars) answer via dot_reply to verify smooth micro-streaming & automatic toast cleanup.
  const longReply = '第一段结论：所有检查都已通过。'.repeat(6)
  await callMcpTool(server, token, 'dot_reply', { request_id: reqId, text: longReply })
  const sse = await (await resPromise).text()
  const contentChunks = sse.split('\n')
    .filter((l) => l.startsWith('data: {'))
    .map((l) => JSON.parse(l.slice(6)).choices[0].delta.content)
    .filter(Boolean)
  assert.ok(contentChunks.length >= 2, 'long answer should smoothly stream across multiple SSE chunks')
  assert.equal(contentChunks.join(''), longReply)
  assert.match(sse, /"alma_status":"正在翻看本地对话列表…"/, 'SSE should carry host-ready alma_status delta')
  await waitFor(() => progressClosed)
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
  assert.ok(toasts.some((m) => m.includes('重构任务跑完啦')))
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
