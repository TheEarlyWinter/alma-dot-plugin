// v0.4.3 Track 1A — protocol / hold-window / progress / copy regression tests.
// Covers:
//  - providerInstructions(): dot_progress(needs_input) is non-blocking and never ends a turn
//  - MCP tool copy/schema: dot_message_user (no false Alma-alert promise), alma_herdr_dispatch (workspace|cwd)
//  - openai-compat SSE: dead alma_status field never emitted
//  - hold window: duplicate dot_reply_chunk(final) is idempotent, append/abort stay request_not_pending,
//    stale steer_version is gated first, retry duplicate matching uses cur.waiting.calledVersion
//  - progress: late dot_progress on a closed request is request_not_pending (cancel keeps request_cancelled)
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { createDotServer } from '../core/server.mjs'
import { hashToken, providerInstructions } from '../core/mcp-oauth.mjs'

// Test-only dummy values (not real secrets / thread ids).
const TEST_SUB_SECRET = `whsec_${Buffer.from('v043-protocol-test-secret-dummy').toString('base64')}`
const TARGET_DM = 'dm_v043_protocol_001'

async function makeTempDir() {
  return fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-v043-protocol-'))
}

function registerCleanup(t, dir, ...servers) {
  t.after(async () => {
    for (const s of servers) {
      if (s?.close) await s.close().catch(() => {})
      else if (s?.dispose) await s.dispose().catch(() => {})
    }
    await fs.rm(dir, { recursive: true, force: true })
  })
}

async function seedOfficialAuth(server, {
  clientId = 'cl_v043_official',
  token = 'tok_v043_official',
  subId = 'sub_v043_official',
  callbackUrl = 'https://connectors.api.openai.com/hooks/v043_official',
} = {}) {
  await server.store.transaction((state) => {
    state.clients[clientId] = {
      clientId,
      clientName: 'Official Test Client',
      redirectUris: ['https://chatgpt.com/cb'],
      createdAt: new Date().toISOString(),
    }
    state.accessTokens[hashToken(token)] = {
      clientId,
      resource: `${server.baseUrl}/mcp`,
      scope: 'mcp',
      expiresAt: Date.now() + 3_600_000,
    }
    state.subscriptions[subId] = {
      id: subId,
      clientId,
      name: 'dot.event',
      filters: {},
      callbackUrl,
      secret: TEST_SUB_SECRET,
      createdAt: new Date().toISOString(),
      expiresAt: null,
    }
  })
  return { token }
}

function callMcpHttp(server, token, name, args = {}) {
  const payload = JSON.stringify({
    jsonrpc: '2.0',
    id: Math.floor(Math.random() * 1e9),
    method: 'tools/call',
    params: { name, arguments: args },
  })
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1',
      port: server.port,
      path: '/mcp',
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
        'content-length': Buffer.byteLength(payload),
      },
    }, (res) => {
      let body = ''
      res.setEncoding('utf8')
      res.on('data', (d) => { body += d })
      res.on('end', () => {
        try {
          const parsed = JSON.parse(body)
          if (parsed.error) reject(Object.assign(new Error(parsed.error.message), { rpcCode: parsed.error.code }))
          else resolve(parsed.result.structuredContent)
        } catch (err) {
          reject(err)
        }
      })
    })
    req.on('error', reject)
    req.end(payload)
  })
}

async function mcpRpc(server, token, method, params = {}) {
  const response = await fetch(`http://127.0.0.1:${server.port}/mcp`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: Math.floor(Math.random() * 1e9), method, params }),
  })
  const body = await response.json()
  if (body.error) throw new Error(`${body.error.code}: ${body.error.message}`)
  return body.result
}

async function sendSseChat(server, messages, threadId = TARGET_DM) {
  const res = await fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${server.localApiKey}`,
      'content-type': 'application/json',
      ...(threadId ? { 'x-alma-thread-id': threadId } : {}),
    },
    body: JSON.stringify({ model: 'dot', stream: true, messages }),
  })
  assert.equal(res.status, 200)
  const requestId = res.headers.get('x-alma-request-id')
  const raw = await res.text()
  assert.match(raw, /data: \[DONE\]/)
  let content = ''
  for (const line of raw.split('\n')) {
    if (!line.startsWith('data: ')) continue
    if (line.trim() === 'data: [DONE]') continue
    content += JSON.parse(line.slice(6)).choices[0].delta.content || ''
  }
  return { requestId, content, raw }
}

async function waitFor(predicate, timeoutMs = 5000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const val = await predicate()
    if (val) return val
    await delay(10)
  }
  throw new Error('waitFor timeout')
}

function holdServerConfig(dir, webhooks, extra = {}) {
  return {
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
    ...extra,
  }
}

test('v0.4.3 protocol: providerInstructions marks needs_input as a non-blocking state that never ends a turn', () => {
  const text = providerInstructions()
  assert.match(text, /dot_progress\(phase:'needs_input'\) 只是非阻塞的中间态/)
  assert.match(text, /绝不能作为回合终点/)
  assert.match(text, /仍必须以 dot_reply 或 dot_reply_chunk\(mode:'final'\) 收尾释放当前气泡/)
  assert.match(text, /除非收到 dot_cancel_request/)
  assert.match(text, /never ends a turn/)
  assert.match(text, /dot_reply_chunk\(mode:'final'\) to release the current bubble/)
  assert.match(text, /unless a dot_cancel_request arrives/)
  // The old wording told the model to park the turn on needs_input.
  assert.equal(/等待用户补充或需要用户去 ChatGPT 官方端审批\/接管云电脑时用 dot_progress 的 needs_input/.test(text), false)
  // dot_message_user guidance matches the tool description wording ("投递", not "提醒").
  assert.match(text, /默认发回专属主聊天室、自动进入上下文并支持忙时自动排队投递/)
  assert.equal(text.includes('忙时自动排队提醒'), false)
})

test('v0.4.3 protocol: dot_message_user copy drops the false Alma alert promise; alma_herdr_dispatch requires workspace or cwd', async (t) => {
  const dir = await makeTempDir()
  const server = await createDotServer(holdServerConfig(dir, [], { quickFollowUpSeconds: 0 }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const init = await mcpRpc(server, token, 'initialize')
  assert.match(init.instructions, /dot_progress\(phase:'needs_input'\) 只是非阻塞的中间态/)
  assert.match(init.instructions, /never ends a turn/)

  const { tools } = await mcpRpc(server, token, 'tools/list')
  const message = tools.find((entry) => entry.name === 'dot_message_user')
  assert.ok(message, 'dot_message_user must be advertised')
  assert.equal(/alerts the user in Alma/i.test(message.description), false, 'must not promise an Alma alert/popup')
  assert.match(message.description, /dedicated DM by default/)
  assert.match(message.description, /thread context by default \(in_context=false keeps it out\)/)
  assert.match(message.description, /queues automatically while the target thread is busy/)
  assert.match(message.description, /Delivered through Alma thread sync/)
  assert.match(message.description, /does not promise an OS-level popup/)

  const dispatch = tools.find((entry) => entry.name === 'alma_herdr_dispatch')
  assert.ok(dispatch, 'alma_herdr_dispatch must be advertised')
  assert.match(dispatch.description, /at least one of workspace or cwd/)
  assert.match(dispatch.description, /workspace or cwd is required/)
  assert.match(dispatch.inputSchema.properties.workspace.description, /at least one of the two is required/)
  assert.match(dispatch.inputSchema.properties.cwd.description, /at least one of the two is required/)

  // OpenAI-compatible MCP schema: keep the top level free of unsupported combinators,
  // workspace/cwd stay optional strings and the required list is unchanged.
  for (const key of ['oneOf', 'anyOf', 'allOf', 'not', 'if']) {
    assert.equal(key in dispatch.inputSchema, false, `inputSchema must not use top-level ${key}`)
  }
  assert.deepEqual(dispatch.inputSchema.required, ['agent', 'task'])
  assert.equal(dispatch.inputSchema.properties.workspace.type, 'string')
  assert.equal(dispatch.inputSchema.properties.cwd.type, 'string')
  assert.equal(dispatch.inputSchema.additionalProperties, false)
})

test('v0.4.3 protocol: progress goes into content and never into reasoning or alma_status', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, { quickFollowUpSeconds: 0 }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const ssePromise = sendSseChat(server, [{ role: 'user', content: '查一下本地线程' }])
  const ev = await waitFor(() => webhooks[0])
  const requestId = ev.data.request_id

  const progress = await callMcpHttp(server, token, 'dot_progress', { request_id: requestId, text: '正在翻看本地对话', phase: 'running' })
  assert.equal(progress.ok, true)
  const reply = await callMcpHttp(server, token, 'dot_reply', { request_id: requestId, text: '查完了。' })
  assert.equal(reply.ok, true)

  const sse = await ssePromise
  assert.equal(sse.content, '正在翻看本地对话\n\n查完了。')
  assert.doesNotMatch(sse.raw, /reasoning_content|\[进度\]/)
  assert.equal(sse.raw.includes('alma_status'), false)

  const deltas = sse.raw.split('\n')
    .filter((line) => line.startsWith('data: {'))
    .map((line) => JSON.parse(line.slice(6)).choices[0].delta)
  assert.ok(deltas.some((delta) => typeof delta.content === 'string'))
  for (const delta of deltas) assert.equal('alma_status' in delta, false)

  const source = await fs.readFile(new URL('../core/openai-compat.mjs', import.meta.url), 'utf8')
  assert.equal(source.includes('alma_status'), false, 'dead alma_status field must stay out of core/openai-compat.mjs')
})

test('v0.4.3 protocol: emitLiveStatus with reasoning:false updates progress only and never writes an empty SSE shell frame', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, { quickFollowUpSeconds: 0 }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const ssePromise = sendSseChat(server, [{ role: 'user', content: '心跳测试' }])
  const ev = await waitFor(() => webhooks[0])
  const requestId = ev.data.request_id

  // Heartbeat / activity-label style updates pass reasoning:false: local progress changes,
  // but nothing (especially no { delta: { role: 'assistant' } } shell) is written to SSE.
  assert.equal(server.compat.emitLiveStatus(requestId, '心跳状态', { reasoning: false }), true)
  const row = server.compat.chatStatus().find((r) => r.request_id === requestId)
  assert.equal(row.progress, '心跳状态')

  // Legacy callers cannot turn a local status line into assistant content.
  assert.equal(server.compat.emitLiveStatus(requestId, '翻看本地对话', { reasoning: true }), true)

  const reply = await callMcpHttp(server, token, 'dot_reply', { request_id: requestId, text: '好了。' })
  assert.equal(reply.ok, true)
  const sse = await ssePromise
  assert.equal(sse.content, '好了。')

  assert.equal(sse.raw.includes('心跳状态'), false, 'reasoning:false status must never reach the SSE stream')
  assert.doesNotMatch(sse.raw, /reasoning_content|翻看本地对话/)

  const deltas = sse.raw.split('\n')
    .filter((line) => line.startsWith('data: {'))
    .map((line) => JSON.parse(line.slice(6)).choices[0].delta)
  for (const delta of deltas) assert.notDeepEqual(delta, { role: 'assistant' }, 'empty shell delta must not be emitted')
  for (const delta of deltas) {
    if (delta.role !== undefined) {
      assert.ok(
        typeof delta.content === 'string' || typeof delta.reasoning_content === 'string',
        `unexpected role-only delta: ${JSON.stringify(delta)}`,
      )
    }
  }
})

test('progress is visible before the answer arrives without consuming a chunk number', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, { instantAck: true, quickFollowUpSeconds: 0 }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)
  const response = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST', signal: AbortSignal.timeout(8000),
    headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': TARGET_DM },
    body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: '查一下' }] }),
  })
  const { data: { request_id } } = await waitFor(() => webhooks[0])
  const send = (name, args) => callMcpHttp(server, token, name, { request_id, ...args })
  const opening = '我先核对一下。'
  assert.ok((await send('dot_progress', { text: opening })).ok)
  const reader = (await response).body.pipeThrough(new TextDecoderStream()).getReader()
  let raw = ''
  while (!raw.includes(opening)) {
    const { done, value } = await reader.read()
    assert.equal(done, false)
    raw += value
  }
  assert.match(raw, /"content":"我先核对一下。/)
  assert.doesNotMatch(raw, /reasoning_content|\[DONE\]/)
  assert.ok((await send('dot_progress', { text: opening })).ok)
  assert.ok((await send('dot_progress', { text: '找到记录了。' })).ok)
  const first = { sequence: 1, mode: 'append', text: '一共' }
  assert.ok((await send('dot_reply_chunk', first)).ok)
  assert.ok((await send('dot_reply_chunk', first)).duplicate)
  assert.ok((await send('dot_progress', { text: '分片之间的进度' })).ok)
  assert.ok((await send('dot_reply_chunk', { sequence: 2, mode: 'final', text: '三条。' })).ok)
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    raw += value
  }
  const content = raw.split('\n').filter(l => l.startsWith('data: {'))
    .map(l => JSON.parse(l.slice(6)).choices[0].delta.content ?? '').join('')
  assert.equal(content, '我先核对一下。\n\n找到记录了。\n\n一共三条。')
  assert.doesNotMatch(raw, /reasoning_content|分片之间的进度/)
})

test('streamed openings deduplicate exact repeats, preserve shared words and handle smooth long replies', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, { smoothStream: true, quickFollowUpSeconds: 0 }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)
  const long = '核对好了，原记录都在。'.repeat(12)
  for (const [opening, chunks, expected] of [
    ['我看看。', ['我看看。'], '我看看。'],
    ['好', ['好', '的，收到。'], '好\n\n好的，收到。'],
    ['我看看。', ['我看看。\r\n\r\n' + long], '我看看。\n\n' + long],
    ['我看看。', ['我看', '看。', '查到了。'], '我看看。\n\n查到了。'],
  ]) {
    const idx = webhooks.length
    const reading = sendSseChat(server, [{ role: 'user', content: 'case ' + idx }])
    const { data: { request_id } } = await waitFor(() => webhooks[idx])
    assert.ok((await callMcpHttp(server, token, 'dot_progress', { request_id, text: opening })).ok)
    for (const [i, text] of chunks.slice(0, -1).entries()) {
      assert.ok((await callMcpHttp(server, token, 'dot_reply_chunk', { request_id, sequence: i + 1, mode: 'append', text })).ok)
    }
    assert.ok((await callMcpHttp(server, token, 'dot_reply', { request_id, text: chunks.join('') })).ok)
    assert.equal((await reading).content.trimEnd(), expected)
  }
})

test('progress paragraphs preserve three adjacent turns over one webhook for replies and chunks', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, { quickFollowUpSeconds: 5, quickFollowUpThreadId: TARGET_DM }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)
  const m1 = [{ role: 'user', content: '查一下' }]
  const first = sendSseChat(server, m1)
  const { data: { request_id } } = await waitFor(() => webhooks[0])
  const send = (name, args) => callMcpHttp(server, token, name, { request_id, ...args })
  await send('dot_progress', { text: '先看看。' })
  const hold1 = send('dot_reply', { text: '先看看。\n\n找到了。' })
  const a = (await first).content
  assert.equal(a, '先看看。\n\n找到了。')
  const m2 = [...m1, { role: 'assistant', content: a }, { role: 'user', content: '多少条？' }]
  const second = sendSseChat(server, m2)
  assert.equal((await hold1).reason, 'steering_required')
  assert.equal((await send('dot_progress', { text: '过期', steer_version: 0 })).reason, 'steering_required')
  assert.ok((await send('dot_progress', { text: '我数一下。', steer_version: 1 })).ok)
  assert.ok((await send('dot_reply_chunk', { sequence: 1, mode: 'append', text: '我数', steer_version: 1 })).ok)
  const hold2 = send('dot_reply_chunk', { sequence: 2, mode: 'final', text: '一下。两条。', steer_version: 1 })
  const b = (await second).content
  assert.equal(b, '我数一下。\n\n两条。')
  const third = sendSseChat(server, [...m2, { role: 'assistant', content: b }, { role: 'user', content: '好' }])
  assert.equal((await hold2).reason, 'steering_required')
  const hold3 = send('dot_reply', { text: '收到', steer_version: 2 })
  assert.equal((await third).content, '收到')
  assert.equal(webhooks.length, 1)
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  await hold3
})

test('v0.4.3 hold window: duplicate dot_reply_chunk(final) is idempotent, append/abort stay request_not_pending, stale versions are gated first', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, {
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 3000,
  }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const m1 = [{ role: 'user', content: '分段回答' }]
  const s1 = sendSseChat(server, m1)
  const e1 = await waitFor(() => webhooks[0])
  const cloudId = e1.data.request_id

  const part1 = await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 1, mode: 'append', text: '第一段。' })
  assert.equal(part1.ok, true)
  assert.equal(part1.request_id, cloudId)
  const finalHold = callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 2, mode: 'final', text: '结尾。' })
  assert.equal((await s1).content, '第一段。结尾。')
  await waitFor(() => server.quickFollowUp.hasLiveHoldWindow(TARGET_DM))

  // Stale steer_version while the hold window is open -> steering_required FIRST, window survives.
  const stale = await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 3, mode: 'final', text: '', steer_version: 9 })
  assert.equal(stale.ok, false)
  assert.equal(stale.reason, 'steering_required')
  assert.equal(stale.steer_version, 0)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true, 'stale gate must not consume the hold window')

  // append / abort never complete a retry: still request_not_pending and the window survives.
  const append = await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 3, mode: 'append', text: '多余段落' })
  assert.equal(append.ok, false)
  assert.equal(append.reason, 'request_not_pending')
  const abort = await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 3, mode: 'abort', text: '' })
  assert.equal(abort.ok, false)
  assert.equal(abort.reason, 'request_not_pending')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true)

  // Retried final with the held version -> idempotent duplicate, dead hold window closed immediately.
  const dup = await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 2, mode: 'final', text: '结尾。' })
  assert.equal(dup.ok, true)
  assert.equal(dup.duplicate, true)
  assert.equal(dup.request_id, cloudId)
  assert.equal(dup.sequence, 2)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), false)

  const settled = await finalHold
  assert.equal(settled.ok, true)
  assert.equal(settled.request_id, cloudId)
  assert.equal(settled.duplicate, undefined)

  // Late progress on the closed (duplicate_retry) request must NOT report idempotent success.
  const lateProgress = await callMcpHttp(server, token, 'dot_progress', { request_id: cloudId, text: '还在跑', phase: 'running' })
  assert.equal(lateProgress.ok, false)
  assert.equal(lateProgress.reason, 'request_not_pending')
})

test('v0.4.3 hold window: dot_reply retry gates stale versions before duplicate and matches cur.waiting.calledVersion', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, {
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 3000,
  }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const m1 = [{ role: 'user', content: '先回答' }]
  const s1 = sendSseChat(server, m1)
  const e1 = await waitFor(() => webhooks[0])
  const cloudId = e1.data.request_id
  const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '回答一' })
  assert.equal((await s1).content, '回答一')
  await waitFor(() => server.quickFollowUp.hasLiveHoldWindow(TARGET_DM))

  // Stale version is gated before the duplicate check and leaves the hold window alive.
  const stale = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '回答一', steer_version: 4 })
  assert.equal(stale.ok, false)
  assert.equal(stale.reason, 'steering_required')
  assert.equal(stale.steer_version, 0)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true)

  // Retry matching the held version (cur.waiting.calledVersion = 0) is an idempotent duplicate.
  const dup = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '回答一', steer_version: 0 })
  assert.equal(dup.ok, true)
  assert.equal(dup.duplicate, true)
  assert.equal(dup.request_id, cloudId)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), false)

  const settled = await hold
  assert.equal(settled.ok, true)
  assert.equal(settled.request_id, cloudId)
})

test('v0.4.3 progress: late dot_progress on expired/cancelled requests never reports idempotent success', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer(holdServerConfig(dir, webhooks, {
    quickFollowUpSeconds: 1,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 3000,
  }))
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // (a) Hold window expires on its own.
  const s1 = sendSseChat(server, [{ role: 'user', content: '过期测试' }])
  const e1 = await waitFor(() => webhooks[0])
  const expiredId = e1.data.request_id
  const hold1 = callMcpHttp(server, token, 'dot_reply', { request_id: expiredId, text: '答一' })
  assert.equal((await s1).content, '答一')
  await waitFor(() => server.quickFollowUp.hasLiveHoldWindow(TARGET_DM))
  await waitFor(() => !server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), 6000)
  assert.equal((await hold1).ok, true)

  const lateProgress = await callMcpHttp(server, token, 'dot_progress', { request_id: expiredId, text: '还在处理', phase: 'running' })
  assert.equal(lateProgress.ok, false)
  assert.equal(lateProgress.reason, 'request_not_pending')
  // dot_reply keeps its documented idempotent-duplicate behavior for the same closed state.
  const lateReply = await callMcpHttp(server, token, 'dot_reply', { request_id: expiredId, text: '答一' })
  assert.equal(lateReply.ok, true)
  assert.equal(lateReply.duplicate, true)

  // (b) Hold window closed by dot_cancel_request -> progress keeps request_cancelled.
  const nBefore = webhooks.length
  const s2 = sendSseChat(server, [{ role: 'user', content: '取消测试' }])
  const e2 = await waitFor(() => webhooks[nBefore])
  const cancelledId = e2.data.request_id
  const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: cancelledId, text: '答二' })
  assert.equal((await s2).content, '答二')
  await waitFor(() => server.quickFollowUp.hasLiveHoldWindow(TARGET_DM))

  const cancel = await callMcpHttp(server, token, 'dot_cancel_request', { request_id: cancelledId })
  assert.equal(cancel.ok, true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), false)
  assert.equal((await hold2).ok, true)

  const cancelledProgress = await callMcpHttp(server, token, 'dot_progress', { request_id: cancelledId, text: '还在处理', phase: 'running' })
  assert.equal(cancelledProgress.ok, false)
  assert.equal(cancelledProgress.reason, 'request_cancelled')
})
