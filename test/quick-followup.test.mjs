import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { createDotServer } from '../core/server.mjs'
import { activate } from '../core/plugin.mjs'
import { hashToken } from '../core/mcp-oauth.mjs'
import {
  MAX_CONCURRENT_HOLD_SESSIONS,
  normalizeQuickFollowUpConfig,
  stripRepeatedReplyPrefix,
  isOfficialChatSubscription,
  isAdjacentConversationTurn,
  digestHistoryPrefix,
} from '../core/quick-followup.mjs'

const SECRET = 'whsec_MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY='
const TARGET_DM = 'dm_quick_target_001'
const OTHER_DM = 'dm_quick_other_002'

async function makeTempDir() {
  return fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-qfu-test-'))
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
  clientId = 'cl_official_1',
  token = 'tok_official_1',
  subId = 'sub_official_1',
  callbackUrl = 'https://connectors.api.openai.com/hooks/official_1',
  extraClient = { clientId: 'cl_other_2', token: 'tok_other_2' },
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
      secret: SECRET,
      createdAt: new Date().toISOString(),
      expiresAt: null,
    }
    if (extraClient) {
      state.clients[extraClient.clientId] = {
        clientId: extraClient.clientId,
        clientName: 'Other Client',
        redirectUris: ['https://chatgpt.com/cb'],
        createdAt: new Date().toISOString(),
      }
      state.accessTokens[hashToken(extraClient.token)] = {
        clientId: extraClient.clientId,
        resource: `${server.baseUrl}/mcp`,
        scope: 'mcp',
        expiresAt: Date.now() + 3_600_000,
      }
    }
  })
  return { token, otherToken: extraClient?.token }
}

function callMcpHttp(server, token, name, args = {}, { abortAfterMs = null } = {}) {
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
    let timer = null
    if (abortAfterMs != null) {
      timer = setTimeout(() => {
        req.destroy()
        resolve({ clientAborted: true })
      }, abortAfterMs)
    }
    req.on('error', () => {
      if (timer) clearTimeout(timer)
      resolve({ clientAborted: true })
    })
    req.on('close', () => { if (timer) clearTimeout(timer) })
    req.end(payload)
  })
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
  let stops = 0
  let dones = 0
  for (const line of raw.split('\n')) {
    if (!line.startsWith('data: ')) continue
    if (line.trim() === 'data: [DONE]') { dones++; continue }
    const choice = JSON.parse(line.slice(6)).choices[0]
    if (choice.finish_reason === 'stop') stops++
    content += choice.delta.content || ''
  }
  return { requestId, content, stops, dones, raw }
}

async function sendJsonChat(server, messages, threadId = TARGET_DM) {
  const res = await fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${server.localApiKey}`,
      'content-type': 'application/json',
      ...(threadId ? { 'x-alma-thread-id': threadId } : {}),
    },
    body: JSON.stringify({ model: 'dot', stream: false, messages }),
  })
  assert.equal(res.status, 200)
  const requestId = res.headers.get('x-alma-request-id')
  const body = await res.json()
  return { requestId, content: body.choices?.[0]?.message?.content || '', body }
}

async function waitFor(predicate, timeoutMs = 4000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const val = await predicate()
    if (val) return val
    await delay(10)
  }
  throw new Error('waitFor timeout')
}

test('pure helpers: v0.4.2 config defaults (90s all chats, fail-closed invalid ID), safe prefix stripping, official sub, and adjacency', () => {
  const def = normalizeQuickFollowUpConfig({})
  assert.equal(def.quickFollowUpSeconds, 90)
  assert.equal(def.quickFollowUpThreadId, '')
  assert.equal(def.scope, 'all')
  assert.equal(def.enabled, true)
  assert.equal(def.maxConcurrentSessions, MAX_CONCURRENT_HOLD_SESSIONS)

  const wildcard = normalizeQuickFollowUpConfig({ quickFollowUpThreadId: ' * ' })
  assert.equal(wildcard.scope, 'all')
  assert.equal(wildcard.quickFollowUpThreadId, '*')
  assert.equal(wildcard.enabled, true)

  const clamped = normalizeQuickFollowUpConfig({ quickFollowUpSeconds: 999, quickFollowUpThreadId: TARGET_DM })
  assert.equal(clamped.quickFollowUpSeconds, 105)
  assert.equal(clamped.scope, 'thread')
  assert.equal(clamped.quickFollowUpThreadId, TARGET_DM)
  assert.equal(clamped.enabled, true)

  const zero = normalizeQuickFollowUpConfig({ quickFollowUpSeconds: 0, quickFollowUpThreadId: '' })
  assert.equal(zero.scope, 'all')
  assert.equal(zero.enabled, false)

  // Fail-closed: non-empty invalid thread ID must NEVER widen to all chats.
  for (const bad of ['bad id!!', 'ab', '-leading-dash', 12345]) {
    const inv = normalizeQuickFollowUpConfig({ quickFollowUpSeconds: 90, quickFollowUpThreadId: bad })
    assert.equal(inv.scope, 'invalid')
    assert.equal(inv.enabled, false)
    assert.equal(inv.quickFollowUpThreadId, '')
  }

  // Prefix stripping must NEVER corrupt legitimate shared prefixes like "好" -> "好的".
  assert.equal(stripRepeatedReplyPrefix('好', '好的'), '好的')
  assert.equal(stripRepeatedReplyPrefix('好', '好\n明天见'), '好\n明天见')
  assert.equal(stripRepeatedReplyPrefix('好', '好\n\n明天见'), '明天见')
  assert.equal(stripRepeatedReplyPrefix('好的', '好的'), '好的')
  assert.equal(stripRepeatedReplyPrefix('甲段', '甲段\n\n乙段'), '乙段')
  assert.equal(stripRepeatedReplyPrefix('第一段完整答复已经说清楚了。', '第一段完整答复已经说清楚了。\n第二段补充。'), '第二段补充。')

  assert.equal(isOfficialChatSubscription({ id: 's1', clientId: 'c1', callbackUrl: 'https://connectors.api.openai.com/h' }), true)
  assert.equal(isOfficialChatSubscription({ id: 's1', clientId: 'c1', callbackUrl: 'https://chatgpt.com/hook' }), true)
  assert.equal(isOfficialChatSubscription({ id: 's1', clientId: 'c1', callbackUrl: 'https://example.com/hook' }), false)
  assert.equal(isOfficialChatSubscription({ id: 's1', clientId: 'c1', callbackUrl: 'https://chatgpt.com:8443/hook' }), false)
  assert.equal(isOfficialChatSubscription({ id: 's1', clientId: 'c1', callbackUrl: 'http://chatgpt.com/hook' }), false)

  const h1 = [{ role: 'user', text: '第一问' }]
  const prevTurn = { historyLength: 1, historyDigest: digestHistoryPrefix(h1), replyText: '第一答' }
  assert.equal(isAdjacentConversationTurn(prevTurn, {
    text: '第二问',
    history: [{ role: 'user', text: '第一问' }, { role: 'assistant', text: '第一答' }, { role: 'user', text: '第二问' }],
  }), true)
  // Regenerated Turn 1 (no assistant turn) or edited branch -> not adjacent
  assert.equal(isAdjacentConversationTurn(prevTurn, { text: '第一问', history: [{ role: 'user', text: '第一问' }] }), false)
  assert.equal(isAdjacentConversationTurn(prevTurn, {
    text: '第二问',
    history: [{ role: 'user', text: '改写过的第一问' }, { role: 'assistant', text: '第一答' }, { role: 'user', text: '第二问' }],
  }), false)
})

test('real HTTP/MCP SSE: 3 consecutive turns over 1 webhook, instant Turn 1 SSE finish, strict steer_version, client binding & no local-ID leak', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 2,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 2500,
    webhookTransport: async ({ body }) => {
      webhooks.push(JSON.parse(body))
      return { ok: true, status: 200, body: '' }
    },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token, otherToken } = await seedOfficialAuth(server)

  // Turn 1: SSE #1 finishes immediately while MCP dot_reply stays held.
  const msgs1 = [{ role: 'user', content: '第一句测试' }]
  const sse1Promise = sendSseChat(server, msgs1)
  const ev1 = await waitFor(() => webhooks[0])
  const cloudId = ev1.data.request_id
  let hold1Settled = false
  const mcp1Promise = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '好' })
    .finally(() => { hold1Settled = true })

  const sse1 = await sse1Promise
  assert.equal(sse1.requestId, cloudId)
  assert.equal(sse1.content, '好')
  assert.equal(sse1.stops, 1)
  assert.equal(sse1.dones, 1)
  assert.equal(hold1Settled, false, 'Turn 1 SSE must finish without waiting for MCP hold window')

  // Turn 2: normal chat box follow-up with true adjacent history -> handed off via steering_required.
  const msgs2 = [...msgs1, { role: 'assistant', content: '好' }, { role: 'user', content: '继续说' }]
  const sse2Promise = sendSseChat(server, msgs2)
  const gate1 = await mcp1Promise
  assert.equal(gate1.ok, false)
  assert.equal(gate1.reason, 'steering_required')
  assert.equal(gate1.steer_version, 1)
  assert.deepEqual(gate1.updates, ['继续说'])
  assert.equal(webhooks.length, 1, 'Turn 2 must NOT send a second webhook')

  // Hidden local ID req_2 must NEVER leak via dot_read_inbox or bypass cloud steer_version.
  const inboxList = await callMcpHttp(server, token, 'dot_read_inbox', {})
  assert.equal(inboxList.pending.length, 0)
  const activeRows = server.compat.chatStatus().filter((r) => !r.finished_at)
  assert.equal(activeRows.length, 1)
  const localId2 = activeRows[0].request_id
  assert.notEqual(localId2, cloudId)
  assert.equal((await callMcpHttp(server, token, 'dot_read_inbox', { request_id: localId2 })).found, false)
  assert.equal((await callMcpHttp(server, token, 'dot_reply', { request_id: localId2, text: 'bypass' })).reason, 'request_not_pending')

  // Stale version and unauthorized client are rejected.
  const stale = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '好的', steer_version: 0 })
  assert.equal(stale.reason, 'steering_required')
  assert.equal(stale.steer_version, 1)
  const foreign = await callMcpHttp(server, otherToken, 'dot_reply', { request_id: cloudId, text: 'hijack', steer_version: 1 })
  assert.equal(foreign.ok, false)
  assert.equal(foreign.reason, 'unavailable')

  // Authorized reply with "好的" after "好" must preserve "好的" intact (not strip "好"!).
  let hold2Settled = false
  const mcp2Promise = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '好的', steer_version: 1 })
    .finally(() => { hold2Settled = true })
  const sse2 = await sse2Promise
  assert.equal(sse2.requestId, localId2)
  assert.equal(sse2.content, '好的')
  assert.equal(sse2.stops, 1)
  assert.equal(sse2.dones, 1)
  assert.equal(hold2Settled, false)

  // Turn 3: monotonic steer_version = 2, plus repeated-paragraph stripping ("好的\n\n第三答" -> "第三答").
  const msgs3 = [...msgs2, { role: 'assistant', content: '好的' }, { role: 'user', content: '第三句' }]
  const sse3Promise = sendSseChat(server, msgs3)
  const gate2 = await mcp2Promise
  assert.equal(gate2.reason, 'steering_required')
  assert.equal(gate2.steer_version, 2)
  assert.deepEqual(gate2.updates, ['第三句'])
  assert.equal(webhooks.length, 1)

  const mcp3Promise = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '好的\n\n第三答', steer_version: 2 })
  const sse3 = await sse3Promise
  assert.equal(sse3.content, '第三答')
  assert.equal(sse3.stops, 1)
  assert.equal(sse3.dones, 1)

  // Quiet expiry after Turn 3 ends cleanly with { ok: true, request_id: cloudId }.
  const final3 = await mcp3Promise
  assert.equal(final3.ok, true)
  assert.equal(final3.request_id, cloudId)
  assert.equal(webhooks.length, 1)
  assert.equal(server.compat.pendingCount(), 0)

  const telemetry = server.telemetry.recent(50)
  assert.ok(telemetry.some((e) => e.stage === 'quick_followup_hold' && e.hold_outcome === 'followed_up'))
  assert.ok(telemetry.some((e) => e.stage === 'quick_followup_hold' && e.hold_outcome === 'expired'))
  assert.ok(telemetry.some((e) => e.stage === 'quick_followup_turn' && e.relay_outcome === 'replied'))
})

test('isolation: 0 disables globally, invalid thread ID fails closed, and single-thread filter isolates other DMs', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    crossThreadContinuity: false,
    // createDotServer defaults quickFollowUpSeconds to 0 so standalone server callers do not hold unexpectedly.
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  assert.equal(server.getQuickFollowUpConfig().quickFollowUpSeconds, 0)
  assert.equal(server.getQuickFollowUpConfig().enabled, false)

  // Disabled when quickFollowUpSeconds === 0: dot_reply returns immediately without holding.
  const s0 = sendSseChat(server, [{ role: 'user', content: '全局关闭' }], TARGET_DM)
  const e0 = await waitFor(() => webhooks[0])
  const t0 = Date.now()
  const r0 = await callMcpHttp(server, token, 'dot_reply', { request_id: e0.data.request_id, text: '立即返回' })
  assert.equal(r0.ok, true)
  assert.ok(Date.now() - t0 < 1500, 'must not hold when quickFollowUpSeconds is 0')
  assert.equal((await s0).content, '立即返回')

  // Invalid non-empty thread ID fails closed AND stays closed even if seconds are patched later.
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 90, quickFollowUpThreadId: 'bad thread id!!' })
  assert.equal(server.getQuickFollowUpConfig().scope, 'invalid')
  assert.equal(server.getQuickFollowUpConfig().enabled, false)
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 60 })
  assert.equal(server.getQuickFollowUpConfig().scope, 'invalid')
  assert.equal(server.getQuickFollowUpConfig().enabled, false)

  const sBad = sendSseChat(server, [{ role: 'user', content: '非法ID不放宽' }], TARGET_DM)
  const eBad = await waitFor(() => webhooks[1])
  const tBad = Date.now()
  const rBad = await callMcpHttp(server, token, 'dot_reply', { request_id: eBad.data.request_id, text: '未挂起' })
  assert.equal(rBad.ok, true)
  assert.ok(Date.now() - tBad < 1500, 'invalid non-empty thread ID must fail closed')
  assert.equal((await sBad).content, '未挂起')

  // Enable live for TARGET_DM only with short test hold.
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 3, quickFollowUpThreadId: TARGET_DM })

  const m1 = [{ role: 'user', content: '专属一' }]
  const sse1 = sendSseChat(server, m1, TARGET_DM)
  const e1 = await waitFor(() => webhooks[2])
  const cloudId = e1.data.request_id
  const hold1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '专属答一' })
  assert.equal((await sse1).content, '专属答一')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true)

  // Other DM sends & receives normally via webhook WITHOUT disturbing TARGET_DM's hold window!
  const otherSse = sendSseChat(server, [{ role: 'user', content: '别的窗' }], OTHER_DM)
  const eOther = await waitFor(() => webhooks[3])
  assert.equal(eOther.data.thread_id, OTHER_DM)
  const rOther = await callMcpHttp(server, token, 'dot_reply', { request_id: eOther.data.request_id, text: '别的窗答' })
  assert.equal(rOther.ok, true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(OTHER_DM), false)
  assert.equal((await otherSse).content, '别的窗答')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true, 'other DM must NOT break target DM hold window')

  // TARGET_DM follow-up still rides the intact hold window!
  const m2 = [...m1, { role: 'assistant', content: '专属答一' }, { role: 'user', content: '专属二' }]
  const sse2 = sendSseChat(server, m2, TARGET_DM)
  const gate = await hold1
  assert.equal(gate.reason, 'steering_required')
  assert.equal(gate.steer_version, 1)
  assert.equal(webhooks.length, 4, 'target DM follow-up used hold window, not a 5th webhook')

  const done2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '专属答二', steer_version: 1 })
  assert.equal((await sse2).content, '专属答二')
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  assert.equal((await done2).ok, true)
})

test('same-DM ineligible follow-ups (attachment/image, non-adjacent branch/regenerate, oversized) release hold and fall back to normal webhook', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: TARGET_DM,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const png1x1 = 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=='

  // Case A: Image follow-up bypasses hold window immediately -> normal webhook.
  {
    const m1 = [{ role: 'user', content: '看图前' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[0])
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: e1.data.request_id, text: '好的准备看图' })
    assert.equal((await s1).content, '好的准备看图')

    const m2 = [...m1, { role: 'assistant', content: '好的准备看图' }, {
      role: 'user',
      content: [{ type: 'text', text: '看这张图' }, { type: 'image_url', image_url: { url: png1x1 } }],
    }]
    const s2 = sendSseChat(server, m2)
    assert.equal((await hold).ok, true, 'old hold window must release cleanly on ineligible turn')
    const e2 = await waitFor(() => webhooks[1])
    assert.equal(e2.data.has_images, true)
    const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: e2.data.request_id, text: '看到了图' })
    assert.equal((await s2).content, '看到了图')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    await hold2
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 3, quickFollowUpThreadId: TARGET_DM })
  }

  // Case B: Branch / regeneration (Turn 1 resent without assistant turn) bypasses to normal webhook.
  {
    const nBefore = webhooks.length
    const m1 = [{ role: 'user', content: '原问题' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[nBefore])
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: e1.data.request_id, text: '原答案' })
    assert.equal((await s1).content, '原答案')

    const sRegen = sendSseChat(server, [{ role: 'user', content: '原问题' }])
    assert.equal((await hold).ok, true)
    const eRegen = await waitFor(() => webhooks[nBefore + 1])
    assert.notEqual(eRegen.data.request_id, e1.data.request_id)
    const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: eRegen.data.request_id, text: '重生成答案' })
    assert.equal((await sRegen).content, '重生成答案')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    await hold2
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 3, quickFollowUpThreadId: TARGET_DM })
  }

  // Case C: Oversized (>2000 chars) follow-up bypasses to normal webhook.
  {
    const nBefore = webhooks.length
    const m1 = [{ role: 'user', content: '短开场' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[nBefore])
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: e1.data.request_id, text: '短回复' })
    assert.equal((await s1).content, '短回复')

    const longText = '长'.repeat(2100)
    const m2 = [...m1, { role: 'assistant', content: '短回复' }, { role: 'user', content: longText }]
    const s2 = sendSseChat(server, m2)
    assert.equal((await hold).ok, true)
    const e2 = await waitFor(() => webhooks[nBefore + 1])
    const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: e2.data.request_id, text: '收到长文' })
    assert.equal((await s2).content, '收到长文')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    await hold2
  }
})

test('MCP transport drop during hold and duplicate dot_reply retry abort dead hold window cleanly without duplicate write', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: TARGET_DM,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // 1. Premature MCP HTTP socket drop releases hold window immediately -> Turn 2 uses normal webhook.
  {
    const m1 = [{ role: 'user', content: '掉线前' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[0])
    const dropped = callMcpHttp(server, token, 'dot_reply', { request_id: e1.data.request_id, text: '答一' }, { abortAfterMs: 120 })
    assert.equal((await s1).content, '答一')
    assert.equal((await dropped).clientAborted, true)
    await waitFor(() => !server.quickFollowUp.hasLiveHoldWindow(TARGET_DM))

    const m2 = [...m1, { role: 'assistant', content: '答一' }, { role: 'user', content: '掉线后' }]
    const s2 = sendSseChat(server, m2)
    const e2 = await waitFor(() => webhooks[1])
    const h2 = callMcpHttp(server, token, 'dot_reply', { request_id: e2.data.request_id, text: '正常webhook答二' })
    assert.equal((await s2).content, '正常webhook答二')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    await h2
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 5, quickFollowUpThreadId: TARGET_DM })
  }

  // 2. Duplicate dot_reply retry while original hold is alive aborts dead window & returns idempotent duplicate.
  {
    const nBefore = webhooks.length
    const m1 = [{ role: 'user', content: '重试前' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[nBefore])
    const id1 = e1.data.request_id
    const firstHold = callMcpHttp(server, token, 'dot_reply', { request_id: id1, text: '只写一次' })
    assert.equal((await s1).content, '只写一次')
    assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true)

    const retryRes = await callMcpHttp(server, token, 'dot_reply', { request_id: id1, text: '只写一次' })
    assert.equal(retryRes.ok, true)
    assert.equal(retryRes.duplicate, true)
    assert.equal((await firstHold).ok, true)
    assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), false)

    // Next message now goes directly to normal webhook.
    const m2 = [...m1, { role: 'assistant', content: '只写一次' }, { role: 'user', content: '重试后' }]
    const s2 = sendSseChat(server, m2)
    const e2 = await waitFor(() => webhooks[nBefore + 1])
    const h2 = callMcpHttp(server, token, 'dot_reply', { request_id: e2.data.request_id, text: '补发正常' })
    assert.equal((await s2).content, '补发正常')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    await h2
  }
})

test('post-handoff safety: NEVER resends webhook on silence or restart; unconfirmed notice & late-reply rejection; activity extends slow task', async (t) => {
  const dir = await makeTempDir()
  const statePath = path.join(dir, 'state.json')
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath,
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 220,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
    runner: async (args) => args[0] === 'threads' ? { stdout: '[]', code: 0 } : { stdout: '', code: 0 },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // 1. Silence after handoff -> ZERO duplicate webhook, explicit unconfirmed notice, late dot_reply rejected.
  {
    const m1 = [{ role: 'user', content: '无响应测试一' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[0])
    const cloudId = e1.data.request_id
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '收到一' })
    assert.equal((await s1).content, '收到一')

    const m2 = [...m1, { role: 'assistant', content: '收到一' }, { role: 'user', content: '执行重要写操作' }]
    const s2 = sendSseChat(server, m2)
    const gate = await hold
    assert.equal(gate.reason, 'steering_required')

    const res2 = await s2
    assert.match(res2.content, /尚未收到 ChatGPT Dot 确认回复/)
    assert.equal(webhooks.length, 1, 'MUST NOT resend webhook after steering_required handoff')

    // Late dot_reply after unconfirmed timeout is rejected cleanly (not idempotent duplicate!).
    const late = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '迟到回复', steer_version: 1 })
    assert.equal(late.ok, false)
    assert.equal(late.reason, 'request_not_pending')
  }

  // 2. Slow task with explicit dot_progress disarms pickup watchdog and succeeds well after pickupTimeoutMs.
  {
    const nBefore = webhooks.length
    const m1 = [{ role: 'user', content: '慢任务一' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[nBefore])
    const cloudId = e1.data.request_id
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '慢任务首答' })
    assert.equal((await s1).content, '慢任务首答')

    const m2 = [...m1, { role: 'assistant', content: '慢任务首答' }, { role: 'user', content: '查完再回' }]
    const s2 = sendSseChat(server, m2)
    const gate = await hold
    assert.equal(gate.reason, 'steering_required')
    assert.equal(gate.steer_version, 1)

    await delay(100)
    // Tool activity refreshes pickup watchdog; dot_progress confirms pickup permanently.
    await callMcpHttp(server, token, 'alma_list_threads', {})
    await delay(140)
    const prog = await callMcpHttp(server, token, 'dot_progress', { request_id: cloudId, text: '正在整理结果', steer_version: 1 })
    assert.equal(prog.ok, true)
    assert.equal(prog.request_id, cloudId)
    await delay(320) // longer than pickupTimeoutMs=220ms!
    const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '慢任务最终结果', steer_version: 1 })
    assert.equal((await s2).content, '正在整理结果\n\n慢任务最终结果')
    assert.equal(webhooks.length, nBefore + 1)
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    await hold2
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 3, quickFollowUpThreadId: TARGET_DM })
  }

  // 3. Restart while a handed-off request is still pending MUST NOT auto-resend webhook!
  {
    const nBefore = webhooks.length
    const m1 = [{ role: 'user', content: '重启前首句' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[nBefore])
    const cloudId = e1.data.request_id
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '重启前首答' })
    assert.equal((await s1).content, '重启前首答')

    const m2 = [...m1, { role: 'assistant', content: '重启前首答' }, { role: 'user', content: '重启前补充写操作' }]
    const s2 = sendSseChat(server, m2).catch(() => null)
    const gate = await hold
    assert.equal(gate.reason, 'steering_required')

    await server.close()
    await s2

    const webhooksAfterRestart = []
    const restarted = await createDotServer({
      port: 0,
      statePath,
      baseUrl: 'https://dot.example.com',
      watch: false,
      quickFollowUpSeconds: 3,
      quickFollowUpThreadId: TARGET_DM,
      webhookTransport: async ({ body }) => { webhooksAfterRestart.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
    })
    await restarted.listen()
    registerCleanup(t, dir, restarted)
    await delay(120)
    assert.equal(webhooksAfterRestart.length, 0, 'restart MUST NOT replay an already handed-off steer request as a webhook')
    assert.equal(restarted.compat.pendingCount(), 0)
  }
})

test('panel steer, monotonic version from Turn 1 panel steer, chunked Turn 2, cancel, concurrency, and subscription guard', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 3000,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // Turn 1 receives a mid-turn panel steer (version 0 -> 1) before dot_reply.
  const m1 = [{ role: 'user', content: '先写大纲' }]
  const s1 = sendSseChat(server, m1)
  const e1 = await waitFor(() => webhooks[0])
  const cloudId = e1.data.request_id

  const panelSteer1 = await server.compat.control({
    action: 'steer', request_id: cloudId, thread_id: TARGET_DM, text: '简短点', steer_version: 0,
  })
  assert.equal(panelSteer1.ok, true)
  assert.equal(panelSteer1.steer_version, 1)

  const stale1 = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '大纲', steer_version: 0 })
  assert.equal(stale1.reason, 'steering_required')
  assert.equal(stale1.steer_version, 1)

  const hold1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '简短大纲', steer_version: 1 })
  assert.equal((await s1).content, '简短大纲')

  // Turn 2 via chat box -> monotonic steer_version = 2!
  const m2 = [...m1, { role: 'assistant', content: '简短大纲' }, { role: 'user', content: '展开第一点' }]
  const s2 = sendSseChat(server, m2)
  const gate2 = await hold1
  assert.equal(gate2.reason, 'steering_required')
  assert.equal(gate2.steer_version, 2)
  assert.deepEqual(gate2.updates, ['展开第一点'])

  // User also steers Turn 2 in desktop panel -> steer_version increments to 3!
  const active2 = server.compat.chatStatus().find((r) => !r.finished_at)
  assert.equal(active2.steer_version, 2)
  const panelSteer2 = await server.compat.control({
    action: 'steer', request_id: active2.request_id, thread_id: TARGET_DM, text: '加一个例子', steer_version: 2,
  })
  assert.equal(panelSteer2.ok, true)
  assert.equal(panelSteer2.steer_version, 3)

  // Dot trying version 2 gets gated to version 3 with both updates, then streams via dot_reply_chunk!
  const gate3 = await callMcpHttp(server, token, 'dot_reply_chunk', {
    request_id: cloudId, sequence: 1, mode: 'append', text: '第一段', steer_version: 2,
  })
  assert.equal(gate3.reason, 'steering_required')
  assert.equal(gate3.steer_version, 3)
  assert.deepEqual(gate3.updates, ['展开第一点', '加一个例子'])

  const c1 = await callMcpHttp(server, token, 'dot_reply_chunk', {
    request_id: cloudId, sequence: 1, mode: 'append', text: '第一段：', steer_version: 3,
  })
  assert.equal(c1.ok, true)
  assert.equal(c1.request_id, cloudId)
  const hold2 = callMcpHttp(server, token, 'dot_reply_chunk', {
    request_id: cloudId, sequence: 2, mode: 'final', text: '附带例子。', steer_version: 3,
  })
  assert.equal((await s2).content, '第一段：附带例子。')

  // Turn 3 handed off, then cancelled via panel -> late cloud reply gets request_cancelled.
  const m3 = [...m2, { role: 'assistant', content: '第一段：附带例子。' }, { role: 'user', content: '再写第三段' }]
  const s3 = sendSseChat(server, m3)
  const gate4 = await hold2
  assert.equal(gate4.reason, 'steering_required')
  assert.equal(gate4.steer_version, 4)

  const active3 = server.compat.chatStatus().find((r) => !r.finished_at)
  const cancelRes = await server.compat.control({ action: 'cancel', request_id: active3.request_id, thread_id: TARGET_DM })
  assert.equal(cancelRes.ok, true)
  assert.match((await s3).content, /已取消/)
  const afterCancel = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '晚了', steer_version: 4 })
  assert.equal(afterCancel.ok, false)
  assert.equal(afterCancel.reason, 'request_cancelled')

  // Adding a second chat subscription breaks the sole-subscription invariant -> bypasses hold cleanly.
  await server.store.transaction((state) => {
    state.subscriptions.sub_second = {
      id: 'sub_second', clientId: 'cl_other_2', name: 'dot.event', filters: {},
      callbackUrl: 'https://connectors.api.openai.com/hooks/second', secret: SECRET,
      createdAt: new Date().toISOString(), expiresAt: null,
    }
  })
  const nBefore = webhooks.length
  const s4 = sendSseChat(server, [{ role: 'user', content: '双订阅测试' }])
  const e4 = await waitFor(() => webhooks[nBefore])
  const r4 = await callMcpHttp(server, token, 'dot_reply', { request_id: e4.data.request_id, text: '不挂起' })
  assert.equal(r4.ok, true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), false)
  assert.equal((await s4).content, '不挂起')
})

test('concurrency guard: parallel requests in target DM never collide or open overlapping hold windows', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: TARGET_DM,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // Two concurrent requests arrive in TARGET_DM before Turn 1 finishes.
  const sA = sendSseChat(server, [{ role: 'user', content: '并发一' }], TARGET_DM)
  const sB = sendSseChat(server, [{ role: 'user', content: '并发二' }], TARGET_DM)
  await waitFor(() => webhooks.length === 2)
  // Concurrent requests may reach the transport in either order.
  const idA = webhooks.find(event => event.data.text === '并发一').data.request_id
  const idB = webhooks.find(event => event.data.text === '并发二').data.request_id

  // Answering A while B is still pending MUST NOT open a hold window.
  const rA = await callMcpHttp(server, token, 'dot_reply', { request_id: idA, text: '并发答一' })
  assert.equal(rA.ok, true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), false)
  assert.equal((await sA).content, '并发答一')

  // Answering B leaves pendingCountForThread=0, so B can cleanly open a hold window.
  const holdB = callMcpHttp(server, token, 'dot_reply', { request_id: idB, text: '并发答二' })
  assert.equal((await sB).content, '并发答二')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(TARGET_DM), true)
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  assert.equal((await holdB).ok, true)
})

test('plugin activate & hot settings reload: defaults ON (90s all chats) out of the box, live reload via onDidChange without restart', async (t) => {
  const dir = await makeTempDir()
  process.env.ALMA_DOT_STATE_PATH = path.join(dir, 'state.json')
  t.after(() => { delete process.env.ALMA_DOT_STATE_PATH })

  // Omit quickFollowUpSeconds and quickFollowUpThreadId completely to test out-of-the-box defaults.
  const settings = new Map([
    ['enabled', true],
    ['port', 0],
    ['baseUrl', 'https://dot.example.com'],
    ['smoothStream', false],
    ['instantAck', false],
  ])
  const listeners = new Set()
  const context = {
    id: 'alma-dot-plugin',
    logger: { info() {}, warn() {}, error() {} },
    settings: {
      get: async (k, d) => (settings.has(k) ? settings.get(k) : d),
      onDidChange: (fn) => { listeners.add(fn); return { dispose: () => listeners.delete(fn) } },
    },
    providers: { register: () => ({ dispose() {} }) },
    commands: { register: () => ({ dispose() {} }) },
    events: { on: () => ({ dispose() {} }) },
    ui: {
      createStatusBarItem: () => ({ show() {}, dispose() {} }),
      createPanel: () => ({ show() {}, postMessage() {}, onMessage: () => ({ dispose() {} }), dispose() {} }),
      showNotification() {},
    },
  }

  const handle = await activate(context)
  registerCleanup(t, dir, handle)

  // Default plugin config is ON for all normal Dot chats at 90 seconds.
  const initialCfg = handle.server.getQuickFollowUpConfig()
  assert.equal(initialCfg.quickFollowUpSeconds, 90)
  assert.equal(initialCfg.quickFollowUpThreadId, '')
  assert.equal(initialCfg.scope, 'all')
  assert.equal(initialCfg.enabled, true)

  // Verify out-of-the-box 90s quick follow-up works on an arbitrary brand-new thread with 1 webhook.
  const webhooks = []
  handle.server.mcp.webhookTransport = async ({ body }) => {
    webhooks.push(JSON.parse(body))
    return { ok: true, status: 200, body: '' }
  }
  const { token } = await seedOfficialAuth(handle.server)
  const freshThread = 'any_fresh_dot_thread_01'
  const m1 = [{ role: 'user', content: '开箱即用一' }]
  const s1 = sendSseChat(handle.server, m1, freshThread)
  const e1 = await waitFor(() => webhooks[0])
  const cloudId = e1.data.request_id
  const hold1 = callMcpHttp(handle.server, token, 'dot_reply', { request_id: cloudId, text: '开箱答一' })
  assert.equal((await s1).content, '开箱答一')
  assert.equal(handle.server.quickFollowUp.hasLiveHoldWindow(freshThread), true)

  const m2 = [...m1, { role: 'assistant', content: '开箱答一' }, { role: 'user', content: '开箱即用二' }]
  const s2 = sendSseChat(handle.server, m2, freshThread)
  const gate = await hold1
  assert.equal(gate.reason, 'steering_required')
  assert.equal(gate.steer_version, 1)
  assert.equal(webhooks.length, 1)
  const hold2 = callMcpHttp(handle.server, token, 'dot_reply', { request_id: cloudId, text: '开箱答二', steer_version: 1 })
  assert.equal((await s2).content, '开箱答二')

  // Hot-narrow to TARGET_DM via onDidChange: immediately closes freshThread's idle hold window.
  settings.set('quickFollowUpThreadId', TARGET_DM)
  for (const fn of listeners) await fn({ key: 'quickFollowUpThreadId' })
  assert.equal((await hold2).ok, true)
  assert.equal(handle.server.quickFollowUp.hasLiveHoldWindow(freshThread), false)
  assert.equal(handle.server.getQuickFollowUpConfig().scope, 'thread')
  assert.equal(handle.server.getQuickFollowUpConfig().quickFollowUpThreadId, TARGET_DM)

  // Hot-widen to '*' -> scope='all', enabled=true.
  settings.set('quickFollowUpThreadId', '*')
  for (const fn of listeners) await fn({ key: 'quickFollowUpThreadId' })
  assert.equal(handle.server.getQuickFollowUpConfig().scope, 'all')
  assert.equal(handle.server.getQuickFollowUpConfig().enabled, true)

  // Hot-disable by setting seconds to 0.
  settings.set('quickFollowUpSeconds', 0)
  for (const fn of listeners) await fn({ key: 'quickFollowUpSeconds' })
  assert.equal(handle.server.getQuickFollowUpConfig().enabled, false)
})

test('regression (a): cancelling or disposing during async handoff verification never emits fallback webhook', async () => {
  const { QuickFollowUpBridge } = await import('../core/quick-followup.mjs')
  const published = []
  const pendingSet = new Set(['req_1'])
  let releaseVerify
  const verifyGate = new Promise((r) => { releaseVerify = r })
  const history1 = [{ role: 'user', text: '第一句' }]
  const history2 = [{ role: 'user', text: '第一句' }, { role: 'assistant', text: '第一答' }, { role: 'user', text: '第二句' }]

  const fakeCompat = {
    sessions: { changed() {} },
    pendingCountForThread: () => pendingSet.size,
    isPending: (id) => pendingSet.has(id),
    getPendingMeta: (id) => id === 'req_1'
      ? { request_id: 'req_1', thread_id: TARGET_DM, isStream: true, text: '第一句', history: history1, partsCount: 0, partsPrefix: '', flow: { steers: [], acknowledged: 0 } }
      : id === 'req_2'
        ? { request_id: 'req_2', thread_id: TARGET_DM, isStream: true, text: '第二句', history: history2, partsCount: 0, partsPrefix: '', flow: { steers: [], acknowledged: 0 } }
        : null,
    reply: async (id) => { pendingSet.delete(id); return { ok: true, request_id: id, thread_id: TARGET_DM } },
    commitSteerHandoff: async (id) => pendingSet.has(id),
    revertSteerHandoff: async () => true,
  }

  let verifyCalls = 0
  const bridge = new QuickFollowUpBridge({
    publishEvent: async (ev) => { published.push(ev); return [{ ok: true }] },
    verifySoleOfficialClient: async () => {
      verifyCalls++
      if (verifyCalls === 1) return { ok: true, clientId: 'cl_1', subscriptionId: 'sub_1' }
      await verifyGate
      return { ok: true, clientId: 'cl_1', subscriptionId: 'sub_1' }
    },
    compat: fakeCompat,
    config: { quickFollowUpSeconds: 5, quickFollowUpThreadId: TARGET_DM },
  })
  bridge.recordTurnSubscription('req_1', { clientId: 'cl_1', subscriptionId: 'sub_1' })

  const hold1 = bridge.handleDotReply({ request_id: 'req_1', text: '第一答' }, { clientId: 'cl_1' })
  await waitFor(() => bridge.hasLiveHoldWindow(TARGET_DM))

  // Start Turn 2 intercept; cancel req_2 while verifySoleOfficialClient is awaited.
  pendingSet.add('req_2')
  const interceptPromise = bridge.interceptPublishEvent({ kind: 'chat', request_id: 'req_2', thread_id: TARGET_DM, text: '第二句' }, {})
  await waitFor(() => verifyCalls === 2)
  pendingSet.delete('req_2')
  releaseVerify()

  const out = await interceptPromise
  assert.deepEqual(out, [])
  assert.equal(published.length, 0, 'must NEVER send webhook for a request cancelled during await')
  assert.equal((await hold1).ok, true)

  // Also test dispose() during commitSteerHandoff await: must never emit fallback webhook.
  let releaseCommit
  const commitGate = new Promise((r) => { releaseCommit = r })
  fakeCompat.commitSteerHandoff = async (id) => { await commitGate; return pendingSet.has(id) }
  verifyCalls = 0
  const bridge2 = new QuickFollowUpBridge({
    publishEvent: async (ev) => { published.push(ev); return [{ ok: true }] },
    verifySoleOfficialClient: async () => ({ ok: true, clientId: 'cl_1', subscriptionId: 'sub_1' }),
    compat: fakeCompat,
    config: { quickFollowUpSeconds: 5, quickFollowUpThreadId: TARGET_DM },
  })
  pendingSet.add('req_1')
  bridge2.recordTurnSubscription('req_1', { clientId: 'cl_1', subscriptionId: 'sub_1' })
  const hold2 = bridge2.handleDotReply({ request_id: 'req_1', text: '第一答' }, { clientId: 'cl_1' })
  await waitFor(() => bridge2.hasLiveHoldWindow(TARGET_DM))
  pendingSet.add('req_2')
  const intercept2 = bridge2.interceptPublishEvent({ kind: 'chat', request_id: 'req_2', thread_id: TARGET_DM, text: '第二句' }, {})
  await delay(30)
  bridge2.dispose()
  releaseCommit()
  assert.deepEqual(await intercept2, [])
  assert.equal(published.length, 0, 'must NEVER send webhook after dispose() during commitSteerHandoff')
  assert.equal((await hold2).ok, true)
  bridge.dispose()
})

test('regression (b): missing Turn 1 subscription binding skips hold window without breaking Turn 1 reply', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: TARGET_DM,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // Seed a pending Turn 1 directly into state WITHOUT a recorded sole-subscription webhook binding,
  // or simulate restart recovery where #turnBindings has no entry for Turn 1.
  const s1 = sendSseChat(server, [{ role: 'user', content: '无绑定记录测试' }])
  const e1 = await waitFor(() => webhooks[0])
  const id1 = e1.data.request_id
  // Replace bridge instance state by re-creating a fresh bridge? Even cleaner: verify with a direct
  // bridge unit check AND live server check where Turn 1 binding was never recorded.
  const { QuickFollowUpBridge } = await import('../core/quick-followup.mjs')
  let replied = false
  const bridgeNoBind = new QuickFollowUpBridge({
    publishEvent: async () => [{ ok: true }],
    verifySoleOfficialClient: async () => ({ ok: true, clientId: 'cl_official_1', subscriptionId: 'sub_official_1' }),
    compat: {
      pendingCountForThread: () => 0,
      getPendingMeta: () => ({ request_id: 'req_nobind', thread_id: TARGET_DM, isStream: true, text: 'hi', history: [{ role: 'user', text: 'hi' }], partsCount: 0, partsPrefix: '', flow: { steers: [], acknowledged: 0 } }),
      reply: async (id) => { replied = true; return { ok: true, request_id: id, thread_id: TARGET_DM } },
    },
    config: { quickFollowUpSeconds: 5, quickFollowUpThreadId: TARGET_DM },
  })
  const t0 = Date.now()
  const resNoBind = await bridgeNoBind.handleDotReply({ request_id: 'req_nobind', text: '首答正常' }, { clientId: 'cl_official_1' })
  assert.equal(replied, true)
  assert.equal(resNoBind.ok, true)
  assert.equal(bridgeNoBind.hasLiveHoldWindow(TARGET_DM), false, 'must not open hold window without Turn 1 binding')
  assert.ok(Date.now() - t0 < 500)
  bridgeNoBind.dispose()

  // Complete live s1 cleanly.
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  await callMcpHttp(server, token, 'dot_reply', { request_id: id1, text: '结束' })
  assert.equal((await s1).content, '结束')
})

test('regression (c): invalid reply/chunk/progress preserve pickup watchdog & session; unrelated tool calls do not extend watchdog', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: TARGET_DM,
    quickFollowUpPickupTimeoutMs: 320,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
    runner: async (args) => args[0] === 'threads' ? { stdout: '[]', code: 0 } : { stdout: '{"messages":[]}', code: 0 },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // Subcase 1: invalid calls (empty reply, bad seq chunk, invalid abort with text, empty progress, bad phase)
  // AND unrelated tool calls (other thread_id, dot_delivery_status) MUST NOT close session or extend watchdog.
  {
    const m1 = [{ role: 'user', content: '校验一' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[0])
    const cloudId = e1.data.request_id
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '首答一' })
    assert.equal((await s1).content, '首答一')

    const m2 = [...m1, { role: 'assistant', content: '首答一' }, { role: 'user', content: '校验二' }]
    const s2 = sendSseChat(server, m2)
    const gate = await hold
    assert.equal(gate.reason, 'steering_required')

    // All invalid tool inputs must return ok:false WITHOUT closing the session or disarming watchdog.
    assert.equal((await callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '   ', steer_version: 1 })).reason, 'empty_reply')
    assert.equal((await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 3, mode: 'append', text: '错序号', steer_version: 1 })).reason, 'sequence_conflict')
    assert.equal((await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 1, mode: 'abort', text: '非法带文本', steer_version: 1 })).reason, 'invalid_chunk')
    assert.equal((await callMcpHttp(server, token, 'dot_progress', { request_id: cloudId, text: '   ', steer_version: 1 })).reason, 'empty_progress')
    assert.equal((await callMcpHttp(server, token, 'dot_progress', { request_id: cloudId, text: 'ok', phase: 'bad_phase', steer_version: 1 })).reason, 'invalid_phase')
    assert.equal(server.quickFollowUp.hasActiveCloudSession(cloudId), true, 'invalid abort/chunk/progress must not close session')

    // Unrelated thread_id & non-activity tools must NOT extend pickup watchdog past ~320ms.
    const tBeforeNoise = Date.now()
    for (let i = 0; i < 4; i++) {
      await delay(90)
      await callMcpHttp(server, token, 'dot_delivery_status', {})
      await callMcpHttp(server, token, 'dot_read_inbox', { request_id: 'req_unrelated_999' })
      await callMcpHttp(server, token, 'alma_thread_read', { thread_id: OTHER_DM }).catch(() => {})
      if (!server.quickFollowUp.hasActiveCloudSession(cloudId)) break
    }
    const res2 = await s2
    assert.match(res2.content, /尚未收到 ChatGPT Dot 确认回复/)
    assert.ok(Date.now() - tBeforeNoise < 700, 'watchdog must still expire on time despite invalid/unrelated calls')
    assert.equal(webhooks.length, 1)
  }

  // Subcase 2: after invalid chunk/progress/reply, a valid follow-up reply before watchdog expiry still succeeds.
  {
    const nBefore = webhooks.length
    const m1 = [{ role: 'user', content: '恢复一' }]
    const s1 = sendSseChat(server, m1)
    const e1 = await waitFor(() => webhooks[nBefore])
    const cloudId = e1.data.request_id
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '恢复答一' })
    assert.equal((await s1).content, '恢复答一')

    const m2 = [...m1, { role: 'assistant', content: '恢复答一' }, { role: 'user', content: '恢复二' }]
    const s2 = sendSseChat(server, m2)
    await hold

    assert.equal((await callMcpHttp(server, token, 'dot_reply_chunk', { request_id: cloudId, sequence: 1, mode: 'abort', text: 'bad', steer_version: 1 })).reason, 'invalid_chunk')
    const ok2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '纠正后的正常答二', steer_version: 1 })
    assert.equal((await s2).content, '纠正后的正常答二')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    assert.equal((await ok2).ok, true)
  }
})

test('regression (d): instantAck leaves both webhook and handoff replies free of transport messages', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: true,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: TARGET_DM,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const m1 = [{ role: 'user', content: 'ack一' }]
  const s1Promise = sendSseChat(server, m1)
  const e1 = await waitFor(() => webhooks[0])
  const cloudId = e1.data.request_id
  // Allow the webhook to complete before replying
  await delay(30)
  const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: 'ack答一' })
  const s1 = await s1Promise
  assert.equal(s1.content, 'ack答一')
  assert.doesNotMatch(s1.raw, /reasoning_content|已送达 ChatGPT Dot/)

  const m2 = [...m1, { role: 'assistant', content: 'ack答一' }, { role: 'user', content: 'ack二' }]
  const s2Promise = sendSseChat(server, m2)
  const gate = await hold
  assert.equal(gate.reason, 'steering_required')
  await delay(30)
  const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: 'ack答二', steer_version: 1 })
  const s2 = await s2Promise
  assert.doesNotMatch(s2.raw, /reasoning_content|已转交当前 ChatGPT Dot 对话/)
  assert.doesNotMatch(s2.raw, /已送达 ChatGPT Dot（\d+ms）/)
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  await hold2
})

test('regression (e): long history (>30 turns with recent_truncated=true) uses steer_hold; cross_thread_context bypasses safely', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: true,
    quickFollowUpSeconds: 4,
    quickFollowUpThreadId: TARGET_DM,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // Build 32 prior turns (64 messages) so buildChatEvent marks recent_truncated=true and truncated=true.
  const longHistory = []
  for (let i = 1; i <= 32; i++) {
    longHistory.push({ role: 'user', content: `历史问题 ${i}：` + '内容'.repeat(20) })
    longHistory.push({ role: 'assistant', content: `历史回答 ${i}：` + '回复'.repeat(20) })
  }

  const m1 = [...longHistory, { role: 'user', content: '长历史第一句' }]
  const s1Promise = sendSseChat(server, m1)
  const e1 = await waitFor(() => webhooks[0])
  assert.equal(e1.data.recent_truncated, true)
  assert.equal(e1.data.truncated, true)
  assert.equal(e1.data.text_truncated, false)

  const cloudId = e1.data.request_id
  const hold1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '收到长历史1' })
  assert.equal((await s1Promise).content, '收到长历史1')

  // Turn 2 also has recent_truncated=true & truncated=true, yet text_truncated=false -> MUST hit steer_hold!
  const m2 = [...m1, { role: 'assistant', content: '收到长历史1' }, { role: 'user', content: '长历史第二句' }]
  const s2Promise = sendSseChat(server, m2)
  const gate = await hold1
  assert.equal(gate.reason, 'steering_required')
  assert.equal(gate.steer_version, 1)
  assert.deepEqual(gate.updates, ['长历史第二句'])
  assert.equal(webhooks.length, 1, 'long history plain-text follow-up must NOT fall back to a second webhook')

  const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '收到长历史2', steer_version: 1 })
  const s2 = await s2Promise
  assert.equal(s2.content, '收到长历史2')
  assert.doesNotMatch(s2.raw, /reasoning_content|已转交当前 ChatGPT Dot 对话/)
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  assert.equal((await hold2).ok, true)

  // Verify cross_thread_context still safely releases hold window and falls back to normal webhook.
  const { QuickFollowUpBridge } = await import('../core/quick-followup.mjs')
  const published = []
  const pendingSet = new Set(['req_c1'])
  const h1 = [{ role: 'user', text: '一' }]
  const h2 = [{ role: 'user', text: '一' }, { role: 'assistant', text: '答一' }, { role: 'user', text: '二' }]
  const bridge = new QuickFollowUpBridge({
    publishEvent: async (ev) => { published.push(ev); return [{ ok: true }] },
    verifySoleOfficialClient: async () => ({ ok: true, clientId: 'cl_1', subscriptionId: 'sub_1' }),
    compat: {
      sessions: { changed() {} },
      pendingCountForThread: () => pendingSet.size,
      isPending: (id) => pendingSet.has(id),
      getPendingMeta: (id) => id === 'req_c1'
        ? { request_id: 'req_c1', thread_id: TARGET_DM, isStream: true, text: '一', history: h1, partsCount: 0, partsPrefix: '', flow: { steers: [], acknowledged: 0 } }
        : { request_id: 'req_c2', thread_id: TARGET_DM, isStream: true, text: '二', history: h2, partsCount: 0, partsPrefix: '', flow: { steers: [], acknowledged: 0 } },
      reply: async (id) => { pendingSet.delete(id); return { ok: true, request_id: id, thread_id: TARGET_DM } },
    },
    config: { quickFollowUpSeconds: 5, quickFollowUpThreadId: TARGET_DM },
  })
  bridge.recordTurnSubscription('req_c1', { clientId: 'cl_1', subscriptionId: 'sub_1' })
  const holdC = bridge.handleDotReply({ request_id: 'req_c1', text: '答一' }, { clientId: 'cl_1' })
  await waitFor(() => bridge.hasLiveHoldWindow(TARGET_DM))
  pendingSet.add('req_c2')
  await bridge.interceptPublishEvent({
    kind: 'chat', request_id: 'req_c2', thread_id: TARGET_DM, text: '二', cross_thread_context: '来自另一会话的摘要',
  }, {})
  assert.equal((await holdC).ok, true)
  assert.equal(published.length, 1, 'cross_thread_context must bypass hold and emit normal webhook')
  bridge.dispose()
})


test('v0.4.2 scope: "" and "*" auto-enable on arbitrary new threads without binding; 0 disables globally; invalid non-empty fails closed', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    crossThreadContinuity: false,
    quickFollowUpSeconds: 3,
    quickFollowUpThreadId: '',
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  // 1. Empty string "" works automatically on any brand-new thread without binding.
  {
    const th = 'thread_scope_empty_01'
    const m1 = [{ role: 'user', content: '空串首句' }]
    const s1 = sendSseChat(server, m1, th)
    const e1 = await waitFor(() => webhooks[0])
    const cloudId = e1.data.request_id
    const hold1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '空串首答' })
    assert.equal((await s1).content, '空串首答')
    assert.equal(server.quickFollowUp.hasLiveHoldWindow(th), true)

    const m2 = [...m1, { role: 'assistant', content: '空串首答' }, { role: 'user', content: '空串续问' }]
    const s2 = sendSseChat(server, m2, th)
    const gate = await hold1
    assert.equal(gate.reason, 'steering_required')
    assert.equal(gate.steer_version, 1)
    assert.equal(webhooks.length, 1)

    const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '空串续答', steer_version: 1 })
    assert.equal((await s2).content, '空串续答')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    assert.equal((await hold2).ok, true)
  }

  // 2. Wildcard "*" works automatically on any brand-new thread without binding.
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 3, quickFollowUpThreadId: '*' })
  assert.equal(server.getQuickFollowUpConfig().scope, 'all')
  assert.equal(server.getQuickFollowUpConfig().enabled, true)
  {
    const nBefore = webhooks.length
    const th = 'thread_scope_star_02'
    const m1 = [{ role: 'user', content: '星号首句' }]
    const s1 = sendSseChat(server, m1, th)
    const e1 = await waitFor(() => webhooks[nBefore])
    const cloudId = e1.data.request_id
    const hold1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '星号首答' })
    assert.equal((await s1).content, '星号首答')

    const m2 = [...m1, { role: 'assistant', content: '星号首答' }, { role: 'user', content: '星号续问' }]
    const s2 = sendSseChat(server, m2, th)
    const gate = await hold1
    assert.equal(gate.reason, 'steering_required')
    assert.equal(webhooks.length, nBefore + 1)

    const hold2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: '星号续答', steer_version: 1 })
    assert.equal((await s2).content, '星号续答')
    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    assert.equal((await hold2).ok, true)
  }
})

test('v0.4.2 dual-session concurrent independent hold: Thread A & Thread B hold simultaneously, follow up B then A over 2 webhooks, plus hot-reload narrowing & widening', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    crossThreadContinuity: false,
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: '',
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const threadA = 'thread_dual_alpha_01'
  const threadB = 'thread_dual_beta_02'

  // Open independent hold on Thread A.
  const mA1 = [{ role: 'user', content: 'A首句' }]
  const sA1 = sendSseChat(server, mA1, threadA)
  const eA1 = await waitFor(() => webhooks.find((w) => w.data.thread_id === threadA))
  const cloudA = eA1.data.request_id
  const holdA1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudA, text: 'A首答' })
  assert.equal((await sA1).content, 'A首答')

  // Open independent hold on Thread B simultaneously.
  const mB1 = [{ role: 'user', content: 'B首句' }]
  const sB1 = sendSseChat(server, mB1, threadB)
  const eB1 = await waitFor(() => webhooks.find((w) => w.data.thread_id === threadB))
  const cloudB = eB1.data.request_id
  assert.notEqual(cloudA, cloudB)
  const holdB1 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudB, text: 'B首答' })
  assert.equal((await sB1).content, 'B首答')

  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadA), true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadB), true)
  assert.equal(server.quickFollowUp.activeHoldCount(), 2)
  assert.equal(webhooks.length, 2)

  // Follow up in B first: rides cloudB without disturbing A's hold window!
  const mB2 = [...mB1, { role: 'assistant', content: 'B首答' }, { role: 'user', content: 'B续问' }]
  const sB2 = sendSseChat(server, mB2, threadB)
  const gateB = await holdB1
  assert.equal(gateB.reason, 'steering_required')
  assert.equal(gateB.steer_version, 1)
  assert.deepEqual(gateB.updates, ['B续问'])
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadA), true, 'Thread B follow-up must not touch Thread A hold')
  assert.equal(webhooks.length, 2)

  const holdB2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudB, text: 'B续答', steer_version: 1 })
  assert.equal((await sB2).content, 'B续答')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadB), true)

  // Now switch back and follow up in A: rides cloudA without disturbing B's hold window!
  const mA2 = [...mA1, { role: 'assistant', content: 'A首答' }, { role: 'user', content: 'A续问' }]
  const sA2 = sendSseChat(server, mA2, threadA)
  const gateA = await holdA1
  assert.equal(gateA.reason, 'steering_required')
  assert.equal(gateA.steer_version, 1)
  assert.deepEqual(gateA.updates, ['A续问'])
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadB), true, 'Thread A follow-up must not touch Thread B hold')
  assert.equal(webhooks.length, 2, 'only 2 webhooks total across 4 turns in 2 threads')

  const holdA2 = callMcpHttp(server, token, 'dot_reply', { request_id: cloudA, text: 'A续答', steer_version: 1 })
  assert.equal((await sA2).content, 'A续答')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadA), true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadB), true)

  // Hot-narrow from all -> threadA: immediately closes B's idle hold while preserving A's!
  server.setQuickFollowUpConfig({ quickFollowUpThreadId: threadA })
  assert.equal((await holdB2).ok, true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadB), false)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadA), true)

  // Hot-widen from threadA -> "" (all): preserves A's existing hold session!
  server.setQuickFollowUpConfig({ quickFollowUpThreadId: '' })
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(threadA), true)

  // Hot-disable via quickFollowUpSeconds: 0: immediately releases all remaining idle holds!
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  assert.equal((await holdA2).ok, true)
  assert.equal(server.quickFollowUp.activeSessionCount(), 0)
})

test('v0.4.2 capacity limit & safe eviction: evicts earliest idle hold (capacity_evicted) and never evicts active in-flight replies', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    crossThreadContinuity: false,
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: '',
    quickFollowUpMaxConcurrent: 2,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const openThreadHold = async (th, label) => {
    const m1 = [{ role: 'user', content: `${label}一` }]
    const s1 = sendSseChat(server, m1, th)
    const ev = await waitFor(() => webhooks.find((w) => w.data.thread_id === th && w.data.text === `${label}一`))
    const cloudId = ev.data.request_id
    const hold = callMcpHttp(server, token, 'dot_reply', { request_id: cloudId, text: `${label}答一` })
    assert.equal((await s1).content, `${label}答一`)
    return { th, m1, cloudId, hold }
  }

  // Case 1: 2 idle holds (A, B) -> C opens -> A (earliest idle) is evicted with capacity_evicted; B & C stay open.
  const tA = await openThreadHold('thread_cap_A01', 'A')
  const tB = await openThreadHold('thread_cap_B02', 'B')
  assert.equal(server.quickFollowUp.activeHoldCount(), 2)

  const tC = await openThreadHold('thread_cap_C03', 'C')
  assert.equal((await tA.hold).ok, true, 'evicted idle hold resolves cleanly with ok:true')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(tA.th), false)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(tB.th), true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(tC.th), true)
  assert.equal(server.quickFollowUp.activeHoldCount(), 2)
  assert.ok(
    server.telemetry.recent(50).some((e) => e.stage === 'quick_followup_hold' && e.request_id === tA.cloudId && e.hold_outcome === 'capacity_evicted'),
    'telemetry must record capacity_evicted for earliest idle session',
  )

  // Case 2: B becomes ACTIVE (waiting for cloud follow-up reply), C is IDLE -> D opens -> C is evicted, B is UNTOUCHED!
  const mB2 = [...tB.m1, { role: 'assistant', content: 'B答一' }, { role: 'user', content: 'B续问' }]
  const sB2 = sendSseChat(server, mB2, tB.th)
  assert.equal((await tB.hold).reason, 'steering_required')

  const tD = await openThreadHold('thread_cap_D04', 'D')
  assert.equal((await tC.hold).ok, true, 'idle C must be evicted instead of active B')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(tC.th), false)
  assert.equal(server.quickFollowUp.hasActiveCloudSession(tB.cloudId), true, 'active in-flight B must NEVER be evicted')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(tD.th), true)

  // Case 3: Both B and D are ACTIVE (waiting for cloud follow-up replies) -> E finishes Turn 1 ->
  // E conservatively skips opening a hold window (returns immediately) while neither B nor D is evicted!
  const mD2 = [...tD.m1, { role: 'assistant', content: 'D答一' }, { role: 'user', content: 'D续问' }]
  const sD2 = sendSseChat(server, mD2, tD.th)
  assert.equal((await tD.hold).reason, 'steering_required')

  const mE1 = [{ role: 'user', content: 'E一' }]
  const sE1 = sendSseChat(server, mE1, 'thread_cap_E05')
  const evE = await waitFor(() => webhooks.find((w) => w.data.thread_id === 'thread_cap_E05'))
  const tStartE = Date.now()
  const rE = await callMcpHttp(server, token, 'dot_reply', { request_id: evE.data.request_id, text: 'E答一' })
  assert.equal(rE.ok, true)
  assert.ok(Date.now() - tStartE < 1500, 'E must not hold when all slots are active in-flight')
  assert.equal((await sE1).content, 'E答一')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow('thread_cap_E05'), false)
  assert.equal(server.quickFollowUp.hasActiveCloudSession(tB.cloudId), true)
  assert.equal(server.quickFollowUp.hasActiveCloudSession(tD.cloudId), true)

  // Both B and D still finish their cloud follow-up replies cleanly!
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
  const rB2 = await callMcpHttp(server, token, 'dot_reply', { request_id: tB.cloudId, text: 'B答二', steer_version: 1 })
  const rD2 = await callMcpHttp(server, token, 'dot_reply', { request_id: tD.cloudId, text: 'D答二', steer_version: 1 })
  assert.equal(rB2.ok, true)
  assert.equal(rD2.ok, true)
  assert.equal((await sB2).content, 'B答二')
  assert.equal((await sD2).content, 'D答二')
})

test('v0.4.2 non-streaming (stream: false) requests never open hold windows and bypass active hold safely', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    crossThreadContinuity: false,
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: '',
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const th = 'thread_nonstream_01'

  // 1. Non-streaming Turn 1 finishes immediately without opening a hold window.
  const j1 = sendJsonChat(server, [{ role: 'user', content: '非流式一' }], th)
  const e1 = await waitFor(() => webhooks[0])
  const t0 = Date.now()
  const r1 = await callMcpHttp(server, token, 'dot_reply', { request_id: e1.data.request_id, text: '非流式答一' })
  assert.equal(r1.ok, true)
  assert.ok(Date.now() - t0 < 1500, 'non-streaming Turn 1 must not open a hold window')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(th), false)
  assert.equal((await j1).content, '非流式答一')

  // 2. Streaming Turn 1 opens hold, then a non-streaming Turn 2 on the same thread releases hold & uses normal webhook.
  const m1 = [{ role: 'user', content: '流式一' }]
  const s1 = sendSseChat(server, m1, th)
  const e2 = await waitFor(() => webhooks[1])
  const hold = callMcpHttp(server, token, 'dot_reply', { request_id: e2.data.request_id, text: '流式答一' })
  assert.equal((await s1).content, '流式答一')
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(th), true)

  const m2 = [...m1, { role: 'assistant', content: '流式答一' }, { role: 'user', content: '后台非流式二' }]
  const j2 = sendJsonChat(server, m2, th)
  assert.equal((await hold).ok, true, 'non-streaming follow-up must release active hold cleanly')
  const e3 = await waitFor(() => webhooks[2])
  const r3 = await callMcpHttp(server, token, 'dot_reply', { request_id: e3.data.request_id, text: '后台非流式答二' })
  assert.equal(r3.ok, true)
  assert.equal(server.quickFollowUp.hasLiveHoldWindow(th), false)
  assert.equal((await j2).content, '后台非流式答二')
})

test('v0.4.2 multi-session noteClientToolActivity attribution: request_id/thread_id refresh only matching session; unscoped tools refresh only sole unconfirmed session', async (t) => {
  const dir = await makeTempDir()
  const webhooks = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    smoothStream: false,
    instantAck: false,
    crossThreadContinuity: false,
    quickFollowUpSeconds: 5,
    quickFollowUpThreadId: '',
    quickFollowUpPickupTimeoutMs: 280,
    webhookTransport: async ({ body }) => { webhooks.push(JSON.parse(body)); return { ok: true, status: 200, body: '' } },
    runner: async (args) => args[0] === 'threads' ? { stdout: '[]', code: 0 } : { stdout: '{"messages":[]}', code: 0 },
  })
  await server.listen()
  registerCleanup(t, dir, server)
  const { token } = await seedOfficialAuth(server)

  const thA = 'thread_act_A01'
  const thB = 'thread_act_B02'

  // Subcase 1: Both A and B are handed off awaiting pickup confirmation.
  // Calling thread-scoped tool for A keeps ONLY A alive past pickupTimeoutMs while B expires on time!
  {
    const mA1 = [{ role: 'user', content: '活动A1' }]
    const sA1 = sendSseChat(server, mA1, thA)
    const eA = await waitFor(() => webhooks.find((w) => w.data.thread_id === thA && w.data.text === '活动A1'))
    const cloudA = eA.data.request_id
    const holdA = callMcpHttp(server, token, 'dot_reply', { request_id: cloudA, text: 'A1答' })
    assert.equal((await sA1).content, 'A1答')

    const mB1 = [{ role: 'user', content: '活动B1' }]
    const sB1 = sendSseChat(server, mB1, thB)
    const eB = await waitFor(() => webhooks.find((w) => w.data.thread_id === thB && w.data.text === '活动B1'))
    const cloudB = eB.data.request_id
    const holdB = callMcpHttp(server, token, 'dot_reply', { request_id: cloudB, text: 'B1答' })
    assert.equal((await sB1).content, 'B1答')

    // Hand off both A and B simultaneously.
    const sA2 = sendSseChat(server, [...mA1, { role: 'assistant', content: 'A1答' }, { role: 'user', content: 'A2' }], thA)
    const sB2 = sendSseChat(server, [...mB1, { role: 'assistant', content: 'B1答' }, { role: 'user', content: 'B2' }], thB)
    assert.equal((await holdA).reason, 'steering_required')
    assert.equal((await holdB).reason, 'steering_required')

    // Repeatedly call unscoped tool (must NOT extend either when 2 unconfirmed exist) +
    // thread_id=thA tool (must extend ONLY A, NOT B).
    for (let i = 0; i < 4; i++) {
      await delay(95)
      await callMcpHttp(server, token, 'alma_list_threads', {})
      await callMcpHttp(server, token, 'alma_thread_read', { thread_id: thA })
    }

    // By ~380ms (>280ms), B must have timed out unconfirmed while A is still alive!
    const resB2 = await sB2
    assert.match(resB2.content, /尚未收到 ChatGPT Dot 确认回复/)
    assert.equal(server.quickFollowUp.hasActiveCloudSession(cloudB), false)
    assert.equal(server.quickFollowUp.hasActiveCloudSession(cloudA), true, 'thread-scoped tool must keep A alive')

    // Now that A is the SOLE unconfirmed session, unscoped tool keeps A alive too!
    await delay(140)
    await callMcpHttp(server, token, 'alma_list_threads', {})
    await delay(180)
    assert.equal(server.quickFollowUp.hasActiveCloudSession(cloudA), true, 'unscoped tool must refresh sole unconfirmed session')

    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    const rA2 = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudA, text: 'A2成功', steer_version: 1 })
    assert.equal(rA2.ok, true)
    assert.equal((await sA2).content, 'A2成功')
  }

  // Subcase 2: request_id-scoped tool refreshes ONLY the matching cloud session, not the other unconfirmed session.
  server.setQuickFollowUpConfig({ quickFollowUpSeconds: 5, quickFollowUpThreadId: '' })
  {
    const mA1 = [{ role: 'user', content: 'req归属A1' }]
    const sA1 = sendSseChat(server, mA1, thA)
    const eA = await waitFor(() => webhooks.find((w) => w.data.text === 'req归属A1'))
    const cloudA = eA.data.request_id
    const holdA = callMcpHttp(server, token, 'dot_reply', { request_id: cloudA, text: 'rA1答' })
    assert.equal((await sA1).content, 'rA1答')

    const mB1 = [{ role: 'user', content: 'req归属B1' }]
    const sB1 = sendSseChat(server, mB1, thB)
    const eB = await waitFor(() => webhooks.find((w) => w.data.text === 'req归属B1'))
    const cloudB = eB.data.request_id
    const holdB = callMcpHttp(server, token, 'dot_reply', { request_id: cloudB, text: 'rB1答' })
    assert.equal((await sB1).content, 'rB1答')

    const sA2 = sendSseChat(server, [...mA1, { role: 'assistant', content: 'rA1答' }, { role: 'user', content: 'rA2' }], thA)
    const sB2 = sendSseChat(server, [...mB1, { role: 'assistant', content: 'rB1答' }, { role: 'user', content: 'rB2' }], thB)
    assert.equal((await holdA).reason, 'steering_required')
    assert.equal((await holdB).reason, 'steering_required')

    // Direct request_id-scoped tool activity on cloudA must keep ONLY cloudA alive while cloudB expires.
    for (let i = 0; i < 4; i++) {
      await delay(95)
      server.quickFollowUp.noteClientToolActivity('cl_official_1', 'dot_read_inbox', cloudA, undefined)
    }
    const resB2 = await sB2
    assert.match(resB2.content, /尚未收到 ChatGPT Dot 确认回复/)
    assert.equal(server.quickFollowUp.hasActiveCloudSession(cloudB), false)
    assert.equal(server.quickFollowUp.hasActiveCloudSession(cloudA), true)

    server.setQuickFollowUpConfig({ quickFollowUpSeconds: 0 })
    const rA2 = await callMcpHttp(server, token, 'dot_reply', { request_id: cloudA, text: 'rA2成功', steer_version: 1 })
    assert.equal(rA2.ok, true)
    assert.equal((await sA2).content, 'rA2成功')
  }
})
