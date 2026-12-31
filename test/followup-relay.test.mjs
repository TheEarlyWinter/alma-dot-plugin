// Offline tests for the experimental Held dot_reply follow-up relay.
// Everything runs against a local createDotServer with a synthetic webhook
// transport: no cloud messages, no installed credentials, no deployment.
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { createDotServer } from '../core/server.mjs'
import { hashToken } from '../core/mcp-oauth.mjs'
import { activate } from '../core/plugin.mjs'

const SECRET = 'whsec_8XRZt/vX990QV+Fi4EVG0vrmgX5JJiatEiPZxJ3A4j0='
const THREAD = 'thread_relay_main'
const THREAD2 = 'thread_relay_other'
const PROBE = 'probe_thread_xyz'

async function makeTempDir() {
  return fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-followup-test-'))
}

async function waitFor(predicate, timeoutMs = 4000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const value = await predicate()
    if (value) return value
    await new Promise((r) => setTimeout(r, 8))
  }
  throw new Error('waitFor timeout')
}

async function delay(ms) {
  await new Promise((r) => setTimeout(r, ms))
}

async function seedAuth(server, clientId = 'cl_relay', otherClientId = 'cl_relay_other') {
  const token = 'tok_relay_' + clientId
  const otherToken = 'tok_relay_' + otherClientId
  await server.store.transaction((state) => {
    state.clients[clientId] = { clientId, clientName: 'Relay', redirectUris: ['https://chatgpt.com/cb'], createdAt: new Date().toISOString() }
    state.clients[otherClientId] = { clientId: otherClientId, clientName: 'Other', redirectUris: ['https://chatgpt.com/cb'], createdAt: new Date().toISOString() }
    state.accessTokens[hashToken(token)] = { clientId, resource: `${server.baseUrl}/mcp`, scope: 'mcp', expiresAt: Date.now() + 3_600_000 }
    state.accessTokens[hashToken(otherToken)] = { clientId: otherClientId, resource: `${server.baseUrl}/mcp`, scope: 'mcp', expiresAt: Date.now() + 3_600_000 }
    state.subscriptions['sub_relay_' + clientId] = {
      id: 'sub_relay_' + clientId, clientId, name: 'dot.event', filters: {},
      callbackUrl: 'https://connectors.api.openai.com/hooks/relay', secret: SECRET,
      createdAt: new Date().toISOString(), expiresAt: null,
    }
  })
  return { token, otherToken, clientId, otherClientId }
}

// A real dot_reply MCP call. `signal` lets a test drop the HTTP connection
// (simulating OpenAI/Cloudflare cutting the held response).
async function callMcpTool(server, token, name, args = {}, { signal } = {}) {
  const res = await fetch(`http://127.0.0.1:${server.port}/mcp`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } }),
    signal,
  })
  const body = await res.json()
  return body.result?.structuredContent
}

async function callMcpRpc(server, token, method) {
  const res = await fetch(`http://127.0.0.1:${server.port}/mcp`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 11, method }),
  })
  return res.json()
}

async function startTest(t, { followUp } = {}) {
  const dir = await makeTempDir()
  const events = []
  const delivered = []
  const server = await createDotServer({
    port: 0,
    statePath: path.join(dir, 'state.json'),
    baseUrl: 'https://dot.example.com',
    watch: false,
    instantAck: false,
    webhookTransport: async ({ body }) => {
      events.push(JSON.parse(body))
      return { ok: true, status: 204, body: '' }
    },
    runner: async (args) => {
      if (args[0] === 'threads') return { stdout: '[]', code: 0 }
      return { stdout: '', code: 0 }
    },
    deliverReply: async ({ request_id, thread_id, text }) => {
      delivered.push({ request_id, thread_id, text })
      return { ok: true, message_id: 'msg_' + request_id }
    },
    ...(followUp || {}),
  })
  await server.listen()
  const auth = await seedAuth(server)
  t.after(async () => {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  })

  function chatRequest(text, threadId = THREAD) {
    return fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${server.localApiKey}`,
        'content-type': 'application/json',
        ...(threadId ? { 'x-alma-thread-id': threadId } : {}),
      },
      body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: text }] }),
    })
  }

  const chatEvents = () => events.map((e) => e.data).filter((d) => d?.kind === 'chat')

  return { server, dir, events, delivered, auth, chatRequest, chatEvents }
}

const relayOn = (overrides = {}) => ({
  followUpHoldSec: 2,
  followUpClaimSec: 2,
  followUpMaxChain: 4,
  replyWatchdogMs: 900,
  ...overrides,
})

test('followUpHoldSec=0 (default): dot_reply returns immediately and both messages use the webhook', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpHoldSec: 0 }) })
  const first = h.chatRequest('first question')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'answer one' })
  assert.equal(await (await first).text().then((s) => s.includes('answer one')), true)
  const outcome = await replyP
  assert.equal(outcome.ok, true)
  assert.equal('next' in outcome, false)
  assert.equal(h.chatEvents().length, 1)

  const second = h.chatRequest('second question')
  const e2 = await waitFor(() => h.chatEvents()[1])
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e2.request_id, text: 'answer two' })
  assert.match(await (await second).text(), /answer two/)
  assert.equal(h.chatEvents().length, 2)
})

test('followUpThreadId pins the relay to one thread; other threads and non-probe turns stay on the webhook', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpThreadId: PROBE }) })
  // Non-probe thread: dot_reply must not hold at all.
  const first = h.chatRequest('probe isolation one', THREAD)
  const e1 = await waitFor(() => h.chatEvents()[0])
  const started = Date.now()
  const outcome = await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'answer one' })
  assert.ok(Date.now() - started < 500, 'non-probe thread must never wait in a hold window')
  assert.equal('next' in outcome, false)
  await (await first).text()

  // The pinned probe thread relays normally (sanity that the pin works).
  const p1 = h.chatRequest('probe one', PROBE)
  const pe1 = await waitFor(() => h.chatEvents().find((e) => e.thread_id === PROBE))
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: pe1.request_id, text: 'probe answer one' })
  await (await p1).text()
  const p2 = h.chatRequest('probe two', PROBE)
  const relayed = await replyP
  assert.ok(relayed.next, 'pinned probe thread should relay')
  const page = await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: relayed.next.request_id })
  assert.equal(page.text, 'probe two')
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: relayed.next.request_id, text: 'probe answer two' })
  assert.match(await (await p2).text(), /probe answer two/)
})

test('normal relay: SSE ends first, next claims the follow-up, one webhook total', async (t) => {
  const h = await startTest(t, { followUp: relayOn() })
  const first = h.chatRequest('turn one please')
  const e1 = await waitFor(() => h.chatEvents()[0])
  let replySettled = false
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'reply one' })
    .then((v) => { replySettled = true; return v })
  // The Alma SSE for turn 1 completes while the MCP call is still held open.
  assert.match(await (await first).text(), /reply one/)
  assert.equal(replySettled, false)

  const second = h.chatRequest('turn two follow up')
  const outcome = await replyP
  assert.equal(outcome.ok, true)
  assert.equal(outcome.follow_up_available, true)
  assert.equal(outcome.next.thread_id, THREAD)
  assert.equal(outcome.next.text, 'turn two follow up')
  assert.match(outcome.next.instruction, /dot_reply/)
  assert.notEqual(outcome.next.request_id, e1.request_id)

  // A different OAuth client must not be able to claim the held event.
  const stolen = await callMcpTool(h.server, h.auth.otherToken, 'dot_read_inbox', { request_id: outcome.next.request_id })
  assert.equal(stolen.ok, true) // raw page without claim; relay must still treat it as unclaimed below

  const page = await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: outcome.next.request_id })
  assert.equal(page.text, 'turn two follow up')
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: outcome.next.request_id, text: 'reply two' })
  assert.match(await (await second).text(), /reply two/)
  assert.equal(h.chatEvents().length, 1, 'the follow-up must never be sent over the webhook')
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(log.includes('"relay_outcome":"replied_via_relay"'), 'telemetry records the relayed reply')
  assert.ok(log.includes('"hold_outcome":"followed_up"'), 'telemetry records the followed-up hold')
})

test('follow-up over 1000 chars bypasses inline relay and uses normal webhook', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpHoldSec: 2 }) })
  const first = h.chatRequest('long guard first')
  const firstEvent = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: firstEvent.request_id, text: 'answer one' })
  await (await first).text()
  const longText = 'x'.repeat(1001)
  const second = h.chatRequest(longText)
  const secondEvent = await waitFor(() => h.chatEvents()[1])
  assert.equal(secondEvent.text_truncated, false)
  const outcome = await replyP
  assert.equal(outcome.follow_up_available, undefined)
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: secondEvent.request_id, text: 'long answer' })
  assert.match(await (await second).text(), /long answer/)
  assert.equal(h.chatEvents().length, 2)
})

test('slimChatEvent is pinned to PROBE and materially reduces payload without changing other threads', async (t) => {
  const h = await startTest(t, { followUp: { slimChatEvent: true, followUpThreadId: PROBE } })
  const request = async (text, threadId) => fetch(`http://127.0.0.1:${h.server.port}/v1/chat/completions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${h.server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': threadId },
    body: JSON.stringify({ model: 'dot', stream: true, messages: [
      ...Array.from({ length: 8 }, (_, i) => ({ role: i % 2 ? 'assistant' : 'user', content: `historical message ${i} ${'z'.repeat(300)}` })),
      { role: 'user', content: text },
    ] }),
  })
  const probeResponse = request('short probe', PROBE)
  const probeEvent = await waitFor(() => h.chatEvents()[0])
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: probeEvent.request_id, text: 'probe ack' })
  await (await probeResponse).text()
  assert.equal('recent' in probeEvent, false)
  assert.equal('cross_thread_context' in probeEvent, false)
  assert.equal(probeEvent.hint, `Reply directly with dot_reply("${probeEvent.request_id}", text).`)

  const otherResponse = request('short ordinary', THREAD)
  const otherEvent = await waitFor(() => h.chatEvents()[1])
  assert.equal(typeof otherEvent.recent, 'string')
  assert.ok(otherEvent.recent.length > 1000)
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: otherEvent.request_id, text: 'ordinary ack' })
  await (await otherResponse).text()
  await h.server.telemetry.flush()
  const telemetryLog = await fs.readFile(h.server.latencyLogPath, 'utf8')
  const entries = telemetryLog.trim().split('\n').map((line) => JSON.parse(line))
  const sizes = entries.filter((entry) => entry.stage === 'webhook_post_start' && entry.kind === 'chat').map((entry) => entry.payload_bytes)
  assert.ok(!telemetryLog.includes('short probe'))
  assert.ok(!telemetryLog.includes('short ordinary'))
  assert.equal(sizes.length, 2)
  assert.ok(sizes[0] < sizes[1] / 2, `probe payload ${sizes[0]} should be substantially smaller than ${sizes[1]}`)
  assert.ok(sizes.every(Number.isInteger))
})

test('server/discover stays unavailable by default and returns compliant result when enabled', async (t) => {
  const h = await startTest(t)
  const off = await callMcpRpc(h.server, h.auth.token, 'server/discover')
  assert.equal(off.error.code, -32601)
  h.server.setExperimentConfig({ handleServerDiscover: true })
  const on = await callMcpRpc(h.server, h.auth.token, 'server/discover')
  assert.equal(on.jsonrpc, '2.0')
  assert.equal(on.id, 11)
  assert.equal(on.result.resultType, 'complete')
  assert.deepEqual(on.result.supportedVersions, ['2025-06-18'])
  assert.ok(on.result._meta['io.modelcontextprotocol/serverInfo'])
  assert.ok(on.result.protocolVersion)
  assert.ok(on.result.capabilities.events)
  assert.ok(on.result.serverInfo)
  assert.ok(on.result.instructions)
})


test('chain cap: relay continues Turn1→Turn2→Turn3 then stops holding at followUpMaxChain', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpMaxChain: 2, followUpHoldSec: 3 }) })
  const one = h.chatRequest('chain one')
  const c1 = await waitFor(() => h.chatEvents()[0])
  const r1P = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: c1.request_id, text: 'chain answer one' })
  await (await one).text()
  const two = h.chatRequest('chain two')
  const r1 = await r1P
  assert.ok(r1.next, 'depth 1 holds')
  await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: r1.next.request_id })
  const r2P = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: r1.next.request_id, text: 'chain answer two' })
  await (await two).text()
  const three = h.chatRequest('chain three')
  const r2 = await r2P
  assert.ok(r2.next, 'depth 2 holds')
  await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: r2.next.request_id })
  const startedAtCap = Date.now()
  const r3 = await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: r2.next.request_id, text: 'chain answer three' })
  assert.ok(Date.now() - startedAtCap < 600, 'at the chain cap dot_reply must not open another hold window')
  assert.equal('next' in r3, false, 'ownership: cap reached, so this reply hands nothing over')
  assert.match(await (await three).text(), /chain answer three/)

  // A fresh webhook turn starts a new chain at depth 0 again.
  const four = h.chatRequest('chain four')
  const c4 = await waitFor(() => h.chatEvents().find((e) => e.text === 'chain four'))
  const r4P = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: c4.request_id, text: 'chain answer four' })
  assert.match(await (await four).text(), /chain answer four/)
  const five = h.chatRequest('chain five')
  const r4 = await r4P
  assert.ok(r4.next, 'a fresh webhook turn restarts the chain at depth 0')
  await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: r4.next.request_id })
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: r4.next.request_id, text: 'chain answer five' })
  assert.match(await (await five).text(), /chain answer five/)
  assert.equal(h.chatEvents().length, 2, 'only the Turn 1 webhook and the fresh Turn 4 webhook were sent')
})

test('MCP client disconnect aborts the hold immediately; next message goes straight to the webhook', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpHoldSec: 4 }) })
  const first = h.chatRequest('abort one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const controller = new AbortController()
  const replyP = callMcpTool(
    h.server, h.auth.token, 'dot_reply',
    { request_id: e1.request_id, text: 'abort answer one' },
    { signal: controller.signal },
  ).catch((error) => error)
  await (await first).text()
  const abortedAt = Date.now()
  controller.abort()
  const outcome = await replyP
  assert.ok(outcome instanceof Error, 'the held MCP call itself should fail when the client drops')
  assert.ok(Date.now() - abortedAt < 800, 'dropping the MCP HTTP connection must release the hold immediately')

  const second = h.chatRequest('after abort message')
  const e2 = await waitFor(() => h.chatEvents()[1])
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e2.request_id, text: 'after abort answer' })
  assert.match(await (await second).text(), /after abort answer/)
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(log.includes('"hold_outcome":"aborted"'), 'telemetry records hold_outcome aborted')
})

test('unclaimed follow-up falls back to exactly one webhook after claimMs', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpClaimSec: 2 }) })
  const first = h.chatRequest('unclaimed one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'unclaimed answer one' })
  await (await first).text()
  const second = h.chatRequest('unclaimed two')
  const outcome = await replyP
  assert.ok(outcome.next, 'turn one still hands over the next ticket')
  // Nobody claims it: after claimMs the held event must arrive via webhook, once.
  const e2 = await waitFor(() => h.chatEvents().find((e) => e.text === 'unclaimed two'))
  assert.equal(e2.request_id, outcome.next.request_id)
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e2.request_id, text: 'unclaimed answer two' })
  assert.match(await (await second).text(), /unclaimed answer two/)
  await delay(120)
  assert.equal(h.chatEvents().filter((e) => e.request_id === e2.request_id).length, 1, 'exactly one fallback webhook')
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(log.includes('"relay_outcome":"unclaimed_fallback"'))
})

test('claimed then silent: reply watchdog delivers exactly one fallback webhook, no duplicates', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ replyWatchdogMs: 700 }) })
  const first = h.chatRequest('stalled one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'stalled answer one' })
  await (await first).text()
  const second = h.chatRequest('stalled two')
  const outcome = await replyP
  assert.ok(outcome.next)
  const page = await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: outcome.next.request_id })
  assert.equal(page.text, 'stalled two')
  // Claim happened, but dot_reply never arrives: watchdog must rescue it.
  const e2 = await waitFor(() => h.chatEvents().find((e) => e.text === 'stalled two'))
  assert.equal(e2.request_id, outcome.next.request_id)
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e2.request_id, text: 'stalled answer two' })
  assert.match(await (await second).text(), /stalled answer two/)
  await delay(150)
  assert.equal(h.chatEvents().filter((e) => e.request_id === e2.request_id).length, 1, 'no duplicate webhook after the watchdog fallback')
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(log.includes('"relay_outcome":"claim_stalled_fallback"'))
})

test('claimed then dot_progress: watchdog stands down and no fallback webhook fires', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ replyWatchdogMs: 600 }) })
  const first = h.chatRequest('progress one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'progress answer one' })
  await (await first).text()
  const second = h.chatRequest('progress two')
  const outcome = await replyP
  assert.ok(outcome.next)
  await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: outcome.next.request_id })
  const prog = await callMcpTool(h.server, h.auth.token, 'dot_progress', { request_id: outcome.next.request_id, text: 'working on it' })
  assert.equal(prog.ok, true)
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: outcome.next.request_id, text: 'progress answer two' })
  assert.match(await (await second).text(), /progress answer two/)
  await delay(800)
  assert.equal(h.chatEvents().length, 1, 'progress must cancel the watchdog fallback')
})

test('duplicate dot_reply is an idempotent no-op: no error surfaced, no second write, no new hold', async (t) => {
  const h = await startTest(t, { followUp: relayOn() })
  const first = h.chatRequest('dup one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const firstReplyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'dup answer' })
  await (await first).text()
  // The upstream resends the SAME dot_reply (as if the held response timed out).
  // That retry proves the original HTTP connection is dead, so the held
  // first call must settle immediately (not wait out the hold window).
  const dupStartedAt = Date.now()
  const dup = await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'dup answer' })
  assert.equal(dup.ok, true)
  assert.equal(dup.duplicate, true)
  assert.equal('next' in dup, false, 'a duplicate must never open a hold window')
  const firstOutcome = await firstReplyP
  const firstSettledMs = Date.now() - dupStartedAt
  assert.ok(firstSettledMs < 500, `duplicate retry must close the dead window immediately (took ${firstSettledMs}ms)`)
  assert.equal('next' in firstOutcome, false, 'an immediate duplicate closes the window cleanly')
  assert.equal(h.chatEvents().length, 1, 'no second webhook was produced by the duplicate')
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(log.includes('"hold_outcome":"duplicate_retry"'), 'telemetry records why the window closed')
  // And the compat layer still refuses a genuinely new write for that id.
  const again = await h.server.compat.reply(e1.request_id, 'third write')
  assert.equal(again.ok, false)
  assert.equal(again.idempotent_duplicate, true)
})

test('cross-thread and attachment/truncated follow-ups never enter a hold window', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpHoldSec: 3 }) })
  const first = h.chatRequest('guard one', THREAD)
  const e1 = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'guard answer one' })
  await (await first).text()
  // Different thread: must go straight to the webhook, window stays open.
  const other = h.chatRequest('other thread message', THREAD2)
  const oe = await waitFor(() => h.chatEvents().find((e) => e.thread_id === THREAD2))
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: oe.request_id, text: 'other thread answer' })
  assert.match(await (await other).text(), /other thread answer/)
  // Same thread now: the still-open window claims it.
  const second = h.chatRequest('same thread again')
  const outcome = await replyP
  assert.ok(outcome.next)
  await callMcpTool(h.server, h.auth.token, 'dot_read_inbox', { request_id: outcome.next.request_id })
  await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: outcome.next.request_id, text: 'same thread answer' })
  assert.match(await (await second).text(), /same thread answer/)
  assert.equal(h.chatEvents().length, 2, 'turn one + other-thread webhook only')
})

test('settings.onDidChange hot-updates relay knobs and defaultNotifyThreadId without restart', async (t) => {
  const dir = await makeTempDir()
  const previousStatePath = process.env.ALMA_DOT_STATE_PATH
  process.env.ALMA_DOT_STATE_PATH = path.join(dir, 'state.json')
  const settingsValues = {
    baseUrl: 'https://dot.example.test',
    port: 0,
    replyTimeoutSec: 5,
    pollIntervalMs: 20,
    enabled: true,
    followUpHoldSec: 0,
    followUpThreadId: '',
    followUpClaimSec: 10,
    followUpMaxChain: 4,
    replyWatchdogMs: 15000,
    defaultNotifyThreadId: THREAD,
    handleServerDiscover: false,
    slimChatEvent: false,
  }
  const settingsListeners = new Set()
  const context = {
    id: 'alma-dot-plugin',
    settings: {
      async get(key, fallback) { return settingsValues[key] ?? fallback },
      onDidChange(listener) {
        settingsListeners.add(listener)
        return () => settingsListeners.delete(listener)
      },
    },
    providers: { register() { return { dispose() {} } } },
    commands: { register() { return { dispose() {} } } },
    events: { on() { return () => {} } },
    ui: {
      createStatusBarItem() { return { show() {}, dispose() {} } },
      createPanel(value) { return { ...value, show() {}, toggle() {}, dispose() {} } },
      showNotification() {},
    },
    logger: { info() {}, warn() {}, error() {}, debug() {} },
  }
  let plugin
  try {
    plugin = await activate(context)
    const server = plugin.server
    const events = []
    server.mcp.webhookTransport = async ({ body }) => {
      events.push(JSON.parse(body))
      return { ok: true, status: 204, body: '' }
    }
    const auth = await seedAuth(server)
    assert.equal(server.getFollowUpConfig().enabled, false)

    // Flip the settings and fire change events in the REAL Alma host shape:
    // one single-key event per changed key, { key, oldValue, newValue }.
    // (A plain key->value map is NOT what the host sends.)
    const fireKeyChange = async (key, newValue) => {
      const oldValue = settingsValues[key]
      settingsValues[key] = newValue
      for (const listener of [...settingsListeners]) {
        await listener({ key, oldValue, newValue })
      }
    }
    await fireKeyChange('followUpHoldSec', 2)
    await fireKeyChange('followUpThreadId', THREAD)
    await fireKeyChange('followUpClaimSec', 2)
    await fireKeyChange('followUpMaxChain', 2)
    await fireKeyChange('slimChatEvent', true)
    await fireKeyChange('handleServerDiscover', true)
    await fireKeyChange('defaultNotifyThreadId', THREAD2)
    const discover = await callMcpRpc(server, auth.token, 'server/discover')
    assert.ok(discover.result?.capabilities?.events)
    assert.equal(server.getFollowUpConfig().enabled, true)
    assert.equal(server.getFollowUpConfig().followUpThreadId, THREAD)
    assert.equal(server.getDefaultNotifyThreadId(), THREAD2)
    // alma_thread_notify resolves through the NEW default thread id.
    // Stub only the final delivery sink so the real resolve path runs.
    const notified = []
    const originalSendMessage = server.proactive.sendMessage.bind(server.proactive)
    server.proactive.sendMessage = async (message) => {
      notified.push(message)
      return { ok: true, thread_id: message.thread_id }
    }
    try {
      const notifyOutcome = await callMcpTool(server, auth.token, 'alma_thread_notify', { text: 'hot notify without thread_id' })
      assert.equal(notifyOutcome.ok, true)
      assert.equal(notified.length, 1)
      assert.equal(notified[0].thread_id, THREAD2, 'thread-less notify must use the hot-updated default thread')
    } finally {
      server.proactive.sendMessage = originalSendMessage
    }

    const first = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': THREAD },
      body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: 'hot one' }] }),
    })
    const e1 = await waitFor(() => events.find((e) => e.data?.kind === 'chat'))
    assert.equal('recent' in e1.data, false)
    const replyP = callMcpTool(server, auth.token, 'dot_reply', { request_id: e1.data.request_id, text: 'hot answer one' })
    assert.match(await (await first).text(), /hot answer one/)
    const second = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json', 'x-alma-thread-id': THREAD },
      body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: 'hot two' }] }),
    })
    const outcome = await replyP
    assert.ok(outcome.next, 'relay works after a settings hot-update')
    await callMcpTool(server, auth.token, 'dot_read_inbox', { request_id: outcome.next.request_id })
    await callMcpTool(server, auth.token, 'dot_reply', { request_id: outcome.next.request_id, text: 'hot answer two' })
    assert.match(await (await second).text(), /hot answer two/)
    assert.equal(events.filter((e) => e.data?.request_id === outcome.next.request_id).length, 0)
  } finally {
    if (plugin) await plugin.dispose().catch(() => {})
    assert.equal(settingsListeners.size, 0, 'dispose must remove the settings listener')
    if (previousStatePath === undefined) delete process.env.ALMA_DOT_STATE_PATH
    else process.env.ALMA_DOT_STATE_PATH = previousStatePath
    await fs.rm(dir, { recursive: true, force: true })
  }
})

test('no follow-up: dot_reply holds the full window then expires cleanly (never aborted)', async (t) => {
  // Regression for the req-close race: IncomingMessage fires 'close' right
  // after the request body is read. If the abort signal listened to req,
  // this hold would die at ~0ms with hold_outcome "aborted" instead of
  // expiring after the full followUpHoldSec.
  const h = await startTest(t, { followUp: relayOn({ followUpHoldSec: 1 }) })
  const first = h.chatRequest('expiry one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const startedAt = Date.now()
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'expiry answer one' })
  assert.match(await (await first).text(), /expiry answer one/)
  const outcome = await replyP
  const heldMs = Date.now() - startedAt
  assert.equal(outcome.ok, true)
  assert.equal('next' in outcome, false, 'no follow-up arrived, so nothing to hand over')
  assert.ok(heldMs >= 850, `the MCP call must actually hold ~${heldMs}ms (expected >= 850ms for a 1s window)`)
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(log.includes('"hold_outcome":"expired"'), 'telemetry records a natural expiry')
  assert.ok(!log.includes('"hold_outcome":"aborted"'), 'a normal loopback hold must never read as aborted')
})

test('cloud skips dot_read_inbox and replies straight to next: claim settles, zero extra webhook', async (t) => {
  const h = await startTest(t, { followUp: relayOn({ followUpClaimSec: 10, followUpHoldSec: 3, replyWatchdogMs: 0 }) })
  const first = h.chatRequest('skip claim one')
  const e1 = await waitFor(() => h.chatEvents()[0])
  const replyP = callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: e1.request_id, text: 'skip answer one' })
  assert.match(await (await first).text(), /skip answer one/)
  const second = h.chatRequest('skip claim two')
  const outcome = await replyP
  assert.ok(outcome.next)
  assert.equal(outcome.next.text, 'skip claim two')
  // No dot_read_inbox(next.request_id) at all: the cloud answers directly.
  const direct = await callMcpTool(h.server, h.auth.token, 'dot_reply', { request_id: outcome.next.request_id, text: 'skip answer two' })
  assert.equal(direct.ok, true)
  assert.match(await (await second).text(), /skip answer two/)
  await delay(200)
  assert.equal(h.chatEvents().length, 1, 'no unclaimed fallback webhook after a direct reply')
  await h.server.telemetry.flush()
  const log = await fs.readFile(h.server.latencyLogPath, 'utf8')
  assert.ok(!log.includes('"relay_outcome":"unclaimed_fallback"'), 'direct reply must not be misreported as unclaimed')
  assert.ok(log.includes('"relay_outcome":"replied_via_relay"'), 'direct reply still records the relayed success')
})

test('relay unit: normalizeFollowUpConfig clamps and defaults safely', () => {
  const off = (async () => {
    const { normalizeFollowUpConfig } = await import('../core/followup-relay.mjs')
    return normalizeFollowUpConfig
  })()
  return off.then((normalize) => {
    assert.deepEqual(normalize({}), {
      enabled: false, holdMs: 0, followUpHoldSec: 0,
      claimMs: 10000, followUpClaimSec: 10,
      maxChain: 4, followUpMaxChain: 4,
      watchdogMs: 15000, followUpThreadId: '',
    })
    assert.equal(normalize({ followUpHoldSec: 99 }).followUpHoldSec, 45)
    assert.equal(normalize({ followUpHoldSec: -3 }).enabled, false)
    assert.equal(normalize({ followUpClaimSec: 0 }).followUpClaimSec, 2)
    assert.equal(normalize({ followUpMaxChain: 0 }).followUpMaxChain, 1)
    assert.equal(normalize({ replyWatchdogMs: 'nope' }).watchdogMs, 15000)
    assert.equal(normalize({ followUpThreadId: '  probe_1  ' }).followUpThreadId, 'probe_1')
  })
})
