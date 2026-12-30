import test from 'node:test'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import net from 'node:net'
import { once } from 'node:events'
import { createDotServer } from '../core/server.mjs'
import { sha256 } from '../core/state.mjs'
import { signWebhook, verifyWebhook, postSignedWebhook, deliverWithRetry } from '../core/webhook.mjs'

const CALLBACK = 'https://callback.example.test/webhook/opaque-path?secretish=query-value'
const CALLBACK_2 = 'https://callback.example.test/webhook/second'
const CALLBACK_3 = 'https://callback.example.test/webhook/third'
const SECRET_A = `whsec_${crypto.randomBytes(32).toString('base64')}`
const SECRET_B = `whsec_${crypto.randomBytes(32).toString('base64')}`
const DEFAULT_TTL_MS = 7 * 24 * 60 * 60 * 1000

async function tempDir() { return fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-events-test-')) }
async function freePort() {
  const server = net.createServer()
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const port = server.address().port
  await new Promise((resolve) => server.close(resolve))
  return port
}

// Fake webhook transport: echoes the verification challenge, records every
// delivery, and lets a test hook override individual attempts.
function fakeTransport(records, hook = null) {
  return async ({ callbackUrl, body, headers }) => {
    const event = JSON.parse(body)
    const record = { callbackUrl, body, headers, event }
    records.push(record)
    if (hook) {
      const override = await hook(record)
      if (override) return override
    }
    if (event.type === 'verification') return { ok: true, status: 200, body: JSON.stringify({ challenge: event.challenge }) }
    return { ok: true, status: 204, body: '' }
  }
}

async function startTestServer(records, hook = null) {
  const dir = await tempDir()
  const port = await freePort()
  const server = await createDotServer({
    statePath: path.join(dir, 'state.json'),
    webhookTransport: fakeTransport(records, hook),
    callbackValidator: async (url) => ({ url: new URL(url), hostname: new URL(url).hostname, mode: 'public', addresses: ['203.0.113.99'] }),
    watch: false,
    port,
    baseUrl: `http://127.0.0.1:${port}`,
    pollIntervalMs: 20,
    replyTimeoutSec: 5,
  })
  await server.listen()
  return { server, dir }
}

async function seedClient(server, { clientId = 'client_test', subscription = null } = {}) {
  const token = crypto.randomBytes(32).toString('base64url')
  await server.store.transaction((state) => {
    state.clients[clientId] = { clientId, clientName: 'test', redirectUris: ['https://client.test/cb'], createdAt: new Date().toISOString() }
    state.accessTokens[sha256(token)] = { clientId, resource: `${server.baseUrl}/mcp`, scope: 'mcp', expiresAt: Date.now() + 3600000 }
    if (subscription) state.subscriptions[subscription.id] = subscription
  })
  return { clientId, token }
}

async function mcp(server, token, method, params = {}) {
  const response = await fetch(`${server.baseUrl}/mcp`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify({ jsonrpc: '2.0', id: crypto.randomBytes(5).toString('hex'), method, params }),
  })
  return { status: response.status, body: await response.json() }
}
function resultOf(reply) {
  if (reply.body.error) throw new Error(`${reply.body.error.code}: ${reply.body.error.message}`)
  return reply.body.result
}
async function subscribe(server, token, { args, url = CALLBACK, secret = SECRET_A, ttlMs, includeTtl = true } = {}) {
  const params = { name: 'dot.event', delivery: { mode: 'webhook', url, secret } }
  if (args !== undefined) params.arguments = args
  if (includeTtl && ttlMs !== undefined) params.ttlMs = ttlMs
  return mcp(server, token, 'events/subscribe', params)
}
function deliveries(records, kind) {
  return records.filter((record) => record.event.data?.kind === kind)
}
function storedSub(server, id) {
  return server.store.read((state) => state.subscriptions[id])
}
function approxRefreshBefore(refreshBefore, beforeMs, afterMs, ttlMs) {
  const at = Date.parse(refreshBefore)
  assert.ok(Number.isFinite(at), `refreshBefore should be a timestamp, got ${refreshBefore}`)
  assert.ok(at >= beforeMs + ttlMs - 2000 && at <= afterMs + ttlMs + 2000, `refreshBefore ${refreshBefore} should be ~${ttlMs}ms after subscribe`)
}

test('ttlMs: null is permanent, finite ms (incl. 1h) is granted, omitted defaults to 7d, invalid rejected', async () => {
  const records = []
  const { server, dir } = await startTestServer(records)
  try {
    const auth = await seedClient(server)
    const beforeNull = Date.now()
    const permanent = resultOf(await subscribe(server, auth.token, { args: {}, ttlMs: null }))
    assert.equal(permanent.refreshBefore, null)
    const permanentStored = await storedSub(server, permanent.id)
    assert.equal(permanentStored.expiresAt, null)
    assert.ok(beforeNull <= Date.now())

    const beforeHour = Date.now()
    const hourly = resultOf(await subscribe(server, auth.token, { args: {}, url: CALLBACK_2, ttlMs: 3600000 }))
    const afterHour = Date.now()
    approxRefreshBefore(hourly.refreshBefore, beforeHour, afterHour, 3600000)
    assert.notEqual(hourly.id, permanent.id)
    assert.equal((await storedSub(server, hourly.id)).expiresAt, Date.parse(hourly.refreshBefore))

    const beforeDefault = Date.now()
    const defaulted = resultOf(await subscribe(server, auth.token, { args: {}, url: CALLBACK_3, includeTtl: false }))
    const afterDefault = Date.now()
    approxRefreshBefore(defaulted.refreshBefore, beforeDefault, afterDefault, DEFAULT_TTL_MS)

    for (const bad of [0, -1000, 1.5, '3600000', true]) {
      const reply = await subscribe(server, auth.token, { args: {}, url: 'https://callback.example.test/webhook/bad-ttl', ttlMs: bad })
      assert.equal(reply.body.error?.code, -32602, `ttlMs=${JSON.stringify(bad)} should be rejected`)
    }
    const all = await server.store.read((state) => Object.values(state.subscriptions))
    assert.equal(all.some((sub) => sub.callbackUrl.endsWith('bad-ttl')), false)
    assert.equal(all.length, 3)

    // Permanent, hourly and default subscriptions are all active and receive events.
    assert.equal((await server.mcp.activeSubscriptions()).length, 3)
    const results = await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-ttl', text: 'hi' })
    assert.equal(results.length, 3)
    assert.ok(results.every((result) => result.ok))
    assert.equal(deliveries(records, 'chat').length, 3)
  } finally {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  }
})

test('canonical filters distinguish subscriptions, deterministic ids, legacy ids preserved, canonical unsubscribe', async () => {
  const records = []
  const { server, dir } = await startTestServer(records)
  try {
    const legacy = {
      id: 'sub_legacy', clientId: 'client_test', name: 'dot.event', callbackUrl: CALLBACK,
      secret: SECRET_A, createdAt: new Date().toISOString(), expiresAt: Date.now() + 86400000,
      // no filters field: legacy unfiltered subscription
    }
    const auth = await seedClient(server, { subscription: legacy })

    // Same canonical arguments ({}) preserve the legacy id, renewal can make it permanent.
    const renewedLegacy = resultOf(await subscribe(server, auth.token, { args: {}, ttlMs: null }))
    assert.equal(renewedLegacy.id, 'sub_legacy')
    assert.equal(renewedLegacy.refreshBefore, null)

    // A different filter is a different subscription with a deterministic id.
    const chat = resultOf(await subscribe(server, auth.token, { args: { kind: 'chat' } }))
    assert.match(chat.id, /^sub_/)
    assert.notEqual(chat.id, 'sub_legacy')
    const chatAgain = resultOf(await subscribe(server, auth.token, { args: { kind: 'chat' } }))
    assert.equal(chatAgain.id, chat.id)
    // Omitted arguments canonicalize to {} and match the legacy subscription.
    const omittedArgs = resultOf(await subscribe(server, auth.token, { includeTtl: false }))
    assert.equal(omittedArgs.id, 'sub_legacy')

    assert.equal((await server.mcp.activeSubscriptions('chat')).length, 2)
    assert.equal((await server.mcp.activeSubscriptions('task_completed')).length, 1)

    let mark = records.length
    await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-1', text: 'hello' })
    const chatDeliveries = deliveries(records.slice(mark), 'chat')
    assert.equal(chatDeliveries.length, 2)
    assert.deepEqual(new Set(chatDeliveries.map((r) => r.headers['X-MCP-Subscription-Id'])), new Set(['sub_legacy', chat.id]))

    mark = records.length
    await server.mcp.publishEvent({ kind: 'task_completed', task_id: 'task-1', status: 'completed', summary: 'done' })
    const taskDeliveries = deliveries(records.slice(mark), 'task_completed')
    assert.equal(taskDeliveries.length, 1)
    assert.equal(taskDeliveries[0].headers['X-MCP-Subscription-Id'], 'sub_legacy')

    // Canonical unsubscribe removes only the matching filter subscription.
    const removedChat = resultOf(await mcp(server, auth.token, 'events/unsubscribe', {
      name: 'dot.event', arguments: { kind: 'chat' }, delivery: { mode: 'webhook', url: CALLBACK },
    }))
    assert.equal(removedChat.removed, true)
    assert.equal((await server.mcp.activeSubscriptions('chat')).length, 1)
    assert.equal((await server.mcp.activeSubscriptions('task_completed')).length, 1)
    const removedChatAgain = resultOf(await mcp(server, auth.token, 'events/unsubscribe', {
      name: 'dot.event', arguments: { kind: 'chat' }, delivery: { mode: 'webhook', url: CALLBACK },
    }))
    assert.equal(removedChatAgain.removed, false)

    // URL-only unsubscribe canonicalizes to {} and removes only the unfiltered subscription.
    const removedPlain = resultOf(await mcp(server, auth.token, 'events/unsubscribe', {
      name: 'dot.event', delivery: { mode: 'webhook', url: CALLBACK },
    }))
    assert.equal(removedPlain.removed, true)
    assert.equal((await server.mcp.activeSubscriptions()).length, 0)

    // Deterministic id: re-subscribing the same key after removal reproduces the same id.
    const chatResurrected = resultOf(await subscribe(server, auth.token, { args: { kind: 'chat' } }))
    assert.equal(chatResurrected.id, chat.id)
  } finally {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  }
})

test('existing finite subscriptions keep working until renewal; expired ones revive on renewal', async () => {
  const records = []
  const { server, dir } = await startTestServer(records)
  try {
    const finiteExpiresAt = Date.now() + 60000
    const auth = await seedClient(server, {
      subscription: {
        id: 'sub_finite', clientId: 'client_test', name: 'dot.event', callbackUrl: CALLBACK,
        secret: SECRET_A, filters: { kind: 'chat' }, createdAt: new Date().toISOString(), expiresAt: finiteExpiresAt,
      },
    })
    // Finite legacy grant is honoured as-is (not silently upgraded to permanent).
    assert.equal((await server.mcp.activeSubscriptions('chat')).length, 1)
    assert.equal((await storedSub(server, 'sub_finite')).expiresAt, finiteExpiresAt)
    const delivered = await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-finite', text: 'hi' })
    assert.equal(delivered[0].ok, true)

    // Renewal with omitted ttlMs grants the finite default, still preserving the id.
    const renewedFinite = resultOf(await subscribe(server, auth.token, { args: { kind: 'chat' }, includeTtl: false }))
    assert.equal(renewedFinite.id, 'sub_finite')
    assert.notEqual(renewedFinite.refreshBefore, null)
    assert.ok(Date.parse(renewedFinite.refreshBefore) > finiteExpiresAt)

    // Renewal with ttlMs:null is the only way the grant becomes permanent.
    const renewedPermanent = resultOf(await subscribe(server, auth.token, { args: { kind: 'chat' }, ttlMs: null }))
    assert.equal(renewedPermanent.id, 'sub_finite')
    assert.equal(renewedPermanent.refreshBefore, null)
    assert.equal((await storedSub(server, 'sub_finite')).expiresAt, null)

    // An already-expired finite subscription receives nothing until renewed.
    await server.store.transaction((state) => {
      state.subscriptions.sub_expired = {
        id: 'sub_expired', clientId: 'client_test', name: 'dot.event', callbackUrl: CALLBACK_2,
        secret: SECRET_A, createdAt: new Date().toISOString(), expiresAt: Date.now() - 1000,
      }
    })
    assert.equal((await server.mcp.activeSubscriptions()).some((sub) => sub.id === 'sub_expired'), false)
    const mark = records.length
    await server.mcp.publishEvent({ kind: 'task_completed', task_id: 'task-expired', status: 'completed', summary: 'x' })
    assert.equal(deliveries(records.slice(mark), 'task_completed').filter((r) => r.headers['X-MCP-Subscription-Id'] === 'sub_expired').length, 0)

    const revived = resultOf(await subscribe(server, auth.token, { args: {}, url: CALLBACK_2, ttlMs: null }))
    assert.equal(revived.id, 'sub_expired')
    assert.equal(revived.refreshBefore, null)
    assert.equal((await server.mcp.activeSubscriptions()).some((sub) => sub.id === 'sub_expired'), true)
  } finally {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  }
})

test('secret rotation dual-signs for 5 minutes; expired previous secret is dropped', async () => {
  const records = []
  const { server, dir } = await startTestServer(records)
  try {
    const auth = await seedClient(server)
    const sub = resultOf(await subscribe(server, auth.token, { args: {}, secret: SECRET_A, ttlMs: null }))

    await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-rot-1', text: 'one' })
    let delivery = deliveries(records, 'chat').at(-1)
    assert.equal(delivery.headers['webhook-signature'].split(/\s+/).length, 1)
    assert.equal(verifyWebhook(SECRET_A, delivery.headers, delivery.body), true)
    assert.equal(verifyWebhook(SECRET_B, delivery.headers, delivery.body), false)

    const beforeRotate = Date.now()
    const rotated = resultOf(await subscribe(server, auth.token, { args: {}, secret: SECRET_B, ttlMs: null }))
    const afterRotate = Date.now()
    assert.equal(rotated.id, sub.id)
    const stored = await storedSub(server, sub.id)
    assert.equal(stored.secret, SECRET_B)
    assert.equal(stored.previousSecret, SECRET_A)
    assert.ok(stored.previousSecretExpiresAt >= beforeRotate + 5 * 60 * 1000 - 2000)
    assert.ok(stored.previousSecretExpiresAt <= afterRotate + 5 * 60 * 1000 + 2000)

    await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-rot-2', text: 'two' })
    delivery = deliveries(records, 'chat').at(-1)
    const signatures = delivery.headers['webhook-signature'].split(/\s+/)
    assert.equal(signatures.length, 2)
    assert.equal(verifyWebhook(SECRET_A, delivery.headers, delivery.body), true)
    assert.equal(verifyWebhook(SECRET_B, delivery.headers, delivery.body), true)
    assert.equal(verifyWebhook([SECRET_A, SECRET_B], delivery.headers, delivery.body), true)

    // Unit level: an expired previous secret produces a single (new) signature.
    const captured = []
    const event = { eventId: 'evt-unit', name: 'dot.event', data: { kind: 'chat' } }
    await postSignedWebhook({
      callbackUrl: CALLBACK, secret: SECRET_B, previousSecret: SECRET_A,
      previousSecretExpiresAt: Date.now() - 1000, subscriptionId: sub.id, event,
      transport: async (req) => { captured.push(req); return { ok: true, status: 204, body: '' } },
    })
    assert.equal(captured[0].headers['webhook-signature'].split(/\s+/).length, 1)
    assert.equal(verifyWebhook(SECRET_A, captured[0].headers, captured[0].body), false)
    assert.equal(verifyWebhook(SECRET_B, captured[0].headers, captured[0].body), true)
    assert.equal(captured[0].headers['webhook-signature'], signWebhook(SECRET_B, captured[0].headers['webhook-id'], captured[0].headers['webhook-timestamp'], captured[0].body))

    // Unit level: a still-valid previous secret dual-signs.
    captured.length = 0
    await postSignedWebhook({
      callbackUrl: CALLBACK, secret: SECRET_B, previousSecrets: [{ secret: SECRET_A, expiresAt: Date.now() + 60000 }],
      subscriptionId: sub.id, event,
      transport: async (req) => { captured.push(req); return { ok: true, status: 204, body: '' } },
    })
    assert.equal(captured[0].headers['webhook-signature'].split(/\s+/).length, 2)
    assert.equal(verifyWebhook(SECRET_A, captured[0].headers, captured[0].body), true)
    assert.equal(verifyWebhook(SECRET_B, captured[0].headers, captured[0].body), true)
  } finally {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  }
})

test('410 during retry does not delete a subscription refreshed mid-delivery', async () => {
  const records = []
  let serverRef = null
  let authRef = null
  let renewed = false
  const hook = async (record) => {
    if (record.event.type === 'verification') return null // default challenge echo (also used by the renewal)
    if (renewed) return null
    renewed = true
    // The client renews (new secret, permanent grant) while our delivery is in flight,
    // then the endpoint answers 410 for the old delivery attempt.
    resultOf(await subscribe(serverRef, authRef.token, { args: {}, secret: SECRET_B, ttlMs: null }))
    return { ok: false, status: 410, body: '' }
  }
  const { server, dir } = await startTestServer(records, hook)
  serverRef = server
  try {
    const auth = await seedClient(server)
    authRef = auth
    const sub = resultOf(await subscribe(server, auth.token, { args: {}, secret: SECRET_A, ttlMs: 3600000 }))

    const results = await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-race', text: 'race' })
    assert.equal(results.length, 1)
    assert.equal(results[0].status, 410)

    // The refreshed subscription survives the stale 410.
    const stored = await storedSub(server, sub.id)
    assert.ok(stored, 'refreshed subscription must not be deleted by a stale 410')
    assert.equal(stored.expiresAt, null)
    assert.equal(stored.secret, SECRET_B)
    assert.equal((await server.mcp.activeSubscriptions()).length, 1)

    // And it keeps receiving deliveries (dual-signed during the rotation grace).
    const delivered = await server.mcp.publishEvent({ kind: 'chat', request_id: 'req-after-race', text: 'after' })
    assert.equal(delivered[0].ok, true)
    const delivery = deliveries(records, 'chat').at(-1)
    assert.equal(verifyWebhook(SECRET_B, delivery.headers, delivery.body), true)
    assert.equal(verifyWebhook(SECRET_A, delivery.headers, delivery.body), true)
  } finally {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  }
})

test('event schema arguments are only kind; unsupported filters rejected; retry unit behaviour', async () => {
  const records = []
  const { server, dir } = await startTestServer(records)
  try {
    const auth = await seedClient(server)
    const listed = resultOf(await mcp(server, auth.token, 'events/list'))
    assert.deepEqual(Object.keys(listed.events[0].inputSchema.properties), ['kind'])
    assert.equal(listed.events[0].inputSchema.additionalProperties, false)

    for (const badArgs of [{ request_id: 'req-1' }, { thread_id: 'thr-1' }, { task_id: 'task-1' }, { kind: 'bogus' }, { kind: 'chat', extra: 1 }]) {
      const reply = await subscribe(server, auth.token, { args: badArgs })
      assert.equal(reply.body.error?.code, -32602, `args ${JSON.stringify(badArgs)} should be rejected`)
    }
    assert.equal((await server.mcp.activeSubscriptions()).length, 0)
  } finally {
    await server.close().catch(() => {})
    await fs.rm(dir, { recursive: true, force: true })
  }

  // deliverWithRetry: retries transient failures, stops (and reports gone) on 410.
  let attempts = 0
  const retried = await deliverWithRetry({
    callbackUrl: CALLBACK, secret: SECRET_A, subscriptionId: 'sub-retry',
    event: { eventId: 'evt-retry', name: 'dot.event', data: { kind: 'chat' } },
    transport: async () => { attempts++; return attempts < 3 ? { ok: false, status: 503 } : { ok: true, status: 204 } },
    sleep: async () => {},
  })
  assert.equal(retried.ok, true)
  assert.equal(attempts, 3)

  let goneCalls = 0
  attempts = 0
  const gone = await deliverWithRetry({
    callbackUrl: CALLBACK, secret: SECRET_A, subscriptionId: 'sub-gone',
    event: { eventId: 'evt-gone', name: 'dot.event', data: { kind: 'chat' } },
    transport: async () => { attempts++; return { ok: false, status: 410 } },
    onGone: async (id) => { goneCalls++; assert.equal(id, 'sub-gone') },
    sleep: async () => { throw new Error('410 must not retry') },
  })
  assert.equal(gone.status, 410)
  assert.equal(attempts, 1)
  assert.equal(goneCalls, 1)
})
