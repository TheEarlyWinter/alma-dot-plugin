import test from 'node:test'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import http from 'node:http'
import net from 'node:net'
import { once } from 'node:events'
import { createDotServer } from '../core/server.mjs'
import { StateStore, sha256 } from '../core/state.mjs'
import { signWebhook, verifyWebhook, validateCallbackUrl, deliverWithRetry } from '../core/webhook.mjs'
import { CompletionWatcher } from '../core/watcher.mjs'
import { createAlmaRunner, createAlmaTools, resolveAlmaCommand } from '../core/alma-cli.mjs'
import { activate } from '../core/plugin.mjs'

const BASE = 'https://dot.example.test'
const CALLBACK = 'https://callback.example.test/webhook/opaque-path?secretish=query-value'
const SECRET = `whsec_${crypto.randomBytes(32).toString('base64')}`
const tempDirs = new Set()

async function tempDir() {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-plugin-test-'))
  tempDirs.add(dir)
  return dir
}
async function cleanupDir(dir) {
  tempDirs.delete(dir)
  await fs.rm(dir, { recursive: true, force: true })
}
async function freePort() {
  const server = net.createServer()
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const port = server.address().port
  await new Promise((resolve) => server.close(resolve))
  return port
}
async function startServer({ statePath, webhookTransport, callbackValidator, runner, context, watch = false, port = 0, baseUrl, defaultNotifyThreadId, allowedNotifyThreadIds } = {}) {
  const actualPort = port === 0 ? await freePort() : port
  const localBaseUrl = baseUrl || `http://127.0.0.1:${actualPort}`
  const server = await createDotServer({
    statePath,
    webhookTransport: webhookTransport || fakeWebhookTransport([]),
    callbackValidator: callbackValidator || (async (url) => ({ url: new URL(url), hostname: new URL(url).hostname, mode: 'public', addresses: ['203.0.113.99'] })),
    runner,
    context,
    watch,
    port: actualPort,
    baseUrl: localBaseUrl,
    pollIntervalMs: 20,
    replyTimeoutSec: 5,
    defaultNotifyThreadId,
    allowedNotifyThreadIds,
  })
  await server.listen()
  return server
}
async function startNotifyTestServer(t, options) {
  const dir = await tempDir()
  let server
  t.after(async () => {
    try { await server?.close() } finally { await cleanupDir(dir) }
  })
  server = await startServer({ ...options, statePath: path.join(dir, 'state.json') })
  return server
}
function fakeWebhookTransport(events, { mismatch = false, statuses = [] } = {}) {
  let index = 0
  return async ({ callbackUrl, body, headers }) => {
    const event = JSON.parse(body)
    events.push({ callbackUrl, body, headers, event })
    const status = statuses.length ? statuses[Math.min(index, statuses.length - 1)] : event.type === 'verification' ? 200 : 204
    index++
    if (event.type === 'verification' && status >= 200 && status < 300) return { ok: true, status, body: JSON.stringify({ challenge: mismatch ? 'not-the-challenge' : event.challenge }) }
    return { ok: status >= 200 && status < 300, status, body: '' }
  }
}
function responseSignature(eventRecord, secret) {
  const timestamp = eventRecord.headers['webhook-timestamp']
  return signWebhook(secret, eventRecord.headers['webhook-id'], timestamp, eventRecord.body)
}
async function postForm(url, params) {
  return fetch(url, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams(params), redirect: 'manual' })
}
async function dcr(server, redirectUri = 'https://oauth-client.example.test/cb') {
  const response = await fetch(`${server.baseUrl}/oauth/register`, {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ client_name: 'Alma Dot test client', redirect_uris: [redirectUri], token_endpoint_auth_method: 'none' }),
  })
  assert.equal(response.status, 201)
  const client = await response.json()
  return { client: { ...client, redirectUri }, redirectUri }
}
async function authorize(server, client, { resource, scope = 'mcp', verifier = crypto.randomBytes(32).toString('base64url') } = {}) {
  const challenge = crypto.createHash('sha256').update(verifier).digest('base64url')
  const state = crypto.randomBytes(12).toString('base64url')
  const params = {
    response_type: 'code', client_id: client.client_id, redirect_uri: client.redirectUri,
    state, code_challenge: challenge, code_challenge_method: 'S256', scope,
    ...(resource !== undefined ? { resource } : {}),
  }
  const get = await fetch(`${server.baseUrl}/oauth/authorize?${new URLSearchParams(params)}`)
  const html = await get.text()
  assert.equal(get.status, 200, `authorize GET returned ${get.status}: ${html}`)
  const csrf = /name="csrf" value="([^"]+)"/.exec(html)?.[1]
  assert.ok(csrf)
  const post = await postForm(`${server.baseUrl}/oauth/authorize`, { ...params, csrf, username: server.oauthCredentials.username, password: server.oauthCredentials.password })
  assert.equal(post.status, 303, `authorize POST returned ${post.status}: ${await post.clone().text()}`)
  const location = new URL(post.headers.get('location'))
  assert.equal(location.searchParams.get('state'), state)
  assert.equal(location.searchParams.get('iss'), server.baseUrl)
  return { code: location.searchParams.get('code'), verifier, params }
}
async function exchange(server, client, code, verifier, { resource, scope = 'mcp', asJson = false } = {}) {
  const params = {
    grant_type: 'authorization_code', code, code_verifier: verifier,
    client_id: client.client_id, redirect_uri: client.redirectUri,
    ...(resource !== undefined ? { resource } : {}), scope,
  }
  const response = asJson
    ? await fetch(`${server.baseUrl}/oauth/token`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(params) })
    : await fetch(`${server.baseUrl}/oauth/token`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams(params) })
  return { response, body: await response.json() }
}
async function mcp(server, token, method, params = {}) {
  const response = await fetch(`${server.baseUrl}/mcp`, { method: 'POST', headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json', accept: 'application/json, text/event-stream' }, body: JSON.stringify({ jsonrpc: '2.0', id: crypto.randomBytes(5).toString('hex'), method, params }) })
  return { status: response.status, headers: response.headers, body: await response.json() }
}
function resultOf(reply) {
  if (reply.body.error) throw new Error(`${reply.body.error.code}: ${reply.body.error.message}`)
  return reply.body.result
}
async function connectClient(server, options = {}) {
  const clientInfo = await dcr(server, options.redirectUri)
  const grant = await authorize(server, clientInfo.client, options)
  const token = await exchange(server, clientInfo.client, grant.code, grant.verifier, { resource: options.tokenResource, scope: options.scope || 'mcp' })
  assert.equal(token.response.status, 200)
  return { ...clientInfo, token: token.body, grant }
}
async function seedClient(server, { clientId = 'client_test', token = crypto.randomBytes(32).toString('base64url'), subscription = true, secret = SECRET } = {}) {
  await server.store.transaction((state) => {
    state.clients[clientId] = { clientId, clientName: 'test', redirectUris: ['https://client.test/cb'], createdAt: new Date().toISOString() }
    state.accessTokens[sha256(token)] = { clientId, resource: `${server.baseUrl}/mcp`, scope: 'mcp', expiresAt: Date.now() + 3600000 }
    if (subscription) state.subscriptions.sub_test = { id: 'sub_test', clientId, name: 'dot.event', callbackUrl: CALLBACK, secret, createdAt: new Date().toISOString(), expiresAt: Date.now() + 86400000 }
  })
  return { clientId, token }
}
async function callTool(server, token, name, args) {
  const response = await mcp(server, token, 'tools/call', { name, arguments: args })
  assert.equal(response.status, 200)
  const result = resultOf(response)
  assert.ok(Array.isArray(result.content) && typeof result.content[0]?.text === 'string')
  return result.structuredContent
}
async function readSse(response) {
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let output = ''
  for (;;) {
    const { value, done } = await reader.read()
    if (done) break
    output += decoder.decode(value, { stream: true })
  }
  output += decoder.decode()
  return output
}
async function waitFor(predicate, timeoutMs = 3000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const value = await predicate()
    if (value) return value
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  throw new Error('waitFor timeout')
}

test('state persistence, OAuth token hashes, subscription restart and post-restart delivery', async () => {
  const dir = await tempDir()
  const statePath = path.join(dir, 'state.json')
  const events = []
  const one = await startServer({ statePath, webhookTransport: fakeWebhookTransport(events) })
  const initialPort = one.port
  let active = one
  let restartDir
  try {
  const client = await connectClient(active, { resource: `${active.baseUrl}/mcp/`, scope: 'mcp' })
  const sub = resultOf(await mcp(active, client.token.access_token, 'events/subscribe', { name: 'dot.event', arguments: {}, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } }))
  assert.match(sub.id, /^sub_/)
  const oldAccess = client.token.access_token
  const oldRefresh = client.token.refresh_token
  await active.close()

  const text = await fs.readFile(statePath, 'utf8')
  assert.ok(!text.includes(oldAccess))
  assert.ok(!text.includes(oldRefresh))
  const saved = JSON.parse(text)
  assert.ok(saved.clients[client.client.client_id])
  assert.ok(saved.accessTokens[sha256(oldAccess)])
  assert.ok(saved.refreshTokens[sha256(oldRefresh)])
  assert.ok(saved.subscriptions[sub.id])
  // Restore persisted state into a fresh server on the same port & baseUrl.
  restartDir = await tempDir()
  const restartPath = path.join(restartDir, 'state.json')
  await fs.writeFile(restartPath, text, { mode: 0o600 })
  active = await startServer({ statePath: restartPath, port: initialPort, webhookTransport: fakeWebhookTransport(events) })
  const status = resultOf(await mcp(active, oldAccess, 'initialize', { protocolVersion: '2025-06-18' }))
  assert.equal(status.protocolVersion, '2025-06-18')
  assert.equal((await active.mcp.activeSubscriptions()).length, 1)
  const deliveries = await active.mcp.publishEvent({ kind: 'task_completed', task_id: 'task-restart', status: 'completed', summary: 'after restart' })
  assert.equal(deliveries[0].ok, true)
  const delivered = events.find((event) => event.event.data?.kind === 'task_completed')
  assert.ok(delivered)
  assert.equal(responseSignature(delivered, SECRET), delivered.headers['webhook-signature'])
  const refreshed = await fetch(`${active.baseUrl}/oauth/token`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'refresh_token', refresh_token: oldRefresh, client_id: client.client.client_id }) }).then((r) => r.json())
  assert.ok(refreshed.access_token && refreshed.refresh_token)
  } catch (error) {
    console.error(error?.stack || error)
    throw error
  } finally {
    if (active) await active.close().catch(() => {})
    await cleanupDir(dir)
    if (restartDir) await cleanupDir(restartDir)
  }
})

test('OAuth 2.1 DCR, PKCE, RFC 9207 iss, CSP, resource optional and trailing slash, refresh rotation, and 401 metadata', async () => {
  const dir = await tempDir()
  const server = await startServer({ statePath: path.join(dir, 'state.json'), webhookTransport: fakeWebhookTransport([]) })
  try {
    const dcr = await dcrClient(server)
    const authorizeGet = await fetch(`${server.baseUrl}/oauth/authorize?${new URLSearchParams(dcr.params)}`)
    assert.equal(authorizeGet.status, 200)
    assert.match(authorizeGet.headers.get('content-security-policy'), /form-action 'self' https:/)
    const grant = await authorize(server, dcr.client, { scope: 'mcp profile' })
    const token = await exchange(server, dcr.client, grant.code, grant.verifier, { scope: 'mcp profile', asJson: true })
    assert.equal(token.response.status, 200)
    assert.equal(token.body.scope, 'mcp profile')
    const badResource = await fetch(`${server.baseUrl}/oauth/authorize?${new URLSearchParams({ ...grant.params, resource: 'https://elsewhere.test/mcp' })}`)
    assert.equal(badResource.status, 400)
    const refresh = await fetch(`${server.baseUrl}/oauth/token`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'refresh_token', refresh_token: token.body.refresh_token, client_id: dcr.client.client_id }) })
    assert.equal(refresh.status, 200)
    const rotated = await refresh.json()
    assert.ok(rotated.access_token)
    const oldRefresh = await fetch(`${server.baseUrl}/oauth/token`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'refresh_token', refresh_token: token.body.refresh_token, client_id: dcr.client.client_id }) })
    assert.equal(oldRefresh.status, 400)
    const unauth = await fetch(`${server.baseUrl}/mcp`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' })
    assert.equal(unauth.status, 401)
    assert.match(unauth.headers.get('www-authenticate'), /resource_metadata=/)
  } finally { await server.close(); await cleanupDir(dir) }
})

async function dcrClient(server) {
  const redirectUri = 'https://oauth-client.example.test/callback'
  const response = await fetch(`${server.baseUrl}/oauth/register`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ client_name: 'OAuth test', redirect_uris: [redirectUri], token_endpoint_auth_method: 'none' }) })
  assert.equal(response.status, 201)
  const client = await response.json()
  const verifier = crypto.randomBytes(32).toString('base64url')
  const challenge = crypto.createHash('sha256').update(verifier).digest('base64url')
  const params = { response_type: 'code', client_id: client.client_id, redirect_uri: redirectUri, state: 'state-123', code_challenge: challenge, code_challenge_method: 'S256', scope: 'mcp', resource: `${server.baseUrl}/mcp` }
  return { client: { ...client, redirectUri }, redirectUri, verifier, params }
}

test('MCP initialize, server/discover refusal, dot.event schemas, challenge verification, and all unsubscribe forms', async () => {
  const dir = await tempDir()
  const events = []
  let server = await startServer({ statePath: path.join(dir, 'state.json'), webhookTransport: fakeWebhookTransport(events) })
  try {
    const auth = await seedClient(server)
    const init = resultOf(await mcp(server, auth.token, 'initialize', { protocolVersion: '2025-06-18' }))
    assert.equal(init.protocolVersion, '2025-06-18')
    assert.deepEqual(init.capabilities, { tools: {}, events: {} })
    assert.equal((await mcp(server, auth.token, 'server/discover')).body.error.code, -32601)
    const eventList = resultOf(await mcp(server, auth.token, 'events/list'))
    assert.equal(eventList.events[0].name, 'dot.event')
    assert.deepEqual(eventList.events[0].delivery, ['webhook'])
    assert.equal(Object.hasOwn(eventList.events[0].inputSchema, 'required'), false)
    const created = resultOf(await mcp(server, auth.token, 'events/subscribe', { name: 'dot.event', arguments: {}, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } }))
    assert.match(created.id, /^sub_/)
    const filtered = resultOf(await mcp(server, auth.token, 'events/subscribe', { name: 'dot.event', arguments: { kind: 'chat' }, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } }))
    assert.equal(filtered.id, created.id)
    assert.equal((await server.mcp.activeSubscriptions('chat')).length, 1)
    assert.equal((await server.mcp.activeSubscriptions('task_completed')).length, 0)
    const badFilter = await mcp(server, auth.token, 'events/subscribe', { name: 'dot.event', arguments: { unknown_key: 'x' }, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } })
    assert.equal(badFilter.body.error.code, -32602)
    const mismatchEvents = []
    const mismatch = await startServer({ statePath: path.join(dir, 'mismatch.json'), webhookTransport: fakeWebhookTransport(mismatchEvents, { mismatch: true }) })
    try {
      const mismatchAuth = await seedClient(mismatch)
      const bad = await mcp(mismatch, mismatchAuth.token, 'events/subscribe', { name: 'dot.event', arguments: {}, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } })
      assert.equal(bad.body.error.code, -32015)
      assert.equal(bad.body.error.data.reason, 'challenge_failed')
    } finally { await mismatch.close() }
    const byId = await mcp(server, auth.token, 'events/unsubscribe', { id: created.id })
    assert.equal(byId.body.result.removed, true)
    const bySubscriptionId = resultOf(await mcp(server, auth.token, 'events/subscribe', { name: 'dot.event', arguments: {}, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } }))
    assert.equal((await mcp(server, auth.token, 'events/unsubscribe', { subscriptionId: bySubscriptionId.id })).body.result.removed, true)
    const byUrl = resultOf(await mcp(server, auth.token, 'events/subscribe', { name: 'dot.event', arguments: {}, delivery: { mode: 'webhook', url: CALLBACK, secret: SECRET } }))
    assert.equal((await mcp(server, auth.token, 'events/unsubscribe', { name: 'dot.event', delivery: { url: CALLBACK } })).body.result.removed, true)
    assert.equal((await server.mcp.activeSubscriptions()).length, 0)
  } finally { await server.close(); await cleanupDir(dir) }
})

test('webhook signature, Fake-IP DNS exception, bare/private IP rejection, redirects, retries, and 410 removal', async () => {
  const body = JSON.stringify({ eventId: 'evt_1', name: 'dot.event', data: { kind: 'chat' } })
  const timestamp = String(Math.floor(Date.now() / 1000))
  const signature = signWebhook(SECRET, 'evt_1', timestamp, body)
  assert.equal(verifyWebhook(SECRET, { 'webhook-id': 'evt_1', 'webhook-timestamp': timestamp, 'webhook-signature': signature }, body), true)
  assert.equal(verifyWebhook(SECRET, { 'webhook-id': 'evt_1', 'webhook-timestamp': timestamp, 'webhook-signature': signature }, `${body} `), false)
  const fake = await validateCallbackUrl('https://callback.example.test/hooks', { lookup: async () => [{ address: '198.18.0.105', family: 4 }] })
  assert.equal(fake.mode, 'fake-ip')
  for (const url of ['https://198.18.0.105/hook', 'https://127.0.0.1/hook', 'https://10.0.0.1/hook', 'https://172.16.0.4/hook', 'https://192.168.1.3/hook', 'https://169.254.0.1/hook']) {
    await assert.rejects(validateCallbackUrl(url), { code: 'private_address' })
  }
  await assert.rejects(validateCallbackUrl('https://callback.example.test/hook', { lookup: async () => [{ address: '10.1.1.1', family: 4 }] }), { code: 'private_address' })
  const attempts = []
  let removed = false
  const retry = await deliverWithRetry({ callbackUrl: CALLBACK, secret: SECRET, subscriptionId: 'sub-retry', event: { eventId: 'evt-retry', name: 'dot.event', data: { kind: 'task_completed' } }, transport: async () => { attempts.push(Date.now()); return attempts.length < 3 ? { ok: false, status: 503 } : { ok: true, status: 204 } }, sleep: async () => {} })
  assert.equal(retry.ok, true)
  assert.equal(attempts.length, 3)
  await deliverWithRetry({ callbackUrl: CALLBACK, secret: SECRET, subscriptionId: 'sub-gone', event: { eventId: 'evt-gone', name: 'dot.event', data: { kind: 'task_completed' } }, transport: async () => ({ ok: false, status: 410 }), onGone: async () => { removed = true }, sleep: async () => { throw new Error('410 must not retry') } })
  assert.equal(removed, true)
})

test('OpenAI-compatible streaming/non-streaming return to matching Alma requests; progress and concurrent IDs do not cross', async () => {
  const dir = await tempDir()
  const events = []
  const server = await startServer({ statePath: path.join(dir, 'state.json'), webhookTransport: fakeWebhookTransport(events), replyTimeoutSec: 5 })
  try {
    const auth = await seedClient(server)
    const headers = { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json' }
    const noSub = await startServer({ statePath: path.join(dir, 'no-sub.json'), webhookTransport: fakeWebhookTransport([]), replyTimeoutSec: 2 })
    try {
      const response = await fetch(`http://127.0.0.1:${noSub.port}/v1/chat/completions`, { method: 'POST', headers: { authorization: `Bearer ${noSub.localApiKey}`, 'content-type': 'application/json' }, body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: 'hello' }] }) })
      assert.equal(response.status, 200)
      assert.match((await response.json()).choices[0].message.content, /(?:subscribe|订阅).*dot\.event/i)
      const proxied = await fetch(`http://127.0.0.1:${noSub.port}/v1/models`, { headers: { authorization: `Bearer ${noSub.localApiKey}`, 'cf-connecting-ip': '203.0.113.10' } })
      assert.equal(proxied.status, 403)
    } finally { await noSub.close() }

    const failDelivery = await startServer({ statePath: path.join(dir, 'fail-delivery.json'), webhookTransport: fakeWebhookTransport([], { statuses: [410] }), replyTimeoutSec: 30 })
    try {
      await seedClient(failDelivery)
      const startedAt = Date.now()
      const failedRes = await fetch(`http://127.0.0.1:${failDelivery.port}/v1/chat/completions`, { method: 'POST', headers: { authorization: `Bearer ${failDelivery.localApiKey}`, 'content-type': 'application/json' }, body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: 'ping fail' }] }) })
      assert.equal(failedRes.status, 200)
      assert.ok(Date.now() - startedAt < 5000, 'failed webhook delivery must return immediately without hanging')
      assert.match((await failedRes.json()).choices[0].message.content, /推送唤醒事件失败/)
    } finally { await failDelivery.close() }

    const startChat = (text, stream = true) => fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, { method: 'POST', headers, body: JSON.stringify({ model: 'dot', stream, messages: [{ role: 'system', content: 'long system instructions should not be forwarded to Dot' }, { role: 'user', content: text }] }) })
    const [r1, r2] = await Promise.all([startChat('request one'), startChat('request two')])
    assert.equal(r1.status, 200)
    assert.equal(r2.status, 200)
    const inbox = await waitFor(async () => {
      const items = server.compat.readInbox()
      return items.length === 2 ? items : null
    })
    assert.notEqual(inbox[0].request_id, inbox[1].request_id)
    assert.ok(inbox.every((item) => item.recent.every((m) => m.role !== 'system')))
    const byText = Object.fromEntries(inbox.map((item) => [item.text, item.request_id]))
    const progress = await callTool(server, auth.token, 'dot_progress', { request_id: byText['request one'], text: 'working on one' })
    assert.equal(progress.ok, true)
    assert.equal((await callTool(server, auth.token, 'dot_reply', { request_id: byText['request two'], text: 'answer two' })).ok, true)
    assert.equal((await callTool(server, auth.token, 'dot_reply', { request_id: byText['request one'], text: 'answer one' })).ok, true)
    const [sse1, sse2] = await Promise.all([readSse(r1), readSse(r2)])
    assert.match(sse1, /\[进度\] working on one/)
    assert.match(sse1, /answer one/)
    assert.doesNotMatch(sse1, /answer two/)
    assert.match(sse2, /answer two/)
    assert.doesNotMatch(sse2, /answer one/)
    assert.match(sse1, /data: \[DONE\]/)
    assert.match(sse2, /data: \[DONE\]/)

    const nonStreamResponsePromise = startChat('non-stream request', false)
    const nonStreamInbox = await waitFor(() => server.compat.readInbox().find((item) => item.text === 'non-stream request'))
    await callTool(server, auth.token, 'dot_reply', { request_id: nonStreamInbox.request_id, text: 'non-stream answer' })
    const nonStreamResponse = await nonStreamResponsePromise
    assert.equal(nonStreamResponse.status, 200)
    assert.equal((await nonStreamResponse.json()).choices[0].message.content, 'non-stream answer')
  } finally { await server.close(); await cleanupDir(dir) }
})

test('Alma/Herdr tools pass an argument vector to an injected runner and register watches', async () => {
  const calls = []
  const registered = []
  const watcher = { async registerTask(task) { registered.push(task) }, async listTasks() { return registered } }
  const runner = async (args) => {
    assert.ok(Array.isArray(args))
    calls.push(args)
    if (args[0] === 'herdr' && args[1] === 'new') return { stdout: 'created pane hc:t42\n', code: 0 }
    if (args[0] === 'thread' && args[1] === 'spawn') return { stdout: 'thread mythread_12345\n', code: 0 }
    return { stdout: `raw:${args.join('|')}`, code: 0 }
  }
  const tools = createAlmaTools({ runner, watcher })
  const dangerous = 'unit;$(touch /tmp/nope)'
  const herdr = await tools.alma_herdr_dispatch({ cwd: 'C:/work', agent: 'opencode', task: dangerous, title: 'safe title', watch_completion: true })
  assert.equal(herdr.pane, 'hc:t42')
  assert.ok(calls.some((args) => args.includes(dangerous)))
  assert.equal(registered[0].pane, 'hc:t42')
  await tools.alma_herdr_send({ pane: 'hc:t42', task: dangerous })
  await tools.alma_herdr_read({ pane: 'hc:t42', lines: 10 })
  const thread = await tools.alma_thread_dispatch({ prompt: dangerous, title: 'thread task', watch_completion: true })
  assert.equal(thread.thread_id, 'mythread_12345')
  assert.ok(registered.some((task) => task.kind === 'thread'))
  await tools.alma_thread_dispatch({ thread_id: 'mythread_12345', prompt: dangerous })
  await tools.alma_thread_read({ thread_id: 'mythread_12345' })
  await tools.alma_list_workspaces()
  await tools.alma_list_models()
  await tools.alma_task_status({})
  assert.ok(calls.every(Array.isArray))
  assert.ok(calls.some((args) => args[0] === 'herdr' && args[1] === 'new' && args.includes(dangerous)))
})

test('CLI resolver and execFile runner never use shell concatenation', async () => {
  const resolved = resolveAlmaCommand({
    platform: 'linux',
    home: '/home/test',
    pathValue: '/usr/bin:/bin',
    existsImpl: (candidate) => candidate === '/usr/bin/alma',
  })
  assert.equal(resolved.file, '/usr/bin/alma')
  const winCmd = 'C:\\Users\\demo\\AppData\\Local\\Alma\\bin\\alma.cmd'
  const winBun = 'C:\\Program Files\\Alma\\bun.exe'
  const winCli = 'C:\\Program Files\\Alma\\cli\\alma'
  const resolvedWin = resolveAlmaCommand({
    platform: 'win32',
    home: 'C:\\Users\\demo',
    env: { LOCALAPPDATA: 'C:\\Users\\demo\\AppData\\Local' },
    pathValue: '',
    existsImpl: (candidate) => [winCmd, winBun, winCli].includes(candidate),
    readFileImpl: () => `@echo off\r\n"${winBun}" "${winCli}" %*\r\n`,
  })
  assert.equal(resolvedWin.file, winBun)
  assert.deepEqual(resolvedWin.prefix, [winCli])
  let captured
  const run = createAlmaRunner({
    platform: 'linux', env: {}, home: '/home/test', resolveCommand: () => ({ file: '/usr/bin/alma', prefix: [] }),
    execFileImpl: async (file, args, options) => { captured = { file, args, options }; return { stdout: 'ok', stderr: '' } },
  })
  const weird = 'hello; rm -rf /'
  await run(['thread', 'send', 'thread_123', weird])
  assert.equal(captured.file, '/usr/bin/alma')
  assert.deepEqual(captured.args, ['thread', 'send', 'thread_123', weird])
  assert.equal(captured.options.shell, false)
  assert.equal(captured.options.windowsHide, true)
})

test('watcher detects Herdr working→done and Alma completion, dedupes task+round, and skips Dot provider loops', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const hooks = new Map()
  const context = { events: { on(name, fn) { hooks.set(name, fn); return { dispose() { hooks.delete(name) } } } } }
  let herdrState = 'working'
  const runner = async (args) => args[0] === 'herdr' && args[1] === 'read' ? { stdout: 'completed work summary' } : { stdout: `hc:t9 ${herdrState}` }
  const events = []
  const watcher = new CompletionWatcher({ store, runner, context, publishEvent: async (event) => { events.push(event) }, pollIntervalMs: 20 })
  await watcher.start()
  try {
    await watcher.registerTask({ task_id: 'herdr_task_1', kind: 'herdr', pane: 'hc:t9', round: 1, status: 'watching' })
    await new Promise((resolve) => setTimeout(resolve, 40))
    herdrState = 'done'
    await waitFor(() => events.find((event) => event.task_id === 'herdr_task_1'))
    const countAfterHerdr = events.length
    assert.equal(await watcher.markCompleted('herdr_task_1', 'duplicate'), false)
    assert.equal(events.length, countAfterHerdr)

    await watcher.registerTask({ task_id: 'thread_task_1', kind: 'thread', thread_id: 'thread_123456', round: 1, status: 'watching' })
    await hooks.get('chat.message.didReceive')({ threadId: 'thread_123456', providerId: 'chatgpt-dot', message: { role: 'assistant', text: 'loop response' } }, {})
    assert.equal(events.filter((event) => event.task_id === 'thread_task_1').length, 0)
    await hooks.get('chat.message.didReceive')({ threadId: 'thread_123456', providerId: 'opencode-go', message: { role: 'assistant', parts: [{ type: 'text', text: 'real completion from parts' }] }, response: { content: 'real completion' } }, {})
    assert.equal(events.filter((event) => event.task_id === 'thread_task_1').length, 1)
    assert.equal(events.at(-1).kind, 'task_completed')
    assert.equal(events.at(-1).summary, 'real completion')

    await watcher.registerTask({ task_id: 'thread_task_2', kind: 'thread', thread_id: 'thread_999999', round: 1, status: 'watching' })
    await hooks.get('chat.subagent.didComplete')({ threadId: '', summary: 'unrelated empty threadId' }, {})
    assert.equal(events.filter((event) => event.task_id === 'thread_task_2').length, 0)
    await hooks.get('chat.subagent.didComplete')({ threadId: 'thread_999999', response: { content: 'subagent done' } }, {})
    assert.equal(events.filter((event) => event.task_id === 'thread_task_2').length, 1)
  } finally { await watcher.dispose(); await cleanupDir(dir) }
  assert.equal(hooks.size, 0)
})

test('Alma plugin activation registers the ChatGPT Dot provider and dispose closes server and resources', async () => {
  const dir = await tempDir()
  const previousStatePath = process.env.ALMA_DOT_STATE_PATH
  process.env.ALMA_DOT_STATE_PATH = path.join(dir, 'state.json')
  const registered = []
  const commands = []
  const hooks = new Map()
  const context = {
    id: 'alma-dot-plugin',
    settings: { async get(key, fallback) { return ({ baseUrl: 'https://dot.example.test', port: 0, replyTimeoutSec: 5, pollIntervalMs: 20, enabled: true })[key] ?? fallback } },
    providers: { register(value) { registered.push(value); return { dispose() { value.disposed = true } } } },
    commands: { register(id, handler) { const item = { id, handler, disposed: false, dispose() { this.disposed = true } }; commands.push(item); return item } },
    events: { on(name, handler) { hooks.set(name, handler); return { dispose() { hooks.delete(name) } } } },
    ui: {
      createStatusBarItem() { return { show() {}, dispose() {} } },
      createPanel(value) {
        assert.match(value.icon || '', /<svg[\s>]/i)
        return { ...value, shown: false, show() { this.shown = true }, dispose() {} }
      },
      showNotification() {},
    },
    logger: { info() {}, warn() {}, error() {}, debug() {} },
  }
  let plugin
  try {
    plugin = await activate(context)
    assert.equal(registered.length, 1)
    const provider = registered[0]
    assert.equal(provider.id, 'chatgpt-dot')
    assert.equal(provider.sdkType, 'openai-compatible')
    assert.equal(provider.authType, 'none')
    assert.equal(await provider.isAuthenticated(), true)
    const models = await provider.getModels()
    assert.equal(models[0].id, 'dot')
    assert.equal(models[0].capabilities.streaming, true)
    const sdk = await provider.getSDKConfig()
    assert.match(sdk.baseURL, /^http:\/\/127\.0\.0\.1:\d+\/v1$/)
    assert.ok(sdk.apiKey)
    assert.equal(commands.length, 2)
    assert.ok(hooks.has('chat.message.didReceive'))
    const health = await fetch(`http://127.0.0.1:${plugin.server.port}/health`)
    assert.equal(health.status, 200)
    await plugin.dispose()
    await assert.rejects(fetch(`http://127.0.0.1:${sdk.baseURL.match(/127\.0\.0\.1:(\d+)/)[1]}/health`))
    assert.equal(hooks.size, 0)
  } finally {
    if (plugin) await plugin.dispose().catch(() => {})
    if (previousStatePath === undefined) delete process.env.ALMA_DOT_STATE_PATH
    else process.env.ALMA_DOT_STATE_PATH = previousStatePath
    await cleanupDir(dir)
  }
})

test('latency telemetry records all stages without secrets, instant SSE ack uses reasoning_content, and direct dot_reply is instructed', async () => {
  const dir = await tempDir()
  const statePath = path.join(dir, 'state.json')
  const events = []
  const server = await startServer({ statePath, webhookTransport: fakeWebhookTransport(events), replyTimeoutSec: 5 })
  try {
    const auth = await seedClient(server)
    const init = resultOf(await mcp(server, auth.token, 'initialize', { protocolVersion: '2025-06-18' }))
    assert.match(init.instructions, /without calling dot_read_inbox first/i)
    const secretMessage = 'TOP_SECRET_USER_BODY_DO_NOT_LOG_98765'
    const responsePromise = fetch(`http://127.0.0.1:${server.port}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${server.localApiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', stream: true, messages: [{ role: 'user', content: secretMessage }] }),
    })
    const dispatched = await waitFor(() => events.find((e) => e.event.data?.kind === 'chat'))
    assert.match(dispatched.event.data.hint, /without calling dot_read_inbox first/i)
    const reqId = dispatched.event.data.request_id
    await new Promise((resolve) => setTimeout(resolve, 20))
    await callTool(server, auth.token, 'dot_progress', { request_id: reqId, text: 'analyzing' })
    await callTool(server, auth.token, 'dot_reply', { request_id: reqId, text: 'clean final answer' })
    const res = await responsePromise
    const sse = await readSse(res)
    assert.match(sse, /"reasoning_content":"已送达 ChatGPT Dot/)
    assert.match(sse, /"reasoning_content":"\[进度\] analyzing/)
    assert.match(sse, /"content":"clean final answer"/)
    await server.telemetry.flush()
    const rawLog = await fs.readFile(server.latencyLogPath, 'utf8')
    assert.ok(!rawLog.includes(secretMessage), 'user prompt must never appear in latency.jsonl')
    assert.ok(!rawLog.includes(SECRET), 'webhook secret must never appear in latency.jsonl')
    assert.ok(!rawLog.includes(auth.token), 'access token must never appear in latency.jsonl')
    assert.ok(!rawLog.includes(server.oauthCredentials.password), 'oauth password must never appear in latency.jsonl')
    const records = rawLog.trim().split(/\r?\n/).map((line) => JSON.parse(line))
    const stages = new Set(records.map((r) => r.stage))
    for (const expected of ['chat_request_in', 'webhook_post_start', 'webhook_post_done', 'mcp_call_after_event', 'dot_progress', 'chat_finished']) {
      assert.ok(stages.has(expected), `missing telemetry stage: ${expected}`)
    }
    const finished = records.find((r) => r.stage === 'chat_finished')
    assert.equal(finished.status, 'replied')
    assert.equal(typeof finished.webhook_rtt_ms, 'number')
    assert.equal(typeof finished.first_mcp_ms, 'number')
    assert.equal(typeof finished.total_ms, 'number')
  } finally { await server.close(); await cleanupDir(dir) }
})

test('alma_thread_notify publishes the MCP contract and uses a shell-free argument vector', async (t) => {
  const calls = []
  const bound = 'test_notify_bound'
  const allowed = 'test_notify_allowed'
  const run = createAlmaRunner({
    resolveCommand: () => ({ file: 'alma', prefix: [] }),
    execFileImpl: async (file, args, options) => {
      assert.equal(file, 'alma')
      assert.equal(options.shell, false)
      calls.push(args)
      return { stdout: `✅ Notice added to thread ${args[2]} (message test_notice_message)\n` }
    },
  })
  const server = await startNotifyTestServer(t, { runner: run, defaultNotifyThreadId: bound, allowedNotifyThreadIds: [allowed] })
  const { token } = await seedClient(server, { subscription: false })
  const { tools } = resultOf(await mcp(server, token, 'tools/list'))
  const tool = tools.find(({ name }) => name === 'alma_thread_notify')
  assert.match(tool.description, /Alma thread sync \(not OS push\)/)
  assert.deepEqual(tool.annotations, { readOnlyHint: false, destructiveHint: false, openWorldHint: true, idempotentHint: false })
  assert.deepEqual(tool.inputSchema, {
    type: 'object',
    properties: {
      thread_id: { type: 'string' }, text: { type: 'string', minLength: 1, maxLength: 8000 },
      no_context: { type: 'boolean', default: true }, idempotency_key: { type: 'string', maxLength: 128 },
    },
    required: ['text'], additionalProperties: false,
  })
  const init = resultOf(await mcp(server, token, 'initialize'))
  assert.match(init.instructions, /alma_thread_notify for scheduled task results.*no new model reply or OS lock-screen push/)

  const text = 'Plan: $HOME; & | "quoted"\nDone'
  const posted = await callTool(server, token, 'alma_thread_notify', { text: ` ${text} ` })
  assert.deepEqual(posted, {
    ok: true, thread_id: bound, message_id: 'test_notice_message', deduplicated: false,
    no_context: true, visible: true, delivery: 'alma_thread_sync',
  })
  assert.equal((await callTool(server, token, 'alma_thread_notify', { thread_id: bound, text: 'explicit default' })).thread_id, bound)
  assert.equal((await callTool(server, token, 'alma_thread_notify', { thread_id: allowed, text: 'context', no_context: false })).no_context, false)
  assert.deepEqual(calls, [
    ['thread', 'notify', bound, '--no-context', text],
    ['thread', 'notify', bound, '--no-context', 'explicit default'],
    ['thread', 'notify', allowed, 'context'],
  ])
})

test('alma_thread_notify authorizes watched tasks and Dot hooks without completing a task on willSend', async (t) => {
  const hooks = new Map()
  const events = []
  const calls = []
  const server = await startNotifyTestServer(t, {
    watch: true,
    context: { events: { on(name, fn) { hooks.set(name, fn); return () => hooks.delete(name) } } },
    runner: async (args) => { calls.push(args); return { stdout: '' } },
    webhookTransport: fakeWebhookTransport(events),
  })
  const { token } = await seedClient(server)
  const notify = (args) => callTool(server, token, 'alma_thread_notify', { text: 'report', ...args })
  const taskThread = 'test_notify_task_thread'
  const knownThread = 'test_notify_known_thread'
  const olderThread = 'test_notify_older_thread'
  const dot = { providerId: 'plugin:alma-dot-plugin:chatgpt-dot' }
  const finalMessage = { role: 'assistant', text: 'must not complete a task from willSend' }
  await server.watcher.registerTask({ task_id: 'test_notify_watched', kind: 'thread', thread_id: taskThread })
  await assert.rejects(notify({ thread_id: 'test_notify_unknown' }), /not authorized/)
  await assert.rejects(notify({ thread_id: 'constructor' }), /not authorized/)
  await assert.rejects(notify(), /Set defaultNotifyThreadId.*chat with ChatGPT Dot/)
  assert.equal(calls.length, 0)
  assert.equal((await notify({ thread_id: taskThread })).thread_id, taskThread)

  const willSend = hooks.get('chat.message.willSend')
  const didReceive = hooks.get('chat.message.didReceive')
  await willSend({ threadId: 'test_notify_non_dot', providerId: 'other-provider', message: finalMessage }, {})
  await willSend({ threadId: taskThread, providerId: 'other-provider', message: finalMessage }, {})
  await willSend({ threadId: 'bad', ...dot }, {})
  await willSend({ threadId: taskThread, ...dot, message: finalMessage }, {})
  await didReceive({ threadId: olderThread, ...dot, message: finalMessage }, {})
  await didReceive({ threadId: taskThread, ...dot, message: finalMessage }, {})
  await willSend({ threadId: knownThread, ...dot }, {})
  const known = await server.store.read((state) => state.knownDotThreads)
  assert.deepEqual(Object.keys(known).sort(), [knownThread, olderThread, taskThread].sort())
  assert.equal(known[knownThread].thread_id, knownThread)
  assert.ok(Number.isFinite(known[knownThread].lastSeenAt))
  assert.equal((await notify({ thread_id: knownThread })).thread_id, knownThread)
  assert.equal((await notify()).thread_id, knownThread)
  assert.equal((await server.watcher.listTasks('test_notify_watched'))[0].status, 'watching')
  assert.deepEqual(events, [])

  await server.store.transaction((state) => {
    const now = Date.now()
    state.knownDotThreads = Object.fromEntries(Array.from({ length: 64 }, (_, i) => {
      const id = `test_known_${i}`
      return [id, { thread_id: id, lastSeenAt: now - 1000 - i }]
    }))
  })
  await willSend({ threadId: knownThread, ...dot }, {})
  const persisted = await new StateStore(server.statePath).read((state) => state.knownDotThreads)
  assert.equal(Object.keys(persisted).length, 64)
  assert.ok(Object.hasOwn(persisted, knownThread))
  assert.ok(Object.hasOwn(persisted, 'test_known_62'))
  assert.ok(!Object.hasOwn(persisted, 'test_known_63'))
})

test('alma_thread_notify uses the first allowlisted thread and rejects malformed inputs before the runner', async (t) => {
  const calls = []
  const defaultAllowed = 'test_notify_first'
  const server = await startNotifyTestServer(t, {
    allowedNotifyThreadIds: [defaultAllowed, 'test_notify_second'],
    runner: async (args) => { calls.push(args); return { stdout: '' } },
  })
  const notify = server.mcp.tools.alma_thread_notify
  for (const text of ['', ' \t\n ', 'x'.repeat(8001), null, 123]) {
    await assert.rejects(notify({ text }), /text/)
  }
  for (const thread_id of ['x', '', ' test_notify_first', 'x'.repeat(102), null, '--no-context']) {
    await assert.rejects(notify({ text: 'report', thread_id }), /Invalid thread_id/)
  }
  for (const idempotency_key of ['', 'not a key', 'x'.repeat(129), null, 123]) {
    await assert.rejects(notify({ text: 'report', idempotency_key }), /Invalid idempotency_key/)
  }
  assert.deepEqual(calls, [])
  const maxText = 'x'.repeat(8000)
  assert.equal((await notify({ text: ` ${maxText} ` })).thread_id, defaultAllowed)
  assert.equal((await notify({ text: '--no-context', no_context: false })).message_id, null)
  assert.deepEqual(calls, [
    ['thread', 'notify', defaultAllowed, '--no-context', maxText],
    ['thread', 'notify', defaultAllowed, '--no-context '],
  ])
})

test('alma_thread_notify deduplicates concurrent and later calls and persists a bounded 24-hour cache', async (t) => {
  const thread = 'test_notify_primary'
  const other = 'test_notify_alternate'
  const key = '__proto__'
  const calls = []
  const server = await startNotifyTestServer(t, {
    defaultNotifyThreadId: thread,
    allowedNotifyThreadIds: [other],
    runner: async (args) => {
      calls.push(args)
      await new Promise((resolve) => setTimeout(resolve, 10))
      return { stdout: JSON.stringify({ message_id: `test_message_${calls.length}` }) }
    },
  })
  const notify = server.mcp.tools.alma_thread_notify
  const params = { text: 'report', idempotency_key: key }
  const [posted, concurrent] = await Promise.all([notify(params), notify(params)])
  assert.equal(posted.deduplicated, false)
  assert.equal(concurrent.deduplicated, true)
  assert.deepEqual(await notify({ ...params, no_context: false }), {
    ok: true, thread_id: thread, message_id: posted.message_id, deduplicated: true, no_context: false, visible: true,
  })
  assert.equal(calls.length, 1)
  const reloaded = await new StateStore(server.statePath).read((state) => state.notifyIdempotency)
  assert.ok(Object.hasOwn(reloaded, key))
  assert.equal(reloaded[key].thread_id, thread)
  assert.equal(reloaded[key].message_id, posted.message_id)

  assert.equal((await notify({ ...params, thread_id: other })).deduplicated, false)
  assert.equal(calls.length, 2)
  await server.store.transaction((state) => {
    const now = Date.now()
    state.notifyIdempotency[key].createdAt = now - 24 * 60 * 60 * 1000
    for (let i = 0; i < 200; i++) {
      state.notifyIdempotency[`test_cache_${i}`] = { thread_id: other, message_id: 'test_message_seed', createdAt: now - i - 1000 }
    }
    state.notifyIdempotency.test_expired = { thread_id: other, message_id: 'test_message_expired', createdAt: now - 25 * 60 * 60 * 1000 }
  })
  assert.equal((await notify({ ...params, thread_id: other })).deduplicated, false)
  assert.equal(calls.length, 3)
  const cache = await server.store.read((state) => state.notifyIdempotency)
  assert.equal(Object.keys(cache).length, 200)
  assert.ok(Object.hasOwn(cache, 'test_cache_0'))
  assert.ok(!Object.hasOwn(cache, 'test_cache_199'))
  assert.ok(!Object.hasOwn(cache, 'test_expired'))
})

test('alma_thread_notify reports CLI busy without retrying or caching a failed send', async (t) => {
  const thread = 'test_notify_busy'
  let calls = 0
  const server = await startNotifyTestServer(t, {
    defaultNotifyThreadId: thread,
    runner: async () => {
      calls++
      if (calls === 1) return { code: 1, stderr: '❌ Notify failed: HTTP 409 — still generating' }
      if (calls === 2) throw new Error('thread busy')
      return { stdout: `✅ Notice deduplicated in thread ${thread} (existing message test_existing_message)` }
    },
  })
  const { token } = await seedClient(server, { subscription: false })
  const notify = () => callTool(server, token, 'alma_thread_notify', { text: 'report', idempotency_key: 'test_busy_key' })
  await assert.rejects(notify(), /busy \(409\).*retry/i)
  assert.equal(calls, 1)
  await assert.rejects(notify(), /busy \(409\).*retry/i)
  assert.equal(calls, 2)
  assert.deepEqual(await server.store.read((state) => state.notifyIdempotency), {})
  assert.deepEqual(await notify(), {
    ok: true, thread_id: thread, message_id: 'test_existing_message', deduplicated: true,
    no_context: true, visible: true, delivery: 'alma_thread_sync',
  })
  assert.equal(calls, 3)
})

test('all tests clean their temporary directories', async () => {
  assert.equal(tempDirs.size, 0, `leaked temporary directories: ${[...tempDirs].join(', ')}`)
})
