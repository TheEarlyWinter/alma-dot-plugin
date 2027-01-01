import test from 'node:test'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import fs from 'node:fs/promises'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { once } from 'node:events'
import { OpenAICompatServer, DEFAULT_MAX_BODY_BYTES, DOT_READ_INBOX_SCHEMA } from '../core/openai-compat.mjs'
import { StateStore } from '../core/state.mjs'
import { LatencyLogger } from '../core/telemetry.mjs'
import { resolveThreadId, sanitizeAttachments } from '../core/chat-attachments.mjs'
import { readInboxEntryPage, sliceCodePointSafe } from '../core/chat-history.mjs'
import { normalizeReplyTimeoutSec } from '../core/chat-pending.mjs'

const tempDirs = new Set()

async function tempDir() {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-chat-test-'))
  tempDirs.add(dir)
  return dir
}

async function cleanupDir(dir) {
  tempDirs.delete(dir)
  await fs.rm(dir, { recursive: true, force: true })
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

async function createHarness(options = {}) {
  const apiKey = options.apiKey || crypto.randomBytes(16).toString('base64url')
  const events = options.events || []
  const compat = new OpenAICompatServer({
    apiKey,
    port: 0,
    hasActiveSubscriptions: async () => true,
    publishEvent: async (event) => {
      events.push(event)
      return [{ id: 'sub_1', ok: true, status: 204 }]
    },
    ...options,
  })
  const server = http.createServer(async (req, res) => {
    const pathname = new URL(req.url || '/', 'http://127.0.0.1').pathname
    await compat.handle(req, res, pathname)
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const port = server.address().port
  compat.port = port
  return {
    apiKey,
    port,
    baseUrl: `http://127.0.0.1:${port}`,
    compat,
    events,
    async close() {
      await compat.close()
      if (server.listening) {
        const closed = new Promise((resolve) => server.close(resolve))
        server.closeIdleConnections?.()
        server.closeAllConnections?.()
        await closed
      }
    },
  }
}

function readAllPages(compat, requestId, limit = 4000) {
  let offset = 0
  let text = ''
  let historyJson = ''
  let pages = 0
  let last
  while (true) {
    const page = compat.readInboxPage({ request_id: requestId, offset, limit })
    assert.equal(page.ok, true)
    assert.equal(page.found, true)
    text += page.text
    historyJson += page.history_chunk
    pages++
    last = page
    if (!page.has_more) break
    assert.ok(page.next_offset > offset, 'next_offset must strictly advance')
    offset = page.next_offset
    assert.ok(pages < 200, 'pagination loop safeguard')
  }
  return { text, history: JSON.parse(historyJson), pages, last }
}

function sendRawAbortablePost({ port, apiKey, body, headers = {} }) {
  const payload = typeof body === 'string' ? body : JSON.stringify(body)
  let resolveHeaders
  const headersPromise = new Promise((resolve, reject) => {
    resolveHeaders = { resolve, reject }
  })
  // Prevent unhandled rejections when callers intentionally abort non-stream requests before headers arrive.
  headersPromise.catch(() => {})
  const req = http.request({
    hostname: '127.0.0.1',
    port,
    path: '/v1/chat/completions',
    method: 'POST',
    headers: {
      authorization: `Bearer ${apiKey}`,
      'content-type': 'application/json',
      'content-length': Buffer.byteLength(payload),
      ...headers,
    },
  })
  req.on('response', (res) => {
    res.on('error', () => {})
    resolveHeaders.resolve(res)
  })
  req.on('error', (err) => resolveHeaders.reject(err))
  req.write(payload)
  req.end()
  return { req, headersPromise }
}

test('short events keep fast-path hint; long instructions, >6000-char messages, >8 turns, and emojis truncate visibly and paginate losslessly', async () => {
  const h = await createHarness()
  try {
    assert.ok(DOT_READ_INBOX_SCHEMA.properties.request_id)
    assert.ok(DOT_READ_INBOX_SCHEMA.properties.offset)
    assert.ok(DOT_READ_INBOX_SCHEMA.properties.limit)

    // Short message stays short with fast-path hint.
    const shortRes = fetch(`${h.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({
        model: 'dot',
        stream: false,
        messages: [
          { role: 'system', content: 'INTERNAL_SYSTEM_DO_NOT_LEAK' },
          { role: 'user', content: 'short hello' },
        ],
      }),
    })
    const shortEvent = await waitFor(() => h.events.find((e) => e.text === 'short hello'))
    assert.equal(shortEvent.truncated, false)
    assert.equal(shortEvent.text_truncated, false)
    assert.equal(shortEvent.recent_truncated, false)
    assert.equal(shortEvent.omitted_system_messages, 1)
    assert.equal(shortEvent.total_messages, 1)
    assert.match(shortEvent.hint, /without calling dot_read_inbox first/i)
    assert.ok(!JSON.stringify(shortEvent).includes('INTERNAL_SYSTEM_DO_NOT_LEAK'))
    await h.compat.reply(shortEvent.request_id, 'hi')
    assert.equal((await (await shortRes).json()).choices[0].message.content, 'hi')

    // Long user instruction (>12000) + 12 turns including an 8500-char assistant message + emojis.
    const longUser = `${'instruction-'.repeat(1200)}😀`.repeat(2)
    const longHistoryAssistant = `hist-long-${'Z'.repeat(8500)}-END😀`
    const messages = [{ role: 'system', content: 'SECRET_SYS_PROMPT_XYZ' }]
    for (let i = 0; i < 10; i++) {
      messages.push({ role: i % 2 === 0 ? 'user' : 'assistant', content: `turn-${i}-${'m'.repeat(30)}` })
    }
    messages.push({ role: 'assistant', content: longHistoryAssistant })
    messages.push({ role: 'user', content: longUser })

    const longRes = fetch(`${h.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', stream: false, messages }),
    })
    const longEvent = await waitFor(() => h.events.find((e) => e.request_id !== shortEvent.request_id))
    assert.equal(longEvent.truncated, true)
    assert.equal(longEvent.text_truncated, true)
    assert.equal(longEvent.recent_truncated, true)
    assert.equal(longEvent.text_length, longUser.length)
    assert.equal(longEvent.total_messages, 12)
    assert.equal(longEvent.omitted_system_messages, 1)
    assert.ok(longEvent.omitted_messages >= 4)
    assert.ok(longEvent.text.length <= 12000)
    assert.ok(longEvent.recent.length <= 16000)
    // Message >6000 chars MUST be truncated with marker, NOT dropped.
    assert.ok(longEvent.recent.includes('hist-long-'))
    assert.ok(longEvent.recent.includes('...[truncated]'))
    assert.ok(!JSON.stringify(longEvent).includes('SECRET_SYS_PROMPT_XYZ'))
    assert.match(longEvent.hint, /dot_read_inbox\(request_id=/i)
    assert.doesNotMatch(longEvent.hint, /without calling dot_read_inbox first/i)

    // Summary inbox stays short and excludes system messages.
    const summaryList = h.compat.readInbox()
    assert.equal(summaryList.length, 1)
    assert.equal(summaryList[0].truncated, true)
    assert.ok(summaryList[0].recent.every((m) => m.role !== 'system'))
    assert.ok(summaryList[0].recent.some((m) => m.text.includes('hist-long-') && m.truncated === true))

    // Paginated readInboxPage retrieves 100% of text and 100% of non-system history losslessly.
    const recovered = readAllPages(h.compat, longEvent.request_id, 3500)
    assert.ok(recovered.pages > 5)
    assert.equal(recovered.text, longUser)
    assert.equal(recovered.history.length, 12)
    assert.equal(recovered.history[0].text, messages[1].content)
    assert.equal(recovered.history[10].text, longHistoryAssistant)
    assert.equal(recovered.history[11].text, longUser)
    assert.ok(recovered.history.every((m) => m.role !== 'system'))

    // Surrogate-pair safety with limit=1 and misaligned offset.
    const emojiSplit = sliceCodePointSafe('😀a', 0, 1)
    assert.equal(emojiSplit.slice, '😀')
    assert.equal(emojiSplit.end, 2)
    const misaligned = readInboxEntryPage({ request_id: 'r1', text: '😀a', history: [], status: 'pending', created_at: '' }, { offset: 1, limit: 1 })
    assert.equal(misaligned.text, 'a')

    // Validation errors on readInboxPage.
    assert.equal(h.compat.readInboxPage({ request_id: '' }).reason, 'invalid_request_id')
    assert.equal(h.compat.readInboxPage({ request_id: '__proto__' }).reason, 'invalid_request_id')
    assert.equal(h.compat.readInboxPage({ request_id: 'req_missing' }).reason, 'request_not_found')
    assert.equal(h.compat.readInboxPage({ request_id: longEvent.request_id, offset: -1 }).reason, 'invalid_offset')
    assert.equal(h.compat.readInboxPage({ request_id: longEvent.request_id, offset: 1.5 }).reason, 'invalid_offset')
    assert.equal(h.compat.readInboxPage({ request_id: longEvent.request_id, limit: 0 }).reason, 'invalid_limit')
    assert.equal(h.compat.readInboxPage({ offset: '0' }).reason, 'invalid_offset')

    // List pagination without request_id.
    const listPage = h.compat.readInboxPage({ offset: 0, limit: 1 })
    assert.equal(listPage.ok, true)
    assert.equal(listPage.total, 1)
    assert.equal(listPage.pending.length, 1)
    assert.equal(listPage.has_more, false)

    await h.compat.reply(longEvent.request_id, 'done')
    assert.equal((await (await longRes).json()).choices[0].message.content, 'done')
  } finally {
    await h.close()
  }
})

test('no fixed 240s default timeout; optional configured timeout and short test timeout preserved', async () => {
  assert.equal(normalizeReplyTimeoutSec(undefined), null)
  assert.equal(normalizeReplyTimeoutSec(null), null)
  assert.equal(normalizeReplyTimeoutSec(0), null)
  assert.equal(normalizeReplyTimeoutSec(-10), null)
  assert.equal(normalizeReplyTimeoutSec(false), null)
  assert.equal(normalizeReplyTimeoutSec(''), null)
  assert.equal(normalizeReplyTimeoutSec(Number.NaN), null)
  assert.equal(normalizeReplyTimeoutSec(Number.POSITIVE_INFINITY), null)
  assert.equal(normalizeReplyTimeoutSec(0.1), 0.1)
  assert.equal(normalizeReplyTimeoutSec(120), 120)

  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const scheduledDelays = []
  const origSetTimeout = globalThis.setTimeout
  let defaultHarness
  let shortHarness
  try {
    defaultHarness = await createHarness({ store })
    assert.equal(defaultHarness.compat.replyTimeoutSec, null)

    globalThis.setTimeout = (fn, delay, ...args) => {
      scheduledDelays.push(delay)
      return origSetTimeout(fn, delay, ...args)
    }
    const reqPromise = fetch(`${defaultHarness.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${defaultHarness.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: 'no timeout request' }] }),
    })
    const event = await waitFor(() => defaultHarness.events[0])
    globalThis.setTimeout = origSetTimeout
    assert.ok(!scheduledDelays.some((d) => d >= 200_000), `unexpected default long timeout scheduled: ${scheduledDelays}`)
    const saved = await store.read((s) => s.pendingChats[event.request_id])
    assert.equal(saved.timeout_at, null)
    await defaultHarness.compat.reply(event.request_id, 'still alive')
    assert.equal((await (await reqPromise).json()).choices[0].message.content, 'still alive')

    // Explicit short test timeout still triggers.
    shortHarness = await createHarness({ replyTimeoutSec: 0.08 })
    assert.equal(shortHarness.compat.replyTimeoutSec, 0.08)
    const start = Date.now()
    const timedOut = await fetch(`${shortHarness.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${shortHarness.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: 'timeout me' }] }),
    })
    const body = await timedOut.json()
    assert.match(body.choices[0].message.content, /timeout/)
    assert.ok(Date.now() - start < 2000)
  } finally {
    globalThis.setTimeout = origSetTimeout
    await defaultHarness?.close()
    await shortHarness?.close()
    await cleanupDir(dir)
  }
})

test('disconnect preserves pending chat across SSE/non-stream and delivers reply to original thread without guessing', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const delivered = []
  const telemetry = new LatencyLogger({ enabled: true })
  const h = await createHarness({
    store,
    telemetry,
    deliverReply: async (payload) => {
      delivered.push(payload)
      return { ok: true }
    },
  })
  try {
    // 1. Streaming client disconnects mid-flight; request stays pending and detached.
    const sse = sendRawAbortablePost({
      port: h.port,
      apiKey: h.apiKey,
      headers: { 'x-alma-thread-id': 'thread_orig_123' },
      body: { model: 'dot', stream: true, messages: [{ role: 'user', content: 'detached sse question' }] },
    })
    const sseRes = await sse.headersPromise
    assert.equal(sseRes.statusCode, 200)
    const sseRequestId = sseRes.headers['x-alma-request-id']
    assert.match(sseRequestId, /^req_/)
    const sseEvent = await waitFor(() => h.events.find((e) => e.request_id === sseRequestId))
    assert.equal(sseEvent.thread_id, 'thread_orig_123')

    // Drop the TCP connection (not explicit cancel).
    sseRes.destroy()
    sse.req.destroy()

    await waitFor(() => {
      const item = h.compat.readInbox().find((x) => x.request_id === sseRequestId)
      return item?.detached === true ? item : null
    })
    // Progress works safely while detached.
    const prog = h.compat.progress(sseRequestId, 'still working')
    assert.equal(prog.ok, true)
    assert.equal(prog.detached, true)

    // Reply delivers via deliverReply with exact {request_id, thread_id, text}.
    const replyRes = await h.compat.reply(sseRequestId, 'detached sse answer')
    assert.equal(replyRes.ok, true)
    assert.equal(replyRes.detached, true)
    assert.equal(replyRes.delivered, true)
    assert.equal(replyRes.delivery, 'delivered')
    assert.deepEqual(delivered, [
      { request_id: sseRequestId, thread_id: 'thread_orig_123', text: 'detached sse answer' },
    ])
    // Duplicate reply rejected (no double delivery).
    const dup = await h.compat.reply(sseRequestId, 'duplicate')
    assert.equal(dup.ok, false)
    assert.equal(delivered.length, 1)
    await h.compat.flush()
    assert.equal(await store.read((s) => s.pendingChats?.[sseRequestId]), undefined)

    // 2. Non-stream client disconnects without any trusted thread_id -> NO guessing, reply saved locally.
    const ns = sendRawAbortablePost({
      port: h.port,
      apiKey: h.apiKey,
      body: {
        model: 'dot',
        stream: false,
        user: 'thread_user_should_not_be_used',
        thread_id: 'thread_top_should_not_be_used',
        messages: [{ role: 'user', content: 'Please reply to thread_text_should_not_be_used' }],
      },
    })
    const nsEvent = await waitFor(() => h.events.find((e) => e.request_id !== sseRequestId))
    assert.equal(nsEvent.thread_id, undefined)
    ns.req.destroy()
    await waitFor(() => h.compat.readInbox().find((x) => x.request_id === nsEvent.request_id)?.detached)

    const noThreadReply = await h.compat.reply(nsEvent.request_id, 'orphan answer')
    assert.equal(noThreadReply.ok, true)
    assert.equal(noThreadReply.delivered, false)
    assert.equal(noThreadReply.delivery, 'missing_thread_id')
    assert.equal(delivered.length, 1, 'deliverReply must NOT be called without a validated original thread_id')

    const undelivered = h.compat.listPendingDeliveries()
    assert.equal(undelivered.length, 1)
    assert.equal(undelivered[0].status, 'missing_thread_id')
    assert.equal(undelivered[0].text, 'orphan answer')
    assert.equal(undelivered[0].thread_id, undefined)
  } finally {
    await h.close()
    await cleanupDir(dir)
  }
})

test('server restart restores pending long chats, retries failed detached deliveries with backoff, and never loses replies', async () => {
  const dir = await tempDir()
  const statePath = path.join(dir, 'state.json')
  const store1 = await new StateStore(statePath).init()
  const longText = `PERSIST_${'L'.repeat(14000)}_TAIL😀`
  let h1
  let h2
  let h3
  try {
    // Phase 1: create pending chat (with no timeout) + a second chat whose detached delivery fails on attempt 1.
    let attemptLog = []
    h1 = await createHarness({
      store: store1,
      deliveryRetryBaseMs: 25,
      deliveryRetryMaxMs: 100,
      deliveryMaxAttempts: 2,
      deliverReply: async (payload) => {
        attemptLog.push(payload)
        if (attemptLog.length === 1) throw new Error('temporary network failure')
        return { ok: false, error: 'still busy 409' }
      },
    })

    const rPending = sendRawAbortablePost({
      port: h1.port,
      apiKey: h1.apiKey,
      body: {
        model: 'dot',
        stream: true,
        metadata: { thread_id: 'thread_meta_001' },
        messages: [
          { role: 'user', content: 'older-turn-preserved' },
          { role: 'user', content: longText },
        ],
      },
    })
    const resPending = await rPending.headersPromise
    const pendingId = resPending.headers['x-alma-request-id']
    await waitFor(() => h1.events.find((e) => e.request_id === pendingId))

    const rRetry = sendRawAbortablePost({
      port: h1.port,
      apiKey: h1.apiKey,
      headers: { 'x-alma-thread-id': 'thread_retry_002' },
      body: { model: 'dot', stream: false, messages: [{ role: 'user', content: 'retry me' }] },
    })
    const retryEvent = await waitFor(() => h1.events.find((e) => e.request_id !== pendingId))
    rRetry.req.destroy()
    await waitFor(() => h1.compat.readInbox().find((x) => x.request_id === retryEvent.request_id)?.detached)

    const firstReply = await h1.compat.reply(retryEvent.request_id, 'retry answer text')
    assert.equal(firstReply.ok, true)
    assert.equal(firstReply.delivery, 'retrying')
    assert.equal(firstReply.attempts, 1)

    // Wait for attempt 2 to exhaust maxAttempts=2 -> saved as delivery_failed (NOT dropped!).
    await waitFor(() => h1.compat.listPendingDeliveries().find((d) => d.status === 'delivery_failed'))
    assert.equal(attemptLog.length, 2)

    // Also inject a third record that is delivery_pending (e.g. saved when no callback existed) + an expired pending + malformed entry.
    await store1.transaction((s) => {
      s.pendingChats.req_pending_delivery_restart = {
        request_id: 'req_pending_delivery_restart',
        thread_id: 'thread_restart_003',
        status: 'delivery_pending',
        detached: true,
        reply_text: 'survives restart',
        delivery_attempts: 0,
        created_at: new Date().toISOString(),
        replied_at: new Date().toISOString(),
      }
      s.pendingChats.req_expired_restart = {
        request_id: 'req_expired_restart',
        thread_id: 'thread_expired_004',
        status: 'pending',
        detached: true,
        text: 'expired',
        history: [],
        created_at: new Date().toISOString(),
        timeout_at: Date.now() - 5000,
      }
      s.pendingChats.req_corrupt = { status: 'pending' }
    })

    // Simulate server restart: close h1 (MUST keep pendingChats intact in state.json).
    await h1.close()
    resPending.destroy()
    rPending.req.destroy()

    // Phase 2: restart with fresh StateStore and working deliverReply.
    const deliveredAfterRestart = []
    const store2 = await new StateStore(statePath).init()
    h2 = await createHarness({
      store: store2,
      deliveryRetryBaseMs: 15,
      deliverReply: async (payload) => {
        deliveredAfterRestart.push(payload)
        return true
      },
    })
    const stats = await h2.compat.restore()
    assert.equal(stats.restored_pending, 1)
    assert.equal(stats.restored_deliveries, 2)
    assert.equal(stats.delivered, 1)
    assert.equal(stats.failed_deliveries, 1)
    assert.equal(stats.expired_pending, 1)
    assert.equal(stats.skipped, 1)
    assert.deepEqual(deliveredAfterRestart, [
      { request_id: 'req_pending_delivery_restart', thread_id: 'thread_restart_003', text: 'survives restart' },
    ])

    // Restore is idempotent.
    const secondStats = await h2.compat.restore()
    assert.equal(secondStats.restored_pending, 0)
    assert.equal(secondStats.delivered, 0)

    // Full long instructions & history survived restart intact.
    const full = readAllPages(h2.compat, pendingId, 4000)
    assert.equal(full.text, longText)
    assert.equal(full.history.length, 2)
    assert.equal(full.history[0].text, 'older-turn-preserved')

    // Reply to restored pending chat delivers to original trusted metadata thread.
    const recoveredReply = await h2.compat.reply(pendingId, 'post-restart reply')
    assert.equal(recoveredReply.ok, true)
    assert.equal(recoveredReply.delivered, true)
    assert.deepEqual(deliveredAfterRestart[1], {
      request_id: pendingId,
      thread_id: 'thread_meta_001',
      text: 'post-restart reply',
    })

    // Manual retry succeeds for previously exhausted delivery_failed record.
    const manual = await h2.compat.retryDelivery(retryEvent.request_id)
    assert.equal(manual.ok, true)
    assert.equal(manual.delivered, true)
    assert.deepEqual(deliveredAfterRestart[2], {
      request_id: retryEvent.request_id,
      thread_id: 'thread_retry_002',
      text: 'retry answer text',
    })
    assert.equal(h2.compat.listPendingDeliveries().length, 0)
    await h2.compat.flush()
    assert.deepEqual(await store2.read((s) => Object.keys(s.pendingChats || {})), ['req_corrupt'])

    // Phase 3: no deliverReply callback preserves detached reply until restart WITH callback.
    const store3 = await new StateStore(statePath).init()
    h3 = await createHarness({ store: store3 })
    const rNoCb = sendRawAbortablePost({
      port: h3.port,
      apiKey: h3.apiKey,
      headers: { 'x-alma-thread-id': 'thread_nocb_005' },
      body: { model: 'dot', stream: false, messages: [{ role: 'user', content: 'save until callback exists' }] },
    })
    const noCbEvent = await waitFor(() => h3.events[0])
    rNoCb.req.destroy()
    await waitFor(() => h3.compat.readInbox().find((x) => x.request_id === noCbEvent.request_id)?.detached)
    const savedPending = await h3.compat.reply(noCbEvent.request_id, 'saved without callback')
    assert.equal(savedPending.ok, true)
    assert.equal(savedPending.delivered, false)
    assert.equal(savedPending.delivery, 'pending_callback')
    assert.equal((await store3.read((s) => s.pendingChats[noCbEvent.request_id])).status, 'delivery_pending')
  } finally {
    await h1?.close()
    await h2?.close()
    await h3?.close()
    await cleanupDir(dir)
  }
})

test('explicit cancel vs disconnect: cancel stops connected requests, detached requests, and delivery retries and persists removal', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  let deliverCalls = 0
  let h1
  let h2
  try {
    h1 = await createHarness({
      store,
      deliveryRetryBaseMs: 30,
      deliveryMaxAttempts: 5,
      deliverReply: async () => {
        deliverCalls++
        return { ok: false, error: 'temporary' }
      },
    })

    // 1. Cancel connected non-stream via HTTP POST /v1/chat/completions/:id/cancel.
    const connPromise = fetch(`${h1.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h1.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: 'cancel connected' }] }),
    })
    const connEvent = await waitFor(() => h1.events.find((e) => e.text === 'cancel connected'))
    const unauthCancel = await fetch(`${h1.baseUrl}/v1/chat/completions/${connEvent.request_id}/cancel`, { method: 'POST' })
    assert.equal(unauthCancel.status, 401)
    const badEncoding = await fetch(`${h1.baseUrl}/v1/chat/completions/%E0%A4%A/cancel`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h1.apiKey}` },
    })
    assert.equal(badEncoding.status, 404)

    const cancelHttp = await fetch(`${h1.baseUrl}/v1/chat/completions/${connEvent.request_id}/cancel`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h1.apiKey}` },
    })
    assert.equal(cancelHttp.status, 200)
    assert.equal((await cancelHttp.json()).status, 'cancelled')
    const connBody = await (await connPromise).json()
    assert.match(connBody.choices[0].message.content, /已取消/)
    assert.equal((await h1.compat.reply(connEvent.request_id, 'late')).reason, 'request_cancelled')
    assert.equal(h1.compat.progress(connEvent.request_id, 'late').reason, 'request_cancelled')

    // 2. Cancel detached pending request via DELETE /v1/chat/completions/:id.
    const det = sendRawAbortablePost({
      port: h1.port,
      apiKey: h1.apiKey,
      headers: { 'x-alma-thread-id': 'thread_cancel_02' },
      body: { model: 'dot', stream: true, messages: [{ role: 'user', content: 'cancel detached' }] },
    })
    const detRes = await det.headersPromise
    const detId = detRes.headers['x-alma-request-id']
    await waitFor(() => h1.events.find((e) => e.request_id === detId))
    detRes.destroy()
    det.req.destroy()
    await waitFor(() => h1.compat.readInbox().find((x) => x.request_id === detId)?.detached)
    const delRes = await fetch(`${h1.baseUrl}/v1/chat/completions/${detId}`, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${h1.apiKey}` },
    })
    assert.equal(delRes.status, 200)
    assert.equal(h1.compat.readInbox().some((x) => x.request_id === detId), false)

    // 3. Cancel awaiting-delivery retry stops further retries and deletes from store.
    const rRetry = sendRawAbortablePost({
      port: h1.port,
      apiKey: h1.apiKey,
      headers: { 'x-alma-thread-id': 'thread_cancel_03' },
      body: { model: 'dot', stream: false, messages: [{ role: 'user', content: 'cancel retrying' }] },
    })
    const retryEvent = await waitFor(() => h1.events.find((e) => e.text === 'cancel retrying'))
    rRetry.req.destroy()
    await waitFor(() => h1.compat.readInbox().find((x) => x.request_id === retryEvent.request_id)?.detached)
    const replied = await h1.compat.reply(retryEvent.request_id, 'will be cancelled')
    assert.equal(replied.delivery, 'retrying')
    const callsBeforeCancel = deliverCalls
    const cancelRetry = await h1.compat.cancel(retryEvent.request_id)
    assert.equal(cancelRetry.ok, true)
    assert.equal(cancelRetry.had_reply, true)
    await new Promise((resolve) => setTimeout(resolve, 90))
    assert.equal(deliverCalls, callsBeforeCancel, 'cancelled retry must not run again')

    await h1.close()
    const store2 = await new StateStore(path.join(dir, 'state.json')).init()
    h2 = await createHarness({ store: store2 })
    const restored = await h2.compat.restore()
    assert.equal(restored.restored_pending, 0)
    assert.equal(restored.restored_deliveries, 0)
  } finally {
    await h1?.close()
    await h2?.close()
    await cleanupDir(dir)
  }
})

test('pure images, raised body limit, prepareAttachments sanitization, and zero base64 in events or store', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const prepCalls = []
  const largeBase64 = Buffer.alloc(1.5 * 1024 * 1024, 0x42).toString('base64') // ~2 MB base64 (> old 1 MB limit!)
  const dataUri = `data:image/png;base64,${largeBase64}`
  const smallBase64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=='
  let h
  let hFail
  let hSmallLimit
  try {
    assert.ok(DEFAULT_MAX_BODY_BYTES >= 10 * 1024 * 1024)
    h = await createHarness({
      store,
      prepareAttachments: async (args) => {
        prepCalls.push(args)
        return [
          {
            id: 'att_1',
            name: 'shot.png',
            mime_type: 'image/png',
            size_bytes: 1572864,
            path: '/tmp/shot.png',
            url: 'https://files.example.test/shot.png',
            data: largeBase64,
            base64: smallBase64,
            data_url: dataUri,
            meta: { raw_base64: smallBase64, note: 'safe-note', preview_url: dataUri },
          },
        ]
      },
    })

    // Pure image message (>2MB JSON body, zero text!).
    const imgPromise = fetch(`${h.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${h.apiKey}`,
        'content-type': 'application/json',
        'x-alma-thread-id': 'thread_img_001',
      },
      body: JSON.stringify({
        model: 'dot',
        stream: false,
        messages: [
          { role: 'user', content: [{ type: 'image_url', image_url: { url: `data:image/png;base64,${smallBase64}` } }] },
          { role: 'assistant', content: 'saw previous image' },
          { role: 'user', content: [{ type: 'image_url', image_url: { url: dataUri } }] },
        ],
      }),
    })
    const imgEvent = await waitFor(() => h.events[0])
    assert.equal(prepCalls.length, 1)
    assert.equal(prepCalls[0].requestId, imgEvent.request_id)
    assert.equal(prepCalls[0].threadId, 'thread_img_001')
    assert.equal(prepCalls[0].messages.length, 3)
    assert.equal(prepCalls[0].messages[2].content[0].image_url.url, dataUri)

    assert.equal(imgEvent.has_images, true)
    assert.equal(imgEvent.image_count, 1)
    assert.equal(imgEvent.text, '')
    assert.equal(imgEvent.attachments.length, 1)
    assert.equal(imgEvent.attachments[0].name, 'shot.png')
    assert.equal(imgEvent.attachments[0].path, '/tmp/shot.png')
    assert.equal(imgEvent.attachments[0].url, 'https://files.example.test/shot.png')
    assert.equal(imgEvent.attachments[0].meta.note, 'safe-note')
    assert.match(imgEvent.recent, /user: \[image\]/)

    // Never leak base64 into event, inbox, or StateStore!
    const serializedEvent = JSON.stringify(imgEvent)
    const serializedInbox = JSON.stringify(h.compat.readInboxPage({ request_id: imgEvent.request_id }))
    const serializedStore = JSON.stringify(await store.read((s) => s.pendingChats))
    for (const haystack of [serializedEvent, serializedInbox, serializedStore]) {
      assert.ok(!haystack.includes(smallBase64), 'base64 leaked')
      assert.ok(!haystack.includes(largeBase64.slice(0, 80)), 'large base64 leaked')
      assert.ok(!haystack.includes('data:image/png;base64,'), 'data URI leaked')
    }
    await h.compat.reply(imgEvent.request_id, 'image received')
    assert.equal((await (await imgPromise).json()).choices[0].message.content, 'image received')

    // Inline data:...;base64,... inside plain text is stripped from event and flagged truncated.
    const inlinePromise = fetch(`${h.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({
        model: 'dot',
        stream: false,
        messages: [{ role: 'user', content: `look: data:image/jpeg;base64,${smallBase64} end` }],
      }),
    })
    const inlineEvent = await waitFor(() => h.events.find((e) => e.request_id !== imgEvent.request_id))
    assert.equal(inlineEvent.base64_omitted, true)
    assert.equal(inlineEvent.truncated, true)
    assert.ok(inlineEvent.text.includes('[base64 omitted]'))
    assert.ok(!JSON.stringify(inlineEvent).includes(smallBase64))
    await h.compat.reply(inlineEvent.request_id, 'ok')
    await inlinePromise

    // Body over configured maxBodyBytes returns 413 cleanly.
    hSmallLimit = await createHarness({ maxBodyBytes: 256 })
    const tooBig = await fetch(`${hSmallLimit.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${hSmallLimit.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', messages: [{ role: 'user', content: 'x'.repeat(400) }] }),
    })
    assert.equal(tooBig.status, 413)
    assert.match((await tooBig.json()).error.message, /too large/i)

    // Empty message without image is still rejected with 400.
    const empty = await fetch(`${h.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${h.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', messages: [{ role: 'user', content: '   ' }] }),
    })
    assert.equal(empty.status, 400)

    // prepareAttachments failure returns 500 safely without exposing details.
    hFail = await createHarness({
      prepareAttachments: async () => {
        throw new Error(`boom ${smallBase64}`)
      },
    })
    const failPrep = await fetch(`${hFail.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${hFail.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', messages: [{ role: 'user', content: 'with attachment' }] }),
    })
    assert.equal(failPrep.status, 500)
    const failBody = JSON.stringify(await failPrep.json())
    assert.ok(!failBody.includes(smallBase64))

    // sanitizeAttachments handles raw base64 blobs, circular refs, and string data URIs.
    const circular = { id: 'c1', blob_field: 'A'.repeat(300) }
    circular.self = circular
    const sanitized = sanitizeAttachments([circular, dataUri])
    assert.equal(sanitized[0].id, 'c1')
    assert.equal(sanitized[0].blob_field, undefined)
    assert.ok(!JSON.stringify(sanitized).includes('AAAA'))
    assert.deepEqual(sanitized[1], { omitted: 'base64' })
  } finally {
    await h?.close()
    await hFail?.close()
    await hSmallLimit?.close()
    await cleanupDir(dir)
  }
})

test('thread ID validation accepts only validated header or trusted body metadata and never user text', () => {
  assert.equal(resolveThreadId({ headers: { 'x-alma-thread-id': 'thread_valid_1' } }, {}), 'thread_valid_1')
  assert.equal(resolveThreadId({ headers: { 'x-alma-thread-id': 'bad!' } }, { metadata: { thread_id: 'thread_meta_1' } }), undefined)
  assert.equal(resolveThreadId({ headers: { 'x-alma-thread-id': ['thread_a', 'thread_b'] } }, {}), undefined)
  assert.equal(resolveThreadId({ headers: { 'x-alma-thread-id': 'constructor' } }, {}), undefined)
  assert.equal(resolveThreadId({ headers: { 'x-alma-thread-id': 'thread_header_1' } }, { metadata: { thread_id: 'thread_meta_1' } }), 'thread_header_1')
  assert.equal(resolveThreadId({ headers: {} }, { metadata: { thread_id: 'thread_meta_1' } }), 'thread_meta_1')
  assert.equal(resolveThreadId({ headers: {} }, { metadata: { threadId: 'thread_meta_2' } }), 'thread_meta_2')
  assert.equal(resolveThreadId({ headers: {} }, { metadata: { thread_id: 'thread_meta_1', threadId: 'thread_meta_2' } }), undefined)
  assert.equal(resolveThreadId({ headers: {} }, { metadata: { thread_id: 'thread_meta_1' } }, { trustBodyMetadata: false }), undefined)
  assert.equal(resolveThreadId({ headers: {} }, { thread_id: 'thread_top_1', user: 'thread_user_1', messages: [{ role: 'user', content: 'thread_id: thread_text_1' }] }), undefined)
  assert.equal(resolveThreadId({ headers: {} }, { metadata: { thread_id: 'x' } }), undefined)
  assert.equal(resolveThreadId({ headers: {} }, { metadata: ['thread_arr_1'] }), undefined)
})

test('webhook failure clears persisted pending entry even after disconnect; no subscription skips prepareAttachments and store', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  let prepCalls = 0
  let hFail
  let hNoSub
  try {
    let publishStarted
    let releasePublish
    const publishGate = new Promise((resolve) => { releasePublish = resolve })
    const publishStartedPromise = new Promise((resolve) => { publishStarted = resolve })
    hFail = await createHarness({
      store,
      publishEvent: async () => {
        publishStarted()
        await publishGate
        return [{ id: 'sub_1', ok: false, status: 410 }]
      },
    })
    const req = sendRawAbortablePost({
      port: hFail.port,
      apiKey: hFail.apiKey,
      headers: { 'x-alma-thread-id': 'thread_fail_001' },
      body: { model: 'dot', stream: false, messages: [{ role: 'user', content: 'will fail webhook' }] },
    })
    await publishStartedPromise
    assert.equal(Object.keys(await store.read((s) => s.pendingChats || {})).length, 1)
    req.req.destroy()
    await waitFor(() => hFail.compat.readInbox()[0]?.detached)
    releasePublish()
    await waitFor(() => hFail.compat.pendingCount() === 0)
    await hFail.compat.flush()
    assert.deepEqual(await store.read((s) => s.pendingChats || {}), {})

    hNoSub = await createHarness({
      store,
      hasActiveSubscriptions: async () => false,
      prepareAttachments: async () => {
        prepCalls++
        return []
      },
    })
    const res = await fetch(`${hNoSub.baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { authorization: `Bearer ${hNoSub.apiKey}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'dot', stream: false, messages: [{ role: 'user', content: 'no sub' }] }),
    })
    assert.equal(res.status, 200)
    assert.equal(prepCalls, 0)
    assert.deepEqual(await store.read((s) => s.pendingChats || {}), {})
  } finally {
    await hFail?.close()
    await hNoSub?.close()
    await cleanupDir(dir)
  }
})

async function openFlow(h, thread, messages, stream = true) {
  const headers = { authorization: 'Bearer ' + h.apiKey, 'content-type': 'application/json' }
  if (thread) headers['x-alma-thread-id'] = thread
  const count = h.events.length
  const response = fetch(h.baseUrl + '/v1/chat/completions', {
    method: 'POST', headers, body: JSON.stringify({ messages, stream }),
  })
  const event = await waitFor(() => h.events[count])
  const request_id = event.request_id
  return { event, request_id, response,
    chunk: (sequence, text, mode = 'append', steer_version) =>
      h.compat.chunk({ request_id, sequence, text, mode, steer_version }),
    control: (action, text, steer_version = 0) =>
      h.compat.control({ action, request_id, thread_id: event.thread_id, text, steer_version }),
  }
}

function parts(sse) {
  return sse.split('\n').filter(line => line.startsWith('data: {'))
    .map(line => JSON.parse(line.slice(6)).choices[0].delta.content ?? '').join('')
}

const shortInput = [{ role: 'user', content: 'hello' }]
const envelope = '[Context: <reminder>Authoritative Local DateTime: 2026-12-31</reminder>\n\n' +
  'PRIVATE'.repeat(2100) + ']\n\n[Message sent-at: 2026-12-31 16:32:32 Thu (Asia/Shanghai)]'

test('ticket-bound Alma strips only the host envelope on every turn, preserving current body, emoji and pagination', async t => {
  const h = await createHarness({ origins: { consume: () => 'source_1' } })
  t.after(() => h.close())
  const messages = [{ role: 'developer', content: 'PRIVATE' }]
  for (let n = 0; n < 11; n++) {
    messages.push({ role: 'user', content: envelope + '\nquestion ' + n },
      { role: 'assistant', content: 'answer ' + n })
  }
  // Alma also injects a separate retrieval part before the sent-at marker.
  const retrieval = envelope.replace(']\n\n[Message sent-at:', ']\n\n## Relevant Memories\nPRIVATE\n\nSee the other context stores you can search.\n[Message sent-at:')
  const literal = '用户原文 😀\n[Message sent-at: 2026-12-31 00:00]\n[Context: do not strip]'
  messages.push({ role: 'user', content: [{ type: 'text', text: retrieval }, { type: 'text', text: literal }] })
  const a = await openFlow(h, null, messages)
  assert.equal(a.event.text, literal)
  assert.equal(a.event.text_truncated, false)
  assert.equal(a.event.thread_id, 'source_1')
  assert.equal(a.event.recent_truncated, false)
  assert.ok(a.event.recent.includes('question 0'))
  assert.ok(!a.event.recent.includes(literal))
  assert.ok(!JSON.stringify(a.event).includes('PRIVATE'))
  const full = readAllPages(h.compat, a.request_id, 80)
  assert.equal(full.history.length, 23)
  assert.equal(full.history.at(-1).text, literal)
  assert.ok(!JSON.stringify(full).includes('PRIVATE'))
  await h.compat.reply(a.request_id, 'ok')
  assert.equal(parts(await (await a.response).text()), 'ok')
})

test('raw local clients and opted-out users retain literal context markers, malformed input remains intact', async t => {
  const literal = envelope + '\nhello'
  for (const options of [{}, { cleanContext: false, origins: { consume: () => 'thread_1' } }]) {
    const h = await createHarness(options)
    t.after(() => h.close())
    const a = await openFlow(h, 'thread_1', [{ role: 'user', content: literal }])
    assert.equal(readAllPages(h.compat, a.request_id).text, literal)
    await a.control('cancel')
    await (await a.response).text()
  }
  const { cleanAlmaTurns } = await import('../core/chat-history.mjs')
  const cases = [envelope, '[Context: comment]\n\n[Message sent-at: 2026-12-31 12:00]\nhello',
    'Example:\n' + literal, 'plain'].map(content => ({ role: 'user', content }))
  assert.deepEqual(cleanAlmaTurns(cases), cases)
  const image = { type: 'image_url', image_url: { url: 'local' } }
  const [msg] = cleanAlmaTurns([{ role: 'user', content: [image, { type: 'text', text: envelope }] }])
  assert.deepEqual(msg.content, [image])
})

test('real SSE delivers the first body before final with exact whitespace, ordered retries and a single stop', async t => {
  const telemetry = new LatencyLogger()
  const h = await createHarness({ telemetry, instantAck: false })
  t.after(() => h.close())
  const a = await openFlow(h, 'thread_a', shortInput)
  const reader = (await a.response).body.pipeThrough(new TextDecoderStream()).getReader()
  assert.equal((await a.chunk(2,'out of order')).next_sequence, 1)
  assert.equal((await a.chunk(1,'')).reason, 'invalid_chunk')
  assert.ok((await a.chunk(1,'  first 😀\n\n')).ok)
  let sse = (await reader.read()).value
  assert.equal(parts(sse), '  first 😀\n\n')
  assert.equal((await a.chunk(1,'  first 😀\n\n')).duplicate, true)
  assert.equal((await a.chunk(1,'altered')).reason, 'sequence_conflict')
  assert.equal((await h.compat.reply(a.request_id,'replacement')).reason, 'prefix_mismatch')
  assert.equal((await a.chunk(2,'x'.repeat(100000))).reason, 'reply_too_long')
  const outcomes = await Promise.all([a.chunk(2,'last ', 'final'), a.chunk(2,'last ', 'final')])
  assert.equal(outcomes.filter(x => x.duplicate).length, 1)
  assert.equal((await a.chunk(2,'wrong', 'final')).ok, false)
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    sse += value
  }
  assert.equal(parts(sse), '  first 😀\n\nlast ')
  assert.equal(sse.split('[DONE]').length, 2)
  assert.equal(telemetry.recent().filter(x => x.stage === 'first_body').length, 1)
  assert.ok(telemetry.lastSummary().first_body_ms <= telemetry.lastSummary().total_ms)
  assert.ok(!JSON.stringify(telemetry.recent()).includes('😀'))
  assert.equal(h.compat.chatStatus()[0].phase, 'completed')
})

test('same-thread steering gates stale replies, progress and chunks without affecting a parallel request', async t => {
  const h = await createHarness()
  t.after(() => h.close())
  const a = await openFlow(h, 'thread_a', shortInput)
  const b = await openFlow(h, 'thread_b', shortInput, false)
  const id = a.request_id
  assert.equal(h.compat.chatStatus()[0].phase, 'accepted')
  assert.equal((await h.compat.control({ request_id: id, thread_id: 'thread_b', action: 'cancel' })).ok, false)
  assert.equal(h.compat.progress(id,'请补充', { phase: 'needs_input' }).ok, true)
  assert.equal(h.compat.chatStatus().find(x => x.request_id === id).phase, 'needs_input')
  assert.equal((await a.control('steer','only blue')).steer_version, 1)
  assert.equal((await a.control('steer','bad retry')).reason, 'stale_version')
  assert.equal((await a.control('steer','中文',1)).steer_version, 2)
  assert.equal(h.compat.progress(id,'old').reason, 'steering_required')
  assert.deepEqual((await a.chunk(1,'outdated')).updates, ['only blue','中文'])
  assert.deepEqual(h.compat.readInboxPage({ request_id: id }).updates, ['only blue','中文'])
  assert.equal((await h.compat.reply(id,'stale', { steer_version: 1 })).reason, 'steering_required')
  assert.ok(!JSON.stringify(h.compat.readInboxPage({ request_id: b.request_id })).includes('blue'))
  assert.ok((await b.chunk(1,'no ')).ok)
  assert.ok((await b.chunk(2,'bleed','final')).ok)
  assert.equal((await (await b.response).json()).choices[0].message.content,'no bleed')
  assert.ok((await a.chunk(1,'蓝','append',2)).ok)
  assert.equal((await a.control('steer','add punctuation',2)).ok, true)
  assert.deepEqual((await a.chunk(2,'色','final',2)).updates, ['add punctuation'])
  assert.ok((await a.chunk(2,'色。','final',3)).ok)
  assert.equal(parts(await (await a.response).text()),'请补充\n\n蓝色。')
  assert.equal((await a.control('cancel')).ok, false)
  assert.equal(h.compat.chatStatus().filter(x => x.request_id === id).length, 1)
})

test('partial response and unseen updates survive restart and deliver the full text only to the bound thread', async t => {
  const dir = await tempDir()
  const file = path.join(dir, 'state.json')
  const deliveries = []
  const h = await createHarness({ store: await new StateStore(file).init() })
  const a = await openFlow(h, 'thread_restart', shortInput)
  await a.chunk(1,'before\n')
  await a.control('steer','add after')
  await (await a.response).body.cancel()
  await waitFor(() => h.compat.chatStatus()[0].detached)
  await h.close()
  const h2 = await createHarness({ store: await new StateStore(file).init(), deliverReply: async row => deliveries.push(row) })
  t.after(async () => { await h2.close(); await cleanupDir(dir) })
  await h2.compat.restore()
  const request_id = a.request_id
  const page = h2.compat.readInboxPage({ request_id })
  assert.equal(page.next_sequence, 2)
  assert.deepEqual(page.updates, ['add after'])
  const args = { request_id, sequence: 2, mode: 'final', text: 'after' }
  assert.equal((await h2.compat.chunk(args)).reason, 'steering_required')
  assert.equal((await h2.compat.chunk({ ...args, steer_version: 1 })).delivered, true)
  assert.deepEqual(deliveries, [{request_id, thread_id:'thread_restart', text:'before\nafter'}])
  assert.equal(h2.compat.listPendingDeliveries().length, 0)
})

test('abort and cancel win over later final, one terminal state and no further writing', async t => {
  const h = await createHarness()
  t.after(() => h.close())
  for (const mode of ['abort','cancel']) {
    const a = await openFlow(h, 'thread_a', shortInput)
    await a.chunk(1,'prefix ')
    const [stop, finish] = await Promise.all([mode === 'abort' ? a.chunk(2,'','abort') : a.control('cancel'), a.chunk(2,'late','final')])
    assert.equal(stop.ok, true)
    assert.equal(finish.reason, 'request_cancelled')
    assert.equal(parts(await (await a.response).text()), 'prefix \n\n这条 ChatGPT Dot 请求已取消。')
    const rows = h.compat.chatStatus().filter(x => x.request_id === a.request_id)
    assert.equal(rows.length, 1)
    assert.equal(rows[0].phase, 'cancelled')
  }
})

test('all chat tests clean their temporary directories', async () => {
  assert.equal(tempDirs.size, 0, `leaked temporary directories: ${[...tempDirs].join(', ')}`)
})
