import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { StateStore } from '../core/state.mjs'
import {
  CompletionWatcher,
  classifyThreadEventStatus,
  cleanSummary,
  parseHerdrChats,
  statusForPane,
} from '../core/watcher.mjs'

const tempDirs = new Set()

async function tempDir() {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-jobs-test-'))
  tempDirs.add(dir)
  return dir
}
async function cleanupDir(dir) {
  tempDirs.delete(dir)
  await fs.rm(dir, { recursive: true, force: true })
}
async function waitFor(predicate, timeoutMs = 2000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const value = await predicate()
    if (value) return value
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  throw new Error('waitFor timeout')
}
function createHooks() {
  const map = new Map()
  return {
    map,
    context: {
      events: {
        on(name, handler) {
          map.set(name, handler)
          return { dispose() { map.delete(name) } }
        },
      },
    },
  }
}
function activeSub(id, extra = {}) {
  return {
    id,
    clientId: 'cl_test',
    name: 'dot.event',
    filters: {},
    callbackUrl: `https://callback.example.test/${id}`,
    secret: 'whsec_test',
    createdAt: new Date().toISOString(),
    expiresAt: Date.now() + 3600_000,
    ...extra,
  }
}

test('exact herdr column parsing distinguishes statuses and resists substring and title pollution', () => {
  const fixedTable = [
    'PANE      AGENT    STATUS           TITLE',
    'hc:t10    claude   working          hc:t1 fix failed idle done cancelled bug',
    'hc:t1     codex    awaiting input   all done and succeeded',
    'hc:t2     gemini   canceled         running active task',
    'hc:t3     claude   error            completed successfully',
    'hc:t4     claude   idle             previous task done',
    'hc:t5     claude   exited (0)       failed earlier',
    'hc:t6     claude   exited (1)       done earlier',
  ].join('\n')
  assert.equal(statusForPane(fixedTable, 'hc:t10'), 'working')
  assert.equal(statusForPane(fixedTable, 'hc:t1'), 'awaiting_input')
  assert.equal(statusForPane(fixedTable, 'hc:t2'), 'cancelled')
  assert.equal(statusForPane(fixedTable, 'hc:t3'), 'failed')
  assert.equal(statusForPane(fixedTable, 'hc:t4'), 'idle')
  assert.equal(statusForPane(fixedTable, 'hc:t5'), 'done')
  assert.equal(statusForPane(fixedTable, 'hc:t6'), 'failed')
  assert.equal(statusForPane(fixedTable, 'hc:t99'), null)

  const pipeAnsi = [
    '\x1b[1m│ PANE   │ STATUS          │ TITLE                │\x1b[0m',
    '│────────┼─────────────────┼──────────────────────│',
    '│ \x1b[32mhc:t7\x1b[0m  │ waiting for input │ fix failed tests     │',
    '│ hc:t70 │ \x1b[31mtimed out\x1b[0m       │ working ok           │',
  ].join('\n')
  assert.equal(statusForPane(pipeAnsi, 'hc:t7'), 'awaiting_input')
  assert.equal(statusForPane(pipeAnsi, 'hc:t70'), 'failed')

  const overflowTable = [
    'PANE    STATUS    TITLE',
    'hc:t12345  working  done failed cancelled',
    'hc:t9      done     working',
  ].join('\n')
  assert.equal(statusForPane(overflowTable, 'hc:t12345'), 'working')
  assert.equal(statusForPane(overflowTable, 'hc:t9'), 'done')

  const emptyMiddle = [
    'PANE      AGENT    STATUS     TITLE',
    'hc:t8              blocked    everything done',
  ].join('\n')
  assert.equal(statusForPane(emptyMiddle, 'hc:t8'), 'awaiting_input')

  const tabTable = 'PANE\tSTATUS\tTITLE\nhc:t11\tneeds approval\tdone\n'
  assert.equal(statusForPane(tabTable, 'hc:t11'), 'awaiting_input')

  const compact = [
    'hc:t15 working fix failed bug',
    'hc:t16 awaiting input please confirm',
    'hc:t17 unknown_state failed',
    'hc:t150 done',
  ].join('\n')
  assert.equal(statusForPane(compact, 'hc:t15'), 'working')
  assert.equal(statusForPane(compact, 'hc:t16'), 'awaiting_input')
  assert.equal(statusForPane(compact, 'hc:t17'), null)
  assert.equal(statusForPane(compact, 'hc:t150'), 'done')

  const kv = 'pane=hc:t20 status=aborted title="done working"'
  assert.equal(statusForPane(kv, 'hc:t20'), 'cancelled')

  const jsonRows = parseHerdrChats(JSON.stringify({
    chats: [{
      pane: 'hc:t30',
      status: 'awaiting_input',
      title: 'done',
      sessionId: 'sess_30',
      pid: 4321,
      createdAt: '2026-12-31T00:00:00.000Z',
      updatedAt: '2026-12-31T00:01:00.000Z',
    }],
  }))
  assert.equal(jsonRows.length, 1)
  assert.equal(jsonRows[0].status, 'awaiting_input')
  assert.equal(jsonRows[0].sessionId, 'sess_30')
  assert.equal(jsonRows[0].pid, 4321)
})

test('webhook outbox persists failures, retries with backoff using stable eventId, survives restart, and never duplicates', async (t) => {
  const dir = await tempDir()
  const statePath = path.join(dir, 'state.json')
  let nowMs = 1_700_000_000_000
  const calls = []
  let failMode = 'status503'
  const store1 = await new StateStore(statePath).init()
  await store1.transaction((state) => {
    state.subscriptions.sub_1 = activeSub('sub_1', { expiresAt: nowMs + 3600_000 })
    state.customTopLevel = { keepMe: true, tags: ['a', 'b'] }
  })
  const publish = async (payload, opts) => {
    calls.push({ payload, opts, at: nowMs })
    if (failMode === 'status503') return [{ id: 'sub_1', ok: false, status: 503 }]
    if (failMode === 'throw') throw new Error('network reset api_key=topsecret123')
    if (failMode === 'empty') return []
    return [{ id: 'sub_1', ok: true, status: 204 }]
  }
  const watcher1 = new CompletionWatcher({
    store: store1,
    runner: async () => ({ stdout: '' }),
    publishEvent: publish,
    now: () => nowMs,
    retryBaseMs: 100,
    retryMaxMs: 500,
  })
  await watcher1.start()
  try {
    await watcher1.registerTask({ task_id: 'job_1', kind: 'thread', thread_id: 'thread_job_1' })
    assert.equal(await watcher1.markCompleted('job_1', 'result body'), true)
    assert.equal(await watcher1.markCompleted('job_1', 'duplicate ignored'), false)
    assert.equal(calls.length, 1)
    const firstEventId = calls[0].opts.eventId
    assert.ok(firstEventId)
    const pending1 = await watcher1.listPendingEvents()
    assert.equal(pending1.length, 1)
    assert.equal(pending1[0].event_id, firstEventId)
    assert.equal(pending1[0].attempts, 1)
    assert.equal(pending1[0].next_attempt_at, nowMs + 100)

    // Thrown error doubles backoff and redacts secrets in last_error.
    failMode = 'throw'
    nowMs += 100
    assert.equal(await watcher1.flushOutbox(), 1)
    const pending2 = await watcher1.listPendingEvents()
    assert.equal(pending2[0].attempts, 2)
    assert.equal(pending2[0].next_attempt_at, nowMs + 200)
    assert.ok(!pending2[0].last_error.includes('topsecret123'))
    assert.match(pending2[0].last_error, /api_key=\[redacted\]/)
  } finally {
    await watcher1.dispose()
  }

  // Restart with fresh store and watcher; verify pending outbox and arbitrary top-level state survive.
  const store2 = await new StateStore(statePath).init()
  const savedCustom = await store2.read((state) => state.customTopLevel)
  assert.deepEqual(savedCustom, { keepMe: true, tags: ['a', 'b'] })
  failMode = 'ok'
  nowMs += 200
  const watcher2 = new CompletionWatcher({
    store: store2,
    runner: async () => ({ stdout: '' }),
    publishEvent: publish,
    now: () => nowMs,
    retryBaseMs: 100,
    retryMaxMs: 500,
  })
  t.after(async () => { await watcher2.dispose(); await cleanupDir(dir) })
  await watcher2.start()
  await waitFor(async () => (await watcher2.listPendingEvents()).length === 0)
  assert.equal(calls.length, 3)
  assert.equal(calls[2].opts.eventId, calls[0].opts.eventId)
  assert.deepEqual(calls[2].opts.subscriptionIds, ['sub_1'])
  assert.equal(calls[2].payload.summary, 'result body')
  assert.equal(await watcher2.markCompleted('job_1', 'after restart dup'), false)
  assert.equal(await watcher2.flushOutbox(), 0)
  assert.equal(calls.length, 3)
})

test('webhook outbox retries partial failures without duplicating succeeded subs, respects explicit unsubscribe, and recovers across 410', async (t) => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const nowMs = Date.now()
  await store.transaction((state) => {
    state.subscriptions.sub_a = activeSub('sub_a', { expiresAt: nowMs + 3600_000 })
    state.subscriptions.sub_b = activeSub('sub_b', { expiresAt: nowMs + 3600_000 })
  })
  const deliveries = []
  let subBFails = true
  const watcher = new CompletionWatcher({
    store,
    runner: async () => ({ stdout: '' }),
    retryBaseMs: 5000,
    publishEvent: async (payload, opts) => {
      deliveries.push({ task_id: payload.task_id, subscriptionIds: opts.subscriptionIds, eventId: opts.eventId })
      return (opts.subscriptionIds || []).map((id) => {
        if (id === 'sub_b' && subBFails) return { id, ok: false, status: 503 }
        if (id === 'sub_gone') return { id, ok: false, status: 410 }
        return { id, ok: true, status: 204 }
      })
    },
  })
  t.after(async () => { await watcher.dispose(); await cleanupDir(dir) })
  await watcher.start()

  // Partial failure: sub_a succeeds, sub_b fails; retry targets ONLY sub_b.
  await watcher.registerTask({ task_id: 'partial_1', kind: 'thread', thread_id: 'thread_partial' })
  await watcher.markCompleted('partial_1', 'partial done')
  assert.deepEqual(deliveries[0].subscriptionIds.sort(), ['sub_a', 'sub_b'])
  subBFails = false
  await watcher.flushOutbox()
  assert.deepEqual(deliveries[1].subscriptionIds, ['sub_b'])
  assert.equal(deliveries[1].eventId, deliveries[0].eventId)
  assert.equal((await watcher.listPendingEvents()).length, 0)

  // Explicit unsubscribe (store deletion without 410) drops pending event even if a new sub appears.
  subBFails = true
  await store.transaction((state) => { delete state.subscriptions.sub_a })
  await watcher.registerTask({ task_id: 'unsub_1', kind: 'thread', thread_id: 'thread_unsub' })
  await watcher.markCompleted('unsub_1', 'will be unsubscribed')
  const countBeforeUnsub = deliveries.length
  await store.transaction((state) => {
    delete state.subscriptions.sub_b
    state.subscriptions.sub_new = activeSub('sub_new', { expiresAt: nowMs + 3600_000 })
  })
  assert.equal(await watcher.flushOutbox(), 0)
  assert.equal(deliveries.length, countBeforeUnsub)
  const droppedRecord = await store.read((state) => state.watcherOutbox['task:unsub_1:1'])
  assert.equal(droppedRecord.status, 'dropped')
  assert.equal(droppedRecord.drop_reason, 'unsubscribed')

  // markSubscriptionRemoved drops explicitly unsubscribed target immediately.
  await store.transaction((state) => {
    state.subscriptions = { sub_m: activeSub('sub_m', { expiresAt: nowMs + 3600_000 }) }
  })
  const watcherSub = new CompletionWatcher({
    store,
    runner: async () => ({ stdout: '' }),
    retryBaseMs: 60_000,
    publishEvent: async () => [{ id: 'sub_m', ok: false, status: 503 }],
  })
  await watcherSub.start()
  try {
    await watcherSub.registerTask({ task_id: 'unsub_explicit', kind: 'thread', thread_id: 'thread_unsub_2' })
    await watcherSub.markCompleted('unsub_explicit', 'pending')
    assert.equal(await watcherSub.markSubscriptionRemoved('sub_m'), 1)
    assert.equal((await watcherSub.listPendingEvents()).length, 0)
  } finally {
    await watcherSub.dispose()
  }

  // HTTP 410 is NOT confused with explicit unsubscribe: stays pending until replacement sub appears.
  await store.transaction((state) => {
    state.subscriptions = { sub_gone: activeSub('sub_gone', { expiresAt: nowMs + 3600_000 }) }
  })
  await watcher.registerTask({ task_id: 'gone_1', kind: 'thread', thread_id: 'thread_gone' })
  await watcher.markCompleted('gone_1', 'survive 410')
  await store.transaction((state) => { delete state.subscriptions.sub_gone })
  assert.equal(await watcher.flushOutbox(), 1)
  await store.transaction((state) => {
    state.subscriptions.sub_reborn = activeSub('sub_reborn', { expiresAt: nowMs + 3600_000 })
  })
  assert.equal(await watcher.flushOutbox(), 0)
  assert.deepEqual(deliveries.at(-1).subscriptionIds, ['sub_reborn'])

  // Expired subscription still present in store retries instead of dropping.
  await store.transaction((state) => {
    state.subscriptions = { sub_exp: activeSub('sub_exp', { expiresAt: nowMs - 1000 }) }
  })
  await watcher.registerTask({ task_id: 'exp_1', kind: 'thread', thread_id: 'thread_exp' })
  await watcher.markCompleted('exp_1', 'wait for renewal')
  assert.equal((await watcher.listPendingEvents()).length, 1)
  await store.transaction((state) => {
    state.subscriptions.sub_exp.expiresAt = nowMs + 3600_000
  })
  assert.equal(await watcher.flushOutbox(), 0)
  assert.deepEqual(deliveries.at(-1).subscriptionIds, ['sub_exp'])
})

test('concurrent watches are rejected, thread events emit one completion, and failed/cancelled/awaiting_input statuses propagate', async (t) => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const hooks = createHooks()
  const events = []
  const watcher = new CompletionWatcher({
    store,
    runner: async () => ({ stdout: '' }),
    context: hooks.context,
    publishEvent: async (payload) => { events.push(payload) },
  })
  t.after(async () => { await watcher.dispose(); await cleanupDir(dir) })
  await watcher.start()

  // Concurrent race on same pane: exactly one reserveTask succeeds.
  const raceResults = await Promise.allSettled([
    watcher.reserveTask({ task_id: 'race_a', kind: 'herdr', pane: 'hc:t50', captureBaseline: false }),
    watcher.reserveTask({ task_id: 'race_b', kind: 'herdr', pane: 'hc:t50', captureBaseline: false }),
  ])
  assert.equal(raceResults.filter((r) => r.status === 'fulfilled').length, 1)
  const rejected = raceResults.find((r) => r.status === 'rejected')
  assert.equal(rejected.reason.code, 'WATCH_CONFLICT')

  const winnerId = raceResults.find((r) => r.status === 'fulfilled').value.task_id
  assert.equal(await watcher.releaseTask(winnerId, 'spawn failed'), true)
  assert.equal(await watcher.releaseTask(winnerId), false)
  await assert.rejects(() => watcher.bindTask(winnerId, { pane: 'hc:t50' }), { code: 'TASK_RELEASED' })
  // After release, pane can be watched again.
  await watcher.reserveTask({ task_id: 'race_c', kind: 'herdr', pane: 'hc:t50', captureBaseline: false })
  await watcher.bindTask('race_c', { pane: 'hc:t50' })
  await assert.rejects(
    () => watcher.registerTask({ task_id: 'race_d', kind: 'herdr', pane: 'hc:t50' }),
    { code: 'WATCH_CONFLICT' },
  )

  // Thread conflict and legacy duplicate disk state: one thread event produces AT MOST one completion.
  await store.transaction((state) => {
    state.tasks.dup_old = { task_id: 'dup_old', kind: 'thread', thread_id: 'thread_dup', round: 1, status: 'watching', reserved_at_ms: 100 }
    state.tasks.dup_new = { task_id: 'dup_new', kind: 'thread', thread_id: 'thread_dup', round: 1, status: 'watching', reserved_at_ms: 200 }
  })
  const didReceive = hooks.map.get('chat.message.didReceive')
  const didComplete = hooks.map.get('chat.subagent.didComplete')
  await didReceive({ threadId: 'thread_dup', eventId: 'ev_once', message: { role: 'assistant', text: 'first' } }, {})
  await didComplete({ threadId: 'thread_dup', eventId: 'ev_once', summary: 'replayed' }, {})
  assert.equal(events.filter((e) => e.task_id === 'dup_old' || e.task_id === 'dup_new').length, 1)
  assert.equal(events.at(-1).task_id, 'dup_old')

  // Same messageId across didReceive and didComplete does not complete a second task.
  await watcher.registerTask({ task_id: 't_failed', kind: 'thread', thread_id: 'thread_fail' })
  await didReceive({ threadId: 'thread_fail', message: { id: 'm_fail_1', role: 'assistant' }, error: { message: 'boom api_key=secret456' } }, {})
  assert.equal(events.at(-1).status, 'failed')
  assert.match(events.at(-1).summary, /api_key=\[redacted\]/)
  await watcher.registerTask({ task_id: 't_failed_2', kind: 'thread', thread_id: 'thread_fail' })
  await didReceive({ threadId: 'thread_fail', message: { id: 'm_fail_1', role: 'assistant' }, error: 'replay' }, {})
  assert.equal(events.filter((e) => e.task_id === 't_failed_2').length, 0)

  await didReceive({ threadId: 'thread_fail', status: 'cancelled', message: { role: 'assistant' } }, {})
  assert.equal(events.at(-1).task_id, 't_failed_2')
  assert.equal(events.at(-1).status, 'cancelled')

  await watcher.registerTask({ task_id: 't_wait', kind: 'thread', thread_id: 'thread_wait' })
  await didReceive({ threadId: 'thread_wait', awaitingInput: true, message: { role: 'assistant', text: 'need confirmation' } }, {})
  assert.equal(events.at(-1).task_id, 't_wait')
  assert.equal(events.at(-1).status, 'awaiting_input')

  // Re-registering same task/round after completion does not resurrect it; round 2 works.
  await watcher.registerTask({ task_id: 't_wait', kind: 'thread', thread_id: 'thread_wait', round: 1 })
  assert.equal((await watcher.listTasks('t_wait'))[0].status, 'awaiting_input')
  await assert.rejects(() => watcher.reserveTask({ task_id: 't_wait', kind: 'thread', thread_id: 'thread_wait', round: 1 }), { code: 'TASK_ALREADY_FINISHED' })
  await watcher.reserveTask({ task_id: 't_wait', kind: 'thread', thread_id: 'thread_wait', round: 2 })
  await watcher.bindTask('t_wait', {})
  assert.equal((await watcher.listTasks('t_wait'))[0].status, 'watching')
  assert.equal(classifyThreadEventStatus({ stopReason: 'user_cancelled' }, {}), 'cancelled')
})

test('herdr avoids stale idle and pane reuse while detecting baseline output changes and non-completed statuses', async (t) => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const events = []
  let chatsOutput = 'PANE  STATUS  SESSION  CREATED                   UPDATED                   TITLE\nhc:t1  idle  sess_old  2026-12-30T00:00:00.000Z  2026-12-30T00:01:00.000Z  old task'
  let readOutput = 'old output'
  const runner = async (args) => {
    if (args[0] === 'herdr' && args[1] === 'chats') return { stdout: chatsOutput }
    if (args[0] === 'herdr' && args[1] === 'read') return { stdout: readOutput }
    return { stdout: '' }
  }
  let nowMs = Date.parse('2026-12-31T00:00:00.000Z')
  const watcher = new CompletionWatcher({
    store,
    runner,
    pollIntervalMs: 15,
    now: () => nowMs,
    publishEvent: async (payload) => { events.push(payload) },
  })
  t.after(async () => { await watcher.dispose(); await cleanupDir(dir) })
  await watcher.start()

  // Legacy registerTask on already-idle pane must NOT emit fake completion.
  await watcher.registerTask({ task_id: 'stale_legacy', kind: 'herdr', pane: 'hc:t1' })
  await new Promise((resolve) => setTimeout(resolve, 60))
  assert.equal(events.length, 0)
  // Transition idle -> working -> awaiting_input emits awaiting_input.
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t1  working  sess_old  2026-12-30T00:00:00.000Z  2026-12-31T00:00:01.000Z  old task'
  await new Promise((resolve) => setTimeout(resolve, 40))
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t1  awaiting input  sess_old  2026-12-30T00:00:00.000Z  2026-12-31T00:00:02.000Z  old task'
  readOutput = 'approve command?'
  const waitEvt = await waitFor(() => events.find((e) => e.task_id === 'stale_legacy'))
  assert.equal(waitEvt.status, 'awaiting_input')
  assert.equal(waitEvt.summary, 'approve command?')

  // reserveTask on existing idle pane detects changed outputHash (fast idle->working->idle), ignores unchanged idle.
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t1  idle  sess_new  2026-12-31T00:00:00.000Z  2026-12-31T00:00:10.000Z  t'
  readOutput = 'baseline output'
  await watcher.reserveTask({ task_id: 'fast_idle', kind: 'herdr', pane: 'hc:t1' })
  await watcher.bindTask('fast_idle', {})
  await new Promise((resolve) => setTimeout(resolve, 50))
  assert.equal(events.filter((e) => e.task_id === 'fast_idle').length, 0)
  readOutput = 'fresh fast result'
  const fastEvt = await waitFor(() => events.find((e) => e.task_id === 'fast_idle'))
  assert.equal(fastEvt.status, 'completed')
  assert.equal(fastEvt.summary, 'fresh fast result')

  // Brand-new pane reuse with old createdAt must be rejected until working is seen.
  nowMs = Date.parse('2026-12-31T01:00:00.000Z')
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t1  idle  sess_other  2026-12-31T00:00:00.000Z  2026-12-31T00:00:10.000Z  t'
  await watcher.reserveTask({ task_id: 'new_reused', kind: 'herdr' })
  chatsOutput += '\nhc:t55  done  sess_reused  2026-12-30T12:00:00.000Z  2026-12-30T12:05:00.000Z  old'
  await watcher.bindTask('new_reused', { pane: 'hc:t55' })
  await new Promise((resolve) => setTimeout(resolve, 50))
  assert.equal(events.filter((e) => e.task_id === 'new_reused').length, 0)
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t55  working  sess_fresh  2026-12-31T01:00:01.000Z  2026-12-31T01:00:02.000Z  new'
  await new Promise((resolve) => setTimeout(resolve, 40))
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t55  failed  sess_fresh  2026-12-31T01:00:01.000Z  2026-12-31T01:00:03.000Z  new'
  readOutput = 'crash trace'
  const failEvt = await waitFor(() => events.find((e) => e.task_id === 'new_reused'))
  assert.equal(failEvt.status, 'failed')
  assert.equal(failEvt.summary, 'crash trace')

  // Brand-new pane reporting bare idle before working does not complete.
  await watcher.reserveTask({ task_id: 'new_idle', kind: 'herdr' })
  chatsOutput += '\nhc:t66  idle  sess_66  2026-12-31T01:00:05.000Z  2026-12-31T01:00:05.000Z  starting'
  await watcher.bindTask('new_idle', { pane: 'hc:t66' })
  await new Promise((resolve) => setTimeout(resolve, 50))
  assert.equal(events.filter((e) => e.task_id === 'new_idle').length, 0)
  chatsOutput = 'PANE  STATUS  SESSION  CREATED  UPDATED  TITLE\nhc:t66  cancelled  sess_66  2026-12-31T01:00:05.000Z  2026-12-31T01:00:06.000Z  stopped'
  readOutput = 'user stopped'
  const cancelEvt = await waitFor(() => events.find((e) => e.task_id === 'new_idle'))
  assert.equal(cancelEvt.status, 'cancelled')
})

test('buffered fast replies survive restart, isolate unbound tasks, discard on release, and reject historical replies', async (t) => {
  const dir = await tempDir()
  const statePath = path.join(dir, 'state.json')
  let nowMs = 1_700_000_000_000
  const hooks1 = createHooks()
  const events = []
  const store1 = await new StateStore(statePath).init()
  const watcher1 = new CompletionWatcher({
    store: store1,
    runner: async () => ({ stdout: '' }),
    context: hooks1.context,
    now: () => nowMs,
    eventBufferTtlMs: 60_000,
    publishEvent: async (payload) => { events.push(payload) },
  })
  await watcher1.start()
  try {
    await watcher1.reserveTask({
      task_id: 'fast_a',
      kind: 'thread',
      baseline_message_ids: ['msg_old'],
    })
    await watcher1.reserveTask({ task_id: 'fast_b', kind: 'thread' })
    const didReceive = hooks1.map.get('chat.message.didReceive')
    // Historical timestamp and baseline messageId must be rejected.
    await didReceive({
      threadId: 'thread_a',
      timestamp: nowMs - 5000,
      message: { id: 'msg_ancient', role: 'assistant', text: 'stale reply' },
    }, {})
    await didReceive({
      threadId: 'thread_a',
      timestamp: nowMs + 10,
      message: { id: 'msg_old', role: 'assistant', text: 'baseline reply' },
    }, {})
    // Genuine fast replies arrive before bindTask.
    await didReceive({
      threadId: 'thread_a',
      timestamp: nowMs + 20,
      message: { id: 'msg_fast_a', role: 'assistant', text: 'real fast A' },
    }, {})
    await didReceive({
      threadId: 'thread_b',
      timestamp: nowMs + 25,
      message: { id: 'msg_fast_b', role: 'assistant', text: 'real fast B' },
    }, {})
    assert.equal(events.length, 0)
  } finally {
    await watcher1.dispose()
  }

  // Restart before bindTask: persisted buffer still resolves fast_a and fast_b cleanly.
  const store2 = await new StateStore(statePath).init()
  let statusCheckCalls = 0
  const watcher2 = new CompletionWatcher({
    store: store2,
    runner: async () => ({ stdout: '' }),
    now: () => nowMs + 100,
    eventBufferTtlMs: 60_000,
    publishEvent: async (payload) => { events.push(payload) },
    runStatusCheck: async (task) => {
      statusCheckCalls++
      if (task.task_id === 'status_hist') {
        return { status: 'completed', summary: 'old', messageId: 'm_hist', eventTimestamp: nowMs - 1000 }
      }
      if (task.task_id === 'status_fresh') {
        return { status: 'failed', summary: 'fast status fail', messageId: 'm_fresh', eventTimestamp: nowMs + 150 }
      }
      return null
    },
  })
  t.after(async () => { await watcher2.dispose(); await cleanupDir(dir) })
  await watcher2.start()
  const boundA = await watcher2.bindTask('fast_a', { thread_id: 'thread_a' })
  const boundB = await watcher2.bindTask('fast_b', { thread_id: 'thread_b' })
  assert.equal(boundA.status, 'completed')
  assert.equal(boundA.summary, 'real fast A')
  assert.equal(boundB.status, 'completed')
  assert.equal(boundB.summary, 'real fast B')
  assert.equal(events.length, 2)
  assert.equal((await watcher2.getWatcherHealth()).bufferedEvents, 0)

  // runStatusCheck ignores historical result and accepts fresh result.
  await watcher2.reserveTask({ task_id: 'status_hist', kind: 'thread', thread_id: 'thread_h' })
  assert.equal((await watcher2.bindTask('status_hist', {})).status, 'watching')
  await watcher2.reserveTask({ task_id: 'status_fresh', kind: 'thread', thread_id: 'thread_f' })
  assert.equal((await watcher2.bindTask('status_fresh', {})).status, 'failed')
  assert.equal(statusCheckCalls >= 2, true)
  assert.equal(events.at(-1).task_id, 'status_fresh')
  assert.equal(events.at(-1).status, 'failed')
  // Release clears buffered reply for reserved task without emitting.
  const hooks2 = createHooks()
  const watcher3 = new CompletionWatcher({
    store: store2,
    runner: async () => ({ stdout: '' }),
    context: hooks2.context,
    now: () => nowMs + 200,
    publishEvent: async (payload) => { events.push(payload) },
  })
  await watcher3.start()
  try {
    await watcher3.reserveTask({ task_id: 'released_buf', kind: 'thread', thread_id: 'thread_rel' })
    await hooks2.map.get('chat.message.didReceive')({
      threadId: 'thread_rel',
      timestamp: nowMs + 210,
      message: { id: 'msg_rel', role: 'assistant', text: 'must discard' },
    }, {})
    assert.equal(await watcher3.releaseTask('released_buf'), true)
    assert.equal((await watcher3.getWatcherHealth()).bufferedEvents, 0)
    assert.equal(events.filter((e) => e.task_id === 'released_buf').length, 0)
  } finally {
    await watcher3.dispose()
  }
})

test('CLI poll errors back off exponentially, emit bounded Dot alerts, persist health across restart, and reset on recovery', async (t) => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  let nowMs = 1_700_000_000_000
  const events = []
  const alerts = []
  let failKind = 'throw'
  let runnerCalls = 0
  const runner = async (args) => {
    runnerCalls++
    if (args[0] === 'herdr' && args[1] === 'chats') {
      if (failKind === 'throw') throw new Error('herdr unreachable secret=mysecret')
      if (failKind === 'exit') return { code: 2, stderr: 'bad status Bearer abcdef' }
      return { stdout: 'hc:t90 working' }
    }
    return { stdout: '' }
  }
  const watcher = new CompletionWatcher({
    store,
    runner,
    pollIntervalMs: 25,
    cliBackoffBaseMs: 50,
    cliBackoffMaxMs: 200,
    cliErrorAlertThreshold: 3,
    cliAlertCooldownMs: 1000,
    cliMaxAlertsPerEpisode: 2,
    now: () => nowMs,
    publishEvent: async (payload) => { events.push(payload) },
    onAlert: (alert) => { alerts.push(alert) },
  })
  t.after(async () => { await watcher.dispose(); await cleanupDir(dir) })
  await watcher.start()
  await watcher.registerTask({ task_id: 'cli_watch_1', kind: 'herdr', pane: 'hc:t90' })

  await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors >= 1)
  const h1 = await watcher.getWatcherHealth()
  assert.equal(h1.herdr.nextPollAt, nowMs + 50)
  assert.ok(!h1.herdr.lastError.includes('mysecret'))

  // Advance clock across multiple failures; threshold=3 emits 1st alert, cooldown blocks 4th.
  failKind = 'exit'
  nowMs += 60
  await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors >= 2)
  assert.equal(events.length, 0)
  nowMs += 110
  await waitFor(() => events.length === 1)
  assert.equal(events[0].status, 'watch_error')
  assert.equal(events[0].task_id, 'cli_watch_1')
  assert.ok(!events[0].summary.includes('abcdef'))
  assert.equal(alerts.length, 1)

  nowMs += 250
  await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors >= 4)
  assert.equal(events.length, 1)

  // Past cooldown -> 2nd (final) alert in episode; 6th+ failures stay capped at 2.
  nowMs += 1200
  await waitFor(() => events.length === 2)
  nowMs += 1500
  await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors >= 6)
  nowMs += 1500
  await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors >= 7)
  assert.equal(events.length, 2)
  assert.equal(alerts.length, 2)

  // Recovery resets counters and increments episodeId.
  const prevEpisode = (await watcher.getWatcherHealth()).herdr.episodeId
  failKind = 'ok'
  nowMs += 300
  await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors === 0)
  assert.equal((await watcher.getWatcherHealth()).herdr.episodeId, prevEpisode + 1)
  assert.equal(runnerCalls >= 8, true)
  // Task remained watching throughout CLI outage!
  assert.equal((await watcher.listTasks('cli_watch_1'))[0].status, 'watching')
})

test('herdr restart recovery resumes watching tasks and rejects reused sessionId', async (t) => {
  const dir = await tempDir()
  const statePath = path.join(dir, 'state.json')
  const events = []
  let chatsOutput = 'PANE  STATUS  SESSION  TITLE\nhc:t77  working  sess_77  build'
  let readOutput = 'finished build'
  const runner = async (args) => {
    if (args[0] === 'herdr' && args[1] === 'chats') return { stdout: chatsOutput }
    if (args[0] === 'herdr' && args[1] === 'read') return { stdout: readOutput }
    return { stdout: '' }
  }
  const store1 = await new StateStore(statePath).init()
  const watcher1 = new CompletionWatcher({
    store: store1,
    runner,
    pollIntervalMs: 15,
    publishEvent: async (payload) => { events.push(payload) },
  })
  await watcher1.start()
  try {
    await watcher1.reserveTask({ task_id: 'rec_1', kind: 'herdr', pane: 'hc:t77' })
    await watcher1.bindTask('rec_1', {})
    await waitFor(async () => (await watcher1.listTasks('rec_1'))[0].sawWorking === true)
  } finally {
    await watcher1.dispose()
  }

  // Restart after task already observed working; transitioning to done emits completion.
  const store2 = await new StateStore(statePath).init()
  const watcher2 = new CompletionWatcher({
    store: store2,
    runner,
    pollIntervalMs: 15,
    publishEvent: async (payload) => { events.push(payload) },
  })
  t.after(async () => { await watcher2.dispose(); await cleanupDir(dir) })
  await watcher2.start()
  chatsOutput = 'PANE  STATUS  SESSION  TITLE\nhc:t77  done  sess_77  build'
  const doneEvt = await waitFor(() => events.find((e) => e.task_id === 'rec_1'))
  assert.equal(doneEvt.status, 'completed')
  assert.equal(doneEvt.summary, 'finished build')

  // New task on same pane seeing the exact same finished sessionId must not falsely complete.
  await watcher2.reserveTask({ task_id: 'rec_2', kind: 'herdr', pane: 'hc:t77', captureBaseline: false })
  await watcher2.bindTask('rec_2', {})
  await new Promise((resolve) => setTimeout(resolve, 50))
  assert.equal(events.filter((e) => e.task_id === 'rec_2').length, 0)
  chatsOutput = 'PANE  STATUS  SESSION  TITLE\nhc:t77  working  sess_78  next'
  await new Promise((resolve) => setTimeout(resolve, 40))
  chatsOutput = 'PANE  STATUS  SESSION  TITLE\nhc:t77  done  sess_78  next'
  readOutput = 'second build'
  const nextEvt = await waitFor(() => events.find((e) => e.task_id === 'rec_2'))
  assert.equal(nextEvt.status, 'completed')
  assert.equal(nextEvt.summary, 'second build')
})

test('herdr read failure on completion emits status with bounded error note and cleanSummary redacts key names cleanly', async (t) => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const events = []
  let state = 'working'
  const watcher = new CompletionWatcher({
    store,
    pollIntervalMs: 15,
    runner: async (args) => {
      if (args[0] === 'herdr' && args[1] === 'chats') return { stdout: `hc:t88 ${state}` }
      return { code: 1, stderr: 'pane closed api_key=leak999' }
    },
    publishEvent: async (payload) => { events.push(payload) },
  })
  t.after(async () => { await watcher.dispose(); await cleanupDir(dir) })
  await watcher.start()
  await watcher.registerTask({ task_id: 'read_err_1', kind: 'herdr', pane: 'hc:t88' })
  await new Promise((resolve) => setTimeout(resolve, 40))
  state = 'cancelled'
  const evt = await waitFor(() => events.find((e) => e.task_id === 'read_err_1'))
  assert.equal(evt.status, 'cancelled')
  assert.match(evt.summary, /output read failed/)
  assert.ok(!evt.summary.includes('leak999'))
  assert.match(evt.summary, /api_key=\[redacted\]/)
  assert.equal(cleanSummary('Bearer tok xoxb-123 whsec_abc password=pw'), '[redacted bearer] [redacted slack token] [redacted webhook secret] password=[redacted]')
})

// The host may still be starting. Do not block the provider or rely solely
// on future hooks for a result that was produced while Alma was offline.
test('restart returns before the CLI, retries unavailable and running checks and reports exactly one fresh result', async t => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const events = []
  let calls = 0
  let release
  const blocked = new Promise(resolve => { release = resolve })
  const watcher = new CompletionWatcher({
    store, cliBackoffBaseMs: 12, cliBackoffMaxMs: 30,
    publishEvent: async event => { events.push(event) },
    runStatusCheck: async () => {
      calls++
      if (calls === 1) { await blocked; throw new Error('Alma still starting') }
      if (calls === 2) return { status:'running' }
      return { status:'completed', message_id:'m_fresh', timestamp:new Date().toISOString(), text:'ready' }
    },
  })
  t.after(async () => { release(); await watcher.dispose(); await cleanupDir(dir) })
  await store.transaction(s => {
    s.tasks.recover_me = { task_id:'recover_me', kind:'thread', thread_id:'thread_recover', status:'reserved', reserved_at_ms:Date.now()-1000 }
  })
  let started = false
  const startup = watcher.start().then(() => { started = true })
  await waitFor(() => calls === 1)
  assert.equal(started, true)
  release()
  await startup
  await waitFor(() => events.length === 1)
  await new Promise(r => setTimeout(r,80))
  assert.equal(calls,3)
  assert.equal(events.length,1)
  assert.equal(events[0].summary,'ready')
  assert.equal((await watcher.listTasks('recover_me'))[0].status,'completed')
})

test('a late thread status cannot finish a cancelled watch or a different round', async t => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  let release, started = false
  const gate = new Promise(r => { release = r })
  const events = []
  const watcher = new CompletionWatcher({
    store, publishEvent: async e => { events.push(e) },
    runStatusCheck: async () => { started=true; await gate; return {status:'completed', text:'old round'} },
  })
  t.after(async () => { release(); await watcher.dispose(); await cleanupDir(dir) })
  await watcher.start()
  await watcher.reserveTask({task_id:'round_check',kind:'thread',thread_id:'thread_round'})
  const action = watcher.bindTask('round_check',{})
  await waitFor(() => started)
  await watcher.cancelWatch('round_check')
  await watcher.registerTask({task_id:'round_check',kind:'thread',thread_id:'thread_round',round:2,status:'watching'})
  release()
  await action
  assert.equal(events.length,0)
  assert.equal((await watcher.listTasks('round_check'))[0].status,'watching')
})

test('Herdr restart honors persisted backoff and retires stale alerts without losing completions', async t => {
  const dir = await tempDir()
  const file = path.join(dir, 'state.json')
  const store = await new StateStore(file).init()
  const attempts = []
  const first = new CompletionWatcher({
    store, cliErrorAlertThreshold: 1, cliBackoffBaseMs: 450, retryBaseMs: 60000,
    runner: async () => { throw new Error('offline') },
    publishEvent: async e => { attempts.push(e.status); throw new Error('offline') },
  })
  let second
  t.after(async () => { await first.dispose(); await second?.dispose(); await cleanupDir(dir) })
  await first.start()
  await first.registerTask({ task_id: 'recover_cli', kind: 'herdr', pane: 'hc:t45', status:'watching' })
  await waitFor(async () => (await first.listPendingEvents()).some(e => e.attempts === 1))
  const health = (await first.getWatcherHealth()).herdr
  assert.equal(health.consecutiveErrors, 1)
  assert.deepEqual(attempts, ['watch_error'])
  await first.dispose()
  let firstPoll
  const next = await new StateStore(file).init()
  await next.transaction(s => {
    s.watcherOutbox.real = { task_id: 'another', status: 'pending', outbox_id:'real', next_attempt_at: Date.now()+60000 }
  })
  second = new CompletionWatcher({
    store:next, pollIntervalMs:1000,
    runner:async () => { firstPoll ??= Date.now(); return {stdout:'hc:t45 working'} },
    publishEvent:async e => { attempts.push(e.status) },
  })
  await second.start()
  await waitFor(async () => (await second.getWatcherHealth()).herdr.consecutiveErrors === 0)
  assert.ok(firstPoll >= health.nextPollAt - 5)
  assert.deepEqual((await second.listPendingEvents()).map(e=>e.outbox_id),['real'])
  assert.deepEqual(attempts, ['watch_error'])
  assert.equal((await second.listTasks('recover_cli'))[0].status,'watching')
})

test('all jobs tests clean their temporary directories', async () => {
  assert.equal(tempDirs.size, 0, `leaked temporary directories: ${[...tempDirs].join(', ')}`)
})
