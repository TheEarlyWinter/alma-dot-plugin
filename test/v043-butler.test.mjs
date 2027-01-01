import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { StateStore } from '../core/state.mjs'
import { CompletionWatcher } from '../core/watcher.mjs'
import { createAlmaRunner, createAlmaTools } from '../core/alma-cli.mjs'
import { ProactiveMessenger } from '../core/proactive.mjs'

const tempDirs = new Set()
async function tempDir() {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'alma-dot-plugin-butler-test-'))
  tempDirs.add(dir)
  return dir
}
async function cleanupDir(dir) {
  tempDirs.delete(dir)
  await fs.rm(dir, { recursive: true, force: true })
}
async function waitFor(predicate, timeoutMs = 3000) {
  const start = Date.now()
  while (Date.now() - start <= timeoutMs) {
    if (await predicate()) return true
    await new Promise((resolve) => setTimeout(resolve, 15))
  }
  return false
}

function fakeWatcher() {
  const registered = []
  return {
    registered,
    async registerTask(task) { registered.push(task) },
    async listTasks() { return registered },
  }
}

// --- 1a. createAlmaRunner stdin forwarding ---------------------------------

test('createAlmaRunner forwards options.stdin as execFile input (UTF-8 stdin semantics)', async () => {
  let captured
  const run = createAlmaRunner({
    platform: 'linux', env: {}, home: '/home/test',
    resolveCommand: () => ({ file: '/usr/bin/alma', prefix: [] }),
    execFileImpl: async (file, args, options) => { captured = { file, args, options }; return { stdout: 'ok', stderr: '' } },
  })
  const prompt = 'long prompt with unicode — 你好 world'
  await run(['thread', 'send', 'thread_123'], { stdin: prompt })
  assert.equal(captured.options.input, prompt)
  assert.equal(captured.options.shell, false)
})

test('createAlmaRunner delivers stdin to a REAL child process byte-for-byte (async execFile ignores options.input)', async () => {
  // Probe child: read all of stdin and echo it verbatim to stdout. Run via
  // the default (non-mocked) runner so the real nodeExecFile path — including
  // the manual child.stdin.end() wiring — is exercised end to end.
  const dir = await tempDir()
  try {
    const probePath = path.join(dir, 'stdin-echo-probe.mjs')
    await fs.writeFile(probePath, "const chunks=[];for await(const c of process.stdin)chunks.push(c);process.stdout.write(Buffer.concat(chunks))\n", 'utf8')
    const run = createAlmaRunner({ resolveCommand: () => ({ file: process.execPath, prefix: [probePath] }) })
    const payload = `${'中文长文本 line one — 你好，世界\n'.repeat(120)}tail:${'x'.repeat(5000)}\n`
    const result = await run(['--ignored-by-probe'], { stdin: payload })
    assert.equal(result.code, 0)
    assert.equal(result.stdout, payload)
    assert.equal(Buffer.byteLength(result.stdout, 'utf8'), Buffer.byteLength(payload, 'utf8'))
  } finally { await cleanupDir(dir) }
})

test('createAlmaRunner leaves exec options unchanged when stdin is omitted', async () => {
  let first
  let second
  const run = createAlmaRunner({
    platform: 'linux', env: {}, home: '/home/test',
    resolveCommand: () => ({ file: '/usr/bin/alma', prefix: [] }),
    execFileImpl: async (file, args, options) => { (first || second) ? second = options : first = options; return { stdout: 'ok', stderr: '' } },
  })
  await run(['providers'])
  await run(['thread', 'send', 'thread_123', 'hi'])
  assert.equal('input' in first, false)
  assert.equal('input' in second, false)
  assert.deepEqual(Object.keys(first).sort(), Object.keys(second).sort())
})

// --- 1b. alma_thread_dispatch stdin strategy --------------------------------

test('alma_thread_dispatch keeps positional args for short prompts and uses stdin for long or flag-named prompts', async () => {
  const watcher = fakeWatcher()
  const calls = []
  const runner = async (args, options) => {
    calls.push({ args, options })
    if (args[0] === 'thread' && args[1] === 'spawn') return { stdout: 'thread mythread_12345\n', code: 0 }
    return { stdout: 'thread mythread_12345\n', code: 0 }
  }
  const tools = createAlmaTools({ runner, watcher })

  // Short prompt: historic argv shape, no stdin.
  await tools.alma_thread_dispatch({ prompt: 'short hello', title: 't', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['thread', 'spawn', 't', 'short hello'])
  assert.equal(calls.at(-1).options?.stdin, undefined)
  await tools.alma_thread_dispatch({ thread_id: 'mythread_12345', prompt: 'short again', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['thread', 'send', 'mythread_12345', 'short again'])
  assert.equal(calls.at(-1).options?.stdin, undefined)

  // Long prompt (>4000): prompt travels via stdin behind `--file -`
  // (verified supported by the official 0.4.3244 CLI bundle's readPrompt).
  const long = 'x'.repeat(5000)
  await tools.alma_thread_dispatch({ thread_id: 'mythread_12345', prompt: long, watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['thread', 'send', 'mythread_12345', '--file', '-'])
  assert.equal(calls.at(-1).options?.stdin, long)
  await tools.alma_thread_dispatch({ prompt: long, title: 'long title', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['thread', 'spawn', 'long title', '--file', '-'])
  assert.equal(calls.at(-1).options?.stdin, long)

  // Prompt that is exactly a known flag name: stdin reads fd 0 directly and
  // never re-parses argv flags, so the raw prompt goes through verbatim —
  // no synthetic leading-space guard on the stdin path.
  await tools.alma_thread_dispatch({ thread_id: 'mythread_12345', prompt: '--model', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['thread', 'send', 'mythread_12345', '--file', '-'])
  assert.equal(calls.at(-1).options?.stdin, '--model')
})

test('alma_herdr_dispatch/send guard flag-named tasks without a -- separator and keep normal tasks intact', async () => {
  const watcher = fakeWatcher()
  const calls = []
  const runner = async (args, options) => {
    calls.push({ args, options })
    if (args[0] === 'herdr' && args[1] === 'new') return { stdout: 'created pane hc:t42\n', code: 0 }
    return { stdout: 'raw\n', code: 0 }
  }
  const tools = createAlmaTools({ runner, watcher })

  await tools.alma_herdr_send({ pane: 'hc:t42', task: '--workspace', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['herdr', 'send', '--pane', 'hc:t42', ' --workspace'])
  assert.ok(!calls.at(-1).args.includes('--'))

  await tools.alma_herdr_send({ pane: 'hc:t42', task: 'normal task text', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['herdr', 'send', '--pane', 'hc:t42', 'normal task text'])

  await tools.alma_herdr_dispatch({ cwd: 'C:/work', agent: 'opencode', task: '--title', title: 'safe', watch_completion: true })
  const dispatched = calls.at(-1).args
  assert.equal(dispatched.at(-1), ' --title')
  assert.ok(!dispatched.includes('--'))
})

test('flag-named titles are guarded on herdr new and thread spawn (incl. switch flags)', async () => {
  const watcher = fakeWatcher()
  const calls = []
  const runner = async (args, options) => {
    calls.push({ args, options })
    if (args[0] === 'herdr' && args[1] === 'new') return { stdout: 'created pane hc:t42\n', code: 0 }
    if (args[0] === 'thread' && args[1] === 'spawn') return { stdout: 'thread mythread_12345\n', code: 0 }
    return { stdout: 'raw\n', code: 0 }
  }
  const tools = createAlmaTools({ runner, watcher })

  // herdr new: switch-flag tasks are guarded, and so is a flag-named title value.
  await tools.alma_herdr_dispatch({ cwd: 'C:/work', agent: 'opencode', task: '--no-group', title: 'safe', watch_completion: true })
  assert.equal(calls.at(-1).args.at(-1), ' --no-group')
  await tools.alma_herdr_dispatch({ cwd: 'C:/work', agent: 'opencode', task: '--new-workspace', title: 'safe', watch_completion: true })
  assert.equal(calls.at(-1).args.at(-1), ' --new-workspace')
  await tools.alma_herdr_dispatch({ cwd: 'C:/work', agent: 'opencode', task: 'do work', title: '--title', watch_completion: true })
  const titleIdx = calls.at(-1).args.indexOf('--title')
  assert.equal(calls.at(-1).args[titleIdx + 1], ' --title')

  // thread spawn: default title derived from a flag-named prompt must be
  // guarded too, otherwise the host errors '--model needs a value'.
  await tools.alma_thread_dispatch({ prompt: '--model', watch_completion: true })
  assert.deepEqual(calls.at(-1).args, ['thread', 'spawn', ' --model', '--file', '-'])
  assert.equal(calls.at(-1).options?.stdin, '--model')
})

// --- 2. ProactiveMessenger direct HTTP + idempotency ------------------------

test('ProactiveMessenger direct HTTP honors idempotency_key via the shared store and drops naturalAssistant', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    const fetches = []
    let cliCalls = 0
    const messenger = new ProactiveMessenger({
      almaNotify: async () => { cliCalls++; throw new Error('CLI must not be used') },
      resolveDefaultThread: async () => 'thread_direct1',
      almaApiBase: 'http://127.0.0.1:23001',
      fetchImpl: async (url, options) => {
        fetches.push({ url: String(url), options })
        return { ok: true, status: 200, json: async () => ({ ok: true, messageId: 'msg_direct_1' }) }
      },
      store,
    })
    const first = await messenger.sendMessage({
      text: 'hello direct',
      thread_id: 'thread_direct1',
      idempotency_key: 'direct-key-1',
      preferDirectHttp: true,
    })
    assert.equal(first.delivery, 'alma_http_notify')
    assert.equal(first.message_id, 'msg_direct_1')
    assert.equal(first.deduplicated, false)
    assert.equal(cliCalls, 0)
    assert.equal(fetches.length, 1)
    const body = JSON.parse(fetches[0].options.body)
    assert.equal(body.text, 'hello direct')
    assert.ok(!('naturalAssistant' in body))
    assert.equal(body.alert, 'unread')

    // Same key again: deduplicated from the store, no second HTTP post.
    const second = await messenger.sendMessage({
      text: 'hello direct',
      thread_id: 'thread_direct1',
      idempotency_key: 'direct-key-1',
      preferDirectHttp: true,
    })
    assert.equal(second.deduplicated, true)
    assert.equal(second.message_id, 'msg_direct_1')
    assert.equal(fetches.length, 1)
    assert.equal(cliCalls, 0)

    // alert:'notify' maps straight through.
    await messenger.sendMessage({
      text: 'ping',
      thread_id: 'thread_direct1',
      alert: 'notify',
      preferDirectHttp: true,
    })
    assert.equal(JSON.parse(fetches.at(-1).options.body).alert, 'notify')
  } finally { await cleanupDir(dir) }
})

test('ProactiveMessenger rejects malformed idempotency_key with TypeError before any traffic', async () => {
  let fetches = 0
  let cliCalls = 0
  const messenger = new ProactiveMessenger({
    almaNotify: async () => { cliCalls++; return { ok: true } },
    resolveDefaultThread: async () => 'thread_direct1',
    almaApiBase: 'http://127.0.0.1:23001',
    fetchImpl: async () => { fetches++; return { ok: true, status: 200, json: async () => ({ ok: true }) } },
  })
  for (const bad of ['', 'not a key', 'x'.repeat(129), null, 123]) {
    await assert.rejects(
      messenger.sendMessage({ text: 'report', thread_id: 'thread_direct1', idempotency_key: bad, preferDirectHttp: true }),
      (error) => error instanceof TypeError && /Invalid idempotency_key/.test(error.message),
    )
  }
  assert.equal(fetches, 0)
  assert.equal(cliCalls, 0)
})

test('ProactiveMessenger falls back to CLI when direct HTTP is unavailable or body exceeds 8000', async () => {
  const cliSeen = []
  const messenger = new ProactiveMessenger({
    almaNotify: async (args) => { cliSeen.push(args); return { ok: true, thread_id: args.thread_id, message_id: 'msg_cli', deduplicated: false, delivery: 'alma_thread_sync' } },
    resolveDefaultThread: async () => 'thread_direct1',
    almaApiBase: 'http://127.0.0.1:23001',
    fetchImpl: async () => ({ ok: false, status: 500, json: async () => null }),
  })
  const fellBack = await messenger.sendMessage({ text: 'hi', thread_id: 'thread_direct1', preferDirectHttp: true })
  assert.equal(fellBack.delivery, 'alma_thread_sync')
  assert.equal(cliSeen.length, 1)

  const long = 'y'.repeat(8100)
  const longResult = await messenger.sendMessage({ text: long, thread_id: 'thread_direct1', preferDirectHttp: true })
  assert.equal(longResult.delivery, 'alma_thread_sync')
  assert.equal(cliSeen.length, 2)
  assert.equal(cliSeen[1].text, long)
})

test('ProactiveMessenger queues on direct 409 and records idempotency only after successful replay', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    let busy = true
    let posts = 0
    const messenger = new ProactiveMessenger({
      almaNotify: async () => { throw new Error('CLI fallback must not run') },
      resolveDefaultThread: async () => 'thread_busy1',
      almaApiBase: 'http://127.0.0.1:23001',
      fetchImpl: async () => {
        posts++
        if (busy) return { ok: false, status: 409, json: async () => null }
        return { ok: true, status: 200, json: async () => ({ ok: true, messageId: 'msg_replay' }) }
      },
      store,
    })
    const queued = await messenger.sendMessage({
      text: 'queued report',
      thread_id: 'thread_busy1',
      idempotency_key: 'busy-key-1',
      preferDirectHttp: true,
    })
    assert.equal(queued.queued, true)
    assert.equal(messenger.queuedCount(), 1)
    assert.equal(await store.findNotifyIdempotency('busy-key-1', 'thread_busy1'), undefined)

    busy = false
    await messenger.flushQueue('thread_busy1')
    assert.equal(messenger.queuedCount(), 0)
    const record = await store.findNotifyIdempotency('busy-key-1', 'thread_busy1')
    assert.ok(record)
    assert.equal(record.message_id, 'msg_replay')

    // Re-sending the same key now dedupes without another POST.
    const postsBefore = posts
    const again = await messenger.sendMessage({
      text: 'queued report',
      thread_id: 'thread_busy1',
      idempotency_key: 'busy-key-1',
      preferDirectHttp: true,
    })
    assert.equal(again.deduplicated, true)
    assert.equal(posts, postsBefore)
  } finally { await cleanupDir(dir) }
})

test('ProactiveMessenger preserves alert notify through 409 queue replay and records idempotency only after success', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    let busy = true
    const bodies = []
    const messenger = new ProactiveMessenger({
      almaNotify: async () => { throw new Error('CLI fallback must not run') },
      resolveDefaultThread: async () => 'thread_busy2',
      almaApiBase: 'http://127.0.0.1:23001',
      fetchImpl: async (url, options) => {
        bodies.push(JSON.parse(options.body))
        if (busy) return { ok: false, status: 409, json: async () => null }
        return { ok: true, status: 200, json: async () => ({ ok: true, messageId: 'msg_notify_replay' }) }
      },
      store,
    })
    const queued = await messenger.sendMessage({
      text: 'notify me later',
      thread_id: 'thread_busy2',
      alert: 'notify',
      idempotency_key: 'busy-key-2',
      preferDirectHttp: true,
    })
    assert.equal(queued.queued, true)
    assert.equal(await store.findNotifyIdempotency('busy-key-2', 'thread_busy2'), undefined)

    busy = false
    await messenger.flushQueue('thread_busy2')
    assert.equal(messenger.queuedCount(), 0)
    assert.equal(bodies.at(-1).alert, 'notify')
    const record = await store.findNotifyIdempotency('busy-key-2', 'thread_busy2')
    assert.ok(record)
    assert.equal(record.message_id, 'msg_notify_replay')
  } finally { await cleanupDir(dir) }
})

test('ProactiveMessenger concurrent same-key sends share one in-flight HTTP post', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    let posts = 0
    const messenger = new ProactiveMessenger({
      almaNotify: async () => { throw new Error('CLI fallback must not run') },
      resolveDefaultThread: async () => 'thread_conc1',
      almaApiBase: 'http://127.0.0.1:23001',
      fetchImpl: async () => {
        posts++
        await new Promise((resolve) => setTimeout(resolve, 30))
        return { ok: true, status: 200, json: async () => ({ ok: true, messageId: 'msg_conc' }) }
      },
      store,
    })
    const params = { text: 'concurrent report', thread_id: 'thread_conc1', idempotency_key: 'conc-key-1', preferDirectHttp: true }
    const [first, second] = await Promise.all([messenger.sendMessage(params), messenger.sendMessage(params)])
    assert.equal(posts, 1)
    assert.equal(first.message_id, 'msg_conc')
    assert.equal(second.message_id, 'msg_conc')
    assert.equal(first.deduplicated, false)
    assert.equal(second.deduplicated, true)
  } finally { await cleanupDir(dir) }
})

test('a 48s turn retains its queued notice and idle bypasses backoff, with bounded expiry', async () => {
  let now = 0
  let busy = true
  let attempts = 0
  const messenger = new ProactiveMessenger({
    now: () => now,
    almaNotify: async () => assert.fail('unexpected CLI fallback'),
    fetchImpl: async () => {
      attempts++
      if (busy) return { status: 409 }
      return { status: 200, ok: true, json: async () => ({ ok: true, messageId: 'late' }) }
    },
  })
  const args = { thread_id: 'thread_slow', text: 'slow report', idempotency_key: 'slow-key', preferDirectHttp: true }
  try {
    await messenger.sendMessage(args)
    await messenger.sendMessage(args)
    assert.equal(messenger.queuedCount(), 1)
    for (now = 2000; now <= 48000; now += 2000) await messenger.flushQueue()
    assert.equal(attempts, 17)
    assert.equal(messenger.queuedCount(), 1)
    busy = false
    await messenger.flushQueue(args.thread_id)
    assert.equal(attempts, 18)
    assert.equal(messenger.queuedCount(), 0)
    busy = true
    await messenger.sendMessage({ ...args, idempotency_key: 'expire-key' })
    now += 30 * 60_000
    await messenger.flushQueue()
    assert.equal(messenger.queuedCount(), 0)
    assert.equal(attempts, 19)
  } finally {
    messenger.dispose()
  }
})

test('busy queue replay and a concurrent retry share the same keyed delivery', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  let posts = 0
  let markStarted, unblock
  const started = new Promise(resolve => { markStarted = resolve })
  const release = new Promise(resolve => { unblock = resolve })
  const messenger = new ProactiveMessenger({
    store,
    almaNotify: async () => assert.fail('unexpected CLI fallback'),
    fetchImpl: async () => {
      if (++posts === 1) return { status: 409 }
      markStarted()
      await release
      return { status: 200, ok: true, json: async () => ({ ok: true, messageId: 'replayed' }) }
    },
  })
  try {
    const args = { thread_id: 'thread_race', text: 'one report', idempotency_key: 'race-key', preferDirectHttp: true }
    assert.equal((await messenger.sendMessage(args)).queued, true)
    const replay = messenger.flushQueue()
    await started
    const retry = messenger.sendMessage(args)
    unblock()
    const [, receipt] = await Promise.all([replay, retry])
    assert.equal(posts, 2, 'one busy attempt plus exactly one accepted delivery')
    assert.equal(receipt.deduplicated, true)
    assert.equal(receipt.message_id, 'replayed')
    assert.equal(messenger.queuedCount(), 0)
  } finally {
    unblock()
    messenger.dispose()
    await cleanupDir(dir)
  }
})

// --- 3. Watcher identityUnknown third state ---------------------------------

function watcherWithParseStatus({ store, calls, parseStatus }) {
  return new CompletionWatcher({
    store,
    runner: async (args) => {
      calls.push(args)
      if (args[0] === 'herdr' && args[1] === 'chats') return { stdout: 'chats', code: 0, stderr: '' }
      if (args[0] === 'herdr' && args[1] === 'read') return { stdout: 'tail output', code: 0, stderr: '' }
      return { stdout: '', code: 0, stderr: '' }
    },
    publishEvent: async () => {},
    parseStatus,
    pollIntervalMs: 15,
  })
}

test('watcher treats missing sessionId as identityUnknown: no completion, no error, counter increments then clears', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    const calls = []
    const events = []
    let sessionId = null
    const watcher = new CompletionWatcher({
      store,
      runner: async (args) => {
        calls.push(args)
        if (args[0] === 'herdr' && args[1] === 'chats') return { stdout: 'chats', code: 0, stderr: '' }
        if (args[0] === 'herdr' && args[1] === 'read') return { stdout: 'tail output', code: 0, stderr: '' }
        return { stdout: '', code: 0, stderr: '' }
      },
      publishEvent: async (event) => { events.push(event) },
      pollIntervalMs: 15,
      parseStatus: () => ({ status: 'done', sessionId, pid: null, createdAtMs: null, updatedAtMs: null }),
    })
    await watcher.start()
    try {
      await watcher.registerTask({ task_id: 'butler_task_1', kind: 'herdr', pane: 'hc:t1', round: 1, status: 'watching' })
      // registerTask only seeds sawWorking on a same-round re-register, so
      // simulate a working→done arc explicitly.
      await watcher.registerTask({
        task_id: 'butler_task_1', kind: 'herdr', pane: 'hc:t1', round: 1, status: 'watching',
        paneSessionId: 'sess_expected_1',
      })
      await store.transaction((state) => {
        const rec = state.tasks['butler_task_1']
        if (rec) { rec.sawWorking = true; rec.lastObservedStatus = 'working'; rec.paneSessionId = 'sess_expected_1' }
      })
      assert.ok(await waitFor(async () => {
        const health = await watcher.getWatcherHealth()
        return health.herdr.identityUnavailable >= 1
      }))
      const tasks = await watcher.listTasks('butler_task_1')
      assert.equal(events.filter((e) => e.task_id === 'butler_task_1').length, 0)
      const healthNow = await watcher.getWatcherHealth()
      assert.equal(healthNow.herdr.consecutiveErrors, 0)
      assert.equal(events.filter((e) => e.status === 'watch_error').length, 0)

      // Identity recovers: the known session id clears the counter and completes.
      // Wait for the counter itself to clear, then allow the completion event
      // (delivered via the outbox) to land before asserting on it.
      sessionId = 'sess_expected_1'
      assert.ok(await waitFor(async () => (await watcher.getWatcherHealth()).herdr.identityUnavailable === 0))
      assert.ok(await waitFor(async () => events.some((e) => e.task_id === 'butler_task_1' && e.status === 'completed')))
      const healthAfter = await watcher.getWatcherHealth()
      assert.equal(healthAfter.herdr.identityUnavailable, 0)
    } finally { await watcher.dispose() }
  } finally { await cleanupDir(dir) }
})

test('watcher still errors and alerts on a confirmed session mismatch (reuse)', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    const calls = []
    const events = []
    const watcher = watcherWithParseStatus({
      store,
      calls,
      parseStatus: () => ({ status: 'done', sessionId: 'sess_OTHER_999', pid: null, createdAtMs: null, updatedAtMs: null }),
    })
    watcher.publishEvent = async (event) => { events.push(event) }
    await watcher.start()
    try {
      await watcher.registerTask({
        task_id: 'butler_task_2', kind: 'herdr', pane: 'hc:t2', round: 1, status: 'watching',
        paneSessionId: 'sess_expected_2', sawWorking: true, lastObservedStatus: 'working',
      })
      assert.ok(await waitFor(async () => Number((await watcher.getWatcherHealth()).herdr.consecutiveErrors) >= 1))
      const tasks = await watcher.listTasks('butler_task_2')
      assert.equal(tasks[0].status, 'watching')
      assert.equal(events.filter((e) => e.task_id === 'butler_task_2' && e.status === 'completed').length, 0)
      const health = await watcher.getWatcherHealth()
      assert.equal(health.herdr.identityUnavailable, 0)
    } finally { await watcher.dispose() }
  } finally { await cleanupDir(dir) }
})

test('watcher counts unknown identities even when another pane has been reused', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  const watcher = watcherWithParseStatus({
    store, calls: [],
    parseStatus: (_, pane) => ({ status: 'working', sessionId: pane === 'hc:old' ? 'reused' : null }),
  })
  try {
    await store.transaction(state => {
      for (const id of ['old', 'unknown']) {
        state.tasks[id] = { task_id: id, kind: 'herdr', pane: 'hc:' + id, round: 1,
          status: 'watching', paneSessionId: 'expected_' + id }
      }
    })
    await watcher.start()
    assert.ok(await waitFor(async () => (await watcher.getWatcherHealth()).herdr.consecutiveErrors > 0))
    assert.equal((await watcher.getWatcherHealth()).herdr.identityUnavailable, 1)
  } finally {
    await watcher.dispose()
    await cleanupDir(dir)
  }
})

test('watcher identityUnavailable is a per-round gauge: mixed known+unknown round, then full cancel clears', async () => {
  const dir = await tempDir()
  const store = await new StateStore(path.join(dir, 'state.json')).init()
  try {
    const calls = []
    const events = []
    const watcher = watcherWithParseStatus({
      store,
      calls,
      parseStatus: (output, pane) => pane === 'hc:known'
        ? { status: 'working', sessionId: 'sess_known_1', pid: null, createdAtMs: null, updatedAtMs: null }
        : { status: 'done', sessionId: null, pid: null, createdAtMs: null, updatedAtMs: null },
    })
    watcher.publishEvent = async (event) => { events.push(event) }
    await watcher.start()
    try {
      await watcher.registerTask({ task_id: 'butler_task_known', kind: 'herdr', pane: 'hc:known', round: 1, status: 'watching' })
      await watcher.registerTask({ task_id: 'butler_task_unknown', kind: 'herdr', pane: 'hc:unknown', round: 1, status: 'watching' })
      await store.transaction((state) => {
        const known = state.tasks['butler_task_known']
        if (known) known.paneSessionId = 'sess_known_1'
        const unknown = state.tasks['butler_task_unknown']
        if (unknown) { unknown.paneSessionId = 'sess_missing_1'; unknown.sawWorking = true; unknown.lastObservedStatus = 'working' }
      })
      // Mixed round (one known sessionId + one missing): the gauge shows this
      // round's unknown count (1) — not 0 (clear must not win), not cumulative.
      assert.ok(await waitFor(async () => (await watcher.getWatcherHealth()).herdr.identityUnavailable === 1))
      assert.equal(events.filter((e) => e.status === 'watch_error').length, 0)
      assert.equal(events.filter((e) => e.task_id === 'butler_task_unknown' && e.status === 'completed').length, 0)

      // Cancel everything: with no watching panes left the gauge must clear
      // instead of lingering at its last value. The regular poll loop drives
      // the zero-task poll (same path a cancelled watcher takes in prod).
      await watcher.cancelWatch('butler_task_known')
      await watcher.cancelWatch('butler_task_unknown')
      assert.ok(await waitFor(async () => (await watcher.getWatcherHealth()).herdr.identityUnavailable === 0))
    } finally { await watcher.dispose() }
  } finally { await cleanupDir(dir) }
})

test('all butler tests clean their temporary directories', async () => {
  assert.equal(tempDirs.size, 0, `leaked temporary directories: ${[...tempDirs].join(', ')}`)
})
