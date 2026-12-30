import test from 'node:test'
import assert from 'node:assert/strict'
import { createAlmaRunner, createAlmaTools } from '../core/alma-cli.mjs'

function memoryStore() {
  const records = new Map()
  return {
    records,
    async findNotifyIdempotency(key, threadId) {
      const record = records.get(key)
      return record?.thread_id === threadId ? record : undefined
    },
    async recordNotifyIdempotency(key, threadId, messageId) {
      records.set(key, { thread_id: threadId, message_id: messageId, createdAt: Date.now() })
    },
  }
}

function hasLoneSurrogate(text) {
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i)
    if (code >= 0xD800 && code <= 0xDBFF) {
      const next = text.charCodeAt(i + 1)
      if (!(next >= 0xDC00 && next <= 0xDFFF)) return true
      i++
    } else if (code >= 0xDC00 && code <= 0xDFFF) return true
  }
  return false
}

test('alma_list_models returns complete provider and model output without fixed truncation', async () => {
  const providersText = `providers:${'p'.repeat(20000)}`
  const modelsText = `models:${'m'.repeat(30000)}`
  const tools = createAlmaTools({
    runner: async (args) => ({ stdout: args[0] === 'providers' ? providersText : modelsText, code: 0 }),
  })
  const result = await tools.alma_list_models()
  assert.equal(result.providers, providersText)
  assert.equal(result.models, modelsText)
})

test('alma_list_threads lists complete JSON with default, bounded and all-thread options', async () => {
  const threads = [{ id: 'thread_fixture', title: 'x'.repeat(20000) }]
  const calls = []
  const tools = createAlmaTools({
    timeoutMs: 200,
    runner: async (args, options) => {
      calls.push([args, options])
      return { stdout: `\n${JSON.stringify(threads)}\n`, code: 0 }
    },
  })
  const expected = { ok: true, mode: 'list', count: 1, threads }
  const project = 'P' + 'x'.repeat(127)
  assert.deepEqual(await tools.alma_list_threads(), expected)
  assert.deepEqual(await tools.alma_list_threads({ limit: 1, all: false, include_cron: false }), expected)
  assert.deepEqual(await tools.alma_list_threads({ limit: 500, project, include_cron: true, timeout_ms: 75 }), expected)
  assert.deepEqual(await tools.alma_list_threads({ all: true, limit: 10, project: 'demo_1-x', include_cron: true }), expected)
  assert.deepEqual(calls, [
    [['threads', '50', '--json'], { timeoutMs: 200 }],
    [['threads', '1', '--json'], { timeoutMs: 200 }],
    [['threads', '500', '--project', project, '--cron', '--json'], { timeoutMs: 75 }],
    [['threads', '--all', '--project', 'demo_1-x', '--cron', '--json'], { timeoutMs: 200 }],
  ])
})

test('alma_list_threads searches trimmed queries and forwards only search options', async () => {
  const threads = [{ id: 'thread_fixture', title: 'Example thread' }]
  const calls = []
  const tools = createAlmaTools({
    runner: async (args, options) => {
      calls.push([args, options])
      return { stdout: JSON.stringify(args[2] === 'sample search' ? threads : []), code: 0 }
    },
  })
  assert.deepEqual(await tools.alma_list_threads({
    query: '  sample search\n', project: 'demo_1-x', sort: 'time', timeout_ms: 85,
    all: true, limit: 1, include_cron: true,
  }), { ok: true, mode: 'search', query: 'sample search', count: 1, threads })
  assert.deepEqual(await tools.alma_list_threads({ query: ' a ', sort: 'relevance' }), {
    ok: true, mode: 'search', query: 'a', count: 0, threads: [],
  })
  const maxQuery = 'x'.repeat(200)
  assert.equal((await tools.alma_list_threads({ query: ` ${maxQuery} ` })).query, maxQuery)
  assert.deepEqual(calls, [
    [['thread', 'search', 'sample search', '--project', 'demo_1-x', '--sort', 'time', '--json'], { timeoutMs: 85 }],
    [['thread', 'search', 'a', '--sort', 'relevance', '--json'], {}],
    [['thread', 'search', maxQuery, '--json'], {}],
  ])
})

test('alma_list_threads rejects invalid parameters and flag-like queries before invoking CLI', async () => {
  const tools = createAlmaTools({ runner: async () => assert.fail('CLI must not run for invalid parameters') })
  for (const [name, values] of Object.entries({
    limit: [0, 501, 1.5, '10', true, null],
    all: ['true', 1, null],
    project: ['', '-demo', 'demo id', 'demo/path', 'x'.repeat(129), 10, null],
    include_cron: ['false', 0, null],
    sort: ['', 'recent', 'TIME', null],
    query: ['', ' \t ', 'x'.repeat(201), 10, null],
    timeout_ms: [0, -1, 1.5, 'invalid'],
  })) {
    for (const value of values) {
      await assert.rejects(tools.alma_list_threads({ [name]: value }), { name: 'TypeError', message: new RegExp(name) })
    }
  }
  for (const query of ['--all', '-x', ' \t--project']) {
    await assert.rejects(tools.alma_list_threads({ query }), { name: 'TypeError', message: /query must not start with/ })
  }
})

test('alma_list_threads reports nonzero exit, malformed JSON and non-array JSON', async () => {
  const call = (result, params) => createAlmaTools({ runner: async () => result }).alma_list_threads(params)
  await assert.rejects(call({ stdout: '[]', stderr: 'thread command failed', code: 2 }), /thread command failed/)
  await assert.rejects(call({ code: 3 }, { query: 'sample' }), /alma exited 3/)
  for (const stdout of ['', 'not-json']) {
    await assert.rejects(call({ stdout }, { query: 'sample' }), /^Error: Alma CLI returned invalid JSON for alma_list_threads$/)
  }
  for (const stdout of ['{}', 'null', '42', '"threads"']) {
    await assert.rejects(call({ stdout }), /did not return a JSON array for alma_list_threads/)
  }
})

test('alma_usage_summary omits activity by default and preserves it on request', async () => {
  const usage = { requests: 2, activityData: [{ date: '2026-01-01', count: 2 }] }
  const calls = []
  const tools = createAlmaTools({
    runner: async (args, options) => {
      calls.push([args, options])
      return { stdout: JSON.stringify(usage), code: 0 }
    },
  })
  const base = {
    ok: true,
    scope: 'local_alma_only',
    note: 'Covers local Alma usage only; ChatGPT Plus/Dot cloud quota is not exposed via official API.',
  }
  const omitted = { ...base, activity_omitted: true, usage: { requests: 2 } }
  assert.deepEqual(await tools.alma_usage_summary(), omitted)
  assert.deepEqual(await tools.alma_usage_summary({ include_activity: false }), omitted)
  assert.deepEqual(await tools.alma_usage_summary({ include_activity: true, timeout_ms: 65 }), { ...base, usage })
  assert.deepEqual(calls, [
    [['usage', '--json'], {}],
    [['usage', '--json'], {}],
    [['usage', '--json'], { timeoutMs: 65 }],
  ])
})

test('alma_usage_summary forwards date filters and grouping without dropping grouped data', async () => {
  const grouped = { rows: [{ requests: 3 }], activityData: [] }
  const calls = []
  const tools = createAlmaTools({
    runner: async (args, options) => {
      calls.push([args, options])
      return { stdout: JSON.stringify(grouped), code: 0 }
    },
  })
  for (const params of [
    { since: '7D', until: '2026-01-08', by: 'day' },
    { since: '2026-01-01', by: 'model' },
    { by: 'provider' },
  ]) {
    const result = await tools.alma_usage_summary(params)
    assert.deepEqual({ since: result.since, until: result.until, by: result.by }, {
      since: params.since, until: params.until, by: params.by,
    })
    assert.equal(result.scope, 'local_alma_only')
    assert.equal(Object.hasOwn(result, 'activity_omitted'), false)
    assert.deepEqual(result.usage, grouped)
  }
  assert.deepEqual(calls, [
    [['usage', '--since', '7D', '--until', '2026-01-08', '--by', 'day', '--json'], {}],
    [['usage', '--since', '2026-01-01', '--by', 'model', '--json'], {}],
    [['usage', '--by', 'provider', '--json'], {}],
  ])
})

test('alma_usage_summary omits only array activityData properties on ungrouped objects', async () => {
  for (const usage of [{ requests: 1 }, { activityData: { count: 2 } }, [{ activityData: [] }], null, 2]) {
    const tools = createAlmaTools({ runner: async () => ({ stdout: JSON.stringify(usage), code: 0 }) })
    const result = await tools.alma_usage_summary()
    assert.equal(Object.hasOwn(result, 'activity_omitted'), false)
    assert.deepEqual(result.usage, usage)
  }
})

test('alma_usage_summary rejects invalid parameters, malformed JSON and nonzero exit', async () => {
  const tools = createAlmaTools({ runner: async () => assert.fail('CLI must not run for invalid parameters') })
  for (const [name, values] of Object.entries({
    since: ['', '7days', '-7d', '10000d', '2026-1-01', ' 7d', 7, null],
    until: ['', '7d', '2026-01-1', '2026/01/08', '--json', null],
    by: ['DAY', '', 'project', null],
    include_activity: ['true', 1, null],
    timeout_ms: [0, -1, 1.5, 'invalid'],
  })) {
    for (const value of values) {
      await assert.rejects(tools.alma_usage_summary({ [name]: value }), { name: 'TypeError', message: new RegExp(name) })
    }
  }
  const malformed = createAlmaTools({ runner: async () => ({ stdout: 'not-json', code: 0 }) })
  await assert.rejects(malformed.alma_usage_summary(), /^Error: Alma CLI returned invalid JSON for alma_usage_summary$/)
  const failed = createAlmaTools({ runner: async () => ({ stdout: '{}', stderr: 'usage command failed', code: 2 }) })
  await assert.rejects(failed.alma_usage_summary(), /usage command failed/)
})

test('alma_thread_read defaults to the most recent page and reports message/char next offsets', async () => {
  const messages = ['msg0', 'msg1', 'msg2', 'msg3']
  const calls = []
  const runner = async (args) => {
    calls.push(args)
    const limit = Number(args[3])
    const offset = Number(args[args.indexOf('--offset') + 1])
    const page = messages.slice(offset, offset + limit)
    return { stdout: `Scope: active-path\nPage offset=${offset}, total=${messages.length}.\n\n${page.join('\n')}\n`, code: 0 }
  }
  const tools = createAlmaTools({ runner })
  const latest = await tools.alma_thread_read({ thread_id: 'thread_abc123', limit: 2 })
  assert.deepEqual(calls.map((args) => args.slice(0, 7)), [
    ['thread', 'messages', 'thread_abc123', '2', '--full', '--offset', '0'],
    ['thread', 'messages', 'thread_abc123', '2', '--full', '--offset', '2'],
  ])
  assert.equal(latest.text, 'msg2\nmsg3')
  assert.equal(latest.scope, 'active-path')
  assert.equal(latest.offset, 2)
  assert.equal(latest.page_offset, 2)
  assert.equal(latest.total, 4)
  assert.equal(latest.next_offset, null)
  assert.equal(latest.next_char_offset, null)
  assert.equal(latest.truncated, false)

  calls.length = 0
  const first = await tools.alma_thread_read({ thread_id: 'thread_abc123', limit: 2, offset: 0 })
  assert.equal(calls.length, 1)
  assert.equal(first.text, 'msg0\nmsg1')
  assert.equal(first.offset, 0)
  assert.equal(first.next_offset, 2)
  const second = await tools.alma_thread_read({ thread_id: 'thread_abc123', limit: 2, offset: first.next_offset })
  assert.equal(second.text, 'msg2\nmsg3')
  assert.equal(second.offset, 2)
  assert.equal(second.next_offset, null)
})

test('alma_thread_read pages characters safely without splitting surrogate pairs', async () => {
  const body = `${'A'.repeat(7999)}😀${'B'.repeat(10)}`
  const runner = async () => ({ stdout: `Scope: active-path\nPage offset=0, total=1.\n\n${body}\n`, code: 0 })
  const tools = createAlmaTools({ runner })
  const one = await tools.alma_thread_read({ thread_id: 'thread_abc123', limit: 1, max_chars: 8000 })
  assert.equal(one.text.length, 7999)
  assert.equal(one.next_char_offset, 7999)
  assert.equal(one.truncated, true)
  const two = await tools.alma_thread_read({ thread_id: 'thread_abc123', limit: 1, char_offset: one.next_char_offset, max_chars: 8000 })
  assert.equal(two.text, `😀${'B'.repeat(10)}`)
  assert.equal(two.next_char_offset, null)
  assert.equal(two.truncated, false)
  assert.equal(one.text + two.text, body)
  assert.equal(hasLoneSurrogate(one.text), false)
  assert.equal(hasLoneSurrogate(two.text), false)

  const emojiOnly = createAlmaTools({ runner: async () => ({ stdout: '😀x', code: 0 }) })
  const tiny = await emojiOnly.alma_thread_read({ thread_id: 'thread_abc123', max_chars: 1 })
  assert.equal(tiny.text, '😀')
  assert.equal(tiny.next_char_offset, 2)

  for (const params of [
    { thread_id: 'thread_abc123', offset: -1 },
    { thread_id: 'thread_abc123', char_offset: -1 },
    { thread_id: 'thread_abc123', max_chars: 0 },
    { thread_id: 'thread_abc123', limit: 101 },
  ]) {
    await assert.rejects(tools.alma_thread_read(params), TypeError)
  }
})

test('alma_thread_search calls messages search with --thread and --json and parses JSON', async () => {
  const calls = []
  const payload = [{ id: 'm1', text: 'needle here' }]
  const tools = createAlmaTools({
    runner: async (args) => {
      calls.push(args)
      return { stdout: JSON.stringify(payload), code: 0 }
    },
  })
  const result = await tools.alma_thread_search({ query: 'needle', thread_id: 'thread_abc123' })
  assert.deepEqual(calls, [['messages', 'search', 'needle', '--thread', 'thread_abc123', '--json']])
  assert.deepEqual(result, { thread_id: 'thread_abc123', query: 'needle', results: payload })
  await assert.rejects(tools.alma_thread_search({ query: 'needle' }), /thread_id/)
  await assert.rejects(tools.alma_thread_search({ thread_id: 'thread_abc123' }), /query/)

  const bad = createAlmaTools({ runner: async () => ({ stdout: 'not json'.repeat(1000), code: 0 }) })
  await assert.rejects(bad.alma_thread_search({ query: 'x', thread_id: 'thread_abc123' }), (error) => {
    assert.match(error.message, /invalid JSON/)
    assert.doesNotMatch(error.message, /not json/)
    return true
  })
})

test('alma_herdr_read pages within available output with next offsets', async () => {
  const output = `start-${'0123456789😀'.repeat(2000)}-end`
  const calls = []
  const tools = createAlmaTools({
    runner: async (args) => {
      calls.push(args)
      return { stdout: output, code: 0 }
    },
  })
  const first = await tools.alma_herdr_read({ pane: 'hc:t42', lines: 50, max_chars: 100 })
  assert.deepEqual(calls[0], ['herdr', 'read', '--pane', 'hc:t42', '--lines', '50'])
  assert.equal(first.text, output.slice(0, 100))
  assert.equal(first.char_offset, 0)
  assert.equal(first.next_char_offset, 100)
  assert.equal(first.next_offset, 100)
  assert.equal(first.total_chars, output.length)
  assert.equal(first.truncated, true)
  const second = await tools.alma_herdr_read({ pane: 'hc:t42', offset: first.next_offset, max_chars: 100 })
  assert.equal(second.text, output.slice(100, 200))
  assert.equal(second.next_offset, 200)

  let assembled = first.text
  let next = first.next_char_offset
  while (next !== null) {
    const page = await tools.alma_herdr_read({ pane: 'hc:t42', char_offset: next, max_chars: 777 })
    assert.equal(hasLoneSurrogate(page.text), false)
    assembled += page.text
    next = page.next_char_offset
  }
  assert.equal(assembled, output)

  const defaults = createAlmaTools({ runner: async () => ({ stdout: 'z'.repeat(20000), code: 0 }) })
  const defaultPage = await defaults.alma_herdr_read({ pane: 'hc:t42' })
  assert.equal(defaultPage.text.length, 16000)
  assert.equal(defaultPage.next_char_offset, 16000)
  await assert.rejects(tools.alma_herdr_read({ pane: 'hc:t42', lines: 0 }), /lines/)
  await assert.rejects(tools.alma_herdr_read({ pane: 'hc:t42', offset: -1 }), /offset/)
  await assert.rejects(tools.alma_herdr_read({ pane: 'hc:t42', max_chars: 0 }), /max_chars/)
})

test('alma_thread_notify splits long notices at UTF-16 boundaries and dedups each part across retries', async () => {
  const text = `${'a'.repeat(7999)}😀${'b'.repeat(5000)}`
  const calls = []
  let failPartTwo = true
  const store = memoryStore()
  const runner = async (args) => {
    calls.push(args)
    const body = args[args.length - 1]
    if (body.startsWith('😀') && failPartTwo) {
      failPartTwo = false
      return { code: 1, stderr: 'temporary failure' }
    }
    return { stdout: `✅ Notice added to thread ${args[2]} (message msg_${calls.length})\n`, code: 0 }
  }
  const tools = createAlmaTools({ runner, store })
  const params = { thread_id: 'thread_abc123', text, idempotency_key: 'long_notice_key' }
  await assert.rejects(tools.alma_thread_notify(params), /Notice part 2\/2 failed/)
  assert.equal(calls.length, 2)
  assert.equal(calls[0][0], 'thread')
  assert.equal(calls[0][1], 'notify')
  assert.equal(calls[0][2], 'thread_abc123')
  assert.equal(calls[0][3], '--no-context')
  assert.equal(calls[0][4], 'a'.repeat(7999))
  assert.equal(calls[1][3], '--no-context')
  assert.equal(calls[1][4], `😀${'b'.repeat(5000)}`)
  assert.ok(calls.every((args) => args[4].length <= 8000))
  assert.equal(hasLoneSurrogate(calls[0][4]), false)
  assert.equal(hasLoneSurrogate(calls[1][4]), false)
  assert.equal(calls[0][4] + calls[1][4], text)
  assert.equal(store.records.has('long_notice_key:part:1'), true)
  assert.equal(store.records.has('long_notice_key:part:2'), false)

  const retried = await tools.alma_thread_notify(params)
  assert.equal(calls.length, 3, 'the already-delivered first part must not be posted again')
  assert.equal(retried.part_count, 2)
  assert.deepEqual(retried.parts.map((part) => part.deduplicated), [true, false])
  assert.equal(retried.deduplicated, false)
  assert.equal(retried.delivery, 'alma_thread_sync')
  assert.equal(retried.message_ids.length, 2)
  assert.equal(store.records.has('long_notice_key:part:2'), true)

  const cached = await tools.alma_thread_notify(params)
  assert.equal(calls.length, 3)
  assert.equal(cached.deduplicated, true)
  assert.deepEqual(cached.parts.map((part) => part.deduplicated), [true, true])

  const noContextCalls = []
  const noContextTools = createAlmaTools({
    runner: async (args) => { noContextCalls.push(args); return { stdout: 'ok', code: 0 } },
  })
  await noContextTools.alma_thread_notify({ thread_id: 'thread_abc123', text: 'x'.repeat(8001), no_context: false })
  assert.equal(noContextCalls.length, 2)
  assert.ok(noContextCalls.every((args) => !args.includes('--no-context')))
  assert.deepEqual(noContextCalls.map((args) => args[3]), ['x'.repeat(8000), 'x'])
})

test('alma_thread_notify accepts explicit valid thread_id without a resolver and validates malformed ids', async () => {
  const calls = []
  const tools = createAlmaTools({ runner: async (args) => { calls.push(args); return { stdout: 'ok', code: 0 } } })
  const result = await tools.alma_thread_notify({ thread_id: 'thread_explicit_1', text: 'hello' })
  assert.equal(result.thread_id, 'thread_explicit_1')
  assert.deepEqual(calls[0], ['thread', 'notify', 'thread_explicit_1', '--no-context', 'hello'])
  for (const threadId of [null, '', 'x', 'bad id', '--no-context', 'x'.repeat(102)]) {
    await assert.rejects(tools.alma_thread_notify({ thread_id: threadId, text: 'hello' }), /Invalid thread_id/)
  }
  assert.equal(calls.length, 1)
  await assert.rejects(tools.alma_thread_notify({ text: 'hello' }), /authorization is not configured/)
})

test('timeouts are configurable, per-call timeout_ms is forwarded, and timeout errors are ambiguous without re-dispatch', async () => {
  let capturedTimeout
  const run = createAlmaRunner({
    env: {},
    timeoutMs: 1234,
    resolveCommand: () => ({ file: 'alma', prefix: [] }),
    execFileImpl: async (file, args, options) => {
      capturedTimeout = options.timeout
      return { stdout: 'ok', stderr: '', code: 0 }
    },
  })
  await run(['providers'])
  assert.equal(capturedTimeout, 1234)
  await run(['providers'], { timeoutMs: 55 })
  assert.equal(capturedTimeout, 55)
  await run(['providers'], { timeout_ms: 66 })
  assert.equal(capturedTimeout, 66)

  const defaultRun = createAlmaRunner({
    env: {},
    resolveCommand: () => ({ file: 'alma', prefix: [] }),
    execFileImpl: async (file, args, options) => {
      capturedTimeout = options.timeout
      return { stdout: 'ok', stderr: '', code: 0 }
    },
  })
  await defaultRun(['providers'])
  assert.notEqual(capturedTimeout, 180000)
  assert.equal(capturedTimeout, 0)

  const timeouts = []
  const tools = createAlmaTools({
    timeoutMs: 500,
    runner: async (args, options) => {
      timeouts.push(options.timeoutMs)
      return { stdout: 'ok', code: 0 }
    },
  })
  await tools.alma_list_workspaces()
  assert.deepEqual(timeouts, [500, 500])
  timeouts.length = 0
  await tools.alma_list_workspaces({ timeout_ms: 42 })
  assert.deepEqual(timeouts, [42, 42])
  await assert.rejects(tools.alma_list_models({ timeout_ms: 0 }), /timeout_ms/)
  await assert.rejects(tools.alma_list_models({ timeout_ms: 1.5 }), /timeout_ms/)

  let dispatches = 0
  const timedOut = Object.assign(new Error('Command failed: timed out'), { code: 'ETIMEDOUT', killed: true, signal: 'SIGTERM' })
  const timeoutTools = createAlmaTools({
    runner: async () => {
      dispatches++
      throw timedOut
    },
  })
  await assert.rejects(timeoutTools.alma_thread_dispatch({ prompt: 'do it' }), (error) => {
    assert.equal(error.code, 'ALMA_CLI_TIMEOUT')
    assert.equal(error.ambiguous, true)
    assert.match(error.message, /ambiguous/i)
    assert.match(error.message, /Do NOT re-dispatch/i)
    return true
  })
  assert.equal(dispatches, 1)

  const store = memoryStore()
  let notifyCalls = 0
  const timeoutNotify = createAlmaTools({
    store,
    runner: async () => {
      notifyCalls++
      throw timedOut
    },
  })
  await assert.rejects(timeoutNotify.alma_thread_notify({ thread_id: 'thread_abc123', text: 'hello', idempotency_key: 'k1' }), /ambiguous/i)
  assert.equal(notifyCalls, 1)
  assert.equal(store.records.size, 0)

  const partialCalls = []
  let partTwoTimedOut = true
  const partialTools = createAlmaTools({
    store,
    runner: async (args) => {
      partialCalls.push(args)
      if (args[args.length - 1].startsWith('b') && partTwoTimedOut) {
        partTwoTimedOut = false
        throw timedOut
      }
      return { stdout: JSON.stringify({ message_id: `m${partialCalls.length}` }), code: 0 }
    },
  })
  const longParams = { thread_id: 'thread_abc123', text: `${'a'.repeat(8000)}${'b'.repeat(10)}`, idempotency_key: 'k2' }
  await assert.rejects(partialTools.alma_thread_notify(longParams), (error) => {
    assert.match(error.message, /part 2\/2 failed/i)
    assert.match(error.message, /ambiguous/i)
    assert.equal(error.ambiguous, true)
    return true
  })
  assert.equal(partialCalls.length, 2)
  assert.equal(store.records.has('k2:part:1'), true)
  assert.equal(store.records.has('k2:part:2'), false)
})

test('CLI failures are not silently truncated', async () => {
  const stderr = `failure:${'e'.repeat(12000)}`
  const tools = createAlmaTools({ runner: async () => ({ code: 1, stderr }) })
  await assert.rejects(tools.alma_herdr_read({ pane: 'hc:t42' }), (error) => {
    assert.ok(error.message.includes(stderr))
    return true
  })
})

test('long notices with concurrent identical idempotency keys post each part once', async () => {
  const calls = []
  const store = memoryStore()
  const tools = createAlmaTools({
    store,
    runner: async (args) => {
      calls.push(args)
      await new Promise((resolve) => setTimeout(resolve, 5))
      return { stdout: JSON.stringify({ message_id: `m${calls.length}` }), code: 0 }
    },
  })
  const params = { thread_id: 'thread_abc123', text: `${'x'.repeat(8000)}${'y'.repeat(10)}`, idempotency_key: 'concurrent_long' }
  const [first, second] = await Promise.all([tools.alma_thread_notify(params), tools.alma_thread_notify(params)])
  assert.equal(calls.length, 2)
  assert.equal(first.deduplicated, false)
  assert.equal(second.deduplicated, true)
  assert.equal(second.parts.length, 2)
  assert.ok(second.parts.every((part) => part.deduplicated))
})

test('pane output over 500 lines supports range search and snapshot checks', async () => {
  let stdout = 'x\n'.repeat(500) + 'target\nextra\n'
  const api = createAlmaTools({ runner: async () => ({ stdout, code: 0 }) })
  const params = { pane:'hc:t1', lines: 502, start_line: 500, end_line: 501, query:'target' }
  const page = await api.alma_herdr_read(params)
  assert.equal(page.text, '501 target\n')
  stdout += 'changed'
  await assert.rejects(api.alma_herdr_read({ ...params, snapshot:page.snapshot }), /Pane changed/)
})
