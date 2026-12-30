import test from 'node:test'
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { createAttachments } from '../core/attachments.mjs'

const PNG = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.from('fake-png-payload')])
const JPEG = Buffer.concat([Buffer.from([0xff, 0xd8, 0xff, 0xe0]), Buffer.from('fake-jpeg-data')])
const GIF = Buffer.from('GIF89afake-gif-data')
const PDF = Buffer.from('%PDF-1.7 fake-pdf-body')
const ZIP = Buffer.concat([Buffer.from([0x50, 0x4b, 0x03, 0x04]), Buffer.from('fake-zip')])
const TEXT = Buffer.from('hello attachment world')

const dataUrl = (mime, buf) => `data:${mime};base64,${buf.toString('base64')}`
const imagePart = (mime, buf) => ({ type: 'image_url', image_url: { url: dataUrl(mime, buf) } })
const userMsg = (content) => ({ role: 'user', content })
const sha256 = (buf) => crypto.createHash('sha256').update(buf).digest('hex')

const publicLookup = async (hostname) => {
  if (hostname === 'private.example.test') return [{ address: '10.0.0.9', family: 4 }]
  if (hostname === 'fakeip.example.test') return [{ address: '198.18.0.105', family: 4 }]
  if (hostname === 'mixed.example.test') return [{ address: '93.184.216.34', family: 4 }, { address: '192.168.1.1', family: 4 }]
  if (hostname === 'mixed-fakeip.example.test') return [{ address: '198.18.0.105', family: 4 }, { address: '10.0.0.9', family: 4 }]
  return [{ address: '93.184.216.34', family: 4 }]
}

async function stagingEntries(staging) {
  try { return await fs.readdir(staging) } catch { return [] }
}
async function assertNoStagingResidue(staging) {
  const entries = await stagingEntries(staging)
  assert.deepEqual(entries.filter((e) => /^req-[a-f0-9]{32}$/.test(e) || /^send-[a-f0-9]{18}$/.test(e)), [])
}

function makeFetch(handler) {
  const calls = []
  const fetchImpl = async (url, options) => {
    calls.push({ url: String(url), options })
    return handler(String(url), options, calls.length)
  }
  return { fetchImpl, calls }
}
function fakeResponse({ status = 200, headers = {}, chunks = [], arrayBufferOnly = false } = {}) {
  const body = (async function* () { for (const chunk of chunks) yield chunk })()
  return {
    status,
    headers: new Headers(headers),
    ...(arrayBufferOnly ? { body: null, arrayBuffer: async () => { const b = Buffer.concat(chunks); return b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) } } : { body }),
  }
}

async function makeAttachments(t, options = {}) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'alma-attachments-test-'))
  const staging = path.join(dir, 'stage')
  t.after(async () => { await fs.rm(dir, { recursive: true, force: true }) })
  const runnerCalls = []
  const runnerMeta = []
  const runner = options.runner || (async (args) => {
    runnerCalls.push([...args])
    let exists = false; let size = null
    try { const stat = await fs.stat(args[4]); exists = stat.isFile(); size = stat.size } catch { /* recorded below */ }
    runnerMeta.push({ exists, size })
    return { stdout: 'ok', code: 0 }
  })
  const fetchImpl = options.useNative ? undefined : (options.fetchImpl || (async () => { throw new Error('unexpected real fetch') }))
  const att = createAttachments({
    runner,
    dir: staging,
    fetchImpl,
    ...(options.httpsImpl ? { httpsImpl: options.httpsImpl } : {}),
    lookup: options.lookup ?? publicLookup,
    ...options.limits,
    ...(options.now ? { now: options.now } : {}),
  })
  return { att, dir, staging, runnerCalls, runnerMeta }
}

// A second attachments instance over an existing staging dir, as a
// restarted process would create. The originating test owns cleanup.
function secondInstance(staging, options = {}) {
  return createAttachments({
    runner: options.runner || (async () => ({ stdout: 'ok', code: 0 })),
    dir: staging,
    fetchImpl: options.fetchImpl || (async () => { throw new Error('unexpected real fetch') }),
    lookup: options.lookup ?? publicLookup,
    ...(options.limits || {}),
    ...(options.now ? { now: options.now } : {}),
  })
}
function bucketNameFor(requestId) {
  return `req-${crypto.createHash('sha256').update(requestId).digest('hex').slice(0, 32)}`
}
async function waitForCondition(predicate, timeoutMs = 2000) {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return true
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  return false
}

test('prepareAttachments stages an image_url data URL and returns path/base64-free metadata; read returns MCP image content', async (t) => {
  const { att, staging } = await makeAttachments(t)
  const result = await att.prepareAttachments({
    requestId: 'req_img_1',
    threadId: 'thread_123456',
    messages: [
      { role: 'system', content: 'ignore me' },
      userMsg([{ type: 'text', text: 'look' }, imagePart('image/png', PNG)]),
    ],
  })
  assert.equal(result.request_id, 'req_img_1')
  assert.equal(result.thread_id, 'thread_123456')
  assert.equal(result.attachments.length, 1)
  const meta = result.attachments[0]
  assert.deepEqual(Object.keys(meta).sort(), ['attachment_id', 'file_name', 'kind', 'mime_type', 'sha256', 'size_bytes'])
  assert.match(meta.attachment_id, /^att_[A-Za-z0-9_-]{8,64}$/)
  assert.equal(meta.kind, 'image')
  assert.equal(meta.mime_type, 'image/png')
  assert.equal(meta.file_name, 'image-1.png')
  assert.equal(meta.size_bytes, PNG.length)
  assert.equal(meta.sha256, sha256(PNG))
  const serialized = JSON.stringify(result)
  assert.ok(!serialized.includes(PNG.toString('base64')), 'metadata must not contain base64')
  assert.ok(!serialized.includes(staging), 'metadata must not contain the local staging path')
  assert.ok(!serialized.includes('data:image'), 'metadata must not contain the data URL')
  // The bytes really are staged on disk (under a namespaced bucket).
  const buckets = (await stagingEntries(staging)).filter((e) => e.startsWith('req-'))
  assert.equal(buckets.length, 1)
  const stagedFiles = (await fs.readdir(path.join(staging, buckets[0]))).filter((f) => f !== 'meta.json')
  assert.equal(stagedFiles.length, 1)
  assert.equal((await fs.stat(path.join(staging, buckets[0], stagedFiles[0]))).size, PNG.length)
  // Persisted metadata carries only safe fields: no path, no base64.
  const metaText = await fs.readFile(path.join(staging, buckets[0], 'meta.json'), 'utf8')
  assert.ok(!metaText.includes(staging))
  assert.ok(!metaText.includes(PNG.toString('base64')))
  const persisted = JSON.parse(metaText)
  assert.equal(persisted.request_id, 'req_img_1')
  assert.equal(persisted.attachments[0].attachment_id, meta.attachment_id)
  assert.match(persisted.attachments[0].disk_name, /^att_[A-Za-z0-9_-]+\.png$/)

  const read = await att.read({ request_id: 'req_img_1', attachment_id: meta.attachment_id })
  assert.equal(read.complete, true)
  assert.equal(read.next_offset, null)
  assert.equal(read.content.length, 1)
  assert.equal(read.content[0].type, 'image')
  assert.equal(read.content[0].mimeType, 'image/png')
  assert.deepEqual(Buffer.from(read.content[0].data, 'base64'), PNG)
  assert.ok(!JSON.stringify({ ...read, content: undefined }).includes(staging))
})

test('prepareAttachments stages file parts with sanitized names; read pages chunked file content', async (t) => {
  const { att } = await makeAttachments(t)
  const result = await att.prepareAttachments({
    requestId: 'req_file_1',
    messages: [userMsg([
      { type: 'file', file: { filename: '../../evil/report.txt', mime_type: 'text/plain', file_data: dataUrl('text/plain', TEXT) } },
    ])],
  })
  const meta = result.attachments[0]
  assert.equal(meta.kind, 'file')
  assert.equal(meta.mime_type, 'text/plain')
  assert.equal(meta.file_name, 'report.txt')
  assert.ok(!/[\\/]/.test(meta.file_name))

  const chunks = []
  let offset = 0
  for (let guard = 0; guard < 20; guard++) {
    const page = await att.read({ request_id: 'req_file_1', attachment_id: meta.attachment_id, offset, limit: 5 })
    assert.equal(page.offset, offset)
    assert.equal(page.content[0].type, 'text')
    const envelope = JSON.parse(page.content[0].text)
    assert.equal(envelope.attachment_id, meta.attachment_id)
    assert.equal(envelope.data_base64, page.data_base64)
    chunks.push(Buffer.from(page.data_base64, 'base64'))
    if (page.complete) { assert.equal(page.next_offset, null); break }
    offset = page.next_offset
    assert.ok(offset > 0)
  }
  assert.deepEqual(Buffer.concat(chunks), TEXT)

  const eof = await att.read({ request_id: 'req_file_1', attachment_id: meta.attachment_id, offset: TEXT.length, limit: 5 })
  assert.equal(eof.bytes_read, 0)
  assert.equal(eof.complete, true)
  assert.equal(eof.next_offset, null)
})

test('only the current (last) user message contributes attachments, in order', async (t) => {
  const { att } = await makeAttachments(t)
  const none = await att.prepareAttachments({
    requestId: 'req_last_1',
    messages: [userMsg([imagePart('image/png', PNG)]), userMsg('just text now')],
  })
  assert.deepEqual(none.attachments, [])

  const result = await att.prepareAttachments({
    requestId: 'req_last_2',
    messages: [
      userMsg([imagePart('image/png', PNG)]),
      { role: 'assistant', content: [imagePart('image/gif', GIF)] },
      userMsg([
        { type: 'text', text: 'three things' },
        imagePart('image/jpeg', JPEG),
        imagePart('image/gif', GIF),
        { type: 'file', file: { file_name: 'notes.txt', mime_type: 'text/plain', file_data: dataUrl('text/plain', TEXT) } },
      ]),
    ],
  })
  assert.deepEqual(result.attachments.map((a) => a.file_name), ['image-1.jpg', 'image-2.gif', 'notes.txt'])
  assert.deepEqual(result.attachments.map((a) => a.kind), ['image', 'image', 'file'])
  assert.equal(new Set(result.attachments.map((a) => a.attachment_id)).size, 3)
  assert.equal(result.attachments[0].size_bytes, JPEG.length)
})

test('image URLs use the bounded download path, with no URLs in metadata', async (t) => {
  const { fetchImpl, calls } = makeFetch(async () => fakeResponse({ chunks: [PNG] }))
  const { att } = await makeAttachments(t, { fetchImpl })
  const out = await att.prepareAttachments({
    requestId: 'req_url_1',
    messages: [userMsg([{ type: 'image_url', image_url: { url: 'https://files.example.test/a.png?sig=SECRET_TEST' } },
      { type: 'image', source: { media_type: 'image/png', data: PNG.toString('base64') } }])],
  })
  assert.equal(calls.length, 1)
  assert.equal(out.attachments.length, 2)
  assert(!JSON.stringify(out).includes('SECRET_TEST'))
  await assert.rejects(att.prepareAttachments({ requestId: 'req_url_2',
    messages: [userMsg([{type: 'image', url: 'file:///private'}])] }), /inline|data URL/)
})

test('prepareAttachments fails closed on bad base64, sniff mismatch, SVG, file_id-only parts, and limit breaches', async (t) => {
  const { att, staging } = await makeAttachments(t)
  const attempt = (requestId, parts) => att.prepareAttachments({ requestId, messages: [userMsg(parts)] })
  const rejectsWith = async (promise, code) => assert.rejects(promise, (err) => { assert.equal(err.code, code); return true })

  await rejectsWith(attempt('req_bad_1', [{ type: 'image_url', image_url: { url: 'data:image/png;base64,@@@not-base64@@@' } }]), 'unsupported_attachment')
  await rejectsWith(attempt('req_bad_2', [imagePart('image/png', TEXT)]), 'attachment_type_mismatch')
  await rejectsWith(attempt('req_bad_3', [imagePart('image/svg+xml', Buffer.from('<svg xmlns="http://www.w3.org/2000/svg"/>'))]), 'unsupported_attachment')
  await rejectsWith(attempt('req_bad_4', [{ type: 'file', file: { file_id: 'file-abc123' } }]), 'unsupported_attachment')
  await rejectsWith(attempt('req_bad_5', [{ type: 'image_url', image_url: { url: 'data:image/png;base64,' } }]), 'empty_attachment')
  await rejectsWith(attempt('req_bad_6', [{ type: 'image_url', image_url: { url: 'data:image/png,%89PNG' } }]), 'unsupported_attachment')
  await assertNoStagingResidue(staging)

  const small = await makeAttachments(t, { limits: { maxAttachmentBytes: 4 } })
  await rejectsWith(
    small.att.prepareAttachments({ requestId: 'req_big_1', messages: [userMsg([imagePart('image/png', PNG)])] }),
    'attachment_too_large',
  )

  const few = await makeAttachments(t, { limits: { maxAttachments: 1 } })
  await rejectsWith(
    few.att.prepareAttachments({ requestId: 'req_many_1', messages: [userMsg([imagePart('image/png', PNG), imagePart('image/jpeg', JPEG)])] }),
    'too_many_attachments',
  )

  const total = await makeAttachments(t, { limits: { maxTotalBytes: TEXT.length + 2 } })
  await rejectsWith(
    total.att.prepareAttachments({
      requestId: 'req_total_1',
      messages: [userMsg([
        { type: 'file', file: { filename: 'a.txt', mime_type: 'text/plain', file_data: dataUrl('text/plain', TEXT) } },
        { type: 'file', file: { filename: 'b.txt', mime_type: 'text/plain', file_data: dataUrl('text/plain', TEXT) } },
      ])],
    }),
    'total_too_large',
  )
})

test('partial staging is removed entirely when a later part fails', async (t) => {
  const { att, staging } = await makeAttachments(t)
  await assert.rejects(att.prepareAttachments({
    requestId: 'req_partial_1',
    messages: [userMsg([imagePart('image/png', PNG), { type: 'image_url', image_url: { url: 'data:image/png;base64,!!!' } }])],
  }), (err) => { assert.equal(err.code, 'unsupported_attachment'); return true })
  await assertNoStagingResidue(staging)
  await assert.rejects(
    att.read({ request_id: 'req_partial_1', attachment_id: 'att_123456789012' }),
    (err) => { assert.equal(err.code, 'attachment_not_found'); return true },
  )
})

test('read validates ids/offsets, clamps limit to the cap, and returns partial images as chunks', async (t) => {
  const { att } = await makeAttachments(t, { limits: { maxReadBytes: 8, defaultChunkBytes: 8 } })
  const result = await att.prepareAttachments({
    requestId: 'req_read_1',
    messages: [userMsg([imagePart('image/png', PNG), { type: 'file', file: { filename: 'a.txt', mime_type: 'text/plain', file_data: dataUrl('text/plain', TEXT) } }])],
  })
  const [img, file] = result.attachments
  const rejectsWith = async (promise, code) => assert.rejects(promise, (err) => { assert.equal(err.code, code); return true })

  await rejectsWith(att.read({ request_id: 'req_missing', attachment_id: img.attachment_id }), 'attachment_not_found')
  await rejectsWith(att.read({ request_id: 'req_read_1', attachment_id: 'att_123456789012' }), 'attachment_not_found')
  await rejectsWith(att.read({ request_id: 'req_read_1', attachment_id: img.attachment_id, offset: PNG.length + 1 }), 'offset_out_of_range')
  await assert.rejects(att.read({ request_id: 'req_read_1', attachment_id: img.attachment_id, offset: -1 }), TypeError)
  await assert.rejects(att.read({ request_id: 'req_read_1', attachment_id: img.attachment_id, limit: 0 }), TypeError)
  await assert.rejects(att.read({ request_id: 'req_read_1', attachment_id: img.attachment_id, limit: 1.5 }), TypeError)
  await assert.rejects(att.read({ request_id: '../escape', attachment_id: img.attachment_id }), TypeError)
  await assert.rejects(att.read({ request_id: 'req_read_1', attachment_id: '../../etc/passwd' }), TypeError)

  const partial = await att.read({ request_id: 'req_read_1', attachment_id: img.attachment_id, offset: 2, limit: 4 })
  assert.equal(partial.content[0].type, 'text')
  assert.deepEqual(Buffer.from(partial.data_base64, 'base64'), PNG.subarray(2, 6))

  const clamped = await att.read({ request_id: 'req_read_1', attachment_id: file.attachment_id, offset: 0, limit: 10000 })
  assert.equal(clamped.bytes_read, 8)
  assert.equal(clamped.next_offset, 8)
  assert.equal(clamped.complete, false)
})

test('staged records expire by TTL and cleanup removes buckets plus only namespaced orphans', async (t) => {
  let clock = 1_000_000
  const { att, staging } = await makeAttachments(t, { limits: { ttlMs: 1000 }, now: () => clock })
  const result = await att.prepareAttachments({ requestId: 'req_ttl_1', messages: [userMsg([imagePart('image/png', PNG)])] })
  const id = result.attachments[0].attachment_id
  clock += 2000
  await assert.rejects(att.read({ request_id: 'req_ttl_1', attachment_id: id }), (err) => { assert.equal(err.code, 'attachment_expired'); return true })
  await assertNoStagingResidue(staging)

  const again = await att.prepareAttachments({ requestId: 'req_ttl_2', messages: [userMsg([imagePart('image/png', PNG)])] })
  await att.cleanup({ request_id: 'req_ttl_2' })
  await assert.rejects(att.read({ request_id: 'req_ttl_2', attachment_id: again.attachments[0].attachment_id }), (err) => { assert.equal(err.code, 'attachment_not_found'); return true })

  // Orphan from a "previous process" is swept; unrelated files are untouched.
  const orphan = path.join(staging, `req-${'a'.repeat(32)}`)
  await fs.mkdir(orphan, { recursive: true })
  await fs.writeFile(path.join(orphan, 'stale.bin'), 'x')
  await fs.writeFile(path.join(staging, 'keep.txt'), 'mine')
  await att.cleanup()
  assert.deepEqual(await stagingEntries(staging), ['keep.txt'])
})

test('send retrieves a photo over HTTPS and invokes alma send photo --thread with the staged path, then cleans up', async (t) => {
  const signedPath = `https://files.example.test/dl/shot.png?sig=${'S'.repeat(8)}`
  const { fetchImpl, calls } = makeFetch(async () => fakeResponse({ chunks: [PNG.subarray(0, 10), PNG.subarray(10)] }))
  const { att, staging, runnerCalls, runnerMeta } = await makeAttachments(t, { fetchImpl })
  const result = await att.send({
    thread_id: 'thread_123456',
    file: { download_url: signedPath, file_id: 'file-abc123', mime_type: 'image/png', file_name: 'shot.png' },
    caption: 'look at this',
  })
  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, signedPath)
  assert.equal(calls[0].options.redirect, 'manual')
  assert.equal(runnerCalls.length, 1)
  const args = runnerCalls[0]
  assert.deepEqual(args.slice(0, 4), ['send', 'photo', '--thread', 'thread_123456'])
  assert.equal(args[5], 'look at this')
  assert.ok(path.resolve(args[4]).startsWith(path.resolve(staging) + path.sep), 'CLI path must be inside staging')
  assert.equal(runnerMeta[0].exists, true)
  assert.equal(runnerMeta[0].size, PNG.length)
  assert.deepEqual(
    { ok: result.ok, kind: result.kind, mime_type: result.mime_type, file_name: result.file_name, size_bytes: result.size_bytes, sha256: result.sha256 },
    { ok: true, kind: 'photo', mime_type: 'image/png', file_name: 'shot.png', size_bytes: PNG.length, sha256: sha256(PNG) },
  )
  const serialized = JSON.stringify(result)
  assert.ok(!serialized.includes(staging))
  assert.ok(!serialized.includes('sig='))
  await assertNoStagingResidue(staging)

  // Without a caption the CLI gets exactly five argv entries.
  await att.send({ thread_id: 'thread_123456', file: { download_url: signedPath, file_id: 'file-abc123', mime_type: 'image/png', file_name: 'shot.png' } })
  assert.equal(runnerCalls[1].length, 5)
})

test('send picks photo vs file from sniffed bytes and supports arrayBuffer-only responses', async (t) => {
  const pdfFetch = makeFetch(async () => fakeResponse({ chunks: [PDF] }))
  const a = await makeAttachments(t, { fetchImpl: pdfFetch.fetchImpl })
  const pdfResult = await a.att.send({
    thread_id: 'thread_123456',
    file: { download_url: 'https://files.example.test/doc.pdf', file_id: 'file-pdf1', mime_type: 'application/pdf', file_name: 'doc.pdf' },
  })
  assert.equal(pdfResult.kind, 'file')
  assert.equal(a.runnerCalls[0][1], 'file')

  const abFetch = makeFetch(async () => fakeResponse({ chunks: [PNG], arrayBufferOnly: true }))
  const b = await makeAttachments(t, { fetchImpl: abFetch.fetchImpl })
  const pngResult = await b.att.send({
    thread_id: 'thread_123456',
    file: { download_url: 'https://files.example.test/raw', file_id: 'file-raw1' },
  })
  assert.equal(pngResult.kind, 'photo')
  assert.equal(pngResult.mime_type, 'image/png')
  assert.match(pngResult.file_name, /^file-[a-f0-9]{12}\.png$/)
  assert.equal(b.runnerCalls[0][1], 'photo')
})

test('send follows bounded redirects, revalidates each hop, and refuses private/http redirect targets', async (t) => {
  const okFetch = makeFetch(async (url, _opts, n) => n === 1
    ? fakeResponse({ status: 302, headers: { location: 'https://cdn.example.test/final.pdf?sig=xyz' } })
    : fakeResponse({ chunks: [PDF] }))
  const a = await makeAttachments(t, { fetchImpl: okFetch.fetchImpl })
  const ok = await a.att.send({
    thread_id: 'thread_123456',
    file: { download_url: 'https://files.example.test/start.pdf', file_id: 'file-rdr1', mime_type: 'application/pdf', file_name: 'r.pdf' },
  })
  assert.equal(ok.kind, 'file')
  assert.deepEqual(okFetch.calls.map((c) => c.url), ['https://files.example.test/start.pdf', 'https://cdn.example.test/final.pdf?sig=xyz'])

  const privFetch = makeFetch(async () => fakeResponse({ status: 302, headers: { location: 'https://private.example.test/secret.pdf' } }))
  const b = await makeAttachments(t, { fetchImpl: privFetch.fetchImpl })
  await assert.rejects(
    b.att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/start.pdf', file_id: 'file-rdr2' } }),
    (err) => { assert.equal(err.code, 'private_address'); return true },
  )
  assert.equal(privFetch.calls.length, 1)
  assert.equal(b.runnerCalls.length, 0)

  const httpFetch = makeFetch(async () => fakeResponse({ status: 301, headers: { location: 'http://cdn.example.test/x.pdf' } }))
  const c = await makeAttachments(t, { fetchImpl: httpFetch.fetchImpl })
  await assert.rejects(
    c.att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/start.pdf', file_id: 'file-rdr3' } }),
    (err) => { assert.equal(err.code, 'https_required'); return true },
  )
  assert.equal(httpFetch.calls.length, 1)

  const loopFetch = makeFetch(async () => fakeResponse({ status: 302, headers: { location: 'https://files.example.test/again' } }))
  const d = await makeAttachments(t, { fetchImpl: loopFetch.fetchImpl, limits: { maxRedirects: 3 } })
  await assert.rejects(
    d.att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/start', file_id: 'file-rdr4' } }),
    (err) => { assert.equal(err.code, 'download_redirect_limit'); return true },
  )
  assert.equal(loopFetch.calls.length, 4)
  assert.equal(d.runnerCalls.length, 0)
})

test('send refuses SSRF-shaped URLs before any fetch', async (t) => {
  const { fetchImpl, calls } = makeFetch(async () => fakeResponse({ chunks: [PDF] }))
  const { att, runnerCalls } = await makeAttachments(t, { fetchImpl })
  const cases = [
    'http://files.example.test/a.pdf',
    'https://127.0.0.1/a.pdf',
    'https://10.0.0.1/a.pdf',
    'https://[::1]/a.pdf',
    'https://localhost/a.pdf',
    'https://printer.local/a.pdf',
    'https://service.internal/a.pdf',
    'https://user:pass@files.example.test/a.pdf',
    'https://93.184.216.34/a.pdf',
    'https://files.example.test/a.pdf#fragment',
    'https://private.example.test/a.pdf',
    'https://mixed.example.test/a.pdf',
  ]
  for (const download_url of cases) {
    await assert.rejects(
      att.send({ thread_id: 'thread_123456', file: { download_url, file_id: 'file-ssrf1' } }),
      (err) => { assert.ok(['private_address', 'https_required'].includes(err.code), `${download_url} -> ${err.code}`); return true },
    )
  }
  assert.equal(calls.length, 0)
  assert.equal(runnerCalls.length, 0)
})

test('send enforces size bounds (header and streamed), HTTP failures, emptiness, and type mismatches without leaking secrets', async (t) => {
  const signed = `https://files.example.test/big.pdf?sig=TOPSECRETVALUE`
  const headerFetch = makeFetch(async () => fakeResponse({ headers: { 'content-length': '999999' }, chunks: [PDF] }))
  const a = await makeAttachments(t, { fetchImpl: headerFetch.fetchImpl, limits: { maxAttachmentBytes: 1024 } })
  await assert.rejects(
    a.att.send({ thread_id: 'thread_123456', file: { download_url: signed, file_id: 'file-big1' } }),
    (err) => { assert.equal(err.code, 'download_too_large'); assert.ok(!err.message.includes('TOPSECRETVALUE')); return true },
  )
  await assertNoStagingResidue(a.staging)
  assert.equal(a.runnerCalls.length, 0)

  const streamFetch = makeFetch(async () => fakeResponse({ chunks: [Buffer.alloc(600), Buffer.alloc(600)] }))
  const b = await makeAttachments(t, { fetchImpl: streamFetch.fetchImpl, limits: { maxAttachmentBytes: 1024 } })
  await assert.rejects(
    b.att.send({ thread_id: 'thread_123456', file: { download_url: signed, file_id: 'file-big2' } }),
    (err) => { assert.equal(err.code, 'download_too_large'); return true },
  )
  await assertNoStagingResidue(b.staging)
  assert.equal(b.runnerCalls.length, 0)

  const errFetch = makeFetch(async () => fakeResponse({ status: 500, chunks: [Buffer.from('server exploded')] }))
  const c = await makeAttachments(t, { fetchImpl: errFetch.fetchImpl })
  await assert.rejects(
    c.att.send({ thread_id: 'thread_123456', file: { download_url: signed, file_id: 'file-err1' } }),
    (err) => { assert.equal(err.code, 'download_failed'); assert.match(err.message, /500/); assert.ok(!err.message.includes('TOPSECRETVALUE')); assert.ok(!err.message.includes('server exploded')); return true },
  )

  const emptyFetch = makeFetch(async () => fakeResponse({ chunks: [] }))
  const d = await makeAttachments(t, { fetchImpl: emptyFetch.fetchImpl })
  await assert.rejects(
    d.att.send({ thread_id: 'thread_123456', file: { download_url: signed, file_id: 'file-empty1' } }),
    (err) => { assert.equal(err.code, 'empty_attachment'); return true },
  )

  const mismatchFetch = makeFetch(async () => fakeResponse({ chunks: [PDF] }))
  const e = await makeAttachments(t, { fetchImpl: mismatchFetch.fetchImpl })
  await assert.rejects(
    e.att.send({ thread_id: 'thread_123456', file: { download_url: signed, file_id: 'file-mis1', mime_type: 'image/png', file_name: 'fake.png' } }),
    (err) => { assert.equal(err.code, 'attachment_type_mismatch'); return true },
  )
  assert.equal(e.runnerCalls.length, 0)
})

test('send validates arguments before fetch/runner, guards flag-like captions, and hides CLI failure output', async (t) => {
  const { fetchImpl, calls } = makeFetch(async () => fakeResponse({ chunks: [PDF] }))
  const { att, runnerCalls } = await makeAttachments(t, { fetchImpl })
  await assert.rejects(att.send({ thread_id: '--evil', file: { download_url: 'https://files.example.test/a.pdf', file_id: 'file-v1' } }), TypeError)
  await assert.rejects(att.send({ thread_id: 'thread_123456', file: { file_id: 'file-v1' } }), TypeError)
  await assert.rejects(att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/a.pdf', file_id: '../escape' } }), TypeError)
  await assert.rejects(att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/a.pdf', file_id: 'file-v1', mime_type: 'not a mime' } }), TypeError)
  await assert.rejects(att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/a.pdf', file_id: 'file-v1' }, caption: 'x'.repeat(2001) }), TypeError)
  assert.equal(calls.length, 0)
  assert.equal(runnerCalls.length, 0)

  await att.send({
    thread_id: 'thread_123456',
    file: { download_url: 'https://files.example.test/a.pdf', file_id: 'file-v2', mime_type: 'application/pdf', file_name: 'a.pdf' },
    caption: '--help me',
  })
  assert.equal(runnerCalls[0].at(-1), ' --help me')

  const failingRunner = async (args) => ({ code: 1, stdout: `failed at ${args[4]}`, stderr: 'boom' })
  const f = await makeAttachments(t, { fetchImpl, runner: failingRunner })
  await assert.rejects(
    f.att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/a.pdf', file_id: 'file-v3' } }),
    (err) => {
      assert.equal(err.code, 'alma_send_failed')
      assert.ok(!err.message.includes(f.staging))
      assert.ok(!err.message.includes('boom'))
      return true
    },
  )
  await assertNoStagingResidue(f.staging)

  const noRunnerDir = await fs.mkdtemp(path.join(os.tmpdir(), 'alma-attachments-test-'))
  t.after(async () => { await fs.rm(noRunnerDir, { recursive: true, force: true }) })
  const noRunner = createAttachments({ dir: path.join(noRunnerDir, 'stage'), fetchImpl, lookup: publicLookup })
  await assert.rejects(
    noRunner.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/a.pdf', file_id: 'file-v4' } }),
    (err) => { assert.equal(err.code, 'runner_not_configured'); return true },
  )
})

test('prepareAttachments can stage a file part carrying a download_url via the same bounded retrieval', async (t) => {
  const { fetchImpl, calls } = makeFetch(async () => fakeResponse({ chunks: [PDF] }))
  const { att } = await makeAttachments(t, { fetchImpl })
  const result = await att.prepareAttachments({
    requestId: 'req_dl_1',
    messages: [userMsg([
      { type: 'file', file: { filename: 'remote.pdf', mime_type: 'application/pdf', download_url: 'https://files.example.test/remote.pdf' } },
    ])],
  })
  assert.equal(calls.length, 1)
  const meta = result.attachments[0]
  assert.equal(meta.kind, 'file')
  assert.equal(meta.mime_type, 'application/pdf')
  assert.equal(meta.file_name, 'remote.pdf')
  const page = await att.read({ request_id: 'req_dl_1', attachment_id: meta.attachment_id })
  assert.deepEqual(Buffer.from(page.data_base64, 'base64'), PDF)

  const zipResult = await att.prepareAttachments({
    requestId: 'req_dl_2',
    messages: [userMsg([
      { type: 'file', file: { filename: 'bundle', file_data: dataUrl('application/zip', ZIP) } },
    ])],
  })
  assert.equal(zipResult.attachments[0].file_name, 'bundle.zip')
  assert.equal(zipResult.attachments[0].mime_type, 'application/zip')
})

test('staged incoming files survive dispose and are restored by a new instance over the same dir', async (t) => {
  const { att, staging } = await makeAttachments(t)
  const prepared = await att.prepareAttachments({
    requestId: 'req_restore_1',
    threadId: 'thread_123456',
    messages: [userMsg([
      imagePart('image/png', PNG),
      { type: 'file', file: { filename: 'notes.txt', mime_type: 'text/plain', file_data: dataUrl('text/plain', TEXT) } },
    ])],
  })
  const [img, file] = prepared.attachments
  // dispose() must not destroy pending documents.
  await att.dispose()
  assert.ok((await stagingEntries(staging)).includes(bucketNameFor('req_restore_1')))

  const second = secondInstance(staging)
  await second.ready
  const imgRead = await second.read({ request_id: 'req_restore_1', attachment_id: img.attachment_id })
  assert.equal(imgRead.content[0].type, 'image')
  assert.deepEqual(Buffer.from(imgRead.content[0].data, 'base64'), PNG)
  const fileRead = await second.read({ request_id: 'req_restore_1', attachment_id: file.attachment_id })
  assert.deepEqual(Buffer.from(fileRead.data_base64, 'base64'), TEXT)
  await second.dispose()

  const third = secondInstance(staging)
  await third.ready
  assert.equal((await third.read({ request_id: 'req_restore_1', attachment_id: img.attachment_id })).content[0].type, 'image')
  // cleanup() remains the destructive operation.
  await third.cleanup({ request_id: 'req_restore_1' })
  await third.dispose()
  await assertNoStagingResidue(staging)
})

test('expiry timer sweeps expired buckets automatically; dispose stops the timer without deleting', async (t) => {
  let clock = 5_000_000
  const { att, staging } = await makeAttachments(t, {
    now: () => clock,
    limits: { ttlMs: 1000, sweepIntervalMs: 10 },
  })
  await att.prepareAttachments({ requestId: 'req_timer_1', messages: [userMsg([imagePart('image/png', PNG)])] })
  clock += 2000
  const swept = await waitForCondition(async () => !(await stagingEntries(staging)).includes(bucketNameFor('req_timer_1')))
  assert.equal(swept, true, 'expiry timer should remove the expired bucket without any read call')
  await att.dispose()

  // With the timer stopped by dispose(), advancing the clock alone
  // deletes nothing; the next instance's restore expires it instead.
  const b = await makeAttachments(t, { now: () => clock, limits: { ttlMs: 1000, sweepIntervalMs: 10 } })
  await b.att.prepareAttachments({ requestId: 'req_timer_2', messages: [userMsg([imagePart('image/png', PNG)])] })
  await b.att.dispose()
  clock += 5000
  await new Promise((resolve) => setTimeout(resolve, 60))
  assert.ok((await stagingEntries(b.staging)).includes(bucketNameFor('req_timer_2')))
  const restored = secondInstance(b.staging, { now: () => clock, limits: { ttlMs: 1000 } })
  await restored.ready
  assert.ok(!(await stagingEntries(b.staging)).includes(bucketNameFor('req_timer_2')))
  await restored.dispose()
})

test('restore drops send orphans, garbage/tampered buckets, and stray files while keeping valid pending chats', async (t) => {
  const { att, staging } = await makeAttachments(t)
  const good = await att.prepareAttachments({ requestId: 'req_good_1', messages: [userMsg([imagePart('image/png', PNG)])] })
  const tampered = await att.prepareAttachments({ requestId: 'req_tamper_1', messages: [userMsg([imagePart('image/png', PNG)])] })
  await att.dispose()

  // Orphans: crashed send temp, garbage bucket, stray file in good bucket.
  const sendOrphan = path.join(staging, `send-${'c'.repeat(18)}`)
  await fs.mkdir(sendOrphan)
  await fs.writeFile(path.join(sendOrphan, 'content.part'), 'partial')
  const garbageBucket = path.join(staging, `req-${'b'.repeat(32)}`)
  await fs.mkdir(garbageBucket)
  await fs.writeFile(path.join(garbageBucket, 'meta.json'), 'not json{{{')
  await fs.writeFile(path.join(staging, bucketNameFor('req_good_1'), 'extra.bin'), 'orphan')
  await fs.writeFile(path.join(staging, 'keep.txt'), 'unrelated')
  // Tamper: same-size byte flip in the second staged image (hash mismatch).
  const tamperBucket = path.join(staging, bucketNameFor('req_tamper_1'))
  const tamperFile = (await fs.readdir(tamperBucket)).find((f) => f !== 'meta.json')
  const tamperedBytes = await fs.readFile(path.join(tamperBucket, tamperFile))
  tamperedBytes[tamperedBytes.length - 1] ^= 0xff
  await fs.writeFile(path.join(tamperBucket, tamperFile), tamperedBytes)

  const restored = secondInstance(staging)
  await restored.ready
  const entries = await stagingEntries(staging)
  assert.ok(!entries.some((e) => e.startsWith('send-')), 'send orphan removed')
  assert.ok(!entries.includes(`req-${'b'.repeat(32)}`), 'garbage bucket removed')
  assert.ok(!entries.includes(bucketNameFor('req_tamper_1')), 'tampered bucket removed')
  assert.ok(entries.includes('keep.txt'), 'unrelated files preserved')
  const goodBucketFiles = await fs.readdir(path.join(staging, bucketNameFor('req_good_1')))
  assert.ok(!goodBucketFiles.includes('extra.bin'), 'stray file in valid bucket removed')
  const read = await restored.read({ request_id: 'req_good_1', attachment_id: good.attachments[0].attachment_id })
  assert.deepEqual(Buffer.from(read.content[0].data, 'base64'), PNG)
  await assert.rejects(
    restored.read({ request_id: 'req_tamper_1', attachment_id: tampered.attachments[0].attachment_id }),
    (err) => { assert.equal(err.code, 'attachment_not_found'); return true },
  )
  await restored.dispose()

  // Tampered metadata pointing outside the bucket is rejected on restore.
  const metaPath = path.join(staging, bucketNameFor('req_good_1'), 'meta.json')
  const meta = JSON.parse(await fs.readFile(metaPath, 'utf8'))
  meta.attachments[0].disk_name = '../escape.png'
  await fs.writeFile(metaPath, JSON.stringify(meta))
  const third = secondInstance(staging)
  await third.ready
  assert.ok(!(await stagingEntries(staging)).includes(bucketNameFor('req_good_1')))
  await third.dispose()
})

test('native transport is DNS-pinned via httpsImpl with TLS servername, allows TUN Fake-IP hostnames, rejects bare Fake-IP and mixed private DNS, and supports IncomingMessage shape', async (t) => {
  const httpsCalls = []
  const httpsImpl = async (info) => {
    httpsCalls.push(info)
    if (httpsCalls.length === 1) return fakeResponse({ status: 302, headers: { location: 'https://cdn.example.test/final.pdf?sig=z' } })
    if (httpsCalls.length === 3) {
      // Simulate raw Node.js http.IncomingMessage (statusCode, no .status, no .body, async iterable itself).
      const incoming = {
        statusCode: 200,
        headers: { 'content-length': String(PDF.length) },
        destroy() {},
        async *[Symbol.asyncIterator]() { yield PDF },
      }
      return incoming
    }
    return fakeResponse({ chunks: [PDF] })
  }
  const { att, runnerCalls } = await makeAttachments(t, { useNative: true, httpsImpl })
  const result = await att.send({
    thread_id: 'thread_123456',
    file: { download_url: 'https://files.example.test/dl/doc.pdf?x=1', file_id: 'file-pin1', mime_type: 'application/pdf', file_name: 'doc.pdf' },
  })
  assert.equal(result.kind, 'file')
  assert.equal(httpsCalls.length, 2)
  assert.equal(httpsCalls[0].pinnedAddress, '93.184.216.34')
  assert.equal(httpsCalls[0].servername, 'files.example.test')
  assert.equal(httpsCalls[0].hostname, 'files.example.test')
  assert.equal(httpsCalls[0].path, '/dl/doc.pdf?x=1')
  assert.equal(httpsCalls[0].headers.host, 'files.example.test')
  assert.equal(httpsCalls[0].port, 443)
  // Redirect hop gets its own pin/servername for the new host.
  assert.equal(httpsCalls[1].servername, 'cdn.example.test')
  assert.equal(httpsCalls[1].pinnedAddress, '93.184.216.34')
  assert.equal(runnerCalls[0][1], 'file')

  // Hostname resolved to Clash/Mihomo TUN Fake-IP (198.18.0.0/15) works and preserves TLS servername/Host.
  const fakeIp = await makeAttachments(t, { useNative: true, httpsImpl })
  const fakeRes = await fakeIp.att.send({
    thread_id: 'thread_123456',
    file: { download_url: 'https://fakeip.example.test/a.pdf', file_id: 'file-pin2', mime_type: 'application/pdf', file_name: 'a.pdf' },
  })
  assert.equal(fakeRes.kind, 'file')
  assert.equal(httpsCalls.length, 3)
  assert.equal(httpsCalls[2].pinnedAddress, '198.18.0.105')
  assert.equal(httpsCalls[2].servername, 'fakeip.example.test')
  assert.equal(httpsCalls[2].headers.host, 'fakeip.example.test')

  // Bare Fake-IP literal and mixed Fake-IP + private DNS answers must still be rejected.
  for (const download_url of ['https://198.18.0.105/a.pdf', 'https://mixed-fakeip.example.test/a.pdf']) {
    await assert.rejects(
      fakeIp.att.send({ thread_id: 'thread_123456', file: { download_url, file_id: 'file-pin-bad' } }),
      (err) => { assert.equal(err.code, 'private_address'); return true },
    )
  }
  assert.equal(httpsCalls.length, 3, 'Bare Fake-IP and mixed private DNS answers must be rejected before any transport call')
})

test('send enforces one overall deadline against hanging connect and hanging body transports', async (t) => {
  const hangingFetch = async () => new Promise(() => {})
  const a = await makeAttachments(t, { fetchImpl: hangingFetch, limits: { fetchTimeoutMs: 30 } })
  await assert.rejects(
    a.att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/slow.pdf', file_id: 'file-slow1' } }),
    (err) => { assert.equal(err.code, 'download_failed'); return true },
  )
  assert.equal(a.runnerCalls.length, 0)
  await assertNoStagingResidue(a.staging)

  const hangingBody = async () => ({
    status: 200,
    headers: new Headers(),
    body: (async function* () { yield PDF; await new Promise(() => {}) })(),
  })
  const b = await makeAttachments(t, { fetchImpl: hangingBody, limits: { fetchTimeoutMs: 50 } })
  await assert.rejects(
    b.att.send({ thread_id: 'thread_123456', file: { download_url: 'https://files.example.test/slow.pdf', file_id: 'file-slow2' } }),
    (err) => { assert.equal(err.code, 'download_failed'); return true },
  )
  assert.equal(b.runnerCalls.length, 0)
  await assertNoStagingResidue(b.staging)
})
