import crypto from 'node:crypto'
import dns from 'node:dns'
import { createReadStream } from 'node:fs'
import fs from 'node:fs/promises'
import https from 'node:https'
import net from 'node:net'
import path from 'node:path'
import { classifyAddress } from './webhook.mjs'

// Attachment transfer between Alma (local) and ChatGPT Dot (remote model).
//
// Inbound:  prepareAttachments() stages the current user message's
//           image_url data URLs / file parts into a private staging dir and
//           returns metadata only (attachment_id, kind, mime_type,
//           file_name, size_bytes, sha256). No base64, no data URL, and no
//           local path ever appear in that metadata, so it is safe to embed
//           in the dot.event payload.
// Read:     read() returns MCP content: a full {type:'image'} block for a
//           whole image, otherwise a chunked base64 envelope the caller can
//           page through with offset/next_offset.
// Outbound: send() retrieves an OpenAI fileParams-style
//           {download_url, file_id, mime_type?, file_name?} file over
//           validated HTTPS, then hands the staged copy to the Alma CLI:
//             alma send <photo|file> --thread <id> <path> [caption]
//           (syntax verified against the locally installed CLI --help).
//
// Downloads never use a hostname re-resolution gap: by default a native
// https transport connects to the first validated public IP while TLS
// still authenticates the original hostname (servername/host header).
// An injected fetchImpl replaces that transport (used by tests); an
// injected httpsImpl replaces the native https call. Every redirect hop
// is revalidated, and one overall deadline bounds DNS → connect → body.
//
// Staged incoming files persist across restarts: each bucket carries a
// meta.json with only safe metadata, restored (hash-verified, expired
// and orphaned entries dropped) by the next createAttachments() call
// for the same dir. A background timer sweeps expired buckets.
// dispose() only stops that timer — it never destroys pending staged
// documents; cleanup() is the destructive operation.
//
// Limits (defaults, all overridable via createAttachments options):
//   per-attachment / per-download 20 MiB, per-request total 50 MiB,
//   10 attachments per request, read chunk capped at 8 MiB raw bytes
//   (file chunks default to 1 MiB), 3 redirects, 30 s overall download
//   deadline, staged records expire after 30 min. Images must be
//   PNG/JPEG/GIF/WebP with bytes that sniff-match the declared type;
//   SVG is rejected.

export const ATTACHMENT_DEFAULTS = Object.freeze({
  maxAttachmentBytes: 20 * 1024 * 1024,
  maxTotalBytes: 50 * 1024 * 1024,
  maxAttachments: 10,
  maxReadBytes: 8 * 1024 * 1024,
  defaultChunkBytes: 1024 * 1024,
  maxRedirects: 3,
  fetchTimeoutMs: 30000,
  ttlMs: 30 * 60 * 1000,
  sweepIntervalMs: 60000,
  maxCaptionChars: 2000,
})

const IMAGE_EXT = new Map([
  ['image/png', '.png'],
  ['image/jpeg', '.jpg'],
  ['image/gif', '.gif'],
  ['image/webp', '.webp'],
])
const MIME_EXT = new Map([
  ...IMAGE_EXT,
  ['application/pdf', '.pdf'],
  ['application/zip', '.zip'],
  ['text/plain', '.txt'],
  ['text/csv', '.csv'],
  ['text/markdown', '.md'],
  ['application/json', '.json'],
  ['text/html', '.html'],
  ['audio/mpeg', '.mp3'],
  ['audio/wav', '.wav'],
  ['audio/x-wav', '.wav'],
  ['video/mp4', '.mp4'],
  ['application/octet-stream', '.bin'],
])
// Declared types whose bytes we can positively sniff; a mismatch is fatal.
const SNIFFABLE = new Set([...IMAGE_EXT.keys(), 'application/pdf', 'application/zip'])
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308])
const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/
const ATTACHMENT_ID = /^att_[A-Za-z0-9_-]{8,64}$/
const MIME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+\/[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/

function fail(code, message, Klass = Error) {
  return Object.assign(new Klass(message), { code })
}
function isObject(value) { return value !== null && typeof value === 'object' && !Array.isArray(value) }
function positiveInt(name, value, fallback) {
  if (value === undefined) return fallback
  if (!Number.isInteger(value) || value < 1) throw new TypeError(`${name} must be a positive integer`)
  return value
}
function checkedId(value, name) {
  if (typeof value !== 'string' || !SAFE_ID.test(value)) {
    throw fail('invalid_argument', `${name} must be 1-128 letters, digits, underscores or hyphens, starting with a letter or digit`, TypeError)
  }
  return value
}
function normalizeMime(raw) {
  if (typeof raw !== 'string') return undefined
  const mime = raw.split(';', 1)[0].trim().toLowerCase()
  if (!mime || mime.length > 128 || !MIME_RE.test(mime)) return undefined
  return mime === 'image/jpg' ? 'image/jpeg' : mime
}
function checkedMime(raw, name = 'mime_type') {
  if (raw === undefined || raw === null) return undefined
  const mime = normalizeMime(raw)
  if (!mime) throw fail('invalid_argument', `${name} is not a valid media type`, TypeError)
  return mime
}
function sanitizeFileName(raw, fallback) {
  if (typeof raw !== 'string') return fallback
  let name = raw.split(/[\\/]/).pop() || ''
  name = name.replace(/[\u0000-\u001f\u007f]/g, '').replace(/[<>:"|?*]/g, '_').trim()
  name = name.replace(/^\.+/, '').trim()
  if (!name || name === '.' || name === '..') return fallback
  if (/^(con|prn|aux|nul|com[1-9]|lpt[1-9])(\..*)?$/i.test(name)) name = `_${name}`
  if (name.length > 128) {
    const ext = /\.([A-Za-z0-9]{1,10})$/.exec(name)?.[0] || ''
    name = name.slice(0, Math.max(1, 128 - ext.length)) + ext
  }
  return name
}
function extensionOf(fileName) {
  return /\.([a-z0-9]{1,10})$/i.exec(String(fileName || ''))?.[1]?.toLowerCase() || ''
}
function withExtension(fileName, ext) {
  return extensionOf(fileName) ? fileName : `${fileName}${ext}`
}
function sniffMime(buf) {
  if (!buf || buf.length === 0) return null
  if (buf.length >= 8 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47
    && buf[4] === 0x0d && buf[5] === 0x0a && buf[6] === 0x1a && buf[7] === 0x0a) return 'image/png'
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return 'image/jpeg'
  if (buf.length >= 6 && (buf.toString('latin1', 0, 6) === 'GIF87a' || buf.toString('latin1', 0, 6) === 'GIF89a')) return 'image/gif'
  if (buf.length >= 12 && buf.toString('latin1', 0, 4) === 'RIFF' && buf.toString('latin1', 8, 12) === 'WEBP') return 'image/webp'
  if (buf.length >= 5 && buf.toString('latin1', 0, 5) === '%PDF-') return 'application/pdf'
  if (buf.length >= 4 && buf[0] === 0x50 && buf[1] === 0x4b
    && ((buf[2] === 0x03 && buf[3] === 0x04) || (buf[2] === 0x05 && buf[3] === 0x06) || (buf[2] === 0x07 && buf[3] === 0x08))) return 'application/zip'
  return null
}
function sha256Hex(value) { return crypto.createHash('sha256').update(value).digest('hex') }

// Decide (kind, finalMime) from declared + sniffed types. Throws on a
// positively-mismatched sniffable declared type. Messages stay generic.
function classify({ declaredMime, sniffed, imagePart = false }) {
  const declared = declaredMime || undefined
  if (imagePart) {
    if (!declared || !IMAGE_EXT.has(declared)) throw fail('unsupported_attachment', 'image attachment must be a PNG, JPEG, GIF or WebP data URL')
    if (sniffed !== declared) throw fail('attachment_type_mismatch', 'image bytes do not match the declared image type')
    return { kind: 'image', mime: declared }
  }
  if (declared && IMAGE_EXT.has(declared)) {
    if (sniffed !== declared) throw fail('attachment_type_mismatch', 'image bytes do not match the declared image type')
    return { kind: 'image', mime: declared }
  }
  if (declared && SNIFFABLE.has(declared) && sniffed !== declared) {
    throw fail('attachment_type_mismatch', 'file bytes do not match the declared file type')
  }
  if (sniffed && IMAGE_EXT.has(sniffed)) return { kind: 'image', mime: sniffed }
  return { kind: 'file', mime: declared || sniffed || 'application/octet-stream' }
}

function decodeDataUrl(value, maxBytes) {
  if (typeof value !== 'string') throw fail('unsupported_attachment', 'attachment data must be a base64 data URL string')
  const match = /^data:([^,]*),([\s\S]*)$/i.exec(value.trim())
  if (!match) throw fail('unsupported_attachment', 'attachment must be an inline base64 data URL')
  const segments = match[1].split(';').map((t) => t.trim())
  const first = segments[0]?.toLowerCase() || ''
  const declaredMime = first && MIME_RE.test(first) ? normalizeMime(first) : undefined
  const params = (first === 'base64' || first.startsWith('charset=') ? segments : segments.slice(1))
    .map((t) => t.toLowerCase()).filter(Boolean)
  if (!params.includes('base64') || params.some((p) => p !== 'base64' && !p.startsWith('charset='))) {
    throw fail('unsupported_attachment', 'only base64-encoded data URLs are supported')
  }
  const payload = match[2].replace(/\s+/g, '')
  if (!payload) throw fail('empty_attachment', 'attachment is empty')
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(payload) || payload.length % 4 === 1) {
    throw fail('unsupported_attachment', 'attachment data URL is not valid base64')
  }
  const padded = payload.padEnd(Math.ceil(payload.length / 4) * 4, '=')
  const padding = padded.endsWith('==') ? 2 : padded.endsWith('=') ? 1 : 0
  if (Math.floor((padded.length * 3) / 4) - padding > maxBytes) {
    throw fail('attachment_too_large', 'attachment exceeds the size limit')
  }
  const buffer = Buffer.from(padded, 'base64')
  if (buffer.length === 0) throw fail('empty_attachment', 'attachment is empty')
  if (buffer.length > maxBytes) throw fail('attachment_too_large', 'attachment exceeds the size limit')
  // Reject non-canonical encodings (ignored trailing bits / stray padding).
  if (buffer.toString('base64').replace(/=+$/, '') !== padded.replace(/=+$/, '')) {
    throw fail('unsupported_attachment', 'attachment data URL is not canonical base64')
  }
  return { buffer, declaredMime }
}

function getHeader(headers, name) {
  if (!headers) return undefined
  if (typeof headers.get === 'function') { try { return headers.get(name) ?? undefined } catch { return undefined } }
  const key = Object.keys(headers).find((k) => k.toLowerCase() === name)
  const value = key ? headers[key] : undefined
  return Array.isArray(value) ? value[0] : value
}
async function cancelBody(res) {
  try { res?.body?.cancel?.() } catch { /* best effort */ }
  try { res?.destroy?.() } catch { /* best effort */ }
  try { res?.body?.destroy?.() } catch { /* best effort */ }
}

// --- Attachment download validation: aligns with webhook TUN Fake-IP
// support (198.18.0.0/15 for valid external hostnames) while still
// rejecting bare IP literals (including bare Fake-IP), local hostnames,
// and private/invalid DNS answers.
function stripBrackets(hostname) { return String(hostname).replace(/^\[|\]$/g, '') }
function isDeniedHostname(hostname) {
  const host = stripBrackets(hostname).toLowerCase().replace(/\.$/, '')
  return host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local') || host.endsWith('.internal')
}
function isAllowedDownloadAddress(kind) { return kind === 'public' || kind === 'fake-ip' }
async function resolvePublicAddresses(hostname, lookupFn) {
  let records
  try {
    records = await (typeof lookupFn === 'function' ? lookupFn : dns.promises.lookup)(hostname, { all: true, verbatim: true })
  } catch { throw fail('unreachable', 'dns_lookup_failed') }
  if (!Array.isArray(records)) records = records ? [records] : []
  if (!records.length) throw fail('unreachable', 'dns_lookup_failed')
  const addresses = []
  for (const record of records) {
    const address = typeof record === 'string' ? record : record?.address
    if (!isAllowedDownloadAddress(classifyAddress(address))) throw fail('private_address', 'private_or_invalid_dns')
    addresses.push(address)
  }
  return addresses
}
async function validateAttachmentUrl(rawUrl, lookupFn) {
  let url
  try { url = new URL(String(rawUrl)) } catch { throw fail('invalid_download_url', 'download_url is not a valid URL', TypeError) }
  if (url.protocol !== 'https:' || url.username || url.password || url.hash) {
    throw fail('https_required', 'https_required')
  }
  const hostname = stripBrackets(url.hostname).toLowerCase().replace(/\.$/, '')
  if (isDeniedHostname(hostname)) throw fail('private_address', 'private_hostname')
  if (net.isIP(hostname)) throw fail('private_address', 'ip_literals_not_allowed')
  const addresses = await resolvePublicAddresses(hostname, lookupFn)
  return { url, hostname, addresses }
}

// Race a promise against the overall download deadline so a transport
// that ignores AbortSignal still cannot hang the caller.
async function withDeadline(promise, deadline) {
  const remaining = deadline - Date.now()
  if (remaining <= 0) throw fail('download_failed', 'file download timed out')
  let timer
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(fail('download_failed', 'file download timed out')), remaining)
    timer.unref?.()
  })
  try { return await Promise.race([Promise.resolve(promise), timeout]) } finally { clearTimeout(timer) }
}

// Default transport: native https pinned to the first validated public
// IP. TLS authenticates `servername` (the original hostname) and the
// Host header carries the original authority, so pinning does not
// weaken certificate verification. No DNS lookup happens inside https.
function defaultHttpsTransport({ url, hostname, pinnedAddress, port, path: reqPath, headers, signal }) {
  return new Promise((resolve, reject) => {
    const req = https.request({
      hostname: pinnedAddress,
      port,
      path: reqPath,
      method: 'GET',
      servername: hostname,
      headers,
      signal,
    }, (res) => resolve({
      status: res.statusCode,
      statusCode: res.statusCode,
      headers: res.headers,
      body: res,
      destroy: () => res.destroy(),
    }))
    req.on('error', () => reject(fail('download_failed', 'file download failed')))
    req.end()
  })
}

const RECOVERABLE_IMAGE_ERRORS = new Set([
  'unsupported_attachment', 'attachment_type_mismatch', 'empty_attachment',
  'invalid_download_url', 'https_required', 'private_address', 'unreachable',
  'download_failed', 'download_redirect_limit',
])
const KNOWN_ERROR_CODES = new Set([
  'invalid_argument', 'unsupported_attachment', 'attachment_type_mismatch', 'empty_attachment',
  'attachment_too_large', 'total_too_large', 'too_many_attachments', 'attachment_not_found',
  'attachment_expired', 'offset_out_of_range', 'no_user_message', 'invalid_download_url',
  'https_required', 'private_address', 'unreachable', 'download_failed', 'download_too_large',
  'download_redirect_limit', 'runner_not_configured', 'alma_send_failed',
])

export function createAttachments({
  runner,
  dir,
  fetchImpl,
  httpsImpl,
  lookup,
  validateDownloadUrl,
  now,
  maxAttachmentBytes = ATTACHMENT_DEFAULTS.maxAttachmentBytes,
  maxTotalBytes = ATTACHMENT_DEFAULTS.maxTotalBytes,
  maxAttachments = ATTACHMENT_DEFAULTS.maxAttachments,
  maxReadBytes = ATTACHMENT_DEFAULTS.maxReadBytes,
  defaultChunkBytes = ATTACHMENT_DEFAULTS.defaultChunkBytes,
  maxRedirects = ATTACHMENT_DEFAULTS.maxRedirects,
  fetchTimeoutMs = ATTACHMENT_DEFAULTS.fetchTimeoutMs,
  ttlMs = ATTACHMENT_DEFAULTS.ttlMs,
  sweepIntervalMs = ATTACHMENT_DEFAULTS.sweepIntervalMs,
  maxCaptionChars = ATTACHMENT_DEFAULTS.maxCaptionChars,
} = {}) {
  if (typeof dir !== 'string' || !dir.trim() || dir.length > 4096) {
    throw new TypeError('dir must be a non-empty staging directory path')
  }
  const limits = {
    maxAttachmentBytes: positiveInt('maxAttachmentBytes', maxAttachmentBytes),
    maxTotalBytes: positiveInt('maxTotalBytes', maxTotalBytes),
    maxAttachments: positiveInt('maxAttachments', maxAttachments),
    maxReadBytes: positiveInt('maxReadBytes', maxReadBytes),
    defaultChunkBytes: positiveInt('defaultChunkBytes', defaultChunkBytes),
    maxRedirects: positiveInt('maxRedirects', maxRedirects),
    fetchTimeoutMs: positiveInt('fetchTimeoutMs', fetchTimeoutMs),
    ttlMs: positiveInt('ttlMs', ttlMs),
    sweepIntervalMs: positiveInt('sweepIntervalMs', sweepIntervalMs),
    maxCaptionChars: positiveInt('maxCaptionChars', maxCaptionChars),
  }
  if (limits.defaultChunkBytes > limits.maxReadBytes) limits.defaultChunkBytes = limits.maxReadBytes
  // Injected fetchImpl wins (test transport, preserved). Without one the
  // native DNS-pinned https transport is used; httpsImpl may replace it.
  if (fetchImpl !== undefined && fetchImpl !== null && typeof fetchImpl !== 'function') {
    throw new TypeError('fetchImpl must be a function')
  }
  if (httpsImpl !== undefined && httpsImpl !== null && typeof httpsImpl !== 'function') {
    throw new TypeError('httpsImpl must be a function')
  }
  const fetchFn = typeof fetchImpl === 'function' ? fetchImpl : null
  const httpsTransport = typeof httpsImpl === 'function' ? httpsImpl : defaultHttpsTransport
  const nowFn = typeof now === 'function' ? now : Date.now
  const stagingRoot = path.resolve(dir)
  // requestId -> { createdAt, threadId, files: Map<attachmentId, internalRecord> }
  const requests = new Map()
  const sendTemps = new Set()
  let restorePromise = null
  let restored = false
  let disposed = false
  let expiryTimer = null

  async function ensureRoot() {
    await fs.mkdir(stagingRoot, { recursive: true, mode: 0o700 })
  }
  function requestDirName(requestId) { return `req-${sha256Hex(requestId).slice(0, 32)}` }
  async function removeRequest(requestId) {
    const entry = requests.get(requestId)
    requests.delete(requestId)
    const target = path.join(stagingRoot, requestDirName(requestId))
    await fs.rm(target, { recursive: true, force: true }).catch(() => {})
    return entry
  }
  async function sweepExpired() {
    const expired = new Set()
    const at = nowFn()
    for (const [requestId, entry] of [...requests]) {
      if (at - entry.createdAt > limits.ttlMs) { expired.add(requestId); await removeRequest(requestId) }
    }
    return expired
  }
  function insideRoot(filePath) {
    const resolved = path.resolve(filePath)
    return resolved === stagingRoot || resolved.startsWith(stagingRoot + path.sep)
  }

  // --- Persistent staging metadata -------------------------------------
  // Each incoming bucket persists a meta.json holding only safe fields
  // (ids, kind, mime, display name, size, sha256, internal disk name,
  // created_at). It never contains base64, URLs, or absolute paths.
  async function hashFile(filePath) {
    const hash = crypto.createHash('sha256')
    let size = 0
    for await (const chunk of createReadStream(filePath)) {
      size += chunk.length
      hash.update(chunk)
    }
    return { size, sha256: hash.digest('hex') }
  }
  function metaPayload(requestId, threadId, createdAt, files) {
    return {
      version: 1,
      request_id: requestId,
      ...(threadId ? { thread_id: threadId } : {}),
      created_at_ms: createdAt,
      attachments: [...files.values()].map((rec) => ({ ...publicMeta(rec), disk_name: rec.diskName })),
    }
  }
  async function writeMeta(bucketDir, requestId, threadId, createdAt, files) {
    const tmpPath = path.join(bucketDir, `meta.json.tmp-${crypto.randomBytes(6).toString('hex')}`)
    await fs.writeFile(tmpPath, `${JSON.stringify(metaPayload(requestId, threadId, createdAt, files))}\n`, { flag: 'wx', mode: 0o600 })
    await fs.rename(tmpPath, path.join(bucketDir, 'meta.json'))
  }
  async function removeEntryInside(dirPath, name) {
    const target = path.join(dirPath, name)
    try {
      const stat = await fs.lstat(target)
      if (stat.isSymbolicLink() || !stat.isDirectory()) await fs.rm(target, { force: true })
      else await fs.rm(target, { recursive: true, force: true })
    } catch { /* already gone */ }
  }
  // Restore buckets left by a previous process. Anything we cannot
  // positively validate (bad/missing/tampered metadata, missing or
  // hash-mismatched files, symlinks, expired records) is dropped and
  // its namespaced directory removed. Unrelated files are left alone.
  async function restoreStaged() {
    await ensureRoot().catch(() => {})
    let entries
    try { entries = await fs.readdir(stagingRoot, { withFileTypes: true }) } catch { return }
    entries.sort((a, b) => a.name.localeCompare(b.name))
    const at = nowFn()
    for (const entry of entries) {
      const isSendDir = /^send-[a-f0-9]{18}$/.test(entry.name)
      const isReqDir = /^req-[a-f0-9]{32}$/.test(entry.name)
      if (!isSendDir && !isReqDir) continue
      const target = path.join(stagingRoot, entry.name)
      if (entry.isSymbolicLink() || !entry.isDirectory()) { await removeEntryInside(stagingRoot, entry.name); continue }
      if (isSendDir) { await fs.rm(target, { recursive: true, force: true }).catch(() => {}); continue }
      // Incoming bucket: validate meta.json strictly.
      let meta = null
      try {
        const metaPath = path.join(target, 'meta.json')
        const stat = await fs.lstat(metaPath)
        if (stat.isFile() && stat.size >= 2 && stat.size <= 1024 * 1024) {
          meta = JSON.parse(await fs.readFile(metaPath, 'utf8'))
        }
      } catch { meta = null }
      const createdAtRaw = meta?.created_at_ms
      const requestId = meta?.request_id
      if (!isObject(meta) || meta.version !== 1 || typeof requestId !== 'string' || !SAFE_ID.test(requestId)
        || requestDirName(requestId) !== entry.name || !Number.isFinite(createdAtRaw)
        || !Array.isArray(meta.attachments)) {
        await fs.rm(target, { recursive: true, force: true }).catch(() => {})
        continue
      }
      const createdAt = createdAtRaw > at ? at : createdAtRaw
      if (at - createdAt > limits.ttlMs) { await fs.rm(target, { recursive: true, force: true }).catch(() => {}); continue }
      const threadId = typeof meta.thread_id === 'string' && SAFE_ID.test(meta.thread_id) ? meta.thread_id : undefined
      const files = new Map()
      let total = 0
      for (const att of meta.attachments) {
        if (files.size >= limits.maxAttachments) break
        if (!isObject(att) || typeof att.attachment_id !== 'string' || !ATTACHMENT_ID.test(att.attachment_id)
          || files.has(att.attachment_id)) continue
        const mime = normalizeMime(att.mime_type)
        if (!mime || (att.kind !== 'image' && att.kind !== 'file')) continue
        if (att.kind === 'image' && !IMAGE_EXT.has(mime)) continue
        if (att.kind === 'file' && IMAGE_EXT.has(mime)) continue
        if (!Number.isInteger(att.size_bytes) || att.size_bytes < 1 || att.size_bytes > limits.maxAttachmentBytes) continue
        if (typeof att.sha256 !== 'string' || !/^[a-f0-9]{64}$/.test(att.sha256)) continue
        if (typeof att.file_name !== 'string' || att.file_name !== sanitizeFileName(att.file_name, '')) continue
        const diskRe = new RegExp(`^${att.attachment_id}\\.[a-z0-9]{1,10}$`)
        if (typeof att.disk_name !== 'string' || !diskRe.test(att.disk_name)) continue
        if (total + att.size_bytes > limits.maxTotalBytes) continue
        const filePath = path.join(target, att.disk_name)
        if (!insideRoot(filePath)) continue
        let verified
        try {
          const stat = await fs.lstat(filePath)
          if (!stat.isFile() || stat.isSymbolicLink() || stat.size !== att.size_bytes) continue
          verified = await hashFile(filePath)
        } catch { continue }
        if (verified.size !== att.size_bytes || verified.sha256 !== att.sha256) continue
        total += att.size_bytes
        files.set(att.attachment_id, {
          attachment_id: att.attachment_id, kind: att.kind, mime_type: mime,
          file_name: att.file_name, size_bytes: att.size_bytes, sha256: att.sha256, diskName: att.disk_name,
        })
      }
      // Drop orphan files inside the bucket (anything not meta.json or a
      // verified attachment), then persist the filtered record set.
      try {
        for (const name of await fs.readdir(target)) {
          if (name !== 'meta.json' && ![...files.values()].some((r) => r.diskName === name)) {
            await removeEntryInside(target, name)
          }
        }
      } catch { /* best effort */ }
      if (files.size === 0) { await fs.rm(target, { recursive: true, force: true }).catch(() => {}); continue }
      requests.set(requestId, { createdAt, threadId, files })
      await writeMeta(target, requestId, threadId, createdAt, files).catch(() => {})
    }
  }
  function ensureRestored() {
    if (restored) return Promise.resolve()
    if (!restorePromise) {
      restorePromise = restoreStaged()
        .catch(() => {})
        .then(() => { restored = true })
    }
    return restorePromise
  }
  function startExpiryTimer() {
    if (expiryTimer || disposed) return
    expiryTimer = setInterval(() => {
      void (async () => { await ensureRestored(); await sweepExpired() })().catch(() => {})
    }, limits.sweepIntervalMs)
    expiryTimer.unref?.()
  }

  // Bounded, SSRF-validated HTTPS download to destDir/content.part.
  // Every hop (initial URL and each redirect target) is revalidated:
  // https only, no credentials or fragment, no IP literals (including
  // bare Fake-IP), no localhost/.local/.internal names, and DNS answers
  // must be public or TUN Fake-IP (198.18.0.0/15) with no private/invalid
  // records mixed in. The default transport pins the first validated IP
  // (TLS servername still the original hostname); an injected fetchImpl
  // is used as-is when supplied. One overall deadline covers validation,
  // connect, redirects, and the streamed body. No credentials are ever sent.
  async function downloadToFile(rawUrl, destDir) {
    const validateStep = async (candidate) => {
      if (validateDownloadUrl) {
        const result = await validateDownloadUrl(candidate)
        const addresses = Array.isArray(result?.addresses) && result.addresses.length ? result.addresses.map(String) : null
        // Even a custom validator may not pin us to private or invalid space.
        if (addresses && addresses.some((a) => !isAllowedDownloadAddress(classifyAddress(a)))) {
          throw fail('private_address', 'private_or_invalid_dns')
        }
        return {
          url: result?.url instanceof URL ? result.url : new URL(candidate),
          hostname: result?.hostname || stripBrackets(new URL(candidate).hostname).toLowerCase().replace(/\.$/, ''),
          addresses,
        }
      }
      return validateAttachmentUrl(candidate, lookup)
    }
    let current
    try { current = new URL(String(rawUrl)) } catch { throw fail('invalid_download_url', 'download_url is not a valid URL', TypeError) }
    const controller = new AbortController()
    const deadline = Date.now() + limits.fetchTimeoutMs
    const timer = setTimeout(() => controller.abort(), limits.fetchTimeoutMs)
    timer.unref?.()
    const destPath = path.join(destDir, 'content.part')
    try {
      for (let hop = 0; ; hop++) {
        const validated = await withDeadline(validateStep(current.href), deadline)
        current = validated.url
        let res
        try {
          if (fetchFn) {
            res = await withDeadline(fetchFn(current.href, {
              redirect: 'manual',
              signal: controller.signal,
              headers: { accept: '*/*', 'user-agent': 'alma-dot-plugin-attachments' },
            }), deadline)
          } else {
            const addresses = validated.addresses?.length
              ? validated.addresses
              : await withDeadline(resolvePublicAddresses(validated.hostname, lookup), deadline)
            res = await withDeadline(httpsTransport({
              url: current,
              hostname: validated.hostname,
              servername: validated.hostname,
              addresses,
              pinnedAddress: addresses[0],
              port: Number(current.port || 443),
              path: `${current.pathname}${current.search}`,
              headers: { accept: '*/*', 'user-agent': 'alma-dot-plugin-attachments', host: current.host },
              signal: controller.signal,
            }), deadline)
          }
        } catch (error) {
          if (error?.code === 'download_failed') throw error
          throw fail('download_failed', 'file download failed')
        }
        const status = Number(res?.status ?? res?.statusCode) || 0
        if (REDIRECT_STATUSES.has(status)) {
          const location = getHeader(res.headers, 'location')
          await cancelBody(res)
          if (!location) throw fail('download_failed', 'file download returned a redirect without a location')
          if (hop >= limits.maxRedirects) throw fail('download_redirect_limit', 'file download exceeded the redirect limit')
          try { current = new URL(location, current) } catch { throw fail('invalid_download_url', 'download redirect location is not a valid URL') }
          continue
        }
        if (status < 200 || status >= 300) throw fail('download_failed', `file download failed with HTTP status ${status || 'unknown'}`)
        const declaredLength = Number(getHeader(res.headers, 'content-length'))
        if (Number.isFinite(declaredLength) && declaredLength > limits.maxAttachmentBytes) {
          await cancelBody(res)
          throw fail('download_too_large', 'downloaded file exceeds the size limit')
        }
        let handle
        try { handle = await fs.open(destPath, 'wx', 0o600) } catch { throw fail('download_failed', 'file download failed') }
        const hash = crypto.createHash('sha256')
        let size = 0
        const writeChunk = async (chunk) => {
          if (Date.now() > deadline || controller.signal.aborted) throw fail('download_failed', 'file download timed out')
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
          size += buf.length
          if (size > limits.maxAttachmentBytes) throw fail('download_too_large', 'downloaded file exceeds the size limit')
          hash.update(buf)
          for (let written = 0; written < buf.length;) {
            const { bytesWritten } = await handle.write(buf, written, buf.length - written)
            if (bytesWritten <= 0) throw fail('download_failed', 'file download failed')
            written += bytesWritten
          }
        }
        // Unified bounded iteration: reader, async iterator (native
        // https streams), arrayBuffer fallback, or a bare chunk. Every
        // next() races the overall deadline; cancellation is fired
        // without awaiting so a hung generator cannot block cleanup.
        let cancelIteration = () => {}
        try {
          if (res.body && typeof res.body.getReader === 'function') {
            const reader = res.body.getReader()
            cancelIteration = () => { try { Promise.resolve(reader.cancel()).catch(() => {}) } catch { /* best effort */ } }
            for (;;) {
              const { done, value } = await withDeadline(reader.read(), deadline)
              if (done) break
              await writeChunk(value)
            }
          } else if (res.body && typeof res.body[Symbol.asyncIterator] === 'function') {
            const iterator = res.body[Symbol.asyncIterator]()
            cancelIteration = () => {
              try { Promise.resolve(iterator.return?.()).catch(() => {}) } catch { /* best effort */ }
              try { res.body?.destroy?.() } catch { /* best effort */ }
            }
            for (;;) {
              const { done, value } = await withDeadline(iterator.next(), deadline)
              if (done) break
              await writeChunk(value)
            }
          } else if (typeof res?.[Symbol.asyncIterator] === 'function') {
            const iterator = res[Symbol.asyncIterator]()
            cancelIteration = () => {
              try { Promise.resolve(iterator.return?.()).catch(() => {}) } catch { /* best effort */ }
              try { res.destroy?.() } catch { /* best effort */ }
            }
            for (;;) {
              const { done, value } = await withDeadline(iterator.next(), deadline)
              if (done) break
              await writeChunk(value)
            }
          } else if (typeof res.arrayBuffer === 'function') {
            const buf = Buffer.from(await withDeadline(res.arrayBuffer(), deadline))
            if (buf.length > limits.maxAttachmentBytes) throw fail('download_too_large', 'downloaded file exceeds the size limit')
            await writeChunk(buf)
          } else if (res.body) {
            await writeChunk(res.body)
          } else {
            throw fail('download_failed', 'file download returned no body')
          }
        } catch (error) {
          cancelIteration()
          await cancelBody(res)
          if (error?.code === 'download_too_large' || error?.code === 'download_failed') throw error
          throw fail('download_failed', 'file download failed')
        } finally {
          await handle.close().catch(() => {})
        }
        if (size === 0) throw fail('empty_attachment', 'downloaded file is empty')
        return { tempPath: destPath, size, sha256: hash.digest('hex') }
      }
    } catch (error) {
      await fs.rm(destPath, { force: true }).catch(() => {})
      // Never leak transport/filesystem error text (it can embed paths).
      if (error?.code && KNOWN_ERROR_CODES.has(error.code)) throw error
      throw fail('download_failed', 'file download failed')
    } finally {
      clearTimeout(timer)
    }
  }

  async function headBytes(filePath, count = 16) {
    const handle = await fs.open(filePath, 'r')
    try {
      const buf = Buffer.alloc(count)
      const { bytesRead } = await handle.read(buf, 0, count, 0)
      return buf.subarray(0, bytesRead)
    } finally { await handle.close() }
  }

  function publicMeta(rec) {
    return {
      attachment_id: rec.attachment_id,
      kind: rec.kind,
      mime_type: rec.mime_type,
      file_name: rec.file_name,
      size_bytes: rec.size_bytes,
      sha256: rec.sha256,
    }
  }

  // Extract staging candidates from one content part, or return null to ignore.
  function partSource(part) {
    if (!isObject(part) || typeof part.type !== 'string') return null
    if (part.type === 'image_url' || part.type === 'input_image' || part.type === 'image') {
      const url = typeof part.image_url === 'string' ? part.image_url
        : isObject(part.image_url) ? part.image_url.url
        : part.url ?? part.image ?? part.source?.url
      const data = part.source?.data ?? part.data
      const mime = part.source?.media_type ?? part.media_type ?? part.mimeType
      if (typeof url !== 'string' && typeof data === 'string' && /^image\/(png|jpe?g|gif|webp)$/i.test(mime)) {
        return { family: 'image', url: 'data:' + mime + ';base64,' + data }
      }
      return { family: 'image', url }
    }
    if (part.type === 'file' || part.type === 'input_file') {
      const file = isObject(part.file) ? part.file : part
      return {
        family: 'file',
        fileData: file.file_data ?? file.fileData ?? part.file_data,
        downloadUrl: file.download_url ?? file.downloadUrl ?? part.download_url ?? part.downloadUrl,
        fileId: file.file_id ?? file.fileId ?? part.file_id,
        declaredMime: file.mime_type ?? file.mimeType ?? file.mime ?? part.mime_type,
        fileName: file.filename ?? file.file_name ?? file.name ?? part.filename ?? part.file_name,
      }
    }
    return null
  }

  async function prepareAttachments({ requestId, request_id, messages, threadId, thread_id, allowMissingImages = false } = {}) {
    requestId = requestId ?? request_id
    threadId = threadId ?? thread_id
    checkedId(requestId, 'requestId')
    if (threadId !== undefined && threadId !== null) checkedId(threadId, 'threadId')
    if (!Array.isArray(messages)) throw new TypeError('messages must be an array')
    await ensureRestored()
    await sweepExpired()
    const userMessage = [...messages].reverse().find((m) => isObject(m) && m.role === 'user')
    if (!userMessage) throw fail('no_user_message', 'a current user message is required', TypeError)
    const base = { request_id: requestId, ...(threadId ? { thread_id: threadId } : {}) }
    if (typeof userMessage.content === 'string') return { ...base, attachments: [] }
    if (!Array.isArray(userMessage.content)) throw new TypeError('user message content must be a string or an array of parts')

    const sources = []
    for (const part of userMessage.content) {
      const source = partSource(part)
      if (source) sources.push(source)
    }
    if (sources.length === 0) return { ...base, attachments: [] }
    if (sources.length > limits.maxAttachments) {
      throw fail('too_many_attachments', `at most ${limits.maxAttachments} attachments per request are supported`)
    }

    if (requests.has(requestId)) await removeRequest(requestId)
    await ensureRoot()
    const bucketDir = path.join(stagingRoot, requestDirName(requestId))
    await fs.mkdir(bucketDir, { recursive: true, mode: 0o700 })
    const staged = new Map()
    const metadata = []
    let totalBytes = 0
    let committedAt
    try {
      for (let index = 0; index < sources.length; index++) {
        const source = sources[index]
        const attachmentId = `att_${crypto.randomBytes(12).toString('base64url')}`
        let buffer; let downloaded; let declaredMime; let sniffed
        let classification
        try {
          if (source.family === 'image' && typeof source.url === 'string' && /^https:\/\//i.test(source.url)) {
            downloaded = await downloadToFile(source.url, bucketDir)
            sniffed = sniffMime(await headBytes(downloaded.tempPath))
            declaredMime = sniffed
          } else if (source.family === 'image') {
            if (typeof source.url !== 'string' || !/^data:/i.test(source.url.trim())) {
              throw fail('unsupported_attachment', 'image attachments must be inline base64 data URLs')
            }
            const decoded = decodeDataUrl(source.url, limits.maxAttachmentBytes)
            buffer = decoded.buffer; declaredMime = decoded.declaredMime
            sniffed = sniffMime(buffer)
          } else if (typeof source.fileData === 'string') {
            if (!/^data:/i.test(source.fileData.trim())) {
              throw fail('unsupported_attachment', 'file attachments must be inline base64 data URLs')
            }
            const decoded = decodeDataUrl(source.fileData, limits.maxAttachmentBytes)
            buffer = decoded.buffer
            declaredMime = checkedMime(source.declaredMime) || decoded.declaredMime
            sniffed = sniffMime(buffer)
          } else if (typeof source.downloadUrl === 'string' && source.downloadUrl.trim()) {
            declaredMime = checkedMime(source.declaredMime)
            downloaded = await downloadToFile(source.downloadUrl, bucketDir)
            sniffed = sniffMime(await headBytes(downloaded.tempPath))
          } else {
            // file_id-only parts carry no bytes we may fetch (there is no
            // trusted retrieval API for them here), so fail closed.
            throw fail('unsupported_attachment', 'file attachment has no inline data or download_url')
          }
          classification = classify({ declaredMime, sniffed, imagePart: source.family === 'image' })
        } catch (error) {
          // Only mixed text/image requests can proceed without an image.
          // Keep the position, never the failed URL, path or raw error.
          if (!allowMissingImages || source.family !== 'image' || !RECOVERABLE_IMAGE_ERRORS.has(error?.code)) throw error
          if (downloaded) await fs.rm(downloaded.tempPath, { force: true })
          metadata.push({ kind: 'image', unavailable: true, position: index + 1 })
          continue
        }
        const { kind, mime } = classification
        const size = downloaded ? downloaded.size : buffer.length
        totalBytes += size
        if (totalBytes > limits.maxTotalBytes) throw fail('total_too_large', 'attachments exceed the total size limit for one request')
        const cleanRaw = sanitizeFileName(source.fileName, '')
        const mimeExt = MIME_EXT.get(mime)
        const nameExt = extensionOf(cleanRaw)
        const ext = (mimeExt && mimeExt !== '.bin') ? mimeExt : (nameExt ? `.${nameExt}` : (mimeExt || '.bin'))
        const diskName = `${attachmentId}${ext}`
        const destPath = path.join(bucketDir, diskName)
        if (!insideRoot(destPath)) throw fail('unsupported_attachment', 'invalid attachment destination')
        let sha256
        if (downloaded) {
          await fs.rename(downloaded.tempPath, destPath)
          sha256 = downloaded.sha256
          const stat = await fs.stat(destPath)
          if (!stat.isFile() || stat.size !== size) throw fail('attachment_not_found', 'staged attachment is missing')
        } else {
          await fs.writeFile(destPath, buffer, { flag: 'wx', mode: 0o600 })
          sha256 = sha256Hex(buffer)
        }
        const fallbackName = `${kind === 'image' ? 'image' : 'file'}-${index + 1}`
        const fileName = withExtension(sanitizeFileName(source.fileName, fallbackName), mimeExt || ext)
        staged.set(attachmentId, {
          attachment_id: attachmentId, kind, mime_type: mime, file_name: fileName,
          size_bytes: size, sha256, diskName,
        })
        metadata.push(publicMeta(staged.get(attachmentId)))
      }
      if (!staged.size) {
        await fs.rm(bucketDir, { recursive: true, force: true })
        return { ...base, attachments: metadata }
      }
      // Persist safe metadata before committing in memory, so a restart
      // can restore exactly these records (after hash verification).
      committedAt = nowFn()
      await writeMeta(bucketDir, requestId, threadId || undefined, committedAt, staged)
    } catch (error) {
      // Fail closed: partial staging for this request is removed entirely.
      await fs.rm(bucketDir, { recursive: true, force: true }).catch(() => {})
      if (error?.code && KNOWN_ERROR_CODES.has(error.code)) throw error
      throw fail('attachment_stage_failed', 'could not stage attachments')
    }
    requests.set(requestId, { createdAt: committedAt ?? nowFn(), threadId: threadId || undefined, files: staged })
    return { ...base, attachments: metadata }
  }

  async function read({ request_id, requestId, attachment_id: attachmentId, offset = 0, limit } = {}) {
    requestId = requestId ?? request_id
    checkedId(requestId, 'request_id')
    if (typeof attachmentId !== 'string' || !ATTACHMENT_ID.test(attachmentId)) {
      throw fail('invalid_argument', 'attachment_id is not valid', TypeError)
    }
    if (!Number.isInteger(offset) || offset < 0) throw fail('invalid_argument', 'offset must be a non-negative integer', TypeError)
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1)) {
      throw fail('invalid_argument', 'limit must be a positive integer', TypeError)
    }
    await ensureRestored()
    const expired = await sweepExpired()
    if (expired.has(requestId)) throw fail('attachment_expired', 'staged attachment has expired')
    const entry = requests.get(requestId)
    const rec = entry?.files.get(attachmentId)
    if (!rec) throw fail('attachment_not_found', 'staged attachment not found')
    if (offset > rec.size_bytes) throw fail('offset_out_of_range', 'offset is beyond the end of the attachment')
    let wanted = limit ?? (rec.kind === 'image' ? limits.maxReadBytes : limits.defaultChunkBytes)
    wanted = Math.min(wanted, limits.maxReadBytes, rec.size_bytes - offset)
    const filePath = path.join(stagingRoot, requestDirName(requestId), rec.diskName)
    if (!insideRoot(filePath)) throw fail('attachment_not_found', 'staged attachment not found')
    let data
    try {
      const lst = await fs.lstat(filePath)
      if (!lst.isFile() || lst.isSymbolicLink()) throw fail('attachment_not_found', 'staged attachment not found')
      const handle = await fs.open(filePath, 'r')
      try {
        const stat = await handle.stat()
        if (!stat.isFile() || stat.size !== rec.size_bytes) throw fail('attachment_not_found', 'staged attachment is missing')
        const buf = Buffer.alloc(wanted)
        const { bytesRead } = await handle.read(buf, 0, wanted, offset)
        data = buf.subarray(0, bytesRead)
      } finally { await handle.close() }
    } catch (error) {
      if (error?.code === 'attachment_not_found') throw error
      throw fail('attachment_not_found', 'staged attachment not found')
    }
    const nextOffset = offset + data.length
    const complete = nextOffset >= rec.size_bytes
    const meta = {
      request_id: requestId,
      attachment_id: rec.attachment_id,
      kind: rec.kind,
      mime_type: rec.mime_type,
      file_name: rec.file_name,
      size_bytes: rec.size_bytes,
      offset,
      bytes_read: data.length,
      next_offset: complete ? null : nextOffset,
      complete,
    }
    if (rec.kind === 'image' && offset === 0 && complete && data.length > 0) {
      return { ...meta, content: [{ type: 'image', data: data.toString('base64'), mimeType: rec.mime_type }] }
    }
    const envelope = { attachment_id: rec.attachment_id, offset, data_base64: data.toString('base64'), next_offset: meta.next_offset }
    return { ...meta, data_base64: envelope.data_base64, content: [{ type: 'text', text: JSON.stringify(envelope) }] }
  }

  async function send({ thread_id, threadId, file, caption } = {}) {
    threadId = threadId ?? thread_id
    checkedId(threadId, 'thread_id')
    if (!isObject(file)) throw fail('invalid_argument', 'file must be an object with a download_url', TypeError)
    const downloadUrl = file.download_url ?? file.downloadUrl
    if (typeof downloadUrl !== 'string' || !downloadUrl.trim() || downloadUrl.length > 4096) {
      throw fail('invalid_argument', 'file.download_url must be a non-empty HTTPS URL string', TypeError)
    }
    const fileId = file.file_id ?? file.fileId
    if (fileId !== undefined && fileId !== null
      && (typeof fileId !== 'string' || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$/.test(fileId))) {
      throw fail('invalid_argument', 'file.file_id is not valid', TypeError)
    }
    const declaredMime = checkedMime(file.mime_type ?? file.mimeType)
    const rawName = file.file_name ?? file.filename ?? file.fileName ?? file.name
    if (rawName !== undefined && rawName !== null && typeof rawName !== 'string') {
      throw fail('invalid_argument', 'file.file_name must be a string', TypeError)
    }
    let captionText
    if (caption !== undefined && caption !== null) {
      if (typeof caption !== 'string') throw fail('invalid_argument', 'caption must be a string', TypeError)
      captionText = caption.trim()
      if (captionText.length > limits.maxCaptionChars) throw fail('invalid_argument', 'caption is too long', TypeError)
      if (!captionText) captionText = undefined
      // Alma trims the assembled text after flag parsing (see alma-cli
      // notify handling), so a leading-space guard keeps a caption that
      // starts with '-' from being parsed as a CLI flag.
      else if (/^--?[A-Za-z]/.test(captionText)) captionText = ` ${captionText}`
    }
    if (typeof runner !== 'function') throw fail('runner_not_configured', 'Alma CLI runner is not configured')

    await ensureRestored()
    await ensureRoot()
    const tempDir = path.join(stagingRoot, `send-${crypto.randomBytes(9).toString('hex')}`)
    await fs.mkdir(tempDir, { recursive: true, mode: 0o700 })
    sendTemps.add(tempDir)
    try {
      const downloaded = await downloadToFile(downloadUrl, tempDir)
      const sniffed = sniffMime(await headBytes(downloaded.tempPath))
      const { kind, mime } = classify({ declaredMime, sniffed })
      const mode = kind === 'image' ? 'photo' : 'file'
      const cleanName = sanitizeFileName(rawName, '')
      let ext = MIME_EXT.get(mime)
      if (!ext || ext === '.bin') {
        const fromName = extensionOf(cleanName)
        ext = fromName ? `.${fromName}` : '.bin'
      }
      const safeBase = cleanName.replace(/\.[^.]*$/, '').trim().replace(/^[-.]+/, '') || 'content'
      const finalPath = path.join(tempDir, safeBase + ext)
      if (!insideRoot(finalPath)) throw fail('download_failed', 'invalid download destination')
      await fs.rename(downloaded.tempPath, finalPath)
      const fileName = cleanName || (fileId ? `file-${sha256Hex(fileId).slice(0, 12)}${ext}` : `download${ext}`)
      const result = await runner(['send', mode, '--thread', threadId, finalPath, ...(captionText ? [captionText] : [])])
      if (result?.code || result?.signal) throw fail('alma_send_failed', 'Alma CLI could not send the file')
      return {
        ok: true,
        thread_id: threadId,
        kind: mode,
        mime_type: mime,
        file_name: fileName,
        size_bytes: downloaded.size,
        sha256: downloaded.sha256,
      }
    } finally {
      sendTemps.delete(tempDir)
      await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {})
    }
  }

  async function cleanup({ request_id: requestId } = {}) {
    await ensureRestored()
    await sweepExpired()
    if (requestId !== undefined) {
      checkedId(requestId, 'request_id')
      await removeRequest(requestId)
      return { ok: true, request_id: requestId }
    }
    for (const id of [...requests.keys()]) await removeRequest(id)
    for (const tempDir of [...sendTemps]) {
      sendTemps.delete(tempDir)
      await fs.rm(tempDir, { recursive: true, force: true }).catch(() => {})
    }
    // Sweep orphaned staging dirs from a previous process. Only our own
    // namespaced patterns are removed, never the caller-supplied dir.
    try {
      for (const entry of await fs.readdir(stagingRoot)) {
        if (/^req-[a-f0-9]{32}$/.test(entry) || /^send-[a-f0-9]{18}$/.test(entry)) {
          await fs.rm(path.join(stagingRoot, entry), { recursive: true, force: true }).catch(() => {})
        }
      }
    } catch { /* root may not exist yet */ }
    return { ok: true }
  }

  // Safe shutdown: stop the expiry timer only. Staged incoming
  // documents and their meta.json are deliberately left on disk so a
  // restarted process (same dir) restores pending chats. Use
  // cleanup() when staged files should actually be destroyed.
  async function dispose() {
    if (expiryTimer) { clearInterval(expiryTimer); expiryTimer = null }
    disposed = true
    return { ok: true }
  }

  // Restore runs in the background from creation; `ready` resolves once
  // staged buckets from any previous process have been loaded/pruned.
  // Every public method also awaits it before touching staging.
  const ready = ensureRestored()
  startExpiryTimer()
  return { prepareAttachments, read, send, cleanup, dispose, ready }
}

export default createAttachments
