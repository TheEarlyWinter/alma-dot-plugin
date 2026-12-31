import crypto from 'node:crypto'
import dns from 'node:dns'
import https from 'node:https'
import net from 'node:net'

const FAKE_IP_FIRST = 198
const FAKE_IP_SECOND = 18

let sharedWebhookAgent = null

function getWebhookAgent() {
  if (!sharedWebhookAgent) {
    sharedWebhookAgent = new https.Agent({
      keepAlive: true,
      keepAliveMsecs: 30_000,
      maxSockets: 8,
      maxFreeSockets: 4,
      scheduling: 'lifo',
    })
  }
  return sharedWebhookAgent
}

export function destroyWebhookAgent() {
  if (!sharedWebhookAgent) return
  try { sharedWebhookAgent.destroy() } catch {}
  sharedWebhookAgent = null
}

export function parseWebhookSecret(secret) {
  if (typeof secret !== 'string' || !secret.startsWith('whsec_')) return null
  const encoded = secret.slice(6)
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(encoded) || encoded.length % 4 === 1) return null
  const key = Buffer.from(encoded, 'base64')
  if (key.length < 24 || key.length > 64) return null
  if (key.toString('base64').replace(/=+$/, '') !== encoded.replace(/=+$/, '')) return null
  return key
}

export function signWebhook(secret, webhookId, timestamp, body) {
  const key = Buffer.isBuffer(secret) ? secret : parseWebhookSecret(secret)
  if (!key) throw new Error('Invalid webhook secret')
  const digest = crypto.createHmac('sha256', key).update(`${webhookId}.${timestamp}.${body}`).digest('base64')
  return `v1,${digest}`
}

function safeEqual(a, b) {
  const aa = Buffer.from(String(a))
  const bb = Buffer.from(String(b))
  return aa.length === bb.length && crypto.timingSafeEqual(aa, bb)
}

export function verifyWebhook(secret, headers, body, { nowMs = Date.now(), toleranceSec = 300 } = {}) {
  const keys = (Array.isArray(secret) ? secret : [secret])
    .map((candidate) => (Buffer.isBuffer(candidate) ? candidate : parseWebhookSecret(candidate)))
    .filter(Boolean)
  if (!keys.length) return false
  const id = headers?.['webhook-id'] || headers?.['Webhook-Id']
  const timestamp = headers?.['webhook-timestamp'] || headers?.['Webhook-Timestamp']
  const signature = headers?.['webhook-signature'] || headers?.['Webhook-Signature']
  if (typeof id !== 'string' || typeof timestamp !== 'string' || typeof signature !== 'string') return false
  if (!/^\d+$/.test(timestamp)) return false
  if (Math.abs(Math.floor(nowMs / 1000) - Number(timestamp)) > toleranceSec) return false
  const candidates = signature.split(/\s+/).filter(Boolean)
  return keys.some((key) => {
    const expected = signWebhook(key, id, timestamp, body)
    return candidates.some((candidate) => {
      const [version, value] = candidate.split(',', 2)
      return version === 'v1' && value && safeEqual(`v1,${value}`, expected)
    })
  })
}

function rotationSecretEntries({ secret, previousSecret, previousSecrets, previousSecretExpiresAt }, nowMs) {
  const entries = []
  const push = (candidate, expiresAt) => {
    let value = candidate
    let candidateExpiresAt = expiresAt
    if (candidate && typeof candidate === 'object' && !Buffer.isBuffer(candidate)) {
      value = candidate.secret ?? candidate.value
      candidateExpiresAt = candidate.expiresAt ?? candidate.previousSecretExpiresAt ?? candidate.until ?? expiresAt
    }
    if (typeof value !== 'string' && !Buffer.isBuffer(value)) return
    if (candidateExpiresAt != null && candidateExpiresAt <= nowMs) return
    if (!entries.some((entry) => entry === value || (Buffer.isBuffer(entry) && Buffer.isBuffer(value) && entry.equals(value)))) entries.push(value)
  }
  push(secret)
  if (previousSecret !== undefined) push(previousSecret, previousSecretExpiresAt)
  if (Array.isArray(previousSecrets)) for (const entry of previousSecrets) push(entry)
  return entries
}

export function buildWebhookSignature({ secret, previousSecret, previousSecrets, previousSecretExpiresAt, webhookId, timestamp, body, nowMs = Date.now() }) {
  const secrets = rotationSecretEntries({ secret, previousSecret, previousSecrets, previousSecretExpiresAt }, nowMs)
  return [...new Set(secrets.map((candidate) => signWebhook(candidate, webhookId, timestamp, body)))].join(' ')
}

export function isFakeIp(ip) {
  if (!net.isIPv4(ip)) return false
  const [a, b] = ip.split('.').map(Number)
  return a === FAKE_IP_FIRST && b >= FAKE_IP_SECOND && b <= FAKE_IP_SECOND + 1
}

function ipv4Public(ip) {
  const [a, b, c] = ip.split('.').map(Number)
  if (![a, b, c].every(Number.isInteger)) return false
  if (isFakeIp(ip)) return false
  if (a === 0 || a === 10 || a === 127 || a >= 224) return false
  if (a === 100 && b >= 64 && b <= 127) return false
  if (a === 169 && b === 254) return false
  if (a === 172 && b >= 16 && b <= 31) return false
  if (a === 192 && (b === 0 || b === 168)) return false
  if (a === 192 && b === 88 && c === 99) return false
  if (a === 198 && (b === 18 || b === 19)) return false
  if (a === 198 && b === 51 && c === 100) return false
  if (a === 203 && b === 0 && c === 113) return false
  return true
}

function ipv6Groups(ip) {
  const lower = ip.toLowerCase().split('%')[0]
  if (lower.includes('.')) return null
  const halves = lower.split('::')
  if (halves.length > 2) return null
  const left = halves[0] ? halves[0].split(':').filter(Boolean) : []
  const right = halves.length === 2 && halves[1] ? halves[1].split(':').filter(Boolean) : []
  const missing = 8 - left.length - right.length
  if ((halves.length === 1 && missing !== 0) || missing < 0) return null
  const parts = halves.length === 1 ? left : [...left, ...Array(missing).fill('0'), ...right]
  if (parts.length !== 8 || parts.some((part) => !/^[0-9a-f]{1,4}$/.test(part))) return null
  return parts.map((part) => parseInt(part, 16))
}

function ipv6Public(ip) {
  const g = ipv6Groups(ip)
  if (!g) return false
  if (g.slice(0, 5).every((x) => x === 0) && (g[5] === 0 || g[5] === 0xffff)) return false
  if (g[0] === 0x2002 || (g[0] === 0x2001 && (g[1] === 0 || g[1] === 0x0db8))) return false
  if (g[0] === 0x3fff) return false
  return g[0] >= 0x2000 && g[0] <= 0x3fff
}

export function classifyAddress(address) {
  const family = net.isIP(address)
  if (!family) return 'invalid'
  if (family === 4) return isFakeIp(address) ? 'fake-ip' : ipv4Public(address) ? 'public' : 'private'
  return ipv6Public(address) ? 'public' : 'private'
}

function stripBrackets(hostname) { return String(hostname).replace(/^\[|\]$/g, '') }
function isDeniedHostname(hostname) {
  const host = stripBrackets(hostname).toLowerCase().replace(/\.$/, '')
  return host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local') || host.endsWith('.internal')
}

export async function validateCallbackUrl(rawUrl, { lookup = dns.promises.lookup } = {}) {
  let url
  try { url = new URL(rawUrl) } catch { throw Object.assign(new Error('invalid_url'), { code: 'invalid_url' }) }
  if (url.protocol !== 'https:' || url.username || url.password || url.hash) throw Object.assign(new Error('https_required'), { code: 'https_required' })
  const hostname = stripBrackets(url.hostname).toLowerCase()
  if (isDeniedHostname(hostname)) throw Object.assign(new Error('private_hostname'), { code: 'private_address' })
  const literalFamily = net.isIP(hostname)
  if (literalFamily) {
    const kind = classifyAddress(hostname)
    throw Object.assign(new Error(kind === 'private' || kind === 'fake-ip' ? 'private_ip_literal' : 'ip_literals_not_allowed'), { code: 'private_address' })
  }
  let records
  try {
    records = await lookup(hostname, { all: true, verbatim: true })
  } catch {
    throw Object.assign(new Error('dns_lookup_failed'), { code: 'unreachable' })
  }
  if (!Array.isArray(records)) records = [records]
  const kinds = records.map((record) => classifyAddress(record.address))
  if (!kinds.length || kinds.includes('private') || kinds.includes('invalid')) throw Object.assign(new Error('private_or_invalid_dns'), { code: 'private_address' })
  if (kinds.includes('fake-ip')) {
    // Mihomo/Clash TUN Fake-IP is allowed only for a hostname; never allow a bare Fake-IP URL.
    return { url, hostname, mode: 'fake-ip', addresses: records.map((x) => x.address) }
  }
  if (kinds.some((kind) => kind !== 'public')) throw Object.assign(new Error('private_or_invalid_dns'), { code: 'private_address' })
  return { url, hostname, mode: 'public', addresses: records.map((x) => x.address) }
}

function responseBody(res, maxBytes = 128 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let size = 0
    res.on('data', (chunk) => {
      size += chunk.length
      if (size > maxBytes) { reject(new Error('webhook response too large')); res.destroy(); return }
      chunks.push(chunk)
    })
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    res.on('error', reject)
  })
}

export function postSignedWebhook({ callbackUrl, secret, previousSecret, previousSecrets, previousSecretExpiresAt, subscriptionId, event, transport = postHttps, nowMs = Date.now() }) {
  const webhookId = event.eventId || `msg_${crypto.randomBytes(16).toString('hex')}`
  const timestamp = String(Math.floor(nowMs / 1000))
  const body = JSON.stringify(event)
  const headers = {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(body),
    'webhook-id': webhookId,
    'webhook-timestamp': timestamp,
    'webhook-signature': buildWebhookSignature({ secret, previousSecret, previousSecrets, previousSecretExpiresAt, webhookId, timestamp, body, nowMs }),
    'X-MCP-Subscription-Id': subscriptionId,
  }
  return transport({ callbackUrl, body, headers })
}

async function postHttps({ callbackUrl, body, headers }) {
  const target = await validateCallbackUrl(callbackUrl)
  const ip = target.mode === 'public' ? target.addresses[0] : undefined
  return new Promise((resolve) => {
    const req = https.request({
      hostname: ip || target.hostname, // Fake-IP stays routed through the original DNS name/TUN resolver.
      port: Number(target.url.port || 443),
      path: `${target.url.pathname}${target.url.search}`,
      method: 'POST',
      agent: getWebhookAgent(),
      headers: { ...headers, host: target.url.host },
      servername: target.hostname,
      timeout: 10000,
      ...(ip ? { lookup: (_hostname, _options, callback) => callback(null, ip, net.isIP(ip)) } : {}),
    }, async (res) => {
      try {
        const response = await responseBody(res)
        if (res.statusCode >= 300 && res.statusCode < 400) return resolve({ ok: false, status: res.statusCode, body: '', reason: 'redirect' })
        resolve({ ok: res.statusCode >= 200 && res.statusCode < 300, status: res.statusCode, body: response })
      } catch {
        resolve({ ok: false, status: res.statusCode || 0, body: '', reason: 'response_error' })
      }
    })
    const timer = setTimeout(() => req.destroy(Object.assign(new Error('timeout'), { code: 'ETIMEDOUT' })), 10000)
    req.on('error', (error) => {
      clearTimeout(timer)
      resolve({ ok: false, status: 0, body: '', reason: error.code === 'ETIMEDOUT' ? 'timeout' : 'network' })
    })
    req.on('close', () => clearTimeout(timer))
    req.end(body)
  })
}

export async function deliverWithRetry({ callbackUrl, secret, previousSecret, previousSecrets, previousSecretExpiresAt, subscriptionId, event, transport = postHttps, onGone = async () => {}, sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)) }) {
  const waits = [0, 2000, 4000] // attempts at approximately t=0s, t=2s, and t=6s
  let result
  for (let i = 0; i < waits.length; i++) {
    if (waits[i]) await sleep(waits[i])
    result = await postSignedWebhook({ callbackUrl, secret, previousSecret, previousSecrets, previousSecretExpiresAt, subscriptionId, event, transport })
    if (result.ok) return result
    if (result.status === 410) {
      await onGone(subscriptionId)
      return result
    }
    const retryable = result.status === 0 || result.status === 408 || result.status === 429 || result.status >= 500
    if (!retryable || i === waits.length - 1) return result
  }
  return result
}
