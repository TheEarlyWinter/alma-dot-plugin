import fs from 'node:fs/promises'
import path from 'node:path'
import os from 'node:os'
import { randomBytes } from 'node:crypto'

const MAX_KNOWN_DOT_THREADS = 64
const MAX_NOTIFY_IDEMPOTENCY = 200
const NOTIFY_IDEMPOTENCY_TTL_MS = 24 * 60 * 60 * 1000

export function isNotifyThreadId(value) {
  return typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9_-]{5,100}$/.test(value)
}

function timeMs(value) { return typeof value === 'number' ? value : Date.parse(value) }
function keepRecent(entries, timeField, limit) {
  return entries.filter(([, record]) => Number.isFinite(timeMs(record?.[timeField])))
    .sort((a, b) => timeMs(b[1][timeField]) - timeMs(a[1][timeField]))
    .slice(0, limit)
}
function isFreshNotifyRecord(record, now) {
  const createdAt = timeMs(record?.createdAt)
  return createdAt <= now && now - createdAt < NOTIFY_IDEMPOTENCY_TTL_MS
}

export function latestKnownDotThread(knownDotThreads) {
  const entries = Object.entries(knownDotThreads ?? {}).filter(([id]) => isNotifyThreadId(id))
  return keepRecent(entries, 'lastSeenAt', 1)[0]?.[0]
}

export function defaultState() {
  return {
    version: 1,
    clients: {},
    accessTokens: {},
    refreshTokens: {},
    subscriptions: {},
    verifications: {},
    oauthCredentials: null,
    tasks: {},
    taskCursor: {},
    knownDotThreads: {},
    notifyIdempotency: {},
  }
}

function clone(value) { return structuredClone(value) }
function token(bytes = 32) { return randomBytes(bytes).toString('base64url') }

export function defaultStatePath(home = os.homedir()) {
  return path.join(home, '.config', 'alma-dot-plugin', 'state.json')
}

export class StateStore {
  #queue = Promise.resolve()
  #state
  #loaded = false

  constructor(statePath = process.env.ALMA_DOT_STATE_PATH || defaultStatePath()) {
    this.path = path.resolve(statePath)
  }

  async init() {
    if (this.#loaded) return this
    await fs.mkdir(path.dirname(this.path), { recursive: true, mode: 0o700 })
    try {
      const raw = await fs.readFile(this.path, 'utf8')
      const parsed = JSON.parse(raw)
      this.#state = { ...defaultState(), ...parsed }
    } catch (error) {
      if (error?.code !== 'ENOENT') throw new Error(`Cannot read Alma Dot state: ${error.message}`)
      this.#state = defaultState()
    }
    this.#loaded = true
    return this
  }

  async read(selector = (state) => state) {
    await this.init()
    await this.#queue
    return clone(selector(clone(this.#state)))
  }

  async transaction(mutator) {
    await this.init()
    let resolveResult
    let rejectResult
    const result = new Promise((resolve, reject) => { resolveResult = resolve; rejectResult = reject })
    this.#queue = this.#queue.then(async () => {
      const draft = clone(this.#state)
      try {
        const value = await mutator(draft)
        await this.#writeAtomic(draft)
        this.#state = draft
        resolveResult(clone(value))
      } catch (error) {
        rejectResult(error)
      }
    })
    await this.#queue
    return result
  }

  async #writeAtomic(state) {
    await fs.mkdir(path.dirname(this.path), { recursive: true, mode: 0o700 })
    const temp = `${this.path}.tmp-${process.pid}-${token(6)}`
    const handle = await fs.open(temp, 'wx', 0o600)
    try {
      await handle.writeFile(`${JSON.stringify(state, null, 2)}\n`, 'utf8')
      await handle.sync()
    } finally {
      await handle.close()
    }
    try {
      await fs.rename(temp, this.path)
    } catch (error) {
      await fs.rm(temp, { force: true }).catch(() => {})
      throw error
    }
    await fs.chmod(this.path, 0o600).catch(() => {})
  }

  async recordDotThread(threadId) {
    if (!isNotifyThreadId(threadId)) return
    await this.transaction((state) => {
      const entries = Object.entries(state.knownDotThreads ?? {}).filter(([id]) => id !== threadId)
      entries.unshift([threadId, { thread_id: threadId, lastSeenAt: Date.now() }])
      state.knownDotThreads = Object.fromEntries(keepRecent(entries, 'lastSeenAt', MAX_KNOWN_DOT_THREADS))
    })
  }

  async findNotifyIdempotency(key, threadId) {
    return this.read((state) => {
      const records = state.notifyIdempotency ?? {}
      const record = Object.hasOwn(records, key) ? records[key] : undefined
      return record?.thread_id === threadId && isFreshNotifyRecord(record, Date.now()) ? record : undefined
    })
  }

  async recordNotifyIdempotency(key, threadId, messageId) {
    await this.transaction((state) => {
      const now = Date.now()
      const entries = Object.entries(state.notifyIdempotency ?? {})
        .filter(([id, record]) => id !== key && isFreshNotifyRecord(record, now))
      entries.unshift([key, { thread_id: threadId, message_id: messageId, createdAt: now }])
      state.notifyIdempotency = Object.fromEntries(keepRecent(entries, 'createdAt', MAX_NOTIFY_IDEMPOTENCY))
    })
  }

  async ensureOAuthCredentials({ username, password } = {}) {
    return this.transaction((state) => {
      if (!state.oauthCredentials) {
        state.oauthCredentials = {
          username: username || process.env.DOT_OAUTH_USERNAME || `dot-${token(6)}`,
          password: password || process.env.DOT_OAUTH_PASSWORD || token(24),
          createdAt: new Date().toISOString(),
        }
      }
      return state.oauthCredentials
    })
  }
}

export function sha256(value) {
  const { createHash } = requireCrypto()
  return createHash('sha256').update(String(value)).digest('hex')
}
function requireCrypto() {
  // Static builtin indirection keeps this module dependency-free and synchronous.
  return cryptoModule
}
import * as cryptoModule from 'node:crypto'

export { token as randomToken }
