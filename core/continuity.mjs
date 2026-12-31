// Cross-thread continuity ring buffer & Dot Bot DM auto-discovery.
// Gives Dot natural recall when the user switches Alma threads or opens a fresh thread,
// while strictly redacting secrets/base64 and bounding persisted state.

import { isNotifyThreadId } from './state.mjs'
import { stripBase64FromText } from './chat-attachments.mjs'

const MAX_EXCHANGES = 16
const MAX_SNIPPET_CHARS = 280
const MAX_CROSS_THREAD_ITEMS = 5
const MAX_CROSS_THREAD_CHARS = 2200
const CONTINUITY_WINDOW_MS = 12 * 60 * 60 * 1000
const BOT_CACHE_TTL_MS = 60_000

function redactSecrets(value) {
  return stripBase64FromText(String(value || '')).text
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, '[redacted bearer]')
    .replace(/\b(?:xox[baprs]-)[A-Za-z0-9-]+/gi, '[redacted token]')
    .replace(/whsec_[A-Za-z0-9+/=]+/g, '[redacted webhook secret]')
    .replace(/(password|secret|api[_-]?key)\s*[:=]\s*\S+/gi, '$1=[redacted]')
}

function compactSnippet(text, max = MAX_SNIPPET_CHARS) {
  const cleaned = redactSecrets(text).replace(/\s+/g, ' ').trim()
  if (cleaned.length <= max) return cleaned
  return cleaned.slice(0, Math.max(0, max - 1)) + '…'
}

export class ContinuityManager {
  #store
  #apiBase
  #fetchImpl
  #now
  #enabled
  #titles = new Map()
  #botCache = { at: 0, info: null }

  constructor({
    store = null,
    almaApiBase = process.env.ALMA_API_URL || 'http://127.0.0.1:23001',
    fetchImpl = globalThis.fetch,
    now = () => Date.now(),
    enabled = true,
  } = {}) {
    this.#store = store
    this.#apiBase = almaApiBase
    this.#fetchImpl = fetchImpl
    this.#now = now
    this.#enabled = enabled !== false
  }

  rememberThreadTitle(threadId, title) {
    if (!isNotifyThreadId(threadId) || typeof title !== 'string') return
    const clean = title.trim().slice(0, 120)
    if (!clean) return
    this.#titles.delete(threadId)
    this.#titles.set(threadId, clean)
    if (this.#titles.size > 128) this.#titles.delete(this.#titles.keys().next().value)
  }

  getThreadTitle(threadId) {
    return threadId ? this.#titles.get(threadId) || null : null
  }

  async discoverDotBot({ force = false } = {}) {
    const now = this.#now()
    if (!force && this.#botCache.at && now - this.#botCache.at < BOT_CACHE_TTL_MS) {
      return this.#botCache.info
    }
    try {
      const url = new URL('/api/bots', this.#apiBase)
      if (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname)) return null
      const res = await this.#fetchImpl(url, { signal: AbortSignal.timeout(3000), redirect: 'error' })
      if (!res.ok) return this.#botCache.info
      const payload = await res.json()
      const bots = Array.isArray(payload) ? payload : Array.isArray(payload?.bots) ? payload.bots : []
      const matched = bots.filter((b) =>
        b && b.enabled !== false && (
          String(b.model || '').includes('chatgpt-dot') ||
          String(b.slug || '').toLowerCase() === 'dot'
        ))
      // Pick the single unambiguous Dot bot (prefer exact provider model match).
      const exact = matched.filter((b) => String(b.model || '').includes('chatgpt-dot'))
      const chosen = exact.length === 1 ? exact[0] : (matched.length === 1 ? matched[0] : null)
      const info = chosen ? {
        id: chosen.id || null,
        slug: chosen.slug || 'dot',
        name: typeof chosen.name === 'string' && chosen.name.trim() ? chosen.name.trim() : 'ChatGPT Dot',
        dmThreadId: isNotifyThreadId(chosen.dmThreadId) ? chosen.dmThreadId : null,
      } : null
      if (info?.dmThreadId && info.name) this.rememberThreadTitle(info.dmThreadId, info.name)
      this.#botCache = { at: now, info }
      return info
    } catch {
      return this.#botCache.info
    }
  }

  async recordExchange({ threadId, userText = '', assistantText = '', kind = 'chat' } = {}) {
    if (!this.#enabled || !this.#store) return
    const user = compactSnippet(userText)
    const assistant = compactSnippet(assistantText)
    if (!user && !assistant) return
    const bot = await this.discoverDotBot().catch(() => null)
    const title = this.getThreadTitle(threadId) || (threadId && bot?.dmThreadId === threadId ? bot.name : null)
    const item = {
      ts: new Date(this.#now()).toISOString(),
      at: this.#now(),
      kind,
      ...(isNotifyThreadId(threadId) ? { thread_id: threadId } : {}),
      ...(title ? { thread_title: title } : {}),
      ...(threadId && bot?.dmThreadId === threadId ? { is_bot_dm: true } : {}),
      ...(user ? { user } : {}),
      ...(assistant ? { assistant } : {}),
    }
    await this.#store.transaction((state) => {
      const list = Array.isArray(state.recentExchanges) ? state.recentExchanges : []
      list.push(item)
      state.recentExchanges = list.slice(-MAX_EXCHANGES)
    }).catch(() => {})
  }

  async buildContextForTurn({ threadId, historyLength = 0 } = {}) {
    if (!this.#enabled) return null
    const bot = await this.discoverDotBot().catch(() => null)
    const isBotDm = Boolean(threadId && bot?.dmThreadId && threadId === bot.dmThreadId)
    const threadTitle = this.getThreadTitle(threadId) || (isBotDm ? bot.name : null)

    let crossThreadContext = ''
    if (this.#store) {
      const now = this.#now()
      const list = await this.#store.read((state) => Array.isArray(state.recentExchanges) ? state.recentExchanges : []).catch(() => [])
      const fresh = list.filter((item) => item && Number.isFinite(item.at) && now - item.at <= CONTINUITY_WINDOW_MS)
      const latest = fresh.at(-1)
      // Attach cross-thread bridge when opening a fresh/short thread, or switching away from
      // the thread where the most recent interaction with Dot took place.
      const switchedThread = Boolean(latest && (!threadId || latest.thread_id !== threadId))
      const needBridge = historyLength <= 2 || switchedThread
      if (needBridge) {
        const others = fresh
          .filter((item) => !threadId || item.thread_id !== threadId)
          .slice(-MAX_CROSS_THREAD_ITEMS)
        if (others.length) {
          const lines = []
          let used = 0
          for (let i = others.length - 1; i >= 0; i--) {
            const it = others[i]
            const tag = it.is_bot_dm
              ? `[主聊:${it.thread_title || 'DM'}]`
              : it.thread_title
                ? `[会话:${it.thread_title}]`
                : it.thread_id
                  ? `[会话:${it.thread_id.slice(-6)}]`
                  : '[先前会话]'
            const parts = []
            if (it.user) parts.push(`U: ${it.user}`)
            if (it.assistant) parts.push(`A: ${it.assistant}`)
            const line = `${tag} ${parts.join(' | ')}`
            const extra = lines.length ? line.length + 1 : line.length
            if (used + extra > MAX_CROSS_THREAD_CHARS) break
            lines.unshift(line)
            used += extra
          }
          crossThreadContext = lines.join('\n')
        }
      }
    }

    const meta = {}
    if (threadTitle) meta.thread_title = threadTitle
    if (isBotDm) meta.is_bot_dm = true
    if (crossThreadContext) meta.cross_thread_context = crossThreadContext
    return Object.keys(meta).length ? meta : null
  }
}
