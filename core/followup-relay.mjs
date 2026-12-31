// Held dot_reply follow-up relay ("魔道 A"), experimental and OFF by default.
//
// Why this exists
// ---------------
// A normal turn ends with `dot_reply(request_id, text)`. That guarantees the
// Alma-side SSE for the current turn has finished, but the MCP HTTP response
// may stay open briefly afterwards. If the user sends another short message
// in the SAME thread while we hold that response open, we can attach it to
// the still-open turn through the `next` field of the dot_reply result. The
// cloud then claims the second request with dot_read_inbox(next.request_id)
// and answers it with dot_reply in the same turn, so the second message
// never pays a fresh webhook wake-up round-trip.
//
// Safety posture
// --------------
// * Disabled by default: `followUpHoldSec = 0` means no hold window is ever
//   opened, no event is ever intercepted, and behaviour is identical to the
//   unmodified plugin.
// * When `followUpThreadId` is non-empty, ONLY that thread may relay
//   (strictly isolated probes); every other thread behaves exactly as
//   before. When it is empty and hold is enabled, any thread may relay, but
//   only to itself (same-thread only).
// * Two-stage fallback: (1) if the holding client never calls
//   dot_read_inbox(next.request_id) within `claimMs`, the held event is
//   delivered through the normal webhook exactly once; (2) if it DOES claim
//   but then goes silent (no dot_progress / dot_reply_chunk / dot_reply /
//   cancel for that request within `replyWatchdogMs`), the event is
//   delivered through the normal webhook exactly once. Either way the
//   second message can never hang forever.
//
// Claim isolation: only the OAuth clientId that held the previous turn's
// MCP HTTP call (the owner recorded when the window opened) may claim the
// held event. A different client calling dot_read_inbox for the same
// request_id gets null and the event still falls back after claimMs.
import { performance } from 'node:perf_hooks'

const NEXT_INSTRUCTION =
  'The user just sent this follow-up message in the same thread while you were finishing. Do NOT end your turn yet: immediately answer next.text in this same turn by calling dot_reply(request_id=next.request_id, text=...) directly (no need to call dot_read_inbox).'

function clampNumber(value, min, max, fallback) {
  const n = Number(value)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, n))
}

// Values arrive from plugin settings. Invalid values fall back to the
// documented defaults so a bad setting can never wedge the server.
export function normalizeFollowUpConfig(input = {}) {
  const holdSec = clampNumber(input.followUpHoldSec, 0, 45, 0)
  const claimSec = clampNumber(input.followUpClaimSec, 2, 30, 10)
  const maxChain = clampNumber(input.followUpMaxChain, 1, 10, 4)
  // Accept both spellings: settings use replyWatchdogMs, an already
  // normalized config (hot-update path) carries it as watchdogMs.
  const watchdogMs = clampNumber(input.replyWatchdogMs ?? input.watchdogMs, 0, 120000, 15000)
  const thread = typeof input.followUpThreadId === 'string' ? input.followUpThreadId.trim() : ''
  return {
    enabled: holdSec > 0,
    holdMs: holdSec * 1000,
    followUpHoldSec: holdSec,
    claimMs: claimSec * 1000,
    followUpClaimSec: claimSec,
    maxChain: Math.trunc(maxChain),
    followUpMaxChain: Math.trunc(maxChain),
    watchdogMs: Math.trunc(watchdogMs),
    followUpThreadId: thread,
  }
}

// The relay is the interception layer between OpenAICompatServer (which
// creates each pending chat entry and publishes a webhook event) and
// McpOAuthService (which owns the webhook deliveries and the MCP tool
// results). It is intentionally dependency-injected so the whole state
// machine can be unit-tested with synthetic events.
export class FollowUpRelay {
  constructor({
    publishEvent,
    claimPage,
    pendingStatus,
    telemetry = null,
    config = {},
  }) {
    this.publishEvent = publishEvent
    this.claimPage = claimPage
    this.pendingStatus = pendingStatus
    this.telemetry = telemetry
    this.config = normalizeFollowUpConfig(config)
    this.window = null
    this.claims = new Map()
    this.watchdogs = new Map()
    this.depths = new Map()
    this.disposed = false
  }

  // Relay depth recorded when a request was claimed. Used by the dot_reply
  // wrapper to continue the chain with the right depth for the next hold.
  depthOf(requestId) {
    return this.depths.get(requestId)
  }

  setConfig(config) {
    this.config = normalizeFollowUpConfig(config)
    // A live window must not outlive a config that disables the relay or
    // re-pins it to another thread: settle it now instead of leaving the
    // old window armed to intercept (or hang) under the new rules.
    const window = this.window
    if (window && (
      !this.config.enabled ||
      (this.config.followUpThreadId && window.thread_id !== this.config.followUpThreadId)
    )) {
      window.settle?.(null, 'config_changed')
    }
  }

  get enabled() {
    return this.config.enabled && !this.disposed
  }

  #windowEligible(eventLike, chainDepth) {
    if (!this.enabled) return false
    if (this.window) return false
    const threadId = eventLike?.thread_id
    if (!threadId) return false
    if (this.config.followUpThreadId && threadId !== this.config.followUpThreadId) return false
    if (chainDepth >= this.config.maxChain) return false
    return true
  }

  #isEligibleFollowUp(event) {
    if (!this.enabled) return false
    if (event?.kind !== 'chat') return false
    const threadId = event.thread_id
    if (!threadId || !this.window || threadId !== this.window.thread_id) return false
    if (this.config.followUpThreadId && threadId !== this.config.followUpThreadId) return false
    if (this.window.chainDepth >= this.config.maxChain) return false
    if (Array.isArray(event?.attachments) && event.attachments.length > 0) return false
    if (event?.has_images || event?.truncated) return false
    if (typeof event?.text !== 'string' || !event.text.trim()) return false
    if (event.text.length > 1000 || event.text_truncated) return false
    return true
  }

  #recordHold(requestId, outcome, holdMs, chainDepth) {
    this.telemetry?.record?.({
      stage: 'followup_hold',
      kind: 'chat',
      request_id: requestId,
      hold_outcome: outcome,
      ...(typeof holdMs === 'number' && Number.isFinite(holdMs) ? { hold_ms: Math.round(holdMs) } : {}),
      ...(typeof chainDepth === 'number' && Number.isFinite(chainDepth) ? { chain_depth: Math.trunc(chainDepth) } : {}),
    })
  }

  #recordRelay(requestId, outcome, chainDepth) {
    this.telemetry?.record?.({
      stage: 'followup_relay',
      kind: 'chat',
      request_id: requestId,
      relay_outcome: outcome,
      ...(typeof chainDepth === 'number' && Number.isFinite(chainDepth) ? { chain_depth: Math.trunc(chainDepth) } : {}),
    })
  }

  // Open a hold window for a just-delivered reply. `signal` is the MCP HTTP
  // abort signal of the outbound dot_reply call: when the upstream client
  // disconnects, the wait ends immediately with outcome "aborted" and the
  // next message goes straight to the normal webhook.
  //
  // Resolves with { request_id, thread_id, chainDepth } when an eligible
  // same-thread follow-up arrives during the window, or null on expiry,
  // abort, dispose, or when the window was never eligible.
  wait(requestId, eventLike, { signal, clientId, chainDepth: depthOverride } = {}) {
    const chainDepth = Number.isInteger(depthOverride)
      ? depthOverride
      : Number.isInteger(eventLike?.chainDepth) ? eventLike.chainDepth : 0
    if (!this.#windowEligible(eventLike, chainDepth)) return Promise.resolve(null)
    // Install the window before wiring timers/listeners so a follow-up that
    // lands in the same tick still finds it. settle is defined first and
    // guarded by `settled`, so every exit path records exactly one outcome.
    const window = {
      request_id: requestId,
      thread_id: eventLike.thread_id,
      clientId: typeof clientId === 'string' ? clientId : null,
      chainDepth,
      timer: null,
      startedAt: performance.now(),
      settled: false,
      settle: null,
    }
    let resolvePromise
    const promise = new Promise((resolve) => { resolvePromise = resolve })
    const onAbort = () => window.settle?.(null, 'aborted')
    window.settle = (ticket, outcome) => {
      if (window.settled) return
      window.settled = true
      clearTimeout(window.timer)
      if (signal) signal.removeEventListener?.('abort', onAbort)
      if (this.window === window) this.window = null
      this.#recordHold(requestId, outcome, performance.now() - window.startedAt, window.chainDepth)
      resolvePromise(ticket)
    }
    if (this.window) return Promise.resolve(null)
    this.window = window
    if (signal?.aborted) {
      window.settle(null, 'aborted')
      return promise
    }
    window.timer = setTimeout(() => window.settle(null, 'expired'), this.config.holdMs)
    window.timer.unref?.()
    signal?.addEventListener?.('abort', onAbort, { once: true })
    return promise
  }

  // Compat's publishEvent interceptor.
  //
  // When a hold window is open AND the incoming event is an eligible
  // same-thread follow-up:
  //   1. resolve the waiting MCP HTTP response with a ticket so the
  //      previous dot_reply call can return { next: ticket } in this turn;
  //   2. await the claim stage (claimMs). If the holding client calls
  //      dot_read_inbox(next.request_id) in time, this returns the relay
  //      marker and the event is NEVER sent over the webhook; the reply
  //      watchdog (armed at claim time) guards the rest of the turn.
  //   3. Otherwise deliver the held event over the normal webhook exactly
  //      once (relay_outcome unclaimed_fallback), unless it was already
  //      answered or cancelled meanwhile.
  //
  // Ineligible events (different thread, attachments, truncated payloads,
  // relay disabled, no open window, chain exhausted) always fall through
  // to the normal webhook untouched.
  async publish(event, opts) {
    if (!this.#isEligibleFollowUp(event)) {
      return this.publishEvent(event, opts)
    }
    const window = this.window
    const ticket = {
      request_id: event.request_id,
      thread_id: window.thread_id,
      text: event.text,
      chainDepth: window.chainDepth + 1,
    }
    window.settle(ticket, 'followed_up')
    const claimed = await new Promise((resolveClaim) => {
      const entry = {
        finish: null,
        timer: null,
        chainDepth: ticket.chainDepth,
        clientId: window.clientId,
        event,
        opts,
      }
      const finish = (accepted) => {
        if (this.claims.get(ticket.request_id) !== entry) return
        clearTimeout(entry.timer)
        this.claims.delete(ticket.request_id)
        resolveClaim(accepted)
      }
      entry.finish = finish
      entry.timer = setTimeout(() => finish(false), this.config.claimMs)
      entry.timer.unref?.()
      this.claims.set(ticket.request_id, entry)
    })
    if (claimed) return [{ ok: true, via: 'followup-relay' }]
    this.#recordRelay(event.request_id, 'unclaimed_fallback', ticket.chainDepth)
    if (this.disposed) return [{ ok: true, via: 'followup-relay' }]
    if (this.pendingStatus?.(event.request_id) !== 'pending') return [{ ok: true, via: 'followup-relay' }]
    return this.publishEvent(event, opts)
  }

  // Claim handler used by dot_read_inbox when it receives a relayed next.
  //
  // Returns the compat inbox page on success (and arms the reply watchdog),
  // null on any mismatch. Only the OAuth client that held the previous
  // turn's MCP HTTP call may claim: this is the entire isolation boundary
  // for the held event.
  claim({ request_id, thread_id, clientId } = {}) {
    const entry = this.claims.get(request_id)
    if (!entry) return null
    if (entry.clientId && clientId !== entry.clientId) return null
    if (thread_id && thread_id !== entry.event?.thread_id) return null
    const result = this.claimPage?.({ request_id })
    if (!result?.ok || !result?.found) return null
    entry.finish(true)
    this.#rememberDepth(request_id, entry.chainDepth)
    this.#armWatchdog(request_id, entry)
    return result
  }

  #rememberDepth(requestId, chainDepth) {
    this.depths.delete(requestId)
    this.depths.set(requestId, chainDepth)
    while (this.depths.size > 256) {
      const oldest = this.depths.keys().next().value
      this.depths.delete(oldest)
    }
  }

  #armWatchdog(requestId, entry) {
    this.#clearWatchdog(requestId)
    const ms = this.config.watchdogMs
    if (!ms) return
    const timer = setTimeout(() => {
      void this.#watchdogFallback(requestId)
    }, ms)
    timer.unref?.()
    this.watchdogs.set(requestId, {
      timer,
      chainDepth: entry.chainDepth,
      event: entry.event,
      opts: entry.opts,
    })
  }

  #clearWatchdog(requestId) {
    const entry = this.watchdogs.get(requestId)
    if (!entry) return false
    clearTimeout(entry.timer)
    this.watchdogs.delete(requestId)
    return true
  }

  async #watchdogFallback(requestId) {
    const entry = this.watchdogs.get(requestId)
    if (!entry) return
    this.watchdogs.delete(requestId)
    if (this.pendingStatus?.(requestId) !== 'pending') return
    this.#recordRelay(requestId, 'claim_stalled_fallback', entry.chainDepth)
    await this.publishEvent(entry.event, entry.opts).catch(() => {})
  }

  // Close the currently open hold window for a specific request. Used when
  // the upstream retries an already-accepted dot_reply: that retry proves
  // the original HTTP connection is dead, so the dead window must never
  // receive the next user message. Records hold_outcome duplicate_retry.
  abortWindow(requestId, outcome = 'duplicate_retry') {
    const window = this.window
    if (!window || window.request_id !== requestId) return false
    window.settle?.(null, outcome)
    return true
  }

  // Once a claimed request shows any forward signal (progress, body chunk,
  // final reply, or cancellation of that very request), the relay has
  // succeeded: stop the watchdog and record replied_via_relay exactly once.
  //
  // The cloud may also skip dot_read_inbox entirely: after seeing `next` in
  // a preview it can call dot_reply/dot_progress/dot_reply_chunk for that
  // request_id directly. If a claim is still open for this request and the
  // caller is the client that held the previous turn, settle the claim as
  // accepted right away (no claimMs wait, no unclaimed_fallback), record
  // the depth, and arm the watchdog so a later silence still falls back.
  // A final dot_reply then disarms it via the normal path below.
  noteProgress(requestId, { clientId } = {}) {
    const claim = this.claims.get(requestId)
    let settledClaimDepth = null
    if (claim && (!claim.clientId || claim.clientId === clientId)) {
      settledClaimDepth = claim.chainDepth
      claim.finish(true)
      this.#rememberDepth(requestId, claim.chainDepth)
      this.#armWatchdog(requestId, claim)
    }
    const entry = this.watchdogs.get(requestId)
    if (!entry) {
      if (settledClaimDepth !== null && this.config.watchdogMs === 0) {
        this.#recordRelay(requestId, 'replied_via_relay', settledClaimDepth)
      }
      return
    }
    this.#clearWatchdog(requestId)
    this.#recordRelay(requestId, 'replied_via_relay', entry.chainDepth)
  }

  noteCancelled(requestId) {
    const claim = this.claims.get(requestId)
    if (claim) {
      claim.finish(false)
    }
    const entry = this.watchdogs.get(requestId)
    if (!entry) return
    this.#clearWatchdog(requestId)
    this.#recordRelay(requestId, 'cancelled_via_relay', entry.chainDepth)
  }

  dispose() {
    this.disposed = true
    const window = this.window
    this.window = null
    if (window && !window.settled) {
      window.settle(null, 'disposed')
    }
    for (const entry of [...this.claims.values()]) {
      clearTimeout(entry.timer)
      entry.finish(false)
    }
    this.claims.clear()
    for (const entry of this.watchdogs.values()) clearTimeout(entry.timer)
    this.watchdogs.clear()
  }
}

export { NEXT_INSTRUCTION }
