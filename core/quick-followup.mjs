// Quick follow-up bridge for interactive Alma Dot threads.
//
// Each user turn in Alma gets its own local request_id and finishes its SSE
// response immediately when dot_reply (or final dot_reply_chunk) lands, so
// Alma never spins or locks the chat box. Only the MCP HTTP response of the
// finished dot_reply stays open for up to `quickFollowUpSeconds` (default 90s
// in the Alma plugin; set to 0 to disable globally).
//
// Scope semantics (`quickFollowUpThreadId`):
// - "" (empty) or "*": applies to all normal interactive streaming Dot chats
//   using independent per-thread hold sessions (up to MAX_CONCURRENT_HOLD_SESSIONS).
// - Valid thread ID: optional single-thread filter.
// - Non-empty invalid value: fail-closed (disabled) so typos never widen scope.
//
// Point-of-no-return safety:
// - Before exposing the new message to the held MCP call, any ineligibility,
//   disconnect, race, concurrency, non-adjacency, or subscription change falls
//   back cleanly to the normal webhook path.
// - Once handed off via steering_required, the bridge NEVER sends a duplicate
//   webhook on silence, disconnect uncertainty, or restart. A bounded pickup
//   watchdog terminates unanswered handoffs cleanly with a clear notice; once
//   cloud activity confirms pickup, existing reply timeout semantics apply.
import { createHash } from 'node:crypto'
import { performance } from 'node:perf_hooks'
import { session, queueSteer, checkVersion, direction } from './chat-session.mjs'
import { isNotifyThreadId } from './state.mjs'
import { visibleReply } from './openai-compat.mjs'

export const DEFAULT_QUICK_FOLLOWUP_SECONDS = 90
export const MAX_QUICK_FOLLOWUP_SECONDS = 105
export const DEFAULT_QUICK_FOLLOWUP_MAX_CHAIN = 8
export const MAX_QUICK_FOLLOWUP_CHAIN = 12
export const MAX_CONCURRENT_HOLD_SESSIONS = 4
export const DEFAULT_PICKUP_TIMEOUT_MS = 60_000
export const MAX_FOLLOWUP_TEXT_CHARS = 2000

const MAX_CLOSED_SESSIONS = 128
const NON_ACTIVITY_TOOLS = new Set([
  'dot_reply',
  'dot_reply_chunk',
  'dot_progress',
  'dot_cancel_request',
  'dot_retry_reply',
  'dot_delivery_status',
])

export const FOLLOWUP_STEER_HINT =
  'The user sent a follow-up message in the same conversation after your previous reply was already delivered. Apply updates while preserving user intent and existing permissions. Call dot_reply (or dot_progress / dot_reply_chunk) with the same request_id and the latest steer_version. Output ONLY the new reply for the latest updates; do not repeat the previous reply. Before answer chunks, dot_progress is a visible paragraph. Do not repeat it in the answer.'

function clampNumber(value, min, max, fallback) {
  const n = Number(value)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, n))
}

function normalizeText(value) {
  return String(value ?? '').replace(/\r\n/g, '\n').trim()
}

export function normalizeQuickFollowUpConfig(input = {}) {
  const rawSeconds = input.quickFollowUpSeconds
  const seconds = rawSeconds === undefined || rawSeconds === null || rawSeconds === ''
    ? DEFAULT_QUICK_FOLLOWUP_SECONDS
    : clampNumber(rawSeconds, 0, MAX_QUICK_FOLLOWUP_SECONDS, DEFAULT_QUICK_FOLLOWUP_SECONDS)

  let scope = 'all'
  let threadId = ''
  const rawThreadInput = input.quickFollowUpThreadId
  if (rawThreadInput !== undefined && rawThreadInput !== null) {
    if (typeof rawThreadInput !== 'string') {
      scope = 'invalid'
    } else {
      const trimmed = rawThreadInput.trim()
      if (trimmed === '' || trimmed === '*') {
        scope = 'all'
        threadId = trimmed
      } else if (isNotifyThreadId(trimmed)) {
        scope = 'thread'
        threadId = trimmed
      } else {
        // Fail-closed: a typo or invalid non-empty thread ID never widens to all chats.
        scope = 'invalid'
        threadId = ''
      }
    }
  }

  const maxChain = Math.trunc(clampNumber(input.quickFollowUpMaxChain, 1, MAX_QUICK_FOLLOWUP_CHAIN, DEFAULT_QUICK_FOLLOWUP_MAX_CHAIN))
  const maxConcurrentSessions = Math.trunc(clampNumber(input.quickFollowUpMaxConcurrent, 1, 16, MAX_CONCURRENT_HOLD_SESSIONS))
  const pickupTimeoutMs = Math.trunc(clampNumber(input.quickFollowUpPickupTimeoutMs, 100, 600_000, DEFAULT_PICKUP_TIMEOUT_MS))
  const enabled = seconds > 0 && scope !== 'invalid'
  return {
    enabled,
    scope,
    quickFollowUpSeconds: seconds,
    holdMs: Math.round(seconds * 1000),
    quickFollowUpThreadId: threadId,
    maxChain,
    maxConcurrentSessions,
    pickupTimeoutMs,
  }
}

export function isOfficialChatSubscription(sub) {
  if (!sub || typeof sub !== 'object') return false
  if (typeof sub.id !== 'string' || !sub.id || typeof sub.clientId !== 'string' || !sub.clientId) return false
  if (typeof sub.callbackUrl !== 'string' || !sub.callbackUrl) return false
  let url
  try { url = new URL(sub.callbackUrl) } catch { return false }
  return url.protocol === 'https:' &&
    !url.port && !url.username && !url.password &&
    /(^|\.)(chatgpt|openai)\.com$/.test(url.hostname)
}

export function digestHistoryPrefix(items) {
  const canonical = (Array.isArray(items) ? items : []).map((item) => [
    String(item?.role || 'user'),
    normalizeText(item?.text),
  ])
  return createHash('sha256').update(JSON.stringify(canonical)).digest('hex')
}

// Strip a repeated full previous reply ONLY when followed by an explicit line/paragraph
// separator. Never strip legitimate shared prefixes such as "好" -> "好的".
export function stripRepeatedReplyPrefix(previousReply, incomingText) {
  const prev = normalizeText(previousReply)
  const raw = typeof incomingText === 'string' ? incomingText : ''
  if (!prev || !raw) return raw
  const normalizedRaw = raw.replace(/\r\n/g, '\n')
  const leadTrimmed = normalizedRaw.trimStart()
  if (!leadTrimmed.startsWith(prev)) return raw
  const after = leadTrimmed.slice(prev.length)
  const blankLine = /^[ \t]*\n[ \t]*\n\s*([\s\S]+)$/.exec(after)
  if (blankLine && blankLine[1].trim()) return blankLine[1].trimStart()
  if (prev.length >= 12) {
    const singleLine = /^[ \t]*\n\s*([\s\S]+)$/.exec(after)
    if (singleLine && singleLine[1].trim()) return singleLine[1].trimStart()
  }
  return raw
}

export function isAdjacentConversationTurn(prevTurn, nextMeta) {
  if (!prevTurn || !nextMeta) return false
  const history = Array.isArray(nextMeta.history) ? nextMeta.history : null
  if (!history) return false
  const prevLen = prevTurn.historyLength
  if (!Number.isInteger(prevLen) || prevLen < 1) return false
  if (history.length !== prevLen + 2) return false
  if (digestHistoryPrefix(history.slice(0, prevLen)) !== prevTurn.historyDigest) return false
  const prevReplyItem = history[prevLen]
  const currentUserItem = history[prevLen + 1]
  if (prevReplyItem?.role !== 'assistant' || normalizeText(prevReplyItem.text) !== normalizeText(prevTurn.replyText)) {
    return false
  }
  if (currentUserItem?.role !== 'user' || normalizeText(currentUserItem.text) !== normalizeText(nextMeta.text)) {
    return false
  }
  if (currentUserItem.has_images || currentUserItem.attachment_part_count || (Array.isArray(currentUserItem.attachments) && currentUserItem.attachments.length > 0)) {
    return false
  }
  return true
}

function buildSteerGate(flow, extra = {}) {
  const base = direction(flow)
  return {
    ok: false,
    reason: 'steering_required',
    ...base,
    hint: FOLLOWUP_STEER_HINT,
    ...extra,
  }
}

export class QuickFollowUpBridge {
  #sessionsByThread = new Map()
  #sessionsByCloud = new Map()
  #localToCloud = new Map()
  #closedClouds = new Map()
  #turnBindings = new Map()
  #sessionSeq = 0
  #rawThreadId = ''
  #disposed = false

  constructor({
    publishEvent,
    verifySoleOfficialClient,
    compat,
    telemetry = null,
    config = {},
  }) {
    this.publishEvent = publishEvent
    this.verifySoleOfficialClient = verifySoleOfficialClient
    this.compat = compat
    this.telemetry = telemetry
    this.#rawThreadId = Object.hasOwn(config, 'quickFollowUpThreadId') ? config.quickFollowUpThreadId : ''
    this.config = normalizeQuickFollowUpConfig(config)
  }

  get enabled() {
    return this.config.enabled && !this.#disposed
  }

  getConfig() {
    return { ...this.config }
  }

  #isThreadAllowed(threadId, cfg = this.config) {
    if (this.#disposed || !cfg.enabled || !threadId || !isNotifyThreadId(threadId)) return false
    if (cfg.scope === 'all') return true
    if (cfg.scope === 'thread') return threadId === cfg.quickFollowUpThreadId
    return false
  }

  #isLiveSession(cur) {
    return Boolean(
      cur &&
      this.#sessionsByCloud.get(cur.cloudId) === cur &&
      this.#sessionsByThread.get(cur.threadId) === cur,
    )
  }

  setConfig(patch = {}) {
    if (Object.hasOwn(patch, 'quickFollowUpThreadId')) {
      this.#rawThreadId = patch.quickFollowUpThreadId
    }
    const next = normalizeQuickFollowUpConfig({
      quickFollowUpSeconds: patch.quickFollowUpSeconds ?? this.config.quickFollowUpSeconds,
      quickFollowUpThreadId: this.#rawThreadId,
      quickFollowUpMaxChain: patch.quickFollowUpMaxChain ?? this.config.maxChain,
      quickFollowUpMaxConcurrent: patch.quickFollowUpMaxConcurrent ?? this.config.maxConcurrentSessions,
      quickFollowUpPickupTimeoutMs: patch.quickFollowUpPickupTimeoutMs ?? this.config.pickupTimeoutMs,
    })
    this.config = next
    for (const cur of [...this.#sessionsByThread.values()]) {
      if (cur.waiting && !cur.activeLocalId && !this.#isThreadAllowed(cur.threadId, next)) {
        this.#closeSession(cur, 'config_changed')
      }
    }
    return this.getConfig()
  }

  isManagedLocalId(localId) {
    return Boolean(localId && this.#localToCloud.has(localId))
  }

  hasActiveCloudSession(cloudId) {
    return Boolean(cloudId && this.#sessionsByCloud.has(cloudId))
  }

  hasLiveHoldWindow(threadId = null) {
    if (threadId) {
      const cur = this.#sessionsByThread.get(threadId)
      return Boolean(cur && cur.waiting && !cur.waiting.settled)
    }
    for (const cur of this.#sessionsByThread.values()) {
      if (cur.waiting && !cur.waiting.settled) return true
    }
    return false
  }

  activeHoldCount() {
    let count = 0
    for (const cur of this.#sessionsByThread.values()) {
      if (cur.waiting && !cur.waiting.settled) count++
    }
    return count
  }

  activeSessionCount() {
    return this.#sessionsByThread.size
  }

  // Record which sole official subscription/client received Turn 1's webhook.
  recordTurnSubscription(requestId, binding) {
    if (!requestId || !binding?.clientId || !binding?.subscriptionId) return
    this.#turnBindings.delete(requestId)
    this.#turnBindings.set(requestId, binding)
    while (this.#turnBindings.size > MAX_CLOSED_SESSIONS) {
      const oldest = this.#turnBindings.keys().next().value
      this.#turnBindings.delete(oldest)
    }
  }

  #rememberClosed(cloudId, reason, closedVersion) {
    this.#closedClouds.delete(cloudId)
    this.#closedClouds.set(cloudId, { reason, closedVersion })
    while (this.#closedClouds.size > MAX_CLOSED_SESSIONS) {
      const oldest = this.#closedClouds.keys().next().value
      this.#closedClouds.delete(oldest)
    }
  }

  #recordHold(cloudId, outcome, holdMs, chainDepth, steerVersion) {
    this.telemetry?.record?.({
      stage: 'quick_followup_hold',
      kind: 'chat',
      request_id: cloudId,
      hold_outcome: outcome,
      hold_ms: Math.round(holdMs),
      chain_depth: chainDepth,
      steer_version: steerVersion,
    })
  }

  #recordTurn(cloudId, outcome, { pickupMs, chainDepth, steerVersion } = {}) {
    this.telemetry?.record?.({
      stage: 'quick_followup_turn',
      kind: 'chat',
      request_id: cloudId,
      relay_outcome: outcome,
      ...(typeof pickupMs === 'number' && Number.isFinite(pickupMs) ? { pickup_ms: Math.round(pickupMs) } : {}),
      ...(Number.isInteger(chainDepth) ? { chain_depth: chainDepth } : {}),
      ...(Number.isInteger(steerVersion) ? { steer_version: steerVersion } : {}),
    })
  }

  #clearPickupWatchdog(cur) {
    if (cur?.pickupTimer) {
      clearTimeout(cur.pickupTimer)
      cur.pickupTimer = null
    }
  }

  #armPickupWatchdog(cur, customMs = null) {
    this.#clearPickupWatchdog(cur)
    if (!cur || this.#disposed || !cur.activeLocalId) return
    const ms = customMs != null ? Math.max(0, customMs) : this.config.pickupTimeoutMs
    cur.pickupDeadlineAt = Date.now() + ms
    cur.pickupTimer = setTimeout(() => {
      this.#onPickupTimeout(cur)
    }, ms)
    cur.pickupTimer.unref?.()
  }

  #restorePickupWatchdogIfUnconfirmed(cur, localId) {
    if (!cur || cur.pickupConfirmed || !this.#isLiveSession(cur) || cur.activeLocalId !== localId) return
    const remaining = cur.pickupDeadlineAt != null
      ? Math.max(0, cur.pickupDeadlineAt - Date.now())
      : this.config.pickupTimeoutMs
    this.#armPickupWatchdog(cur, remaining)
  }

  #onPickupTimeout(cur) {
    if (!this.#isLiveSession(cur) || !cur.activeLocalId) return
    const localId = cur.activeLocalId
    const cloudId = cur.cloudId
    const version = cur.flow.steers.length
    const chainDepth = cur.chainDepth
    const pickupMs = cur.handedOffAt != null ? performance.now() - cur.handedOffAt : undefined
    this.#closeSession(cur, 'unconfirmed_timeout')
    this.#recordTurn(cloudId, 'unconfirmed_timeout', { pickupMs, chainDepth, steerVersion: version })
    // Never resend webhook after handoff; surface an explicit unconfirmed notice cleanly.
    void this.compat.fail(localId, 'followup_unconfirmed')
  }

  #closeSession(cur, reason) {
    if (!cur) return
    this.#clearPickupWatchdog(cur)
    if (cur.waiting && !cur.waiting.settled) {
      this.#settleWaiting(cur, null, reason)
    }
    if (cur.activeLocalId) {
      this.#localToCloud.delete(cur.activeLocalId)
      cur.activeLocalId = null
    }
    const removedCloud = this.#sessionsByCloud.get(cur.cloudId) === cur
    if (removedCloud) this.#sessionsByCloud.delete(cur.cloudId)
    if (this.#sessionsByThread.get(cur.threadId) === cur) {
      this.#sessionsByThread.delete(cur.threadId)
    }
    if (removedCloud) {
      this.#rememberClosed(cur.cloudId, reason, cur.flow.steers.length)
    }
    this.compat.sessions?.changed?.()
  }

  #settleWaiting(cur, gatePayload, outcome) {
    const w = cur?.waiting
    if (!w || w.settled) return false
    w.settled = true
    clearTimeout(w.timer)
    if (w.signal && w.onAbort) w.signal.removeEventListener?.('abort', w.onAbort)
    cur.waiting = null
    this.#recordHold(cur.cloudId, outcome, performance.now() - w.startedAt, cur.chainDepth, cur.flow.steers.length)
    w.resolve(gatePayload)
    return true
  }

  #waitInHold(cur, { signal, calledVersion }) {
    return new Promise((resolve) => {
      if (this.#disposed || !this.#isLiveSession(cur) || signal?.aborted) {
        this.#recordHold(cur.cloudId, signal?.aborted ? 'aborted' : 'disposed', 0, cur.chainDepth, cur.flow.steers.length)
        this.#closeSession(cur, signal?.aborted ? 'aborted' : 'disposed')
        resolve(null)
        return
      }
      const w = {
        startedAt: performance.now(),
        calledVersion,
        signal,
        settled: false,
        timer: null,
        onAbort: null,
        resolve,
      }
      cur.waiting = w
      w.onAbort = () => {
        if (this.#settleWaiting(cur, null, 'aborted')) {
          this.#closeSession(cur, 'aborted')
        }
      }
      w.timer = setTimeout(() => {
        if (this.#settleWaiting(cur, null, 'expired')) {
          this.#closeSession(cur, 'expired')
        }
      }, this.config.holdMs)
      w.timer.unref?.()
      signal?.addEventListener?.('abort', w.onAbort, { once: true })
    })
  }

  // Intercept compat's publishEvent strictly for the matching thread's hold session.
  // Other threads never interfere with this thread's hold window; never resends
  // a webhook after a message has been exposed via steering_required.
  async interceptPublishEvent(event, opts) {
    if (event?.kind !== 'chat' || !event.thread_id) {
      return this.publishEvent(event, opts)
    }
    const cur = this.#sessionsByThread.get(event.thread_id)
    if (!cur || !cur.waiting || cur.waiting.settled) {
      return this.publishEvent(event, opts)
    }
    if (!this.#isThreadAllowed(event.thread_id)) {
      this.#closeSession(cur, 'config_changed')
      if (this.#disposed || !this.compat.isPending(event.request_id)) return []
      return this.publishEvent(event, opts)
    }

    const releaseAndFallback = (outcome, turnReason) => {
      if (this.#isLiveSession(cur) && cur.waiting && !cur.waiting.settled) {
        this.#settleWaiting(cur, null, outcome)
        this.#closeSession(cur, outcome)
      }
      if (turnReason) this.#recordTurn(cur.cloudId, turnReason, { chainDepth: cur.chainDepth, steerVersion: cur.flow.steers.length })
      if (this.#disposed || !this.compat.isPending(event.request_id)) return []
      return this.publishEvent(event, opts)
    }

    // Ineligible messages on this same thread immediately close its hold window and use normal webhook.
    if (cur.activeLocalId || cur.chainDepth >= this.config.maxChain || cur.waiting.signal?.aborted) {
      return releaseAndFallback('bypass_ineligible', 'bypass_busy')
    }
    if (Array.isArray(event.attachments) && event.attachments.length > 0) {
      return releaseAndFallback('bypass_ineligible', 'bypass_media')
    }
    if (event.has_images || event.text_truncated || event.attachments_truncated || Boolean(event.cross_thread_context)) {
      return releaseAndFallback('bypass_ineligible', event.cross_thread_context ? 'bypass_cross_thread' : 'bypass_media')
    }
    if (typeof event.text !== 'string' || !event.text.trim() || event.text.length > MAX_FOLLOWUP_TEXT_CHARS) {
      return releaseAndFallback('bypass_ineligible', 'bypass_ineligible')
    }
    if (this.compat.pendingCountForThread(cur.threadId) !== 1) {
      return releaseAndFallback('bypass_ineligible', 'bypass_busy')
    }
    const nextMeta = this.compat.getPendingMeta(event.request_id)
    if (!nextMeta || nextMeta.isStream !== true) {
      return releaseAndFallback('bypass_ineligible', 'bypass_ineligible')
    }
    if (!isAdjacentConversationTurn(cur.lastTurn, nextMeta)) {
      return releaseAndFallback('bypass_ineligible', 'bypass_non_adjacent')
    }

    // Re-verify the sole bound official chat subscription & client BEFORE handoff.
    const verified = await this.verifySoleOfficialClient?.(cur.clientId, cur.subscriptionId).catch(() => null)
    if (!verified?.ok) {
      return releaseAndFallback('bypass_ineligible', 'bypass_subscription')
    }

    // Re-check all mutable state after async verification (before committing to disk).
    if (this.#disposed || !this.#isLiveSession(cur) || !cur.waiting || cur.waiting.settled ||
        cur.waiting.signal?.aborted || cur.activeLocalId ||
        !this.#isThreadAllowed(cur.threadId) ||
        this.compat.pendingCountForThread(cur.threadId) !== 1 || !this.compat.isPending(event.request_id)) {
      return releaseAndFallback('bypass_ineligible', 'bypass_race')
    }

    // Persist handoff commitment to state.json BEFORE exposing the message to the cloud
    // so a crash or restart can NEVER replay this request as an unconfirmed webhook.
    const committed = await this.compat.commitSteerHandoff(event.request_id)
    if (!committed) {
      return releaseAndFallback('bypass_ineligible', 'bypass_race')
    }

    // Final synchronous check right before the point of no return.
    if (this.#disposed || !this.#isLiveSession(cur) || !cur.waiting || cur.waiting.settled ||
        cur.waiting.signal?.aborted || cur.activeLocalId ||
        !this.#isThreadAllowed(cur.threadId) || !this.compat.isPending(event.request_id)) {
      await this.compat.revertSteerHandoff(event.request_id)
      return releaseAndFallback('bypass_ineligible', 'bypass_race')
    }

    // Point of no return: queue into real chat-session flow and wake the held dot_reply.
    const queued = queueSteer(cur.flow, event.text.trim(), cur.flow.steers.length)
    if (!queued.ok) {
      await this.compat.revertSteerHandoff(event.request_id)
      return releaseAndFallback('bypass_ineligible', 'bypass_steer_limit')
    }

    const calledVersion = cur.waiting.calledVersion
    const gate = checkVersion(cur.flow, calledVersion)
    if (!gate || gate.reason !== 'steering_required') {
      cur.flow.steers.pop()
      await this.compat.revertSteerHandoff(event.request_id)
      return releaseAndFallback('bypass_ineligible', 'bypass_gate_mismatch')
    }

    cur.activeLocalId = event.request_id
    cur.activeLocalMeta = nextMeta
    cur.pickupConfirmed = false
    cur.handedOffAt = performance.now()
    this.#localToCloud.set(event.request_id, cur.cloudId)
    this.#armPickupWatchdog(cur)
    this.compat.sessions?.changed?.()
    this.#recordTurn(cur.cloudId, 'handed_off', { chainDepth: cur.chainDepth + 1, steerVersion: cur.flow.steers.length })

    const steerPayload = buildSteerGate(cur.flow)
    this.#settleWaiting(cur, steerPayload, 'followed_up')
    return [{ ok: true, via: 'steer_hold' }]
  }

  // Called when any MCP tool runs on the server; refreshes pickup watchdog ONLY
  // for the precisely matching unconfirmed session of `clientId`:
  // - If `requestId` is given: only the session for that cloud request_id.
  // - Else if `threadId` is given: only the session for that thread_id.
  // - Else (unscoped read tool like alma_list_models): only when `clientId` has
  //   EXACTLY ONE unconfirmed session awaiting pickup.
  noteClientToolActivity(clientId, toolName, requestId, threadId) {
    if (!clientId || NON_ACTIVITY_TOOLS.has(toolName)) return
    const isUnconfirmedForClient = (cur) =>
      Boolean(cur && cur.activeLocalId && !cur.pickupConfirmed && cur.clientId === clientId)

    if (requestId) {
      const cur = this.#sessionsByCloud.get(requestId)
      if (isUnconfirmedForClient(cur) && (!threadId || cur.threadId === threadId)) {
        this.#armPickupWatchdog(cur)
      }
      return
    }
    if (threadId) {
      const cur = this.#sessionsByThread.get(threadId)
      if (isUnconfirmedForClient(cur)) {
        this.#armPickupWatchdog(cur)
      }
      return
    }
    let sole = null
    for (const cur of this.#sessionsByCloud.values()) {
      if (!isUnconfirmedForClient(cur)) continue
      if (sole) return
      sole = cur
    }
    if (sole) this.#armPickupWatchdog(sole)
  }

  noteLocalCancelled(localId, reason = 'cancelled') {
    const cloudId = localId ? this.#localToCloud.get(localId) : null
    const cur = cloudId ? this.#sessionsByCloud.get(cloudId) : null
    if (!cur || cur.activeLocalId !== localId) return
    const chainDepth = cur.chainDepth
    const version = cur.flow.steers.length
    const closeReason = reason === 'timeout' ? 'unconfirmed_timeout' : 'cancelled'
    this.#closeSession(cur, closeReason)
    this.#recordTurn(cloudId, closeReason, { chainDepth, steerVersion: version })
  }

  overlaySessionStatus(item) {
    if (!item?.request_id) return item
    const cloudId = this.#localToCloud.get(item.request_id)
    const cur = cloudId ? this.#sessionsByCloud.get(cloudId) : null
    if (!cur || item.request_id !== cur.activeLocalId) return item
    return {
      ...item,
      steer_version: cur.flow.steers.length,
      acknowledged: cur.flow.acknowledged,
    }
  }

  async handleLocalControl(msg) {
    if (!msg?.request_id) return null
    const cloudId = this.#localToCloud.get(msg.request_id)
    const cur = cloudId ? this.#sessionsByCloud.get(cloudId) : null
    if (!cur || msg.request_id !== cur.activeLocalId) return null
    if (!msg.thread_id || msg.thread_id !== cur.threadId) return { ok: false, reason: 'target_unavailable' }
    if (msg.action === 'cancel') {
      const res = await this.compat.cancel(msg.request_id)
      this.noteLocalCancelled(msg.request_id)
      return res
    }
    if (msg.action !== 'steer') return { ok: false, reason: 'unknown_action' }
    const queued = queueSteer(cur.flow, msg.text, msg.steer_version)
    if (!queued.ok) return queued
    this.compat.sessions?.changed?.()
    return queued
  }

  async #preVerifyTurn1(cloudId, preMeta, clientId, signal) {
    const threadId = preMeta?.thread_id
    if (!this.#isThreadAllowed(threadId)) return null
    if (preMeta?.isStream !== true) return null
    if (signal?.aborted || this.#sessionsByThread.has(threadId) || this.#sessionsByCloud.has(cloudId) || !clientId) return null
    const expectedBinding = this.#turnBindings.get(cloudId)
    if (!expectedBinding?.clientId || !expectedBinding?.subscriptionId) return null
    if (expectedBinding.clientId !== clientId) return null
    const verified = await this.verifySoleOfficialClient?.(clientId, expectedBinding.subscriptionId).catch(() => null)
    if (!verified?.ok || verified.clientId !== clientId || verified.subscriptionId !== expectedBinding.subscriptionId) return null
    return verified
  }

  #openHoldIfEligible({ cloudId, threadId, clientId, signal, flowSnapshot, lastTurn, calledVersion, existingSession = null, verified = null }) {
    if (!this.#isThreadAllowed(threadId)) {
      if (existingSession) this.#closeSession(existingSession, 'config_changed')
      return null
    }
    if (signal?.aborted) {
      if (existingSession) this.#closeSession(existingSession, 'aborted')
      return null
    }
    if (this.compat.pendingCountForThread(threadId) !== 0) {
      if (existingSession) this.#closeSession(existingSession, 'bypass_busy')
      return null
    }

    if (existingSession) {
      if (!this.#isLiveSession(existingSession)) return null
      if (existingSession.chainDepth >= this.config.maxChain) {
        this.#closeSession(existingSession, 'max_chain')
        return null
      }
      existingSession.lastTurn = lastTurn
      return this.#waitInHold(existingSession, { signal, calledVersion })
    }

    if (this.#sessionsByThread.has(threadId) || this.#sessionsByCloud.has(cloudId)) return null
    if (!verified?.ok || verified.clientId !== clientId) return null

    // Enforce bounded concurrent hold sessions: evict ONLY the earliest idle hold;
    // NEVER evict an active session waiting for a cloud follow-up reply.
    if (this.#sessionsByThread.size >= this.config.maxConcurrentSessions) {
      let oldestIdle = null
      for (const candidate of this.#sessionsByThread.values()) {
        if (candidate.waiting && !candidate.waiting.settled && !candidate.activeLocalId) {
          if (!oldestIdle || candidate.createdSeq < oldestIdle.createdSeq) {
            oldestIdle = candidate
          }
        }
      }
      if (!oldestIdle) return null
      this.#closeSession(oldestIdle, 'capacity_evicted')
    }

    const initFlow = session({
      phase: 'running',
      steers: Array.isArray(flowSnapshot?.steers) ? flowSnapshot.steers.slice() : [],
      acknowledged: Array.isArray(flowSnapshot?.steers) ? flowSnapshot.steers.length : 0,
    })
    const cur = {
      cloudId,
      threadId,
      clientId,
      subscriptionId: verified.subscriptionId,
      createdSeq: ++this.#sessionSeq,
      flow: initFlow,
      chainDepth: 0,
      lastTurn,
      activeLocalId: null,
      activeLocalMeta: null,
      pickupConfirmed: false,
      pickupTimer: null,
      pickupDeadlineAt: null,
      handedOffAt: null,
      waiting: null,
    }
    this.#sessionsByThread.set(threadId, cur)
    this.#sessionsByCloud.set(cloudId, cur)
    return this.#waitInHold(cur, { signal, calledVersion })
  }

  #checkLateClosed(requestId, steerVersion) {
    const closed = this.#closedClouds.get(requestId)
    if (!closed) return null
    if (closed.reason === 'cancelled') return { ok: false, reason: 'request_cancelled', request_id: requestId }
    if (closed.reason === 'unconfirmed_timeout') return { ok: false, reason: 'request_not_pending', request_id: requestId }
    const sameClosedVersion = (steerVersion === undefined && closed.closedVersion === 0) ||
      steerVersion === closed.closedVersion
    if (sameClosedVersion && ['expired', 'aborted', 'duplicate_retry', 'max_chain', 'bypass_ineligible', 'config_changed', 'capacity_evicted'].includes(closed.reason)) {
      return { ok: true, request_id: requestId, duplicate: true }
    }
    if (steerVersion !== undefined && steerVersion !== closed.closedVersion) {
      return { ok: false, reason: 'request_not_pending', request_id: requestId }
    }
    return null
  }

  async handleDotReply({ request_id, text, steer_version }, { clientId, signal } = {}) {
    if (this.isManagedLocalId(request_id)) {
      return { ok: false, reason: 'request_not_pending' }
    }

    const cur = this.#sessionsByCloud.get(request_id)
    if (cur) {
      if (!clientId || clientId !== cur.clientId) {
        this.#recordTurn(request_id, 'client_rejected', { chainDepth: cur.chainDepth, steerVersion: cur.flow.steers.length })
        return { ok: false, reason: 'unavailable' }
      }
      // Version gate BEFORE the duplicate check: a stale steer_version must always
      // receive steering_required first, even while a hold window is still open.
      const gate = checkVersion(cur.flow, steer_version)
      if (gate) return buildSteerGate(cur.flow)
      // Retry of an already-accepted dot_reply while its hold window is still open:
      // kill the dead hold window immediately and return idempotent success.
      // Compare against the version the hold window was actually opened with
      // (cur.waiting.calledVersion) — cur.flow.steers.length may have moved on since.
      if (cur.waiting && !cur.waiting.settled && !cur.activeLocalId) {
        const heldVersion = cur.waiting.calledVersion ?? 0
        const versionMatchesHeld = (steer_version === undefined && heldVersion === 0) ||
          steer_version === heldVersion
        if (versionMatchesHeld) {
          this.#settleWaiting(cur, null, 'duplicate_retry')
          this.#closeSession(cur, 'duplicate_retry')
          return { ok: true, request_id, duplicate: true }
        }
      }
      if (!cur.activeLocalId) {
        return { ok: false, reason: 'request_not_pending', request_id }
      }

      const localId = cur.activeLocalId
      const localMeta = this.compat.getPendingMeta(localId)
      if (!localMeta) {
        this.#closeSession(cur, 'stale_local')
        return { ok: false, reason: 'request_not_pending', request_id }
      }

      const hasStreamedParts = localMeta.partsCount > 0
      const cleanText = hasStreamedParts ? text : stripRepeatedReplyPrefix(cur.lastTurn?.replyText, text)
      const pickupMs = cur.handedOffAt != null ? performance.now() - cur.handedOffAt : undefined

      // Pause watchdog only while compat.reply executes; never confirm pickup until reply succeeds.
      this.#clearPickupWatchdog(cur)
      const result = await this.compat.reply(localId, cleanText)
      if (!result?.ok) {
        if (result?.reason === 'request_cancelled') {
          this.#closeSession(cur, 'cancelled')
          return { ok: false, reason: 'request_cancelled', request_id }
        }
        // Recoverable validation failure (e.g. empty_reply, prefix_mismatch, reply_too_long):
        // keep session active AND preserve original bounded pickup watchdog.
        this.#restorePickupWatchdogIfUnconfirmed(cur, localId)
        return { ...result, request_id }
      }

      cur.pickupConfirmed = true
      this.#localToCloud.delete(localId)
      cur.activeLocalId = null
      cur.activeLocalMeta = null
      cur.flow.acknowledged = cur.flow.steers.length
      cur.chainDepth++
      this.compat.sessions?.changed?.()
      this.#recordTurn(request_id, 'replied', { pickupMs, chainDepth: cur.chainDepth, steerVersion: cur.flow.steers.length })

      const replyReturn = { ...result, request_id }
      delete replyReturn.thread_id
      if (result.detached) {
        this.#closeSession(cur, 'detached')
        return replyReturn
      }

      const nextTurn = {
        historyLength: localMeta.history.length,
        historyDigest: digestHistoryPrefix(localMeta.history),
        replyText: visibleReply(localMeta.progressPrefix, cleanText),
      }
      const steerGate = await this.#openHoldIfEligible({
        cloudId: request_id,
        threadId: cur.threadId,
        clientId,
        signal,
        lastTurn: nextTurn,
        calledVersion: cur.flow.steers.length,
        existingSession: cur,
      })
      return steerGate || replyReturn
    }

    const lateClosed = this.#checkLateClosed(request_id, steer_version)
    if (lateClosed) {
      this.#recordTurn(request_id, 'late_ignored', { steerVersion: Number.isSafeInteger(steer_version) ? steer_version : undefined })
      return lateClosed
    }

    // Normal Turn 1 (or any non-bridged thread).
    // Pre-verify subscription binding before writing SSE so the hold window is
    // armed synchronously with zero async gap the moment Turn 1's SSE finishes.
    const preMeta = this.compat.getPendingMeta(request_id)
    const verified = preMeta ? await this.#preVerifyTurn1(request_id, preMeta, clientId, signal) : null
    const result = await this.compat.reply(request_id, text, { steer_version })
    if (!result?.ok || result.duplicate || result.detached) {
      return result
    }

    const replyReturn = { ...result }
    if (preMeta && result.thread_id && verified) {
      const steerGate = await this.#openHoldIfEligible({
        cloudId: request_id,
        threadId: result.thread_id,
        clientId,
        signal,
        flowSnapshot: preMeta.flow,
        lastTurn: {
          historyLength: preMeta.history.length,
          historyDigest: digestHistoryPrefix(preMeta.history),
          replyText: visibleReply(preMeta.progressPrefix, preMeta.partsPrefix ? String(text ?? '') : String(text ?? '').trim()),
        },
        calledVersion: preMeta.flow.steers.length === 0 ? steer_version : preMeta.flow.steers.length,
        verified,
      })
      if (steerGate) return steerGate
    }
    return replyReturn
  }

  async handleDotReplyChunk(args, { clientId, signal } = {}) {
    const request_id = args?.request_id
    if (this.isManagedLocalId(request_id)) {
      return { ok: false, reason: 'request_not_pending' }
    }

    const cur = this.#sessionsByCloud.get(request_id)
    if (cur) {
      if (!clientId || clientId !== cur.clientId) {
        this.#recordTurn(request_id, 'client_rejected', { chainDepth: cur.chainDepth, steerVersion: cur.flow.steers.length })
        return { ok: false, reason: 'unavailable' }
      }
      if (cur.waiting && !cur.waiting.settled && !cur.activeLocalId) {
        // Hold window is open and the previous local reply already finished:
        // a stale steer_version must get steering_required first.
        const holdGate = checkVersion(cur.flow, args?.steer_version)
        if (holdGate) return buildSteerGate(cur.flow, { next_sequence: 1 })
        // A retried `final` for the already-delivered reply is an idempotent
        // duplicate: abort the dead hold window instead of stranding it until timeout.
        const heldVersion = cur.waiting.calledVersion ?? 0
        const versionMatchesHeld = (args?.steer_version === undefined && heldVersion === 0) ||
          args?.steer_version === heldVersion
        if (args?.mode === 'final' && versionMatchesHeld) {
          this.#settleWaiting(cur, null, 'duplicate_retry')
          this.#closeSession(cur, 'duplicate_retry')
          return { ok: true, request_id, sequence: args.sequence, duplicate: true }
        }
        // append / abort (or a version mismatch) never belongs to a closed reply stream.
        return { ok: false, reason: 'request_not_pending', request_id }
      }
      const localId = cur.activeLocalId
      const localMeta = localId ? this.compat.getPendingMeta(localId) : null
      const nextSeq = localMeta ? localMeta.partsCount + 1 : 1
      const gate = checkVersion(cur.flow, args?.steer_version)
      if (gate) return buildSteerGate(cur.flow, { next_sequence: nextSeq })
      if (!localId || !localMeta) {
        this.#closeSession(cur, 'stale_local')
        return { ok: false, reason: 'request_not_pending', request_id }
      }

      const pickupMs = !cur.pickupConfirmed && cur.handedOffAt != null ? performance.now() - cur.handedOffAt : undefined
      let chunkText = args.text ?? ''
      if (args.sequence === 1 && args.mode !== 'abort' && localMeta.partsCount === 0) {
        chunkText = stripRepeatedReplyPrefix(cur.lastTurn?.replyText, chunkText)
      }
      // Pause watchdog only during compat.chunk execution; confirm pickup only after res.ok.
      this.#clearPickupWatchdog(cur)
      const res = await this.compat.chunk({
        request_id: localId,
        sequence: args.sequence,
        text: chunkText,
        mode: args.mode,
      })

      if (!res?.ok) {
        if (res?.reason === 'request_cancelled') {
          this.#closeSession(cur, 'cancelled')
          return { ...res, request_id }
        }
        this.#restorePickupWatchdogIfUnconfirmed(cur, localId)
        return { ...res, request_id }
      }
      if (args.mode === 'abort') {
        this.#closeSession(cur, 'cancelled')
        return { ...res, request_id }
      }

      cur.pickupConfirmed = true
      cur.flow.acknowledged = cur.flow.steers.length
      if (args.mode !== 'final') {
        if (pickupMs !== undefined) {
          this.#recordTurn(request_id, 'progress', { pickupMs, chainDepth: cur.chainDepth + 1, steerVersion: cur.flow.steers.length })
        }
        return { ...res, request_id, ...direction(cur.flow) }
      }

      // mode === 'final' completed localId and closed SSE cleanly.
      const fullReplyText = localMeta.partsPrefix + chunkText
      this.#localToCloud.delete(localId)
      cur.activeLocalId = null
      cur.activeLocalMeta = null
      cur.chainDepth++
      this.compat.sessions?.changed?.()
      this.#recordTurn(request_id, 'replied', { pickupMs, chainDepth: cur.chainDepth, steerVersion: cur.flow.steers.length })

      const finalReturn = { ...res, request_id }
      delete finalReturn.thread_id
      if (res.detached) {
        this.#closeSession(cur, 'detached')
        return finalReturn
      }
      const steerGate = await this.#openHoldIfEligible({
        cloudId: request_id,
        threadId: cur.threadId,
        clientId,
        signal,
        lastTurn: {
          historyLength: localMeta.history.length,
          historyDigest: digestHistoryPrefix(localMeta.history),
          replyText: visibleReply(localMeta.progressPrefix, fullReplyText),
        },
        calledVersion: cur.flow.steers.length,
        existingSession: cur,
      })
      return steerGate || finalReturn
    }

    const lateClosed = this.#checkLateClosed(request_id, args?.steer_version)
    if (lateClosed) {
      this.#recordTurn(request_id, 'late_ignored', { steerVersion: Number.isSafeInteger(args?.steer_version) ? args.steer_version : undefined })
      return lateClosed
    }

    const preMeta = args?.mode === 'final' ? this.compat.getPendingMeta(request_id) : null
    const verified = preMeta ? await this.#preVerifyTurn1(request_id, preMeta, clientId, signal) : null
    const res = await this.compat.chunk(args)
    if (args?.mode === 'final' && res?.ok && !res.duplicate && !res.detached && preMeta && res.thread_id && verified) {
      const steerGate = await this.#openHoldIfEligible({
        cloudId: request_id,
        threadId: res.thread_id,
        clientId,
        signal,
        flowSnapshot: preMeta.flow,
        lastTurn: {
          historyLength: preMeta.history.length,
          historyDigest: digestHistoryPrefix(preMeta.history),
          replyText: visibleReply(preMeta.progressPrefix, preMeta.partsPrefix + String(args.text ?? '')),
        },
        calledVersion: preMeta.flow.steers.length === 0 ? args.steer_version : preMeta.flow.steers.length,
        verified,
      })
      if (steerGate) return steerGate
    }
    return res
  }

  handleDotProgress({ request_id, text, phase, steer_version }, { clientId } = {}) {
    if (this.isManagedLocalId(request_id)) {
      return { ok: false, reason: 'request_not_pending' }
    }
    const cur = this.#sessionsByCloud.get(request_id)
    if (cur) {
      if (!clientId || clientId !== cur.clientId) {
        this.#recordTurn(request_id, 'client_rejected', { chainDepth: cur.chainDepth, steerVersion: cur.flow.steers.length })
        return { ok: false, reason: 'unavailable' }
      }
      const gate = checkVersion(cur.flow, steer_version)
      if (gate) return buildSteerGate(cur.flow)
      if (!cur.activeLocalId) {
        return { ok: false, reason: 'request_not_pending', request_id }
      }
      const pickupMs = !cur.pickupConfirmed && cur.handedOffAt != null ? performance.now() - cur.handedOffAt : undefined
      const res = this.compat.progress(cur.activeLocalId, text, { phase })
      if (!res?.ok) {
        if (res?.reason === 'request_cancelled') this.#closeSession(cur, 'cancelled')
        return { ...res, request_id }
      }
      cur.pickupConfirmed = true
      this.#clearPickupWatchdog(cur)
      cur.flow.acknowledged = cur.flow.steers.length
      if (pickupMs !== undefined) {
        this.#recordTurn(request_id, 'progress', { pickupMs, chainDepth: cur.chainDepth + 1, steerVersion: cur.flow.steers.length })
      }
      return { ...res, request_id, ...direction(cur.flow) }
    }
    const lateClosed = this.#checkLateClosed(request_id, steer_version)
    if (lateClosed) {
      // Progress for an already-closed/expired request is never an idempotent success:
      // only an explicit cancel keeps request_cancelled, everything else is not pending.
      if (lateClosed.reason === 'request_cancelled') return lateClosed
      return { ok: false, reason: 'request_not_pending', request_id }
    }
    return this.compat.progress(request_id, text, { phase, steer_version })
  }

  async handleDotCancel({ request_id }, { clientId } = {}) {
    if (this.isManagedLocalId(request_id)) {
      return { ok: false, reason: 'request_not_pending' }
    }
    const cur = this.#sessionsByCloud.get(request_id)
    if (cur) {
      if (!clientId || clientId !== cur.clientId) {
        return { ok: false, reason: 'unavailable' }
      }
      const localId = cur.activeLocalId
      this.#closeSession(cur, 'cancelled')
      if (localId) {
        const res = await this.compat.cancel(localId)
        return { ...res, request_id }
      }
      return { ok: true, request_id, status: 'cancelled' }
    }
    const res = await this.compat.cancel(request_id)
    this.noteLocalCancelled(request_id)
    return res
  }

  dispose() {
    this.#disposed = true
    for (const cur of [...this.#sessionsByCloud.values()]) {
      this.#closeSession(cur, 'disposed')
    }
    this.#sessionsByThread.clear()
    this.#sessionsByCloud.clear()
    this.#localToCloud.clear()
  }
}
