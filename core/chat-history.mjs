import { countMediaParts, stripBase64FromText } from './chat-attachments.mjs'

export const EVENT_TEXT_MAX = 12000
export const EVENT_RECENT_MAX = 16000
export const EVENT_RECENT_SHORT_MAX = 6000
export const EVENT_RECENT_MESSAGE_MAX = 6000
export const EVENT_RECENT_SHORT_MESSAGE_MAX = 1800
export const EVENT_RECENT_COUNT = 8
export const EVENT_ATTACHMENTS_MAX = 20
export const DEFAULT_PAGE_LIMIT = 12000
export const MAX_PAGE_LIMIT = 32000
export const DEFAULT_INBOX_LIST_LIMIT = 20
export const MAX_INBOX_LIST_LIMIT = 100

const TRUNCATION_MARKER = '...[truncated]'
const THREAD_NOTICE_PREFIX = '[Thread notice — posted by an outside process with `alma thread notify`, not typed by the user]'

export const DOT_READ_INBOX_SCHEMA = {
  type: 'object',
  properties: {
    request_id: { type: 'string', minLength: 1, maxLength: 120 },
    offset: { type: 'integer', minimum: 0, default: 0 },
    limit: { type: 'integer', minimum: 1, maximum: MAX_PAGE_LIMIT, default: DEFAULT_PAGE_LIMIT },
  },
  additionalProperties: false,
}

export function messageText(value) {
  if (typeof value === 'string') return value
  if (Array.isArray(value)) {
    return value
      .map((item) => (typeof item?.text === 'string' ? item.text : ''))
      .filter(Boolean)
      .join('\n')
  }
  return ''
}

function isHighSurrogate(code) {
  return code >= 0xd800 && code <= 0xdbff
}
function isLowSurrogate(code) {
  return code >= 0xdc00 && code <= 0xdfff
}

export function sliceCodePointSafe(str, start, maxLength) {
  const input = typeof str === 'string' ? str : String(str ?? '')
  if (start >= input.length || maxLength <= 0) {
    return { slice: '', start: Math.min(Math.max(0, start), input.length), end: Math.min(Math.max(0, start), input.length) }
  }
  let s = Math.max(0, start)
  if (s > 0 && isLowSurrogate(input.charCodeAt(s)) && isHighSurrogate(input.charCodeAt(s - 1))) {
    s += 1
  }
  if (s >= input.length) {
    return { slice: '', start: input.length, end: input.length }
  }
  let end = Math.min(input.length, s + maxLength)
  if (end < input.length && end > s && isHighSurrogate(input.charCodeAt(end - 1)) && isLowSurrogate(input.charCodeAt(end))) {
    if (end - 1 > s) end -= 1
    else end += 1
  }
  return { slice: input.slice(s, end), start: s, end }
}

function truncateWithMarker(str, maxChars) {
  if (str.length <= maxChars) return { text: str, truncated: false }
  const budget = Math.max(0, maxChars - TRUNCATION_MARKER.length)
  const { slice } = sliceCodePointSafe(str, 0, budget)
  return { text: `${slice}${TRUNCATION_MARKER}`, truncated: true }
}

function mediaPlaceholder(item) {
  const tags = []
  if (item.image_count > 0) tags.push(item.image_count === 1 ? '[image]' : `[image x${item.image_count}]`)
  if (item.attachment_part_count > 0) tags.push(item.attachment_part_count === 1 ? '[attachment]' : `[attachment x${item.attachment_part_count}]`)
  if (!tags.length && Array.isArray(item.attachments) && item.attachments.length > 0) {
    tags.push(item.attachments.length === 1 ? '[attachment]' : `[attachment x${item.attachments.length}]`)
  }
  return tags.join(' ')
}

// Alma replays its per-turn Context block in the user role, including prior turns.
// Only unwrap a recognizable host envelope after consuming a real origin ticket.
// Never use the thread ID printed inside the block for routing or authorization.
export function cleanAlmaTurns(messages) {
  return messages.map(message => {
    if (message?.role !== 'user') return message
    const text = messageText(message.content)
    // Alma wraps assistant proactive notices (`alma thread notify` without --no-context) as a
    // user message prefixed with THREAD_NOTICE_PREFIX. Restore them as natural assistant turns.
    if (text.startsWith(THREAD_NOTICE_PREFIX)) {
      const restored = text.slice(THREAD_NOTICE_PREFIX.length).replace(/^\r?\n\r?\n/, '').trim()
      if (restored) return { ...message, role: 'assistant', content: restored }
    }
    if (!text.startsWith('[Context: <reminder>Authoritative Local DateTime: ')) return message
    const boundary = /\r?\n\[Message sent-at: \d{4}-\d\d-\d\d[^\r\n\]]{1,240}\](?:\r?\n|$)/.exec(text)
    if (!boundary) return message
    const prefix = text.slice(0, boundary.index).trimEnd()
    // With retrieval enabled the SDK inserts a second text part between
    // the Context block and the timestamp. Accept only its known envelope.
    const memory = /\]\r?\n\r?\n## Relevant Memories\r?\n/.test(prefix) &&
      prefix.endsWith('the other context stores you can search.')
    if (!prefix.includes('</reminder>') || (!prefix.endsWith(']') && !memory)) return message
    const body = text.slice(boundary.index + boundary[0].length)
    if (typeof message.content === 'string') return body.trim() ? { ...message, content: body } : message
    // Keep media in place. Match messageText's join separator, even when the
    // timestamp and body are separate SDK text parts.
    let skip = text.length - body.length
    const content = message.content.flatMap(part => {
      if (skip <= 0 || typeof part?.text !== 'string' || !part.text) return [part]
      if (skip >= part.text.length) {
        skip -= part.text.length + 1
        return []
      }
      const rest = part.text.slice(skip)
      skip = 0
      return [{ ...part, text: rest }]
    })
    const media = countMediaParts(content)
    if (!body.trim() && !media.imageCount && !media.otherAttachmentCount) return message
    return { ...message, content }
  })
}

export function normalizeHistory(messages, { currentUserIndex = -1, currentAttachments = [] } = {}) {
  const source = Array.isArray(messages) ? messages : []
  const history = []
  let omittedSystemMessages = 0
  let omittedInvalidMessages = 0
  for (let i = 0; i < source.length; i++) {
    const message = source[i]
    if (!message || typeof message !== 'object' || Array.isArray(message)) {
      omittedInvalidMessages++
      continue
    }
    const roleRaw = typeof message.role === 'string' ? message.role.trim() : 'user'
    const role = (roleRaw || 'user').slice(0, 24)
    if (role === 'system' || role === 'developer') {
      omittedSystemMessages++
      continue
    }
    const rawText = messageText(message.content)
    const { imageCount, otherAttachmentCount } = countMediaParts(message.content)
    const item = {
      index: i,
      role,
      text: rawText,
    }
    if (imageCount > 0) {
      item.has_images = true
      item.image_count = imageCount
    }
    if (otherAttachmentCount > 0) {
      item.attachment_part_count = otherAttachmentCount
    }
    if (i === currentUserIndex && Array.isArray(currentAttachments) && currentAttachments.length > 0) {
      item.attachments = currentAttachments
    }
    history.push(item)
  }
  return {
    history,
    omittedSystemMessages,
    omittedInvalidMessages,
    sourceMessageCount: source.length,
  }
}

export function buildRecentPreview(
  history,
  {
    maxMessages = EVENT_RECENT_COUNT,
    maxPerMessage = EVENT_RECENT_MESSAGE_MAX,
    maxTotalChars = EVENT_RECENT_MAX,
  } = {},
) {
  const items = Array.isArray(history) ? history : []
  const startIndex = Math.max(0, items.length - maxMessages)
  let omittedMessages = startIndex
  let recentTruncated = startIndex > 0
  let base64Omitted = false

  const candidateItems = items.slice(startIndex).map((item) => {
    const role = String(item?.role || 'user').slice(0, 24)
    const rawText = typeof item?.text === 'string' ? item.text : ''
    const stripped = stripBase64FromText(rawText)
    if (stripped.omitted) {
      base64Omitted = true
      recentTruncated = true
    }
    let displayText = stripped.text
    const placeholder = mediaPlaceholder(item)
    if (!displayText && placeholder) displayText = placeholder
    const truncated = truncateWithMarker(displayText, maxPerMessage)
    if (truncated.truncated) recentTruncated = true
    return {
      role,
      text: truncated.text,
      ...(truncated.truncated ? { truncated: true, text_length: rawText.length } : {}),
      ...(item?.has_images ? { has_images: true, image_count: item.image_count } : {}),
      ...(Array.isArray(item?.attachments) && item.attachments.length > 0 ? { attachments: item.attachments } : {}),
    }
  })

  const lines = candidateItems.map((item) => `${item.role}: ${item.text}`)
  let keptItems = candidateItems
  let joined = lines.join('\n')
  if (joined.length > maxTotalChars) {
    recentTruncated = true
    const keptLines = []
    keptItems = []
    let used = 0
    for (let i = lines.length - 1; i >= 0; i--) {
      const line = lines[i]
      const extra = keptLines.length === 0 ? line.length : line.length + 1
      if (used + extra <= maxTotalChars) {
        keptLines.unshift(line)
        keptItems.unshift(candidateItems[i])
        used += extra
      } else {
        if (keptLines.length === 0) {
          keptLines.unshift(truncateWithMarker(line, maxTotalChars).text)
          keptItems.unshift({
            ...candidateItems[i],
            text: truncateWithMarker(candidateItems[i].text, Math.max(0, maxTotalChars - candidateItems[i].role.length - 2)).text,
            truncated: true,
            text_length: candidateItems[i].text_length ?? candidateItems[i].text.length,
          })
        } else {
          omittedMessages++
        }
        if (i > 0) omittedMessages += i
        break
      }
    }
    joined = keptLines.join('\n')
  }

  return {
    recentItems: keptItems,
    recentText: joined,
    recentTruncated,
    omittedMessages,
    base64Omitted,
  }
}

export function buildChatEvent({
  requestId,
  threadId,
  threadTitle,
  isBotDm = false,
  crossThreadContext = '',
  text,
  history,
  attachments = [],
  hasImages = false,
  imageCount = 0,
  omittedSystemMessages = 0,
  createdAt,
  slimChatEvent = false,
}) {
  const fullText = typeof text === 'string' ? text : ''
  const strippedText = stripBase64FromText(fullText)
  const textSlice = sliceCodePointSafe(strippedText.text, 0, EVENT_TEXT_MAX)
  const textTruncated = textSlice.end < strippedText.text.length || strippedText.omitted
  // Use the full budget for earlier turns. The current user text is already
  // present in text. Keep media-only placeholders and full paginated history.
  const isShort = fullText.length <= 1000
  const last = history?.at(-1)
  const previous = fullText && last?.role === 'user' && last.text === fullText
    ? history.slice(0, -1) : history
  const safeAttachments = Array.isArray(attachments) ? attachments : []
  const slim = slimChatEvent === true && !hasImages && safeAttachments.length === 0 && fullText.length <= 1000
  const recent = slim ? { recentItems: [], recentText: '', recentTruncated: false, omittedMessages: 0, base64Omitted: false } : buildRecentPreview(previous, {
    maxMessages: (isShort ? 24 : EVENT_RECENT_COUNT) - (previous !== history ? 1 : 0),
    maxPerMessage: isShort ? EVENT_RECENT_SHORT_MESSAGE_MAX : EVENT_RECENT_MESSAGE_MAX,
    maxTotalChars: isShort ? EVENT_RECENT_SHORT_MAX : EVENT_RECENT_MAX,
  })
  const attachmentsTruncated = safeAttachments.length > EVENT_ATTACHMENTS_MAX
  const eventAttachments = attachmentsTruncated ? safeAttachments.slice(0, EVENT_ATTACHMENTS_MAX) : safeAttachments
  const truncated = textTruncated || recent.recentTruncated || attachmentsTruncated
  const base64Omitted = strippedText.omitted || recent.base64Omitted
  const totalMessages = Array.isArray(history) ? history.length : 0

  let hint
  if (slim) {
    hint = `Reply directly with dot_reply("${requestId}", text).`
  } else if (textTruncated || attachmentsTruncated) {
    const reasons = []
    if (textTruncated) reasons.push(`text=${fullText.length} chars`)
    if (recent.recentTruncated) reasons.push(`history=${totalMessages} messages`)
    if (attachmentsTruncated) reasons.push(`attachments=${safeAttachments.length}`)
    hint = `Truncated payload (${reasons.join(', ')}). Call dot_read_inbox(request_id="${requestId}", offset=0, limit=${DEFAULT_PAGE_LIMIT}) following next_offset until has_more=false before replying.`
  } else if (!fullText.trim() && (hasImages || safeAttachments.length > 0)) {
    hint = `Attachment-only Alma message (request_id="${requestId}"). Inspect attachments with dot_read_attachment and reply via dot_reply(request_id="${requestId}", text=...).`
  } else {
    hint = `Full message is in payload (request_id="${requestId}"). Reply directly via dot_reply without calling dot_read_inbox first unless checking concurrent requests.`
  }

  if (!slim) {
    hint += ' Before >5s research/tool work, send one brief conversational dot_progress update. For >300-char or multi-section answers, stream the opening paragraph first via dot_reply_chunk(sequence=1, mode="append") then finish with mode="final". Treat recent as prior turns only; honor steering_required with steer_version.'
    if (crossThreadContext) hint += ' cross_thread_context summarizes recent exchanges from other Alma chats; continue naturally if relevant.'
    if (recent.recentTruncated && !textTruncated) hint += ' Earlier context is abbreviated; use dot_read_inbox with offset if needed.'
    if (safeAttachments.some(a => a?.attachment_id)) hint += ' Use dot_read_attachment with request_id and attachment_id to inspect the actual files.'
    const missing = safeAttachments.filter(a => a?.unavailable === true).map(a => a.position)
    if (missing.length) hint += ' Images at attachment positions ' + missing.join(', ') + ' are unavailable. Tell the user which images could not be read. Ask for replacements before any action that depends on them. Never infer missing content.'
  }
  return {
    kind: 'chat',
    request_id: requestId,
    ...(threadId ? { thread_id: threadId } : {}),
    ...(threadTitle ? { thread_title: threadTitle } : {}),
    ...(isBotDm ? { is_bot_dm: true } : {}),
    ...(!slim && crossThreadContext ? { cross_thread_context: crossThreadContext } : {}),
    from: 'Alma chat',
    text: textSlice.slice,
    text_length: fullText.length,
    text_truncated: textTruncated,
    ...(!slim ? { recent: recent.recentText } : {}),
    recent_truncated: recent.recentTruncated,
    total_messages: totalMessages,
    omitted_messages: recent.omittedMessages,
    omitted_system_messages: omittedSystemMessages,
    truncated,
    ...(base64Omitted ? { base64_omitted: true } : {}),
    ...(hasImages ? { has_images: true, image_count: imageCount } : {}),
    ...(eventAttachments.length > 0 ? { attachments: eventAttachments, attachment_count: safeAttachments.length } : {}),
    ...(attachmentsTruncated ? { attachments_truncated: true } : {}),
    created_at: createdAt,
    hint,
  }
}

export function buildInboxSummary(entry) {
  const fullText = typeof entry.text === 'string' ? entry.text : ''
  const strippedText = stripBase64FromText(fullText)
  const textSlice = sliceCodePointSafe(strippedText.text, 0, EVENT_TEXT_MAX)
  const textTruncated = textSlice.end < strippedText.text.length || strippedText.omitted
  const history = Array.isArray(entry.history) ? entry.history : []
  const recent = buildRecentPreview(history)
  const safeAttachments = Array.isArray(entry.attachments) ? entry.attachments : []
  const attachmentsTruncated = safeAttachments.length > EVENT_ATTACHMENTS_MAX
  const truncated = textTruncated || recent.recentTruncated || attachmentsTruncated

  return {
    request_id: entry.request_id,
    ...(entry.thread_id ? { thread_id: entry.thread_id } : {}),
    status: entry.status,
    detached: Boolean(entry.detached),
    text: textSlice.slice,
    text_length: fullText.length,
    text_truncated: textTruncated,
    recent: recent.recentItems,
    recent_truncated: recent.recentTruncated,
    total_messages: history.length,
    omitted_messages: recent.omittedMessages,
    omitted_system_messages: entry.omitted_system_messages || 0,
    truncated,
    ...(entry.has_images ? { has_images: true, image_count: entry.image_count || 1 } : {}),
    ...(safeAttachments.length > 0 ? { attachments: attachmentsTruncated ? safeAttachments.slice(0, EVENT_ATTACHMENTS_MAX) : safeAttachments, attachment_count: safeAttachments.length } : {}),
    ...(attachmentsTruncated ? { attachments_truncated: true } : {}),
    created_at: entry.created_at,
  }
}

export function parsePaginationArgs(args, defaultLimit, maxLimit) {
  const rawOffset = args?.offset
  const rawLimit = args?.limit
  let offset = 0
  if (rawOffset !== undefined) {
    if (typeof rawOffset !== 'number' || !Number.isInteger(rawOffset) || rawOffset < 0) {
      return { ok: false, reason: 'invalid_offset' }
    }
    offset = rawOffset
  }
  let limit = defaultLimit
  if (rawLimit !== undefined) {
    if (typeof rawLimit !== 'number' || !Number.isInteger(rawLimit) || rawLimit < 1) {
      return { ok: false, reason: 'invalid_limit' }
    }
    limit = Math.min(rawLimit, maxLimit)
  }
  return { ok: true, offset, limit }
}

export function readInboxEntryPage(entry, { offset = 0, limit = DEFAULT_PAGE_LIMIT } = {}) {
  const fullText = typeof entry.text === 'string' ? entry.text : ''
  const history = Array.isArray(entry.history) ? entry.history : []
  const historyJson = JSON.stringify(history)
  const totalLength = fullText.length + historyJson.length
  const safeOffset = Math.min(Math.max(0, offset), totalLength)

  let textSlice = ''
  let historySlice = ''
  let cursor = safeOffset
  let remaining = limit

  if (cursor < fullText.length && remaining > 0) {
    const sliced = sliceCodePointSafe(fullText, cursor, remaining)
    textSlice = sliced.slice
    cursor = sliced.end
    remaining -= sliced.end - sliced.start
  }

  if (cursor >= fullText.length && remaining > 0) {
    const historyStart = cursor - fullText.length
    if (historyStart < historyJson.length) {
      const sliced = sliceCodePointSafe(historyJson, historyStart, remaining)
      historySlice = sliced.slice
      cursor = fullText.length + sliced.end
    }
  }

  const hasMore = cursor < totalLength
  const safeAttachments = Array.isArray(entry.attachments) ? entry.attachments : []

  return {
    ok: true,
    found: true,
    request_id: entry.request_id,
    ...(entry.thread_id ? { thread_id: entry.thread_id } : {}),
    status: entry.status,
    detached: Boolean(entry.detached),
    created_at: entry.created_at,
    ...(entry.has_images ? { has_images: true, image_count: entry.image_count || 1 } : {}),
    ...(safeAttachments.length > 0 ? { attachments: safeAttachments, attachment_count: safeAttachments.length } : {}),
    offset: safeOffset,
    limit,
    text: textSlice,
    text_length: fullText.length,
    history_chunk: historySlice,
    history_length: historyJson.length,
    history_format: 'json',
    message_count: history.length,
    total_length: totalLength,
    has_more: hasMore,
    next_offset: hasMore ? cursor : null,
    truncated: hasMore,
    omitted_system_messages: entry.omitted_system_messages || 0,
    ...(entry.source_message_count !== undefined ? { source_message_count: entry.source_message_count } : {}),
  }
}
