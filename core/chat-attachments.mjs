import { isNotifyThreadId } from './state.mjs'

export const DEFAULT_MAX_BODY_BYTES = 20 * 1024 * 1024

const DATA_URI_BASE64_RE = /data:[a-z0-9.+-]+\/[a-z0-9.+-]+(?:;[a-z0-9.+-]+=[a-z0-9."+-]+)*;base64,[A-Za-z0-9+/=_\r\n-]*/gi
const DATA_URI_ANY_BASE64_RE = /data:[^,\s"']*;base64,[A-Za-z0-9+/=_\r\n-]*/gi
const FORBIDDEN_METADATA_KEYS = new Set([
  'data',
  'base64',
  'b64',
  'raw_base64',
  'rawbase64',
  'image_base64',
  'imagebase64',
  'bytes',
  'buffer',
  'blob',
  'raw',
  'binary',
  'inline_data',
  'inlinedata',
  'data_url',
  'dataurl',
  'content',
])
const FORBIDDEN_THREAD_KEYS = new Set(['__proto__', 'constructor', 'prototype', 'toString', 'valueOf'])
const IMAGE_PART_TYPES = new Set(['image_url', 'input_image', 'image'])
const ATTACHMENT_PART_TYPES = new Set(['file', 'input_file', 'input_audio', 'audio'])

function isPlainObject(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const proto = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

function looksLikeDataUri(value) {
  return typeof value === 'string' && /^data:/i.test(value.trim())
}

function looksLikeRawBase64Blob(value) {
  if (typeof value !== 'string') return false
  const trimmed = value.trim()
  if (trimmed.length < 128) return false
  if (/^(?:https?|file):\/\//i.test(trimmed)) return false
  if (/[\\\s]/.test(trimmed)) return false
  if (/^[A-Za-z]:\//.test(trimmed)) return false
  if (/^[A-Za-z0-9+/]+={0,2}$/.test(trimmed) && (/[+/=]/.test(trimmed) || trimmed.length >= 256)) return true
  if (/^[A-Za-z0-9_-]{256,}$/.test(trimmed)) return true
  return false
}

export function stripBase64FromText(value) {
  const input = typeof value === 'string' ? value : String(value ?? '')
  let omitted = false
  let text = input.replace(DATA_URI_BASE64_RE, () => {
    omitted = true
    return '[base64 omitted]'
  })
  text = text.replace(DATA_URI_ANY_BASE64_RE, () => {
    omitted = true
    return '[base64 omitted]'
  })
  return { text, omitted }
}

export function isImagePart(part) {
  if (!part || typeof part !== 'object') return false
  const type = typeof part.type === 'string' ? part.type.toLowerCase() : ''
  if (IMAGE_PART_TYPES.has(type)) return true
  if (part.image_url != null && (typeof part.image_url === 'string' || typeof part.image_url?.url === 'string')) return true
  return false
}

export function isAttachmentPart(part) {
  if (!part || typeof part !== 'object') return false
  if (isImagePart(part)) return true
  const type = typeof part.type === 'string' ? part.type.toLowerCase() : ''
  return ATTACHMENT_PART_TYPES.has(type)
}

export function countMediaParts(content) {
  if (!Array.isArray(content)) return { imageCount: 0, otherAttachmentCount: 0 }
  let imageCount = 0
  let otherAttachmentCount = 0
  for (const part of content) {
    if (isImagePart(part)) imageCount++
    else if (isAttachmentPart(part)) otherAttachmentCount++
  }
  return { imageCount, otherAttachmentCount }
}

export function hasImagePart(content) {
  return countMediaParts(content).imageCount > 0
}

function sanitizeValue(value, depth, seen) {
  if (value === null || value === undefined) return value
  if (typeof value === 'boolean' || typeof value === 'number') return Number.isFinite(value) || typeof value === 'boolean' ? value : undefined
  if (typeof value === 'string') {
    if (looksLikeDataUri(value) && /;base64,/i.test(value)) return '[base64 omitted]'
    if (looksLikeRawBase64Blob(value)) return '[base64 omitted]'
    const { text } = stripBase64FromText(value)
    return text
  }
  if (depth >= 4) return undefined
  if (typeof value !== 'object') return undefined
  if (seen.has(value)) return undefined
  seen.add(value)
  try {
    if (Array.isArray(value)) {
      return value.map((item) => sanitizeValue(item, depth + 1, seen)).filter((item) => item !== undefined)
    }
    const out = {}
    for (const key of Object.keys(value)) {
      const lower = key.toLowerCase()
      if (FORBIDDEN_METADATA_KEYS.has(lower)) continue
      const raw = value[key]
      if (lower === 'source' && raw && typeof raw === 'object') continue
      if (['url', 'src', 'href', 'uri', 'preview_url', 'previewurl'].includes(lower) && looksLikeDataUri(raw)) continue
      if (typeof raw === 'string' && (looksLikeDataUri(raw) && /;base64,/i.test(raw) || looksLikeRawBase64Blob(raw))) continue
      const cleaned = sanitizeValue(raw, depth + 1, seen)
      if (cleaned !== undefined) out[key] = cleaned
    }
    return out
  } finally {
    seen.delete(value)
  }
}

export function sanitizeAttachments(raw) {
  if (!Array.isArray(raw)) return []
  const seen = new WeakSet()
  const out = []
  for (const item of raw) {
    if (item === null || item === undefined) continue
    if (typeof item === 'string') {
      if (looksLikeDataUri(item) && /;base64,/i.test(item)) {
        out.push({ omitted: 'base64' })
      } else if (looksLikeRawBase64Blob(item)) {
        out.push({ omitted: 'base64' })
      } else {
        out.push(stripBase64FromText(item).text)
      }
      continue
    }
    const cleaned = sanitizeValue(item, 0, seen)
    if (cleaned && typeof cleaned === 'object') out.push(cleaned)
  }
  return out
}

export function isTrustedThreadId(value, validateThreadId = null) {
  if (typeof value !== 'string') return false
  if (FORBIDDEN_THREAD_KEYS.has(value)) return false
  if (!isNotifyThreadId(value)) return false
  if (typeof validateThreadId === 'function' && !validateThreadId(value)) return false
  return true
}

export function resolveThreadId(req, body, { trustBodyMetadata = true, validateThreadId = null } = {}) {
  const headerRaw = req?.headers?.['x-alma-thread-id']
  if (headerRaw !== undefined && headerRaw !== '') {
    if (typeof headerRaw !== 'string') return undefined
    return isTrustedThreadId(headerRaw, validateThreadId) ? headerRaw : undefined
  }
  if (!trustBodyMetadata || !isPlainObject(body?.metadata)) return undefined
  const hasSnake = Object.hasOwn(body.metadata, 'thread_id') && body.metadata.thread_id !== undefined && body.metadata.thread_id !== ''
  const hasCamel = Object.hasOwn(body.metadata, 'threadId') && body.metadata.threadId !== undefined && body.metadata.threadId !== ''
  if (!hasSnake && !hasCamel) return undefined
  if (hasSnake && hasCamel && body.metadata.thread_id !== body.metadata.threadId) return undefined
  const candidate = hasSnake ? body.metadata.thread_id : body.metadata.threadId
  return isTrustedThreadId(candidate, validateThreadId) ? candidate : undefined
}
