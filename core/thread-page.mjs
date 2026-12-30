// Alma numbers active-path messages from the oldest, and --json returns
// message metadata as well as text. Never infer a completed turn from idle alone.
async function page(runner, id, limit, offset, options) {
  if (!/^[A-Za-z0-9][A-Za-z0-9_-]{5,100}$/.test(id)) throw new TypeError('Invalid thread_id')
  const result = await runner(['thread', 'messages', id, String(limit), '--full', '--offset', String(offset), '--json'], options)
  if (result?.code || result?.signal) throw new Error('Thread history unavailable')
  const data = JSON.parse(result.stdout)
  if (!Number.isSafeInteger(data.total) || !Array.isArray(data.messages)) throw new Error('Unexpected thread page')
  return data
}

function extract(row) {
  return {
    message_id: row.id,
    role: row.message?.role,
    timestamp: row.timestamp ?? row.createdAt,
    text: (row.message?.parts || []).filter(x => x.type === 'text').map(x => x.text).join('\n'),
  }
}

export async function checkThread(runner, task) {
  const args = { timeoutMs: 15000 }
  let data = await page(runner, task.thread_id, 1, 0, args)
  if (data.total > 1) data = await page(runner, task.thread_id, 1, data.total - 1, args)
  const row = data.messages[0]
  if (!row || row.threadId !== task.thread_id || row.message?.role !== 'assistant') return
  const time = Date.parse(row.timestamp ?? row.createdAt)
  const start = task.reserved_at_ms ?? Date.parse(task.created_at)
  if (!Number.isFinite(time) || !Number.isFinite(start) || time < start) return
  const reason = row.metadata?.turnEndReason
  if (!['stop','error','cancelled','aborted'].includes(reason)) return
  return { ...extract(row), status: reason === 'stop' ? 'completed' : reason === 'error' ? 'failed' : 'cancelled' }
}

export async function readMessage(runner, { thread_id, message_id, char_offset = 0, max_chars = 16000 }) {
  if (typeof message_id !== 'string' || !message_id) throw new TypeError('Missing message_id')
  if (!Number.isSafeInteger(char_offset) || char_offset < 0 || !Number.isSafeInteger(max_chars) || max_chars <= 0) throw new TypeError('Invalid range')
  let end = (await page(runner, thread_id, 1, 0)).total
  while (end > 0) {
    const start = Math.max(end - 20, 0)
    const data = await page(runner, thread_id, end - start, start)
    const row = data.messages.find(x => x.id === message_id && x.threadId === thread_id)
    if (row) {
      const msg = extract(row)
      const text = msg.text
      let next = Math.min(text.length, char_offset + max_chars)
      if (next < text.length && /[\uDC00-\uDFFF]/.test(text[next])) next++
      return { ...msg, thread_id, found: true, text: text.slice(char_offset, next), next_char_offset: next < text.length ? next : null }
    }
    end = start
  }
  return { thread_id, message_id, found: false }
}
