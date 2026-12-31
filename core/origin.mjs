import { randomUUID } from 'node:crypto'
import { isNotifyThreadId } from './state.mjs'

// Alma's provider SDK config is shared by all chats. Bind a single outgoing
// prompt to its origin without parsing the user's text or trusting a global
// "last active" thread. Only the opaque ticket travels in the system prompt.
export function bindOrigins(context) {
  const tickets = new Map()
  const hook = context?.events?.on?.('chat.system.transform', (input, output) => {
    const provider = String(input?.providerId ?? '')
    if (provider !== 'chatgpt-dot' && provider !== 'plugin:alma-dot-plugin:chatgpt-dot') return
    if (!isNotifyThreadId(input.threadId) || !output || typeof input.systemPrompt !== 'string') return
    const now = Date.now()
    for (const [id, entry] of tickets) if (entry.expires <= now) tickets.delete(id)
    if (tickets.size >= 2048) tickets.delete(tickets.keys().next().value)
    // Reuse an already embedded live ticket if the host re-transforms the same system prompt.
    const existing = [...input.systemPrompt.matchAll(/\[alma-dot-route:([a-f0-9-]{36})\]/g)].at(-1)?.[1]
    if (existing && tickets.get(existing)?.thread === input.threadId) {
      tickets.get(existing).expires = now + 600_000
      return
    }
    const id = randomUUID()
    tickets.set(id, { thread: input.threadId, expires: now + 600_000 })
    output.systemPrompt = input.systemPrompt + '\n[alma-dot-route:' + id + ']'
  })
  return {
    consume(messages) {
      const now = Date.now()
      for (const [id, entry] of tickets) if (entry.expires <= now) tickets.delete(id)
      const ids = new Set()
      for (const message of messages) {
        if (message.role !== 'system' && message.role !== 'developer') continue
        const parts = Array.isArray(message.content) ? message.content : [message.content]
        for (const part of parts) {
          const text = typeof part === 'string' ? part : part?.text
          if (typeof text !== 'string') continue
          for (const [, id] of text.matchAll(/\[alma-dot-route:([a-f0-9-]{36})\]/g)) {
            const ticket = tickets.get(id)
            if (ticket && ticket.expires > now) {
              // Keep the ticket alive for the turn's TTL so steerFold / retry continuations
              // in the same turn keep their originating thread_id and context cleaning.
              ticket.expires = now + 600_000
              ids.add(ticket.thread)
            }
          }
        }
      }
      return ids.size === 1 ? [...ids][0] : undefined
    },
    dispose() {
      tickets.clear()
      if (typeof hook === 'function') hook()
      else hook?.dispose?.()
    }
  }
}
