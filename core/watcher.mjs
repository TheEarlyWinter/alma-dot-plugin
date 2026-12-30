import { randomBytes } from 'node:crypto'

function taskKey(taskId, round) { return `${taskId}:${round}` }
function tokenId() { return `watch_${Date.now().toString(36)}_${randomBytes(5).toString('hex')}` }
function cleanSummary(value, max = 2000) {
  return String(value || '')
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, '[redacted bearer]')
    .replace(/\b(?:xox[baprs]-)[A-Za-z0-9-]+/gi, '[redacted slack token]')
    .replace(/whsec_[A-Za-z0-9+/=]+/g, '[redacted webhook secret]')
    .replace(/(?:password|secret|api[_-]?key)\s*[:=]\s*\S+/gi, '$1=[redacted]')
    .slice(-max)
}
function statusForPane(output, pane) {
  const line = String(output || '').split(/\r?\n/).find((x) => x.includes(pane))
  if (!line) return null
  const lower = line.toLowerCase()
  if (/\b(working|busy|running|executing)\b/.test(lower)) return 'working'
  if (/\b(done|idle|finished|complete|completed)\b/.test(lower)) return 'done'
  return null
}
function extractThreadId(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  return obj.threadId || obj.thread_id || obj.thread?.id || obj.message?.threadId || out.threadId || out.thread_id || null
}
function isDotContext(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const value = [obj.providerId, obj.provider_id, obj.model, obj.modelId, obj.model_id, out.providerId, out.model]
    .filter(Boolean).join(' ').toLowerCase()
  return value.includes('chatgpt-dot') || value.includes('chatgpt_dot')
}
function partsText(parts) {
  if (!Array.isArray(parts)) return null
  const texts = parts.filter((part) => part && part.type === 'text' && typeof part.text === 'string').map((part) => part.text)
  return texts.length ? texts.join('\n') : null
}
function extractMessageText(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  if (typeof obj.response?.content === 'string') return obj.response.content
  if (typeof out.response?.content === 'string') return out.response.content
  const fromInputParts = partsText(obj.message?.parts)
  if (fromInputParts !== null) return fromInputParts
  const fromOutputParts = partsText(out.message?.parts)
  if (fromOutputParts !== null) return fromOutputParts
  const candidate = obj.message?.text ?? obj.message?.content ?? obj.text ?? out.message?.text ?? out.message?.content ?? out.text
  return typeof candidate === 'string' ? candidate : null
}
function assistantFinal(input, output) {
  const obj = input && typeof input === 'object' ? input : {}
  const out = output && typeof output === 'object' ? output : {}
  const message = obj.message || out.message || obj
  const role = String(message?.role || obj.role || '').toLowerCase()
  const explicitFinal = message?.isFinal ?? message?.is_final ?? obj.isFinal ?? obj.is_final ?? out.isFinal ?? out.is_final
  if (explicitFinal === false || message?.streaming === true || obj.streaming === true) return false
  if (explicitFinal === true) return role === 'assistant' || !role
  // chat.message.didReceive is delivered after a whole assistant message (with response.content or message.parts).
  const text = extractMessageText(obj, out)
  return (role === 'assistant' || (!role && typeof obj.response?.content === 'string')) && typeof text === 'string'
}

export class CompletionWatcher {
  #timer = null
  #disposed = false
  #hookDisposables = []
  #polling = false

  constructor({ store, runner, publishEvent, context, pollIntervalMs = 5000, parseStatus = statusForPane, readLines = 120 }) {
    this.store = store
    this.runner = runner
    this.publishEvent = publishEvent || (async () => {})
    this.context = context
    this.pollIntervalMs = pollIntervalMs
    this.parseStatus = parseStatus
    this.readLines = readLines
  }

  async start() {
    await this.store.init()
    if (this.context?.events?.on) {
      this.#registerHook('chat.message.willSend', (input, output) => {
        if (!this.#disposed && isDotContext(input, output)) return this.store.recordDotThread(extractThreadId(input, output))
      })
      this.#registerHook('chat.message.didReceive', (input, output) => this.#onMessage(input, output))
      this.#registerHook('chat.subagent.didComplete', (input, output) => this.#onSubagentComplete(input, output))
    }
    await this.#syncPoller()
    return this
  }

  #registerHook(name, handler) {
    const disposable = this.context.events.on(name, handler)
    if (typeof disposable === 'function') this.#hookDisposables.push(disposable)
    else if (disposable?.dispose) this.#hookDisposables.push(() => disposable.dispose())
  }

  async registerTask(task) {
    if (!task || typeof task.task_id !== 'string' || !task.task_id) throw new TypeError('task_id is required')
    await this.store.transaction((state) => {
      const previous = state.tasks[task.task_id]
      const round = Number(task.round || previous?.round || 1)
      state.tasks[task.task_id] = {
        ...(previous || {}),
        ...task,
        round,
        status: task.status || 'watching',
        lastObservedStatus: task.kind === 'herdr' ? 'working' : previous?.lastObservedStatus,
        created_at: task.created_at || previous?.created_at || new Date().toISOString(),
      }
    })
    await this.#syncPoller()
    return task
  }

  async listTasks(taskId) {
    const tasks = await this.store.read((state) => Object.values(state.tasks))
    return tasks.filter((task) => !taskId || task.task_id === taskId)
  }

  async markCompleted(taskId, summary, details = {}) {
    let completion
    await this.store.transaction((state) => {
      const task = state.tasks[taskId]
      if (!task || task.status === 'completed') return
      const round = Number(task.round || 1)
      const key = taskKey(taskId, round)
      if (state.taskCursor[key]) return
      state.taskCursor[key] = { completedAt: new Date().toISOString(), source: details.source || task.kind || 'unknown' }
      task.status = 'completed'
      task.completed_at = new Date().toISOString()
      task.summary = cleanSummary(summary)
      completion = {
        kind: 'task_completed',
        task_id: taskId,
        thread_id: task.thread_id || undefined,
        from: task.kind === 'herdr' ? `Herdr ${task.pane || ''}`.trim() : 'Alma thread',
        status: 'completed',
        summary: task.summary,
        created_at: task.completed_at,
        hint: 'Use alma_task_status or the matching read tool to inspect this task before reporting completion.',
      }
    })
    if (!completion) return false
    await this.publishEvent(completion)
    await this.#syncPoller()
    return true
  }

  async #onMessage(input, output) {
    if (this.#disposed) return
    if (isDotContext(input, output)) return this.store.recordDotThread(extractThreadId(input, output))
    if (!assistantFinal(input, output)) return
    const threadId = extractThreadId(input, output)
    if (!threadId) return
    const tasks = await this.listTasks()
    const matches = tasks.filter((task) => task.kind === 'thread' && task.status === 'watching' && task.thread_id === threadId)
    if (!matches.length) return
    const content = extractMessageText(input, output) ?? ''
    for (const task of matches) await this.markCompleted(task.task_id, content, { source: 'chat.message.didReceive' })
  }

  async #onSubagentComplete(input, output) {
    if (this.#disposed || isDotContext(input, output)) return
    const threadId = extractThreadId(input, output)
    if (!threadId) return
    const tasks = await this.listTasks()
    const matches = tasks.filter((task) => task.kind === 'thread' && task.status === 'watching' && task.thread_id === threadId)
    const summary = input?.response?.content ?? input?.summary ?? extractMessageText(input, output) ?? output?.summary ?? ''
    for (const task of matches) await this.markCompleted(task.task_id, summary, { source: 'chat.subagent.didComplete' })
  }

  async #syncPoller() {
    if (this.#disposed) return
    const active = (await this.listTasks()).some((task) => task.kind === 'herdr' && task.status === 'watching' && task.pane)
    if (active && !this.#timer) {
      this.#timer = setInterval(() => { void this.#pollHerdr() }, this.pollIntervalMs)
      this.#timer.unref?.()
      void this.#pollHerdr()
    } else if (!active && this.#timer) {
      clearInterval(this.#timer)
      this.#timer = null
    }
  }

  async #pollHerdr() {
    if (this.#disposed || this.#polling) return
    this.#polling = true
    try {
      const result = await this.runner(['herdr', 'chats'])
      const output = result?.stdout || ''
      const tasks = await this.listTasks()
      for (const task of tasks) {
        if (task.kind !== 'herdr' || task.status !== 'watching' || !task.pane) continue
        const status = this.parseStatus(output, task.pane)
        if (!status) continue
        if (status === 'working') {
          if (task.lastObservedStatus !== 'working') {
            await this.store.transaction((state) => { if (state.tasks[task.task_id]?.status === 'watching') state.tasks[task.task_id].lastObservedStatus = 'working' })
          }
          continue
        }
        if (status === 'done' && task.lastObservedStatus === 'working') {
          let summary = ''
          try {
            const read = await this.runner(['herdr', 'read', '--pane', task.pane, '--lines', String(this.readLines)])
            summary = read?.stdout || ''
          } catch (error) { summary = `Completion observed; output read failed (${error.message})` }
          await this.markCompleted(task.task_id, summary, { source: 'herdr working→done' })
        }
      }
    } catch {
      // Poll failures are silent; the next bounded interval retries only while watched work exists.
    } finally {
      this.#polling = false
      await this.#syncPoller()
    }
  }

  async dispose() {
    this.#disposed = true
    if (this.#timer) clearInterval(this.#timer)
    this.#timer = null
    for (const dispose of this.#hookDisposables.splice(0)) {
      try { dispose() } catch {}
    }
  }
}

export { assistantFinal, cleanSummary, extractMessageText, extractThreadId, isDotContext, statusForPane, tokenId }
