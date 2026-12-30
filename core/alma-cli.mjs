import fs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import { execFile as nodeExecFile } from 'node:child_process'
import { promisify } from 'node:util'

const execFile = promisify(nodeExecFile)

function quotePair(line) { return [...line.matchAll(/"([^"\r\n]+)"/g)].map((m) => m[1]) }
function exists(file) { try { return fs.statSync(file).isFile() } catch { return false } }

export function resolveAlmaCommand({ env = process.env, platform = process.platform, home = os.homedir(), pathValue = env.PATH || '', existsImpl = exists, readFileImpl = (file) => fs.readFileSync(file, 'utf8') } = {}) {
  const isWin = platform === 'win32'
  const sep = isWin ? ';' : ':'
  const join = isWin ? path.win32.join : path.posix.join
  const candidates = []
  if (env.ALMA_CLI) candidates.push(env.ALMA_CLI)
  if (isWin) {
    for (const dir of String(pathValue).split(sep).filter(Boolean)) {
      for (const name of ['alma.exe', 'alma.cmd', 'alma.bat']) candidates.push(join(dir, name))
    }
    const localAppData = env.LOCALAPPDATA || join(home, 'AppData', 'Local')
    candidates.push(
      join(localAppData, 'Alma', 'bin', 'alma.cmd'),
      join(localAppData, 'Alma', 'bin', 'alma.exe'),
      join(home, '.local', 'bin', 'alma.exe'),
      join(home, '.local', 'bin', 'alma.cmd'),
    )
  } else {
    candidates.push(join(home, '.local', 'bin', 'alma'))
    for (const dir of String(pathValue).split(sep).filter(Boolean)) candidates.push(join(dir, 'alma'))
  }
  for (const candidate of candidates) {
    if (!existsImpl(candidate)) continue
    const ext = path.extname(candidate).toLowerCase()
    if (isWin && (ext === '.cmd' || ext === '.bat')) {
      let text
      try { text = readFileImpl(candidate) } catch { continue }
      const pair = quotePair(text)
      if (pair.length >= 2 && existsImpl(pair[0]) && existsImpl(pair[1])) return { file: pair[0], prefix: [pair[1]], source: candidate }
      // Do not use shell=true as a fallback; fail closed rather than concatenate a command line.
      continue
    }
    return { file: candidate, prefix: [], source: candidate }
  }
  if (isWin) return { file: 'alma.exe', prefix: [], source: 'PATH' }
  return { file: 'alma', prefix: [], source: 'PATH' }
}

export function createAlmaRunner({ execFileImpl = execFile, resolveCommand = resolveAlmaCommand, env = process.env, platform = process.platform, home = os.homedir(), timeoutMs = 180000, maxBuffer = 2 * 1024 * 1024 } = {}) {
  let command
  return async function runAlma(args, options = {}) {
    if (!Array.isArray(args) || args.some((arg) => typeof arg !== 'string')) throw new TypeError('alma CLI arguments must be an array of strings')
    command ||= resolveCommand({ env, platform, home })
    const argv = [...command.prefix, ...args]
    const runEnv = { ...env, ...(options.env || {}) }
    const result = await execFileImpl(command.file, argv, {
      cwd: options.cwd,
      env: runEnv,
      timeout: options.timeoutMs ?? timeoutMs,
      maxBuffer: options.maxBuffer ?? maxBuffer,
      windowsHide: true,
      shell: false,
      encoding: 'utf8',
    })
    return {
      stdout: String(result?.stdout || ''),
      stderr: String(result?.stderr || ''),
      code: result?.code ?? 0,
      signal: result?.signal || null,
      file: command.file,
      args: argv,
    }
  }
}

function parseThreadId(raw) {
  const text = String(raw || '').trim()
  if (!text) return null
  const explicit = /\b(?:thread_id|thread|id)\s*(?:[:=]\s*|\s+)([A-Za-z0-9][A-Za-z0-9_-]{5,63})\b/i.exec(text)
  if (explicit) return explicit[1]
  const lines = text.split(/\r?\n/).map((line) => line.trim()).filter(Boolean)
  for (let i = lines.length - 1; i >= 0; i--) {
    if (/^[A-Za-z0-9][A-Za-z0-9_-]{5,63}$/.test(lines[i])) return lines[i]
  }
  return null
}
function parsePaneId(raw) {
  const text = String(raw || '')
  const explicit = /\b(?:pane|pane_id|id)\s*[:=]\s*([A-Za-z0-9:_-]{4,80})/i.exec(text)
  if (explicit) return explicit[1]
  const hc = /\bhc:t[A-Za-z0-9_-]+\b/.exec(text)
  if (hc) return hc[0]
  const thread = /\bt\d{1,12}\b/.exec(text)
  return thread?.[0] || null
}
function checkedText(value, key, { required = false, max = 100000 } = {}) {
  if (value == null && !required) return undefined
  if (typeof value !== 'string') throw new TypeError(`${key} must be a string`)
  const text = value.trim()
  if (required && !text) throw new TypeError(`${key} must not be empty`)
  if (text.length > max) throw new TypeError(`${key} is too long`)
  return text
}
function argsWithOptions(args, values) {
  for (const [flag, value] of values) if (value !== undefined && value !== null && value !== '') args.push(flag, String(value))
  return args
}
function safeEffort(value) {
  if (value == null) return undefined
  const allowed = new Set(['off', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra', 'persistent'])
  if (!allowed.has(value)) throw new TypeError('invalid effort')
  return value
}
function safeModel(value) {
  const text = checkedText(value, 'model', { max: 128 })
  if (text && !/^[A-Za-z0-9][A-Za-z0-9._:@/+ -]*$/.test(text)) throw new TypeError('invalid model')
  return text
}
function newTaskId(prefix = 'task') { return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}` }

function parseNotifyReceipt(raw) {
  const output = String(raw ?? '').trim()
  let result
  try { result = JSON.parse(output) } catch {}
  const receipt = /\bNotice (added to|deduplicated in) thread \S+(?: \((?:existing )?message ([^)]+)\))?/i.exec(output)
  const messageId = result?.message_id ?? result?.messageId ?? receipt?.[2]
    ?? /\bmessage[_ ]?id\s*[:=]\s*([A-Za-z0-9._:-]+)/i.exec(output)?.[1]
  return {
    messageId: typeof messageId === 'string' && !['', 'null', 'undefined'].includes(messageId.trim()) ? messageId.trim() : null,
    deduplicated: result?.deduplicated === true || receipt?.[1]?.toLowerCase() === 'deduplicated in'
      || /\bdeduplicated\s*[:=]\s*true\b/i.test(output),
  }
}

function notifyCliError(error) {
  const output = `${error?.stderr ?? ''}\n${error?.stdout ?? ''}`.trim() || (error?.cmd ? '' : error?.message ?? '')
  if ([error?.code, error?.status, error?.statusCode].some((code) => Number(code) === 409) || /\b(?:409|busy)\b/i.test(output)) {
    return new Error('Alma thread is busy (409). Wait for the current model run to finish, then retry the notice.')
  }
  return new Error('Alma CLI could not post the notice. Check that the target thread exists and Alma is reachable.')
}

export function createAlmaTools({ runner = createAlmaRunner(), watcher, context, store, resolveAuthorizedNotifyThread, maxReadChars = 16000 } = {}) {
  const taskStore = context?.storage?.local
  const pendingNotices = new Map()
  async function saveTask(task) {
    if (watcher?.registerTask) await watcher.registerTask(task)
    else if (taskStore) {
      const current = await taskStore.get('tasks', {})
      await taskStore.set('tasks', { ...current, [task.task_id]: task })
    }
  }
  async function cli(args, options) {
    const result = await runner(args, options)
    if (result?.code && result.code !== 0) throw new Error((result.stderr || result.stdout || `alma exited ${result.code}`).trim().slice(0, 4000))
    return result
  }
  return {
    async alma_list_workspaces() {
      const [workspaces, chats] = await Promise.all([
        cli(['herdr', 'workspaces']),
        cli(['herdr', 'chats']),
      ])
      return { workspaces: workspaces.stdout.trim(), chats: chats.stdout.trim() }
    },
    async alma_list_models() {
      const [providers, models] = await Promise.all([cli(['providers']), cli(['models'])])
      return { providers: providers.stdout.slice(0, 12000), models: models.stdout.slice(0, 12000) }
    },
    async alma_herdr_dispatch(params = {}) {
      const agent = checkedText(params.agent, 'agent', { required: true, max: 80 })
      const task = checkedText(params.task, 'task', { required: true })
      const workspace = checkedText(params.workspace, 'workspace', { max: 120 })
      const cwd = checkedText(params.cwd, 'cwd', { max: 4096 })
      if (!workspace && !cwd) throw new TypeError('workspace or cwd is required')
      const title = checkedText(params.title, 'title', { max: 200 }) || task.slice(0, 96).replace(/\s+/g, ' ')
      const args = ['herdr', 'new']
      argsWithOptions(args, [['--workspace', workspace], ['--cwd', cwd], ['--agent', agent], ['--model', safeModel(params.model)], ['--effort', safeEffort(params.effort)], ['--title', title]])
      args.push(task)
      const result = await cli(args)
      const pane = parsePaneId(result.stdout)
      if (!pane) throw new Error(`Could not parse Herdr pane ID from output: ${result.stdout.slice(0, 500)}`)
      const taskId = newTaskId('herdr')
      if (params.watch_completion !== false) await saveTask({ task_id: taskId, kind: 'herdr', pane, workspace, cwd, round: 1, status: 'watching', created_at: new Date().toISOString() })
      return { task_id: taskId, pane, raw: result.stdout.trim() }
    },
    async alma_herdr_send(params = {}) {
      const pane = checkedText(params.pane, 'pane', { required: true, max: 120 })
      const task = checkedText(params.task, 'task', { required: true })
      const result = await cli(['herdr', 'send', '--pane', pane, task])
      const taskId = newTaskId('herdr')
      if (params.watch_completion !== false) await saveTask({ task_id: taskId, kind: 'herdr', pane, round: 1, status: 'watching', created_at: new Date().toISOString() })
      return { task_id: taskId, pane, raw: result.stdout.trim() }
    },
    async alma_herdr_read(params = {}) {
      const pane = checkedText(params.pane, 'pane', { required: true, max: 120 })
      const lines = Number(params.lines ?? 120)
      if (!Number.isInteger(lines) || lines < 1 || lines > 500) throw new TypeError('lines must be 1..500')
      const result = await cli(['herdr', 'read', '--pane', pane, '--lines', String(lines)])
      return { pane, text: result.stdout.slice(-maxReadChars), truncated: result.stdout.length > maxReadChars }
    },
    async alma_thread_dispatch(params = {}) {
      const prompt = checkedText(params.prompt, 'prompt', { required: true })
      const title = checkedText(params.title, 'title', { max: 200 }) || prompt.slice(0, 96).replace(/\s+/g, ' ')
      const model = safeModel(params.model)
      const effort = safeEffort(params.effort)
      const threadId = checkedText(params.thread_id, 'thread_id', { max: 100 })
      let args
      if (threadId) {
        args = ['thread', 'send', threadId]
        argsWithOptions(args, [['--model', model], ['--effort', effort]])
        args.push(prompt)
      } else {
        args = ['thread', 'spawn']
        argsWithOptions(args, [['--model', model], ['--effort', effort]])
        args.push(title, prompt)
      }
      const result = await cli(args)
      const resolvedThread = threadId || parseThreadId(result.stdout)
      const id = newTaskId('thread')
      if (params.watch_completion !== false) await saveTask({ task_id: id, kind: 'thread', thread_id: resolvedThread || null, round: 1, status: 'watching', created_at: new Date().toISOString() })
      return { task_id: id, thread_id: resolvedThread || null, raw: result.stdout.trim() }
    },
    async alma_thread_notify(params = {}) {
      let text = checkedText(params.text, 'text', { required: true, max: 8000 })
      const noContext = params.no_context !== false
      const key = params.idempotency_key
      if (key !== undefined && (typeof key !== 'string' || !/^[A-Za-z0-9._:-]{1,128}$/.test(key))) {
        throw new TypeError('Invalid idempotency_key: expected 1–128 letters, digits, dots, underscores, colons or hyphens.')
      }
      if (!resolveAuthorizedNotifyThread) throw new Error('Notification thread authorization is not configured.')
      const threadId = await resolveAuthorizedNotifyThread(params.thread_id)
      const notice = { ok: true, thread_id: threadId, no_context: noContext, visible: true }
      const deduplicatedNotice = (messageId) => ({ ...notice, message_id: messageId, deduplicated: true })
      // Alma trims the assembled text after parsing flags, so a literal flag stays text.
      if (text === '--no-context' || text === '--text') text += ' '
      const args = ['thread', 'notify', threadId, ...(noContext ? ['--no-context'] : []), text]
      const post = async () => {
        if (key !== undefined) {
          const cached = await store.findNotifyIdempotency(key, threadId)
          if (cached) return deduplicatedNotice(cached.message_id)
        }
        let result
        try { result = await runner(args) } catch (error) { throw notifyCliError(error) }
        if (result?.code || result?.signal) throw notifyCliError(result)
        const { messageId, deduplicated } = parseNotifyReceipt(result?.stdout)
        if (key !== undefined) await store.recordNotifyIdempotency(key, threadId, messageId)
        return { ...notice, message_id: messageId, deduplicated, delivery: 'alma_thread_sync' }
      }
      if (key === undefined) return post()
      // Share a concurrent send to the same target without blocking unrelated state reads.
      const pendingKey = `${threadId}:${key}`
      const pending = pendingNotices.get(pendingKey)
      if (pending) return deduplicatedNotice((await pending).message_id)
      const operation = post()
      pendingNotices.set(pendingKey, operation)
      try { return await operation } finally { pendingNotices.delete(pendingKey) }
    },
    async alma_thread_read(params = {}) {
      const threadId = checkedText(params.thread_id, 'thread_id', { required: true, max: 100 })
      const limit = Number(params.limit ?? 10)
      if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw new TypeError('limit must be 1..100')
      const result = await cli(['thread', 'messages', threadId, String(limit), '--full'])
      return { thread_id: threadId, text: result.stdout.slice(-maxReadChars), truncated: result.stdout.length > maxReadChars }
    },
    async alma_task_status(params = {}) {
      const filterId = checkedText(params.task_id, 'task_id', { max: 120 })
      if (watcher?.listTasks) return { tasks: await watcher.listTasks(filterId) }
      const tasks = await taskStore?.get('tasks', {}) || {}
      const values = Object.values(tasks).filter((t) => !filterId || t.task_id === filterId)
      return { tasks: values }
    },
  }
}

export { parsePaneId, parseThreadId }
