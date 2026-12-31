import fs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import crypto from 'node:crypto'
import { execFile as nodeExecFile } from 'node:child_process'
import { promisify } from 'node:util'

const execFile = promisify(nodeExecFile)
const NOTICE_PART_LIMIT = 8000

function quotePair(line) { return [...line.matchAll(/"([^"\r\n]+)"/g)].map((m) => m[1]) }
function exists(file) { try { return fs.statSync(file).isFile() } catch { return false } }

function isTimeoutFailure(error) {
  if (!error || typeof error !== 'object') return false
  if (error.code === 'ALMA_CLI_TIMEOUT' || error.code === 'ETIMEDOUT' || error.errno === 'ETIMEDOUT') return true
  if (error.killed === true && (error.signal === 'SIGTERM' || error.signal === 'SIGKILL')) return true
  if (error.killed === true && error.code === null) return true
  return /\b(?:timed?\s*out|timeout)\b/i.test(String(error.message || ''))
}
function timeoutAmbiguousError(timeoutMs, cause) {
  if (cause?.code === 'ALMA_CLI_TIMEOUT' && cause?.ambiguous) return cause
  const detail = Number.isFinite(timeoutMs) && timeoutMs > 0 ? ` after ${timeoutMs}ms` : ''
  const error = new Error(`Alma CLI timeout: the command timed out${detail}. The command may already have completed, so the outcome is ambiguous. Do NOT re-dispatch or retry automatically; verify the current state first.`)
  error.code = 'ALMA_CLI_TIMEOUT'
  error.ambiguous = true
  error.timeout = true
  if (Number.isFinite(timeoutMs)) error.timeoutMs = timeoutMs
  if (cause !== undefined) error.cause = cause
  return error
}
function normalizeRunnerTimeout(value) {
  if (value === undefined || value === null || value === '') return 0
  const number = Number(value)
  if (!Number.isFinite(number) || number < 0) throw new TypeError('timeoutMs must be a non-negative number')
  return number
}
function timeoutFromParams(params, defaultTimeoutMs) {
  const raw = params?.timeout_ms
  if (raw === undefined || raw === null) return defaultTimeoutMs
  const value = Number(raw)
  if (!Number.isSafeInteger(value) || value < 1) throw new TypeError('timeout_ms must be a positive integer')
  return value
}
function timeoutOptions(params, defaultTimeoutMs) {
  const timeoutMs = timeoutFromParams(params, defaultTimeoutMs)
  return timeoutMs === undefined || timeoutMs === null ? {} : { timeoutMs }
}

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

export function createAlmaRunner({ execFileImpl = execFile, resolveCommand = resolveAlmaCommand, env = process.env, platform = process.platform, home = os.homedir(), timeoutMs, maxBuffer = 2 * 1024 * 1024 } = {}) {
  let command
  let envTimeout = 0
  try { envTimeout = normalizeRunnerTimeout(env?.ALMA_CLI_TIMEOUT_MS) } catch {}
  const defaultTimeoutMs = timeoutMs === undefined ? envTimeout : normalizeRunnerTimeout(timeoutMs)
  return async function runAlma(args, options = {}) {
    if (!Array.isArray(args) || args.some((arg) => typeof arg !== 'string')) throw new TypeError('alma CLI arguments must be an array of strings')
    command ||= resolveCommand({ env, platform, home })
    const argv = [...command.prefix, ...args]
    const runEnv = { ...env, ...(options.env || {}) }
    const callTimeout = options.timeout_ms ?? options.timeoutMs
    const effectiveTimeoutMs = callTimeout === undefined || callTimeout === null ? defaultTimeoutMs : normalizeRunnerTimeout(callTimeout)
    let result
    try {
      const execOptions = {
        cwd: options.cwd,
        env: runEnv,
        timeout: effectiveTimeoutMs,
        maxBuffer: options.maxBuffer ?? maxBuffer,
        windowsHide: true,
        shell: false,
        encoding: 'utf8',
      }
      // Optional stdin. Async `child_process.execFile` silently ignores
      // `options.input` (only `execFileSync` honors it), so the default real
      // runner must drive the child's stdin pipe explicitly: run the raw
      // callback form, keep the returned ChildProcess, swallow early-exit
      // EPIPE, then `child.stdin.end(stdin, 'utf8')`. The callback's
      // (error, stdout, stderr) triple preserves every behavior of the
      // promisified path — timeout/kill signaling too — because both are the
      // same underlying execFile machinery. Injected mock runners keep the
      // historic contract: they receive `execOptions.input === options.stdin`
      // and can assert on it. Callers omitting `stdin` take the exact same
      // path as before on both branches.
      const useRealStdin = execFileImpl === execFile && options.stdin !== undefined
      if (options.stdin !== undefined) execOptions.input = options.stdin
      if (useRealStdin) {
        result = await new Promise((resolve, reject) => {
          const child = nodeExecFile(command.file, argv, execOptions, (error, stdout, stderr) => {
            if (error) {
              error.stdout = stdout
              error.stderr = stderr
              reject(error)
            } else {
              resolve({ stdout, stderr, code: 0, signal: null })
            }
          })
          child.stdin?.on('error', () => {})
          child.stdin?.end(options.stdin, 'utf8')
        })
      } else {
        result = await execFileImpl(command.file, argv, execOptions)
      }
    } catch (error) {
      if (isTimeoutFailure(error)) throw timeoutAmbiguousError(effectiveTimeoutMs, error)
      throw error
    }
    if (result?.killed === true && result?.signal) throw timeoutAmbiguousError(effectiveTimeoutMs, result)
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
function checkedBoolean(value, key) {
  if (value !== undefined && typeof value !== 'boolean') throw new TypeError(`${key} must be a boolean`)
  return value === true
}
function checkedPattern(value, key, pattern, expected) {
  if (value !== undefined && (typeof value !== 'string' || !pattern.test(value))) throw new TypeError(`${key} must be ${expected}`)
  return value
}
function checkedChoice(value, key, choices) {
  if (value !== undefined && !choices.includes(value)) throw new TypeError(`${key} must be one of: ${choices.join(', ')}`)
  return value
}
function parseCliJson(stdout, toolName) {
  try { return JSON.parse(stdout) } catch { throw new Error(`Alma CLI returned invalid JSON for ${toolName}`) }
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

function isNotifyThreadId(value) {
  return typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9_-]{5,100}$/.test(value)
}
function checkedNonNegativeInteger(value, key, fallback) {
  if (value === undefined || value === null) return fallback
  const number = Number(value)
  if (!Number.isSafeInteger(number) || number < 0) throw new TypeError(`${key} must be a non-negative integer`)
  return number
}
function checkedPositiveInteger(value, key, fallback) {
  if (value === undefined || value === null) return fallback
  const number = Number(value)
  if (!Number.isSafeInteger(number) || number < 1) throw new TypeError(`${key} must be a positive integer`)
  return number
}

function isHighSurrogate(code) { return code >= 0xD800 && code <= 0xDBFF }
function isLowSurrogate(code) { return code >= 0xDC00 && code <= 0xDFFF }

// Prompts longer than this (UTF-16 code units) are delivered via stdin instead
// of a positional argv token: shorter prompts keep the historic argv shape so
// existing exact-args unit-test assertions stay green, while long prompts avoid
// OS command-line length limits. Verified against the official 0.4.3244 CLI
// bundle: `thread send`/`thread spawn` DO accept `--file <path|->` (its
// `readPrompt` reads fd 0 for `-`); the `--help` summary just omits it. The
// stdin path therefore emits `--file -` plus the prompt on stdin — matching
// the host's own contract exactly — rather than relying on an empty argv tail.
const THREAD_DISPATCH_STDIN_THRESHOLD = 4000
// Known Alma/herdr flags that must never be swallowed as a prompt verbatim: if a
// prompt/task trims to exactly one of these names, `rest.indexOf` on the host
// side would re-interpret it as a flag. Prepending a single space keeps the
// visible text unchanged after host-side trim semantics where applicable and
// prevents the flag parse. The official CLI does not recognize a bare `--`
// separator, so blind `--` injection is forbidden for herdr dispatch/send.
const KNOWN_PROMPT_FLAGS = new Set([
  '--workspace', '--cwd', '--pane', '--agent', '--title', '--model', '--effort',
  '--group', '--group-id', '--account', '--computer', '--new-workspace',
  '-w', '-p', '--file', '--project', '--reasoning-effort', '--no-group',
])
function guardPromptFlag(text) {
  if (typeof text !== 'string') return text
  if (KNOWN_PROMPT_FLAGS.has(text.trim())) return ` ${text}`
  return text
}

// Split on UTF-16 code-unit limits without cutting a surrogate pair in half.
function splitUtf16(text, maxChars = NOTICE_PART_LIMIT) {
  if (text.length <= maxChars) return [text]
  const parts = []
  let start = 0
  while (start < text.length) {
    let end = Math.min(text.length, start + maxChars)
    if (end < text.length && isHighSurrogate(text.charCodeAt(end - 1)) && isLowSurrogate(text.charCodeAt(end))) end -= 1
    if (end <= start) end = Math.min(text.length, start + 2)
    parts.push(text.slice(start, end))
    start = end
  }
  return parts
}

// Slice a UTF-16 string by code units while keeping surrogate pairs intact.
function sliceUtf16(text, charOffset, maxChars) {
  let start = Math.min(Math.max(0, charOffset), text.length)
  if (start > 0 && start < text.length && isLowSurrogate(text.charCodeAt(start)) && isHighSurrogate(text.charCodeAt(start - 1))) start -= 1
  let end = Math.min(text.length, start + maxChars)
  if (end < text.length && end > start && isHighSurrogate(text.charCodeAt(end - 1)) && isLowSurrogate(text.charCodeAt(end))) end -= 1
  if (end <= start && start < text.length) end = Math.min(text.length, start + 2)
  return {
    text: text.slice(start, end),
    start,
    next: end < text.length ? end : null,
  }
}

function parseThreadMessagesOutput(stdout) {
  const raw = String(stdout ?? '')
  const scopeMatch = /(?:^|\r?\n)[ \t]*Scope:[ \t]*([^\r\n]+)/i.exec(raw)
  const pageMatch = /\bPage[ \t]+offset[ \t]*=[ \t]*(\d+)[ \t]*,[ \t]*total[ \t]*=[ \t]*(\d+)/i.exec(raw)
  const scope = scopeMatch ? scopeMatch[1].trim() : null
  const pageOffset = pageMatch ? Number(pageMatch[1]) : null
  const total = pageMatch ? Number(pageMatch[2]) : null
  const lines = raw.split(/\r?\n/)
  const bodyLines = []
  let inHeader = true
  for (const line of lines) {
    if (inHeader) {
      if (/^[ \t]*Scope:[ \t]*/i.test(line)) continue
      if (/^[ \t]*Page[ \t]+offset[ \t]*=[ \t]*\d+[ \t]*,[ \t]*total[ \t]*=[ \t]*\d+/i.test(line)) continue
      if (/Scope:/i.test(line) && /Page[ \t]+offset/i.test(line)) continue
      if (!line.trim()) continue
      inHeader = false
    }
    bodyLines.push(line)
  }
  let text = bodyLines.join('\n')
  if (text.endsWith('\n')) text = text.slice(0, -1)
  return { scope, pageOffset, total, text }
}

function noticePartKey(key, index) {
  const suffix = `:part:${index}`
  const candidate = `${key}${suffix}`
  if (candidate.length <= 128) return candidate
  const digest = crypto.createHash('sha256').update(candidate).digest('hex')
  return `${key.slice(0, Math.max(0, 128 - suffix.length - digest.length - 1))}_${digest}`.slice(0, 128)
}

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
  if (isTimeoutFailure(error) || /\b(?:timed?\s*out|timeout)\b/i.test(output)) return timeoutAmbiguousError(error?.timeoutMs, error)
  if ([error?.code, error?.status, error?.statusCode].some((code) => Number(code) === 409) || /\b(?:409|busy)\b/i.test(output)) {
    return new Error('Alma thread is busy (409). Wait for the current model run to finish, then retry the notice.')
  }
  return new Error('Alma CLI could not post the notice. Check that the target thread exists and Alma is reachable.')
}

export function createAlmaTools({ runner = createAlmaRunner(), watcher, context, store, resolveAuthorizedNotifyThread, maxReadChars = 16000, timeoutMs } = {}) {
  const taskStore = context?.storage?.local
  const pendingNotices = new Map()
  const defaultTimeoutMs = timeoutMs === undefined || timeoutMs === null ? undefined : normalizeRunnerTimeout(timeoutMs)
  async function saveTask(task) {
    if (watcher?.registerTask) await watcher.registerTask(task)
    else if (taskStore) {
      const current = await taskStore.get('tasks', {})
      await taskStore.set('tasks', { ...current, [task.task_id]: task })
    }
  }
  // Retain the same task id from before launch through the fast-completion check.
  async function launch(params, args, origin) {
    const options = timeoutOptions(params, defaultTimeoutMs)
    if (params.stdin !== undefined) options.stdin = params.stdin
    const watch = params.watch_completion !== false
    const reserve = watch && watcher?.reserveTask && watcher?.bindTask
    const task_id = newTaskId(origin.kind)
    const task = { ...origin, task_id, round: 1, created_at: new Date().toISOString() }
    if (reserve) await watcher.reserveTask(task)
    let result
    try {
      result = await cli(args, options)
    } catch (error) {
      if (reserve) {
        const ambiguous = error.ambiguous || error.code === 'ALMA_CLI_TIMEOUT'
        if (ambiguous && (origin.pane || origin.thread_id)) {
          await watcher.bindTask(task_id, { dispatch_uncertain: true })
        } else {
          await watcher.releaseTask(task_id, ambiguous ? 'unknown_outcome' : 'dispatch_failed')
        }
        if (ambiguous) error.message += ' Check task ' + task_id + ' and live status before retrying.'
      }
      throw error
    }
    const target = origin.kind === 'herdr'
      ? { pane: origin.pane || parsePaneId(result.stdout) }
      : { thread_id: origin.thread_id || parseThreadId(result.stdout) }
    if (!target.pane && !target.thread_id) {
      if (reserve) await watcher.releaseTask(task_id, 'target_unknown')
      throw new Error('Dispatch ' + task_id + ' returned no target id. Check live status before retrying.')
    }
    if (reserve) await watcher.bindTask(task_id, target)
    else if (watch) await saveTask({ ...task, ...target, status: 'watching' })
    return { task_id, ...target, raw: result.stdout.trim() }
  }
  async function cli(args, options) {
    let result
    try {
      result = await runner(args, options)
    } catch (error) {
      if (error?.code === 'ALMA_CLI_TIMEOUT' || error?.ambiguous) throw error
      if (isTimeoutFailure(error)) throw timeoutAmbiguousError(options?.timeoutMs, error)
      throw error
    }
    if (result?.killed === true && result?.signal) throw timeoutAmbiguousError(options?.timeoutMs, result)
    if (result?.code && result.code !== 0) {
      const message = (result.stderr || result.stdout || `alma exited ${result.code}`).trim()
      if (isTimeoutFailure({ message })) throw timeoutAmbiguousError(options?.timeoutMs, result)
      throw new Error(message)
    }
    if (result?.signal) {
      const message = (result.stderr || result.stdout || `alma terminated by ${result.signal}`).trim()
      if (result.signal === 'SIGTERM' || result.signal === 'SIGKILL') throw timeoutAmbiguousError(options?.timeoutMs, result)
      throw new Error(message)
    }
    return result
  }
  return {
    async alma_list_workspaces(params = {}) {
      const options = timeoutOptions(params, defaultTimeoutMs)
      const [workspaces, chats] = await Promise.all([
        cli(['herdr', 'workspaces'], options),
        cli(['herdr', 'chats'], options),
      ])
      return { workspaces: workspaces.stdout.trim(), chats: chats.stdout.trim() }
    },
    async alma_list_models(params = {}) {
      const options = timeoutOptions(params, defaultTimeoutMs)
      const [providers, models] = await Promise.all([cli(['providers'], options), cli(['models'], options)])
      return { providers: providers.stdout, models: models.stdout }
    },
    async alma_list_threads(params = {}) {
      const { limit = 50 } = params
      if (!Number.isInteger(limit) || limit < 1 || limit > 500) throw new TypeError('limit must be an integer in 1..500')
      const all = checkedBoolean(params.all, 'all')
      const includeCron = checkedBoolean(params.include_cron, 'include_cron')
      const project = checkedPattern(params.project, 'project', /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/, 'a 1–128 character ID starting with a letter or digit and containing only letters, digits, underscores or hyphens')
      const sort = checkedChoice(params.sort, 'sort', ['relevance', 'time'])
      const query = params.query === undefined ? undefined : checkedText(params.query, 'query', { required: true, max: 200 })
      if (query?.startsWith('-')) throw new TypeError('query must not start with "-"')
      const mode = query ? 'search' : 'list'
      const args = query
        ? argsWithOptions(['thread', 'search', query], [['--project', project], ['--sort', sort]])
        : argsWithOptions(['threads', all ? '--all' : String(limit)], [['--project', project]])
      if (!query && includeCron) args.push('--cron')
      args.push('--json')
      const { stdout } = await cli(args, timeoutOptions(params, defaultTimeoutMs))
      const threads = parseCliJson(stdout, 'alma_list_threads')
      if (!Array.isArray(threads)) throw new Error('Alma CLI did not return a JSON array for alma_list_threads')
      return { ok: true, mode, ...(query ? { query } : {}), count: threads.length, threads }
    },
    async alma_usage_summary(params = {}) {
      const since = checkedPattern(params.since, 'since', /^(?:\d{1,4}[hdwmy]|\d{4}-\d{2}-\d{2})$/i, 'a duration (such as 7d) or YYYY-MM-DD')
      const until = checkedPattern(params.until, 'until', /^\d{4}-\d{2}-\d{2}$/, 'a YYYY-MM-DD date')
      const by = checkedChoice(params.by, 'by', ['day', 'model', 'provider'])
      const includeActivity = checkedBoolean(params.include_activity, 'include_activity')
      const args = argsWithOptions(['usage'], [['--since', since], ['--until', until], ['--by', by]])
      args.push('--json')
      const { stdout } = await cli(args, timeoutOptions(params, defaultTimeoutMs))
      let usage = parseCliJson(stdout, 'alma_usage_summary')
      const activityOmitted = by === undefined && !includeActivity && usage !== null
        && typeof usage === 'object' && !Array.isArray(usage) && Object.hasOwn(usage, 'activityData') && Array.isArray(usage.activityData)
      if (activityOmitted) {
        const { activityData, ...summary } = usage
        usage = summary
      }
      return {
        ok: true,
        scope: 'local_alma_only',
        note: 'Covers local Alma usage only; ChatGPT Plus/Dot cloud quota is not exposed via official API.',
        ...(since ? { since } : {}),
        ...(until ? { until } : {}),
        ...(by ? { by } : {}),
        ...(activityOmitted ? { activity_omitted: true } : {}),
        usage,
      }
    },
    async alma_herdr_dispatch(params = {}) {
      const agent = checkedText(params.agent, 'agent', { required: true, max: 80 })
      const task = checkedText(params.task, 'task', { required: true })
      const workspace = checkedText(params.workspace, 'workspace', { max: 120 })
      const cwd = checkedText(params.cwd, 'cwd', { max: 4096 })
      if (!workspace && !cwd) throw new TypeError('workspace or cwd is required')
      const title = checkedText(params.title, 'title', { max: 200 }) || task.slice(0, 96).replace(/\s+/g, ' ')
      const args = ['herdr', 'new']
      // The title is a flag VALUE here (`--title <v>`); the host parses it with
      // `rest.indexOf`, so a title that is exactly a flag name would be
      // re-interpreted. Guard it the same way as the task tail.
      argsWithOptions(args, [['--workspace', workspace], ['--cwd', cwd], ['--agent', agent], ['--model', safeModel(params.model)], ['--effort', safeEffort(params.effort)], ['--title', guardPromptFlag(title)]])
      // Never blindly add `--` (the official CLI does not recognize it); a task
      // that is exactly a known flag name gets a leading space instead.
      args.push(guardPromptFlag(task))
      return launch(params, args, { kind: 'herdr', workspace, cwd })
    },
    async alma_herdr_send(params = {}) {
      const pane = checkedText(params.pane, 'pane', { required: true, max: 120 })
      const task = checkedText(params.task, 'task', { required: true })
      return launch(params, ['herdr', 'send', '--pane', pane, guardPromptFlag(task)], { kind: 'herdr', pane })
    },
    async alma_herdr_read(params = {}) {
      const pane = checkedText(params.pane, 'pane', { required: true, max: 120 })
      const lines = Number(params.lines ?? 120)
      if (!Number.isSafeInteger(lines) || lines < 1) throw new TypeError('lines must be a positive integer')
      const first = checkedPositiveInteger(params.start_line, 'start_line', 1)
      const last = checkedPositiveInteger(params.end_line, 'end_line', lines)
      if (last < first || last > lines) throw new TypeError('Invalid line range')
      const query = checkedText(params.query, 'query', { max: 2000 })
      const offset = checkedNonNegativeInteger(params.offset, 'offset', undefined)
      const charOffset = checkedNonNegativeInteger(params.char_offset, 'char_offset', offset ?? 0)
      const maxChars = checkedPositiveInteger(params.max_chars, 'max_chars', maxReadChars)
      const result = await cli(['herdr', 'read', '--pane', pane, '--lines', String(lines)], timeoutOptions(params, defaultTimeoutMs))
      const snapshot = crypto.createHash('sha256').update(result.stdout).digest('hex')
      if (params.snapshot !== undefined && params.snapshot !== snapshot) throw new Error('Pane changed. Restart paging from the first page.')
      const rows = result.stdout.match(/[^\n]*\n|[^\n]+$/g) || []
      const selected = rows.slice(first - 1, last)
      const full = query ? selected.flatMap((line, i) => line.includes(query) ? [String(first + i) + ' ' + line] : []).join('') : selected.join('')
      const page = sliceUtf16(full, charOffset, maxChars)
      return {
        pane,
        lines, snapshot, available_lines: rows.length, scope: 'recent_pane_output',
        text: page.text,
        offset: page.start,
        char_offset: page.start,
        next_offset: page.next,
        next_char_offset: page.next,
        total_chars: full.length,
        truncated: page.next !== null,
      }
    },
    async alma_thread_dispatch(params = {}) {
      const prompt = checkedText(params.prompt, 'prompt', { required: true })
      const title = checkedText(params.title, 'title', { max: 200 }) || prompt.slice(0, 96).replace(/\s+/g, ' ')
      const model = safeModel(params.model)
      const effort = safeEffort(params.effort)
      const threadId = checkedText(params.thread_id, 'thread_id', { max: 100 })
      // Stdin strategy (zero-regression): short prompts keep the historic
      // positional argv tail so existing exact-args mock assertions stay green.
      // Long prompts (> THREAD_DISPATCH_STDIN_THRESHOLD) or prompts that trim to
      // a known flag name would both risk host-side `rest.indexOf` flag
      // re-interpretation / OS argv limits, so the prompt travels via stdin
      // (runner `options.stdin`, see createAlmaRunner) with an explicit
      // `--file -` marker. Verified in the official 0.4.3244 CLI bundle:
      // `thread send`/`thread spawn` take `--file <path|->` via `takeFlag`
      // and `readPrompt` reads fd 0 for `-` (the `--help` summary omits it).
      const guarded = guardPromptFlag(prompt)
      const useStdin = guarded.length > THREAD_DISPATCH_STDIN_THRESHOLD || guarded !== prompt
      let args
      if (threadId) {
        args = ['thread', 'send', threadId]
        argsWithOptions(args, [['--model', model], ['--effort', effort]])
        if (useStdin) args.push('--file', '-')
        else args.push(prompt)
      } else {
        args = ['thread', 'spawn']
        argsWithOptions(args, [['--model', model], ['--effort', effort]])
        // Spawn's title is positional: the host takes the FIRST remaining
        // token as the title (after flag extraction), so a flag-named title
        // (e.g. default title derived from a '--model' prompt) would be
        // swallowed as a flag — `thread spawn --model --file -` errors with
        // '--model needs a value'. Guard it like the herdr title.
        args.push(guardPromptFlag(title))
        if (useStdin) args.push('--file', '-')
        else args.push(prompt)
      }
      // On the stdin path the CLI reads fd 0 directly and never re-parses
      // argv flags, so the raw prompt goes through verbatim — no synthetic
      // leading-space guard (that only makes sense for the positional path).
      const dispatchParams = useStdin ? { ...params, stdin: prompt } : params
      return launch(dispatchParams, args, { kind: 'thread', thread_id: threadId })
    },
    async alma_thread_notify(params = {}) {
      const text = checkedText(params.text, 'text', { required: true, max: 1000000 })
      const noContext = params.no_context !== false
      const key = params.idempotency_key
      if (key !== undefined && (typeof key !== 'string' || !/^[A-Za-z0-9._:-]{1,128}$/.test(key))) {
        throw new TypeError('Invalid idempotency_key: expected 1–128 letters, digits, dots, underscores, colons or hyphens.')
      }
      const rawThreadId = params.thread_id
      let threadId
      if (rawThreadId !== undefined) {
        if (!isNotifyThreadId(rawThreadId)) throw new TypeError('Invalid thread_id: expected 6–101 letters, digits, underscores or hyphens, starting with a letter or digit.')
        // An explicit valid thread_id is not whitelisted here; a configured resolver may still validate/authorize it.
        threadId = resolveAuthorizedNotifyThread ? await resolveAuthorizedNotifyThread(rawThreadId) : rawThreadId
        if (!isNotifyThreadId(threadId)) throw new TypeError('Invalid thread_id: expected 6–101 letters, digits, underscores or hyphens, starting with a letter or digit.')
      } else {
        if (!resolveAuthorizedNotifyThread) throw new Error('Notification thread authorization is not configured.')
        threadId = await resolveAuthorizedNotifyThread(undefined)
        if (!isNotifyThreadId(threadId)) throw new TypeError('Invalid thread_id: expected 6–101 letters, digits, underscores or hyphens, starting with a letter or digit.')
      }
      if (key !== undefined && (!store || typeof store.findNotifyIdempotency !== 'function' || typeof store.recordNotifyIdempotency !== 'function')) {
        throw new Error('Notification idempotency storage is not configured.')
      }
      const options = timeoutOptions(params, defaultTimeoutMs)
      const parts = splitUtf16(text, NOTICE_PART_LIMIT)
      const notice = { ok: true, thread_id: threadId, no_context: noContext, visible: true }
      const deduplicatedNotice = (messageId) => ({ ...notice, message_id: messageId, deduplicated: true })
      // Alma trims the assembled text after parsing flags, so a literal flag stays text.
      const argsFor = (part) => {
        let body = part
        if (body === '--no-context' || body === '--text') body += ' '
        return ['thread', 'notify', threadId, ...(noContext ? ['--no-context'] : []), body]
      }
      const postPart = async (part, partKey) => {
        if (partKey !== undefined) {
          const cached = await store.findNotifyIdempotency(partKey, threadId)
          if (cached) return { message_id: cached.message_id, deduplicated: true, cached: true }
        }
        let result
        try { result = await runner(argsFor(part), options) } catch (error) { throw notifyCliError(error) }
        if (result?.killed === true && result?.signal) throw notifyCliError(timeoutAmbiguousError(options.timeoutMs, result))
        if (result?.code || result?.signal) throw notifyCliError(result)
        const { messageId, deduplicated } = parseNotifyReceipt(result?.stdout)
        if (partKey !== undefined) await store.recordNotifyIdempotency(partKey, threadId, messageId)
        return { message_id: messageId, deduplicated, cached: false }
      }
      const postSingle = async () => {
        const posted = await postPart(parts[0], key)
        if (posted.cached) return deduplicatedNotice(posted.message_id)
        return { ...notice, message_id: posted.message_id, deduplicated: posted.deduplicated, delivery: 'alma_thread_sync' }
      }
      const postMulti = async () => {
        const postedParts = []
        for (let index = 0; index < parts.length; index++) {
          const partKey = key === undefined ? undefined : noticePartKey(key, index + 1)
          try {
            const posted = await postPart(parts[index], partKey)
            postedParts.push({ part: index + 1, message_id: posted.message_id, deduplicated: posted.deduplicated })
          } catch (error) {
            const failure = new Error(`Notice part ${index + 1}/${parts.length} failed: ${error.message}`)
            failure.code = error.code
            failure.ambiguous = error.ambiguous
            failure.timeout = error.timeout
            failure.timeoutMs = error.timeoutMs
            failure.cause = error
            failure.posted_parts = postedParts
            throw failure
          }
        }
        return {
          ...notice,
          part_count: parts.length,
          parts: postedParts,
          message_ids: postedParts.map((part) => part.message_id),
          deduplicated: postedParts.every((part) => part.deduplicated),
          delivery: 'alma_thread_sync',
        }
      }
      if (key === undefined) return parts.length === 1 ? postSingle() : postMulti()
      // Share a concurrent send to the same target without blocking unrelated state reads.
      const pendingKey = `${threadId}:${key}`
      const pending = pendingNotices.get(pendingKey)
      if (pending) {
        const result = await pending
        if (Array.isArray(result?.parts)) {
          return {
            ...result,
            parts: result.parts.map((part) => ({ ...part, deduplicated: true })),
            deduplicated: true,
          }
        }
        return deduplicatedNotice(result.message_id)
      }
      const operation = parts.length === 1 ? postSingle() : postMulti()
      pendingNotices.set(pendingKey, operation)
      try { return await operation } finally { pendingNotices.delete(pendingKey) }
    },
    async alma_thread_read(params = {}) {
      const threadId = checkedText(params.thread_id, 'thread_id', { required: true, max: 100 })
      const limit = Number(params.limit ?? 10)
      if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw new TypeError('limit must be 1..100')
      const requestedOffset = checkedNonNegativeInteger(params.offset, 'offset', undefined)
      const charOffset = checkedNonNegativeInteger(params.char_offset, 'char_offset', 0)
      const maxChars = checkedPositiveInteger(params.max_chars, 'max_chars', maxReadChars)
      const options = timeoutOptions(params, defaultTimeoutMs)
      const readPage = async (offset) => {
        const result = await cli(['thread', 'messages', threadId, String(limit), '--full', '--offset', String(offset)], options)
        return parseThreadMessagesOutput(result.stdout)
      }
      let page = await readPage(requestedOffset ?? 0)
      if (requestedOffset === undefined && page.total !== null) {
        const latestOffset = Math.max(0, page.total - limit)
        const currentOffset = page.pageOffset ?? 0
        if (latestOffset !== currentOffset) page = await readPage(latestOffset)
      }
      const actualOffset = page.pageOffset ?? (requestedOffset ?? 0)
      const returnedCount = page.total === null ? null : Math.max(0, Math.min(limit, page.total - actualOffset))
      const nextOffset = page.total !== null && returnedCount !== null && actualOffset + returnedCount < page.total
        ? actualOffset + returnedCount
        : null
      const charPage = sliceUtf16(page.text, charOffset, maxChars)
      return {
        thread_id: threadId,
        scope: page.scope,
        offset: actualOffset,
        page_offset: page.pageOffset,
        total: page.total,
        limit,
        text: charPage.text,
        char_offset: charPage.start,
        next_offset: nextOffset,
        next_char_offset: charPage.next,
        truncated: charPage.next !== null,
      }
    },
    async alma_thread_search(params = {}) {
      const query = checkedText(params.query, 'query', { required: true, max: 100000 })
      const threadId = checkedText(params.thread_id, 'thread_id', { required: true, max: 100 })
      const result = await cli(['messages', 'search', query, '--thread', threadId, '--json'], timeoutOptions(params, defaultTimeoutMs))
      let results
      try { results = JSON.parse(result.stdout) } catch (error) {
        throw new Error("Alma CLI returned invalid JSON for thread search")
      }
      return { thread_id: threadId, query, results }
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
