# Alma Dot Plugin

**English** | [简体中文](./README.zh-CN.md)

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen.svg)](#architecture)
[![Node.js >= 20](https://img.shields.io/badge/node-%3E%3D20-339933.svg)](#prerequisites)

Bring **ChatGPT Dot** directly into **[Alma](https://alma.now)** as a native OpenAI-compatible provider and dedicated personal bot — and let Dot dispatch, inspect, and auto-review local **Alma / Herdr** coding tasks — using **100% official OpenAI OAuth 2.1 + MCP Events (Standard Webhooks)**.

> No private APIs. No browser cookies or session tokens. No Slack or email relay hacks. Zero third-party npm dependencies.

---

## Why Alma Dot Plugin?

ChatGPT Dot is a persistent cloud agent with its own memory, cloud workspace, and connected integrations, while **Alma + Herdr** excel at orchestrating local coding agents (Claude Code, Codex, OpenCode, DeepSeek, Muse, etc.) on your machine.

`alma-dot-plugin` bridges both worlds in one loopback server with **two unified entry points sharing the same Dot brain**:

| Capability | How it works |
| --- | --- |
| **Chat with Dot inside Alma** | Registers `plugin:alma-dot-plugin:chatgpt-dot:dot` as a native OpenAI-compatible model (and optional 1:1 personal bot). Sending a message pushes a signed `dot.event (kind=chat)` webhook over keep-alive HTTPS; Dot reports live activity (`dot_progress` + local MCP tool-call status), streams paragraphs via `dot_reply_chunk` with local smooth micro-streaming, and finishes via `dot_reply`. |
| **Orchestrate Alma / Herdr from Dot** | Exposes 24 MCP tools so Dot can list models/workspaces/threads, inspect local Alma usage, launch Herdr coding sessions or Alma threads on external models, inspect outputs, request revisions, and proactively message you (`dot_message_user` / `alma_thread_notify`) — whether you talk to Dot in **Alma** or in **ChatGPT**. |
| **Event-driven completion wakeup** | Watches registered Alma threads (`chat.message.didReceive` / `chat.subagent.didComplete`) and Herdr panes (`working -> done`), deduplicates by `(task_id, round)`, and pushes `dot.event (kind=task_completed)` to wake Dot for automated review with zero idle polling. |
| **100% official OpenAI protocol** | Implements OAuth 2.1 (PKCE `S256`, Dynamic Client Registration, RFC 9207 `iss`, rotating refresh tokens), MCP `2025-06-18` over HTTP, and OpenAI MCP Events with Standard Webhooks (`HMAC-SHA256`) challenge verification. |
| **Zero external dependencies** | Built purely on Node.js built-in modules (`node:http`, `node:https`, `node:crypto`, `node:dns`, `node:child_process`, `node:fs`). |

---

## Architecture

```mermaid
flowchart LR
  subgraph Local["Your Machine (Loopback 127.0.0.1:49725)"]
    UI["Alma Chat / Personal Bot (@dot)"] -->|"POST /v1/chat/completions (SSE)"| Compat["OpenAI-Compatible Bridge<br/>(/v1/* — loopback only)"]
    Compat -->|"publishEvent(kind=chat)"| MCP["OAuth 2.1 + MCP Events Server<br/>(/.well-known/*, /oauth/*, /mcp)"]
    Watcher["Completion Watcher<br/>(Alma hooks + bounded Herdr poll)"] -->|"publishEvent(kind=task_completed)"| MCP
    MCP -->|"execFile (shell: false)"| CLI["Alma / Herdr CLI & Agents"]
    MCP <-->|"atomic 0600 JSON"| State["~/.config/alma-dot-plugin/state.json"]
  end

  subgraph Edge["Public HTTPS Edge (Port 443)"]
    Tunnel["Cloudflare Named Tunnel / Tailscale Funnel<br/>Allowlist: /.well-known/*, /oauth/*, /mcp<br/>Block: /v1/* -> 404"]
  end

  subgraph Cloud["OpenAI Cloud"]
    Dot["ChatGPT Dot<br/>(Retains full memory & cloud tools)"]
  end

  MCP -->|"Standard Webhooks (HMAC-SHA256)"| Dot
  Dot -->|"OAuth 2.1 Bearer + JSON-RPC 2.0"| Tunnel
  Tunnel -->|"HTTP -> 127.0.0.1:49725"| MCP
```

---

## Prerequisites

- **[Alma](https://alma.now)** desktop/server (`>= 0.1.0`) with `alma` CLI available.
- **Node.js `>= 20`** (for running offline tests; Alma executes the plugin via its bundled runtime).
- **ChatGPT Plus / Pro** account with custom MCP server & Dot access.
- A **public HTTPS domain on standard port 443** pointing to your loopback server (for example, a **Cloudflare Named Tunnel** or **Tailscale Funnel**).

---

## Quick Start

### 1. Install the Plugin into Alma

Copy (or clone) this repository into Alma's global plugins directory:

- **macOS / Linux**: `~/.config/alma/plugins/alma-dot-plugin`
- **Windows**: `%USERPROFILE%\.config\alma\plugins\alma-dot-plugin`

Trigger a hot refresh in Alma:

```bash
curl -X POST http://127.0.0.1:23001/api/plugins/refresh
```

### 2. Configure Your Public Base URL & Enable the Model

Set your public HTTPS domain (without trailing `/mcp`) in Alma's plugin settings:

```bash
curl -X PUT http://127.0.0.1:23001/api/plugins/alma-dot-plugin/settings \
  -H "Content-Type: application/json" \
  -d '{"baseUrl":"https://dot.example.com"}'
```

Reload the plugin so the OAuth issuer metadata picks up your domain, then enable the `dot` model:

```bash
curl -X POST http://127.0.0.1:23001/api/plugins/refresh
curl -X PUT "http://127.0.0.1:23001/api/providers/plugin:alma-dot-plugin:chatgpt-dot/models" \
  -H "Content-Type: application/json" \
  -d '{"models":["dot"]}'
```

Verify local loopback health:

```bash
curl http://127.0.0.1:49725/health
# {"ok":true,"provider":"chatgpt-dot","version":"0.4.5","toolCount":24}
```

### 3. Expose ONLY the Public OAuth / MCP Paths (Port 443)

This plugin intentionally **never** spawns a tunnel or binds to `0.0.0.0`. Configure your reverse proxy or **Cloudflare Named Tunnel** (`~/.cloudflared/config.yml`) with a strict path allowlist so `/v1/*` can never be reached from the internet:

```yaml
ingress:
  # Allow ONLY OAuth metadata, OAuth endpoints, and /mcp
  - hostname: dot.example.com
    path: ^/(\.well-known/|mcp/\.well-known/|oauth/|mcp$)
    service: http://127.0.0.1:49725
  # Reject everything else on this hostname (including /v1/*)
  - hostname: dot.example.com
    service: http_status:404
  - service: http_status:404
```

Verify externally before connecting ChatGPT:

```bash
curl -i https://dot.example.com/.well-known/oauth-protected-resource   # Expect 200
curl -i https://dot.example.com/v1/models                               # Expect 404
```

### 4. Connect `AlmaDot` in ChatGPT & Subscribe to `dot.event`

1. Open **ChatGPT → Plugins → Add → Add custom MCP server**.
2. Fill in:
   - **Name**: `AlmaDot`
   - **Server URL**: `https://dot.example.com/mcp`
   - **Authentication**: `OAuth`
3. Click **Create**. On the OAuth sign-in page hosted by your local plugin, enter the one-time credentials generated on first activation (visible in Alma's **ChatGPT Dot** control panel or `~/.config/alma-dot-plugin/state.json` under `oauthCredentials`).
4. *(Recommended)* In ChatGPT plugin settings for `AlmaDot`, allow tool access so Dot can orchestrate tasks without manual approval prompts.
5. Open your **ChatGPT Dot** conversation (with `AlmaDot` enabled) and send:

```text
Please use AlmaDot's MCP Events to subscribe to dot.event (with empty arguments).
If supported, explicitly request ttlMs=null for an indefinite subscription.
When you receive a kind=chat event with complete text, no attachments and a request_id, reply directly with dot_reply(request_id, text) without calling dot_read_inbox first (only call dot_read_inbox when checking concurrent pending requests or incomplete payloads). Use dot_progress(request_id, text) for brief updates on longer tasks.
When you receive a kind=task_completed event, inspect the result using the matching read/status tool and report back.
Please subscribe now and confirm.
```

### 5. Optional: Create a Dedicated Personal Bot in Alma

Give Dot its own permanent 1:1 DM room in Alma's sidebar (just like ChatGPT's Dot entry) while keeping `proactive` disabled by default so it never burns ChatGPT quota unprompted:

```bash
alma bot create "ChatGPT Dot" \
  --slug dot \
  --model "plugin:alma-dot-plugin:chatgpt-dot:dot" \
  --description "ChatGPT Dot — planning, multi-agent orchestration, and automated review"
```

---

## What's New in 0.4.5

- **Read Dot's opening lines immediately.** In streaming chats, `dot_progress` appears in the reply body. The answer continues in a new paragraph in the same bubble. Repeated openings appear once. Later progress updates never interrupt answer chunks.
- **Delivery and tool activity stay in the status bar.** The plugin no longer sends synthetic reasoning. The 90-second follow-up window matches the full reply as displayed.

## What's New in 0.4.4

The status bar now follows the active Dot thread. A disconnected request stops its timer immediately and can still deliver a late reply to its original thread. While waiting, the timer shows elapsed time without guessing what Dot is doing.

## What's New in 0.4.3

- **Cleaner live status stream**: the dead `alma_status` SSE field is gone. `dot_progress` now travels as pre-body `reasoning_content` only, and `reasoning: false` status-bar updates (activity labels, heartbeats) no longer emit empty SSE frames.
- **Closed replies stay closed**: retries of an already-delivered `dot_reply` / `dot_reply_chunk(mode: "final")` resolve as idempotent duplicates and release the hold window; a stale `steer_version` is always answered with `steering_required` first, and `dot_progress` for a finished request is reported as not pending (except after an explicit cancel).
- **Flag-named prompts/titles are safe**: a task, title, or prompt that trims to a known CLI flag (for example `--model` or `--no-group`) is no longer re-parsed as a flag by `alma_herdr_dispatch`, `alma_herdr_send`, or `alma_thread_dispatch`.
- **Long thread prompts use stdin**: `alma_thread_dispatch` sends prompts over 4000 characters (or flag-shaped ones) through the verified `--file -` stdin path, so command-line length limits and argv parsing cannot truncate or drop them.
- **Proactive delivery hardening**: `dot_message_user` / `alma_thread_notify` dedupe shared `idempotency_key` values in-flight and across restarts, validate the key against the same pattern the MCP schema now advertises, and deliver short notices straight over loopback even when a key is supplied.
- **Busy threads**: Notifications that receive HTTP 409 stay in memory for up to 30 minutes while the plugin runs. Polling slows after 30 seconds. A Dot turn ending triggers a prompt retry. The queue holds 32 notices and rejects overflow. Reloading clears pending notices.
- **Accurate watcher health**: Herdr rounds where a pane row lost its session identity no longer count as errors or trigger alerts; `watcherHealth.herdr.identityUnavailable` reports that state as a live gauge and returns to zero once identity is known again.

---

## Protocol Compatibility Notes (Hard-Won Lessons)

Real-world testing against OpenAI's ChatGPT Dot & MCP Events stack uncovered five non-obvious requirements that this plugin handles out of the box:

1. **Standard HTTPS Port 443 Only**: OpenAI's connector infrastructure rejects non-443 ports (e.g., `:8443`) silently during custom MCP creation. Always serve on standard `:443` with a valid certificate.
2. **OAuth 2.1 + Standard `initialize` (`2025-06-18`)**: Unauthenticated servers or servers responding to `server/discover` can fail `events/subscribe` with an opaque `"The task service returned an unexpected error."` message. This plugin enforces full OAuth 2.1 (DCR + PKCE `S256` + RFC 9207 `iss` + CSP `form-action 'self' https:`), explicitly returns `-32601` for `server/discover`, and negotiates `2025-06-18` via standard `initialize`.
3. **Local TUN / Fake-IP Proxy Compatibility (`198.18.0.0/15`)**: On machines using TUN-mode network proxies (such as Clash/Mihomo), `dns.lookup` for OpenAI hosts (`connectors.api.openai.com`, `files.oaiusercontent.com`) resolves to a benchmark-range Fake-IP (`198.18.x.x`), which standard SSRF filters reject. Both `core/webhook.mjs` and `core/attachments.mjs` allow DNS-resolved Fake-IPs **only for valid external hostnames** (preserving TLS SNI / `Host` headers) while strictly rejecting bare IP literals (`https://198.18.x.x/...`), `.local`/`.internal` hostnames, and all private/link-local/loopback DNS results.
4. **Strict Integer JSON-RPC Error Codes**: OpenAI's MCP client expects integer JSON-RPC `error.code` values per JSON-RPC 2.0. Returning a string error code (such as `ENOENT` or `private_address`) can cause the client to discard the response and stall until timeout. `core/mcp-oauth.mjs` enforces integer error codes (`-32603` fallback) and places string error codes under `error.data.code`.
5. **Surviving Restarts Without Re-subscribing**: OAuth clients, SHA-256 token hashes, verified webhook subscriptions, durable task outboxes, and detached pending chats are written atomically (`0600`) to `state.json`, so Alma restarts preserve your active Dot connection seamlessly.

---

### Upgrading to 0.2.x

- **Refresh tools in ChatGPT without disconnecting OAuth**: Open **ChatGPT → Settings → Plugins / Apps → AlmaDot → Manage** and click **Refresh** (do **not** disconnect/revoke OAuth), then verify all **24 business tools** (plus ChatGPT's 2 event-subscription tools) are visible and enabled.
- When `text_truncated` is true, Dot uses `dot_read_inbox` with `next_offset` to fetch the complete instruction before acting. Check attachments and context before acting; pass the user's chosen model and effort verbatim.
- Subscriptions are scoped by filter. An explicit `ttlMs: null` requests indefinite delivery; omission defaults to seven days; finite durations are honored. Upgrading does not extend existing grants. Deduplicate by event and task ID, then check `status`. A webhook receipt alone does not establish that Dot reviewed the result.
- **Bidirectional images & files**: Inbound images/files are staged in the adjacent `attachments` directory (30-minute TTL; defaults: 20 MiB per file, 10 files, 50 MiB total per request) and served to Dot via `dot_read_attachment` (MCP `ImageContent` for whole images, chunked base64 for files). Outbound files use `alma_send_file` with OpenAI's `_meta["openai/fileParams"]` protocol, streaming over HTTPS with native `http.IncomingMessage` and TUN Fake-IP hostname support directly into Alma threads (`alma send photo/file`).
- Protect the local state directory: pending messages, context, or undelivered replies are stored in plaintext in `state.json` until completion or cancellation.
- A dropped stream leaves the request pending and delivers late replies back to the originating thread's context when its identity is known. CLI calls support `timeout_ms`; verify actual execution status before retrying a timed-out action. Herdr output is limited to retained terminal history.

## MCP Tools Reference

| Tool | Read-Only | Purpose |
| --- | :---: | --- |
| `dot_read_inbox` | Yes | Read pending Alma chat requests awaiting a Dot reply (`request_id`, text, recent non-system context). |
| `dot_progress` | No | Show a brief user-facing paragraph in the streaming reply before answer chunks begin. |
| `dot_reply_chunk` | No | Stream incremental paragraph chunks (`kind: "delta" | "final"`) with local smooth micro-streaming. |
| `dot_reply` | No | Deliver the final response for a specific `request_id` back to Alma. |
| `dot_message_user` | No | Proactively message the user in Dot's Alma DM (or a target `thread_id`), in-context by default, with busy queuing and zero automatic toast popups. |
| `alma_list_workspaces` | Yes | List Herdr workspaces and active coding chats. |
| `alma_list_models` | Yes | List configured Alma providers and available models. |
| `alma_list_threads` | Yes | List visible Alma thread metadata or search across threads by query. |
| `alma_usage_summary` | Yes | Summarize local Alma usage only (`--since`, `--until`, `--by`); does not report ChatGPT Plus/Dot cloud quota. |
| `alma_herdr_dispatch` | No | Launch a new Herdr coding session (`agent`, `workspace`/`cwd`, `model`, `effort`, `task`) and optionally watch for completion. |
| `alma_herdr_send` | No | Send follow-up instructions or revision requests to an existing Herdr pane. |
| `alma_herdr_read` | Yes | Read retained output by range or keyword and export pages using snapshot. |
| `alma_thread_dispatch` | No | Spawn a new Alma thread or continue an existing `thread_id` with optional completion watching. |
| `alma_thread_notify` | No | Post a visible notice in an authorized Alma thread via Alma thread sync, not OS lock-screen push. Does not start a model run; `no_context` defaults to `true`. |
| `alma_thread_read` | Yes | Read the latest messages by default and page by message or character offset. |
| `dot_read_attachment` | Yes | Read a staged image or file chunk by request and attachment ID. |
| `alma_send_file` | No | Send a ChatGPT file to an explicit Alma thread. |
| `dot_cancel_request` | No | Cancel local delivery only. Cloud tasks require separate controls. |
| `dot_delivery_status` | Yes | Inspect pending deliveries and watcher health. |
| `dot_retry_reply` | No | Retry a pending reply to its original thread. |
| `alma_thread_search` | Yes | Search history within one thread. |
| `alma_read_message` | Yes | Page through an original message by thread and message ID. |
| `alma_cancel_watch` | No | Stop a watch and future retries. The agent keeps running. |
| `alma_task_status` | Yes | Inspect registered completion watches and deduplication status. |

Set `no_context: false` only if the notice should be available on the next model turn. Posting a notice never starts a turn.

---

## Configuration

### Plugin Settings (`manifest.json`)

| Key | Default | Description |
| --- | --- | --- |
| `baseUrl` | `https://dot.example.com` | Public HTTPS issuer URL (must match your ChatGPT MCP connector host without `/mcp`). |
| `port` | `49725` | Loopback-only (`127.0.0.1`) HTTP listener port. |
| `replyTimeoutSec` | `0` | Optional reply deadline in seconds. Zero disables the deadline. |
| `pollIntervalMs` | `5000` | Herdr status poll interval (active **only** while watched Herdr tasks exist). |
| `instantAck` | `true` | Show a waiting-for-reply label in the status bar on delivery. When disabled, use a generic working label. |
| `defaultNotifyThreadId` | `""` | Default Alma thread when `alma_thread_notify` omits `thread_id`. |
| `allowedNotifyThreadIds` | `[]` | Legacy fallback targets. Only the first entry is used. |
| `quickFollowUpSeconds` | `90` | Hold window in seconds (`0–105`, default `90`) for reusing the cloud Dot turn on consecutive plain-text follow-ups across normal Dot chats. Set to `0` to disable globally. Live-configurable without restart. |
| `quickFollowUpThreadId` | `""` | Optional Alma thread ID filter for the quick follow-up hold window. Empty (`""`) or `"*"` applies automatically to all normal Dot chats with independent per-thread hold sessions; enter a valid single thread ID to restrict to that thread only. Invalid non-empty values fail closed. |
| `enabled` | `true` | Enable or disable the local provider and completion watcher. |

**Quick follow-up window (`quickFollowUpSeconds` / `quickFollowUpThreadId`)**: Enabled by default (`90s`) across all normal interactive streaming Dot chats without needing to bind any specific thread ID (`quickFollowUpThreadId: ""` or `"*"`), or optionally narrowed to one valid thread ID; set `quickFollowUpSeconds: 0` to disable globally. Each Alma reply still ends its SSE stream immediately so the chat box stays unlocked; only the MCP tool response stays open briefly per thread (up to 4 concurrent hold sessions, evicting only the oldest idle hold when full and never evicting an in-flight reply) to pass consecutive plain-text follow-ups on that thread's cloud `request_id` via `steering_required` with monotonically incrementing `steer_version`. Different threads remain strictly isolated. Non-streaming requests, attachments, images, truncated bodies/attachments, cross-thread context switches, non-adjacent edits/regenerations, or same-thread concurrent requests immediately bypass to the normal webhook path. Once a follow-up is handed off via `steering_required`, the bridge never auto-resends a duplicate webhook (avoiding repeated side effects); if unconfirmed within the pickup watchdog, the turn ends cleanly with a clear notice.

**Zero automatic popups & Dot-only chrome**: The plugin emits zero automatic floating progress popups or notification toasts (for thinking progress, `needs_input`, proactive messages, or subscription expiry). The bottom Dot status bar and toolbar control button appear **only** inside ChatGPT Dot chat threads and stay hidden whenever you chat with other models.

An explicit `thread_id` can target any valid Alma thread. Pass the origin for task notices. Omission uses the configured default, the first legacy entry, or the sole known Dot thread. Ambiguous destinations are rejected. Long notices are split automatically. Reuse `idempotency_key` on retries.

### Environment Variables (Optional Overrides)

| Variable | Description |
| --- | --- |
| `DOT_PUBLIC_BASE_URL` | Overrides default `baseUrl` when running the server standalone. |
| `ALMA_DOT_STATE_PATH` | Custom path for `state.json` (defaults to `~/.config/alma-dot-plugin/state.json`). |
| `DOT_OAUTH_USERNAME` / `DOT_OAUTH_PASSWORD` | Custom initial OAuth credentials (used only before first `state.json` creation). |
| `ALMA_CLI` | Explicit path to the `alma` CLI executable or Windows `.cmd` wrapper. |

---

## Security Model

- **Loopback-only binding**: `createDotServer` refuses non-loopback bind hosts (`127.0.0.1`, `::1`, `localhost`).
- **Defense-in-depth on `/v1/*`**: Local OpenAI-compatible endpoints require a per-process random Bearer key **and** reject any request carrying reverse-proxy forwarding headers (`cf-connecting-ip`, `x-forwarded-for`, `x-real-ip`) with `403`, even if a proxy is misconfigured.
- **No shell injection**: Every `alma` CLI invocation uses `child_process.execFile` with explicit argument vectors and `shell: false`. On Windows, `.cmd` wrappers are parsed into direct `[executable, script]` invocations rather than falling back to `cmd.exe`.
- **Token & secret hygiene**: OAuth access/refresh tokens are stored exclusively as SHA-256 hashes; `state.json` is written atomically with mode `0600`; task completion summaries redact Bearer tokens, webhook secrets, Slack tokens, and `key=value` credentials; `~/.config/alma-dot-plugin/latency.jsonl` records only allowlisted stage timings and IDs (never prompts, replies, or credentials).
- **Anti-loop protection**: `CompletionWatcher` ignores events originating from the `chatgpt-dot` provider itself and deduplicates completion webhooks by `(task_id, round)`.
- **Permissions**: The manifest declares `shell:execute` solely for invoking the `alma` CLI for Dot-initiated orchestration and thread notices.

---

## Known Boundaries & Design Trade-offs

Because this plugin strictly adheres to **official OpenAI OAuth 2.1 + MCP `2025-06-18` + MCP Events** (never private APIs, cookies, or session-token scraping), the following platform boundaries apply by design:

### OpenAI / ChatGPT Side (Operate in Official ChatGPT UI When Needed)
- **Native Dot UI controls**: The official Activity timeline, high-risk approval / consent cards, live browser preview & takeover, cloud-side pause/resume, mid-turn steering, and cloud scheduled-task management are not exposed to third-party MCP servers.
- **Cloud turn cancellation**: `dot_cancel_request` stops local delivery and pending retries only; it cannot hard-abort an in-flight cloud Dot turn.
- **Personal ChatGPT quota**: `alma_usage_summary` reports **local Alma usage only** (`scope: "local_alma_only"`); ChatGPT Plus / Pro personal quota is not exposed via official APIs.
- **Full cloud history & event replay**: Official MCP does not bulk-export ChatGPT conversation history, and subscriptions use `cursor: null` (no protocol-level historical event replay).

### Alma Host Side
- **Inbound PDFs (`Alma → Dot`)**: Alma's `openai-compatible` plugin path does not forward raw PDF bytes to plugins (it replaces them with a local path notice). Images work bidirectionally (`dot_read_attachment` + `alma_send_file`), and **outbound** files/PDFs from Dot to Alma (`alma_send_file`) transfer intact original files.
- **Lock-screen / OS push**: `alma_thread_notify` delivers through Alma thread sync (visible in the thread without triggering a model run), not native mobile/OS lock-screen push; use Alma's external notification channels when OS push is required.
- **Interactive widgets**: `alma send widget` is omitted while local Alma servers do not expose a thread widget route.
- **Terminal buffer & task ordering**: `alma_herdr_read` covers only output still retained in the Herdr pane buffer. The plugin blocks conflicting watches on the same target while permitting parallel targets; higher-level cross-task dependency ordering is handled by Dot.

---

## Repository Structure

```text
alma-dot-plugin/
├── manifest.json             # Alma plugin metadata, permissions, provider & settings schema
├── main.ts                   # Plugin entry point re-exporting activate()
├── package.json              # Zero-dependency ESM package & test script
├── core/
│   ├── plugin.mjs            # Alma provider registration, Dot-only status bar & toolbar button, control panel
│   ├── server.mjs            # Loopback HTTP server routing /v1/*, /oauth/*, /.well-known/*, /mcp
│   ├── mcp-oauth.mjs         # OAuth 2.1 (PKCE/DCR/RFC 9207) + MCP 2025-06-18 + MCP Events
│   ├── openai-compat.mjs     # OpenAI-compatible SSE/JSON chat bridge & detached reply recovery
│   ├── quick-followup.mjs    # Per-thread cloud steering_required quick follow-up bridge (90s default across normal chats)
│   ├── chat-attachments.mjs  # Inbound chat image/file extraction & partial-failure tolerance
│   ├── chat-history.mjs      # Lossless context slicing, truncation markers & inbox paging helpers
│   ├── chat-pending.mjs      # Persistent pending-chat store & restart recovery queue
│   ├── attachments.mjs       # Sandboxed attachment staging, MCP ImageContent read & HTTPS send
│   ├── origin.mjs            # Chat request <-> originating Alma thread correlation
│   ├── thread-page.mjs       # Thread message paging, exact ID lookup & post-restart status checks
│   ├── webhook.mjs           # Standard Webhooks HMAC-SHA256 signing, SSRF + Fake-IP validation, retries
│   ├── alma-cli.mjs          # Safe execFile Alma/Herdr CLI resolver & orchestration MCP tools
│   ├── watcher.mjs           # Durable Alma/Herdr completion watcher, outbox retries & health backoff
│   ├── telemetry.mjs         # Sanitized JSONL stage-latency logger (zero secrets/prompts)
│   └── state.mjs             # Serialized atomic 0600 JSON persistence
└── test/
    ├── all.test.mjs          # Integrated OAuth, MCP, telemetry, notify & mixed-media tests
    ├── chat.test.mjs         # Long-text paging, disconnect/restart recovery & cancel tests
    ├── cli.test.mjs          # CLI paging, chunked notify, search, timeouts & Herdr log tests
    ├── events.test.mjs       # ttlMs lifecycle, filter scoping, secret rotation & 410 race tests
    ├── files.test.mjs        # Staging, SSRF/Fake-IP download, IncomingMessage & TTL sweep tests
    └── jobs.test.mjs         # Durable watcher outbox, fast-reply buffers, backoff & restart tests
```

---

## Running Tests

```bash
npm test
```

All offline tests run with zero external dependencies across 10 test files (`all`, `chat`, `cli`, `events`, `files`, `jobs`, `quick-followup`, `v040`, `v043-butler`, `v043-protocol`). They cover OAuth 2.1 persistence and PKCE/DCR/RFC 9207/CSP, MCP Events `ttlMs` lifecycle and secret rotation, JSON-RPC integer error codes, standard webhook HMAC signing/Fake-IP/SSRF/410 removal, bidirectional image/file staging and native HTTPS transport, long-text/log paging, detached reply recovery across disconnects/restarts, chunked thread notices with idempotency, thread discovery and local usage summary, durable watcher outbox retries, plugin activation/disposal, and the per-thread quick follow-up `steering_required` bridge. ChatGPT Dot events use the ordinary webhook delivery path whenever quick follow-up is disabled or bypassed.


---

## Troubleshooting

- **Dot only sees an older tool count after upgrading**: Open **ChatGPT → Settings → Plugins / Apps → AlmaDot → Manage** and click **Refresh** (do not disconnect OAuth), then verify all 24 business tools appear and remain enabled.
- **Alma replies that Dot has not subscribed to `dot.event`**: Confirm `AlmaDot` is connected in ChatGPT and ask Dot to subscribe to `dot.event`. You can verify active subscriptions via Alma's status bar or `ChatGPT Dot: Show status` command.
- **Webhook delivery failed immediately**: Check that your local tunnel is running, `https://<your-domain>/.well-known/oauth-protected-resource` returns `200`, and your machine can reach `https://connectors.api.openai.com`. If OpenAI returned `410 Gone`, re-subscribe in Dot.
- **ChatGPT fails to create the custom MCP server**: Verify the URL uses **standard port 443** with a valid HTTPS certificate and that `/.well-known/oauth-protected-resource` and `/.well-known/oauth-authorization-server` both return `200`.

---

## License

[MIT](./LICENSE)

[![Powered by Alma](https://alma.now/badge.svg)](https://alma.now)

---

Co-authored with [@TheHakimi](https://github.com/TheHakimi).
