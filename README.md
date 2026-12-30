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
| **Chat with Dot inside Alma** | Registers `plugin:alma-dot-plugin:chatgpt-dot:dot` as a native OpenAI-compatible model (and optional 1:1 personal bot). Sending a message pushes a signed `dot.event (kind=chat)` webhook to wake your cloud Dot; Dot streams progress via `dot_progress` and replies via `dot_reply`. |
| **Orchestrate Alma / Herdr from Dot** | Exposes 9 local orchestration MCP tools so Dot can list models/workspaces, launch Herdr coding sessions or Alma threads on external models, inspect outputs, request revisions, and post notices in authorized Alma threads — whether you talk to Dot in **Alma** or in **ChatGPT**. |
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
# {"ok":true,"provider":"chatgpt-dot"}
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
When you receive a kind=chat event whose payload already includes request_id and text, reply directly with dot_reply(request_id, text) without calling dot_read_inbox first (only call dot_read_inbox when checking concurrent pending requests or incomplete payloads). Use dot_progress(request_id, text) for brief updates on longer tasks.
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

## Protocol Compatibility Notes (Hard-Won Lessons)

Real-world testing against OpenAI's ChatGPT Dot & MCP Events stack uncovered four non-obvious requirements that this plugin handles out of the box:

1. **Standard HTTPS Port 443 Only**: OpenAI's connector infrastructure rejects non-443 ports (e.g., `:8443`) silently during custom MCP creation. Always serve on standard `:443` with a valid certificate.
2. **OAuth 2.1 + Standard `initialize` (`2025-06-18`)**: Unauthenticated servers or servers responding to `server/discover` can fail `events/subscribe` with an opaque `"The task service returned an unexpected error."` message. This plugin enforces full OAuth 2.1 (DCR + PKCE `S256` + RFC 9207 `iss` + CSP `form-action 'self' https:`), explicitly returns `-32601` for `server/discover`, and negotiates `2025-06-18` via standard `initialize`.
3. **Local TUN / Fake-IP Proxy Compatibility (`198.18.0.0/15`)**: On machines using TUN-mode network proxies (such as Clash/Mihomo), `dns.lookup('connectors.api.openai.com')` resolves to a benchmark-range Fake-IP (`198.18.x.x`), which standard SSRF filters reject. `core/webhook.mjs` allows DNS-resolved Fake-IPs **only for valid public hostnames** (routing via the original hostname and TLS SNI) while strictly rejecting bare IP literals (`https://198.18.x.x/...`) and all private/link-local/loopback DNS results.
4. **Surviving Restarts Without Re-subscribing**: OAuth clients, SHA-256 token hashes, and verified webhook subscriptions are written atomically (`0600`) to `state.json`, so Alma restarts preserve your active Dot connection seamlessly.

---

## MCP Tools Reference

| Tool | Read-Only | Purpose |
| --- | :---: | --- |
| `dot_read_inbox` | Yes | Read pending Alma chat requests awaiting a Dot reply (`request_id`, text, recent non-system context). |
| `dot_progress` | No | Stream a brief progress status (`> [进度] ...`) into the waiting Alma SSE chat bubble. |
| `dot_reply` | No | Deliver the final response for a specific `request_id` back to Alma. |
| `alma_list_workspaces` | Yes | List Herdr workspaces and active coding chats. |
| `alma_list_models` | Yes | List configured Alma providers and available models. |
| `alma_herdr_dispatch` | No | Launch a new Herdr coding session (`agent`, `workspace`/`cwd`, `model`, `effort`, `task`) and optionally watch for completion. |
| `alma_herdr_send` | No | Send follow-up instructions or revision requests to an existing Herdr pane. |
| `alma_herdr_read` | Yes | Read the latest output lines from a Herdr pane (bounded to 1–500 lines). |
| `alma_thread_dispatch` | No | Spawn a new Alma thread or continue an existing `thread_id` with optional completion watching. |
| `alma_thread_notify` | No | Post a visible notice in an authorized Alma thread via Alma thread sync, not OS lock-screen push. Does not start a model run; `no_context` defaults to `true`. |
| `alma_thread_read` | Yes | Read recent messages from an Alma thread (`--full`, bounded). |
| `alma_task_status` | Yes | Inspect registered completion watches and deduplication status. |

Set `no_context: false` only if the notice should be available on the next model turn. Posting a notice never starts a turn.

---

## Configuration

### Plugin Settings (`manifest.json`)

| Key | Default | Description |
| --- | --- | --- |
| `baseUrl` | `https://dot.example.com` | Public HTTPS issuer URL (must match your ChatGPT MCP connector host without `/mcp`). |
| `port` | `49725` | Loopback-only (`127.0.0.1`) HTTP listener port. |
| `replyTimeoutSec` | `240` | Maximum seconds Alma waits for Dot to call `dot_reply` on one turn. |
| `pollIntervalMs` | `5000` | Herdr status poll interval (active **only** while watched Herdr tasks exist). |
| `instantAck` | `true` | Emit an immediate collapsible `reasoning_content` status update in streaming replies once the webhook reaches OpenAI. |
| `defaultNotifyThreadId` | `""` | Default authorized Alma thread when `alma_thread_notify` omits `thread_id`. |
| `allowedNotifyThreadIds` | `[]` | Additional authorized thread IDs; the first is used when no default is configured. |
| `enabled` | `true` | Enable or disable the local provider and completion watcher. |

An explicit `thread_id` must match one of these settings, a recently used ChatGPT Dot thread, or a registered Alma task thread. If no `thread_id` or setting is supplied, use the most recently seen Dot thread; if none exists, chat with Dot in the target thread first. Reuse an `idempotency_key` on retries to suppress duplicate notices to the same thread while the key is cached (24 hours, up to 200 entries).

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

## Repository Structure

```text
alma-dot-plugin/
├── manifest.json           # Alma plugin metadata, permissions, provider & settings schema
├── main.ts                 # Plugin entry point re-exporting activate()
├── package.json            # Zero-dependency ESM package & test script
├── core/
│   ├── plugin.mjs          # Alma provider registration, status bar, control panel, lifecycle
│   ├── server.mjs          # Loopback HTTP server routing /v1/*, /oauth/*, /.well-known/*, /mcp
│   ├── mcp-oauth.mjs       # OAuth 2.1 (PKCE/DCR/RFC 9207) + MCP 2025-06-18 + MCP Events
│   ├── openai-compat.mjs   # OpenAI-compatible SSE/JSON chat bridge & inbox/progress/reply queue
│   ├── webhook.mjs         # Standard Webhooks HMAC-SHA256 signing, SSRF + Fake-IP validation, retries
│   ├── alma-cli.mjs        # Safe execFile Alma/Herdr CLI resolver & orchestration MCP tools
│   ├── watcher.mjs         # Alma hook + bounded Herdr completion watcher with deduplication
│   ├── telemetry.mjs       # Sanitized JSONL stage-latency logger (zero secrets/prompts)
│   └── state.mjs           # Serialized atomic 0600 JSON persistence
└── test/
    └── all.test.mjs        # Offline tests (Node built-in test runner)
```

---

## Running Tests

```bash
npm test
```

The tests run completely offline with zero external dependencies, covering authorized thread notifications and idempotency, OAuth 2.1 persistence across restarts, PKCE/DCR/RFC 9207/CSP, MCP Events challenge & filter verification, webhook HMAC signing/Fake-IP/SSRF/410 removal, concurrent SSE streaming isolation, immediate webhook failure feedback, safe CLI argument vectors, Alma hook & Herdr completion watching, and full plugin activation/disposal.

---

## Troubleshooting

- **Alma replies that Dot has not subscribed to `dot.event`**: Confirm `AlmaDot` is connected in ChatGPT and ask Dot to subscribe to `dot.event`. You can verify active subscriptions via Alma's `ChatGPT Dot: Show status` command.
- **Webhook delivery failed immediately**: Check that your local tunnel is running, `https://<your-domain>/.well-known/oauth-protected-resource` returns `200`, and your machine can reach `https://connectors.api.openai.com`. If OpenAI returned `410 Gone`, re-subscribe in Dot.
- **ChatGPT fails to create the custom MCP server**: Verify the URL uses **standard port 443** with a valid HTTPS certificate and that `/.well-known/oauth-protected-resource` and `/.well-known/oauth-authorization-server` both return `200`.

---

## License

[MIT](./LICENSE)

[![Powered by Alma](https://alma.now/badge.svg)](https://alma.now)
