# Alma Dot Plugin

[English](./README.md) | **简体中文**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen.svg)](#架构总览)
[![Node.js >= 20](https://img.shields.io/badge/node-%3E%3D20-339933.svg)](#环境要求)

将 **ChatGPT Dot** 以原生 OpenAI-Compatible 模型提供方与专属个人机器人的形式直接接入 **[Alma](https://alma.now)**，并赋予 Dot 指挥本机 **Alma / Herdr** 编码 Agent 及**完工自动唤醒验收**的完整能力。

> **100% OpenAI 官方协议（OAuth 2.1 + MCP Events / Standard Webhooks）**：不碰私有接口、不存账号 Cookie 或会话令牌、无需 Slack / 邮箱中转、零第三方 npm 依赖。

---

## 核心特性

ChatGPT Dot 拥有持久化云端记忆、云端电脑与已绑定的各类外部连接器；而 **Alma + Herdr** 擅长在本机并行调度多种编码模型与 Agent（Claude Code、Codex、OpenCode、DeepSeek、Muse 等）。

`alma-dot-plugin` 用一个纯本地回环服务将两者合二为一，实现**双入口共享同一个 Dot 大脑**：

| 能力 | 实现方式 |
| --- | --- |
| **在 Alma 内直接与 Dot 对话** | 注册原生插件模型 `plugin:alma-dot-plugin:chatgpt-dot:dot`（可再绑成 1:1 专属机器人）。发送消息时经 keep-alive HTTPS 推送签名 `dot.event (kind=chat)` 唤醒云端 Dot；实时展示本地工具活动与 `dot_progress` 进度，支持 `dot_reply_chunk` 分段 + 本地平滑微流式输出，最终经 `dot_reply` 收尾。 |
| **由 Dot 指挥本机 Alma / Herdr** | 提供 24 个 MCP 工具，无论你在 **Alma** 还是 **ChatGPT** 里和 Dot 对话，它都可以查看本机工作区/模型/线程列表与本地用量汇总、指定外部模型拉起 Herdr 编码会话或 Alma 线程、审阅输出、打回整改，并通过 `dot_message_user` / `alma_thread_notify` 主动发消息给你（支持可选本机审批弹窗）。 |
| **事件驱动完工自动唤醒** | 自动监听已登记的 Alma 线程（`chat.message.didReceive` / `chat.subagent.didComplete`）与 Herdr 面板（`working -> done`），按 `(task_id, round)` 严格去重，完工后自动推送 `dot.event (kind=task_completed)` 叫醒 Dot 复审，空闲时零轮询、零额度消耗。 |
| **100% 官方协议合规** | 完整实现 OAuth 2.1（PKCE `S256`、DCR 动态客户端注册、RFC 9207 `iss`、Refresh Token 轮换）、MCP `2025-06-18` 与 Standard Webhooks（`HMAC-SHA256`）签名及 challenge 校验。 |
| **零第三方依赖** | 仅使用 Node.js 内置模块（`node:http`、`node:https`、`node:crypto`、`node:dns`、`node:child_process`、`node:fs`），轻量透明、易于审计。 |

---

## 架构总览

```mermaid
flowchart LR
  subgraph Local["本机（仅绑定回环 127.0.0.1:49725）"]
    UI["Alma 主聊天 / 专属机器人 (@dot)"] -->|"POST /v1/chat/completions (SSE)"| Compat["OpenAI 兼容桥接层<br/>(/v1/* 严禁公网访问)"]
    Compat -->|"publishEvent(kind=chat)"| MCP["OAuth 2.1 + MCP Events 服务<br/>(/.well-known/*, /oauth/*, /mcp)"]
    Watcher["完工监听器<br/>(Alma 钩子 + 按需 Herdr 轮询)"] -->|"publishEvent(kind=task_completed)"| MCP
    MCP -->|"execFile (shell: false)"| CLI["Alma / Herdr CLI 与编码 Agent"]
    MCP <-->|"原子落盘 0600"| State["~/.config/alma-dot-plugin/state.json"]
  end

  subgraph Edge["公网标准 443 HTTPS 入口"]
    Tunnel["Cloudflare Named Tunnel / Tailscale Funnel<br/>仅放行: /.well-known/*, /oauth/*, /mcp<br/>其余全部返回 404（封死 /v1/*）"]
  end

  subgraph Cloud["OpenAI 云端"]
    Dot["ChatGPT Dot<br/>(完整保留原记忆、人设与云端能力)"]
  end

  MCP -->|"Standard Webhooks (HMAC-SHA256)"| Dot
  Dot -->|"OAuth 2.1 Bearer + JSON-RPC 2.0"| Tunnel
  Tunnel -->|"HTTP -> 127.0.0.1:49725"| MCP
```

---

## 环境要求

- **[Alma](https://alma.now)**（`>= 0.1.0`）且已安装 `alma` CLI。
- **Node.js `>= 20`**（用于运行本地离线单测；插件运行期由 Alma 内置运行时加载）。
- **ChatGPT Plus / Pro** 账号（具备自定义 MCP 服务器与 Dot 入口）。
- 一个 **标准 443 端口的有效公网 HTTPS 域名**（例如 **Cloudflare Named Tunnel** 或 **Tailscale Funnel**）。

---

## 快速上手

### 1. 安装插件到 Alma

将本仓库复制到 Alma 全局插件目录：

- **macOS / Linux**：`~/.config/alma/plugins/alma-dot-plugin`
- **Windows**：`%USERPROFILE%\.config\alma\plugins\alma-dot-plugin`

触发 Alma 热加载：

```bash
curl -X POST http://127.0.0.1:23001/api/plugins/refresh
```

### 2. 配置公网域名并启用模型

把你的公网 HTTPS 域名（不要带末尾 `/mcp`）写入 Alma 插件配置：

```bash
curl -X PUT http://127.0.0.1:23001/api/plugins/alma-dot-plugin/settings \
  -H "Content-Type: application/json" \
  -d '{"baseUrl":"https://dot.example.com"}'
```

刷新使配置生效，并启用 `dot` 模型：

```bash
curl -X POST http://127.0.0.1:23001/api/plugins/refresh
curl -X PUT "http://127.0.0.1:23001/api/providers/plugin:alma-dot-plugin:chatgpt-dot/models" \
  -H "Content-Type: application/json" \
  -d '{"models":["dot"]}'
```

确认本地回环健康检查返回正常：

```bash
curl http://127.0.0.1:49725/health
# {"ok":true,"provider":"chatgpt-dot","version":"0.4.5","toolCount":24}
```

### 3. 配置公网反代 / 隧道（严格路径白名单）

插件本身**不会**启动任何内网穿透，也不会监听公网网卡。推荐在 **Cloudflare Named Tunnel**（`~/.cloudflared/config.yml`）中配置精确路径白名单，确保 `/v1/*` 绝不暴露到公网：

```yaml
ingress:
  # 仅放行 OAuth 元数据、OAuth 授权与 /mcp 端点
  - hostname: dot.example.com
    path: ^/(\.well-known/|mcp/\.well-known/|oauth/|mcp$)
    service: http://127.0.0.1:49725
  # 同域名其他路径（含 /v1/*）一律 404
  - hostname: dot.example.com
    service: http_status:404
  - service: http_status:404
```

连接 ChatGPT 前先做两项公网自检：

```bash
curl -i https://dot.example.com/.well-known/oauth-protected-resource   # 应返回 200
curl -i https://dot.example.com/v1/models                               # 应返回 404
```

### 4. 在 ChatGPT 中绑定 `AlmaDot` 并订阅 `dot.event`

1. 打开 **ChatGPT → 插件 → 添加 → 添加自定义 MCP 服务器**。
2. 填写信息：
   - **名称**：`AlmaDot`
   - **服务器 URL**：`https://dot.example.com/mcp`
   - **身份验证**：`OAuth`
3. 点击 **创建为插件**。在弹出的本地 OAuth 授权页中，输入首次激活时自动生成的强口令（可在 Alma 的 **ChatGPT Dot** 面板或 `~/.config/alma-dot-plugin/state.json` 的 `oauthCredentials` 中查看）。
4. *（推荐）* 在 ChatGPT 插件设置里将 `AlmaDot` 权限设为「允许使用所有工具」，避免派活和验收时频繁弹窗确认。
5. 打开你的 **ChatGPT Dot** 对话框（挂载 `AlmaDot`），发送下面这句话完成事件订阅：

```text
请使用 AlmaDot 的 MCP Events 订阅 dot.event 事件（不限制事件类型，客户端支持时明确请求 ttlMs=null）。以后收到 kind=chat 的事件时，如果事件载荷已有 request_id、正文完整且没有附件，请直接调用 dot_reply(request_id, text) 回复（无需先调 dot_read_inbox；仅在需要检查并发待回复队列或载荷不完整时再调 dot_read_inbox），较长任务可用 dot_progress(request_id, text) 汇报简短进度；收到 kind=task_completed 事件时，请用对应的 read/status 工具核验任务结果并汇报。请现在完成订阅并告诉我结果。
```

### 5. 可选：在 Alma 中创建专属个人机器人

为 Dot 创建一个常驻侧边栏的 1:1 专属机器人（`proactive` 默认为关闭，不会白耗 ChatGPT Plus 额度）：

```bash
alma bot create "ChatGPT Dot" \
  --slug dot \
  --model "plugin:alma-dot-plugin:chatgpt-dot:dot" \
  --description "ChatGPT Dot · 统筹规划与多 Agent 调度验收"
```

---

## 0.4.5 更新说明

- **直接看见 Dot 的开场白**。在流式对话中，Dot 用 `dot_progress` 发来的话会立即出现在回复正文里。答案在同一个气泡里另起一段，重复的开场白只显示一次。开始发送答案分片后，新的进度不会插进句子中间。
- **底栏显示工具和送达状态**。插件不再把这些提示写进「思考中」。90 秒快速追问会按你实际看到的完整回复匹配上一轮。

## 0.4.4 更新说明

底栏只显示当前 Dot 会话的活动。连接断开后立即停止计时，迟到的回复仍可送回原会话。等待期间显示已等待的时间，收到实际进度后再显示具体内容。

## 0.4.3 更新说明

- **实时状态流更干净**：彻底移除已废弃的 `alma_status` SSE 字段；`dot_progress` 只走正文前的 `reasoning_content`，`reasoning: false` 的底栏状态更新（活动标签、心跳）不再发出空 SSE 帧。
- **已结束的回复不再被重新打开**：对已送达的 `dot_reply` / `dot_reply_chunk(mode: "final")` 重试会作为幂等重复直接结束持窗；过期的 `steer_version` 一律先返回 `steering_required`；已结束请求上的 `dot_progress` 只按「不在等待中」回报（显式取消后仍报已取消）。
- **以 flag 命名的任务/标题不再被吞**：任务、标题或 prompt 去空白后若恰好是已知 CLI flag（如 `--model`、`--no-group`），`alma_herdr_dispatch`、`alma_herdr_send`、`alma_thread_dispatch` 不会再把它当参数重新解析。
- **长线程 prompt 走 stdin**：`alma_thread_dispatch` 对超过 4000 字（或形似 flag）的 prompt 改走已验证的 `--file -` 标准输入通道，命令行长度限制和参数解析都截不断、丢不了。
- **主动投递去重加固**：`dot_message_user` / `alma_thread_notify` 对相同 `idempotency_key` 做并发与跨重启去重，校验规则与 MCP schema 新增的 `pattern` 完全一致；带 key 的短通知也优先直连回环投递。
- **忙碌会话的通知**：遇到 HTTP 409 后，插件在内存中保留通知并重试，最长 30 分钟。等待超过 30 秒后降低轮询频率，Dot 回合结束时优先重试。队列最多容纳 32 条，满时拒收新通知，重载会清空未投递的通知。
- **监听健康度更准确**：Herdr 某轮里面板行丢失会话标识时不再计为错误或触发告警，`watcherHealth.herdr.identityUnavailable` 以实时量值反映该状态，恢复已知标识后自动归零。

---

## 真机实测总结的 5 个底层避坑点（已内置解决）

在真实环境联调 OpenAI ChatGPT Dot 与 MCP Events 时，以下 5 个坑最容易让人卡死，本插件均已原生兼容：

1. **必须使用标准 443 端口**：OpenAI 服务端会直接拒绝非 443 端口的自定义 MCP 地址（例如 `:8443` 不会发出任何探测请求）。请务必通过标准 443 HTTPS 暴露。
2. **必须补齐 OAuth 2.1 + 标准 `initialize`（`2025-06-18`）**：无鉴权或响应 `server/discover` 的服务，往往会在 `events/subscribe` 阶段触发 OpenAI 返回无明确原因的 `"The task service returned an unexpected error."`。本插件完整实现 OAuth 2.1（DCR + PKCE `S256` + RFC 9207 `iss` + CSP `form-action 'self' https:`），对 `server/discover` 显式返回 `-32601`，严格走标准 `initialize` 握手。
3. **兼容本机 TUN 代理 Fake-IP（`198.18.0.0/15`）**：开启 Mihomo/Clash TUN 模式的机器上，`dns.lookup` 解析 `connectors.api.openai.com`、`files.oaiusercontent.com` 等域名会得到 `198.18.x.x`，常规 SSRF 校验会误杀。`core/webhook.mjs` 与 `core/attachments.mjs` 均仅对**合法外部域名解析出的 Fake-IP** 放行（并保持按原域名与 TLS SNI / `Host` 建连），同时依然严格拦截裸 IP 字面量（含 `https://198.18.x.x/...`）、`.local`/`.internal` 和一切私网/回环 DNS 结果。
4. **严格输出整数 JSON-RPC `error.code`**：OpenAI 的 MCP 客户端按 JSON-RPC 2.0 规范反序列化整型 `error.code`，若工具抛出的字符串错误码（如 `ENOENT`、`private_address`）直接进入 `error.code`，客户端会丢弃响应并死等超时。`core/mcp-oauth.mjs` 统一兜底为整数错误码（默认 `-32603`），并将原始字符串错误码放入 `error.data.code`。
5. **重启后连接、订阅与队列自动保留**：OAuth 客户端、Token 哈希（SHA-256）、webhook 订阅、完工补发队列与断流待回复请求均以原子写入（`0600`）持久化在 `state.json`，重启 Alma 无需重新授权或重新订阅。

---

### 升级到 0.2.x

- **在 ChatGPT 中刷新工具列表（勿断开授权）**：打开 **ChatGPT → 设置 → 插件 / 应用 → AlmaDot → 管理**，点击 **刷新（Refresh）**（**不要**断开或取消 OAuth 授权），确认全部 **24 个业务工具**（外加 ChatGPT 侧 2 个订阅管理工具）均可见且处于启用状态。
- 事件带有 `text_truncated` 时，Dot 会按 `request_id` 与 `next_offset` 调用 `dot_read_inbox` 取全指令后再执行；检查附件和上下文后再行动；执行模型及思考档位按用户指示透传。
- 订阅按过滤参数区分。客户端明确请求 `ttlMs: null` 时可获无期限订阅，省略默认 7 天，指定时长按请求处理。更新不会改变已有到期日。回调成功仅表示接收，不能证明 Dot 已完成复审。按事件 ID 和任务 ID 去重，并核对 `status`。
- **双向原图与文件传输**：入站图片/文件暂存于状态目录旁的 `attachments`（有效 30 分钟，默认单件 20 MiB、单次最多 10 件且合计不超过 50 MiB），通过 `dot_read_attachment` 向 Dot 返回 MCP `ImageContent` 原图或分块文件；出站文件通过 `alma_send_file`（支持 OpenAI `_meta["openai/fileParams"]`）经受控 HTTPS 流式下载并调用 `alma send photo/file` 无损写入指定 Alma 线程。
- `state.json` 会以明文保存待处理的正文、上下文或待补发回复，直至完成或取消，请妥善保护本地目录。
- 关闭回复流会保留待处理请求，迟到回复在来源明确时自动补发至原线程并进入上下文；来源不明时不猜测目标。CLI 可指定 `timeout_ms`，超时后应先核实执行状态再决定是否重试。Herdr 读取受终端留存范围限制。

## MCP 工具清单

| 工具名 | 只读 | 说明 |
| --- | :---: | --- |
| `dot_read_inbox` | 是 | 读取等待 Dot 回复的 Alma 用户请求（含 `request_id`、正文与精简上下文，已过滤超长 system prompt）。 |
| `dot_progress` | 否 | 在流式答案开始前，直接在正文中显示给用户看的简短进展。 |
| `dot_reply_chunk` | 否 | 分段流式输出长回复（`kind: "delta" \| "final"`），配合本地平滑微流式逐段呈现。 |
| `dot_reply` | 否 | 按精确 `request_id` 将最终回复写回对应的 Alma 对话。 |
| `dot_message_user` | 否 | 主动发消息联系用户（默认路由到 Dot 专属 DM 且 `in_context: true`，忙时自动排队，无自动弹窗打扰）。 |
| `alma_list_workspaces` | 是 | 列出本机 Herdr 工作区与当前编码会话状态。 |
| `alma_list_models` | 是 | 列出 Alma 已配置的模型提供方与可用模型。 |
| `alma_list_threads` | 是 | 列出可见 Alma 线程元数据，或按关键词跨线程搜索发现目标线程。 |
| `alma_usage_summary` | 是 | 查询本机 Alma 用量汇总（支持 `since` / `until` / `by`），不包含 ChatGPT Plus/Dot 云端额度。 |
| `alma_herdr_dispatch` | 否 | 在指定工作区/目录拉起 Herdr 编码任务（支持指定 `agent`、`model`、`effort`）并可选开启完工监听。 |
| `alma_herdr_send` | 否 | 向既有 Herdr 面板发送追问或整改指令。 |
| `alma_herdr_read` | 是 | 按行范围和关键词读取，带 snapshot 分页导出终端保留的输出。 |
| `alma_thread_dispatch` | 否 | 创建新的 Alma 线程或向既有 `thread_id` 发送提示词，并可选开启完工监听。 |
| `alma_thread_notify` | 否 | 通过 Alma 线程同步向已授权的线程写入可见通知，不是系统锁屏推送，也不触发模型回复。`no_context` 默认 `true`。 |
| `alma_thread_read` | 是 | 默认从最新消息读取，支持按消息和字符分页。 |
| `dot_read_attachment` | 是 | 按请求和附件 ID 读取图片或分块读取文件。 |
| `alma_send_file` | 否 | 把 ChatGPT 提供的文件送至明确指定的 Alma 线程。 |
| `dot_cancel_request` | 否 | 取消本地待回复请求，云端任务需要单独停止。 |
| `dot_delivery_status` | 是 | 查询待补发回复和监听状态。 |
| `dot_retry_reply` | 否 | 向原线程重试补发回复。 |
| `alma_thread_search` | 是 | 在指定线程内搜索历史。 |
| `alma_read_message` | 是 | 按线程和消息 ID 分页读取原文。 |
| `alma_cancel_watch` | 否 | 停止指定监听与后续补发，Agent 继续运行。 |
| `alma_task_status` | 是 | 查询当前已登记任务的监听状态与完工去重游标。 |

仅在希望通知进入下一轮模型上下文时，设 `no_context: false`。发送通知本身不会启动新一轮对话。

---

## 配置项说明

### 插件配置（`manifest.json`）

| 键名 | 默认值 | 说明 |
| --- | --- | --- |
| `baseUrl` | `https://dot.example.com` | 公网 HTTPS 域名（不含末尾 `/mcp`），需与 ChatGPT MCP 配置一致。 |
| `port` | `49725` | 仅监听 `127.0.0.1` 的本地端口。 |
| `replyTimeoutSec` | `0` | 设为正数可指定等待秒数，0 不限制等待时长。 |
| `pollIntervalMs` | `5000` | Herdr 状态轮询间隔（**仅当存在监听中的 Herdr 任务时启用**）。 |
| `instantAck` | `true` | 送达后在底栏显示「等待云端回复…」。关闭时显示「正在处理…」。 |
| `defaultNotifyThreadId` | `""` | `alma_thread_notify` 省略 `thread_id` 时使用的默认线程。 |
| `allowedNotifyThreadIds` | `[]` | 兼容旧设置，仅用首项作为备用目标。 |
| `quickFollowUpSeconds` | `90` | 同回合快速追问挂起秒数（`0–105`，默认 `90`），默认对所有正常流式 Dot 对话自动生效；设为 `0` 可全局关闭；支持热更新，无需重启。 |
| `quickFollowUpThreadId` | `""` | 可选的单线程过滤 ID。留空（`""`）或填 `"*"` 自动对所有正常 Dot 会话按线程独立生效；填单个合法线程 ID 则仅限定该线程；非空非法值自动 fail-closed 关闭，防止拼写错误误放宽范围。 |
| `enabled` | `true` | 是否启用本地 Provider 与完工监听器。 |

**同回合快速追问窗口（`quickFollowUpSeconds` / `quickFollowUpThreadId`）**：默认对所有正常交互式流式 Dot 会话自动启用 90 秒快速追问（无需绑定专属 DM；`quickFollowUpThreadId` 留空或 `"*"` 即生效全会话，设 `quickFollowUpSeconds: 0` 可全局关闭，填写单个合法线程 ID 可选限定单窗）。每一轮本地回复仍立即正常结束 SSE，不转圈、不锁普通聊天框；仅按线程独立挂起已送达回复的 MCP 响应最多 90 秒（最多并行保留 4 个持窗会话，满额时仅淘汰最早的空闲持窗、绝不中断正在等云端回复的活跃会话），在同一线程收到真正相邻的纯文本下一句时，沿用该线程自己的云端 `request_id` 与严格递增的 `steer_version` 通过真实 `steering_required` 交出补充，不同线程严格隔离不串话。非流式请求、带附件/图片、正文或附件截断、跨线程摘要切换、分支重生成或同线程并发请求均直接走普通 webhook；一旦已通过 `steering_required` 交出，绝不因静默、连接不确定或重启而重复补发 webhook（杜绝写操作重复执行），超时未确认时明确提示用户并安全结束本轮。

**零自动弹窗与仅 Dot 界面显示**：已彻底取消思考浮窗、`needs_input`、主动消息与订阅到期的自动弹窗；底部 Dot 状态栏与快捷控制按钮**仅在 ChatGPT Dot 会话界面显示**，切到其他模型聊天时自动彻底隐藏，不打扰日常使用。

显式指定 `thread_id` 可以通知任意有效 Alma 线程。任务通知应传来源 ID。省略时使用配置的默认目标、旧名单首项或唯一已知 Dot 线程，存在歧义时拒绝发送。长通知自动分段。重试请复用 `idempotency_key`。

### 环境变量（可选）

| 变量名 | 说明 |
| --- | --- |
| `DOT_PUBLIC_BASE_URL` | 独立运行服务时覆盖默认 `baseUrl`。 |
| `ALMA_DOT_STATE_PATH` | 自定义 `state.json` 路径（默认 `~/.config/alma-dot-plugin/state.json`）。 |
| `DOT_OAUTH_USERNAME` / `DOT_OAUTH_PASSWORD` | 首次启动前自定义初始 OAuth 用户名与密码。 |
| `ALMA_CLI` | 显式指定 `alma` CLI 或 Windows `alma.cmd` 的路径。 |

---

## 安全模型

- **仅绑定本地回环**：强制只允许 `127.0.0.1` / `::1` / `localhost`。
- **`/v1/*` 双重隔离**：本地聊天适配接口不仅要求每进程随机 Bearer Key，还会直接以 `403` 拒绝携带 `cf-connecting-ip`、`x-forwarded-for`、`x-real-ip` 等反代头的请求，纵深防误暴露。
- **零 Shell 拼接注入**：全部 `alma` CLI 调用统一走 `child_process.execFile(..., { shell: false })`；Windows 下自动解析 `alma.cmd` 内的 `[bun.exe, cli/alma]` 直接启动，不经过 `cmd.exe`。
- **凭据最小暴露**：Access/Refresh Token 仅落盘 SHA-256 哈希；`state.json` 原子写入且权限 `0600`；任务完工摘要自动脱敏 Bearer / `whsec_` / Slack Token / 常见密码字段；`~/.config/alma-dot-plugin/latency.jsonl` 仅记录白名单化的阶段耗时与 ID（绝不记录正文、回复或凭据）。
- **防自激环路**：监听器自动跳过来自 `chatgpt-dot` 提供方自身的回复事件，并按 `(task_id, round)` 去重。

---

## 已知能力边界与设计取舍

本插件坚持 **100% 官方 OpenAI OAuth 2.1 + MCP `2025-06-18` + MCP Events** 路线，主动拒绝私有接口、浏览器 Cookie 或会话令牌逆向。因此存在以下明确边界：

### OpenAI / ChatGPT 侧（涉及时仍在官方端操作）
- **官方原生交互界面**：官方 Dot 的 Activity 完整时间线、高风险授权审批卡片、浏览器实时预览与接管、云端暂停/恢复、运行中插话以及云端计划任务管理，目前均未向自定义 MCP 插件开放控制接口。
- **云端硬中断**：`dot_cancel_request` 仅取消本地等待投递与补发重试，无法强行中止云端正在执行中的 Dot 回合。
- **ChatGPT 个人额度**：`alma_usage_summary` 仅统计**本机 Alma 用量**（`scope: "local_alma_only"`），官方未提供 ChatGPT Plus / Pro 个人额度查询接口。
- **云端全量历史与协议回放**：官方 MCP 无法拉取全量 ChatGPT 个人历史会话，事件订阅使用 `cursor: null`（无协议级历史事件回放）。

### Alma 本机侧
- **PDF 入站（Alma → Dot）**：Alma 对 `openai-compatible` 插件通道不透传 PDF 原件字节，而是由 Alma 落本地附件目录并在正文替换为路径提示；图片支持完整双向原图传输（`dot_read_attachment` + `alma_send_file`），**Dot → Alma** 方向通过 `alma_send_file` 回传 PDF/文件则为完整原件。
- **系统锁屏推送**：`alma_thread_notify` 走 Alma 线程同步（在线程内可见且不触发模型回复），不直接触发手机/系统锁屏推送；需要外部强提醒请结合 Alma 通知渠道。
- **交互式 Widget**：本机 Alma 服务尚未开放线程 widget 路由，故暂不接入 `alma send widget`。
- **终端留存与跨任务排期**：`alma_herdr_read` 仅覆盖 Herdr 终端当前保留的缓冲输出；插件负责拦截同目标监听冲突并支持多目标并行，跨任务依赖排期由 Dot 在编排层自行决定。

---

## 仓库结构

```text
alma-dot-plugin/
├── manifest.json             # Alma 插件元数据、权限、Provider 与配置项定义
├── main.ts                   # 插件入口，导出 activate()
├── package.json              # 零依赖 ESM 包与测试脚本
├── core/
│   ├── plugin.mjs            # Provider 注册、仅 Dot 界面显示的状态栏与工具栏按钮、控制面板
│   ├── server.mjs            # 本地回环 HTTP 服务（/v1/*、/oauth/*、/.well-known/*、/mcp）
│   ├── mcp-oauth.mjs         # OAuth 2.1（PKCE/DCR/RFC 9207）+ MCP 2025-06-18 + MCP Events
│   ├── openai-compat.mjs     # OpenAI 兼容 SSE/JSON 桥接与断流迟到回复续接
│   ├── quick-followup.mjs    # 按线程独立映射的云端 steering_required 快速追问桥接（默认 90s 全会话生效）
│   ├── chat-attachments.mjs  # 入站图文附件提取与局部坏图降级
│   ├── chat-history.mjs      # 无损上下文切片、截断标记与收件箱分页
│   ├── chat-pending.mjs      # 待回复请求持久化与重启恢复队列
│   ├── attachments.mjs       # 沙箱附件暂存、MCP ImageContent 读取与受控 HTTPS 文件回传
│   ├── origin.mjs            # 聊天请求与来源 Alma 线程关联
│   ├── thread-page.mjs       # 线程分页、按消息 ID 回读与重启后状态复核
│   ├── webhook.mjs           # Standard Webhooks HMAC-SHA256 签名、SSRF/Fake-IP 校验与重试
│   ├── alma-cli.mjs          # 零 Shell 拼接的 Alma/Herdr CLI 解析与调度工具集
│   ├── watcher.mjs           # 持久化完工监听器、补发 outbox 队列与异常指数退避告警
│   ├── telemetry.mjs         # 无敏感信息 JSONL 阶段耗时埋点
│   └── state.mjs             # 串行原子写入（0600）状态持久化
└── test/
    ├── all.test.mjs          # OAuth、MCP、遥测、通知、混合图文与整数错误码综合测试
    ├── chat.test.mjs         # 长指令分页、断流/重启补发与取消语义测试
    ├── cli.test.mjs          # CLI 分页、长通知分段、搜索、超时与 Herdr 日志导出测试
    ├── events.test.mjs       # ttlMs 生命周期、过滤隔离、密钥轮换宽限期与 410 竞态测试
    ├── files.test.mjs        # 附件暂存、SSRF/Fake-IP 下载、IncomingMessage 适配与过期清理测试
    └── jobs.test.mjs         # 持久化 outbox、快任务预登记缓冲、故障退避与重启恢复测试
```

---

## 运行自动化测试

```bash
npm test
```

内置全离线自动化测试（10 个测试文件：`all`、`chat`、`cli`、`events`、`files`、`jobs`、`quick-followup`、`v040`、`v043-butler`、`v043-protocol`），零外部依赖，覆盖 OAuth 2.1 持久化与 PKCE/DCR/RFC 9207/CSP、MCP Events `ttlMs` 与密钥轮换、JSON-RPC 整数错误码、标准 Webhook HMAC 验签 / Fake-IP / SSRF / 410 自动摘除、双向图片与文件暂存及原生 HTTPS 下载、长指令/日志分页、断流与重启续接、长通知分段与幂等、线程发现与本地用量汇总、持久化完工 outbox 重试、插件完整激活/释放生命周期，以及同回合 `steering_required` 快速追问桥接。未启用或旁路条件下，ChatGPT Dot 事件继续使用普通 webhook 投递路径。


---

## 常见问题排查

- **升级后 Dot 仍只看得到旧版工具数量**：打开 **ChatGPT → 设置 → 插件 / 应用 → AlmaDot → 管理**，点 **刷新（Refresh）**（不要断开 OAuth 授权），确认 24 个业务工具全部显示且已启用。
- **Alma 回复提示 Dot 尚未订阅 `dot.event`**：确认 ChatGPT 中已连接 `AlmaDot`，并让 Dot 订阅 `dot.event`；可在 Alma 状态栏或命令 `ChatGPT Dot: Show status` 中查看当前活跃订阅覆盖与到期时间。
- **秒返「推送唤醒事件失败」**：检查公网隧道是否在线、`https://<你的域名>/.well-known/oauth-protected-resource` 是否返回 `200`，以及本机能否访问 `https://connectors.api.openai.com`；若订阅已被 OpenAI 返回 `410 Gone`，在 Dot 里重新订阅一次即可。
- **ChatGPT 创建自定义 MCP 时报错**：确认入口为**标准 443 端口**的有效 HTTPS 证书，且 `/.well-known/oauth-protected-resource` 与 `/.well-known/oauth-authorization-server` 均返回 `200`。

---

## License

[MIT](./LICENSE)

[![Powered by Alma](https://alma.now/badge.svg)](https://alma.now)
