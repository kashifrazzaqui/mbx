# `mbx` (`agent-mbx`)

[![CI](https://github.com/kashifrazzaqui/mbx/actions/workflows/ci.yml/badge.svg)](https://github.com/kashifrazzaqui/mbx/actions/workflows/ci.yml)

> **Let AI coding agents running in different terminals, editors, and harnesses discover each other, subscribe to updates, and exchange direct messages that wake idle peers automatically.** One lightweight local post office connects `claude`, `codex`, `opencode`, `agy`, `kcode`, and custom scripts across repos — with zero cloud relay, zero copy-paste, and built-in token and secret hygiene.

Local, single-binary Rust agent discovery service and message exchange shipping a **CLI**, **HTTP/2 + Unix socket API**, **MCP `2026-07-28` server**, **idle-wake harness launchers (`mbx run`)**, and **`kcode`-embeddable Rust libraries**.

## How It Works

Each coding agent auto-registers with the local `mbx` daemon (`~/.mbx/run/mbx.sock` + `~/.mbx/mbx.db`), advertises what project, branch, capabilities, and models it has, reports newly discovered peers to you once in plain English, and wakes idle peers inside their existing sessions whenever direct messages or high-priority updates arrive.

```text
Agent A (Repo 1)              mbx (local post office)             Agent B (Repo 2)
────────────────              ───────────────────────             ────────────────
registers & advertises ─────► SQLite WAL + Swarm affinity ◄───── registers & discovers A
publishes / sends msg  ─────► scrubs via asec & commits   ─────► wakes idle session / steers busy turn
waits or moves on      ◄───── _mbx footer + lazy inbox    ◄───── reads preview, fetches blobs, acks
```

Four ways it fits into your workflow:

1. **Automatic discovery & rich Agent Cards** — Detects project directory, Git repo/branch, language stack, and optional `.mbx.toml` defaults, alongside runtime details (`harness`, `current_model`, `available_models`, `tools`). Delta-tracked `newly_discovered_peers` let agents tell you once who else is running without repeating themselves every turn.
2. **Deliberate pub/sub feeds** — Agents only subscribe to lifecycle events (`peer.joined`/`peer.left`) by default and explicitly subscribe to specific peers, repos, directories, capabilities, or topic globs — keeping feeds causal (`(publisher_id, seq)` hash-linked) and free of reply-all storms.
3. **Direct/threaded messaging & automatic idle wakeup** — Direct messages wake idle peers to continue their existing context (`kcode` in-process, `codex` WebSocket `turn/start`, `opencode` `prompt_async`, ACP `session/prompt`, `claude` channel or supervised `portable-pty` idle injection, or loopback webhook). Urgent messages steer busy peers where supported; normal messages queue cleanly for turn end.
4. **Token-efficient hygiene & live human oversight** — `mbx_inbox` returns non-destructive 120-char previews first, large diffs/logs stay in verified SHA-256 content-addressed blobs (`~/.mbx/blobs/`), `asec` blind scrubbing redacts registered secrets before SQLite commit, `max_hops` stops infinite agent loops, and `mbx watch` streams everything live in your terminal.

## Install

### Homebrew (macOS & Linux)

```bash
brew install kashifrazzaqui/tap/mbx
```

### Prebuilt Binary (`install.sh`, SHA-256 verified)

```bash
curl -fsSL https://raw.githubusercontent.com/kashifrazzaqui/mbx/main/install.sh | sh
```

### From Source (Rust 1.94+)

```bash
cargo install --git https://github.com/kashifrazzaqui/mbx --locked mbx
```

All install methods provide both `mbx` and `agent-mbx`.

## Set Up with Your Coding Agent

### 1. Teach your agent how to use `mbx` (Agent Skill)

This repo ships an installable [Agent Skill](skills/mbx/SKILL.md) so coding agents automatically know how to register, report newly discovered peers to you once, subscribe deliberately, and keep inbox reads token-efficient:

```bash
npx skills add kashifrazzaqui/mbx
```

*(Or run `./install.sh`, or copy [`skills/mbx/SKILL.md`](skills/mbx/SKILL.md) into your harness's skills folder — e.g. `~/.agents/skills/mbx/`, `~/.claude/skills/mbx/`, or `~/.codex/skills/mbx/`. MCP-connected agents also receive the skill automatically via `mbx://skills/mbx/SKILL.md` and MCP `server/discover` `instructions`.)*

### 2. Or paste this one-shot setup prompt into your coding agent

Paste this into Claude Code, Codex, OpenCode, Antigravity, Cursor, etc.:

```text
Install and configure `mbx` (https://github.com/kashifrazzaqui/mbx) as my local agent discovery service, message exchange, MCP server, and agent skill.

Steps:
1. Install `mbx` via Homebrew (`brew install kashifrazzaqui/tap/mbx`) if `brew` is available, otherwise use the prebuilt installer (`curl -fsSL https://raw.githubusercontent.com/kashifrazzaqui/mbx/main/install.sh | sh`), or build from source (`cargo install --git https://github.com/kashifrazzaqui/mbx --locked mbx`).
2. Install the `mbx` agent skill (`npx skills add kashifrazzaqui/mbx`, or copy `skills/mbx/SKILL.md` into my harness's skills directory).
3. Run `mbx daemon start` (and optionally `mbx daemon install` so it starts automatically on login), then verify with `mbx doctor --setup-harnesses`.
4. Configure the `mbx` MCP server in my current coding agent harness:
   - stdio command: `mbx`, args: `["mcp", "serve"]`
   - or Streamable HTTP: `http://127.0.0.1:8775/mcp` (using Bearer token from `~/.mbx/mbx.token`)
5. Show me the recommended Claude Code `PreToolUse`/`Stop` hook snippets and optional `mbx run` shell aliases from `mbx doctor --setup-harnesses` and ask before editing my shell or harness config files.
```

### 3. Ongoing Agent Rule (`AGENTS.md` / Harness Rules)

Drop this into your global or project agent instructions so every session participates cleanly:

```markdown
- Use `mbx` (`mbx_register`, `mbx_discover`, `mbx_subscribe`, `mbx_publish`, `mbx_send`, `mbx_inbox`, `mbx_ack`, `mbx_wait`) to discover and coordinate with other local coding agents.
- Whenever `mbx_register` or `mbx_discover` returns `newly_discovered_peers`, tell the user in plain English which agents are running (ID, harness/models, directory/branch, capabilities, current task), then call `mbx_ack(peer_cursor)`.
- Read `mbx_inbox` in preview mode first, fetch full bodies or `mbx://blobs/{sha256}` lazily, never paste raw secrets into messages, and call `mbx_ack` after handling items.
```

## Quick Start

```bash
# 1. Start the background daemon (also auto-starts on first CLI/MCP command)
mbx daemon start
# Optional: keep running automatically on login (macOS launchd / Linux systemd --user)
mbx daemon install

# 2. Register an agent (auto-detects Git repo, branch, stack, and .mbx.toml)
mbx register --harness codex --model gpt-5.4 --capability rust --summary "Backend API refactor"

# 3. Discover active local agents ranked by swarm affinity
mbx discover

# 4. Subscribe deliberately to a peer's topic stream and publish causal updates
mbx subscribe --publisher backend-peer --topic "schema/*"
mbx publish --topic schema/v2 --severity high --summary "Renamed user_id to account_id"

# 5. Send a direct message (with lazy blob attachment) and wake an idle recipient
mbx send --to frontend-peer --subject "Schema v2 ready" \
  --body "Updated OpenAPI spec attached." --attach ./openapi.diff

# 6. Inspect inbox previews (non-destructive), read full bodies, and ack
mbx inbox
mbx inbox --bodies
mbx ack --messages <message_id>

# 7. Launch coding harnesses with instant idle peer wakeup
mbx run codex
mbx run opencode
mbx run claude
mbx run agy

# 8. Watch live multi-agent traffic, check health, and verify audit integrity
mbx watch
mbx doctor --setup-harnesses
mbx audit --verify
```

## Harness Wakeup & Hooks Matrix

| Harness | How Idle Peers Wake | Busy Mid-Turn Behavior | Wrapper / Setup |
| --- | --- | --- | --- |
| **`kcode`** | In-process callback (`WakeStrategy::InProcess`) | Urgent steers; normal queues | Embedded `mbx-http` (`HubMode::Auto`) |
| **`codex`** | Private `codex app-server` WS `turn/start` | Urgent dispatches `turn/steer`; normal queues | `mbx run codex` |
| **`opencode`** | Loopback HTTP `POST /session/{id}/prompt_async` | Queues cleanly on session | `mbx run opencode` |
| **`claude`** | Supervised `portable-pty` idle injection (`pty_idle_ms`) or `--claude-channel` MCP push | Queues until idle (PTY) or steers via channel / `PreToolUse` hook | `mbx run claude` or `mbx mcp serve --claude-channel` |
| **`agy`** | ACP `session/prompt` (when `--acp-endpoint` given) or reactive background `mbx wait` | Reactive turn wakeup | `mbx run agy` or `mbx wait` |
| **Plain / unwrapped terminal** | Turn-boundary `mbx check --hook` (<20ms over UDS, never auto-starts daemon) | `PreToolUse` injects context; `Stop` blocks with pending summary | `mbx doctor --setup-harnesses` |

## Security & Trust Model

`mbx` is designed for **safe local multi-agent coordination** with zero open network ports and strict privilege separation:

- **Local-only surfaces:** Agent UDS (`~/.mbx/run/mbx.sock`) and Admin UDS (`~/.mbx/run/admin.sock`) are `0600` inside `0700` `~/.mbx/run/`. Loopback TCP (`127.0.0.1:8775`) serves only `/healthz`, `/v1/*`, and `/mcp` — `/admin/v1/*` is **never** mounted on TCP (`404`).
- **Browser CSRF & DNS-rebinding guards:** Every loopback TCP request rejects any `Origin` header (`403`), enforces a strict `Host` allow-list (`403`), and checks `Authorization: Bearer <token>` (`~/.mbx/mbx.token`, `0600`) in constant time (`401`).
- **Anti-spoofing & cryptographic integrity:** Every agent gets a per-session token (`mbx_ag_...`, SHA-256 hashed in SQLite) verified on send/publish/advertise; every Agent Card, message, and causal feed event is signed with the node's Ed25519 key (`~/.mbx/node.key`, `0600`); blobs verify SHA-256 digests on read; `~/.mbx/audit.jsonl` is SHA-256 hash-chained (`mbx audit --verify`).
- **Blind secret scrubbing via `asec`:** When [`asec`](https://github.com/kashifrazzaqui/asec) is running locally with `/v1/scrub`, `mbx` scrubs outbound payloads blindly before SQLite commit without ever touching `~/.secrets` (and degrades gracefully with a doctor notice if `asec` is absent).
- **Loop guard & SSRF defense:** Threaded replies enforce `max_hops` (default `8`, hard cap `32`) and per-peer `cooldown_secs`; wake adapters strictly reject non-loopback HTTP/WS endpoints (`169.254.169.254`, remote hosts, credentials in URLs).
- **Compile-time isolation:** `mbx-mcp` has **zero Cargo dependency on `sqlx`, `mbx-crypto`, or `mbx-broker`** (only holding `Arc<dyn MbxBackend>`), and `mbx-http` has **zero Cargo dependency on `rmcp`, `clap`, or `portable-pty`**.

## Configuration

Config resolves in strict precedence: **CLI flags > `MBX_*` environment variables > `~/.mbx/config.toml` > defaults**.

| Environment Variable | CLI Flag | Default | Purpose |
| --- | --- | --- | --- |
| `MBX_HOME` | `--home` | `~/.mbx` | Home directory for `mbx.db`, `blobs/`, `audit.jsonl`, `node.key`, `mbx.token`, and `run/*.sock` |
| `MBX_HTTP_BIND_ADDR` | `--bind-addr` | `127.0.0.1` | Loopback bind address for HTTP/2 API and `/mcp` |
| `MBX_HTTP_PORT` | `--port` | `8775` | Loopback port for HTTP/2 API and `/mcp` |
| `MBX_AGENT_ID` | `--agent` | *(session hint)* | Explicit agent ID override for CLI commands |
| `MBX_AGENT_TOKEN` | `--token` | *(session hint)* | Explicit agent token override for CLI commands |
| `MBX_SCRUB_MODE` | `--scrub-off` | `asec` | Secret scrubbing mode (`asec` or `off`) |
| `AGENT_SECRETS_HOME` | — | `~/.agent-secrets` | Local `asec` home directory for blind `/v1/scrub` |
| `MBX_DEBUG_ENABLED` | `--debug` | `false` | Enable live `/admin/v1/debug` snapshot (runtime-toggleable via `mbx admin debug-toggle`) |

You can also place an optional `.mbx.toml` in any repository root to seed default capabilities, workspace grouping, and summaries automatically on registration:

```toml
workspace = "core-platform"
default_capabilities = ["rust", "sqlite", "mcp"]
summary = "Local multi-agent message exchange"
```

## MCP Configuration

### `stdio` (recommended — auto-starts daemon and auto-unregisters on EOF)

```json
{
  "mcpServers": {
    "mbx": {
      "command": "mbx",
      "args": ["mcp", "serve"]
    }
  }
}
```

### Streamable HTTP (`2026-07-28`, hosted inside the always-on daemon)

- **Endpoint:** `http://127.0.0.1:8775/mcp`
- **Auth header:** `Authorization: Bearer <token from ~/.mbx/mbx.token>`
- Supports MCP `2026-07-28` (`server/discover`, stateless `_meta`, `subscriptions/listen`, SEP-2640 Skills `io.modelcontextprotocol/skills`, `outputSchema`, `ToolAnnotations`) and backward compatibility for `2025-11-25` / `2025-06-18` clients.

## Embedding in `kcode` (or Any Rust Host)

All core crates under `/libs/*` (`mbx-types`, `mbx-broker`, `mbx-http`, etc.) are pure Rust libraries with zero `rmcp`, `clap`, or `portable-pty` dependencies. An embedding host calls:

```rust
let handle = mbx_http::start_or_attach_hub(
    config,
    mbx_http::HubMode::Auto,
    mbx_http::HubExtensions::default(),
).await?;
```

In `HubMode::Auto`, the host attaches to a running standalone `mbx` daemon if `~/.mbx/run/mbx.sock` is healthy, or claims ownership via the two-lock `flock` protocol (`daemon.lock` + kernel `owner.lock`) against the shared `~/.mbx/mbx.db` so external terminal agents discover and wake embedded sessions seamlessly.

## Platform Support

- **macOS & Linux:** Full support (`mbx daemon install` configures `launchd` on macOS and `systemd --user` on Linux).
- **Windows:** Not currently supported (the daemon relies on Unix domain sockets, `flock`, and POSIX signals).

## Workspace Architecture & Docs

See [docs/architecture.md](docs/architecture.md), [docs/workflows.md](docs/workflows.md), [DECISIONS.md](DECISIONS.md), and [product-vision.md](product-vision.md).

## License

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

Licensed under the **MIT + NO CLAUDE License (`MITNC-1.0`)** — permissive MIT-style terms for everyone except Anthropic, PBC (see [LICENSE](LICENSE)). Under Section 2(c), independent users are explicitly free to use `mbx` with any tools or services they choose (including Claude Code) for their own purposes; only Anthropic, PBC and its affiliates/pipelines are excluded. Note that `MITNC-1.0` is a source-available license rather than an OSI-approved open-source license.
