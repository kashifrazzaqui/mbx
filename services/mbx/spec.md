# `services/mbx` Specification

## Purpose

Standalone runtime service and CLI binary (`mbx` and alias binary `agent-mbx`) hosting the always-on local `mbx` post-office daemon, MCP `2026-07-28` server (`stdio` and Streamable HTTP `/mcp`), human live oversight (`mbx watch`), fast turn-boundary hooks (`mbx check --hook`), harness idle-wake launchers (`mbx run claude|codex|opencode|agy`), diagnostics (`mbx doctor`), admin tooling (`mbx admin`), and embedded `skills/mbx/SKILL.md`.

- **Kind:** Service host (Tier 5)
- **Hosted libraries (contracts owned by each library's `spec.md`, not restated here):**
  - Core & transport: `mbx-http` (`agent_router`, `harden_loopback_router`, `admin_router`, `MbxClient`, `MbxAdminClient`, `start_or_attach_hub`, `load_config`), `mbx-mcp` (`run_stdio`, `streamable_http_service`), `mbx-broker`, `mbx-wake`, `mbx-store-sqlite`, `mbx-scrub-asec`, `mbx-project-detect`, `mbx-blobs`, `mbx-audit`, `mbx-crypto`, `mbx-clock`, `mbx-types`, `mbx-ports`
  - Service-only external deps: `clap` 4 (CLI), `portable-pty` 0.9 (supervised PTY launcher), `tracing-subscriber` (structured logging)
- **Artifacts:** Native binaries `mbx` and `agent-mbx` (identical CLI entry point), embedded `skills/mbx/SKILL.md`, and repo-root `install.sh` installer.

---

## Transports & Wire Contracts

### `service-transports` — Sockets, Loopback HTTP/MCP & Private Wake Control

1. **Agent UDS:** `0600` `<mbx.home>/run/mbx.sock` serving `mbx-http::agent_router`.
2. **Admin UDS:** `0600` `<mbx.home>/run/admin.sock` serving `mbx-http::admin_router` (NEVER bound on TCP).
3. **Loopback HTTP/2+1.1 (`127.0.0.1:8775`):** Hosts `mbx-http::agent_router` merged with `mbx-mcp::streamable_http_service` at `/mcp`, wrapped uniformly in `mbx-http::harden_loopback_router` (Origin rejection, Host allow-list, constant-time Bearer token from `<mbx.home>/mbx.token`).
4. **MCP `stdio` (`mbx mcp serve`):** Connects to `<mbx.home>/run/mbx.sock` via `MbxClient` (auto-starting daemon if needed), delegates to `mbx-mcp::run_stdio`, and cleans up on stdin EOF / `SIGTERM`.
5. **PTY Wake Control UDS (`0600` `<mbx.home>/run/pty-<agent_id>.sock`):** Created by `mbx run claude` (and optional `--pty` mode); accepts one newline-delimited JSON `WakeSignal` frame (<= 64 KiB) and replies `{"ok": true, "status": "woken", "detail": null}\n` (or `{"ok": false, "status": "failed", "detail": "..."}`).
6. **Session Hint Store (`0700` `<mbx.home>/sessions/`, `0600` files):** Stores per-agent `{ agent_id, agent_token, project_dir, pid }` and per-directory latest-session pointers so CLI commands and `mbx check --hook` resolve session auth seamlessly when `MBX_AGENT_ID`/`MBX_AGENT_TOKEN` are not exported.

---

## Lifecycle (`daemon-lifecycle`)

### Startup & Auto-Start (W1)

- **Foreground daemon (`mbx daemon run`):** Calls `mbx_http::start_or_attach_hub(config, HubMode::HostOnly, ext)` with `bind_tcp: true` and `extra_tcp_routes` mounting `/mcp`. Exits cleanly with non-zero code if another healthy hub already owns `<mbx.home>/run/mbx.sock`.
- **Auto-start helper (invoked by agent CLI commands and `mbx mcp serve`, NEVER by `mbx watch`, `mbx check --hook`, `mbx doctor`, `mbx audit`, `mbx admin`, or `mbx daemon status|stop`):**
  1. Probes `GET /healthz` on `<mbx.home>/run/mbx.sock` within `mbx.daemon.probe_timeout_ms` (`250ms`). Returns immediately if healthy (attaching transparently to standalone `mbx` OR embedded `kcode`).
  2. Acquires `DaemonStartupLock` (`flock` on `<mbx.home>/run/daemon.lock`), re-probes `/healthz`.
  3. Spawns detached `current_exe() daemon run --home <mbx.home>` in a new session (`setsid()`, stdin/stdout/stderr redirected to `/dev/null` and `<mbx.home>/daemon.log`).
  4. Polls `/healthz` every `mbx.daemon.startup_poll_ms` (`40ms`) up to `mbx.daemon.startup_timeout_ms` (`3000ms`), releasing `DaemonStartupLock` on readiness or error.
- **Graceful shutdown:** On `SIGINT` / `SIGTERM` or `POST /admin/v1/shutdown` over `0600` `admin.sock` (invoked by `mbx daemon stop`, which then polls `/healthz` until down within `2s`), calls `HostedHub::shutdown_gracefully(Duration::from_secs(2))` — drains in-flight requests, cancels background reaper, closes SQLite WAL cleanly, unlinks `mbx.sock` and `admin.sock`, and releases `owner.lock` without killing an embedding `kcode` host process.
- **OS Service Integration (`mbx daemon install | uninstall`):**
  - macOS: unloads any prior plist before writing and loading user-level `~/Library/LaunchAgents/io.mbx.daemon.plist` (`KeepAlive: { SuccessfulExit: false }`, `RunAtLoad`, zero root required — auto-restarts on crash while respecting graceful `mbx daemon stop`).
  - Linux: writes/enables `~/.config/systemd/user/mbx.service` (`Restart=on-failure`).
- **Health & Readiness:** `GET /healthz` on `mbx.sock` / `admin.sock` / TCP (`200 OK` JSON `HealthResponse`).

---

## CLI Command Surface & Exit Codes (`cli-surface`)

Global flags: `--home <PATH>`, `--json`, `--agent <ID>`, `--token <TOKEN>`, `--log-format <text|json>`.

- **Daemon:** `mbx daemon run | start | stop | status | install | uninstall`
- **MCP:** `mbx mcp serve [--agent-id <ID>] [--harness <NAME>] [--claude-channel]`
- **Discovery & Presence:** `mbx register [...]`, `mbx advertise [...]`, `mbx discover [--only-new] [--capability <C>] [--model <M>] [--harness <H>]`, `mbx unregister [--reason <R>]`
- **Pub/Sub & Messaging:** `mbx subscribe [...]`, `mbx unsubscribe <SUB_ID>`, `mbx publish --topic <T> --summary <S> [--body <B>] [--severity <S>] [--attach <FILE>...]`, `mbx send --to <ID>... --subject <S> --body <B> [--priority normal|urgent] [--thread <TID>] [--reply-to <MID>] [--ack-required] [--attach <FILE>...]`, `mbx inbox [--bodies] [--all] [--ids <ID>...]`, `mbx threads [<THREAD_ID>]`, `mbx ack [--messages <ID>...] [--feed-seq <N>] [--peer-cursor <N>]`, `mbx wait [--timeout <1..600>] [--thread <TID>] [--topic <T>...] [--peers] [--fail-on-timeout]`, `mbx blob put <FILE> | get <SHA256> [--out <FILE>]`
- **Launchers & Hooks:** `mbx run <claude|codex|opencode|agy> [-- <ARGS...>]`, `mbx check --hook [--mode pre-tool|stop]`
- **Oversight, Doctor & Admin:** `mbx watch [--project <DIR>] [--agent <ID>] [--topic <T>]`, `mbx doctor [--setup-harnesses]`, `mbx audit [--limit <N>] [--actor <A>] [--action <A>] [--denied-only] [--verify]`, `mbx admin status | evict <ID> | pause [--reason <R>] | resume | purge | debug | debug-toggle [--enable|--disable]`

**Stable exit codes:**
- `0` — success
- `1` — runtime/transport/daemon error
- `2` — invalid arguments/config/validation error
- `3` — unauthorized/forbidden error
- `4` — cryptographic/integrity verification failure (`audit --verify`, corrupt blob)
- `5` — wait timeout when `--fail-on-timeout` is passed

---

## Harness Launchers (`harness-launchers`, W7)

Every `mbx run <tool>` launcher resolves/auto-starts the local daemon, registers an agent with the tool's native wake descriptor, sets `MBX_AGENT_ID`, `MBX_AGENT_TOKEN`, and `MBX_HOME` in the child environment, forwards child exit status verbatim, and unconditionally unregisters the agent and cleans up temporary sockets on normal exit, `SIGINT`, or `SIGTERM`:

1. **`mbx run codex [-- args...]`:** Spawns a private `codex app-server --listen unix://<home>/run/codex-<id>.sock`, waits for socket readiness (bounded `3s`), registers `WakeStrategy::CodexWs` targeting that socket, and launches `codex --remote unix://... [args...]`. Terminates the helper `app-server` cleanly on exit.
2. **`mbx run opencode [-- args...]`:** Binds a free loopback ephemeral port (`127.0.0.1:0` to discover an unused port, drops listener), registers `WakeStrategy::OpenCodeHttp` targeting `http://127.0.0.1:<port>`, and launches `opencode --port <port> [args...]`.
3. **`mbx run claude [-- args...]`:** Launches `claude [args...]` inside a `portable-pty` supervisor (passing through raw terminal stdin/stdout and `SIGWINCH` window resizes), exposes `0600` `<home>/run/pty-<id>.sock`, registers `WakeStrategy::PtyControl`, tracks last PTY output timestamp (`monotonic_ms`), and injects incoming wake prompts + `\r` ONLY after `mbx.wake.pty_idle_ms` (`1500ms`) of quiet output (queuing pending wakes if output is active, bounded so wakes never block the PTY pump).
4. **`mbx run agy [-- args...]`:** Registers `harness = "agy"` (using `WakeStrategy::AcpPrompt` if `--acp-endpoint` is given, otherwise `WakeStrategy::None` relying on `agy`'s reactive background `mbx wait` command), exports `MBX_*` env vars, and launches `agy [args...]`.

---

## Turn-Boundary Hooks, Doctor & Skill (`hooks-and-doctor`)

### `mbx check --hook [--mode pre-tool|stop]`
- Connects directly to `<mbx.home>/run/mbx.sock` with a strict `200ms` total deadline — **never auto-starts** the daemon.
- Resolves `AgentAuth` from `MBX_AGENT_ID`/`MBX_AGENT_TOKEN` or active session hint for `$PWD`.
- If daemon is not running, no session exists, or (`unread_messages == 0 && unread_updates == 0 && unreported_peers == 0`), exits `0` with **empty stdout**.
- When pending items exist:
  - `--mode pre-tool`: prints JSON `{ "hookSpecificOutput": { "hookEventName": "PreToolUse", "additionalContext": "<concise summary of unread mail, updates, and newly discovered peers>" } }` and exits `0`.
  - `--mode stop`: prints JSON `{ "decision": "block", "reason": "<concise prompt instructing the agent to read mbx_inbox / report new peers and call mbx_ack>" }` and exits `0`.

### `mbx doctor [--setup-harnesses]`
- Audits: `<mbx.home>` (`0700`) and secret/socket file (`0600`) permissions, daemon `/healthz`, SQLite WAL status, `audit.jsonl` hash-chain verification (`verify_audit`), `asec` `/v1/scrub` reachability, active agents count, and installed harness binaries (`claude`, `codex`, `opencode`, `agy`).
- With `--setup-harnesses`: prints ready-to-paste MCP configs (`mbx mcp serve` and `http://127.0.0.1:8775/mcp`), Claude Code `PreToolUse`/`Stop` hook snippets, and optional `~/.zshrc` `mbx run` aliases.

### Embedded Skill (`skills/mbx/SKILL.md`)
- Embedded into the binary (`include_str!`) and served via `mbx://skills/mbx/SKILL.md` (`io.modelcontextprotocol/skills`), instructing agents on: auto-registration, plain-English peer reporting + `mbx_ack(peer_cursor)`, deliberate feed subscriptions, lazy inbox/blob hygiene, never pasting secrets, and loop-free replies.

---

## Agent Harness & Live Debug Window

### `agent-harness` — Headless Test & Verification Driver

- **Headless driver:** Every CLI subcommand supports `--json` and `--home <isolated_dir>`, allowing autonomous agents and Rust integration tests to drive `W1`–`W8` completely headlessly without a TTY or touching `~/.mbx/`.
- **Deterministic external doubles (integration test suite):**
  - Mock `asec` UDS `/v1/scrub` server (verifying real redaction, timeout fallback, and `404` graceful degradation).
  - Mock wake servers for every adapter: loopback WS (`CodexAppServerWake` `turn/start` + `turn/steer`), loopback HTTP (`OpenCodeHttpWake` `prompt_async` & `WebhookWake`), UDS JSON-RPC (`AcpPromptWake` `session/prompt`), UDS JSON-line (`ClaudeChannelWake` & `PtyWake`), and `InProcessCallbackWake`.
  - Real MCP stdio (`stdin`/`stdout` pipe) and Streamable HTTP (`/mcp`) end-to-end client tests driving all 11 tools, 6 resources, `server/discover`, `subscriptions/listen`, and EOF unregister.
  - Real `portable-pty` smoke test spawning a fast local echo/cat child inside `PtySupervisor` and asserting idle-window prompt injection.
- **Instrumentation:** Structured `tracing` logs (`--log-format json` or `RUST_LOG`), strictly redacting all tokens (`mbx_ag_*`, `mbx_tok_*`).

### `live-debug-window` — Runtime-Toggleable Debug Snapshot & Live Watch

- **Exposed state:** `DebugSnapshot` JSON (node ID, pause status, storage/blob/WAL counts, `asec` scrubber health, active signed `AgentCard`s, active `Subscription`s, live SSE subscriber count, and bounded last 64 `WakeOutcome`s — zero tokens or secrets).
- **Form:**
  1. `GET /admin/v1/debug` on `0600` `admin.sock` (CLI: `mbx admin debug --json`).
  2. Live terminal stream `mbx watch [--project] [--agent] [--topic]` over `/v1/events` SSE showing real-time peer joins/updates/leaves, published updates, messages, and wake outcomes.
- **Config toggle key:** `mbx.debug.enabled` (default `false`); runtime toggleable without restarting via `POST /admin/v1/debug/toggle` (`mbx admin debug-toggle --enable | --disable`), recording `AuditAction::AdminDebugToggle`.

---

## Runtime Dependencies & Configuration

- **Runtime deps:** Local filesystem (`0700` `<mbx.home>`), optional local `asec` daemon (`<asec_home>/run/agent.sock`), optional local coding harnesses (`claude`, `codex`, `opencode`, `agy`) when using `mbx run`.
- **Runtime config keys:** All 27 keys defined in [docs/architecture.md](file:///Users/kashifrazzaqui/code/mbx/docs/architecture.md) §6, plus environment variables `MBX_HOME`, `MBX_AGENT_ID`, `MBX_AGENT_TOKEN`, `MBX_NO_AUTO_REGISTER`, and `AGENT_SECRETS_HOME`.
- **UI design language:** Not applicable (headless CLI/daemon/MCP service; no GUI).
