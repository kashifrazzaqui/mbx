# `services/mbx` Architecture

## Process Composition

- `src/bin/mbx.rs` and `src/bin/agent-mbx.rs` — thin binary entry points delegating immediately to `mbx::cli::run()`.
- `src/lib.rs` — exposes `cli`, `daemon`, `session`, `launcher`, `hooks`, `doctor`, `watch`, and `SKILL_MD` (`include_str!("../../../skills/mbx/SKILL.md")`) so integration tests can invoke helpers cleanly alongside spawning the compiled binary.
- `src/cli.rs` — `clap` v4 command tree, global flags, JSON/plain formatting, and exit-code mapping (`0..=5`).
- `src/daemon.rs` — `daemon run` (`start_or_attach_hub` with `HostOnly`, `bind_tcp: true`, and `extra_tcp_routes` mounting `mbx_mcp::streamable_http_service` at `/mcp`), `ensure_daemon_running` (`DaemonStartupLock` + detached `setsid` spawn + bounded `/healthz` poll), `daemon stop` (`POST /admin/v1/shutdown` over `admin.sock` + bounded wait until socket closes), and `launchd`/`systemd --user` installer templates.
- `src/session.rs` — `0700` `<mbx.home>/sessions/` atomic `0600` credential hint store keyed by `agent_id` and `sha256_16(project_dir)` for seamless CLI and `mbx check --hook` resolution.
- `src/launcher/` — `mod.rs`, `codex.rs`, `opencode.rs`, `claude_pty.rs` (`portable-pty` supervisor + `0600` UDS JSON-line wake server + idle timer), `agy.rs`.
- `src/hooks.rs` — `<20ms` `mbx check --hook` fast path (`PreToolUse` / `Stop` JSON formatter, zero auto-start).
- `src/watch.rs` — `mbx watch` live SSE consumer with clean terminal formatting and `--json` NDJSON mode.
- `src/doctor.rs` — permission/WAL/audit/asec/harness health checker and `--setup-harnesses` snippet generator.

## Concurrency Model

- Single multi-threaded Tokio runtime (`#[tokio::main]`) for `mbx daemon run`, `mbx mcp serve`, `mbx watch`, and `mbx run`.
- `mbx run claude` PTY supervisor runs:
  1. Blocking reader/writer threads (required by `portable-pty` synchronous `Read`/`Write` handles) communicating with Tokio via bounded `mpsc` channels (`cap 64`) and an `AtomicU64` recording `last_output_monotonic_ms`.
  2. Tokio UDS listener on `<home>/run/pty-<id>.sock` accepting newline-JSON wake frames and enqueuing prompts to an injector task that waits until `(now_ms - last_output_ms) >= pty_idle_ms` (bounded by a `10s` wait cap before failing explicitly so no wake hangs forever).
  3. Signal handler (`SIGINT`/`SIGTERM`/`SIGWINCH`) forwarding terminal resizes to `pty.resize()` and ensuring guaranteed unregister + socket unlink on exit.

## Deployment Artifact Type

- Single static-linked native Rust binary (installed as `mbx` and symlink/copy `agent-mbx`) plus `skills/mbx/SKILL.md` and `install.sh` (zero runtime interpreter, zero Docker, zero root).

## Harness & Live Debug-Window Wiring

- **Agent harness:** Every CLI command emits deterministic `--json` output and honors `--home <tmp>`; Cargo integration tests under `services/mbx/tests/` spawn the real binary and real in-process `HubHandle` against temporary `MBX_HOME` directories and local mock wake/asec servers.
- **Live debug window:** `mbx.debug.enabled` seeds `MbxBroker`'s `AtomicBool` (default `false`); `POST /admin/v1/debug/toggle` toggles it live over `0600` `admin.sock`, and `GET /admin/v1/debug` (`mbx admin debug`) exposes `DebugSnapshot` without restarting the daemon.

## Hosting Tradeoffs

- **Mounting `/mcp` via `mbx-http`'s `extra_tcp_routes` callback:** Shares one loopback port (`8775`) and one `harden_loopback_router` security layer between `/v1/*` and `/mcp` without leaking `rmcp` into `mbx-http` or `kcode`.
- **Two short binaries (`mbx` + `agent-mbx`) calling one library entry:** Mirrors `asec` / `agent-secrets` ergonomics so both terse terminal typing (`mbx`) and explicit scripts (`agent-mbx`) work identically.
