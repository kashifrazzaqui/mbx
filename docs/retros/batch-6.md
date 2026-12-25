# Batch 6 Retrospective — Tier 5 (`services/mbx`)

## What Worked

- **End-to-end real-binary verification caught two subtle real-world bugs immediately:**
  1. **`mbx-http.embedded-hub.fix-1` (`daemon.lock` self-deadlock prevention):** Tracing `ensure_daemon_running` → detached `mbx daemon run` revealed that holding `DaemonStartupLock` in the parent while the child re-acquired `daemon.lock` inside `start_or_attach_hub` would self-deadlock. Adding `HubExtensions::caller_holds_startup_lock` + hidden `--under-startup-lock` kept `daemon.lock` serialization across concurrent cold CLI callers and embedded `kcode` while `owner.lock` still enforces strict single-host mutual exclusion.
  2. **`mbx-mcp.transports.fix-1` (MCP `2026-07-28` `server/discover`-only stdio EOF cleanup):** Closing stdin immediately after a stateless `server/discover` probe returned `ServerInitializeError::ConnectionClosed`, previously bypassing `unregister_agent` and returning exit code `1`. Handling `ConnectionClosed` in `libs/mbx-mcp/src/stdio.rs` now unconditionally runs cleanup and exits `0`.
- **Real MCP `2026-07-28` Streamable HTTP wire validation:** Testing `/mcp` behind `harden_loopback_router` confirmed `rmcp` v3.17.0 enforces `MCP-Protocol-Version: 2026-07-28` and `Mcp-Method: server/discover` headers on loopback HTTP and serves `io.modelcontextprotocol/skills` cleanly.
- **Supervised `portable-pty` idle wake:** `claude_pty.rs` ran a real shell child inside `portable-pty`, exposed `0600` `pty-<id>.sock`, waited past `pty_idle_ms` of quiet output before injecting a prompt via `mbx_wake::PtyWake`, forwarded the exit code, and unlinked the socket cleanly.
- **Zero-flake isolated E2E suite:** Running all 5 E2E suites (`W1`–`W9`) with isolated `TempDir` homes, `MBX_HTTP_PORT=0`, RAII `DaemonCleanupGuard`, and `#[tokio::test(flavor = "multi_thread")]` finished in ~2.2 seconds with zero stray processes.

## What Was Harder Than Expected

- **Single-threaded `#[tokio::test]` starvation with blocking subprocess calls:** Calling synchronous `std::process::Command::output()` inside single-threaded `#[tokio::test]` froze in-process `HostedHub` accept loops. Switching the E2E harness to async `tokio::process::Command` with `flavor = "multi_thread"` resolved this cleanly.
- **Wire-level error field preservation in `mbx-http`:** `MbxError::LoopGuardExceeded` and `MbxError::PayloadTooLarge` initially reconstructed zeroed numbers in `error_from_http`; parsing the numeric fields from the error envelope restored exact diagnostics across UDS/HTTP without altering the wire schema.

## Learnings & Follow-Ups

- External-repo follow-ups intentionally left outside `/Users/kashifrazzaqui/code/mbx`:
  1. Adding blind `POST /v1/scrub` to `~/code/asec` (verified against a real UDS mock in `mbx-scrub-asec` and `e2e_workflows.rs`; `mbx` degrades gracefully when `asec` lacks `/v1/scrub`).
  2. Wiring `mbx-http::start_or_attach_hub(..., HubMode::Auto, ...)` + `InProcessCallbackWake` inside `~/code/kcode-sh/kcode`.

## Spec / Plan Changes

- Added `HubExtensions::caller_holds_startup_lock: bool` (`mbx-http.embedded-hub.fix-1`) to `libs/mbx-http/spec.md`, logged in `DECISIONS.md`.
- Added `mbx-mcp.transports.fix-1` for clean EOF unregister on `server/discover`-only stdio sessions.
- Enabled `clap` `"env"` feature and `tracing-subscriber` `"json"` feature in root `Cargo.toml` to support `MBX_*` CLI flags and `--log-format json`.
