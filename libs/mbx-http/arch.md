# `mbx-http` Architecture

## Internal Structure

- `src/lib.rs` — public re-exports.
- `src/config.rs` — `ConfigOverrides`, TOML + `MBX_*` env loader, home directory `~` expansion.
- `src/error.rs` — `MbxError` → Axum HTTP status & JSON envelope `IntoResponse` mapping.
- `src/middleware.rs` — Host allow-list, Origin rejection, constant-time Bearer guard, `AgentAuth` extractor.
- `src/agent_routes.rs` — `/healthz`, `/v1/*` handlers, and `/v1/events` SSE handler (with 15s keep-alive and `resync` event on broadcast lag).
- `src/admin_routes.rs` — `/admin/v1/*` handlers (`status`, `evict`, `pause`, `resume`, `purge`, `audit`, `verify`, `debug`, `debug/toggle`).
- `src/server.rs` — `serve_uds` (`0600` UnixListener accept loop via `hyper_util::server::conn::auto`) and `serve_tcp` (HTTP/2 `h2c` + HTTP/1.1 auto-detect).
- `src/client.rs` — `MbxClient` (`MbxBackend` impl + SSE `watch_events`) and `MbxAdminClient` (`MbxAdminBackend` impl) over `hyper` 1 UDS/TCP connectors.
- `src/hub.rs` — `DaemonStartupLock`, kernel `owner.lock` (`libc::flock`), and `start_or_attach_hub` wiring all Tier 0–3 libs cleanly for both `services/mbx` and `kcode`.

## External Dependency Wiring

- Uses `axum` 0.8 + `hyper` 1 + `hyper-util` 0.1 (`server-auto`) so one single router codepath runs identically over `0600` UDS (`mbx.sock` / `admin.sock`) and loopback TCP (`127.0.0.1:8775`) with automatic HTTP/2 `h2c` + HTTP/1.1 negotiation.
- Uses `libc::flock` directly on open file descriptors (`daemon.lock`, `owner.lock`) so ownership locks automatically release on crash/`SIGKILL` with zero PID-reuse race.

## Tradeoffs

- **`extra_tcp_routes` factory hook instead of importing `mbx-mcp`:** Lets `services/mbx` mount `/mcp` (`StreamableHttpService`) on the same `127.0.0.1:8775` port protected by the exact same `harden_loopback_router` middleware while keeping `mbx-http` 100% free of `rmcp` for `kcode`.
- **Two locks (`daemon.lock` + `owner.lock`) over single PID file:** A PID file can be stale or hit PID reuse after a reboot/crash; kernel-backed `flock` on `owner.lock` guarantees zero false positives when deciding whether a socket file is stale, while `daemon.lock` serializes concurrent cold startups cleanly.
- **Lazy SSE background reader inside `MbxClient::subscribe_live_events`:** Avoids opening an unused SSE stream for short-lived CLI commands (`mbx check --hook`, `mbx send`), only connecting to `GET /v1/events` when a long-lived caller (`mbx-mcp` stdio or `mbx watch`) actually subscribes.
