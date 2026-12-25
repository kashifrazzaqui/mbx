# Batch 5 Retrospective — Tier 4 (`mbx-http`)

## What Worked

- **Single Axum + `hyper-util` auto server across UDS and loopback TCP:** `AutoServerBuilder::new(TokioExecutor::new())` serves both HTTP/2 (`h2c`) and HTTP/1.1 cleanly with identical route handlers on `0600` UDS sockets (`mbx.sock`, `admin.sock`) and loopback TCP (`127.0.0.1:<port>`).
- **Clean dependency isolation for `kcode`:** `HubExtensions::extra_tcp_routes` lets `services/mbx` mount `/mcp` (`mbx-mcp::streamable_http_service`) inside the same Origin/Host/Bearer-hardened TCP router while keeping `mbx-http` 100% free of `rmcp`, `clap`, and `portable-pty`.
- **Two-lock `flock` arbitration with rollback:** `DaemonStartupLock` (`daemon.lock`) + non-blocking kernel `owner.lock` + `SocketRollbackGuard` handled 8-way concurrent `Auto` startup arbitration (1 host + 7 attachers), stale socket recovery, and TCP port-conflict rollback with zero orphan socket files.
- **Typed `MbxClient` + `MbxAdminClient` over `hyper` 1:** Implementing `MbxBackend` directly on `MbxClient` (with lazy SSE broadcasting for `subscribe_live_events`) allows `services/mbx`'s CLI and `mbx mcp serve` to talk to any running hub (standalone or `kcode`-embedded) identically over `mbx.sock`.

## What Was Harder Than Expected

- **SSE stream termination on graceful shutdown:** Long-lived SSE connections (`GET /v1/events`) keep HTTP connections open during `GracefulShutdown`, so `serve_uds_listener` and `serve_tcp` bound graceful draining to 2 seconds to preserve liveness while giving active RPCs time to finish.
- **Optional JSON bodies on admin POST endpoints:** CLI/curl callers frequently invoke `POST /admin/v1/pause` or `POST /admin/v1/debug/toggle` with empty bodies and no `Content-Type` header; parsing raw `Bytes` via `parse_optional_json` handles both empty and JSON bodies cleanly without returning spurious `400`/`415` errors.
- **Long-poll `wait_for_events` timeout:** `MbxClient::wait_for_events` scales the HTTP request timeout to `max(client.timeout, wait_req.timeout_secs + 5s)` so short default RPC timeouts do not abort valid `mbx wait` calls early.

## Learnings Affecting Batch 6 (`services/mbx`)

- `services/mbx` can mount `mbx_mcp::streamable_http_service` via `HubExtensions::extra_tcp_routes` using `Router::new().nest_service("/mcp", svc)`, automatically inheriting `harden_loopback_router` Origin/Host/Bearer protection.
- `DaemonStartupLock::acquire` is already exported by `mbx-http` so `services/mbx`'s `ensure_daemon_running` shares the exact same `daemon.lock` serialization protocol with embedded `kcode`.
- `HostedHub::shutdown_gracefully` drains listeners, closes SQLite, unlinks sockets, and releases `owner.lock` in strict order, so `mbx daemon run` only needs to wire `SIGINT`/`SIGTERM` to `hub.shutdown_token().cancel()` and call `hub.shutdown_gracefully`.

## Spec / Plan Changes

- None — all 6 tasks in `libs/mbx-http` matched `libs/mbx-http/spec.md` and `docs/tasks.json` cleanly.
