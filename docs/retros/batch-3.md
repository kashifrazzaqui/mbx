# Batch 3 Retrospective (Tier 2 — Storage, Scrubber, Wake & MCP 2026-07-28)

## Packages Built
- `mbx-store-sqlite` (`SqliteMbxStore`, 9-table WAL schema + migrations, `BEGIN IMMEDIATE` transactions for registration and causal feed append, threads/messages/inbox queries, monotonic ack cursors, retention purge returning live referenced blobs)
- `mbx-scrub-asec` (`AsecScrubber` calling blind `POST /v1/scrub` over UDS with bounded 200ms timeout, `health()` probe, graceful degradation on missing socket / `404` / stalled server)
- `mbx-wake` (`parse_local_endpoint` SSRF guard, `WakeCoordinator` policy/cooldown/steering engine, `InProcessCallbackWake`, `CodexAppServerWake`, `OpenCodeHttpWake`, `AcpPromptWake`, `ClaudeChannelWake`, `PtyWake`, `WebhookWake`)
- `mbx-mcp` (`MbxMcpServer` over `rmcp` v3.17.0, MCP `2026-07-28` `server/discover` + stateless `_meta`/HTTP header/stdio auth, 11 tools with JSON Schema 2020-12 `outputSchema`, 6 resources + SEP-2640 Skills over MCP, `subscriptions/listen`, stdio shim with auto-register + `--claude-channel` UDS wake + EOF unregister, and `StreamableHttpService`)

## What Worked
- Reading `rmcp` v3.17.0 source directly before writing `mbx-mcp` eliminated guesswork: `server/discover`, SEP-2640 `skills/list`/`skills/get`, `subscriptions/listen`, `--claude-channel` UDS wake notifications, and EOF auto-unregister passed wire-level duplex tests immediately.
- Every wake adapter (`CodexAppServerWake` `turn/start` + `turn/steer`, `OpenCodeHttpWake`, `AcpPromptWake`, `ClaudeChannelWake`, `PtyWake`, `WebhookWake`, `InProcessCallbackWake`) was verified end-to-end against real local loopback WS/HTTP and UDS servers.
- Using a compile-time `agent_select_sql!` macro and `sqlx::QueryBuilder` satisfied `sqlx` 0.9's `SqlSafeStr` compile-time SQL-injection checks with zero unsafe bypasses.

## What Was Harder Than Expected
- `sqlx 0.9` removed the lifetime parameter on `QueryBuilder<DB>` (requiring owned `.to_owned()` bindings) and strictly enforces `&'static str` (`SqlSafeStr`) on `sqlx::query(...)`.
- Minor manifest additions were needed during build: `chrono` in `mbx-wake`, `base64` (+ dev-deps `chrono`, `tempfile`) in `mbx-mcp`.

## Learnings Affecting Later Batches
- `mbx_mcp::streamable_http_service` takes `allowed_hosts: Vec<String>` so `services/mbx` passes `config.http_allowed_hosts` directly for defense-in-depth alongside `mbx-http::harden_loopback_router`.
- `mbx_wake::UdsWakeReply` and `MAX_UDS_WAKE_FRAME_BYTES` are exported from `mbx-wake` so `services/mbx`'s `mbx run claude` PTY supervisor can reuse the exact wire struct cleanly.

## Spec / Architecture / Plan Changes
- Updated `mbx-mcp::streamable_http_service` signature to accept `allowed_hosts: Vec<String>` (aligned in `libs/mbx-mcp/spec.md` during propagation).
- Added `chrono` to [libs/mbx-wake/Cargo.toml](file:///Users/kashifrazzaqui/code/mbx/libs/mbx-wake/Cargo.toml) and `base64` (plus dev-deps `chrono`, `tempfile`) to [libs/mbx-mcp/Cargo.toml](file:///Users/kashifrazzaqui/code/mbx/libs/mbx-mcp/Cargo.toml).
- No changes needed to `implementation-order.yaml` or `docs/tasks.json`.
