# `mbx-wake` Architecture

## Internal Structure

- `src/lib.rs` — re-exports `WakeCoordinator`, `WakeCoordinatorConfig`, `LocalEndpoint`, `parse_local_endpoint`, and all 7 adapters.
- `src/endpoint.rs` — strict local UDS / loopback URL parser and SSRF guard.
- `src/coordinator.rs` — `WakeCoordinator` policy matrix, cooldown check, timeout wrapping, and adapter dispatch table.
- `src/adapters/in_process.rs` — `InProcessCallbackWake` (`kcode` native hook).
- `src/adapters/codex.rs` — `CodexAppServerWake` over `tokio-tungstenite` (WS and UDS streams).
- `src/adapters/opencode.rs` — `OpenCodeHttpWake` over `reqwest` loopback HTTP.
- `src/adapters/acp.rs` — `AcpPromptWake` JSON-RPC `session/prompt` over UDS / loopback HTTP.
- `src/adapters/uds_json.rs` — shared newline-delimited JSON-over-UDS client (64 KiB line cap) used by `ClaudeChannelWake` and `PtyWake`.
- `src/adapters/webhook.rs` — `WebhookWake` (loopback HTTP via `reqwest` or `unix://` HTTP/1.1 via `hyper`).

## External Dependency Wiring

- `tokio-tungstenite` 0.26 (matching `kcode/Cargo.toml`) handles Codex WebSocket framing cleanly over both TCP loopback and `tokio::net::UnixStream` (via `client_async`).
- `reqwest` 0.13 (reusing one shared `reqwest::Client` per adapter with `no_proxy()` enabled so corporate `HTTP_PROXY` env vars never hijack loopback wake requests!).
- `hyper` 1 + `hyper-util` handle local HTTP-over-UDS cleanly for `unix://` webhooks, while `ClaudeChannelWake` and `PtyWake` use lightweight newline-delimited JSON over `tokio::net::UnixStream` so `mbx-mcp` and `services/mbx` PTY supervisors need zero HTTP server boilerplate on private wake sockets.

## Tradeoffs

- **Disabling system proxies (`reqwest::ClientBuilder::no_proxy()`) on loopback wake clients:** Prevents accidental routing of `127.0.0.1` wake calls through a user's `HTTP_PROXY` / `ALL_PROXY` environment variables.
- **Rejecting `PtyWake::steer`:** Injecting keystrokes into a raw PTY while an agent is streaming output risks corrupting shell input or interrupting tool calls; PTY wake is restricted to idle windows only.
