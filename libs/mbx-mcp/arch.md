# `mbx-mcp` Architecture

## Internal Structure

- `src/lib.rs` — `MbxMcpConfig`, `MbxMcpServer`, `run_stdio`, `streamable_http_service`.
- `src/handler.rs` — `rmcp::ServerHandler` implementation (`server/discover`, `list_tools`, `call_tool`, `list_resources`, `list_resource_templates`, `read_resource`, `subscribe` / `subscriptions/listen`).
- `src/tools.rs` — 11 tool definitions, JSON Schema 2020-12 input/output wrappers, auth extraction (`_meta` → HTTP headers → stdio state), and `_mbx` formatting.
- `src/resources.rs` — URI parser & handlers for `mbx://agents`, `mbx://inbox/{id}`, `mbx://threads/{id}`, `mbx://subscriptions/{id}`, `mbx://blobs/{sha256}`, and `mbx://skills/mbx/SKILL.md`.
- `src/stdio.rs` — Stdio lifecycle wrapper (auto-detect, auto-register, heartbeat loop, EOF unregister, optional `--claude-channel` UDS wake listener).
- `src/http.rs` — `rmcp::transport::StreamableHttpService` wrapper extracting `X-Mbx-Agent-Id` / `X-Mbx-Agent-Token` headers into request extensions.

## External Dependency Wiring

- Uses `rmcp` v3.17 (`server`, `transport-io`, `transport-streamable-http-server`, `macros`) exclusively inside `mbx-mcp`.
- Returns `rmcp::transport::StreamableHttpService` (a standard `tower::Service` mounted via `axum::Router::nest_service("/mcp", ...)` in `services/mbx`), keeping `mbx-mcp` completely free of `axum` and `hyper`; `kcode` never imports `mbx-mcp`.

## Tradeoffs

- **One crate isolating `rmcp`:** Keeps `kcode`'s dependency graph completely free of `rmcp` while letting `services/mbx` mount both stdio and Streamable HTTP `/mcp` from one shared handler implementation (DRY).
- **Auto-register in stdio mode vs explicit `_meta` in HTTP mode:** Stdio sessions map 1:1 to a single coding-agent subprocess (making automatic `$PWD` detection + EOF unregister effortless), whereas Streamable HTTP `/mcp` serves multiple concurrent stateless clients cleanly via MCP `2026-07-28` `_meta` tokens.
