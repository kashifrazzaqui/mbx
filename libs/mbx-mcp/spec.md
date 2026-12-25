# `mbx-mcp` Specification

## Purpose

Exposes `mbx` to AI coding harnesses (`claude`, `codex`, `opencode`, `agy`, and any MCP client) over the Model Context Protocol **`2026-07-28`** specification (with backward compatibility for `2025-11-25` and `2025-06-18`) using `rmcp` v3.17. Depends strictly on `mbx-types`, `mbx-ports::MbxBackend`, and `mbx-project-detect` — compile-time isolated from SQLite, private keys, and admin routes.

- **Kind:** Thin wrapper over `rmcp` v3.17 (Tier 2)
- **Internal dependencies:** `mbx-types`, `mbx-ports`, `mbx-project-detect`
- **Owned config keys:** None (receives `MbxMcpConfig` constructed from `MbxConfig` + CLI flags)

---

## Public Data Structures & API

```rust
#[derive(Debug, Clone)]
pub struct MbxMcpConfig {
    pub working_dir: PathBuf,
    pub default_harness: String,
    pub explicit_agent_id: Option<String>,
    pub explicit_wake: Option<WakeDescriptor>,
    pub claude_channel_socket: Option<PathBuf>,
    pub skill_markdown: String, // embedded skills/mbx/SKILL.md
    pub wait_max_secs: u64,     // default 120
    pub session_hook: Option<Arc<dyn SessionLifecycleHook>>, // optional host session-hint hook
}

pub struct MbxMcpServer { /* Arc<dyn MbxBackend>, config, optional session AgentAuth for stdio */ }
```

### `mcp-protocol-2026` — Protocol `2026-07-28`, `server/discover` & Stateless Auth

- Supports `2026-07-28` stateless core alongside legacy `2025-11-25` / `2025-06-18` `initialize` negotiation via `rmcp` v3.17.
- Implements **`server/discover`** returning:
  - `serverInfo`: `{ name: "mbx", version }`
  - `capabilities`: `tools`, `resources` (`subscribe: true`), `extensions: { "io.modelcontextprotocol/skills": {} }`
  - `instructions`: concise agent guidance instructing the agent to auto-register on startup, report every entry in `newly_discovered_peers` to the user in plain English (identity, harness/models, directory/branch, capabilities, current task) and call `mbx_ack(peer_cursor)` once reported, keep `mbx_publish` updates concise with `blobs` for large payloads, and check `_mbx` footers.
  - `ttlMs`: `300_000` (5 min), `cacheScope`: `"session"`.
- **Authentication resolution order on every tool/resource call:**
  1. Explicit MCP request `_meta`: `{ "mbx/agent_id": "...", "mbx/agent_token": "..." }` (stateless `2026-07-28` mode).
  2. Streamable HTTP request headers (`X-Mbx-Agent-Id` + `X-Mbx-Agent-Token`).
  3. Process-local stdio session state (populated automatically on stdio startup or by calling `mbx_register`).
  4. Never echoes raw `agent_token` in tool errors or logs.

### `mcp-tools` — 11 Deterministic Tools with `_mbx` Piggyback

Registered in fixed deterministic order with JSON Schema 2020-12 `inputSchema` + `outputSchema` and `ToolAnnotations`:

| # | Tool Name | Annotations | Behavior |
| --- | --- | --- | --- |
| 1 | `mbx_register` | `idempotentHint: false` | Auto-fills missing `project_dir`/Git/stack/`.mbx.toml` via `mbx-project-detect`; calls `backend.register_and_discover`; caches returned `AgentAuth` in stdio mode. Returns `RegisterResponse` (incl. `newly_discovered_peers`, `peer_cursor`, `_mbx`). |
| 2 | `mbx_advertise` | `idempotentHint: true` | Calls `backend.advertise_agent` to update `status`, `accepting_work`, `summary`, `current_task`, `capabilities`, `current_model`, `available_models`, `tools`, or `wake`. |
| 3 | `mbx_discover` | `readOnlyHint: true` | Calls `backend.discover_peers` with optional `only_new`, `capability`, `model`, `harness`, `git_repo`, `project_glob`. |
| 4 | `mbx_subscribe` | `idempotentHint: false` | Calls `backend.subscribe` with AND-combined `SubscriptionFilter`, `wake_on_routine`, `coalesce_window_ms`, `max_rate_per_min`. |
| 5 | `mbx_unsubscribe` | `destructiveHint: false` | Calls `backend.unsubscribe`. |
| 6 | `mbx_publish` | `idempotentHint: false` | Calls `backend.publish_and_notify`. Surfaces `PayloadTooLarge` with actionable blob-attachment guidance. |
| 7 | `mbx_send` | `idempotentHint: false` | Calls `backend.send_and_wake`. Returns `delivered_to`, `wake_results`, `redacted_count`, `_mbx`. |
| 8 | `mbx_inbox` | `readOnlyHint: true` | Calls `backend.read_inbox` (default `include_bodies: false`, 120-char previews, non-destructive). |
| 9 | `mbx_ack` | `idempotentHint: true` | Calls `backend.ack` (`message_ids`, `up_to_feed_delivery_seq`, `peer_cursor`). |
| 10 | `mbx_wait` | `readOnlyHint: true` | Clamps `timeout_secs` to `1..=config.wait_max_secs` (`120s`) and calls `backend.wait_for_events`. |
| 11 | `mbx_unregister` | `destructiveHint: true` | Calls `backend.unregister_agent` and clears cached stdio `AgentAuth`. |

Every tool response includes structured JSON content AND a compact text summary so both structured-output (`2026-07-28`) and text-only MCP clients work cleanly.

### `mcp-resources-and-subscriptions` — 6 Resources, Skills over MCP & `subscriptions/listen`

Exposes 6 resources/templates with `ttlMs` / `cacheScope` metadata:
1. `mbx://agents` — current active agents list (`application/json`).
2. `mbx://inbox/{agent_id}` — unread previews for `{agent_id}` (`application/json`; requires matching auth).
3. `mbx://threads/{thread_id}` — full message thread (`application/json`).
4. `mbx://subscriptions/{agent_id}` — active subscriptions for `{agent_id}` (`application/json`; requires matching auth).
5. `mbx://blobs/{sha256}` — lazy content-addressed blob payload (returned with raw text or base64 per MIME type).
6. `mbx://skills/mbx/SKILL.md` — serves the canonical `mbx` workflow skill under the finalized `io.modelcontextprotocol/skills` extension (`text/markdown`).

**Resource subscription wiring (`subscriptions/listen` + `resources/subscribe`):**
- Bridges `backend.subscribe_live_events()` to MCP resource update notifications (`notifications/resources/updated` for `mbx://agents` on peer lifecycle events and `mbx://inbox/{agent_id}` on matching feed/message deliveries).
- Emits `notifications/subscriptions/acknowledged` with `io.modelcontextprotocol/subscriptionId` per MCP `2026-07-28`.

### `mcp-transports` — Stdio Shim, Claude Channel Mode & Streamable HTTP Service

```rust
/// Runs the MCP server over stdin/stdout:
/// 1. Auto-detects `$PWD` via `mbx-project-detect` and auto-registers on startup
///    (unless `MBX_NO_AUTO_REGISTER=1`), refreshing TTL via background heartbeat.
/// 2. If `config.claude_channel_socket` is set, binds a `0600` UDS listener speaking
///    newline-delimited JSON `WakeSignal` frames (<= 64 KiB) that translates incoming
///    wake/steer requests into MCP `notifications/claude/channel` events on stdout
///    and replies `{ "ok": true, "status": "woken" | "steered" }\n`.
/// 3. On stdin EOF or cancellation token, calls `unregister_agent` immediately
///    (bounded by 1s timeout) and removes any channel UDS file before returning.
pub async fn run_stdio(
    backend: Arc<dyn MbxBackend>,
    config: MbxMcpConfig,
    shutdown: CancellationToken,
) -> Result<(), MbxError>;

/// Builds an `rmcp::transport::StreamableHttpService` (implementing `tower::Service`)
/// mounted at `/mcp` by `services/mbx` on loopback `127.0.0.1:8775`, extracting
/// `X-Mbx-Agent-Id` / `X-Mbx-Agent-Token` from `http::request::Parts` extensions.
pub fn streamable_http_service(
    backend: Arc<dyn MbxBackend>,
    config: MbxMcpConfig,
    allowed_hosts: Vec<String>,
    shutdown: CancellationToken,
) -> rmcp::transport::StreamableHttpService<MbxMcpServer, rmcp::transport::streamable_http_server::session::local::LocalSessionManager>;
```

---

## Contracts & Invariants

1. **Compile-time isolation:** `mbx-mcp` MUST NOT depend on `mbx-store-sqlite`, `mbx-crypto`, `mbx-broker`, `mbx-http`, or `MbxAdminBackend`.
2. **Clean EOF teardown:** Closing stdin on `run_stdio` MUST unregister the stdio agent cleanly (marking it `offline` and emitting `peer.left`) within 1 second.
3. **Bounded `mbx_wait`:** Tool calls requesting `timeout_secs > config.wait_max_secs` are rejected with `MbxError::InvalidInput` (or clamped per schema max `120`) so a client cannot pin an MCP request indefinitely.
4. **Error mapping:** `MbxError` maps to clean MCP tool errors (`isError: true`) containing machine `code` and plain-English guidance, never panicking or dropping the transport.
