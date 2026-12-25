# `mbx-wake` Specification

## Purpose

Implements harness-specific `WakeTransport` adapters (`InProcessCallbackWake`, `CodexAppServerWake`, `OpenCodeHttpWake`, `AcpPromptWake`, `ClaudeChannelWake`, `PtyWake`, `WebhookWake`) and the `WakeCoordinator` policy/cooldown/steering engine so idle peers wake seamlessly with existing context and busy peers receive urgent mid-turn steering without blocking or rolling back committed messages.

- **Kind:** Thin wrapper over `tokio-tungstenite` 0.26, `reqwest` 0.13, `hyper` 1 (Tier 2)
- **Internal dependencies:** `mbx-types`, `mbx-clock`, `mbx-ports`
- **Owned config keys:** Uses `mbx.wake.default_policy` (`DirectAndUrgent`), `mbx.wake.default_cooldown_secs` (`10`), and `mbx.wake.request_timeout_ms` (`3000`) passed via `WakeCoordinatorConfig`.

---

## Public Data Structures & API

### `wake-coordinator` — Policy, Cooldown, Steering & Timeout Orchestration

```rust
#[derive(Debug, Clone)]
pub struct WakeCoordinatorConfig {
    pub default_policy: WakePolicy,
    pub default_cooldown_secs: u64,
    pub request_timeout_ms: u64,
}

pub struct WakeCoordinator { /* adapters: HashMap<WakeStrategy, Arc<dyn WakeTransport>>, clock, config */ }

impl WakeCoordinator {
    /// Creates a coordinator with the standard local adapters registered
    /// (`CodexAppServerWake`, `OpenCodeHttpWake`, `AcpPromptWake`,
    /// `ClaudeChannelWake`, `PtyWake`, `WebhookWake`).
    pub fn with_default_adapters(clock: Arc<dyn Clock>, config: WakeCoordinatorConfig) -> Self;

    /// Creates an empty coordinator (for tests or custom adapter sets).
    pub fn empty(clock: Arc<dyn Clock>, config: WakeCoordinatorConfig) -> Self;

    /// Registers or replaces the adapter for `adapter.strategy()` (e.g., `InProcessCallbackWake` for `kcode`).
    pub fn register_adapter(&mut self, adapter: Arc<dyn WakeTransport>);

    /// Evaluates wake policy, peer status, and cooldown, then dispatches wake or urgent steer
    /// within `config.request_timeout_ms`. Never panics or propagates transport errors.
    pub async fn dispatch(
        &self,
        target: &WakeTarget,
        signal: &WakeSignal,
        last_wake_at: Option<DateTime<Utc>>,
        subscription_wake_override: bool,
    ) -> WakeOutcome;
}
```

Decision table enforced by `WakeCoordinator::dispatch`:
1. If `target.wake.strategy == WakeStrategy::None` or no adapter is registered → `WakeStatus::NotNeeded`.
2. Policy check (effective policy = `target.wake.policy`):
   - `WakePolicy::ManualOnly` → `WakeStatus::NotNeeded`.
   - `WakePolicy::DirectAndUrgent` → proceed only if `signal.trigger == DirectMessage || signal.urgent || subscription_wake_override`; else `WakeStatus::NotNeeded`.
   - `WakePolicy::AllSubscribed` → always proceed.
3. Status check:
   - `AgentStatus::Offline` → `WakeStatus::Queued` (durable mail/feed waits in SQLite).
4. Cooldown check:
   - `effective_cooldown = target.wake.cooldown_secs` (falling back to `config.default_cooldown_secs` only when unspecified on construction; explicit `0` disables cooldown).
   - If `last_wake_at` is `Some(t)` and `(clock.now_utc() - t) < Duration::from_secs(effective_cooldown)` → `WakeStatus::CooldownSkipped`.
5. Dispatch (wrapped in `tokio::time::timeout(Duration::from_millis(config.request_timeout_ms), ...)`):
   - If `target.status == AgentStatus::Busy`:
     - If `!signal.urgent` → `WakeStatus::Queued` (never interrupts mid-turn on normal priority).
     - If `signal.urgent` → calls `adapter.steer(target, signal)`:
       - `Steered` → `WakeStatus::Steered`
       - `Unsupported` → `WakeStatus::Queued` (graceful fallback to turn end)
       - `Failed` or timeout → `WakeStatus::Failed`
   - If `target.status == AgentStatus::Idle || target.status == AgentStatus::Active`:
     - Calls `adapter.wake(target, signal)`:
       - `Woken` → `WakeStatus::Woken`
       - `Unsupported` → `WakeStatus::Queued`
       - `Failed` or timeout → `WakeStatus::Failed`

### `endpoint-validation` — Local-Only SSRF Guard

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalEndpoint {
    Unix(PathBuf),
    LoopbackHttp(String), // http://127.0.0.1:<port>... or http://[::1]:<port>... or http://localhost:<port>...
    LoopbackWs(String),   // ws://127.0.0.1:<port>... or ws://[::1]:<port>... or ws://localhost:<port>...
}

/// Validates that an endpoint string targets strictly a local Unix Domain Socket
/// (`unix://...`) or loopback TCP address (`127.0.0.1`, `[::1]`, `localhost`).
/// Rejects remote IPs, non-loopback hostnames, and unsupported schemes.
pub fn parse_local_endpoint(raw: &str) -> Result<LocalEndpoint, MbxError>;
```

### `wake-adapters` — Harness Adapter Contracts

1. **`InProcessCallbackWake`** (`WakeStrategy::InProcess` — for `kcode` embedding):
   - Wraps user-provided async wake callback (and optional steer callback). Invokes directly in-process with zero network I/O.
2. **`CodexAppServerWake`** (`WakeStrategy::CodexWs`):
   - Connects over `unix://...` or loopback `ws://...` (`tokio-tungstenite`).
   - Sends JSON-RPC 2.0 `turn/start` on `wake()` (params: `{ "threadId": target_id, "input": [{ "type": "text", "text": signal.prompt }] }`) and `turn/steer` on `steer()` (same params + `"expectedTurnId"` omitted or optional).
   - Waits for matching JSON-RPC response (`result` → `Woken`/`Steered`, `error` → `Failed`).
3. **`OpenCodeHttpWake`** (`WakeStrategy::OpenCodeHttp`):
   - Validates loopback HTTP endpoint + `target_id` (session ID).
   - Sends `POST <endpoint>/session/<target_id>/prompt_async` with JSON `{ "parts": [{ "type": "text", "text": signal.prompt }] }` (plus optional Bearer/Basic auth read from allowed env var only if `auth_token_env` is configured and non-empty).
   - `2xx` → `Woken`; `steer()` returns `Unsupported` (graceful queue).
4. **`AcpPromptWake`** (`WakeStrategy::AcpPrompt`):
   - Connects over `unix://...` or loopback HTTP/WS JSON-RPC endpoint and dispatches ACP `session/prompt` (`{ "sessionId": target_id, "prompt": [{ "type": "text", "text": signal.prompt }] }`).
   - Supports Phase 1 `agy acp` / `opencode acp` bridges and Phase 2 `mbx acp-proxy`.
5. **`ClaudeChannelWake`** (`WakeStrategy::ClaudeChannel`):
   - Connects over `unix://...` control socket exposed by `mbx mcp serve --claude-channel` and sends one newline-delimited JSON `WakeSignal` frame (<= 64 KiB), reading one newline-delimited JSON reply `{ "ok": bool, "status": "woken" | "steered" | "failed", "detail": string? }`.
   - Supports both `wake()` (`Woken`) and urgent `steer()` (`Steered`).
6. **`PtyWake`** (`WakeStrategy::PtyControl`):
   - Connects over `unix://...` control socket exposed by `mbx run <tool>` PTY supervisor and sends one newline-delimited JSON `WakeSignal` frame (<= 64 KiB), reading the same `{ "ok", "status", "detail" }` JSON line reply.
   - `ok: true` → `Woken`; `steer()` returns `Unsupported` (never injects raw keystrokes mid-generation).
7. **`WebhookWake`** (`WakeStrategy::Webhook`):
   - Sends HTTP `POST` with JSON `WakeSignal` to a validated `LocalEndpoint::LoopbackHttp` or `LocalEndpoint::Unix` endpoint.

---

## Contracts & Invariants

1. **Strict local-only SSRF boundary:** Every network/socket adapter MUST validate `endpoint` with `parse_local_endpoint` before opening any socket; remote hosts always return `WakeAttemptResult::Failed`.
2. **Bounded latency:** Every adapter call is bounded by `request_timeout_ms` (`3000ms` default) inside `WakeCoordinator::dispatch`; a stalled harness server can never hang `mbx_send` or `mbx_publish`.
3. **Never interrupts mid-turn on normal priority:** `AgentStatus::Busy` + `!signal.urgent` ALWAYS returns `WakeStatus::Queued` without calling `wake()` or `steer()`.
4. **Never rolls back caller writes:** `WakeCoordinator::dispatch` is infallible (`-> WakeOutcome`), isolating adapter failures cleanly from durable message storage.
