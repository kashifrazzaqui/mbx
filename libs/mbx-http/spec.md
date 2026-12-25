# `mbx-http` Specification

## Purpose

Provides embeddable Agent and Admin Axum routers, Host/Origin CSRF & constant-time Bearer middleware, a typed UDS/HTTP client implementing `MbxBackend` and `MbxAdminBackend`, configuration loading, and `flock`-serialized shared `~/.mbx/` post-office arbitration (`EmbeddedHub`) shared identically by standalone `services/mbx` and embedded `kcode`. Completely free of `rmcp`, `clap`, `portable-pty`, and `launchd`/`systemd`.

- **Kind:** Thin wrapper over `axum` 0.8, `hyper` 1, `hyper-util` 0.1, `tower` (Tier 4)
- **Internal dependencies:** `mbx-types`, `mbx-clock`, `mbx-crypto`, `mbx-audit`, `mbx-blobs`, `mbx-ports`, `mbx-project-detect`, `mbx-store-sqlite`, `mbx-scrub-asec`, `mbx-wake`, `mbx-broker`
- **Owned config keys:** Loads and resolves all 27 keys from `CLI overrides > MBX_* env vars > <mbx.home>/config.toml > MbxConfig::default()`. Enforces `mbx.http.*` and `mbx.daemon.*`.

---

## Wire Contracts

### `agent-router` — Agent HTTP/UDS API (`/v1/*`, `/healthz`)

Mounted on `0600` `<mbx.home>/run/mbx.sock` (no Bearer token required; Unix socket permissions enforce same-user access) AND on loopback `127.0.0.1:8775` wrapped by `security-middleware`:

| Method & Path | Auth | Request / Query | Success Response |
| --- | --- | --- | --- |
| `GET /healthz` | None | — | `200` `HealthResponse` |
| `POST /v1/agents/register` | None | JSON `RegisterRequest` | `200` `RegisterResponse` |
| `PUT /v1/agents/{agent_id}/card` | `AgentAuth` | JSON `AdvertiseRequest` | `200` `AdvertiseResponse` |
| `DELETE /v1/agents/{agent_id}` | `AgentAuth` | Optional `?reason=...` | `204 No Content` |
| `GET /v1/agents` | Optional `AgentAuth` | `?only_new&include_offline&capability&model&harness&git_repo&project_glob` | `200` `DiscoverResponse` |
| `POST /v1/subscriptions` | `AgentAuth` | JSON `SubscribeRequest` | `200` `SubscribeResponse` |
| `GET /v1/subscriptions` | `AgentAuth` | — | `200` `Vec<Subscription>` |
| `DELETE /v1/subscriptions/{id}` | `AgentAuth` | — | `200` `PiggybackMeta` |
| `POST /v1/publish` | `AgentAuth` | JSON `PublishRequest` | `200` `PublishResponse` |
| `POST /v1/messages` | `AgentAuth` | JSON `SendRequest` | `200` `SendResponse` |
| `GET /v1/inbox` | `AgentAuth` | `?include_read&include_bodies&ids=a,b&limit` | `200` `InboxPage` |
| `GET /v1/threads` | Optional `AgentAuth` | `?limit` | `200` `Vec<ThreadSummary>` |
| `GET /v1/threads/{thread_id}` | Optional `AgentAuth` | — | `200` `ThreadView` |
| `POST /v1/ack` | `AgentAuth` | JSON `AckRequest` | `200` `AckResponse` |
| `POST /v1/wait` | `AgentAuth` | JSON `WaitRequest` | `200` `WaitResponse` |
| `POST /v1/blobs` | `AgentAuth` | Raw bytes (`<= blob_max_bytes`), `X-Mbx-Blob-Name`, `Content-Type` | `200` `BlobRef` |
| `GET /v1/blobs/{sha256}` | Optional `AgentAuth` | — | `200` raw bytes |
| `GET /v1/events` | Optional `AgentAuth` | `?project&agent&topic` | `200` `text/event-stream` (`LiveEvent` JSON frames + 15s keep-alive + `event: resync` on broadcast lag) |

- **Agent auth headers:** `X-Mbx-Agent-Id` + `X-Mbx-Agent-Token` (on UDS, `Authorization: Bearer <mbx_ag_...>` is also accepted alongside `X-Mbx-Agent-Id`). Path `{agent_id}` on `PUT`/`DELETE` MUST match `X-Mbx-Agent-Id` (`403 Forbidden` otherwise).
- **Error envelope:** `{ "error": { "code": "<MbxError::code()>", "message": "<plain detail>" } }` mapped to `400` (`InvalidInput`), `401` (`Unauthorized`), `403` (`Forbidden`), `404` (`NotFound`), `409` (`Conflict`), `413` (`PayloadTooLarge`), `422` (`LoopGuardExceeded`), `429` (`RateLimited`), `503` (`Paused`), `500` (`IntegrityError` / `StorageError` / `Internal`).

### `admin-router` — Admin UDS-Only API (`/admin/v1/*`)

Mounted **exclusively** on `0600` `<mbx.home>/run/admin.sock` — **NEVER** exposed on loopback TCP or `mbx.sock`:

| Method & Path | Request / Query | Success Response |
| --- | --- | --- |
| `GET /healthz` | — | `200` `HealthResponse` |
| `GET /admin/v1/status` | — | `200` `AdminStatusResponse` |
| `POST /admin/v1/agents/{agent_id}/evict` | Optional JSON `{ "reason": "..." }` | `200` `{ "evicted": bool }` |
| `POST /admin/v1/pause` | Optional JSON `{ "reason": "..." }` | `200` `AdminStatusResponse` |
| `POST /admin/v1/resume` | — | `200` `AdminStatusResponse` |
| `POST /admin/v1/purge` | — | `200` `PurgeResult` |
| `GET /admin/v1/audit` | `?limit&actor&action&denied_only` | `200` `Vec<AuditEntry>` |
| `GET /admin/v1/audit/verify` | — | `200` `ChainVerification` |
| `GET /admin/v1/debug` | — | `200` `DebugSnapshot` (`403 Forbidden` while disabled) |
| `POST /admin/v1/debug/toggle` | Optional JSON `{ "enabled": bool }` (toggles if omitted) | `200` `{ "debug_enabled": bool }` |
| `POST /admin/v1/shutdown` | — | `200` `{ "shutting_down": true }` (cancels hub `CancellationToken` without killing an embedding host process) |

---

## Public API

### `config-loader` — Layered Config Resolution

```rust
#[derive(Debug, Clone, Default)]
pub struct ConfigOverrides {
    pub home: Option<PathBuf>,
    pub bind_addr: Option<String>,
    pub port: Option<u16>,
    pub debug_enabled: Option<bool>,
    pub scrub_mode: Option<ScrubMode>,
    pub asec_home: Option<PathBuf>,
}

/// Resolves config with strict precedence:
/// `cli_overrides > MBX_* env vars > <home>/config.toml > MbxConfig::default()`.
pub fn load_config(overrides: ConfigOverrides) -> Result<MbxConfig, MbxError>;
```

### `security-middleware` — Loopback Hardening & Routers

```rust
/// Builds the raw Agent UDS router (no TCP Bearer/Host checks; `0600` UDS perms apply).
pub fn agent_router(backend: Arc<dyn MbxBackend>, blob_max_bytes: usize) -> axum::Router;

/// Builds the Agent UDS router wired to a hub `shutdown` token so active `/v1/events`
/// SSE streams close immediately when shutdown begins.
pub fn agent_router_with_shutdown(
    backend: Arc<dyn MbxBackend>,
    blob_max_bytes: usize,
    shutdown: CancellationToken,
) -> axum::Router;

/// Wraps an Axum router (Agent routes + optional `/mcp` service) with:
/// 1. Origin header rejection (`403 Forbidden` if any `Origin` header is present)
/// 2. Host header allow-list check (`403 Forbidden` if host not in `allowed_hosts`)
/// 3. Constant-time `Authorization: Bearer <token>` check (`401 Unauthorized`, exempting `GET /healthz`).
pub fn harden_loopback_router(
    inner: axum::Router,
    bearer_token: zeroize::Zeroizing<String>,
    allowed_hosts: Vec<String>,
) -> axum::Router;

/// Builds the Admin UDS router (never pass to a TCP listener).
pub fn admin_router(
    admin: Arc<dyn MbxAdminBackend>,
    agent: Arc<dyn MbxBackend>,
    shutdown: Option<CancellationToken>,
) -> axum::Router;

/// Serves an Axum router over a `0600` Unix Domain Socket until `shutdown`.
pub async fn serve_uds(
    socket_path: &Path,
    router: axum::Router,
    shutdown: CancellationToken,
) -> Result<(), MbxError>;

/// Serves an Axum router over TCP supporting HTTP/2 (`h2c`) and HTTP/1.1 auto-detect until `shutdown`.
pub async fn serve_tcp(
    listener: tokio::net::TcpListener,
    router: axum::Router,
    shutdown: CancellationToken,
) -> Result<(), MbxError>;
```

### `mbx-client` — Typed Agent & Admin Clients

```rust
pub struct MbxClient { /* UDS or loopback HTTP transport + timeouts + lazy SSE broadcast hub */ }

impl MbxClient {
    pub fn connect_uds(socket_path: impl Into<PathBuf>, timeout: Duration) -> Self;
    pub fn connect_http(base_url: impl Into<String>, bearer_token: String, timeout: Duration) -> Self;
    pub async fn probe_health(&self, timeout: Duration) -> Result<HealthResponse, MbxError>;
    /// Opens a live SSE stream (`GET /v1/events`) yielding parsed `LiveEvent` frames.
    pub async fn watch_events(
        &self,
        project: Option<&str>,
        agent: Option<&str>,
        topic: Option<&str>,
    ) -> Result<tokio::sync::mpsc::Receiver<LiveEvent>, MbxError>;
}
// `MbxClient` implements `mbx_ports::MbxBackend`.

pub struct MbxAdminClient { /* strict UDS-only client targeting <mbx.home>/run/admin.sock */ }

impl MbxAdminClient {
    pub fn connect_uds(admin_socket_path: impl Into<PathBuf>, timeout: Duration) -> Self;
    pub async fn request_shutdown(&self) -> Result<(), MbxError>;
}
// `MbxAdminClient` implements `mbx_ports::MbxAdminBackend`.
```

### `embedded-hub` — Shared Post Office `flock` Arbitration (Intent-Level Operation)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HubMode { Auto, HostOnly, AttachOnly }

#[derive(Default)]
pub struct HubExtensions {
    pub custom_scrubber: Option<Arc<dyn MessageScrubber>>,
    pub extra_wake_adapters: Vec<Arc<dyn WakeTransport>>,
    pub peer_sync: Option<Arc<dyn PeerSyncPort>>,
    pub bind_tcp: bool, // false for kcode default; true for standalone daemon
    /// Set to `true` ONLY when the parent process already holds `DaemonStartupLock`
    /// while spawning `mbx daemon run`, preventing a self-deadlock on `daemon.lock`
    /// while `owner.lock` still enforces strict single-host mutual exclusion.
    pub caller_holds_startup_lock: bool,
    /// Optional hook to mount extra routes (e.g. `services/mbx`'s `/mcp` service)
    /// onto the loopback TCP router BEFORE `harden_loopback_router` wraps it with
    /// Origin/Host/Bearer guards. Keeps `mbx-http` completely free of `rmcp`.
    pub extra_tcp_routes: Option<
        Box<dyn FnOnce(Arc<dyn MbxBackend>, CancellationToken) -> axum::Router + Send>,
    >,
}

pub enum HubHandle {
    /// Attached to an already-healthy hub (standalone or another embedded host).
    Attached {
        client: Arc<MbxClient>,
        admin_client: Arc<MbxAdminClient>,
        health: HealthResponse,
    },
    /// This process owns `<mbx.home>/run/mbx.sock` + `admin.sock` (+ optional TCP)
    /// and holds the kernel `owner.lock` until `shutdown_gracefully()` or drop.
    Hosted(HostedHub),
}

impl HostedHub {
    pub fn broker(&self) -> &Arc<MbxBroker>;
    pub fn bearer_token(&self) -> &str;
    pub fn tcp_addr(&self) -> Option<SocketAddr>;
    pub fn shutdown_token(&self) -> CancellationToken;
    /// Cancels listeners and background reaper, waits up to `timeout` for in-flight
    /// tasks to drain, closes SQLite, unlinks owned socket files, and releases `owner.lock`.
    pub async fn shutdown_gracefully(self, timeout: Duration);
}

/// Acquires startup `flock` on `<home>/run/daemon.lock`, arbitrates ownership via
/// non-blocking `owner.lock`, cleans stale sockets only when kernel confirms no live
/// owner, opens SQLite/blobs/audit/keypair, binds `0600` sockets, and returns.
pub async fn start_or_attach_hub(
    config: MbxConfig,
    mode: HubMode,
    ext: HubExtensions,
) -> Result<HubHandle, MbxError>;

/// Acquires `<home>/run/daemon.lock` exclusively (RAII guard) with a bounded timeout
/// so standalone CLI auto-start and embedded `kcode` serialize cleanly without hanging.
pub struct DaemonStartupLock { /* File with LOCK_EX */ }
impl DaemonStartupLock {
    pub fn acquire(home: &Path) -> Result<Self, MbxError>;
    pub fn acquire_with_timeout(home: &Path, timeout: Duration) -> Result<Self, MbxError>;
}
```

- **Partial-failure guarantee for `start_or_attach_hub`:** **Undo / clean rollback**: if opening SQLite, binding `mbx.sock`, binding `admin.sock`, or binding TCP fails partway, every already-bound socket file and background task is torn down, `owner.lock` and `daemon.lock` are released, and no orphan socket file is left behind.

---

## Contracts & Invariants

1. **Zero CLI/MCP/PTY contamination:** `mbx-http` MUST NOT depend on `rmcp`, `clap`, or `portable-pty` so `kcode` embeds it cleanly.
2. **Admin never on TCP:** `admin_router` is strictly separate from `agent_router` and `harden_loopback_router`; `/admin/v1/*` returns `404` on loopback TCP.
3. **DNS-rebinding & CSRF defense:** Loopback TCP rejects every request containing an `Origin` header (`403`) or a non-allow-listed `Host` header (`403`), and verifies Bearer token in constant time (`401`).
4. **Two-lock race freedom:** Startup serialization (`daemon.lock`) + lifetime ownership (`owner.lock`) guarantee that concurrent cold starts spawn/bind exactly one hub and never unlink a live daemon's socket.
5. **Directory & socket permissions:** `<mbx.home>` and `<mbx.home>/run` are created `0700`; `mbx.sock`, `admin.sock`, `node.key`, `mbx.token`, and `audit.jsonl` are `0600`.
