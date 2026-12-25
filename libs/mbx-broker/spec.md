# `mbx-broker` Specification

## Purpose

Implements the pure, transport-free core engine of `mbx` (`MbxBackend` + `MbxAdminBackend`) over `mbx-ports` traits: agent registration and delta discovery, presence/reaping, deliberate pub/sub routing with rate limiting and burst coalescing, direct/threaded messaging with loop-guard and idle-wake/mid-turn-steer orchestration, lazy blob handling, live event broadcasting, and tamper-evident auditing.

- **Kind:** Composition library (Tier 3)
- **Internal dependencies:** `mbx-types`, `mbx-clock`, `mbx-crypto`, `mbx-audit`, `mbx-blobs`, `mbx-ports`, `mbx-project-detect`, `mbx-wake`
- **Owned config keys:** Enforces `mbx.presence.*`, `mbx.limits.*`, `mbx.pubsub.*`, `mbx.store.retention_days`, and `mbx.debug.enabled` from `MbxConfig`.

---

## Public Construction & Background Lifecycle

```rust
pub struct MbxBrokerDeps {
    pub config: MbxConfig,
    pub store: Arc<dyn MbxStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub audit: Arc<AuditLog>,
    pub clock: Arc<dyn Clock>,
    pub keypair: Arc<NodeKeypair>,
    pub scrubber: Arc<dyn MessageScrubber>,
    pub wake: Arc<WakeCoordinator>,
    pub process_probe: Arc<dyn ProcessProbe>,
    pub peer_sync: Arc<dyn PeerSyncPort>,
}

pub struct MbxBroker { /* Arc-wrapped inner state, pause flag, debug flag, rate/coalesce trackers, broadcast::Sender<LiveEvent>, recent wakes ring */ }

impl MbxBroker {
    /// Validates `deps.config` and constructs a ready-to-serve broker.
    pub fn new(deps: MbxBrokerDeps) -> Result<Self, MbxError>;

    /// Spawns background PID/TTL reaping (`reap_interval_ms`) and periodic
    /// retention cleanup until `shutdown` signals `true` (or sender drops).
    pub fn spawn_maintenance(
        self: &Arc<Self>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()>;

    /// Executes one synchronous reaping pass (also callable directly in tests with `FakeClock` + `FakeProcessProbe`).
    pub async fn reap_dead_peers(&self) -> Result<Vec<PeerChangeRecord>, MbxError>;
}
```

Implements `mbx_ports::MbxBackend` and `mbx_ports::MbxAdminBackend`.

---

## Intent-Level Operations (with Partial-Failure Guarantees)

### `register-and-discover` — `MbxBackend::register_and_discover` (W2)

- **Behavior:**
  1. Validates/inspects `req.project_dir` via `mbx-project-detect::detect_project` when Git/stack metadata was omitted, merging optional `.mbx.toml` defaults (`default_capabilities`, `workspace`, `extra_swarms`, `summary`).
  2. Resolves `agent_id` (validating caller-provided ID with `validate_agent_id`, or deriving a readable slug via `suggest_agent_id` and disambiguating `-2`, `-3`, ... on conflict when caller omitted `agent_id`).
  3. Validates `wake.endpoint` via `mbx_wake::parse_local_endpoint` whenever `wake.strategy != None && endpoint.is_some()` (rejects non-loopback SSRF URLs upfront with `MbxError::InvalidInput`).
  4. Derives canonical Swarm Keys (`derive_swarm_keys`), mints a fresh `mbx_ag_...` token and SHA-256 `token_hash`, constructs `AgentCard` (`seq = 1`, `expires_at = now + card_ttl_secs`), and signs `canonical_signing_bytes()` with `NodeKeypair`.
  5. Builds the default lifecycle subscription (`lifecycle_events: [PeerJoined, PeerLeft]`, no feed topics).
  6. Commits atomically via `store.register_agent_tx`.
  7. Ranks active other peers by `swarm_affinity_score` descending into `newly_discovered_peers`, broadcasts `LiveEvent::PeerJoined`, calls `peer_sync.on_card_committed`, and appends `AuditAction::Register`.
- **Partial-failure guarantee:** **All-or-nothing** through SQLite commit (any validation error or `Conflict` leaves zero rows mutated). Post-commit `peer_sync` or `audit` warnings are logged without rolling back the registration.

### `publish-and-notify` — `MbxBackend::publish_and_notify` (W4)

- **Behavior:**
  1. Rejects with `MbxError::Paused` if broker is paused.
  2. Authenticates caller (`AgentAuth`), refreshes `expires_at`, validates `req.topic`, enforces `summary.len() + body_md.len() <= inline_body_max_bytes` (returning `PayloadTooLarge` with blob hint), and verifies all referenced `BlobRef.sha256` exist in `BlobStore`.
  3. Scrubs `summary` and `body_md` via `MessageScrubber` (auditing `ScrubRedaction` when `redacted_count > 0`, never failing closed on scrubber outage).
  4. Evaluates all stored subscriptions via `CompiledSubscriptionFilter::matches_feed`, excluding the publisher itself and enforcing each subscription's sliding-window `max_rate_per_min` (using `Clock::monotonic_ms()`).
  5. Atomically appends causal hash-linked `FeedEvent` + `feed_deliveries` via `store.append_feed_event_tx` using a `NodeKeypair`-backed `PayloadSigner`.
  6. Always emits `LiveEvent::FeedPublished` to `live_tx` (even when `subscriber_ids` is empty so `mbx watch` sees every publish) and applies per-subscription `coalesce_window_ms` to routine wake suppression.
  7. For each matched subscriber where `severity` is `High`/`Urgent` or `sub.wake_on_routine == true`, loads subscriber's card + `last_wake_at`, invokes `WakeCoordinator::dispatch` (never blocking rollback), persists `last_wake_at` on `Woken`/`Steered`, records outcome in recent-wakes ring, and emits `LiveEvent::WakeDispatched`.
  8. Invokes `peer_sync.on_feed_committed` and appends `AuditAction::Publish`.
- **Partial-failure guarantee:** **Durable-first / safe retry**: validation, auth, blob existence, and pause checks run before SQLite commit; once `append_feed_event_tx` commits, the causal entry and subscriber deliveries are permanent and NEVER rolled back on scrubber degradation, wake failure, or `peer_sync` error.

### `send-and-wake` — `MbxBackend::send_and_wake` (W5)

- **Behavior:**
  1. Rejects with `MbxError::Paused` if broker is paused.
  2. Authenticates caller (`AgentAuth` — anti-spoofing: `message.from` is strictly `auth.agent_id`); refreshes `expires_at`.
  3. Deduplicates `req.to`, enforces `1 <= recipients.len() <= max_recipients`, verifies every recipient exists in `store` (`MbxError::NotFound`), enforces `subject.len() + body_md.len() <= inline_body_max_bytes`, and verifies every `BlobRef.sha256` exists in `BlobStore`.
  4. If `req.reply_to` is present: loads parent message (`NotFound` if missing), inherits `thread_id` (or validates explicit `req.thread_id == parent.thread_id`), computes `hop_count = parent.hop_count + 1`, computes `effective_max_hops = min(parent.max_hops, req.max_hops.unwrap_or(config.default_max_hops), 32)`, and rejects with `MbxError::LoopGuardExceeded` (auditing `AuditAction::LoopGuardBlocked`) if `hop_count >= effective_max_hops`.
  5. Scrubs `subject` and `body_md` via `MessageScrubber` (auditing `ScrubRedaction` when `redacted_count > 0`).
  6. Signs `DirectMessage::canonical_signing_bytes()` with `NodeKeypair` and commits atomically via `store.create_message_tx`.
  7. Emits `LiveEvent::MessageSent`.
  8. For each recipient, loads `last_wake_at`, calls `WakeCoordinator::dispatch` (idle → wake, busy + urgent → steer, busy + normal → queued), persists `wake_status` via `store.update_message_wake_status`, persists `last_wake_at` on `Woken`/`Steered`, records outcome in recent-wakes ring, emits `LiveEvent::WakeDispatched`, and appends `AuditAction::WakeAttempt` + `AuditAction::Send`.
- **Partial-failure guarantee:** **Durable-first (no rollback on wake failure)**: every pre-commit check is all-or-nothing; once `create_message_tx` commits, recipient inbox records remain durable regardless of individual wake failures (`SendResponse.wake_results` surfaces exact per-recipient status).

### `reap-dead-peers` — `MbxBroker::reap_dead_peers` (W3)

- **Behavior:** Lists non-offline agents, identifies any agent whose `expires_at <= clock.now_utc()` OR whose `pid` is `Some(pid)` with `!process_probe.is_pid_alive(pid)`, transitions each atomically via `store.mark_agent_offline_tx`, broadcasts `LiveEvent::PeerLeft`, and notifies `peer_sync.on_peer_left`.
- **Partial-failure guarantee:** **Idempotent & safe retry**: each peer transitions independently; already-offline peers emit zero duplicate events; any per-peer error is logged without halting the remaining pass.

---

## Primitives

### `auth-and-presence` — Authentication, `advertise_agent`, `discover_peers`, `unregister_agent`

- **Auth enforcement:** Constant-time token check (`mbx_crypto::constant_time_token_eq`) against `StoredAgent.token_hash`; mismatches audit `AuditAction::AuthDenied` (never logging the raw token) and return `MbxError::Unauthorized` / `MbxError::Forbidden`. Offline agents cannot perform authenticated writes until re-registered.
- **`advertise_agent`:** Updates mutable fields (`status`, `accepting_work`, `summary`, `current_task`, `capabilities`, `runtime`, `wake`, `git_branch`), validates any new `wake.endpoint`, increments `seq`, re-signs, commits via `update_agent_card_tx`, broadcasts `LiveEvent::PeerUpdated` on material change.
- **`discover_peers`:** Filters by `capability`, `model` (`current_model` OR `available_models`), `harness`, `git_repo`, and compiled `project_glob`; ranks descending by `(swarm_affinity_score, registered_at DESC)`; computes delta `newly_discovered_peers` (`last_change_seq > seen_peer_seq` and `agent_id != caller`).
- **`unregister_agent`:** Atomically marks caller `offline`, broadcasts `LiveEvent::PeerLeft`, notifies `peer_sync`, audits `AuditAction::Unregister`.

### `subscriptions-and-inbox` — `subscribe`, `unsubscribe`, `list_subscriptions`, `read_inbox`, `read_thread`, `list_threads`, `ack`

- `subscribe` validates non-empty filter and compiles `CompiledSubscriptionFilter` upfront.
- `read_inbox` merges unread/requested messages and subscribed feed deliveries (including `ev_*` feed lookups when `ids` is set), truncates previews via `truncate_preview` to `inbox_preview_chars`, omits `body_md` unless `include_bodies || ids.is_some()`, computes `latest_feed_delivery_seq` only over the contiguous unread prefix returned after `limit` truncation, and **never mutates read state**.
- `ack` advances message read/ack timestamps, `read_delivery_seq`, and `seen_peer_seq` monotonically.

### `wait-and-blobs` — `wait_for_events`, `put_blob`, `get_blob`, `subscribe_live_events`, `health`

- `wait_for_events` subscribes to `broadcast::Sender<LiveEvent>` BEFORE checking already-pending matching messages/feeds/unreported peers in `MbxStore` (preventing lost-wakeup races) and awaiting deadline (`1..=600s`), respects compiled lifecycle subscriptions when `include_peer_events` is true, handles `RecvError::Lagged` via store resync, and always returns within deadline with fresh `_mbx`.
- `put_blob` / `get_blob` enforce size limits and map `BlobError::DigestMismatch` → `MbxError::IntegrityError`.
- `health` reports `node_id`, `uptime_secs`, `active_agents`, `paused`, and `scrubber.health()`.

### `admin-ops` — `MbxAdminBackend` Operations (W8)

- `admin_status`: combines `store.storage_stats()`, `blobs.stats()`, `scrubber.health()`, `paused`, `debug_enabled`.
- `evict_agent`: force-marks target `offline`, broadcasts `PeerLeft`, audits `AuditAction::Evict`.
- `pause` / `resume`: toggles atomic pause state, broadcasts `LiveEvent::BrokerPaused`, audits `AdminPause` / `AdminResume`.
- `purge_expired`: runs `store.purge_expired_tx(now, now - retention_days)` followed by `blobs.gc_unreferenced(&referenced_blobs, cutoff)`, audits `AdminPurge`.
- `recent_audit` / `verify_audit`: delegates to `AuditLog`.
- `debug_snapshot` / `set_debug_enabled`: `debug_snapshot` returns `MbxError::Forbidden` while disabled (`mbx.debug.enabled` defaults to `false`), and returns sanitized live state (zero tokens/secrets) when enabled; toggling audits `AdminDebugToggle`.

---

## Contracts & Invariants

1. **Zero transport coupling:** `mbx-broker` imports no HTTP, UDS, MCP, CLI, or PTY crates.
2. **Anti-spoofing:** Every authenticated write binds `sender`/`publisher`/`subscriber` exclusively from verified `AgentAuth`, never from spoofable payload fields.
3. **Channel lag safety:** `wait_for_events` handles `broadcast::error::RecvError::Lagged` cleanly via store resync instead of failing or stalling.
4. **No secret leakage:** Raw `agent_token` values are never stored, audited, logged, or included in `DebugSnapshot` or `LiveEvent`.
5. **Lock-free I/O:** No `Mutex` / `RwLock` inside `MbxBroker` is ever held across `.await` points (all async store/scrubber/wake calls execute outside short synchronous lock guards).
