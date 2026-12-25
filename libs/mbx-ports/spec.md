# `mbx-ports` Specification

## Purpose

Defines zero-implementation async and sync port traits breaking all crate dependency cycles between storage (`mbx-store-sqlite`), secret scrubbing (`mbx-scrub-asec`), wake adapters (`mbx-wake`), future P2P sync (`mbx-mesh`), the core broker (`mbx-broker`), HTTP transport (`mbx-http`), and MCP (`mbx-mcp`).

- **Kind:** New interface library (Tier 1)
- **Internal dependencies:** `mbx-types`, `mbx-audit`, `mbx-blobs`
- **Owned config keys:** None
- **Isolation guarantee:** Does NOT depend on `mbx-crypto`, `sqlx`, `axum`, or `rmcp`. Segregates `MbxAdminBackend` from `MbxBackend` so `mbx-mcp` cannot invoke admin operations at compile time.

---

## Public Data Structures

```rust
/// Stored agent record pairing the public signed AgentCard with server-only auth state.
#[derive(Debug, Clone)]
pub struct StoredAgent {
    pub card: AgentCard,
    pub token_hash: String,
    pub last_change_seq: i64,
}

/// Public card paired with its monotonic `last_change_seq` for single-query delta discovery.
#[derive(Debug, Clone)]
pub struct AgentWithChangeSeq {
    pub card: AgentCard,
    pub last_change_seq: i64,
}

#[derive(Debug, Clone)]
pub struct RegisterAgentStoreInput {
    pub card: AgentCard,
    pub token_hash: String,
    pub default_subscription: Subscription,
    pub now: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RegisterAgentStoreResult {
    pub card: AgentCard,
    pub default_subscription_id: String,
    pub peer_cursor: i64,
    pub active_peers: Vec<AgentCard>,
}

#[derive(Debug, Clone)]
pub struct UpdateCardStoreResult {
    pub card: AgentCard,
    pub change_seq: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewFeedEventDraft {
    pub event_id: String,
    pub publisher_id: String,
    pub topic: String,
    pub kind: String,
    pub severity: UpdateSeverity,
    pub summary: String,
    pub body_md: Option<String>,
    pub blobs: Vec<BlobRef>,
}

#[derive(Debug, Clone)]
pub struct FeedDeliveryRecord {
    pub delivery_seq: i64,
    pub subscription_id: String,
    pub event: FeedEvent,
    pub read_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct MessageDeliveryRecord {
    pub delivery_id: i64,
    pub message: DirectMessage,
    pub read_at: Option<DateTime<Utc>>,
    pub acked_at: Option<DateTime<Utc>>,
    pub wake_status: Option<WakeStatus>,
}

#[derive(Debug, Clone, Default)]
pub struct AgentCursor {
    pub agent_id: String,
    pub seen_peer_seq: i64,
    pub read_delivery_seq: i64,
    pub last_wake_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct AckStoreResult {
    pub acked_messages: usize,
    pub read_delivery_seq: i64,
    pub seen_peer_seq: i64,
}

#[derive(Debug, Clone)]
pub struct PurgeStoreResult {
    pub messages_deleted: usize,
    pub feed_events_deleted: usize,
    pub offline_agents_deleted: usize,
    pub referenced_blobs: HashSet<String>,
}

#[derive(Debug, Clone, Default)]
pub struct StorageStats {
    pub active_agents: usize,
    pub offline_agents: usize,
    pub subscriptions: usize,
    pub messages: usize,
    pub feed_events: usize,
    pub wal_mode: bool,
}
```

---

## Public Port Traits

### `payload-signer` — Synchronous Signing Hook

```rust
/// Pure CPU signing callback passed into transactional store commits without
/// exposing private key types (`mbx-crypto`) to `mbx-ports` or `mbx-mcp`.
pub trait PayloadSigner: Send + Sync {
    fn sign(&self, payload: &[u8]) -> String;
}
```

### `mbx-store` — Durable Storage Port

```rust
#[async_trait]
pub trait MbxStore: Send + Sync + 'static {
    // Agents & Presence
    async fn register_agent_tx(
        &self,
        input: RegisterAgentStoreInput,
    ) -> Result<RegisterAgentStoreResult, MbxError>;
    async fn get_agent(&self, agent_id: &str) -> Result<Option<StoredAgent>, MbxError>;
    async fn update_agent_card_tx(
        &self,
        agent_id: &str,
        card: &AgentCard,
        material_change: bool,
        now: DateTime<Utc>,
    ) -> Result<UpdateCardStoreResult, MbxError>;
    async fn touch_agent_expiry(
        &self,
        agent_id: &str,
        updated_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<(), MbxError>;
    async fn mark_agent_offline_tx(
        &self,
        agent_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<PeerChangeRecord>, MbxError>;
    async fn list_agents(&self, include_offline: bool) -> Result<Vec<AgentWithChangeSeq>, MbxError>;
    async fn list_active_agents_for_reap(&self) -> Result<Vec<AgentCard>, MbxError>;
    async fn list_peer_changes_since(
        &self,
        after_seq: i64,
    ) -> Result<(i64, Vec<PeerChangeRecord>), MbxError>;
    async fn latest_peer_change_seq(&self) -> Result<i64, MbxError>;
    async fn get_cursor(&self, agent_id: &str) -> Result<AgentCursor, MbxError>;

    // Subscriptions
    async fn create_subscription(&self, sub: &Subscription) -> Result<Subscription, MbxError>;
    async fn delete_subscription(
        &self,
        subscriber_id: &str,
        subscription_id: &str,
    ) -> Result<bool, MbxError>;
    async fn list_subscriptions_for_subscriber(
        &self,
        subscriber_id: &str,
    ) -> Result<Vec<Subscription>, MbxError>;
    async fn list_all_subscriptions(&self) -> Result<Vec<Subscription>, MbxError>;

    // Causal Feeds
    async fn append_feed_event_tx(
        &self,
        draft: NewFeedEventDraft,
        matching_subscribers: &[(String, String)], // (subscriber_id, subscription_id)
        signer: &dyn PayloadSigner,
        now: DateTime<Utc>,
    ) -> Result<FeedEvent, MbxError>;
    async fn list_feed_events_for_publisher(
        &self,
        publisher_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<FeedEvent>, MbxError>;
    async fn list_feed_deliveries_for_subscriber(
        &self,
        subscriber_id: &str,
        include_read: bool,
        limit: usize,
    ) -> Result<Vec<FeedDeliveryRecord>, MbxError>;
    async fn count_unread_feed_deliveries(&self, subscriber_id: &str) -> Result<u64, MbxError>;

    // Direct & Threaded Messages
    async fn create_message_tx(
        &self,
        message: &DirectMessage,
        thread_subject: &str,
        now: DateTime<Utc>,
    ) -> Result<(), MbxError>;
    async fn update_message_wake_status(
        &self,
        message_id: &str,
        recipient_id: &str,
        status: WakeStatus,
    ) -> Result<(), MbxError>;
    async fn get_message(&self, message_id: &str) -> Result<Option<DirectMessage>, MbxError>;
    async fn get_thread(&self, thread_id: &str) -> Result<Option<ThreadView>, MbxError>;
    async fn list_threads(&self, limit: usize) -> Result<Vec<ThreadSummary>, MbxError>;
    async fn list_inbox_messages(
        &self,
        recipient_id: &str,
        include_read: bool,
        specific_ids: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<MessageDeliveryRecord>, MbxError>;
    async fn count_unread_messages(&self, recipient_id: &str) -> Result<u64, MbxError>;

    // Cursors, Wake Cooldown & Retention
    async fn ack_tx(
        &self,
        agent_id: &str,
        message_ids: &[String],
        up_to_feed_delivery_seq: Option<i64>,
        peer_cursor: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<AckStoreResult, MbxError>;
    async fn record_wake_time(&self, agent_id: &str, woken_at: DateTime<Utc>) -> Result<(), MbxError>;
    async fn count_unreported_peers(&self, agent_id: &str) -> Result<u64, MbxError>;
    async fn purge_expired_tx(
        &self,
        now: DateTime<Utc>,
        retention_cutoff: DateTime<Utc>,
    ) -> Result<PurgeStoreResult, MbxError>;
    async fn storage_stats(&self) -> Result<StorageStats, MbxError>;
}
```

### `message-scrubber` — Secret Scrubbing Port

```rust
#[async_trait]
pub trait MessageScrubber: Send + Sync + 'static {
    /// Scrubs text before storage. Never fails closed on transient scrubber outage;
    /// returns `ScrubOutcome { degraded: true, .. }` on graceful fallback.
    async fn scrub(&self, text: &str) -> ScrubOutcome;

    /// Reports current scrubber availability for `/healthz` and `mbx doctor`.
    async fn health(&self) -> ScrubberHealth;
}

/// Pass-through scrubber used when `mbx.scrub.mode = off` or in isolated unit tests.
pub struct NoopScrubber;
```

### `wake-transport` — Harness Wake & Steer Port

```rust
#[async_trait]
pub trait WakeTransport: Send + Sync + 'static {
    fn strategy(&self) -> WakeStrategy;

    /// Wakes an idle peer so it continues its session and reads unread mail/updates.
    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult;

    /// Steers a busy mid-turn peer on urgent messages. Default returns `Unsupported`.
    async fn steer(&self, _target: &WakeTarget, _signal: &WakeSignal) -> WakeAttemptResult {
        WakeAttemptResult::unsupported()
    }
}
```

### `peer-sync-port` — Phase 2 P2P Sync Hook

```rust
#[async_trait]
pub trait PeerSyncPort: Send + Sync + 'static {
    async fn on_card_committed(&self, card: &AgentCard) -> Result<(), MbxError>;
    async fn on_feed_committed(&self, event: &FeedEvent) -> Result<(), MbxError>;
    async fn on_peer_left(&self, agent_id: &str) -> Result<(), MbxError>;
}

/// Default v1 local-only no-op implementation.
pub struct NoopPeerSync;
```

### `mbx-backend` — Transport-Free Agent & Admin Broker Ports

```rust
/// Agent-facing operations consumed by `mbx-mcp`, `mbx-http` Agent router, CLI, and `kcode`.
#[async_trait]
pub trait MbxBackend: Send + Sync + 'static {
    async fn register_and_discover(&self, req: RegisterRequest) -> Result<RegisterResponse, MbxError>;
    async fn advertise_agent(
        &self,
        auth: &AgentAuth,
        req: AdvertiseRequest,
    ) -> Result<AdvertiseResponse, MbxError>;
    async fn discover_peers(
        &self,
        auth: Option<&AgentAuth>,
        req: DiscoverRequest,
    ) -> Result<DiscoverResponse, MbxError>;
    async fn subscribe(
        &self,
        auth: &AgentAuth,
        req: SubscribeRequest,
    ) -> Result<SubscribeResponse, MbxError>;
    async fn unsubscribe(
        &self,
        auth: &AgentAuth,
        subscription_id: &str,
    ) -> Result<PiggybackMeta, MbxError>;
    async fn list_subscriptions(&self, auth: &AgentAuth) -> Result<Vec<Subscription>, MbxError>;
    async fn publish_and_notify(
        &self,
        auth: &AgentAuth,
        req: PublishRequest,
    ) -> Result<PublishResponse, MbxError>;
    async fn send_and_wake(
        &self,
        auth: &AgentAuth,
        req: SendRequest,
    ) -> Result<SendResponse, MbxError>;
    async fn read_inbox(
        &self,
        auth: &AgentAuth,
        req: InboxRequest,
    ) -> Result<InboxPage, MbxError>;
    async fn read_thread(
        &self,
        auth: Option<&AgentAuth>,
        thread_id: &str,
    ) -> Result<ThreadView, MbxError>;
    async fn list_threads(&self, limit: usize) -> Result<Vec<ThreadSummary>, MbxError>;
    async fn ack(&self, auth: &AgentAuth, req: AckRequest) -> Result<AckResponse, MbxError>;
    async fn wait_for_events(
        &self,
        auth: &AgentAuth,
        req: WaitRequest,
    ) -> Result<WaitResponse, MbxError>;
    async fn put_blob(
        &self,
        auth: &AgentAuth,
        name: String,
        mime_type: String,
        bytes: Vec<u8>,
    ) -> Result<BlobRef, MbxError>;
    async fn get_blob(&self, auth: Option<&AgentAuth>, sha256: &str) -> Result<Vec<u8>, MbxError>;
    async fn unregister_agent(
        &self,
        auth: &AgentAuth,
        reason: Option<String>,
    ) -> Result<(), MbxError>;
    fn subscribe_live_events(&self) -> tokio::sync::broadcast::Receiver<LiveEvent>;
    async fn health(&self) -> Result<HealthResponse, MbxError>;
}

/// Admin-only operations mounted exclusively on `0600` Admin UDS (never exposed to `mbx-mcp` or TCP).
#[async_trait]
pub trait MbxAdminBackend: Send + Sync + 'static {
    async fn admin_status(&self) -> Result<AdminStatusResponse, MbxError>;
    async fn evict_agent(&self, agent_id: &str, reason: Option<String>) -> Result<bool, MbxError>;
    async fn pause(&self, reason: Option<String>) -> Result<AdminStatusResponse, MbxError>;
    async fn resume(&self) -> Result<AdminStatusResponse, MbxError>;
    async fn purge_expired(&self) -> Result<PurgeResult, MbxError>;
    async fn recent_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, MbxError>;
    async fn verify_audit(&self) -> Result<ChainVerification, MbxError>;
    async fn debug_snapshot(&self) -> Result<DebugSnapshot, MbxError>;
    async fn set_debug_enabled(&self, enabled: bool) -> Result<bool, MbxError>;
}
```

---

## Contracts & Invariants

1. **Zero business logic:** `mbx-ports` contains only trait definitions, store/port transfer structs, and trivial `NoopScrubber` / `NoopPeerSync` stubs.
2. **Compile-time admin isolation:** `MbxAdminBackend` is a distinct trait from `MbxBackend`; consumers holding only `Arc<dyn MbxBackend>` (notably `mbx-mcp`) cannot call admin operations.
3. **Linearizable store contract:** Every `*_tx` method in `MbxStore` MUST commit atomically so any subsequent read immediately observes the committed state.
4. **Infallible degradation on scrubbing:** `MessageScrubber::scrub` returns `ScrubOutcome` (never `Err`), preventing an offline `asec` daemon from blocking agent messaging.
