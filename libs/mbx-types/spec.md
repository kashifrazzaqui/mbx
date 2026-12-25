# `mbx-types` Specification

## Purpose

Defines every pure domain model, wire DTO, Swarm Key derivation, compiled subscription matcher, canonical signing/hash byte serialization, typed error envelope, and flat dot-namespaced configuration schema for `mbx`. Zero I/O and zero async runtime dependencies.

- **Kind:** New leaf library (`serde`, `serde_json`, `schemars`, `chrono`, `uuid`, `globset`, `sha2`, `hex`, `thiserror`) (Tier 0)
- **Internal dependencies:** None

---

## Owned Configuration Keys (`MbxConfig`)

All 27 keys are optional with documented defaults (`Default for MbxConfig`):

| Key | Type | Default |
| --- | --- | --- |
| `mbx.home` | `PathBuf` | `~/.mbx` |
| `mbx.http.bind_addr` | `String` | `"127.0.0.1"` |
| `mbx.http.port` | `u16` | `8775` |
| `mbx.http.allowed_hosts` | `Vec<String>` | `["127.0.0.1", "localhost"]` |
| `mbx.daemon.probe_timeout_ms` | `u64` | `250` |
| `mbx.daemon.startup_timeout_ms` | `u64` | `3000` |
| `mbx.daemon.startup_poll_ms` | `u64` | `40` |
| `mbx.store.sqlite_busy_timeout_ms` | `u64` | `5000` |
| `mbx.store.retention_days` | `u64` | `7` |
| `mbx.presence.card_ttl_secs` | `u64` | `300` |
| `mbx.presence.reap_interval_ms` | `u64` | `10000` |
| `mbx.limits.inline_body_max_bytes` | `usize` | `16384` |
| `mbx.limits.blob_max_bytes` | `usize` | `4194304` |
| `mbx.limits.max_recipients` | `usize` | `10` |
| `mbx.limits.default_max_hops` | `u32` | `8` (hard cap `32`) |
| `mbx.limits.inbox_preview_chars` | `usize` | `120` |
| `mbx.limits.wait_max_secs` | `u64` | `120` |
| `mbx.pubsub.default_coalesce_window_ms` | `u64` | `2000` |
| `mbx.pubsub.default_max_rate_per_min` | `u32` | `30` |
| `mbx.wake.default_policy` | `WakePolicy` | `DirectAndUrgent` |
| `mbx.wake.default_cooldown_secs` | `u64` | `10` |
| `mbx.wake.request_timeout_ms` | `u64` | `3000` |
| `mbx.wake.pty_idle_ms` | `u64` | `1500` |
| `mbx.scrub.mode` | `ScrubMode` | `Asec` (`Asec \| Off`) |
| `mbx.scrub.asec_home` | `PathBuf` | `~/.agent-secrets` |
| `mbx.scrub.timeout_ms` | `u64` | `200` |
| `mbx.debug.enabled` | `bool` | `false` |

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScrubMode { Asec, Off }

impl MbxConfig {
    pub fn with_home(home: PathBuf) -> Self;
    pub fn validate(&self) -> Result<(), MbxError>;
}
```

---

## Public Data Structures & API

### `agent-card` — Agent Card, Auth, Runtime & Domain Capabilities

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentAuth {
    pub agent_id: String,
    pub agent_token: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus { Active, Busy, Idle, Offline }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DomainCapability {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

/// Accepts either shorthand `"api-schema"` or structured `DomainCapability`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum DomainCapabilityInput {
    Name(String),
    Full(DomainCapability),
}

impl DomainCapabilityInput {
    pub fn into_capability(self) -> DomainCapability;
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RuntimeCapabilities {
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakeStrategy {
    None, InProcess, CodexWs, OpenCodeHttp, AcpPrompt, ClaudeChannel, PtyControl, Webhook
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakePolicy { DirectAndUrgent, AllSubscribed, ManualOnly }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WakeDescriptor {
    pub strategy: WakeStrategy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token_env: Option<String>,
    pub policy: WakePolicy,
    pub cooldown_secs: u64,
}

impl Default for WakeDescriptor {
    fn default() -> Self; // strategy: None, policy: DirectAndUrgent, cooldown_secs: 10
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentCard {
    pub agent_id: String,
    pub session_uuid: String,
    pub node_id: String,
    pub public_key: String,
    pub seq: u64,
    pub project_dir: String,
    pub git_root: Option<String>,
    pub git_repo: Option<String>,
    pub git_branch: Option<String>,
    pub detected_stack: Vec<String>,
    pub runtime: RuntimeCapabilities,
    pub capabilities: Vec<DomainCapability>,
    pub swarms: Vec<String>,
    pub wake: WakeDescriptor,
    pub pid: Option<u32>,
    pub status: AgentStatus,
    pub accepting_work: bool,
    pub summary: String,
    pub current_task: Option<String>,
    pub registered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub signature: String,
}
```

Methods on `AgentCard`:
- `pub fn canonical_signing_bytes(&self) -> Vec<u8>` — deterministic canonical JSON bytes over all fields except `signature`.
- `pub fn is_material_change(&self, prev: &AgentCard) -> bool` — returns `true` if `project_dir`, `git_branch`, `runtime`, `capabilities`, `status`, `accepting_work`, `summary`, or `current_task` changed.

### `swarm-keys` — Canonical Swarm Key Derivation & Ranking

```rust
pub fn derive_swarm_keys(
    project_dir: &str,
    git_repo: Option<&str>,
    capabilities: &[DomainCapability],
    extra_swarms: &[String],
) -> Vec<String>;

pub fn swarm_affinity_score(mine: &[String], peer: &[String]) -> u32;
```

- Always includes `"machine:local"`, `"dir:<sha256_16(project_dir)>"`, optional `"repo:<sha256_16(normalized_git_repo)>"`, `"cap:<lowercased_name>"` for each capability, and deduplicated `extra_swarms` (e.g. `"workspace:<slug>"`).
- Affinity weights: shared `dir:` (`+100`), shared `repo:` (`+50`), shared `workspace:` (`+30`), each shared `cap:` (`+10`), shared `machine:` (`+1`).

### `subscription-matcher` — Subscriptions & Compiled `globset` Filtering

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleEventKind { PeerJoined, PeerUpdated, PeerLeft }

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SubscriptionFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_glob: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<String>,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub lifecycle_events: Vec<LifecycleEventKind>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Subscription {
    pub subscription_id: String,
    pub subscriber_id: String,
    pub filter: SubscriptionFilter,
    pub wake_on_routine: bool,
    pub coalesce_window_ms: u64,
    pub max_rate_per_min: u32,
    pub created_at: DateTime<Utc>,
}

pub struct CompiledSubscriptionFilter { /* compiled globset::GlobSet */ }

impl CompiledSubscriptionFilter {
    pub fn compile(filter: &SubscriptionFilter) -> Result<Self, MbxError>;
    pub fn matches_feed(&self, publisher: &AgentCard, topic: &str) -> bool;
    pub fn matches_lifecycle(&self, peer: &AgentCard, kind: LifecycleEventKind) -> bool;
}
```

- All non-null/non-empty fields in `SubscriptionFilter` combine with logical **AND**.
- Feed subscriptions with empty `topics` match all topics only when at least one publisher/project/repo/capability filter is set; `matches_feed` returns `false` if the subscription is lifecycle-only (only `lifecycle_events` set and no feed criteria).
- Invalid glob syntax returns `MbxError::InvalidInput`.

### `messages-and-feeds` — Messages, Causal Feeds, Blobs, Scrub, Wake & Live Events

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MessagePriority { Normal, Urgent }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum UpdateSeverity { Low, Normal, High, Urgent }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BlobRef {
    pub sha256: String,
    pub name: String,
    pub mime_type: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FeedEvent {
    pub global_seq: i64,
    pub event_id: String,
    pub publisher_id: String,
    pub publisher_seq: u64,
    pub prev_hash: String,
    pub entry_hash: String,
    pub topic: String,
    pub kind: String,
    pub severity: UpdateSeverity,
    pub summary: String,
    pub body_md: Option<String>,
    pub blobs: Vec<BlobRef>,
    pub signature: String,
    pub created_at: DateTime<Utc>,
}

impl FeedEvent {
    /// Deterministic SHA-256 hex digest over `(event_id, publisher_id, publisher_seq,
    /// prev_hash, topic, kind, severity, summary, body_md, blobs, created_at)`.
    pub fn compute_entry_hash(&self) -> String;
    /// Deterministic canonical JSON bytes for Ed25519 signing (excludes `global_seq` and `signature`).
    pub fn canonical_signing_bytes(&self) -> Vec<u8>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectMessage {
    pub message_id: String,
    pub thread_id: String,
    pub reply_to: Option<String>,
    pub from: String,
    pub to: Vec<String>,
    pub subject: String,
    pub body_md: String,
    pub priority: MessagePriority,
    pub ack_required: bool,
    pub blobs: Vec<BlobRef>,
    pub hop_count: u32,
    pub max_hops: u32,
    pub signature: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

impl DirectMessage {
    /// Deterministic canonical JSON bytes for Ed25519 signing (excludes `signature`).
    pub fn canonical_signing_bytes(&self) -> Vec<u8>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ScrubOutcome {
    pub text: String,
    pub redacted_count: usize,
    pub degraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScrubberStatus { Healthy, Unavailable, Disabled }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ScrubberHealth {
    pub status: ScrubberStatus,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakeStatus { NotNeeded, Woken, Steered, Queued, CooldownSkipped, Failed }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WakeOutcome {
    pub recipient_id: String,
    pub strategy: WakeStrategy,
    pub status: WakeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeTarget {
    pub agent_id: String,
    pub status: AgentStatus,
    pub wake: WakeDescriptor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakeTriggerKind { DirectMessage, FeedUpdate }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WakeSignal {
    pub trigger: WakeTriggerKind,
    pub urgent: bool,
    pub sender_id: String,
    pub summary: String,
    pub prompt: String,
    pub reference_id: String,
    pub thread_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeAttemptResult {
    Woken { detail: Option<String> },
    Steered { detail: Option<String> },
    Unsupported,
    Failed { detail: String },
}

impl WakeAttemptResult {
    pub fn unsupported() -> Self { Self::Unsupported }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PeerChangeRecord {
    pub change_seq: i64,
    pub agent_id: String,
    pub event_kind: LifecycleEventKind,
    pub card: AgentCard,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DiscoveredPeer {
    pub card: AgentCard,
    pub affinity_score: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PiggybackMeta {
    pub agent_id: String,
    pub unread_messages: u64,
    pub unread_updates: u64,
    pub unreported_peers: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum LiveEvent {
    PeerJoined { change_seq: i64, card: AgentCard },
    PeerUpdated { change_seq: i64, card: AgentCard },
    PeerLeft { change_seq: i64, agent_id: String, card: AgentCard },
    FeedPublished { feed_event: FeedEvent, subscriber_ids: Vec<String> },
    MessageSent { message: DirectMessage },
    WakeDispatched { recipient_id: String, outcome: WakeOutcome },
    BrokerPaused { paused: bool, reason: Option<String> },
}
```

### `rpc-dtos` — Request, Response, Inbox, Thread & Admin Envelopes

```rust
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RegisterRequest {
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub session_uuid: Option<String>,
    pub project_dir: String,
    #[serde(default)]
    pub git_root: Option<String>,
    #[serde(default)]
    pub git_repo: Option<String>,
    #[serde(default)]
    pub git_branch: Option<String>,
    #[serde(default)]
    pub detected_stack: Vec<String>,
    pub runtime: RuntimeCapabilities,
    #[serde(default)]
    pub capabilities: Vec<DomainCapabilityInput>,
    #[serde(default)]
    pub extra_swarms: Vec<String>,
    #[serde(default)]
    pub wake: Option<WakeDescriptor>,
    #[serde(default)]
    pub pid: Option<u32>,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub current_task: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RegisterResponse {
    pub agent_id: String,
    pub agent_token: String,
    pub card: AgentCard,
    pub default_subscription_id: String,
    pub peer_cursor: i64,
    pub newly_discovered_peers: Vec<DiscoveredPeer>,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AdvertiseRequest {
    pub status: Option<AgentStatus>,
    pub accepting_work: Option<bool>,
    pub summary: Option<String>,
    pub current_task: Option<Option<String>>,
    pub capabilities: Option<Vec<DomainCapabilityInput>>,
    pub current_model: Option<Option<String>>,
    pub available_models: Option<Vec<String>>,
    pub tools: Option<Vec<String>>,
    pub wake: Option<WakeDescriptor>,
    pub git_branch: Option<Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AdvertiseResponse {
    pub card: AgentCard,
    pub material_change: bool,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct DiscoverRequest {
    #[serde(default)]
    pub only_new: bool,
    #[serde(default)]
    pub include_offline: bool,
    #[serde(default)]
    pub capability: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub git_repo: Option<String>,
    #[serde(default)]
    pub project_glob: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DiscoverResponse {
    pub peer_cursor: i64,
    pub peers: Vec<DiscoveredPeer>,
    pub newly_discovered_peers: Vec<DiscoveredPeer>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "_mbx")]
    pub mbx: Option<PiggybackMeta>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeRequest {
    pub filter: SubscriptionFilter,
    #[serde(default)]
    pub wake_on_routine: bool,
    #[serde(default)]
    pub coalesce_window_ms: Option<u64>,
    #[serde(default)]
    pub max_rate_per_min: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeResponse {
    pub subscription: Subscription,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PublishRequest {
    pub topic: String,
    #[serde(default = "default_update_kind")]
    pub kind: String, // e.g. "progress", "decision", "change", "alert"
    #[serde(default = "default_severity")]
    pub severity: UpdateSeverity,
    pub summary: String,
    #[serde(default)]
    pub body_md: Option<String>,
    #[serde(default)]
    pub blobs: Vec<BlobRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PublishResponse {
    pub event: FeedEvent,
    pub delivered_to_subscribers: usize,
    pub redacted_count: usize,
    pub wake_results: Vec<WakeOutcome>,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SendRequest {
    pub to: Vec<String>,
    pub subject: String,
    pub body_md: String,
    #[serde(default = "default_priority")]
    pub priority: MessagePriority,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub ack_required: bool,
    #[serde(default)]
    pub blobs: Vec<BlobRef>,
    #[serde(default)]
    pub max_hops: Option<u32>,
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SendResponse {
    pub message: DirectMessage,
    pub delivered_to: Vec<String>,
    pub redacted_count: usize,
    pub wake_results: Vec<WakeOutcome>,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct InboxRequest {
    #[serde(default)]
    pub include_read: bool,
    #[serde(default)]
    pub include_bodies: bool,
    #[serde(default)]
    pub ids: Option<Vec<String>>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum InboxItemKind { Message, FeedUpdate }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InboxItem {
    pub kind: InboxItemKind,
    pub id: String,
    pub thread_id: Option<String>,
    pub delivery_seq: Option<i64>,
    pub from: String,
    pub topic_or_subject: String,
    pub priority_or_severity: String,
    pub preview: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_md: Option<String>,
    pub blobs: Vec<BlobRef>,
    pub ack_required: bool,
    pub read: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct InboxPage {
    pub items: Vec<InboxItem>,
    pub latest_feed_delivery_seq: Option<i64>,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ThreadSummary {
    pub thread_id: String,
    pub subject: String,
    pub created_by: String,
    pub message_count: usize,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ThreadView {
    pub thread_id: String,
    pub subject: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub messages: Vec<DirectMessage>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct AckRequest {
    #[serde(default)]
    pub message_ids: Vec<String>,
    #[serde(default)]
    pub up_to_feed_delivery_seq: Option<i64>,
    #[serde(default)]
    pub peer_cursor: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AckResponse {
    pub acked_messages: usize,
    pub read_delivery_seq: i64,
    pub seen_peer_seq: i64,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct WaitRequest {
    pub timeout_secs: u64,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub include_peer_events: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct WaitResponse {
    pub timed_out: bool,
    pub events: Vec<LiveEvent>,
    #[serde(rename = "_mbx")]
    pub mbx: PiggybackMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HealthResponse {
    pub status: String, // "ok" | "paused" | "degraded"
    pub node_id: String,
    pub version: String,
    pub uptime_secs: u64,
    pub active_agents: usize,
    pub paused: bool,
    pub scrubber: ScrubberHealth,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AdminStatusResponse {
    pub node_id: String,
    pub paused: bool,
    pub pause_reason: Option<String>,
    pub debug_enabled: bool,
    pub active_agents: usize,
    pub offline_agents: usize,
    pub subscriptions: usize,
    pub messages: usize,
    pub feed_events: usize,
    pub blob_count: usize,
    pub blob_bytes: u64,
    pub wal_mode: bool,
    pub scrubber: ScrubberHealth,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PurgeResult {
    pub messages_deleted: usize,
    pub feed_events_deleted: usize,
    pub offline_agents_deleted: usize,
    pub blobs_deleted: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugSnapshot {
    pub captured_at: DateTime<Utc>,
    pub status: AdminStatusResponse,
    pub active_cards: Vec<AgentCard>,
    pub subscriptions: Vec<Subscription>,
    pub live_subscriber_count: usize,
    pub recent_wakes: Vec<WakeOutcome>,
}
```

### `errors-and-validation` — Typed Errors & Input Validation

```rust
#[derive(Debug, thiserror::Error)]
pub enum MbxError {
    NotFound(String),
    Unauthorized(String),
    Forbidden(String),
    InvalidInput(String),
    PayloadTooLarge { max_bytes: usize, actual_bytes: usize },
    LoopGuardExceeded { hop_count: u32, max_hops: u32 },
    RateLimited(String),
    Paused(String),
    IntegrityError(String),
    Conflict(String),
    StorageError(String),
    Internal(String),
}
```

- `MbxError::code(&self) -> &'static str` returns stable snake_case machine codes (`not_found`, `unauthorized`, `forbidden`, `invalid_input`, `payload_too_large`, `loop_guard_exceeded`, `rate_limited`, `paused`, `integrity_error`, `conflict`, `storage_error`, `internal`).
- `truncate_preview(text: &str, max_chars: usize) -> String` truncates cleanly on Unicode scalar boundaries (appending `"..."` when truncated and `max_chars >= 3`), never panicking on multibyte UTF-8.
- `validate_agent_id(id: &str) -> Result<(), MbxError>` (1–64 chars `[a-zA-Z0-9._-]`, starts with alphanumeric).
- `validate_topic(topic: &str) -> Result<(), MbxError>` (1–128 chars `[a-zA-Z0-9._/-]`).
- `MbxConfig::validate(&self) -> Result<(), MbxError>` enforces sane bounds (`default_max_hops` in `1..=32`, `inline_body_max_bytes > 0`, `blob_max_bytes > 0`, `max_recipients` in `1..=100`, `wait_max_secs > 0`, `card_ttl_secs > 0`).

---

## Contracts & Invariants

1. **UTF-8 safety:** `truncate_preview` NEVER panics on multibyte UTF-8 characters.
2. **Deterministic canonical bytes:** `AgentCard::canonical_signing_bytes()`, `FeedEvent::compute_entry_hash()`, `FeedEvent::canonical_signing_bytes()`, and `DirectMessage::canonical_signing_bytes()` use deterministic ordered serialization so identical records hash and sign identically across processes and platforms.
3. **Zero I/O:** `mbx-types` performs no filesystem, network, or environment reads.
4. **No secret leakage in wire structs:** `AgentCard` and `DebugSnapshot` NEVER contain `agent_token` or `token_hash` (only `RegisterResponse::agent_token` returns the newly minted token once at registration).
