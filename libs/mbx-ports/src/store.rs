use std::collections::HashSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mbx_types::{
    AgentCard, BlobRef, DirectMessage, FeedEvent, MbxError, PeerChangeRecord, Subscription,
    ThreadSummary, ThreadView, UpdateSeverity, WakeStatus,
};

/// Pure CPU signing callback passed into transactional store commits without
/// exposing private key types (`mbx-crypto`) to `mbx-ports` or `mbx-mcp`.
pub trait PayloadSigner: Send + Sync {
    fn sign(&self, payload: &[u8]) -> String;
}

impl<F> PayloadSigner for F
where
    F: Fn(&[u8]) -> String + Send + Sync,
{
    fn sign(&self, payload: &[u8]) -> String {
        self(payload)
    }
}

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

/// Durable storage port implemented by `mbx-store-sqlite`.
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
    async fn list_agents(&self, include_offline: bool)
    -> Result<Vec<AgentWithChangeSeq>, MbxError>;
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
        matching_subscribers: &[(String, String)],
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
    async fn list_feed_deliveries_by_event_ids(
        &self,
        subscriber_id: &str,
        event_ids: &[String],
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
    async fn record_wake_time(
        &self,
        agent_id: &str,
        woken_at: DateTime<Utc>,
    ) -> Result<(), MbxError>;
    async fn count_unreported_peers(&self, agent_id: &str) -> Result<u64, MbxError>;
    async fn purge_expired_tx(
        &self,
        now: DateTime<Utc>,
        retention_cutoff: DateTime<Utc>,
    ) -> Result<PurgeStoreResult, MbxError>;
    async fn storage_stats(&self) -> Result<StorageStats, MbxError>;
}
