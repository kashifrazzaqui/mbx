use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    AgentCard, AgentStatus, BlobRef, DirectMessage, DiscoveredPeer, DomainCapabilityInput,
    FeedEvent, LiveEvent, MessagePriority, PiggybackMeta, RuntimeCapabilities, ScrubberHealth,
    Subscription, SubscriptionFilter, UpdateSeverity, WakeDescriptor, WakeOutcome,
};

fn default_update_kind() -> String {
    "progress".to_owned()
}

fn default_severity() -> UpdateSeverity {
    UpdateSeverity::Normal
}

fn default_priority() -> MessagePriority {
    MessagePriority::Normal
}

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
    #[serde(default)]
    pub status: Option<AgentStatus>,
    #[serde(default)]
    pub accepting_work: Option<bool>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub current_task: Option<Option<String>>,
    #[serde(default)]
    pub capabilities: Option<Vec<DomainCapabilityInput>>,
    #[serde(default)]
    pub current_model: Option<Option<String>>,
    #[serde(default)]
    pub available_models: Option<Vec<String>>,
    #[serde(default)]
    pub tools: Option<Vec<String>>,
    #[serde(default)]
    pub wake: Option<WakeDescriptor>,
    #[serde(default)]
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
    pub kind: String,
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
pub enum InboxItemKind {
    Message,
    FeedUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InboxItem {
    pub kind: InboxItemKind,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_seq: Option<i64>,
    pub from: String,
    pub topic_or_subject: String,
    pub priority_or_severity: String,
    pub preview: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_md: Option<String>,
    #[serde(default)]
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
    pub status: String,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScrubberStatus;
    use chrono::TimeZone;

    #[test]
    fn should_round_trip_rpc_dtos_and_emit_valid_json_schemas() {
        let req: SendRequest =
            serde_json::from_str(r#"{"to":["peer-b"],"subject":"Hi","body_md":"Check PR #1"}"#)
                .unwrap();
        assert_eq!(req.priority, MessagePriority::Normal);
        assert!(!req.ack_required);

        let pub_req: PublishRequest =
            serde_json::from_str(r#"{"topic":"build/status","summary":"Green"}"#).unwrap();
        assert_eq!(pub_req.kind, "progress");
        assert_eq!(pub_req.severity, UpdateSeverity::Normal);

        let page = InboxPage {
            items: vec![],
            latest_feed_delivery_seq: Some(4),
            mbx: PiggybackMeta {
                agent_id: "peer-a".into(),
                unread_messages: 1,
                unread_updates: 2,
                unreported_peers: 3,
            },
        };
        let encoded = serde_json::to_value(&page).unwrap();
        assert_eq!(encoded["_mbx"]["unread_messages"], 1);
        assert_eq!(encoded["_mbx"]["unreported_peers"], 3);

        let snap = DebugSnapshot {
            captured_at: Utc.timestamp_millis_opt(1_700_000_000_000).unwrap(),
            status: AdminStatusResponse {
                node_id: "ed25519:0123456789abcdef".into(),
                paused: false,
                pause_reason: None,
                debug_enabled: true,
                active_agents: 1,
                offline_agents: 0,
                subscriptions: 1,
                messages: 0,
                feed_events: 0,
                blob_count: 0,
                blob_bytes: 0,
                wal_mode: true,
                scrubber: ScrubberHealth {
                    status: ScrubberStatus::Healthy,
                    detail: "ok".into(),
                },
            },
            active_cards: vec![],
            subscriptions: vec![],
            live_subscriber_count: 0,
            recent_wakes: vec![],
        };
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(!snap_json.contains("agent_token"));
        assert!(!snap_json.contains("token_hash"));

        // Verify JSON Schema 2020-12 generation succeeds for MCP DTOs.
        let _ = schemars::schema_for!(RegisterRequest);
        let _ = schemars::schema_for!(SendRequest);
        let _ = schemars::schema_for!(PublishRequest);
        let _ = schemars::schema_for!(InboxPage);
    }
}
