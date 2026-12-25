use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{AgentCard, AgentStatus, LifecycleEventKind, WakeDescriptor, WakeStrategy};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MessagePriority {
    Normal,
    Urgent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum UpdateSeverity {
    Low,
    Normal,
    High,
    Urgent,
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_md: Option<String>,
    #[serde(default)]
    pub blobs: Vec<BlobRef>,
    pub signature: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct CanonicalFeedHashInput<'a> {
    event_id: &'a str,
    publisher_id: &'a str,
    publisher_seq: u64,
    prev_hash: &'a str,
    topic: &'a str,
    kind: &'a str,
    severity: UpdateSeverity,
    summary: &'a str,
    body_md: &'a Option<String>,
    blobs: &'a [BlobRef],
    created_at_ms: i64,
}

#[derive(Serialize)]
struct CanonicalFeedSignInput<'a> {
    event_id: &'a str,
    publisher_id: &'a str,
    publisher_seq: u64,
    prev_hash: &'a str,
    entry_hash: &'a str,
    topic: &'a str,
    kind: &'a str,
    severity: UpdateSeverity,
    summary: &'a str,
    body_md: &'a Option<String>,
    blobs: &'a [BlobRef],
    created_at_ms: i64,
}

impl FeedEvent {
    /// Deterministic SHA-256 hex digest over causal feed fields (excluding `global_seq`, `entry_hash`, `signature`).
    pub fn compute_entry_hash(&self) -> String {
        let payload = CanonicalFeedHashInput {
            event_id: &self.event_id,
            publisher_id: &self.publisher_id,
            publisher_seq: self.publisher_seq,
            prev_hash: &self.prev_hash,
            topic: &self.topic,
            kind: &self.kind,
            severity: self.severity,
            summary: &self.summary,
            body_md: &self.body_md,
            blobs: &self.blobs,
            created_at_ms: self.created_at.timestamp_millis(),
        };
        let bytes = serde_json::to_vec(&payload).expect("canonical FeedEvent hash serialization");
        hex::encode(Sha256::digest(&bytes))
    }

    /// Deterministic canonical JSON bytes for Ed25519 signing (excludes `global_seq` and `signature`).
    pub fn canonical_signing_bytes(&self) -> Vec<u8> {
        let payload = CanonicalFeedSignInput {
            event_id: &self.event_id,
            publisher_id: &self.publisher_id,
            publisher_seq: self.publisher_seq,
            prev_hash: &self.prev_hash,
            entry_hash: &self.entry_hash,
            topic: &self.topic,
            kind: &self.kind,
            severity: self.severity,
            summary: &self.summary,
            body_md: &self.body_md,
            blobs: &self.blobs,
            created_at_ms: self.created_at.timestamp_millis(),
        };
        serde_json::to_vec(&payload).expect("canonical FeedEvent signing serialization")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DirectMessage {
    pub message_id: String,
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    pub from: String,
    pub to: Vec<String>,
    pub subject: String,
    pub body_md: String,
    pub priority: MessagePriority,
    pub ack_required: bool,
    #[serde(default)]
    pub blobs: Vec<BlobRef>,
    pub hop_count: u32,
    pub max_hops: u32,
    pub signature: String,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Serialize)]
struct CanonicalDirectMessage<'a> {
    message_id: &'a str,
    thread_id: &'a str,
    reply_to: &'a Option<String>,
    from: &'a str,
    to: &'a [String],
    subject: &'a str,
    body_md: &'a str,
    priority: MessagePriority,
    ack_required: bool,
    blobs: &'a [BlobRef],
    hop_count: u32,
    max_hops: u32,
    created_at_ms: i64,
    expires_at_ms: Option<i64>,
}

impl DirectMessage {
    /// Deterministic canonical JSON bytes for Ed25519 signing (excludes `signature`).
    pub fn canonical_signing_bytes(&self) -> Vec<u8> {
        let payload = CanonicalDirectMessage {
            message_id: &self.message_id,
            thread_id: &self.thread_id,
            reply_to: &self.reply_to,
            from: &self.from,
            to: &self.to,
            subject: &self.subject,
            body_md: &self.body_md,
            priority: self.priority,
            ack_required: self.ack_required,
            blobs: &self.blobs,
            hop_count: self.hop_count,
            max_hops: self.max_hops,
            created_at_ms: self.created_at.timestamp_millis(),
            expires_at_ms: self.expires_at.map(|t| t.timestamp_millis()),
        };
        serde_json::to_vec(&payload).expect("canonical DirectMessage signing serialization")
    }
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
pub enum ScrubberStatus {
    Healthy,
    Unavailable,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ScrubberHealth {
    pub status: ScrubberStatus,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WakeStatus {
    NotNeeded,
    Woken,
    Steered,
    Queued,
    CooldownSkipped,
    Failed,
}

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
pub enum WakeTriggerKind {
    DirectMessage,
    FeedUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WakeSignal {
    pub trigger: WakeTriggerKind,
    pub urgent: bool,
    pub sender_id: String,
    pub summary: String,
    pub prompt: String,
    pub reference_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
    pub fn unsupported() -> Self {
        Self::Unsupported
    }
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
    PeerJoined {
        change_seq: i64,
        card: AgentCard,
    },
    PeerUpdated {
        change_seq: i64,
        card: AgentCard,
    },
    PeerLeft {
        change_seq: i64,
        agent_id: String,
        card: AgentCard,
    },
    FeedPublished {
        feed_event: FeedEvent,
        subscriber_ids: Vec<String>,
    },
    MessageSent {
        message: DirectMessage,
    },
    WakeDispatched {
        recipient_id: String,
        outcome: WakeOutcome,
    },
    BrokerPaused {
        paused: bool,
        reason: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn should_compute_deterministic_feed_entry_hash_and_signing_bytes() {
        let ts = Utc.timestamp_millis_opt(1_700_000_000_000).unwrap();
        let mut ev = FeedEvent {
            global_seq: 1,
            event_id: "ev-1".into(),
            publisher_id: "codex-mbx".into(),
            publisher_seq: 1,
            prev_hash: "0".repeat(64),
            entry_hash: String::new(),
            topic: "schema/v2".into(),
            kind: "change".into(),
            severity: UpdateSeverity::High,
            summary: "Renamed field".into(),
            body_md: Some("Details".into()),
            blobs: vec![],
            signature: "ed25519:a".into(),
            created_at: ts,
        };
        ev.entry_hash = ev.compute_entry_hash();
        assert_eq!(ev.entry_hash.len(), 64);

        let mut ev2 = ev.clone();
        ev2.global_seq = 999;
        ev2.signature = "ed25519:b".into();
        assert_eq!(ev.compute_entry_hash(), ev2.compute_entry_hash());
        assert_eq!(ev.canonical_signing_bytes(), ev2.canonical_signing_bytes());

        ev2.summary = "Tampered".into();
        assert_ne!(ev.compute_entry_hash(), ev2.compute_entry_hash());
    }

    #[test]
    fn should_compute_deterministic_direct_message_signing_bytes() {
        let ts = Utc.timestamp_millis_opt(1_700_000_000_000).unwrap();
        let a = DirectMessage {
            message_id: "msg-1".into(),
            thread_id: "thr-1".into(),
            reply_to: None,
            from: "agent-a".into(),
            to: vec!["agent-b".into()],
            subject: "Schema sync".into(),
            body_md: "Ready for review 🚀".into(),
            priority: MessagePriority::Urgent,
            ack_required: true,
            blobs: vec![],
            hop_count: 0,
            max_hops: 8,
            signature: "ed25519:1".into(),
            created_at: ts,
            expires_at: None,
        };
        let mut b = a.clone();
        b.signature = "ed25519:2".into();
        assert_eq!(a.canonical_signing_bytes(), b.canonical_signing_bytes());

        b.hop_count = 1;
        assert_ne!(a.canonical_signing_bytes(), b.canonical_signing_bytes());
    }
}
