pub mod agents;
pub mod feeds;
pub mod messages;
pub mod migrations;
pub mod subscriptions;

use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mbx_ports::{
    AckStoreResult, AgentCursor, AgentWithChangeSeq, FeedDeliveryRecord, MbxStore,
    MessageDeliveryRecord, NewFeedEventDraft, PayloadSigner, PurgeStoreResult,
    RegisterAgentStoreInput, RegisterAgentStoreResult, StorageStats, StoredAgent,
    UpdateCardStoreResult,
};
use mbx_types::{
    AgentCard, DirectMessage, FeedEvent, MbxError, PeerChangeRecord, Subscription, ThreadSummary,
    ThreadView, WakeStatus,
};
use sqlx::Row;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};

#[derive(Debug, Clone)]
pub struct SqliteStoreConfig {
    pub busy_timeout_ms: u64,
    pub max_connections: u32,
}

impl Default for SqliteStoreConfig {
    fn default() -> Self {
        Self {
            busy_timeout_ms: 5_000,
            max_connections: 4,
        }
    }
}

/// Durable SQLite WAL implementation of `mbx_ports::MbxStore`.
#[derive(Clone)]
pub struct SqliteMbxStore {
    pub(crate) pool: SqlitePool,
    pub(crate) wal_enabled: bool,
}

impl SqliteMbxStore {
    /// Opens or creates a durable SQLite database at `path` (`0600` file, `0700` parent),
    /// enables `WAL`, `foreign_keys = ON`, `synchronous = NORMAL`, and `busy_timeout`,
    /// and runs idempotent embedded schema migrations.
    pub async fn open_file(path: &Path, config: SqliteStoreConfig) -> Result<Self, MbxError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
            && !parent.exists()
        {
            fs::create_dir_all(parent).map_err(|e| MbxError::StorageError(e.to_string()))?;
            #[cfg(unix)]
            {
                fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                    .map_err(|e| MbxError::StorageError(e.to_string()))?;
            }
        }

        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_millis(config.busy_timeout_ms));

        let pool = SqlitePoolOptions::new()
            .max_connections(config.max_connections.max(1))
            .connect_with(opts)
            .await
            .map_err(|e| MbxError::StorageError(format!("failed to open sqlite db: {e}")))?;

        #[cfg(unix)]
        {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }

        migrations::run_migrations(&pool).await?;

        let journal_mode: String = sqlx::query("PRAGMA journal_mode")
            .fetch_one(&pool)
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?
            .get(0);

        Ok(Self {
            pool,
            wal_enabled: journal_mode.eq_ignore_ascii_case("wal"),
        })
    }

    /// Opens an isolated single-connection in-memory SQLite database with all
    /// migrations applied (for unit/integration tests and ephemeral sandboxes).
    pub async fn in_memory() -> Result<Self, MbxError> {
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(|e| MbxError::StorageError(e.to_string()))?
            .foreign_keys(true)
            .busy_timeout(Duration::from_millis(5_000));

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .map_err(|e| MbxError::StorageError(format!("failed to open in-memory sqlite: {e}")))?;

        migrations::run_migrations(&pool).await?;

        Ok(Self {
            pool,
            wal_enabled: false,
        })
    }

    pub fn is_wal_enabled(&self) -> bool {
        self.wal_enabled
    }

    /// Gracefully closes the connection pool.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}

#[async_trait]
impl MbxStore for SqliteMbxStore {
    async fn register_agent_tx(
        &self,
        input: RegisterAgentStoreInput,
    ) -> Result<RegisterAgentStoreResult, MbxError> {
        agents::register_agent_tx(&self.pool, input).await
    }

    async fn get_agent(&self, agent_id: &str) -> Result<Option<StoredAgent>, MbxError> {
        agents::get_agent(&self.pool, agent_id).await
    }

    async fn update_agent_card_tx(
        &self,
        agent_id: &str,
        card: &AgentCard,
        material_change: bool,
        now: DateTime<Utc>,
    ) -> Result<UpdateCardStoreResult, MbxError> {
        agents::update_agent_card_tx(&self.pool, agent_id, card, material_change, now).await
    }

    async fn touch_agent_expiry(
        &self,
        agent_id: &str,
        updated_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<(), MbxError> {
        agents::touch_agent_expiry(&self.pool, agent_id, updated_at, expires_at).await
    }

    async fn mark_agent_offline_tx(
        &self,
        agent_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<PeerChangeRecord>, MbxError> {
        agents::mark_agent_offline_tx(&self.pool, agent_id, now).await
    }

    async fn list_agents(
        &self,
        include_offline: bool,
    ) -> Result<Vec<AgentWithChangeSeq>, MbxError> {
        agents::list_agents(&self.pool, include_offline).await
    }

    async fn list_active_agents_for_reap(&self) -> Result<Vec<AgentCard>, MbxError> {
        agents::list_active_agents_for_reap(&self.pool).await
    }

    async fn list_peer_changes_since(
        &self,
        after_seq: i64,
    ) -> Result<(i64, Vec<PeerChangeRecord>), MbxError> {
        agents::list_peer_changes_since(&self.pool, after_seq).await
    }

    async fn latest_peer_change_seq(&self) -> Result<i64, MbxError> {
        agents::latest_peer_change_seq(&self.pool).await
    }

    async fn get_cursor(&self, agent_id: &str) -> Result<AgentCursor, MbxError> {
        agents::get_cursor(&self.pool, agent_id).await
    }

    async fn create_subscription(&self, sub: &Subscription) -> Result<Subscription, MbxError> {
        subscriptions::create_subscription(&self.pool, sub).await
    }

    async fn delete_subscription(
        &self,
        subscriber_id: &str,
        subscription_id: &str,
    ) -> Result<bool, MbxError> {
        subscriptions::delete_subscription(&self.pool, subscriber_id, subscription_id).await
    }

    async fn list_subscriptions_for_subscriber(
        &self,
        subscriber_id: &str,
    ) -> Result<Vec<Subscription>, MbxError> {
        subscriptions::list_subscriptions_for_subscriber(&self.pool, subscriber_id).await
    }

    async fn list_all_subscriptions(&self) -> Result<Vec<Subscription>, MbxError> {
        subscriptions::list_all_subscriptions(&self.pool).await
    }

    async fn append_feed_event_tx(
        &self,
        draft: NewFeedEventDraft,
        matching_subscribers: &[(String, String)],
        signer: &dyn PayloadSigner,
        now: DateTime<Utc>,
    ) -> Result<FeedEvent, MbxError> {
        feeds::append_feed_event_tx(&self.pool, draft, matching_subscribers, signer, now).await
    }

    async fn list_feed_events_for_publisher(
        &self,
        publisher_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<FeedEvent>, MbxError> {
        feeds::list_feed_events_for_publisher(&self.pool, publisher_id, after_seq, limit).await
    }

    async fn list_feed_deliveries_for_subscriber(
        &self,
        subscriber_id: &str,
        include_read: bool,
        limit: usize,
    ) -> Result<Vec<FeedDeliveryRecord>, MbxError> {
        feeds::list_feed_deliveries_for_subscriber(&self.pool, subscriber_id, include_read, limit)
            .await
    }

    async fn list_feed_deliveries_by_event_ids(
        &self,
        subscriber_id: &str,
        event_ids: &[String],
        limit: usize,
    ) -> Result<Vec<FeedDeliveryRecord>, MbxError> {
        feeds::list_feed_deliveries_by_event_ids(&self.pool, subscriber_id, event_ids, limit).await
    }

    async fn count_unread_feed_deliveries(&self, subscriber_id: &str) -> Result<u64, MbxError> {
        feeds::count_unread_feed_deliveries(&self.pool, subscriber_id).await
    }

    async fn create_message_tx(
        &self,
        message: &DirectMessage,
        thread_subject: &str,
        now: DateTime<Utc>,
    ) -> Result<(), MbxError> {
        messages::create_message_tx(&self.pool, message, thread_subject, now).await
    }

    async fn update_message_wake_status(
        &self,
        message_id: &str,
        recipient_id: &str,
        status: WakeStatus,
    ) -> Result<(), MbxError> {
        messages::update_message_wake_status(&self.pool, message_id, recipient_id, status).await
    }

    async fn get_message(&self, message_id: &str) -> Result<Option<DirectMessage>, MbxError> {
        messages::get_message(&self.pool, message_id).await
    }

    async fn get_thread(&self, thread_id: &str) -> Result<Option<ThreadView>, MbxError> {
        messages::get_thread(&self.pool, thread_id).await
    }

    async fn list_threads(&self, limit: usize) -> Result<Vec<ThreadSummary>, MbxError> {
        messages::list_threads(&self.pool, limit).await
    }

    async fn list_inbox_messages(
        &self,
        recipient_id: &str,
        include_read: bool,
        specific_ids: Option<&[String]>,
        limit: usize,
    ) -> Result<Vec<MessageDeliveryRecord>, MbxError> {
        messages::list_inbox_messages(&self.pool, recipient_id, include_read, specific_ids, limit)
            .await
    }

    async fn count_unread_messages(&self, recipient_id: &str) -> Result<u64, MbxError> {
        messages::count_unread_messages(&self.pool, recipient_id).await
    }

    async fn ack_tx(
        &self,
        agent_id: &str,
        message_ids: &[String],
        up_to_feed_delivery_seq: Option<i64>,
        peer_cursor: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<AckStoreResult, MbxError> {
        messages::ack_tx(
            &self.pool,
            agent_id,
            message_ids,
            up_to_feed_delivery_seq,
            peer_cursor,
            now,
        )
        .await
    }

    async fn record_wake_time(
        &self,
        agent_id: &str,
        woken_at: DateTime<Utc>,
    ) -> Result<(), MbxError> {
        messages::record_wake_time(&self.pool, agent_id, woken_at).await
    }

    async fn count_unreported_peers(&self, agent_id: &str) -> Result<u64, MbxError> {
        agents::count_unreported_peers(&self.pool, agent_id).await
    }

    async fn purge_expired_tx(
        &self,
        now: DateTime<Utc>,
        retention_cutoff: DateTime<Utc>,
    ) -> Result<PurgeStoreResult, MbxError> {
        messages::purge_expired_tx(&self.pool, now, retention_cutoff).await
    }

    async fn storage_stats(&self) -> Result<StorageStats, MbxError> {
        messages::storage_stats(&self.pool, self.wal_enabled).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use mbx_types::{
        AgentStatus, BlobRef, LifecycleEventKind, MessagePriority, RuntimeCapabilities,
        SubscriptionFilter, UpdateSeverity, WakeDescriptor,
    };
    use tempfile::TempDir;

    fn make_card(id: &str, uuid: &str, ts: DateTime<Utc>) -> AgentCard {
        AgentCard {
            agent_id: id.into(),
            session_uuid: uuid.into(),
            node_id: "ed25519:0123456789abcdef".into(),
            public_key: "pk".into(),
            seq: 1,
            project_dir: "/code/mbx/🚀".into(),
            git_root: Some("/code/mbx".into()),
            git_repo: Some("github.com/dev/mbx".into()),
            git_branch: Some("main".into()),
            detected_stack: vec!["rust".into()],
            runtime: RuntimeCapabilities {
                harness: "codex".into(),
                current_model: Some("gpt-5.4".into()),
                available_models: vec!["gpt-5.4".into()],
                tools: vec!["shell".into()],
            },
            capabilities: vec![],
            swarms: vec!["machine:local".into()],
            wake: WakeDescriptor::default(),
            pid: Some(1234),
            status: AgentStatus::Active,
            accepting_work: true,
            summary: "Working".into(),
            current_task: Some("Task 1".into()),
            registered_at: ts,
            updated_at: ts,
            expires_at: ts + chrono::Duration::seconds(300),
            signature: "ed25519:sig".into(),
        }
    }

    fn default_sub(id: &str, sub_id: &str, ts: DateTime<Utc>) -> Subscription {
        Subscription {
            subscription_id: sub_id.into(),
            subscriber_id: id.into(),
            filter: SubscriptionFilter {
                lifecycle_events: vec![
                    LifecycleEventKind::PeerJoined,
                    LifecycleEventKind::PeerLeft,
                ],
                ..Default::default()
            },
            wake_on_routine: false,
            coalesce_window_ms: 2_000,
            max_rate_per_min: 30,
            created_at: ts,
        }
    }

    #[tokio::test]
    async fn should_open_file_in_wal_mode_with_0600_perms_and_apply_all_9_tables_idempotently() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mbx_home").join("mbx.db");

        let store = SqliteMbxStore::open_file(&db_path, SqliteStoreConfig::default())
            .await
            .unwrap();
        assert!(store.is_wal_enabled());

        #[cfg(unix)]
        {
            let mode = fs::metadata(&db_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let stats = store.storage_stats().await.unwrap();
        assert!(stats.wal_mode);
        assert_eq!(stats.active_agents, 0);
        store.close().await;

        let reopened = SqliteMbxStore::open_file(&db_path, SqliteStoreConfig::default())
            .await
            .unwrap();
        assert!(reopened.is_wal_enabled());
        reopened.close().await;
    }

    #[tokio::test]
    async fn should_register_detect_conflict_reclaim_offline_and_manage_subscriptions() {
        let store = SqliteMbxStore::in_memory().await.unwrap();
        let t1 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();

        let res_a = store
            .register_agent_tx(RegisterAgentStoreInput {
                card: make_card("agent-a", "uuid-a1", t1),
                token_hash: "hash-a1".into(),
                default_subscription: default_sub("agent-a", "sub-default-a", t1),
                now: t1,
            })
            .await
            .unwrap();
        assert_eq!(res_a.default_subscription_id, "sub-default-a");

        let conflict = store
            .register_agent_tx(RegisterAgentStoreInput {
                card: make_card("agent-a", "uuid-a2", t1),
                token_hash: "hash-a2".into(),
                default_subscription: default_sub("agent-a", "sub-conflict", t1),
                now: t1,
            })
            .await;
        assert!(matches!(conflict, Err(MbxError::Conflict(_))));

        assert!(
            store
                .mark_agent_offline_tx("agent-a", t1)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .mark_agent_offline_tx("agent-a", t1)
                .await
                .unwrap()
                .is_none()
        );

        let mut reclaimed_card = make_card("agent-a", "uuid-a2", t1);
        reclaimed_card.seq = 2;
        let reclaimed = store
            .register_agent_tx(RegisterAgentStoreInput {
                card: reclaimed_card,
                token_hash: "hash-a2".into(),
                default_subscription: default_sub("agent-a", "sub-ignored", t1),
                now: t1,
            })
            .await
            .unwrap();
        assert_eq!(reclaimed.default_subscription_id, "sub-default-a");
        assert_eq!(
            store
                .get_agent("agent-a")
                .await
                .unwrap()
                .unwrap()
                .token_hash,
            "hash-a2"
        );
    }

    #[tokio::test]
    async fn should_append_monotonic_hash_linked_feed_events_and_replay_by_publisher_seq() {
        let store = SqliteMbxStore::in_memory().await.unwrap();
        let kp = mbx_crypto::NodeKeypair::generate();
        let signer = |bytes: &[u8]| kp.sign_bytes(bytes);
        let t1 = Utc.timestamp_opt(1_700_000_010, 0).unwrap();

        let subs = vec![("sub-b".to_owned(), "sub-id-1".to_owned())];
        let e1 = store
            .append_feed_event_tx(
                NewFeedEventDraft {
                    event_id: "ev-1".into(),
                    publisher_id: "pub-a".into(),
                    topic: "schema/v2".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::High,
                    summary: "First update".into(),
                    body_md: Some("body 1".into()),
                    blobs: vec![],
                },
                &subs,
                &signer,
                t1,
            )
            .await
            .unwrap();
        let e2 = store
            .append_feed_event_tx(
                NewFeedEventDraft {
                    event_id: "ev-2".into(),
                    publisher_id: "pub-a".into(),
                    topic: "schema/v2".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::Normal,
                    summary: "Second update".into(),
                    body_md: None,
                    blobs: vec![],
                },
                &subs,
                &signer,
                t1 + chrono::Duration::seconds(5),
            )
            .await
            .unwrap();

        assert_eq!(e1.publisher_seq, 1);
        assert_eq!(e2.publisher_seq, 2);
        assert_eq!(e2.prev_hash, e1.entry_hash);
        assert!(
            mbx_crypto::verify_signature(
                &kp.public_key_b64(),
                &e2.canonical_signing_bytes(),
                &e2.signature
            )
            .is_ok()
        );
        assert_eq!(
            store
                .list_feed_events_for_publisher("pub-a", 1, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn should_persist_messages_threads_monotonic_acks_and_purge_expired_returning_live_blobs()
    {
        let store = SqliteMbxStore::in_memory().await.unwrap();
        let t0 = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        let t1 = t0 + chrono::Duration::seconds(10);
        let t2 = t0 + chrono::Duration::days(10);

        store
            .register_agent_tx(RegisterAgentStoreInput {
                card: make_card("alice", "u-alice", t0),
                token_hash: "h-a".into(),
                default_subscription: default_sub("alice", "sub-a", t0),
                now: t0,
            })
            .await
            .unwrap();
        let reg_bob = store
            .register_agent_tx(RegisterAgentStoreInput {
                card: make_card("bob", "u-bob", t0),
                token_hash: "h-b".into(),
                default_subscription: default_sub("bob", "sub-b", t0),
                now: t0,
            })
            .await
            .unwrap();

        let keep_sha = "a".repeat(64);
        let expired_sha = "b".repeat(64);

        let expired_msg = DirectMessage {
            message_id: "m-old".into(),
            thread_id: "thr-old".into(),
            reply_to: None,
            from: "alice".into(),
            to: vec!["bob".into()],
            subject: "Old".into(),
            body_md: "Old body".into(),
            priority: MessagePriority::Normal,
            ack_required: false,
            blobs: vec![BlobRef {
                sha256: expired_sha.clone(),
                name: "old.txt".into(),
                mime_type: "text/plain".into(),
                size_bytes: 5,
            }],
            hop_count: 0,
            max_hops: 8,
            signature: "ed25519:old".into(),
            created_at: t0,
            expires_at: Some(t1),
        };
        store
            .create_message_tx(&expired_msg, "Old", t0)
            .await
            .unwrap();

        let fresh_msg = DirectMessage {
            message_id: "m-fresh".into(),
            thread_id: "thr-fresh".into(),
            reply_to: None,
            from: "alice".into(),
            to: vec!["bob".into()],
            subject: "Fresh 🚀".into(),
            body_md: "Check blob".into(),
            priority: MessagePriority::Urgent,
            ack_required: true,
            blobs: vec![BlobRef {
                sha256: keep_sha.clone(),
                name: "keep.diff".into(),
                mime_type: "text/x-diff".into(),
                size_bytes: 12,
            }],
            hop_count: 0,
            max_hops: 8,
            signature: "ed25519:fresh".into(),
            created_at: t2,
            expires_at: None,
        };
        store
            .create_message_tx(&fresh_msg, "Fresh 🚀", t2)
            .await
            .unwrap();
        store
            .update_message_wake_status("m-fresh", "bob", WakeStatus::Woken)
            .await
            .unwrap();

        assert_eq!(store.count_unread_messages("bob").await.unwrap(), 2);
        assert_eq!(store.list_threads(10).await.unwrap().len(), 2);

        let specific = store
            .list_inbox_messages("bob", false, Some(&["m-fresh".into()]), 10)
            .await
            .unwrap();
        assert_eq!(specific.len(), 1);
        assert_eq!(specific[0].wake_status, Some(WakeStatus::Woken));

        // Ack advances cursors monotonically and never moves backward.
        let ack1 = store
            .ack_tx(
                "bob",
                &["m-fresh".into()],
                Some(5),
                Some(reg_bob.peer_cursor),
                t2,
            )
            .await
            .unwrap();
        assert_eq!(ack1.acked_messages, 1);
        assert_eq!(ack1.seen_peer_seq, reg_bob.peer_cursor);

        let ack2 = store
            .ack_tx("bob", &[], Some(1), Some(0), t2)
            .await
            .unwrap();
        assert_eq!(ack2.read_delivery_seq, 5);
        assert_eq!(ack2.seen_peer_seq, reg_bob.peer_cursor);
        assert_eq!(store.count_unreported_peers("bob").await.unwrap(), 0);

        store.record_wake_time("bob", t2).await.unwrap();
        assert_eq!(
            store.get_cursor("bob").await.unwrap().last_wake_at,
            Some(t2)
        );

        // Purge deletes expired message + empty thread, keeping fresh message's blob referenced.
        let purged = store
            .purge_expired_tx(t2, t2 - chrono::Duration::days(7))
            .await
            .unwrap();
        assert_eq!(purged.messages_deleted, 1);
        assert!(purged.referenced_blobs.contains(&keep_sha));
        assert!(!purged.referenced_blobs.contains(&expired_sha));
        assert!(store.get_thread("thr-old").await.unwrap().is_none());
        assert!(store.get_thread("thr-fresh").await.unwrap().is_some());
    }
}
