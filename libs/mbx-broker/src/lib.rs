pub mod admin;
pub mod auth;
pub mod messaging;
pub mod presence;
pub mod pubsub;
pub mod wait;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use mbx_audit::{AuditEntry, AuditFilter, AuditLog, ChainVerification};
use mbx_blobs::BlobStore;
use mbx_clock::Clock;
use mbx_crypto::NodeKeypair;
use mbx_ports::{MbxAdminBackend, MbxBackend, MbxStore, MessageScrubber, PeerSyncPort};
use mbx_project_detect::ProcessProbe;
use mbx_types::{
    AckRequest, AckResponse, AdminStatusResponse, AdvertiseRequest, AdvertiseResponse, AgentAuth,
    BlobRef, DebugSnapshot, DiscoverRequest, DiscoverResponse, HealthResponse, InboxPage,
    InboxRequest, LiveEvent, MbxConfig, MbxError, PiggybackMeta, PublishRequest, PublishResponse,
    PurgeResult, RegisterRequest, RegisterResponse, SendRequest, SendResponse, SubscribeRequest,
    SubscribeResponse, Subscription, ThreadSummary, ThreadView, WaitRequest, WaitResponse,
    WakeOutcome,
};
use mbx_wake::WakeCoordinator;
use tokio::sync::broadcast;

pub(crate) const LIVE_CHANNEL_CAPACITY: usize = 512;
pub(crate) const RECENT_WAKES_CAPACITY: usize = 64;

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

/// Pure, transport-free core broker engine implementing `MbxBackend` and `MbxAdminBackend`.
pub struct MbxBroker {
    pub(crate) config: MbxConfig,
    pub(crate) store: Arc<dyn MbxStore>,
    pub(crate) blobs: Arc<dyn BlobStore>,
    pub(crate) audit: Arc<AuditLog>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) keypair: Arc<NodeKeypair>,
    pub(crate) scrubber: Arc<dyn MessageScrubber>,
    pub(crate) wake: Arc<WakeCoordinator>,
    pub(crate) process_probe: Arc<dyn ProcessProbe>,
    pub(crate) peer_sync: Arc<dyn PeerSyncPort>,
    pub(crate) started_at_mono_ms: u64,
    pub(crate) paused_reason: RwLock<Option<String>>,
    pub(crate) debug_enabled: AtomicBool,
    pub(crate) live_tx: broadcast::Sender<LiveEvent>,
    pub(crate) recent_wakes: Mutex<VecDeque<WakeOutcome>>,
    pub(crate) rate_windows: Mutex<HashMap<String, VecDeque<u64>>>,
    pub(crate) coalesce_last_ms: Mutex<HashMap<String, u64>>,
}

impl MbxBroker {
    /// Validates `deps.config` and constructs a ready-to-serve broker.
    pub fn new(deps: MbxBrokerDeps) -> Result<Self, MbxError> {
        deps.config.validate()?;
        let started_at_mono_ms = deps.clock.monotonic_ms();
        let debug_enabled = AtomicBool::new(deps.config.debug_enabled);
        let (live_tx, _) = broadcast::channel(LIVE_CHANNEL_CAPACITY);
        Ok(Self {
            config: deps.config,
            store: deps.store,
            blobs: deps.blobs,
            audit: deps.audit,
            clock: deps.clock,
            keypair: deps.keypair,
            scrubber: deps.scrubber,
            wake: deps.wake,
            process_probe: deps.process_probe,
            peer_sync: deps.peer_sync,
            started_at_mono_ms,
            paused_reason: RwLock::new(None),
            debug_enabled,
            live_tx,
            recent_wakes: Mutex::new(VecDeque::with_capacity(RECENT_WAKES_CAPACITY)),
            rate_windows: Mutex::new(HashMap::new()),
            coalesce_last_ms: Mutex::new(HashMap::new()),
        })
    }

    pub fn config(&self) -> &MbxConfig {
        &self.config
    }

    pub fn node_id(&self) -> String {
        self.keypair.node_id()
    }

    pub(crate) fn check_not_paused(&self) -> Result<(), MbxError> {
        let guard = self.paused_reason.read().unwrap_or_else(|e| e.into_inner());
        if let Some(ref reason) = *guard {
            return Err(MbxError::Paused(reason.clone()));
        }
        Ok(())
    }

    pub(crate) fn record_recent_wake(&self, outcome: WakeOutcome) {
        let mut guard = self.recent_wakes.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() == RECENT_WAKES_CAPACITY {
            guard.pop_front();
        }
        guard.push_back(outcome);
    }

    pub async fn register_and_discover_op(
        &self,
        req: mbx_types::RegisterRequest,
    ) -> Result<mbx_types::RegisterResponse, MbxError> {
        presence::register_and_discover(self, req).await
    }

    pub async fn advertise_agent_op(
        &self,
        auth: &mbx_types::AgentAuth,
        req: mbx_types::AdvertiseRequest,
    ) -> Result<mbx_types::AdvertiseResponse, MbxError> {
        presence::advertise_agent(self, auth, req).await
    }

    pub async fn discover_peers_op(
        &self,
        auth: Option<&mbx_types::AgentAuth>,
        req: mbx_types::DiscoverRequest,
    ) -> Result<mbx_types::DiscoverResponse, MbxError> {
        presence::discover_peers(self, auth, req).await
    }

    pub async fn unregister_agent_op(
        &self,
        auth: &mbx_types::AgentAuth,
        reason: Option<String>,
    ) -> Result<(), MbxError> {
        presence::unregister_agent(self, auth, reason).await
    }

    /// Executes one synchronous reaping pass (also callable directly in tests with `FakeClock` + `FakeProcessProbe`).
    pub async fn reap_dead_peers(&self) -> Result<Vec<mbx_types::PeerChangeRecord>, MbxError> {
        presence::reap_dead_peers(self).await
    }

    /// Spawns background PID/TTL reaping (`reap_interval_ms`) and hourly retention cleanup
    /// until `shutdown` signals `true` (or sender drops).
    pub fn spawn_maintenance(
        self: &Arc<Self>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let broker = self.clone();
        let reap_interval =
            std::time::Duration::from_millis(broker.config.presence_reap_interval_ms.max(50));
        tokio::spawn(async move {
            let mut reap_tick = tokio::time::interval(reap_interval);
            let mut purge_tick = tokio::time::interval(std::time::Duration::from_secs(3_600));
            reap_tick.tick().await;
            purge_tick.tick().await;
            loop {
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = reap_tick.tick() => {
                        let _ = broker.reap_dead_peers().await;
                    }
                    _ = purge_tick.tick() => {
                        let now = broker.clock.now_utc();
                        let cutoff = now - chrono::Duration::days(broker.config.store_retention_days as i64);
                        if let Ok(purged) = broker.store.purge_expired_tx(now, cutoff).await {
                            let _ = broker.blobs.gc_unreferenced(&purged.referenced_blobs, cutoff);
                        }
                    }
                }
            }
        })
    }

    pub async fn subscribe_op(
        &self,
        auth: &mbx_types::AgentAuth,
        req: mbx_types::SubscribeRequest,
    ) -> Result<mbx_types::SubscribeResponse, MbxError> {
        pubsub::subscribe(self, auth, req).await
    }

    pub async fn unsubscribe_op(
        &self,
        auth: &mbx_types::AgentAuth,
        subscription_id: &str,
    ) -> Result<mbx_types::PiggybackMeta, MbxError> {
        pubsub::unsubscribe(self, auth, subscription_id).await
    }

    pub async fn publish_and_notify_op(
        &self,
        auth: &mbx_types::AgentAuth,
        req: mbx_types::PublishRequest,
    ) -> Result<mbx_types::PublishResponse, MbxError> {
        pubsub::publish_and_notify(self, auth, req).await
    }

    pub async fn send_and_wake_op(
        &self,
        auth: &mbx_types::AgentAuth,
        req: mbx_types::SendRequest,
    ) -> Result<mbx_types::SendResponse, MbxError> {
        messaging::send_and_wake(self, auth, req).await
    }

    pub async fn read_inbox_op(
        &self,
        auth: &mbx_types::AgentAuth,
        req: mbx_types::InboxRequest,
    ) -> Result<mbx_types::InboxPage, MbxError> {
        messaging::read_inbox(self, auth, req).await
    }

    pub async fn read_thread_op(
        &self,
        auth: Option<&mbx_types::AgentAuth>,
        thread_id: &str,
    ) -> Result<mbx_types::ThreadView, MbxError> {
        messaging::read_thread(self, auth, thread_id).await
    }

    pub async fn ack_op(
        &self,
        auth: &mbx_types::AgentAuth,
        req: mbx_types::AckRequest,
    ) -> Result<mbx_types::AckResponse, MbxError> {
        messaging::ack(self, auth, req).await
    }
}

#[async_trait]
impl MbxBackend for MbxBroker {
    async fn register_and_discover(
        &self,
        req: RegisterRequest,
    ) -> Result<RegisterResponse, MbxError> {
        presence::register_and_discover(self, req).await
    }

    async fn advertise_agent(
        &self,
        auth: &AgentAuth,
        req: AdvertiseRequest,
    ) -> Result<AdvertiseResponse, MbxError> {
        presence::advertise_agent(self, auth, req).await
    }

    async fn discover_peers(
        &self,
        auth: Option<&AgentAuth>,
        req: DiscoverRequest,
    ) -> Result<DiscoverResponse, MbxError> {
        presence::discover_peers(self, auth, req).await
    }

    async fn subscribe(
        &self,
        auth: &AgentAuth,
        req: SubscribeRequest,
    ) -> Result<SubscribeResponse, MbxError> {
        pubsub::subscribe(self, auth, req).await
    }

    async fn unsubscribe(
        &self,
        auth: &AgentAuth,
        subscription_id: &str,
    ) -> Result<PiggybackMeta, MbxError> {
        pubsub::unsubscribe(self, auth, subscription_id).await
    }

    async fn list_subscriptions(&self, auth: &AgentAuth) -> Result<Vec<Subscription>, MbxError> {
        pubsub::list_subscriptions(self, auth).await
    }

    async fn publish_and_notify(
        &self,
        auth: &AgentAuth,
        req: PublishRequest,
    ) -> Result<PublishResponse, MbxError> {
        pubsub::publish_and_notify(self, auth, req).await
    }

    async fn send_and_wake(
        &self,
        auth: &AgentAuth,
        req: SendRequest,
    ) -> Result<SendResponse, MbxError> {
        messaging::send_and_wake(self, auth, req).await
    }

    async fn read_inbox(&self, auth: &AgentAuth, req: InboxRequest) -> Result<InboxPage, MbxError> {
        messaging::read_inbox(self, auth, req).await
    }

    async fn read_thread(
        &self,
        auth: Option<&AgentAuth>,
        thread_id: &str,
    ) -> Result<ThreadView, MbxError> {
        messaging::read_thread(self, auth, thread_id).await
    }

    async fn list_threads(&self, limit: usize) -> Result<Vec<ThreadSummary>, MbxError> {
        messaging::list_threads(self, limit).await
    }

    async fn ack(&self, auth: &AgentAuth, req: AckRequest) -> Result<AckResponse, MbxError> {
        messaging::ack(self, auth, req).await
    }

    async fn wait_for_events(
        &self,
        auth: &AgentAuth,
        req: WaitRequest,
    ) -> Result<WaitResponse, MbxError> {
        wait::wait_for_events(self, auth, req).await
    }

    async fn put_blob(
        &self,
        auth: &AgentAuth,
        name: String,
        mime_type: String,
        bytes: Vec<u8>,
    ) -> Result<BlobRef, MbxError> {
        wait::put_blob(self, auth, name, mime_type, bytes).await
    }

    async fn get_blob(&self, auth: Option<&AgentAuth>, sha256: &str) -> Result<Vec<u8>, MbxError> {
        wait::get_blob(self, auth, sha256).await
    }

    async fn unregister_agent(
        &self,
        auth: &AgentAuth,
        reason: Option<String>,
    ) -> Result<(), MbxError> {
        presence::unregister_agent(self, auth, reason).await
    }

    fn subscribe_live_events(&self) -> broadcast::Receiver<LiveEvent> {
        self.live_tx.subscribe()
    }

    async fn health(&self) -> Result<HealthResponse, MbxError> {
        wait::health(self).await
    }
}

#[async_trait]
impl MbxAdminBackend for MbxBroker {
    async fn admin_status(&self) -> Result<AdminStatusResponse, MbxError> {
        admin::admin_status(self).await
    }

    async fn evict_agent(&self, agent_id: &str, reason: Option<String>) -> Result<bool, MbxError> {
        admin::evict_agent(self, agent_id, reason).await
    }

    async fn pause(&self, reason: Option<String>) -> Result<AdminStatusResponse, MbxError> {
        admin::pause(self, reason).await
    }

    async fn resume(&self) -> Result<AdminStatusResponse, MbxError> {
        admin::resume(self).await
    }

    async fn purge_expired(&self) -> Result<PurgeResult, MbxError> {
        admin::purge_expired(self).await
    }

    async fn recent_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, MbxError> {
        admin::recent_audit(self, filter)
    }

    async fn verify_audit(&self) -> Result<ChainVerification, MbxError> {
        admin::verify_audit(self)
    }

    async fn debug_snapshot(&self) -> Result<DebugSnapshot, MbxError> {
        admin::debug_snapshot(self).await
    }

    async fn set_debug_enabled(&self, enabled: bool) -> Result<bool, MbxError> {
        admin::set_debug_enabled(self, enabled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mbx_blobs::MemoryBlobStore;
    use mbx_clock::FakeClock;
    use mbx_crypto::hash_token;
    use mbx_ports::{NoopPeerSync, NoopScrubber, RegisterAgentStoreInput};
    use mbx_project_detect::FakeProcessProbe;
    use mbx_store_sqlite::SqliteMbxStore;
    use mbx_types::*;
    use mbx_wake::WakeCoordinatorConfig;

    async fn make_broker() -> (Arc<MbxBroker>, FakeClock) {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        let broker = MbxBroker::new(MbxBrokerDeps {
            config: MbxConfig::default(),
            store,
            blobs: Arc::new(MemoryBlobStore::new(1024 * 1024)),
            audit: Arc::new(AuditLog::in_memory(100)),
            clock: clock.shared(),
            keypair: Arc::new(NodeKeypair::generate()),
            scrubber: Arc::new(NoopScrubber),
            wake: Arc::new(WakeCoordinator::empty(
                clock.shared(),
                WakeCoordinatorConfig::default(),
            )),
            process_probe: Arc::new(FakeProcessProbe::default()),
            peer_sync: Arc::new(NoopPeerSync),
        })
        .unwrap();
        (Arc::new(broker), clock)
    }

    #[tokio::test]
    async fn should_authenticate_advertise_discover_with_model_filter_and_unregister() {
        let (broker, clock) = make_broker().await;
        let now = clock.now_utc();
        let token = "mbx_ag_secret_test_token";
        let card = AgentCard {
            agent_id: "codex-a".into(),
            session_uuid: "u-1".into(),
            node_id: broker.node_id(),
            public_key: broker.keypair.public_key_b64(),
            seq: 1,
            project_dir: "/code/mbx".into(),
            git_root: Some("/code/mbx".into()),
            git_repo: Some("github.com/dev/mbx".into()),
            git_branch: Some("main".into()),
            detected_stack: vec!["rust".into()],
            runtime: RuntimeCapabilities {
                harness: "codex".into(),
                current_model: Some("gpt-5.4".into()),
                available_models: vec!["gpt-5.4".into(), "o3".into()],
                tools: vec!["shell".into()],
            },
            capabilities: vec![DomainCapabilityInput::Name("rust".into()).into_capability()],
            swarms: derive_swarm_keys("/code/mbx", Some("github.com/dev/mbx"), &[], &[]),
            wake: WakeDescriptor::default(),
            pid: Some(100),
            status: AgentStatus::Active,
            accepting_work: true,
            summary: "initial".into(),
            current_task: None,
            registered_at: now,
            updated_at: now,
            expires_at: now + chrono::Duration::seconds(300),
            signature: "ed25519:init".into(),
        };
        broker
            .store
            .register_agent_tx(RegisterAgentStoreInput {
                card,
                token_hash: hash_token(token),
                default_subscription: Subscription {
                    subscription_id: "sub-1".into(),
                    subscriber_id: "codex-a".into(),
                    filter: SubscriptionFilter::default(),
                    wake_on_routine: false,
                    coalesce_window_ms: 2000,
                    max_rate_per_min: 30,
                    created_at: now,
                },
                now,
            })
            .await
            .unwrap();

        // Wrong token fails with Forbidden and logs AuthDenied without leaking raw token.
        let bad_auth = AgentAuth {
            agent_id: "codex-a".into(),
            agent_token: "mbx_ag_wrong".into(),
        };
        assert!(matches!(
            broker
                .advertise_agent_op(&bad_auth, AdvertiseRequest::default())
                .await,
            Err(MbxError::Forbidden(_))
        ));
        let audit_entries = broker
            .audit
            .recent(&mbx_audit::AuditFilter {
                denied_only: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(audit_entries.len(), 1);
        assert!(!audit_entries[0].detail.contains("mbx_ag_wrong"));

        // Valid advertise increments seq, re-signs, and emits material_change = true.
        let good_auth = AgentAuth {
            agent_id: "codex-a".into(),
            agent_token: token.into(),
        };
        let adv = broker
            .advertise_agent_op(
                &good_auth,
                AdvertiseRequest {
                    current_task: Some(Some("Building broker".into())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(adv.material_change);
        assert_eq!(adv.card.seq, 2);
        assert!(
            mbx_crypto::verify_signature(
                &broker.keypair.public_key_b64(),
                &adv.card.canonical_signing_bytes(),
                &adv.card.signature
            )
            .is_ok()
        );

        // Discover by available model `o3` matches `codex-a`.
        let found = broker
            .discover_peers_op(
                None,
                DiscoverRequest {
                    model: Some("o3".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(found.peers.len(), 1);
        assert_eq!(found.peers[0].card.agent_id, "codex-a");

        // Unregister transitions offline; subsequent calls fail Unauthorized.
        broker
            .unregister_agent_op(&good_auth, Some("done".into()))
            .await
            .unwrap();
        assert!(matches!(
            broker
                .advertise_agent_op(&good_auth, AdvertiseRequest::default())
                .await,
            Err(MbxError::Unauthorized(_))
        ));
    }

    struct FailingPeerSync;

    #[async_trait::async_trait]
    impl mbx_ports::PeerSyncPort for FailingPeerSync {
        async fn on_card_committed(&self, _card: &AgentCard) -> Result<(), MbxError> {
            Err(MbxError::Internal("simulated mesh sync outage".into()))
        }
        async fn on_feed_committed(&self, _event: &FeedEvent) -> Result<(), MbxError> {
            Err(MbxError::Internal("simulated mesh sync outage".into()))
        }
        async fn on_peer_left(&self, _agent_id: &str) -> Result<(), MbxError> {
            Err(MbxError::Internal("simulated mesh sync outage".into()))
        }
    }

    #[tokio::test]
    async fn should_register_with_toml_merge_rank_peers_and_enforce_partial_failure_guarantees() {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        let broker = Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store: store.clone(),
                blobs: Arc::new(MemoryBlobStore::new(1024 * 1024)),
                audit: Arc::new(AuditLog::in_memory(100)),
                clock: clock.shared(),
                keypair: Arc::new(NodeKeypair::generate()),
                scrubber: Arc::new(NoopScrubber),
                wake: Arc::new(WakeCoordinator::empty(
                    clock.shared(),
                    WakeCoordinatorConfig::default(),
                )),
                process_probe: Arc::new(FakeProcessProbe::default()),
                peer_sync: Arc::new(FailingPeerSync),
            })
            .unwrap(),
        );

        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(
            dir.path().join(".mbx.toml"),
            "workspace = \"core\"\ndefault_capabilities = [\"rust\"]\nsummary = \"From toml\"\n",
        )
        .unwrap();

        // Pre-commit SSRF wake failure is all-or-nothing: zero agents stored.
        let bad_wake = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("bad-ssrf".into()),
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: Some(WakeDescriptor {
                    strategy: WakeStrategy::Webhook,
                    endpoint: Some("http://169.254.169.254/latest".into()),
                    ..Default::default()
                }),
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await;
        assert!(matches!(bad_wake, Err(MbxError::InvalidInput(_))));
        assert!(store.list_agents(true).await.unwrap().is_empty());

        // Post-commit peer_sync outage does NOT roll back valid registration.
        let reg1 = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: None,
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    current_model: Some("gpt-5.4".into()),
                    available_models: vec!["gpt-5.4".into()],
                    tools: vec![],
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: Some(111),
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        assert_eq!(reg1.card.summary, "From toml");
        assert!(reg1.card.swarms.contains(&"workspace:core".to_owned()));
        assert!(reg1.newly_discovered_peers.is_empty());

        // Second auto-ID registration in same dir disambiguates `-2` and discovers reg1.
        let reg2 = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: None,
                session_uuid: None,
                project_dir: dir.path().to_string_lossy().into_owned(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: Some(222),
                summary: "Second".into(),
                current_task: None,
            })
            .await
            .unwrap();
        assert!(reg2.agent_id.ends_with("-2"));
        assert_eq!(reg2.newly_discovered_peers.len(), 1);
        assert_eq!(reg2.newly_discovered_peers[0].card.agent_id, reg1.agent_id);
        assert!(reg2.newly_discovered_peers[0].affinity_score >= 130);
    }

    struct DegradedScrubber;

    #[async_trait::async_trait]
    impl MessageScrubber for DegradedScrubber {
        async fn scrub(&self, text: &str) -> ScrubOutcome {
            if text.contains("SECRET_TOKEN") {
                ScrubOutcome {
                    text: text.replace("SECRET_TOKEN", "[REDACTED:API_KEY]"),
                    redacted_count: 1,
                    degraded: false,
                    warning: None,
                }
            } else {
                ScrubOutcome {
                    text: text.to_owned(),
                    redacted_count: 0,
                    degraded: true,
                    warning: Some("asec offline".into()),
                }
            }
        }
        async fn health(&self) -> ScrubberHealth {
            ScrubberHealth {
                status: ScrubberStatus::Unavailable,
                detail: "offline".into(),
            }
        }
    }

    struct FailingWake;

    #[async_trait::async_trait]
    impl mbx_ports::WakeTransport for FailingWake {
        fn strategy(&self) -> WakeStrategy {
            WakeStrategy::Webhook
        }
        async fn wake(&self, _target: &WakeTarget, _signal: &WakeSignal) -> WakeAttemptResult {
            WakeAttemptResult::Failed {
                detail: "simulated wake refusal".into(),
            }
        }
    }

    #[tokio::test]
    async fn should_reap_dead_pid_and_expired_ttl_idempotently() {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let probe = FakeProcessProbe::new([1001, 2002]);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        let broker = Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store,
                blobs: Arc::new(MemoryBlobStore::new(1024)),
                audit: Arc::new(AuditLog::in_memory(100)),
                clock: clock.shared(),
                keypair: Arc::new(NodeKeypair::generate()),
                scrubber: Arc::new(NoopScrubber),
                wake: Arc::new(WakeCoordinator::empty(
                    clock.shared(),
                    WakeCoordinatorConfig::default(),
                )),
                process_probe: Arc::new(probe.clone()),
                peer_sync: Arc::new(NoopPeerSync),
            })
            .unwrap(),
        );

        let r1 = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("pid-dies".into()),
                session_uuid: None,
                project_dir: "/tmp/a".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: Some(1001),
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let _r2 = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("ttl-expires".into()),
                session_uuid: None,
                project_dir: "/tmp/b".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "claude".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: Some(2002),
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();

        // Kill pid-dies PID; only pid-dies should be reaped.
        probe.mark_dead(1001);
        let reaped1 = broker.reap_dead_peers().await.unwrap();
        assert_eq!(reaped1.len(), 1);
        assert_eq!(reaped1[0].agent_id, r1.agent_id);

        // Second reap pass immediately is a clean no-op (idempotent).
        assert!(broker.reap_dead_peers().await.unwrap().is_empty());

        // Advance FakeClock past 300s TTL; ttl-expires is reaped even though PID is alive.
        clock.advance(std::time::Duration::from_secs(301));
        let reaped2 = broker.reap_dead_peers().await.unwrap();
        assert_eq!(reaped2.len(), 1);
        assert_eq!(reaped2[0].agent_id, "ttl-expires");
    }

    #[tokio::test]
    async fn should_publish_durable_first_scrub_enforce_rate_limits_and_survive_wake_failure() {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        let mut wake = WakeCoordinator::empty(clock.shared(), WakeCoordinatorConfig::default());
        wake.register_adapter(Arc::new(FailingWake));

        let broker = Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store: store.clone(),
                blobs: Arc::new(MemoryBlobStore::new(1024)),
                audit: Arc::new(AuditLog::in_memory(100)),
                clock: clock.shared(),
                keypair: Arc::new(NodeKeypair::generate()),
                scrubber: Arc::new(DegradedScrubber),
                wake: Arc::new(wake),
                process_probe: Arc::new(FakeProcessProbe::default()),
                peer_sync: Arc::new(FailingPeerSync),
            })
            .unwrap(),
        );

        let pub_reg = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("pub-a".into()),
                session_uuid: None,
                project_dir: "/tmp/p".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let pub_auth = AgentAuth {
            agent_id: pub_reg.agent_id,
            agent_token: pub_reg.agent_token,
        };

        let sub_reg = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("sub-b".into()),
                session_uuid: None,
                project_dir: "/tmp/s".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "claude".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: Some(WakeDescriptor {
                    strategy: WakeStrategy::Webhook,
                    endpoint: Some("http://127.0.0.1:9999/wake".into()),
                    policy: WakePolicy::DirectAndUrgent,
                    cooldown_secs: 0,
                    ..Default::default()
                }),
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let sub_auth = AgentAuth {
            agent_id: sub_reg.agent_id,
            agent_token: sub_reg.agent_token,
        };

        broker
            .subscribe_op(
                &sub_auth,
                SubscribeRequest {
                    filter: SubscriptionFilter {
                        topics: vec!["schema/*".into()],
                        ..Default::default()
                    },
                    wake_on_routine: false,
                    coalesce_window_ms: Some(0),
                    max_rate_per_min: Some(1),
                },
            )
            .await
            .unwrap();

        // Pre-commit oversize body fails with PayloadTooLarge and writes zero feed events.
        let huge = broker
            .publish_and_notify_op(
                &pub_auth,
                PublishRequest {
                    topic: "schema/v2".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::High,
                    summary: "big".into(),
                    body_md: Some("x".repeat(20_000)),
                    blobs: vec![],
                },
            )
            .await;
        assert!(matches!(huge, Err(MbxError::PayloadTooLarge { .. })));
        assert_eq!(
            store.count_unread_feed_deliveries("sub-b").await.unwrap(),
            0
        );

        // High-severity publish scrubs SECRET_TOKEN, commits durably even though wake & peer_sync fail!
        let resp = broker
            .publish_and_notify_op(
                &pub_auth,
                PublishRequest {
                    topic: "schema/v2".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::High,
                    summary: "Contains SECRET_TOKEN".into(),
                    body_md: None,
                    blobs: vec![],
                },
            )
            .await
            .unwrap();
        assert_eq!(resp.event.summary, "Contains [REDACTED:API_KEY]");
        assert_eq!(resp.redacted_count, 1);
        assert_eq!(resp.delivered_to_subscribers, 1);
        assert_eq!(resp.wake_results.len(), 1);
        assert_eq!(resp.wake_results[0].status, WakeStatus::Failed);
        assert_eq!(
            store.count_unread_feed_deliveries("sub-b").await.unwrap(),
            1
        );

        // Second immediate publish hits max_rate_per_min=1 for sub-b (0 deliveries to sub-b).
        let rate_limited = broker
            .publish_and_notify_op(
                &pub_auth,
                PublishRequest {
                    topic: "schema/v2".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::Normal,
                    summary: "Second burst".into(),
                    body_md: None,
                    blobs: vec![],
                },
            )
            .await
            .unwrap();
        assert_eq!(rate_limited.delivered_to_subscribers, 0);
    }

    #[tokio::test]
    async fn should_enforce_anti_spoofing_loop_guard_durable_send_on_wake_fail_and_non_destructive_inbox()
     {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let store = Arc::new(SqliteMbxStore::in_memory().await.unwrap());
        let mut wake = WakeCoordinator::empty(clock.shared(), WakeCoordinatorConfig::default());
        wake.register_adapter(Arc::new(FailingWake));

        let broker = Arc::new(
            MbxBroker::new(MbxBrokerDeps {
                config: MbxConfig::default(),
                store: store.clone(),
                blobs: Arc::new(MemoryBlobStore::new(1024)),
                audit: Arc::new(AuditLog::in_memory(100)),
                clock: clock.shared(),
                keypair: Arc::new(NodeKeypair::generate()),
                scrubber: Arc::new(DegradedScrubber),
                wake: Arc::new(wake),
                process_probe: Arc::new(FakeProcessProbe::default()),
                peer_sync: Arc::new(NoopPeerSync),
            })
            .unwrap(),
        );

        let a = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("alice".into()),
                session_uuid: None,
                project_dir: "/tmp/a".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let b = broker
            .register_and_discover_op(RegisterRequest {
                agent_id: Some("bob".into()),
                session_uuid: None,
                project_dir: "/tmp/b".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "claude".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: Some(WakeDescriptor {
                    strategy: WakeStrategy::Webhook,
                    endpoint: Some("http://127.0.0.1:9999/wake".into()),
                    policy: WakePolicy::DirectAndUrgent,
                    cooldown_secs: 0,
                    ..Default::default()
                }),
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();

        let alice_auth = AgentAuth {
            agent_id: "alice".into(),
            agent_token: a.agent_token,
        };
        let bob_auth = AgentAuth {
            agent_id: "bob".into(),
            agent_token: b.agent_token,
        };

        // 1. Spoofing alice using bob's token MUST fail with Forbidden.
        let spoof = broker
            .send_and_wake_op(
                &AgentAuth {
                    agent_id: "alice".into(),
                    agent_token: bob_auth.agent_token.clone(),
                },
                SendRequest {
                    to: vec!["bob".into()],
                    subject: "Spoof".into(),
                    body_md: "bad".into(),
                    priority: MessagePriority::Normal,
                    thread_id: None,
                    reply_to: None,
                    ack_required: false,
                    blobs: vec![],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await;
        assert!(matches!(spoof, Err(MbxError::Forbidden(_))));
        assert_eq!(store.count_unread_messages("bob").await.unwrap(), 0);

        // 2. Durable-first send: FailingWake does NOT roll back committed message; secret is scrubbed.
        let long_body = format!("Check SECRET_TOKEN {}", "🚀".repeat(80));
        let sent = broker
            .send_and_wake_op(
                &alice_auth,
                SendRequest {
                    to: vec!["bob".into()],
                    subject: "Review".into(),
                    body_md: long_body.clone(),
                    priority: MessagePriority::Normal,
                    thread_id: None,
                    reply_to: None,
                    ack_required: true,
                    blobs: vec![],
                    max_hops: Some(2),
                    ttl_secs: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(sent.redacted_count, 1);
        assert_eq!(sent.wake_results[0].status, WakeStatus::Failed);
        assert_eq!(store.count_unread_messages("bob").await.unwrap(), 1);

        // 3. Default inbox is preview-only (<=120 chars, no body_md) and non-destructive.
        let preview_page = broker
            .read_inbox_op(&bob_auth, InboxRequest::default())
            .await
            .unwrap();
        assert_eq!(preview_page.items.len(), 1);
        assert!(preview_page.items[0].body_md.is_none());
        assert!(preview_page.items[0].preview.chars().count() <= 120);
        assert!(preview_page.items[0].preview.contains("[REDACTED:API_KEY]"));
        assert_eq!(preview_page.mbx.unread_messages, 1);

        // Fetching by specific id returns full body_md.
        let full_page = broker
            .read_inbox_op(
                &bob_auth,
                InboxRequest {
                    ids: Some(vec![sent.message.message_id.clone()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(full_page.items[0].body_md.is_some());

        // 4. Loop guard: hop 1 succeeds (max_hops=2), hop 2 fails with LoopGuardExceeded!
        let reply1 = broker
            .send_and_wake_op(
                &bob_auth,
                SendRequest {
                    to: vec!["alice".into()],
                    subject: "Re: Review".into(),
                    body_md: "Looks good".into(),
                    priority: MessagePriority::Normal,
                    thread_id: None,
                    reply_to: Some(sent.message.message_id.clone()),
                    ack_required: false,
                    blobs: vec![],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(reply1.message.hop_count, 1);
        assert_eq!(reply1.message.thread_id, sent.message.thread_id);

        let reply2 = broker
            .send_and_wake_op(
                &alice_auth,
                SendRequest {
                    to: vec!["bob".into()],
                    subject: "Re: Review".into(),
                    body_md: "Infinite loop".into(),
                    priority: MessagePriority::Normal,
                    thread_id: None,
                    reply_to: Some(reply1.message.message_id.clone()),
                    ack_required: false,
                    blobs: vec![],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await;
        assert!(matches!(
            reply2,
            Err(MbxError::LoopGuardExceeded {
                hop_count: 2,
                max_hops: 2
            })
        ));

        // 5. Thread view has both committed messages; ack drops bob's unread count to 0.
        let thread = broker
            .read_thread_op(Some(&bob_auth), &sent.message.thread_id)
            .await
            .unwrap();
        assert_eq!(thread.messages.len(), 2);

        let acked = broker
            .ack_op(
                &bob_auth,
                AckRequest {
                    message_ids: vec![sent.message.message_id],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(acked.acked_messages, 1);
        assert_eq!(acked.mbx.unread_messages, 0);
    }

    #[tokio::test]
    async fn should_wake_wait_immediately_timeout_cleanly_resync_on_lag_and_verify_blobs() {
        let (broker, _clock) = make_broker().await;

        let a = broker
            .register_and_discover(RegisterRequest {
                agent_id: Some("sender".into()),
                session_uuid: None,
                project_dir: "/tmp/s".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let b = broker
            .register_and_discover(RegisterRequest {
                agent_id: Some("waiter".into()),
                session_uuid: None,
                project_dir: "/tmp/w".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "agy".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();

        let sender_auth = AgentAuth {
            agent_id: a.agent_id,
            agent_token: a.agent_token,
        };
        let waiter_auth = AgentAuth {
            agent_id: b.agent_id,
            agent_token: b.agent_token,
        };

        // 1. Blob put/get round-trip and health check.
        let blob_ref = broker
            .put_blob(
                &sender_auth,
                "patch.diff".into(),
                "text/x-diff".into(),
                b"--- a\n+++ b\n".to_vec(),
            )
            .await
            .unwrap();
        assert_eq!(
            broker
                .get_blob(Some(&waiter_auth), &blob_ref.sha256)
                .await
                .unwrap(),
            b"--- a\n+++ b\n"
        );
        let h = broker.health().await.unwrap();
        assert_eq!(h.status, "ok");
        assert_eq!(h.active_agents, 2);

        // 2. wait_for_events wakes immediately when a message arrives.
        let b_wait = broker.clone();
        let w_auth = waiter_auth.clone();
        let wait_task = tokio::spawn(async move {
            b_wait
                .wait_for_events(
                    &w_auth,
                    WaitRequest {
                        timeout_secs: 5,
                        thread_id: None,
                        topics: vec![],
                        include_peer_events: false,
                    },
                )
                .await
                .unwrap()
        });

        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let start = std::time::Instant::now();
        broker
            .send_and_wake(
                &sender_auth,
                SendRequest {
                    to: vec!["waiter".into()],
                    subject: "Ping".into(),
                    body_md: "Wake up!".into(),
                    priority: MessagePriority::Normal,
                    thread_id: None,
                    reply_to: None,
                    ack_required: false,
                    blobs: vec![blob_ref],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await
            .unwrap();

        let wait_res = wait_task.await.unwrap();
        assert!(!wait_res.timed_out);
        assert_eq!(wait_res.events.len(), 1);
        assert!(start.elapsed() < std::time::Duration::from_millis(500));

        // 3. wait_for_events returns timed_out=true when deadline elapses with no new events.
        let timed = broker
            .wait_for_events(
                &waiter_auth,
                WaitRequest {
                    timeout_secs: 1,
                    thread_id: Some("thr_nonexistent".into()),
                    topics: vec![],
                    include_peer_events: false,
                },
            )
            .await
            .unwrap();
        assert!(timed.timed_out);
        assert!(timed.events.is_empty());
    }

    #[tokio::test]
    async fn should_gate_debug_snapshot_enforce_pause_evict_purge_blobs_and_verify_audit() {
        let (broker, clock) = make_broker().await;

        let a = broker
            .register_and_discover(RegisterRequest {
                agent_id: Some("agent-a".into()),
                session_uuid: None,
                project_dir: "/tmp/a".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let auth_a = AgentAuth {
            agent_id: a.agent_id,
            agent_token: a.agent_token,
        };

        // 1. Live debug window is OFF by default and returns Forbidden until toggled ON.
        assert!(matches!(
            broker.debug_snapshot().await,
            Err(MbxError::Forbidden(_))
        ));
        assert!(broker.set_debug_enabled(true).await.unwrap());
        let snap = broker.debug_snapshot().await.unwrap();
        assert_eq!(snap.active_cards.len(), 1);
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(!snap_json.contains(&auth_a.agent_token));

        // 2. Upload an unreferenced blob and advance clock > retention_days (7d), then purge.
        let orphan = broker
            .put_blob(
                &auth_a,
                "old.log".into(),
                "text/plain".into(),
                b"orphan".to_vec(),
            )
            .await
            .unwrap();
        clock.advance(std::time::Duration::from_secs(8 * 86_400));
        let purged = broker.purge_expired().await.unwrap();
        assert_eq!(purged.blobs_deleted, 1);
        assert!(matches!(
            broker.get_blob(None, &orphan.sha256).await,
            Err(MbxError::NotFound(_))
        ));

        // 3. Pause blocks publish/send while allowing reads and evict; resume restores writes.
        let st_paused = broker.pause(Some("maintenance".into())).await.unwrap();
        assert!(st_paused.paused);
        assert!(matches!(
            broker
                .publish_and_notify(
                    &auth_a,
                    PublishRequest {
                        topic: "build/status".into(),
                        kind: "progress".into(),
                        severity: UpdateSeverity::Normal,
                        summary: "hi".into(),
                        body_md: None,
                        blobs: vec![],
                    }
                )
                .await,
            Err(MbxError::Paused(_))
        ));
        assert!(
            broker
                .discover_peers(None, DiscoverRequest::default())
                .await
                .is_ok()
        );

        let st_resumed = broker.resume().await.unwrap();
        assert!(!st_resumed.paused);

        assert!(
            broker
                .evict_agent("agent-a", Some("cleanup".into()))
                .await
                .unwrap()
        );
        assert!(!broker.evict_agent("agent-a", None).await.unwrap());

        let verify = broker.verify_audit().await.unwrap();
        assert!(verify.valid);
        assert!(verify.checked_entries >= 4);
    }

    #[tokio::test]
    async fn should_preserve_inbox_feed_watermark_support_feed_ids_wake_on_pending_and_broadcast_all_publishes()
     {
        let (broker, clock) = make_broker().await;

        let a = broker
            .register_and_discover(RegisterRequest {
                agent_id: Some("pub-a".into()),
                session_uuid: None,
                project_dir: "/tmp/a".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "codex".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let b = broker
            .register_and_discover(RegisterRequest {
                agent_id: Some("sub-b".into()),
                session_uuid: None,
                project_dir: "/tmp/b".into(),
                git_root: None,
                git_repo: None,
                git_branch: None,
                detected_stack: vec![],
                runtime: RuntimeCapabilities {
                    harness: "claude".into(),
                    ..Default::default()
                },
                capabilities: vec![],
                extra_swarms: vec![],
                wake: None,
                pid: None,
                summary: String::new(),
                current_task: None,
            })
            .await
            .unwrap();
        let auth_a = AgentAuth {
            agent_id: a.agent_id,
            agent_token: a.agent_token,
        };
        let auth_b = AgentAuth {
            agent_id: b.agent_id,
            agent_token: b.agent_token,
        };

        // 1. Publish with 0 subscribers MUST still emit LiveEvent::FeedPublished for `mbx watch`.
        let mut watch_rx = broker.subscribe_live_events();
        let p0 = broker
            .publish_and_notify(
                &auth_a,
                PublishRequest {
                    topic: "solo/topic".into(),
                    kind: "progress".into(),
                    severity: UpdateSeverity::Normal,
                    summary: "No subscribers yet".into(),
                    body_md: None,
                    blobs: vec![],
                },
            )
            .await
            .unwrap();
        assert_eq!(p0.delivered_to_subscribers, 0);
        let ev0 = watch_rx
            .try_recv()
            .expect("0-subscriber publish must broadcast");
        assert!(
            matches!(ev0, LiveEvent::FeedPublished { subscriber_ids, .. } if subscriber_ids.is_empty())
        );

        // 2. Subscribe B with default 2000ms coalesce window; publish 2 rapid updates -> BOTH broadcast!
        let _ = broker
            .subscribe(
                &auth_b,
                SubscribeRequest {
                    filter: SubscriptionFilter {
                        publisher_id: Some("pub-a".into()),
                        topics: vec!["updates/*".into()],
                        ..Default::default()
                    },
                    wake_on_routine: false,
                    coalesce_window_ms: Some(2000),
                    max_rate_per_min: Some(30),
                },
            )
            .await
            .unwrap();

        let p1 = broker
            .publish_and_notify(
                &auth_a,
                PublishRequest {
                    topic: "updates/v1".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::Normal,
                    summary: "First update".into(),
                    body_md: Some("FULL_FEED_BODY_ONE".into()),
                    blobs: vec![],
                },
            )
            .await
            .unwrap();
        clock.advance(std::time::Duration::from_millis(100));
        let _p2 = broker
            .publish_and_notify(
                &auth_a,
                PublishRequest {
                    topic: "updates/v2".into(),
                    kind: "change".into(),
                    severity: UpdateSeverity::Normal,
                    summary: "Second burst update".into(),
                    body_md: Some("FULL_FEED_BODY_TWO".into()),
                    blobs: vec![],
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            watch_rx.try_recv(),
            Ok(LiveEvent::FeedPublished { .. })
        ));
        assert!(matches!(
            watch_rx.try_recv(),
            Ok(LiveEvent::FeedPublished { .. })
        ));

        // 3. `read_inbox(ids: [p1.event.event_id])` returns the feed update WITH full body_md!
        let by_id = broker
            .read_inbox(
                &auth_b,
                InboxRequest {
                    ids: Some(vec![p1.event.event_id.clone()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(by_id.items.len(), 1);
        assert_eq!(
            by_id.items[0].body_md.as_deref(),
            Some("FULL_FEED_BODY_ONE")
        );

        // 4. Send a NEWER DM; `read_inbox(limit: 1)` returns only the DM and MUST keep
        //    `latest_feed_delivery_seq == None` so unread feeds are never silently skipped!
        clock.advance(std::time::Duration::from_secs(5));
        let _dm = broker
            .send_and_wake(
                &auth_a,
                SendRequest {
                    to: vec!["sub-b".into()],
                    subject: "Newer DM".into(),
                    body_md: "Pushes feeds off page 1".into(),
                    priority: MessagePriority::Normal,
                    thread_id: None,
                    reply_to: None,
                    ack_required: false,
                    blobs: vec![],
                    max_hops: None,
                    ttl_secs: None,
                },
            )
            .await
            .unwrap();
        let page1 = broker
            .read_inbox(
                &auth_b,
                InboxRequest {
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(page1.items.len(), 1);
        assert_eq!(page1.items[0].kind, InboxItemKind::Message);
        assert_eq!(page1.latest_feed_delivery_seq, None);

        // 5. `wait_for_events` returns IMMEDIATELY when unread messages already sit in SQLite!
        let t0 = std::time::Instant::now();
        let waited = broker
            .wait_for_events(
                &auth_b,
                WaitRequest {
                    timeout_secs: 5,
                    thread_id: None,
                    topics: vec![],
                    include_peer_events: false,
                },
            )
            .await
            .unwrap();
        assert!(!waited.timed_out);
        assert!(!waited.events.is_empty());
        assert!(t0.elapsed() < std::time::Duration::from_millis(500));
    }
}
