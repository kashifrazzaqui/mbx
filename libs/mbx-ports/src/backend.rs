use async_trait::async_trait;
use mbx_audit::{AuditEntry, AuditFilter, ChainVerification};
use mbx_types::{
    AckRequest, AckResponse, AdminStatusResponse, AdvertiseRequest, AdvertiseResponse, AgentAuth,
    BlobRef, DebugSnapshot, DiscoverRequest, DiscoverResponse, HealthResponse, InboxPage,
    InboxRequest, LiveEvent, MbxError, PiggybackMeta, PublishRequest, PublishResponse, PurgeResult,
    RegisterRequest, RegisterResponse, SendRequest, SendResponse, SubscribeRequest,
    SubscribeResponse, Subscription, ThreadSummary, ThreadView, WaitRequest, WaitResponse,
};

/// Agent-facing transport-free broker interface consumed by `mbx-mcp`,
/// `mbx-http` Agent router, CLI, and `kcode`.
#[async_trait]
pub trait MbxBackend: Send + Sync + 'static {
    async fn register_and_discover(
        &self,
        req: RegisterRequest,
    ) -> Result<RegisterResponse, MbxError>;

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

    async fn read_inbox(&self, auth: &AgentAuth, req: InboxRequest) -> Result<InboxPage, MbxError>;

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

/// Admin-only operations mounted exclusively on `0600` Admin UDS
/// (compile-time isolated from `mbx-mcp` and TCP).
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
