pub mod agent;
pub mod config;
pub mod error;
pub mod messaging;
pub mod rpc;
pub mod subscription;
pub mod swarm;

pub use agent::{
    AgentAuth, AgentCard, AgentStatus, DomainCapability, DomainCapabilityInput,
    RuntimeCapabilities, WakeDescriptor, WakeStrategy,
};
pub use config::{MAX_HOPS_HARD_CAP, MbxConfig, ScrubMode, WakePolicy};
pub use error::{MbxError, truncate_preview, validate_agent_id, validate_topic};
pub use messaging::{
    BlobRef, DirectMessage, DiscoveredPeer, FeedEvent, LiveEvent, MessagePriority,
    PeerChangeRecord, PiggybackMeta, ScrubOutcome, ScrubberHealth, ScrubberStatus, UpdateSeverity,
    WakeAttemptResult, WakeOutcome, WakeSignal, WakeStatus, WakeTarget, WakeTriggerKind,
};
pub use rpc::{
    AckRequest, AckResponse, AdminStatusResponse, AdvertiseRequest, AdvertiseResponse,
    DebugSnapshot, DiscoverRequest, DiscoverResponse, HealthResponse, InboxItem, InboxItemKind,
    InboxPage, InboxRequest, PublishRequest, PublishResponse, PurgeResult, RegisterRequest,
    RegisterResponse, SendRequest, SendResponse, SubscribeRequest, SubscribeResponse,
    ThreadSummary, ThreadView, WaitRequest, WaitResponse,
};
pub use subscription::{
    CompiledSubscriptionFilter, LifecycleEventKind, Subscription, SubscriptionFilter,
    compile_globset,
};
pub use swarm::{derive_swarm_keys, swarm_affinity_score};
