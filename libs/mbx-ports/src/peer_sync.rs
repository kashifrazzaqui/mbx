use async_trait::async_trait;
use mbx_types::{AgentCard, FeedEvent, MbxError};

/// Phase 2 P2P sync hook (`libs/mbx-mesh`). No-op in v1 local mode.
#[async_trait]
pub trait PeerSyncPort: Send + Sync + 'static {
    async fn on_card_committed(&self, card: &AgentCard) -> Result<(), MbxError>;
    async fn on_feed_committed(&self, event: &FeedEvent) -> Result<(), MbxError>;
    async fn on_peer_left(&self, agent_id: &str) -> Result<(), MbxError>;
}

/// Default v1 local-only no-op implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopPeerSync;

#[async_trait]
impl PeerSyncPort for NoopPeerSync {
    async fn on_card_committed(&self, _card: &AgentCard) -> Result<(), MbxError> {
        Ok(())
    }

    async fn on_feed_committed(&self, _event: &FeedEvent) -> Result<(), MbxError> {
        Ok(())
    }

    async fn on_peer_left(&self, _agent_id: &str) -> Result<(), MbxError> {
        Ok(())
    }
}
