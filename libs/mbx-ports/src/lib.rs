pub mod backend;
pub mod peer_sync;
pub mod scrubber;
pub mod store;
pub mod wake;

pub use backend::{MbxAdminBackend, MbxBackend};
pub use peer_sync::{NoopPeerSync, PeerSyncPort};
pub use scrubber::{MessageScrubber, NoopScrubber};
pub use store::{
    AckStoreResult, AgentCursor, AgentWithChangeSeq, FeedDeliveryRecord, MbxStore,
    MessageDeliveryRecord, NewFeedEventDraft, PayloadSigner, PurgeStoreResult,
    RegisterAgentStoreInput, RegisterAgentStoreResult, StorageStats, StoredAgent,
    UpdateCardStoreResult,
};
pub use wake::WakeTransport;

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use mbx_types::{
        AgentStatus, ScrubberStatus, WakeAttemptResult, WakeDescriptor, WakeSignal, WakeStrategy,
        WakeTarget, WakeTriggerKind,
    };

    struct DummyWake;

    #[async_trait]
    impl WakeTransport for DummyWake {
        fn strategy(&self) -> WakeStrategy {
            WakeStrategy::Webhook
        }

        async fn wake(&self, _target: &WakeTarget, _signal: &WakeSignal) -> WakeAttemptResult {
            WakeAttemptResult::Woken { detail: None }
        }
    }

    #[tokio::test]
    async fn should_provide_noop_scrubber_noop_peer_sync_payload_signer_and_default_unsupported_steer()
     {
        let signer = |bytes: &[u8]| format!("sig:{}", bytes.len());
        assert_eq!(PayloadSigner::sign(&signer, b"abc"), "sig:3");

        let scrubber = NoopScrubber;
        let out = scrubber.scrub("plain text").await;
        assert_eq!(out.text, "plain text");
        assert_eq!(out.redacted_count, 0);
        assert!(!out.degraded);
        assert_eq!(scrubber.health().await.status, ScrubberStatus::Disabled);

        let sync = NoopPeerSync;
        assert!(sync.on_peer_left("agent-1").await.is_ok());

        let wake = DummyWake;
        let target = WakeTarget {
            agent_id: "a".into(),
            status: AgentStatus::Busy,
            wake: WakeDescriptor::default(),
        };
        let signal = WakeSignal {
            trigger: WakeTriggerKind::DirectMessage,
            urgent: true,
            sender_id: "b".into(),
            summary: "hi".into(),
            prompt: "read inbox".into(),
            reference_id: "m1".into(),
            thread_id: None,
        };
        assert_eq!(
            wake.wake(&target, &signal).await,
            WakeAttemptResult::Woken { detail: None }
        );
        assert_eq!(
            wake.steer(&target, &signal).await,
            WakeAttemptResult::Unsupported
        );
    }

    #[test]
    fn should_ensure_all_port_traits_are_dyn_compatible() {
        fn _assert_dyn_store(_: &dyn MbxStore) {}
        fn _assert_dyn_scrubber(_: &dyn MessageScrubber) {}
        fn _assert_dyn_wake(_: &dyn WakeTransport) {}
        fn _assert_dyn_peer_sync(_: &dyn PeerSyncPort) {}
        fn _assert_dyn_backend(_: &dyn MbxBackend) {}
        fn _assert_dyn_admin(_: &dyn MbxAdminBackend) {}
        fn _assert_dyn_signer(_: &dyn PayloadSigner) {}
    }
}
