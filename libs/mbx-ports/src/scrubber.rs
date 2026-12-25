use async_trait::async_trait;
use mbx_types::{ScrubOutcome, ScrubberHealth, ScrubberStatus};

#[async_trait]
pub trait MessageScrubber: Send + Sync + 'static {
    /// Scrubs text before storage. Never fails closed on transient scrubber outage;
    /// returns `ScrubOutcome { degraded: true, .. }` on graceful fallback.
    async fn scrub(&self, text: &str) -> ScrubOutcome;

    /// Reports current scrubber availability for `/healthz` and `mbx doctor`.
    async fn health(&self) -> ScrubberHealth;
}

/// Pass-through scrubber used when `mbx.scrub.mode = off` or in isolated unit tests.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopScrubber;

#[async_trait]
impl MessageScrubber for NoopScrubber {
    async fn scrub(&self, text: &str) -> ScrubOutcome {
        ScrubOutcome {
            text: text.to_owned(),
            redacted_count: 0,
            degraded: false,
            warning: None,
        }
    }

    async fn health(&self) -> ScrubberHealth {
        ScrubberHealth {
            status: ScrubberStatus::Disabled,
            detail: "secret scrubbing is disabled (mbx.scrub.mode = off)".into(),
        }
    }
}
