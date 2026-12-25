use async_trait::async_trait;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};

#[async_trait]
pub trait WakeTransport: Send + Sync + 'static {
    fn strategy(&self) -> WakeStrategy;

    /// Wakes an idle peer so it continues its session and reads unread mail/updates.
    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult;

    /// Steers a busy mid-turn peer on urgent messages. Default returns `Unsupported`.
    async fn steer(&self, _target: &WakeTarget, _signal: &WakeSignal) -> WakeAttemptResult {
        WakeAttemptResult::unsupported()
    }
}
