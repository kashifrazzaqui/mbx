use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures::Future;
use mbx_ports::WakeTransport;
use mbx_types::{WakeAttemptResult, WakeSignal, WakeStrategy, WakeTarget};

pub type WakeCallback = Arc<
    dyn Fn(WakeTarget, WakeSignal) -> Pin<Box<dyn Future<Output = WakeAttemptResult> + Send>>
        + Send
        + Sync,
>;

/// Native in-process wake adapter for embedding `mbx` directly inside `kcode`.
pub struct InProcessCallbackWake {
    on_wake: WakeCallback,
    on_steer: Option<WakeCallback>,
}

impl InProcessCallbackWake {
    pub fn new(on_wake: WakeCallback, on_steer: Option<WakeCallback>) -> Self {
        Self { on_wake, on_steer }
    }
}

#[async_trait]
impl WakeTransport for InProcessCallbackWake {
    fn strategy(&self) -> WakeStrategy {
        WakeStrategy::InProcess
    }

    async fn wake(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        (self.on_wake)(target.clone(), signal.clone()).await
    }

    async fn steer(&self, target: &WakeTarget, signal: &WakeSignal) -> WakeAttemptResult {
        match &self.on_steer {
            Some(cb) => cb(target.clone(), signal.clone()).await,
            None => WakeAttemptResult::Unsupported,
        }
    }
}
