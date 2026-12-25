use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use mbx_clock::Clock;
use mbx_ports::WakeTransport;
use mbx_types::{
    AgentStatus, WakeAttemptResult, WakeOutcome, WakePolicy, WakeSignal, WakeStatus, WakeStrategy,
    WakeTarget, WakeTriggerKind,
};

#[derive(Debug, Clone)]
pub struct WakeCoordinatorConfig {
    pub default_policy: WakePolicy,
    pub default_cooldown_secs: u64,
    pub request_timeout_ms: u64,
}

impl Default for WakeCoordinatorConfig {
    fn default() -> Self {
        Self {
            default_policy: WakePolicy::DirectAndUrgent,
            default_cooldown_secs: 10,
            request_timeout_ms: 3_000,
        }
    }
}

/// Evaluates wake policy, peer status, cooldown, and urgent steering across
/// registered `WakeTransport` adapters within a strict bounded request timeout.
pub struct WakeCoordinator {
    adapters: HashMap<WakeStrategy, Arc<dyn WakeTransport>>,
    clock: Arc<dyn Clock>,
    config: WakeCoordinatorConfig,
}

impl WakeCoordinator {
    pub fn empty(clock: Arc<dyn Clock>, config: WakeCoordinatorConfig) -> Self {
        Self {
            adapters: HashMap::new(),
            clock,
            config,
        }
    }

    pub fn register_adapter(&mut self, adapter: Arc<dyn WakeTransport>) {
        self.adapters.insert(adapter.strategy(), adapter);
    }

    pub fn config(&self) -> &WakeCoordinatorConfig {
        &self.config
    }

    /// Evaluates policy/status/cooldown and dispatches wake or urgent steer within
    /// `config.request_timeout_ms`. Never panics or propagates transport errors.
    pub async fn dispatch(
        &self,
        target: &WakeTarget,
        signal: &WakeSignal,
        last_wake_at: Option<DateTime<Utc>>,
        subscription_wake_override: bool,
    ) -> WakeOutcome {
        let strategy = target.wake.strategy;
        if strategy == WakeStrategy::None {
            return outcome(target, WakeStatus::NotNeeded, None);
        }

        let Some(adapter) = self.adapters.get(&strategy) else {
            return outcome(
                target,
                WakeStatus::NotNeeded,
                Some("no wake adapter registered for strategy".into()),
            );
        };

        // Policy evaluation.
        match target.wake.policy {
            WakePolicy::ManualOnly => {
                return outcome(
                    target,
                    WakeStatus::NotNeeded,
                    Some("manual_only policy".into()),
                );
            }
            WakePolicy::DirectAndUrgent => {
                let qualifies = signal.trigger == WakeTriggerKind::DirectMessage
                    || signal.urgent
                    || subscription_wake_override;
                if !qualifies {
                    return outcome(target, WakeStatus::NotNeeded, None);
                }
            }
            WakePolicy::AllSubscribed => {}
        }

        // Offline peers cannot be woken; message/feed stays durable in SQLite.
        if target.status == AgentStatus::Offline {
            return outcome(target, WakeStatus::Queued, Some("peer is offline".into()));
        }

        // Busy peers are never interrupted for non-urgent traffic.
        if target.status == AgentStatus::Busy && !signal.urgent {
            return outcome(
                target,
                WakeStatus::Queued,
                Some("peer is busy; queued for turn end".into()),
            );
        }

        // Per-peer cooldown check.
        let cooldown_secs = target.wake.cooldown_secs;
        if cooldown_secs > 0
            && let Some(prev) = last_wake_at
        {
            let elapsed = self.clock.now_utc() - prev;
            if elapsed < chrono::Duration::seconds(cooldown_secs as i64) {
                return outcome(
                    target,
                    WakeStatus::CooldownSkipped,
                    Some(format!("within {cooldown_secs}s cooldown window")),
                );
            }
        }

        let timeout = Duration::from_millis(self.config.request_timeout_ms.max(1));

        if target.status == AgentStatus::Busy {
            match tokio::time::timeout(timeout, adapter.steer(target, signal)).await {
                Ok(WakeAttemptResult::Steered { detail }) => {
                    outcome(target, WakeStatus::Steered, detail)
                }
                Ok(WakeAttemptResult::Woken { detail }) => {
                    outcome(target, WakeStatus::Steered, detail)
                }
                Ok(WakeAttemptResult::Unsupported) => outcome(
                    target,
                    WakeStatus::Queued,
                    Some("mid-turn steer unsupported; queued for turn end".into()),
                ),
                Ok(WakeAttemptResult::Failed { detail }) => {
                    tracing::warn!(agent_id = %target.agent_id, ?strategy, %detail, "steer attempt failed");
                    outcome(target, WakeStatus::Failed, Some(detail))
                }
                Err(_) => {
                    let detail = format!("steer timed out after {}ms", timeout.as_millis());
                    tracing::warn!(agent_id = %target.agent_id, ?strategy, %detail, "steer timed out");
                    outcome(target, WakeStatus::Failed, Some(detail))
                }
            }
        } else {
            match tokio::time::timeout(timeout, adapter.wake(target, signal)).await {
                Ok(WakeAttemptResult::Woken { detail }) => {
                    outcome(target, WakeStatus::Woken, detail)
                }
                Ok(WakeAttemptResult::Steered { detail }) => {
                    outcome(target, WakeStatus::Woken, detail)
                }
                Ok(WakeAttemptResult::Unsupported) => outcome(
                    target,
                    WakeStatus::Queued,
                    Some("wake unsupported; queued".into()),
                ),
                Ok(WakeAttemptResult::Failed { detail }) => {
                    tracing::warn!(agent_id = %target.agent_id, ?strategy, %detail, "wake attempt failed");
                    outcome(target, WakeStatus::Failed, Some(detail))
                }
                Err(_) => {
                    let detail = format!("wake timed out after {}ms", timeout.as_millis());
                    tracing::warn!(agent_id = %target.agent_id, ?strategy, %detail, "wake timed out");
                    outcome(target, WakeStatus::Failed, Some(detail))
                }
            }
        }
    }
}

fn outcome(target: &WakeTarget, status: WakeStatus, detail: Option<String>) -> WakeOutcome {
    WakeOutcome {
        recipient_id: target.agent_id.clone(),
        strategy: target.wake.strategy,
        status,
        detail,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use mbx_clock::FakeClock;
    use mbx_types::WakeDescriptor;

    struct StubAdapter {
        strategy: WakeStrategy,
        steer_supported: bool,
        delay: Option<Duration>,
    }

    #[async_trait]
    impl WakeTransport for StubAdapter {
        fn strategy(&self) -> WakeStrategy {
            self.strategy
        }

        async fn wake(&self, _target: &WakeTarget, _signal: &WakeSignal) -> WakeAttemptResult {
            if let Some(d) = self.delay {
                tokio::time::sleep(d).await;
            }
            WakeAttemptResult::Woken {
                detail: Some("ok".into()),
            }
        }

        async fn steer(&self, _target: &WakeTarget, _signal: &WakeSignal) -> WakeAttemptResult {
            if let Some(d) = self.delay {
                tokio::time::sleep(d).await;
            }
            if self.steer_supported {
                WakeAttemptResult::Steered {
                    detail: Some("steered".into()),
                }
            } else {
                WakeAttemptResult::Unsupported
            }
        }
    }

    fn target(status: AgentStatus, policy: WakePolicy, strategy: WakeStrategy) -> WakeTarget {
        WakeTarget {
            agent_id: "peer-b".into(),
            status,
            wake: WakeDescriptor {
                strategy,
                endpoint: None,
                target_id: None,
                auth_token_env: None,
                policy,
                cooldown_secs: 10,
            },
        }
    }

    fn signal(trigger: WakeTriggerKind, urgent: bool) -> WakeSignal {
        WakeSignal {
            trigger,
            urgent,
            sender_id: "peer-a".into(),
            summary: "Update".into(),
            prompt: "Please check mbx_inbox".into(),
            reference_id: "ref-1".into(),
            thread_id: None,
        }
    }

    #[tokio::test]
    async fn should_enforce_policy_busy_steer_cooldown_and_bounded_timeout() {
        let clock = FakeClock::at_epoch_ms(1_700_000_000_000);
        let mut coord = WakeCoordinator::empty(
            clock.shared(),
            WakeCoordinatorConfig {
                request_timeout_ms: 80,
                ..Default::default()
            },
        );
        coord.register_adapter(Arc::new(StubAdapter {
            strategy: WakeStrategy::CodexWs,
            steer_supported: true,
            delay: None,
        }));
        coord.register_adapter(Arc::new(StubAdapter {
            strategy: WakeStrategy::OpenCodeHttp,
            steer_supported: false,
            delay: None,
        }));
        coord.register_adapter(Arc::new(StubAdapter {
            strategy: WakeStrategy::Webhook,
            steer_supported: false,
            delay: Some(Duration::from_secs(10)),
        }));

        // Routine feed does not wake under DirectAndUrgent unless subscription override is true.
        let routine = coord
            .dispatch(
                &target(
                    AgentStatus::Idle,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::CodexWs,
                ),
                &signal(WakeTriggerKind::FeedUpdate, false),
                None,
                false,
            )
            .await;
        assert_eq!(routine.status, WakeStatus::NotNeeded);

        let override_res = coord
            .dispatch(
                &target(
                    AgentStatus::Idle,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::CodexWs,
                ),
                &signal(WakeTriggerKind::FeedUpdate, false),
                None,
                true,
            )
            .await;
        assert_eq!(override_res.status, WakeStatus::Woken);

        // Cooldown skips repeat wake within 10s, then succeeds after FakeClock advances.
        let last_wake = Some(clock.now_utc());
        clock.advance(Duration::from_secs(5));
        let skipped = coord
            .dispatch(
                &target(
                    AgentStatus::Idle,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::CodexWs,
                ),
                &signal(WakeTriggerKind::DirectMessage, false),
                last_wake,
                false,
            )
            .await;
        assert_eq!(skipped.status, WakeStatus::CooldownSkipped);

        clock.advance(Duration::from_secs(6));
        let woken = coord
            .dispatch(
                &target(
                    AgentStatus::Idle,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::CodexWs,
                ),
                &signal(WakeTriggerKind::DirectMessage, false),
                last_wake,
                false,
            )
            .await;
        assert_eq!(woken.status, WakeStatus::Woken);

        // Busy peer: normal priority queues; urgent steers if supported, else queues cleanly.
        let busy_normal = coord
            .dispatch(
                &target(
                    AgentStatus::Busy,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::CodexWs,
                ),
                &signal(WakeTriggerKind::DirectMessage, false),
                None,
                false,
            )
            .await;
        assert_eq!(busy_normal.status, WakeStatus::Queued);

        let busy_urgent_steer = coord
            .dispatch(
                &target(
                    AgentStatus::Busy,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::CodexWs,
                ),
                &signal(WakeTriggerKind::DirectMessage, true),
                None,
                false,
            )
            .await;
        assert_eq!(busy_urgent_steer.status, WakeStatus::Steered);

        let busy_urgent_fallback = coord
            .dispatch(
                &target(
                    AgentStatus::Busy,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::OpenCodeHttp,
                ),
                &signal(WakeTriggerKind::DirectMessage, true),
                None,
                false,
            )
            .await;
        assert_eq!(busy_urgent_fallback.status, WakeStatus::Queued);

        // Hung adapter fails within request_timeout_ms instead of blocking.
        let start = std::time::Instant::now();
        let timed_out = coord
            .dispatch(
                &target(
                    AgentStatus::Idle,
                    WakePolicy::DirectAndUrgent,
                    WakeStrategy::Webhook,
                ),
                &signal(WakeTriggerKind::DirectMessage, false),
                None,
                false,
            )
            .await;
        assert_eq!(timed_out.status, WakeStatus::Failed);
        assert!(timed_out.detail.unwrap().contains("timed out"));
        assert!(start.elapsed() < Duration::from_millis(500));
    }
}
