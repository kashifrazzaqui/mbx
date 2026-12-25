use std::collections::HashSet;

use mbx_audit::{AuditAction, AuditOutcome, NewAuditEvent};
use mbx_ports::NewFeedEventDraft;
use mbx_types::{
    AgentAuth, CompiledSubscriptionFilter, LiveEvent, MbxError, PiggybackMeta, PublishRequest,
    PublishResponse, SubscribeRequest, SubscribeResponse, Subscription, UpdateSeverity, WakeSignal,
    WakeStatus, WakeTarget, WakeTriggerKind, validate_topic,
};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::MbxBroker;
use crate::auth::{NodeKeypairSigner, authenticate_agent, build_piggyback_meta};

pub(crate) async fn subscribe(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: SubscribeRequest,
) -> Result<SubscribeResponse, MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    if req.filter.is_empty() {
        return Err(MbxError::InvalidInput(
            "subscription filter must specify at least one criterion (publisher_id, project_glob, git_repo, capability, topics, or lifecycle_events)".into(),
        ));
    }
    // Compile upfront so invalid glob syntax fails fast before DB write.
    let _ = CompiledSubscriptionFilter::compile(&req.filter)?;

    let now = broker.clock.now_utc();
    let sub = Subscription {
        subscription_id: format!("sub_{}", Uuid::now_v7()),
        subscriber_id: auth.agent_id.clone(),
        filter: req.filter,
        wake_on_routine: req.wake_on_routine,
        coalesce_window_ms: req
            .coalesce_window_ms
            .unwrap_or(broker.config.pubsub_default_coalesce_window_ms),
        max_rate_per_min: req
            .max_rate_per_min
            .unwrap_or(broker.config.pubsub_default_max_rate_per_min)
            .max(1),
        created_at: now,
    };

    let created = broker.store.create_subscription(&sub).await?;
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: auth.agent_id.clone(),
            action: AuditAction::Subscribe,
            target: Some(created.subscription_id.clone()),
            outcome: AuditOutcome::Allowed,
            detail: format!("wake_on_routine={}", created.wake_on_routine),
        },
        now,
    );

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(SubscribeResponse {
        subscription: created,
        mbx,
    })
}

pub(crate) async fn unsubscribe(
    broker: &MbxBroker,
    auth: &AgentAuth,
    subscription_id: &str,
) -> Result<PiggybackMeta, MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    let removed = broker
        .store
        .delete_subscription(&auth.agent_id, subscription_id)
        .await?;
    if !removed {
        return Err(MbxError::NotFound(format!(
            "subscription '{subscription_id}' not found for '{}'",
            auth.agent_id
        )));
    }
    {
        let mut windows = broker
            .rate_windows
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        windows.remove(subscription_id);
    }
    {
        let mut coal = broker
            .coalesce_last_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        coal.remove(subscription_id);
    }

    let now = broker.clock.now_utc();
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: auth.agent_id.clone(),
            action: AuditAction::Unsubscribe,
            target: Some(subscription_id.to_owned()),
            outcome: AuditOutcome::Allowed,
            detail: "subscription deleted".into(),
        },
        now,
    );
    build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await
}

pub(crate) async fn list_subscriptions(
    broker: &MbxBroker,
    auth: &AgentAuth,
) -> Result<Vec<Subscription>, MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;
    broker
        .store
        .list_subscriptions_for_subscriber(&auth.agent_id)
        .await
}

/// Intent-level durable-first publish operation (W4).
pub(crate) async fn publish_and_notify(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: PublishRequest,
) -> Result<PublishResponse, MbxError> {
    broker.check_not_paused()?;
    let publisher = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    validate_topic(&req.topic)?;
    if req.summary.trim().is_empty() {
        return Err(MbxError::InvalidInput("summary must not be empty".into()));
    }

    let inline_bytes = req.summary.len() + req.body_md.as_deref().map_or(0, str::len);
    if inline_bytes > broker.config.limits_inline_body_max_bytes {
        return Err(MbxError::PayloadTooLarge {
            max_bytes: broker.config.limits_inline_body_max_bytes,
            actual_bytes: inline_bytes,
        });
    }

    for blob in &req.blobs {
        let exists = broker.blobs.exists(&blob.sha256).map_err(|e| match e {
            mbx_blobs::BlobError::InvalidDigest(d) => {
                MbxError::InvalidInput(format!("invalid blob sha256 '{d}'"))
            }
            other => MbxError::StorageError(other.to_string()),
        })?;
        if !exists {
            return Err(MbxError::NotFound(format!(
                "attached blob '{}' does not exist in blob store",
                blob.sha256
            )));
        }
    }

    let now = broker.clock.now_utc();
    let mono_ms = broker.clock.monotonic_ms();

    // Scrub summary and optional body_md (graceful degradation if scrubber unavailable).
    let summary_scrub = broker.scrubber.scrub(&req.summary).await;
    let (body_md, body_redacted) = match &req.body_md {
        Some(body) => {
            let out = broker.scrubber.scrub(body).await;
            (Some(out.text), out.redacted_count)
        }
        None => (None, 0),
    };
    let redacted_count = summary_scrub.redacted_count + body_redacted;
    if redacted_count > 0 {
        let _ = broker.audit.append(
            NewAuditEvent {
                actor: auth.agent_id.clone(),
                action: AuditAction::ScrubRedaction,
                target: Some(req.topic.clone()),
                outcome: AuditOutcome::Allowed,
                detail: format!("redacted {redacted_count} secret(s) on publish"),
            },
            now,
        );
    }

    // Match subscriptions and enforce per-subscription sliding-window max_rate_per_min.
    let all_subs = broker.store.list_all_subscriptions().await?;
    let mut matched_deliveries: Vec<(String, String)> = Vec::new();
    let mut seen_subscribers: HashSet<String> = HashSet::new();
    let mut delivered_subscribers: Vec<String> = Vec::new();
    let mut wake_candidates: Vec<(String, bool)> = Vec::new();
    let is_high_or_urgent = matches!(req.severity, UpdateSeverity::High | UpdateSeverity::Urgent);

    for sub in &all_subs {
        if sub.subscriber_id == auth.agent_id {
            continue;
        }
        let Ok(compiled) = CompiledSubscriptionFilter::compile(&sub.filter) else {
            continue;
        };
        if !compiled.matches_feed(&publisher.card, &req.topic) {
            continue;
        }
        if !allow_rate_limit(broker, &sub.subscription_id, sub.max_rate_per_min, mono_ms) {
            continue;
        }
        if seen_subscribers.insert(sub.subscriber_id.clone()) {
            matched_deliveries.push((sub.subscriber_id.clone(), sub.subscription_id.clone()));
            delivered_subscribers.push(sub.subscriber_id.clone());
            // Apply coalesce_window_ms to routine wake bursts without dropping durable
            // deliveries or hiding published events from `mbx watch` and `mbx_wait`.
            let allow_wake = is_high_or_urgent
                || allow_coalesce_notify(
                    broker,
                    &sub.subscription_id,
                    sub.coalesce_window_ms,
                    mono_ms,
                );
            if allow_wake {
                wake_candidates.push((sub.subscriber_id.clone(), sub.wake_on_routine));
            }
        }
    }

    let draft = NewFeedEventDraft {
        event_id: format!("ev_{}", Uuid::now_v7()),
        publisher_id: auth.agent_id.clone(),
        topic: req.topic.clone(),
        kind: req.kind,
        severity: req.severity,
        summary: summary_scrub.text,
        body_md,
        blobs: req.blobs,
    };

    let signer = NodeKeypairSigner(broker.keypair.clone());
    let committed = broker
        .store
        .append_feed_event_tx(draft, &matched_deliveries, &signer, now)
        .await?;

    // Always broadcast every committed publish on `live_tx` (even with 0 subscribers)
    // so `mbx watch`, `mbx_wait`, and MCP resource listeners stay in sync.
    let _ = broker.live_tx.send(LiveEvent::FeedPublished {
        feed_event: committed.clone(),
        subscriber_ids: delivered_subscribers,
    });

    let urgent = matches!(
        committed.severity,
        UpdateSeverity::High | UpdateSeverity::Urgent
    );
    let signal = WakeSignal {
        trigger: WakeTriggerKind::FeedUpdate,
        urgent,
        sender_id: auth.agent_id.clone(),
        summary: committed.summary.clone(),
        prompt: format!(
            "mbx update on '{}' from {}: {}. Call mbx_inbox to inspect.",
            committed.topic, auth.agent_id, committed.summary
        ),
        reference_id: committed.event_id.clone(),
        thread_id: None,
    };

    let mut wake_set = JoinSet::new();
    for (sub_id, wake_override) in wake_candidates {
        let Ok(Some(sub_agent)) = broker.store.get_agent(&sub_id).await else {
            continue;
        };
        let cursor = broker.store.get_cursor(&sub_id).await.unwrap_or_default();
        let wake_coord = broker.wake.clone();
        let target = WakeTarget {
            agent_id: sub_id.clone(),
            status: sub_agent.card.status,
            wake: sub_agent.card.wake,
        };
        let sig = signal.clone();
        wake_set.spawn(async move {
            wake_coord
                .dispatch(&target, &sig, cursor.last_wake_at, wake_override)
                .await
        });
    }

    let mut wake_results = Vec::new();
    while let Some(joined) = wake_set.join_next().await {
        if let Ok(outcome) = joined {
            if matches!(outcome.status, WakeStatus::Woken | WakeStatus::Steered) {
                let _ = broker
                    .store
                    .record_wake_time(&outcome.recipient_id, now)
                    .await;
            }
            if outcome.status != WakeStatus::NotNeeded {
                broker.record_recent_wake(outcome.clone());
                let _ = broker.live_tx.send(LiveEvent::WakeDispatched {
                    recipient_id: outcome.recipient_id.clone(),
                    outcome: outcome.clone(),
                });
            }
            wake_results.push(outcome);
        }
    }

    if let Err(err) = broker.peer_sync.on_feed_committed(&committed).await {
        tracing::warn!(event_id = %committed.event_id, error = %err, "peer_sync on_feed_committed failed after commit");
    }

    let _ = broker.audit.append(
        NewAuditEvent {
            actor: auth.agent_id.clone(),
            action: AuditAction::Publish,
            target: Some(committed.topic.clone()),
            outcome: AuditOutcome::Allowed,
            detail: format!(
                "seq={} subscribers={} redacted={}",
                committed.publisher_seq,
                matched_deliveries.len(),
                redacted_count
            ),
        },
        now,
    );

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(PublishResponse {
        event: committed,
        delivered_to_subscribers: matched_deliveries.len(),
        redacted_count,
        wake_results,
        mbx,
    })
}

fn allow_rate_limit(broker: &MbxBroker, sub_id: &str, max_per_min: u32, now_ms: u64) -> bool {
    let mut windows = broker
        .rate_windows
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let q = windows.entry(sub_id.to_owned()).or_default();
    let cutoff = now_ms.saturating_sub(60_000);
    while q.front().is_some_and(|&ts| ts < cutoff) {
        q.pop_front();
    }
    if q.len() >= max_per_min as usize {
        return false;
    }
    q.push_back(now_ms);
    true
}

fn allow_coalesce_notify(
    broker: &MbxBroker,
    sub_id: &str,
    coalesce_window_ms: u64,
    now_ms: u64,
) -> bool {
    if coalesce_window_ms == 0 {
        return true;
    }
    let mut map = broker
        .coalesce_last_ms
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(&prev) = map.get(sub_id)
        && now_ms.saturating_sub(prev) < coalesce_window_ms
    {
        return false;
    }
    map.insert(sub_id.to_owned(), now_ms);
    true
}
