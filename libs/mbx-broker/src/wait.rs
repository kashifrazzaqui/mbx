use std::time::Duration;

use mbx_audit::{AuditAction, AuditOutcome, NewAuditEvent};
use mbx_blobs::BlobError;
use mbx_types::{
    AgentAuth, BlobRef, CompiledSubscriptionFilter, HealthResponse, LifecycleEventKind, LiveEvent,
    MbxError, ScrubberStatus, WaitRequest, WaitResponse, compile_globset,
};
use tokio::sync::broadcast::error::RecvError;

use crate::MbxBroker;
use crate::auth::{authenticate_agent, build_piggyback_meta};

const MAX_BROKER_WAIT_SECS: u64 = 600;

/// Waits for matching incoming live events with bounded timeout, immediate pending-store
/// check (preventing lost-wakeup races), and automatic store resync on broadcast channel lag.
pub(crate) async fn wait_for_events(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: WaitRequest,
) -> Result<WaitResponse, MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    if req.timeout_secs == 0 || req.timeout_secs > MAX_BROKER_WAIT_SECS {
        return Err(MbxError::InvalidInput(format!(
            "timeout_secs must be in 1..={MAX_BROKER_WAIT_SECS}"
        )));
    }

    let topic_matcher = if req.topics.is_empty() {
        None
    } else {
        let refs: Vec<&str> = req.topics.iter().map(String::as_str).collect();
        Some(compile_globset(&refs)?)
    };

    let lifecycle_filters: Vec<CompiledSubscriptionFilter> = if req.include_peer_events {
        broker
            .store
            .list_subscriptions_for_subscriber(&auth.agent_id)
            .await?
            .into_iter()
            .filter(|s| !s.filter.lifecycle_events.is_empty())
            .filter_map(|s| CompiledSubscriptionFilter::compile(&s.filter).ok())
            .collect()
    } else {
        Vec::new()
    };

    let matches_topic = |t: &str| topic_matcher.as_ref().is_none_or(|m| m.is_match(t));

    // Subscribe BEFORE checking store or deadline so no concurrent message is missed.
    let mut rx = broker.live_tx.subscribe();
    let mut matched = resync_from_store(
        broker,
        &auth.agent_id,
        &req,
        &matches_topic,
        &lifecycle_filters,
    )
    .await?;

    if matched.is_empty() {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(req.timeout_secs);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(event)) => {
                    if event_matches_wait(
                        &event,
                        &auth.agent_id,
                        &req,
                        &matches_topic,
                        &lifecycle_filters,
                    ) {
                        matched.push(event);
                        // Micro-drain any immediately queued events (<= 20ms) without adding latency.
                        let drain_until = tokio::time::Instant::now() + Duration::from_millis(20);
                        while let Ok(Ok(extra)) = tokio::time::timeout(
                            drain_until.saturating_duration_since(tokio::time::Instant::now()),
                            rx.recv(),
                        )
                        .await
                        {
                            if event_matches_wait(
                                &extra,
                                &auth.agent_id,
                                &req,
                                &matches_topic,
                                &lifecycle_filters,
                            ) {
                                matched.push(extra);
                                if matched.len() >= 32 {
                                    break;
                                }
                            }
                        }
                        break;
                    }
                }
                Ok(Err(RecvError::Lagged(_))) => {
                    // Resync from SQLite so burst lag never drops unread messages or feeds.
                    let resynced = resync_from_store(
                        broker,
                        &auth.agent_id,
                        &req,
                        &matches_topic,
                        &lifecycle_filters,
                    )
                    .await?;
                    if !resynced.is_empty() {
                        matched.extend(resynced);
                        break;
                    }
                }
                Ok(Err(RecvError::Closed)) => break,
                Err(_) => break, // deadline elapsed
            }
        }
    }

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(WaitResponse {
        timed_out: matched.is_empty(),
        events: matched,
        mbx,
    })
}

async fn resync_from_store(
    broker: &MbxBroker,
    agent_id: &str,
    req: &WaitRequest,
    matches_topic: &(impl Fn(&str) -> bool + Sync),
    lifecycle_filters: &[CompiledSubscriptionFilter],
) -> Result<Vec<LiveEvent>, MbxError> {
    let mut out = Vec::new();
    let unread_msgs = broker
        .store
        .list_inbox_messages(agent_id, false, None, 32)
        .await?;
    for rec in unread_msgs {
        if let Some(ref want_thread) = req.thread_id
            && &rec.message.thread_id != want_thread
        {
            continue;
        }
        out.push(LiveEvent::MessageSent {
            message: rec.message,
        });
    }

    if req.thread_id.is_none() {
        let unread_feeds = broker
            .store
            .list_feed_deliveries_for_subscriber(agent_id, false, 32)
            .await?;
        for rec in unread_feeds {
            if !matches_topic(&rec.event.topic) {
                continue;
            }
            out.push(LiveEvent::FeedPublished {
                feed_event: rec.event,
                subscriber_ids: vec![agent_id.to_owned()],
            });
        }

        if req.include_peer_events {
            let cursor = broker.store.get_cursor(agent_id).await?;
            let (_, changes) = broker
                .store
                .list_peer_changes_since(cursor.seen_peer_seq)
                .await?;
            for ch in changes {
                if ch.agent_id == agent_id {
                    continue;
                }
                if !matches_lifecycle_filters(lifecycle_filters, &ch.card, ch.event_kind) {
                    continue;
                }
                let ev = match ch.event_kind {
                    LifecycleEventKind::PeerJoined => LiveEvent::PeerJoined {
                        change_seq: ch.change_seq,
                        card: ch.card,
                    },
                    LifecycleEventKind::PeerUpdated => LiveEvent::PeerUpdated {
                        change_seq: ch.change_seq,
                        card: ch.card,
                    },
                    LifecycleEventKind::PeerLeft => LiveEvent::PeerLeft {
                        change_seq: ch.change_seq,
                        agent_id: ch.agent_id,
                        card: ch.card,
                    },
                };
                out.push(ev);
                if out.len() >= 32 {
                    break;
                }
            }
        }
    }
    Ok(out)
}

fn matches_lifecycle_filters(
    filters: &[CompiledSubscriptionFilter],
    card: &mbx_types::AgentCard,
    kind: LifecycleEventKind,
) -> bool {
    if filters.is_empty() {
        return true;
    }
    filters.iter().any(|f| f.matches_lifecycle(card, kind))
}

fn event_matches_wait(
    event: &LiveEvent,
    agent_id: &str,
    req: &WaitRequest,
    matches_topic: &impl Fn(&str) -> bool,
    lifecycle_filters: &[CompiledSubscriptionFilter],
) -> bool {
    match event {
        LiveEvent::MessageSent { message } => {
            if !message.to.iter().any(|r| r == agent_id) {
                return false;
            }
            if let Some(ref tid) = req.thread_id {
                return &message.thread_id == tid;
            }
            true
        }
        LiveEvent::FeedPublished {
            feed_event,
            subscriber_ids,
        } => {
            if req.thread_id.is_some() {
                return false;
            }
            if !subscriber_ids.iter().any(|s| s == agent_id) {
                return false;
            }
            matches_topic(&feed_event.topic)
        }
        LiveEvent::PeerJoined { card, .. } => {
            req.include_peer_events
                && card.agent_id != agent_id
                && matches_lifecycle_filters(
                    lifecycle_filters,
                    card,
                    LifecycleEventKind::PeerJoined,
                )
        }
        LiveEvent::PeerUpdated { card, .. } => {
            req.include_peer_events
                && card.agent_id != agent_id
                && matches_lifecycle_filters(
                    lifecycle_filters,
                    card,
                    LifecycleEventKind::PeerUpdated,
                )
        }
        LiveEvent::PeerLeft {
            agent_id: left_id,
            card,
            ..
        } => {
            req.include_peer_events
                && left_id != agent_id
                && matches_lifecycle_filters(lifecycle_filters, card, LifecycleEventKind::PeerLeft)
        }
        LiveEvent::WakeDispatched { .. } | LiveEvent::BrokerPaused { .. } => false,
    }
}

pub(crate) async fn put_blob(
    broker: &MbxBroker,
    auth: &AgentAuth,
    name: String,
    mime_type: String,
    bytes: Vec<u8>,
) -> Result<BlobRef, MbxError> {
    broker.check_not_paused()?;
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    if bytes.len() > broker.config.limits_blob_max_bytes {
        return Err(MbxError::PayloadTooLarge {
            max_bytes: broker.config.limits_blob_max_bytes,
            actual_bytes: bytes.len(),
        });
    }

    let now = broker.clock.now_utc();
    let meta = broker.blobs.put(&bytes, now).map_err(map_blob_err)?;
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: auth.agent_id.clone(),
            action: AuditAction::BlobPut,
            target: Some(meta.sha256.clone()),
            outcome: AuditOutcome::Allowed,
            detail: format!("name={name} bytes={}", meta.size_bytes),
        },
        now,
    );

    Ok(BlobRef {
        sha256: meta.sha256,
        name,
        mime_type,
        size_bytes: meta.size_bytes,
    })
}

pub(crate) async fn get_blob(
    broker: &MbxBroker,
    auth: Option<&AgentAuth>,
    sha256: &str,
) -> Result<Vec<u8>, MbxError> {
    if let Some(a) = auth {
        let _ = authenticate_agent(
            broker.store.as_ref(),
            &broker.audit,
            broker.clock.as_ref(),
            &broker.config,
            a,
        )
        .await?;
    }
    broker.blobs.get(sha256).map_err(map_blob_err)
}

pub(crate) async fn health(broker: &MbxBroker) -> Result<HealthResponse, MbxError> {
    let stats = broker.store.storage_stats().await?;
    let scrubber = broker.scrubber.health().await;
    let paused = broker
        .paused_reason
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .is_some();
    let status = if paused {
        "paused"
    } else if scrubber.status == ScrubberStatus::Unavailable {
        "degraded"
    } else {
        "ok"
    };
    let uptime_secs = broker
        .clock
        .monotonic_ms()
        .saturating_sub(broker.started_at_mono_ms)
        / 1_000;

    Ok(HealthResponse {
        status: status.to_owned(),
        node_id: broker.keypair.node_id(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        uptime_secs,
        active_agents: stats.active_agents,
        paused,
        scrubber,
    })
}

fn map_blob_err(err: BlobError) -> MbxError {
    match err {
        BlobError::TooLarge {
            max_bytes,
            actual_bytes,
        } => MbxError::PayloadTooLarge {
            max_bytes,
            actual_bytes,
        },
        BlobError::NotFound(d) => MbxError::NotFound(format!("blob '{d}' not found")),
        BlobError::InvalidDigest(d) => MbxError::InvalidInput(format!("invalid blob sha256 '{d}'")),
        BlobError::DigestMismatch { expected, actual } => MbxError::IntegrityError(format!(
            "blob digest mismatch: expected {expected}, actual {actual}"
        )),
        BlobError::Io(e) => MbxError::StorageError(e.to_string()),
    }
}
