use std::sync::atomic::Ordering;

use chrono::Duration;
use mbx_audit::{
    AuditAction, AuditEntry, AuditFilter, AuditOutcome, ChainVerification, NewAuditEvent,
};
use mbx_types::{
    AdminStatusResponse, DebugSnapshot, LifecycleEventKind, LiveEvent, MbxError, PurgeResult,
};

use crate::MbxBroker;

pub(crate) async fn admin_status(broker: &MbxBroker) -> Result<AdminStatusResponse, MbxError> {
    let storage = broker.store.storage_stats().await?;
    let blob_stats = broker
        .blobs
        .stats()
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let scrubber = broker.scrubber.health().await;
    let pause_reason = broker
        .paused_reason
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let paused = pause_reason.is_some();

    Ok(AdminStatusResponse {
        node_id: broker.keypair.node_id(),
        paused,
        pause_reason,
        debug_enabled: broker.debug_enabled.load(Ordering::Relaxed),
        active_agents: storage.active_agents,
        offline_agents: storage.offline_agents,
        subscriptions: storage.subscriptions,
        messages: storage.messages,
        feed_events: storage.feed_events,
        blob_count: blob_stats.blob_count,
        blob_bytes: blob_stats.total_bytes,
        wal_mode: storage.wal_mode,
        scrubber,
    })
}

pub(crate) async fn evict_agent(
    broker: &MbxBroker,
    agent_id: &str,
    reason: Option<String>,
) -> Result<bool, MbxError> {
    let now = broker.clock.now_utc();
    if let Some(change) = broker.store.mark_agent_offline_tx(agent_id, now).await? {
        let _ = broker.live_tx.send(LiveEvent::PeerLeft {
            change_seq: change.change_seq,
            agent_id: change.agent_id.clone(),
            card: change.card.clone(),
        });
        crate::presence::notify_lifecycle_subscribers(
            broker,
            &change.card,
            LifecycleEventKind::PeerLeft,
            change.change_seq,
            now,
        )
        .await;
        if let Err(err) = broker.peer_sync.on_peer_left(agent_id).await {
            tracing::warn!(%agent_id, error = %err, "peer_sync on_peer_left warning on evict");
        }
        let _ = broker.audit.append(
            NewAuditEvent {
                actor: "admin".into(),
                action: AuditAction::Evict,
                target: Some(agent_id.to_owned()),
                outcome: AuditOutcome::Allowed,
                detail: reason.unwrap_or_else(|| "admin eviction".into()),
            },
            now,
        );
        return Ok(true);
    }
    Ok(false)
}

pub(crate) async fn pause(
    broker: &MbxBroker,
    reason: Option<String>,
) -> Result<AdminStatusResponse, MbxError> {
    let reason_str = reason.unwrap_or_else(|| "paused by operator".into());
    {
        let mut guard = broker
            .paused_reason
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(reason_str.clone());
    }
    let now = broker.clock.now_utc();
    let _ = broker.live_tx.send(LiveEvent::BrokerPaused {
        paused: true,
        reason: Some(reason_str.clone()),
    });
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: "admin".into(),
            action: AuditAction::AdminPause,
            target: None,
            outcome: AuditOutcome::Allowed,
            detail: reason_str,
        },
        now,
    );
    admin_status(broker).await
}

pub(crate) async fn resume(broker: &MbxBroker) -> Result<AdminStatusResponse, MbxError> {
    {
        let mut guard = broker
            .paused_reason
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }
    let now = broker.clock.now_utc();
    let _ = broker.live_tx.send(LiveEvent::BrokerPaused {
        paused: false,
        reason: None,
    });
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: "admin".into(),
            action: AuditAction::AdminResume,
            target: None,
            outcome: AuditOutcome::Allowed,
            detail: "resumed by operator".into(),
        },
        now,
    );
    admin_status(broker).await
}

pub(crate) async fn purge_expired(broker: &MbxBroker) -> Result<PurgeResult, MbxError> {
    let now = broker.clock.now_utc();
    let cutoff = now - Duration::days(broker.config.store_retention_days as i64);
    let store_res = broker.store.purge_expired_tx(now, cutoff).await?;
    let blobs_deleted = broker
        .blobs
        .gc_unreferenced(&store_res.referenced_blobs, cutoff)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let result = PurgeResult {
        messages_deleted: store_res.messages_deleted,
        feed_events_deleted: store_res.feed_events_deleted,
        offline_agents_deleted: store_res.offline_agents_deleted,
        blobs_deleted,
    };

    let _ = broker.audit.append(
        NewAuditEvent {
            actor: "admin".into(),
            action: AuditAction::AdminPurge,
            target: None,
            outcome: AuditOutcome::Allowed,
            detail: format!(
                "msgs={} feeds={} agents={} blobs={}",
                result.messages_deleted,
                result.feed_events_deleted,
                result.offline_agents_deleted,
                result.blobs_deleted
            ),
        },
        now,
    );
    Ok(result)
}

pub(crate) fn recent_audit(
    broker: &MbxBroker,
    filter: &AuditFilter,
) -> Result<Vec<AuditEntry>, MbxError> {
    broker
        .audit
        .recent(filter)
        .map_err(|e| MbxError::StorageError(e.to_string()))
}

pub(crate) fn verify_audit(broker: &MbxBroker) -> Result<ChainVerification, MbxError> {
    broker
        .audit
        .verify()
        .map_err(|e| MbxError::IntegrityError(e.to_string()))
}

pub(crate) async fn debug_snapshot(broker: &MbxBroker) -> Result<DebugSnapshot, MbxError> {
    if !broker.debug_enabled.load(Ordering::Relaxed) {
        return Err(MbxError::Forbidden(
            "live debug window is disabled (enable via POST /admin/v1/debug/toggle or mbx.debug.enabled = true)".into(),
        ));
    }

    let status = admin_status(broker).await?;
    let active_cards = broker
        .store
        .list_agents(false)
        .await?
        .into_iter()
        .map(|entry| entry.card)
        .collect();
    let subscriptions = broker.store.list_all_subscriptions().await?;
    let recent_wakes = broker
        .recent_wakes
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .cloned()
        .collect();

    Ok(DebugSnapshot {
        captured_at: broker.clock.now_utc(),
        status,
        active_cards,
        subscriptions,
        live_subscriber_count: broker.live_tx.receiver_count(),
        recent_wakes,
    })
}

pub(crate) fn set_debug_enabled(broker: &MbxBroker, enabled: bool) -> Result<bool, MbxError> {
    broker.debug_enabled.store(enabled, Ordering::Relaxed);
    let now = broker.clock.now_utc();
    let _ = broker.audit.append(
        NewAuditEvent {
            actor: "admin".into(),
            action: AuditAction::AdminDebugToggle,
            target: None,
            outcome: AuditOutcome::Allowed,
            detail: format!("debug_enabled={enabled}"),
        },
        now,
    );
    Ok(enabled)
}
