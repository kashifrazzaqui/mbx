use std::collections::HashSet;

use chrono::Duration;
use mbx_audit::{AuditAction, AuditOutcome, NewAuditEvent};
use mbx_types::{
    AckRequest, AckResponse, AgentAuth, DirectMessage, InboxItem, InboxItemKind, InboxPage,
    InboxRequest, LiveEvent, MAX_HOPS_HARD_CAP, MbxError, MessagePriority, SendRequest,
    SendResponse, ThreadSummary, ThreadView, WakeSignal, WakeStatus, WakeTarget, WakeTriggerKind,
    truncate_preview,
};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::MbxBroker;
use crate::auth::{authenticate_agent, build_piggyback_meta};

/// Intent-level durable-first direct/threaded message send + concurrent wake/steer (W5).
pub(crate) async fn send_and_wake(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: SendRequest,
) -> Result<SendResponse, MbxError> {
    broker.check_not_paused()?;
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    // Deduplicate recipients preserving order.
    let mut recipients = Vec::new();
    let mut seen = HashSet::new();
    for r in req.to {
        let trimmed = r.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_owned()) {
            recipients.push(trimmed.to_owned());
        }
    }
    if recipients.is_empty() {
        return Err(MbxError::InvalidInput(
            "to must contain at least one recipient agent_id".into(),
        ));
    }
    if recipients.len() > broker.config.limits_max_recipients {
        return Err(MbxError::InvalidInput(format!(
            "recipient count {} exceeds max_recipients ({})",
            recipients.len(),
            broker.config.limits_max_recipients
        )));
    }
    if req.subject.trim().is_empty() {
        return Err(MbxError::InvalidInput("subject must not be empty".into()));
    }

    let inline_bytes = req.subject.len() + req.body_md.len();
    if inline_bytes > broker.config.limits_inline_body_max_bytes {
        return Err(MbxError::PayloadTooLarge {
            max_bytes: broker.config.limits_inline_body_max_bytes,
            actual_bytes: inline_bytes,
        });
    }

    // Verify all recipients exist and all attached blobs exist BEFORE commit.
    let mut recipient_agents = Vec::with_capacity(recipients.len());
    for recipient_id in &recipients {
        let Some(stored) = broker.store.get_agent(recipient_id).await? else {
            return Err(MbxError::NotFound(format!(
                "recipient agent '{recipient_id}' not found"
            )));
        };
        recipient_agents.push(stored);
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
    let requested_max_hops = req
        .max_hops
        .unwrap_or(broker.config.limits_default_max_hops)
        .clamp(1, MAX_HOPS_HARD_CAP);

    let (thread_id, hop_count, max_hops) = if let Some(ref parent_id) = req.reply_to {
        let Some(parent) = broker.store.get_message(parent_id).await? else {
            return Err(MbxError::NotFound(format!(
                "reply_to message '{parent_id}' not found"
            )));
        };
        if let Some(ref explicit_thread) = req.thread_id
            && explicit_thread != &parent.thread_id
        {
            return Err(MbxError::InvalidInput(format!(
                "thread_id '{}' does not match reply_to parent thread '{}'",
                explicit_thread, parent.thread_id
            )));
        }
        let next_hop = parent.hop_count.saturating_add(1);
        let eff_max = parent.max_hops.min(requested_max_hops);
        if next_hop >= eff_max {
            let _ = broker.audit.append(
                NewAuditEvent {
                    actor: auth.agent_id.clone(),
                    action: AuditAction::LoopGuardBlocked,
                    target: Some(parent.thread_id.clone()),
                    outcome: AuditOutcome::Denied,
                    detail: format!("hop_count={next_hop} reached max_hops={eff_max}"),
                },
                now,
            );
            return Err(MbxError::LoopGuardExceeded {
                hop_count: next_hop,
                max_hops: eff_max,
            });
        }
        (parent.thread_id, next_hop, eff_max)
    } else {
        let tid = req
            .thread_id
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| format!("thr_{}", Uuid::now_v7()));
        (tid, 0, requested_max_hops)
    };

    // Scrub subject and body_md (graceful degradation if scrubber unavailable).
    let subject_scrub = broker.scrubber.scrub(&req.subject).await;
    let body_scrub = broker.scrubber.scrub(&req.body_md).await;
    let redacted_count = subject_scrub.redacted_count + body_scrub.redacted_count;
    if redacted_count > 0 {
        let _ = broker.audit.append(
            NewAuditEvent {
                actor: auth.agent_id.clone(),
                action: AuditAction::ScrubRedaction,
                target: Some(thread_id.clone()),
                outcome: AuditOutcome::Allowed,
                detail: format!("redacted {redacted_count} secret(s) on send"),
            },
            now,
        );
    }

    let expires_at = req
        .ttl_secs
        .map(|s| now + Duration::seconds(s.max(1) as i64));

    let mut message = DirectMessage {
        message_id: format!("msg_{}", Uuid::now_v7()),
        thread_id: thread_id.clone(),
        reply_to: req.reply_to,
        from: auth.agent_id.clone(),
        to: recipients.clone(),
        subject: subject_scrub.text.clone(),
        body_md: body_scrub.text,
        priority: req.priority,
        ack_required: req.ack_required,
        blobs: req.blobs,
        hop_count,
        max_hops,
        signature: String::new(),
        created_at: now,
        expires_at,
    };
    message.signature = broker
        .keypair
        .sign_bytes(&message.canonical_signing_bytes());

    // Durable SQLite commit BEFORE dispatching any wake calls.
    broker
        .store
        .create_message_tx(&message, &subject_scrub.text, now)
        .await?;

    let _ = broker.live_tx.send(LiveEvent::MessageSent {
        message: message.clone(),
    });

    // Dispatch concurrent wakes/steers via JoinSet; failures NEVER roll back the message.
    let urgent = message.priority == MessagePriority::Urgent;
    let signal = WakeSignal {
        trigger: WakeTriggerKind::DirectMessage,
        urgent,
        sender_id: auth.agent_id.clone(),
        summary: message.subject.clone(),
        prompt: format!(
            "New {} mbx message from {} (subject: '{}', thread: {}). Call mbx_inbox to read and respond.",
            if urgent { "URGENT" } else { "direct" },
            auth.agent_id,
            message.subject,
            message.thread_id
        ),
        reference_id: message.message_id.clone(),
        thread_id: Some(message.thread_id.clone()),
    };

    let mut wake_set = JoinSet::new();
    for stored_recipient in recipient_agents {
        let recipient_id = stored_recipient.card.agent_id.clone();
        let cursor = broker
            .store
            .get_cursor(&recipient_id)
            .await
            .unwrap_or_default();
        let wake_coord = broker.wake.clone();
        let target = WakeTarget {
            agent_id: recipient_id,
            status: stored_recipient.card.status,
            wake: stored_recipient.card.wake,
        };
        let sig = signal.clone();
        wake_set.spawn(async move {
            wake_coord
                .dispatch(&target, &sig, cursor.last_wake_at, false)
                .await
        });
    }

    let mut wake_results = Vec::new();
    while let Some(joined) = wake_set.join_next().await {
        if let Ok(outcome) = joined {
            let _ = broker
                .store
                .update_message_wake_status(
                    &message.message_id,
                    &outcome.recipient_id,
                    outcome.status,
                )
                .await;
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
                let audit_outcome = match outcome.status {
                    WakeStatus::Failed => AuditOutcome::Failed,
                    _ => AuditOutcome::Allowed,
                };
                let _ = broker.audit.append(
                    NewAuditEvent {
                        actor: auth.agent_id.clone(),
                        action: AuditAction::WakeAttempt,
                        target: Some(outcome.recipient_id.clone()),
                        outcome: audit_outcome,
                        detail: format!(
                            "strategy={:?} status={:?}",
                            outcome.strategy, outcome.status
                        ),
                    },
                    now,
                );
            }
            wake_results.push(outcome);
        }
    }

    let _ = broker.audit.append(
        NewAuditEvent {
            actor: auth.agent_id.clone(),
            action: AuditAction::Send,
            target: Some(recipients.join(",")),
            outcome: AuditOutcome::Allowed,
            detail: format!(
                "msg={} thread={} hop={} redacted={}",
                message.message_id, message.thread_id, message.hop_count, redacted_count
            ),
        },
        now,
    );

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(SendResponse {
        message,
        delivered_to: recipients,
        redacted_count,
        wake_results,
        mbx,
    })
}

/// Non-destructive inbox reader (default preview-only <= `inbox_preview_chars`).
pub(crate) async fn read_inbox(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: InboxRequest,
) -> Result<InboxPage, MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    let limit = req.limit.unwrap_or(50).clamp(1, 200);
    let include_bodies = req.include_bodies || req.ids.is_some();
    let preview_chars = broker.config.limits_inbox_preview_chars;

    let msg_records = broker
        .store
        .list_inbox_messages(&auth.agent_id, req.include_read, req.ids.as_deref(), limit)
        .await?;

    let mut items = Vec::new();
    for rec in msg_records {
        items.push(InboxItem {
            kind: InboxItemKind::Message,
            id: rec.message.message_id,
            thread_id: Some(rec.message.thread_id),
            delivery_seq: None,
            from: rec.message.from,
            topic_or_subject: rec.message.subject,
            priority_or_severity: match rec.message.priority {
                MessagePriority::Normal => "normal".into(),
                MessagePriority::Urgent => "urgent".into(),
            },
            preview: truncate_preview(&rec.message.body_md, preview_chars),
            body_md: include_bodies.then_some(rec.message.body_md),
            blobs: rec.message.blobs,
            ack_required: rec.message.ack_required,
            read: rec.read_at.is_some(),
            created_at: rec.message.created_at,
        });
    }

    let feed_records = if let Some(ref ids) = req.ids {
        broker
            .store
            .list_feed_deliveries_by_event_ids(&auth.agent_id, ids, limit)
            .await?
    } else {
        broker
            .store
            .list_feed_deliveries_for_subscriber(&auth.agent_id, req.include_read, limit)
            .await?
    };

    let mut unread_feed_seqs_asc: Vec<i64> = Vec::new();
    for rec in feed_records {
        if req.ids.is_none() && rec.read_at.is_none() {
            unread_feed_seqs_asc.push(rec.delivery_seq);
        }
        let preview_src = rec
            .event
            .body_md
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&rec.event.summary);
        items.push(InboxItem {
            kind: InboxItemKind::FeedUpdate,
            id: rec.event.event_id,
            thread_id: None,
            delivery_seq: Some(rec.delivery_seq),
            from: rec.event.publisher_id,
            topic_or_subject: format!("{}: {}", rec.event.topic, rec.event.summary),
            priority_or_severity: format!("{:?}", rec.event.severity).to_lowercase(),
            preview: truncate_preview(preview_src, preview_chars),
            body_md: if include_bodies {
                rec.event.body_md.or(Some(rec.event.summary))
            } else {
                None
            },
            blobs: rec.event.blobs,
            ack_required: false,
            read: rec.read_at.is_some(),
            created_at: rec.event.created_at,
        });
    }

    items.sort_by_key(|item| std::cmp::Reverse(item.created_at));
    items.truncate(limit);

    // Compute `latest_feed_delivery_seq` ONLY over the contiguous unread prefix actually
    // returned in `items` after truncation, so acking it can never mark unseen updates read.
    let latest_feed_delivery_seq = if req.ids.is_some() {
        None
    } else {
        unread_feed_seqs_asc.sort_unstable();
        let returned_feed_seqs: HashSet<i64> = items
            .iter()
            .filter(|i| i.kind == InboxItemKind::FeedUpdate && !i.read)
            .filter_map(|i| i.delivery_seq)
            .collect();
        let mut safe_watermark = None;
        for seq in unread_feed_seqs_asc {
            if returned_feed_seqs.contains(&seq) {
                safe_watermark = Some(seq);
            } else {
                break;
            }
        }
        safe_watermark
    };

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(InboxPage {
        items,
        latest_feed_delivery_seq,
        mbx,
    })
}

pub(crate) async fn read_thread(
    broker: &MbxBroker,
    auth: Option<&AgentAuth>,
    thread_id: &str,
) -> Result<ThreadView, MbxError> {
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
    broker
        .store
        .get_thread(thread_id)
        .await?
        .ok_or_else(|| MbxError::NotFound(format!("thread '{thread_id}' not found")))
}

pub(crate) async fn list_threads(
    broker: &MbxBroker,
    limit: usize,
) -> Result<Vec<ThreadSummary>, MbxError> {
    broker.store.list_threads(limit.clamp(1, 200)).await
}

pub(crate) async fn ack(
    broker: &MbxBroker,
    auth: &AgentAuth,
    req: AckRequest,
) -> Result<AckResponse, MbxError> {
    let _ = authenticate_agent(
        broker.store.as_ref(),
        &broker.audit,
        broker.clock.as_ref(),
        &broker.config,
        auth,
    )
    .await?;

    let now = broker.clock.now_utc();
    let res = broker
        .store
        .ack_tx(
            &auth.agent_id,
            &req.message_ids,
            req.up_to_feed_delivery_seq,
            req.peer_cursor,
            now,
        )
        .await?;

    let _ = broker.audit.append(
        NewAuditEvent {
            actor: auth.agent_id.clone(),
            action: AuditAction::Ack,
            target: None,
            outcome: AuditOutcome::Allowed,
            detail: format!(
                "msgs={} feed_seq={} peer_seq={}",
                res.acked_messages, res.read_delivery_seq, res.seen_peer_seq
            ),
        },
        now,
    );

    let mbx = build_piggyback_meta(broker.store.as_ref(), &auth.agent_id).await?;
    Ok(AckResponse {
        acked_messages: res.acked_messages,
        read_delivery_seq: res.read_delivery_seq,
        seen_peer_seq: res.seen_peer_seq,
        mbx,
    })
}
