use std::collections::HashSet;

use chrono::{DateTime, Utc};
use mbx_ports::{AckStoreResult, MessageDeliveryRecord, PurgeStoreResult, StorageStats};
use mbx_types::{
    BlobRef, DirectMessage, MbxError, MessagePriority, ThreadSummary, ThreadView, WakeStatus,
};
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool, sqlite::SqliteRow};

use crate::agents::ms_to_utc;

fn priority_to_str(p: MessagePriority) -> &'static str {
    match p {
        MessagePriority::Normal => "normal",
        MessagePriority::Urgent => "urgent",
    }
}

fn str_to_priority(raw: &str) -> Result<MessagePriority, MbxError> {
    match raw {
        "normal" => Ok(MessagePriority::Normal),
        "urgent" => Ok(MessagePriority::Urgent),
        other => Err(MbxError::StorageError(format!(
            "unknown message priority in db: {other}"
        ))),
    }
}

fn wake_status_to_str(s: WakeStatus) -> &'static str {
    match s {
        WakeStatus::NotNeeded => "not_needed",
        WakeStatus::Woken => "woken",
        WakeStatus::Steered => "steered",
        WakeStatus::Queued => "queued",
        WakeStatus::CooldownSkipped => "cooldown_skipped",
        WakeStatus::Failed => "failed",
    }
}

fn str_to_wake_status(raw: &str) -> Result<WakeStatus, MbxError> {
    match raw {
        "not_needed" => Ok(WakeStatus::NotNeeded),
        "woken" => Ok(WakeStatus::Woken),
        "steered" => Ok(WakeStatus::Steered),
        "queued" => Ok(WakeStatus::Queued),
        "cooldown_skipped" => Ok(WakeStatus::CooldownSkipped),
        "failed" => Ok(WakeStatus::Failed),
        other => Err(MbxError::StorageError(format!(
            "unknown wake_status in db: {other}"
        ))),
    }
}

fn message_from_row(row: &SqliteRow) -> Result<DirectMessage, MbxError> {
    let to: Vec<String> = serde_json::from_str(row.get("recipients_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let blobs: Vec<BlobRef> = serde_json::from_str(row.get("blobs_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let ack_i64: i64 = row.get("ack_required");
    let hop_i64: i64 = row.get("hop_count");
    let max_hops_i64: i64 = row.get("max_hops");
    let expires_ms: Option<i64> = row.get("expires_at");
    let expires_at = match expires_ms {
        Some(ms) => Some(ms_to_utc(ms)?),
        None => None,
    };

    Ok(DirectMessage {
        message_id: row.get("message_id"),
        thread_id: row.get("thread_id"),
        reply_to: row.get("reply_to"),
        from: row.get("sender_id"),
        to,
        subject: row.get("subject"),
        body_md: row.get("body_md"),
        priority: str_to_priority(row.get("priority"))?,
        ack_required: ack_i64 != 0,
        blobs,
        hop_count: u32::try_from(hop_i64).unwrap_or(0),
        max_hops: u32::try_from(max_hops_i64).unwrap_or(8),
        signature: row.get("signature"),
        created_at: ms_to_utc(row.get("created_at"))?,
        expires_at,
    })
}

pub(crate) async fn create_message_tx(
    pool: &SqlitePool,
    message: &DirectMessage,
    thread_subject: &str,
    now: DateTime<Utc>,
) -> Result<(), MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let now_ms = now.timestamp_millis();

    sqlx::query(
        "INSERT INTO threads (thread_id, subject, created_by, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(thread_id) DO UPDATE SET updated_at = excluded.updated_at",
    )
    .bind(&message.thread_id)
    .bind(thread_subject)
    .bind(&message.from)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let recipients_json =
        serde_json::to_string(&message.to).map_err(|e| MbxError::StorageError(e.to_string()))?;
    let blobs_json =
        serde_json::to_string(&message.blobs).map_err(|e| MbxError::StorageError(e.to_string()))?;

    sqlx::query(
        "INSERT INTO messages (
            message_id, thread_id, reply_to, sender_id, recipients_json,
            subject, body_md, blobs_json, priority, ack_required,
            hop_count, max_hops, signature, created_at, expires_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
    )
    .bind(&message.message_id)
    .bind(&message.thread_id)
    .bind(&message.reply_to)
    .bind(&message.from)
    .bind(&recipients_json)
    .bind(&message.subject)
    .bind(&message.body_md)
    .bind(&blobs_json)
    .bind(priority_to_str(message.priority))
    .bind(i64::from(message.ack_required))
    .bind(i64::from(message.hop_count))
    .bind(i64::from(message.max_hops))
    .bind(&message.signature)
    .bind(message.created_at.timestamp_millis())
    .bind(message.expires_at.map(|t| t.timestamp_millis()))
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let mut seen_recipients = HashSet::new();
    for recipient in &message.to {
        if !seen_recipients.insert(recipient.as_str()) {
            continue;
        }
        sqlx::query(
            "INSERT INTO message_deliveries (message_id, recipient_id, read_at, acked_at, wake_status, created_at)
             VALUES (?1, ?2, NULL, NULL, NULL, ?3)",
        )
        .bind(&message.message_id)
        .bind(recipient)
        .bind(now_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    }

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    Ok(())
}

pub(crate) async fn update_message_wake_status(
    pool: &SqlitePool,
    message_id: &str,
    recipient_id: &str,
    status: WakeStatus,
) -> Result<(), MbxError> {
    sqlx::query(
        "UPDATE message_deliveries SET wake_status = ?1
         WHERE message_id = ?2 AND recipient_id = ?3",
    )
    .bind(wake_status_to_str(status))
    .bind(message_id)
    .bind(recipient_id)
    .execute(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    Ok(())
}

pub(crate) async fn get_message(
    pool: &SqlitePool,
    message_id: &str,
) -> Result<Option<DirectMessage>, MbxError> {
    let row = sqlx::query(
        "SELECT message_id, thread_id, reply_to, sender_id, recipients_json,
                subject, body_md, blobs_json, priority, ack_required,
                hop_count, max_hops, signature, created_at, expires_at
         FROM messages WHERE message_id = ?1",
    )
    .bind(message_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    row.as_ref().map(message_from_row).transpose()
}

pub(crate) async fn get_thread(
    pool: &SqlitePool,
    thread_id: &str,
) -> Result<Option<ThreadView>, MbxError> {
    let trow = sqlx::query(
        "SELECT thread_id, subject, created_by, created_at, updated_at
         FROM threads WHERE thread_id = ?1",
    )
    .bind(thread_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let Some(t) = trow else {
        return Ok(None);
    };

    let mrows = sqlx::query(
        "SELECT message_id, thread_id, reply_to, sender_id, recipients_json,
                subject, body_md, blobs_json, priority, ack_required,
                hop_count, max_hops, signature, created_at, expires_at
         FROM messages WHERE thread_id = ?1 ORDER BY created_at ASC",
    )
    .bind(thread_id)
    .fetch_all(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let mut messages = Vec::with_capacity(mrows.len());
    for r in &mrows {
        messages.push(message_from_row(r)?);
    }

    Ok(Some(ThreadView {
        thread_id: t.get("thread_id"),
        subject: t.get("subject"),
        created_by: t.get("created_by"),
        created_at: ms_to_utc(t.get("created_at"))?,
        updated_at: ms_to_utc(t.get("updated_at"))?,
        messages,
    }))
}

pub(crate) async fn list_threads(
    pool: &SqlitePool,
    limit: usize,
) -> Result<Vec<ThreadSummary>, MbxError> {
    let rows = sqlx::query(
        "SELECT t.thread_id, t.subject, t.created_by, t.created_at, t.updated_at,
                COUNT(m.message_id) AS message_count
         FROM threads t
         LEFT JOIN messages m ON m.thread_id = t.thread_id
         GROUP BY t.thread_id
         ORDER BY t.updated_at DESC
         LIMIT ?1",
    )
    .bind(limit as i64)
    .fetch_all(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let count_i64: i64 = r.get("message_count");
        out.push(ThreadSummary {
            thread_id: r.get("thread_id"),
            subject: r.get("subject"),
            created_by: r.get("created_by"),
            message_count: usize::try_from(count_i64).unwrap_or(0),
            created_at: ms_to_utc(r.get("created_at"))?,
            updated_at: ms_to_utc(r.get("updated_at"))?,
        });
    }
    Ok(out)
}

pub(crate) async fn list_inbox_messages(
    pool: &SqlitePool,
    recipient_id: &str,
    include_read: bool,
    specific_ids: Option<&[String]>,
    limit: usize,
) -> Result<Vec<MessageDeliveryRecord>, MbxError> {
    if let Some(ids) = specific_ids
        && ids.is_empty()
    {
        return Ok(Vec::new());
    }

    let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
        "SELECT d.delivery_id, d.read_at, d.acked_at, d.wake_status,
                m.message_id, m.thread_id, m.reply_to, m.sender_id, m.recipients_json,
                m.subject, m.body_md, m.blobs_json, m.priority, m.ack_required,
                m.hop_count, m.max_hops, m.signature, m.created_at, m.expires_at
         FROM message_deliveries d
         JOIN messages m ON m.message_id = d.message_id
         WHERE d.recipient_id = ",
    );
    qb.push_bind(recipient_id.to_owned());

    if let Some(ids) = specific_ids {
        qb.push(" AND d.message_id IN (");
        let mut separated = qb.separated(", ");
        for id in ids {
            separated.push_bind(id.clone());
        }
        separated.push_unseparated(")");
    } else if !include_read {
        qb.push(" AND d.read_at IS NULL");
    }

    qb.push(" ORDER BY m.created_at DESC, d.delivery_id DESC LIMIT ");
    qb.push_bind(limit as i64);

    let rows = qb
        .build()
        .fetch_all(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let read_ms: Option<i64> = r.get("read_at");
        let acked_ms: Option<i64> = r.get("acked_at");
        let wake_raw: Option<String> = r.get("wake_status");
        out.push(MessageDeliveryRecord {
            delivery_id: r.get("delivery_id"),
            message: message_from_row(r)?,
            read_at: match read_ms {
                Some(ms) => Some(ms_to_utc(ms)?),
                None => None,
            },
            acked_at: match acked_ms {
                Some(ms) => Some(ms_to_utc(ms)?),
                None => None,
            },
            wake_status: match wake_raw.as_deref() {
                Some(raw) => Some(str_to_wake_status(raw)?),
                None => None,
            },
        });
    }
    Ok(out)
}

pub(crate) async fn count_unread_messages(
    pool: &SqlitePool,
    recipient_id: &str,
) -> Result<u64, MbxError> {
    let count: i64 = sqlx::query(
        "SELECT COUNT(*) FROM message_deliveries WHERE recipient_id = ?1 AND read_at IS NULL",
    )
    .bind(recipient_id)
    .fetch_one(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?
    .get(0);
    Ok(u64::try_from(count).unwrap_or(0))
}

pub(crate) async fn ack_tx(
    pool: &SqlitePool,
    agent_id: &str,
    message_ids: &[String],
    up_to_feed_delivery_seq: Option<i64>,
    peer_cursor: Option<i64>,
    now: DateTime<Utc>,
) -> Result<AckStoreResult, MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let now_ms = now.timestamp_millis();
    let mut acked_messages = 0usize;

    for msg_id in message_ids {
        let res = sqlx::query(
            "UPDATE message_deliveries
             SET read_at = COALESCE(read_at, ?1), acked_at = ?1
             WHERE recipient_id = ?2 AND message_id = ?3",
        )
        .bind(now_ms)
        .bind(agent_id)
        .bind(msg_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
        acked_messages += usize::try_from(res.rows_affected()).unwrap_or(0);
    }

    sqlx::query(
        "INSERT OR IGNORE INTO agent_cursors (agent_id, seen_peer_seq, read_delivery_seq, last_wake_at)
         VALUES (?1, 0, 0, NULL)",
    )
    .bind(agent_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    if let Some(up_to) = up_to_feed_delivery_seq {
        sqlx::query(
            "UPDATE feed_deliveries
             SET read_at = COALESCE(read_at, ?1)
             WHERE subscriber_id = ?2 AND delivery_seq <= ?3 AND read_at IS NULL",
        )
        .bind(now_ms)
        .bind(agent_id)
        .bind(up_to)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

        sqlx::query(
            "UPDATE agent_cursors
             SET read_delivery_seq = MAX(read_delivery_seq, ?1)
             WHERE agent_id = ?2",
        )
        .bind(up_to)
        .bind(agent_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    }

    if let Some(cursor) = peer_cursor {
        sqlx::query(
            "UPDATE agent_cursors
             SET seen_peer_seq = MAX(seen_peer_seq, ?1)
             WHERE agent_id = ?2",
        )
        .bind(cursor)
        .bind(agent_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    }

    let row = sqlx::query(
        "SELECT seen_peer_seq, read_delivery_seq FROM agent_cursors WHERE agent_id = ?1",
    )
    .bind(agent_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let seen_peer_seq: i64 = row.get("seen_peer_seq");
    let read_delivery_seq: i64 = row.get("read_delivery_seq");

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    Ok(AckStoreResult {
        acked_messages,
        read_delivery_seq,
        seen_peer_seq,
    })
}

pub(crate) async fn record_wake_time(
    pool: &SqlitePool,
    agent_id: &str,
    woken_at: DateTime<Utc>,
) -> Result<(), MbxError> {
    sqlx::query(
        "INSERT INTO agent_cursors (agent_id, seen_peer_seq, read_delivery_seq, last_wake_at)
         VALUES (?1, 0, 0, ?2)
         ON CONFLICT(agent_id) DO UPDATE SET last_wake_at = excluded.last_wake_at",
    )
    .bind(agent_id)
    .bind(woken_at.timestamp_millis())
    .execute(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    Ok(())
}

pub(crate) async fn purge_expired_tx(
    pool: &SqlitePool,
    now: DateTime<Utc>,
    retention_cutoff: DateTime<Utc>,
) -> Result<PurgeStoreResult, MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let now_ms = now.timestamp_millis();
    let cutoff_ms = retention_cutoff.timestamp_millis();

    let msg_res = sqlx::query(
        "DELETE FROM messages WHERE (expires_at IS NOT NULL AND expires_at <= ?1) OR created_at < ?2",
    )
    .bind(now_ms)
    .bind(cutoff_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let messages_deleted = usize::try_from(msg_res.rows_affected()).unwrap_or(0);

    sqlx::query(
        "DELETE FROM threads WHERE thread_id NOT IN (SELECT DISTINCT thread_id FROM messages)",
    )
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let feed_res = sqlx::query("DELETE FROM feed_events WHERE created_at < ?1")
        .bind(cutoff_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let feed_events_deleted = usize::try_from(feed_res.rows_affected()).unwrap_or(0);

    // Keep the newest peer_changes row so AUTOINCREMENT watermark never resets.
    sqlx::query(
        "DELETE FROM peer_changes
         WHERE created_at < ?1
           AND change_seq < (SELECT COALESCE(MAX(change_seq), 0) FROM peer_changes)",
    )
    .bind(cutoff_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let agent_res = sqlx::query(
        "DELETE FROM agents
         WHERE status = 'offline'
           AND updated_at < ?1
           AND agent_id NOT IN (SELECT DISTINCT recipient_id FROM message_deliveries WHERE read_at IS NULL)
           AND agent_id NOT IN (SELECT DISTINCT subscriber_id FROM feed_deliveries WHERE read_at IS NULL)",
    )
    .bind(cutoff_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let offline_agents_deleted = usize::try_from(agent_res.rows_affected()).unwrap_or(0);

    let mut referenced_blobs = HashSet::new();
    let msg_blobs = sqlx::query("SELECT blobs_json FROM messages")
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    for r in msg_blobs {
        let raw: String = r.get("blobs_json");
        if let Ok(blobs) = serde_json::from_str::<Vec<BlobRef>>(&raw) {
            for b in blobs {
                referenced_blobs.insert(b.sha256);
            }
        }
    }
    let feed_blobs = sqlx::query("SELECT blobs_json FROM feed_events")
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    for r in feed_blobs {
        let raw: String = r.get("blobs_json");
        if let Ok(blobs) = serde_json::from_str::<Vec<BlobRef>>(&raw) {
            for b in blobs {
                referenced_blobs.insert(b.sha256);
            }
        }
    }

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    Ok(PurgeStoreResult {
        messages_deleted,
        feed_events_deleted,
        offline_agents_deleted,
        referenced_blobs,
    })
}

pub(crate) async fn storage_stats(
    pool: &SqlitePool,
    wal_mode: bool,
) -> Result<StorageStats, MbxError> {
    let active_agents: i64 = sqlx::query("SELECT COUNT(*) FROM agents WHERE status != 'offline'")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);
    let offline_agents: i64 = sqlx::query("SELECT COUNT(*) FROM agents WHERE status = 'offline'")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);
    let subscriptions: i64 = sqlx::query("SELECT COUNT(*) FROM subscriptions")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);
    let messages: i64 = sqlx::query("SELECT COUNT(*) FROM messages")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);
    let feed_events: i64 = sqlx::query("SELECT COUNT(*) FROM feed_events")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);

    Ok(StorageStats {
        active_agents: usize::try_from(active_agents).unwrap_or(0),
        offline_agents: usize::try_from(offline_agents).unwrap_or(0),
        subscriptions: usize::try_from(subscriptions).unwrap_or(0),
        messages: usize::try_from(messages).unwrap_or(0),
        feed_events: usize::try_from(feed_events).unwrap_or(0),
        wal_mode,
    })
}
