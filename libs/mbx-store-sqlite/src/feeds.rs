use chrono::{DateTime, Utc};
use mbx_ports::{FeedDeliveryRecord, NewFeedEventDraft, PayloadSigner};
use mbx_types::{BlobRef, FeedEvent, MbxError, UpdateSeverity};
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool, sqlite::SqliteRow};

use crate::agents::ms_to_utc;

const GENESIS_FEED_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn severity_to_str(sev: UpdateSeverity) -> &'static str {
    match sev {
        UpdateSeverity::Low => "low",
        UpdateSeverity::Normal => "normal",
        UpdateSeverity::High => "high",
        UpdateSeverity::Urgent => "urgent",
    }
}

fn str_to_severity(raw: &str) -> Result<UpdateSeverity, MbxError> {
    match raw {
        "low" => Ok(UpdateSeverity::Low),
        "normal" => Ok(UpdateSeverity::Normal),
        "high" => Ok(UpdateSeverity::High),
        "urgent" => Ok(UpdateSeverity::Urgent),
        other => Err(MbxError::StorageError(format!(
            "unknown feed severity in db: {other}"
        ))),
    }
}

fn feed_event_from_row(row: &SqliteRow) -> Result<FeedEvent, MbxError> {
    let blobs: Vec<BlobRef> = serde_json::from_str(row.get("blobs_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let publisher_seq_i64: i64 = row.get("publisher_seq");
    Ok(FeedEvent {
        global_seq: row.get("global_seq"),
        event_id: row.get("event_id"),
        publisher_id: row.get("publisher_id"),
        publisher_seq: u64::try_from(publisher_seq_i64).unwrap_or(1),
        prev_hash: row.get("prev_hash"),
        entry_hash: row.get("entry_hash"),
        topic: row.get("topic"),
        kind: row.get("kind"),
        severity: str_to_severity(row.get("severity"))?,
        summary: row.get("summary"),
        body_md: row.get("body_md"),
        blobs,
        signature: row.get("signature"),
        created_at: ms_to_utc(row.get("created_at"))?,
    })
}

pub(crate) async fn append_feed_event_tx(
    pool: &SqlitePool,
    draft: NewFeedEventDraft,
    matching_subscribers: &[(String, String)],
    signer: &dyn PayloadSigner,
    now: DateTime<Utc>,
) -> Result<FeedEvent, MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let prev_row = sqlx::query(
        "SELECT publisher_seq, entry_hash FROM feed_events
         WHERE publisher_id = ?1 ORDER BY publisher_seq DESC LIMIT 1",
    )
    .bind(&draft.publisher_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let (publisher_seq, prev_hash) = match prev_row {
        Some(r) => {
            let prev_seq: i64 = r.get("publisher_seq");
            let hash: String = r.get("entry_hash");
            (u64::try_from(prev_seq).unwrap_or(0) + 1, hash)
        }
        None => (1u64, GENESIS_FEED_HASH.to_owned()),
    };

    let mut event = FeedEvent {
        global_seq: 0,
        event_id: draft.event_id,
        publisher_id: draft.publisher_id,
        publisher_seq,
        prev_hash,
        entry_hash: String::new(),
        topic: draft.topic,
        kind: draft.kind,
        severity: draft.severity,
        summary: draft.summary,
        body_md: draft.body_md,
        blobs: draft.blobs,
        signature: String::new(),
        created_at: now,
    };
    event.entry_hash = event.compute_entry_hash();
    let sign_bytes = event.canonical_signing_bytes();
    event.signature = signer.sign(&sign_bytes);

    let blobs_json =
        serde_json::to_string(&event.blobs).map_err(|e| MbxError::StorageError(e.to_string()))?;
    let now_ms = now.timestamp_millis();

    let res = sqlx::query(
        "INSERT INTO feed_events (
            event_id, publisher_id, publisher_seq, prev_hash, entry_hash,
            topic, kind, severity, summary, body_md, blobs_json, signature, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
    )
    .bind(&event.event_id)
    .bind(&event.publisher_id)
    .bind(event.publisher_seq as i64)
    .bind(&event.prev_hash)
    .bind(&event.entry_hash)
    .bind(&event.topic)
    .bind(&event.kind)
    .bind(severity_to_str(event.severity))
    .bind(&event.summary)
    .bind(&event.body_md)
    .bind(&blobs_json)
    .bind(&event.signature)
    .bind(now_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    event.global_seq = res.last_insert_rowid();

    for (subscriber_id, subscription_id) in matching_subscribers {
        sqlx::query(
            "INSERT INTO feed_deliveries (subscriber_id, event_id, subscription_id, read_at, created_at)
             VALUES (?1, ?2, ?3, NULL, ?4)",
        )
        .bind(subscriber_id)
        .bind(&event.event_id)
        .bind(subscription_id)
        .bind(now_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    }

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    Ok(event)
}

pub(crate) async fn list_feed_events_for_publisher(
    pool: &SqlitePool,
    publisher_id: &str,
    after_seq: u64,
    limit: usize,
) -> Result<Vec<FeedEvent>, MbxError> {
    let rows = sqlx::query(
        "SELECT global_seq, event_id, publisher_id, publisher_seq, prev_hash, entry_hash,
                topic, kind, severity, summary, body_md, blobs_json, signature, created_at
         FROM feed_events
         WHERE publisher_id = ?1 AND publisher_seq > ?2
         ORDER BY publisher_seq ASC
         LIMIT ?3",
    )
    .bind(publisher_id)
    .bind(after_seq as i64)
    .bind(limit as i64)
    .fetch_all(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    rows.iter().map(feed_event_from_row).collect()
}

pub(crate) async fn list_feed_deliveries_for_subscriber(
    pool: &SqlitePool,
    subscriber_id: &str,
    include_read: bool,
    limit: usize,
) -> Result<Vec<FeedDeliveryRecord>, MbxError> {
    // Unread deliveries are returned oldest-first (FIFO) so paginated `latest_feed_delivery_seq`
    // watermarks advance cleanly without ever skipping unseen older updates; history browsing
    // (`include_read = true`) returns newest-first.
    let sql: &'static str = if include_read {
        "SELECT d.delivery_seq, d.subscription_id, d.read_at,
                e.global_seq, e.event_id, e.publisher_id, e.publisher_seq, e.prev_hash, e.entry_hash,
                e.topic, e.kind, e.severity, e.summary, e.body_md, e.blobs_json, e.signature, e.created_at
         FROM feed_deliveries d
         JOIN feed_events e ON e.event_id = d.event_id
         WHERE d.subscriber_id = ?1
         ORDER BY d.delivery_seq DESC
         LIMIT ?2"
    } else {
        "SELECT d.delivery_seq, d.subscription_id, d.read_at,
                e.global_seq, e.event_id, e.publisher_id, e.publisher_seq, e.prev_hash, e.entry_hash,
                e.topic, e.kind, e.severity, e.summary, e.body_md, e.blobs_json, e.signature, e.created_at
         FROM feed_deliveries d
         JOIN feed_events e ON e.event_id = d.event_id
         WHERE d.subscriber_id = ?1 AND d.read_at IS NULL
         ORDER BY d.delivery_seq ASC
         LIMIT ?2"
    };

    let rows = sqlx::query(sql)
        .bind(subscriber_id)
        .bind(limit as i64)
        .fetch_all(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    rows.iter().map(feed_delivery_from_row).collect()
}

pub(crate) async fn list_feed_deliveries_by_event_ids(
    pool: &SqlitePool,
    subscriber_id: &str,
    event_ids: &[String],
    limit: usize,
) -> Result<Vec<FeedDeliveryRecord>, MbxError> {
    if event_ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
        "SELECT d.delivery_seq, d.subscription_id, d.read_at,
                e.global_seq, e.event_id, e.publisher_id, e.publisher_seq, e.prev_hash, e.entry_hash,
                e.topic, e.kind, e.severity, e.summary, e.body_md, e.blobs_json, e.signature, e.created_at
         FROM feed_deliveries d
         JOIN feed_events e ON e.event_id = d.event_id
         WHERE d.subscriber_id = ",
    );
    qb.push_bind(subscriber_id.to_owned());
    qb.push(" AND d.event_id IN (");
    let mut separated = qb.separated(", ");
    for id in event_ids {
        separated.push_bind(id.clone());
    }
    separated.push_unseparated(") ORDER BY d.delivery_seq DESC LIMIT ");
    qb.push_bind(limit as i64);

    let rows = qb
        .build()
        .fetch_all(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    rows.iter().map(feed_delivery_from_row).collect()
}

fn feed_delivery_from_row(r: &SqliteRow) -> Result<FeedDeliveryRecord, MbxError> {
    let read_ms: Option<i64> = r.get("read_at");
    let read_at = match read_ms {
        Some(ms) => Some(ms_to_utc(ms)?),
        None => None,
    };
    Ok(FeedDeliveryRecord {
        delivery_seq: r.get("delivery_seq"),
        subscription_id: r.get("subscription_id"),
        event: feed_event_from_row(r)?,
        read_at,
    })
}

pub(crate) async fn count_unread_feed_deliveries(
    pool: &SqlitePool,
    subscriber_id: &str,
) -> Result<u64, MbxError> {
    let count: i64 = sqlx::query(
        "SELECT COUNT(*) FROM feed_deliveries WHERE subscriber_id = ?1 AND read_at IS NULL",
    )
    .bind(subscriber_id)
    .fetch_one(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?
    .get(0);
    Ok(u64::try_from(count).unwrap_or(0))
}
