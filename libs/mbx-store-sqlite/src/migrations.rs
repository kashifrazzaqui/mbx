use mbx_types::MbxError;
use sqlx::{Row, SqlitePool};

const SCHEMA_V1: &str = r#"
CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY,
    session_uuid TEXT NOT NULL UNIQUE,
    node_id TEXT NOT NULL,
    public_key TEXT NOT NULL,
    token_hash TEXT NOT NULL,
    seq INTEGER NOT NULL,
    project_dir TEXT NOT NULL,
    git_root TEXT,
    git_repo TEXT,
    git_branch TEXT,
    detected_stack_json TEXT NOT NULL,
    runtime_json TEXT NOT NULL,
    capabilities_json TEXT NOT NULL,
    swarms_json TEXT NOT NULL,
    wake_json TEXT NOT NULL,
    pid INTEGER,
    status TEXT NOT NULL,
    accepting_work INTEGER NOT NULL,
    summary TEXT NOT NULL,
    current_task TEXT,
    signature TEXT NOT NULL,
    registered_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    last_change_seq INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_agents_status ON agents(status);
CREATE INDEX IF NOT EXISTS idx_agents_last_change_seq ON agents(last_change_seq);
CREATE INDEX IF NOT EXISTS idx_agents_expires_at ON agents(expires_at);

CREATE TABLE IF NOT EXISTS peer_changes (
    change_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    card_snapshot_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_peer_changes_agent_id ON peer_changes(agent_id);

CREATE TABLE IF NOT EXISTS subscriptions (
    subscription_id TEXT PRIMARY KEY,
    subscriber_id TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    filter_json TEXT NOT NULL,
    wake_on_routine INTEGER NOT NULL DEFAULT 0,
    coalesce_window_ms INTEGER NOT NULL DEFAULT 2000,
    max_rate_per_min INTEGER NOT NULL DEFAULT 30,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_subscriptions_subscriber ON subscriptions(subscriber_id);

CREATE TABLE IF NOT EXISTS feed_events (
    global_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    publisher_id TEXT NOT NULL,
    publisher_seq INTEGER NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    topic TEXT NOT NULL,
    kind TEXT NOT NULL,
    severity TEXT NOT NULL,
    summary TEXT NOT NULL,
    body_md TEXT,
    blobs_json TEXT NOT NULL,
    signature TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE(publisher_id, publisher_seq)
);
CREATE INDEX IF NOT EXISTS idx_feed_events_created_at ON feed_events(created_at);

CREATE TABLE IF NOT EXISTS feed_deliveries (
    delivery_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    subscriber_id TEXT NOT NULL,
    event_id TEXT NOT NULL REFERENCES feed_events(event_id) ON DELETE CASCADE,
    subscription_id TEXT NOT NULL,
    read_at INTEGER,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_feed_deliveries_sub_read
    ON feed_deliveries(subscriber_id, read_at, delivery_seq);

CREATE TABLE IF NOT EXISTS threads (
    thread_id TEXT PRIMARY KEY,
    subject TEXT NOT NULL,
    created_by TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_threads_updated_at ON threads(updated_at DESC);

CREATE TABLE IF NOT EXISTS messages (
    message_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    reply_to TEXT,
    sender_id TEXT NOT NULL,
    recipients_json TEXT NOT NULL,
    subject TEXT NOT NULL,
    body_md TEXT NOT NULL,
    blobs_json TEXT NOT NULL,
    priority TEXT NOT NULL,
    ack_required INTEGER NOT NULL DEFAULT 0,
    hop_count INTEGER NOT NULL DEFAULT 0,
    max_hops INTEGER NOT NULL DEFAULT 8,
    signature TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_messages_thread_created ON messages(thread_id, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_expires_at ON messages(expires_at);

CREATE TABLE IF NOT EXISTS message_deliveries (
    delivery_id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL REFERENCES messages(message_id) ON DELETE CASCADE,
    recipient_id TEXT NOT NULL,
    read_at INTEGER,
    acked_at INTEGER,
    wake_status TEXT,
    created_at INTEGER NOT NULL,
    UNIQUE(message_id, recipient_id)
);
CREATE INDEX IF NOT EXISTS idx_message_deliveries_recipient_read
    ON message_deliveries(recipient_id, read_at);

CREATE TABLE IF NOT EXISTS agent_cursors (
    agent_id TEXT PRIMARY KEY REFERENCES agents(agent_id) ON DELETE CASCADE,
    seen_peer_seq INTEGER NOT NULL DEFAULT 0,
    read_delivery_seq INTEGER NOT NULL DEFAULT 0,
    last_wake_at INTEGER
);
"#;

const MIGRATIONS: &[(i64, &str)] = &[(1, SCHEMA_V1)];

pub async fn run_migrations(pool: &SqlitePool) -> Result<(), MbxError> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at INTEGER NOT NULL
        )",
    )
    .execute(pool)
    .await
    .map_err(|e| MbxError::StorageError(format!("failed to create schema_migrations: {e}")))?;

    for &(version, sql) in MIGRATIONS {
        let already = sqlx::query("SELECT version FROM schema_migrations WHERE version = ?1")
            .bind(version)
            .fetch_optional(pool)
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?;

        if already.is_some() {
            continue;
        }

        let mut tx = pool
            .begin()
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?;

        sqlx::raw_sql(sql)
            .execute(&mut *tx)
            .await
            .map_err(|e| MbxError::StorageError(format!("migration v{version} failed: {e}")))?;

        sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)")
            .bind(version)
            .bind(chrono::Utc::now().timestamp_millis())
            .execute(&mut *tx)
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?;

        tx.commit()
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?;
    }

    // Confirm foreign_keys pragma is active on the pool.
    let fk: i64 = sqlx::query("PRAGMA foreign_keys")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);
    if fk != 1 {
        return Err(MbxError::StorageError(
            "SQLite foreign_keys pragma failed to activate".into(),
        ));
    }

    Ok(())
}
