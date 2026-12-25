use chrono::{DateTime, TimeZone, Utc};
use mbx_ports::{
    AgentCursor, AgentWithChangeSeq, RegisterAgentStoreInput, RegisterAgentStoreResult,
    StoredAgent, UpdateCardStoreResult,
};
use mbx_types::{
    AgentCard, AgentStatus, DomainCapability, LifecycleEventKind, MbxError, PeerChangeRecord,
    RuntimeCapabilities, WakeDescriptor,
};
use sqlx::{Row, SqlitePool, sqlite::SqliteRow};

pub(crate) fn status_to_str(status: AgentStatus) -> &'static str {
    match status {
        AgentStatus::Active => "active",
        AgentStatus::Busy => "busy",
        AgentStatus::Idle => "idle",
        AgentStatus::Offline => "offline",
    }
}

pub(crate) fn str_to_status(raw: &str) -> Result<AgentStatus, MbxError> {
    match raw {
        "active" => Ok(AgentStatus::Active),
        "busy" => Ok(AgentStatus::Busy),
        "idle" => Ok(AgentStatus::Idle),
        "offline" => Ok(AgentStatus::Offline),
        other => Err(MbxError::StorageError(format!(
            "unknown agent status in db: {other}"
        ))),
    }
}

fn lifecycle_to_str(kind: LifecycleEventKind) -> &'static str {
    match kind {
        LifecycleEventKind::PeerJoined => "peer.joined",
        LifecycleEventKind::PeerUpdated => "peer.updated",
        LifecycleEventKind::PeerLeft => "peer.left",
    }
}

fn str_to_lifecycle(raw: &str) -> Result<LifecycleEventKind, MbxError> {
    match raw {
        "peer.joined" => Ok(LifecycleEventKind::PeerJoined),
        "peer.updated" => Ok(LifecycleEventKind::PeerUpdated),
        "peer.left" => Ok(LifecycleEventKind::PeerLeft),
        other => Err(MbxError::StorageError(format!(
            "unknown peer_changes event_kind: {other}"
        ))),
    }
}

pub(crate) fn ms_to_utc(ms: i64) -> Result<DateTime<Utc>, MbxError> {
    Utc.timestamp_millis_opt(ms)
        .single()
        .ok_or_else(|| MbxError::StorageError(format!("invalid epoch ms timestamp: {ms}")))
}

fn card_from_row(row: &SqliteRow) -> Result<(AgentCard, String, i64), MbxError> {
    let detected_stack: Vec<String> = serde_json::from_str(row.get("detected_stack_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let runtime: RuntimeCapabilities = serde_json::from_str(row.get("runtime_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let capabilities: Vec<DomainCapability> = serde_json::from_str(row.get("capabilities_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let swarms: Vec<String> = serde_json::from_str(row.get("swarms_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let wake: WakeDescriptor = serde_json::from_str(row.get("wake_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let pid_i64: Option<i64> = row.get("pid");
    let pid = pid_i64.and_then(|v| u32::try_from(v).ok());
    let seq_i64: i64 = row.get("seq");
    let accepting_i64: i64 = row.get("accepting_work");

    let card = AgentCard {
        agent_id: row.get("agent_id"),
        session_uuid: row.get("session_uuid"),
        node_id: row.get("node_id"),
        public_key: row.get("public_key"),
        seq: u64::try_from(seq_i64).unwrap_or(1),
        project_dir: row.get("project_dir"),
        git_root: row.get("git_root"),
        git_repo: row.get("git_repo"),
        git_branch: row.get("git_branch"),
        detected_stack,
        runtime,
        capabilities,
        swarms,
        wake,
        pid,
        status: str_to_status(row.get("status"))?,
        accepting_work: accepting_i64 != 0,
        summary: row.get("summary"),
        current_task: row.get("current_task"),
        registered_at: ms_to_utc(row.get("registered_at"))?,
        updated_at: ms_to_utc(row.get("updated_at"))?,
        expires_at: ms_to_utc(row.get("expires_at"))?,
        signature: row.get("signature"),
    };
    let token_hash: String = row.get("token_hash");
    let last_change_seq: i64 = row.get("last_change_seq");
    Ok((card, token_hash, last_change_seq))
}

macro_rules! agent_select_sql {
    ($tail:literal) => {
        concat!(
            "SELECT agent_id, session_uuid, node_id, public_key, token_hash, seq, \
             project_dir, git_root, git_repo, git_branch, detected_stack_json, runtime_json, \
             capabilities_json, swarms_json, wake_json, pid, status, accepting_work, summary, \
             current_task, signature, registered_at, updated_at, expires_at, last_change_seq \
             FROM agents ",
            $tail
        )
    };
}

pub(crate) async fn register_agent_tx(
    pool: &SqlitePool,
    input: RegisterAgentStoreInput,
) -> Result<RegisterAgentStoreResult, MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let existing = sqlx::query("SELECT session_uuid, status FROM agents WHERE agent_id = ?1")
        .bind(&input.card.agent_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    if let Some(row) = existing {
        let existing_uuid: String = row.get("session_uuid");
        let existing_status: String = row.get("status");
        if existing_status != "offline" && existing_uuid != input.card.session_uuid {
            return Err(MbxError::Conflict(format!(
                "agent_id '{}' is already registered by an active session",
                input.card.agent_id
            )));
        }
    }

    let detected_stack_json = serde_json::to_string(&input.card.detected_stack)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let runtime_json = serde_json::to_string(&input.card.runtime)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let capabilities_json = serde_json::to_string(&input.card.capabilities)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let swarms_json = serde_json::to_string(&input.card.swarms)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let wake_json = serde_json::to_string(&input.card.wake)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let card_snapshot_json =
        serde_json::to_string(&input.card).map_err(|e| MbxError::StorageError(e.to_string()))?;
    let now_ms = input.now.timestamp_millis();

    sqlx::query(
        "INSERT INTO agents (
            agent_id, session_uuid, node_id, public_key, token_hash, seq,
            project_dir, git_root, git_repo, git_branch,
            detected_stack_json, runtime_json, capabilities_json, swarms_json, wake_json,
            pid, status, accepting_work, summary, current_task, signature,
            registered_at, updated_at, expires_at, last_change_seq
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6,
            ?7, ?8, ?9, ?10,
            ?11, ?12, ?13, ?14, ?15,
            ?16, ?17, ?18, ?19, ?20, ?21,
            ?22, ?23, ?24, 0
        )
        ON CONFLICT(agent_id) DO UPDATE SET
            session_uuid = excluded.session_uuid,
            node_id = excluded.node_id,
            public_key = excluded.public_key,
            token_hash = excluded.token_hash,
            seq = excluded.seq,
            project_dir = excluded.project_dir,
            git_root = excluded.git_root,
            git_repo = excluded.git_repo,
            git_branch = excluded.git_branch,
            detected_stack_json = excluded.detected_stack_json,
            runtime_json = excluded.runtime_json,
            capabilities_json = excluded.capabilities_json,
            swarms_json = excluded.swarms_json,
            wake_json = excluded.wake_json,
            pid = excluded.pid,
            status = excluded.status,
            accepting_work = excluded.accepting_work,
            summary = excluded.summary,
            current_task = excluded.current_task,
            signature = excluded.signature,
            updated_at = excluded.updated_at,
            expires_at = excluded.expires_at",
    )
    .bind(&input.card.agent_id)
    .bind(&input.card.session_uuid)
    .bind(&input.card.node_id)
    .bind(&input.card.public_key)
    .bind(&input.token_hash)
    .bind(input.card.seq as i64)
    .bind(&input.card.project_dir)
    .bind(&input.card.git_root)
    .bind(&input.card.git_repo)
    .bind(&input.card.git_branch)
    .bind(&detected_stack_json)
    .bind(&runtime_json)
    .bind(&capabilities_json)
    .bind(&swarms_json)
    .bind(&wake_json)
    .bind(input.card.pid.map(i64::from))
    .bind(status_to_str(input.card.status))
    .bind(i64::from(input.card.accepting_work))
    .bind(&input.card.summary)
    .bind(&input.card.current_task)
    .bind(&input.card.signature)
    .bind(input.card.registered_at.timestamp_millis())
    .bind(input.card.updated_at.timestamp_millis())
    .bind(input.card.expires_at.timestamp_millis())
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let change_res = sqlx::query(
        "INSERT INTO peer_changes (agent_id, event_kind, card_snapshot_json, created_at)
         VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(&input.card.agent_id)
    .bind(lifecycle_to_str(LifecycleEventKind::PeerJoined))
    .bind(&card_snapshot_json)
    .bind(now_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let change_seq = change_res.last_insert_rowid();

    sqlx::query("UPDATE agents SET last_change_seq = ?1 WHERE agent_id = ?2")
        .bind(change_seq)
        .bind(&input.card.agent_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    sqlx::query(
        "INSERT OR IGNORE INTO agent_cursors (agent_id, seen_peer_seq, read_delivery_seq, last_wake_at)
         VALUES (?1, 0, 0, NULL)",
    )
    .bind(&input.card.agent_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let existing_sub: Option<String> = sqlx::query(
        "SELECT subscription_id FROM subscriptions WHERE subscriber_id = ?1 ORDER BY created_at ASC LIMIT 1",
    )
    .bind(&input.card.agent_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?
    .map(|r| r.get(0));

    let default_subscription_id = if let Some(sub_id) = existing_sub {
        sub_id
    } else {
        let filter_json = serde_json::to_string(&input.default_subscription.filter)
            .map_err(|e| MbxError::StorageError(e.to_string()))?;
        sqlx::query(
            "INSERT INTO subscriptions (
                subscription_id, subscriber_id, filter_json,
                wake_on_routine, coalesce_window_ms, max_rate_per_min, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(&input.default_subscription.subscription_id)
        .bind(&input.default_subscription.subscriber_id)
        .bind(&filter_json)
        .bind(i64::from(input.default_subscription.wake_on_routine))
        .bind(input.default_subscription.coalesce_window_ms as i64)
        .bind(i64::from(input.default_subscription.max_rate_per_min))
        .bind(input.default_subscription.created_at.timestamp_millis())
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
        input.default_subscription.subscription_id
    };

    let peer_rows = sqlx::query(agent_select_sql!(
        "WHERE status != 'offline' AND agent_id != ?1 ORDER BY registered_at DESC"
    ))
    .bind(&input.card.agent_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let mut active_peers = Vec::with_capacity(peer_rows.len());
    for row in &peer_rows {
        let (card, _, _) = card_from_row(row)?;
        active_peers.push(card);
    }

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    Ok(RegisterAgentStoreResult {
        card: input.card,
        default_subscription_id,
        peer_cursor: change_seq,
        active_peers,
    })
}

pub(crate) async fn get_agent(
    pool: &SqlitePool,
    agent_id: &str,
) -> Result<Option<StoredAgent>, MbxError> {
    let row = sqlx::query(agent_select_sql!("WHERE agent_id = ?1"))
        .bind(agent_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    match row {
        None => Ok(None),
        Some(r) => {
            let (card, token_hash, last_change_seq) = card_from_row(&r)?;
            Ok(Some(StoredAgent {
                card,
                token_hash,
                last_change_seq,
            }))
        }
    }
}

pub(crate) async fn update_agent_card_tx(
    pool: &SqlitePool,
    agent_id: &str,
    card: &AgentCard,
    material_change: bool,
    now: DateTime<Utc>,
) -> Result<UpdateCardStoreResult, MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let detected_stack_json = serde_json::to_string(&card.detected_stack)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let runtime_json =
        serde_json::to_string(&card.runtime).map_err(|e| MbxError::StorageError(e.to_string()))?;
    let capabilities_json = serde_json::to_string(&card.capabilities)
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let swarms_json =
        serde_json::to_string(&card.swarms).map_err(|e| MbxError::StorageError(e.to_string()))?;
    let wake_json =
        serde_json::to_string(&card.wake).map_err(|e| MbxError::StorageError(e.to_string()))?;

    let updated = sqlx::query(
        "UPDATE agents SET
            seq = ?1,
            project_dir = ?2,
            git_root = ?3,
            git_repo = ?4,
            git_branch = ?5,
            detected_stack_json = ?6,
            runtime_json = ?7,
            capabilities_json = ?8,
            swarms_json = ?9,
            wake_json = ?10,
            pid = ?11,
            status = ?12,
            accepting_work = ?13,
            summary = ?14,
            current_task = ?15,
            signature = ?16,
            updated_at = ?17,
            expires_at = ?18
         WHERE agent_id = ?19",
    )
    .bind(card.seq as i64)
    .bind(&card.project_dir)
    .bind(&card.git_root)
    .bind(&card.git_repo)
    .bind(&card.git_branch)
    .bind(&detected_stack_json)
    .bind(&runtime_json)
    .bind(&capabilities_json)
    .bind(&swarms_json)
    .bind(&wake_json)
    .bind(card.pid.map(i64::from))
    .bind(status_to_str(card.status))
    .bind(i64::from(card.accepting_work))
    .bind(&card.summary)
    .bind(&card.current_task)
    .bind(&card.signature)
    .bind(card.updated_at.timestamp_millis())
    .bind(card.expires_at.timestamp_millis())
    .bind(agent_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    if updated.rows_affected() == 0 {
        return Err(MbxError::NotFound(format!("agent '{agent_id}' not found")));
    }

    let change_seq = if material_change {
        let snapshot =
            serde_json::to_string(card).map_err(|e| MbxError::StorageError(e.to_string()))?;
        let res = sqlx::query(
            "INSERT INTO peer_changes (agent_id, event_kind, card_snapshot_json, created_at)
             VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(agent_id)
        .bind(lifecycle_to_str(LifecycleEventKind::PeerUpdated))
        .bind(&snapshot)
        .bind(now.timestamp_millis())
        .execute(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
        let seq = res.last_insert_rowid();
        sqlx::query("UPDATE agents SET last_change_seq = ?1 WHERE agent_id = ?2")
            .bind(seq)
            .bind(agent_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?;
        Some(seq)
    } else {
        None
    };

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    Ok(UpdateCardStoreResult {
        card: card.clone(),
        change_seq,
    })
}

pub(crate) async fn touch_agent_expiry(
    pool: &SqlitePool,
    agent_id: &str,
    updated_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
) -> Result<(), MbxError> {
    sqlx::query(
        "UPDATE agents SET updated_at = ?1, expires_at = ?2 WHERE agent_id = ?3 AND status != 'offline'",
    )
    .bind(updated_at.timestamp_millis())
    .bind(expires_at.timestamp_millis())
    .bind(agent_id)
    .execute(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    Ok(())
}

pub(crate) async fn mark_agent_offline_tx(
    pool: &SqlitePool,
    agent_id: &str,
    now: DateTime<Utc>,
) -> Result<Option<PeerChangeRecord>, MbxError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let row = sqlx::query(agent_select_sql!("WHERE agent_id = ?1"))
        .bind(agent_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let Some(r) = row else {
        return Ok(None);
    };
    let (mut card, _, _) = card_from_row(&r)?;
    if card.status == AgentStatus::Offline {
        return Ok(None);
    }

    card.status = AgentStatus::Offline;
    card.accepting_work = false;
    card.updated_at = now;

    let snapshot =
        serde_json::to_string(&card).map_err(|e| MbxError::StorageError(e.to_string()))?;
    let res = sqlx::query(
        "INSERT INTO peer_changes (agent_id, event_kind, card_snapshot_json, created_at)
         VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(agent_id)
    .bind(lifecycle_to_str(LifecycleEventKind::PeerLeft))
    .bind(&snapshot)
    .bind(now.timestamp_millis())
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let change_seq = res.last_insert_rowid();

    sqlx::query(
        "UPDATE agents SET status = 'offline', accepting_work = 0, updated_at = ?1, last_change_seq = ?2
         WHERE agent_id = ?3",
    )
    .bind(now.timestamp_millis())
    .bind(change_seq)
    .bind(agent_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    tx.commit()
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;

    Ok(Some(PeerChangeRecord {
        change_seq,
        agent_id: agent_id.to_owned(),
        event_kind: LifecycleEventKind::PeerLeft,
        card,
        created_at: now,
    }))
}

pub(crate) async fn list_agents(
    pool: &SqlitePool,
    include_offline: bool,
) -> Result<Vec<AgentWithChangeSeq>, MbxError> {
    let sql: &'static str = if include_offline {
        agent_select_sql!("ORDER BY registered_at DESC")
    } else {
        agent_select_sql!("WHERE status != 'offline' ORDER BY registered_at DESC")
    };
    let rows = sqlx::query(sql)
        .fetch_all(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let (card, _, last_change_seq) = card_from_row(r)?;
        out.push(AgentWithChangeSeq {
            card,
            last_change_seq,
        });
    }
    Ok(out)
}

pub(crate) async fn list_active_agents_for_reap(
    pool: &SqlitePool,
) -> Result<Vec<AgentCard>, MbxError> {
    let rows = sqlx::query(agent_select_sql!("WHERE status != 'offline'"))
        .fetch_all(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let (card, _, _) = card_from_row(r)?;
        out.push(card);
    }
    Ok(out)
}

pub(crate) async fn latest_peer_change_seq(pool: &SqlitePool) -> Result<i64, MbxError> {
    let seq: i64 = sqlx::query("SELECT COALESCE(MAX(change_seq), 0) FROM peer_changes")
        .fetch_one(pool)
        .await
        .map_err(|e| MbxError::StorageError(e.to_string()))?
        .get(0);
    Ok(seq)
}

pub(crate) async fn list_peer_changes_since(
    pool: &SqlitePool,
    after_seq: i64,
) -> Result<(i64, Vec<PeerChangeRecord>), MbxError> {
    let latest = latest_peer_change_seq(pool).await?;
    let rows = sqlx::query(
        "SELECT change_seq, agent_id, event_kind, card_snapshot_json, created_at
         FROM peer_changes WHERE change_seq > ?1 ORDER BY change_seq ASC",
    )
    .bind(after_seq)
    .fetch_all(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let card: AgentCard = serde_json::from_str(r.get("card_snapshot_json"))
            .map_err(|e| MbxError::StorageError(e.to_string()))?;
        out.push(PeerChangeRecord {
            change_seq: r.get("change_seq"),
            agent_id: r.get("agent_id"),
            event_kind: str_to_lifecycle(r.get("event_kind"))?,
            card,
            created_at: ms_to_utc(r.get("created_at"))?,
        });
    }
    Ok((latest, out))
}

pub(crate) async fn get_cursor(pool: &SqlitePool, agent_id: &str) -> Result<AgentCursor, MbxError> {
    let row = sqlx::query(
        "SELECT agent_id, seen_peer_seq, read_delivery_seq, last_wake_at
         FROM agent_cursors WHERE agent_id = ?1",
    )
    .bind(agent_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;

    match row {
        None => Ok(AgentCursor {
            agent_id: agent_id.to_owned(),
            seen_peer_seq: 0,
            read_delivery_seq: 0,
            last_wake_at: None,
        }),
        Some(r) => {
            let wake_ms: Option<i64> = r.get("last_wake_at");
            let last_wake_at = match wake_ms {
                Some(ms) => Some(ms_to_utc(ms)?),
                None => None,
            };
            Ok(AgentCursor {
                agent_id: r.get("agent_id"),
                seen_peer_seq: r.get("seen_peer_seq"),
                read_delivery_seq: r.get("read_delivery_seq"),
                last_wake_at,
            })
        }
    }
}

pub(crate) async fn count_unreported_peers(
    pool: &SqlitePool,
    agent_id: &str,
) -> Result<u64, MbxError> {
    let seen: i64 = sqlx::query(
        "SELECT COALESCE((SELECT seen_peer_seq FROM agent_cursors WHERE agent_id = ?1), 0)",
    )
    .bind(agent_id)
    .fetch_one(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?
    .get(0);

    let count: i64 = sqlx::query(
        "SELECT COUNT(*) FROM agents
         WHERE status != 'offline' AND agent_id != ?1 AND last_change_seq > ?2",
    )
    .bind(agent_id)
    .bind(seen)
    .fetch_one(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?
    .get(0);

    Ok(u64::try_from(count).unwrap_or(0))
}
