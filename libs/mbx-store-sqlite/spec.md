# `mbx-store-sqlite` Specification

## Purpose

Implements `mbx_ports::MbxStore` over a durable SQLite database (`WAL` mode, `foreign_keys = ON`, `synchronous = NORMAL`, `busy_timeout`) plus an in-memory mode (`sqlite::memory:`) for fast deterministic integration tests. Guarantees linearizable read-after-write commits across standalone `mbx` and embedded `kcode`.

- **Kind:** Thin wrapper over `sqlx` 0.9 (`sqlite`, `runtime-tokio`, `chrono`) (Tier 2)
- **Internal dependencies:** `mbx-types`, `mbx-clock`, `mbx-crypto`, `mbx-ports`
- **Owned config keys:** Uses `mbx.store.sqlite_busy_timeout_ms` (default `5000`) and `mbx.store.retention_days` (default `7`) passed via `SqliteStoreConfig`.

---

## Public Data Structures & API

### `sqlite-store-lifecycle` — Opening, Migrations & In-Memory Mode

```rust
#[derive(Debug, Clone)]
pub struct SqliteStoreConfig {
    pub busy_timeout_ms: u64,
    pub max_connections: u32, // default 4
}

pub struct SqliteMbxStore { /* sqlx::SqlitePool + wal_enabled flag */ }

impl SqliteMbxStore {
    /// Opens or creates a durable SQLite database at `path` (`0600` file, `0700` parent),
    /// enables `WAL`, `foreign_keys = ON`, `synchronous = NORMAL`, and `busy_timeout`,
    /// and runs idempotent embedded schema migrations.
    pub async fn open_file(
        path: &Path,
        config: SqliteStoreConfig,
    ) -> Result<Self, MbxError>;

    /// Opens an isolated single-connection in-memory SQLite database with all
    /// migrations applied (for unit/integration tests and ephemeral sandboxes).
    pub async fn in_memory() -> Result<Self, MbxError>;

    /// Gracefully closes the connection pool.
    pub async fn close(&self);
}
```

### `sqlite-schema-and-migrations` — Embedded Schema

Creates and indexes all 9 tables defined in `docs/architecture.md` §4.2 inside an idempotent `schema_migrations` versioned table:
1. `agents` (indexed on `status`, `last_change_seq`, `expires_at`)
2. `peer_changes` (`change_seq INTEGER PRIMARY KEY AUTOINCREMENT`, indexed on `agent_id`)
3. `subscriptions` (FK → `agents(agent_id)` ON DELETE CASCADE, indexed on `subscriber_id`)
4. `feed_events` (`global_seq INTEGER PRIMARY KEY AUTOINCREMENT`, `UNIQUE(publisher_id, publisher_seq)`, indexed on `created_at`)
5. `feed_deliveries` (`delivery_seq INTEGER PRIMARY KEY AUTOINCREMENT`, FK → `feed_events(event_id)` ON DELETE CASCADE, indexed on `(subscriber_id, read_at, delivery_seq)`)
6. `threads` (indexed on `updated_at DESC`)
7. `messages` (FK → `threads(thread_id)` ON DELETE CASCADE, indexed on `(thread_id, created_at)`, `expires_at`)
8. `message_deliveries` (`delivery_id INTEGER PRIMARY KEY AUTOINCREMENT`, FK → `messages(message_id)` ON DELETE CASCADE, `UNIQUE(message_id, recipient_id)`, indexed on `(recipient_id, read_at)`)
9. `agent_cursors` (PK `agent_id`, FK → `agents(agent_id)` ON DELETE CASCADE)

### `sqlite-store-ops` — `MbxStore` Implementation Guarantees

- **`register_agent_tx` (all-or-nothing transaction):**
  - Uses `BEGIN IMMEDIATE` to serialize concurrent registrations cleanly.
  - If `agent_id` exists with `status != 'offline'` and a different `session_uuid`, rolls back and returns `MbxError::Conflict`.
  - If `agent_id` exists as `offline` or same `session_uuid`, updates the existing row (replacing `token_hash` and `session_uuid`, incrementing `seq`), preserves existing subscriptions/cursors while ensuring the default lifecycle subscription exists.
  - Inserts `peer_changes` (`peer.joined`), sets `agents.last_change_seq`, creates `agent_cursors` if missing, and reads all active peers + `latest_peer_change_seq` inside the same transaction before committing.
- **`update_agent_card_tx` (all-or-nothing transaction):**
  - Verifies the agent exists (`MbxError::NotFound` if missing).
  - Updates the card columns and signature; when `material_change == true`, appends `peer_changes` (`peer.updated`) and updates `agents.last_change_seq`.
- **`mark_agent_offline_tx` (idempotent atomic transition):**
  - If the agent is already `offline` or missing, returns `Ok(None)` without emitting duplicate `peer.left` events.
  - Otherwise transitions `status = 'offline'`, `accepting_work = 0`, appends `peer_changes` (`peer.left`), updates `last_change_seq`, and returns `Ok(Some(PeerChangeRecord))`.
- **`append_feed_event_tx` (strictly monotonic causal commit):**
  - Acquires `BEGIN IMMEDIATE` so concurrent publishes by the same `publisher_id` never collide on `UNIQUE(publisher_id, publisher_seq)`.
  - Reads the publisher's latest `(publisher_seq, entry_hash)` (or `(0, "0".repeat(64))`), computes `publisher_seq = prev_seq + 1`, computes `entry_hash` via `FeedEvent::compute_entry_hash`, calls `signer.sign(&canonical_signing_bytes)` in-memory, inserts `feed_events`, inserts one `feed_deliveries` row per matching `(subscriber_id, subscription_id)`, and commits.
- **`create_message_tx` (all-or-nothing thread + message + deliveries):**
  - Upserts `threads` (`created_at` on insert, `updated_at` on existing), inserts `messages`, and inserts one `message_deliveries` row per unique recipient in `message.to`.
- **`ack_tx` (monotonic cursor advancement):**
  - Marks matching `message_deliveries` with `read_at = COALESCE(read_at, now)` and `acked_at = now`.
  - When `up_to_feed_delivery_seq` is supplied, marks all unread `feed_deliveries` for `agent_id` with `delivery_seq <= up_to` as `read_at = now` and updates `agent_cursors.read_delivery_seq = MAX(read_delivery_seq, up_to)`.
  - When `peer_cursor` is supplied, updates `agent_cursors.seen_peer_seq = MAX(seen_peer_seq, peer_cursor)` (never moves backward!).
- **`list_agents` & `list_threads`:**
  - `list_agents(include_offline)` returns `Vec<AgentWithChangeSeq>` pairing each `AgentCard` with `agents.last_change_seq` so delta discovery runs in one query.
  - `list_threads(limit)` returns `Vec<ThreadSummary>` ordered by `updated_at DESC` with aggregated `COUNT(messages.message_id)`.
- **`purge_expired_tx` (atomic retention cleanup):**
  - Deletes messages where `expires_at <= now` or `created_at < retention_cutoff`, deletes threads with zero remaining messages, deletes `feed_events` older than `retention_cutoff` (cascading to `feed_deliveries`), deletes `peer_changes` older than `retention_cutoff` while retaining the latest `change_seq` watermark, deletes `offline` agents whose `updated_at < retention_cutoff` and have no unread deliveries, and collects all remaining blob SHA-256 digests referenced in surviving `messages` and `feed_events`.

---

## Contracts & Invariants

1. **WAL & durability:** File-backed databases always enable `PRAGMA journal_mode = WAL`, `PRAGMA foreign_keys = ON`, `PRAGMA synchronous = NORMAL`, and `PRAGMA busy_timeout = <busy_timeout_ms>`.
2. **Linearizable read-after-write:** Every write commits before returning; any subsequent read on the pool immediately observes the committed state.
3. **Monotonic cursors & sequences:** `publisher_seq` increments strictly by `+1` with zero gaps per publisher; `seen_peer_seq` and `read_delivery_seq` never regress backward.
4. **No secret leakage:** Only `token_hash` (SHA-256 hex) is persisted in `agents.token_hash`; raw `agent_token` values are never stored in SQLite.
5. **Multibyte UTF-8 fidelity:** All text columns (`project_dir`, `summary`, `subject`, `body_md`) round-trip arbitrary UTF-8 (emoji, CJK, combining marks) losslessly.
