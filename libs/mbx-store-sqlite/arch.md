# `mbx-store-sqlite` Architecture

## Internal Structure

- `src/lib.rs` — `SqliteMbxStore`, `SqliteStoreConfig`, pool initialization, and `MbxStore` trait impl.
- `src/migrations.rs` — Embedded SQL DDL statements (`MIGRATIONS: &[(i64, &str)]`) applied atomically inside a transaction on open.
- `src/agents.rs` — Agent registration, card updates, reaping queries, offline transitions, `peer_changes`, and `agent_cursors`.
- `src/subscriptions.rs` — Subscription CRUD queries.
- `src/feeds.rs` — `BEGIN IMMEDIATE` causal feed append, hash chaining, subscriber delivery fan-out, and `(publisher_id, after_seq)` replay.
- `src/messages.rs` — Thread/message creation, inbox queries, wake-status updates, thread views, and retention purge.

## External Dependency Wiring

- Uses `sqlx` 0.9 (`default-features = false`, features `["runtime-tokio", "sqlite", "chrono"]`) matching `kcode/Cargo.toml` exactly to avoid native `libsqlite3-sys` link conflicts when embedded.
- Uses `SqliteConnectOptions::create_if_missing(true)` + `.journal_mode(SqliteJournalMode::Wal)` + `.foreign_keys(true)` + `.busy_timeout(...)`.
- In-memory mode uses `max_connections(1)` so `sqlite::memory:` stays bound to a single shared in-memory DB across all queries.

## Tradeoffs

- **Inline JSON columns for variable nested structures (`runtime_json`, `capabilities_json`, `swarms_json`, `wake_json`, `blobs_json`, `filter_json`):** Avoids 6+ extra join tables while keeping primary query/filter keys (`status`, `last_change_seq`, `expires_at`, `publisher_id`, `publisher_seq`, `thread_id`) strongly indexed SQL columns.
- **`BEGIN IMMEDIATE` for `register_agent_tx` and `append_feed_event_tx`:** Acquires SQLite's write lock upfront instead of upgrading mid-transaction, eliminating `SQLITE_BUSY_SNAPSHOT` deadlocks under concurrent writers.
