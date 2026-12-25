# `mbx-ports` Architecture

## Internal Structure

- `src/lib.rs` — re-exports all port traits and transfer structs.
- `src/store.rs` — `PayloadSigner`, `MbxStore`, and transactional store input/output records (`StoredAgent`, `RegisterAgentStoreInput`, `NewFeedEventDraft`, `FeedDeliveryRecord`, `MessageDeliveryRecord`, `AgentCursor`, `AckStoreResult`, `PurgeStoreResult`, `StorageStats`).
- `src/scrubber.rs` — `MessageScrubber` trait and `NoopScrubber`.
- `src/wake.rs` — `WakeTransport` trait.
- `src/peer_sync.rs` — `PeerSyncPort` trait and `NoopPeerSync`.
- `src/backend.rs` — `MbxBackend` and segregated `MbxAdminBackend` traits.

## Dependency & Isolation Tradeoffs

- **Segregated `MbxAdminBackend`:** Keeping admin methods off `MbxBackend` enforces at compile time that `mbx-mcp` (and any future untrusted agent transport) can never invoke `evict_agent`, `pause`, `purge_expired`, or `debug_snapshot`.
- **`PayloadSigner` callback instead of `mbx-crypto` dep:** Passing `&dyn PayloadSigner` into `MbxStore::append_feed_event_tx` lets SQLite assign strictly monotonic `(publisher_id, publisher_seq)` and sign the canonical hash-chained entry inside one `BEGIN IMMEDIATE` transaction without leaking `mbx-crypto` into `mbx-ports` or `mbx-mcp`.
- **`ProcessProbe` kept in `mbx-project-detect`:** Placing `ProcessProbe` in `mbx-project-detect` instead of `mbx-ports` keeps both crates at Tier 1 with zero inter-crate edge between them.
