# Batch 4 Retrospective (Tier 3 — Core Broker Engine)

## Packages Built
- `mbx-broker` (`MbxBroker` implementing both `MbxBackend` and `MbxAdminBackend`: `register_and_discover`, `advertise_agent`, `discover_peers`, `unregister_agent`, `reap_dead_peers`, `spawn_maintenance`, `subscribe`/`unsubscribe`/`list_subscriptions`, `publish_and_notify`, `send_and_wake`, `read_inbox`, `read_thread`, `list_threads`, `ack`, `wait_for_events`, `put_blob`/`get_blob`, `health`, and all 9 admin ops including gated `debug_snapshot` + toggle)

## What Worked
- Every intent-level operation (`register_and_discover`, `reap_dead_peers`, `publish_and_notify`, `send_and_wake`) has explicit partial-failure tests proving all-or-nothing pre-commit rejection and durable-first post-commit resilience under failing `WakeTransport`, degraded `MessageScrubber`, and failing `PeerSyncPort`.
- All 7 integration tests against real in-memory `SqliteMbxStore` + `FakeClock` + `FakeProcessProbe` + `MemoryBlobStore` + `AuditLog` run in ~1s with zero network I/O and zero sleeps except the 1s wait-timeout verification.
- Using closure predicates over `mbx_types::compile_globset` kept `mbx-broker` free of direct `globset` imports.

## What Was Harder Than Expected
- Making sure no synchronous `Mutex`/`RwLock` guard is ever held across an `.await` point (e.g., releasing `rate_windows`, `coalesce_last_ms`, `paused_reason`, and `recent_wakes` guards in tight lexical blocks before async store/wake calls).

## Learnings Affecting Later Batches
- `MbxBroker::spawn_maintenance` accepts a `tokio::sync::watch::Receiver<bool>`; `mbx-http::start_or_attach_hub` should bridge its `CancellationToken` to a `watch::Sender<bool>` on graceful shutdown so the background reaper exits cleanly before SQLite closes.
- `DebugSnapshot` is verified secret-free (`agent_token` and `token_hash` never appear) and gated strictly by `AtomicBool` (`mbx.debug.enabled`, default `false`).

## Spec / Architecture / Plan Changes
- None required; all Batch 4 contracts matched `libs/mbx-broker/spec.md` and `docs/tasks.json`.
