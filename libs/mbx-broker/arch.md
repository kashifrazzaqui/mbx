# `mbx-broker` Architecture

## Internal Structure

- `src/lib.rs` — `MbxBroker`, `MbxBrokerDeps`, `MbxBackend` & `MbxAdminBackend` impls, `spawn_maintenance`.
- `src/auth.rs` — `authenticate_agent`, `NodeKeypairSigner` (`PayloadSigner` adapter), `_mbx` `PiggybackMeta` builder.
- `src/presence.rs` — `register_and_discover`, `advertise_agent`, `discover_peers`, `unregister_agent`, `reap_dead_peers`.
- `src/pubsub.rs` — `subscribe`, `unsubscribe`, `publish_and_notify`, in-memory sliding-window `RateLimiter` and `BurstCoalescer` keyed by `subscription_id` using `Clock::monotonic_ms()`.
- `src/messaging.rs` — `send_and_wake`, `read_inbox`, `read_thread`, `list_threads`, `ack`, loop-guard logic, wake prompt formatter.
- `src/wait.rs` — `wait_for_events` bounded select loop over `broadcast::Receiver<LiveEvent>` with `Lagged` store resync.
- `src/admin.rs` — `MbxAdminBackend` implementation, bounded `VecDeque<WakeOutcome>` (cap 64) for `debug_snapshot`.

## Concurrency & Lock Discipline

- `paused: RwLock<Option<String>>`, `debug_enabled: AtomicBool`, `rate_limiter: Mutex<...>`, `coalescer: Mutex<...>`, and `recent_wakes: Mutex<VecDeque<WakeOutcome>>` are strictly synchronous `std::sync` locks acquired for nanoseconds and dropped before any `.await`.
- `live_tx: tokio::sync::broadcast::Sender<LiveEvent>` uses a bounded channel (capacity `512`) so slow SSE/MCP/wait consumers never cause unbounded heap growth.
- `spawn_maintenance` accepts a standard `tokio::sync::watch::Receiver<bool>` shutdown signal (keeping `mbx-broker` free of `tokio-util` and `futures`).

## Tradeoffs

- **In-memory rate limiting & coalescing:** Tracking per-subscription `max_rate_per_min` and `coalesce_window_ms` in memory via `Clock::monotonic_ms()` keeps `publish_and_notify` fast and immune to wall-clock adjustments while SQLite holds durable deliveries.
- **Sequential vs concurrent recipient wakes:** `send_and_wake` dispatches recipient wakes concurrently via `tokio::task::JoinSet` (bounded by `max_recipients <= 10` and `request_timeout_ms <= 3000ms`), so one slow peer cannot delay waking other recipients.
