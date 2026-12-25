# `mbx-clock` Specification

## Purpose

Provides a transport-free wall-clock and monotonic time abstraction so TTL expiry, heartbeat reaping, wake cooldowns, burst coalescing, and retention garbage collection are deterministic and testable without sleeps.

- **Kind:** New leaf library (Tier 0)
- **Internal dependencies:** None
- **Owned config keys:** None

---

## Public API

### `clock-trait` — Core Time Primitives

```rust
pub trait Clock: Send + Sync + 'static {
    /// Current UTC wall-clock timestamp.
    fn now_utc(&self) -> DateTime<Utc>;

    /// Current UTC wall-clock timestamp in Unix epoch milliseconds.
    fn now_epoch_ms(&self) -> i64 {
        self.now_utc().timestamp_millis()
    }

    /// Monotonically non-decreasing elapsed milliseconds since clock creation.
    fn monotonic_ms(&self) -> u64;
}
```

### `system-clock` — Production Clock

```rust
pub struct SystemClock { /* opaque */ }

impl SystemClock {
    pub fn new() -> Self;
    pub fn shared() -> Arc<dyn Clock>;
}
```

- `now_utc()` returns `chrono::Utc::now()`.
- `monotonic_ms()` measures `std::time::Instant::elapsed()` from construction (never moves backward even if wall clock jumps).

### `fake-clock` — Deterministic Test Clock

```rust
#[derive(Clone)]
pub struct FakeClock { /* Arc<Mutex<State>> */ }

impl FakeClock {
    pub fn new(start: DateTime<Utc>) -> Self;
    pub fn at_epoch_ms(ms: i64) -> Self;
    pub fn advance(&self, delta: std::time::Duration);
    pub fn set_utc(&self, ts: DateTime<Utc>);
    pub fn shared(&self) -> Arc<dyn Clock>;
}
```

---

## Contracts & Invariants

1. **Monotonicity:** `monotonic_ms()` MUST never decrease on either `SystemClock` or `FakeClock` (even if `FakeClock::set_utc` moves wall time backward).
2. **Thread safety:** Both implementations are `Send + Sync + 'static`; cloning `FakeClock` shares the same underlying mutable clock state across tasks.
3. **Zero sleep dependency:** Advancing `FakeClock` updates both `now_utc()` and `monotonic_ms()` atomically by `delta`.
