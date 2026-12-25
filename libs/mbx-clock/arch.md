# `mbx-clock` Architecture

## Internal Structure

Single module (`src/lib.rs`) defining `Clock`, `SystemClock`, and `FakeClock`:
- `SystemClock` holds an origin `std::time::Instant` captured in `new()`.
- `FakeClock` wraps `Arc<std::sync::Mutex<FakeState>>` containing `(wall_utc: DateTime<Utc>, mono_ms: u64)`. Lock poisoning recovers via `unwrap_or_else(|e| e.into_inner())` so a panicked test thread does not cascade panics across observers.

## Tradeoffs

- `FakeClock` is compiled unconditionally (not behind `#[cfg(test)]`) so integration tests in downstream crates (`mbx-store-sqlite`, `mbx-wake`, `mbx-broker`, `services/mbx`) can construct deterministic clocks without Cargo feature flags.
- `chrono::DateTime<Utc>` is chosen as the wall-clock currency to match `mbx-types`, `mbx-audit`, `mbx-blobs`, and `sqlx` `chrono` support.
