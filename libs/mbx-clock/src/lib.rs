use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};

/// Transport-free wall-clock and monotonic time abstraction.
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

/// Production clock backed by `Utc::now()` and `std::time::Instant`.
#[derive(Debug, Clone)]
pub struct SystemClock {
    origin: Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }

    pub fn shared() -> Arc<dyn Clock> {
        Arc::new(Self::new())
    }
}

impl Clock for SystemClock {
    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn monotonic_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

#[derive(Debug)]
struct FakeClockState {
    utc: DateTime<Utc>,
    monotonic_ms: u64,
}

/// Deterministic test clock sharing mutable state across clones and threads.
#[derive(Debug, Clone)]
pub struct FakeClock {
    state: Arc<Mutex<FakeClockState>>,
}

impl FakeClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            state: Arc::new(Mutex::new(FakeClockState {
                utc: start,
                monotonic_ms: 0,
            })),
        }
    }

    pub fn at_epoch_ms(ms: i64) -> Self {
        let ts = Utc
            .timestamp_millis_opt(ms)
            .single()
            .expect("valid Unix epoch milliseconds");
        Self::new(ts)
    }

    pub fn advance(&self, delta: Duration) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let chrono_delta = chrono::Duration::from_std(delta).unwrap_or(chrono::Duration::MAX);
        guard.utc += chrono_delta;
        let ms = u64::try_from(delta.as_millis()).unwrap_or(u64::MAX);
        guard.monotonic_ms = guard.monotonic_ms.saturating_add(ms);
    }

    /// Sets the wall-clock timestamp without ever moving `monotonic_ms` backward.
    pub fn set_utc(&self, ts: DateTime<Utc>) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.utc = ts;
    }

    pub fn shared(&self) -> Arc<dyn Clock> {
        Arc::new(self.clone())
    }
}

impl Clock for FakeClock {
    fn now_utc(&self) -> DateTime<Utc> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).utc
    }

    fn monotonic_ms(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .monotonic_ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_return_non_decreasing_monotonic_ms_when_system_clock_polled() {
        let clock = SystemClock::new();
        let a = clock.monotonic_ms();
        let b = clock.monotonic_ms();
        assert!(b >= a);
        assert!(clock.now_epoch_ms() > 1_500_000_000_000);
        let shared = SystemClock::shared();
        assert!(shared.now_epoch_ms() >= clock.now_epoch_ms() - 1_000);
    }

    #[test]
    fn should_advance_utc_and_monotonic_atomically_across_clones_when_fake_clock_advances() {
        let fake = FakeClock::at_epoch_ms(1_700_000_000_000);
        let shared = fake.shared();
        assert_eq!(shared.now_epoch_ms(), 1_700_000_000_000);
        assert_eq!(shared.monotonic_ms(), 0);

        fake.advance(Duration::from_millis(2_500));
        assert_eq!(shared.now_epoch_ms(), 1_700_000_002_500);
        assert_eq!(shared.monotonic_ms(), 2_500);
    }

    #[test]
    fn should_preserve_monotonic_ms_when_fake_clock_wall_time_jumps_backward() {
        let fake = FakeClock::at_epoch_ms(1_700_000_010_000);
        fake.advance(Duration::from_secs(5));
        assert_eq!(fake.monotonic_ms(), 5_000);

        let earlier = Utc.timestamp_millis_opt(1_600_000_000_000).unwrap();
        fake.set_utc(earlier);
        assert_eq!(fake.now_utc(), earlier);
        assert_eq!(fake.monotonic_ms(), 5_000);
    }
}
