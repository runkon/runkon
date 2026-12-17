//! A clock that tests move by hand.

use std::sync::Mutex;

use chrono::{DateTime, Duration, TimeZone, Utc};

/// A fake clock for the `now` a test passes to a store: it starts at a fixed time far
/// from the real one and moves only when the test moves it, so lease expiry and written
/// times are exact.
#[derive(Debug)]
pub struct FakeClock {
    now: Mutex<DateTime<Utc>>,
}

impl FakeClock {
    /// A clock at 2031-01-01T00:00:00Z, a time no real clock in the tests will read.
    pub fn new() -> Self {
        Self::at(
            Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0)
                .single()
                .expect("2031-01-01T00:00:00Z is a valid, unambiguous UTC time"),
        )
    }

    /// A clock at `t`.
    pub fn at(t: DateTime<Utc>) -> Self {
        Self { now: Mutex::new(t) }
    }

    /// The clock's current time.
    pub fn now(&self) -> DateTime<Utc> {
        *self.now.lock().expect("fake clock mutex is not poisoned")
    }

    /// Move the clock forward by `secs` seconds (back, when negative); returns the new time.
    pub fn advance(&self, secs: i64) -> DateTime<Utc> {
        let mut now = self.now.lock().expect("fake clock mutex is not poisoned");
        *now += Duration::seconds(secs);
        *now
    }

    /// Set the clock to `t`.
    pub fn set(&self, t: DateTime<Utc>) {
        *self.now.lock().expect("fake clock mutex is not poisoned") = t;
    }
}

impl Default for FakeClock {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_at_a_fixed_time() {
        assert_eq!(
            FakeClock::new().now().to_rfc3339(),
            "2031-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn advance_and_set_move_the_clock() {
        let clock = FakeClock::new();
        let t0 = clock.now();
        assert_eq!(clock.advance(90), t0 + Duration::seconds(90));
        assert_eq!(clock.now(), t0 + Duration::seconds(90));
        assert_eq!(clock.advance(-30), t0 + Duration::seconds(60));
        clock.set(t0);
        assert_eq!(clock.now(), t0);
    }
}
