//! A stored wake-up signal: a counter that goes up with each event that can let something
//! start, so a process waiting for such an event (the queue runner) can wake at once
//! instead of at its next poll.
//!
//! Each database has one counter, in the one-row table `runkon_wake` (`sqlite` feature:
//! `create_wake_table`, `raise_wake` and `SqliteWakeSignal`). The bundled stores raise it in the same
//! transaction as the event, and only when the event changed a row, so a reader that sees
//! the new count also sees the change. In memory, a [`WakeCounter`] shared by the stores
//! plays the same part.
//!
//! The pool stores raise it when a place is released or reaped and when a pool's size is
//! set or reset. runkon-queue's and runkon-flow's stores raise it for their own events.
//!
//! A reader takes a [`WakeMark`] of the counts before it looks at the state, then waits
//! with [`WakeWatch::wait`] until a count differs from the mark: an event after the mark is
//! never missed, and any number of events give one wake-up.
//!
//! ```
//! use std::sync::Arc;
//! use std::time::{Duration, Instant};
//! use runkon_pool::{WakeCounter, WakeWatch, Woke};
//!
//! let counter = Arc::new(WakeCounter::new());
//! let mut watch = WakeWatch::new();
//! watch.add(counter.clone());
//!
//! let mark = watch.mark();
//! counter.raise();
//! let woke = watch.wait(
//!     &mark,
//!     Instant::now() + Duration::from_secs(60),
//!     Duration::from_millis(10),
//!     || false,
//!     |_| {},
//! );
//! assert_eq!(woke, Woke::Signal);
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::PoolError;

/// The longest a [`WakeWatch::wait`] sleeps before it asks its `stop` again.
const STOP_SLICE: Duration = Duration::from_millis(50);

/// A counter that goes up with each event that can let something start. Reading it never
/// writes.
pub trait WakeSignal: Send + Sync {
    /// The current count. A store whose database has no counter answers `Ok(0)`.
    fn wake_count(&self) -> Result<u64, PoolError>;
}

/// An in-memory wake counter, for the in-memory stores: give the same `Arc` to each
/// store's `with_wake` and to the reader.
#[derive(Debug, Default)]
pub struct WakeCounter(AtomicU64);

impl WakeCounter {
    /// A counter at 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// Raise the counter by one.
    pub fn raise(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl WakeSignal for WakeCounter {
    fn wake_count(&self) -> Result<u64, PoolError> {
        Ok(self.0.load(Ordering::SeqCst))
    }
}

/// The shortest time between two reads of the signals in a [`WakeWatch::wait`], so a zero
/// `check_every` doesn't become a busy loop.
const MIN_CHECK_EVERY: Duration = Duration::from_millis(10);

/// Raise `counter` when there is one, for a store whose counter is optional.
pub fn raise(counter: Option<&Arc<WakeCounter>>) {
    if let Some(counter) = counter {
        counter.raise();
    }
}

/// The counts of a [`WakeWatch`]'s signals at one moment, in the order they were added;
/// `None` where a read failed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WakeMark {
    counts: Vec<Option<u64>>,
}

impl WakeMark {
    /// The counts, in the order the signals were added; `None` where a read failed.
    pub fn counts(&self) -> &[Option<u64>] {
        &self.counts
    }
}

/// How a [`WakeWatch::wait`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Woke {
    /// A signal's count differs from the mark.
    Signal,
    /// The deadline passed with no change.
    Deadline,
    /// `stop` answered `true`.
    Stopped,
}

/// A list of wake signals (usually one per database) read together.
#[derive(Clone, Default)]
pub struct WakeWatch {
    signals: Vec<Arc<dyn WakeSignal>>,
}

impl std::fmt::Debug for WakeWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WakeWatch")
            .field("signals", &self.signals.len())
            .finish()
    }
}

impl WakeWatch {
    /// A watch with no signals.
    pub fn new() -> Self {
        Self::default()
    }

    /// Watch `signal` too.
    pub fn add(&mut self, signal: Arc<dyn WakeSignal>) {
        self.signals.push(signal);
    }

    /// Whether the watch has no signals, so nothing can wake a wait before its deadline.
    pub fn is_empty(&self) -> bool {
        self.signals.is_empty()
    }

    /// The signals' counts now. A read that fails is `None` in the mark, so the first
    /// successful read of that signal afterwards counts as a change.
    pub fn mark(&self) -> WakeMark {
        WakeMark {
            counts: self.signals.iter().map(|s| s.wake_count().ok()).collect(),
        }
    }

    /// Whether a signal's count differs from `since`. A signal whose count `since` lacks
    /// (its read failed then) counts as changed once it can be read, since an event may
    /// have come in between. When no signal changed and a read failed, the first failure
    /// is returned.
    pub fn changed_since(&self, since: &WakeMark) -> Result<bool, PoolError> {
        let mut failed = None;
        for (i, signal) in self.signals.iter().enumerate() {
            match signal.wake_count() {
                Ok(count) => {
                    if since.counts.get(i).copied().flatten() != Some(count) {
                        return Ok(true);
                    }
                }
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(false),
        }
    }

    /// Wait until a signal's count differs from `since`, `deadline` passes or `stop`
    /// answers `true`, whichever comes first. The signals are read at once and then every
    /// `check_every` (at least every 10 ms apart, however small it is); `stop` is asked at
    /// least every 50 ms. A failed read is passed to
    /// `on_error` and counts as no change, so the wait goes on to its deadline.
    pub fn wait(
        &self,
        since: &WakeMark,
        deadline: Instant,
        check_every: Duration,
        stop: impl Fn() -> bool,
        mut on_error: impl FnMut(PoolError),
    ) -> Woke {
        let check_every = check_every.max(MIN_CHECK_EVERY);
        let mut next_check = Instant::now();
        loop {
            if stop() {
                return Woke::Stopped;
            }
            let now = Instant::now();
            if !self.is_empty() && now >= next_check {
                match self.changed_since(since) {
                    Ok(true) => return Woke::Signal,
                    Ok(false) => {}
                    Err(e) => on_error(e),
                }
                next_check = now + check_every;
            }
            if now >= deadline {
                return Woke::Deadline;
            }
            let mut until = deadline.min(now + STOP_SLICE);
            if !self.is_empty() {
                until = until.min(next_check);
            }
            std::thread::sleep(until.saturating_duration_since(now));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    struct Failing;

    impl WakeSignal for Failing {
        fn wake_count(&self) -> Result<u64, PoolError> {
            Err(PoolError::backend("no database"))
        }
    }

    /// Fails its first read, then answers 0; counts its reads.
    #[derive(Default)]
    struct FailsOnce(AtomicU64);

    impl WakeSignal for FailsOnce {
        fn wake_count(&self) -> Result<u64, PoolError> {
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => Err(PoolError::backend("busy")),
                _ => Ok(0),
            }
        }
    }

    #[test]
    fn a_read_that_failed_at_the_mark_counts_as_changed_once_it_works() {
        let watch = watch_of(vec![Arc::new(FailsOnce::default()) as Arc<dyn WakeSignal>]);
        let mark = watch.mark();
        assert_eq!(mark.counts(), &[None]);
        assert!(watch.changed_since(&mark).unwrap());
        assert!(!watch.changed_since(&watch.mark()).unwrap());
    }

    #[test]
    fn a_zero_check_interval_does_not_busy_loop() {
        let signal = Arc::new(FailsOnce::default());
        let watch = watch_of(vec![signal.clone() as Arc<dyn WakeSignal>]);
        let mark = WakeMark {
            counts: vec![Some(0)],
        };
        let started = Instant::now();
        let woke = watch.wait(
            &mark,
            started + Duration::from_millis(100),
            Duration::ZERO,
            || false,
            |_| {},
        );
        assert_eq!(woke, Woke::Deadline);
        let most = started.elapsed().as_millis() / MIN_CHECK_EVERY.as_millis() + 1;
        assert!(u128::from(signal.0.load(Ordering::SeqCst)) <= most);
    }

    fn watch_of(signals: Vec<Arc<dyn WakeSignal>>) -> WakeWatch {
        let mut watch = WakeWatch::new();
        for s in signals {
            watch.add(s);
        }
        watch
    }

    #[test]
    fn a_counter_starts_at_zero_and_goes_up() {
        let c = WakeCounter::new();
        assert_eq!(c.wake_count().unwrap(), 0);
        c.raise();
        c.raise();
        assert_eq!(c.wake_count().unwrap(), 2);
    }

    #[test]
    fn changed_since_sees_a_raise_after_the_mark() {
        let c = Arc::new(WakeCounter::new());
        let watch = watch_of(vec![c.clone() as Arc<dyn WakeSignal>]);
        let mark = watch.mark();
        assert!(!watch.changed_since(&mark).unwrap());
        c.raise();
        assert!(watch.changed_since(&mark).unwrap());
        assert!(!watch.changed_since(&watch.mark()).unwrap());
    }

    #[test]
    fn a_failed_read_is_no_change_and_is_returned() {
        let c = Arc::new(WakeCounter::new());
        let watch = watch_of(vec![Arc::new(Failing) as Arc<dyn WakeSignal>, c.clone()]);
        let mark = watch.mark();
        assert_eq!(mark.counts(), &[None, Some(0)]);
        assert!(watch.changed_since(&mark).is_err());
        // A change in another signal still wins.
        c.raise();
        assert!(watch.changed_since(&mark).unwrap());
    }

    #[test]
    fn wait_returns_signal_on_a_raise() {
        let c = Arc::new(WakeCounter::new());
        let watch = watch_of(vec![c.clone() as Arc<dyn WakeSignal>]);
        let mark = watch.mark();
        let raiser = {
            let c = c.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                c.raise();
            })
        };
        let started = Instant::now();
        let woke = watch.wait(
            &mark,
            started + Duration::from_secs(30),
            Duration::from_millis(5),
            || false,
            |_| {},
        );
        raiser.join().unwrap();
        assert_eq!(woke, Woke::Signal);
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn wait_returns_deadline_with_no_raise() {
        let watch = watch_of(vec![Arc::new(WakeCounter::new()) as Arc<dyn WakeSignal>]);
        let mark = watch.mark();
        let deadline = Instant::now() + Duration::from_millis(40);
        let woke = watch.wait(&mark, deadline, Duration::from_millis(5), || false, |_| {});
        assert_eq!(woke, Woke::Deadline);
        assert!(Instant::now() >= deadline);
    }

    #[test]
    fn wait_with_no_signals_waits_for_the_deadline() {
        let watch = WakeWatch::new();
        let deadline = Instant::now() + Duration::from_millis(40);
        let woke = watch.wait(
            &watch.mark(),
            deadline,
            Duration::from_millis(5),
            || false,
            |_| {},
        );
        assert_eq!(woke, Woke::Deadline);
    }

    #[test]
    fn wait_returns_stopped_when_asked() {
        let watch = watch_of(vec![Arc::new(WakeCounter::new()) as Arc<dyn WakeSignal>]);
        let stop = Arc::new(AtomicBool::new(false));
        let stopper = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                stop.store(true, Ordering::SeqCst);
            })
        };
        let started = Instant::now();
        let woke = watch.wait(
            &watch.mark(),
            started + Duration::from_secs(30),
            Duration::from_secs(1),
            || stop.load(Ordering::SeqCst),
            |_| {},
        );
        stopper.join().unwrap();
        assert_eq!(woke, Woke::Stopped);
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn wait_passes_a_failed_read_on_and_goes_on() {
        let watch = watch_of(vec![Arc::new(Failing) as Arc<dyn WakeSignal>]);
        let mut errors = 0;
        let woke = watch.wait(
            &watch.mark(),
            Instant::now() + Duration::from_millis(30),
            Duration::from_millis(5),
            || false,
            |_| errors += 1,
        );
        assert_eq!(woke, Woke::Deadline);
        assert!(errors >= 1);
    }
}
