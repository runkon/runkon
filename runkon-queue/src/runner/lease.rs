//! The runner's own lease during a poll: a thread that renews it while the poll works, so a
//! slow host call doesn't outlive it, and the check before a run is recorded, started or
//! resumed.
//!
//! Every runner claims items as the same claimant, so a claim or place doesn't tell two
//! runners apart: only this lease does. A runner that lost it changes nothing more, and
//! gives nothing back, since the new runner goes on with the same claim and place.

use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use serde::de::DeserializeOwned;

use super::{with_causes, PollReport, Runner};
use crate::error::QueueError;
use crate::host::QueueHost;
use crate::item::ItemId;
use crate::item::StoredItem;
use crate::phase::PhaseName;
use crate::runner_store::{PoolHold, RunnerBeat, StartHold};
use crate::Fenced;

/// The most characters of a start hold's reason the runner stores. The list is in one row
/// and may name every item of a long queue.
const MAX_STORED_REASON: usize = 500;

/// `hold` as the runner store keeps it: a reason of more than [`MAX_STORED_REASON`]
/// characters is cut to that many, the last one being `…`.
fn stored_hold(hold: &StartHold) -> StartHold {
    let reason = match hold.reason.char_indices().nth(MAX_STORED_REASON) {
        None => hold.reason.clone(),
        Some(_) => {
            let kept = hold.reason.chars().take(MAX_STORED_REASON - 1);
            kept.chain(['…']).collect()
        }
    };
    StartHold {
        reason,
        ..hold.clone()
    }
}

/// The time during a poll: the `now` the poll was given, plus what has passed since. The
/// caller's clock needn't be the machine's, so the machine's time is never used by itself.
#[derive(Debug, Clone, Copy)]
pub(super) struct PollClock {
    now: DateTime<Utc>,
    wall: DateTime<Utc>,
    started: Instant,
}

impl PollClock {
    /// The clock of a poll at `now` that starts at this moment.
    pub(super) fn start(now: DateTime<Utc>) -> Self {
        Self {
            now,
            wall: Utc::now(),
            started: Instant::now(),
        }
    }

    /// The time now.
    pub(super) fn now(&self) -> DateTime<Utc> {
        let steady = Duration::from_std(self.started.elapsed()).unwrap_or(Duration::MAX);
        self.after(Utc::now() - self.wall, steady)
    }

    /// The time once `wall` has passed on the machine's clock and `steady` on its monotonic
    /// one. The longer counts: the monotonic clock may stand still while the machine sleeps,
    /// and the other one may be set back.
    fn after(&self, wall: Duration, steady: Duration) -> DateTime<Utc> {
        let passed = wall.max(steady).max(Duration::zero());
        self.now.checked_add_signed(passed).unwrap_or(self.now)
    }
}

/// How often a poll renews a runner lease of `lease`.
fn beat_interval(lease: Duration) -> std::time::Duration {
    (lease / 3)
        .to_std()
        .unwrap_or_default()
        .max(std::time::Duration::from_millis(1))
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Renew the runner's lease at `now`, with its admission holds and the items whose
    /// start the host holds. A stale beat marks the lease as lost, unless this runner released
    /// it itself. A request to drop the holds is reported by one beat only, so it is kept for
    /// the next poll to carry out.
    pub(super) fn beat(&self, now: DateTime<Utc>) -> Result<Fenced<RunnerBeat>, QueueError> {
        let (lease, holds, start_holds) = {
            let memory = self.memory();
            let holds: Vec<PoolHold> = match memory.drop_holds {
                true => Vec::new(),
                false => memory
                    .holds
                    .values()
                    .filter(|hold| hold.until.is_some_and(|until| until > now))
                    .cloned()
                    .collect(),
            };
            let mut start_holds: Vec<StartHold> =
                memory.start_holds.values().map(stored_hold).collect();
            // In one order at every beat, so a store can tell an unchanged list.
            start_holds.sort_by_key(|hold| hold.item);
            (memory.lease.clone(), holds, start_holds)
        };
        let beat = self.stores.runner.heartbeat(
            &lease,
            self.config.runner_lease,
            &holds,
            &start_holds,
            now,
        )?;
        let mut memory = self.memory();
        match &beat {
            Fenced::Applied(beat) => {
                memory.lease = beat.lease.clone();
                memory.drop_holds |= beat.drop_holds;
            }
            Fenced::Stale => {
                memory.lost |= !memory.released;
                memory.released = true;
            }
        }
        drop(memory);
        Ok(beat)
    }

    /// Check that this runner still holds its lease, and renew it. Called right before a run
    /// is recorded, started or resumed, and before a failed start is acted on. On an error
    /// the lease is lost, or the store couldn't say: the caller starts nothing, gives
    /// nothing back and returns the error.
    pub(super) fn check_lease(&self) -> Result<(), QueueError> {
        if self.lease_lost() {
            return Err(self.runner_held());
        }
        let now = self.memory().clock.now();
        match self.beat(now)? {
            Fenced::Applied(_) => Ok(()),
            Fenced::Stale => Err(self.runner_held()),
        }
    }

    /// [`check_lease`](Self::check_lease) after the host calls that start `item`'s `phase`.
    /// When it fails, the caller returns the lease's error, so the host's own error in
    /// `answer` is logged here.
    pub(super) fn check_lease_after<T>(
        &self,
        item: ItemId,
        phase: &PhaseName,
        answer: &Result<T, QueueError>,
    ) -> Result<(), QueueError> {
        let checked = self.check_lease();
        if let (Err(_), Err(e)) = (&checked, answer) {
            tracing::warn!(
                "runner: could not start item {item}'s phase {phase}, and the runner lease \
                 could not be confirmed: {}",
                with_causes(e)
            );
        }
        checked
    }

    /// Whether the runner is known to have no lease any more: another runner took it over, or
    /// [`shutdown`](Self::shutdown) released it. The rest of the poll is skipped then.
    pub(super) fn lease_lost(&self) -> bool {
        self.memory().released
    }

    /// The error of a runner whose lease another runner took over.
    fn runner_held(&self) -> QueueError {
        match self.stores.runner.runner() {
            Ok(Some(record)) => QueueError::RunnerHeld {
                runner: Box::new(record),
            },
            Ok(None) => QueueError::backend("the runner record vanished"),
            Err(e) => e,
        }
    }

    /// End a poll that found the lease gone: with an error when another runner took it over,
    /// or as a stop when this runner's own [`shutdown`](Self::shutdown) released it.
    pub(super) fn end_without_lease(
        &self,
        mut report: PollReport,
    ) -> Result<PollReport, QueueError> {
        if self.memory().lost {
            return Err(self.runner_held());
        }
        report.stop = true;
        Ok(report)
    }

    /// Do `work`, renewing the lease from another thread for as long as it takes.
    pub(super) fn keeping_lease(&self, work: impl FnOnce()) {
        let (working, ended) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            // Dropped once `work` returns or panics, which ends the thread at once.
            let _working = working;
            let spawned = std::thread::Builder::new()
                .name("runkon-queue-lease".into())
                .spawn_scoped(scope, move || self.keep_alive(&ended));
            if let Err(e) = spawned {
                tracing::warn!(
                    "runner {}: could not start the thread that renews its lease during a \
                     poll: {e}",
                    self.info.id
                );
            }
            work();
        });
    }

    /// Renew the lease at every [`beat_interval`] until the other side of `ended` is dropped
    /// or the lease is lost. A beat that fails is tried again at the next interval.
    fn keep_alive(&self, ended: &Receiver<()>) {
        let interval = beat_interval(self.config.runner_lease);
        while let Err(RecvTimeoutError::Timeout) = ended.recv_timeout(interval) {
            let now = self.memory().clock.now();
            match self.beat(now) {
                Ok(Fenced::Applied(_)) => {}
                Ok(Fenced::Stale) => {
                    tracing::warn!("runner {}: its lease is gone during a poll", self.info.id);
                    return;
                }
                Err(e) => tracing::warn!(
                    "runner {}: could not renew its lease during a poll: {}",
                    self.info.id,
                    with_causes(&e)
                ),
            }
        }
    }

    /// Cancel `run_id`, created for `item` by a start that then lost the lease, so it doesn't
    /// stay `pending` for good: no item names it. Left alone when the item does name it, since
    /// a host may give the new runner the same run. A failure is logged.
    pub(super) fn cancel_unrecorded(&self, item: &ItemId, run_id: &str, now: DateTime<Utc>) {
        let why = "the queue runner could not confirm its lease before it recorded the run";
        let cancelled = self.stores.queue.get(item).and_then(|stored| {
            if stored.as_ref().and_then(StoredItem::phase_run) == Some(run_id) {
                return Ok(false);
            }
            self.cancel_unstarted(run_id, why, now)
        });
        match cancelled {
            Ok(true) => tracing::warn!("runner: cancelled run {run_id} of item {item}: {why}"),
            Ok(false) => {}
            Err(e) => tracing::warn!(
                "runner: could not cancel run {run_id}, created for item {item} and never \
                 recorded: {}",
                with_causes(&e)
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::t0;

    #[test]
    fn the_poll_clock_goes_on_from_the_polls_own_time() {
        let clock = PollClock::start(t0());
        let seconds = Duration::seconds;
        for (wall, steady, passed) in [
            (5, 5, 5),
            // The machine slept: its monotonic clock may have stood still.
            (3600, 2, 3600),
            // Its wall clock was set back.
            (-3600, 2, 2),
            (-1, 0, 0),
        ] {
            assert_eq!(
                clock.after(seconds(wall), seconds(steady)),
                t0() + seconds(passed)
            );
        }
        assert!(clock.now() >= t0());
    }

    #[test]
    fn a_long_reason_is_shortened_by_characters() {
        let stored = |reason: &str| {
            let hold = StartHold {
                item: ItemId::new(),
                phase: "run".into(),
                reason: reason.into(),
            };
            let stored = stored_hold(&hold);
            assert_eq!((stored.item, &stored.phase), (hold.item, &hold.phase));
            stored.reason
        };
        assert_eq!(stored(""), "");
        let at_the_limit = "é".repeat(MAX_STORED_REASON);
        assert_eq!(stored(&at_the_limit), at_the_limit);
        let shortened = stored(&format!("{at_the_limit}é"));
        assert_eq!(shortened.chars().count(), MAX_STORED_REASON);
        let kept = "é".repeat(MAX_STORED_REASON - 1);
        assert_eq!(shortened, format!("{kept}…"));
    }

    #[test]
    fn the_lease_is_renewed_every_third_of_it() {
        let millis = std::time::Duration::from_millis;
        assert_eq!(beat_interval(Duration::seconds(60)), millis(20_000));
        assert_eq!(beat_interval(Duration::milliseconds(1)), millis(1));
        assert_eq!(beat_interval(Duration::seconds(-1)), millis(1));
    }
}
