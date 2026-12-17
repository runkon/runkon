//! The [`RunnerStore`] trait: the runner's own lease, its stop flag and the dead-run resume
//! counts, kept apart from [`QueueStore`](crate::QueueStore) so a host that uses only the
//! queue core needn't implement it.
//!
//! # Backend contract
//!
//! Every backend gives these guarantees, and `runkon_test_support::runner_store_conformance!`
//! checks them:
//!
//! - **One runner per store.** The store keeps at most one runner record. While it is
//!   live (not released and `lease_until >= now`), [`acquire_runner`](RunnerStore::acquire_runner)
//!   refuses every other caller with [`RunnerClaim::Held`], naming the live runner. A
//!   released record, or one whose lease ran out, is taken over.
//! - **Fencing.** A lease carries a `token` (a ULID the crate makes on every grant) and a
//!   `generation` (the previous record's plus one, or 1). [`heartbeat`](RunnerStore::heartbeat)
//!   and [`release_runner`](RunnerStore::release_runner) apply only while both match the
//!   record, and return [`Fenced::Stale`] otherwise, changing nothing.
//! - **Atomicity.** Each method is one atomic step, across processes for a database
//!   backend, so of two concurrent `acquire_runner`s exactly one is granted.
//! - **Caller time.** Every time comes from the caller's `now`, truncated to whole
//!   microseconds. A backend never reads its own clock.
//! - **Resume counts** are kept per run id until cleared, and survive a runner restart.

use chrono::{DateTime, Duration, Utc};
use runkon_pool::PoolKey;
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::wait::{RunnerState, UsageHold};
use crate::Fenced;

/// Who a runner is, as it asks for the lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerInfo {
    /// The runner's id: unique per runner process (a ULID, say).
    pub id: String,
    /// The host's label for it, for people (a machine name and a pid).
    pub label: String,
}

impl RunnerInfo {
    /// A runner with a fresh ULID id and `label`.
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            id: ulid::Ulid::new().to_string(),
            label: label.into(),
        }
    }
}

/// An admission hold the runner keeps on a pool that runs agents: no starts or resumes
/// in the pool until it lifts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolHold {
    /// The pool.
    pub pool: PoolKey,
    /// When the host said to ask again; `None` holds the pool for the current poll only.
    pub until: Option<DateTime<Utc>>,
    /// Why, in the host's words.
    pub reason: String,
}

impl PoolHold {
    /// The hold as a [`UsageHold`], for [`WaitFacts`](crate::WaitFacts).
    pub fn usage_hold(&self) -> UsageHold {
        UsageHold {
            until: self.until,
            reason: self.reason.clone(),
        }
    }
}

/// The runner's lease, as granted to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerLease {
    /// The runner's id.
    pub runner_id: String,
    /// A ULID made by the crate on every grant.
    pub token: String,
    /// The previous record's generation plus one, or 1.
    pub generation: u64,
    /// The lease holds up to and including this time.
    pub lease_until: DateTime<Utc>,
}

/// The runner record a store keeps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerRecord {
    /// The runner's id.
    pub runner_id: String,
    /// The host's label for it.
    pub label: String,
    /// The lease's generation.
    pub generation: u64,
    /// When it took the lease.
    pub started_at: DateTime<Utc>,
    /// Its last heartbeat (the grant counts as one).
    pub heartbeat_at: DateTime<Utc>,
    /// Its lease holds up to and including this time.
    pub lease_until: DateTime<Utc>,
    /// When it released the lease, if it did.
    pub stopped_at: Option<DateTime<Utc>>,
    /// Whether a stop was asked for and not yet seen through.
    pub stop_requested: bool,
    /// The admission holds it reported at its last heartbeat.
    pub holds: Vec<PoolHold>,
}

impl RunnerRecord {
    /// Whether the runner is live at `now`: not released, and its lease holds.
    pub fn is_live(&self, now: DateTime<Utc>) -> bool {
        self.stopped_at.is_none() && self.lease_until >= now
    }

    /// [`RunnerState::Running`] while live at `now`, else [`RunnerState::Stopped`], for
    /// [`WaitFacts`](crate::WaitFacts).
    pub fn state_at(&self, now: DateTime<Utc>) -> RunnerState {
        if self.is_live(now) {
            RunnerState::Running
        } else {
            RunnerState::Stopped
        }
    }
}

/// The fencing rule and state changes of the runner record, shared by the backends.
impl RunnerRecord {
    /// Whether `lease` still fences this record, whose token is `token`.
    pub(crate) fn is_leased_by(&self, token: &str, lease: &RunnerLease) -> bool {
        token == lease.token && self.generation == lease.generation && self.stopped_at.is_none()
    }

    /// Apply a heartbeat of `lease` at `now`, renewing it to `until`.
    pub(crate) fn beat(
        &mut self,
        lease: &RunnerLease,
        until: DateTime<Utc>,
        now: DateTime<Utc>,
        holds: &[PoolHold],
    ) -> RunnerBeat {
        self.lease_until = until;
        self.heartbeat_at = now;
        self.holds = holds.to_vec();
        RunnerBeat {
            lease: RunnerLease {
                lease_until: until,
                ..lease.clone()
            },
            stop_requested: self.stop_requested,
        }
    }

    /// Ask the runner to stop, when it is live at `now`. Returns whether it was.
    pub(crate) fn ask_stop(&mut self, now: DateTime<Utc>) -> bool {
        let live = self.is_live(now);
        self.stop_requested |= live;
        live
    }

    /// Give the lease up at `now`.
    pub(crate) fn release(&mut self, now: DateTime<Utc>) {
        self.stopped_at = Some(now);
        self.stop_requested = false;
        self.holds.clear();
    }
}

/// What [`acquire_runner`](RunnerStore::acquire_runner) did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunnerClaim {
    /// The caller is the runner now.
    Granted(RunnerLease),
    /// Another runner is live.
    Held(RunnerRecord),
}

/// A heartbeat applied: the renewed lease and whether a stop was asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerBeat {
    /// The lease, renewed.
    pub lease: RunnerLease,
    /// Whether someone asked the runner to stop ([`request_stop`](RunnerStore::request_stop)).
    pub stop_requested: bool,
}

/// The runner's lease, stop flag and dead-run resume counts. See the module's
/// [backend contract](crate::runner_store).
pub trait RunnerStore: Send + Sync {
    /// Become the runner, with a lease of `lease` from `now`.
    ///
    /// When a live runner holds the record (not released, `lease_until >= now`), returns
    /// [`RunnerClaim::Held`] with it and changes nothing, whoever asks. Otherwise it
    /// replaces the record: `info`'s id and label, a fresh ULID token, the next
    /// generation, `started_at = heartbeat_at = now`, `lease_until = now + lease`, no stop
    /// asked for and no holds.
    ///
    /// Errors: [`QueueError::InvalidLease`], changing nothing.
    fn acquire_runner(
        &self,
        info: &RunnerInfo,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<RunnerClaim, QueueError>;

    /// Renew `lease` to `now + ttl`, set `heartbeat_at = now` and store `holds`.
    ///
    /// Fenced and atomic: applies only while `lease`'s token and generation are the
    /// record's and it isn't released (a lease that ran out but wasn't taken over can still
    /// beat), returning the renewed lease and the stop flag; otherwise [`Fenced::Stale`],
    /// changing nothing.
    ///
    /// Errors: [`QueueError::InvalidLease`], changing nothing.
    fn heartbeat(
        &self,
        lease: &RunnerLease,
        ttl: Duration,
        holds: &[PoolHold],
        now: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError>;

    /// Ask the live runner to stop at its next poll (from any process). Returns whether a
    /// runner was live at `now` to ask; with none, nothing changes.
    fn request_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError>;

    /// Give the lease up at `now`: the record is kept, marked stopped (`stopped_at`), with
    /// its stop flag and holds cleared, so another runner may start at once.
    ///
    /// Fenced as [`heartbeat`](Self::heartbeat); a second call is [`Fenced::Stale`].
    fn release_runner(
        &self,
        lease: &RunnerLease,
        now: DateTime<Utc>,
    ) -> Result<Fenced<()>, QueueError>;

    /// The runner record, if a runner ever started. Reads only;
    /// [`RunnerRecord::is_live`] says whether it is live.
    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError>;

    /// How many times the runner resumed `run_id` after its engine died (0 when never).
    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError>;

    /// Count one more resume of `run_id` at `now`, and return the new count.
    fn record_resume(&self, run_id: &str, now: DateTime<Utc>) -> Result<u32, QueueError>;

    /// Forget `run_id`'s resume count (its run ended). Returns whether it had one.
    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError>;
}

/// The runner record [`acquire_runner`](RunnerStore::acquire_runner) writes over
/// `previous`, with its token, or `Err` with `previous` while it is live: for the backends,
/// which apply it inside their atomic step.
pub(crate) fn acquire_runner_on(
    previous: Option<&RunnerRecord>,
    info: &RunnerInfo,
    lease: Duration,
    now: DateTime<Utc>,
) -> Result<Result<(RunnerRecord, String), RunnerRecord>, QueueError> {
    let now = crate::item::truncate(now);
    let until = crate::claim::lease_until(now, lease)?;
    if let Some(previous) = previous.filter(|p| p.is_live(now)) {
        return Ok(Err(previous.clone()));
    }
    let record = RunnerRecord {
        runner_id: info.id.clone(),
        label: info.label.clone(),
        generation: previous.map_or(0, |p| p.generation) + 1,
        started_at: now,
        heartbeat_at: now,
        lease_until: until,
        stopped_at: None,
        stop_requested: false,
        holds: Vec::new(),
    };
    Ok(Ok((record, ulid::Ulid::new().to_string())))
}

impl RunnerLease {
    /// The lease a record grants with `token`.
    pub(crate) fn of(record: &RunnerRecord, token: impl Into<String>) -> Self {
        Self {
            runner_id: record.runner_id.clone(),
            token: token.into(),
            generation: record.generation,
            lease_until: record.lease_until,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::t0;

    fn info(id: &str) -> RunnerInfo {
        RunnerInfo {
            id: id.into(),
            label: format!("host {id}"),
        }
    }

    #[test]
    fn a_live_record_is_held_and_an_expired_one_taken_over() {
        let lease = Duration::seconds(60);
        let (first, token) = acquire_runner_on(None, &info("a"), lease, t0())
            .unwrap()
            .unwrap();
        assert_eq!(first.generation, 1);
        assert!(!token.is_empty());
        assert_eq!(first.lease_until, t0() + lease);

        let held = acquire_runner_on(Some(&first), &info("b"), lease, t0() + lease).unwrap();
        assert_eq!(held, Err(first.clone()), "live at exactly lease_until");

        let later = t0() + lease + Duration::microseconds(1);
        let (second, _) = acquire_runner_on(Some(&first), &info("b"), lease, later)
            .unwrap()
            .unwrap();
        assert_eq!(second.generation, 2);
        assert_eq!(second.runner_id, "b");
    }

    #[test]
    fn a_released_record_is_not_live() {
        let (mut record, _) = acquire_runner_on(None, &info("a"), Duration::seconds(60), t0())
            .unwrap()
            .unwrap();
        assert_eq!(record.state_at(t0()), RunnerState::Running);
        record.stopped_at = Some(t0());
        assert!(!record.is_live(t0()));
        assert_eq!(record.state_at(t0()), RunnerState::Stopped);
        assert!(
            acquire_runner_on(Some(&record), &info("b"), Duration::seconds(1), t0())
                .unwrap()
                .is_ok()
        );
    }

    #[test]
    fn an_invalid_lease_is_refused() {
        assert!(matches!(
            acquire_runner_on(None, &info("a"), Duration::zero(), t0()),
            Err(QueueError::InvalidLease(_))
        ));
    }
}
