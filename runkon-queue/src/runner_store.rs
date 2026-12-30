//! The [`RunnerStore`] trait: the runner's own lease, its stop flag and what it knows of dead
//! runs (their resume counts and gate deaths), kept apart from
//! [`QueueStore`](crate::QueueStore) so a host that uses only the queue core needn't
//! implement it.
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
//! - **A stop is delivered once seen.** The first heartbeat that reports a stop records it as
//!   delivered ([`RunnerRecord::stop_delivered`]), in the same atomic step.
//!   [`cancel_stop`](RunnerStore::cancel_stop) withdraws a stop only before that, so a
//!   caller is never told it withdrew a stop the runner acts on.
//! - **Dropped holds.** After [`drop_holds`](RunnerStore::drop_holds), the runner's next
//!   heartbeat stores no holds, whatever it was passed, and reports the request
//!   ([`RunnerBeat::drop_holds`]) once. Neither a stop nor this request outlives the runner
//!   it was made to.
//! - **Start holds** ([`RunnerRecord::start_holds`]) are stored as the last heartbeat that
//!   applied reported them, in its order, also when it stores no pool holds because of
//!   `drop_holds`. Release and takeover clear them. The list can be long and seldom changes,
//!   so a database backend should write it only when it differs from the stored one, which it
//!   compares inside the same atomic step.
//! - **Caller time.** Every time comes from the caller's `now`, truncated to whole
//!   microseconds. A backend never reads its own clock.
//! - **Resume counts** are kept per run id until cleared, and survive a runner restart.
//! - **Gate deaths** ([`GateDeath`]) are kept per run id the same way, apart from the count:
//!   [`set_gate_death`](RunnerStore::set_gate_death) never changes the count, while
//!   [`record_resume`](RunnerStore::record_resume) and
//!   [`clear_resumes`](RunnerStore::clear_resumes) also clear the gate death, in the same
//!   atomic step.
//! - **The pause** ([`set_paused`](RunnerStore::set_paused)) is kept apart from the runner
//!   record's lease: it can be set and cleared with no runner record, survives
//!   [`acquire_runner`](RunnerStore::acquire_runner) and
//!   [`release_runner`](RunnerStore::release_runner), and is left alone by
//!   [`request_stop`](RunnerStore::request_stop). Every [`RunnerRecord`] a backend returns
//!   carries it, and a [`RunnerBeat`] carries it while it is active.
//! - **The hold log** ([`hold_log`](RunnerStore::hold_log)), in a store that
//!   [keeps one](RunnerStore::records_hold_log): a heartbeat that stores a hold on a pool
//!   that had none opens an entry from its `now`, with the hold's reason, and one that stores
//!   no hold on a pool that had one closes the pool's open entry at its `now`, in the
//!   heartbeat's atomic step. A pool still held keeps its entry, also when the reason
//!   changed. A heartbeat after [`drop_holds`](RunnerStore::drop_holds) stores no holds, so
//!   it closes every entry; so do [`release_runner`](RunnerStore::release_runner) and a
//!   takeover in [`acquire_runner`](RunnerStore::acquire_runner), at their `now`.

use chrono::{DateTime, Duration, Utc};
use runkon_pool::PoolKey;
use serde::{Deserialize, Serialize};

use crate::error::QueueError;
use crate::item::ItemId;
use crate::phase::{PhaseDef, PhaseName};
use crate::wait::{RunnerState, UsageHold};
use crate::Fenced;

/// Who a runner is, as it asks for the lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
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
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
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

/// A stretch of time the runner held a pool ([`PoolHold`]), as the hold log keeps it: from
/// the heartbeat that first stored the hold to the one that stopped storing it. Read with
/// [`RunnerStore::hold_log`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct HoldLogEntry {
    /// The entry's id, a ULID the store makes.
    pub id: String,
    /// The pool held.
    pub pool: PoolKey,
    /// Why, in the host's words, as of the heartbeat that opened the entry.
    pub reason: String,
    /// When the hold began: the `now` of the heartbeat that first stored it.
    pub since: DateTime<Utc>,
    /// When it ended, or `None` while it lasts.
    pub ended_at: Option<DateTime<Utc>>,
}

impl HoldLogEntry {
    /// Whether the entry overlaps `[since, until)`: it began before `until`, and it lasts
    /// or ended after `since`.
    pub fn overlaps(&self, since: DateTime<Utc>, until: DateTime<Utc>) -> bool {
        self.since < until && self.ended_at.is_none_or(|ended| ended > since)
    }
}

/// How the hold log changes when the stored holds go from `before` to `after`: the holds
/// whose pool entered (each pool once, its first hold), and the pools that left. A pool in
/// both keeps its entry, whatever its reason.
fn hold_log_change<'a>(
    before: &[PoolHold],
    after: &'a [PoolHold],
) -> (Vec<&'a PoolHold>, Vec<PoolKey>) {
    let mut opened: Vec<&PoolHold> = Vec::new();
    for hold in after {
        let was_held = before.iter().any(|b| b.pool == hold.pool);
        if !was_held && !opened.iter().any(|o| o.pool == hold.pool) {
            opened.push(hold);
        }
    }
    let mut closed: Vec<PoolKey> = Vec::new();
    for hold in before {
        if !after.iter().any(|a| a.pool == hold.pool) && !closed.contains(&hold.pool) {
            closed.push(hold.pool.clone());
        }
    }
    (opened, closed)
}

/// What a write does to the hold log: the pools whose open entries it closes, and the
/// holds it opens an entry for.
#[derive(Debug, PartialEq)]
pub(crate) struct HoldLogPlan<'a> {
    /// Pools that left: close their open entries.
    pub close: Vec<PoolKey>,
    /// Pools that entered and have no open entry: open one entry for each.
    pub open: Vec<&'a PoolHold>,
}

/// The hold log's write rule, one decision for every backend: when the stored holds go
/// from `before` to `after`, close the open entry of each pool that left, and open an
/// entry for each pool that entered unless it already has an open one (`open_pools` are
/// the pools with an open entry now). A backend only applies the plan.
pub(crate) fn hold_log_plan<'a>(
    before: &[PoolHold],
    after: &'a [PoolHold],
    open_pools: &[PoolKey],
) -> HoldLogPlan<'a> {
    let (opened, close) = hold_log_change(before, after);
    let open = opened
        .into_iter()
        .filter(|hold| !open_pools.contains(&hold.pool))
        .collect();
    HoldLogPlan { close, open }
}

/// One item whose start the host holds ([`QueueHost::may_start`](crate::QueueHost::may_start),
/// or a failed [`QueueHost::pool`](crate::QueueHost::pool) or
/// [`QueueHost::fingerprint`](crate::QueueHost::fingerprint)), as of the runner's last
/// poll. See [`Runner::start_holds`](crate::Runner::start_holds), and
/// [`RunnerRecord::start_holds_at`] for another process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct StartHold {
    /// The item.
    pub item: ItemId,
    /// The phase it waits to start.
    pub phase: PhaseName,
    /// Why, in the host's words, or the text of the error: from `pool`, `may_start` or
    /// `fingerprint`, or from the store when it couldn't read a remembered result.
    pub reason: String,
}

/// What may still go on while the runner is paused. Two separate permissions: whether
/// suspended runs that already started go on ([`started_runs`](Self::started_runs)), and
/// whether finishing phases may start ([`finish_phases`](Self::finish_phases)).
///
/// A client must accept a value it doesn't know.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PauseAllow {
    /// Nothing new starts, and no suspended run is granted a place.
    #[default]
    Nothing,
    /// Phases marked [`finishing`](PhaseDef::finishing()) (a host's merge) may still start,
    /// and their suspended runs may still be granted a place, so approved work drains.
    FinishPhases,
    /// Suspended runs that already started, in the queue or outside it, may still be granted
    /// places and resume, so what is running goes on to its end. No phase starts, finishing
    /// ones included.
    StartedRuns,
    /// Both: started runs go on, and [`finishing`](PhaseDef::finishing()) phases may start.
    StartedRunsAndFinishPhases,
}

impl PauseAllow {
    /// Whether suspended runs that already started may be granted places and resume.
    pub fn started_runs(self) -> bool {
        match self {
            Self::StartedRuns | Self::StartedRunsAndFinishPhases => true,
            Self::Nothing | Self::FinishPhases => false,
        }
    }

    /// Whether [`finishing`](PhaseDef::finishing()) phases may start.
    pub fn finish_phases(self) -> bool {
        match self {
            Self::FinishPhases | Self::StartedRunsAndFinishPhases => true,
            Self::Nothing | Self::StartedRuns => false,
        }
    }
}

/// A pause of the runner: it keeps the queue's books (records ended runs, moves items on,
/// renews and reaps, resumes dead runs) but starts nothing new, except what
/// [`allow`](Self::allow) permits. Set with [`RunnerStore::set_paused`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct Pause {
    /// Why, in the host's words.
    pub reason: String,
    /// When it was set.
    pub since: DateTime<Utc>,
    /// When it lifts by itself; `None` holds until cleared.
    #[serde(default)]
    pub until: Option<DateTime<Utc>>,
    /// What may still go on.
    #[serde(default)]
    pub allow: PauseAllow,
}

impl Pause {
    /// A pause from `since` until cleared, allowing nothing.
    pub fn new(reason: impl Into<String>, since: DateTime<Utc>) -> Self {
        Self {
            reason: reason.into(),
            since,
            until: None,
            allow: PauseAllow::Nothing,
        }
    }

    /// The pause, lifting by itself at `until`.
    pub fn until(mut self, until: DateTime<Utc>) -> Self {
        self.until = Some(until);
        self
    }

    /// The pause, allowing `allow`.
    pub fn allowing(mut self, allow: PauseAllow) -> Self {
        self.allow = allow;
        self
    }

    /// Whether the pause holds at `now`: it has no `until`, or `until` is later. A pause
    /// whose `until` passed counts as cleared everywhere.
    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        self.until.is_none_or(|until| until > now)
    }

    /// Whether the pause holds back a start of the phase `def`: always, except a
    /// [finishing](PhaseDef::finishing()) phase when [`allow`](Self::allow) permits
    /// [finishing phases](PauseAllow::finish_phases). For a run that already started, ask
    /// [`holds_run`](Self::holds_run).
    pub fn holds(&self, def: &PhaseDef) -> bool {
        !(self.allow.finish_phases() && def.finishing)
    }

    /// Whether the pause holds back a place for, and the resume of, a suspended run of the
    /// phase `def`, or of no queue item (`None`). Never when [`allow`](Self::allow) permits
    /// [started runs](PauseAllow::started_runs); otherwise as [`holds`](Self::holds), and
    /// always for a run outside the queue.
    pub fn holds_run(&self, def: Option<&PhaseDef>) -> bool {
        !self.allow.started_runs() && def.is_none_or(|def| self.holds(def))
    }

    /// What [`set_paused`](RunnerStore::set_paused) stores when asked for `paused` at
    /// `now`: the pause truncated and checked. Errors: as [`check`](Self::check).
    pub(crate) fn prepare(
        paused: Option<Self>,
        now: DateTime<Utc>,
    ) -> Result<Option<Self>, QueueError> {
        let paused = paused.map(Self::truncated);
        if let Some(pause) = &paused {
            pause.check(crate::item::truncate(now))?;
        }
        Ok(paused)
    }

    /// The pause with its times truncated to whole microseconds, as a store keeps them.
    pub(crate) fn truncated(mut self) -> Self {
        self.since = crate::item::truncate(self.since);
        self.until = self.until.map(crate::item::truncate);
        self
    }

    /// Check a pause [`set_paused`](RunnerStore::set_paused) is asked to store at `now`: the
    /// check `set_paused` runs, for a caller that checks before it writes. A store checks the
    /// pause with its times, and `now`, in whole microseconds.
    ///
    /// Errors: [`QueueError::InvalidPause`] for an empty reason or an `until` not after
    /// `now`.
    pub fn check(&self, now: DateTime<Utc>) -> Result<(), QueueError> {
        if self.reason.trim().is_empty() {
            return Err(QueueError::InvalidPause("the reason is empty".into()));
        }
        if let Some(until) = self.until.filter(|until| *until <= now) {
            return Err(QueueError::InvalidPause(format!(
                "until {until} is not after now ({now})"
            )));
        }
        Ok(())
    }
}

/// The runner's lease, as granted to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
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

runkon_pool::__schema_twin! {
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
        /// Whether a heartbeat told the runner of that stop, so it acts on it and
        /// [`RunnerStore::cancel_stop`] can't withdraw it.
        #[serde(default)]
        pub stop_delivered: bool,
        /// The admission holds it reported at its last heartbeat.
        pub holds: Vec<PoolHold>,
        /// Whether the runner was asked to drop its holds ([`RunnerStore::drop_holds`]) and
        /// hasn't beaten since.
        #[serde(default)]
        pub drop_holds_requested: bool,
        /// The items whose start the host held, as reported at its last heartbeat. Read them
        /// with [`start_holds_at`](Self::start_holds_at), which leaves out those of a runner
        /// that is no longer live. Empty in a record stored before this field existed.
        #[serde(default)]
        pub start_holds: Vec<StartHold>,
        /// The pause stored ([`RunnerStore::set_paused`]), kept apart from the lease: it
        /// survives a restart. It may have run out; [`pause_at`](Self::pause_at) says whether
        /// it holds.
        #[serde(default)]
        pub paused: Option<Pause>,
    }
}

impl RunnerRecord {
    /// The pause, when it holds at `now`.
    pub fn pause_at(&self, now: DateTime<Utc>) -> Option<&Pause> {
        self.paused.as_ref().filter(|p| p.is_active(now))
    }

    /// The items whose start the host holds, with the reasons, when the runner is live at
    /// `now`; none otherwise. A runner that crashed leaves its list in the record until
    /// another takes over, and nothing updates it meanwhile.
    ///
    /// A poll's heartbeat comes before its starts, so the list may be one poll old: an item in
    /// it may have started, or moved to another phase, since. Use an entry only when both its
    /// item and its phase match the item's next start. The runner shortens each reason to 500
    /// characters.
    pub fn start_holds_at(&self, now: DateTime<Utc>) -> &[StartHold] {
        if self.is_live(now) {
            &self.start_holds
        } else {
            &[]
        }
    }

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

    /// Apply a heartbeat of `lease` at `now`, renewing it to `until`. Delivers a stop asked
    /// for, and a request to drop the holds: `holds` are then the ones to drop, so none are
    /// stored. That request is about pools, so `start_holds` are stored either way.
    pub(crate) fn beat(
        &mut self,
        lease: &RunnerLease,
        until: DateTime<Utc>,
        now: DateTime<Utc>,
        holds: &[PoolHold],
        start_holds: &[StartHold],
        pause: Option<&Pause>,
    ) -> RunnerBeat {
        self.lease_until = until;
        self.heartbeat_at = now;
        let drop_holds = std::mem::take(&mut self.drop_holds_requested);
        self.holds = if drop_holds {
            Vec::new()
        } else {
            holds.to_vec()
        };
        self.start_holds = start_holds.to_vec();
        self.stop_delivered = self.stop_requested;
        self.paused = pause.cloned();
        RunnerBeat {
            lease: RunnerLease {
                lease_until: until,
                ..lease.clone()
            },
            stop_requested: self.stop_requested,
            drop_holds,
            paused: pause.filter(|p| p.is_active(now)).cloned(),
        }
    }

    /// Ask the runner to stop, when it is live at `now`. Returns whether it was.
    pub(crate) fn ask_stop(&mut self, now: DateTime<Utc>) -> bool {
        let live = self.is_live(now);
        self.stop_requested |= live;
        live
    }

    /// Withdraw a stop asked for, when the runner is live at `now` and no heartbeat
    /// delivered it yet. Returns whether it did.
    pub(crate) fn cancel_stop(&mut self, now: DateTime<Utc>) -> bool {
        let pending = self.is_live(now) && self.stop_requested && !self.stop_delivered;
        if pending {
            self.stop_requested = false;
        }
        pending
    }

    /// Ask the runner to drop its holds, when it is live at `now`. Returns whether it was.
    pub(crate) fn ask_drop_holds(&mut self, now: DateTime<Utc>) -> bool {
        let live = self.is_live(now);
        self.drop_holds_requested |= live;
        live
    }

    /// Give the lease up at `now`.
    pub(crate) fn release(&mut self, now: DateTime<Utc>) {
        self.stopped_at = Some(now);
        self.stop_requested = false;
        self.stop_delivered = false;
        self.holds.clear();
        self.start_holds.clear();
        self.drop_holds_requested = false;
    }
}

runkon_pool::__schema_twin! {
    /// What [`acquire_runner`](RunnerStore::acquire_runner) did.
    ///
    /// A client must accept a value it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum RunnerClaim {
        /// The caller is the runner now.
        Granted(RunnerLease),
        /// Another runner is live.
        Held(RunnerRecord),
    }
}

runkon_pool::__schema_twin! {
    /// A heartbeat applied: the renewed lease and what was asked of the runner.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct RunnerBeat {
        /// The lease, renewed.
        pub lease: RunnerLease,
        /// Whether someone asked the runner to stop
        /// ([`request_stop`](RunnerStore::request_stop)).
        pub stop_requested: bool,
        /// Whether someone asked the runner to drop its admission holds
        /// ([`drop_holds`](RunnerStore::drop_holds)) since its last heartbeat. Reported once.
        pub drop_holds: bool,
        /// The pause, when one holds at the heartbeat's `now` ([`RunnerStore::set_paused`]).
        pub paused: Option<Pause>,
    }
}

/// What the runner knows of a run tree that died while it waited at a gate for a person,
/// kept under its root run ([`RunnerStore::set_gate_death`]). Such a death isn't counted
/// towards [`max_resumes`](crate::RunnerConfig::max_resumes) unless the resume after it
/// doesn't bring the tree back to a gate.
///
/// A client must accept a value it doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GateDeath {
    /// The tree died waiting for a person, and hasn't been resumed since.
    Waiting,
    /// The tree was resumed after such a death without counting it, and hasn't been seen
    /// back at a gate yet.
    Resumed,
}

/// The runner's lease, stop flag, pause, dead-run resume counts and gate deaths. See the
/// module's [backend contract](crate::runner_store).
pub trait RunnerStore: Send + Sync {
    /// Become the runner, with a lease of `lease` from `now`.
    ///
    /// When a live runner holds the record (not released, `lease_until >= now`), returns
    /// [`RunnerClaim::Held`] with it and changes nothing, whoever asks. Otherwise it
    /// replaces the record: `info`'s id and label, a fresh ULID token, the next
    /// generation, `started_at = heartbeat_at = now`, `lease_until = now + lease`, no stop
    /// asked for, no holds, no start holds and no request to drop the holds. The pause is kept,
    /// and the record carries it.
    ///
    /// Errors: [`QueueError::InvalidLease`], changing nothing.
    fn acquire_runner(
        &self,
        info: &RunnerInfo,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<RunnerClaim, QueueError>;

    /// Renew `lease` to `now + ttl`, set `heartbeat_at = now` and store `holds`, or none
    /// when [`drop_holds`](Self::drop_holds) was called since the last heartbeat: the beat
    /// then says so, and the request is done. A stop asked for is reported by this and every
    /// later heartbeat, and is marked delivered, so [`cancel_stop`](Self::cancel_stop) no
    /// longer withdraws it.
    ///
    /// `start_holds` is the whole list of items whose start the host holds, and replaces the
    /// stored one, whether or not [`drop_holds`](Self::drop_holds) was called. Store it as
    /// given: the runner has sorted it by item and shortened the reasons. A database backend
    /// should write it only when it differs from the stored list.
    ///
    /// The runner calls it at the start of every poll, again while the poll goes on, from
    /// another thread, and right before it records, starts or resumes a run.
    ///
    /// Fenced and atomic: applies only while `lease`'s token and generation are the
    /// record's and it isn't released (a lease that ran out but wasn't taken over can still
    /// beat), returning the renewed lease, the stop flag and the pause active at `now`;
    /// otherwise [`Fenced::Stale`], changing nothing.
    ///
    /// Errors: [`QueueError::InvalidLease`], changing nothing.
    fn heartbeat(
        &self,
        lease: &RunnerLease,
        ttl: Duration,
        holds: &[PoolHold],
        start_holds: &[StartHold],
        now: DateTime<Utc>,
    ) -> Result<Fenced<RunnerBeat>, QueueError>;

    /// Ask the live runner to stop at its next poll (from any process). Returns whether a
    /// runner was live at `now` to ask; with none, nothing changes.
    fn request_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError>;

    /// Withdraw a stop asked for with [`request_stop`](Self::request_stop), from any
    /// process, before the runner saw it: the runner goes on as if it was never asked.
    /// Returns whether one was withdrawn.
    ///
    /// `false` changes nothing, and means that no runner was live at `now`, that no stop was
    /// pending, or that a heartbeat already delivered the stop, so the runner is stopping.
    /// [`runner`](Self::runner) tells them apart ([`RunnerRecord::is_live`],
    /// [`RunnerRecord::stop_delivered`]). A command that wants a runner going calls this,
    /// and, when the record is live with its stop delivered, waits for the release and
    /// starts a new one.
    ///
    /// A stop made in the runner's own process with
    /// [`RunnerStop::stop`](crate::RunnerStop::stop) isn't stored, and isn't withdrawn.
    fn cancel_stop(&self, now: DateTime<Utc>) -> Result<bool, QueueError>;

    /// Ask the live runner, from any process, to drop the admission holds it keeps on pools
    /// and ask the host again: at its next poll, before it grants anything. Returns whether a
    /// runner was live at `now` to ask; with none, nothing changes (a new runner starts
    /// without holds).
    ///
    /// The record's [`holds`](RunnerRecord::holds) go at the runner's next heartbeat, which may
    /// come during a poll, before the one that asks again. A pool
    /// the host refuses again is held again. The items whose own start the host holds
    /// ([`start_holds`](RunnerRecord::start_holds)) are left alone: the host is asked about
    /// them at every poll anyway.
    fn drop_holds(&self, now: DateTime<Utc>) -> Result<bool, QueueError>;

    /// Give the lease up at `now`: the record is kept, marked stopped (`stopped_at`), with
    /// its stop flag, its holds, any request to drop them and its start holds cleared (the
    /// pause is kept), so another runner may start at once.
    ///
    /// Fenced as [`heartbeat`](Self::heartbeat); a second call is [`Fenced::Stale`].
    fn release_runner(
        &self,
        lease: &RunnerLease,
        now: DateTime<Utc>,
    ) -> Result<Fenced<()>, QueueError>;

    /// The runner record, if a runner ever started, carrying the stored pause. Reads only;
    /// [`RunnerRecord::is_live`] says whether it is live.
    fn runner(&self) -> Result<Option<RunnerRecord>, QueueError>;

    /// Pause the runner with `paused`, or clear the pause with `None`, from any process,
    /// whether or not a runner is live or ever started. Returns the pause stored before
    /// (as stored, even if it ran out). The pause's times are truncated to whole
    /// microseconds.
    ///
    /// The pause is kept apart from the lease: [`acquire_runner`](Self::acquire_runner),
    /// [`release_runner`](Self::release_runner) and [`request_stop`](Self::request_stop)
    /// leave it alone. It counts as cleared once its `until` passes. Writing it changes
    /// nothing else: a live runner sees it at its next heartbeat.
    ///
    /// Errors: [`QueueError::InvalidPause`] for an empty reason or an `until` not after
    /// `now`, changing nothing.
    fn set_paused(
        &self,
        paused: Option<Pause>,
        now: DateTime<Utc>,
    ) -> Result<Option<Pause>, QueueError>;

    /// The pause stored, if any, as stored (it may have run out:
    /// [`Pause::is_active`]). Reads only; works with no runner record.
    fn pause(&self) -> Result<Option<Pause>, QueueError>;

    /// How many resumes of `run_id` after its engine died were counted (0 when none).
    fn run_resumes(&self, run_id: &str) -> Result<u32, QueueError>;

    /// Count one more resume of `run_id` at `now`, and return the new count. Clears the
    /// run's [gate death](Self::gate_death) in the same atomic step.
    fn record_resume(&self, run_id: &str, now: DateTime<Utc>) -> Result<u32, QueueError>;

    /// Forget `run_id`'s resume count and [gate death](Self::gate_death) (its run ended), in
    /// one atomic step. Returns whether it had either.
    fn clear_resumes(&self, run_id: &str) -> Result<bool, QueueError>;

    /// The gate death stored for `run_id`, if any.
    fn gate_death(&self, run_id: &str) -> Result<Option<GateDeath>, QueueError>;

    /// Store `death` for `run_id` at `now`, replacing the one stored, or clear it with
    /// `None`. Idempotent, and leaves the resume count alone.
    fn set_gate_death(
        &self,
        run_id: &str,
        death: Option<GateDeath>,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError>;

    /// Whether this store keeps the hold log that [`hold_log`](Self::hold_log) reads. The
    /// default is `false`; both built-in stores return `true`.
    fn records_hold_log(&self) -> bool {
        false
    }

    /// The hold log's entries for `pool` that overlap `[since, until)`
    /// ([`HoldLogEntry::overlaps`]), by `since`, then `id`. See the module's
    /// [backend contract](crate::runner_store) for when entries open and close. The default
    /// returns none.
    fn hold_log(
        &self,
        pool: &PoolKey,
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Vec<HoldLogEntry>, QueueError> {
        let _ = (pool, since, until);
        Ok(Vec::new())
    }
}

/// The runner record [`acquire_runner`](RunnerStore::acquire_runner) writes over
/// `previous`, with its token, or `Err` with `previous` while it is live: for the backends,
/// which apply it inside their atomic step. Either record carries `pause`, the pause the
/// store keeps.
pub(crate) fn acquire_runner_on(
    previous: Option<&RunnerRecord>,
    info: &RunnerInfo,
    lease: Duration,
    now: DateTime<Utc>,
    pause: Option<&Pause>,
) -> Result<Result<(RunnerRecord, String), RunnerRecord>, QueueError> {
    let now = crate::item::truncate(now);
    let until = crate::claim::lease_until(now, lease)?;
    if let Some(previous) = previous.filter(|p| p.is_live(now)) {
        return Ok(Err(RunnerRecord {
            paused: pause.cloned(),
            ..previous.clone()
        }));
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
        stop_delivered: false,
        holds: Vec::new(),
        drop_holds_requested: false,
        start_holds: Vec::new(),
        paused: pause.cloned(),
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

    fn hold(pool: &str, reason: &str) -> PoolHold {
        PoolHold {
            pool: PoolKey::new(pool),
            until: None,
            reason: reason.into(),
        }
    }

    #[test]
    fn the_hold_log_opens_entered_pools_and_closes_left_ones() {
        let before = [hold("a", "limit"), hold("b", "limit")];
        let after = [
            hold("b", "another reason"),
            hold("c", "limit"),
            hold("c", "twice"),
        ];
        let (opened, closed) = hold_log_change(&before, &after);
        assert_eq!(opened, vec![&after[1]], "c entered, once; b kept its entry");
        assert_eq!(closed, vec![PoolKey::new("a")]);
        let (opened, closed) = hold_log_change(&after, &after);
        assert!(
            opened.is_empty() && closed.is_empty(),
            "unchanged holds write nothing"
        );
    }

    #[test]
    fn the_hold_log_plan_skips_a_pool_that_is_already_open() {
        let after = [hold("b", "limit"), hold("c", "limit")];
        let plan = hold_log_plan(&[hold("a", "limit")], &after, &[PoolKey::new("c")]);
        assert_eq!(plan.close, vec![PoolKey::new("a")]);
        assert_eq!(plan.open, vec![&after[0]], "c has an open entry already");
        let plan = hold_log_plan(&[hold("a", "limit")], &after, &[]);
        assert_eq!(plan.open, vec![&after[0], &after[1]]);
    }

    #[test]
    fn a_hold_log_entry_overlaps_a_window() {
        let entry = HoldLogEntry {
            id: "e".into(),
            pool: PoolKey::new("a"),
            reason: "limit".into(),
            since: t0() + Duration::seconds(10),
            ended_at: Some(t0() + Duration::seconds(20)),
        };
        assert!(entry.overlaps(t0(), t0() + Duration::seconds(11)));
        assert!(
            !entry.overlaps(t0(), t0() + Duration::seconds(10)),
            "until is exclusive"
        );
        assert!(!entry.overlaps(t0() + Duration::seconds(20), t0() + Duration::seconds(30)));
        let open = HoldLogEntry {
            ended_at: None,
            ..entry
        };
        assert!(open.overlaps(t0() + Duration::seconds(100), t0() + Duration::seconds(200)));
    }

    fn info(id: &str) -> RunnerInfo {
        RunnerInfo {
            id: id.into(),
            label: format!("host {id}"),
        }
    }

    #[test]
    fn a_live_record_is_held_and_an_expired_one_taken_over() {
        let lease = Duration::seconds(60);
        let (first, token) = acquire_runner_on(None, &info("a"), lease, t0(), None)
            .unwrap()
            .unwrap();
        assert_eq!(first.generation, 1);
        assert!(!token.is_empty());
        assert_eq!(first.lease_until, t0() + lease);

        let held = acquire_runner_on(Some(&first), &info("b"), lease, t0() + lease, None).unwrap();
        assert_eq!(held, Err(first.clone()), "live at exactly lease_until");

        let later = t0() + lease + Duration::microseconds(1);
        let (second, _) = acquire_runner_on(Some(&first), &info("b"), lease, later, None)
            .unwrap()
            .unwrap();
        assert_eq!(second.generation, 2);
        assert_eq!(second.runner_id, "b");
    }

    #[test]
    fn a_released_record_is_not_live() {
        let (mut record, _) =
            acquire_runner_on(None, &info("a"), Duration::seconds(60), t0(), None)
                .unwrap()
                .unwrap();
        assert_eq!(record.state_at(t0()), RunnerState::Running);
        record.stopped_at = Some(t0());
        assert!(!record.is_live(t0()));
        assert_eq!(record.state_at(t0()), RunnerState::Stopped);
        assert!(
            acquire_runner_on(Some(&record), &info("b"), Duration::seconds(1), t0(), None)
                .unwrap()
                .is_ok()
        );
    }

    #[test]
    fn an_invalid_lease_is_refused() {
        assert!(matches!(
            acquire_runner_on(None, &info("a"), Duration::zero(), t0(), None),
            Err(QueueError::InvalidLease(_))
        ));
    }

    #[test]
    fn acquire_keeps_the_pause_on_both_records() {
        let lease = Duration::seconds(60);
        let pause = Pause::new("release", t0());
        let (first, _) = acquire_runner_on(None, &info("a"), lease, t0(), Some(&pause))
            .unwrap()
            .unwrap();
        assert_eq!(first.paused, Some(pause.clone()));
        let held = acquire_runner_on(Some(&first), &info("b"), lease, t0(), None).unwrap();
        assert_eq!(
            held.map_err(|r| r.paused),
            Err(None),
            "the store's pause wins"
        );
    }

    #[test]
    fn a_pause_runs_out_at_until() {
        let until = t0() + Duration::minutes(5);
        let pause = Pause::new("release", t0()).until(until);
        assert!(pause.is_active(t0()));
        assert!(pause.is_active(until - Duration::microseconds(1)));
        assert!(!pause.is_active(until));
        assert!(Pause::new("open-ended", t0()).is_active(t0() + Duration::days(400)));
    }

    #[test]
    fn a_pause_holds_every_phase_but_finishing_ones_under_finish_phases() {
        let run = PhaseDef::new("run", "w", "agent");
        let merge = PhaseDef::new("merge", "w", "merge").finishing();
        let nothing = Pause::new("r", t0());
        assert!(nothing.holds(&run) && nothing.holds(&merge));
        let finish = nothing.allowing(PauseAllow::FinishPhases);
        assert!(finish.holds(&run));
        assert!(!finish.holds(&merge));
    }

    #[test]
    fn started_runs_go_on_apart_from_finishing_phases() {
        let run = PhaseDef::new("run", "w", "agent");
        let merge = PhaseDef::new("merge", "w", "merge").finishing();
        // Whether a start of `run`, a start of `merge`, a run of `run`, a run of `merge` and a
        // run outside the queue are held.
        let cases = [
            (PauseAllow::Nothing, [true, true, true, true, true]),
            (PauseAllow::FinishPhases, [true, false, true, false, true]),
            (PauseAllow::StartedRuns, [true, true, false, false, false]),
            (
                PauseAllow::StartedRunsAndFinishPhases,
                [true, false, false, false, false],
            ),
        ];
        for (allow, expected) in cases {
            let pause = Pause::new("r", t0()).allowing(allow);
            let held = [
                pause.holds(&run),
                pause.holds(&merge),
                pause.holds_run(Some(&run)),
                pause.holds_run(Some(&merge)),
                pause.holds_run(None),
            ];
            assert_eq!(held, expected, "{allow:?}");
        }
    }

    #[test]
    fn pause_allow_keeps_its_stored_names() {
        for (allow, name) in [
            (PauseAllow::Nothing, "nothing"),
            (PauseAllow::FinishPhases, "finish_phases"),
            (PauseAllow::StartedRuns, "started_runs"),
            (
                PauseAllow::StartedRunsAndFinishPhases,
                "started_runs_and_finish_phases",
            ),
        ] {
            assert_eq!(serde_json::to_value(allow).unwrap(), name);
        }
    }

    #[test]
    fn a_record_stored_without_the_new_flags_still_deserializes() {
        let (record, _) = acquire_runner_on(None, &info("a"), Duration::seconds(60), t0(), None)
            .unwrap()
            .unwrap();
        let mut json = serde_json::to_value(&record).unwrap();
        let fields = json.as_object_mut().unwrap();
        assert!(fields.remove("stop_delivered").is_some());
        assert!(fields.remove("drop_holds_requested").is_some());
        assert!(fields.remove("start_holds").is_some());
        assert_eq!(
            serde_json::from_value::<RunnerRecord>(json).unwrap(),
            record
        );
    }

    #[test]
    fn start_holds_count_only_while_the_runner_is_live() {
        let lease = Duration::seconds(60);
        let (mut record, token) = acquire_runner_on(None, &info("a"), lease, t0(), None)
            .unwrap()
            .unwrap();
        assert!(record.start_holds_at(t0()).is_empty());
        let granted = RunnerLease::of(&record, token);
        let held = [StartHold {
            item: ItemId::new(),
            phase: "run".into(),
            reason: "a merge is going on".into(),
        }];
        record.beat(&granted, t0() + lease, t0(), &[], &held, None);
        assert_eq!(record.start_holds_at(t0() + lease), held);
        let late = t0() + lease + Duration::microseconds(1);
        assert!(record.start_holds_at(late).is_empty(), "the lease ran out");
        assert_eq!(record.start_holds, held, "the record still has them");

        let (next, _) = acquire_runner_on(Some(&record), &info("b"), lease, late, None)
            .unwrap()
            .unwrap();
        assert!(next.start_holds.is_empty(), "taken over");
        record.release(t0());
        assert!(record.start_holds.is_empty(), "released");
        assert!(record.start_holds_at(t0()).is_empty());
    }

    #[test]
    fn a_pause_is_checked() {
        assert!(Pause::new("r", t0()).check(t0()).is_ok());
        assert!(matches!(
            Pause::new(" ", t0()).check(t0()),
            Err(QueueError::InvalidPause(_))
        ));
        assert!(matches!(
            Pause::new("r", t0()).until(t0()).check(t0()),
            Err(QueueError::InvalidPause(_))
        ));
    }

    #[test]
    fn a_beat_reports_only_an_active_pause() {
        let lease = Duration::seconds(60);
        let (mut record, token) = acquire_runner_on(None, &info("a"), lease, t0(), None)
            .unwrap()
            .unwrap();
        let granted = RunnerLease::of(&record, token);
        let pause = Pause::new("r", t0()).until(t0() + Duration::seconds(10));
        let beat = record.beat(&granted, t0() + lease, t0(), &[], &[], Some(&pause));
        assert_eq!(beat.paused, Some(pause.clone()));
        let later = t0() + Duration::seconds(10);
        let beat = record.beat(&granted, later + lease, later, &[], &[], Some(&pause));
        assert_eq!(beat.paused, None);
        assert_eq!(
            record.paused,
            Some(pause),
            "the record keeps what is stored"
        );
        assert_eq!(record.pause_at(later), None);
    }
}
