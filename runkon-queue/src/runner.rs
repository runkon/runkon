//! The [`Runner`]: the one scheduler per database.
//!
//! A runner polls. Each poll, in a fixed order:
//!
//! 0. **Heartbeat.** Renew the runner's lease in the [`RunnerStore`] (with its admission
//!    holds, and the items whose start the host held at the last poll). A lease another runner
//!    took over stops the runner with [`QueueError::RunnerHeld`]; a stop asked for
//!    ([`RunnerStore::request_stop`] or [`RunnerStop::stop`]) ends it.
//!
//!    The lease is renewed again every third of [`runner_lease`](RunnerConfig::runner_lease)
//!    until the poll ends, so a slow host call, such as a long
//!    [`prepare`](QueueHost::prepare), doesn't outlive it. Right before the runner records,
//!    starts or resumes a run, it checks that it still holds the lease. When it doesn't, it
//!    starts nothing, leaves the item's claim, place and attempts to the new runner, and the
//!    poll ends with [`QueueError::RunnerHeld`].
//!
//!    Then, before anything is reaped, **renew** the runner's claim on every item whose phase
//!    is running or gated, and the place the item holds, or take them again when they are
//!    gone, so a gap in polling (the machine slept, the runner was restarted) costs a live
//!    item nothing. No attempt is counted. A place is taken again whatever the pool's
//!    capacity and line ([`PoolStore::reinstate`]): the work is already going. An item
//!    another claimant holds is left alone.
//! 1. **Reap:** expired pool places, expired claims, and dead runs. Places and claims are
//!    left for a later poll when the items or the pools can't be read, or a store failed to
//!    renew one. A run whose
//!    engine died (it has an owner and its lease ran out) is marked `needs_resume` and its
//!    root resumed through [`QueueHost::resume_run`], at most
//!    [`max_resumes`](RunnerConfig::max_resumes) times; after that it is failed and its
//!    item parked with [`ParkReason::RunDied`](crate::ParkReason::RunDied). A dead run tree
//!    is resumed once the leases of all its runs have run out, or at most one lease after
//!    its first dead run was found, so one death is one resume; other trees don't wait for
//!    it. A death while the run tree waited at a gate for a person isn't counted, as long as
//!    the resume brings the tree back to a gate. When the root has ended
//!    (completed, failed, cancelled or stopped), nothing is resumed or counted: the dead runs
//!    under it are ended, their places given back, and the item is left as it is. The
//!    suspended and pending runs under such a root are ended too once no engine holds any run
//!    of the tree, also when none of them is dead; a pending run then only once it is older
//!    than [`start_grace`](RunnerConfig::start_grace). A
//!    `cancelling` run that no engine holds is finished as `cancelled`, with the runs under
//!    it that no engine holds, and its item goes on as for any cancelled run; one with a
//!    live engine is left to finish by itself. The runner does this through
//!    [`RunEnder::finish_cancelled`](crate::cancel::RunEnder::finish_cancelled), which a
//!    host's own cancel calls too.
//! 2. **Grant:** put items parked on a remembered answer whose
//!    [`fingerprint`](QueueHost::fingerprint) changed back in their phase, end the
//!    being-fixed marks of parked items that ran out (`queue.being_fixed_ended`; a mark
//!    renewed meanwhile stays), then put ready
//!    items in the line ([`PoolStore::join`]) of the pool the host chooses for them
//!    ([`QueueHost::pool`], the phase's own by default), ranked by the host's
//!    [`pool_priority`](QueueHost::pool_priority), then set each item's waiter whose
//!    priority differs from the host's answer now to it, then, for each pool with a free
//!    place, take its [`grantable`](PoolStore::grantable) holders in order: a
//!    suspended run is granted the place and its root resumed; an item is claimed through the host's admission check
//!    and its phase's run created and started. A refused admission holds every grant in
//!    that pool (an agent-running pool) until the host's time, while other pools go on. An
//!    item the host holds with [`may_start`](QueueHost::may_start) stays out of line,
//!    unclaimed, and later items go ahead of it. A start whose
//!    [`prepare`](QueueHost::prepare), [`launch`](QueueHost::launch) or
//!    [`create_run`](QueueHost::create_run) fails with [`QueueError::Transient`] is given back
//!    and tried again next poll; for any other failed start the host's
//!    [`start_failed`](QueueHost::start_failed) verdict decides. A
//!    [remembered](crate::PhaseDef::remembered()) phase with a stored result for the same fingerprint ends as that result says, with no run, place,
//!    claim or attempt.
//! 3. **Advance:** items whose phase run ended move to the next phase, done,
//!    another attempt, or parked, or wait for the run to come back, as the host's
//!    [`run_ended`](QueueHost::run_ended) verdict says, or its
//!    [`run_missing`](QueueHost::run_missing) verdict for a run the store no longer has (a
//!    remembered phase's ending is stored first); a run still `pending` with no engine
//!    after [`start_grace`](RunnerConfig::start_grace) is a failed start, and is started again
//!    unless the host says otherwise or the failed starts reach the item's `max_attempts`;
//!    suspensions are reported; claims and item-held places not renewed at this poll yet
//!    are renewed; `queue.empty` fires when nothing is left.
//!
//! Grant and advance repeat, in rounds, while advance moved an item (it ended its phase,
//! parked, or left a run that never started), up to [`max_rounds`](RunnerConfig::max_rounds)
//! rounds: the place an ended run gave back, and the next phase of its item, are granted
//! in the same poll, not a whole interval later. The lease is checked between steps.
//!
//! # Waking the runner
//!
//! [`run`](Runner::run) polls every [`poll_interval`](RunnerConfig::poll_interval), and
//! sooner when a wake signal it [watches](Runner::watch) goes up: a counter in each
//! database (`runkon_wake`) that the stores raise in the same transaction as each event
//! that can let something start (a place given back or reaped, a pool made larger, an item
//! added, moved, retried or released from a hold, a pause ended, a run ended or suspended,
//! a gate answered). The runner reads the counts before each poll, so an event during the
//! poll starts the next one at once; any number of events give one more poll, and two polls
//! start at least [`min_poll_gap`](RunnerConfig::min_poll_gap) apart. The interval stays
//! for what has no event: leases that run out, time limits and holds that end. A host with
//! a loop of its own waits with [`wake_mark`](Runner::wake_mark) and
//! [`wait_for_next_poll`](Runner::wait_for_next_poll).
//!
//! # Pausing vs stopping
//!
//! A stop ([`RunnerStore::request_stop`], [`RunnerStop::stop`]) ends the runner: nothing
//! polls until one starts again. A pause ([`RunnerStore::set_paused`]) is stored apart from
//! the runner's lease, survives a restart, and keeps the runner polling: it heartbeats,
//! reaps, resumes dead runs (a resume isn't new work), records ended runs and moves items
//! on, and renews claims and places. It takes no new claim and grants no place to a
//! suspended run, except what the pause allows ([`PauseAllow`](crate::PauseAllow)):
//! `FinishPhases` lets phases marked [`finishing`](crate::PhaseDef::finishing()) start and
//! their suspended runs go on, `StartedRuns` lets every suspended run that already started,
//! in the queue or outside it, go on while no phase starts, and `StartedRunsAndFinishPhases`
//! does both. An item's next phase, another attempt, a person's retry and an item with a
//! place but no run yet are starts. Waiters it holds leave
//! their pool's line, so they don't block finishing work or runs already going, and line
//! up again once the pause clears. A remembered result is reused only once the pause lets
//! the phase start, but a parked item whose input changed goes back to its phase while
//! paused: that starts nothing. So does ending a being-fixed mark that ran out, which a
//! paused runner does too. The runner emits `queue.paused` when it sees a pause
//! (at its start, or at the next poll after it is set or changed) and `queue.resumed` when
//! it sees the pause cleared or its `until` pass. [`queue_busy`] says when a paused queue is
//! idle; it doesn't count suspended runs, which may go on later when the pause allows
//! started runs.
//!
//! [`RunnerStore::cancel_stop`] withdraws a stop made with `request_stop` that no heartbeat
//! has delivered yet. [`RunnerStore::drop_holds`] makes the runner drop its admission holds
//! at its next poll, before it grants, and so ask admission again in that poll.
//!
//! A phase that [runs agents](crate::PhaseDef::runs_agents) hands its item's place to its
//! run ([`RunStart::start_place`](crate::RunStart::start_place)): the engine takes it over
//! when the run starts, so two runs never hold more places in the pool than it has. Any other phase (`merge:*`) keeps
//! its item's place for the whole phase, or, when it is so marked, until its run waits for a
//! person (see below). The runner never holds a place itself, and stopping
//! it leaves runs going. The only runs it cancels are those that were created and never
//! started, once their item is parked or moves on, and those no engine is left to finish:
//! `cancelling` runs, and runs whose root has ended.
//!
//! # Phases that give their place back at gates
//!
//! In a phase marked [`yields_at_gates`](crate::PhaseDef::yields_at_gates), the **engine**
//! gives the item's place back while the run tree waits at a gate for a person, and takes it
//! again for the item before the next step that does anything; when the pool is full, the run
//! suspends. The runner never releases the place of a live run, and never takes one for it
//! outside a grant: it renews the place while there is one ([`PoolStore::reinstate`], which
//! passes the capacity by, isn't used for such a run). Each poll, before granting, it keeps
//! the item of every such run that has no place in line once its gate is answered, ahead of
//! every item still to start, with a priority below all positions and every
//! [`pool_priority`](QueueHost::pool_priority) the host gives. A grant resumes the root.
//! One whose resume was lost, because the runner stopped in between, is resumed again. Where
//! such a run stands is stored with the item
//! ([`PhaseMemo::gate_pool`](crate::PhaseMemo::gate_pool)), in the pool and in the run, so
//! another runner goes on from there. A pause that holds the phase's runs
//! ([`Pause::holds_run`]) takes the suspended ones out of line.
//!
//! `docs/queue-runner.md` is the guide for a host adopting the runner.

mod advance;
mod answered;
mod busy;
mod grant;
mod lease;
mod marks;
mod reap;
mod remember;
mod renew;
mod start;

pub use crate::runner_store::StartHold;
pub use busy::{queue_busy, queue_busy_in};

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::WorkflowPersistence;
use runkon_flow::types::{WaitingOn, WorkflowRun, NO_AGENT_POOL};
use runkon_pool::{
    Holder, Place, PoolError, PoolKey, PoolStatus, PoolStore, WakeMark, WakeSignal, WakeWatch, Woke,
};
use serde::de::DeserializeOwned;

use crate::cancel::{flow_err, lease_ran_out, parent_of, pool_err, RunEnder};
use crate::claim::{Claim, ClaimEnd, ClaimOutcome, Claimant};
use crate::error::QueueError;
use crate::event::QueueEvent;
use crate::host::{floor_priority, Admission, QueueHost};
use crate::item::{ItemId, QueueItem, StoredItem};
use crate::phase::{PhaseDef, PhaseName};
use crate::runner_store::{Pause, PoolHold, RunnerClaim, RunnerInfo, RunnerLease, RunnerStore};
use crate::state::{PhaseState, PhaseStep};
use crate::store::QueueStore;
use crate::Fenced;
use lease::PollClock;

/// The claimant id the runner claims items as. One runner runs per database, so every
/// runner uses the same id, and a runner started after another one crashed carries on
/// with the claims it left.
pub const RUNNER_CLAIMANT: &str = "runkon-queue-runner";

/// How a [`Runner`] polls and leases.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// How long [`Runner::run`] waits between polls when nothing wakes it. Default 5
    /// seconds.
    ///
    /// With a wake signal ([`Runner::watch`]), the runner polls as soon as the signal goes
    /// up, and the interval is the fallback for what has no event: leases that run out,
    /// time limits, holds that end, and a store that raises no signal. Without one, it is
    /// the only way the runner learns of anything.
    pub poll_interval: std::time::Duration,
    /// How often [`Runner::run`] reads its wake signals while it waits for the next poll.
    /// Each read is one small read transaction per database, which takes no write lock.
    /// Default 250 milliseconds; anything under 10 milliseconds, zero included, reads
    /// every 10 milliseconds.
    pub wake_check: std::time::Duration,
    /// The shortest time from the start of one poll to the start of the next when a wake
    /// signal ends the wait, so a stream of events costs a poll per gap at most. The
    /// interval wins when it is shorter. Default 1 second.
    pub min_poll_gap: std::time::Duration,
    /// The most rounds of grant and advance in one poll. A poll grants again after advance
    /// moved an item, so an item whose run ended starts its next phase in the same poll.
    /// 1 gives one round, as before this setting; 0 counts as 1. Default 10.
    ///
    /// Each round costs as much as a whole poll's grant and advance: both read the open
    /// items and pool statuses again and go over every item. A poll in which items keep
    /// moving can therefore cost up to `max_rounds` times one that moves nothing, which
    /// matters for a long queue or a slow store.
    pub max_rounds: u32,
    /// The runner's own lease, renewed at the start of every poll and every third of it
    /// while the poll goes on, so a host call may take longer than this. A runner that stops
    /// polling for longer lets another one start. Default 60 seconds.
    ///
    /// A runner that lost its lease anyway (the machine slept, or the store couldn't be
    /// written) starts and resumes no run: it checks the lease right before each. A host call
    /// that hangs keeps the lease for as long as it hangs, so give such a call a timeout of
    /// its own.
    pub runner_lease: Duration,
    /// The lease of the claim the runner takes on an item for a phase, renewed every poll
    /// while the phase runs or is gated, before expired claims are reaped. So a runner that
    /// didn't poll for longer still finds its claims. Default 10 minutes.
    pub claim_lease: Duration,
    /// The lease of a place the runner takes for a holder (an item starting a phase, a
    /// suspended run it resumes), renewed every poll while an item holds it, before expired
    /// places are reaped; a running item's place that is gone is taken again, also over the
    /// pool's capacity. A run renews its own places with its run lease. Default 2 minutes.
    pub place_lease: Duration,
    /// How many times the runner resumes a run whose engine died before it fails the run
    /// and parks its item with [`ParkReason::RunDied`](crate::ParkReason::RunDied).
    /// Default 3. Counted per run tree, in the [`RunnerStore`], so the count holds when
    /// another runner takes over.
    ///
    /// A resume doesn't count when the tree was waiting at a gate for a person when its
    /// engine died: every run of the tree that hadn't ended was `waiting`, at least one of
    /// them for a person, be it the root or a nested run. Such a run is resumed even when
    /// the count is at `max_resumes` already, and even when `max_resumes` is 0.
    ///
    /// That holds only if the resume brings the tree back to a gate for a person. When its
    /// engine dies again before that, or never starts, the resume is counted after all, so a
    /// run that can't be resumed still parks after `max_resumes`. Deaths while a step was
    /// running, or while the tree waited only for a pool or an automatic gate, always count.
    ///
    /// The runner sees a tree back at its gate when it polls, or when the tree dies there. A
    /// run that returns to its gate and is answered between two polls, then dies in a later
    /// step, has its resume from the gate counted too.
    pub max_resumes: u32,
    /// How long a run the runner started or resumed may take to show its engine. A run still
    /// `pending` and unleased after it counts as a failed start: it is started again, or,
    /// when [`QueueHost::start_failed`] says so or its failed starts reach the item's
    /// `max_attempts`, cancelled as its item is parked or moves on. So set this above the time
    /// the host's slowest start takes to lease its run. Default 2 minutes.
    pub start_grace: Duration,
    /// Pools that run agents besides the pools of the phases that
    /// [run agents](crate::PhaseDef::runs_agents): admission is asked before a run
    /// resumes in them, and a refusal holds them. A pattern (`agent:*`) covers every key it
    /// matches.
    ///
    /// The runner learns the keys [`QueueHost::pool`] answers for such phases as items use
    /// them. A host that answers its own keys, and also has runs outside the queue waiting
    /// in those pools, lists their pattern here, so a key no item has used since the runner
    /// started counts too.
    pub extra_agent_pools: Vec<PoolKey>,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            poll_interval: std::time::Duration::from_secs(5),
            wake_check: std::time::Duration::from_millis(250),
            min_poll_gap: std::time::Duration::from_secs(1),
            max_rounds: 10,
            runner_lease: Duration::seconds(60),
            claim_lease: Duration::minutes(10),
            place_lease: Duration::minutes(2),
            max_resumes: 3,
            start_grace: Duration::minutes(2),
            extra_agent_pools: Vec::new(),
        }
    }
}

/// The stores a runner works on. Each may be a separate store or the same database; the
/// runner orders its calls itself and never needs a transaction across them.
#[derive(Clone)]
pub struct RunnerStores {
    /// The queue's items.
    pub queue: Arc<dyn QueueStore>,
    /// The runner's lease, stop flag, resume counts and gate deaths (usually the queue store
    /// itself).
    pub runner: Arc<dyn RunnerStore>,
    /// The pools, the same store the host's engines use.
    pub pools: Arc<dyn PoolStore>,
    /// The workflow runs, the same store the host's engines use.
    pub runs: Arc<dyn WorkflowPersistence>,
}

/// A handle that stops a [`Runner`] at its next poll, from any thread.
#[derive(Debug, Clone, Default)]
pub struct RunnerStop(Arc<AtomicBool>);

impl RunnerStop {
    /// Ask the runner to stop. Runs keep going.
    pub fn stop(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// Whether a stop was asked for.
    pub fn is_stopped(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// What one poll did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollReport {
    /// Places whose lease ran out, reaped.
    pub reaped_places: usize,
    /// Claims whose lease ran out, ended as expired attempts.
    pub reaped_claims: usize,
    /// Runs (roots) resumed after their engine died.
    pub resumed_dead: Vec<String>,
    /// Runs (roots) failed because they died more often than `max_resumes`.
    pub failed_dead: Vec<String>,
    /// Runs started for item phases.
    pub started: Vec<String>,
    /// Runs (roots) resumed after a place was granted to them.
    pub resumed: Vec<String>,
    /// Items moved on because their phase run ended, or was created and never started.
    pub advanced: usize,
    /// Whether the runner stops: a stop was asked for, and nothing else ran, or
    /// [`Runner::shutdown`] was called during the poll, which then ended early.
    pub stop: bool,
}

/// What the runner remembers between polls. Nothing here is needed for correctness after
/// a restart: it avoids repeating events and starts.
#[derive(Debug)]
struct Memory {
    lease: RunnerLease,
    holds: HashMap<PoolKey, PoolHold>,
    /// The items whose start the host held at the last poll.
    start_holds: HashMap<ItemId, StartHold>,
    /// Suspensions already reported, as `(run, pool, step)`.
    suspended_seen: HashSet<(String, String, String)>,
    /// When the runner last started or resumed each run, for `start_grace`.
    started_at: HashMap<String, DateTime<Utc>>,
    /// Failed or stopped runs a person's retry resumed, by when: their ending is old news
    /// until their new engine reopens them.
    reopening: HashMap<String, DateTime<Utc>>,
    /// The root of each run that waits for a pool place, kept between polls.
    waiter_roots: HashMap<String, String>,
    /// Dead run trees that are left alone while another of their runs still has a live
    /// lease, by root, until when at the latest. Kept until the tree is resumed or no longer
    /// dead, so a tree waits once per death.
    lease_waits: HashMap<String, DateTime<Utc>>,
    /// The pools [`QueueHost::pool`] answered for phases that run agents, beyond the ones
    /// known at the start.
    agent_pools: HashSet<PoolKey>,
    /// The pause active at the last heartbeat (or at the start), as announced with
    /// `queue.paused`.
    pause: Option<Pause>,
    empty_fired: bool,
    /// The runner has no lease any more: it released it, or another runner took it over.
    released: bool,
    /// Another runner took the lease over.
    lost: bool,
    /// A beat during the last poll reported a request to drop the holds, which the next poll
    /// carries out.
    drop_holds: bool,
    /// The time during the current poll.
    clock: PollClock,
}

/// The one scheduler per database: it starts items' phases and resumes suspended and dead
/// runs as pool places free up. See the [module](self) for what each poll does.
///
/// `P` is the host's item payload, `H` its [`QueueHost`].
pub struct Runner<P, H> {
    stores: RunnerStores,
    host: Arc<H>,
    config: RunnerConfig,
    info: RunnerInfo,
    /// The pools known to run agents at the start, patterns among them: see
    /// [`is_agent_pool`](Self::is_agent_pool).
    agent_pools: HashSet<PoolKey>,
    memory: Mutex<Memory>,
    stop: RunnerStop,
    /// The wake signals [`run`](Self::run) waits on, one per database; empty when the
    /// host gave none.
    wake: WakeWatch,
    /// A read of a wake signal failed and was logged; reset when a wait reads cleanly.
    wake_failing: AtomicBool,
    _payload: PhantomData<fn() -> P>,
}

impl<P, H> std::fmt::Debug for Runner<P, H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runner")
            .field("info", &self.info)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// What to do with the rest of a pool's line after one holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// Go on to the next holder.
    Continue,
    /// Go on, and read the line again afterwards: this item didn't start, and the place it
    /// was next for goes to a later holder.
    PassedOver,
    /// Grant nothing more in this pool this poll (an admission hold, or no place).
    StopPool,
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// Become the database's runner: take the runner lease at `now` and emit
    /// `queue.runner_started`.
    ///
    /// Errors: [`QueueError::RunnerHeld`], naming the live runner, when another runner
    /// holds the lease; and the store's errors.
    pub fn start(
        stores: RunnerStores,
        host: Arc<H>,
        info: RunnerInfo,
        config: RunnerConfig,
        now: DateTime<Utc>,
    ) -> Result<Self, QueueError> {
        let lease = match stores
            .runner
            .acquire_runner(&info, config.runner_lease, now)?
        {
            RunnerClaim::Granted(lease) => lease,
            RunnerClaim::Held(record) => {
                return Err(QueueError::RunnerHeld {
                    runner: Box::new(record),
                })
            }
        };
        let mut agent_pools: HashSet<PoolKey> = host
            .phases()
            .as_slice()
            .iter()
            .filter(|def| def.runs_agents)
            .map(|def| def.pool.clone())
            .collect();
        agent_pools.extend(config.extra_agent_pools.iter().cloned());
        let runner = Self {
            stores,
            host,
            config,
            agent_pools,
            memory: Mutex::new(Memory {
                lease,
                holds: HashMap::new(),
                start_holds: HashMap::new(),
                suspended_seen: HashSet::new(),
                waiter_roots: HashMap::new(),
                lease_waits: HashMap::new(),
                agent_pools: HashSet::new(),
                started_at: HashMap::new(),
                reopening: HashMap::new(),
                pause: None,
                empty_fired: false,
                released: false,
                lost: false,
                drop_holds: false,
                clock: PollClock::start(now),
            }),
            stop: RunnerStop::default(),
            wake: WakeWatch::new(),
            wake_failing: AtomicBool::new(false),
            info,
            _payload: PhantomData,
        };
        // Suspensions that happened before this runner started were reported by the one
        // before it, or are old news: don't report them again.
        match runner.own_resource_waits() {
            Ok(waits) => runner.memory().suspended_seen.extend(waits),
            Err(e) => tracing::warn!("runner: could not read the runs that wait for pools: {e}"),
        }
        runner.notify(vec![QueueEvent::RunnerStarted {
            runner: runner.info.id.clone(),
        }]);
        // A pause set while no runner was live is announced now; the first heartbeat
        // reads it again.
        match runner.stores.runner.pause() {
            Ok(pause) => runner.see_pause(pause.filter(|p| p.is_active(now))),
            Err(e) => tracing::warn!("runner: could not read the pause: {e}"),
        }
        runner.learn_agent_pools();
        Ok(runner)
    }

    /// Wake [`run`](Self::run) (and [`wait_for_next_poll`](Self::wait_for_next_poll)) when
    /// `signal` goes up, besides every [`poll_interval`](RunnerConfig::poll_interval). Call
    /// it once per database the runner's stores use: with SQLite,
    /// `runkon_pool::SqliteWakeSignal::open(path)`; with the in-memory stores, the
    /// `WakeCounter` given to their `with_wake`.
    pub fn watch(mut self, signal: Arc<dyn WakeSignal>) -> Self {
        self.wake.add(signal);
        self
    }

    /// The wake signals' counts now. Take it right before a poll and pass it to
    /// [`wait_for_next_poll`](Self::wait_for_next_poll) after: an event during the poll
    /// is then not lost.
    pub fn wake_mark(&self) -> WakeMark {
        self.wake.mark()
    }

    /// Wait for the next poll, for a host that runs its own loop instead of
    /// [`run`](Self::run): until a wake signal differs from `since` (the
    /// [`wake_mark`](Self::wake_mark) taken before the poll that started at
    /// `poll_started`), or [`poll_interval`](RunnerConfig::poll_interval) after now,
    /// whichever comes first, but never before
    /// [`min_poll_gap`](RunnerConfig::min_poll_gap) after `poll_started`. With no signal
    /// watched it waits the interval. Returns `true` when a stop was asked for
    /// ([`RunnerStop::stop`]) meanwhile.
    ///
    /// A signal that can't be read counts as unchanged, so the runner falls back on the
    /// interval; the first failure of a streak is logged.
    pub fn wait_for_next_poll(&self, since: &WakeMark, poll_started: std::time::Instant) -> bool {
        let interval_end = std::time::Instant::now() + self.config.poll_interval;
        if self.wake.is_empty() {
            return self.sleep_until(interval_end);
        }
        // A signal never starts a poll before the gap: it waits for it.
        let gap_end = poll_started + self.config.min_poll_gap;
        if self.sleep_until(gap_end.min(interval_end)) {
            return true;
        }
        let mut failed = false;
        let woke = self.wake.wait(
            since,
            interval_end,
            self.config.wake_check,
            || self.stop.is_stopped(),
            |e| {
                failed = true;
                self.wake_read_failed(&e);
            },
        );
        if !failed {
            self.wake_failing.store(false, Ordering::SeqCst);
        }
        woke == Woke::Stopped || self.stop.is_stopped()
    }

    /// Log a failed read of a wake signal, once per streak.
    fn wake_read_failed(&self, e: &PoolError) {
        if !self.wake_failing.swap(true, Ordering::SeqCst) {
            tracing::warn!(
                "runner {}: could not read a wake signal; polling every {:?} until it reads \
                 again: {e}",
                self.info.id,
                self.config.poll_interval
            );
        }
    }

    /// The runner's identity.
    pub fn info(&self) -> &RunnerInfo {
        &self.info
    }

    /// Its configuration.
    pub fn config(&self) -> &RunnerConfig {
        &self.config
    }

    /// A handle that stops the runner at its next poll.
    pub fn stop_handle(&self) -> RunnerStop {
        self.stop.clone()
    }

    /// The pause the runner saw at its last poll (or its start), if one is active.
    pub fn pause(&self) -> Option<Pause> {
        self.memory().pause.clone()
    }

    /// Whether any item's phase run is working: `pending`, `running` or `cancelling`, or
    /// dead and waiting for a resume. A run at a gate or suspended for a pool place
    /// doesn't count, though it may go on while paused when the pause allows started runs.
    /// See [`queue_busy`].
    pub fn busy(&self, now: DateTime<Utc>) -> Result<bool, QueueError> {
        queue_busy(self.stores.queue.as_ref(), self.stores.runs.as_ref(), now)
    }

    /// The admission holds the runner keeps now, one per held pool.
    pub fn holds(&self) -> Vec<PoolHold> {
        let mut holds: Vec<PoolHold> = self.memory().holds.values().cloned().collect();
        holds.sort_by(|a, b| a.pool.cmp(&b.pool));
        holds
    }

    /// The items whose start the host held ([`QueueHost::may_start`]), or couldn't answer
    /// about, at the last poll, by item id, with the reason it gave: the per-item
    /// counterpart of [`holds`](Self::holds).
    ///
    /// Another process reads them from the store, with
    /// [`RunnerRecord::start_holds_at`](crate::RunnerRecord::start_holds_at). Every heartbeat
    /// stores them, with each reason shortened to 500 characters; a poll's heartbeat comes
    /// before its starts, so the stored list may be one poll old.
    pub fn start_holds(&self) -> Vec<StartHold> {
        let mut holds: Vec<StartHold> = self.memory().start_holds.values().cloned().collect();
        holds.sort_by_key(|hold| hold.item);
        holds
    }

    /// Run one poll at `now`: heartbeat, renew, reap, then grant and advance in rounds (see
    /// [`max_rounds`](RunnerConfig::max_rounds)). Tests drive the runner
    /// with it and a fixed clock; [`run`](Self::run) calls it in a loop.
    ///
    /// A failure on one item, run or pool is logged and the poll goes on. Errors:
    /// [`QueueError::RunnerHeld`] when another runner took the lease over, before the poll or
    /// during it (the runner must stop), and the runner store's errors on the heartbeat.
    ///
    /// The lease is renewed from a second thread until the poll returns, at `now` plus the
    /// time passed since the call.
    pub fn poll_once(&self, now: DateTime<Utc>) -> Result<PollReport, QueueError> {
        let mut report = PollReport::default();
        if self.stop.is_stopped() || self.memory().released {
            report.stop = true;
            return Ok(report);
        }

        {
            let mut memory = self.memory();
            memory.clock = PollClock::start(now);
            memory
                .holds
                .retain(|_, hold| hold.until.is_some_and(|until| until > now));
        }
        match self.beat(now)? {
            Fenced::Applied(beat) => {
                {
                    // Asked for since the last poll, or during it.
                    let mut memory = self.memory();
                    if std::mem::take(&mut memory.drop_holds) {
                        tracing::info!(
                            "runner {}: asked to drop its admission holds ({})",
                            self.info.id,
                            memory.holds.len()
                        );
                        memory.holds.clear();
                    }
                }
                if beat.stop_requested {
                    tracing::info!("runner {}: a stop was asked for", self.info.id);
                    report.stop = true;
                    return Ok(report);
                }
                self.see_pause(beat.paused);
            }
            Fenced::Stale => return self.end_without_lease(report),
        }

        self.keeping_lease(|| self.work(now, &mut report));
        if self.lease_lost() {
            return self.end_without_lease(report);
        }
        Ok(report)
    }

    /// The steps of a poll after its heartbeat, up to the one that finds the lease gone:
    /// renew and reap once, then grant and advance in rounds while advance moved an item,
    /// up to [`max_rounds`](RunnerConfig::max_rounds).
    fn work(&self, now: DateTime<Utc>, report: &mut PollReport) {
        let reapable = self.renew_live(now);
        if self.lease_lost() {
            return;
        }
        self.reap(now, reapable, report);
        if self.lease_lost() {
            return;
        }
        for _ in 0..self.config.max_rounds.max(1) {
            self.grant(now, report);
            if self.lease_lost() {
                return;
            }
            let moved = self.advance(now, report);
            if moved == 0 || self.lease_lost() {
                return;
            }
        }
    }

    /// Poll every [`poll_interval`](RunnerConfig::poll_interval), and as soon as a
    /// [watched](Self::watch) wake signal goes up, until stopped (by [`RunnerStop::stop`]
    /// or [`RunnerStore::request_stop`]), then give the lease up with
    /// [`shutdown`](Self::shutdown). Runs keep going.
    ///
    /// The signals are read before each poll, so an event during a poll starts the next
    /// one at once, though never sooner than [`min_poll_gap`](RunnerConfig::min_poll_gap)
    /// after the poll started. See [`wait_for_next_poll`](Self::wait_for_next_poll).
    ///
    /// Errors: those of [`poll_once`](Self::poll_once), after giving the lease up.
    pub fn run(&self) -> Result<(), QueueError> {
        let result = loop {
            let mark = self.wake_mark();
            let started = std::time::Instant::now();
            match self.poll_once(Utc::now()) {
                Ok(report) if report.stop => break Ok(()),
                Ok(_) => {}
                Err(e) => break Err(e),
            }
            if self.wait_for_next_poll(&mark, started) {
                break Ok(());
            }
        };
        let shutdown = self.shutdown(Utc::now());
        result.and(shutdown)
    }

    /// Give the runner lease up at `now`, so another runner may start at once, and emit
    /// `queue.runner_stopped`. Runs it started keep going, with their places. A second
    /// call does nothing.
    pub fn shutdown(&self, now: DateTime<Utc>) -> Result<(), QueueError> {
        let lease = {
            let mut memory = self.memory();
            self.stop.stop();
            // Released already, or lost to another runner: nothing to give up.
            if memory.released {
                return Ok(());
            }
            memory.released = true;
            memory.lease.clone()
        };
        if self.stores.runner.release_runner(&lease, now)?.is_stale() {
            tracing::warn!(
                "runner {}: its lease was already gone when it stopped",
                self.info.id
            );
        }
        self.notify(vec![QueueEvent::RunnerStopped {
            runner: self.info.id.clone(),
        }]);
        Ok(())
    }

    /// Sleep until `deadline` in slices of at most 50 ms; `true` when a stop was asked for.
    fn sleep_until(&self, deadline: std::time::Instant) -> bool {
        loop {
            if self.stop.is_stopped() {
                return true;
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return false;
            }
            std::thread::sleep(left.min(std::time::Duration::from_millis(50)));
        }
    }

    // -----------------------------------------------------------------------
    // Shared helpers
    // -----------------------------------------------------------------------

    fn memory(&self) -> MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The claimant the runner claims items as.
    fn claimant(&self) -> Claimant {
        Claimant::agent(RUNNER_CLAIMANT)
    }

    /// Deliver `events` through the host, in order. A failure is logged.
    fn notify(&self, events: Vec<QueueEvent>) {
        for event in events {
            if let Err(e) = self.host.notify(&event) {
                tracing::warn!("runner: could not deliver {}: {e}", event.name());
            }
        }
    }

    fn phase_def(&self, name: &PhaseName) -> Result<PhaseDef, QueueError> {
        self.host
            .phases()
            .get(name)
            .cloned()
            .ok_or_else(|| QueueError::UnknownPhase(name.clone()))
    }

    fn decode(&self, item: &StoredItem) -> Result<QueueItem<P>, QueueError> {
        item.decode::<P>()
    }

    /// Ask the host `question` about `item`. An error (the host's, or a payload the host
    /// can't be shown) goes to `on_error`, whose answer stands in for the host's.
    fn ask_host<T>(
        &self,
        item: &StoredItem,
        question: impl FnOnce(&QueueItem<P>) -> Result<T, QueueError>,
        on_error: impl FnOnce(QueueError) -> T,
    ) -> T {
        self.decode(item)
            .and_then(|decoded| question(&decoded))
            .unwrap_or_else(on_error)
    }

    /// The host's [`pool_priority`](QueueHost::pool_priority) for the decoded `item` in the
    /// phase `def`, raised to [`HOST_PRIORITY_MIN`](crate::HOST_PRIORITY_MIN). Never asked
    /// for a run whose gate was answered, or for the item's wait for its gate place: those
    /// keep [`QueueItem::gate_place`]'s priority, ahead of every answer.
    fn decoded_priority(
        &self,
        item: &QueueItem<P>,
        def: &PhaseDef,
        waiting_since: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> i64 {
        floor_priority(self.host.pool_priority(item, def, waiting_since, now))
    }

    /// [`decoded_priority`](Self::decoded_priority) for the stored `item`. A payload that
    /// can't be read gives the item's position (logged).
    fn host_priority(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        waiting_since: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> i64 {
        match self.decode_for_ranking(item, def) {
            Some(decoded) => self.decoded_priority(&decoded, def, waiting_since, now),
            None => item.position,
        }
    }

    /// `item` decoded to be shown to the host's [`pool_priority`](QueueHost::pool_priority)
    /// in the phase `def`. A payload that can't be read is logged, and gives `None`: the
    /// caller ranks the item by its position.
    fn decode_for_ranking(&self, item: &StoredItem, def: &PhaseDef) -> Option<QueueItem<P>> {
        self.decode(item)
            .map_err(|e| {
                tracing::warn!(
                    "runner: could not ask the host for item {}'s pool priority in phase {}; \
                     using its position: {}",
                    item.id,
                    def.name,
                    with_causes(&e)
                );
            })
            .ok()
    }

    /// The priority a run resumes with when it isn't resuming for a gate place: the host's
    /// answer for its item and the phase `def` the item is in, the item's position when it is
    /// in no phase, and 0 for a run of no item.
    fn run_priority(
        &self,
        item: Option<&StoredItem>,
        def: Option<&PhaseDef>,
        now: DateTime<Utc>,
    ) -> i64 {
        match (item, def) {
            (Some(item), Some(def)) => self.host_priority(item, def, None, now),
            (Some(item), None) => item.position,
            (None, _) => 0,
        }
    }

    /// Whether agents run in `pool`: known at the start, by key or by a pattern, or learned
    /// since from the host's answers.
    fn is_agent_pool(&self, pool: &PoolKey) -> bool {
        self.agent_pools.iter().any(|known| known.covers(pool))
            || self.memory().agent_pools.contains(pool)
    }

    /// Remember that agents run in `pool`, an item's pool for the phase `def`, when the
    /// phase runs agents.
    fn learn_agent_pool(&self, def: &PhaseDef, pool: &PoolKey) {
        if def.runs_agents && !self.is_agent_pool(pool) {
            self.memory().agent_pools.insert(pool.clone());
        }
    }

    /// Learn the agent pools of the items already in a phase that runs agents, so a run of
    /// an earlier runner that waits in one is known to wait for an agent place. Each failure
    /// is logged.
    fn learn_agent_pools(&self) {
        let items = match self.stores.queue.list_open() {
            Ok(items) => items,
            Err(e) => return tracing::warn!("runner: could not list the queue: {e}"),
        };
        for item in &items {
            if let Err(e) = self.run_agent_pool(Some(item)) {
                tracing::warn!(
                    "runner: could not find the agent pool of item {}: {}",
                    item.id,
                    with_causes(&e)
                );
            }
        }
    }

    /// The pool `item` takes its place in for the phase `def`, as the host answers now. A
    /// payload that can't be read gives the phase's own pool: the start reports it.
    fn item_pool(&self, item: &StoredItem, def: &PhaseDef) -> Result<PoolKey, QueueError> {
        let Ok(decoded) = self.decode(item) else {
            return Ok(def.pool.clone());
        };
        let pool = self.host.pool(&decoded, def)?;
        self.learn_agent_pool(def, &pool);
        Ok(pool)
    }

    /// The pool a run of `item`'s phase `def` takes its agent places from: `None`, without
    /// asking the host, for a phase that runs no agents.
    fn item_agent_pool(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
    ) -> Result<Option<PoolKey>, QueueError> {
        def.runs_agents
            .then(|| self.item_pool(item, def))
            .transpose()
    }

    /// [`item_agent_pool`](Self::item_agent_pool) for the phase `item` is in; `None` for a
    /// run of no item.
    fn run_agent_pool(&self, item: Option<&StoredItem>) -> Result<Option<PoolKey>, QueueError> {
        let Some(item) = item else {
            return Ok(None);
        };
        match self.phase_def_of(item)? {
            Some(def) => self.item_agent_pool(item, &def),
            None => Ok(None),
        }
    }

    /// The agent pool to pass when starting or resuming a run of the phase `def` (`None` for a
    /// run of no item, or of an item in no phase), given the one the runner knows for it. A
    /// phase that runs no agents passes [`NO_AGENT_POOL`]: `None` would mean the engine's own
    /// agent pool. Only for a [`RunStart`](crate::RunStart) or [`RunResume`](crate::RunResume):
    /// admission and the pool store need the real pool.
    fn passed_agent_pool(def: Option<&PhaseDef>, agent_pool: Option<PoolKey>) -> Option<PoolKey> {
        match def {
            Some(def) if !def.runs_agents => Some(PoolKey::new(NO_AGENT_POOL)),
            _ => agent_pool,
        }
    }

    /// `item`'s pool for the phase `def`, and its place there if it holds one. A place taken
    /// for this phase decides the pool, and the host isn't asked, so the place keeps the key
    /// it was taken with. Otherwise the host chooses, and a place the item holds there counts
    /// whatever phase it was taken for: a pool knows a holder by its item only.
    fn pool_and_place(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        statuses: &[PoolStatus],
    ) -> Result<(PoolKey, Option<Place>), QueueError> {
        if let Some(place) = phase_place(statuses, &item.id, &def.name) {
            return Ok((place.pool.clone(), Some(place)));
        }
        let pool = self.item_pool(item, def)?;
        let place = item_place(statuses, &pool, &item.id);
        Ok((pool, place))
    }

    /// The place `item` holds for the phase `def`. The pool of a run that gives its place back
    /// at gates is stored with the item. When the host has to be asked for the
    /// pool and can't answer, that is logged and no place is found.
    fn held_place(
        &self,
        item: &StoredItem,
        def: &PhaseDef,
        statuses: &[PoolStatus],
    ) -> Option<Place> {
        if let Some(pool) = item.gate_pool() {
            return item_place(statuses, pool, &item.id);
        }
        match self.pool_and_place(item, def, statuses) {
            Ok((_, place)) => place,
            Err(e) => {
                tracing::warn!(
                    "runner: could not ask the host which pool item {}'s place for phase {} is \
                     in: {}",
                    item.id,
                    def.name,
                    with_causes(&e)
                );
                None
            }
        }
    }

    /// Remember `pause` (the one active now, if any), announcing a change: `queue.paused`
    /// for a new or changed pause, `queue.resumed` when it is gone.
    fn see_pause(&self, pause: Option<Pause>) {
        let before = std::mem::replace(&mut self.memory().pause, pause.clone());
        let event = match (before, pause) {
            (before, Some(pause)) if before.as_ref() != Some(&pause) => {
                tracing::info!(
                    "runner {}: paused since {}: {}",
                    self.info.id,
                    pause.since,
                    pause.reason
                );
                QueueEvent::Paused {
                    runner: self.info.id.clone(),
                    reason: pause.reason,
                    since: pause.since,
                    until: pause.until,
                    allow: pause.allow,
                }
            }
            (Some(_), None) => {
                tracing::info!("runner {}: the pause is over", self.info.id);
                QueueEvent::Resumed {
                    runner: self.info.id.clone(),
                }
            }
            _ => return,
        };
        self.notify(vec![event]);
    }

    /// The pause, when one is active at `now`.
    fn active_pause(&self, now: DateTime<Utc>) -> Option<Pause> {
        self.memory().pause.clone().filter(|p| p.is_active(now))
    }

    /// Whether the pause holds back a start of the phase `def` at `now`.
    fn pause_holds(&self, def: &PhaseDef, now: DateTime<Utc>) -> bool {
        self.active_pause(now).is_some_and(|p| p.holds(def))
    }

    /// Whether the pause holds back a grant to, and the resume of, a suspended run of `item`
    /// (or of no queue item) at `now` ([`Pause::holds_run`]).
    fn pause_holds_run(
        &self,
        item: Option<&StoredItem>,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        let Some(pause) = self.active_pause(now) else {
            return Ok(false);
        };
        let def = match item {
            Some(item) => self.phase_def_of(item)?,
            None => None,
        };
        Ok(pause.holds_run(def.as_ref()))
    }

    /// Whether grants in `pool` are held by an admission refusal at `now`.
    fn hold_active(&self, pool: &PoolKey, now: DateTime<Utc>) -> bool {
        self.memory()
            .holds
            .get(pool)
            .is_some_and(|hold| hold.until.is_none_or(|until| until > now))
    }

    /// Hold grants in `pool`: the host refused admission.
    fn set_hold(&self, pool: &PoolKey, until: Option<DateTime<Utc>>, reason: String) {
        tracing::info!(
            "runner: admission held for pool {pool}{}: {reason}",
            until.map_or(String::new(), |u| format!(" until {u}"))
        );
        self.memory().holds.insert(
            pool.clone(),
            PoolHold {
                pool: pool.clone(),
                until,
                reason,
            },
        );
    }

    /// Note that the runner started or resumed `run_id` at `now`.
    fn mark_started(&self, run_id: &str, now: DateTime<Utc>) {
        self.memory().started_at.insert(run_id.to_string(), now);
    }

    /// Whether the runner started or resumed `run_id` less than `start_grace` before `now`.
    fn recently_started(&self, run_id: &str, now: DateTime<Utc>) -> bool {
        self.memory()
            .started_at
            .get(run_id)
            .is_some_and(|t| now - *t < self.config.start_grace)
    }

    /// Note that a person's retry resumed the ended run `run_id` at `now`.
    fn mark_reopening(&self, run_id: &str, now: DateTime<Utc>) {
        self.memory().reopening.insert(run_id.to_string(), now);
    }

    /// Whether `run_id` is an ended run a retry resumed less than `start_grace` before
    /// `now`, so its ending is from before the resume.
    fn reopening(&self, run_id: &str, now: DateTime<Utc>) -> bool {
        let mut memory = self.memory();
        let grace = self.config.start_grace;
        memory.reopening.retain(|_, t| now - *t < grace);
        memory.reopening.contains_key(run_id)
    }

    /// Apply `change` to `item` and store it, with up to two retries on a stale revision
    /// (re-reading the item each time), then deliver the change's events. `None` when the
    /// item is gone or stayed stale.
    fn update_item(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
        mut change: impl FnMut(&mut StoredItem) -> Result<Vec<QueueEvent>, QueueError>,
    ) -> Result<Option<StoredItem>, QueueError> {
        self.update_item_if(item, now, |it| change(it).map(Some))
    }

    /// [`update_item`](Self::update_item) for a change that may find nothing to do: when
    /// `change` returns `None` for the current copy, nothing is written and the result is
    /// `None`.
    fn update_item_if(
        &self,
        item: &StoredItem,
        now: DateTime<Utc>,
        mut change: impl FnMut(&mut StoredItem) -> Result<Option<Vec<QueueEvent>>, QueueError>,
    ) -> Result<Option<StoredItem>, QueueError> {
        let mut current = item.clone();
        for _ in 0..3 {
            let mut next = current.clone();
            let Some(events) = change(&mut next)? else {
                return Ok(None);
            };
            match self.stores.queue.update(&next, now)? {
                Fenced::Applied(stored) => {
                    self.notify(events);
                    return Ok(Some(stored));
                }
                Fenced::Stale => match self.stores.queue.get(&item.id)? {
                    Some(fresh) => current = fresh,
                    None => return Ok(None),
                },
            }
        }
        tracing::warn!(
            "runner: item {} kept changing under it; trying next poll",
            item.id
        );
        Ok(None)
    }

    /// Call `f` with a [`RunEnder`] over the runner's stores that knows the runs it just
    /// started.
    fn with_ender<T>(&self, f: impl FnOnce(&RunEnder<'_>) -> T) -> T {
        let recently_started =
            |run_id: &str, now: DateTime<Utc>| self.recently_started(run_id, now);
        let ender = RunEnder::new(&*self.stores.runs, &*self.stores.pools)
            .with_recently_started(&recently_started);
        f(&ender)
    }

    fn get_run(&self, run_id: &str) -> Result<Option<WorkflowRun>, QueueError> {
        self.stores.runs.get_run(run_id).map_err(flow_err)
    }

    /// The root of `run_id`'s run tree, through `parent_workflow_run_id`.
    fn root_of(&self, run_id: &str) -> Result<String, QueueError> {
        let Some(run) = self.get_run(run_id)? else {
            return Ok(run_id.to_string());
        };
        reap::root_among(&run, &HashMap::new(), &mut HashMap::new(), |id| {
            self.get_run(id)
        })
    }

    /// The definition of the phase `item` is in, if it is in one.
    fn phase_def_of(&self, item: &StoredItem) -> Result<Option<PhaseDef>, QueueError> {
        item.current_phase()
            .map(|name| self.phase_def(name))
            .transpose()
    }

    /// Whether the run `run_id` (of `item`, when it has one) may be resumed into the
    /// agent pool `pool` at `now`: no hold is active and the host admits it. A refusal is
    /// recorded as a hold.
    fn admit_resume(
        &self,
        item: Option<&StoredItem>,
        run_id: &str,
        pool: &PoolKey,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        if self.hold_active(pool, now) {
            return Ok(false);
        }
        let admission = match item {
            Some(item) => self.host.admit(&self.decode(item)?, pool, now)?,
            None => self.host.admit_run(run_id, pool, now)?,
        };
        match admission {
            Admission::Held { until, reason } => {
                self.set_hold(pool, until, reason);
                Ok(false)
            }
            Admission::Admitted => Ok(true),
        }
    }

    /// The pools' status at `now`, or `None` (logged) when it can't be read.
    fn pool_statuses(&self, now: DateTime<Utc>) -> Option<Vec<PoolStatus>> {
        self.stores
            .pools
            .status(now)
            .map_err(|e| tracing::warn!("runner: could not read the pools: {e}"))
            .ok()
    }

    /// The queue's open items and the pools' status at `now`, or `None` (logged) when either
    /// can't be read.
    fn snapshot(&self, now: DateTime<Utc>) -> Option<(Vec<StoredItem>, Vec<PoolStatus>)> {
        let items = self
            .stores
            .queue
            .list_open()
            .map_err(|e| tracing::warn!("runner: could not list the queue: {e}"))
            .ok()?;
        Some((items, self.pool_statuses(now)?))
    }

    /// Give `place` back, if there is one. A place already gone is fine.
    fn release_place(&self, place: Option<&Place>) -> Result<(), QueueError> {
        if let Some(place) = place {
            if self
                .stores
                .pools
                .release(place)
                .map_err(pool_err)?
                .is_stale()
            {
                tracing::debug!("runner: a place in pool {} was already gone", place.pool);
            }
        }
        Ok(())
    }

    /// Take `item`, which leaves its phase's run, out of the line it waited in for the place
    /// that run gave back at a gate.
    fn leave_gate_line(&self, item: &StoredItem) -> Result<(), QueueError> {
        if let Some(gate) = item.gate_place() {
            self.stores
                .pools
                .cancel_wait(&gate.pool, &gate.holder)
                .map_err(pool_err)?;
        }
        Ok(())
    }

    /// Claim `item` for the runner, delivering the events of an expired claim the claim
    /// ended and, when the claim is a new one, `ClaimStarted`.
    fn take_claim(&self, item: ItemId, now: DateTime<Utc>) -> Result<ClaimOutcome, QueueError> {
        let lease = self.config.claim_lease;
        let claimed = self
            .stores
            .queue
            .claim(&item, &self.claimant(), lease, now)?;
        if let Some(expired) = &claimed.expired {
            self.notify(expired.events());
        }
        if let ClaimOutcome::Granted(claim) = &claimed.outcome {
            if claim.since == crate::item::truncate(now) {
                self.notify(vec![QueueEvent::ClaimStarted {
                    item,
                    claimant: claim.claimant.clone(),
                }]);
            }
        }
        Ok(claimed.outcome)
    }

    /// Renew `claim`. `None`, logged, when it was gone.
    fn renew_item_claim(
        &self,
        claim: &Claim,
        now: DateTime<Utc>,
    ) -> Result<Option<Claim>, QueueError> {
        let lease = self.config.claim_lease;
        let renewed = self.stores.queue.renew_claim(claim, lease, now)?.applied();
        if renewed.is_none() {
            tracing::warn!("runner: item {}'s claim was gone when renewed", claim.item);
        }
        Ok(renewed)
    }

    /// Renew `item`'s `place`. A place that was gone is logged.
    fn renew_item_place(
        &self,
        item: &ItemId,
        place: &Place,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let lease = self.config.place_lease;
        if self
            .stores
            .pools
            .renew(place, lease, now)
            .map_err(pool_err)?
            .is_stale()
        {
            tracing::warn!(
                "runner: item {item}'s place in pool {} was gone when renewed",
                place.pool
            );
        }
        Ok(())
    }

    /// End `claim`, if there is one, with `end`, and deliver the claim's events.
    fn end_claim(
        &self,
        claim: Option<&Claim>,
        end: ClaimEnd,
        now: DateTime<Utc>,
    ) -> Result<(), QueueError> {
        let Some(claim) = claim else {
            return Ok(());
        };
        if let Some(ended) = self.stores.queue.end_claim(claim, end, now)?.applied() {
            self.notify(ended.events());
        }
        Ok(())
    }

    /// The runs waiting on a pool themselves (not through a descendant), as
    /// `(run, pool, step)`.
    fn own_resource_waits(&self) -> Result<Vec<(String, String, String)>, QueueError> {
        Ok(self
            .stores
            .runs
            .list_active_runs(&[WorkflowRunStatus::Waiting])
            .map_err(flow_err)?
            .into_iter()
            .filter_map(|run| own_resource_wait(&run))
            .map(|(run_id, pool, step)| (run_id, pool.to_string(), step))
            .collect())
    }
}

/// The item whose current phase run is `root`, if any.
fn item_of_root<'a>(items: &'a [StoredItem], root: &str) -> Option<&'a StoredItem> {
    items.iter().find(|item| item.phase_run() == Some(root))
}

/// Whether `holder` waits in `pool`, from a `status()` read.
fn is_waiting(statuses: &[PoolStatus], pool: &PoolKey, holder: &Holder) -> bool {
    statuses
        .iter()
        .filter(|s| &s.pool == pool)
        .flat_map(|s| s.waiters.iter())
        .any(|w| w.holder.same_as(holder))
}

/// The phase `item` is in, its step and its run, when the item is live: neither done nor
/// parked, in a phase that is running or gated, with a run.
fn live_phase(item: &StoredItem) -> Option<(&PhaseName, &PhaseStep, &str)> {
    if item.is_done() || item.is_parked() {
        return None;
    }
    match &item.phase {
        PhaseState::InPhase {
            name,
            step: step @ (PhaseStep::Running | PhaseStep::Gated { .. }),
            run_id: Some(run_id),
            ..
        } => Some((name, step, run_id.as_str())),
        _ => None,
    }
}

/// The pool wait `run` shows for itself: `(run, pool, step)`.
fn own_resource_wait(run: &WorkflowRun) -> Option<(String, PoolKey, String)> {
    match &run.waiting_on {
        Some(WaitingOn::Resource {
            run_id, pool, step, ..
        }) if *run_id == run.id && run.status == WorkflowRunStatus::Waiting => {
            Some((run_id.clone(), pool.clone(), step.clone()))
        }
        _ => None,
    }
}

/// The place `item` took for `phase`, in any pool, from a `status()` read.
fn phase_place(statuses: &[PoolStatus], item: &ItemId, phase: &PhaseName) -> Option<Place> {
    let id = item.to_string();
    statuses
        .iter()
        .flat_map(|s| s.places.iter())
        .find(|p| {
            matches!(&p.holder, Holder::QueueItem { item_id, phase: taken_for }
                if *item_id == id && taken_for == phase.as_str())
        })
        .cloned()
}

/// The place `item` holds in `pool`, whatever phase took it, from a `status()` read.
fn item_place(statuses: &[PoolStatus], pool: &PoolKey, item: &ItemId) -> Option<Place> {
    let id = item.to_string();
    statuses
        .iter()
        .filter(|s| &s.pool == pool)
        .flat_map(|s| s.places.iter())
        .find(|p| matches!(&p.holder, Holder::QueueItem { item_id, .. } if *item_id == id))
        .cloned()
}

/// `error`'s text followed by that of each error under it: a host's error keeps its cause
/// in [`source`](std::error::Error::source), which `Display` leaves out.
fn with_causes(error: &QueueError) -> String {
    let mut text = error.to_string();
    let mut cause = std::error::Error::source(error);
    while let Some(under) = cause {
        text = format!("{text}: {under}");
        cause = under.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stop_handle_is_shared() {
        let stop = RunnerStop::default();
        let other = stop.clone();
        assert!(!other.is_stopped());
        stop.stop();
        assert!(other.is_stopped());
    }

    #[test]
    fn defaults_match_the_design() {
        let config = RunnerConfig::default();
        assert_eq!(config.max_resumes, 3);
        assert_eq!(config.poll_interval, std::time::Duration::from_secs(5));
        assert_eq!(config.runner_lease, Duration::seconds(60));
    }
}
