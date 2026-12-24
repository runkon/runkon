//! Pool places at step boundaries (#284).
//!
//! A host that gives the engine a [`PoolStore`] (with
//! [`FlowEngineBuilder::pool_store`](crate::FlowEngineBuilder::pool_store)) makes every run
//! take and give back pool places as it moves from step to step. A run holds at most one
//! place of its own. Before a step runs, [`enter_step`] compares the pool the step needs
//! with the place the run holds:
//!
//! 1. the same pool: keep the place, so consecutive steps on one pool share it. Only while
//!    the pool has no more holders than its size now: when it has (its size was lowered, say),
//!    the place goes back and the run waits for one, as in 3. The store decides both in one
//!    step ([`PoolStore::reacquire`]), so only as many runs give way as are over the size. A
//!    place that is kept takes the new step's name;
//! 2. no pool: release the place, if any;
//! 3. another pool: release the place, then `acquire` the next. Granted: go on. Not
//!    granted: the run suspends ([`EngineError::Suspended`]), unless it is running its
//!    `always` block, where it waits in-process instead.
//!
//! A pool an ancestor run holds (a parent's `call workflow` or `foreach` place) is used
//! as it is: the child takes no place of its own for it, so a parent holding a capacity-1
//! pool never blocks its own child. The parent's next boundary comes after the child ended,
//! so that place stays held, whatever the pool's size, until then. A step that runs is never
//! stopped either.
//!
//! The run's place is renewed by the engine's lease-refresh thread and released when the
//! run ends or suspends, whatever the outcome. With no pool store nothing here does
//! anything.
//!
//! # External pools
//!
//! A place in an external pool ([`Place::external`], from
//! [`PoolSpec::external`](runkon_pool::PoolSpec::external)) means the step waits on an outside
//! source, such as a pull request's checks. Such a pool is unlimited, so the place is always
//! granted at once. While the run's own place is external, each step that uses it gets an
//! `external` wait of the run in [`RunStore`](crate::traits::persistence::RunStore)'s
//! `workflow_run_waits` ([`RunWaitKind::External`](crate::types::RunWaitKind::External)),
//! with the step's row and the pool's key as its detail:
//!
//! - The boundary notes the hold, and the first step row written after it opens the wait
//!   ([`open_external_wait`]): a step's row is written after its boundary. A step that
//!   reuses a row it wrote before (a `foreach` or `call workflow` resumed on its waiting row)
//!   opens it with that row.
//! - The next boundary closes it, also when it keeps the place, so each step gets a wait of
//!   its own (its retries share it). So does giving the place back for any other reason: a step with
//!   no pool or another one, a gate, and the run's end or suspension, cancelled included.
//! - A gate place, an inherited place and a place a host holds itself record nothing, nor
//!   does a run whose store records no waits. A failed write is logged and never fails the
//!   step.
//!
//! # A place held for the run tree
//!
//! Apart from its own places, a run tree may work under a place another holder has in some
//! pool ([`WorkflowExecConfig::gate_place`](crate::types::WorkflowExecConfig::gate_place)),
//! such as the queue item whose phase the run is. All runs of the tree share it through a
//! [`GateHold`]:
//!
//! - A step that does anything first makes sure the holder has the place ([`enter_step`],
//!   [`take_gate_place`]), and marks its run as working. When the pool is full the run
//!   suspends, or waits in-process in its `always` block, as for a place of its own. So it
//!   does when the pool has more holders than its size, which gives the holder's place back,
//!   but only while no other run of the tree works: the place is in use then.
//! - A run that waits at a gate for a person, or for its child runs, isn't working
//!   ([`enter_person_gate`], [`stop_working`]). The gate's poll loop gives the place back
//!   while no run of the tree works ([`release_idle_gate_place`]). Nothing else in the
//!   engine releases it: an answer and the release happen on one thread, one after the
//!   other, and the place's owner gives it back once the run has ended.
//! - A `call workflow` step that resumes its child doesn't ask for the place, so a child
//!   whose engine died at its gate gets back to the gate also while the pool is full.
//! - A step whose own pool is the gate place's uses that place.
//!
//! # Giving the place back during long tool calls
//!
//! An agent `call` step that holds a place of its own may give it back while its agent only
//! waits for tool calls ([`LongToolCalls`], off by default). The engine puts a
//! [`ToolCallReporter`](crate::extensions::ToolCallReporter) in the step's
//! `ActionParams.extensions`, and the executor reports its agent's tool calls to it:
//!
//! - While every open call has gone on longer than the threshold and none runs a subagent,
//!   the place is released, so the pool may grant it and `status` doesn't list the run.
//! - When that stops being true (a call ended, or a new one started), the run takes the
//!   place back with [`PoolStore::reinstate`], whatever the pool's size, and its agent never
//!   waits. The pool may then hold more places than its size; it grants nobody until it is
//!   below it again, and a run over the size gives way at its next step boundary.
//! - Only a place the run holds itself for one agent is given back: not a `parallel`
//!   block's, a parent's, the gate place, or one in an unlimited pool, which frees nothing
//!   (and, for an external pool, would split the step's external wait).
//! - When the step ends, however it ends, no later report changes anything. A place given
//!   back by then stays given back: the run holds none, and its next step that needs the
//!   pool asks for one at its boundary (a retry of the step does so too, before it starts).

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use runkon_pool::{Fenced, Holder, Place, PoolError, PoolStore};

use crate::cancellation::CancellationToken;
use crate::engine::ExecutionState;
use crate::engine_error::{EngineError, Result};
use crate::extensions::ToolCallListener;
use crate::status::WorkflowRunStatus;
use crate::traits::persistence::{walk_ancestors, WorkflowPersistence};
use crate::types::{
    GatePlace, NewRunWait, PauseRequest, PoolKey, RunSuspension, RunWaitKind, SuspensionKind,
    WaitingOn, NO_AGENT_POOL,
};

/// The agent pool's key when the host doesn't name one.
pub const DEFAULT_AGENT_POOL: &str = "agent";

/// Whether an agent `call` step gives its pool place back while its agent waits for long
/// tool calls. See the module docs, "Giving the place back during long tool calls".
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LongToolCalls {
    /// Keep the place for the whole step (the default).
    #[default]
    Hold,
    /// Give the place back while every open tool call of the agent has gone on longer than
    /// this, and none runs a subagent. Take it back as soon as that stops being true.
    GiveBackAfter(Duration),
}

/// The pool store a host gave the engine, and the key of its agent pool.
pub struct PoolConfig {
    store: Arc<dyn PoolStore>,
    agent_pool: PoolKey,
    long_tool_calls: LongToolCalls,
}

impl PoolConfig {
    /// A config for `store`, with `agent_pool` as the pool agent `call` steps and
    /// `parallel` blocks take a place in when they declare none.
    pub fn new(store: Arc<dyn PoolStore>, agent_pool: impl Into<PoolKey>) -> Self {
        Self {
            store,
            agent_pool: agent_pool.into(),
            long_tool_calls: LongToolCalls::Hold,
        }
    }

    /// Whether agent steps give their place back during long tool calls, for runs that don't
    /// choose ([`WorkflowExecConfig::long_tool_calls`](crate::types::WorkflowExecConfig::long_tool_calls)).
    /// [`LongToolCalls::Hold`] by default.
    pub fn with_long_tool_calls(mut self, long_tool_calls: LongToolCalls) -> Self {
        self.long_tool_calls = long_tool_calls;
        self
    }

    /// Whether agent steps give their place back during long tool calls.
    pub fn long_tool_calls(&self) -> LongToolCalls {
        self.long_tool_calls
    }

    /// The pool store.
    pub fn store(&self) -> &Arc<dyn PoolStore> {
        &self.store
    }

    /// The agent pool's key.
    pub fn agent_pool(&self) -> &PoolKey {
        &self.agent_pool
    }
}

/// What the runs of one tree share about their root's
/// [`gate_place`](crate::types::WorkflowExecConfig::gate_place): where the place is, and which
/// of the runs are working. Empty (the default) for a tree without one.
///
/// Opaque to hosts, which only pass it on: it reaches a child run through
/// [`ChildWorkflowContext::gate_hold`](crate::ChildWorkflowContext::gate_hold).
#[derive(Clone, Default)]
pub struct GateHold(Option<Arc<SharedHold>>);

struct SharedHold {
    gate: GatePlace,
    /// Locked across the pool store's calls, so a run that starts to work and one that gives
    /// the place back never interleave.
    state: Mutex<HoldState>,
}

#[derive(Default)]
struct HoldState {
    place: HeldPlace,
    /// The ids of the tree's runs that are working.
    working: HashSet<String>,
}

/// What the engine knows about the gate place.
#[derive(Default)]
enum HeldPlace {
    /// Nothing yet: the holder may have had it before this engine started.
    #[default]
    Unknown,
    Held(Place),
    /// Given back, or not granted.
    Released,
}

impl GateHold {
    fn new(gate: GatePlace) -> Self {
        Self(Some(Arc::new(SharedHold {
            gate,
            state: Mutex::default(),
        })))
    }

    fn pool(&self) -> Option<&PoolKey> {
        self.0.as_ref().map(|shared| &shared.gate.pool)
    }
}

impl std::fmt::Debug for GateHold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("GateHold")
            .field(&self.0.as_ref().map(|shared| &shared.gate))
            .finish()
    }
}

impl SharedHold {
    fn lock(&self) -> MutexGuard<'_, HoldState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Make sure the holder has the place and note that the run works. `false` when the pool
    /// has no room: the holder then waits in its line.
    fn take(&self, state: &ExecutionState, config: &PoolConfig, step_name: &str) -> Result<bool> {
        let mut hold = self.lock();
        // An engine that lost the run would take the place, or give it back, behind the back
        // of the one that has it.
        state.verify_lease()?;
        let run_id = &state.workflow_run_id;
        let GatePlace {
            pool,
            holder,
            priority,
        } = &self.gate;
        let lease = place_lease(state.exec_config.lease_ttl_secs);
        let now = chrono::Utc::now();
        // Asked also when the place is known: it may have been reaped meanwhile, and the pool
        // may have shrunk. While another run of the tree works under the place it isn't given
        // back, whatever the pool's size.
        let in_use = hold.working.iter().any(|id| id != run_id);
        let place = if in_use {
            config.store.acquire(pool, holder, *priority, lease, now)
        } else {
            config.store.reacquire(pool, holder, *priority, lease, now)
        }
        .map_err(|e| pool_err(step_name, e))?;
        let Some(place) = place else {
            hold.place = HeldPlace::Released;
            hold.working.remove(run_id);
            return Ok(false);
        };
        hold.place = HeldPlace::Held(place);
        hold.working.insert(run_id.clone());
        Ok(true)
    }

    fn stop_working(&self, run_id: &str) {
        self.lock().working.remove(run_id);
    }

    /// Give the place back if no run of the tree works. A store error is logged, and the next
    /// call tries again.
    fn release_if_idle(&self, state: &ExecutionState, config: &PoolConfig) -> Result<()> {
        let mut hold = self.lock();
        if !hold.working.is_empty() || matches!(hold.place, HeldPlace::Released) {
            return Ok(());
        }
        // Only the engine that has the run may take the place from it.
        state.verify_lease()?;
        let GatePlace { pool, holder, .. } = &self.gate;
        let place = match &hold.place {
            HeldPlace::Held(place) => Ok(Some(place.clone())),
            _ => find_place(config, pool, holder),
        };
        let released = place.and_then(|place| match place {
            Some(place) => config.store.release(&place).map(Some),
            None => Ok(None),
        });
        hold.place = match released {
            Ok(None | Some(Fenced::Applied(()))) => {
                tracing::info!(
                    "run {}: waits for a person; the place in pool {pool} held for it by {} \
                     {:?} is free",
                    state.workflow_run_id,
                    holder.kind(),
                    holder.id()
                );
                HeldPlace::Released
            }
            // Not the place the holder has now, if it has one: look again.
            Ok(Some(Fenced::Stale)) => HeldPlace::Unknown,
            Err(e) => {
                tracing::warn!(
                    "run {}: could not give back the place in pool {pool} held for it while it \
                     waits for a person; trying again: {e}",
                    state.workflow_run_id
                );
                return Ok(());
            }
        };
        Ok(())
    }
}

/// The place `holder` has in `pool`, found through `status()` rather than `acquire`, which
/// would grant a place if one were free.
fn find_place(
    config: &PoolConfig,
    pool: &PoolKey,
    holder: &Holder,
) -> std::result::Result<Option<Place>, PoolError> {
    Ok(config
        .store
        .status(chrono::Utc::now())?
        .into_iter()
        .filter(|p| p.pool == *pool)
        .flat_map(|p| p.places)
        .find(|place| place.holder.same_as(holder)))
}

/// A run's pool places: the [`ExecutionState`] side of resource pools.
///
/// Hosts that build an `ExecutionState` by hand write `pools: Default::default()`; the
/// engine fills in its pool store when the run starts. With no pool store (the default)
/// steps take no places.
#[derive(Clone, Default)]
pub struct RunPools {
    config: Option<Arc<PoolConfig>>,
    /// The run's own place. Shared with the lease-refresh thread, which renews it under
    /// the same lock the step boundary releases it under.
    current: Arc<Mutex<Option<Place>>>,
    /// Pools the run's ancestors hold, which this run uses without taking a place.
    inherited: Vec<PoolKey>,
    /// Set while the run executes its `always` block (or the run is a child started from
    /// one): a full pool is waited for in-process instead of suspending the run.
    never_suspend: bool,
    /// A place granted to a descendant this resumed run waited on, as `(run_id, pool)`, from
    /// the wait stored on this run. Given back if this run suspends or ends before it reaches
    /// the step that resumes the descendant. `None` when that wait is missing (the host set
    /// the run to running first) or is the run's own; a run that suspends for a place then
    /// finds the descendant's in the stores ([`release_waiting_descendants`]).
    descendant_grant: Option<(String, PoolKey)>,
    /// The run tree's share of its root's gate place.
    gate: GateHold,
    /// The external wait of the run's own place, if it is in an external pool.
    external: Arc<Mutex<ExternalWait>>,
}

/// The `external` wait of a run whose own place is in an external pool: noted at the step
/// boundary, opened with the first step row written after it, and closed when the place is
/// given back or at the next boundary.
#[derive(Debug, Default)]
struct ExternalWait {
    /// The external pool the run holds a place in since the last boundary, while no step row
    /// has opened its wait yet.
    pending: Option<PoolKey>,
    /// The id of the open wait row.
    open: Option<String>,
}

impl RunPools {
    /// Whether the engine has a pool store, so steps take places.
    pub fn is_enabled(&self) -> bool {
        self.config.is_some()
    }

    /// The place the run holds of its own, if any.
    pub fn current_place(&self) -> Option<Place> {
        lock(&self.current).clone()
    }

    /// The pools the run's ancestors hold.
    pub fn inherited(&self) -> &[PoolKey] {
        &self.inherited
    }

    /// Whether a full pool is waited for in-process instead of suspending the run.
    pub fn never_suspend(&self) -> bool {
        self.never_suspend
    }

    /// The run tree's share of its root's gate place, empty when it has none.
    pub fn gate_hold(&self) -> &GateHold {
        &self.gate
    }

    pub(crate) fn set_gate_hold(&mut self, gate: GateHold) {
        self.gate = gate;
    }

    pub(crate) fn set_config(&mut self, config: Arc<PoolConfig>) {
        self.config = Some(config);
    }

    pub(crate) fn set_inherited(&mut self, pools: Vec<PoolKey>) {
        self.inherited = pools;
    }

    pub(crate) fn set_never_suspend(&mut self, never_suspend: bool) {
        self.never_suspend = never_suspend;
    }

    pub(crate) fn set_descendant_grant(&mut self, grant: Option<(String, PoolKey)>) {
        self.descendant_grant = grant;
    }

    /// Forget the descendant's grant: the step that resumes the descendant was reached,
    /// so the descendant takes its place itself.
    pub(crate) fn clear_descendant_grant(&mut self) {
        self.descendant_grant = None;
    }

    /// The pools a child run of this run uses without taking a place: this run's own
    /// place's pool and every pool its ancestors hold.
    pub(crate) fn held_for_children(&self) -> Vec<PoolKey> {
        let mut held = self.inherited.clone();
        if let Some(place) = lock(&self.current).as_ref() {
            if !held.contains(&place.pool) {
                held.push(place.pool.clone());
            }
        }
        held
    }

    /// The same pools and store with fresh per-run parts, for a forked child state.
    pub(crate) fn fork(&self) -> Self {
        Self {
            config: self.config.clone(),
            current: Arc::new(Mutex::new(None)),
            inherited: self.inherited.clone(),
            never_suspend: false,
            descendant_grant: None,
            gate: self.gate.clone(),
            external: Arc::default(),
        }
    }

    /// What the lease-refresh thread needs to renew the run's place, or `None` without a
    /// pool store.
    pub(crate) fn renewer(&self, lease_ttl_secs: i64) -> Option<PlaceRenewer> {
        Some(PlaceRenewer {
            config: Arc::clone(self.config.as_ref()?),
            current: Arc::clone(&self.current),
            lease: place_lease(lease_ttl_secs),
        })
    }
}

/// Renews a run's place from the lease-refresh thread.
pub(crate) struct PlaceRenewer {
    config: Arc<PoolConfig>,
    current: Arc<Mutex<Option<Place>>>,
    lease: chrono::Duration,
}

impl PlaceRenewer {
    /// Renew the run's place, if it holds one. A place that was reaped (`Stale`) is
    /// logged and forgotten, so the next step boundary takes a place again; a store error
    /// is logged and the place kept. Neither stops the run.
    pub(crate) fn renew(&self, run_id: &str) {
        let mut slot = lock(&self.current);
        let Some(place) = slot.as_ref() else {
            return;
        };
        match self
            .config
            .store
            .renew(place, self.lease, chrono::Utc::now())
        {
            Ok(Fenced::Applied(renewed)) => *slot = Some(renewed),
            Ok(Fenced::Stale) => {
                tracing::warn!(
                    "run {run_id}: its place in pool {} was reaped; the next step that \
                     needs the pool takes a place again",
                    place.pool
                );
                *slot = None;
            }
            Err(e) => tracing::warn!(
                "run {run_id}: could not renew its place in pool {}: {e}",
                place.pool
            ),
        }
    }
}

fn lock(m: &Mutex<Option<Place>>) -> MutexGuard<'_, Option<Place>> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn lock_external(state: &ExecutionState) -> MutexGuard<'_, ExternalWait> {
    state
        .pools
        .external
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// Close the run's open external wait, if any, and forget a hold no step row has opened yet.
/// A failed write is logged.
fn close_external_wait(state: &ExecutionState) {
    let open = {
        let mut external = lock_external(state);
        external.pending = None;
        external.open.take()
    };
    if let Some(wait_id) = open {
        close_wait_logged(state.persistence.as_ref(), &state.workflow_run_id, &wait_id);
    }
}

/// After a boundary: note the hold when the run's own place is in an external pool, so the
/// step's row opens its external wait.
fn note_external_hold(state: &ExecutionState) {
    let place = state.pools.current_place().filter(|place| place.external);
    if let Some(place) = place {
        lock_external(state).pending = Some(place.pool);
    }
}

/// Open the run's external wait for the step row `step_id`, when the step's boundary noted
/// a hold in an external pool and no row has opened it yet. Call it once the row is written,
/// or reused. A store that records no waits gets none, and a failed write is logged.
pub(crate) fn open_external_wait(state: &ExecutionState, step_id: &str) {
    let mut external = lock_external(state);
    let Some(pool) = external.pending.take() else {
        return;
    };
    external.open = open_wait_logged(state, RunWaitKind::External, Some(step_id), &pool);
}

/// A place's lease: the run's lease TTL, so a dead run's place expires with its lease and
/// `reap_expired` frees it.
fn place_lease(lease_ttl_secs: i64) -> chrono::Duration {
    chrono::Duration::seconds(lease_ttl_secs.max(1))
}

/// What a step needs before it runs.
#[derive(Clone, Copy, Debug)]
pub(crate) enum StepPool<'a> {
    /// No place: release the run's place (a gate, a `script` or `call workflow` with no
    /// `resource`).
    None,
    /// The step's `resource`, or no place when it declares none.
    Declared(Option<&'a str>),
    /// The step's `resource`, or the host's agent pool when it declares none (`call`,
    /// `parallel`). No place when that pool is [`NO_AGENT_POOL`].
    DeclaredOrAgent(Option<&'a str>),
}

/// The step boundary: keep, release or swap the run's place for the step `step_name`,
/// which needs `need`. A place in the pool the step needs is kept only while the pool isn't
/// over its size. Call it after the step's resume skip check and before its row is
/// written, so a skipped step takes no place.
///
/// The step does something, so the run tree's gate place is taken first, if it has one.
///
/// Returns `Err(EngineError::Suspended)` when the pool the step needs is full and the run
/// may suspend; the run then holds no place of its own (and gives back the places granted to
/// descendants it has not resumed yet, see [`suspension`]). A no-op without a pool store.
pub(crate) fn enter_step(
    state: &mut ExecutionState,
    step_name: &str,
    need: StepPool<'_>,
) -> Result<()> {
    enter_step_in(state, step_name, need).map(|_| ())
}

/// [`enter_step`], returning the pool the step resolved to need, if any (`None` also without
/// a pool store).
pub(crate) fn enter_step_in(
    state: &mut ExecutionState,
    step_name: &str,
    need: StepPool<'_>,
) -> Result<Option<PoolKey>> {
    take_gate_place(state, step_name)?;
    enter_own_pool_in(state, step_name, need)
}

/// [`enter_step`] for the run's own place alone, leaving the gate place as it is: for a step
/// that doesn't work itself, or asks for the gate place apart.
pub(crate) fn enter_own_pool(
    state: &mut ExecutionState,
    step_name: &str,
    need: StepPool<'_>,
) -> Result<()> {
    enter_own_pool_in(state, step_name, need).map(|_| ())
}

/// [`enter_own_pool`], returning the pool the step resolved to need, if any.
fn enter_own_pool_in(
    state: &mut ExecutionState,
    step_name: &str,
    need: StepPool<'_>,
) -> Result<Option<PoolKey>> {
    let Some(config) = state.pools.config.clone() else {
        return Ok(None);
    };
    // The step before this one waited on its outside source until now.
    close_external_wait(state);
    let pool = match need {
        StepPool::None | StepPool::Declared(None) => None,
        StepPool::Declared(Some(raw)) | StepPool::DeclaredOrAgent(Some(raw)) => {
            Some(resolve_key(state, step_name, raw)?)
        }
        StepPool::DeclaredOrAgent(None) => {
            let agent_pool = state.exec_config.agent_pool.as_ref();
            let agent_pool = agent_pool.unwrap_or(&config.agent_pool);
            (agent_pool.as_str() != NO_AGENT_POOL).then(|| agent_pool.clone())
        }
    };
    let held = state.pools.current_place().map(|place| place.pool);
    match &pool {
        None => release_current(state),
        // The run's own place comes first, also in a pool the run tree holds.
        Some(pool) if held.as_ref() == Some(pool) => acquire(state, &config, step_name, pool)?,
        Some(pool)
            if state.pools.inherited.contains(pool) || state.pools.gate.pool() == Some(pool) =>
        {
            release_current(state)
        }
        Some(pool) => {
            release_current(state);
            acquire(state, &config, step_name, pool)?
        }
    }
    note_external_hold(state);
    Ok(pool)
}

/// The boundary of a gate a person answers: the run gives its own place back and works no
/// more. The gate's poll loop then gives the gate place back
/// ([`release_idle_gate_place`]).
pub(crate) fn enter_person_gate(state: &mut ExecutionState, step_name: &str) -> Result<()> {
    enter_own_pool(state, step_name, StepPool::None)?;
    stop_working(state);
    Ok(())
}

/// Set up the run tree's share of the root's
/// [`gate_place`](crate::types::WorkflowExecConfig::gate_place). Does nothing for a run that
/// has a share already, as a child does, and without a pool store.
pub(crate) fn hold_gate_place(state: &mut ExecutionState) {
    let Some(gate) = state.exec_config.gate_place.clone() else {
        return;
    };
    if !state.pools.is_enabled() {
        tracing::warn!(
            "run {}: given a place in pool {} to give back at gates, but the engine has no \
             pool store; ignoring it",
            state.workflow_run_id,
            gate.pool
        );
    } else if state.pools.gate.0.is_none() {
        state.pools.gate = GateHold::new(gate);
    }
}

/// Make sure the run tree has its gate place before `step_name` does anything, and note that
/// the run works. When the pool is full, the run gives back its own place and, as in
/// [`enter_step`], suspends or waits in-process. A no-op without a gate place.
pub(crate) fn take_gate_place(state: &mut ExecutionState, step_name: &str) -> Result<()> {
    let (Some(config), Some(shared)) = (state.pools.config.clone(), state.pools.gate.0.clone())
    else {
        return Ok(());
    };
    if shared.take(state, &config, step_name)? {
        return Ok(());
    }
    release_current(state);
    let GatePlace { pool, holder, .. } = &shared.gate;
    if state.pools.never_suspend {
        return wait_in_process(state, &config, step_name, pool, holder, |state| {
            shared.take(state, &config, step_name)
        });
    }
    Err(suspension(state, pool, step_name))
}

/// Note that the run itself does nothing for now: it waits at a gate for a person or for its
/// child runs, which count for themselves, or it ended.
pub(crate) fn stop_working(state: &ExecutionState) {
    if let Some(shared) = &state.pools.gate.0 {
        shared.stop_working(&state.workflow_run_id);
    }
}

/// Give the run tree's gate place back while no run of the tree works. A gate for a person
/// calls it at each poll that finds no answer. Errors only when the run's lease was lost: the
/// place then belongs to the run's new engine.
pub(crate) fn release_idle_gate_place(state: &ExecutionState) -> Result<()> {
    match (&state.pools.config, &state.pools.gate.0) {
        (Some(config), Some(shared)) => shared.release_if_idle(state, config),
        _ => Ok(()),
    }
}

/// Resolve a templated pool key with the run's inputs.
fn resolve_key(state: &ExecutionState, step_name: &str, raw: &str) -> Result<PoolKey> {
    let key = crate::prompt_builder::substitute_variables_keep_literal(raw, &state.inputs);
    if key.contains("{{") {
        return Err(EngineError::Workflow(format!(
            "step '{step_name}': resource '{raw}' has an unresolved variable"
        )));
    }
    if key.trim().is_empty() {
        return Err(EngineError::Workflow(format!(
            "step '{step_name}': resource '{raw}' resolves to an empty pool key"
        )));
    }
    Ok(PoolKey::new(key))
}

fn pool_err(step_name: &str, e: PoolError) -> EngineError {
    match e {
        PoolError::UnknownPool(pool) => EngineError::Workflow(format!(
            "step '{step_name}': unknown pool {pool}: no pool spec matches it"
        )),
        other => EngineError::Persistence(format!("step '{step_name}': pool store: {other}")),
    }
}

/// Keep the run's place in `pool`, or take one; with no room, suspend (or, with
/// `never_suspend`, wait in-process). The run holds no place in another pool.
///
/// On an error the run still has the place it had, as far as the engine knows, and gives it
/// back when it ends.
fn acquire(
    state: &mut ExecutionState,
    config: &PoolConfig,
    step_name: &str,
    pool: &PoolKey,
) -> Result<()> {
    let holder = Holder::run(state.workflow_run_id.clone(), step_name);
    let try_acquire = |state: &ExecutionState| -> Result<bool> {
        // The call may give the place back, which by now may be that of the run's new engine.
        state.verify_lease()?;
        // Locked across the call, so the refresh thread doesn't renew a place given back.
        let mut slot = lock(&state.pools.current);
        let place = config
            .store
            .reacquire(
                pool,
                &holder,
                state.exec_config.pool_priority,
                place_lease(state.exec_config.lease_ttl_secs),
                chrono::Utc::now(),
            )
            .map_err(|e| pool_err(step_name, e))?;
        let granted = place.is_some();
        *slot = place;
        Ok(granted)
    };
    if try_acquire(state)? {
        tracing::debug!(
            "run {}: step '{step_name}' has a place in pool {pool}",
            state.workflow_run_id
        );
        return Ok(());
    }
    if state.pools.never_suspend {
        return wait_in_process(state, config, step_name, pool, &holder, try_acquire);
    }
    Err(suspension(state, pool, step_name))
}

/// The suspension of a run whose step `step_name` waits for a place in `pool`. A run never
/// waits while holding a place: those granted to descendants this run hasn't resumed yet are
/// given back first, the one the run was resumed for and any other the stores show.
fn suspension(state: &mut ExecutionState, pool: &PoolKey, step_name: &str) -> EngineError {
    release_descendant_grant(state);
    release_waiting_descendants(state);
    tracing::info!(
        "run {}: pool {pool} is full at step '{step_name}'; suspending the run",
        state.workflow_run_id
    );
    EngineError::Suspended(RunSuspension {
        run_id: state.workflow_run_id.clone(),
        kind: SuspensionKind::Pool { pool: pool.clone() },
        step: step_name.to_string(),
        since: chrono::Utc::now().to_rfc3339(),
    })
}

/// The suspension of a run whose tree was paused before `step_name`. As for a pool
/// suspension, the run gives back the places granted to descendants it hasn't resumed yet:
/// a paused run holds no place.
pub(crate) fn pause_suspension(
    state: &mut ExecutionState,
    step_name: &str,
    pause: &PauseRequest,
) -> EngineError {
    release_descendant_grant(state);
    release_waiting_descendants(state);
    tracing::info!(
        "run {}: paused by {} before step '{step_name}'",
        state.workflow_run_id,
        pause.by
    );
    EngineError::Suspended(RunSuspension {
        run_id: state.workflow_run_id.clone(),
        kind: SuspensionKind::Paused {
            by: pause.by.clone(),
            reason: pause.reason.clone(),
        },
        step: step_name.to_string(),
        since: chrono::Utc::now().to_rfc3339(),
    })
}

/// Leave the line of the pool `suspension` waits for, when this run is the one that waits
/// there: a paused run waits in no pool's line. Errors are logged: a waiter row left behind
/// expires with its lease.
pub(crate) fn leave_line(state: &ExecutionState, suspension: &RunSuspension) {
    let (Some(config), Some(pool)) = (state.pools.config.as_ref(), suspension.pool()) else {
        return;
    };
    if suspension.run_id != state.workflow_run_id {
        return;
    }
    let mut holders = vec![Holder::run(
        state.workflow_run_id.clone(),
        suspension.step.clone(),
    )];
    if let Some(shared) = state.pools.gate.0.as_ref() {
        if shared.gate.pool == *pool {
            holders.push(shared.gate.holder.clone());
        }
    }
    for holder in &holders {
        if let Err(e) = config.store.cancel_wait(pool, holder) {
            tracing::warn!(
                "run {}: could not leave the waiters of pool {pool}: {e}",
                state.workflow_run_id
            );
        }
    }
}

/// Wait in-process for a place (an `always` step never suspends): call `try_acquire` again
/// every `poll_interval` until it says the place was granted, checking for cancellation and
/// for the host's shutdown flag in between, also before the first sleep. The lease-refresh
/// thread keeps the run's lease alive meanwhile. A wait that ends this way gives up
/// `holder`'s waiter row and returns the cancel error; the flag cancels the run with
/// `EngineShutdown`.
///
/// The wait is recorded as a `pool` wait of the run (see
/// [`RunStore::open_run_wait`](crate::traits::persistence::RunStore::open_run_wait)), with
/// no step: the step's row is written after the step has its place. It is closed however the
/// wait ends. A failed write is logged and never fails the step.
fn wait_in_process(
    state: &ExecutionState,
    config: &PoolConfig,
    step_name: &str,
    pool: &PoolKey,
    holder: &Holder,
    try_acquire: impl Fn(&ExecutionState) -> Result<bool>,
) -> Result<()> {
    tracing::info!(
        "run {}: pool {pool} is full at step '{step_name}'; waiting for a place (always)",
        state.workflow_run_id
    );
    let wait_id = open_pool_wait(state, pool);
    let poll = state
        .exec_config
        .poll_interval
        .max(Duration::from_millis(10));
    let result = loop {
        let waited = state
            .sleep_unless_cancelled(poll)
            .and_then(|()| state.check_cancellation_throttled());
        if let Err(cancelled) = waited {
            if let Err(e) = config.store.cancel_wait(pool, holder) {
                tracing::warn!(
                    "run {}: could not leave the waiters of pool {pool}: {e}",
                    state.workflow_run_id
                );
            }
            break Err(cancelled);
        }
        match try_acquire(state) {
            Ok(true) => break Ok(()),
            Ok(false) => {}
            Err(e) => break Err(e),
        }
    };
    if let Some(wait_id) = wait_id {
        close_pool_wait(state, &wait_id);
    }
    result
}

/// Record that the run waits in-process for a place in `pool`: the id of the wait row, or
/// `None` when the store records no waits or the write failed (logged).
fn open_pool_wait(state: &ExecutionState, pool: &PoolKey) -> Option<String> {
    open_wait_logged(state, RunWaitKind::Pool, None, pool)
}

/// Close the wait [`open_pool_wait`] recorded. A failed write is logged.
fn close_pool_wait(state: &ExecutionState, wait_id: &str) {
    close_wait_logged(state.persistence.as_ref(), &state.workflow_run_id, wait_id);
}

/// Open a run wait of `kind` on `pool`, for `step_id` when the wait belongs to a step row.
/// The id of the wait row, or `None` when the store records no waits or the write failed
/// (logged). The one place a pool-related wait is built and opened.
fn open_wait_logged(
    state: &ExecutionState,
    kind: RunWaitKind,
    step_id: Option<&str>,
    pool: &PoolKey,
) -> Option<String> {
    if !state.persistence.records_waits() {
        return None;
    }
    let wait = NewRunWait {
        run_id: state.workflow_run_id.clone(),
        step_id: step_id.map(str::to_string),
        kind,
        detail: pool.as_str().to_string(),
        started_at: chrono::Utc::now(),
    };
    match state.persistence.open_run_wait(wait) {
        Ok(id) => id,
        Err(e) => {
            tracing::warn!(
                "run {}: could not record its {kind} wait on pool {pool}: {e}",
                state.workflow_run_id
            );
            None
        }
    }
}

/// Close the run wait `wait_id` of `run_id` now. A failed write is logged: waits are
/// reporting data and never fail a run.
pub(crate) fn close_wait_logged(
    persistence: &dyn WorkflowPersistence,
    run_id: &str,
    wait_id: &str,
) {
    if let Err(e) = persistence.close_run_wait(wait_id, chrono::Utc::now()) {
        tracing::warn!("run {run_id}: could not close its wait {wait_id}: {e}");
    }
}

/// The tool-call lender for the agent `call` step `step_name`, which resolved to need
/// `pool`, and which stops taking the place back once `cancellation` (the step's token: the
/// run's, or its timeout's child of it) is cancelled: `Some` when the run's setting gives places back during long tool calls and the
/// run holds a place of its own in `pool`. `None` otherwise (also without a pool store), and
/// the step keeps its place as it is.
pub(crate) fn tool_call_lender(
    state: &ExecutionState,
    step_name: &str,
    pool: Option<&PoolKey>,
    cancellation: CancellationToken,
) -> Option<Arc<ToolCallLender>> {
    let config = state.pools.config.as_ref()?;
    let setting = state
        .exec_config
        .long_tool_calls
        .unwrap_or(config.long_tool_calls);
    let LongToolCalls::GiveBackAfter(threshold) = setting else {
        return None;
    };
    let place = state.pools.current_place()?;
    if Some(&place.pool) != pool {
        return None;
    }
    // Giving back a place in an unlimited pool frees nothing.
    if is_unlimited(config, &place) {
        return None;
    }
    Some(Arc::new(ToolCallLender {
        config: Arc::clone(config),
        current: Arc::clone(&state.pools.current),
        pool: place.pool,
        holder: Holder::run(state.workflow_run_id.clone(), step_name),
        lease: place_lease(state.exec_config.lease_ttl_secs),
        threshold,
        cancellation,
        run_id: state.workflow_run_id.clone(),
        state: Mutex::default(),
    }))
}

/// Whether `place`'s pool is unlimited, as the store says now. An external pool always is. A
/// store that can't be read counts it as limited, and is logged.
fn is_unlimited(config: &PoolConfig, place: &Place) -> bool {
    if place.external {
        return true;
    }
    match config.store.sizes(chrono::Utc::now()) {
        Ok(sizes) => {
            runkon_pool::PoolSize::sizing(&sizes, &place.pool).is_some_and(|size| size.unlimited)
        }
        Err(e) => {
            tracing::warn!(
                "could not read pool {} to see whether it is unlimited: {e}",
                place.pool
            );
            false
        }
    }
}

/// Gives a `call` step's own place back while its agent only waits for long tool calls, and
/// takes it back with [`PoolStore::reinstate`] when that stops being true. One per dispatch
/// attempt; [`close`](Self::close) it when the dispatch returns.
///
/// Lock order: the lender's state, then the run's `current` slot. The lease-refresh thread and
/// [`release_current`] only take the slot.
pub(crate) struct ToolCallLender {
    config: Arc<PoolConfig>,
    current: Arc<Mutex<Option<Place>>>,
    pool: PoolKey,
    holder: Holder,
    lease: chrono::Duration,
    threshold: Duration,
    cancellation: CancellationToken,
    run_id: String,
    state: Mutex<LenderState>,
}

#[derive(Default)]
struct LenderState {
    /// The open tool calls by id: when each started, and whether it runs a subagent.
    open: HashMap<String, (Instant, bool)>,
    /// The place is given back.
    lent: bool,
    /// The step's dispatch returned: nothing changes any more.
    closed: bool,
}

impl LenderState {
    /// Whether the agent only waits: some call is open, and every open call has gone on
    /// longer than `threshold` and runs no subagent.
    fn waits(&self, threshold: Duration, now: Instant) -> bool {
        !self.open.is_empty()
            && self.open.values().all(|(started, runs_agent)| {
                !runs_agent && now.saturating_duration_since(*started) > threshold
            })
    }
}

impl ToolCallLender {
    fn lock(&self) -> MutexGuard<'_, LenderState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// How often [`evaluate`](Self::evaluate) runs while the step's agent works: a quarter of
    /// the threshold, at most a second and at least 10 ms.
    pub(crate) fn tick(&self) -> Duration {
        (self.threshold / 4)
            .min(Duration::from_secs(1))
            .max(Duration::from_millis(10))
    }

    /// Whether [`close`](Self::close) was called.
    pub(crate) fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Give the place back or take it back, as the open calls say. Called on every report and
    /// on every tick, which turns "has gone on longer than the threshold" into a give-back.
    pub(crate) fn evaluate(&self) {
        let mut state = self.lock();
        self.evaluate_locked(&mut state);
    }

    fn evaluate_locked(&self, state: &mut LenderState) {
        if state.closed {
            return;
        }
        let waits = state.waits(self.threshold, Instant::now());
        if waits && !state.lent {
            self.give_back(state);
        } else if !waits && state.lent && !self.cancellation.is_cancelled() {
            self.take_back(state);
        }
    }

    fn give_back(&self, state: &mut LenderState) {
        let mut slot = lock(&self.current);
        // A place reaped meanwhile: nothing to give back.
        let Some(place) = slot.take() else {
            return;
        };
        match self.config.store.release(&place) {
            Ok(Fenced::Applied(()) | Fenced::Stale) => {
                tracing::info!(
                    "run {}: gives its place in pool {} back while its agent waits for a tool \
                     call",
                    self.run_id,
                    self.pool
                );
                state.lent = true;
            }
            Err(e) => {
                tracing::warn!(
                    "run {}: could not give its place in pool {} back during a long tool \
                     call; trying again: {e}",
                    self.run_id,
                    self.pool
                );
                *slot = Some(place);
            }
        }
    }

    fn take_back(&self, state: &mut LenderState) {
        let mut slot = lock(&self.current);
        match self
            .config
            .store
            .reinstate(&self.pool, &self.holder, self.lease, chrono::Utc::now())
        {
            Ok(place) => {
                tracing::info!(
                    "run {}: takes its place in pool {} back; its agent works again",
                    self.run_id,
                    self.pool
                );
                *slot = Some(place);
                state.lent = false;
            }
            Err(e) => tracing::warn!(
                "run {}: could not take its place in pool {} back; trying again: {e}",
                self.run_id,
                self.pool
            ),
        }
    }

    /// The step's dispatch returned: later reports and ticks change nothing. Returns whether
    /// the place is given back, so the run holds none.
    pub(crate) fn close(&self) -> bool {
        let mut state = self.lock();
        state.closed = true;
        state.lent
    }
}

impl ToolCallListener for ToolCallLender {
    fn started(&self, id: &str, runs_agent: bool) {
        let mut state = self.lock();
        if state.closed {
            return;
        }
        state
            .open
            .insert(id.to_string(), (Instant::now(), runs_agent));
        self.evaluate_locked(&mut state);
    }

    fn ended(&self, id: &str) {
        let mut state = self.lock();
        if state.closed {
            return;
        }
        state.open.remove(id);
        self.evaluate_locked(&mut state);
    }
}

/// Run `lender`'s ticks on a thread of their own until it is closed.
pub(crate) fn spawn_lender_ticker(lender: &Arc<ToolCallLender>) {
    let lender = Arc::clone(lender);
    std::thread::spawn(move || {
        let tick = lender.tick();
        loop {
            std::thread::sleep(tick);
            if lender.is_closed() {
                return;
            }
            lender.evaluate();
        }
    });
}

/// The step part of the holder a run adopts its start place as, before any step runs.
pub(crate) const START_PLACE_PART: &str = "<start>";

/// Take over the place the run was given to start with
/// ([`WorkflowExecConfig::start_place`](crate::types::WorkflowExecConfig::start_place)),
/// with a fenced `transfer` to the run, and make it the run's own place. Call it once the
/// run's lease is taken and before its first step, so the first step that needs the pool
/// keeps the place, unless the pool is over its size by then, instead of waiting behind it.
///
/// The field is cleared whatever happens, so children (which copy the config) never adopt
/// it. A stale place or a store error is logged and the run goes on, taking places as
/// usual: a place left behind expires with its lease. A no-op without a pool store.
pub(crate) fn adopt_start_place(state: &mut ExecutionState) {
    let Some(place) = state.exec_config.start_place.take() else {
        return;
    };
    let Some(config) = state.pools.config.clone() else {
        tracing::warn!(
            "run {}: given a place in pool {} to start with, but the engine has no pool \
             store; ignoring it",
            state.workflow_run_id,
            place.pool
        );
        return;
    };
    let holder = Holder::run(state.workflow_run_id.clone(), START_PLACE_PART);
    let lease = place_lease(state.exec_config.lease_ttl_secs);
    match config
        .store
        .transfer(&place, &holder, lease, chrono::Utc::now())
    {
        Ok(Fenced::Applied(adopted)) => {
            release_current(state);
            tracing::debug!(
                "run {}: took over a place in pool {} from {} {:?}",
                state.workflow_run_id,
                adopted.pool,
                place.holder.kind(),
                place.holder.id()
            );
            *lock(&state.pools.current) = Some(adopted);
        }
        Ok(Fenced::Stale) => tracing::warn!(
            "run {}: the place in pool {} it was given to start with is gone; its steps \
             take places as usual",
            state.workflow_run_id,
            place.pool
        ),
        Err(e) => tracing::warn!(
            "run {}: could not take over the place in pool {} it was given to start with: \
             {e}; its steps take places as usual",
            state.workflow_run_id,
            place.pool
        ),
    }
}

/// Release the run's own place, if it holds one, closing its external wait. Errors are
/// logged: places are fenced, and one left behind expires with its lease.
pub(crate) fn release_current(state: &ExecutionState) {
    let Some(config) = state.pools.config.as_ref() else {
        return;
    };
    close_external_wait(state);
    let mut slot = lock(&state.pools.current);
    if let Some(place) = slot.take() {
        match config.store.release(&place) {
            Ok(Fenced::Applied(())) => {}
            Ok(Fenced::Stale) => tracing::debug!(
                "run {}: its place in pool {} was already gone",
                state.workflow_run_id,
                place.pool
            ),
            Err(e) => tracing::warn!(
                "run {}: could not release its place in pool {}: {e}",
                state.workflow_run_id,
                place.pool
            ),
        }
    }
}

/// Give back the place granted to the descendant this resumed run waited on, if it is
/// still unclaimed.
pub(crate) fn release_descendant_grant(state: &mut ExecutionState) {
    let Some((run_id, pool)) = state.pools.descendant_grant.take() else {
        return;
    };
    let Some(config) = state.pools.config.as_ref() else {
        return;
    };
    let holder = Holder::run(run_id.clone(), "");
    let place = match find_place(config, &pool, &holder) {
        Ok(place) => place,
        Err(e) => {
            tracing::warn!(
                "run {}: could not read pool {pool} to give back run {run_id}'s place: {e}",
                state.workflow_run_id
            );
            return;
        }
    };
    if let Some(place) = place {
        give_back(state, config, &place);
    }
}

/// Release `place`, granted to a descendant of this run. A store error is logged: the place
/// then expires with its lease.
fn give_back(state: &ExecutionState, config: &PoolConfig, place: &Place) {
    let (pool, run_id) = (&place.pool, place.holder.id());
    tracing::info!(
        "run {}: giving back the place in pool {pool} granted to run {run_id}",
        state.workflow_run_id
    );
    if let Err(e) = config.store.release(place) {
        tracing::warn!(
            "run {}: could not give back run {run_id}'s place in pool {pool}: {e}",
            state.workflow_run_id
        );
    }
}

/// Give back every place granted to a descendant that still waits for it, found in the pool
/// store and the run store, so it doesn't depend on the wait this run was resumed with.
///
/// Only for a run that suspends for a place of its own. Not for [`release_all`]: that also
/// runs when a run suspends because its child did, and a place granted to the child in that
/// moment is the one the tree needs.
///
/// Errors are logged: a place left behind expires with its lease.
fn release_waiting_descendants(state: &ExecutionState) {
    let Some(config) = state.pools.config.as_ref() else {
        return;
    };
    let statuses = match config.store.status(chrono::Utc::now()) {
        Ok(statuses) => statuses,
        Err(e) => {
            tracing::warn!(
                "run {}: could not read the pools to give back its descendants' places: {e}",
                state.workflow_run_id
            );
            return;
        }
    };
    let granted: Vec<Place> = statuses
        .into_iter()
        .flat_map(|p| p.places)
        .filter(|place| {
            is_waiting_descendant(state, place).unwrap_or_else(|e| {
                tracing::warn!(
                    "run {}: could not tell whether the place of run {} in pool {} is a \
                     descendant's to give back: {e}",
                    state.workflow_run_id,
                    place.holder.id(),
                    place.pool
                );
                false
            })
        })
        .collect();
    if granted.is_empty() {
        return;
    }
    // Of an engine that lost the run, the places belong to the tree's new engine.
    if let Err(e) = state.verify_lease() {
        tracing::warn!(
            "run {}: not giving back its descendants' places: {e}",
            state.workflow_run_id
        );
        return;
    }
    for place in &granted {
        give_back(state, config, place);
    }
}

/// Whether `place` was granted to a descendant of this run that waits for it and that no
/// engine has resumed.
fn is_waiting_descendant(state: &ExecutionState, place: &Place) -> Result<bool> {
    let Holder::Run { run_id: holder, .. } = &place.holder else {
        return Ok(false);
    };
    if *holder == state.workflow_run_id {
        return Ok(false);
    }
    let Some(run) = state.persistence.get_run(holder)? else {
        return Ok(false);
    };
    let waits_for_place = run.status == WorkflowRunStatus::Waiting
        && run.owner_token.is_none()
        && matches!(
            &run.waiting_on,
            Some(WaitingOn::Resource { run_id, pool, .. })
                if run_id == holder && *pool == place.pool
        );
    if !waits_for_place {
        return Ok(false);
    }
    let found = walk_ancestors(&run.id, run.parent_workflow_run_id, |id| {
        if id == state.workflow_run_id {
            return Ok::<_, EngineError>(ControlFlow::Break(()));
        }
        let parent = state
            .persistence
            .get_run(id)?
            .and_then(|run| run.parent_workflow_run_id);
        Ok(ControlFlow::Continue(parent))
    })?;
    Ok(found.is_some())
}

/// Release every place the run holds: its own and an unclaimed descendant grant. Called
/// when the run ends or suspends, whatever the outcome. The gate place isn't the run's to
/// release here: its owner does that. The run just no longer works.
pub(crate) fn release_all(state: &mut ExecutionState) {
    stop_working(state);
    release_current(state);
    release_descendant_grant(state);
}

/// The descendant grant a resumed run starts with: the pool wait it showed, when that
/// wait belongs to a descendant run (it was inherited).
pub(crate) fn descendant_grant_from(
    own_run_id: &str,
    waiting_on: Option<&WaitingOn>,
) -> Option<(String, PoolKey)> {
    match waiting_on? {
        WaitingOn::Resource { run_id, pool, .. } if run_id != own_run_id => {
            Some((run_id.clone(), pool.clone()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helpers::{make_test_execution_state, CountingPersistence};
    use runkon_pool::{InMemoryPoolStore, PoolSpec};

    fn store(specs: &[(&str, u32)]) -> Arc<InMemoryPoolStore> {
        Arc::new(
            InMemoryPoolStore::new(specs.iter().map(|(k, c)| PoolSpec::new(*k, *c)).collect())
                .expect("valid specs"),
        )
    }

    fn bare_state() -> ExecutionState {
        make_test_execution_state(Arc::new(CountingPersistence::new()), "run-1".into())
    }

    fn state_with(store: &Arc<InMemoryPoolStore>) -> ExecutionState {
        let mut state = bare_state();
        let dyn_store: Arc<dyn PoolStore> = Arc::clone(store) as Arc<dyn PoolStore>;
        state
            .pools
            .set_config(Arc::new(PoolConfig::new(dyn_store, DEFAULT_AGENT_POOL)));
        state
    }

    fn places(store: &InMemoryPoolStore, pool: &str) -> Vec<Place> {
        store
            .status(chrono::Utc::now())
            .expect("status")
            .into_iter()
            .filter(|p| p.pool.as_str() == pool)
            .flat_map(|p| p.places)
            .collect()
    }

    #[test]
    fn no_pool_store_does_nothing() {
        let mut state = bare_state();
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(Some("x"))).expect("no-op");
        assert!(state.pools.current_place().is_none());
        assert!(!state.pools.is_enabled());
    }

    #[test]
    fn same_pool_keeps_the_place_and_none_releases_it() {
        let store = store(&[("agent", 1), ("x", 1)]);
        let mut state = state_with(&store);
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("granted");
        let first = state.pools.current_place().expect("a place");
        assert_eq!(first.pool.as_str(), "agent");
        enter_step(&mut state, "b", StepPool::DeclaredOrAgent(None)).expect("kept");
        let kept = Place {
            holder: Holder::run(state.workflow_run_id.clone(), "b"),
            ..first
        };
        assert_eq!(
            state.pools.current_place(),
            Some(kept.clone()),
            "the same place, named after the step that uses it now"
        );
        assert_eq!(places(&store, "agent"), vec![kept]);
        enter_step(&mut state, "c", StepPool::None).expect("released");
        assert!(state.pools.current_place().is_none());
        assert!(places(&store, "agent").is_empty());
    }

    fn set_size(store: &InMemoryPoolStore, pool: &str, size: u32) {
        store
            .set_capacity(&PoolKey::new(pool), size, None, chrono::Utc::now())
            .expect("set_capacity");
    }

    #[test]
    fn a_pool_set_to_0_suspends_the_run_at_its_next_step() {
        let store = store(&[("x", 1)]);
        let mut state = state_with(&store);
        state.exec_config.pool_priority = 7;
        enter_step(&mut state, "a", StepPool::Declared(Some("x"))).expect("granted");
        set_size(&store, "x", 0);
        let err = enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect_err("size 0");
        assert!(
            matches!(&err, EngineError::Suspended(s) if s.pool().map(PoolKey::as_str) == Some("x") && s.step == "b"),
            "{err:?}"
        );
        assert!(state.pools.current_place().is_none());
        let status = store.status(chrono::Utc::now()).expect("status");
        assert!(status[0].places.is_empty());
        assert_eq!(status[0].waiters.len(), 1);
        assert_eq!(status[0].waiters[0].priority, 7);

        set_size(&store, "x", 1);
        enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect("room again");
        assert_eq!(places(&store, "x")[0].holder.part(), "b");
    }

    /// An error at the boundary is the one a run with no place gets, and the run keeps what it
    /// has until it ends.
    #[test]
    fn an_error_at_the_boundary_is_that_of_asking_for_a_place() {
        // A lease that runs past the year 9999, which every store refuses.
        const REFUSED_TTL: i64 = 400_000_000_000;
        let store = store(&[("x", 2)]);
        let mut holding = state_with(&store);
        enter_step(&mut holding, "a", StepPool::Declared(Some("x"))).expect("granted");
        let place = holding.pools.current_place();
        assert!(place.is_some());
        holding.exec_config.lease_ttl_secs = REFUSED_TTL;
        let kept = enter_step(&mut holding, "b", StepPool::Declared(Some("x"))).expect_err("lease");

        let mut without = state_with(&store);
        without.workflow_run_id = "run-2".into();
        without.exec_config.lease_ttl_secs = REFUSED_TTL;
        let asked =
            enter_step(&mut without, "b", StepPool::Declared(Some("x"))).expect_err("lease");

        assert!(matches!(kept, EngineError::Persistence(_)), "{kept:?}");
        assert_eq!(kept.to_string(), asked.to_string());
        assert_eq!(holding.pools.current_place(), place);
        release_all(&mut holding);
        assert!(places(&store, "x").is_empty());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn a_store_that_cannot_be_read_at_the_boundary_is_a_persistence_error() {
        use runkon_pool::{SchemaStore, SqlitePoolStore};
        let conn = rusqlite::Connection::open_in_memory().expect("open");
        let conn = Arc::new(Mutex::new(conn));
        let store = SqlitePoolStore::open_checked(Arc::clone(&conn), vec![PoolSpec::new("x", 1)])
            .expect("open_checked");
        store.migrate().expect("migrate");
        let mut state = bare_state();
        let config = PoolConfig::new(Arc::new(store), DEFAULT_AGENT_POOL);
        state.pools.set_config(Arc::new(config));
        enter_step(&mut state, "a", StepPool::Declared(Some("x"))).expect("granted");
        conn.lock()
            .expect("lock")
            .execute_batch("DROP TABLE runkon_pool_places")
            .expect("drop the table");
        let err = enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect_err("no table");
        assert!(
            matches!(&err, EngineError::Persistence(m) if m.contains("step 'b': pool store")),
            "{err:?}"
        );
        assert!(state.pools.current_place().is_some());
    }

    #[test]
    fn an_engine_that_lost_the_run_gives_nothing_back_at_the_boundary() {
        use crate::cancellation_reason::CancellationReason;
        use crate::traits::persistence::NewRun;
        let store = store(&[("x", 1)]);
        let mut state = state_with(&store);
        let now = chrono::Utc::now();
        let new = NewRun {
            workflow_name: "wf".into(),
            parent_run_id: String::new(),
            parent_workflow_run_id: None,
            dry_run: false,
            trigger: "test".into(),
            definition_snapshot: None,
        };
        let persistence = Arc::clone(&state.persistence);
        let run = persistence.create_run(new, now).expect("create_run").id;
        let lease = |token: &str| {
            persistence
                .acquire_lease(&run, token, 3600, now)
                .expect("acquire_lease")
                .expect("the lease is free")
        };
        let generation = lease("old");
        state.workflow_run_id = run.clone();
        state.owner_token = Some("old".into());
        state.lease_generation = Some(generation);
        enter_step(&mut state, "a", StepPool::Declared(Some("x"))).expect("granted");

        // Another engine takes the run over, and the pool is set to 0.
        assert!(persistence
            .release_lease(&run, "old", generation)
            .expect("release_lease"));
        lease("new");
        set_size(&store, "x", 0);
        let err = enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect_err("lost");
        assert!(
            matches!(err, EngineError::Cancelled(CancellationReason::LeaseLost)),
            "{err:?}"
        );
        let held = places(&store, "x");
        assert_eq!(held.len(), 1, "the new engine's place stays");
        assert_eq!(held[0].holder.part(), "a");
    }

    #[test]
    fn a_reaped_place_is_taken_again_at_the_boundary() {
        let store = store(&[("x", 1)]);
        let mut state = state_with(&store);
        enter_step(&mut state, "a", StepPool::Declared(Some("x"))).expect("granted");
        let first = state.pools.current_place().expect("place");
        let later = first.lease_until + chrono::Duration::seconds(1);
        assert_eq!(store.reap_expired(later).expect("reap").len(), 1);
        enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect("granted again");
        let second = state.pools.current_place().expect("place");
        assert_ne!(second.token, first.token);
        assert_eq!(places(&store, "x"), vec![second]);
    }

    #[test]
    fn a_start_place_takes_the_name_of_the_first_step() {
        let store = store(&[("agent", 1)]);
        let item = Holder::queue_item("item-1", "run");
        let lease = chrono::Duration::seconds(60);
        let place = store
            .acquire(&PoolKey::new("agent"), &item, 0, lease, chrono::Utc::now())
            .expect("acquire")
            .expect("granted");
        let mut state = state_with(&store);
        state.exec_config.start_place = Some(place);
        adopt_start_place(&mut state);
        let adopted = state.pools.current_place().expect("adopted");
        assert_eq!(adopted.holder.part(), START_PLACE_PART);
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("kept");
        let held = places(&store, "agent");
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].holder.part(), "a");
        assert_eq!(held[0].token, adopted.token);
    }

    #[test]
    fn no_agent_pool_releases_the_place_and_takes_none() {
        let store = store(&[("agent", 1), ("x", 1)]);
        let mut state = state_with(&store);
        state.exec_config.agent_pool = Some(PoolKey::new(NO_AGENT_POOL));
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(Some("x"))).expect("granted");
        assert_eq!(places(&store, "x").len(), 1);
        enter_step(&mut state, "b", StepPool::DeclaredOrAgent(None)).expect("no place");
        assert!(state.pools.current_place().is_none());
        assert!(places(&store, "x").is_empty());
        assert!(places(&store, "agent").is_empty());
    }

    #[test]
    fn an_engine_may_have_no_agent_pool() {
        let store = store(&[("agent", 1)]);
        let mut state = bare_state();
        let dyn_store: Arc<dyn PoolStore> = Arc::clone(&store) as Arc<dyn PoolStore>;
        state
            .pools
            .set_config(Arc::new(PoolConfig::new(dyn_store, NO_AGENT_POOL)));
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("no place");
        assert!(state.pools.current_place().is_none());
        // A run may still name a pool of its own.
        state.exec_config.agent_pool = Some(PoolKey::new("agent"));
        enter_step(&mut state, "b", StepPool::DeclaredOrAgent(None)).expect("granted");
        assert_eq!(places(&store, "agent").len(), 1);
    }

    #[test]
    fn another_pool_releases_then_acquires() {
        let store = store(&[("agent", 1), ("x", 1)]);
        let mut state = state_with(&store);
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("granted");
        enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect("granted");
        assert!(places(&store, "agent").is_empty());
        assert_eq!(places(&store, "x").len(), 1);
    }

    #[test]
    fn a_full_pool_suspends_and_leaves_a_waiter_row() {
        let store = store(&[("x", 1)]);
        store
            .acquire(
                &PoolKey::new("x"),
                &Holder::run("other", "s"),
                0,
                chrono::Duration::seconds(60),
                chrono::Utc::now(),
            )
            .expect("acquire")
            .expect("granted");
        let mut state = state_with(&store);
        state.exec_config.pool_priority = 7;
        let err = enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect_err("full");
        match err {
            EngineError::Suspended(s) => {
                assert_eq!(s.pool().map(PoolKey::as_str), Some("x"));
                assert_eq!(s.step, "b");
                assert_eq!(s.run_id, state.workflow_run_id);
            }
            other => panic!("expected Suspended, got {other:?}"),
        }
        let status = store.status(chrono::Utc::now()).expect("status");
        let waiters = &status[0].waiters;
        assert_eq!(waiters.len(), 1);
        assert_eq!(waiters[0].priority, 7);
    }

    #[test]
    fn an_inherited_pool_takes_no_place() {
        let store = store(&[("x", 1)]);
        store
            .acquire(
                &PoolKey::new("x"),
                &Holder::run("parent", "s"),
                0,
                chrono::Duration::seconds(60),
                chrono::Utc::now(),
            )
            .expect("acquire")
            .expect("granted");
        let mut state = state_with(&store);
        state.pools.set_inherited(vec![PoolKey::new("x")]);
        enter_step(&mut state, "b", StepPool::Declared(Some("x"))).expect("inherited");
        assert!(state.pools.current_place().is_none());
        assert_eq!(places(&store, "x").len(), 1);
    }

    #[test]
    fn templated_keys_resolve_from_inputs() {
        let store = store(&[("merge:*", 1)]);
        let mut state = state_with(&store);
        state.inputs.insert("repo".into(), "r".into());
        enter_step(&mut state, "m", StepPool::Declared(Some("merge:{{repo}}"))).expect("ok");
        assert_eq!(
            state.pools.current_place().expect("place").pool.as_str(),
            "merge:r"
        );
        let err = enter_step(&mut state, "n", StepPool::Declared(Some("merge:{{nope}}")))
            .expect_err("unresolved");
        assert!(err.to_string().contains("unresolved variable"), "{err}");
    }

    #[test]
    fn an_unknown_pool_is_a_workflow_error() {
        let store = store(&[("agent", 1)]);
        let mut state = state_with(&store);
        let err =
            enter_step(&mut state, "m", StepPool::Declared(Some("nope"))).expect_err("unknown");
        assert!(
            matches!(err, EngineError::Workflow(ref m) if m.contains("unknown pool")),
            "{err}"
        );
    }

    #[test]
    fn suspending_gives_back_a_descendant_grant() {
        let store = store(&[("x", 1), ("y", 1)]);
        store
            .acquire(
                &PoolKey::new("x"),
                &Holder::run("blocker", "s"),
                0,
                chrono::Duration::seconds(60),
                chrono::Utc::now(),
            )
            .expect("acquire")
            .expect("granted");
        store
            .acquire(
                &PoolKey::new("y"),
                &Holder::run("child", "s"),
                0,
                chrono::Duration::seconds(60),
                chrono::Utc::now(),
            )
            .expect("acquire")
            .expect("granted");
        let mut state = state_with(&store);
        state
            .pools
            .set_descendant_grant(Some(("child".into(), PoolKey::new("y"))));
        let err = enter_step(&mut state, "p", StepPool::Declared(Some("x"))).expect_err("full");
        assert!(matches!(err, EngineError::Suspended(_)));
        assert!(
            places(&store, "y").is_empty(),
            "the child's place was given back"
        );
    }

    #[test]
    fn renewer_extends_the_place_and_forgets_a_reaped_one() {
        let store = store(&[("agent", 1)]);
        let mut state = state_with(&store);
        state.exec_config.lease_ttl_secs = 60;
        enter_step(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("granted");
        let before = state.pools.current_place().expect("place").lease_until;
        std::thread::sleep(Duration::from_millis(5));
        let renewer = state.pools.renewer(60).expect("enabled");
        renewer.renew("run");
        let after = state.pools.current_place().expect("place").lease_until;
        assert!(after > before);
        let reaped = store
            .reap_expired(chrono::Utc::now() + chrono::Duration::seconds(120))
            .expect("reap");
        assert_eq!(reaped.len(), 1);
        renewer.renew("run");
        assert!(state.pools.current_place().is_none());
    }

    #[test]
    fn descendant_grant_only_for_a_descendant_resource_wait() {
        let wait = |run_id: &str| WaitingOn::Resource {
            run_id: run_id.into(),
            pool: PoolKey::new("y"),
            step: "s".into(),
            since: String::new(),
        };
        assert_eq!(
            descendant_grant_from("root", Some(&wait("child"))),
            Some(("child".to_string(), PoolKey::new("y")))
        );
        assert_eq!(descendant_grant_from("root", Some(&wait("root"))), None);
        assert_eq!(descendant_grant_from("root", None), None);
    }
    // ── Giving the place back during long tool calls ──

    const LONG: Duration = Duration::from_millis(20);

    fn lending_state(store: &Arc<dyn PoolStore>) -> ExecutionState {
        let mut state = bare_state();
        let config = PoolConfig::new(Arc::clone(store), DEFAULT_AGENT_POOL)
            .with_long_tool_calls(LongToolCalls::GiveBackAfter(LONG));
        state.pools.set_config(Arc::new(config));
        state
    }

    /// A lender for the step "a", which took its place in the agent pool.
    fn lender_for(state: &mut ExecutionState) -> Arc<ToolCallLender> {
        let pool = enter_step_in(state, "a", StepPool::DeclaredOrAgent(None)).expect("granted");
        tool_call_lender(state, "a", pool.as_ref(), state.cancellation.clone()).expect("a lender")
    }

    fn agent_places(store: &Arc<dyn PoolStore>) -> Vec<Place> {
        store
            .status(chrono::Utc::now())
            .expect("status")
            .into_iter()
            .filter(|p| p.pool.as_str() == "agent")
            .flat_map(|p| p.places)
            .collect()
    }

    fn past_the_threshold() {
        std::thread::sleep(LONG + Duration::from_millis(10));
    }

    #[test]
    fn a_long_call_gives_the_place_back_and_its_end_takes_it_back() {
        let store: Arc<dyn PoolStore> = store(&[("agent", 1)]);
        let mut state = lending_state(&store);
        let lender = lender_for(&mut state);
        lender.started("t1", false);
        lender.evaluate();
        assert_eq!(agent_places(&store).len(), 1, "not long yet");
        past_the_threshold();
        lender.evaluate();
        assert!(agent_places(&store).is_empty(), "given back");
        assert!(state.pools.current_place().is_none());

        // Another run takes the place meanwhile.
        let other = store
            .acquire(
                &PoolKey::new("agent"),
                &Holder::run("other", "s"),
                0,
                chrono::Duration::seconds(60),
                chrono::Utc::now(),
            )
            .expect("acquire");
        assert!(other.is_some(), "the place is free for another run");

        lender.ended("t1");
        let held = agent_places(&store);
        assert_eq!(held.len(), 2, "taken back over the size: {held:?}");
        let place = state
            .pools
            .current_place()
            .expect("the run holds a place again");
        assert_eq!(place.holder.part(), "a");
        assert!(!lender.close());
    }

    #[test]
    fn a_new_call_takes_the_place_back_at_once() {
        let store: Arc<dyn PoolStore> = store(&[("agent", 1)]);
        let mut state = lending_state(&store);
        let lender = lender_for(&mut state);
        lender.started("t1", false);
        past_the_threshold();
        lender.evaluate();
        assert!(state.pools.current_place().is_none(), "given back");
        lender.started("t2", false);
        assert!(state.pools.current_place().is_some(), "a new call works");
        assert_eq!(agent_places(&store).len(), 1);
    }

    #[test]
    fn a_subagent_call_or_no_call_keeps_the_place() {
        let store: Arc<dyn PoolStore> = store(&[("agent", 1)]);
        let mut state = lending_state(&store);
        let lender = lender_for(&mut state);
        lender.evaluate();
        lender.started("task", true);
        past_the_threshold();
        lender.evaluate();
        assert!(state.pools.current_place().is_some());
        assert_eq!(agent_places(&store).len(), 1);
    }

    #[test]
    fn closing_while_the_place_is_given_back_leaves_none_behind() {
        let store: Arc<dyn PoolStore> = store(&[("agent", 1)]);
        let mut state = lending_state(&store);
        let lender = lender_for(&mut state);
        lender.started("t1", false);
        past_the_threshold();
        lender.evaluate();
        assert!(lender.close(), "closed while given back");
        lender.ended("t1");
        lender.started("t2", false);
        lender.evaluate();
        assert!(state.pools.current_place().is_none());
        assert!(
            agent_places(&store).is_empty(),
            "a late report takes nothing"
        );
        release_all(&mut state);
        assert!(agent_places(&store).is_empty());
    }

    #[test]
    fn a_cancelled_run_does_not_take_the_place_back() {
        let store: Arc<dyn PoolStore> = store(&[("agent", 1)]);
        let mut state = lending_state(&store);
        let lender = lender_for(&mut state);
        lender.started("t1", false);
        past_the_threshold();
        lender.evaluate();
        state
            .cancellation
            .cancel(crate::cancellation_reason::CancellationReason::UserRequested(None));
        lender.ended("t1");
        assert!(state.pools.current_place().is_none());
        assert!(agent_places(&store).is_empty());
    }

    #[test]
    fn an_unlimited_place_gets_no_lender() {
        let specs = vec![
            PoolSpec::new("agent", 0).unlimited(),
            PoolSpec::new("ci", 0).external(),
        ];
        let store: Arc<dyn PoolStore> =
            Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"));
        let mut state = lending_state(&store);
        for (step, need) in [
            ("a", StepPool::DeclaredOrAgent(None)),
            ("b", StepPool::DeclaredOrAgent(Some("ci"))),
        ] {
            let pool = enter_step_in(&mut state, step, need).expect("granted at once");
            assert!(state.pools.current_place().is_some());
            assert!(
                tool_call_lender(&state, step, pool.as_ref(), state.cancellation.clone()).is_none(),
                "{step}: giving back a place in an unlimited pool frees nothing"
            );
        }
    }

    /// A state with a run in its store, and the pools `agent` (1 place), `ci` (external) and
    /// `ci-too` (external).
    fn external_state() -> ExecutionState {
        use crate::traits::persistence::NewRun;
        let specs = vec![
            PoolSpec::new("agent", 1),
            PoolSpec::new("ci", 0).external(),
            PoolSpec::new("ci-too", 0).external(),
        ];
        let store: Arc<dyn PoolStore> =
            Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"));
        let mut state = bare_state();
        let new = NewRun {
            workflow_name: "wf".into(),
            parent_run_id: String::new(),
            parent_workflow_run_id: None,
            dry_run: false,
            trigger: "test".into(),
            definition_snapshot: None,
        };
        let run = state
            .persistence
            .create_run(new, chrono::Utc::now())
            .expect("create_run");
        state.workflow_run_id = run.id;
        state
            .pools
            .set_config(Arc::new(PoolConfig::new(store, DEFAULT_AGENT_POOL)));
        state
    }

    /// The run's waits as `(step, detail, open)`, in the order they were opened.
    fn external_waits(state: &ExecutionState) -> Vec<(Option<String>, String, bool)> {
        let waits = state
            .persistence
            .run_waits(std::slice::from_ref(&state.workflow_run_id))
            .expect("run_waits");
        waits
            .into_iter()
            .map(|w| {
                assert_eq!(w.kind, RunWaitKind::External);
                (w.step_id, w.detail, w.ended_at.is_none())
            })
            .collect()
    }

    fn wait(step: &str, pool: &str, open: bool) -> (Option<String>, String, bool) {
        (Some(step.to_string()), pool.to_string(), open)
    }

    #[test]
    fn an_external_place_opens_a_wait_with_the_steps_row_until_the_next_boundary() {
        let mut state = external_state();
        let ci = StepPool::Declared(Some("ci"));
        enter_step(&mut state, "a", ci).expect("granted at once");
        assert!(state.pools.current_place().expect("a place").external);
        assert!(
            external_waits(&state).is_empty(),
            "opened by the step's row"
        );
        open_external_wait(&state, "row-a");
        open_external_wait(&state, "row-a-again");
        assert_eq!(external_waits(&state), [wait("row-a", "ci", true)]);

        // The next step keeps the place and gets a wait of its own.
        enter_step(&mut state, "b", ci).expect("kept");
        open_external_wait(&state, "row-b");
        assert_eq!(
            external_waits(&state),
            [wait("row-a", "ci", false), wait("row-b", "ci", true)]
        );

        // Another external pool, then a limited one, then none.
        enter_step(&mut state, "c", StepPool::Declared(Some("ci-too"))).expect("granted");
        open_external_wait(&state, "row-c");
        enter_step(&mut state, "d", StepPool::DeclaredOrAgent(None)).expect("granted");
        open_external_wait(&state, "row-d");
        assert_eq!(
            external_waits(&state),
            [
                wait("row-a", "ci", false),
                wait("row-b", "ci", false),
                wait("row-c", "ci-too", false),
            ],
            "a limited pool records nothing"
        );
        enter_step(&mut state, "e", ci).expect("granted");
        open_external_wait(&state, "row-e");
        enter_step(&mut state, "f", StepPool::None).expect("released");
        open_external_wait(&state, "row-f");
        assert_eq!(external_waits(&state).len(), 4);
        assert!(external_waits(&state).iter().all(|(_, _, open)| !open));
    }

    #[test]
    fn the_runs_end_closes_its_external_wait_and_forgets_a_hold_no_row_opened() {
        let mut state = external_state();
        enter_step(&mut state, "a", StepPool::Declared(Some("ci"))).expect("granted");
        open_external_wait(&state, "row-a");
        release_all(&mut state);
        assert_eq!(external_waits(&state), [wait("row-a", "ci", false)]);

        enter_step(&mut state, "b", StepPool::Declared(Some("ci"))).expect("granted");
        release_all(&mut state);
        open_external_wait(&state, "row-b");
        assert_eq!(
            external_waits(&state).len(),
            1,
            "a hold given back before its row opens nothing"
        );
    }

    #[test]
    fn a_forked_state_has_no_external_wait_of_its_parent() {
        let mut state = external_state();
        enter_step(&mut state, "a", StepPool::Declared(Some("ci"))).expect("granted");
        let mut child = state.fork_child(state.cancellation.child());
        open_external_wait(&child, "row-child");
        assert!(external_waits(&child).is_empty());
        release_all(&mut child);
        open_external_wait(&state, "row-a");
        assert_eq!(external_waits(&state), [wait("row-a", "ci", true)]);
    }

    #[test]
    fn hold_or_another_pool_gets_no_lender() {
        let store: Arc<dyn PoolStore> = store(&[("agent", 1), ("x", 1)]);
        let mut state = bare_state();
        state.pools.set_config(Arc::new(PoolConfig::new(
            Arc::clone(&store),
            DEFAULT_AGENT_POOL,
        )));
        let pool = enter_step_in(&mut state, "a", StepPool::DeclaredOrAgent(None)).expect("ok");
        assert!(
            tool_call_lender(&state, "a", pool.as_ref(), state.cancellation.clone()).is_none(),
            "Hold"
        );
        state.exec_config.long_tool_calls = Some(LongToolCalls::GiveBackAfter(LONG));
        assert!(
            tool_call_lender(&state, "a", pool.as_ref(), state.cancellation.clone()).is_some(),
            "the run's own setting"
        );
        assert!(
            tool_call_lender(
                &state,
                "a",
                Some(&PoolKey::new("x")),
                state.cancellation.clone()
            )
            .is_none(),
            "not the pool the step needs"
        );
        let mut inherited = lending_state(&store);
        inherited.pools.set_inherited(vec![PoolKey::new("agent")]);
        let pool = enter_step_in(&mut inherited, "a", StepPool::DeclaredOrAgent(None)).expect("ok");
        assert!(
            tool_call_lender(
                &inherited,
                "a",
                pool.as_ref(),
                inherited.cancellation.clone()
            )
            .is_none(),
            "a parent's place"
        );
        let mut off = lending_state(&store);
        off.workflow_run_id = "run-3".into();
        off.exec_config.long_tool_calls = Some(LongToolCalls::Hold);
        release_all(&mut state);
        let pool = enter_step_in(&mut off, "a", StepPool::DeclaredOrAgent(None)).expect("ok");
        assert!(
            tool_call_lender(&off, "a", pool.as_ref(), off.cancellation.clone()).is_none(),
            "off for the run"
        );
    }

    /// A store whose `release` and `reinstate` fail while `fail` is set.
    struct FlakyStore {
        inner: InMemoryPoolStore,
        fail: std::sync::atomic::AtomicBool,
    }

    impl FlakyStore {
        fn check(&self) -> std::result::Result<(), PoolError> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(PoolError::InvalidLease("failing on purpose".into()));
            }
            Ok(())
        }
    }

    type Pr<T> = std::result::Result<T, PoolError>;
    type Now = chrono::DateTime<chrono::Utc>;

    impl PoolStore for FlakyStore {
        fn acquire(
            &self,
            p: &PoolKey,
            h: &Holder,
            pr: i64,
            l: chrono::Duration,
            n: Now,
        ) -> Pr<Option<Place>> {
            self.inner.acquire(p, h, pr, l, n)
        }
        fn reacquire(
            &self,
            p: &PoolKey,
            h: &Holder,
            pr: i64,
            l: chrono::Duration,
            n: Now,
        ) -> Pr<Option<Place>> {
            self.inner.reacquire(p, h, pr, l, n)
        }
        fn reinstate(&self, p: &PoolKey, h: &Holder, l: chrono::Duration, n: Now) -> Pr<Place> {
            self.check()?;
            self.inner.reinstate(p, h, l, n)
        }
        fn renew(&self, place: &Place, l: chrono::Duration, n: Now) -> Pr<Fenced<Place>> {
            self.inner.renew(place, l, n)
        }
        fn release(&self, place: &Place) -> Pr<Fenced<()>> {
            self.check()?;
            self.inner.release(place)
        }
        fn join(
            &self,
            p: &PoolKey,
            h: &Holder,
            pr: i64,
            l: Option<chrono::Duration>,
            n: Now,
        ) -> Pr<bool> {
            self.inner.join(p, h, pr, l, n)
        }
        fn renew_wait(&self, p: &PoolKey, h: &Holder, l: chrono::Duration, n: Now) -> Pr<bool> {
            self.inner.renew_wait(p, h, l, n)
        }
        fn transfer(
            &self,
            place: &Place,
            to: &Holder,
            l: chrono::Duration,
            n: Now,
        ) -> Pr<Fenced<Place>> {
            self.inner.transfer(place, to, l, n)
        }
        fn cancel_wait(&self, p: &PoolKey, h: &Holder) -> Pr<bool> {
            self.inner.cancel_wait(p, h)
        }
        fn set_priority(&self, p: &PoolKey, h: &Holder, pr: i64, n: Now) -> Pr<bool> {
            self.inner.set_priority(p, h, pr, n)
        }
        fn grantable(&self, p: &PoolKey, n: Now) -> Pr<Vec<Holder>> {
            self.inner.grantable(p, n)
        }
        fn reap_expired(&self, n: Now) -> Pr<Vec<Place>> {
            self.inner.reap_expired(n)
        }
        fn status(&self, n: Now) -> Pr<Vec<runkon_pool::PoolStatus>> {
            self.inner.status(n)
        }
        fn sizes(&self, n: Now) -> Pr<Vec<runkon_pool::PoolSize>> {
            self.inner.sizes(n)
        }
        fn set_capacity(&self, k: &PoolKey, c: u32, u: Option<Now>, n: Now) -> Pr<()> {
            self.inner.set_capacity(k, c, u, n)
        }
        fn reset_capacity(&self, k: &PoolKey, n: Now) -> Pr<bool> {
            self.inner.reset_capacity(k, n)
        }
    }

    #[test]
    fn a_store_error_is_tried_again_on_the_next_tick() {
        use std::sync::atomic::Ordering;
        let flaky = Arc::new(FlakyStore {
            inner: InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)]).expect("specs"),
            fail: Default::default(),
        });
        let store: Arc<dyn PoolStore> = Arc::clone(&flaky) as Arc<dyn PoolStore>;
        let mut state = lending_state(&store);
        let lender = lender_for(&mut state);
        lender.started("t1", false);
        past_the_threshold();

        flaky.fail.store(true, Ordering::SeqCst);
        lender.evaluate();
        assert!(
            state.pools.current_place().is_some(),
            "kept after a failed release"
        );
        flaky.fail.store(false, Ordering::SeqCst);
        lender.evaluate();
        assert!(
            state.pools.current_place().is_none(),
            "given back on the next tick"
        );

        flaky.fail.store(true, Ordering::SeqCst);
        lender.ended("t1");
        assert!(state.pools.current_place().is_none(), "not taken back yet");
        flaky.fail.store(false, Ordering::SeqCst);
        lender.evaluate();
        assert!(
            state.pools.current_place().is_some(),
            "taken back on the next tick"
        );
        assert_eq!(agent_places(&store).len(), 1);
    }
}
