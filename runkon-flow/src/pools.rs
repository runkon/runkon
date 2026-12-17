//! Pool places at step boundaries (#284).
//!
//! A host that gives the engine a [`PoolStore`] (with
//! [`FlowEngineBuilder::pool_store`](crate::FlowEngineBuilder::pool_store)) makes every run
//! take and give back pool places as it moves from step to step. A run holds at most one
//! place of its own. Before a step runs, [`enter_step`] compares the pool the step needs
//! with the place the run holds:
//!
//! 1. the same pool: keep the place, so consecutive steps on one pool share it;
//! 2. no pool: release the place, if any;
//! 3. another pool: release the place, then `acquire` the next. Granted: go on. Not
//!    granted: the run suspends ([`EngineError::Suspended`]), unless it is running its
//!    `always` block, where it waits in-process instead.
//!
//! A pool an ancestor run holds (a parent's `call workflow` or `foreach` place) is used
//! as it is: the child takes no place of its own for it, so a parent holding a capacity-1
//! pool never blocks its own child.
//!
//! The run's place is renewed by the engine's lease-refresh thread and released when the
//! run ends or suspends, whatever the outcome. With no pool store nothing here does
//! anything.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use runkon_pool::{Fenced, Holder, Place, PoolError, PoolStore};

use crate::engine::ExecutionState;
use crate::engine_error::{EngineError, Result};
use crate::types::{PoolKey, RunSuspension, WaitingOn};

/// The agent pool's key when the host doesn't name one.
pub const DEFAULT_AGENT_POOL: &str = "agent";

/// The pool store a host gave the engine, and the key of its agent pool.
pub struct PoolConfig {
    store: Arc<dyn PoolStore>,
    agent_pool: PoolKey,
}

impl PoolConfig {
    /// A config for `store`, with `agent_pool` as the pool agent `call` steps and
    /// `parallel` blocks take a place in when they declare none.
    pub fn new(store: Arc<dyn PoolStore>, agent_pool: impl Into<PoolKey>) -> Self {
        Self {
            store,
            agent_pool: agent_pool.into(),
        }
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
    /// A place granted to a descendant this resumed run waited on, as `(run_id, pool)`.
    /// Given back if this run must suspend before it reaches the step that resumes the
    /// descendant, so the run tree never waits while holding a place.
    descendant_grant: Option<(String, PoolKey)>,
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
    /// `parallel`).
    DeclaredOrAgent(Option<&'a str>),
}

/// The step boundary: keep, release or swap the run's place for the step `step_name`,
/// which needs `need`. Call it after the step's resume skip check and before its row is
/// written, so a skipped step takes no place.
///
/// Returns `Err(EngineError::Suspended)` when the pool the step needs is full and the run
/// may suspend; the run then holds no place of its own (and gives back a place granted to
/// a descendant it has not resumed yet). A no-op without a pool store.
pub(crate) fn enter_step(
    state: &mut ExecutionState,
    step_name: &str,
    need: StepPool<'_>,
) -> Result<()> {
    let Some(config) = state.pools.config.clone() else {
        return Ok(());
    };
    let pool = match need {
        StepPool::None | StepPool::Declared(None) => None,
        StepPool::Declared(Some(raw)) | StepPool::DeclaredOrAgent(Some(raw)) => {
            Some(resolve_key(state, step_name, raw)?)
        }
        StepPool::DeclaredOrAgent(None) => Some(
            state
                .exec_config
                .agent_pool
                .clone()
                .unwrap_or_else(|| config.agent_pool.clone()),
        ),
    };
    let held = state.pools.current_place().map(|place| place.pool);
    match pool {
        None => {
            release_current(state);
            Ok(())
        }
        Some(pool) if held.as_ref() == Some(&pool) => Ok(()),
        Some(pool) if state.pools.inherited.contains(&pool) => {
            release_current(state);
            Ok(())
        }
        Some(pool) => {
            release_current(state);
            acquire(state, &config, step_name, &pool)
        }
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

/// Take a place in `pool`, or suspend (or, with `never_suspend`, wait in-process).
fn acquire(
    state: &mut ExecutionState,
    config: &PoolConfig,
    step_name: &str,
    pool: &PoolKey,
) -> Result<()> {
    let holder = Holder::run(state.workflow_run_id.clone(), step_name);
    let lease = place_lease(state.exec_config.lease_ttl_secs);
    let priority = state.exec_config.pool_priority;
    let now = chrono::Utc::now();
    if let Some(place) = config
        .store
        .acquire(pool, &holder, priority, lease, now)
        .map_err(|e| pool_err(step_name, e))?
    {
        tracing::debug!(
            "run {}: step '{step_name}' took a place in pool {pool}",
            state.workflow_run_id
        );
        *lock(&state.pools.current) = Some(place);
        return Ok(());
    }

    if state.pools.never_suspend {
        return wait_in_process(state, config, step_name, pool, &holder);
    }

    // A run never waits while holding a place: give back the place granted to a
    // descendant this run hasn't resumed yet, then suspend.
    release_descendant_grant(state);
    tracing::info!(
        "run {}: pool {pool} is full at step '{step_name}'; suspending the run",
        state.workflow_run_id
    );
    Err(EngineError::Suspended(RunSuspension {
        run_id: state.workflow_run_id.clone(),
        pool: pool.clone(),
        step: step_name.to_string(),
        since: now.to_rfc3339(),
    }))
}

/// Wait in-process for a place (an `always` step never suspends): ask again every
/// `poll_interval`, checking for cancellation in between. The lease-refresh thread keeps
/// the run's lease alive meanwhile. A cancelled wait gives up its waiter row.
fn wait_in_process(
    state: &mut ExecutionState,
    config: &PoolConfig,
    step_name: &str,
    pool: &PoolKey,
    holder: &Holder,
) -> Result<()> {
    tracing::info!(
        "run {}: pool {pool} is full at step '{step_name}'; waiting for a place (always)",
        state.workflow_run_id
    );
    let poll = state
        .exec_config
        .poll_interval
        .max(Duration::from_millis(10));
    let slice = poll.min(Duration::from_millis(50));
    loop {
        let started = std::time::Instant::now();
        while started.elapsed() < poll {
            if state.cancellation.is_cancelled() {
                break;
            }
            std::thread::sleep(slice);
        }
        let cancelled =
            state.cancellation.is_cancelled() || state.check_cancellation_throttled().is_err();
        if cancelled {
            if let Err(e) = config.store.cancel_wait(pool, holder) {
                tracing::warn!(
                    "run {}: could not leave the waiters of pool {pool}: {e}",
                    state.workflow_run_id
                );
            }
            return state.cancellation.error_if_cancelled();
        }
        let lease = place_lease(state.exec_config.lease_ttl_secs);
        if let Some(place) = config
            .store
            .acquire(
                pool,
                holder,
                state.exec_config.pool_priority,
                lease,
                chrono::Utc::now(),
            )
            .map_err(|e| pool_err(step_name, e))?
        {
            *lock(&state.pools.current) = Some(place);
            return Ok(());
        }
    }
}

/// The step part of the holder a run adopts its start place as, before any step runs.
pub(crate) const START_PLACE_PART: &str = "<start>";

/// Take over the place the run was given to start with
/// ([`WorkflowExecConfig::start_place`](crate::types::WorkflowExecConfig::start_place)),
/// with a fenced `transfer` to the run, and make it the run's own place. Call it once the
/// run's lease is taken and before its first step, so the first step that needs the pool
/// keeps the place instead of waiting behind it.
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

/// Release the run's own place, if it holds one. Errors are logged: places are fenced,
/// and one left behind expires with its lease.
pub(crate) fn release_current(state: &ExecutionState) {
    let Some(config) = state.pools.config.as_ref() else {
        return;
    };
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
/// still unclaimed. Found through `status()` rather than `acquire`, which would grant a
/// place if one were free.
pub(crate) fn release_descendant_grant(state: &mut ExecutionState) {
    let Some((run_id, pool)) = state.pools.descendant_grant.take() else {
        return;
    };
    let Some(config) = state.pools.config.as_ref() else {
        return;
    };
    let holder = Holder::run(run_id.clone(), "");
    let place = match config.store.status() {
        Ok(pools) => pools
            .into_iter()
            .filter(|p| p.pool == pool)
            .flat_map(|p| p.places)
            .find(|place| place.holder.same_as(&holder)),
        Err(e) => {
            tracing::warn!(
                "run {}: could not read pool {pool} to give back run {run_id}'s place: {e}",
                state.workflow_run_id
            );
            return;
        }
    };
    if let Some(place) = place {
        tracing::info!(
            "run {}: giving back the place in pool {pool} granted to run {run_id}",
            state.workflow_run_id
        );
        if let Err(e) = config.store.release(&place) {
            tracing::warn!(
                "run {}: could not give back run {run_id}'s place in pool {pool}: {e}",
                state.workflow_run_id
            );
        }
    }
}

/// Release every place the run holds: its own and an unclaimed descendant grant. Called
/// when the run ends or suspends, whatever the outcome.
pub(crate) fn release_all(state: &mut ExecutionState) {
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
            .status()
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
        assert_eq!(state.pools.current_place(), Some(first));
        enter_step(&mut state, "c", StepPool::None).expect("released");
        assert!(state.pools.current_place().is_none());
        assert!(places(&store, "agent").is_empty());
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
                assert_eq!(s.pool.as_str(), "x");
                assert_eq!(s.step, "b");
                assert_eq!(s.run_id, state.workflow_run_id);
            }
            other => panic!("expected Suspended, got {other:?}"),
        }
        let status = store.status().expect("status");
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
}
