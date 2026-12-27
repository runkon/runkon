use std::collections::{HashMap, HashSet};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use crate::dsl::{ForEachNode, OnChildFail};
use crate::engine::{
    emit_event, record_step_failure, record_step_success, ChildWorkflowContext, ChildWorkflowInput,
    ExecutionState,
};
use crate::engine_error::{EngineError, Result};
use crate::events::EngineEvent;
use crate::prompt_builder::{build_variable_map, substitute_variables_keep_literal};
use crate::status::WorkflowStepStatus;
use crate::traits::item_provider::ProviderInfo;
use crate::traits::persistence::{FanOutItemStatus, FanOutItemUpdate, StepUpdate};

use super::p_err;

/// Shared parent-state snapshot captured before thread spawning.
///
/// All fields are either `Arc` clones or cheap `Clone` copies — no borrows into
/// the parent `ExecutionState` are kept, so the main thread retains full `&mut`
/// access throughout the dispatch loop.
struct ForeachParentCtx {
    child_runner: Arc<dyn crate::engine::ChildWorkflowRunner>,
    /// Projection of the parent state used by the bridge to resolve child-run
    /// lineage (ticket_id / repo_id / event sinks / …). Captured directly from
    /// the parent — must not come from a forked clone, because `fork_child`
    /// clears `inputs` and the bridge reads ticket_id/repo_id out of inputs.
    /// See #2728.
    parent_workflow_ctx: ChildWorkflowContext,
}

impl ForeachParentCtx {
    fn from_state(
        state: &ExecutionState,
        child_runner: Arc<dyn crate::engine::ChildWorkflowRunner>,
    ) -> Self {
        Self {
            parent_workflow_ctx: state.child_workflow_context(),
            child_runner,
        }
    }
}

/// DFS over `dependents_map` starting from `start`, collecting all transitively
/// reachable item IDs that are not yet terminal.
fn collect_transitive_dependents(
    start: &str,
    dependents_map: &HashMap<String, HashSet<String>>,
    terminal_ids: &HashSet<String>,
) -> HashSet<String> {
    let mut result = HashSet::new();
    let mut queue = vec![start.to_string()];
    while let Some(current) = queue.pop() {
        if let Some(children) = dependents_map.get(&current) {
            for child in children {
                if !terminal_ids.contains(child) && result.insert(child.clone()) {
                    queue.push(child.clone());
                }
            }
        }
    }
    result
}

/// Returns true if all declared dependencies of `item_id` are in `terminal_ids`.
fn is_eligible(
    item_id: &str,
    dep_map: &HashMap<String, HashSet<String>>,
    terminal_ids: &HashSet<String>,
) -> bool {
    dep_map
        .get(item_id)
        .map(|deps| deps.iter().all(|d| terminal_ids.contains(d)))
        .unwrap_or(true)
}

/// Record a successful foreach step with the standard set of defaulted arguments.
///
/// All of the foreach-specific fields default to `None` / `vec![]`.
/// This wrapper narrows the call site to the three values that actually vary:
/// `step_key`, `step_name`, and `context`.
fn record_foreach_step_success(
    state: &mut ExecutionState,
    step_key: String,
    step_name: &str,
    context: String,
    iteration: u32,
    structured_output: Option<String>,
) {
    record_step_success(
        state,
        step_key,
        crate::types::StepSuccess {
            step_name: step_name.to_string(),
            result_text: Some(context.clone()),
            context,
            iteration,
            structured_output,
            ..crate::types::StepSuccess::default()
        },
    );
}

/// Build the aggregate JSON for the parent foreach step's `structured_output`.
///
/// Queries all terminal fan-out items for `step_id`, reads the steps of every
/// item's child run with one [`StepStore::get_steps_many`] call (which the
/// SQLite store splits into chunks of run ids), takes each child run's last
/// step with a `structured_output`, and serializes the result as
/// `{"items": [{item_id, status, output}]}`. Items left as pending/running
/// (e.g. after cancellation) are excluded. Items without a recorded
/// child_run_id (e.g. skipped dependents) emit `output: null`, as do child
/// runs with no output, invalid JSON, or no entry in the store's answer.
///
/// [`StepStore::get_steps_many`]: crate::traits::persistence::StepStore::get_steps_many
fn build_foreach_structured_output(
    persistence: &Arc<dyn crate::traits::persistence::WorkflowPersistence>,
    step_id: &str,
    child_run_id_by_item: &HashMap<String, String>,
) -> Result<String> {
    let all_items = persistence
        .get_fan_out_items(step_id, None)
        .map_err(p_err)?;
    let mut terminal_items: Vec<_> = all_items
        .into_iter()
        .filter(|i| i.status != "pending" && i.status != "running")
        .collect();
    terminal_items.sort_by(|a, b| a.item_id.cmp(&b.item_id));

    // Two items may share a child run id (e.g. after a resume), so ask for each run once.
    let mut seen: HashSet<&str> = HashSet::new();
    let run_ids: Vec<String> = terminal_items
        .iter()
        .filter_map(|item| child_run_id_by_item.get(&item.item_id))
        .filter(|id| seen.insert(id.as_str()))
        .cloned()
        .collect();
    let steps_by_run = if run_ids.is_empty() {
        HashMap::new()
    } else {
        persistence.get_steps_many(&run_ids).map_err(p_err)?
    };

    let mut entries: Vec<serde_json::Value> = Vec::with_capacity(terminal_items.len());
    for item in &terminal_items {
        let output = if let Some(run_id) = child_run_id_by_item.get(&item.item_id) {
            steps_by_run
                .get(run_id)
                .map_or(serde_json::Value::Null, |steps| {
                    last_structured_output(steps)
                })
        } else {
            tracing::debug!(
                item_id = %item.item_id,
                "foreach: no child_run_id recorded for item — output will be null"
            );
            serde_json::Value::Null
        };
        entries.push(serde_json::json!({
            "item_id": item.item_id,
            "status": item.status,
            "output": output,
        }));
    }

    serde_json::to_string(&serde_json::json!({ "items": entries })).map_err(|e| {
        EngineError::Workflow(format!(
            "foreach: failed to serialize structured_output: {e}"
        ))
    })
}

/// The last step (by position) of a child run that has a `structured_output`, parsed as
/// JSON; null when no step has one or its text isn't valid JSON.
fn last_structured_output(steps: &[crate::types::WorkflowRunStep]) -> serde_json::Value {
    match steps
        .iter()
        .rev()
        .find_map(|s| s.structured_output.as_deref())
    {
        Some(json_str) => {
            serde_json::from_str::<serde_json::Value>(json_str).unwrap_or(serde_json::Value::Null)
        }
        None => serde_json::Value::Null,
    }
}

/// How one foreach child run ended, as reported by a worker thread.
enum ChildOutcome {
    Succeeded,
    Failed,
    /// The user or an engine shutdown cancelled the child; the run is cancelled with this
    /// reason.
    Cancelled(crate::cancellation_reason::CancellationReason),
    /// The child suspended, waiting for a pool place. Not terminal: the item stays
    /// `running` with its child run id and is resumed when the run resumes.
    Suspended(crate::types::RunSuspension),
}

/// The placeholder `child_run_id` an item carries while its child run is being started.
const DISPATCHING: &str = "dispatching";

/// Classify how a child run ended, with its run id when known. `child_token` is the
/// child's cancellation token (`None` for a resumed child, which has none of its own).
fn child_outcome(
    res: Result<crate::types::WorkflowResult>,
    child_token: Option<&crate::cancellation::CancellationToken>,
    item_db_id: &str,
) -> (ChildOutcome, Option<String>) {
    let cancel = match child_token {
        Some(token) => super::child_cancel_to_propagate(&res, token),
        None => {
            super::child_cancel_to_propagate(&res, &crate::cancellation::CancellationToken::new())
        }
    };
    let (outcome, run_id) = match super::child_suspension(res) {
        Err(boxed) => {
            let (run_id, s) = *boxed;
            (ChildOutcome::Suspended(s), run_id)
        }
        Ok(Ok(r)) if r.all_succeeded => (ChildOutcome::Succeeded, Some(r.workflow_run_id)),
        Ok(Ok(r)) => (ChildOutcome::Failed, Some(r.workflow_run_id)),
        Ok(Err(e)) => {
            if cancel.is_none() {
                tracing::error!(
                    item_db_id = %item_db_id,
                    error = %e,
                    "foreach: child workflow execution error; treating item as failed"
                );
            }
            (ChildOutcome::Failed, None)
        }
    };
    // A cancel of the child that cancels the run wins over however it ended, its suspension
    // included.
    match cancel {
        Some(reason) => (ChildOutcome::Cancelled(reason), run_id),
        None => (outcome, run_id),
    }
}

/// Execute a `foreach` step: fan out a child workflow over a collection of items.
pub fn execute_foreach(
    state: &mut ExecutionState,
    node: &ForEachNode,
    iteration: u32,
) -> Result<()> {
    let pos = state.position;
    state.position += 1;

    let step_key = format!("foreach:{}", node.name);

    // A run resumed after a child of this step suspended on a pool still has the step's
    // waiting row, which its fan-out items are keyed by. Peek it before the skip check
    // claims the occurrence, so the step reuses it.
    let waiting_row = super::peek_waiting_row(state, &step_key, iteration);

    // Skip on resume if already completed.
    if super::skip_if_already_completed(state, &step_key, iteration, &node.name) {
        return Ok(());
    }

    // The step boundary: the step takes a place only in a pool it declares, held for the
    // whole fan-out; its child runs use it instead of taking their own.
    crate::pools::enter_step(
        state,
        &step_key,
        crate::pools::StepPool::Declared(node.resource.as_deref()),
    )?;

    // Reuse the waiting row, or insert the step record.
    let step_id = match waiting_row {
        Some((row_id, _)) => {
            super::set_step_status(state, &row_id, WorkflowStepStatus::Running, None)?;
            // The descendant this run waited on is resumed here and takes its granted
            // place itself.
            state.pools.clear_descendant_grant();
            // The row is reused, so it opens the step's external wait itself.
            crate::pools::open_external_wait(state, &row_id);
            row_id
        }
        None => super::insert_step_record(state, &step_key, "foreach", pos, iteration, Some(0))?,
    };

    // Validate the provider exists
    let provider = state.registry.get(&node.over).ok_or_else(|| {
        EngineError::Workflow(format!(
            "foreach '{}': unknown provider '{}' — no ItemProvider registered for this name",
            node.name, node.over
        ))
    })?;

    // Require a child runner for dispatching child workflows
    let child_runner = match &state.child_runner {
        Some(r) => r.clone(),
        None => {
            return Err(EngineError::Workflow(format!(
                "foreach '{}': no ChildWorkflowRunner configured — cannot dispatch child workflows",
                node.name
            )));
        }
    };

    let provider_info = ProviderInfo {
        step_id: step_id.clone(),
    };

    // Phase 1: Item collection
    let existing_items = state
        .persistence
        .get_fan_out_items(&step_id, None)
        .map_err(p_err)?;
    let existing_set: HashSet<String> = existing_items.iter().map(|i| i.item_id.clone()).collect();

    let parsed_scope = provider
        .parse_scope(node.scope.as_ref())
        .map_err(|e| EngineError::Workflow(format!("foreach '{}': {e}", node.name)))?;
    let provider_items = provider.items(
        &*state.run_ctx,
        &provider_info,
        parsed_scope.as_deref(),
        &node.filter,
    )?;

    let items = provider_items;

    // Write pending rows for newly discovered items.
    for item in &items {
        if !existing_set.contains(&item.item_id) {
            state
                .persistence
                .insert_fan_out_item(
                    &step_id,
                    &item.item_type,
                    &item.item_id,
                    &item.item_ref,
                    &item.context,
                )
                .map_err(p_err)?;
        }
    }

    let new_item_count = items
        .iter()
        .filter(|i| !existing_set.contains(&i.item_id))
        .count();
    let total_items = existing_items.len() + new_item_count;

    tracing::info!(
        "foreach '{}': {} items to process (over={}, max_parallel={})",
        node.name,
        total_items,
        node.over,
        node.max_parallel,
    );

    emit_event(
        state,
        EngineEvent::FanOutItemsCollected { count: total_items },
    );

    if total_items == 0 {
        let context = format!("foreach {}: no items to process", node.name);
        let empty_output = Some(r#"{"items":[]}"#.to_string());
        super::persist_completed_step(
            state,
            super::StepRef {
                id: &step_id,
                name: &step_key,
            },
            None,
            Some(context.clone()),
            Some(context.clone()),
            None,
            0,
            empty_output.clone(),
            None,
        )?;

        record_foreach_step_success(
            state,
            step_key,
            &node.name,
            context,
            iteration,
            empty_output,
        );
        return Ok(());
    }

    // Phase 2: Parallel dispatch loop

    let max_slots = if node.max_parallel == 0 {
        1
    } else {
        node.max_parallel as usize
    };

    let mut pending_items = state
        .persistence
        .get_fan_out_items(&step_id, Some(FanOutItemStatus::Pending))
        .map_err(p_err)?;
    // Items left `running` by an earlier attempt of this step (its children suspended).
    // One with a child run is resumed; one whose child never started starts again.
    let mut to_resume: std::collections::VecDeque<(crate::types::FanOutItemRow, String)> =
        std::collections::VecDeque::new();
    for item in existing_items.iter().filter(|i| i.status == "running") {
        match item.child_run_id.as_deref() {
            Some(id) if id != DISPATCHING && !id.is_empty() => {
                to_resume.push_back((item.clone(), id.to_string()))
            }
            _ => pending_items.push(item.clone()),
        }
    }

    // Build dependency maps when ordered execution is requested.
    // edges: (blocker_item_id, dependent_item_id) — blocker must finish before dependent starts.
    let (dep_map, dependents_map): (
        HashMap<String, HashSet<String>>,
        HashMap<String, HashSet<String>>,
    ) = if node.ordered && provider.supports_ordered() {
        let edges = provider.dependencies(&step_id)?;
        let mut dep: HashMap<String, HashSet<String>> = HashMap::new();
        let mut rev: HashMap<String, HashSet<String>> = HashMap::new();
        for (blocker, dependent) in edges {
            rev.entry(blocker.clone())
                .or_default()
                .insert(dependent.clone());
            dep.entry(dependent).or_default().insert(blocker);
        }
        (dep, rev)
    } else {
        (HashMap::new(), HashMap::new())
    };

    // Lookup maps built once from the initial pending set.
    let cap = pending_items.len();
    let mut db_id_to_item_id: HashMap<String, String> = HashMap::with_capacity(cap);
    let mut item_id_to_db_id: HashMap<String, String> = HashMap::with_capacity(cap);
    let mut item_ref_map: HashMap<String, String> = HashMap::with_capacity(cap);
    for i in pending_items.iter().chain(to_resume.iter().map(|(i, _)| i)) {
        db_id_to_item_id.insert(i.id.clone(), i.item_id.clone());
        item_id_to_db_id.insert(i.item_id.clone(), i.id.clone());
        item_ref_map.insert(i.item_id.clone(), i.item_ref.clone());
    }

    // Channel: spawned threads send (fan_out_item_db_id, outcome, child_run_id).
    let (tx, rx) = mpsc::channel::<(String, ChildOutcome, Option<String>)>();
    // Items that ended before this attempt keep their child runs in the aggregate output.
    let mut child_run_id_by_item: HashMap<String, String> = existing_items
        .iter()
        .filter_map(|i| match i.child_run_id.as_deref() {
            Some(id) if id != DISPATCHING && !id.is_empty() => {
                Some((i.item_id.clone(), id.to_string()))
            }
            _ => None,
        })
        .collect();

    // Snapshot the parent context once; shared via Arc across all thread spawns.
    let parent_ctx = Arc::new(ForeachParentCtx::from_state(
        state,
        Arc::clone(&child_runner),
    ));

    // `node.inputs` values are templates, resolved per item. Clone once outside the dispatch
    // loop, and read the parent's variables once per step rather than once per item.
    let base_inputs = node.inputs.clone();
    let parent_vars = build_variable_map(state);

    // Seed terminal counts from items that were already terminal before this dispatch
    // (e.g. partially-resumed runs).  New completions/failures/skips are tracked
    // incrementally below so the final phase can skip a DB re-query.
    // Single pass over existing_items to avoid iterating the slice three times.
    let (mut completed_count, mut failed_count, mut skipped_count) =
        existing_items
            .iter()
            .fold((0usize, 0usize, 0usize), |(comp, fail, skip), i| {
                (
                    comp + usize::from(i.status == "completed"),
                    fail + usize::from(i.status == "failed"),
                    skip + usize::from(i.status == "skipped"),
                )
            });

    // Dispatch-loop tracking state.
    // Split pending items into ready (all deps met) and waiting (deps outstanding).
    // At the start terminal_ids is empty, so items with no deps are immediately ready.
    let mut in_flight: usize = 0;
    // A resumed step whose earlier attempt already failed an item under `halt` only
    // resumes its suspended children.
    let mut halt = failed_count > 0 && matches!(node.on_child_fail, OnChildFail::Halt);
    // The first child that suspended on a pool; once set, nothing new is dispatched and
    // the step suspends after the running children end.
    let mut suspension: Option<crate::types::RunSuspension> = None;
    // item_ids that have reached a terminal state (completed, failed, or skipped),
    // including those that ended before a resume.
    let mut terminal_ids: HashSet<String> = existing_items
        .iter()
        .filter(|i| matches!(i.status.as_str(), "completed" | "failed" | "skipped"))
        .map(|i| i.item_id.clone())
        .collect();

    let (ready_vec, mut waiting): (Vec<_>, Vec<_>) = pending_items
        .into_iter()
        .partition(|item| is_eligible(&item.item_id, &dep_map, &terminal_ids));
    let mut ready: std::collections::VecDeque<crate::types::FanOutItemRow> =
        ready_vec.into_iter().collect();

    tracing::info!(
        "foreach '{}': starting parallel dispatch (max_slots={}, items={}, resumed={})",
        node.name,
        max_slots,
        ready.len() + waiting.len(),
        to_resume.len(),
    );

    // From here on only the child runs work.
    crate::pools::stop_working(state);
    let pool = threadpool::ThreadPool::new(max_slots);

    loop {
        // External cancel poll. Best-effort — the cancel signal lands on
        // `state.cancellation`, and the controlled drain at the `is_cancelled()`
        // check below picks it up. #2731.
        let _ = state.check_cancellation_throttled();

        // 1. When threads are in-flight, block briefly on the first result to yield
        //    the CPU instead of spinning. Then drain any additional ready results.
        let mut completed: Vec<(String, ChildOutcome, Option<String>)> = Vec::new();
        if in_flight > 0 {
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(m) => completed.push(m),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
        while let Ok(m) = rx.try_recv() {
            completed.push(m);
        }

        let mut batch: Vec<(String, FanOutItemUpdate)> = Vec::new();
        for (item_db_id, outcome, child_run_id) in completed {
            in_flight -= 1;

            if let Some(run_id) = child_run_id {
                if let Some(item_id) = db_id_to_item_id.get(&item_db_id) {
                    child_run_id_by_item.insert(item_id.clone(), run_id);
                }
            }

            let item_id = db_id_to_item_id
                .get(&item_db_id)
                .cloned()
                .ok_or_else(|| EngineError::Workflow(format!(
                    "foreach '{}': internal invariant violation — no item_id for db_id '{item_db_id}'",
                    node.name
                )))?;
            let item_ref = item_ref_map.get(&item_id).cloned().unwrap_or_else(|| {
                tracing::warn!(
                    item_id = %item_id,
                    "foreach: item_ref map miss for item — item_ref will be empty"
                );
                String::new()
            });

            // A child that suspended on a pool keeps its item `running` with its child run
            // id, to be resumed after the run resumes. The first suspension is reported.
            if let ChildOutcome::Suspended(s) = outcome {
                tracing::info!(
                    "foreach '{}': item '{}' → suspended ({})",
                    node.name,
                    item_ref,
                    s.kind
                );
                if let Some(run_id) = child_run_id_by_item.get(&item_id) {
                    batch.push((
                        item_db_id,
                        FanOutItemUpdate::Running {
                            child_run_id: run_id.clone(),
                        },
                    ));
                }
                suspension.get_or_insert(s);
                continue;
            }

            // A user cancel or an engine shutdown in the child cancels the run. The item is
            // skipped (there is no cancelled item status) and is neither a failure nor
            // subject to on_child_fail.
            if let ChildOutcome::Cancelled(reason) = &outcome {
                state.cancellation.cancel(reason.clone());
                tracing::info!("foreach '{}': item '{}' → cancelled", node.name, item_ref);
                batch.push((
                    item_db_id,
                    FanOutItemUpdate::Terminal {
                        status: FanOutItemStatus::Skipped,
                    },
                ));
                skipped_count += 1;
                terminal_ids.insert(item_id);
                continue;
            }
            let succeeded = matches!(outcome, ChildOutcome::Succeeded);

            batch.push((
                item_db_id,
                FanOutItemUpdate::Terminal {
                    status: if succeeded {
                        FanOutItemStatus::Completed
                    } else {
                        FanOutItemStatus::Failed
                    },
                },
            ));

            emit_event(
                state,
                EngineEvent::FanOutItemCompleted {
                    item_id: item_id.clone(),
                    succeeded,
                },
            );

            if succeeded {
                completed_count += 1;
                tracing::info!("foreach '{}': item '{}' → completed", node.name, item_ref);
            } else {
                failed_count += 1;
                tracing::warn!("foreach '{}': item '{}' → failed", node.name, item_ref);
            }

            terminal_ids.insert(item_id.clone());
            let mut newly_terminal = vec![item_id.clone()];

            if !succeeded {
                match node.on_child_fail {
                    OnChildFail::Halt => {
                        tracing::warn!(
                            "foreach '{}': on_child_fail=halt, stopping dispatch",
                            node.name
                        );
                        halt = true;
                    }
                    OnChildFail::SkipDependents => {
                        let to_skip =
                            collect_transitive_dependents(&item_id, &dependents_map, &terminal_ids);
                        skipped_count += to_skip.len();
                        for skip_id in &to_skip {
                            if let Some(skip_db_id) = item_id_to_db_id.get(skip_id) {
                                batch.push((
                                    skip_db_id.clone(),
                                    FanOutItemUpdate::Terminal {
                                        status: FanOutItemStatus::Skipped,
                                    },
                                ));
                            }
                            terminal_ids.insert(skip_id.clone());
                            newly_terminal.push(skip_id.clone());
                        }
                        ready.retain(|i| !to_skip.contains(&i.item_id));
                        waiting.retain(|i| !to_skip.contains(&i.item_id));
                        if !to_skip.is_empty() {
                            tracing::info!(
                                "foreach '{}': skipped {} dependents of '{}'",
                                node.name,
                                to_skip.len(),
                                item_id
                            );
                        }
                    }
                    OnChildFail::Continue => {}
                }
            }

            // After recording terminal items, promote newly eligible waiting items to ready.
            // Only check items that are dependents of the newly terminal items — an item
            // can only become eligible when one of its dependencies becomes terminal.
            if !waiting.is_empty() {
                let mut candidates = HashSet::new();
                for tid in &newly_terminal {
                    if let Some(deps) = dependents_map.get(tid) {
                        candidates.extend(deps.iter().cloned());
                    }
                }
                if !candidates.is_empty() {
                    waiting.retain(|item| {
                        if candidates.contains(&item.item_id)
                            && is_eligible(&item.item_id, &dep_map, &terminal_ids)
                        {
                            ready.push_back(item.clone());
                            false
                        } else {
                            true
                        }
                    });
                }
            }
        }
        if !batch.is_empty() {
            state
                .persistence
                .batch_update_fan_out_items(&batch, chrono::Utc::now())
                .map_err(p_err)?;
        }

        // 2. Check parent cancellation.
        if state.cancellation.is_cancelled() {
            tracing::info!(
                "foreach '{}': cancelled — draining {} in-flight",
                node.name,
                in_flight
            );
            break;
        }

        // 3. Resume children that had suspended, then dispatch new items while slots are
        //    available and we're not halted or suspending. A pause asked for the run's tree
        //    starts no further child: the running ones pause themselves or finish, and the
        //    step then suspends with the pause.
        let has_work = !to_resume.is_empty() || (!halt && !ready.is_empty());
        if suspension.is_none() && in_flight < max_slots && has_work {
            if let Some(paused) = crate::pause::pause_seen(state, &node.name) {
                tracing::info!(
                    "foreach '{}': paused — starting no further item, {in_flight} in flight",
                    node.name
                );
                suspension = Some(paused);
            }
        }
        while suspension.is_none() && in_flight < max_slots {
            let Some((item, child_run_id)) = to_resume.pop_front() else {
                break;
            };
            tracing::info!(
                "foreach '{}': resuming item '{}' (child run {child_run_id})",
                node.name,
                item.item_ref
            );
            let ctx = Arc::clone(&parent_ctx);
            let model = state.model.clone();
            let item_db_id = item.id.clone();
            let tx_clone = tx.clone();
            pool.execute(move || {
                let res = ctx.child_runner.resume_child(
                    &child_run_id,
                    model.as_deref(),
                    &ctx.parent_workflow_ctx,
                );
                let (outcome, run_id) = child_outcome(res, None, &item_db_id);
                let run_id = run_id.or(Some(child_run_id));
                if let Err(e) = tx_clone.send((item_db_id, outcome, run_id)) {
                    tracing::error!(
                        "foreach: result channel broken (main thread dropped): {}",
                        e
                    );
                }
            });
            in_flight += 1;
        }
        let mut no_more_eligible = false;
        if !halt && suspension.is_none() && to_resume.is_empty() {
            while in_flight < max_slots {
                let item = match ready.pop_front() {
                    Some(item) => item,
                    None => {
                        no_more_eligible = true;
                        break;
                    }
                };

                emit_event(
                    state,
                    EngineEvent::FanOutItemStarted {
                        item_id: item.item_id.clone(),
                    },
                );

                state
                    .persistence
                    .update_fan_out_item(
                        &item.id,
                        FanOutItemUpdate::Running {
                            child_run_id: "dispatching".to_string(),
                        },
                        chrono::Utc::now(),
                    )
                    .map_err(p_err)?;

                let mut item_vars: HashMap<String, String> = HashMap::new();
                // Inject context entries first so struct-level fields always win.
                for (k, v) in &item.context {
                    item_vars.insert(format!("item.{k}"), v.clone());
                }
                item_vars.insert("item.id".to_string(), item.item_id.clone());
                item_vars.insert("item.ref".to_string(), item.item_ref.clone());

                // Item variables win over parent variables of the same name.
                let mut vars = parent_vars.clone();
                vars.extend(item_vars.iter().map(|(k, v)| (k.clone(), v.clone())));
                let mut child_inputs: HashMap<String, String> = base_inputs
                    .iter()
                    .map(|(k, v)| (k.clone(), substitute_variables_keep_literal(v, &vars)))
                    .collect();
                // Keep the raw item.* entries; existing children read them directly.
                child_inputs.extend(item_vars);

                let ctx = Arc::clone(&parent_ctx);
                let workflow_name = node.workflow.clone();
                let inputs = child_inputs;
                let item_db_id = item.id.clone();
                let child_cancellation = state.cancellation.child();
                let tx_clone = tx.clone();
                let depth = state.depth;

                pool.execute(move || {
                    let child_token = child_cancellation.clone();
                    let res = ctx.child_runner.execute_child(
                        &workflow_name,
                        &ctx.parent_workflow_ctx,
                        ChildWorkflowInput {
                            inputs,
                            iteration,
                            as_identity: None,
                            depth: depth + 1,
                            parent_step_id: None,
                            cancellation: child_cancellation,
                        },
                    );
                    let (outcome, child_run_id) =
                        child_outcome(res, Some(&child_token), &item_db_id);

                    if let Err(e) = tx_clone.send((item_db_id, outcome, child_run_id)) {
                        tracing::error!(
                            "foreach: result channel broken (main thread dropped): {}",
                            e
                        );
                    }
                });

                in_flight += 1;
            }
        }

        // 4. Exit when all work is done: every child ended, or the running children ended
        //    after one suspended.
        if in_flight == 0 && (halt || no_more_eligible || suspension.is_some()) {
            break;
        }
    }

    // A child suspended on a pool: leave the step waiting (its items keep their state,
    // and children not started yet start after the resume) and suspend this run with the
    // first suspension. A cancel wins over a suspension.
    if let Some(suspension) = suspension {
        if !state.cancellation.is_cancelled() {
            tracing::info!(
                "foreach '{}': suspending ({completed_count} completed, {failed_count} failed)",
                node.name
            );
            return super::suspend_step(state, &step_id, None, suspension);
        }
    }

    // Phase 3: Step completion — use in-memory counters accumulated during dispatch
    // to avoid an extra DB round-trip for counting terminal items.

    let context = format!(
        "foreach {}: {completed_count} completed, {failed_count} failed, {skipped_count} skipped of {total_items} {}",
        node.name, node.over,
    );

    let step_succeeded = failed_count == 0;

    let structured_output = match build_foreach_structured_output(
        &state.persistence,
        &step_id,
        &child_run_id_by_item,
    ) {
        Ok(json) => Some(json),
        Err(e) => {
            tracing::warn!(
                "foreach '{}': failed to build structured_output: {e}",
                node.name
            );
            None
        }
    };

    let generation = state.expect_lease_generation();

    // A cancelled run (a child's cancel passed up, or an external cancel) ends cancelled, not
    // completed or failed. There is no Cancelled step status, so the row is Failed with no
    // step_error, as in `call.rs`.
    if state.cancellation.is_cancelled() {
        tracing::info!("foreach '{}': cancelled ({context})", node.name);
        super::record_step_cancelled(
            state,
            super::StepRef {
                id: &step_id,
                name: &step_key,
            },
            format!("foreach '{}' cancelled", node.name),
            None,
            0,
            Some(context),
            structured_output,
        )?;
        return state.cancellation.error_if_cancelled();
    }

    if step_succeeded {
        super::finish_step(
            state,
            super::StepRef {
                id: &step_id,
                name: &step_key,
            },
            StepUpdate {
                generation,
                status: WorkflowStepStatus::Completed,
                child_run_id: None,
                result_text: Some(context.clone()),
                context_out: Some(context.clone()),
                markers_out: None,
                retry_count: Some(0),
                structured_output: structured_output.clone(),
                step_error: None,
                output_file: None,
                failure_cause: None,
            },
        )?;

        record_foreach_step_success(
            state,
            step_key,
            &node.name,
            context,
            iteration,
            structured_output,
        );
    } else {
        let error_msg = format!(
            "foreach '{}': {failed_count} of {total_items} items failed",
            node.name
        );

        super::finish_step(
            state,
            super::StepRef {
                id: &step_id,
                name: &step_key,
            },
            StepUpdate {
                generation,
                status: WorkflowStepStatus::Failed,
                child_run_id: None,
                result_text: Some(error_msg.clone()),
                context_out: Some(context),
                markers_out: None,
                retry_count: Some(0),
                structured_output,
                step_error: Some(error_msg.clone()),
                output_file: None,
                failure_cause: None,
            },
        )?;

        return record_step_failure(state, step_key, &node.name, error_msg, 1, true);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet, VecDeque};

    use crate::types::FanOutItemRow;

    use super::{collect_transitive_dependents, is_eligible};

    fn make_row(item_id: &str, status: &str) -> FanOutItemRow {
        FanOutItemRow {
            id: format!("db-{item_id}"),
            step_run_id: "step".to_string(),
            item_type: "repo".to_string(),
            item_id: item_id.to_string(),
            item_ref: format!("ref-{item_id}"),
            child_run_id: None,
            status: status.to_string(),
            dispatched_at: None,
            completed_at: None,
            context: std::collections::HashMap::new(),
        }
    }

    /// Simulates the still_waiting promotion loop: drains `waiting` into `ready` for
    /// items whose dependencies are all in `terminal_ids`.
    fn promote_waiting(
        waiting: &mut Vec<FanOutItemRow>,
        ready: &mut VecDeque<FanOutItemRow>,
        dep_map: &HashMap<String, HashSet<String>>,
        terminal_ids: &HashSet<String>,
    ) {
        waiting.retain(|item| {
            if is_eligible(&item.item_id, dep_map, terminal_ids) {
                ready.push_back(item.clone());
                false
            } else {
                true
            }
        });
    }

    /// Verifies that the seeding fold correctly counts pre-existing terminal items
    /// on partial resume without iterating the slice more than once.
    #[test]
    fn seed_counts_from_existing_terminal_items() {
        let existing = [
            make_row("a", "completed"),
            make_row("b", "completed"),
            make_row("c", "failed"),
            make_row("d", "skipped"),
            make_row("e", "pending"), // must NOT contribute to any count
        ];

        let (completed, failed, skipped) =
            existing
                .iter()
                .fold((0usize, 0usize, 0usize), |(comp, fail, skip), i| {
                    (
                        comp + usize::from(i.status == "completed"),
                        fail + usize::from(i.status == "failed"),
                        skip + usize::from(i.status == "skipped"),
                    )
                });

        assert_eq!(completed, 2, "expected 2 completed");
        assert_eq!(failed, 1, "expected 1 failed");
        assert_eq!(skipped, 1, "expected 1 skipped");
    }

    /// No dependencies: all items start in ready immediately (terminal_ids empty).
    #[test]
    fn no_dependencies_all_items_start_ready() {
        let dep_map: HashMap<String, HashSet<String>> = HashMap::new();
        let terminal_ids: HashSet<String> = HashSet::new();

        let items = vec![
            make_row("a", "pending"),
            make_row("b", "pending"),
            make_row("c", "pending"),
        ];

        let (ready_vec, waiting): (Vec<_>, Vec<_>) = items
            .into_iter()
            .partition(|item| is_eligible(&item.item_id, &dep_map, &terminal_ids));

        assert_eq!(ready_vec.len(), 3, "all items should be ready with no deps");
        assert!(waiting.is_empty(), "nothing should be waiting");
    }

    /// Linear chain A → B: B stays waiting until A is terminal, then B moves to ready.
    #[test]
    fn linear_chain_b_waits_for_a_then_becomes_ready() {
        let mut dep_map: HashMap<String, HashSet<String>> = HashMap::new();
        // B depends on A
        dep_map
            .entry("b".to_string())
            .or_default()
            .insert("a".to_string());

        let mut terminal_ids: HashSet<String> = HashSet::new();

        let items = vec![make_row("a", "pending"), make_row("b", "pending")];

        let (ready_vec, mut waiting): (Vec<_>, Vec<_>) = items
            .into_iter()
            .partition(|item| is_eligible(&item.item_id, &dep_map, &terminal_ids));
        let mut ready: VecDeque<FanOutItemRow> = ready_vec.into_iter().collect();

        assert_eq!(ready.len(), 1, "only A should be ready initially");
        assert_eq!(ready.front().unwrap().item_id, "a");
        assert_eq!(waiting.len(), 1, "B should be waiting");

        // Simulate A completing
        terminal_ids.insert("a".to_string());
        promote_waiting(&mut waiting, &mut ready, &dep_map, &terminal_ids);

        // After promotion, A is consumed, B should now be in ready
        // Drain the 'a' item from ready (it was dispatched)
        let dispatched = ready.pop_front().unwrap();
        assert_eq!(dispatched.item_id, "a");

        assert_eq!(ready.len(), 1, "B should now be in ready after A completed");
        assert_eq!(ready.front().unwrap().item_id, "b");
        assert!(waiting.is_empty(), "nothing should remain waiting");
    }

    /// Diamond dependency: C and D both depend on A.
    /// Once A completes both C and D should move to ready simultaneously.
    #[test]
    fn diamond_both_dependents_promoted_after_common_dep_completes() {
        let mut dep_map: HashMap<String, HashSet<String>> = HashMap::new();
        // C depends on A, D depends on A
        dep_map
            .entry("c".to_string())
            .or_default()
            .insert("a".to_string());
        dep_map
            .entry("d".to_string())
            .or_default()
            .insert("a".to_string());

        let mut terminal_ids: HashSet<String> = HashSet::new();

        let items = vec![
            make_row("a", "pending"),
            make_row("c", "pending"),
            make_row("d", "pending"),
        ];

        let (ready_vec, mut waiting): (Vec<_>, Vec<_>) = items
            .into_iter()
            .partition(|item| is_eligible(&item.item_id, &dep_map, &terminal_ids));
        let mut ready: VecDeque<FanOutItemRow> = ready_vec.into_iter().collect();

        assert_eq!(ready.len(), 1, "only A should start ready");
        assert_eq!(waiting.len(), 2, "C and D should be waiting");

        // A completes
        terminal_ids.insert("a".to_string());
        promote_waiting(&mut waiting, &mut ready, &dep_map, &terminal_ids);

        // Both C and D should now be ready (plus A still in deque before it's dispatched)
        assert!(
            waiting.is_empty(),
            "no items should remain waiting after A completes"
        );
        // ready should contain A (already there) + C + D = 3
        assert_eq!(ready.len(), 3, "A, C, D should all be in ready");
    }

    /// Items already in existing_set are skipped; their dependents become eligible.
    #[test]
    fn already_completed_items_enable_dependents() {
        let mut dep_map: HashMap<String, HashSet<String>> = HashMap::new();
        // B depends on A
        dep_map
            .entry("b".to_string())
            .or_default()
            .insert("a".to_string());

        // A is already in existing_set (completed before this dispatch loop)
        let existing_set: HashSet<String> = ["a".to_string()].into_iter().collect();
        // terminal_ids seeds from existing completed items
        let mut terminal_ids: HashSet<String> = existing_set.clone();

        // Only B is a new pending item (A was completed earlier)
        let pending_items = vec![make_row("b", "pending")];

        let (ready_vec, waiting): (Vec<_>, Vec<_>) = pending_items
            .into_iter()
            .partition(|item| is_eligible(&item.item_id, &dep_map, &terminal_ids));
        let ready: VecDeque<FanOutItemRow> = ready_vec.into_iter().collect();

        assert_eq!(
            ready.len(),
            1,
            "B should be immediately ready because A is already terminal"
        );
        assert!(waiting.is_empty());

        // Also verify collect_transitive_dependents with everything already terminal
        terminal_ids.insert("b".to_string());
        let mut dependents_map: HashMap<String, HashSet<String>> = HashMap::new();
        dependents_map
            .entry("a".to_string())
            .or_default()
            .insert("b".to_string());
        let transitive = collect_transitive_dependents("a", &dependents_map, &terminal_ids);
        assert!(
            transitive.is_empty(),
            "B is already terminal so transitive set should be empty"
        );
    }

    /// Regression for #2728: `ForeachParentCtx::from_state` must capture the
    /// parent's *real* projection, not the forked-template's empty inputs.
    ///
    /// Prior behavior: pool.execute projected `ChildWorkflowContext` from a
    /// `child_state` cloned from `template = state.fork_child(...)`, and
    /// `fork_child` clears `inputs`. The bridge resolves `ticket_id` /
    /// `repo_id` via `parent_ctx.inputs.get(...)`, so foreach children always
    /// got `ticket_id = None` / `repo_id = None` on `workflow_runs`. This test
    /// asserts that the captured `parent_workflow_ctx.inputs` carries the
    /// parent's actual values.
    #[test]
    fn from_state_captures_parent_inputs_for_child_workflow_context() {
        use std::sync::Arc;

        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::persistence_memory::InMemoryWorkflowPersistence;

        use crate::types::WorkflowResult;

        struct DummyChildRunner;
        impl ChildWorkflowRunner for DummyChildRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                _: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                unimplemented!()
            }
        }

        let mut parent_inputs = HashMap::new();
        parent_inputs.insert("ticket_id".to_string(), "TICK-100".to_string());
        parent_inputs.insert("repo_id".to_string(), "repo-42".to_string());
        parent_inputs.insert("foo".to_string(), "bar".to_string());

        let mut parent = crate::test_helpers::make_test_execution_state(
            Arc::new(InMemoryWorkflowPersistence::new()),
            "parent-run".into(),
        );
        parent.inputs = parent_inputs.clone();
        parent.lease_generation = None;

        let ctx = super::ForeachParentCtx::from_state(&parent, Arc::new(DummyChildRunner));

        // Captured projection must carry parent's intact inputs.
        assert_eq!(
            ctx.parent_workflow_ctx
                .inputs
                .get("ticket_id")
                .map(String::as_str),
            Some("TICK-100"),
            "foreach parent_workflow_ctx must preserve parent's ticket_id; \
             the bridge resolves child-run ticket_id from this map. #2728"
        );
        assert_eq!(
            ctx.parent_workflow_ctx
                .inputs
                .get("repo_id")
                .map(String::as_str),
            Some("repo-42"),
            "foreach parent_workflow_ctx must preserve parent's repo_id"
        );
        assert_eq!(ctx.parent_workflow_ctx.inputs, parent_inputs);
        assert_eq!(ctx.parent_workflow_ctx.workflow_run_id, "parent-run");
    }

    /// Regression for #2731: the foreach wait loop must keep polling for
    /// cancellation while children are running. Foreach already had a 50 ms
    /// `recv_timeout`, but it didn't check — so a long-running child meant
    /// cancellation signals were missed.
    #[test]
    fn foreach_wait_loop_polls_cancellation_during_long_children() {
        use std::sync::Arc;
        use std::time::Duration;

        use crate::dsl::{ForEachNode, OnChildFail, OnCycle};
        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::traits::item_provider::{
            FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
        };
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::NewRun;
        use crate::types::WorkflowResult;

        struct OneItemProvider;
        impl ItemProvider for OneItemProvider {
            fn name(&self) -> &str {
                "test_items"
            }
            fn items(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &ProviderInfo,
                _scope: Option<&dyn std::any::Any>,
                _filter: &HashMap<String, String>,
            ) -> Result<Vec<FanOutItem>> {
                Ok(vec![FanOutItem {
                    item_type: "test".into(),
                    item_id: "item-1".into(),
                    item_ref: "ref-1".into(),
                    context: HashMap::new(),
                }])
            }
        }

        struct SleepingChildRunner;
        impl ChildWorkflowRunner for SleepingChildRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                _: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                std::thread::sleep(Duration::from_millis(800));
                Ok(WorkflowResult {
                    workflow_run_id: "child-run".into(),
                    workflow_name: "child-wf".into(),
                    all_succeeded: true,
                    total_duration_ms: 0,
                    extensions: Default::default(),
                    suspended: None,
                })
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                Ok(None)
            }
        }

        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = cp
            .create_run(
                NewRun {
                    workflow_name: "wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap()
            .id;
        let cp_for_state: Arc<dyn WorkflowPersistence> = Arc::clone(&cp) as _;

        let mut registry = ItemProviderRegistry::new();
        registry.register(OneItemProvider);

        let mut state = crate::test_helpers::make_test_execution_state(cp_for_state, run_id);
        state.child_runner = Some(Arc::new(SleepingChildRunner));
        state.registry = Arc::new(registry);

        let node = ForEachNode {
            name: "foreach-test".into(),
            over: "test_items".into(),
            scope: None,
            filter: HashMap::new(),
            ordered: false,
            on_cycle: OnCycle::Fail,
            max_parallel: 1,
            workflow: "child-wf".into(),
            inputs: HashMap::new(),
            on_child_fail: OnChildFail::Continue,
            resource: None,
        };

        super::execute_foreach(&mut state, &node, 0).unwrap();
    }

    /// All 3 children succeed and each writes a structured_output step.
    /// The parent step's structured_output must be a JSON aggregate sorted by item_id.
    #[test]
    fn foreach_aggregates_all_success() {
        use std::sync::Arc;

        use crate::dsl::{ForEachNode, OnChildFail, OnCycle};
        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus;
        use crate::traits::item_provider::{
            FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
        };
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewRun, NewStep, StepUpdate};
        use crate::types::WorkflowResult;

        struct ThreeItemProvider;
        impl ItemProvider for ThreeItemProvider {
            fn name(&self) -> &str {
                "three_items"
            }
            fn items(
                &self,
                _: &dyn crate::traits::run_context::RunContext,
                _: &ProviderInfo,
                _: Option<&dyn std::any::Any>,
                _: &HashMap<String, String>,
            ) -> Result<Vec<FanOutItem>> {
                Ok(vec![
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-a".into(),
                        item_ref: "ref-a".into(),
                        context: HashMap::new(),
                    },
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-b".into(),
                        item_ref: "ref-b".into(),
                        context: HashMap::new(),
                    },
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-c".into(),
                        item_ref: "ref-c".into(),
                        context: HashMap::new(),
                    },
                ])
            }
        }

        struct SuccessRunner {
            persistence: Arc<dyn WorkflowPersistence>,
        }
        impl ChildWorkflowRunner for SuccessRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                input: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                let item_id = input.inputs.get("item.id").cloned().unwrap_or_default();
                let run = self
                    .persistence
                    .create_run(
                        NewRun {
                            workflow_name: "child-wf".into(),
                            parent_run_id: String::new(),
                            dry_run: false,
                            trigger: "foreach".into(),
                            definition_snapshot: None,
                            parent_workflow_run_id: None,
                        },
                        chrono::Utc::now(),
                    )
                    .unwrap();
                let step_id = self
                    .persistence
                    .insert_step(
                        NewStep {
                            generation: 0,
                            workflow_run_id: run.id.clone(),
                            step_name: "step-1".into(),
                            role: "assistant".into(),
                            can_commit: false,
                            position: 0,
                            iteration: 0,
                            retry_count: Some(0),
                            gate: None,
                            script: None,
                        },
                        chrono::Utc::now(),
                    )
                    .unwrap();
                self.persistence
                    .update_step(
                        &step_id,
                        StepUpdate {
                            generation: 0,
                            status: WorkflowStepStatus::Completed,
                            child_run_id: None,
                            result_text: None,
                            context_out: None,
                            markers_out: None,
                            retry_count: Some(0),
                            structured_output: Some(format!(
                                r#"{{"value":"output-for-{item_id}"}}"#
                            )),
                            step_error: None,
                            output_file: None,
                            failure_cause: None,
                        },
                        chrono::Utc::now(),
                    )
                    .unwrap();
                Ok(WorkflowResult {
                    workflow_run_id: run.id,
                    workflow_name: "child-wf".into(),
                    all_succeeded: true,
                    total_duration_ms: 0,
                    extensions: Default::default(),
                    suspended: None,
                })
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                Ok(None)
            }
        }

        let mem = Arc::new(InMemoryWorkflowPersistence::new());
        let run_id = mem
            .create_run(
                NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap()
            .id;
        let mem_dyn: Arc<dyn WorkflowPersistence> = mem;
        let runner = Arc::new(SuccessRunner {
            persistence: Arc::clone(&mem_dyn),
        });

        let mut registry = ItemProviderRegistry::new();
        registry.register(ThreeItemProvider);

        let mut state =
            crate::test_helpers::make_test_execution_state(Arc::clone(&mem_dyn), run_id.clone());
        state.child_runner = Some(runner);
        state.registry = Arc::new(registry);

        let node = ForEachNode {
            name: "agg-success".into(),
            over: "three_items".into(),
            scope: None,
            filter: HashMap::new(),
            ordered: false,
            on_cycle: OnCycle::Fail,
            max_parallel: 3,
            workflow: "child-wf".into(),
            inputs: HashMap::new(),
            on_child_fail: OnChildFail::Continue,
            resource: None,
        };

        super::execute_foreach(&mut state, &node, 0).unwrap();

        let steps = mem_dyn.get_steps(&run_id).unwrap();
        let foreach_step = steps
            .iter()
            .find(|s| s.step_name == "foreach:agg-success")
            .expect("foreach step must exist in persistence");
        let so = foreach_step
            .structured_output
            .as_deref()
            .expect("structured_output must be set on all-success foreach");
        let val: serde_json::Value = serde_json::from_str(so).unwrap();
        let items = val["items"].as_array().expect("items must be an array");
        assert_eq!(items.len(), 3, "all 3 items must appear in aggregate");
        assert_eq!(items[0]["item_id"], "item-a");
        assert_eq!(items[0]["status"], "completed");
        assert_eq!(items[0]["output"]["value"], "output-for-item-a");
        assert_eq!(items[1]["item_id"], "item-b");
        assert_eq!(items[1]["status"], "completed");
        assert_eq!(items[1]["output"]["value"], "output-for-item-b");
        assert_eq!(items[2]["item_id"], "item-c");
        assert_eq!(items[2]["status"], "completed");
        assert_eq!(items[2]["output"]["value"], "output-for-item-c");
    }

    /// 1 child succeeds with output, 1 child fails (no output).
    /// Step fails but structured_output includes both items with their statuses.
    #[test]
    fn foreach_aggregates_partial_failure() {
        use std::sync::Arc;

        use crate::dsl::{ForEachNode, OnChildFail, OnCycle};
        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::status::WorkflowStepStatus;
        use crate::traits::item_provider::{
            FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
        };
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{NewRun, NewStep, StepUpdate};
        use crate::types::WorkflowResult;

        struct TwoItemProvider;
        impl ItemProvider for TwoItemProvider {
            fn name(&self) -> &str {
                "two_items"
            }
            fn items(
                &self,
                _: &dyn crate::traits::run_context::RunContext,
                _: &ProviderInfo,
                _: Option<&dyn std::any::Any>,
                _: &HashMap<String, String>,
            ) -> Result<Vec<FanOutItem>> {
                Ok(vec![
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-a".into(),
                        item_ref: "ref-a".into(),
                        context: HashMap::new(),
                    },
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-b".into(),
                        item_ref: "ref-b".into(),
                        context: HashMap::new(),
                    },
                ])
            }
        }

        struct PartialRunner {
            persistence: Arc<dyn WorkflowPersistence>,
        }
        impl ChildWorkflowRunner for PartialRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                input: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                let item_id = input.inputs.get("item.id").cloned().unwrap_or_default();
                let run = self
                    .persistence
                    .create_run(
                        NewRun {
                            workflow_name: "child-wf".into(),
                            parent_run_id: String::new(),
                            dry_run: false,
                            trigger: "foreach".into(),
                            definition_snapshot: None,
                            parent_workflow_run_id: None,
                        },
                        chrono::Utc::now(),
                    )
                    .unwrap();
                if item_id == "item-a" {
                    let step_id = self
                        .persistence
                        .insert_step(
                            NewStep {
                                generation: 0,
                                workflow_run_id: run.id.clone(),
                                step_name: "step-1".into(),
                                role: "assistant".into(),
                                can_commit: false,
                                position: 0,
                                iteration: 0,
                                retry_count: Some(0),
                                gate: None,
                                script: None,
                            },
                            chrono::Utc::now(),
                        )
                        .unwrap();
                    self.persistence
                        .update_step(
                            &step_id,
                            StepUpdate {
                                generation: 0,
                                status: WorkflowStepStatus::Completed,
                                child_run_id: None,
                                result_text: None,
                                context_out: None,
                                markers_out: None,
                                retry_count: Some(0),
                                structured_output: Some(r#"{"result":"ok"}"#.into()),
                                step_error: None,
                                output_file: None,
                                failure_cause: None,
                            },
                            chrono::Utc::now(),
                        )
                        .unwrap();
                    Ok(WorkflowResult {
                        workflow_run_id: run.id,
                        workflow_name: "child-wf".into(),
                        all_succeeded: true,
                        total_duration_ms: 0,
                        extensions: Default::default(),
                        suspended: None,
                    })
                } else {
                    // item-b: failed child with no structured_output
                    Ok(WorkflowResult {
                        workflow_run_id: run.id,
                        workflow_name: "child-wf".into(),
                        all_succeeded: false,
                        total_duration_ms: 0,
                        extensions: Default::default(),
                        suspended: None,
                    })
                }
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                Ok(None)
            }
        }

        let mem = Arc::new(InMemoryWorkflowPersistence::new());
        let run_id = mem
            .create_run(
                NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap()
            .id;
        let mem_dyn: Arc<dyn WorkflowPersistence> = mem;
        let runner = Arc::new(PartialRunner {
            persistence: Arc::clone(&mem_dyn),
        });

        let mut registry = ItemProviderRegistry::new();
        registry.register(TwoItemProvider);

        let mut state =
            crate::test_helpers::make_test_execution_state(Arc::clone(&mem_dyn), run_id.clone());
        state.child_runner = Some(runner);
        state.registry = Arc::new(registry);

        let node = ForEachNode {
            name: "agg-partial".into(),
            over: "two_items".into(),
            scope: None,
            filter: HashMap::new(),
            ordered: false,
            on_cycle: OnCycle::Fail,
            max_parallel: 2,
            workflow: "child-wf".into(),
            inputs: HashMap::new(),
            on_child_fail: OnChildFail::Continue,
            resource: None,
        };

        let result = super::execute_foreach(&mut state, &node, 0);
        assert!(result.is_err(), "partial failure must cause step to fail");

        let steps = mem_dyn.get_steps(&run_id).unwrap();
        let foreach_step = steps
            .iter()
            .find(|s| s.step_name == "foreach:agg-partial")
            .expect("foreach step must exist");
        let so = foreach_step
            .structured_output
            .as_deref()
            .expect("structured_output must be set even on failure");
        let val: serde_json::Value = serde_json::from_str(so).unwrap();
        let items = val["items"].as_array().expect("items must be an array");
        assert_eq!(items.len(), 2, "both items must appear in aggregate");
        let item_a = items.iter().find(|i| i["item_id"] == "item-a").unwrap();
        let item_b = items.iter().find(|i| i["item_id"] == "item-b").unwrap();
        assert_eq!(item_a["status"], "completed");
        assert_eq!(item_a["output"]["result"], "ok");
        assert_eq!(item_b["status"], "failed");
        assert!(
            item_b["output"].is_null(),
            "failed child with no output → null"
        );
    }

    /// item-a fails with SkipDependents; item-b and item-c are skipped.
    /// All three appear in the aggregate: item-a as failed, b and c as skipped, all output null.
    #[test]
    fn foreach_aggregates_skipped_dependents() {
        use std::sync::Arc;

        use crate::dsl::{ForEachNode, OnChildFail, OnCycle};
        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::item_provider::{
            FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
        };
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::NewRun;
        use crate::types::WorkflowResult;

        struct OrderedThreeProvider;
        impl ItemProvider for OrderedThreeProvider {
            fn name(&self) -> &str {
                "ordered_three"
            }
            fn items(
                &self,
                _: &dyn crate::traits::run_context::RunContext,
                _: &ProviderInfo,
                _: Option<&dyn std::any::Any>,
                _: &HashMap<String, String>,
            ) -> Result<Vec<FanOutItem>> {
                Ok(vec![
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-a".into(),
                        item_ref: "ref-a".into(),
                        context: HashMap::new(),
                    },
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-b".into(),
                        item_ref: "ref-b".into(),
                        context: HashMap::new(),
                    },
                    FanOutItem {
                        item_type: "t".into(),
                        item_id: "item-c".into(),
                        item_ref: "ref-c".into(),
                        context: HashMap::new(),
                    },
                ])
            }
            fn supports_ordered(&self) -> bool {
                true
            }
            fn dependencies(&self, _step_id: &str) -> Result<Vec<(String, String)>> {
                // item-b and item-c both depend on item-a
                Ok(vec![
                    ("item-a".into(), "item-b".into()),
                    ("item-a".into(), "item-c".into()),
                ])
            }
        }

        struct FailRunner;
        impl ChildWorkflowRunner for FailRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                _: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                Ok(WorkflowResult {
                    workflow_run_id: "fail-child-run".into(),
                    workflow_name: "child-wf".into(),
                    all_succeeded: false,
                    total_duration_ms: 0,
                    extensions: Default::default(),
                    suspended: None,
                })
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                Ok(None)
            }
        }

        let mem = Arc::new(InMemoryWorkflowPersistence::new());
        let run_id = mem
            .create_run(
                NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap()
            .id;
        let mem_dyn: Arc<dyn WorkflowPersistence> = mem;

        let mut registry = ItemProviderRegistry::new();
        registry.register(OrderedThreeProvider);

        let mut state =
            crate::test_helpers::make_test_execution_state(Arc::clone(&mem_dyn), run_id.clone());
        state.child_runner = Some(Arc::new(FailRunner));
        state.registry = Arc::new(registry);

        let node = ForEachNode {
            name: "agg-skipped".into(),
            over: "ordered_three".into(),
            scope: None,
            filter: HashMap::new(),
            ordered: true,
            on_cycle: OnCycle::Fail,
            max_parallel: 1,
            workflow: "child-wf".into(),
            inputs: HashMap::new(),
            on_child_fail: OnChildFail::SkipDependents,
            resource: None,
        };

        let result = super::execute_foreach(&mut state, &node, 0);
        assert!(result.is_err(), "failed item-a must cause step to fail");

        let steps = mem_dyn.get_steps(&run_id).unwrap();
        let foreach_step = steps
            .iter()
            .find(|s| s.step_name == "foreach:agg-skipped")
            .expect("foreach step must exist");
        let so = foreach_step
            .structured_output
            .as_deref()
            .expect("structured_output must be set");
        let val: serde_json::Value = serde_json::from_str(so).unwrap();
        let items = val["items"].as_array().expect("items must be an array");
        assert_eq!(
            items.len(),
            3,
            "all 3 items must appear (failed + 2 skipped)"
        );
        let item_a = items.iter().find(|i| i["item_id"] == "item-a").unwrap();
        let item_b = items.iter().find(|i| i["item_id"] == "item-b").unwrap();
        let item_c = items.iter().find(|i| i["item_id"] == "item-c").unwrap();
        assert_eq!(item_a["status"], "failed");
        assert!(item_a["output"].is_null());
        assert_eq!(item_b["status"], "skipped");
        assert!(item_b["output"].is_null());
        assert_eq!(item_c["status"], "skipped");
        assert!(item_c["output"].is_null());
    }

    /// Child workflow runs successfully but produces no step with structured_output.
    /// The aggregate must show output: null for that item.
    #[test]
    fn foreach_aggregates_child_without_structured_output() {
        use std::sync::Arc;

        use crate::dsl::{ForEachNode, OnChildFail, OnCycle};
        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::persistence_memory::InMemoryWorkflowPersistence;
        use crate::traits::item_provider::{
            FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
        };
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::NewRun;
        use crate::types::WorkflowResult;

        struct OneItemProvider;
        impl ItemProvider for OneItemProvider {
            fn name(&self) -> &str {
                "one_item"
            }
            fn items(
                &self,
                _: &dyn crate::traits::run_context::RunContext,
                _: &ProviderInfo,
                _: Option<&dyn std::any::Any>,
                _: &HashMap<String, String>,
            ) -> Result<Vec<FanOutItem>> {
                Ok(vec![FanOutItem {
                    item_type: "t".into(),
                    item_id: "item-a".into(),
                    item_ref: "ref-a".into(),
                    context: HashMap::new(),
                }])
            }
        }

        // Runner succeeds but writes no steps (so get_steps returns empty).
        struct NoOutputRunner;
        impl ChildWorkflowRunner for NoOutputRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                _: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                Ok(WorkflowResult {
                    workflow_run_id: "no-output-child".into(),
                    workflow_name: "child-wf".into(),
                    all_succeeded: true,
                    total_duration_ms: 0,
                    extensions: Default::default(),
                    suspended: None,
                })
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                Ok(None)
            }
        }

        let mem = Arc::new(InMemoryWorkflowPersistence::new());
        let run_id = mem
            .create_run(
                NewRun {
                    workflow_name: "wf".into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap()
            .id;
        let mem_dyn: Arc<dyn WorkflowPersistence> = mem;

        let mut registry = ItemProviderRegistry::new();
        registry.register(OneItemProvider);

        let mut state =
            crate::test_helpers::make_test_execution_state(Arc::clone(&mem_dyn), run_id.clone());
        state.child_runner = Some(Arc::new(NoOutputRunner));
        state.registry = Arc::new(registry);

        let node = ForEachNode {
            name: "agg-no-output".into(),
            over: "one_item".into(),
            scope: None,
            filter: HashMap::new(),
            ordered: false,
            on_cycle: OnCycle::Fail,
            max_parallel: 1,
            workflow: "child-wf".into(),
            inputs: HashMap::new(),
            on_child_fail: OnChildFail::Continue,
            resource: None,
        };

        super::execute_foreach(&mut state, &node, 0).unwrap();

        let steps = mem_dyn.get_steps(&run_id).unwrap();
        let foreach_step = steps
            .iter()
            .find(|s| s.step_name == "foreach:agg-no-output")
            .expect("foreach step must exist");
        let so = foreach_step
            .structured_output
            .as_deref()
            .expect("structured_output must be set");
        let val: serde_json::Value = serde_json::from_str(so).unwrap();
        let items = val["items"].as_array().expect("items must be an array");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["item_id"], "item-a");
        assert_eq!(items[0]["status"], "completed");
        assert!(
            items[0]["output"].is_null(),
            "child without structured_output must yield null"
        );
    }

    /// Seeding for the tests of `build_foreach_structured_output` that write the store
    /// directly instead of driving the engine.
    mod aggregate_seed {
        use std::collections::HashMap;
        use std::sync::Arc;

        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::{
            FanOutItemStatus, FanOutItemUpdate, NewRun, NewStep, StepUpdate,
        };

        pub fn new_run(p: &Arc<dyn WorkflowPersistence>, name: &str) -> String {
            p.create_run(
                NewRun {
                    workflow_name: name.into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap()
            .id
        }

        fn add_step(
            p: &Arc<dyn WorkflowPersistence>,
            run_id: &str,
            position: i64,
            structured_output: Option<&str>,
        ) -> String {
            let step_id = p
                .insert_step(
                    NewStep {
                        generation: 0,
                        workflow_run_id: run_id.into(),
                        step_name: format!("step-{position}"),
                        role: "actor".into(),
                        can_commit: false,
                        position,
                        iteration: 0,
                        retry_count: Some(0),
                        gate: None,
                        script: None,
                    },
                    chrono::Utc::now(),
                )
                .unwrap();
            p.update_step(
                &step_id,
                StepUpdate {
                    generation: 0,
                    status: WorkflowStepStatus::Completed,
                    child_run_id: None,
                    result_text: None,
                    context_out: None,
                    markers_out: None,
                    retry_count: Some(0),
                    structured_output: structured_output.map(str::to_string),
                    step_error: None,
                    output_file: None,
                    failure_cause: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
            step_id
        }

        /// A parent run with a foreach step; returns the step's id.
        pub fn foreach_step(p: &Arc<dyn WorkflowPersistence>) -> String {
            let parent = new_run(p, "wf");
            add_step(p, &parent, 0, None)
        }

        /// A child run whose steps, in position order, have these structured outputs.
        pub fn child_run(p: &Arc<dyn WorkflowPersistence>, outputs: &[Option<&str>]) -> String {
            let run_id = new_run(p, "child-wf");
            for (pos, out) in outputs.iter().enumerate() {
                add_step(p, &run_id, pos as i64, *out);
            }
            run_id
        }

        /// A fan-out item of `step_id`, left in `status` (`None` leaves it pending).
        pub fn item(
            p: &Arc<dyn WorkflowPersistence>,
            step_id: &str,
            item_id: &str,
            status: Option<FanOutItemStatus>,
        ) {
            let row_id = p
                .insert_fan_out_item(step_id, "t", item_id, item_id, &HashMap::new())
                .unwrap();
            if let Some(status) = status {
                p.update_fan_out_item(
                    &row_id,
                    FanOutItemUpdate::Terminal { status },
                    chrono::Utc::now(),
                )
                .unwrap();
            }
        }

        /// The aggregate as it was built before the batched read: one `get_steps` per item.
        pub fn per_item_reference(
            p: &Arc<dyn WorkflowPersistence>,
            step_id: &str,
            child_run_id_by_item: &HashMap<String, String>,
        ) -> String {
            let mut items: Vec<_> = p
                .get_fan_out_items(step_id, None)
                .unwrap()
                .into_iter()
                .filter(|i| i.status != "pending" && i.status != "running")
                .collect();
            items.sort_by(|a, b| a.item_id.cmp(&b.item_id));
            let entries: Vec<serde_json::Value> = items
                .iter()
                .map(|item| {
                    let output = match child_run_id_by_item.get(&item.item_id) {
                        Some(run_id) => {
                            let steps = p.get_steps(run_id).unwrap();
                            match steps
                                .iter()
                                .rev()
                                .find_map(|s| s.structured_output.as_deref())
                            {
                                Some(json) => {
                                    serde_json::from_str(json).unwrap_or(serde_json::Value::Null)
                                }
                                None => serde_json::Value::Null,
                            }
                        }
                        None => serde_json::Value::Null,
                    };
                    serde_json::json!({
                        "item_id": item.item_id,
                        "status": item.status,
                        "output": output,
                    })
                })
                .collect();
            serde_json::to_string(&serde_json::json!({ "items": entries })).unwrap()
        }

        /// `count` completed items `item-0000`.., each with a child run whose one step
        /// outputs `{"i": <n>}`.
        #[cfg(feature = "sqlite")]
        pub fn many_items(
            p: &Arc<dyn WorkflowPersistence>,
            step_id: &str,
            count: usize,
        ) -> HashMap<String, String> {
            let mut map = HashMap::new();
            for i in 0..count {
                let item_id = format!("item-{i:04}");
                let out = format!(r#"{{"i":{i}}}"#);
                let run_id = child_run(p, &[Some(out.as_str())]);
                item(p, step_id, &item_id, Some(FanOutItemStatus::Completed));
                map.insert(item_id, run_id);
            }
            map
        }
    }

    /// The batched aggregate gives the same entries as one `get_steps` per item: an item
    /// with an output, a child without one, an item with no child run, invalid JSON, and
    /// several steps where the last one with an output counts. Pending and running items
    /// stay out.
    #[test]
    fn foreach_aggregate_matches_the_per_item_read() {
        use std::sync::Arc;

        use self::aggregate_seed::*;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::FanOutItemStatus;

        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let p: Arc<dyn WorkflowPersistence> = cp.clone();
        let step_id = foreach_step(&p);
        let mut map = HashMap::new();

        type Case<'a> = (
            &'a str,
            Option<FanOutItemStatus>,
            Option<Vec<Option<&'a str>>>,
        );
        let cases: Vec<Case> = vec![
            (
                "a-output",
                Some(FanOutItemStatus::Completed),
                Some(vec![Some(r#"{"v":"a"}"#)]),
            ),
            (
                "b-no-output",
                Some(FanOutItemStatus::Completed),
                Some(vec![None, None]),
            ),
            ("c-no-child", Some(FanOutItemStatus::Skipped), None),
            (
                "d-invalid-json",
                Some(FanOutItemStatus::Completed),
                Some(vec![Some("not json {")]),
            ),
            (
                "e-several-steps",
                Some(FanOutItemStatus::Completed),
                Some(vec![
                    Some(r#"{"v":"first"}"#),
                    Some(r#"{"v":"second"}"#),
                    None,
                ]),
            ),
            (
                "f-failed-with-output",
                Some(FanOutItemStatus::Failed),
                Some(vec![Some(r#"{"v":"f"}"#)]),
            ),
            (
                "g-no-steps",
                Some(FanOutItemStatus::Completed),
                Some(vec![]),
            ),
            ("h-pending", None, Some(vec![Some(r#"{"v":"h"}"#)])),
        ];
        for (item_id, status, outputs) in cases {
            item(&p, &step_id, item_id, status);
            if let Some(outputs) = outputs {
                map.insert(item_id.to_string(), child_run(&p, &outputs));
            }
        }

        let reads_before = (cp.get_steps_calls(), cp.get_steps_many_calls());
        let got = super::build_foreach_structured_output(&p, &step_id, &map).unwrap();
        assert_eq!(
            (cp.get_steps_calls(), cp.get_steps_many_calls()),
            (reads_before.0, reads_before.1 + 1),
            "the aggregate reads every child run's steps with one get_steps_many call"
        );
        assert_eq!(got, per_item_reference(&p, &step_id, &map));

        let val: serde_json::Value = serde_json::from_str(&got).unwrap();
        let items = val["items"].as_array().unwrap();
        let ids: Vec<&str> = items
            .iter()
            .map(|i| i["item_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            [
                "a-output",
                "b-no-output",
                "c-no-child",
                "d-invalid-json",
                "e-several-steps",
                "f-failed-with-output",
                "g-no-steps",
            ]
        );
        assert_eq!(items[0]["output"]["v"], "a");
        assert!(items[1]["output"].is_null());
        assert!(items[2]["output"].is_null());
        assert_eq!(items[2]["status"], "skipped");
        assert!(items[3]["output"].is_null());
        assert_eq!(items[4]["output"]["v"], "second");
        assert_eq!(items[5]["output"]["v"], "f");
        assert_eq!(items[5]["status"], "failed");
        assert!(items[6]["output"].is_null());
    }

    /// With no child run recorded for any item, the aggregate makes no step read.
    #[test]
    fn foreach_aggregate_without_child_runs_reads_no_steps() {
        use std::sync::Arc;

        use self::aggregate_seed::*;
        use crate::traits::persistence::prelude::*;
        use crate::traits::persistence::FanOutItemStatus;

        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let p: Arc<dyn WorkflowPersistence> = cp.clone();
        let step_id = foreach_step(&p);
        item(&p, &step_id, "a", Some(FanOutItemStatus::Skipped));
        let got = super::build_foreach_structured_output(&p, &step_id, &HashMap::new()).unwrap();
        assert_eq!(cp.get_steps_calls() + cp.get_steps_many_calls(), 0);
        let val: serde_json::Value = serde_json::from_str(&got).unwrap();
        assert!(val["items"][0]["output"].is_null());
    }

    /// A foreach driven through the engine reads its items' outputs with the same number
    /// of step reads for 3 items as for 60: the reads don't grow with the item count.
    #[test]
    fn foreach_step_reads_dont_grow_with_the_item_count() {
        use std::sync::Arc;

        use crate::dsl::{ForEachNode, OnChildFail, OnCycle};
        use crate::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
        use crate::engine_error::Result;
        use crate::traits::item_provider::{
            FanOutItem, ItemProvider, ItemProviderRegistry, ProviderInfo,
        };
        use crate::traits::persistence::prelude::*;
        use crate::types::WorkflowResult;

        struct ManyItems(usize);
        impl ItemProvider for ManyItems {
            fn name(&self) -> &str {
                "many_items"
            }
            fn items(
                &self,
                _: &dyn crate::traits::run_context::RunContext,
                _: &ProviderInfo,
                _: Option<&dyn std::any::Any>,
                _: &HashMap<String, String>,
            ) -> Result<Vec<FanOutItem>> {
                Ok((0..self.0)
                    .map(|i| FanOutItem {
                        item_type: "t".into(),
                        item_id: format!("item-{i:04}"),
                        item_ref: format!("ref-{i}"),
                        context: HashMap::new(),
                    })
                    .collect())
            }
        }

        struct OutputRunner {
            persistence: Arc<dyn WorkflowPersistence>,
        }
        impl ChildWorkflowRunner for OutputRunner {
            fn execute_child(
                &self,
                _: &str,
                _: &ChildWorkflowContext,
                input: ChildWorkflowInput,
            ) -> Result<WorkflowResult> {
                let item_id = input.inputs.get("item.id").cloned().unwrap_or_default();
                let out = format!(r#"{{"value":"output-for-{item_id}"}}"#);
                let run_id =
                    self::aggregate_seed::child_run(&self.persistence, &[Some(out.as_str())]);
                Ok(WorkflowResult {
                    workflow_run_id: run_id,
                    workflow_name: "child-wf".into(),
                    all_succeeded: true,
                    total_duration_ms: 0,
                    extensions: Default::default(),
                    suspended: None,
                })
            }
            fn resume_child(
                &self,
                _: &str,
                _: Option<&str>,
                _: &ChildWorkflowContext,
            ) -> Result<WorkflowResult> {
                unimplemented!()
            }
            fn find_resumable_child(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Option<crate::types::WorkflowRun>> {
                Ok(None)
            }
        }

        /// Runs a foreach over `n` items; returns (get_steps, get_steps_many) calls made
        /// during the step and the step's aggregate.
        fn run(n: usize) -> ((usize, usize), serde_json::Value) {
            let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
            let p: Arc<dyn WorkflowPersistence> = cp.clone();
            let run_id = self::aggregate_seed::new_run(&p, "wf");
            let mut registry = ItemProviderRegistry::new();
            registry.register(ManyItems(n));
            let mut state =
                crate::test_helpers::make_test_execution_state(Arc::clone(&p), run_id.clone());
            state.child_runner = Some(Arc::new(OutputRunner {
                persistence: Arc::clone(&p),
            }));
            state.registry = Arc::new(registry);
            let node = ForEachNode {
                name: "many".into(),
                over: "many_items".into(),
                scope: None,
                filter: HashMap::new(),
                ordered: false,
                on_cycle: OnCycle::Fail,
                max_parallel: 4,
                workflow: "child-wf".into(),
                inputs: HashMap::new(),
                on_child_fail: OnChildFail::Continue,
                resource: None,
            };
            let before = (cp.get_steps_calls(), cp.get_steps_many_calls());
            super::execute_foreach(&mut state, &node, 0).unwrap();
            let reads = (
                cp.get_steps_calls() - before.0,
                cp.get_steps_many_calls() - before.1,
            );
            let steps = p.get_steps(&run_id).unwrap();
            let so = steps
                .iter()
                .find(|s| s.step_name == "foreach:many")
                .and_then(|s| s.structured_output.clone())
                .expect("the foreach step has an aggregate");
            (reads, serde_json::from_str(&so).unwrap())
        }

        let (few_reads, few) = run(3);
        let (many_reads, many) = run(60);
        assert_eq!(few["items"].as_array().unwrap().len(), 3);
        let items = many["items"].as_array().unwrap();
        assert_eq!(items.len(), 60);
        for (i, item) in items.iter().enumerate() {
            assert_eq!(item["item_id"], format!("item-{i:04}"));
            assert_eq!(
                item["output"]["value"],
                format!("output-for-item-{i:04}"),
                "{item}"
            );
        }
        assert_eq!(
            many_reads, few_reads,
            "step reads must not grow with the number of items"
        );
        assert_eq!(few_reads.1, 1, "one get_steps_many call for the aggregate");
    }

    /// On the SQLite store, which reads run ids 500 at a time, an aggregate over more items
    /// than two chunks hold gives every item its own output.
    #[cfg(feature = "sqlite")]
    #[test]
    fn foreach_aggregate_reads_more_items_than_one_sqlite_chunk() {
        use std::sync::{Arc, Mutex};

        use self::aggregate_seed::*;
        use crate::persistence_sqlite::{create_canonical_schema, SqliteWorkflowPersistence};
        use crate::traits::persistence::prelude::*;

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        let p: Arc<dyn WorkflowPersistence> = Arc::new(
            SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn))),
        );
        let step_id = foreach_step(&p);
        const COUNT: usize = 1_050;
        let map = many_items(&p, &step_id, COUNT);

        let got = super::build_foreach_structured_output(&p, &step_id, &map).unwrap();
        let val: serde_json::Value = serde_json::from_str(&got).unwrap();
        let items = val["items"].as_array().unwrap();
        assert_eq!(items.len(), COUNT);
        for (i, item) in items.iter().enumerate() {
            assert_eq!(item["item_id"], format!("item-{i:04}"));
            assert_eq!(item["status"], "completed");
            assert_eq!(item["output"]["i"], i, "{item}");
        }
        assert_eq!(got, per_item_reference(&p, &step_id, &map));
    }
}
