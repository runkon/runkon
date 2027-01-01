use std::sync::Arc;

use crate::cancellation_reason::CancellationReason;
use crate::dsl::ParallelNode;
use crate::engine::{record_step_success, resolve_schema, ExecutionState};
use crate::engine_error::{EngineError, Result};
use crate::status::WorkflowStepStatus;
use crate::traits::action_executor::{ActionOutput, ActionParams, StepInfo};
use crate::traits::persistence::StepUpdate;
use crate::traits::run_context::RunContext;
use crate::types::{StepResult, StepSuccess};

/// A branch failure caused by a missing required output block. This is the single
/// owner of the warning text and child run id; the branch's `result` error carries a
/// copy of the warning only so other consumers of the Err see the reason.
struct MissingOutput {
    /// The warning, persisted verbatim as the step's error.
    warning: String,
    /// The agent's child run, if it produced one.
    child_run_id: Option<String>,
}

struct ParallelCallResult {
    agent_name: String,
    step_id: String,
    agent_step_key: String,
    result: std::result::Result<ActionOutput, EngineError>,
    attempt: u32,
    /// Set when the branch failed because a required output block was missing.
    missing_output: Option<MissingOutput>,
    /// Set when a run cancel replaced the attempt's outcome: the row's `result_text`.
    cancelled_text: Option<String>,
}

/// Persist one finished branch and fold it into the block's tallies.
fn save_branch_result(
    state: &mut ExecutionState,
    pr: ParallelCallResult,
    iteration: u32,
    merged_markers: &mut Vec<String>,
    successes: &mut u32,
    failures: &mut u32,
) -> Result<()> {
    match pr.result {
        Ok(output) => {
            let markers_json = crate::helpers::serialize_or_empty_array(
                &output.markers,
                &format!("parallel: '{}'", pr.agent_name),
            );
            let context = output.context.clone().unwrap_or_default();

            super::persist_completed_action_step(
                state,
                &pr.step_id,
                &pr.agent_name,
                &output,
                context.clone(),
                markers_json,
                pr.attempt,
            )?;

            tracing::info!("parallel: '{}' completed", pr.agent_name);

            *successes += 1;
            merged_markers.extend(output.markers.iter().cloned());

            record_step_success(
                state,
                pr.agent_step_key.clone(),
                StepSuccess::from_action_output(
                    &output,
                    pr.agent_name.clone(),
                    context,
                    iteration,
                    None,
                ),
            );
        }
        Err(e) => {
            match &pr.missing_output {
                _ if matches!(e, EngineError::Cancelled(_)) => {
                    tracing::info!("parallel: '{}' cancelled: {e}", pr.agent_name)
                }
                Some(m) => tracing::warn!(
                    "parallel: '{}' failed: {} (child_run_id={:?})",
                    pr.agent_name,
                    m.warning,
                    m.child_run_id
                ),
                None => tracing::warn!("parallel: '{}' failed: {e}", pr.agent_name),
            }
            let generation = state.expect_lease_generation();
            // A branch the run's cancel stopped: failed with `step_error = "cancelled"`, so
            // it doesn't read as a real failure. A FailFast sibling of a run that isn't
            // cancelled is a block failure and keeps its plain failed row.
            let run_cancelled =
                matches!(e, EngineError::Cancelled(_)) && state.cancellation.is_cancelled();
            let update = match pr.missing_output {
                _ if run_cancelled => super::attempt_cancelled_update(
                    generation,
                    pr.cancelled_text.unwrap_or_else(|| e.to_string()),
                    pr.attempt,
                    None,
                    None,
                ),
                // The warning is persisted verbatim, without the error's Display prefix.
                Some(m) => {
                    StepUpdate::failed_with_child(generation, m.warning, pr.attempt, m.child_run_id)
                }
                None => StepUpdate::failed(generation, e.to_string(), pr.attempt)
                    .with_failure_cause(e.failure_cause().cloned()),
            };
            super::finish_step(
                state,
                super::StepRef {
                    id: &pr.step_id,
                    name: &pr.agent_name,
                },
                update,
            )?;
            *failures += 1;
        }
    }
    Ok(())
}

/// The `if` condition of call `i` as `(step, marker)` when it isn't met, so the call is
/// skipped. `None` for a call that runs: it has no `if`, or the step emitted the marker.
fn unmet_condition<'n>(
    state: &ExecutionState,
    node: &'n ParallelNode,
    i: usize,
) -> Option<(&'n str, &'n str)> {
    let (step, marker) = node.call_if.get(&i.to_string())?;
    let has_marker = state
        .step_results
        .get(step)
        .is_some_and(|r| r.markers.iter().any(|m| m == marker));
    (!has_marker).then_some((step.as_str(), marker.as_str()))
}

/// Cancel the executors of the branches still running.
fn cancel_branches(
    registry: &Arc<crate::traits::action_executor::ActionRegistry>,
    in_flight: &std::collections::HashMap<String, String>,
) {
    for (step_id, agent_name) in in_flight {
        super::cancel_step_executor(registry, agent_name.clone(), step_id.clone());
    }
}

pub fn execute_parallel(
    state: &mut ExecutionState,
    node: &ParallelNode,
    iteration: u32,
) -> Result<()> {
    let group_id = ulid::Ulid::new().to_string();
    let pos_base = state.position;

    tracing::info!(
        "parallel: spawning {} agents (fail_fast={}, min_success={:?})",
        node.calls.len(),
        node.fail_fast,
        node.min_success,
    );

    // Load block-level schema (if any)
    let block_schema = node
        .output
        .as_deref()
        .map(|name| resolve_schema(state, name))
        .transpose()?;

    struct DispatchInput {
        step_id: String,
        agent_name: String,
        agent_step_key: String,
        run_ctx: Arc<dyn RunContext>,
        info: StepInfo,
        params: ActionParams,
        retries: u32,
        require_output: bool,
    }

    struct CallInput {
        idx: usize,
        agent_step_key: String,
        call_schema: Option<crate::output_schema::OutputSchema>,
        effective_with: Vec<String>,
        retries: u32,
        require_output: bool,
        prior_attempt: Option<crate::extensions::PriorStepAttempt>,
    }

    let mut skipped_count = 0u32;
    let mut call_inputs: Vec<CallInput> = Vec::new();

    // First pass: skip any already-completed agents on resume
    for (i, agent_ref) in node.calls.iter().enumerate() {
        let pos = pos_base + i as i64;
        state.position = pos + 1;
        let agent_label = agent_ref.label();
        let agent_step_key = agent_ref.step_key();

        // Peek before the skip check: claiming advances the resume cursor.
        let prior_attempt =
            crate::engine::peek_prior_failed_attempt(state, &agent_step_key, iteration);
        if super::skip_if_already_completed(state, &agent_step_key, iteration, agent_label) {
            skipped_count += 1;
            continue;
        }

        // Determine schema for this call: per-call override > block-level
        let call_schema = node
            .call_outputs
            .get(&i.to_string())
            .map(|name| resolve_schema(state, name))
            .transpose()?;
        let effective_schema = call_schema.as_ref().or(block_schema.as_ref()).cloned();

        // Combine block-level `with` + per-call `with` additions. Only clone when
        // there are per-call extras to avoid N × snippet_total allocations.
        let effective_with = if let Some(extra) = node.call_with.get(&i.to_string()) {
            let mut w = node.with.clone();
            w.extend(extra.iter().cloned());
            w
        } else {
            node.with.clone()
        };

        let retries = node.call_retries.get(&i.to_string()).copied().unwrap_or(0);
        let require_output = crate::dsl::effective_require_output(
            node.call_require_output.get(&i.to_string()).copied(),
            effective_schema.is_some(),
        );
        call_inputs.push(CallInput {
            idx: i,
            agent_step_key: agent_step_key.clone(),
            call_schema: effective_schema,
            effective_with,
            retries,
            require_output,
            prior_attempt,
        });
    }

    // The block has no step row of its own: its events carry a name built from its calls.
    let block_name = format!(
        "parallel({})",
        node.calls
            .iter()
            .map(|c| c.label())
            .collect::<Vec<_>>()
            .join(", ")
    );
    // Decide each remaining call's `if`, now that the first pass has restored the results of
    // every completed call. The skipped rows are written after the step boundary: a run that
    // suspends there would write them again on its resume.
    let unmet_conditions: Vec<_> = call_inputs
        .iter()
        .map(|call| unmet_condition(state, node, call.idx))
        .collect();
    // The step boundary, only when a call will run: the block holds one place for all its
    // calls, in its declared pool or the host's agent pool. With every call completed or
    // skipped by its `if`, it takes none.
    if unmet_conditions.iter().any(Option::is_none) {
        crate::pools::enter_step(
            state,
            &block_name,
            crate::pools::StepPool::DeclaredOrAgent(node.resource.as_deref()),
        )?;
    }
    super::emit_step_lifecycle(state, &block_name, WorkflowStepStatus::Running, true);

    // Pre-dispatch pass: record the calls their `if` skips, create step records, and build
    // the dispatch queue. All records are created before any thread is spawned so the DB
    // reflects the full parallel block immediately (important for UI and resume).
    let mut dispatch_queue: Vec<DispatchInput> = Vec::new();

    // Build the variable map once — state doesn't change between branches so there is
    // no need to re-serialize state.contexts for every parallel branch.
    let shared_inputs = super::build_inputs_map(state);

    // Parallel-scope token: child of the run root. Cancelling it signals running branches
    // to exit early when fail_fast fires. A branch's user cancel goes to the run token
    // instead, so the scope's own reason never masks it.
    let scope_token = state.cancellation.child();

    for (call_input, unmet) in call_inputs.into_iter().zip(unmet_conditions) {
        let CallInput {
            idx: i,
            agent_step_key,
            call_schema,
            effective_with,
            retries,
            require_output,
            prior_attempt,
        } = call_input;
        let pos = pos_base + i as i64;
        let agent_ref = &node.calls[i];
        let agent_label = agent_ref.label();

        if let Some((cond_step, cond_marker)) = unmet {
            tracing::info!(
                "parallel: skipping '{}' (if={}.{} not satisfied)",
                agent_label,
                cond_step,
                cond_marker
            );
            super::insert_step_with_status(
                state,
                super::StepSpec {
                    step_name: agent_label,
                    role: "actor",
                    pos,
                    iteration,
                    retry_count: None,
                    status: WorkflowStepStatus::Skipped,
                    result_text: Some(format!("skipped: {cond_step}.{cond_marker} not emitted")),
                    gate: None,
                },
            )?;
            skipped_count += 1;
            continue;
        }

        let step_id =
            super::insert_step_record(state, agent_label, "actor", pos, iteration, Some(0))?;

        let inputs = Arc::clone(&shared_inputs);

        let info = super::build_step_info(state, &step_id);

        let params = super::build_action_params(
            agent_label,
            inputs,
            effective_with,
            state.exec_config.dry_run,
            state.last_gate_feedback.clone(),
            call_schema,
            retries,
            None,
            state.model.clone(),
            state.default_as_identity.clone(),
            state.extra_plugin_dirs.clone(),
            None,
            prior_attempt,
        );

        dispatch_queue.push(DispatchInput {
            step_id,
            agent_name: agent_label.to_string(),
            agent_step_key,
            run_ctx: Arc::clone(&state.run_ctx),
            info,
            params,
            retries,
            require_output,
        });
    }

    // Spawn all agents concurrently. Each thread checks the scope token before dispatching
    // so that a fail_fast cancellation from a result that arrives while threads are still
    // starting will prevent those threads from doing any work.
    let (completion_tx, completion_rx) = std::sync::mpsc::channel::<(
        String,
        String,
        String,
        std::result::Result<ActionOutput, EngineError>,
        u32,
        Option<MissingOutput>,
        Option<String>,
    )>();

    // The branches still running, as `step_id` to agent name, to cancel their executors.
    let mut in_flight: std::collections::HashMap<String, String> = dispatch_queue
        .iter()
        .map(|d| (d.step_id.clone(), d.agent_name.clone()))
        .collect();

    // A pause asked for the run's tree lets running branches finish and starts no retry;
    // the `always` block is never paused.
    let pausable = !state.pools.never_suspend();
    for dispatch_input in dispatch_queue {
        let tx = completion_tx.clone();
        let registry = Arc::clone(&state.action_registry);
        let scope = scope_token.clone();
        let persistence = Arc::clone(&state.persistence);
        let run_id = state.workflow_run_id.clone();
        std::thread::spawn(move || {
            let max_attempts = 1 + dispatch_input.retries;
            let mut last_error = String::new();
            let mut params = dispatch_input.params;
            let mut final_attempt = 0u32;
            let mut missing_output: Option<MissingOutput> = None;
            let mut cancelled_text: Option<String> = None;
            let mut result: std::result::Result<ActionOutput, EngineError> =
                Err(EngineError::Workflow("no attempts made".into()));
            // The previous attempt was stopped at the agent's turn limit: a second such
            // stop in a row ends the branch whatever retries are left, as in a `call`.
            let mut turn_limit_streak = super::TurnLimitStreak::default();

            for attempt in 0..max_attempts {
                if scope.is_cancelled() {
                    result = Err(EngineError::Cancelled(
                        scope.reason().unwrap_or(CancellationReason::FailFast),
                    ));
                    break;
                }
                // A retry that is due waits while the run's tree is paused: the branch ends
                // with its failed attempt, and the resumed run runs it again.
                if attempt > 0
                    && pausable
                    && crate::pause::read_pause(persistence.as_ref(), &run_id, "a retry").is_some()
                {
                    break;
                }
                params.retries_remaining = max_attempts - attempt - 1;
                params.retry_error = if attempt == 0 {
                    None
                } else {
                    Some(last_error.clone())
                };
                final_attempt = attempt;
                missing_output = None;

                result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    registry.dispatch(
                        &params.name,
                        &*dispatch_input.run_ctx,
                        &dispatch_input.info,
                        &params,
                    )
                }))
                .unwrap_or_else(|payload| {
                    let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                        format!("executor '{}' panicked: {s}", params.name)
                    } else if let Some(s) = payload.downcast_ref::<String>() {
                        format!("executor '{}' panicked: {s}", params.name)
                    } else {
                        format!("executor '{}' panicked", params.name)
                    };
                    Err(EngineError::Workflow(msg))
                });

                // An agent a signal ended may have been stopped by a shutdown that stops the
                // engine too: wait before anything is recorded, as a `call` does. A branch
                // the engine stopped itself (a cancel, a fail-fast) isn't waited for.
                if let Err(EngineError::StepFailed {
                    cause: crate::types::StepFailureCause::Signal { signal },
                    ..
                }) = &result
                {
                    let stopped = scope.is_cancelled()
                        || super::run_cancelled_in_store(
                            persistence.as_ref(),
                            &run_id,
                            super::MAX_ANCESTOR_HOPS,
                        );
                    if !stopped {
                        super::wait_after_signal_end_in(
                            &scope,
                            persistence.as_ref(),
                            &run_id,
                            &format!("parallel: '{}'", params.name),
                            *signal,
                        );
                    }
                }

                // A cancelled run starts no retry, and an attempt that finished after the
                // cancel isn't recorded `completed`. The store is read with no throttle: a
                // host's cancel reaches the engine through it, and the agent it killed
                // returns an ordinary error. A FailFast scope cancel is left to the
                // pre-dispatch check above.
                if !matches!(result, Err(EngineError::Cancelled(_))) {
                    let run_cancel = match scope.reason() {
                        Some(reason @ CancellationReason::UserRequested(_)) => Some(reason),
                        Some(_) => None,
                        None => super::run_cancel_reason_in_store(persistence.as_ref(), &run_id),
                    };
                    if let Some(reason) = run_cancel {
                        let text = super::cancelled_result_text(&result);
                        super::log_cancel_not_retrying(
                            &format!("parallel: '{}'", params.name),
                            attempt,
                            max_attempts,
                            Some(&text),
                        );
                        cancelled_text = Some(text);
                        result = Err(EngineError::Cancelled(reason));
                        break;
                    }
                }

                if let Ok(output) = &result {
                    if let Some(warning) =
                        super::missing_required_output(output, dispatch_input.require_output)
                    {
                        // Required output block missing: treat the attempt as failed so
                        // per-call retries and fail_fast / min_success apply.
                        let m = MissingOutput {
                            warning,
                            child_run_id: output.child_run_id.clone(),
                        };
                        // The branch Err carries the real warning so any consumer that
                        // formats it sees the reason; last_error derives from the same value.
                        last_error = m.warning.clone();
                        result = Err(EngineError::Workflow(m.warning.clone()));
                        missing_output = Some(m);
                        turn_limit_streak.reset();
                        continue;
                    }
                }

                match &result {
                    Ok(_) => break,
                    Err(EngineError::Cancelled(_)) => break,
                    Err(e) => {
                        last_error = e.to_string();
                        if turn_limit_streak.observe(
                            &params.name,
                            e.failure_cause(),
                            max_attempts - attempt - 1,
                        ) {
                            break;
                        }
                    }
                }
            }

            if let Err(e) = tx.send((
                dispatch_input.step_id,
                dispatch_input.agent_name,
                dispatch_input.agent_step_key,
                result,
                final_attempt,
                missing_output,
                cancelled_text,
            )) {
                tracing::warn!("parallel: result channel broken (receiver dropped): {}", e);
            }
        });
    }
    // Drop the sender so the receiver knows when all threads have completed.
    drop(completion_tx);

    // Collect results as threads complete, triggering fail_fast cancellation as needed.
    // Each branch is persisted the moment its result arrives, not after the slowest
    // sibling finishes. Until a branch's row is terminal it stays `running` with a
    // `child_run_id` pointing at a finished agent run, which a host recovery pass
    // (e.g. conductor's `recover_stuck_steps`) mistakes for a crashed step and
    // completes with NULL outputs. #150.
    // The timeout-based recv lets us tick the heartbeat and poll for cross-process
    // cancellation while waiting on long-running agents — without it the engine
    // sits silent here for the full duration of the slowest branch and the
    // watchdog reaper races us after >60 s. #2731.
    let mut merged_markers: Vec<String> = Vec::new();
    let mut successes = 0u32;
    let mut failures = 0u32;
    let mut results_count = 0u32;
    let mut cancelled_branches = 0u32;
    let mut cancel_sent = false;
    // The pause seen while branches ran: no branch starts after it, the running ones
    // finish, and the block then returns it.
    let mut paused: Option<crate::types::RunSuspension> = None;
    loop {
        if paused.is_none() && pausable {
            if let Some(suspension) = crate::pause::pause_seen(state, &block_name) {
                tracing::info!("parallel: paused; letting the running branches finish");
                // The scope is not cancelled: every branch was spawned together, so one
                // that has not begun yet still runs, and a due retry reads the pause itself.
                paused = Some(suspension);
            }
        }
        if !cancel_sent && state.cancellation.is_cancelled() {
            cancel_branches(&state.action_registry, &in_flight);
            cancel_sent = true;
        }
        match completion_rx.recv_timeout(std::time::Duration::from_millis(500)) {
            Ok((
                step_id,
                agent_name,
                agent_step_key,
                result,
                attempt,
                missing_output,
                cancelled_text,
            )) => {
                results_count += 1;
                in_flight.remove(&step_id);
                let pr = ParallelCallResult {
                    agent_name,
                    step_id,
                    agent_step_key,
                    result,
                    attempt,
                    missing_output,
                    cancelled_text,
                };
                match &pr.result {
                    Err(EngineError::Cancelled(reason)) => {
                        cancelled_branches += 1;
                        if let CancellationReason::UserRequested(msg) = reason {
                            // The host stopped the run from inside a branch: cancel the run,
                            // not just this block, so it ends cancelled rather than failed.
                            state
                                .cancellation
                                .cancel(CancellationReason::UserRequested(msg.clone()));
                        } else if node.fail_fast {
                            scope_token.cancel(CancellationReason::FailFast);
                        }
                    }
                    Err(_) if node.fail_fast => scope_token.cancel(CancellationReason::FailFast),
                    _ => {}
                }
                let saved = save_branch_result(
                    state,
                    pr,
                    iteration,
                    &mut merged_markers,
                    &mut successes,
                    &mut failures,
                );
                if let Err(e) = saved {
                    // Siblings may still be running: stop them from starting retries.
                    let reason = match &e {
                        EngineError::Cancelled(CancellationReason::LeaseLost) => {
                            CancellationReason::LeaseLost
                        }
                        _ => CancellationReason::EngineShutdown,
                    };
                    scope_token.cancel(reason);
                    let lease_lost =
                        matches!(e, EngineError::Cancelled(CancellationReason::LeaseLost));
                    if !cancel_sent && (lease_lost || state.cancellation.is_cancelled()) {
                        cancel_branches(&state.action_registry, &in_flight);
                    }
                    super::emit_step_lifecycle(
                        state,
                        &block_name,
                        WorkflowStepStatus::Failed,
                        false,
                    );
                    return Err(e);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                // Poll for external cancel. Best-effort: on external cancel,
                // propagate to scope_token so worker threads see it via their
                // pre-dispatch check; keep draining the rest of the channel so
                // in-flight workers' results are still persisted.
                if state.check_cancellation_throttled().is_err() {
                    scope_token.cancel(CancellationReason::UserRequested(None));
                }
            }
        }
    }

    // A cancelled run is not a failed run: skip the min_success tally and its warnings.
    if cancelled_branches > 0 && state.cancellation.is_cancelled() {
        tracing::info!(
            "parallel: run cancelled; {successes} succeeded, {cancelled_branches} cancelled"
        );
        super::emit_step_lifecycle(state, &block_name, WorkflowStepStatus::Failed, false);
        return state.cancellation.error_if_cancelled();
    }
    // A paused block is not a failed one: the resumed run skips the branches that
    // completed and runs the others again.
    if let Some(suspension) = paused {
        tracing::info!("parallel: paused with {successes} of its branches completed");
        return Err(EngineError::Suspended(suspension));
    }

    // Apply min_success policy (skipped-on-resume agents count as successes)
    let effective_successes = successes + skipped_count;
    let total_agents = results_count + skipped_count;
    let min_required = node.min_success.unwrap_or(total_agents);
    tracing::info!(
        "parallel: {successes} succeeded, {failures} failed, {skipped_count} skipped out of {total_agents} agents",
    );
    if effective_successes < min_required {
        tracing::warn!(
            "parallel: only {}/{} succeeded (min_success={})",
            effective_successes,
            total_agents,
            min_required
        );
        state.all_succeeded = false;
    }

    let block_status = if effective_successes >= min_required {
        WorkflowStepStatus::Completed
    } else {
        WorkflowStepStatus::Failed
    };
    super::emit_step_lifecycle(state, &block_name, block_status.clone(), false);

    // Store merged markers as a synthetic result
    let synthetic_result = StepResult {
        step_name: format!("parallel:{}", group_id),
        status: block_status,
        result_text: None,
        markers: merged_markers,
        context: String::new(),
        child_run_id: None,
        structured_output: None,
        output_file: None,
    };
    state
        .step_results
        .insert(format!("parallel:{}", group_id), synthetic_result);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::{AgentRef, ParallelNode};
    use crate::engine::ExecutionState;
    use crate::engine_error::EngineError;
    use crate::persistence_memory::InMemoryWorkflowPersistence;
    use crate::status::WorkflowStepStatus;
    use crate::traits::action_executor::{ActionExecutor, ActionOutput, ActionParams};

    use crate::traits::persistence::prelude::*;

    use std::collections::HashMap;
    use std::sync::Arc;

    struct MarkersExecutor {
        markers: Vec<String>,
        context: String,
    }

    impl ActionExecutor for MarkersExecutor {
        fn name(&self) -> &str {
            "markers_exec"
        }
        fn execute(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            _info: &crate::traits::action_executor::StepInfo,
            _params: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            let mut metadata = std::collections::HashMap::new();
            metadata.insert(
                crate::constants::metadata_keys::COST_USD.to_string(),
                "0.05".to_string(),
            );
            Ok(ActionOutput {
                markers: self.markers.clone(),
                context: Some(self.context.clone()),
                result_text: None,
                structured_output: None,
                metadata,
                child_run_id: None,
            })
        }
    }

    fn make_persistence_with_run() -> (Arc<InMemoryWorkflowPersistence>, String) {
        let p = Arc::new(InMemoryWorkflowPersistence::new());
        let run = p
            .create_run(
                crate::traits::persistence::NewRun {
                    workflow_name: "wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        (p, run.id)
    }

    fn make_state(
        persistence: Arc<InMemoryWorkflowPersistence>,
        run_id: String,
        registry: crate::traits::action_executor::ActionRegistry,
    ) -> ExecutionState {
        let mut state = crate::test_helpers::make_test_execution_state(persistence, run_id);
        state.action_registry = Arc::new(registry);
        state
    }

    /// Verifies the ActionOutput dispatch path: markers, context, and metrics from
    /// the executor are correctly extracted and stored in the step record and state.
    #[test]
    fn parallel_actionoutput_dispatch_path_records_markers_and_context() {
        let mut named = HashMap::new();
        named.insert(
            "markers_exec".to_string(),
            Box::new(MarkersExecutor {
                markers: vec!["m1".to_string(), "m2".to_string()],
                context: "step context".to_string(),
            }) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("markers_exec".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();

        // The step record in the DB should be Completed with correct markers.
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1, "expected one step record");
        let step = &steps[0];
        assert_eq!(
            step.status,
            WorkflowStepStatus::Completed,
            "step should be Completed; got {:?}",
            step.status
        );
        let markers: Vec<String> = step
            .markers_out
            .as_deref()
            .and_then(|m| serde_json::from_str(m).ok())
            .unwrap_or_default();
        assert_eq!(
            markers,
            vec!["m1", "m2"],
            "markers should match executor output"
        );
        assert_eq!(
            step.context_out.as_deref(),
            Some("step context"),
            "context should match executor output"
        );

        // The context entry should be pushed to state.contexts.
        assert!(
            state.contexts.iter().any(|c| c.context == "step context"),
            "executor context should be in state.contexts"
        );

        // Metrics should be accumulated.
        assert!(
            state.total_cost > 0.0,
            "cost should be accumulated from ActionOutput"
        );
    }

    /// Verifies that a panicking executor is caught by `catch_unwind` and recorded as a
    /// Failed step rather than crashing the whole process.
    #[test]
    fn parallel_panicking_executor_is_caught_and_step_is_failed() {
        struct PanicExec;
        impl ActionExecutor for PanicExec {
            fn name(&self) -> &str {
                "panic_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                panic!("deliberate panic in test executor");
            }
        }

        let mut named = HashMap::new();
        named.insert(
            "panic_exec".to_string(),
            Box::new(PanicExec) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("panic_exec".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        // execute_parallel should succeed (the panic is caught internally).
        execute_parallel(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1, "expected one step record");
        let step = &steps[0];
        assert_eq!(
            step.status,
            WorkflowStepStatus::Failed,
            "panicking executor should produce a Failed step; got {:?}",
            step.status
        );
        let error_msg = step.step_error.as_deref().unwrap_or("");
        assert!(
            error_msg.contains("panic_exec"),
            "step_error should name the executor; got: {error_msg:?}"
        );
        assert!(
            error_msg.contains("deliberate panic in test executor"),
            "step_error should include the panic payload; got: {error_msg:?}"
        );
    }

    /// Verifies that a panicking executor with a `String` payload is caught and the
    /// message is surfaced in the step error.
    #[test]
    fn parallel_panicking_executor_string_payload_is_surfaced() {
        struct PanicStringExec;
        impl ActionExecutor for PanicStringExec {
            fn name(&self) -> &str {
                "panic_string_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                panic!("{}", "string payload panic".to_string())
            }
        }

        let mut named = HashMap::new();
        named.insert(
            "panic_string_exec".to_string(),
            Box::new(PanicStringExec) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("panic_string_exec".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let error_msg = steps[0].step_error.as_deref().unwrap_or("");
        assert!(
            error_msg.contains("panic_string_exec"),
            "step_error should name the executor; got: {error_msg:?}"
        );
        assert!(
            error_msg.contains("string payload panic"),
            "step_error should include the String panic payload; got: {error_msg:?}"
        );
    }

    /// Verifies that a panicking executor with an unknown payload type (neither `&str`
    /// nor `String`) falls back to a generic panic message.
    #[test]
    fn parallel_panicking_executor_unknown_payload_fallback() {
        struct PanicUnknownExec;
        impl ActionExecutor for PanicUnknownExec {
            fn name(&self) -> &str {
                "panic_unknown_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                std::panic::panic_any(42i32)
            }
        }

        let mut named = HashMap::new();
        named.insert(
            "panic_unknown_exec".to_string(),
            Box::new(PanicUnknownExec) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("panic_unknown_exec".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();

        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let error_msg = steps[0].step_error.as_deref().unwrap_or("");
        assert!(
            error_msg.contains("panic_unknown_exec"),
            "step_error should name the executor; got: {error_msg:?}"
        );
        // Unknown payload should produce the fallback message without a payload description.
        assert!(
            !error_msg.contains("42"),
            "step_error should NOT contain the unknown payload value; got: {error_msg:?}"
        );
    }

    /// Verifies that fail_fast marks the workflow as not-all-succeeded after the first failure.
    ///
    /// With true parallel execution all branches are spawned before any result is processed.
    /// The scope token is cancelled only when the first failure result is dequeued by the
    /// main thread; branches that already called `dispatch()` before the cancel fires will
    /// complete normally (Ok or Err depending on the executor). The exact count of Failed
    /// steps is therefore non-deterministic: it is at least 1 (the failing branch) but may
    /// be higher if racing branches also see the cancellation check. The meaningful invariant
    /// is that `all_succeeded` becomes false and at least one step is recorded as Failed.
    #[test]
    fn parallel_fail_fast_stops_after_first_failure() {
        struct FailExec;
        impl ActionExecutor for FailExec {
            fn name(&self) -> &str {
                "fail_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                Err(EngineError::Workflow("intentional failure".to_string()))
            }
        }

        let mut named = HashMap::new();
        named.insert(
            "fail_exec".to_string(),
            Box::new(FailExec) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "markers_exec".to_string(),
            Box::new(MarkersExecutor {
                markers: vec!["ok".to_string()],
                context: String::new(),
            }) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let node = ParallelNode {
            fail_fast: true,
            min_success: None,
            calls: vec![
                AgentRef::Name("fail_exec".to_string()),
                AgentRef::Name("markers_exec".to_string()),
                AgentRef::Name("markers_exec".to_string()),
            ],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).ok();

        let steps = persistence.get_steps(&run_id).unwrap();
        let failed = steps
            .iter()
            .filter(|s| s.status == WorkflowStepStatus::Failed)
            .count();
        assert!(
            failed >= 1,
            "at least one branch should be Failed; steps: {:?}",
            steps
        );
        // The overall workflow should be marked as not all-succeeded
        assert!(
            !state.all_succeeded,
            "all_succeeded should be false when fail_fast fires"
        );
    }

    struct UserCancelExec;
    impl ActionExecutor for UserCancelExec {
        fn name(&self) -> &str {
            "user_cancel_exec"
        }
        fn execute(
            &self,
            _ctx: &dyn crate::traits::run_context::RunContext,
            _info: &crate::traits::action_executor::StepInfo,
            _params: &ActionParams,
        ) -> Result<ActionOutput, EngineError> {
            Err(EngineError::Cancelled(CancellationReason::UserRequested(
                Some("stop".to_string()),
            )))
        }
    }

    fn user_cancel_node(calls: &[&str], fail_fast: bool) -> ParallelNode {
        ParallelNode {
            fail_fast,
            min_success: None,
            calls: calls
                .iter()
                .map(|c| AgentRef::Name((*c).to_string()))
                .collect(),
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        }
    }

    /// #209: a branch's user cancel cancels the run instead of counting as a failure.
    #[test]
    fn parallel_branch_user_cancel_cancels_run() {
        let mut named = HashMap::new();
        named.insert(
            "user_cancel_exec".to_string(),
            Box::new(UserCancelExec) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "markers_exec".to_string(),
            Box::new(MarkersExecutor {
                markers: vec![],
                context: String::new(),
            }) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);
        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let node = user_cancel_node(&["user_cancel_exec", "markers_exec"], true);
        let result = execute_parallel(&mut state, &node, 0);

        assert!(
            matches!(
                &result,
                Err(EngineError::Cancelled(CancellationReason::UserRequested(Some(m)))) if m == "stop"
            ),
            "expected Cancelled(UserRequested(stop)); got {result:?}"
        );
        assert_eq!(
            state.cancellation.reason(),
            Some(CancellationReason::UserRequested(Some("stop".to_string())))
        );
        assert!(
            state.all_succeeded,
            "the engine flips all_succeeded, not the block"
        );
        assert!(
            !state
                .step_results
                .keys()
                .any(|k| k.starts_with("parallel:")),
            "no synthetic parallel result on cancel"
        );
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 2);
        assert!(
            steps.iter().all(|s| matches!(
                s.status,
                WorkflowStepStatus::Completed | WorkflowStepStatus::Failed
            )),
            "every branch row must be terminal: {steps:?}"
        );
    }

    /// #209: a FailFast scope cancel is not a run cancel. A fail_fast block whose
    /// branch fails still reaches the min_success tally and fails, even though a
    /// sibling came back `Cancelled(FailFast)`.
    #[test]
    fn parallel_fail_fast_sibling_cancel_still_counts_as_failure() {
        struct FailExec;
        impl ActionExecutor for FailExec {
            fn name(&self) -> &str {
                "fail_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                Err(EngineError::Workflow("boom".to_string()))
            }
        }
        struct SlowFailExec;
        impl ActionExecutor for SlowFailExec {
            fn name(&self) -> &str {
                "slow_fail_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                std::thread::sleep(std::time::Duration::from_millis(200));
                Err(EngineError::Workflow("flaky".to_string()))
            }
        }

        let mut named = HashMap::new();
        named.insert(
            "fail_exec".to_string(),
            Box::new(FailExec) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "slow_fail_exec".to_string(),
            Box::new(SlowFailExec) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);
        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id, registry);

        // The slow sibling's retry (or its first attempt, if it hasn't started)
        // sees the FailFast scope cancel and returns Cancelled(FailFast).
        let mut node = user_cancel_node(&["fail_exec", "slow_fail_exec"], true);
        node.call_retries.insert("1".to_string(), 2);
        let result = execute_parallel(&mut state, &node, 0);

        assert!(
            result.is_ok(),
            "a fail_fast failure is not a cancelled run; got {result:?}"
        );
        assert!(
            !state.cancellation.is_cancelled(),
            "FailFast must stay scoped to the block"
        );
        assert!(!state.all_succeeded, "the block's failure must be counted");
        let synthetic = state
            .step_results
            .iter()
            .find(|(k, _)| k.starts_with("parallel:"))
            .map(|(_, v)| v.status.clone())
            .expect("synthetic parallel result recorded");
        assert_eq!(synthetic, WorkflowStepStatus::Failed);
    }

    /// #209: a sibling between retries stops once a branch has cancelled the run.
    #[test]
    fn parallel_branch_user_cancel_stops_sibling_retries() {
        use std::sync::atomic::{AtomicU32, Ordering};

        struct SlowFailExec(Arc<AtomicU32>);
        impl ActionExecutor for SlowFailExec {
            fn name(&self) -> &str {
                "slow_fail_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(300));
                Err(EngineError::Workflow("flaky".to_string()))
            }
        }

        /// Cancels only once the sibling's first attempt has started, so the test
        /// checks "no retry after cancel" rather than racing the sibling's start.
        struct CancelAfterSiblingStarts(Arc<AtomicU32>);
        impl ActionExecutor for CancelAfterSiblingStarts {
            fn name(&self) -> &str {
                "user_cancel_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while self.0.load(Ordering::SeqCst) == 0 {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "sibling never started"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(EngineError::Cancelled(CancellationReason::UserRequested(
                    Some("stop".to_string()),
                )))
            }
        }

        let calls = Arc::new(AtomicU32::new(0));
        let mut named = HashMap::new();
        named.insert(
            "user_cancel_exec".to_string(),
            Box::new(CancelAfterSiblingStarts(Arc::clone(&calls))) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "slow_fail_exec".to_string(),
            Box::new(SlowFailExec(Arc::clone(&calls))) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);
        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id, registry);

        let mut node = user_cancel_node(&["user_cancel_exec", "slow_fail_exec"], false);
        node.call_retries.insert("1".to_string(), 2);
        let result = execute_parallel(&mut state, &node, 0);

        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::UserRequested(_)))
            ),
            "expected Cancelled(UserRequested); got {result:?}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the sibling must not retry after the run was cancelled"
        );
    }

    /// #209: an external cancel that lands while a branch runs ends the block
    /// `Err(Cancelled)`, not a min_success failure. The branch's next attempt sees the
    /// cancelled scope (a child of `state.cancellation`) and returns `Cancelled`.
    #[test]
    fn parallel_external_cancel_during_branch_cancels_run() {
        struct SlowFailExec;
        impl ActionExecutor for SlowFailExec {
            fn name(&self) -> &str {
                "slow_fail_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                std::thread::sleep(std::time::Duration::from_millis(400));
                Err(EngineError::Workflow("flaky".to_string()))
            }
        }

        let mut named = HashMap::new();
        named.insert(
            "slow_fail_exec".to_string(),
            Box::new(SlowFailExec) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);
        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id, registry);

        let mut node = user_cancel_node(&["slow_fail_exec"], false);
        node.call_retries.insert("0".to_string(), 2);

        let token = state.cancellation.clone();
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            token.cancel(CancellationReason::UserRequested(Some(
                "external".to_string(),
            )));
        });
        let result = execute_parallel(&mut state, &node, 0);
        canceller.join().unwrap();

        assert!(
            matches!(
                &result,
                Err(EngineError::Cancelled(CancellationReason::UserRequested(Some(m)))) if m == "external"
            ),
            "expected Cancelled(UserRequested(external)); got {result:?}"
        );
        assert!(
            !state
                .step_results
                .keys()
                .any(|k| k.starts_with("parallel:")),
            "no synthetic parallel result on cancel"
        );
    }

    /// Regression for #2731: the parallel wait loop must keep polling for
    /// cancellation while branches are running. Prior to the fix, the wait loop
    /// was `for ... in completion_rx { ... }` — blocking on the receiver for the
    /// whole duration of the slowest branch — so external cancels were missed.
    #[test]
    fn parallel_wait_loop_polls_cancellation_during_long_branches() {
        struct SleepingExecutor;
        impl ActionExecutor for SleepingExecutor {
            fn name(&self) -> &str {
                "sleeping_exec"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> std::result::Result<ActionOutput, EngineError> {
                // Long enough to trigger several recv_timeout (500 ms) iterations
                // in the wait loop so the heartbeat tick has a chance to fire.
                std::thread::sleep(std::time::Duration::from_millis(1300));
                Ok(ActionOutput::default())
            }
        }

        let mut named: HashMap<String, Box<dyn ActionExecutor>> = HashMap::new();
        named.insert(
            "sleeping_exec".to_string(),
            Box::new(SleepingExecutor) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let cp = Arc::new(crate::test_helpers::CountingPersistence::new());
        let run_id = cp
            .create_run(
                crate::traits::persistence::NewRun {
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

        let mut state = crate::test_helpers::make_test_execution_state(cp_for_state, run_id);
        state.action_registry = Arc::new(registry);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("sleeping_exec".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();
    }

    /// Verifies that a failing parallel branch with `retries = 1` is dispatched twice
    /// (first attempt + one retry) and ultimately succeeds when the second attempt succeeds.
    #[test]
    fn parallel_retries_on_failed_branch_succeeds_on_second_attempt() {
        use std::sync::atomic::{AtomicU32, Ordering};

        struct FailOnceThenSucceed {
            call_count: Arc<AtomicU32>,
        }
        impl ActionExecutor for FailOnceThenSucceed {
            fn name(&self) -> &str {
                "fail_once"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                let n = self.call_count.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Err(EngineError::Workflow("first attempt fails".to_string()))
                } else {
                    Ok(ActionOutput {
                        markers: vec!["retried_ok".to_string()],
                        ..Default::default()
                    })
                }
            }
        }

        let call_count = Arc::new(AtomicU32::new(0));
        let mut named = HashMap::new();
        named.insert(
            "fail_once".to_string(),
            Box::new(FailOnceThenSucceed {
                call_count: Arc::clone(&call_count),
            }) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let mut call_retries = HashMap::new();
        call_retries.insert("0".to_string(), 1u32);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("fail_once".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries,
            call_require_output: HashMap::new(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();

        // The executor should have been called exactly twice (attempt 0 + retry 1).
        assert_eq!(
            call_count.load(Ordering::SeqCst),
            2,
            "executor should be dispatched twice (initial + 1 retry)"
        );

        // The step should be Completed, not Failed.
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(
            steps[0].status,
            WorkflowStepStatus::Completed,
            "step should be Completed after successful retry; got {:?}",
            steps[0].status
        );
    }

    /// Verifies that a branch with `retries = 1` that always fails is marked Failed
    /// after exactly two dispatch attempts (initial + 1 retry).
    #[test]
    fn parallel_retries_exhausted_marks_step_failed() {
        use std::sync::atomic::{AtomicU32, Ordering};

        struct AlwaysFail {
            call_count: Arc<AtomicU32>,
        }
        impl ActionExecutor for AlwaysFail {
            fn name(&self) -> &str {
                "always_fail"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                self.call_count.fetch_add(1, Ordering::SeqCst);
                Err(EngineError::Workflow("always fails".to_string()))
            }
        }

        let call_count = Arc::new(AtomicU32::new(0));
        let mut named = HashMap::new();
        named.insert(
            "always_fail".to_string(),
            Box::new(AlwaysFail {
                call_count: Arc::clone(&call_count),
            }) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let (persistence, run_id) = make_persistence_with_run();
        let mut state = make_state(Arc::clone(&persistence), run_id.clone(), registry);

        let mut call_retries = HashMap::new();
        call_retries.insert("0".to_string(), 1u32);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![AgentRef::Name("always_fail".to_string())],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries,
            call_require_output: HashMap::new(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();

        // Should be dispatched retries+1 = 2 times total.
        assert_eq!(
            call_count.load(Ordering::SeqCst),
            2,
            "executor should be dispatched twice (initial + 1 retry) before giving up"
        );

        // The step should be Failed after exhausting all retries.
        let steps = persistence.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(
            steps[0].status,
            WorkflowStepStatus::Failed,
            "step should be Failed after all retries exhausted; got {:?}",
            steps[0].status
        );
    }

    #[cfg(feature = "sqlite")]
    fn ok_output(
        markers: Vec<String>,
        context: Option<String>,
        structured_output: Option<String>,
    ) -> ActionOutput {
        ActionOutput {
            markers,
            context,
            result_text: None,
            structured_output,
            metadata: HashMap::new(),
            child_run_id: None,
        }
    }

    /// #150: a branch's row must be saved when it finishes, not after the slowest sibling,
    /// so a host recovery pass running mid-block cannot null its outputs.
    #[cfg(feature = "sqlite")]
    #[test]
    fn parallel_persists_fast_branch_while_slow_sibling_runs_sqlite() {
        use crate::persistence_sqlite::{create_canonical_schema, SqliteWorkflowPersistence};
        use crate::types::WorkflowRunStep;
        use std::sync::Mutex;

        struct FastExec;
        impl ActionExecutor for FastExec {
            fn name(&self) -> &str {
                "fast"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                Ok(ok_output(
                    vec!["found".to_string()],
                    Some("fast context".to_string()),
                    Some("{\"findings\":[]}".to_string()),
                ))
            }
        }

        struct SlowExec {
            persistence: Arc<SqliteWorkflowPersistence>,
            run_id: String,
            snapshot: Arc<Mutex<Option<WorkflowRunStep>>>,
        }
        impl ActionExecutor for SlowExec {
            fn name(&self) -> &str {
                "slow"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                // Wait (bounded, so a regression fails instead of hanging) until the
                // fast branch's row is completed while this branch is still running.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while std::time::Instant::now() < deadline {
                    let steps = self.persistence.get_steps(&self.run_id)?;
                    if let Some(fast) = steps.into_iter().find(|s| {
                        s.step_name == "fast" && s.status == WorkflowStepStatus::Completed
                    }) {
                        // Simulate the host recovery pass against the fast row.
                        self.persistence.bulk_recover_steps(
                            &[(
                                fast.id.clone(),
                                WorkflowStepStatus::Completed,
                                Some("recovered".to_string()),
                            )],
                            &chrono::Utc::now().to_rfc3339(),
                        )?;
                        *self.snapshot.lock().unwrap() = Some(fast);
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Ok(ok_output(vec![], Some("slow context".to_string()), None))
            }
        }

        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        let persistence = Arc::new(SqliteWorkflowPersistence::from_shared_connection(Arc::new(
            Mutex::new(conn),
        )));
        let run = persistence
            .create_run(
                crate::traits::persistence::NewRun {
                    workflow_name: "wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let run_id = run.id;

        let snapshot = Arc::new(Mutex::new(None));
        let mut named = HashMap::new();
        named.insert(
            "fast".to_string(),
            Box::new(FastExec) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "slow".to_string(),
            Box::new(SlowExec {
                persistence: Arc::clone(&persistence),
                run_id: run_id.clone(),
                snapshot: Arc::clone(&snapshot),
            }) as Box<dyn ActionExecutor>,
        );
        let registry = crate::traits::action_executor::ActionRegistry::new(named, None);

        let mut state = crate::test_helpers::make_test_execution_state(
            Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
            run_id.clone(),
        );
        state.action_registry = Arc::new(registry);

        let node = ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![
                AgentRef::Name("fast".to_string()),
                AgentRef::Name("slow".to_string()),
            ],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        };

        execute_parallel(&mut state, &node, 0).unwrap();

        let snap = snapshot
            .lock()
            .unwrap()
            .take()
            .expect("fast row must be completed while the slow sibling is still running");
        assert_eq!(snap.context_out.as_deref(), Some("fast context"));
        assert_eq!(snap.markers_out.as_deref(), Some("[\"found\"]"));
        assert!(snap.structured_output.is_some());

        let steps = persistence.get_steps(&run_id).unwrap();
        let fast = steps.iter().find(|s| s.step_name == "fast").unwrap();
        assert_eq!(fast.status, WorkflowStepStatus::Completed);
        assert_eq!(fast.context_out.as_deref(), Some("fast context"));
        assert_eq!(fast.markers_out.as_deref(), Some("[\"found\"]"));
        assert!(fast.structured_output.is_some());
        let slow = steps.iter().find(|s| s.step_name == "slow").unwrap();
        assert_eq!(slow.status, WorkflowStepStatus::Completed);
    }

    #[cfg(feature = "sqlite")]
    fn make_sqlite_state() -> (
        Arc<crate::persistence_sqlite::SqliteWorkflowPersistence>,
        Arc<std::sync::Mutex<rusqlite::Connection>>,
        String,
        ExecutionState,
    ) {
        use crate::persistence_sqlite::{create_canonical_schema, SqliteWorkflowPersistence};
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        let shared = Arc::new(std::sync::Mutex::new(conn));
        let persistence = Arc::new(SqliteWorkflowPersistence::from_shared_connection(
            Arc::clone(&shared),
        ));
        let run = persistence
            .create_run(
                crate::traits::persistence::NewRun {
                    workflow_name: "wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let state = crate::test_helpers::make_test_execution_state(
            Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
            run.id.clone(),
        );
        (persistence, shared, run.id, state)
    }

    #[cfg(feature = "sqlite")]
    fn two_branch_node(first: &str, second: &str) -> ParallelNode {
        ParallelNode {
            fail_fast: false,
            min_success: None,
            calls: vec![
                AgentRef::Name(first.to_string()),
                AgentRef::Name(second.to_string()),
            ],
            output: None,
            call_outputs: HashMap::new(),
            with: vec![],
            call_with: HashMap::new(),
            call_if: HashMap::new(),
            call_retries: HashMap::new(),
            call_require_output: Default::default(),
            resource: None,
        }
    }

    /// A persist failure in the collection loop (here: the lease generation moved on
    /// while the branch ran) must abort the block with `LeaseLost` while a sibling is
    /// still running.
    #[cfg(feature = "sqlite")]
    #[test]
    fn parallel_persist_failure_returns_lease_lost_while_sibling_runs_sqlite() {
        use crate::cancellation_reason::CancellationReason;
        use std::sync::atomic::Ordering;
        struct StealLeaseExec {
            conn: Arc<std::sync::Mutex<rusqlite::Connection>>,
        }
        impl ActionExecutor for StealLeaseExec {
            fn name(&self) -> &str {
                "steal"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                self.conn
                    .lock()
                    .unwrap()
                    .execute("UPDATE workflow_runs SET generation = generation + 100", [])
                    .unwrap();
                Ok(ok_output(vec![], Some("c".to_string()), None))
            }
        }
        /// Fails its first attempt after a delay and has one retry budgeted. The retry
        /// only runs if the scope token is still live, so `attempts == 1` proves the
        /// sibling observed the cancellation. It records its step and the steps `cancel()`
        /// is called for.
        struct FlakySiblingExec {
            step: Arc<std::sync::Mutex<Option<String>>>,
            cancelled: Arc<std::sync::Mutex<Vec<String>>>,
            attempts: Arc<std::sync::atomic::AtomicUsize>,
            first_attempt_done: Arc<std::sync::atomic::AtomicBool>,
        }
        impl ActionExecutor for FlakySiblingExec {
            fn name(&self) -> &str {
                "sleepy"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                use std::sync::atomic::Ordering;
                *self.step.lock().unwrap() = Some(info.step_id.clone());
                self.attempts.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(500));
                self.first_attempt_done.store(true, Ordering::SeqCst);
                Err(EngineError::Workflow("flaky".to_string()))
            }
            fn cancel(&self, execution_id: &str) -> Result<(), EngineError> {
                self.cancelled
                    .lock()
                    .unwrap()
                    .push(execution_id.to_string());
                Ok(())
            }
        }

        // Build state first so the stealing executor can hold the persistence handle.
        let (_persistence, conn, _run_id, mut state) = make_sqlite_state();
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first_attempt_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sibling_step = Arc::new(std::sync::Mutex::new(None));
        let cancelled = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut named = HashMap::new();
        named.insert(
            "steal".to_string(),
            Box::new(StealLeaseExec {
                conn: Arc::clone(&conn),
            }) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "sleepy".to_string(),
            Box::new(FlakySiblingExec {
                step: Arc::clone(&sibling_step),
                cancelled: Arc::clone(&cancelled),
                attempts: Arc::clone(&attempts),
                first_attempt_done: Arc::clone(&first_attempt_done),
            }) as Box<dyn ActionExecutor>,
        );
        state.action_registry = Arc::new(crate::traits::action_executor::ActionRegistry::new(
            named, None,
        ));

        let mut node = two_branch_node("steal", "sleepy");
        node.call_retries.insert("1".to_string(), 1);
        let started = std::time::Instant::now();
        let result = execute_parallel(&mut state, &node, 0);
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "expected LeaseLost, got {result:?}"
        );
        // Backstop only: the block must not have waited for the sibling.
        assert!(started.elapsed() < std::time::Duration::from_secs(5));

        // Let the sibling's first attempt finish, then give its worker thread time to
        // reach the pre-attempt scope-token check before the retry would start.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !first_attempt_done.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(first_attempt_done.load(Ordering::SeqCst));
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "sibling must see the cancelled scope token and skip its retry"
        );

        // `cancel()` runs on its own thread.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while cancelled.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let sibling_step = sibling_step.lock().unwrap().clone().expect("sibling ran");
        assert_eq!(*cancelled.lock().unwrap(), vec![sibling_step]);
    }

    /// A branch that fails mid-block has its row saved as `failed` before the slow
    /// sibling finishes.
    #[cfg(feature = "sqlite")]
    #[test]
    fn parallel_persists_failed_branch_while_slow_sibling_runs_sqlite() {
        use crate::persistence_sqlite::SqliteWorkflowPersistence;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FailExec;
        impl ActionExecutor for FailExec {
            fn name(&self) -> &str {
                "failing"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                Err(EngineError::Workflow("boom".to_string()))
            }
        }
        struct WatchExec {
            persistence: Arc<SqliteWorkflowPersistence>,
            run_id: std::sync::Mutex<String>,
            saw_failed: Arc<AtomicBool>,
        }
        impl ActionExecutor for WatchExec {
            fn name(&self) -> &str {
                "watch"
            }
            fn execute(
                &self,
                _ctx: &dyn crate::traits::run_context::RunContext,
                _info: &crate::traits::action_executor::StepInfo,
                _params: &ActionParams,
            ) -> Result<ActionOutput, EngineError> {
                let run_id = self.run_id.lock().unwrap().clone();
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while std::time::Instant::now() < deadline {
                    let steps = self.persistence.get_steps(&run_id)?;
                    if steps
                        .iter()
                        .any(|s| s.step_name == "failing" && s.status == WorkflowStepStatus::Failed)
                    {
                        self.saw_failed.store(true, Ordering::SeqCst);
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Ok(ok_output(vec![], None, None))
            }
        }

        let (persistence, _conn, run_id, mut state) = make_sqlite_state();
        let saw_failed = Arc::new(AtomicBool::new(false));
        let mut named = HashMap::new();
        named.insert(
            "failing".to_string(),
            Box::new(FailExec) as Box<dyn ActionExecutor>,
        );
        named.insert(
            "watch".to_string(),
            Box::new(WatchExec {
                persistence: Arc::clone(&persistence),
                run_id: std::sync::Mutex::new(run_id.clone()),
                saw_failed: Arc::clone(&saw_failed),
            }) as Box<dyn ActionExecutor>,
        );
        state.action_registry = Arc::new(crate::traits::action_executor::ActionRegistry::new(
            named, None,
        ));

        execute_parallel(&mut state, &two_branch_node("failing", "watch"), 0).ok();

        assert!(
            saw_failed.load(Ordering::SeqCst),
            "failed row must be persisted while the slow sibling is still running"
        );
    }
}
