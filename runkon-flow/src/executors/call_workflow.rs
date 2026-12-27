use crate::dsl::{CallWorkflowNode, OnChildStop};
use crate::engine::{
    child_failure_message, fetch_child_completion_data, find_run_failure_cause, handle_on_fail,
    record_step_skipped, record_step_stopped, record_step_success, resolve_child_inputs,
    restore_call_workflow_step_row, ExecutionState,
};
use crate::engine_error::{EngineError, Result};
use crate::extensions::{LlmRunMetrics, RunFailureCause, RunStopCause};
use crate::prompt_builder::build_variable_map;
use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
use crate::traits::persistence::StepUpdate;

/// Find why a failed child run failed: the cause the child's engine attached to its
/// result, else the failing step in the parent's store, else the child run's own error.
fn resolve_cause(
    state: &ExecutionState,
    result: &crate::types::WorkflowResult,
) -> Option<RunFailureCause> {
    if let Some(c) = result.extensions.get::<RunFailureCause>() {
        return Some((*c).clone());
    }
    if let Some(c) = find_run_failure_cause(state.persistence.as_ref(), &result.workflow_run_id) {
        return Some(c);
    }
    match state.persistence.get_run(&result.workflow_run_id) {
        Ok(Some(run)) => run.error.map(|error| RunFailureCause {
            step_name: None,
            error,
            cause: None,
        }),
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(
                "Failed to fetch child workflow run '{}' while resolving its failure cause: {e}",
                result.workflow_run_id
            );
            None
        }
    }
}

/// Why a child run stopped, if it did: the cause the child's engine attached to its
/// result, else the child run's stored status (for host runners that rebuild the result
/// without its extensions), with the run's `error` as the reason.
fn child_stop_cause(
    state: &ExecutionState,
    result: &crate::types::WorkflowResult,
    workflow: &str,
) -> Option<RunStopCause> {
    if let Some(c) = result.extensions.get::<RunStopCause>() {
        return Some((*c).clone());
    }
    match state.persistence.get_run(&result.workflow_run_id) {
        Ok(Some(run)) if run.status == WorkflowRunStatus::Stopped => Some(RunStopCause {
            step_name: None,
            reason: run
                .error
                .unwrap_or_else(|| format!("Sub-workflow '{workflow}' stopped")),
        }),
        Ok(_) => None,
        Err(e) => {
            tracing::warn!(
                "Failed to fetch child workflow run '{}' while checking whether it stopped: {e}",
                result.workflow_run_id
            );
            None
        }
    }
}

/// When the child run stopped on purpose, apply the node's `on_child_stop`: `stop`
/// records the step stopped and stops the parent with the child's reason; `continue`
/// records the step skipped and goes on. A stopped child is never retried and
/// `on_fail` doesn't apply. `None` means the child didn't stop.
fn handle_child_stop(
    state: &mut ExecutionState,
    node: &CallWorkflowNode,
    step: super::StepRef<'_>,
    attempt: u32,
    result: &crate::types::WorkflowResult,
) -> Option<Result<()>> {
    if result.all_succeeded {
        return None;
    }
    let cause = child_stop_cause(state, result, &node.workflow)?;
    let generation = state.expect_lease_generation();
    let child_run_id = Some(result.workflow_run_id.clone());
    match node.on_child_stop {
        OnChildStop::Stop => {
            tracing::info!(
                "Sub-workflow '{}' stopped; stopping the parent run: {}",
                node.workflow,
                cause.reason
            );
            if let Err(e) = super::finish_step(
                state,
                step,
                StepUpdate::stopped(generation, cause.reason.clone(), attempt, child_run_id),
            ) {
                return Some(Err(e));
            }
            Some(record_step_stopped(
                state,
                node.workflow.clone(),
                step.name,
                cause.reason,
            ))
        }
        OnChildStop::Continue => {
            tracing::info!(
                "Sub-workflow '{}' stopped; continuing (on_child_stop = continue): {}",
                node.workflow,
                cause.reason
            );
            let update = StepUpdate {
                status: WorkflowStepStatus::Skipped,
                step_error: None,
                ..StepUpdate::stopped(
                    generation,
                    format!("Sub-workflow '{}' stopped: {}", node.workflow, cause.reason),
                    attempt,
                    child_run_id,
                )
            };
            if let Err(e) = super::finish_step(state, step, update) {
                return Some(Err(e));
            }
            record_step_skipped(state, node.workflow.clone(), &node.workflow);
            Some(Ok(()))
        }
    }
}

/// When the parent was cancelled, or the child was cancelled by the user or by an engine
/// shutdown (which cancels the parent too), record the step as cancelled and return the
/// cancel error. `None` means the outcome is an ordinary success or failure.
fn handle_child_cancel(
    state: &ExecutionState,
    step: super::StepRef<'_>,
    workflow: &str,
    attempt: u32,
    outcome: &Result<crate::types::WorkflowResult>,
    child_token: &crate::cancellation::CancellationToken,
    prior_child_id: Option<&str>,
) -> Option<Result<()>> {
    // The run's own cancel is read from the store too, with no throttle: a host's cancel
    // reaches the engine through it, and the child it stopped may come back as a failure.
    let reason = (if let Some(reason) = super::run_cancel_reason(state) {
        Some(EngineError::Cancelled(reason))
    } else if let Some(reason) = super::child_cancel_to_propagate(outcome, child_token) {
        state.cancellation.cancel(reason.clone());
        Some(EngineError::Cancelled(reason))
    } else {
        None
    })?;
    let child_run_id = match outcome {
        Ok(r) => Some(r.workflow_run_id.clone()),
        Err(_) => prior_child_id.map(str::to_string),
    };
    tracing::info!("Sub-workflow '{workflow}' cancelled; cancelling the parent run");
    Some(
        match super::record_step_cancelled(
            state,
            step,
            format!("Sub-workflow '{workflow}' cancelled"),
            child_run_id,
            attempt,
            None,
            None,
        ) {
            Ok(()) => Err(reason),
            Err(e) => Err(e),
        },
    )
}

pub fn execute_call_workflow(
    state: &mut ExecutionState,
    node: &CallWorkflowNode,
    iteration: u32,
) -> Result<()> {
    let pos = state.position;
    state.position += 1;

    // Skip completed sub-workflow steps on resume
    let wf_step_name = format!("workflow:{}", node.workflow);
    // A run resumed after its child suspended on a pool still has this step's waiting
    // row. Peek it before the skip check claims the occurrence, so the step reuses it.
    let waiting_row = super::peek_waiting_row(state, &wf_step_name, iteration);
    if super::skip_if_already_completed_with(
        state,
        &wf_step_name,
        iteration,
        &node.workflow,
        |state, row| {
            restore_call_workflow_step_row(state, row, &wf_step_name, &node.workflow, iteration)
        },
    )? {
        return Ok(());
    }

    // `optional = true`: skip when no definition of the target exists. This runs before
    // the depth check, so a missing hook is skipped even at the maximum depth. Resume
    // re-checks, so a hook added since the first run does run.
    if node.optional {
        let runner = match &state.child_runner {
            Some(r) => r.clone(),
            None => {
                return Err(EngineError::Workflow(format!(
                    "call_workflow '{}': no ChildWorkflowRunner configured — cannot execute sub-workflow",
                    node.workflow
                )));
            }
        };
        let exists = runner.child_workflow_exists(&node.workflow, &state.child_workflow_context());
        let ident = super::StepIdent {
            step_name: &wf_step_name,
            role: "workflow",
            pos,
            iteration,
        };
        match super::resolve_optional_gate(state, ident, "workflow", &node.workflow, exists)? {
            super::OptionalGate::Proceed => {}
            super::OptionalGate::Skipped => return Ok(()),
            super::OptionalGate::CheckFailed(msg) => {
                return handle_on_fail(
                    state,
                    node.workflow.clone(),
                    &node.workflow,
                    &node.on_fail,
                    msg,
                    1,
                    iteration,
                    1,
                );
            }
        }
    }

    let child_depth = state.depth + 1;
    if child_depth > crate::dsl::MAX_WORKFLOW_DEPTH {
        let msg = format!(
            "Workflow nesting depth exceeds maximum of {}: parent '{}' calling '{}'",
            crate::dsl::MAX_WORKFLOW_DEPTH,
            state.workflow_name,
            node.workflow,
        );
        state.all_succeeded = false;
        if state.exec_config.fail_fast {
            return Err(EngineError::Workflow(msg));
        }
        tracing::error!("{msg}");
        return Ok(());
    }

    // The step boundary: the step takes a place only in a pool it declares; its child run
    // uses that place (and any its ancestors hold) instead of taking its own. The place held
    // for the run tree is asked for below, only when a new child starts: a child that died at
    // its gate must get back there without it.
    crate::pools::enter_own_pool(
        state,
        &wf_step_name,
        crate::pools::StepPool::Declared(node.resource.as_deref()),
    )?;

    let step_key = node.workflow.clone();
    let mut last_error = String::new();

    // Helper: persist success and bubble up child step results + contexts.
    // Used by both the resume-success path and the fresh-success path.
    let record_child_success = |state: &mut ExecutionState,
                                step_id: &str,
                                result: &crate::types::WorkflowResult,
                                attempt: u32|
     -> Result<()> {
        let ((markers, context), child_steps, child_contexts) =
            fetch_child_completion_data(state.persistence.as_ref(), &result.workflow_run_id);

        let markers_json = crate::helpers::serialize_or_empty_array(
            &markers,
            &format!("call_workflow '{}'", node.workflow),
        );

        super::persist_completed_step(
            state,
            super::StepRef {
                id: step_id,
                name: &wf_step_name,
            },
            Some(result.workflow_run_id.clone()),
            Some(format!("Sub-workflow '{}' completed", node.workflow)),
            Some(context.clone()),
            Some(markers_json),
            attempt,
            None,
            None,
        )?;

        // Bubble up child contexts BEFORE the call_workflow's own success
        // entry so prior_contexts preserves chronological order: child steps
        // happened first, then the call_workflow summary entry. Without this,
        // parent-side agents downstream of the call_workflow have no access to
        // child step `context_out` / `structured_output` (only markers bubble
        // up via state.step_results below).
        state.contexts.extend(child_contexts);

        record_step_success(
            state,
            step_key.clone(),
            crate::types::StepSuccess {
                step_name: node.workflow.clone(),
                result_text: Some(format!(
                    "Sub-workflow '{}' completed successfully",
                    node.workflow
                )),
                // The child run's rolled-up metrics, for the in-memory run totals only.
                // They must never become a `workflow_step_usage` row on this call step:
                // the child's own agent steps record them in the child run, so
                // `run_usage(parent, true)` would count them twice. This step persists
                // through `persist_completed_step`, which records no usage.
                metadata: {
                    use crate::constants::metadata_keys;
                    let mut meta = std::collections::HashMap::new();
                    meta.insert(
                        metadata_keys::DURATION_MS.to_string(),
                        result.total_duration_ms.to_string(),
                    );
                    if let Some(llm) = result.extensions.get::<LlmRunMetrics>() {
                        if let Some(v) = llm.total_cost_usd {
                            meta.insert(metadata_keys::COST_USD.to_string(), v.to_string());
                        }
                        if let Some(v) = llm.total_turns {
                            meta.insert(metadata_keys::NUM_TURNS.to_string(), v.to_string());
                        }
                        if let Some(v) = llm.total_input_tokens {
                            meta.insert(metadata_keys::INPUT_TOKENS.to_string(), v.to_string());
                        }
                        if let Some(v) = llm.total_output_tokens {
                            meta.insert(metadata_keys::OUTPUT_TOKENS.to_string(), v.to_string());
                        }
                        if let Some(v) = llm.total_cache_read_input_tokens {
                            meta.insert(
                                metadata_keys::CACHE_READ_INPUT_TOKENS.to_string(),
                                v.to_string(),
                            );
                        }
                        if let Some(v) = llm.total_cache_creation_input_tokens {
                            meta.insert(
                                metadata_keys::CACHE_CREATION_INPUT_TOKENS.to_string(),
                                v.to_string(),
                            );
                        }
                    }
                    meta
                },
                markers,
                context,
                child_run_id: Some(result.workflow_run_id.clone()),
                iteration,
                structured_output: None,
                output_file: None,
            },
        );

        for (key, value) in child_steps {
            state.step_results.insert(key, value);
        }

        Ok(())
    };

    // Require a child runner to be configured
    let child_runner = match &state.child_runner {
        Some(r) => r.clone(),
        None => {
            return Err(EngineError::Workflow(format!(
                "call_workflow '{}': no ChildWorkflowRunner configured — cannot execute sub-workflow",
                node.workflow
            )));
        }
    };

    // Check for resumable child run first
    match child_runner.find_resumable_child(&state.workflow_run_id, &node.workflow) {
        Ok(Some(prior_child)) if prior_child.status.is_resumable() => {
            // Resume the prior child run, on the step's waiting row when its child had
            // suspended (the row is already started), else on a new row.
            let step_id = match &waiting_row {
                Some((row_id, _)) => {
                    super::set_step_status(
                        state,
                        row_id,
                        WorkflowStepStatus::Running,
                        Some(prior_child.id.clone()),
                    )?;
                    // The descendant this run waited on is resumed here and takes its
                    // granted place itself.
                    state.pools.clear_descendant_grant();
                    // The row is reused, so it opens the step's external wait itself.
                    crate::pools::open_external_wait(state, row_id);
                    row_id.clone()
                }
                None => super::insert_step_record(
                    state,
                    &wf_step_name,
                    "workflow",
                    pos,
                    iteration,
                    Some(0),
                )?,
            };

            tracing::info!(
                "Step 'workflow:{}': resuming prior child run '{}'",
                node.workflow,
                prior_child.id,
            );

            crate::pools::stop_working(state);
            let resume_token = state.cancellation.child();
            let resume_outcome = child_runner.resume_child(
                &prior_child.id,
                state.model.as_deref(),
                &state.child_workflow_context(),
            );
            if let Some(cancelled) = handle_child_cancel(
                state,
                super::StepRef::new(&step_id, &wf_step_name),
                &node.workflow,
                0,
                &resume_outcome,
                &resume_token,
                Some(&prior_child.id),
            ) {
                return cancelled;
            }
            let resume_outcome = match super::child_suspension(resume_outcome) {
                Ok(outcome) => outcome,
                // The child suspended again: this run suspends with it.
                Err(boxed) => {
                    let (run_id, suspension) = *boxed;
                    let run_id = run_id.unwrap_or_else(|| prior_child.id.clone());
                    return super::suspend_step(state, &step_id, Some(run_id), suspension);
                }
            };
            let msg = match resume_outcome {
                Ok(result) if result.all_succeeded => {
                    {
                        let llm = result.extensions.get::<LlmRunMetrics>();
                        tracing::info!(
                            "Sub-workflow '{}' resumed and completed: cost=${:.4}, {} turns",
                            node.workflow,
                            llm.as_ref().and_then(|m| m.total_cost_usd).unwrap_or(0.0),
                            llm.as_ref().and_then(|m| m.total_turns).unwrap_or(0),
                        );
                    }
                    record_child_success(state, &step_id, &result, 0)?;
                    return Ok(());
                }
                Ok(result) => {
                    if let Some(stopped) = handle_child_stop(
                        state,
                        node,
                        super::StepRef::new(&step_id, &wf_step_name),
                        0,
                        &result,
                    ) {
                        return stopped;
                    }
                    let cause = resolve_cause(state, &result);
                    let msg = child_failure_message(
                        &format!("Sub-workflow '{}' failed (resume)", node.workflow),
                        cause.as_ref(),
                    );
                    tracing::warn!(
                        "'{}': resume of child run '{}' did not succeed (all_succeeded=false)",
                        node.workflow,
                        result.workflow_run_id,
                    );
                    let generation = state.expect_lease_generation();
                    super::finish_step(
                        state,
                        super::StepRef {
                            id: &step_id,
                            name: &wf_step_name,
                        },
                        StepUpdate::failed_with_child(
                            generation,
                            msg.clone(),
                            0,
                            Some(result.workflow_run_id),
                        ),
                    )?;
                    msg
                }
                Err(e) => {
                    let msg = format!("Sub-workflow '{}' resume error: {e}", node.workflow);
                    tracing::warn!(
                        "'{}': error resuming child run '{}': {e}",
                        node.workflow,
                        prior_child.id,
                    );
                    let generation = state.expect_lease_generation();
                    super::finish_step(
                        state,
                        super::StepRef {
                            id: &step_id,
                            name: &wf_step_name,
                        },
                        StepUpdate::failed_with_child(
                            generation,
                            msg.clone(),
                            0,
                            Some(prior_child.id),
                        ),
                    )?;
                    msg
                }
            };
            return handle_on_fail(
                state,
                step_key,
                &node.workflow,
                &node.on_fail,
                msg,
                1,
                iteration,
                1,
            );
        }
        Ok(Some(prior_child)) => tracing::info!(
            "Step 'workflow:{}': prior child run '{}' is {} and cannot be resumed; \
             starting a new child run",
            node.workflow,
            prior_child.id,
            prior_child.status,
        ),
        Ok(None) => {}
        Err(e) => {
            last_error = format!("failed to find resumable child run: {e}");
            tracing::warn!("call_workflow '{}': {last_error}", node.workflow);
        }
    }

    crate::pools::take_gate_place(state, &wf_step_name)?;

    // A waiting row left by a suspended child that can no longer be resumed is settled,
    // and a fresh child run gets a row of its own.
    if let Some((row_id, child_run_id)) = &waiting_row {
        state.pools.clear_descendant_grant();
        let generation = state.expect_lease_generation();
        super::finish_step(
            state,
            super::StepRef::new(row_id, &wf_step_name),
            StepUpdate::failed_with_child(
                generation,
                format!(
                    "Sub-workflow '{}': its suspended child run could not be resumed",
                    node.workflow
                ),
                0,
                child_run_id.clone(),
            ),
        )?;
    }

    // No resumable child — load the workflow definition and execute fresh
    // We can't load the workflow definition directly here since that's conductor-core's job.
    // Instead, we need to get the child_def from somewhere.
    // For now, we need an empty inputs map from the DSL reference.
    // The child runner is responsible for loading the workflow def.

    let max_attempts = 1 + node.retries;

    for attempt in 0..max_attempts {
        // A cancelled run starts no retry.
        if attempt > 0 {
            if let Some(reason) = super::run_cancel_reason(state) {
                super::log_cancel_not_retrying(
                    &format!("Step 'workflow:{}'", node.workflow),
                    attempt - 1,
                    max_attempts,
                    None,
                );
                return Err(EngineError::Cancelled(reason));
            }
            // A retry that is due is a step boundary for a pause.
            crate::pause::check_pause(state, &wf_step_name)?;
        }

        // Insert step record as running (also emits StepRetrying when attempt > 0)
        let step_id =
            super::begin_retry_attempt(state, &wf_step_name, "workflow", pos, iteration, attempt)?;

        tracing::info!(
            "Step 'workflow:{}' (attempt {}/{}): executing sub-workflow",
            node.workflow,
            attempt + 1,
            max_attempts,
        );

        // Build inputs for the child workflow via variable substitution
        let vars = build_variable_map(state);
        let raw_child_inputs = node.inputs.clone();

        let effective_bot_name = node
            .as_identity
            .clone()
            .or_else(|| state.default_as_identity.clone());

        // Create a minimal child workflow definition stub for passing inputs.
        // The child runner (conductor-core adapter) will load the actual def.
        // For the runkon-flow engine, we use a placeholder approach:
        // The child_runner.execute_child accepts a pre-loaded WorkflowDef.
        // Since we can't load files here, we need a different approach.
        //
        // SOLUTION: Store the workflow path in worktree_ctx and let the runner handle loading.
        // We pass an empty WorkflowDef as a placeholder and let the runner resolve it by name.
        //
        // Actually, the better approach is: child_runner gets the workflow name via the step
        // and loads it itself. We'll pass inputs as-is.

        // Resolve child inputs against an empty inputs map (no decls → just pass through substituted vars)
        let resolved_inputs = match resolve_child_inputs(&raw_child_inputs, &vars, &[]) {
            Ok(inputs) => inputs,
            Err(missing) => {
                let msg = format!(
                    "Sub-workflow '{}' requires input '{}' but it was not provided",
                    node.workflow, missing,
                );
                tracing::warn!("{msg}");
                let generation = state.expect_lease_generation();
                super::finish_step(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: &wf_step_name,
                    },
                    StepUpdate::failed(generation, msg.clone(), attempt),
                )?;
                last_error = msg;
                continue;
            }
        };

        // Use the child_runner to execute — it resolves the real def by name
        crate::pools::stop_working(state);
        let child_token = state.cancellation.child();
        let outcome = child_runner.execute_child(
            &node.workflow,
            &state.child_workflow_context(),
            crate::engine::ChildWorkflowInput {
                inputs: resolved_inputs,
                iteration,
                as_identity: effective_bot_name.clone(),
                depth: child_depth,
                parent_step_id: Some(step_id.clone()),
                cancellation: child_token.clone(),
            },
        );
        if let Some(cancelled) = handle_child_cancel(
            state,
            super::StepRef::new(&step_id, &wf_step_name),
            &node.workflow,
            attempt,
            &outcome,
            &child_token,
            None,
        ) {
            return cancelled;
        }
        let outcome = match super::child_suspension(outcome) {
            Ok(outcome) => outcome,
            // The child suspended on a pool: this run suspends with it, leaving the step
            // row waiting so the resumed run reuses it and resumes the child.
            Err(boxed) => {
                let (run_id, suspension) = *boxed;
                return super::suspend_step(state, &step_id, run_id, suspension);
            }
        };
        match outcome {
            Ok(result) => {
                if result.all_succeeded {
                    {
                        let llm = result.extensions.get::<LlmRunMetrics>();
                        tracing::info!(
                            "Sub-workflow '{}' completed: cost=${:.4}, {} turns",
                            node.workflow,
                            llm.as_ref().and_then(|m| m.total_cost_usd).unwrap_or(0.0),
                            llm.as_ref().and_then(|m| m.total_turns).unwrap_or(0),
                        );
                    }
                    record_child_success(state, &step_id, &result, attempt)?;
                    return Ok(());
                } else {
                    if let Some(stopped) = handle_child_stop(
                        state,
                        node,
                        super::StepRef::new(&step_id, &wf_step_name),
                        attempt,
                        &result,
                    ) {
                        return stopped;
                    }
                    let cause = resolve_cause(state, &result);
                    let msg = child_failure_message(
                        &format!("Sub-workflow '{}' failed", node.workflow),
                        cause.as_ref(),
                    );
                    tracing::warn!(
                        "{} (attempt {}/{}) [child_run_id={}]",
                        msg,
                        attempt + 1,
                        max_attempts,
                        result.workflow_run_id,
                    );
                    let generation = state.expect_lease_generation();
                    super::finish_step(
                        state,
                        super::StepRef {
                            id: &step_id,
                            name: &wf_step_name,
                        },
                        StepUpdate::failed_with_child(
                            generation,
                            msg.clone(),
                            attempt,
                            Some(result.workflow_run_id),
                        ),
                    )?;
                    last_error = msg;
                    continue;
                }
            }
            Err(e) => {
                let msg = format!("Sub-workflow '{}' error: {e}", node.workflow);
                tracing::warn!("{} (attempt {}/{})", msg, attempt + 1, max_attempts);
                let generation = state.expect_lease_generation();
                super::finish_step(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: &wf_step_name,
                    },
                    StepUpdate::failed(generation, msg.clone(), attempt),
                )?;
                last_error = msg;
                continue;
            }
        }
    }

    handle_on_fail(
        state,
        step_key,
        &node.workflow,
        &node.on_fail,
        last_error,
        node.retries,
        iteration,
        max_attempts,
    )
}
