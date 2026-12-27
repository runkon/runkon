use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::dsl::{
    GateKind, GateNode, GateOptions, OnFailAction, OnReject, OnTimeout, GATE_REJECTED_MARKER,
};
use crate::engine::{emit_event, ExecutionState};
use crate::engine_error::{EngineError, Result};
use crate::events::EngineEvent;
use crate::status::WorkflowStepStatus;
use crate::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use crate::traits::persistence::{
    GateAnswer, GateApprovalState, GateOption, GateStepInfo, StepUpdate,
};
use crate::types::{GateWait, WaitingOn, WorkflowRun};

/// How many approval reads in a row must fail, on a gate past its time limit, before the
/// gate gives up with the read's error.
const MAX_FAILED_APPROVAL_READS: u32 = 5;

/// The gate poll loop's clock. Tests add a thread-local offset (see
/// [`advance_gate_clock`]) so a gate can wait past its limit, or past 24 hours with no
/// limit, without really waiting.
fn gate_now() -> Instant {
    #[cfg(test)]
    {
        Instant::now() + GATE_CLOCK_OFFSET.with(|o| o.get())
    }
    #[cfg(not(test))]
    {
        Instant::now()
    }
}

#[cfg(test)]
thread_local! {
    static GATE_CLOCK_OFFSET: std::cell::Cell<Duration> =
        const { std::cell::Cell::new(Duration::ZERO) };
}

/// Move this thread's gate clock forward by `by`, for tests.
#[cfg(test)]
fn advance_gate_clock(by: Duration) {
    GATE_CLOCK_OFFSET.with(|o| o.set(o.get() + by));
}

/// The wait recorded on the run while this gate waits: `Person` or `Automatic` by the
/// gate's kind. `step_id` is the gate's step row, and `since` is when the gate began
/// waiting (the reused row's start on resume).
fn waiting_on_for(
    run_id: &str,
    step_id: &str,
    node: &GateNode,
    prompt: Option<String>,
    options: &[GateOption],
    since: String,
) -> WaitingOn {
    WaitingOn::for_gate(GateWait {
        run_id: run_id.to_string(),
        step_id: Some(step_id.to_string()),
        gate_name: node.name.clone(),
        kind: node.gate_type.clone(),
        prompt,
        options: options.iter().map(|o| o.value.clone()).collect(),
        approvals_needed: (node.gate_type == GateKind::PrApproval).then_some(node.min_approvals),
        since,
    })
}

/// Return a waiting run to `Running` and clear `waiting_on`, fenced by this engine's
/// lease. Leaves a `cancelling` or terminal status, and another engine's run, alone.
fn clear_run_waiting(state: &ExecutionState, gate_name: &str, context: &str) {
    let (token, generation) = match state.lease_fence() {
        Ok(fence) => fence,
        Err(e) => {
            tracing::warn!("Gate '{gate_name}': not clearing run waiting status {context}: {e}");
            return;
        }
    };
    if let Err(e) = state
        .persistence
        .clear_run_waiting(&state.workflow_run_id, token, generation)
    {
        tracing::warn!("Gate '{gate_name}': failed to clear run waiting status {context}: {e}");
    }
}

/// `Err(Cancelled)` when the run has been cancelled (`cancelling` or `cancelled`) in
/// persistence; a read error is logged and treated as not cancelled.
fn error_if_run_cancelled(state: &ExecutionState, node: &GateNode) -> Result<()> {
    match state.persistence.is_run_cancelled(&state.workflow_run_id) {
        Ok(true) => {
            let reason = crate::cancellation_reason::CancellationReason::UserRequested(None);
            state.cancellation.cancel(reason.clone());
            Err(EngineError::Cancelled(reason))
        }
        Ok(false) => Ok(()),
        Err(e) => {
            tracing::warn!(
                "Database error during cancellation check for gate '{}': {}",
                node.name,
                e
            );
            Ok(())
        }
    }
}

fn resolve_gate_options(state: &ExecutionState, node: &GateNode) -> Result<Vec<GateOption>> {
    let map: HashMap<String, String> = if let Some(ref gate_opts) = node.options {
        match gate_opts {
            GateOptions::Static(map) => map.clone(),
            GateOptions::StepRef(dotted) => {
                let dot = dotted.find('.').ok_or_else(|| {
                    EngineError::Workflow(format!(
                        "Gate '{}': options StepRef '{dotted}' must be in 'step.field' format",
                        node.name
                    ))
                })?;
                let step_key = &dotted[..dot];
                let field_key = &dotted[dot + 1..];
                let result = state.step_results.get(step_key).ok_or_else(|| {
                    EngineError::Workflow(format!(
                        "Gate '{}': options StepRef references step '{step_key}' which has no result yet",
                        node.name
                    ))
                })?;
                let json_str = result.structured_output.as_deref().ok_or_else(|| {
                    EngineError::Workflow(format!(
                        "Gate '{}': step '{step_key}' has no structured_output to extract field '{field_key}' from",
                        node.name
                    ))
                })?;
                let val: serde_json::Value = serde_json::from_str(json_str).map_err(|e| {
                    EngineError::Workflow(format!(
                        "Gate '{}': failed to parse structured_output of step '{step_key}': {e}",
                        node.name
                    ))
                })?;
                let obj = val.get(field_key).and_then(|v| v.as_object()).ok_or_else(|| {
                    EngineError::Workflow(format!(
                        "Gate '{}': field '{field_key}' in step '{step_key}' structured_output is not a JSON object",
                        node.name
                    ))
                })?;
                obj.iter()
                    .map(|(k, v)| {
                        v.as_str().map(|s| (k.clone(), s.to_string())).ok_or_else(|| {
                            EngineError::Workflow(format!(
                                "Gate '{}': option '{k}' in field '{field_key}' of step '{step_key}' structured_output is not a string",
                                node.name
                            ))
                        })
                    })
                    .collect::<Result<HashMap<String, String>>>()?
            }
        }
    } else {
        HashMap::new()
    };
    let mut options: Vec<GateOption> = map
        .into_iter()
        .map(|(value, label)| GateOption { value, label })
        .collect();
    options.sort_by(|a, b| a.value.cmp(&b.value));
    Ok(options)
}

/// `approved_by` / `rejected_by` recorded when a `GateResolver` decides a gate:
/// `gate_resolver:<gate_type>`.
pub const GATE_RESOLVER_ACTOR_PREFIX: &str = "gate_resolver";

/// The actor recorded when a `GateResolver` decides a gate of `kind`:
/// `gate_resolver:<gate_type>`.
pub fn gate_resolver_actor(kind: &crate::dsl::GateKind) -> String {
    format!("{GATE_RESOLVER_ACTOR_PREFIX}:{kind}")
}

/// A gate's value for `{{gate_feedback}}`: non-empty selections joined with ", ", else its
/// feedback.
pub(crate) fn gate_feedback_value(
    feedback: Option<String>,
    selections: Option<Vec<String>>,
) -> Option<String> {
    match selections {
        Some(sel) if !sel.is_empty() => Some(sel.join(", ")),
        _ => feedback,
    }
}

/// The feedback value a persisted gate row carries. Bad `gate_selections` JSON is logged
/// and treated as no selections.
pub(crate) fn gate_feedback_from_row(row: &crate::types::WorkflowRunStep) -> Option<String> {
    let selections =
        row.gate_selections
            .as_deref()
            .and_then(|s| match serde_json::from_str::<Vec<String>>(s) {
                Ok(v) => Some(v),
                Err(e) => {
                    tracing::warn!(
                        "Gate '{}': invalid gate_selections JSON on resume: {e}",
                        row.step_name
                    );
                    None
                }
            });
    gate_feedback_value(row.gate_feedback.clone(), selections)
}

/// Record a gate's decided value as both the most recent gate's and the named gate's.
/// `None` overwrites an earlier gate's value.
pub(crate) fn record_gate_feedback(
    state: &mut ExecutionState,
    gate_name: &str,
    value: Option<String>,
) {
    state.last_gate_feedback = value.clone();
    state
        .gate_feedback_by_gate
        .insert(gate_name.to_string(), value);
}

/// Record a gate step's final status, result text, markers and error, fenced by the run's
/// lease generation, and emit `StepCompleted`. Every gate path that finishes its own row
/// goes through here.
fn update_gate_step(
    state: &ExecutionState,
    step: super::StepRef<'_>,
    status: WorkflowStepStatus,
    result_text: &str,
    markers: &[String],
    step_error: Option<String>,
) -> Result<()> {
    let markers_out = (!markers.is_empty())
        .then(|| serde_json::to_string(markers).expect("Vec<String> serialization is infallible"));
    super::finish_step(
        state,
        step,
        StepUpdate {
            generation: state.expect_lease_generation(),
            status,
            child_run_id: None,
            result_text: Some(result_text.to_string()),
            context_out: None,
            markers_out,
            retry_count: None,
            structured_output: None,
            step_error,
            output_file: None,
            failure_cause: None,
        },
    )
}

/// For a gate with `on_reject = continue`, record its outcome for conditions: the
/// `rejected` marker when rejected, none otherwise. In a loop this replaces an earlier
/// iteration's outcome, so `if <gate>.rejected` reflects the latest decision.
fn record_gate_outcome(
    state: &mut ExecutionState,
    node: &GateNode,
    result_text: &str,
    rejected: bool,
) {
    if node.on_reject != OnReject::Continue {
        return;
    }
    let markers = if rejected {
        vec![GATE_REJECTED_MARKER.to_string()]
    } else {
        Vec::new()
    };
    state.step_results.insert(
        node.name.clone(),
        crate::types::StepResult {
            step_name: node.name.clone(),
            status: WorkflowStepStatus::Completed,
            result_text: Some(result_text.to_string()),
            markers,
            ..crate::types::StepResult::default()
        },
    );
}

const REJECTED_CONTINUING: &str = "gate rejected (continuing)";

/// What every decided gate does once its row is settled: record the feedback and (for an
/// `on_reject = continue` gate) the outcome, return the run to `Running`, and emit
/// `GateResolved`. A rejection that fails the run records no outcome, as no later step runs.
fn conclude_decision(
    state: &mut ExecutionState,
    node: &GateNode,
    feedback: Option<String>,
    approved: bool,
) {
    record_gate_feedback(state, &node.name, feedback);
    let outcome = if approved {
        "gate approved"
    } else {
        REJECTED_CONTINUING
    };
    record_gate_outcome(state, node, outcome, !approved);
    let context = if approved {
        "after approval"
    } else {
        "after rejection"
    };
    clear_run_waiting(state, &node.name, context);
    emit_event(
        state,
        EngineEvent::GateResolved {
            gate_name: node.name.clone(),
            approved,
        },
    );
}

fn finish_approved(
    state: &mut ExecutionState,
    node: &GateNode,
    feedback: Option<String>,
    selections: Option<Vec<String>>,
) -> Result<()> {
    tracing::info!("Gate '{}' approved", node.name);
    // `approve_gate` wrote the row's terminal status.
    super::emit_step_lifecycle(state, &node.name, WorkflowStepStatus::Completed, false);
    conclude_decision(state, node, gate_feedback_value(feedback, selections), true);
    Ok(())
}

fn finish_rejected(
    state: &mut ExecutionState,
    node: &GateNode,
    step_id: &str,
    feedback: Option<String>,
) -> Result<()> {
    if node.on_reject == OnReject::Continue {
        return finish_rejected_continue(state, node, step_id, feedback);
    }
    tracing::warn!("Gate '{}' rejected", node.name);
    state.all_succeeded = false;
    // `reject_gate` wrote the row's terminal status.
    super::emit_step_lifecycle(state, &node.name, WorkflowStepStatus::Failed, false);
    conclude_decision(state, node, feedback.clone(), false);
    let reason = feedback.unwrap_or_else(|| format!("Gate '{}' rejected", node.name));
    Err(EngineError::Workflow(reason))
}

/// A rejected gate with `on_reject = continue`: the step completes with the `rejected`
/// marker, so resume skips it and `if <gate>.rejected` holds, and the workflow continues.
/// The row keeps the rejection's `gate_approved_by` and feedback and has no
/// `gate_approved_at`, which tells it from an approval.
fn finish_rejected_continue(
    state: &mut ExecutionState,
    node: &GateNode,
    step_id: &str,
    feedback: Option<String>,
) -> Result<()> {
    tracing::info!("Gate '{}' rejected (continuing)", node.name);
    update_gate_step(
        state,
        super::StepRef {
            id: step_id,
            name: &node.name,
        },
        WorkflowStepStatus::Completed,
        REJECTED_CONTINUING,
        &[GATE_REJECTED_MARKER.to_string()],
        None,
    )?;
    conclude_decision(state, node, feedback, false);
    Ok(())
}

/// Poll the resolver once. Returns the decision to act on (a manual decision that landed
/// meanwhile, or the resolver's own decision after recording it), or `None` to keep waiting.
fn poll_resolver(
    state: &ExecutionState,
    node: &GateNode,
    step_id: &str,
    resolver: &dyn GateResolver,
    params: &GateParams,
) -> Option<GateApprovalState> {
    let poll = match resolver.poll(&state.workflow_run_id, params, &*state.run_ctx) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(
                "Gate '{}': resolver '{}' poll failed: {e}",
                node.name,
                node.gate_type
            );
            return None;
        }
    };
    if matches!(poll, GatePoll::Pending) {
        return None;
    }
    // A manual decision recorded since the last read wins over the resolver.
    // If that read fails, keep waiting rather than let the resolver override a manual
    // decision we could not see.
    match state.persistence.get_gate_approval(step_id) {
        Ok(GateApprovalState::Pending) => {}
        Ok(decided) => return Some(decided),
        Err(e) => {
            tracing::warn!(
                "Gate '{}': error re-checking approval state before recording resolver decision: {e}",
                node.name
            );
            return None;
        }
    }
    let actor = gate_resolver_actor(&node.gate_type);
    match poll {
        GatePoll::Approved(feedback) => {
            let recorded = state.persistence.approve_gate(
                &state.workflow_run_id,
                step_id,
                &actor,
                feedback.as_deref(),
                None,
                chrono::Utc::now(),
            );
            if !resolver_decision_recorded(node, recorded, "approval") {
                return None;
            }
            Some(GateApprovalState::Approved {
                feedback,
                selections: None,
            })
        }
        GatePoll::Rejected(reason) => {
            let recorded = state.persistence.reject_gate(
                &state.workflow_run_id,
                step_id,
                &actor,
                Some(&reason),
                chrono::Utc::now(),
            );
            if !resolver_decision_recorded(node, recorded, "rejection") {
                return None;
            }
            Some(GateApprovalState::Rejected {
                feedback: Some(reason),
            })
        }
        GatePoll::Pending => None,
    }
}

/// Whether a resolver's decision was recorded. When the step was no longer waiting, a
/// manual decision (or a cancel) landed first: the next loop iteration reads it. Any
/// other answer that changed nothing is logged and treated the same way.
fn resolver_decision_recorded(node: &GateNode, recorded: Result<GateAnswer>, what: &str) -> bool {
    match recorded {
        Ok(GateAnswer::Recorded) => true,
        Ok(GateAnswer::NotWaiting { status }) => {
            tracing::debug!(
                "Gate '{}': resolver {what} not recorded; the step is already {status}",
                node.name
            );
            false
        }
        Ok(other) => {
            tracing::warn!(
                "Gate '{}': resolver {what} not recorded; the store answered {other:?}",
                node.name
            );
            false
        }
        Err(e) => {
            tracing::warn!("Gate '{}': failed to record {what}: {e}", node.name);
            false
        }
    }
}

/// How long a reused gate row had already waited, from its stored `started_at`. Zero when
/// that is missing, unreadable or in the future, so the gate's limit then counts from now.
fn waited_before_resume(gate_name: &str, started_at: Option<&str>) -> Duration {
    let Some(started_at) = started_at else {
        return Duration::ZERO;
    };
    let Some(started) = WorkflowRun::parse_stored_time(started_at) else {
        tracing::warn!(
            "Gate '{gate_name}': unreadable started_at '{started_at}' on its waiting row; \
             its time limit counts from now"
        );
        return Duration::ZERO;
    };
    (chrono::Utc::now() - started)
        .to_std()
        .unwrap_or(Duration::ZERO)
}

/// Execute a gate node, blocking until it is approved, rejected, cancelled or timed out.
///
/// While waiting, the registered `GateResolver` is polled synchronously on this thread.
/// A gate with `timeout_secs: None` (`timeout = none`) has no time limit: it waits until
/// it is answered, the run is cancelled, its lease is lost, or the host sets the shutdown
/// flag ([`WorkflowExecConfig::shutdown`](crate::types::WorkflowExecConfig::shutdown)). The
/// flag ends the run cancelled with `EngineShutdown`, and a cancelled run can't be resumed.
/// The limit counts from when the gate began to wait, also across resumes: a gate resumed
/// after its limit times out at once, unless a decision was recorded before then.
/// `timeout_secs`, run cancellation and the shutdown flag are checked only between polls, so
/// a resolver call that blocks overshoots them by however long it runs. The engine does not
/// bound the call; resolvers must bound their own I/O (see `GateResolver::poll`).
///
/// The gate prompt is rendered with the run's workflow variables when the gate starts. The
/// rendered text is stored and passed to the resolver; an unknown `{{name}}` stays literal.
pub fn execute_gate(state: &mut ExecutionState, node: &GateNode, iteration: u32) -> Result<()> {
    let pos = state.position;
    state.position += 1;

    // A run resumed at this gate (its previous engine stopped or lost the lease while the
    // gate waited) still has the gate's waiting row, or its rejected row when the gate was
    // rejected while no engine ran. Peek it before the skip check claims the occurrence, so
    // the gate reuses that row instead of inserting a second one.
    let reusable_row = state
        .resume_ctx
        .as_ref()
        .and_then(|c| c.next_waiting(&node.name, iteration))
        .map(|row| (row.id.clone(), row.started_at.clone()));

    // Skip completed gates on resume — restore feedback for downstream steps
    if super::skip_if_already_completed_with(state, &node.name, iteration, &node.name, |s, row| {
        crate::engine::restore_step_row(s, row, &node.name, iteration);
        // `restore_step_row` records rows that carry a gate_type. Dry-run gate rows carry
        // none, so record those here, once; quality-gate rows never set gate feedback.
        if row.gate_type.is_none() && node.gate_type != GateKind::Quality {
            record_gate_feedback(s, &node.name, gate_feedback_from_row(row));
        }
        Ok(())
    })? {
        return Ok(());
    }

    // Quality gates evaluate immediately — no blocking/waiting.
    if node.gate_type == GateKind::Quality {
        crate::pools::take_gate_place(state, &node.name)?;
        return execute_quality_gate(state, node, pos, iteration);
    }

    // Dry-run: auto-approve all gates
    if state.exec_config.dry_run {
        tracing::info!("gate '{}': dry-run auto-approved", node.name);
        record_gate_feedback(state, &node.name, None);
        record_gate_outcome(state, node, "dry-run: auto-approved", false);
        super::insert_step_with_status(
            state,
            super::StepSpec {
                step_name: &node.name,
                role: "reviewer",
                pos,
                iteration,
                retry_count: None,
                status: WorkflowStepStatus::Completed,
                result_text: Some("dry-run: auto-approved".to_string()),
                gate: None,
            },
        )?;
        return Ok(());
    }

    // The step boundary: a gate needs no pool, so the run gives its place back and does
    // not sit on it while the gate waits. (Quality gates and dry-run gates decide at once
    // and keep the place.) A gate for a person gives back the place held for the run tree as
    // well, in the loop below; an automatic one keeps it.
    let waits_on_person = node.gate_type.waits_on_person();
    if waits_on_person {
        crate::pools::enter_person_gate(state, &node.name)?;
    } else {
        crate::pools::enter_step(state, &node.name, crate::pools::StepPool::None)?;
    }

    // Resolve options first so a bad StepRef fails before any row or event exists.
    let options = resolve_gate_options(state, node)?;
    let params_options: HashMap<String, String> = options
        .iter()
        .map(|o| (o.value.clone(), o.label.clone()))
        .collect();
    let prompt = node.prompt.as_deref().map(|p| {
        let vars = crate::prompt_builder::build_variable_map(state);
        crate::prompt_builder::substitute_variables_keep_literal(p, &vars)
    });
    // A resumed gate keeps the time it began waiting, so the oldest-wait order survives a
    // takeover. Its time limit counts from then too, including time with no engine running.
    let waited_before = reusable_row
        .as_ref()
        .map_or(Duration::ZERO, |(_, started)| {
            waited_before_resume(&node.name, started.as_deref())
        });
    let since = reusable_row
        .as_ref()
        .and_then(|(_, started_at)| started_at.clone())
        .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
    let gate_info = GateStepInfo {
        gate_type: node.gate_type.clone(),
        prompt: prompt.clone(),
        timeout_secs: node.timeout_secs,
        options: options.clone(),
    };

    // Reuse the row of a resumed gate, or insert the step (with gate metadata) and mark it
    // waiting. The reused row is written nothing: it already has its gate metadata, and a
    // decision recorded on it must not be overwritten.
    let step_id = match reusable_row {
        Some((id, _)) => {
            tracing::info!("Gate '{}': resuming on its row {id}", node.name);
            id
        }
        None => super::insert_step_with_status(
            state,
            super::StepSpec {
                step_name: &node.name,
                role: "gate",
                pos,
                iteration,
                retry_count: None,
                status: WorkflowStepStatus::Waiting,
                result_text: None,
                gate: Some(gate_info),
            },
        )?,
    };

    let waiting_on = waiting_on_for(
        &state.workflow_run_id,
        &step_id,
        node,
        prompt.clone(),
        &options,
        since,
    );
    // Report the wait on the run before the event, so a host reacting to the event already
    // sees `Waiting`. Best effort: the gate works without it.
    let set_waiting = state.lease_fence().and_then(|(token, generation)| {
        state
            .persistence
            .set_run_waiting(&state.workflow_run_id, token, generation, &waiting_on)
    });
    match set_waiting {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            "Gate '{}': run was not set to waiting (not pending, running or waiting, \
             or another engine owns it)",
            node.name
        ),
        Err(e) => tracing::warn!("Gate '{}': failed to set run waiting: {e}", node.name),
    }

    emit_event(
        state,
        EngineEvent::GateWaiting {
            gate_name: node.name.clone(),
        },
    );

    tracing::info!("Gate '{}' waiting (type = {})", node.name, node.gate_type);

    let params = GateParams {
        gate_name: node.name.clone(),
        prompt,
        min_approvals: node.min_approvals,
        approval_mode: node.approval_mode.clone(),
        options: params_options,
        timeout_secs: node.timeout_secs,
        as_identity: node
            .as_identity
            .clone()
            .or_else(|| state.default_as_identity.clone()),
        step_id: step_id.clone(),
    };
    let resolver = state.gate_resolvers.get(&node.gate_type);
    if resolver.is_none() {
        tracing::debug!(
            "Gate '{}': no resolver registered for type '{}'; waiting on manual decisions only",
            node.name,
            node.gate_type
        );
    }
    let mut last_resolver_poll: Option<Instant> = None;

    // Poll/timeout loop. A recorded manual decision (persistence.get_gate_approval()) always
    // wins, also over a limit that has passed; then the limit is checked; then the node's
    // resolver is polled, throttled by its poll interval. A limit is only applied after a
    // successful read: a failed one can't show that no decision is recorded.
    let start = gate_now();
    let mut failed_reads: u32 = 0;
    loop {
        // The refresh thread flags a lost lease on the token; stop polling rather than
        // act on a decision for a run another engine now owns. This and the cancel checks
        // below also end a wait that has no time limit, and so does the shutdown flag.
        state.error_if_cancelled_or_shut_down()?;

        let read = state.persistence.get_gate_approval(&step_id);
        let over_limit = node.timeout_secs.is_some_and(|limit| {
            waited_before.saturating_add(gate_now().duration_since(start))
                > Duration::from_secs(limit)
        });
        let mut approval = match read {
            Ok(s) => {
                failed_reads = 0;
                s
            }
            Err(e) => {
                tracing::warn!("Gate '{}': error checking approval state: {e}", node.name);
                failed_reads = failed_reads.saturating_add(1);
                if over_limit && failed_reads >= MAX_FAILED_APPROVAL_READS {
                    return Err(e);
                }
                GateApprovalState::Pending
            }
        };

        if matches!(approval, GateApprovalState::Pending) {
            // Past the limit the resolver is no longer polled; a failed read is retried.
            if over_limit {
                if failed_reads == 0 {
                    return handle_gate_timeout(state, &step_id, node);
                }
            } else if let Some(ref resolver) = resolver {
                let interval = resolver
                    .poll_interval()
                    .unwrap_or(state.exec_config.poll_interval);
                let due =
                    last_resolver_poll.is_none_or(|t| gate_now().duration_since(t) >= interval);
                if due {
                    last_resolver_poll = Some(gate_now());
                    if let Some(decided) =
                        poll_resolver(state, node, &step_id, resolver.as_ref(), &params)
                    {
                        approval = decided;
                    }
                }
            }
        }

        // Before acting on a decision, confirm this engine still owns the run. A host can
        // resume the run from another engine while this one polls; acting here would then
        // run the next step a second time. A run cancelled meanwhile finishes cancelled,
        // whatever the decision (a cancel settles the row as failed, which reads as a
        // rejection).
        if !matches!(approval, GateApprovalState::Pending) {
            state.verify_lease()?;
            error_if_run_cancelled(state, node)?;
        }

        match approval {
            GateApprovalState::Approved {
                feedback,
                selections,
            } => return finish_approved(state, node, feedback, selections),
            GateApprovalState::Rejected { feedback } => {
                return finish_rejected(state, node, &step_id, feedback)
            }
            GateApprovalState::Pending => {
                // At every poll: another run of the tree may have stopped working meanwhile.
                if waits_on_person {
                    crate::pools::release_idle_gate_place(state)?;
                }
                // A pause takes effect at once at a waiting gate. Its row stays `waiting`, so
                // the gate can still be answered, and the resumed gate reuses it.
                crate::pause::check_pause(state, &node.name)?;
                state.sleep_unless_cancelled(state.exec_config.poll_interval)?;
            }
        }

        // Check cancellation
        error_if_run_cancelled(state, node)?;
    }
}

/// Evaluate a quality gate by checking a prior step's structured output against a threshold.
pub fn execute_quality_gate(
    state: &mut ExecutionState,
    node: &GateNode,
    pos: i64,
    iteration: u32,
) -> Result<()> {
    let qg = node.quality_gate.as_ref().ok_or_else(|| {
        EngineError::Workflow(format!(
            "Quality gate '{}' is missing required quality_gate configuration (source, threshold)",
            node.name
        ))
    })?;
    let source = qg.source.as_str();
    let threshold = qg.threshold;
    let on_fail_action = qg.on_fail_action.clone();

    let step_id = super::insert_step_record(state, &node.name, "gate", pos, iteration, None)?;

    let set_step_status = |status: WorkflowStepStatus, context: &str| -> Result<()> {
        update_gate_step(
            state,
            super::StepRef {
                id: &step_id,
                name: &node.name,
            },
            status,
            context,
            &[],
            None,
        )
    };

    // Look up the source step's structured output
    let (confidence, degradation_reason): (u32, Option<String>) = match state
        .step_results
        .get(source)
    {
        Some(result) => {
            if let Some(ref json_str) = result.structured_output {
                match serde_json::from_str::<serde_json::Value>(json_str) {
                    Ok(val) => {
                        if let Some(c) = val.get("confidence").and_then(|v| v.as_u64()) {
                            (c.min(100) as u32, None)
                        } else if let Some(f) = val.get("confidence").and_then(|v| v.as_f64()) {
                            ((f as u64).min(100) as u32, None)
                        } else {
                            let reason = format!(
                                "'confidence' key missing or not a number in structured output from '{}'",
                                source
                            );
                            tracing::warn!("quality_gate '{}': {}", node.name, reason);
                            (0, Some(reason))
                        }
                    }
                    Err(e) => {
                        let reason =
                            format!("failed to parse structured output from '{}': {}", source, e);
                        tracing::warn!("quality_gate '{}': {}", node.name, reason);
                        (0, Some(reason))
                    }
                }
            } else {
                let reason = format!("source step '{}' has no structured output", source);
                tracing::warn!("quality_gate '{}': {}", node.name, reason);
                (0, Some(reason))
            }
        }
        None => {
            let msg = format!(
                "Quality gate '{}': source step '{}' not found in step results",
                node.name, source
            );
            set_step_status(WorkflowStepStatus::Failed, &msg)?;
            return Err(EngineError::Workflow(msg));
        }
    };

    let passed = confidence >= threshold;
    let mut context = format!(
        "quality_gate: confidence={}, threshold={}, result={}",
        confidence,
        threshold,
        if passed { "pass" } else { "fail" }
    );
    if let Some(ref reason) = degradation_reason {
        context.push_str(&format!(" (confidence defaulted to 0: {})", reason));
    }

    if passed {
        tracing::info!(
            "quality_gate '{}': passed (confidence {} >= threshold {})",
            node.name,
            confidence,
            threshold
        );
        set_step_status(WorkflowStepStatus::Completed, &context)?;
    } else {
        tracing::warn!(
            "quality_gate '{}': failed (confidence {} < threshold {})",
            node.name,
            confidence,
            threshold
        );
        match on_fail_action {
            OnFailAction::Fail => {
                set_step_status(WorkflowStepStatus::Failed, &context)?;
                return Err(EngineError::Workflow(format!(
                    "Quality gate '{}' failed: confidence {} is below threshold {}",
                    node.name, confidence, threshold
                )));
            }
            OnFailAction::Continue => {
                set_step_status(
                    WorkflowStepStatus::Completed,
                    &format!("{} (on_fail=continue, proceeding)", context),
                )?;
            }
        }
    }

    Ok(())
}

pub fn handle_gate_timeout(
    state: &mut ExecutionState,
    step_id: &str,
    node: &GateNode,
) -> Result<()> {
    tracing::warn!("Gate '{}' timed out", node.name);
    match node.on_timeout {
        OnTimeout::Fail => {
            update_gate_step(
                state,
                super::StepRef {
                    id: step_id,
                    name: &node.name,
                },
                WorkflowStepStatus::Failed,
                "gate timed out",
                &[],
                Some(format!("Gate '{}' timed out", node.name)),
            )?;
            state.all_succeeded = false;
            record_gate_feedback(state, &node.name, None);
            clear_run_waiting(state, &node.name, "after timeout (fail)");
            Err(EngineError::Workflow(format!(
                "Gate '{}' timed out",
                node.name
            )))
        }
        OnTimeout::Continue => {
            update_gate_step(
                state,
                super::StepRef {
                    id: step_id,
                    name: &node.name,
                },
                WorkflowStepStatus::TimedOut,
                "gate timed out (continuing)",
                &[],
                None,
            )?;
            record_gate_feedback(state, &node.name, None);
            record_gate_outcome(state, node, "gate timed out (continuing)", false);
            clear_run_waiting(state, &node.name, "after timeout (continue)");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn gate_feedback_value_prefers_non_empty_selections() {
        use super::gate_feedback_value as v;
        let sel = |s: &[&str]| Some(s.iter().map(|x| x.to_string()).collect::<Vec<_>>());
        assert_eq!(
            v(Some("fb".into()), sel(&["a", "b"])).as_deref(),
            Some("a, b")
        );
        assert_eq!(v(Some("fb".into()), sel(&[])).as_deref(), Some("fb"));
        assert_eq!(v(Some("fb".into()), None).as_deref(), Some("fb"));
        assert_eq!(v(None, None), None);
    }

    #[test]
    fn gate_feedback_from_row_handles_bad_and_empty_selections() {
        let mut row = crate::types::WorkflowRunStep {
            gate_feedback: Some("plain".into()),
            gate_selections: Some("not json".into()),
            ..Default::default()
        };
        assert_eq!(
            super::gate_feedback_from_row(&row).as_deref(),
            Some("plain")
        );
        row.gate_selections = Some("[]".into());
        assert_eq!(
            super::gate_feedback_from_row(&row).as_deref(),
            Some("plain")
        );
        row.gate_selections = Some(r#"["a","b"]"#.into());
        assert_eq!(super::gate_feedback_from_row(&row).as_deref(), Some("a, b"));
        row.gate_feedback = None;
        row.gate_selections = None;
        assert_eq!(super::gate_feedback_from_row(&row), None);
    }

    use super::*;
    use crate::dsl::{ApprovalMode, GateNode, GateOptions, OnTimeout};
    use crate::events::EventSink;
    use crate::test_helpers::{
        make_test_execution_state, CountingPersistence, ForwardSink, VecSink,
    };
    use crate::traits::persistence::prelude::*;
    use crate::traits::persistence::{NewRun, NewStep};
    use crate::types::StepResult;

    fn gate_node(options: Option<GateOptions>, timeout_secs: u64) -> GateNode {
        GateNode {
            name: "approve".into(),
            gate_type: "human_approval".into(),
            prompt: Some("ship it?".into()),
            min_approvals: 1,
            approval_mode: ApprovalMode::default(),
            timeout_secs: Some(timeout_secs),
            on_timeout: OnTimeout::Fail,
            on_reject: OnReject::Fail,
            as_identity: None,
            quality_gate: None,
            options,
        }
    }

    fn make_state(sink: Arc<VecSink>) -> (ExecutionState, Arc<CountingPersistence>, String) {
        let cp = Arc::new(CountingPersistence::new());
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
        // Hold the run's lease, as run_inner does, so the fenced run-status writes apply.
        let generation = cp
            .acquire_lease(&run_id, "gate-test-owner", 3600, chrono::Utc::now())
            .unwrap()
            .unwrap();
        let p: Arc<dyn WorkflowPersistence> = Arc::clone(&cp) as _;
        let mut state = make_test_execution_state(p, run_id.clone());
        state.owner_token = Some("gate-test-owner".to_string());
        state.lease_generation = Some(generation);
        state.event_sinks = Arc::from(vec![Arc::new(ForwardSink(sink)) as Arc<dyn EventSink>]);
        (state, cp, run_id)
    }

    fn with_structured(state: &mut ExecutionState, json: &str) {
        state.step_results.insert(
            "prev".into(),
            StepResult {
                step_name: "prev".into(),
                structured_output: Some(json.into()),
                ..StepResult::default()
            },
        );
    }

    fn step_ref(s: &str) -> Option<GateOptions> {
        Some(GateOptions::StepRef(s.into()))
    }

    #[test]
    fn later_decision_replaces_an_earlier_rejected_marker() {
        // A gate in a loop: an approval or a continued timeout after a continued rejection
        // must clear `rejected`, so `if <gate>.rejected` follows the latest decision.
        let mut node = gate_node(None, 60);
        node.on_reject = OnReject::Continue;
        let markers = |state: &ExecutionState| state.step_results["approve"].markers.clone();

        let (mut state, _cp, _run_id) = make_state(VecSink::new());
        record_gate_outcome(&mut state, &node, REJECTED_CONTINUING, true);
        assert_eq!(markers(&state), vec![GATE_REJECTED_MARKER.to_string()]);
        finish_approved(&mut state, &node, None, None).unwrap();
        assert!(markers(&state).is_empty());

        record_gate_outcome(&mut state, &node, REJECTED_CONTINUING, true);
        record_gate_outcome(&mut state, &node, "gate timed out (continuing)", false);
        assert!(markers(&state).is_empty());

        // A gate without on_reject = continue records no outcome.
        node.on_reject = OnReject::Fail;
        let (mut state, _cp, _run_id) = make_state(VecSink::new());
        finish_approved(&mut state, &node, None, None).unwrap();
        assert!(!state.step_results.contains_key("approve"));
    }

    #[test]
    fn waiting_on_for_maps_each_kind() {
        let opts = vec![GateOption {
            value: "a".into(),
            label: "Alpha".into(),
        }];
        let mut node = gate_node(None, 0);
        node.min_approvals = 2;
        let p = || Some("ship it?".to_string());
        let t = "2026-01-01T00:00:00+00:00";
        let wait =
            |node: &GateNode| waiting_on_for("run-1", "step-1", node, p(), &opts, t.to_string());

        node.gate_type = GateKind::HumanApproval;
        assert!(matches!(
            wait(&node),
            WaitingOn::Person(GateWait { run_id, step_id, gate_name, kind: GateKind::HumanApproval, prompt, options, approvals_needed: None, since })
                if run_id == "run-1" && step_id.as_deref() == Some("step-1") && gate_name == "approve" && prompt.as_deref() == Some("ship it?")
                    && options == ["a"] && since == t
        ));
        node.gate_type = GateKind::HumanReview;
        assert!(matches!(
            wait(&node),
            WaitingOn::Person(GateWait {
                kind: GateKind::HumanReview,
                ..
            })
        ));
        node.gate_type = GateKind::PrApproval;
        assert!(matches!(
            wait(&node),
            WaitingOn::Automatic(GateWait {
                kind: GateKind::PrApproval,
                approvals_needed: Some(2),
                ..
            })
        ));
        node.gate_type = GateKind::PrChecks;
        assert!(matches!(
            wait(&node),
            WaitingOn::Automatic(GateWait {
                kind: GateKind::PrChecks,
                approvals_needed: None,
                ..
            })
        ));
        node.gate_type = GateKind::parse("slack_reaction");
        assert!(matches!(
            wait(&node),
            WaitingOn::Person(GateWait { kind: GateKind::Custom(name), .. }) if name == "slack_reaction"
        ));
    }

    #[test]
    fn timeout_returns_the_run_to_running_with_waiting_on_cleared() {
        use crate::status::WorkflowRunStatus;
        for on_timeout in [OnTimeout::Fail, OnTimeout::Continue] {
            let (mut state, cp, run_id) = make_state(VecSink::new());
            let mut node = gate_node(None, 0);
            node.on_timeout = on_timeout;
            let _ = execute_gate(&mut state, &node, 0);
            let run = cp.get_run(&run_id).unwrap().unwrap();
            assert_eq!(run.status, WorkflowRunStatus::Running);
            assert!(run.waiting_on.is_none());
        }
    }

    #[test]
    fn timeout_does_not_overwrite_a_cancelling_run() {
        use crate::status::WorkflowRunStatus;
        let (state, cp, run_id) = make_state(VecSink::new());
        assert_eq!(
            cp.update_run_status(
                &run_id,
                WorkflowRunStatus::Cancelling,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            crate::traits::persistence::RunStatusWrite::Applied
        );
        clear_run_waiting(&state, "approve", "test");
        let run = cp.get_run(&run_id).unwrap().unwrap();
        assert_eq!(run.status, WorkflowRunStatus::Cancelling);
    }

    #[test]
    fn dry_run_gate_leaves_run_status_alone() {
        use crate::status::WorkflowRunStatus;
        // A dry-run gate never sets `waiting`: a running run (as run_inner leaves it)
        // stays running.
        let (mut state, cp, run_id) = make_state(VecSink::new());
        assert_eq!(
            cp.update_run_status(
                &run_id,
                WorkflowRunStatus::Running,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            crate::traits::persistence::RunStatusWrite::Applied
        );
        state.exec_config.dry_run = true;
        execute_gate(&mut state, &gate_node(None, 0), 0).unwrap();
        let run = cp.get_run(&run_id).unwrap().unwrap();
        assert_eq!(run.status, WorkflowRunStatus::Running);
        assert!(run.waiting_on.is_none());
    }

    #[test]
    fn execute_gate_persists_gate_metadata_at_insert() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let mut opts = HashMap::new();
        opts.insert("b".to_string(), "Beta".to_string());
        opts.insert("a".to_string(), "Alpha".to_string());
        let node = gate_node(Some(GateOptions::Static(opts)), 0);
        // timeout_secs = 0 → the poll loop times out immediately; we only care about the row.
        let _ = execute_gate(&mut state, &node, 0);
        let steps = cp.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        let s = &steps[0];
        assert_eq!(s.gate_type.as_deref(), Some("human_approval"));
        assert_eq!(s.gate_prompt.as_deref(), Some("ship it?"));
        assert_eq!(s.gate_timeout.as_deref(), Some("0s"));
        assert_eq!(
            s.gate_options.as_deref(),
            Some(r#"[{"label":"Alpha","value":"a"},{"label":"Beta","value":"b"}]"#)
        );
    }

    fn gate_row_prompt(
        state: &mut ExecutionState,
        cp: &CountingPersistence,
        run_id: &str,
        prompt: &str,
    ) -> Option<String> {
        let mut node = gate_node(None, 0);
        node.prompt = Some(prompt.into());
        let _ = execute_gate(state, &node, 0);
        cp.get_steps(run_id).unwrap()[0].gate_prompt.clone()
    }

    #[test]
    fn gate_prompt_substitutes_workflow_variables() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        state
            .inputs
            .insert("plan_path".into(), "/abs/.git/worktrees/x/PLAN.md".into());
        let got = gate_row_prompt(&mut state, &cp, &run_id, "Review PLAN.md at {{plan_path}}");
        assert_eq!(
            got.as_deref(),
            Some("Review PLAN.md at /abs/.git/worktrees/x/PLAN.md")
        );
    }

    #[test]
    fn gate_prompt_substitutes_flow_output_extras() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        state.contexts.push(crate::types::ContextEntry {
            step: "show-plan".into(),
            iteration: 0,
            context: String::new(),
            markers: vec![],
            structured_output: Some(r#"{"plan_path":"/p/PLAN.md"}"#.into()),
            output_file: None,
        });
        let got = gate_row_prompt(&mut state, &cp, &run_id, "at {{plan_path}}");
        assert_eq!(got.as_deref(), Some("at /p/PLAN.md"));
    }

    #[test]
    fn gate_prompt_keeps_unknown_placeholder_literal() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let got = gate_row_prompt(&mut state, &cp, &run_id, "see {{nope}}");
        assert_eq!(got.as_deref(), Some("see {{nope}}"));
    }

    #[test]
    fn unresolvable_step_ref_fails_before_any_row_or_event() {
        let cases: [(&str, Option<&str>); 5] = [
            ("nodot", None),
            ("missing.field", None),
            ("prev.field", None), // no structured_output
            ("prev.field", Some("not json")),
            ("prev.field", Some(r#"{"field": "scalar"}"#)),
        ];
        for (dotted, structured) in cases {
            let sink = VecSink::new();
            let (mut state, cp, run_id) = make_state(Arc::clone(&sink));
            if dotted.starts_with("prev") {
                state.step_results.insert(
                    "prev".into(),
                    StepResult {
                        step_name: "prev".into(),
                        structured_output: structured.map(String::from),
                        ..StepResult::default()
                    },
                );
            }
            let node = gate_node(step_ref(dotted), 0);
            let err = execute_gate(&mut state, &node, 0);
            assert!(err.is_err(), "{dotted} / {structured:?} should fail");
            assert!(cp.get_steps(&run_id).unwrap().is_empty());
            assert!(!sink
                .collected()
                .iter()
                .any(|e| matches!(e.event, EngineEvent::GateWaiting { .. })));
        }
    }

    #[test]
    fn step_ref_options_are_resolved_and_sorted() {
        let (mut state, _cp, _id) = make_state(VecSink::new());
        with_structured(&mut state, r#"{"field": {"z": "Zed", "a": "Alpha"}}"#);
        let opts = resolve_gate_options(&state, &gate_node(step_ref("prev.field"), 0)).unwrap();
        let got: Vec<(&str, &str)> = opts
            .iter()
            .map(|o| (o.value.as_str(), o.label.as_str()))
            .collect();
        assert_eq!(got, vec![("a", "Alpha"), ("z", "Zed")]);
    }

    #[test]
    fn step_ref_non_string_option_value_is_an_error() {
        let (mut state, _cp, _id) = make_state(VecSink::new());
        with_structured(&mut state, r#"{"field": {"a": "Alpha", "bad": 3}}"#);
        let err = resolve_gate_options(&state, &gate_node(step_ref("prev.field"), 0)).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("'bad'") && msg.contains("not a string"),
            "{msg}"
        );
    }

    // ---- resolver polling (#132) ----

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;

    use crate::cancellation_reason::CancellationReason;
    use crate::engine_error::EngineError;
    use crate::traits::gate_resolver::GateResolverRegistry;
    use crate::traits::run_context::RunContext;

    type SeenParams = (
        String,
        Option<String>,
        u32,
        Option<u64>,
        Option<String>,
        HashMap<String, String>,
    );
    type Seen = Arc<Mutex<Vec<SeenParams>>>;

    /// Resolver whose `poll` runs `on_poll(call_number, params)` and captures each call's params.
    type OnPoll = Box<dyn Fn(usize, &GateParams) -> GatePoll + Send + Sync>;

    struct HookResolver {
        kind: GateKind,
        polls: Arc<AtomicUsize>,
        seen: Arc<Mutex<Vec<SeenParams>>>,
        on_poll: OnPoll,
    }

    impl GateResolver for HookResolver {
        fn gate_kind(&self) -> GateKind {
            self.kind.clone()
        }
        fn poll(
            &self,
            _run_id: &str,
            params: &GateParams,
            _ctx: &dyn RunContext,
        ) -> std::result::Result<GatePoll, EngineError> {
            let n = self.polls.fetch_add(1, Ordering::SeqCst) + 1;
            self.seen.lock().unwrap().push((
                params.step_id.clone(),
                params.prompt.clone(),
                params.min_approvals,
                params.timeout_secs,
                params.as_identity.clone(),
                params.options.clone(),
            ));
            Ok((self.on_poll)(n, params))
        }
    }

    fn install_resolver(
        state: &mut ExecutionState,
        on_poll: impl Fn(usize, &GateParams) -> GatePoll + Send + Sync + 'static,
    ) -> (Arc<AtomicUsize>, Seen) {
        install_resolver_for(state, GateKind::PrChecks, on_poll)
    }

    /// [`install_resolver`] for a gate kind other than `pr_checks`.
    fn install_resolver_for(
        state: &mut ExecutionState,
        kind: GateKind,
        on_poll: impl Fn(usize, &GateParams) -> GatePoll + Send + Sync + 'static,
    ) -> (Arc<AtomicUsize>, Seen) {
        let polls = Arc::new(AtomicUsize::new(0));
        let seen: Seen = Arc::default();
        let mut registry = GateResolverRegistry::new();
        registry.register(HookResolver {
            kind,
            polls: Arc::clone(&polls),
            seen: Arc::clone(&seen),
            on_poll: Box::new(on_poll),
        });
        state.gate_resolvers = Arc::new(registry);
        state.exec_config.poll_interval = Duration::from_millis(1);
        (polls, seen)
    }

    fn pr_checks_node() -> GateNode {
        GateNode {
            gate_type: "pr_checks".into(),
            ..gate_node(None, 30)
        }
    }

    fn gate_step(cp: &CountingPersistence, run_id: &str) -> crate::types::WorkflowRunStep {
        cp.get_steps(run_id)
            .unwrap()
            .into_iter()
            .find(|s| s.step_name == "approve")
            .unwrap()
    }

    /// Runs a `pr_checks` gate with `prompt` and returns (stored row prompt, prompt the
    /// resolver received).
    fn resolver_and_row_prompt(
        state: &mut ExecutionState,
        cp: &CountingPersistence,
        run_id: &str,
        prompt: Option<&str>,
    ) -> (Option<String>, Option<String>) {
        let (_polls, seen) = install_resolver(state, |_, _| GatePoll::Approved(None));
        let mut node = pr_checks_node();
        node.prompt = prompt.map(String::from);
        execute_gate(state, &node, 0).expect("resolver approves");
        let received = seen.lock().unwrap()[0].1.clone();
        (gate_step(cp, run_id).gate_prompt, received)
    }

    #[test]
    fn resolver_receives_rendered_gate_prompt() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        state
            .inputs
            .insert("plan_path".into(), "/abs/PLAN.md".into());
        let (row, received) =
            resolver_and_row_prompt(&mut state, &cp, &run_id, Some("Review {{plan_path}}"));
        assert_eq!(row.as_deref(), Some("Review /abs/PLAN.md"));
        assert_eq!(received.as_deref(), Some("Review /abs/PLAN.md"));
    }

    #[test]
    fn gate_prompt_without_placeholders_is_unchanged() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let (row, received) =
            resolver_and_row_prompt(&mut state, &cp, &run_id, Some("ship it? (y/n)"));
        assert_eq!(row.as_deref(), Some("ship it? (y/n)"));
        assert_eq!(received.as_deref(), Some("ship it? (y/n)"));
    }

    #[test]
    fn gate_without_prompt_stays_none() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let (row, received) = resolver_and_row_prompt(&mut state, &cp, &run_id, None);
        assert_eq!(row, None);
        assert_eq!(received, None);
    }

    #[test]
    fn manual_decision_wins_over_resolver_decision() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let cp2 = Arc::clone(&cp);
        let rid = run_id.clone();
        // The resolver's poll lets "alice" approve, then reports Rejected.
        let (polls, _seen) = install_resolver(&mut state, move |_, params| {
            assert_eq!(
                cp2.approve_gate(
                    &rid,
                    &params.step_id,
                    "alice",
                    None,
                    None,
                    chrono::Utc::now()
                )
                .unwrap(),
                GateAnswer::Recorded
            );
            GatePoll::Rejected("checks failed".into())
        });
        execute_gate(&mut state, &pr_checks_node(), 0).expect("manual approval wins");
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        let step = gate_step(&cp, &run_id);
        assert_eq!(step.gate_approved_by.as_deref(), Some("alice"));
        assert_eq!(step.status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn a_manual_rejection_of_a_resolver_gate_fails_it() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let cp2 = Arc::clone(&cp);
        let rid = run_id.clone();
        // At its first poll, "alice" rejects the gate while the resolver still waits.
        let (polls, _seen) = install_resolver(&mut state, move |n, params| {
            if n == 1 {
                assert_eq!(
                    cp2.reject_gate(
                        &rid,
                        &params.step_id,
                        "alice",
                        Some("flaky check"),
                        chrono::Utc::now()
                    )
                    .unwrap(),
                    GateAnswer::Recorded
                );
            }
            GatePoll::Pending
        });
        let err = execute_gate(&mut state, &pr_checks_node(), 0).unwrap_err();
        assert!(err.to_string().contains("flaky check"), "{err}");
        assert!(polls.load(Ordering::SeqCst) >= 1);
        let step = gate_step(&cp, &run_id);
        assert_eq!(step.gate_approved_by.as_deref(), Some("alice"));
        assert_eq!(step.status, WorkflowStepStatus::Failed);
    }

    #[test]
    fn a_decision_on_a_cancelled_run_cancels_the_gate() {
        let (mut state, cp, _run_id) = make_state(VecSink::new());
        cp.set_cancelled(true);
        let (_polls, _seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
        let err = execute_gate(&mut state, &pr_checks_node(), 0).unwrap_err();
        assert!(matches!(err, EngineError::Cancelled(_)), "{err}");
    }

    #[test]
    fn resolver_decision_not_recorded_when_the_step_is_not_waiting() {
        let node = pr_checks_node();
        assert!(resolver_decision_recorded(
            &node,
            Ok(GateAnswer::Recorded),
            "approval"
        ));
        assert!(!resolver_decision_recorded(
            &node,
            Ok(GateAnswer::NotWaiting {
                status: WorkflowStepStatus::Completed
            }),
            "approval"
        ));
        assert!(!resolver_decision_recorded(
            &node,
            Err(EngineError::Persistence("x".into())),
            "rejection"
        ));
        assert!(!resolver_decision_recorded(
            &node,
            Ok(GateAnswer::OtherRun),
            "approval"
        ));
        assert!(!resolver_decision_recorded(
            &node,
            Ok(GateAnswer::NoGate),
            "approval"
        ));
    }

    #[test]
    fn a_resumed_gate_reuses_its_waiting_row() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let (_polls, _seen) = install_resolver(&mut state, |_, _| GatePoll::Pending);
        let mut node = pr_checks_node();
        node.timeout_secs = Some(0);
        node.on_timeout = OnTimeout::Continue;
        // The first engine's gate leaves a waiting row (written directly here).
        let first = super::super::insert_step_with_status(
            &state,
            super::super::StepSpec {
                step_name: "approve",
                role: "gate",
                pos: 0,
                iteration: 0,
                retry_count: None,
                status: WorkflowStepStatus::Waiting,
                result_text: None,
                gate: Some(GateStepInfo {
                    gate_type: "pr_checks".into(),
                    prompt: None,
                    timeout_secs: Some(0),
                    options: vec![],
                }),
            },
        )
        .unwrap();
        state.resume_ctx = Some(crate::engine::ResumeContext::from_steps(
            cp.get_steps(&run_id).unwrap(),
        ));
        execute_gate(&mut state, &node, 0).unwrap();
        let steps = cp.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1, "the resumed gate must not insert a row");
        assert_eq!(steps[0].id, first);
        assert_eq!(steps[0].status, WorkflowStepStatus::TimedOut);
    }

    #[test]
    fn failed_approval_write_keeps_waiting_then_releases() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        cp.fail_next_gate_writes(1);
        let (polls, _seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
        execute_gate(&mut state, &pr_checks_node(), 0).expect("second poll releases");
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        assert_eq!(
            gate_step(&cp, &run_id).gate_approved_by.as_deref(),
            Some("gate_resolver:pr_checks")
        );
    }

    #[test]
    fn failed_rejection_write_keeps_waiting_then_rejects() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        cp.fail_next_gate_writes(1);
        let (polls, _seen) = install_resolver(&mut state, |_, _| {
            GatePoll::Rejected("checks failed".into())
        });
        let err = execute_gate(&mut state, &pr_checks_node(), 0).unwrap_err();
        assert!(err.to_string().contains("checks failed"), "{err}");
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        assert_eq!(
            gate_step(&cp, &run_id).gate_approved_by.as_deref(),
            Some("gate_resolver:pr_checks")
        );
    }

    #[test]
    fn unreadable_approval_state_blocks_resolver_decision() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        cp.set_gate_reads_failing(true);
        let (polls, _seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
        let node = GateNode {
            timeout_secs: Some(1),
            ..pr_checks_node()
        };
        // The resolver keeps approving, but the manual-decision re-check cannot read, so
        // nothing is recorded and the gate times out.
        assert!(execute_gate(&mut state, &node, 0).is_err());
        assert!(polls.load(Ordering::SeqCst) >= 1);
        cp.set_gate_reads_failing(false);
        assert_eq!(gate_step(&cp, &run_id).gate_approved_by, None);
    }

    #[test]
    fn resolver_receives_gate_params() {
        // Node-level as_identity wins; options come from the resolved map.
        let (mut state, _cp, run_id) = make_state(VecSink::new());
        state.default_as_identity = Some("state-bot".into());
        with_structured(&mut state, r#"{"field": {"a": "Alpha", "b": "Beta"}}"#);
        let (_polls, seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
        let node = GateNode {
            as_identity: Some("node-bot".into()),
            min_approvals: 2,
            options: step_ref("prev.field"),
            ..pr_checks_node()
        };
        execute_gate(&mut state, &node, 0).unwrap();
        let step_id = _cp_step_id(&state, &run_id);
        let got = seen.lock().unwrap()[0].clone();
        assert_eq!(got.0, step_id);
        assert_eq!(got.1.as_deref(), Some("ship it?"));
        assert_eq!(got.2, 2);
        assert_eq!(got.3, Some(30));
        assert_eq!(got.4.as_deref(), Some("node-bot"));
        assert_eq!(got.5.get("a").map(String::as_str), Some("Alpha"));
        assert_eq!(got.5.get("b").map(String::as_str), Some("Beta"));

        // No node-level identity: falls back to the state default.
        let (mut state, _cp, _run_id) = make_state(VecSink::new());
        state.default_as_identity = Some("state-bot".into());
        let (_polls, seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
        execute_gate(&mut state, &pr_checks_node(), 0).unwrap();
        assert_eq!(seen.lock().unwrap()[0].4.as_deref(), Some("state-bot"));
    }

    // ---- timeout = none (#263) ----

    const HOUR: Duration = Duration::from_secs(3600);

    /// A human gate of `kind` with no time limit (`timeout = none`).
    fn no_limit_node(kind: GateKind) -> GateNode {
        GateNode {
            gate_type: kind,
            timeout_secs: None,
            ..gate_node(None, 0)
        }
    }

    /// Installs a resolver for `kind` that moves the gate clock forward an hour on each
    /// poll and returns `Pending` for the first `pending_polls`, then `decision`.
    fn resolver_deciding_after(
        state: &mut ExecutionState,
        kind: GateKind,
        pending_polls: usize,
        decision: GatePoll,
    ) -> Arc<AtomicUsize> {
        let decision = Mutex::new(Some(decision));
        let (polls, _seen) = install_resolver_for(state, kind, move |n, _| {
            advance_gate_clock(HOUR);
            if n <= pending_polls {
                GatePoll::Pending
            } else {
                decision.lock().unwrap().take().unwrap_or(GatePoll::Pending)
            }
        });
        polls
    }

    #[test]
    fn a_gate_with_no_limit_waits_past_24_hours_then_approves() {
        for kind in [GateKind::HumanApproval, GateKind::HumanReview] {
            let (mut state, cp, run_id) = make_state(VecSink::new());
            let polls =
                resolver_deciding_after(&mut state, kind.clone(), 30, GatePoll::Approved(None));
            execute_gate(&mut state, &no_limit_node(kind.clone()), 0)
                .unwrap_or_else(|e| panic!("{kind}: {e}"));
            assert_eq!(polls.load(Ordering::SeqCst), 31, "{kind}");
            let step = gate_step(&cp, &run_id);
            assert_eq!(step.status, WorkflowStepStatus::Completed, "{kind}");
            assert_eq!(step.gate_timeout, None, "{kind}");
        }
    }

    #[test]
    fn a_gate_with_no_limit_waits_past_24_hours_then_rejects() {
        for kind in [GateKind::HumanApproval, GateKind::HumanReview] {
            let (mut state, cp, run_id) = make_state(VecSink::new());
            let polls = resolver_deciding_after(
                &mut state,
                kind.clone(),
                30,
                GatePoll::Rejected("not this time".into()),
            );
            let err = execute_gate(&mut state, &no_limit_node(kind.clone()), 0).unwrap_err();
            assert!(err.to_string().contains("not this time"), "{kind}: {err}");
            assert_eq!(polls.load(Ordering::SeqCst), 31, "{kind}");
            let step = gate_step(&cp, &run_id);
            assert_ne!(step.status, WorkflowStepStatus::TimedOut, "{kind}");
            assert_eq!(step.status, WorkflowStepStatus::Failed, "{kind}");
        }
    }

    #[test]
    fn a_manual_decision_ends_a_wait_with_no_limit() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let cp2 = Arc::clone(&cp);
        let rid = run_id.clone();
        let (_polls, _seen) =
            install_resolver_for(&mut state, GateKind::HumanApproval, move |n, params| {
                advance_gate_clock(HOUR);
                if n == 25 {
                    assert_eq!(
                        cp2.approve_gate(
                            &rid,
                            &params.step_id,
                            "alice",
                            None,
                            None,
                            chrono::Utc::now()
                        )
                        .unwrap(),
                        GateAnswer::Recorded
                    );
                }
                GatePoll::Pending
            });
        execute_gate(&mut state, &no_limit_node(GateKind::HumanApproval), 0).unwrap();
        let step = gate_step(&cp, &run_id);
        assert_eq!(step.gate_approved_by.as_deref(), Some("alice"));
        assert_eq!(step.status, WorkflowStepStatus::Completed);
    }

    #[test]
    fn the_default_24_hour_limit_still_times_out() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let polls = resolver_deciding_after(
            &mut state,
            GateKind::HumanApproval,
            usize::MAX,
            GatePoll::Pending,
        );
        let mut node = no_limit_node(GateKind::HumanApproval);
        node.timeout_secs = Some(86_400);
        node.on_timeout = OnTimeout::Continue;
        execute_gate(&mut state, &node, 0).unwrap();
        let n = polls.load(Ordering::SeqCst);
        assert!(n >= 24, "timed out after only {n} fake hours");
        assert!(n <= 26, "kept waiting for {n} fake hours");
        let step = gate_step(&cp, &run_id);
        assert_eq!(step.status, WorkflowStepStatus::TimedOut);
        assert_eq!(step.gate_timeout.as_deref(), Some("86400s"));
    }

    fn cancelled_no_limit_wait(reason: CancellationReason) {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let token = state.cancellation.clone();
        let (_polls, _seen) =
            install_resolver_for(&mut state, GateKind::HumanReview, move |n, _| {
                advance_gate_clock(HOUR);
                if n == 30 {
                    token.cancel(reason.clone());
                }
                GatePoll::Pending
            });
        let err = execute_gate(&mut state, &no_limit_node(GateKind::HumanReview), 0).unwrap_err();
        assert!(matches!(err, EngineError::Cancelled(_)), "{err}");
        assert_ne!(gate_step(&cp, &run_id).status, WorkflowStepStatus::TimedOut);
    }

    #[test]
    fn cancelling_the_run_ends_a_wait_with_no_limit() {
        cancelled_no_limit_wait(CancellationReason::UserRequested(None));
    }

    #[test]
    fn losing_the_lease_ends_a_wait_with_no_limit() {
        cancelled_no_limit_wait(CancellationReason::LeaseLost);
    }

    /// A state whose host gave it a shutdown flag and whose resolver for `kind` never
    /// decides, with a poll interval far longer than the test may take.
    fn slow_poll_with_shutdown_flag(
        kind: GateKind,
    ) -> (ExecutionState, Arc<AtomicBool>, Arc<AtomicUsize>) {
        let (mut state, _cp, _run_id) = make_state(VecSink::new());
        let (polls, _seen) = install_resolver_for(&mut state, kind, |_, _| GatePoll::Pending);
        state.exec_config.poll_interval = Duration::from_secs(30);
        let flag = Arc::new(AtomicBool::new(false));
        state.exec_config.shutdown = Some(Arc::clone(&flag));
        (state, flag, polls)
    }

    #[test]
    fn the_shutdown_flag_ends_a_gates_wait() {
        for kind in [GateKind::HumanReview, GateKind::PrChecks] {
            let (mut state, flag, polls) = slow_poll_with_shutdown_flag(kind.clone());
            let host = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                flag.store(true, Ordering::SeqCst);
            });
            let node = GateNode {
                gate_type: kind.clone(),
                ..gate_node(None, 30)
            };
            let started = Instant::now();
            let err = execute_gate(&mut state, &node, 0).unwrap_err();
            host.join().unwrap();
            assert!(started.elapsed() < Duration::from_secs(10), "{kind}");
            assert!(
                matches!(
                    err,
                    EngineError::Cancelled(CancellationReason::EngineShutdown)
                ),
                "{kind}: {err}"
            );
            assert_eq!(polls.load(Ordering::SeqCst), 1, "{kind}");
        }
    }

    #[test]
    fn a_shutdown_flag_set_before_the_gate_ends_it_without_polling() {
        let (mut state, flag, polls) = slow_poll_with_shutdown_flag(GateKind::PrChecks);
        flag.store(true, Ordering::SeqCst);
        let err = execute_gate(&mut state, &pr_checks_node(), 0).unwrap_err();
        assert!(
            matches!(
                err,
                EngineError::Cancelled(CancellationReason::EngineShutdown)
            ),
            "{err}"
        );
        assert_eq!(polls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_resumed_gate_with_no_limit_still_has_no_limit() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let polls = resolver_deciding_after(
            &mut state,
            GateKind::HumanApproval,
            30,
            GatePoll::Approved(None),
        );
        let node = no_limit_node(GateKind::HumanApproval);
        // The first engine's gate leaves a waiting row with no limit (written directly here).
        let first = super::super::insert_step_with_status(
            &state,
            super::super::StepSpec {
                step_name: "approve",
                role: "gate",
                pos: 0,
                iteration: 0,
                retry_count: None,
                status: WorkflowStepStatus::Waiting,
                result_text: None,
                gate: Some(GateStepInfo {
                    gate_type: GateKind::HumanApproval,
                    prompt: Some("ship it?".into()),
                    timeout_secs: None,
                    options: vec![],
                }),
            },
        )
        .unwrap();
        state.resume_ctx = Some(crate::engine::ResumeContext::from_steps(
            cp.get_steps(&run_id).unwrap(),
        ));
        execute_gate(&mut state, &node, 0).unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 31);
        let steps = cp.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1, "the resumed gate must not insert a row");
        assert_eq!(steps[0].id, first);
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert_eq!(steps[0].gate_timeout, None);
    }

    // ---- time limit of a resumed gate (#334) ----

    /// Seeds the waiting row an earlier engine left at `node` `ago` before now, and builds
    /// the resume context from it. Returns the row's id.
    fn seed_waiting_row(
        state: &mut ExecutionState,
        cp: &CountingPersistence,
        run_id: &str,
        node: &GateNode,
        ago: Duration,
    ) -> String {
        let began = chrono::Utc::now() - chrono::Duration::from_std(ago).unwrap();
        let generation = state.expect_lease_generation();
        let id = cp
            .insert_step(
                NewStep {
                    generation,
                    workflow_run_id: run_id.to_string(),
                    step_name: node.name.clone(),
                    role: "gate".to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: None,
                    gate: Some(GateStepInfo {
                        gate_type: node.gate_type.clone(),
                        prompt: node.prompt.clone(),
                        timeout_secs: node.timeout_secs,
                        options: vec![],
                    }),
                    script: None,
                },
                began,
            )
            .unwrap();
        cp.update_step(
            &id,
            StepUpdate {
                generation,
                status: WorkflowStepStatus::Waiting,
                child_run_id: None,
                result_text: None,
                context_out: None,
                markers_out: None,
                retry_count: None,
                structured_output: None,
                step_error: None,
                output_file: None,
                failure_cause: None,
            },
            began,
        )
        .unwrap();
        state.resume_ctx = Some(crate::engine::ResumeContext::from_steps(
            cp.get_steps(run_id).unwrap(),
        ));
        id
    }

    #[test]
    fn a_gate_resumed_after_part_of_its_limit_times_out_when_the_rest_has_passed() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        // Each poll moves the gate clock forward an hour.
        let polls = resolver_deciding_after(
            &mut state,
            GateKind::HumanApproval,
            usize::MAX,
            GatePoll::Pending,
        );
        let mut node = gate_node(None, 72 * 3600);
        node.on_timeout = OnTimeout::Continue;
        let id = seed_waiting_row(&mut state, &cp, &run_id, &node, 62 * HOUR);
        execute_gate(&mut state, &node, 0).unwrap();
        let n = polls.load(Ordering::SeqCst);
        assert!(
            (9..=11).contains(&n),
            "10 hours were left; waited {n} fake hours"
        );
        let steps = cp.get_steps(&run_id).unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].id, id);
        assert_eq!(steps[0].status, WorkflowStepStatus::TimedOut);
    }

    #[test]
    fn a_gate_resumed_after_its_limit_times_out_without_polling() {
        for (on_timeout, status) in [
            (OnTimeout::Fail, WorkflowStepStatus::Failed),
            (OnTimeout::Continue, WorkflowStepStatus::TimedOut),
        ] {
            let (mut state, cp, run_id) = make_state(VecSink::new());
            let (polls, _seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
            let mut node = pr_checks_node();
            node.on_timeout = on_timeout;
            seed_waiting_row(&mut state, &cp, &run_id, &node, HOUR);
            let result = execute_gate(&mut state, &node, 0);
            if status == WorkflowStepStatus::Failed {
                let err = result.unwrap_err().to_string();
                assert!(err.contains("timed out"), "{err}");
            } else {
                result.unwrap();
            }
            assert_eq!(polls.load(Ordering::SeqCst), 0);
            let step = gate_step(&cp, &run_id);
            assert_eq!(step.status, status);
            assert_eq!(step.gate_approved_by, None);
        }
    }

    /// The decision lands after the resume read the steps, before the gate's first check.
    #[test]
    fn a_recorded_decision_wins_over_a_limit_that_passed_before_the_resume() {
        let node = pr_checks_node();

        let (mut state, cp, run_id) = make_state(VecSink::new());
        let id = seed_waiting_row(&mut state, &cp, &run_id, &node, HOUR);
        assert_eq!(
            cp.approve_gate(&run_id, &id, "alice", None, None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        execute_gate(&mut state, &node, 0).expect("the approval is used");
        assert_eq!(
            gate_step(&cp, &run_id).status,
            WorkflowStepStatus::Completed
        );

        let (mut state, cp, run_id) = make_state(VecSink::new());
        let id = seed_waiting_row(&mut state, &cp, &run_id, &node, HOUR);
        assert_eq!(
            cp.reject_gate(&run_id, &id, "alice", Some("not yet"), chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        let err = execute_gate(&mut state, &node, 0).unwrap_err().to_string();
        assert!(err.contains("not yet"), "{err}");
    }

    #[test]
    fn a_failed_read_on_an_expired_gate_does_not_hide_a_recorded_rejection() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let mut node = pr_checks_node();
        node.on_timeout = OnTimeout::Continue;
        let id = seed_waiting_row(&mut state, &cp, &run_id, &node, HOUR);
        assert_eq!(
            cp.reject_gate(&run_id, &id, "alice", Some("not yet"), chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        cp.fail_next_gate_reads(1);
        let err = execute_gate(&mut state, &node, 0).unwrap_err().to_string();
        assert!(err.contains("not yet"), "{err}");
        assert_eq!(gate_step(&cp, &run_id).status, WorkflowStepStatus::Failed);
    }

    #[test]
    fn an_expired_gate_that_cannot_be_read_fails_without_applying_on_timeout() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let (polls, _seen) = install_resolver(&mut state, |_, _| GatePoll::Approved(None));
        let mut node = pr_checks_node();
        node.on_timeout = OnTimeout::Continue;
        seed_waiting_row(&mut state, &cp, &run_id, &node, HOUR);
        cp.set_gate_reads_failing(true);
        let err = execute_gate(&mut state, &node, 0).unwrap_err().to_string();
        assert!(err.contains("injected gate read failure"), "{err}");
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert_eq!(gate_step(&cp, &run_id).status, WorkflowStepStatus::Waiting);
    }

    #[test]
    fn an_unusable_started_at_counts_the_limit_from_now() {
        let waited = |started_at: Option<&str>| waited_before_resume("approve", started_at);
        assert_eq!(waited(None), Duration::ZERO);
        assert_eq!(waited(Some("yesterday")), Duration::ZERO);
        let future = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        assert_eq!(waited(Some(&future)), Duration::ZERO);

        let past = chrono::Utc::now() - chrono::Duration::hours(1);
        for stored in [
            past.to_rfc3339(),
            past.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        ] {
            let w = waited(Some(&stored));
            assert!(w >= HOUR && w < 2 * HOUR, "{stored}: {w:?}");
        }
    }

    #[test]
    fn an_old_waiting_row_with_no_limit_keeps_waiting() {
        let (mut state, cp, run_id) = make_state(VecSink::new());
        let polls = resolver_deciding_after(
            &mut state,
            GateKind::HumanApproval,
            3,
            GatePoll::Approved(None),
        );
        let node = no_limit_node(GateKind::HumanApproval);
        seed_waiting_row(&mut state, &cp, &run_id, &node, 1000 * HOUR);
        execute_gate(&mut state, &node, 0).unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 4);
        assert_eq!(
            gate_step(&cp, &run_id).status,
            WorkflowStepStatus::Completed
        );
    }

    /// The node of a gate with no limit survives the definition snapshot a resume reads.
    #[test]
    fn a_gate_with_no_limit_survives_a_definition_snapshot() {
        let node = no_limit_node(GateKind::HumanReview);
        let json = serde_json::to_string(&node).unwrap();
        let back: GateNode = serde_json::from_str(&json).unwrap();
        assert_eq!(back.timeout_secs, None);
    }

    #[test]
    fn resolver_receives_no_limit_as_none() {
        let (mut state, _cp, _run_id) = make_state(VecSink::new());
        let (_polls, seen) = install_resolver_for(&mut state, GateKind::HumanApproval, |_, _| {
            GatePoll::Approved(None)
        });
        execute_gate(&mut state, &no_limit_node(GateKind::HumanApproval), 0).unwrap();
        assert_eq!(seen.lock().unwrap()[0].3, None);
    }

    fn _cp_step_id(state: &ExecutionState, run_id: &str) -> String {
        state
            .persistence
            .get_steps(run_id)
            .unwrap()
            .into_iter()
            .find(|s| s.step_name == "approve")
            .unwrap()
            .id
    }
}
