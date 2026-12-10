use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use crate::dsl::{
    GateNode, GateOptions, OnFailAction, OnReject, OnTimeout, GATE_REJECTED_MARKER,
    QUALITY_GATE_TYPE,
};
use crate::engine::{emit_event, ExecutionState};
use crate::engine_error::{EngineError, Result};
use crate::events::EngineEvent;
use crate::status::WorkflowStepStatus;
use crate::traits::gate_resolver::{GateParams, GatePoll, GateResolver};
use crate::traits::persistence::{GateApprovalState, GateOption, GateStepInfo, StepUpdate};
use crate::types::BlockedOn;

/// Map a gate to the `blocked_on` value recorded while its run waits.
fn blocked_on_for(node: &GateNode, prompt: Option<String>, options: &[GateOption]) -> BlockedOn {
    let gate_name = node.name.clone();
    let options: Vec<String> = options.iter().map(|o| o.value.clone()).collect();
    match node.gate_type.as_str() {
        "human_approval" => BlockedOn::HumanApproval {
            gate_name,
            prompt,
            options,
        },
        "human_review" => BlockedOn::HumanReview {
            gate_name,
            prompt,
            options,
        },
        "pr_approval" => BlockedOn::PrApproval {
            gate_name,
            approvals_needed: node.min_approvals,
        },
        "pr_checks" => BlockedOn::PrChecks { gate_name },
        other => BlockedOn::Gate {
            gate_name,
            gate_type: other.to_string(),
            prompt,
            options,
        },
    }
}

/// Return a waiting run to `Running` and clear `blocked_on`. Leaves a `cancelling` or
/// terminal status alone.
fn clear_run_waiting(state: &ExecutionState, gate_name: &str, context: &str) {
    if let Err(e) = state.persistence.clear_run_waiting(&state.workflow_run_id) {
        tracing::warn!("Gate '{gate_name}': failed to clear run waiting status {context}: {e}");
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

fn finish_approved(
    state: &mut ExecutionState,
    node: &GateNode,
    feedback: Option<String>,
    selections: Option<Vec<String>>,
) -> Result<()> {
    tracing::info!("Gate '{}' approved", node.name);
    record_gate_feedback(state, &node.name, gate_feedback_value(feedback, selections));
    record_gate_outcome(state, node, "gate approved", false);
    clear_run_waiting(state, &node.name, "after approval");
    emit_event(
        state,
        EngineEvent::GateResolved {
            gate_name: node.name.clone(),
            approved: true,
        },
    );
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
    record_gate_feedback(state, &node.name, feedback.clone());
    clear_run_waiting(state, &node.name, "after rejection");
    emit_event(
        state,
        EngineEvent::GateResolved {
            gate_name: node.name.clone(),
            approved: false,
        },
    );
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
    let markers = vec![GATE_REJECTED_MARKER.to_string()];
    let result_text = "gate rejected (continuing)".to_string();
    state.persistence.update_step(
        step_id,
        StepUpdate {
            generation: state.expect_lease_generation(),
            status: WorkflowStepStatus::Completed,
            child_run_id: None,
            result_text: Some(result_text.clone()),
            context_out: None,
            markers_out: Some(
                serde_json::to_string(&markers).expect("Vec<String> serialization is infallible"),
            ),
            retry_count: None,
            structured_output: None,
            step_error: None,
            output_file: None,
        },
    )?;
    record_gate_feedback(state, &node.name, feedback);
    record_gate_outcome(state, node, &result_text, true);
    clear_run_waiting(state, &node.name, "after rejection (continue)");
    emit_event(
        state,
        EngineEvent::GateResolved {
            gate_name: node.name.clone(),
            approved: false,
        },
    );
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
    let actor = format!("{GATE_RESOLVER_ACTOR_PREFIX}:{}", node.gate_type);
    match poll {
        GatePoll::Approved(feedback) => {
            let recorded =
                state
                    .persistence
                    .approve_gate(step_id, &actor, feedback.as_deref(), None);
            if let Err(e) = recorded {
                tracing::warn!("Gate '{}': failed to record approval: {e}", node.name);
                return None;
            }
            Some(GateApprovalState::Approved {
                feedback,
                selections: None,
            })
        }
        GatePoll::Rejected(reason) => {
            let recorded = state
                .persistence
                .reject_gate(step_id, &actor, Some(&reason));
            if let Err(e) = recorded {
                tracing::warn!("Gate '{}': failed to record rejection: {e}", node.name);
                return None;
            }
            Some(GateApprovalState::Rejected {
                feedback: Some(reason),
            })
        }
        GatePoll::Pending => None,
    }
}

/// Execute a gate node, blocking until it is approved, rejected, cancelled or timed out.
///
/// While waiting, the registered `GateResolver` is polled synchronously on this thread.
/// `timeout_secs` and run cancellation are checked only between polls, so a resolver call
/// that blocks overshoots both by however long it runs. The engine does not bound the call;
/// resolvers must bound their own I/O (see `GateResolver::poll`).
///
/// The gate prompt is rendered with the run's workflow variables when the gate starts. The
/// rendered text is stored and passed to the resolver; an unknown `{{name}}` stays literal.
pub fn execute_gate(state: &mut ExecutionState, node: &GateNode, iteration: u32) -> Result<()> {
    let pos = state.position;
    state.position += 1;

    // Skip completed gates on resume — restore feedback for downstream steps
    if super::skip_if_already_completed_with(state, &node.name, iteration, &node.name, |s, row| {
        crate::engine::restore_step_row(s, row, &node.name, iteration);
        // `restore_step_row` records rows that carry a gate_type. Dry-run gate rows carry
        // none, so record those here, once; quality-gate rows never set gate feedback.
        if row.gate_type.is_none() && node.gate_type != QUALITY_GATE_TYPE {
            record_gate_feedback(s, &node.name, gate_feedback_from_row(row));
        }
        Ok(())
    })? {
        return Ok(());
    }

    // Quality gates evaluate immediately — no blocking/waiting.
    if node.gate_type == QUALITY_GATE_TYPE {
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
    let blocked_on = blocked_on_for(node, prompt.clone(), &options);
    let gate_info = GateStepInfo {
        gate_type: node.gate_type.clone(),
        prompt: prompt.clone(),
        timeout_secs: node.timeout_secs,
        options,
    };

    // Insert step (with gate metadata) and mark as waiting
    let step_id = super::insert_step_with_status(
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
    )?;

    // Report the wait on the run before the event, so a host reacting to the event already
    // sees `Waiting`. Best effort: the gate works without it.
    match state
        .persistence
        .set_run_waiting(&state.workflow_run_id, &blocked_on)
    {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            "Gate '{}': run was not set to waiting (not pending, running or waiting)",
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
    let mut last_resolver_poll: Option<std::time::Instant> = None;

    // Poll/timeout loop. A recorded manual decision (persistence.get_gate_approval()) always
    // wins; otherwise the node's resolver is polled, throttled by its poll interval.
    let start = std::time::Instant::now();
    loop {
        // The refresh thread flags a lost lease on the token; stop polling rather than
        // act on a decision for a run another engine now owns.
        state.cancellation.error_if_cancelled()?;

        if start.elapsed() > Duration::from_secs(node.timeout_secs) {
            return handle_gate_timeout(state, &step_id, node);
        }

        let mut approval = match state.persistence.get_gate_approval(&step_id) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!("Gate '{}': error checking approval state: {e}", node.name);
                GateApprovalState::Pending
            }
        };

        if matches!(approval, GateApprovalState::Pending) {
            if let Some(ref resolver) = resolver {
                let interval = resolver
                    .poll_interval()
                    .unwrap_or(state.exec_config.poll_interval);
                let due = last_resolver_poll.is_none_or(|t| t.elapsed() >= interval);
                if due {
                    last_resolver_poll = Some(std::time::Instant::now());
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
        // run the next step a second time.
        if !matches!(approval, GateApprovalState::Pending) {
            state.verify_lease()?;
        }

        match approval {
            GateApprovalState::Approved {
                feedback,
                selections,
            } => return finish_approved(state, node, feedback, selections),
            GateApprovalState::Rejected { feedback } => {
                return finish_rejected(state, node, &step_id, feedback)
            }
            GateApprovalState::Pending => thread::sleep(state.exec_config.poll_interval),
        }

        // Check cancellation
        match state.persistence.is_run_cancelled(&state.workflow_run_id) {
            Ok(true) => {
                state
                    .cancellation
                    .cancel(crate::cancellation_reason::CancellationReason::UserRequested(None));
                return Err(EngineError::Cancelled(
                    crate::cancellation_reason::CancellationReason::UserRequested(None),
                ));
            }
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(
                    "Database error during cancellation check for gate '{}': {}",
                    node.name,
                    e
                );
            }
        }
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
    let generation = state.expect_lease_generation();

    let set_step_status = |status: WorkflowStepStatus, context: &str| -> Result<()> {
        state.persistence.update_step(
            &step_id,
            StepUpdate {
                generation,
                status,
                child_run_id: None,
                result_text: Some(context.to_string()),
                context_out: None,
                markers_out: None,
                retry_count: None,
                structured_output: None,
                step_error: None,
                output_file: None,
            },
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
    let generation = state.expect_lease_generation();
    match node.on_timeout {
        OnTimeout::Fail => {
            state.persistence.update_step(
                step_id,
                StepUpdate {
                    generation,
                    status: WorkflowStepStatus::Failed,
                    child_run_id: None,
                    result_text: Some("gate timed out".to_string()),
                    context_out: None,
                    markers_out: None,
                    retry_count: None,
                    structured_output: None,
                    step_error: Some(format!("Gate '{}' timed out", node.name)),
                    output_file: None,
                },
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
            state.persistence.update_step(
                step_id,
                StepUpdate {
                    generation,
                    status: WorkflowStepStatus::TimedOut,
                    child_run_id: None,
                    result_text: Some("gate timed out (continuing)".to_string()),
                    context_out: None,
                    markers_out: None,
                    retry_count: None,
                    structured_output: None,
                    step_error: None,
                    output_file: None,
                },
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
    use crate::traits::gate_approval_store::GateApprovalStore;
    use crate::traits::persistence::{NewRun, WorkflowPersistence};
    use crate::types::StepResult;

    fn gate_node(options: Option<GateOptions>, timeout_secs: u64) -> GateNode {
        GateNode {
            name: "approve".into(),
            gate_type: "human_approval".into(),
            prompt: Some("ship it?".into()),
            min_approvals: 1,
            approval_mode: ApprovalMode::default(),
            timeout_secs,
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
            .create_run(NewRun {
                workflow_name: "wf".to_string(),
                parent_run_id: String::new(),
                dry_run: false,
                trigger: "manual".to_string(),
                definition_snapshot: None,
                parent_workflow_run_id: None,
            })
            .unwrap()
            .id;
        let p: Arc<dyn WorkflowPersistence> = Arc::clone(&cp) as _;
        let mut state = make_test_execution_state(p, run_id.clone());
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
        record_gate_outcome(&mut state, &node, "gate rejected (continuing)", true);
        assert_eq!(markers(&state), vec![GATE_REJECTED_MARKER.to_string()]);
        finish_approved(&mut state, &node, None, None).unwrap();
        assert!(markers(&state).is_empty());

        record_gate_outcome(&mut state, &node, "gate rejected (continuing)", true);
        record_gate_outcome(&mut state, &node, "gate timed out (continuing)", false);
        assert!(markers(&state).is_empty());

        // A gate without on_reject = continue records no outcome.
        node.on_reject = OnReject::Fail;
        let (mut state, _cp, _run_id) = make_state(VecSink::new());
        finish_approved(&mut state, &node, None, None).unwrap();
        assert!(!state.step_results.contains_key("approve"));
    }

    #[test]
    fn blocked_on_for_maps_each_gate_type() {
        let opts = vec![GateOption {
            value: "a".into(),
            label: "Alpha".into(),
        }];
        let mut node = gate_node(None, 0);
        node.min_approvals = 2;
        let p = || Some("ship it?".to_string());

        node.gate_type = "human_approval".into();
        assert!(matches!(
            blocked_on_for(&node, p(), &opts),
            BlockedOn::HumanApproval { gate_name, prompt, options }
                if gate_name == "approve" && prompt.as_deref() == Some("ship it?") && options == ["a"]
        ));
        node.gate_type = "human_review".into();
        assert!(matches!(
            blocked_on_for(&node, p(), &opts),
            BlockedOn::HumanReview { .. }
        ));
        node.gate_type = "pr_approval".into();
        assert!(matches!(
            blocked_on_for(&node, p(), &opts),
            BlockedOn::PrApproval {
                approvals_needed: 2,
                ..
            }
        ));
        node.gate_type = "pr_checks".into();
        assert!(matches!(
            blocked_on_for(&node, p(), &opts),
            BlockedOn::PrChecks { .. }
        ));
        node.gate_type = "slack_reaction".into();
        assert!(matches!(
            blocked_on_for(&node, p(), &opts),
            BlockedOn::Gate { gate_type, .. } if gate_type == "slack_reaction"
        ));
    }

    #[test]
    fn timeout_returns_the_run_to_running_with_blocked_on_cleared() {
        use crate::status::WorkflowRunStatus;
        for on_timeout in [OnTimeout::Fail, OnTimeout::Continue] {
            let (mut state, cp, run_id) = make_state(VecSink::new());
            let mut node = gate_node(None, 0);
            node.on_timeout = on_timeout;
            let _ = execute_gate(&mut state, &node, 0);
            let run = cp.get_run(&run_id).unwrap().unwrap();
            assert_eq!(run.status, WorkflowRunStatus::Running);
            assert!(run.blocked_on.is_none());
        }
    }

    #[test]
    fn timeout_does_not_overwrite_a_cancelling_run() {
        use crate::status::WorkflowRunStatus;
        let (state, cp, run_id) = make_state(VecSink::new());
        cp.update_run_status(&run_id, WorkflowRunStatus::Cancelling, None, None)
            .unwrap();
        clear_run_waiting(&state, "approve", "test");
        let run = cp.get_run(&run_id).unwrap().unwrap();
        assert_eq!(run.status, WorkflowRunStatus::Cancelling);
    }

    #[test]
    fn dry_run_gate_leaves_run_status_alone() {
        use crate::status::WorkflowRunStatus;
        let (mut state, cp, run_id) = make_state(VecSink::new());
        state.exec_config.dry_run = true;
        execute_gate(&mut state, &gate_node(None, 0), 0).unwrap();
        let run = cp.get_run(&run_id).unwrap().unwrap();
        assert_eq!(run.status, WorkflowRunStatus::Pending);
        assert!(run.blocked_on.is_none());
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

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use crate::engine_error::EngineError;
    use crate::traits::gate_resolver::GateResolverRegistry;
    use crate::traits::run_context::RunContext;

    type SeenParams = (
        String,
        Option<String>,
        u32,
        u64,
        Option<String>,
        HashMap<String, String>,
    );
    type Seen = Arc<Mutex<Vec<SeenParams>>>;

    /// Resolver whose `poll` runs `on_poll(call_number, params)` and captures each call's params.
    type OnPoll = Box<dyn Fn(usize, &GateParams) -> GatePoll + Send + Sync>;

    struct HookResolver {
        polls: Arc<AtomicUsize>,
        seen: Arc<Mutex<Vec<SeenParams>>>,
        on_poll: OnPoll,
    }

    impl GateResolver for HookResolver {
        fn gate_type(&self) -> &str {
            "pr_checks"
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
        let polls = Arc::new(AtomicUsize::new(0));
        let seen: Seen = Arc::default();
        let mut registry = GateResolverRegistry::new();
        registry.register(HookResolver {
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
        // The resolver's poll lets "alice" approve, then reports Rejected.
        let (polls, _seen) = install_resolver(&mut state, move |_, params| {
            cp2.approve_gate(&params.step_id, "alice", None, None)
                .unwrap();
            GatePoll::Rejected("checks failed".into())
        });
        execute_gate(&mut state, &pr_checks_node(), 0).expect("manual approval wins");
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        let step = gate_step(&cp, &run_id);
        assert_eq!(step.gate_approved_by.as_deref(), Some("alice"));
        assert_eq!(step.status, WorkflowStepStatus::Completed);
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
            timeout_secs: 1,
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
        assert_eq!(got.3, 30);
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
