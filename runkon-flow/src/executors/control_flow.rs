use std::collections::{HashSet, VecDeque};

use crate::dsl::{Condition, DoNode, DoWhileNode, IfNode, StopNode, UnlessNode, WhileNode};
use crate::dsl::{OnMaxIter, LOOP_OVER_BUDGET_MARKER};
use crate::engine::{
    check_max_cost, check_max_iterations, check_stuck, execute_nodes, execute_single_node,
    max_cost_reason, resolve_cost_ceiling, ExecutionState, LoopBudgetWindow, LoopSpec,
};
use crate::engine_error::{EngineError, Result};
use crate::helpers::{advance_resume_past_while_iterations, find_max_completed_while_iteration};

pub fn eval_condition(state: &ExecutionState, condition: &Condition) -> bool {
    match condition {
        Condition::StepMarker { step, marker } => state
            .step_results
            .get(step)
            .map(|r| r.markers.iter().any(|m| m == marker))
            .unwrap_or(false),
        Condition::BoolInput { input } => state
            .inputs
            .get(input)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false),
    }
}

/// Execute a `stop "reason"` statement: substitute `{{var}}` placeholders in the
/// reason and stop the run. A dry run stops too. No step row is recorded.
pub fn execute_stop(state: &ExecutionState, node: &StopNode) -> Result<()> {
    let vars = crate::prompt_builder::build_variable_map(state);
    let reason = crate::prompt_builder::substitute_variables(&node.reason, &vars);
    tracing::info!("stop: {reason}");
    Err(EngineError::Stopped(crate::extensions::RunStopCause {
        step_name: None,
        reason,
    }))
}

pub fn execute_if(state: &mut ExecutionState, node: &IfNode) -> Result<()> {
    let condition_met = eval_condition(state, &node.condition);

    if condition_met {
        tracing::info!(condition = ?node.condition, "if — condition met, executing body");
        execute_nodes(state, &node.body, true)?;
    } else {
        tracing::info!(condition = ?node.condition, "if — condition not met, skipping");
    }

    Ok(())
}

pub fn execute_unless(state: &mut ExecutionState, node: &UnlessNode) -> Result<()> {
    let condition_met = eval_condition(state, &node.condition);

    if !condition_met {
        tracing::info!(condition = ?node.condition, "unless — condition not met, executing body");
        execute_nodes(state, &node.body, true)?;
    } else {
        tracing::info!(condition = ?node.condition, "unless — condition met, skipping");
    }

    Ok(())
}

/// A loop's cost ceiling (#257), resolved when the loop starts.
struct CostCeiling<'a> {
    /// The ceiling in dollars.
    ceiling: f64,
    /// `state.total_cost` when the loop started; the loop's spend is the difference.
    cost_at_entry: f64,
    on_max_cost: &'a OnMaxIter,
    kind: &'a str,
    step: &'a str,
    marker: &'a str,
}

impl<'a> CostCeiling<'a> {
    fn resolve(
        state: &mut ExecutionState,
        raw: Option<&str>,
        on_max_cost: Option<&'a OnMaxIter>,
        on_max_iter: &'a OnMaxIter,
        kind: &'a str,
        step: &'a str,
        marker: &'a str,
    ) -> Result<Option<Self>> {
        let Some(ceiling) = resolve_cost_ceiling(state, raw, kind, step, marker)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            ceiling,
            cost_at_entry: state.total_cost,
            on_max_cost: on_max_cost.unwrap_or(on_max_iter),
            kind,
            step,
            marker,
        }))
    }

    /// The name of the row that records the loop leaving on its ceiling.
    fn row_name(&self) -> String {
        format!("{}.{}:{LOOP_OVER_BUDGET_MARKER}", self.step, self.marker)
    }

    /// At an iteration boundary: true when the loop must leave because of its ceiling.
    /// On resume, a recorded over-budget row ends the loop again without running
    /// another iteration. Otherwise the spend since the loop started is compared with
    /// the ceiling: `fail` returns the error, and `continue` marks the condition step
    /// and records the row.
    fn reached(&self, state: &mut ExecutionState, iteration: u32) -> Result<bool> {
        let row_name = self.row_name();
        if crate::engine::claim_completed_step(state, &row_name, iteration).is_some() {
            state.position += 1;
            tracing::info!(
                "resume: {} {}.{} left on max_cost_usd in a prior attempt; not entering it again",
                self.kind,
                self.step,
                self.marker
            );
            add_over_budget_marker(state, self.step);
            return Ok(true);
        }
        let spent = state.total_cost - self.cost_at_entry;
        let Some(reason) = check_max_cost(state, spent, self.ceiling, self.on_max_cost, || {
            max_cost_reason(spent, self.ceiling, self.step, self.marker, self.kind)
        })?
        else {
            return Ok(false);
        };
        add_over_budget_marker(state, self.step);
        record_over_budget_row(state, &row_name, iteration, reason)?;
        Ok(true)
    }
}

/// Add [`LOOP_OVER_BUDGET_MARKER`] to the loop's condition step, so a later
/// `if <step>.over_budget` sees it.
fn add_over_budget_marker(state: &mut ExecutionState, step: &str) {
    if let Some(result) = state.step_results.get_mut(step) {
        if !result.markers.iter().any(|m| m == LOOP_OVER_BUDGET_MARKER) {
            result.markers.push(LOOP_OVER_BUDGET_MARKER.to_string());
        }
    }
}

/// Record the completed row of a loop that left on its cost ceiling.
fn record_over_budget_row(
    state: &mut ExecutionState,
    row_name: &str,
    iteration: u32,
    reason: String,
) -> Result<()> {
    let pos = state.position;
    state.position += 1;
    let step_id = super::insert_step_record(
        state,
        row_name,
        crate::constants::STEP_ROLE_LOOP,
        pos,
        iteration,
        Some(0),
    )?;
    let markers = serde_json::to_string(&[LOOP_OVER_BUDGET_MARKER])
        .map_err(|e| EngineError::Persistence(format!("serialize markers: {e}")))?;
    super::persist_completed_step(
        state,
        super::StepRef {
            id: &step_id,
            name: row_name,
        },
        None,
        Some(reason),
        None,
        Some(markers),
        0,
        None,
        None,
    )
}

pub fn execute_while(state: &mut ExecutionState, node: &WhileNode) -> Result<()> {
    // On resume, determine the last completed iteration so we can fast-forward
    let start_iteration = if state.resume_ctx.is_some() {
        find_max_completed_while_iteration(state, node)
    } else {
        0u32
    };
    if start_iteration > 0 {
        advance_resume_past_while_iterations(state, node, start_iteration);
    }
    let mut iteration = start_iteration;
    let mut prev_marker_sets: VecDeque<HashSet<String>> = VecDeque::new();
    let mut window = LoopBudgetWindow::new(state);
    let cost = CostCeiling::resolve(
        state,
        node.max_cost_usd.as_deref(),
        node.on_max_cost.as_ref(),
        &node.on_max_iter,
        "while",
        &node.step,
        &node.marker,
    )?;

    loop {
        // Check condition
        let has_marker = state
            .step_results
            .get(&node.step)
            .map(|r| r.markers.iter().any(|m| m == &node.marker))
            .unwrap_or(false);

        if !has_marker {
            tracing::info!(
                "while {}.{} — condition no longer met after {} iterations",
                node.step,
                node.marker,
                iteration
            );
            break;
        }

        let relative = window.rebase_if_spent(
            state,
            &LoopSpec {
                kind: "while",
                step: &node.step,
                marker: &node.marker,
                max_iterations: node.max_iterations,
                on_max_iter: &node.on_max_iter,
                body: &node.body,
            },
            iteration,
            &mut prev_marker_sets,
        );

        if check_max_iterations(
            state,
            relative,
            node.max_iterations,
            &node.on_max_iter,
            &node.step,
            &node.marker,
            "while",
        )? {
            break;
        }

        if let Some(cost) = &cost {
            if cost.reached(state, iteration)? {
                break;
            }
        }

        tracing::info!(
            "while {}.{} — iteration {}/{}",
            node.step,
            node.marker,
            relative + 1,
            node.max_iterations
        );

        // Execute body
        for body_node in &node.body {
            execute_single_node(state, body_node, iteration)?;

            if !state.all_succeeded && state.exec_config.fail_fast {
                return Ok(());
            }
        }

        // Stuck detection
        if let Some(stuck_after) = node.stuck_after {
            check_stuck(
                state,
                &mut prev_marker_sets,
                &node.step,
                &node.marker,
                stuck_after,
                "while",
            )?;
        }

        iteration += 1;
    }

    Ok(())
}

pub fn execute_do_while(state: &mut ExecutionState, node: &DoWhileNode) -> Result<()> {
    let mut iteration = 0u32;
    let mut prev_marker_sets: VecDeque<HashSet<String>> = VecDeque::new();
    let mut window = LoopBudgetWindow::new(state);
    let cost = CostCeiling::resolve(
        state,
        node.max_cost_usd.as_deref(),
        node.on_max_cost.as_ref(),
        &node.on_max_iter,
        "do",
        &node.step,
        &node.marker,
    )?;

    loop {
        let relative = window.rebase_if_spent(
            state,
            &LoopSpec {
                kind: "do",
                step: &node.step,
                marker: &node.marker,
                max_iterations: node.max_iterations,
                on_max_iter: &node.on_max_iter,
                body: &node.body,
            },
            iteration,
            &mut prev_marker_sets,
        );

        if check_max_iterations(
            state,
            relative,
            node.max_iterations,
            &node.on_max_iter,
            &node.step,
            &node.marker,
            "do",
        )? {
            break;
        }

        // Never before the first iteration: the condition step has no result yet.
        if let (Some(cost), true) = (&cost, iteration > 0) {
            if cost.reached(state, iteration)? {
                break;
            }
        }

        tracing::info!(
            "do {}.{} — iteration {}/{}",
            node.step,
            node.marker,
            relative + 1,
            node.max_iterations
        );

        // Execute body first (do-while: body always runs before condition check)
        for body_node in &node.body {
            execute_single_node(state, body_node, iteration)?;

            if !state.all_succeeded && state.exec_config.fail_fast {
                return Ok(());
            }
        }

        // Check condition after body
        let has_marker = state
            .step_results
            .get(&node.step)
            .map(|r| r.markers.iter().any(|m| m == &node.marker))
            .unwrap_or(false);

        // Stuck detection
        if let Some(stuck_after) = node.stuck_after {
            check_stuck(
                state,
                &mut prev_marker_sets,
                &node.step,
                &node.marker,
                stuck_after,
                "do",
            )?;
        }

        if !has_marker {
            tracing::info!(
                "do {}.{} — condition no longer met after {} iterations",
                node.step,
                node.marker,
                iteration + 1
            );
            break;
        }

        iteration += 1;
    }

    Ok(())
}

pub fn execute_do(state: &mut ExecutionState, node: &DoNode) -> Result<()> {
    tracing::info!(
        "do block: executing {} body nodes sequentially",
        node.body.len()
    );

    // Save and apply block-level output/with so nested calls can inherit them
    let saved_output = state.block_output.clone();
    let saved_with = state.block_with.clone();

    if node.output.is_some() {
        state.block_output = node.output.clone();
    }
    if !node.with.is_empty() {
        let mut combined = node.with.clone();
        combined.extend(saved_with.iter().cloned());
        state.block_with = combined;
    }

    for body_node in &node.body {
        if let Err(e) = execute_single_node(state, body_node, 0) {
            state.block_output = saved_output;
            state.block_with = saved_with;
            return Err(e);
        }
        if !state.all_succeeded && state.exec_config.fail_fast {
            break;
        }
    }

    // Restore block-level context
    state.block_output = saved_output;
    state.block_with = saved_with;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{atomic::AtomicI64, Arc};

    use crate::dsl::{Condition, IfNode, UnlessNode};
    use crate::engine::ExecutionState;
    use crate::persistence_memory::InMemoryWorkflowPersistence;

    use crate::traits::persistence::prelude::*;
    use crate::traits::persistence::NewRun;
    use crate::traits::run_context::NoopRunContext;

    use crate::types::StepResult;

    use super::{eval_condition, execute_if, execute_unless};

    fn make_state() -> ExecutionState {
        let persistence = Arc::new(InMemoryWorkflowPersistence::default());
        let new_run = NewRun {
            workflow_name: "test-wf".to_string(),
            parent_run_id: "parent-1".to_string(),
            dry_run: false,
            trigger: "test".to_string(),
            definition_snapshot: None,
            parent_workflow_run_id: None,
        };
        let run = persistence.create_run(new_run, chrono::Utc::now()).unwrap();
        let mut state = crate::test_helpers::make_test_execution_state(persistence, run.id);
        state.workflow_name = "test-wf".to_string();
        state.run_ctx = Arc::new(NoopRunContext::default().with_working_dir("/tmp"))
            as Arc<dyn crate::traits::run_context::RunContext>;
        state.parent_run_id = "parent-1".to_string();
        state.last_heartbeat_at = Arc::new(AtomicI64::new(0));
        state.lease_generation = None;
        state
    }

    fn make_step_result_with_marker(marker: &str) -> StepResult {
        StepResult {
            step_name: "step1".to_string(),
            status: crate::status::WorkflowStepStatus::Completed,
            result_text: None,
            markers: vec![marker.to_string()],
            context: String::new(),
            child_run_id: None,
            structured_output: None,
            output_file: None,
        }
    }

    // ---- eval_condition tests ----

    #[test]
    fn eval_condition_step_marker_present_returns_true() {
        let mut state = make_state();
        state
            .step_results
            .insert("step1".to_string(), make_step_result_with_marker("done"));

        let condition = Condition::StepMarker {
            step: "step1".to_string(),
            marker: "done".to_string(),
        };
        assert!(eval_condition(&state, &condition));
    }

    #[test]
    fn eval_condition_step_marker_absent_returns_false() {
        let state = make_state();
        let condition = Condition::StepMarker {
            step: "step1".to_string(),
            marker: "done".to_string(),
        };
        assert!(!eval_condition(&state, &condition));
    }

    #[test]
    fn eval_condition_step_marker_wrong_marker_returns_false() {
        let mut state = make_state();
        state
            .step_results
            .insert("step1".to_string(), make_step_result_with_marker("other"));

        let condition = Condition::StepMarker {
            step: "step1".to_string(),
            marker: "done".to_string(),
        };
        assert!(!eval_condition(&state, &condition));
    }

    #[test]
    fn eval_condition_bool_input_true_returns_true() {
        let mut state = make_state();
        state.inputs.insert("flag".to_string(), "true".to_string());

        let condition = Condition::BoolInput {
            input: "flag".to_string(),
        };
        assert!(eval_condition(&state, &condition));
    }

    #[test]
    fn eval_condition_bool_input_case_insensitive_true() {
        let mut state = make_state();
        state.inputs.insert("flag".to_string(), "TRUE".to_string());

        let condition = Condition::BoolInput {
            input: "flag".to_string(),
        };
        assert!(eval_condition(&state, &condition));
    }

    #[test]
    fn eval_condition_bool_input_false_returns_false() {
        let mut state = make_state();
        state.inputs.insert("flag".to_string(), "false".to_string());

        let condition = Condition::BoolInput {
            input: "flag".to_string(),
        };
        assert!(!eval_condition(&state, &condition));
    }

    #[test]
    fn eval_condition_bool_input_missing_returns_false() {
        let state = make_state();
        let condition = Condition::BoolInput {
            input: "flag".to_string(),
        };
        assert!(!eval_condition(&state, &condition));
    }

    // ---- execute_if tests ----

    #[test]
    fn execute_if_condition_not_met_does_nothing() {
        let mut state = make_state();
        // No step results — condition will be false
        let node = IfNode {
            condition: Condition::StepMarker {
                step: "nonexistent".to_string(),
                marker: "done".to_string(),
            },
            body: vec![],
        };
        let result = execute_if(&mut state, &node);
        assert!(result.is_ok());
        // all_succeeded unchanged
        assert!(state.all_succeeded);
    }

    #[test]
    fn execute_if_condition_met_with_empty_body_succeeds() {
        let mut state = make_state();
        state
            .step_results
            .insert("step1".to_string(), make_step_result_with_marker("done"));

        let node = IfNode {
            condition: Condition::StepMarker {
                step: "step1".to_string(),
                marker: "done".to_string(),
            },
            body: vec![],
        };
        let result = execute_if(&mut state, &node);
        assert!(result.is_ok());
    }

    #[test]
    fn execute_if_bool_input_not_set_skips_body() {
        let mut state = make_state();
        let node = IfNode {
            condition: Condition::BoolInput {
                input: "run_extra".to_string(),
            },
            body: vec![],
        };
        let result = execute_if(&mut state, &node);
        assert!(result.is_ok());
        assert!(state.all_succeeded);
    }

    // ---- execute_unless tests ----

    #[test]
    fn execute_unless_condition_not_met_runs_body() {
        let mut state = make_state();
        // No step results — condition is false, so unless body should run
        let node = UnlessNode {
            condition: Condition::StepMarker {
                step: "nonexistent".to_string(),
                marker: "done".to_string(),
            },
            body: vec![],
        };
        let result = execute_unless(&mut state, &node);
        assert!(result.is_ok());
    }

    #[test]
    fn execute_unless_condition_met_skips_body() {
        let mut state = make_state();
        state
            .step_results
            .insert("step1".to_string(), make_step_result_with_marker("done"));

        let node = UnlessNode {
            condition: Condition::StepMarker {
                step: "step1".to_string(),
                marker: "done".to_string(),
            },
            body: vec![],
        };
        let result = execute_unless(&mut state, &node);
        assert!(result.is_ok());
        assert!(state.all_succeeded);
    }

    #[test]
    fn execute_unless_bool_input_true_skips_body() {
        let mut state = make_state();
        state
            .inputs
            .insert("skip_me".to_string(), "true".to_string());

        let node = UnlessNode {
            condition: Condition::BoolInput {
                input: "skip_me".to_string(),
            },
            body: vec![],
        };
        let result = execute_unless(&mut state, &node);
        assert!(result.is_ok());
        assert!(state.all_succeeded);
    }

    #[test]
    fn execute_unless_bool_input_false_runs_body() {
        let mut state = make_state();
        state
            .inputs
            .insert("skip_me".to_string(), "false".to_string());

        let node = UnlessNode {
            condition: Condition::BoolInput {
                input: "skip_me".to_string(),
            },
            body: vec![],
        };
        let result = execute_unless(&mut state, &node);
        assert!(result.is_ok());
        assert!(state.all_succeeded);
    }

    // ---- execute_script dry-run tests ----
    // These are in executors/script.rs but exercised via execute_if for coverage.
    // Direct dry-run tests live in script.rs.

    // Verify that inputs are correctly evaluated for bool conditions via HashMap lookup.
    #[test]
    fn eval_condition_bool_input_uses_inputs_map() {
        let mut inputs = HashMap::new();
        inputs.insert("enabled".to_string(), "true".to_string());
        let mut state = make_state();
        state.inputs = inputs;

        let condition = Condition::BoolInput {
            input: "enabled".to_string(),
        };
        assert!(eval_condition(&state, &condition));
    }
}
