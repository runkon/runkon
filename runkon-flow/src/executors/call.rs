use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::cancellation_reason::CancellationReason;
use crate::dsl::CallNode;
use crate::engine::{handle_on_fail, resolve_schema, ExecutionState};
use crate::engine_error::{EngineError, Result};
use crate::status::WorkflowStepStatus;
use crate::traits::action_executor::ActionOutput;
use crate::traits::persistence::StepUpdate;
use crate::types::StepFailureCause;

use super::{build_action_params, record_dispatch_success};

/// How one dispatch attempt ended.
enum AttemptOutcome {
    Completed(ActionOutput),
    /// An executor error, or a missing required output block.
    Failed {
        message: String,
        child_run_id: Option<String>,
        /// The failure's structured cause, from [`EngineError::StepFailed`].
        cause: Option<StepFailureCause>,
    },
    Cancelled(CancellationReason),
}

pub fn execute_call(state: &mut ExecutionState, node: &CallNode, iteration: u32) -> Result<()> {
    // Call-level output overrides block-level; if neither is set, use None.
    let effective_output: Option<String> = match (&node.output, &state.block_output) {
        (Some(o), _) => Some(o.clone()),
        (None, Some(b)) => Some(b.clone()),
        (None, None) => None,
    };
    let effective_with: Vec<String> = if state.block_with.is_empty() {
        node.with.clone()
    } else if node.with.is_empty() {
        state.block_with.clone()
    } else {
        state
            .block_with
            .iter()
            .chain(node.with.iter())
            .cloned()
            .collect()
    };
    execute_call_inner(
        state,
        node,
        iteration,
        effective_output.as_deref(),
        &effective_with,
    )
}

fn execute_call_inner(
    state: &mut ExecutionState,
    node: &CallNode,
    iteration: u32,
    schema_name: Option<&str>,
    with_refs: &[String],
) -> Result<()> {
    let pos = state.position;
    state.position += 1;

    let step_key_check = node.agent.step_key();
    // Peek before the skip check: claiming advances the resume cursor.
    let prior_attempt = crate::engine::peek_prior_failed_attempt(state, &step_key_check, iteration);
    let failed_before_pause = crate::engine::peek_paused_failed(state, &step_key_check, iteration);
    if super::skip_if_already_completed(state, &step_key_check, iteration, &step_key_check) {
        return Ok(());
    }

    let agent_label = node.agent.label();
    let step_key = node.agent.step_key();

    // `optional = true`: skip when no definition of the agent exists. Resume re-checks.
    if node.optional {
        let plugin_dirs = super::merged_plugin_dirs(state, &node.plugin_dirs);
        let exists =
            state
                .action_registry
                .definition_exists(agent_label, &*state.run_ctx, &plugin_dirs);
        let ident = super::StepIdent {
            step_name: agent_label,
            role: "actor",
            pos,
            iteration,
        };
        match super::resolve_optional_gate(state, ident, "agent", agent_label, exists)? {
            super::OptionalGate::Proceed => {}
            super::OptionalGate::Skipped => return Ok(()),
            super::OptionalGate::CheckFailed(msg) => {
                return handle_on_fail(
                    state,
                    step_key,
                    agent_label,
                    &node.on_fail,
                    msg,
                    node.retries,
                    iteration,
                    1,
                );
            }
        }
    }

    // The step boundary: keep, release or swap the run's pool place. A call takes the
    // host's agent pool unless it declares a resource.
    let step_pool = crate::pools::StepPool::DeclaredOrAgent(node.resource.as_deref());
    let resolved_pool = crate::pools::enter_step_in(state, agent_label, step_pool)?;

    // Load output schema if specified
    let schema = schema_name
        .map(|name| resolve_schema(state, name))
        .transpose()?;

    let require_output =
        crate::dsl::effective_require_output(node.require_output, schema.is_some());

    // Retry loop
    let max_attempts = 1 + node.retries;
    let mut last_error = String::new();
    // The previous attempt ended while its place was given back during a long tool call.
    let mut place_given_back = false;

    // A run resumed from a pause that came when a retry was due goes on with the retries
    // it had left, with the attempts that failed counted.
    let first_attempt = failed_before_pause.count.min(max_attempts - 1);
    // The previous attempt was stopped at the agent's turn limit. A second such stop in a
    // row fails the step whatever retries are left; any other failure resets it. A resume
    // after such a pause continues the count; a resume of a failed run starts it again.
    let mut turn_limit_streak = super::TurnLimitStreak::new(
        first_attempt > 0
            && failed_before_pause
                .last_cause
                .as_ref()
                .is_some_and(StepFailureCause::is_turn_limit),
    );
    // The attempts this engine made or found already failed, for the failure text.
    let mut attempts_made = max_attempts;
    for attempt in first_attempt..max_attempts {
        // A retry that is due is a step boundary for a pause: the failed attempt's row is
        // kept, and the resumed run runs the step again.
        if attempt > first_attempt {
            crate::pause::check_pause(state, agent_label)?;
        }
        // A retry starts new work: it asks for the place again, as at a step boundary.
        if place_given_back {
            crate::pools::enter_own_pool(state, agent_label, step_pool)?;
            place_given_back = false;
        }

        // Insert step record as running (emits StepRetrying when attempt > 0, then
        // StepStarted)
        let step_id =
            super::begin_retry_attempt(state, agent_label, "actor", pos, iteration, attempt)?;

        // Build variable map and inputs for this attempt
        let inputs = super::build_inputs_map(state);

        let effective_bot_name = node
            .as_identity
            .as_deref()
            .or(state.default_as_identity.as_deref())
            .map(String::from);

        let merged_plugin_dirs = super::merged_plugin_dirs(state, &node.plugin_dirs);

        let info = super::build_step_info(state, &step_id);

        let mut params = build_action_params(
            agent_label,
            inputs,
            with_refs.to_vec(),
            state.exec_config.dry_run,
            state.last_gate_feedback.clone(),
            schema.clone(),
            max_attempts - attempt - 1,
            if attempt == first_attempt {
                None
            } else {
                Some(last_error.clone())
            },
            state.model.clone(),
            effective_bot_name,
            merged_plugin_dirs,
            node.max_turns,
            if attempt == first_attempt {
                prior_attempt.clone()
            } else {
                None
            },
        );

        // Per-step timeout: spawn a timer thread that cancels a child token after
        // the configured duration. Checked after dispatch to override the result.
        // The `timer_done` flag lets the timer exit early when the step completes
        // before the timeout fires, preventing thread leaks.
        let timer_done = Arc::new(AtomicBool::new(false));
        let step_token = node
            .timeout
            .as_deref()
            .map(|t| -> Result<_> {
                let duration = crate::helpers::parse_duration(t).map_err(EngineError::Workflow)?;
                let tok = state.cancellation.child();
                let tok2 = tok.clone();
                let done = Arc::clone(&timer_done);
                std::thread::spawn(move || {
                    let start = std::time::Instant::now();
                    // 100 ms poll interval gives ~10× fewer wake-ups than the
                    // previous 10 ms while still keeping timeout precision well
                    // below typical step durations (seconds–minutes).
                    let poll = std::time::Duration::from_millis(100);
                    while start.elapsed() < duration {
                        if done.load(Ordering::Relaxed) {
                            return;
                        }
                        std::thread::sleep(poll.min(duration - start.elapsed()));
                    }
                    if !done.load(Ordering::Relaxed) {
                        tok2.cancel(CancellationReason::Timeout);
                    }
                });
                Ok(tok)
            })
            .transpose()?;

        // Long tool calls: give the run's own place back while the agent only waits for
        // them. Only with the setting on and a place of the run's own in this step's pool.
        // The step's token stops it taking the place back after a cancel or a timeout.
        let lender = crate::pools::tool_call_lender(
            state,
            agent_label,
            resolved_pool.as_ref(),
            step_token
                .clone()
                .unwrap_or_else(|| state.cancellation.clone()),
        );
        if let Some(lender) = &lender {
            let listener: Arc<dyn crate::extensions::ToolCallListener> = lender.clone();
            params
                .extensions
                .insert(crate::extensions::ToolCallReporter::new(listener));
            crate::pools::spawn_lender_ticker(lender);
        }

        // Heartbeat keeper: polls every 500 ms and ticks last_heartbeat while the
        // executor blocks in registry.dispatch(). Without this, a long-running agent
        // leaves the heartbeat stale and the watchdog reaper incorrectly claims the
        // run as stuck — the same hazard fixed for parallel/foreach in #2731.
        let heartbeat_done = Arc::new(AtomicBool::new(false));
        {
            let done = Arc::clone(&heartbeat_done);
            let persistence = Arc::clone(&state.persistence);
            let run_id = state.workflow_run_id.clone();
            let last_hb = Arc::clone(&state.last_heartbeat_at);
            let cancellation = state.cancellation.clone();
            let registry = Arc::clone(&state.action_registry);
            let executor_label = agent_label.to_string();
            let executing_step = step_id.clone();
            std::thread::spawn(move || {
                let mut cancel_sent = false;
                let stop_executor = || {
                    super::cancel_step_executor(
                        &registry,
                        executor_label.clone(),
                        executing_step.clone(),
                    )
                };
                let poll = std::time::Duration::from_millis(500);
                loop {
                    std::thread::sleep(poll);
                    if done.load(Ordering::Relaxed) {
                        return;
                    }
                    // A cancel that came through the token alone, such as a parent run's.
                    if !cancel_sent && cancellation.is_cancelled() {
                        stop_executor();
                        cancel_sent = true;
                    }
                    let now_secs = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs() as i64;
                    let last = last_hb.load(Ordering::Relaxed);
                    if now_secs - last < 5 {
                        continue;
                    }
                    last_hb.store(now_secs, Ordering::Relaxed);
                    match persistence.is_run_cancelled(&run_id) {
                        Ok(true) => {
                            tracing::info!("run {run_id} cancelled externally");
                            cancellation.cancel(CancellationReason::UserRequested(None));
                            // This thread ends here, so the token check above won't run.
                            if !cancel_sent {
                                stop_executor();
                            }
                            return;
                        }
                        Ok(false) => {}
                        Err(e) => {
                            tracing::warn!("cancellation check failed for {run_id}: {e}");
                        }
                    }
                }
            });
        }

        // Record the active executor so cancel_run() can fire-and-forget executor.cancel().
        {
            let mut cur = state
                .current_execution_id
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *cur = Some((agent_label.to_string(), step_id.clone()));
        }
        // Clone the Arc before dispatch so we hold no borrow on `state` while
        // the executor runs.
        let registry = Arc::clone(&state.action_registry);
        let dispatch_result = registry.dispatch(&params.name, &*state.run_ctx, &info, &params);
        // Clear the active executor record and signal the timer and heartbeat threads to exit.
        {
            let mut cur = state
                .current_execution_id
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *cur = None;
        }
        timer_done.store(true, Ordering::Relaxed);
        heartbeat_done.store(true, Ordering::Relaxed);
        // No report changes the place any more. One given back stays so: the run holds none.
        if lender.as_ref().is_some_and(|lender| lender.close()) {
            tracing::info!(
                "Step '{agent_label}' ended while its place was given back during a tool call; \
                 the run holds no place"
            );
            place_given_back = true;
        }

        // Timeout check: if the step token was cancelled while dispatch ran,
        // the step exceeded its DSL-level time limit.
        if let Some(ref tok) = step_token {
            if tok.is_cancelled() {
                tracing::warn!(
                    "Step '{}' timed out (timeout={:?})",
                    agent_label,
                    node.timeout,
                );
                let generation = state.expect_lease_generation();
                super::finish_step(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: agent_label,
                    },
                    StepUpdate {
                        result_text: Some(format!(
                            "timed out after {}",
                            node.timeout.as_deref().unwrap_or("?")
                        )),
                        retry_count: Some(attempt as i64),
                        step_error: Some(format!(
                            "step '{}' timed out after {}",
                            agent_label,
                            node.timeout.as_deref().unwrap_or("?"),
                        )),
                        ..StepUpdate::new(generation, WorkflowStepStatus::TimedOut)
                    },
                )?;
                return Err(EngineError::Cancelled(CancellationReason::Timeout));
            }
        }

        // An agent a signal ended may have been stopped by a shutdown that stops the engine
        // too: wait before recording anything, so an engine stopped in that time leaves the
        // step running for a resume. A run already cancelled is recorded at once below, as
        // is a cancel that comes during the wait.
        if let Err(EngineError::StepFailed {
            cause: StepFailureCause::Signal { signal },
            ..
        }) = &dispatch_result
        {
            if super::run_cancel_reason(state).is_none() {
                super::wait_after_signal_end(state, &format!("Step '{agent_label}'"), *signal);
            }
        }

        // A cancelled run starts no retry and no `on_fail`, and an attempt that finished
        // after the cancel isn't recorded `completed`. The store is read here with no
        // throttle: a host's cancel reaches the engine through it, and the agent it killed
        // returns an ordinary error.
        if let Some(reason) = super::run_cancel_reason(state) {
            let child_run_id = dispatch_result
                .as_ref()
                .ok()
                .and_then(|output| output.child_run_id.clone());
            return super::stop_attempt_for_cancel(
                state,
                super::StepRef {
                    id: &step_id,
                    name: agent_label,
                },
                &format!("Step '{agent_label}'"),
                super::CancelledAttempt {
                    result_text: super::cancelled_result_text(&dispatch_result),
                    attempt,
                    max_attempts,
                    child_run_id,
                    output_file: None,
                },
                reason,
            );
        }

        // Classify the attempt once: a missing required output block fails it like an
        // executor error does.
        let outcome = match dispatch_result {
            Ok(output) => match super::missing_required_output(&output, require_output) {
                Some(warning) => AttemptOutcome::Failed {
                    message: warning,
                    child_run_id: output.child_run_id,
                    cause: None,
                },
                None => AttemptOutcome::Completed(output),
            },
            Err(EngineError::Cancelled(reason)) => AttemptOutcome::Cancelled(reason),
            Err(EngineError::StepFailed { message, cause }) => AttemptOutcome::Failed {
                message,
                child_run_id: None,
                cause: Some(cause),
            },
            Err(e) => AttemptOutcome::Failed {
                message: e.to_string(),
                child_run_id: None,
                cause: None,
            },
        };

        match outcome {
            AttemptOutcome::Completed(output) => {
                tracing::info!(
                    "Step '{}' completed: markers={:?}",
                    agent_label,
                    output.markers,
                );
                record_dispatch_success(
                    state,
                    &step_id,
                    &step_key,
                    agent_label,
                    &output,
                    iteration,
                    attempt,
                    None,
                )?;
                return Ok(());
            }
            AttemptOutcome::Failed {
                message,
                child_run_id,
                cause,
            } => {
                tracing::warn!(
                    "Step '{}' (attempt {}/{}): {message}",
                    agent_label,
                    attempt + 1,
                    max_attempts,
                );
                let generation = state.expect_lease_generation();
                super::finish_step(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: agent_label,
                    },
                    StepUpdate::failed_with_child(
                        generation,
                        message.clone(),
                        attempt,
                        child_run_id,
                    )
                    .with_failure_cause(cause.clone()),
                )?;
                last_error = message;
                if turn_limit_streak.observe(
                    agent_label,
                    cause.as_ref(),
                    max_attempts - attempt - 1,
                ) {
                    attempts_made = attempt + 1;
                    break;
                }
            }
            AttemptOutcome::Cancelled(reason) => {
                // An executor that cancelled itself (e.g. on engine shutdown) for a reason
                // the run check above doesn't see.
                super::record_attempt_cancelled(
                    state,
                    super::StepRef {
                        id: &step_id,
                        name: agent_label,
                    },
                    crate::constants::RESULT_EXECUTOR_SHUTDOWN.to_string(),
                    attempt,
                    None,
                    None,
                )?;
                return Err(EngineError::Cancelled(reason));
            }
        }
    }

    // The retries actually made: fewer than `node.retries` when a second turn-limit stop
    // in a row ended the loop early.
    handle_on_fail(
        state,
        step_key,
        agent_label,
        &node.on_fail,
        last_error,
        attempts_made - 1,
        iteration,
        attempts_made,
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::dsl::{AgentRef, CallNode};
    use crate::traits::action_executor::{ActionExecutor, ActionOutput, ActionParams};
    use crate::traits::persistence::prelude::*;

    use super::execute_call;

    /// Regression for the watchdog double-spawn bug: the heartbeat keeper thread
    /// must tick `last_heartbeat` while a long-running agent blocks inside
    /// `registry.dispatch()`. Prior to this fix, the heartbeat went stale during
    /// any multi-minute sequential call step and the watchdog reaper raced the
    /// engine, spawning a duplicate executor on the same step.
    #[test]
    fn call_step_ticks_heartbeat_during_dispatch() {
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
            ) -> std::result::Result<ActionOutput, crate::engine_error::EngineError> {
                // Long enough for the 500 ms keeper poll to fire at least once.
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
        // Run was created with generation=0; use that so update_step generation check passes.
        state.lease_generation = Some(0);

        let node = CallNode {
            optional: false,
            agent: AgentRef::Name("sleeping_exec".to_string()),
            output: None,
            with: vec![],
            retries: 0,
            on_fail: None,
            timeout: None,
            as_identity: None,
            plugin_dirs: vec![],
            max_turns: None,
            require_output: None,
            resource: None,
        };

        execute_call(&mut state, &node, 0).unwrap();

        // The keeper thread updates last_heartbeat directly while the executor blocks
        // in registry.dispatch(). This prevents the watchdog reaper from incorrectly
        // claiming the run as stuck during long-running sequential call steps.
    }
}
