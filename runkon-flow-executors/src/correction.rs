//! In-session correction of agent output that fails schema validation.
//!
//! When a subprocess agent run completes but its `<<<FLOW_OUTPUT>>>` block does
//! not validate against the step's schema, [`run_agent_with_output_correction`]
//! resumes the same agent session with a short prompt quoting the validation
//! error, instead of failing the step and discarding the finished work.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use runkon_flow::constants::metadata_keys;
use runkon_flow::output_schema::OutputSchema;
use runkon_runtimes::{AgentRuntime, RunHandle, RunStatus, RuntimeRequest};

use crate::agent_loader::generate_prompt_instructions;
use crate::error::AgentError;
use crate::output::{interpret_agent_output, record_flow_output_warning};
use runkon_flow::traits::action_executor::ActionOutput;

/// Maximum number of correction runs after the initial attempt.
pub const MAX_OUTPUT_CORRECTION_ATTEMPTS: u32 = 2;

/// Result of [`run_agent_with_output_correction`].
#[derive(Debug, Clone)]
pub struct AgentRunOutcome {
    /// The final attempt's handle: status, `result_text` and `session_id` are the
    /// final attempt's. `num_turns`, `duration_ms` and the token fields are per
    /// attempt and summed across all attempts. `cost_usd` counts each session once:
    /// a resumed Claude session reports its cost so far, so an attempt in the session
    /// it resumed adds only what that cost grew by, and an attempt in a new session
    /// adds its own. A resumed attempt that reports less than the session's earlier
    /// cost can't include it, so it is added as that attempt's own cost.
    pub run: RunHandle,
    pub markers: Vec<String>,
    pub context: String,
    pub structured_output: Option<String>,
    /// Number of correction runs made (0 when the first output was accepted).
    pub correction_attempts: u32,
    /// The id of the earlier agent run this outcome was recovered from, when
    /// [`recover_prior_output`] produced it; `None` for a fresh run.
    pub recovered_from: Option<String>,
}

/// Prompt sent into the resumed session after a validation failure.
pub fn output_correction_prompt(error: &str, schema: &OutputSchema) -> String {
    format!(
        "Your <<<FLOW_OUTPUT>>> block failed schema validation:\n\n    {error}\n\n\
         Do not redo the work. Reply with only a corrected <<<FLOW_OUTPUT>>> ... \
         <<<END_FLOW_OUTPUT>>> block that fixes this error and conforms to the schema below.\n\n{}",
        generate_prompt_instructions(schema)
    )
}

/// Record the correction count in step metadata when any correction ran.
pub fn record_correction_attempts(metadata: &mut HashMap<String, String>, attempts: u32) {
    if attempts > 0 {
        metadata.insert(
            metadata_keys::OUTPUT_CORRECTION_ATTEMPTS.to_string(),
            attempts.to_string(),
        );
    }
}

/// Record the prior run whose output was reused in step metadata, when one was.
pub fn record_recovery(metadata: &mut HashMap<String, String>, recovered_from: Option<String>) {
    if let Some(prior) = recovered_from {
        metadata.insert(metadata_keys::OUTPUT_RECOVERED_FROM_RUN.to_string(), prior);
    }
}

/// Spawn `request` and poll it. A stop at the turn limit comes back as
/// [`AgentError::TurnLimit`], so its cause survives; every other failure is
/// [`AgentError::Other`] with its text.
fn spawn_and_poll(
    runtime: &dyn AgentRuntime,
    request: &RuntimeRequest,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
) -> Result<RunHandle, AgentError> {
    runtime
        .spawn_validated(request)
        .map_err(|e| AgentError::Other(format!("failed to spawn agent: {e}")))?;
    runtime
        .poll(&request.run_id, shutdown, step_timeout)
        .map_err(AgentError::from)
}

fn add_opt<T: std::ops::Add<Output = T>>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x + y),
        (x, None) => x,
        (None, y) => y,
    }
}

/// Add the per-attempt metrics of `next` to `total`: turns, `duration_ms` and the
/// `usage` tokens, which a Claude `result` event reports for that attempt alone.
/// The cost is merged apart, by [`merge_session_cost`].
fn add_attempt_metrics(total: &mut RunHandle, next: &RunHandle) {
    total.num_turns = add_opt(total.num_turns, next.num_turns);
    total.duration_ms = add_opt(total.duration_ms, next.duration_ms);
    total.input_tokens = add_opt(total.input_tokens, next.input_tokens);
    total.output_tokens = add_opt(total.output_tokens, next.output_tokens);
    total.cache_read_input_tokens =
        add_opt(total.cache_read_input_tokens, next.cache_read_input_tokens);
    total.cache_creation_input_tokens = add_opt(
        total.cache_creation_input_tokens,
        next.cache_creation_input_tokens,
    );
}

/// The step's cost after an attempt that reported `next`, and the cost its session
/// has reported so far.
///
/// `total` is the cost recorded over all attempts until now, and `session_cost` the
/// cost the resumed session last reported (`None` when it reported none, or when
/// there was no earlier attempt to count). `same_session` says whether the attempt
/// ran in the session it resumed.
///
/// Claude Code's `total_cost_usd` covers a resumed session so far, so an attempt in
/// the same session adds only what that cost grew by. An attempt in a new session
/// adds its cost in full. An attempt without a cost leaves the total as it is.
///
/// An older Claude Code may have reported a resumed attempt's cost alone. A
/// session's cost can't go down, so a resumed attempt that reports less than the
/// session's earlier cost can't include it, and is added as that attempt's own
/// cost. This is a heuristic: such an attempt that cost more than all the earlier
/// ones together would be read as a session total. Only current Claude Code, which
/// reports the session's cost so far, is supported.
fn merge_session_cost(
    total: Option<f64>,
    session_cost: Option<f64>,
    same_session: bool,
    next: Option<f64>,
) -> (Option<f64>, Option<f64>) {
    let Some(next_cost) = next else {
        return (total, if same_session { session_cost } else { None });
    };
    let added = match session_cost {
        Some(prev) if same_session && next_cost >= prev => next_cost - prev,
        _ => next_cost,
    };
    (add_opt(total, Some(added)), Some(next_cost))
}

/// Spawn `request`, poll it to completion and interpret its output.
///
/// If the run completed but its output fails schema validation and the run has a
/// session id, the session is resumed (same `run_id`) with a correction prompt,
/// up to [`MAX_OUTPUT_CORRECTION_ATTEMPTS`] times. Runs without a session id
/// (script and cli runtimes) fail immediately, as does any run when `schema` is
/// `None`.
pub fn run_agent_with_output_correction(
    runtime: &dyn AgentRuntime,
    mut request: RuntimeRequest,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
    schema: Option<&OutputSchema>,
) -> Result<AgentRunOutcome, AgentError> {
    let run = spawn_and_poll(runtime, &request, shutdown, step_timeout)?;
    let session_cost = run.cost_usd;
    correct_from(
        runtime,
        &mut request,
        run,
        session_cost,
        shutdown,
        step_timeout,
        schema,
    )
}

/// Reuse the output of an earlier, completed agent run of a step that is being resumed.
///
/// Returns `None` when the caller should start a fresh run instead: the prior run did
/// not complete, has no `result_text`, or its output is still invalid and it has no
/// session to resume. Otherwise:
///
/// - if the captured output now passes `schema`, it is returned with no spawn;
/// - if it still fails and the run has a session id, that session is resumed with the
///   correction prompt (on `request`'s `run_id`), up to
///   [`MAX_OUTPUT_CORRECTION_ATTEMPTS`] times.
///
/// The prior run's metrics are cleared first: the failed attempt already recorded them,
/// so the outcome only carries new spend. The prior run's reported cost is kept as the
/// session's cost so far, so a resumed attempt adds only what the session's cost grew by.
pub fn recover_prior_output(
    runtime: &dyn AgentRuntime,
    request: &mut RuntimeRequest,
    mut prior: RunHandle,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
    schema: &OutputSchema,
) -> Option<Result<AgentRunOutcome, AgentError>> {
    if prior.status != RunStatus::Completed || prior.result_text.is_none() {
        return None;
    }
    let output_ok =
        interpret_agent_output(prior.result_text.as_deref(), Some(schema), true).is_ok();
    if !output_ok && prior.session_id.is_none() {
        return None;
    }
    let prior_id = prior.id.clone();
    let session_cost = prior.cost_usd.take();
    prior.num_turns = None;
    prior.duration_ms = None;
    prior.input_tokens = None;
    prior.output_tokens = None;
    prior.cache_read_input_tokens = None;
    prior.cache_creation_input_tokens = None;
    Some(
        correct_from(
            runtime,
            request,
            prior,
            session_cost,
            shutdown,
            step_timeout,
            Some(schema),
        )
        .map(|mut outcome| {
            outcome.recovered_from = Some(prior_id);
            outcome
        }),
    )
}

/// Run an agent step, first trying to reuse the output of `prior_run_id`, the earlier
/// failed attempt of a step being resumed.
///
/// With a `schema` and a `prior_run_id`, the prior run is loaded through
/// `request.tracker` and handed to [`recover_prior_output`]. Every other case, including
/// a tracker error, a missing row or a prior run with nothing to reuse, falls back to
/// [`run_agent_with_output_correction`] (a fresh run), as before.
pub fn run_agent_resuming_prior(
    runtime: &dyn AgentRuntime,
    mut request: RuntimeRequest,
    prior_run_id: Option<&str>,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
    schema: Option<&OutputSchema>,
) -> Result<AgentRunOutcome, AgentError> {
    if let (Some(prior_id), Some(schema)) = (prior_run_id, schema) {
        match request.tracker.get_run(prior_id) {
            Ok(Some(prior)) => {
                if let Some(outcome) = recover_prior_output(
                    runtime,
                    &mut request,
                    prior,
                    shutdown,
                    step_timeout,
                    schema,
                ) {
                    return outcome;
                }
                tracing::info!(
                    "prior agent run {prior_id} has no reusable output; starting a fresh run"
                );
            }
            Ok(None) => {
                tracing::warn!("prior agent run {prior_id} not found; starting a fresh run");
            }
            Err(e) => {
                tracing::warn!(
                    "failed to load prior agent run {prior_id}: {e}; starting a fresh run"
                );
            }
        }
    }
    run_agent_with_output_correction(runtime, request, shutdown, step_timeout, schema)
}

/// Run an agent step through [`run_agent_resuming_prior`] and turn the outcome into the
/// step's [`ActionOutput`]: on success, the run's metrics plus the correction, recovery
/// and `FLOW_OUTPUT` warning metadata; otherwise an error carrying the run's result text.
/// Shared by the Claude and Gemini executors so the two record the same metadata (#174).
pub fn run_agent_step(
    runtime: &dyn AgentRuntime,
    request: RuntimeRequest,
    prior_run_id: Option<&str>,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
    schema: Option<&OutputSchema>,
    agent_name: &str,
) -> Result<ActionOutput, AgentError> {
    // The model the step asks for, taken before `request` is moved: the workflow's
    // override, or else the agent's own `model:`.
    let model = request.resolved_model().map(str::to_owned);
    let AgentRunOutcome {
        run: completed,
        markers,
        context,
        structured_output,
        correction_attempts,
        recovered_from,
    } = run_agent_resuming_prior(
        runtime,
        request,
        prior_run_id,
        shutdown,
        step_timeout,
        schema,
    )?;

    if completed.status != RunStatus::Completed {
        let detail = completed.result_text.unwrap_or_else(|| {
            format!(
                "agent '{agent_name}' completed with status {:?} but no result text",
                completed.status
            )
        });
        return Err(detail.into());
    }

    let mut metadata = HashMap::new();
    let metrics = [
        (
            metadata_keys::COST_USD,
            completed.cost_usd.map(|v| v.to_string()),
        ),
        (
            metadata_keys::NUM_TURNS,
            completed.num_turns.map(|v| v.to_string()),
        ),
        (
            metadata_keys::DURATION_MS,
            completed.duration_ms.map(|v| v.to_string()),
        ),
        (
            metadata_keys::INPUT_TOKENS,
            completed.input_tokens.map(|v| v.to_string()),
        ),
        (
            metadata_keys::OUTPUT_TOKENS,
            completed.output_tokens.map(|v| v.to_string()),
        ),
        (
            metadata_keys::CACHE_READ_INPUT_TOKENS,
            completed.cache_read_input_tokens.map(|v| v.to_string()),
        ),
        (
            metadata_keys::CACHE_CREATION_INPUT_TOKENS,
            completed.cache_creation_input_tokens.map(|v| v.to_string()),
        ),
    ];
    for (key, value) in metrics {
        if let Some(v) = value {
            metadata.insert(key.to_string(), v);
        }
    }
    if let Some(model) = model {
        metadata.insert(metadata_keys::MODEL.to_string(), model);
    }
    record_correction_attempts(&mut metadata, correction_attempts);
    record_recovery(&mut metadata, recovered_from);
    record_flow_output_warning(&mut metadata, completed.result_text.as_deref(), schema);
    Ok(ActionOutput {
        markers,
        context: Some(context),
        result_text: completed.result_text,
        structured_output,
        metadata,
        child_run_id: None,
    })
}

/// Interpret `run`'s output and, while it fails validation and the run has a session,
/// resume that session with a correction prompt.
///
/// `session_cost` is the cost `run`'s session has reported so far, which can differ
/// from `run.cost_usd` (the cost recorded for the step) when `run` was recovered from
/// a prior run whose metrics were already recorded.
fn correct_from(
    runtime: &dyn AgentRuntime,
    request: &mut RuntimeRequest,
    mut run: RunHandle,
    mut session_cost: Option<f64>,
    shutdown: Option<&Arc<AtomicBool>>,
    step_timeout: Duration,
    schema: Option<&OutputSchema>,
) -> Result<AgentRunOutcome, AgentError> {
    let mut attempts: u32 = 0;

    loop {
        let succeeded = run.status == RunStatus::Completed;
        match interpret_agent_output(run.result_text.as_deref(), schema, succeeded) {
            Ok((markers, context, structured_output)) => {
                return Ok(AgentRunOutcome {
                    run,
                    markers,
                    context,
                    structured_output,
                    correction_attempts: attempts,
                    recovered_from: None,
                });
            }
            Err(error) => {
                let (Some(schema), Some(session_id)) = (schema, run.session_id.clone()) else {
                    return Err(AgentError::Output {
                        error,
                        correction_attempts: 0,
                    });
                };
                if attempts >= MAX_OUTPUT_CORRECTION_ATTEMPTS {
                    return Err(AgentError::Output {
                        error,
                        correction_attempts: attempts,
                    });
                }
                attempts += 1;
                // The text a failed attempt reports, and the prompt quotes, is the
                // output failure as a step would show it.
                let original = AgentError::Output {
                    error,
                    correction_attempts: 0,
                };
                request.prompt = output_correction_prompt(&original.to_string(), schema);
                request.resume_session_id = Some(session_id.clone());
                // A correction run stopped at the turn limit fails with that cause, like
                // the first run; any other failure names the original error.
                let next =
                    spawn_and_poll(runtime, request, shutdown, step_timeout).map_err(|ce| {
                        if ce.failure_cause().is_some() {
                            return ce;
                        }
                        AgentError::Other(format!(
                            "output correction failed: {ce}; original error: {original}"
                        ))
                    })?;
                if next.status != RunStatus::Completed {
                    return Err(AgentError::Other(format!(
                        "output correction run ended with status {:?}; original error: {original}",
                        next.status
                    )));
                }
                // The resumed run overwrites the host's row, so carry the earlier
                // attempts' metrics forward into the new handle. The cost counts a
                // session once; the other metrics are per attempt and summed.
                let same_session = next.session_id.as_deref() == Some(session_id.as_str());
                let (cost, next_session_cost) =
                    merge_session_cost(run.cost_usd, session_cost, same_session, next.cost_usd);
                session_cost = next_session_cost;
                let mut merged = next;
                add_attempt_metrics(&mut merged, &run);
                merged.cost_usd = cost;
                run = merged;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::scripted_handle;
    use runkon_flow::output_schema::{ArrayItems, FieldDef, FieldType};
    use runkon_runtimes::runtime::private::Seal;
    use runkon_runtimes::PollError;
    use std::sync::Mutex;

    #[test]
    fn record_recovery_inserts_prior_run_when_some() {
        let mut metadata = HashMap::new();
        record_recovery(&mut metadata, Some("run-1".to_string()));
        assert_eq!(
            metadata.get(metadata_keys::OUTPUT_RECOVERED_FROM_RUN),
            Some(&"run-1".to_string())
        );
    }

    #[test]
    fn record_recovery_leaves_metadata_empty_when_none() {
        let mut metadata = HashMap::new();
        record_recovery(&mut metadata, None);
        assert!(metadata.is_empty());
    }

    #[test]
    fn record_recovery_preserves_existing_metadata() {
        let mut metadata = HashMap::new();
        metadata.insert("existing".to_string(), "value".to_string());
        record_recovery(&mut metadata, Some("run-2".to_string()));
        assert_eq!(metadata.get("existing"), Some(&"value".to_string()));
        assert_eq!(metadata.len(), 2);
    }

    // Not `test_support::ScriptedRuntime`: these tests assert on the prompt of
    // each spawn and script `PollError` results, which the shared runtime
    // (it records only `resume_session_id` and replays `RunHandle`s) cannot.
    struct ScriptedRuntime {
        requests: Mutex<Vec<(String, Option<String>)>>,
        queue: Mutex<Vec<Result<RunHandle, PollError>>>,
    }

    impl ScriptedRuntime {
        fn new(results: Vec<Result<RunHandle, PollError>>) -> Self {
            let mut q = results;
            q.reverse();
            Self {
                requests: Mutex::new(vec![]),
                queue: Mutex::new(q),
            }
        }
        fn spawns(&self) -> Vec<(String, Option<String>)> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl AgentRuntime for ScriptedRuntime {
        fn spawn_impl(&self, request: &RuntimeRequest, _seal: Seal) -> runkon_runtimes::Result<()> {
            self.requests
                .lock()
                .unwrap()
                .push((request.prompt.clone(), request.resume_session_id.clone()));
            Ok(())
        }
        fn poll(
            &self,
            _run_id: &str,
            _shutdown: Option<&Arc<AtomicBool>>,
            _step_timeout: Duration,
        ) -> Result<RunHandle, PollError> {
            self.queue.lock().unwrap().pop().expect("no queued run")
        }
        fn is_alive(&self, _run: &RunHandle) -> bool {
            false
        }
        fn cancel(&self, _run: &RunHandle) -> runkon_runtimes::Result<()> {
            Ok(())
        }
    }

    fn field(name: &str, field_type: FieldType) -> FieldDef {
        FieldDef {
            name: name.to_string(),
            required: true,
            field_type,
            desc: None,
            examples: None,
        }
    }

    fn schema() -> OutputSchema {
        OutputSchema {
            name: "plan".to_string(),
            fields: vec![field(
                "tasks",
                FieldType::Array {
                    items: ArrayItems::Object(vec![field("id", FieldType::String)]),
                },
            )],
            markers: None,
        }
    }

    fn handle(text: &str, session: Option<&str>, cost: f64, turns: i64) -> RunHandle {
        RunHandle {
            id: "run-1".to_string(),
            session_id: session.map(str::to_string),
            cost_usd: Some(cost),
            num_turns: Some(turns),
            ..scripted_handle(text)
        }
    }

    const BAD: &str =
        "done\n<<<FLOW_OUTPUT>>>\n{\"tasks\":[{\"id\":\"a\"},{}]}\n<<<END_FLOW_OUTPUT>>>";
    const GOOD: &str =
        "fixed\n<<<FLOW_OUTPUT>>>\n{\"tasks\":[{\"id\":\"a\"},{\"id\":\"b\"}]}\n<<<END_FLOW_OUTPUT>>>";

    fn request() -> RuntimeRequest {
        RuntimeRequest {
            run_id: "run-1".to_string(),
            prompt: "original".to_string(),
            ..Default::default()
        }
    }

    fn run(
        rt: &ScriptedRuntime,
        schema: Option<&OutputSchema>,
    ) -> Result<AgentRunOutcome, AgentError> {
        run_agent_with_output_correction(rt, request(), None, Duration::from_secs(1), schema)
    }

    #[test]
    fn corrects_missing_required_field_in_session() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("sess-1"), 0.4, 20)),
            Ok(handle(GOOD, Some("sess-1"), 0.05, 1)),
        ]);
        let s = schema();
        let out = run(&rt, Some(&s)).unwrap();
        assert_eq!(out.correction_attempts, 1);
        let spawns = rt.spawns();
        assert_eq!(spawns.len(), 2);
        assert_eq!(spawns[0].1, None);
        assert_eq!(spawns[1].1.as_deref(), Some("sess-1"));
        assert!(spawns[1].0.contains("Missing required field: 'id'"));
        assert!(out.structured_output.unwrap().contains("\"b\""));
        assert_eq!(out.run.num_turns, Some(21));
        assert!((out.run.cost_usd.unwrap() - 0.45).abs() < 1e-9);
    }

    fn handle_without_cost(text: &str, session: Option<&str>, turns: i64) -> RunHandle {
        RunHandle {
            cost_usd: None,
            ..handle(text, session, 0.0, turns)
        }
    }

    #[test]
    fn three_attempts_in_one_session_record_the_session_cost_once() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("sess-1"), 5.70, 30)),
            Ok(handle(BAD, Some("sess-1"), 5.80, 1)),
            Ok(handle(GOOD, Some("sess-1"), 5.99, 1)),
        ]);
        let s = schema();
        let out = run(&rt, Some(&s)).unwrap();
        assert_eq!(out.correction_attempts, 2);
        assert!(
            (out.run.cost_usd.unwrap() - 5.99).abs() < 1e-9,
            "{:?}",
            out.run.cost_usd
        );
        assert_eq!(out.run.num_turns, Some(32));
    }

    #[test]
    fn attempts_in_two_sessions_record_the_sum_of_the_sessions() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("sess-a"), 1.0, 10)),
            Ok(handle(BAD, Some("sess-a"), 1.2, 1)),
            Ok(handle(GOOD, Some("sess-b"), 0.4, 1)),
        ]);
        let s = schema();
        let out = run(&rt, Some(&s)).unwrap();
        assert_eq!(out.correction_attempts, 2);
        // sess-a cost 1.2 in all, sess-b 0.4.
        assert!(
            (out.run.cost_usd.unwrap() - 1.6).abs() < 1e-9,
            "{:?}",
            out.run.cost_usd
        );
        assert_eq!(out.run.num_turns, Some(12));
    }

    #[test]
    fn an_attempt_without_a_cost_keeps_the_cost_known_before() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("sess-1"), 5.70, 30)),
            Ok(handle_without_cost(GOOD, Some("sess-1"), 1)),
        ]);
        let s = schema();
        let out = run(&rt, Some(&s)).unwrap();
        assert_eq!(out.correction_attempts, 1);
        assert!(
            (out.run.cost_usd.unwrap() - 5.70).abs() < 1e-9,
            "{:?}",
            out.run.cost_usd
        );

        // A later attempt that reports a cost again counts only the session's growth.
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("sess-1"), 5.70, 30)),
            Ok(handle_without_cost(BAD, Some("sess-1"), 1)),
            Ok(handle(GOOD, Some("sess-1"), 5.99, 1)),
        ]);
        let out = run(&rt, Some(&s)).unwrap();
        assert_eq!(out.correction_attempts, 2);
        assert!(
            (out.run.cost_usd.unwrap() - 5.99).abs() < 1e-9,
            "{:?}",
            out.run.cost_usd
        );
        assert_eq!(out.run.num_turns, Some(32));
    }

    #[test]
    fn a_resumed_attempt_reporting_less_than_the_session_is_its_own_cost() {
        // An older Claude Code that reported a resumed attempt's cost alone.
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("sess-1"), 1.0, 10)),
            Ok(handle(GOOD, Some("sess-1"), 0.3, 1)),
        ]);
        let s = schema();
        let out = run(&rt, Some(&s)).unwrap();
        assert!(
            (out.run.cost_usd.unwrap() - 1.3).abs() < 1e-9,
            "{:?}",
            out.run.cost_usd
        );
    }

    #[test]
    fn fails_after_max_corrections() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("s"), 0.1, 1)),
            Ok(handle(BAD, Some("s"), 0.1, 1)),
            Ok(handle(BAD, Some("s"), 0.1, 1)),
        ]);
        let s = schema();
        let err = run(&rt, Some(&s)).unwrap_err();
        assert!(
            matches!(
                err,
                AgentError::Output {
                    correction_attempts: 2,
                    error: crate::error::OutputError::Validation { .. },
                }
            ),
            "{err:?}"
        );
        let err = err.to_string();
        assert!(
            err.contains("after 2 output correction attempt(s)"),
            "{err}"
        );
        assert!(err.contains("Missing required field: 'id'"), "{err}");
        assert_eq!(rt.spawns().len(), 3);
    }

    #[test]
    fn no_session_id_means_no_correction() {
        let rt = ScriptedRuntime::new(vec![Ok(handle(BAD, None, 0.1, 1))]);
        let s = schema();
        let err = run(&rt, Some(&s)).unwrap_err();
        assert!(
            matches!(
                err,
                AgentError::Output {
                    correction_attempts: 0,
                    ..
                }
            ),
            "{err:?}"
        );
        let err = err.to_string();
        assert!(err.starts_with("structured output validation: "), "{err}");
        assert!(!err.contains("correction"), "{err}");
        assert_eq!(rt.spawns().len(), 1);
    }

    #[test]
    fn no_schema_means_no_correction() {
        let rt = ScriptedRuntime::new(vec![Ok(handle(BAD, Some("s"), 0.1, 1))]);
        let out = run(&rt, None).unwrap();
        assert_eq!(out.correction_attempts, 0);
        assert_eq!(rt.spawns().len(), 1);
    }

    #[test]
    fn non_completed_run_is_not_corrected() {
        let mut h = handle(BAD, Some("s"), 0.1, 1);
        h.status = RunStatus::Failed;
        let rt = ScriptedRuntime::new(vec![Ok(h)]);
        let s = schema();
        let out = run(&rt, Some(&s)).unwrap();
        assert_eq!(out.correction_attempts, 0);
        assert!(out.structured_output.is_none());
        assert_eq!(rt.spawns().len(), 1);
    }

    #[test]
    fn non_completed_correction_run_keeps_original_error() {
        let mut failed = handle(GOOD, Some("s"), 0.1, 1);
        failed.status = RunStatus::Failed;
        let rt = ScriptedRuntime::new(vec![Ok(handle(BAD, Some("s"), 0.1, 1)), Ok(failed)]);
        let s = schema();
        let err = run(&rt, Some(&s)).unwrap_err();
        assert!(matches!(err, AgentError::Other(_)), "{err:?}");
        let err = err.to_string();
        assert!(err.contains("Failed"), "{err}");
        assert!(err.contains("Missing required field: 'id'"), "{err}");
    }

    fn recover(
        rt: &ScriptedRuntime,
        prior: RunHandle,
    ) -> Option<Result<AgentRunOutcome, AgentError>> {
        let s = schema();
        recover_prior_output(rt, &mut request(), prior, None, Duration::from_secs(1), &s)
    }

    #[test]
    fn recovery_resumes_prior_session_for_missing_field_without_fresh_run() {
        let rt = ScriptedRuntime::new(vec![Ok(handle(GOOD, Some("sess-1"), 0.05, 1))]);
        let out = recover(&rt, handle(BAD, Some("sess-1"), 0.4, 20))
            .expect("recovery applies")
            .unwrap();
        let spawns = rt.spawns();
        assert_eq!(spawns.len(), 1, "one session-resume spawn, no fresh run");
        assert_eq!(spawns[0].1.as_deref(), Some("sess-1"));
        assert!(spawns[0].0.contains("Missing required field: 'id'"));
        assert_ne!(spawns[0].0, "original");
        assert_eq!(out.correction_attempts, 1);
        assert_eq!(out.recovered_from.as_deref(), Some("run-1"));
        assert!(out.structured_output.unwrap().contains("\"b\""));
        // The prior attempt's metrics were already recorded; only the new run counts.
        assert_eq!(out.run.num_turns, Some(1));
        assert!((out.run.cost_usd.unwrap() - 0.05).abs() < 1e-9);
    }

    #[test]
    fn recovery_counts_only_what_the_session_cost_grew_by() {
        let rt = ScriptedRuntime::new(vec![Ok(handle(GOOD, Some("sess-1"), 0.45, 1))]);
        let out = recover(&rt, handle(BAD, Some("sess-1"), 0.40, 20))
            .expect("recovery applies")
            .unwrap();
        assert_eq!(out.correction_attempts, 1);
        // The prior run recorded its 0.40; the session's cost grew by 0.05.
        assert!(
            (out.run.cost_usd.unwrap() - 0.05).abs() < 1e-9,
            "{:?}",
            out.run.cost_usd
        );
        assert_eq!(out.run.num_turns, Some(1));
    }

    #[test]
    fn recovery_accepts_now_valid_output_without_spawning() {
        let rt = ScriptedRuntime::new(vec![]);
        let out = recover(&rt, handle(GOOD, Some("s"), 0.4, 20))
            .expect("recovery applies")
            .unwrap();
        assert!(rt.spawns().is_empty());
        assert_eq!(out.correction_attempts, 0);
        assert_eq!(out.recovered_from.as_deref(), Some("run-1"));
        assert!(out.structured_output.unwrap().contains("\"b\""));
        assert_eq!(out.run.cost_usd, None);
        assert_eq!(out.run.num_turns, None);
    }

    #[test]
    fn recovery_fails_after_max_corrections() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("s"), 0.1, 1)),
            Ok(handle(BAD, Some("s"), 0.1, 1)),
        ]);
        let err = recover(&rt, handle(BAD, Some("s"), 0.4, 20))
            .expect("recovery applies")
            .unwrap_err();
        assert!(
            matches!(
                err,
                AgentError::Output {
                    correction_attempts: 2,
                    ..
                }
            ),
            "{err:?}"
        );
        assert_eq!(rt.spawns().len(), 2);
    }

    #[test]
    fn recovery_declines_when_nothing_to_reuse() {
        let rt = ScriptedRuntime::new(vec![]);
        for status in [RunStatus::Failed, RunStatus::Cancelled] {
            let mut h = handle(BAD, Some("s"), 0.1, 1);
            h.status = status;
            assert!(recover(&rt, h).is_none());
        }
        let mut no_text = handle(BAD, Some("s"), 0.1, 1);
        no_text.result_text = None;
        assert!(recover(&rt, no_text).is_none());
        assert!(
            recover(&rt, handle(BAD, None, 0.1, 1)).is_none(),
            "invalid output with no session"
        );
        assert!(rt.spawns().is_empty());
    }

    #[test]
    fn records_correction_attempts_only_when_nonzero() {
        let mut m = HashMap::new();
        record_correction_attempts(&mut m, 0);
        assert!(m.is_empty());
        record_correction_attempts(&mut m, 2);
        assert_eq!(m[metadata_keys::OUTPUT_CORRECTION_ATTEMPTS], "2");
    }

    #[test]
    fn correction_poll_failure_keeps_original_error() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("s"), 0.1, 1)),
            Err(PollError::Failed("boom".to_string())),
        ]);
        let s = schema();
        let err = run(&rt, Some(&s)).unwrap_err();
        assert!(matches!(err, AgentError::Other(_)), "{err:?}");
        let err = err.to_string();
        assert!(err.contains("boom"), "{err}");
        assert!(err.contains("Missing required field: 'id'"), "{err}");
    }

    #[test]
    fn a_run_stopped_at_its_turn_limit_fails_with_the_turn_limit() {
        let rt = ScriptedRuntime::new(vec![Err(PollError::TurnCapReached {
            turns: 40,
            limit: 40,
        })]);
        let err = run(&rt, None).unwrap_err();
        assert_eq!(
            err,
            AgentError::TurnLimit {
                turns: 40,
                limit: 40
            }
        );
        assert_eq!(err.to_string(), "turn_cap_reached: 40 turns");
    }

    #[test]
    fn a_correction_run_stopped_at_its_turn_limit_fails_with_the_turn_limit() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("s"), 0.1, 1)),
            Err(PollError::TurnCapReached { turns: 3, limit: 3 }),
        ]);
        let s = schema();
        let err = run(&rt, Some(&s)).unwrap_err();
        assert_eq!(err, AgentError::TurnLimit { turns: 3, limit: 3 });
    }

    #[test]
    fn prompt_quotes_error_and_includes_schema_instructions() {
        let p = output_correction_prompt("In 'tasks[1]': Missing required field: 'id'", &schema());
        assert!(p.contains("Missing required field: 'id'"));
        assert!(p.contains("<<<FLOW_OUTPUT>>>"));
        assert!(p.contains("\"tasks\""));
    }

    #[test]
    fn run_agent_step_records_metrics_and_output_metadata() {
        let rt = ScriptedRuntime::new(vec![
            Ok(handle(BAD, Some("s1"), 1.0, 2)),
            Ok(handle(GOOD, Some("s1"), 0.5, 1)),
        ]);
        let out = run_agent_step(
            &rt,
            request(),
            None,
            None,
            Duration::from_secs(1),
            Some(&schema()),
            "planner",
        )
        .expect("corrected run succeeds");
        assert_eq!(
            out.metadata
                .get(metadata_keys::COST_USD)
                .map(String::as_str),
            Some("1.5")
        );
        assert_eq!(
            out.metadata
                .get(metadata_keys::NUM_TURNS)
                .map(String::as_str),
            Some("3")
        );
        assert_eq!(
            out.metadata
                .get(metadata_keys::OUTPUT_CORRECTION_ATTEMPTS)
                .map(String::as_str),
            Some("1")
        );
        assert!(!out
            .metadata
            .contains_key(metadata_keys::OUTPUT_RECOVERED_FROM_RUN));
        assert!(out.structured_output.is_some());
        assert_eq!(out.result_text.as_deref(), Some(GOOD));
        assert!(out.child_run_id.is_none());
    }

    #[test]
    fn run_agent_step_records_the_model_the_step_asked_for() {
        let model_of = |request: RuntimeRequest| {
            let rt = ScriptedRuntime::new(vec![Ok(handle(GOOD, Some("s1"), 0.5, 1))]);
            run_agent_step(
                &rt,
                request,
                None,
                None,
                Duration::from_secs(1),
                Some(&schema()),
                "planner",
            )
            .expect("run succeeds")
            .metadata
            .get(metadata_keys::MODEL)
            .cloned()
        };
        let with = |model: Option<&str>, agent_model: Option<&str>| {
            let mut req = request();
            req.model = model.map(str::to_string);
            req.agent_def.model = agent_model.map(str::to_string);
            req
        };
        // The workflow's override wins over the agent's own model.
        assert_eq!(
            model_of(with(Some("sonnet"), Some("haiku"))).as_deref(),
            Some("sonnet")
        );
        // Only the agent's frontmatter model.
        assert_eq!(
            model_of(with(None, Some("haiku"))).as_deref(),
            Some("haiku")
        );
        // Neither: the key is left out.
        assert_eq!(model_of(with(None, None)), None);
    }

    #[test]
    fn run_agent_step_fails_with_the_result_text_or_a_status_message() {
        let failed = |text: Option<&str>| RunHandle {
            status: RunStatus::Failed,
            result_text: text.map(str::to_string),
            ..handle("", None, 0.0, 0)
        };
        let rt = ScriptedRuntime::new(vec![Ok(failed(Some("boom")))]);
        let err = run_agent_step(
            &rt,
            request(),
            None,
            None,
            Duration::from_secs(1),
            None,
            "planner",
        )
        .expect_err("failed run");
        assert!(err.to_string().contains("boom"), "unexpected error: {err}");

        let rt = ScriptedRuntime::new(vec![Ok(failed(None))]);
        let err = run_agent_step(
            &rt,
            request(),
            None,
            None,
            Duration::from_secs(1),
            None,
            "planner",
        )
        .expect_err("failed run without text");
        assert!(
            err.to_string()
                .contains("agent 'planner' completed with status Failed but no result text"),
            "unexpected error: {err}"
        );
    }
}
