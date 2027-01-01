pub const STEP_ROLE_FOREACH: &str = "foreach";
pub const STEP_ROLE_WORKFLOW: &str = "workflow";
pub const STEP_ROLE_GATE: &str = "gate";
pub const STEP_ROLE_AGENT: &str = "agent";
pub const STEP_ROLE_SCRIPT: &str = "script";
/// Role of the completed row a `while` / `do … while` loop records when it leaves on
/// its cost ceiling with `on_max_cost = continue` (#257). Its step name is
/// `<step>.<marker>:over_budget`, so a resumed run doesn't enter the loop again.
pub const STEP_ROLE_LOOP: &str = "loop";

/// Column list for `workflow_runs` SELECT queries (used by row mappers in both
/// conductor-core and runkon-flow). Single source of truth — importers use
/// `runkon_flow::constants::RUN_COLUMNS` or `pub use` re-export.
pub const RUN_COLUMNS: &str = "id, workflow_name, parent_run_id, status, dry_run, trigger, \
     started_at, ended_at, result_summary, definition_snapshot, inputs, \
     parent_workflow_run_id, iteration, blocked_on, \
     total_duration_ms, \
     error, dismissed, workflow_title, owner_token, lease_until, generation, \
     pause_requested_by, pause_reason, pause_requested_at";

/// SQL fragment listing every terminal step status, for use in `IN`/`NOT IN` clauses.
pub const TERMINAL_STATUSES_SQL: &str = "'completed','failed','skipped','timed_out','stopped'";

/// Prefix of the line a script writes to stop its run on purpose.
///
/// A script step that exits **non-zero** with `FLOW_STOP: <reason>` as the last
/// non-empty line of its stderr ends as `stopped` instead of `failed`: the step isn't
/// retried, `on_fail` doesn't run, the `always` block runs with
/// `workflow_status = "stopped"`, and the run ends [`WorkflowRunStatus::Stopped`] with
/// `<reason>` as its `error`. The marker on stdout, on an earlier stderr line, or on a
/// zero exit has no effect, and a plain non-zero exit still fails.
///
/// [`WorkflowRunStatus::Stopped`]: crate::status::WorkflowRunStatus::Stopped
pub const STOP_MARKER: &str = "FLOW_STOP:";

/// Start of the line a script prints to report how far it is.
///
/// A line on stdout or stderr that starts with this marker at its first byte, is at most
/// [`PROGRESS_LINE_MAX_BYTES`] long, and continues with a JSON object such as
/// `{"doing": "UI tests", "done": 43, "total": 74}` (`doing` a string; `done` and `total`
/// optional non-negative integers) becomes the step's
/// [`StepProgress`](crate::types::StepProgress). Such a line is left out of the step's
/// captured output and its log. Any other line, a malformed progress line included, is
/// ordinary output and never fails the step. Progress is for display only.
pub const PROGRESS_MARKER: &str = "<<<PROGRESS>>>";

/// The most often a running script step's progress, wait, last output time and log path
/// are written to its row, and `EngineEvent::StepProgress` and
/// `EngineEvent::StepWaitChanged` are emitted. A new wait for a person is written at once.
/// The last values are always written before the step's terminal update, however recent
/// the previous write.
pub const PROGRESS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

/// How long the engine waits after a step was ended by SIGTERM, SIGINT or SIGHUP (or a
/// script exited 143, 130 or 129) before it records the step. A shutdown that stopped the
/// step stops the engine in that time too, and the step stays `running` for a resume.
pub(crate) const SIGNAL_END_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// How many characters of a progress line's `doing` are kept (the first).
pub const PROGRESS_DOING_MAX_CHARS: usize = 200;

/// The longest line, in bytes and without its line ending, read as a progress line.
/// A longer line is ordinary output.
pub const PROGRESS_LINE_MAX_BYTES: usize = 1024;

/// `step_error` of a step row that ended because its run was cancelled: the row is
/// `failed` (there is no cancelled step status) and this value tells it from a real failure.
pub(crate) const STEP_ERROR_CANCELLED: &str = "cancelled";

/// `result_text` of a cancelled attempt that finished successfully after the cancel.
pub(crate) const RESULT_CANCELLED_AFTER_ATTEMPT: &str = "cancelled after the attempt finished";

/// `result_text` of an attempt whose executor cancelled itself.
pub(crate) const RESULT_EXECUTOR_SHUTDOWN: &str = "executor shutdown requested";

/// Column list for `workflow_run_steps` SELECT queries (used by row mappers in both
/// conductor-core and runkon-flow). Single source of truth — importers use
/// `runkon_flow::constants::STEP_COLUMNS` or `pub use` re-export.
pub const STEP_COLUMNS: &str =
    "id, workflow_run_id, step_name, role, can_commit, condition_expr, status, \
     child_run_id, position, started_at, ended_at, result_text, condition_met, \
     iteration, parallel_group_id, context_out, markers_out, retry_count, \
     gate_type, gate_prompt, gate_timeout, gate_approved_by, gate_approved_at, gate_feedback, \
     structured_output, output_file, gate_options, gate_selections, \
     fan_out_total, fan_out_completed, fan_out_failed, fan_out_skipped, step_error, \
     progress, last_output_at, script_file, script_layer, failure_cause, script_wait, \
     progress_at";

/// Canonical metadata key strings for the agent metric fields (cost, turns, duration,
/// tokens and the model asked for) and the other keys executors set.
/// Writers (`ClaudeAgentExecutor`) and readers (`record_step_success`, the usage the engine
/// stores) must use these constants so key names never diverge silently.
pub mod metadata_keys {
    pub const COST_USD: &str = "cost_usd";
    pub const NUM_TURNS: &str = "num_turns";
    pub const DURATION_MS: &str = "duration_ms";
    pub const INPUT_TOKENS: &str = "input_tokens";
    pub const OUTPUT_TOKENS: &str = "output_tokens";
    pub const CACHE_READ_INPUT_TOKENS: &str = "cache_read_input_tokens";
    pub const CACHE_CREATION_INPUT_TOKENS: &str = "cache_creation_input_tokens";
    /// The model an agent step asked for: the workflow's override, or else the agent's
    /// own `model:`. Not set when neither names one. The engine stores it with the
    /// step's usage (`workflow_step_usage.model`).
    pub const MODEL: &str = "model";
    /// Set by an executor whose step completed but whose output wasn't what the
    /// engine asked for (e.g. an agent that ended without a `<<<FLOW_OUTPUT>>>`
    /// block). The engine logs it and stores it as the step's `step_error`.
    pub const OUTPUT_WARNING: &str = "output_warning";
    /// Number of in-session corrections an agent needed before its structured
    /// output passed schema validation. Set only when at least one was made.
    pub const OUTPUT_CORRECTION_ATTEMPTS: &str = "output_correction_attempts";
    /// Id of the earlier agent run whose captured output or session a resumed step
    /// reused instead of starting a fresh run.
    pub const OUTPUT_RECOVERED_FROM_RUN: &str = "output_recovered_from_run";
}

pub const FLOW_OUTPUT_INSTRUCTION: &str = r#"
When you have finished your work, output the following block exactly as the
last thing in your response. Do not include this block in code examples or
anywhere else — only as the final output.

<<<FLOW_OUTPUT>>>
{"markers": [], "context": ""}
<<<END_FLOW_OUTPUT>>>

markers: array of string signals consumed by the workflow engine
         (e.g. ["has_review_issues", "has_critical_issues"])
context: one or two sentence summary of what you did or found,
         passed to the next step as {{prior_context}}
"#;
