//! SQLite-backed implementation of
//! [`WorkflowPersistence`](crate::traits::persistence::WorkflowPersistence) (Phase 4 step 4.3).
//!
//! Gated on the `sqlite` cargo feature. The module is fully self-contained:
//! row mappers, column constants, and the small set of gate / json helpers
//! all live here so a harness only needs to enable `sqlite` to get a
//! production-ready persistence backend without writing any SQL itself.
//!
//! The tables are described without SQLite's syntax in
//! `docs/storage/workflow-tables.md`, for hosts that write another backend.
//!
//! Each method that writes in more than one statement, or reads before it writes and needs
//! that read to hold, runs in one transaction that takes the write lock up front
//! (`BEGIN IMMEDIATE`). A deferred transaction that reads first holds only a read snapshot:
//! when another connection commits before its first write, SQLite refuses the write at once
//! with `SQLITE_BUSY_SNAPSHOT` ("database is locked"), without waiting for the busy timeout.
//! With the lock taken first, the method waits for the busy timeout instead. Every
//! transaction the store opens comes from one private helper, `write_tx`.
//!
//! Inside a transaction the host opened on the shared connection, the helper opens a
//! savepoint, and the write lock is the host's: a host that reads before it calls the store
//! begins its own transaction with `BEGIN IMMEDIATE`. A method that writes in one statement
//! runs it on its own, and a method that only reads takes no write lock. The migration adds
//! a missing column in a transaction that holds the write lock, and takes none for a table
//! that lacks no column.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Utc};
use rusqlite::{named_params, Connection, OptionalExtension};

use crate::constants::{RUN_COLUMNS, STEP_COLUMNS, TERMINAL_STATUSES_SQL};
use crate::engine_error::EngineError;
use crate::extensions::Extensions;
use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
use crate::traits::gate_approval_store::{
    gate_approval_state_from_fields, gate_unanswerable_reason, GateAnswer, GateApprovalState,
    GateDecisionStore,
};
use crate::traits::persistence::{
    check_list_args, fence_holds, lease_expiry, lease_lost, recompute_ancestor_waits,
    refuse_waiting_status, run_not_found, waiting_on_json, walk_descendants, AncestorState,
    AncestorWait, AncestorWaitStore, FanOutItemRow, FanOutItemStatus, FanOutItemUpdate,
    FanOutStore, LeaseStore, NewRun, NewStep, PauseWrite, RunFilter, RunParent, RunStatusWrite,
    RunStore, StepProgressUpdate, StepStore, StepUpdate, ACTIVE_RUNS_LIMIT, MAX_ANCESTOR_DEPTH,
};
use crate::traits::schema::{newer_schema_error, SchemaStore, SchemaVersions, FLOW_SCHEMA_VERSION};
use crate::types::{
    extract_workflow_title, GateWait, NewRunWait, PauseRequest, RunSummary, RunWaitKind,
    RunWaitRow, ScriptWait, StepFailureCause, StepProgress, StepUsage, StepUsageRow, UsageTotals,
    WaitingOn, WorkflowRun, WorkflowRunStep,
};

/// A caller's `now` in SQLite's own text form, `YYYY-MM-DD HH:MM:SS` (UTC), for
/// `lease_until`. Both the stored value and the expiry check use this one format, so
/// they compare correctly as text, including against rows older builds wrote with
/// SQLite's `datetime` function and against hosts that read `lease_until`.
fn sqlite_time(now: DateTime<Utc>) -> String {
    now.format("%Y-%m-%d %H:%M:%S").to_string()
}

/// `s.`-prefixed variant of [`STEP_COLUMNS`] for queries that JOIN additional
/// context tables (workflow_runs, worktrees, etc.) and need disambiguated column
/// references. Computed once at first access.
static STEP_COLUMNS_WITH_PREFIX: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    STEP_COLUMNS
        .split(", ")
        .map(|c| format!("s.{c}"))
        .collect::<Vec<_>>()
        .join(", ")
});

/// The run columns [`RunStore::list_runs`] reads: [`RUN_COLUMNS`] without
/// `definition_snapshot`, plus whether the run has one. Computed once at first access.
static RUN_SUMMARY_COLUMNS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let columns = RUN_COLUMNS
        .split(", ")
        .map(str::trim)
        .filter(|c| !c.is_empty() && *c != "definition_snapshot")
        .collect::<Vec<_>>()
        .join(", ");
    format!("{columns}, definition_snapshot IS NOT NULL AS has_definition_snapshot")
});

/// The `SELECT` [`RunStore::list_runs`] runs, with its bound values in order. `after` is
/// the cursor already checked and in canonical form. Shared with the test that checks
/// the query's plan, so the test checks the query the method runs.
///
/// Several statuses run one `status = ?` branch each, joined by `UNION ALL`: a single
/// `status IN (...)` would read and sort every matching run to find the newest ids.
/// Each branch stops at `limit`, so the outer sort sees at most `limit` rows per status.
///
/// With `with_usage`, the page is wrapped in a CTE (materialized, so it is read once)
/// and joined to one grouped read of `workflow_step_usage`, restricted to the page's ids,
/// for each run's own usage totals (`usage_*` columns): one read for the page, not one
/// per run. Without it (a host database without the table), the page is read alone.
fn list_runs_query(
    filter: &RunFilter,
    after: Option<&str>,
    limit: usize,
    with_usage: bool,
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value;
    // `limit` is at most LIST_RUNS_LIMIT, checked by the caller, so it fits an i64.
    let limit = Value::Integer(limit as i64);
    let created_floor = filter.created_since_floor();
    let mut params: Vec<Value> = Vec::new();
    // With a parent given, its index finds the few children; a `+` keeps SQLite off the
    // status and name indexes, which would read most of the runs.
    let by_parent = matches!(filter.parent, RunParent::ChildrenOf(_));
    let mut select = |status: Option<&str>| {
        let mut conditions: Vec<&str> = Vec::new();
        if !filter.include_dismissed {
            conditions.push("dismissed = 0");
        }
        if let Some(status) = status {
            conditions.push(if by_parent {
                "+status = ?"
            } else {
                "status = ?"
            });
            params.push(Value::Text(status.to_string()));
        }
        if let Some(name) = &filter.workflow_name {
            conditions.push(if by_parent {
                "+workflow_name = ?"
            } else {
                "workflow_name = ?"
            });
            params.push(Value::Text(name.clone()));
        }
        match &filter.parent {
            RunParent::Any => {}
            RunParent::RootsOnly => conditions.push("parent_workflow_run_id IS NULL"),
            RunParent::ChildrenOf(parent) => {
                conditions.push("parent_workflow_run_id = ?");
                params.push(Value::Text(parent.clone()));
            }
        }
        if let Some(floor) = &created_floor {
            conditions.push("id >= ?");
            params.push(Value::Text(floor.clone()));
        }
        if let Some((name, value)) = &filter.input {
            // `json_valid` first: a malformed `inputs` value is a non-match, not an error.
            conditions.push(
                "CASE WHEN json_valid(inputs) THEN EXISTS (SELECT 1 FROM json_each(inputs) \
                 WHERE json_each.key = ? AND json_each.value = ?) ELSE 0 END",
            );
            params.push(Value::Text(name.clone()));
            params.push(Value::Text(value.clone()));
        }
        if let Some(after) = after {
            conditions.push("id < ?");
            params.push(Value::Text(after.to_string()));
        }
        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        };
        params.push(limit.clone());
        format!(
            "SELECT {} FROM workflow_runs{where_clause} ORDER BY id DESC LIMIT ?",
            *RUN_SUMMARY_COLUMNS
        )
    };
    // A status named twice would list its runs twice.
    let mut statuses: Vec<String> = filter.statuses.iter().map(|s| s.to_string()).collect();
    statuses.sort();
    statuses.dedup();
    let sql = if statuses.len() <= 1 {
        select(statuses.first().map(String::as_str))
    } else {
        let branches: Vec<String> = statuses
            .iter()
            .map(|status| format!("SELECT * FROM ({})", select(Some(status))))
            .collect();
        params.push(limit.clone());
        format!("{} ORDER BY id DESC LIMIT ?", branches.join(" UNION ALL "))
    };
    if !with_usage {
        return (sql, params);
    }
    let sql = format!(
        "WITH page AS MATERIALIZED ({sql}) \
         SELECT page.*, u.cost_usd AS usage_cost_usd, u.input_tokens AS usage_input_tokens, \
         u.output_tokens AS usage_output_tokens, \
         u.cache_read_tokens AS usage_cache_read_tokens, \
         u.cache_write_tokens AS usage_cache_write_tokens \
         FROM page LEFT JOIN (\
         SELECT run_id, {USAGE_SUMS_SQL} \
         FROM workflow_step_usage WHERE run_id IN (SELECT id FROM page) GROUP BY run_id\
         ) AS u ON u.run_id = page.id \
         ORDER BY page.id DESC"
    );
    (sql, params)
}

/// The summed usage columns, named as in `workflow_step_usage`. `SUM` over no rows, or
/// over only nulls, is null, which reads as `None`.
const USAGE_SUMS_SQL: &str = "SUM(cost_usd) AS cost_usd, SUM(input_tokens) AS input_tokens, \
     SUM(output_tokens) AS output_tokens, SUM(cache_read_tokens) AS cache_read_tokens, \
     SUM(cache_write_tokens) AS cache_write_tokens";

/// The column list `step_usage` reads, in [`row_to_usage`]'s order.
const USAGE_COLUMNS: &str = "id, run_id, step_id, attempt, model, input_tokens, output_tokens, \
     cache_read_tokens, cache_write_tokens, cost_usd, recorded_at";

/// The most run ids one `run_usage` query binds; a larger tree is summed in chunks.
/// Below SQLite's oldest default variable limit (999).
const USAGE_ID_CHUNK: usize = 500;

/// Lease fence shared by the terminal update, the already-terminal check and the output
/// backfill: the write only applies while the run's generation matches the caller's.
const GENERATION_FENCE_SQL: &str = "(SELECT generation FROM workflow_runs \
     WHERE id = workflow_run_steps.workflow_run_id) = :generation";

/// Precomputed SQL for the terminal-status UPDATE in `update_step`. Allocated once so
/// the hot-path call site carries no per-invocation heap cost.
static SQL_UPDATE_TERMINAL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "UPDATE workflow_run_steps SET status = :status, \
         child_run_id = COALESCE(:child_run_id, child_run_id), \
         ended_at = :ended_at, result_text = :result_text, context_out = :context_out, \
         markers_out = :markers_out, \
         retry_count = COALESCE(:retry_count, retry_count), \
         structured_output = :structured_output, step_error = :step_error, \
         failure_cause = :failure_cause, script_wait = NULL, \
         output_file = COALESCE(:output_file, output_file) \
         WHERE id = :id \
         AND {GENERATION_FENCE_SQL} \
         AND (status NOT IN ({TERMINAL_STATUSES_SQL}) OR {REJECTED_GATE_CONTINUING_SQL})"
    )
});

/// The one terminal row a terminal write may replace: a gate that `reject_gate` recorded
/// as `failed` (a rejecter in `gate_approved_by`, no `gate_approved_at`), which the engine
/// completes when the gate has `on_reject = continue` (#247). The engine never writes
/// `completed` to a rejected gate otherwise.
const REJECTED_GATE_CONTINUING_SQL: &str = "(:status = 'completed' AND status = 'failed' \
     AND gate_type IS NOT NULL AND gate_approved_by IS NOT NULL AND gate_approved_at IS NULL)";

/// Precomputed SQL for the already-terminal disambiguation check in `update_step`.
static SQL_CHECK_TERMINAL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT 1 FROM workflow_run_steps \
         WHERE id = :id \
         AND {GENERATION_FENCE_SQL} \
         AND status IN ({TERMINAL_STATUSES_SQL})"
    )
});

/// Precomputed SQL for `set_step_progress`: replaces the five live columns of a running
/// step, fenced by generation.
static SQL_SET_STEP_PROGRESS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "UPDATE workflow_run_steps SET output_file = :output_file, progress = :progress, \
         progress_at = :progress_at, last_output_at = :last_output_at, \
         script_wait = :script_wait \
         WHERE id = :id AND status = 'running' AND {GENERATION_FENCE_SQL}"
    )
});

/// Precomputed SQL for the disambiguation in `set_step_progress`: one row (whether the
/// fence holds) when the step exists, none when it doesn't.
static SQL_STEP_FENCE_HOLDS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!("SELECT COALESCE({GENERATION_FENCE_SQL}, 0) FROM workflow_run_steps WHERE id = :id")
});

/// Precomputed SQL for the output backfill in `update_step`. Fills output columns on a
/// `completed` row only when all three are NULL (the signature of `bulk_recover_steps`);
/// never touches status, `result_text`, `ended_at` or `step_error`.
static SQL_BACKFILL_OUTPUTS: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "UPDATE workflow_run_steps SET \
         context_out = COALESCE(context_out, :context_out), \
         markers_out = COALESCE(markers_out, :markers_out), \
         structured_output = COALESCE(structured_output, :structured_output) \
         WHERE id = :id \
         AND {GENERATION_FENCE_SQL} \
         AND status = 'completed' \
         AND context_out IS NULL AND markers_out IS NULL AND structured_output IS NULL"
    )
});

// ---------------------------------------------------------------------------
// Row mappers (rusqlite::Row → runkon-flow type)
// ---------------------------------------------------------------------------

fn json_or_warn<T: serde::de::DeserializeOwned + Default>(
    json: Option<&str>,
    context: impl FnOnce() -> String,
) -> T {
    match json {
        None => T::default(),
        Some(s) => serde_json::from_str(s).unwrap_or_else(|e| {
            tracing::warn!("{}: {e}", context());
            T::default()
        }),
    }
}

/// A stored `blocked_on` value as a `WaitingOn`, with an empty `run_id` or `since` filled
/// from the run. A malformed value is logged and reads as no wait.
fn read_waiting_on(json: Option<&str>, run_id: &str, started_at: &str) -> Option<WaitingOn> {
    match WaitingOn::from_stored_json(json?) {
        Ok(mut w) => {
            w.fill_missing(run_id, started_at);
            Some(w)
        }
        Err(e) => {
            tracing::warn!("Malformed blocked_on JSON in workflow run {run_id}: {e}");
            None
        }
    }
}

/// The pause columns of a run row: a request when `pause_requested_by` is set.
fn read_pause(row: &rusqlite::Row) -> rusqlite::Result<Option<PauseRequest>> {
    let by: Option<String> = row.get("pause_requested_by")?;
    let Some(by) = by else {
        return Ok(None);
    };
    Ok(Some(PauseRequest {
        by,
        reason: row.get("pause_reason")?,
        requested_at: row
            .get::<_, Option<String>>("pause_requested_at")?
            .unwrap_or_default(),
    }))
}

/// A run row read with [`RUN_COLUMNS`].
fn row_to_run(row: &rusqlite::Row) -> rusqlite::Result<WorkflowRun> {
    let definition_snapshot: Option<String> = row.get("definition_snapshot")?;
    let summary = row_to_summary(row, definition_snapshot.is_some())?;
    Ok(summary.into_run(definition_snapshot))
}

/// A run row read with [`RUN_SUMMARY_COLUMNS`], for [`RunStore::list_runs`].
fn row_to_listed_run(row: &rusqlite::Row) -> rusqlite::Result<RunSummary> {
    let has_definition_snapshot: bool = row.get("has_definition_snapshot")?;
    let mut summary = row_to_summary(row, has_definition_snapshot)?;
    summary.cost_usd = row.get("usage_cost_usd")?;
    summary.input_tokens = row.get("usage_input_tokens")?;
    summary.output_tokens = row.get("usage_output_tokens")?;
    summary.cache_read_tokens = row.get("usage_cache_read_tokens")?;
    summary.cache_write_tokens = row.get("usage_cache_write_tokens")?;
    Ok(summary)
}

/// A row of the page query run without `workflow_step_usage` (see [`has_usage_table`]):
/// no totals.
fn row_to_listed_run_without_usage(row: &rusqlite::Row) -> rusqlite::Result<RunSummary> {
    let has_definition_snapshot: bool = row.get("has_definition_snapshot")?;
    row_to_summary(row, has_definition_snapshot)
}

/// A `workflow_step_usage` row read with [`USAGE_COLUMNS`].
fn row_to_usage(row: &rusqlite::Row) -> rusqlite::Result<StepUsageRow> {
    Ok(StepUsageRow {
        id: row.get("id")?,
        run_id: row.get("run_id")?,
        step_id: row.get("step_id")?,
        attempt: row.get("attempt")?,
        usage: StepUsage {
            model: row.get("model")?,
            input_tokens: row.get("input_tokens")?,
            output_tokens: row.get("output_tokens")?,
            cache_read_tokens: row.get("cache_read_tokens")?,
            cache_write_tokens: row.get("cache_write_tokens")?,
            cost_usd: row.get("cost_usd")?,
        },
        recorded_at: row.get("recorded_at")?,
    })
}

/// The columns [`row_to_run`] and [`row_to_listed_run`] share: every run column but
/// `definition_snapshot`.
fn row_to_summary(
    row: &rusqlite::Row,
    has_definition_snapshot: bool,
) -> rusqlite::Result<RunSummary> {
    let id: String = row.get("id")?;
    let dry_run_int: i64 = row.get("dry_run")?;
    let inputs_json: Option<String> = row.get("inputs")?;
    let inputs: HashMap<String, String> = json_or_warn(inputs_json.as_deref(), || {
        format!("Malformed inputs JSON in workflow run {id}")
    });
    let started_at: String = row.get("started_at")?;
    // The `blocked_on` column holds the run's `WaitingOn`. A value stored before
    // `WaitingOn` existed has no `run_id` or `since`: they are the run's own.
    let blocked_on_json: Option<String> = row.get("blocked_on")?;
    let waiting_on = read_waiting_on(blocked_on_json.as_deref(), &id, &started_at);
    let dismissed_int: i64 = row.get("dismissed")?;
    let workflow_title: Option<String> = row.get("workflow_title")?;
    let pause = read_pause(row)?;
    Ok(RunSummary {
        id,
        workflow_name: row.get("workflow_name")?,
        parent_run_id: row.get("parent_run_id")?,
        status: row.get("status")?,
        dry_run: dry_run_int != 0,
        trigger: row.get("trigger")?,
        started_at,
        ended_at: row.get("ended_at")?,
        result_summary: row.get("result_summary")?,
        error: row.get("error")?,
        has_definition_snapshot,
        inputs,
        parent_workflow_run_id: row.get("parent_workflow_run_id")?,
        iteration: row.get("iteration")?,
        waiting_on,
        workflow_title,
        total_duration_ms: row.get("total_duration_ms")?,
        dismissed: dismissed_int != 0,
        pause,
        // Only `list_runs` reads usage, in `row_to_listed_run`.
        cost_usd: None,
        input_tokens: None,
        output_tokens: None,
        cache_read_tokens: None,
        cache_write_tokens: None,
        extensions: Extensions::default(),
        owner_token: row.get("owner_token")?,
        lease_until: row.get("lease_until")?,
        generation: row.get("generation")?,
    })
}

fn row_to_step(row: &rusqlite::Row) -> rusqlite::Result<WorkflowRunStep> {
    let can_commit_int: i64 = row.get("can_commit")?;
    let condition_met_int: Option<i64> = row.get("condition_met")?;
    Ok(WorkflowRunStep {
        id: row.get("id")?,
        workflow_run_id: row.get("workflow_run_id")?,
        step_name: row.get("step_name")?,
        role: row.get("role")?,
        can_commit: can_commit_int != 0,
        condition_expr: row.get("condition_expr")?,
        status: row.get("status")?,
        child_run_id: row.get("child_run_id")?,
        position: row.get("position")?,
        started_at: row.get("started_at")?,
        ended_at: row.get("ended_at")?,
        result_text: row.get("result_text")?,
        condition_met: condition_met_int.map(|v| v != 0),
        iteration: row.get("iteration")?,
        parallel_group_id: row.get("parallel_group_id")?,
        context_out: row.get("context_out")?,
        markers_out: row.get("markers_out")?,
        retry_count: row.get("retry_count")?,
        gate_type: row.get("gate_type")?,
        gate_prompt: row.get("gate_prompt")?,
        gate_timeout: row.get("gate_timeout")?,
        gate_approved_by: row.get("gate_approved_by")?,
        gate_approved_at: row.get("gate_approved_at")?,
        gate_feedback: row.get("gate_feedback")?,
        structured_output: row.get("structured_output")?,
        output_file: row.get("output_file")?,
        gate_options: row.get("gate_options")?,
        gate_selections: row.get("gate_selections")?,
        fan_out_total: row.get("fan_out_total")?,
        fan_out_completed: row.get::<_, Option<i64>>("fan_out_completed")?.unwrap_or(0),
        fan_out_failed: row.get::<_, Option<i64>>("fan_out_failed")?.unwrap_or(0),
        fan_out_skipped: row.get::<_, Option<i64>>("fan_out_skipped")?.unwrap_or(0),
        step_error: row.get("step_error")?,
        progress: read_json_column(row, "progress", "progress", |j| {
            serde_json::from_str::<StepProgress>(j).ok()
        })?,
        last_output_at: row.get("last_output_at")?,
        script_file: row.get("script_file")?,
        script_layer: row.get("script_layer")?,
        failure_cause: read_json_column(
            row,
            "failure_cause",
            "failure_cause",
            StepFailureCause::from_json,
        )?,
        script_wait: read_json_column(row, "script_wait", "script_wait", ScriptWait::from_json)?,
        progress_at: row.get("progress_at")?,
    })
}

/// A step row's optional JSON TEXT column, parsed by `parse`. A value that doesn't parse
/// is logged with `what` and reads as none: these columns are for display and must never
/// fail a read.
fn read_json_column<T>(
    row: &rusqlite::Row,
    column: &str,
    what: &str,
    parse: impl FnOnce(&str) -> Option<T>,
) -> rusqlite::Result<Option<T>> {
    let json: Option<String> = row.get(column)?;
    let Some(json) = json else {
        return Ok(None);
    };
    match parse(&json) {
        Some(value) => Ok(Some(value)),
        None => {
            let id: String = row.get("id")?;
            tracing::warn!("Unreadable {what} JSON in step {id}: {json}");
            Ok(None)
        }
    }
}

fn row_to_fan_out_item(row: &rusqlite::Row) -> rusqlite::Result<FanOutItemRow> {
    let id: String = row.get("id")?;
    let context_json: Option<String> = row.get("context")?;
    let context = json_or_warn(context_json.as_deref(), || {
        format!("Malformed context JSON in fan-out item {id}")
    });
    Ok(FanOutItemRow {
        id,
        step_run_id: row.get("step_run_id")?,
        item_type: row.get("item_type")?,
        item_id: row.get("item_id")?,
        item_ref: row.get("item_ref")?,
        child_run_id: row.get("child_run_id")?,
        status: row.get("status")?,
        dispatched_at: row.get("dispatched_at")?,
        completed_at: row.get("completed_at")?,
        context,
    })
}

// ---------------------------------------------------------------------------
// Gate helpers
// ---------------------------------------------------------------------------

fn serialize_gate_selections(selections: Option<&[String]>) -> Result<Option<String>, EngineError> {
    match selections {
        None => Ok(None),
        Some(s) => serde_json::to_string(s).map(Some).map_err(|e| {
            EngineError::Persistence(format!("gate selections serialization failed: {e}"))
        }),
    }
}

// ---------------------------------------------------------------------------
// Canonical schema DDL
// ---------------------------------------------------------------------------

/// The single source of truth for the allowed `workflow_run_steps.role` values.
/// A macro, not a const, because `concat!` only accepts literals.
macro_rules! step_roles {
    () => {
        "'actor','reviewer','gate','workflow','script','foreach','agent','loop'"
    };
}

/// The role CHECK clause, built from `step_roles!` so its shape lives in one place.
macro_rules! role_check {
    () => {
        concat!("CHECK (role IN (", step_roles!(), "))")
    };
}

/// The `workflow_runs.status` CHECK clause in [`CANONICAL_SCHEMA_DDL`].
macro_rules! run_status_check {
    () => {
        "CHECK (status IN (\n                                              'pending','running','completed','failed',\n                                              'cancelled','waiting','needs_resume','cancelling',\n                                              'stopped'\n                                          ))"
    };
}

/// The `workflow_run_steps.status` CHECK clause in [`CANONICAL_SCHEMA_DDL`].
macro_rules! step_status_check {
    () => {
        "CHECK (status IN (\n                              'pending','running','completed','failed',\n                              'skipped','waiting','timed_out','stopped'\n                          ))"
    };
}

/// Engine-essential DDL for the four canonical workflow tables and their
/// indexes. Column set mirrors [`RUN_COLUMNS`] and [`STEP_COLUMNS`] exactly.
/// Conductor-specific extension columns (`worktree_id`, `ticket_id`, etc.) and
/// FK references to conductor-only tables are intentionally excluded so the DDL
/// is portable to non-conductor harnesses.
///
/// The `workflow_run_steps.role` CHECK admits every role the engine writes. The
/// allowed roles are listed once, in `step_roles!`, and this text is built from it:
#[doc = concat!("`", step_roles!(), "`.")]
///
/// `actor` is call and parallel agent steps, `reviewer` is dry-run gates, `loop` is
/// the row a loop writes when it leaves on its cost ceiling (#257), and `agent` is
/// the legacy column default. Hosts that mirror this DDL in their own
/// migrations must widen an older CHECK themselves; [`create_canonical_schema`]
/// does it for tables it finds with one of runkon's older CHECK texts, and refuses a
/// table whose CHECK on one of these columns is narrower than this DDL's. The DDL
/// does not include `runkon_flow_schema_versions`, which [`create_canonical_schema`]
/// creates in addition (see its docs); hosts that mirror this const don't get that
/// table.
///
/// Exposed as a `pub const` for harnesses that prefer to mirror it in an
/// explicit migration file rather than calling [`create_canonical_schema`] at
/// runtime.
pub const CANONICAL_SCHEMA_DDL: &str = concat!(
    "
CREATE TABLE IF NOT EXISTS workflow_runs (
    id                                TEXT    PRIMARY KEY,
    workflow_name                     TEXT    NOT NULL,
    parent_run_id                     TEXT,
    status                            TEXT    NOT NULL DEFAULT 'pending'
                                          ",
    run_status_check!(),
    ",
    dry_run                           INTEGER NOT NULL DEFAULT 0,
    trigger                           TEXT    NOT NULL DEFAULT '',
    started_at                        TEXT    NOT NULL DEFAULT (datetime('now')),
    ended_at                          TEXT,
    result_summary                    TEXT,
    definition_snapshot               TEXT,
    inputs                            TEXT,
    parent_workflow_run_id            TEXT,
    iteration                         INTEGER NOT NULL DEFAULT 0,
    blocked_on                        TEXT,
    total_duration_ms                 INTEGER,
    error                             TEXT,
    dismissed                         INTEGER NOT NULL DEFAULT 0,
    workflow_title                    TEXT,
    owner_token                       TEXT,
    lease_until                       TEXT,
    generation                        INTEGER NOT NULL DEFAULT 0,
    pause_requested_by                TEXT,
    pause_reason                      TEXT,
    pause_requested_at                TEXT
);

CREATE TABLE IF NOT EXISTS workflow_run_steps (
    id                TEXT    PRIMARY KEY,
    workflow_run_id   TEXT    NOT NULL REFERENCES workflow_runs(id),
    step_name         TEXT    NOT NULL DEFAULT '',
    role              TEXT    NOT NULL DEFAULT 'agent'
                          ",
    role_check!(),
    ",
    can_commit        INTEGER NOT NULL DEFAULT 0,
    condition_expr    TEXT,
    status            TEXT    NOT NULL DEFAULT 'pending'
                          ",
    step_status_check!(),
    ",
    child_run_id      TEXT,
    position          INTEGER NOT NULL DEFAULT 0,
    started_at        TEXT,
    ended_at          TEXT,
    result_text       TEXT,
    condition_met     INTEGER,
    iteration         INTEGER NOT NULL DEFAULT 0,
    parallel_group_id TEXT,
    context_out       TEXT,
    markers_out       TEXT,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    gate_type         TEXT,
    gate_prompt       TEXT,
    gate_timeout      TEXT,
    gate_approved_by  TEXT,
    gate_approved_at  TEXT,
    gate_feedback     TEXT,
    structured_output TEXT,
    output_file       TEXT,
    gate_options      TEXT,
    gate_selections   TEXT,
    fan_out_total     INTEGER,
    fan_out_completed INTEGER,
    fan_out_failed    INTEGER,
    fan_out_skipped   INTEGER,
    step_error        TEXT,
    progress          TEXT,
    last_output_at    TEXT,
    script_file       TEXT,
    script_layer      TEXT,
    failure_cause     TEXT,
    script_wait       TEXT,
    progress_at       TEXT
);

CREATE TABLE IF NOT EXISTS workflow_run_step_fan_out_items (
    id            TEXT    PRIMARY KEY,
    step_run_id   TEXT    NOT NULL REFERENCES workflow_run_steps(id),
    item_type     TEXT    NOT NULL,
    item_id       TEXT    NOT NULL,
    item_ref      TEXT    NOT NULL DEFAULT '',
    child_run_id  TEXT,
    status        TEXT    NOT NULL DEFAULT 'pending',
    dispatched_at TEXT,
    completed_at  TEXT,
    context       TEXT,
    UNIQUE (step_run_id, item_type, item_id)
);

CREATE TABLE IF NOT EXISTS workflow_step_usage (
    id                 TEXT    PRIMARY KEY,
    run_id             TEXT    NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    step_id            TEXT    NOT NULL,
    attempt            INTEGER NOT NULL,
    model              TEXT,
    input_tokens       INTEGER,
    output_tokens      INTEGER,
    cache_read_tokens  INTEGER,
    cache_write_tokens INTEGER,
    cost_usd           REAL,
    recorded_at        TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS workflow_run_waits (
    id         TEXT PRIMARY KEY,
    run_id     TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    step_id    TEXT,
    kind       TEXT NOT NULL,
    detail     TEXT NOT NULL,
    started_at TEXT NOT NULL,
    ended_at   TEXT
);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_status
    ON workflow_runs(status);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_parent_workflow_run_id
    ON workflow_runs(parent_workflow_run_id);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_workflow_name_id
    ON workflow_runs(workflow_name, id);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_parent_id
    ON workflow_runs(parent_workflow_run_id, id);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_status_id
    ON workflow_runs(status, id);

CREATE INDEX IF NOT EXISTS idx_workflow_run_steps_run
    ON workflow_run_steps(workflow_run_id);

CREATE INDEX IF NOT EXISTS idx_steps_status_gate
    ON workflow_run_steps(status, gate_type);

CREATE INDEX IF NOT EXISTS idx_workflow_run_steps_child_run_id
    ON workflow_run_steps(child_run_id);

CREATE INDEX IF NOT EXISTS idx_fan_out_items_step
    ON workflow_run_step_fan_out_items(step_run_id, status);

CREATE INDEX IF NOT EXISTS idx_workflow_step_usage_run
    ON workflow_step_usage(run_id);

CREATE INDEX IF NOT EXISTS idx_workflow_run_waits_run
    ON workflow_run_waits(run_id);
"
);

/// The role CHECK clause in [`CANONICAL_SCHEMA_DDL`].
const ROLE_CHECK: &str = role_check!();

/// The role CHECK clause runkon's DDL wrote before #169. SQLite stores the CREATE
/// statement verbatim, so this exact text identifies a legacy runkon-made table.
const LEGACY_ROLE_CHECK: &str = "CHECK (role IN ('agent','gate','foreach','workflow'))";

/// The role CHECK clause runkon's DDL wrote from #169 until #257 (without `'loop'`).
/// This exact text identifies a runkon-made table to widen.
const PRE_257_ROLE_CHECK: &str =
    "CHECK (role IN ('actor','reviewer','gate','workflow','script','foreach','agent'))";

/// The `workflow_runs.status` CHECK clause in [`CANONICAL_SCHEMA_DDL`].
const RUN_STATUS_CHECK: &str = run_status_check!();

/// The `workflow_runs.status` CHECK clause runkon's DDL wrote before #256 (without
/// `'stopped'`). This exact text identifies a runkon-made table to widen.
const LEGACY_RUN_STATUS_CHECK: &str = "CHECK (status IN (\n                                              'pending','running','completed','failed',\n                                              'cancelled','waiting','needs_resume','cancelling'\n                                          ))";

/// The `workflow_run_steps.status` CHECK clause in [`CANONICAL_SCHEMA_DDL`].
const STEP_STATUS_CHECK: &str = step_status_check!();

/// The `workflow_run_steps.status` CHECK clause runkon's DDL wrote before #256
/// (without `'stopped'`).
const LEGACY_STEP_STATUS_CHECK: &str = "CHECK (status IN (\n                              'pending','running','completed','failed',\n                              'skipped','waiting','timed_out'\n                          ))";

/// Records which canonical schema changes have been applied. Kept out of
/// [`CANONICAL_SCHEMA_DDL`] so hosts that mirror the public DDL don't get a table
/// they never fill. A stopgap until #131 settles how canonical schema changes
/// reach hosts. `applied_at` is written by the crate on insert (the default is never
/// used) and is informational: nothing compares it.
const SCHEMA_HISTORY_DDL: &str = "
CREATE TABLE IF NOT EXISTS runkon_flow_schema_versions (
    version     INTEGER PRIMARY KEY,
    description TEXT    NOT NULL,
    applied_at  TEXT    NOT NULL DEFAULT (datetime('now'))
);
";

/// Create the canonical workflow tables (`workflow_runs`,
/// `workflow_run_steps`, `workflow_run_step_fan_out_items`, `workflow_step_usage`,
/// `workflow_run_waits`) and their
/// engine-essential indexes in the given connection.
///
/// Idempotent — uses `CREATE TABLE IF NOT EXISTS`. Safe to call against an
/// already-populated DB (e.g. conductor's, where the tables are managed by
/// conductor's own migrations 020/021).
///
/// It also creates `runkon_flow_schema_versions`, and rebuilds
/// `workflow_runs` and `workflow_run_steps` in place when it finds one of runkon's
/// older CHECK texts (keeping rows, host-added columns, indexes and triggers). That
/// rebuild needs `PRAGMA foreign_keys` off, so it returns an error if called inside
/// an open transaction.
///
/// # What a host may add
///
/// A host may keep its own things in these tables, and runkon-flow keeps them
/// (`docs/storage/workflow-tables.md`, "What a host may add"):
///
/// - A host may add columns (nullable, or with a default), indexes and triggers. It
///   adds no CHECK on runkon-flow's columns, and doesn't change or drop them.
/// - Host columns should start with a prefix of the host's own, so that a later
///   runkon-flow column can't have the same name.
/// - runkon-flow adds columns, tables and indexes, or rebuilds a table in place from
///   its stored text. It never drops a column it doesn't know.
/// - This runs outside a transaction, before the host's own later migrations of
///   these tables.
///
/// Before it writes anything, it compares the values that the table's CHECK on
/// `workflow_runs.status`, `workflow_run_steps.status` and `workflow_run_steps.role`
/// allows with the values this build's DDL allows, after widening runkon's older
/// CHECK texts. More values, another order, other whitespace or no CHECK is
/// accepted.
///
/// This is what [`SchemaStore::migrate`] runs on a [`SqliteWorkflowPersistence`],
/// after refusing a newer schema; hosts that let runkon-flow own the tables call
/// `migrate` instead. Harnesses with a migration runner can either call this
/// directly or mirror [`CANONICAL_SCHEMA_DDL`] in an explicit migration file.
///
/// # Errors
///
/// `EngineError::Persistence`, with nothing written and no version recorded, when a
/// CHECK on `workflow_runs.status`, `workflow_run_steps.status` or
/// `workflow_run_steps.role` would refuse a value runkon-flow writes (the error names
/// the table, the column and the missing values), or can't be read as a list of
/// values (the error gives its text). Also `EngineError::Persistence` when a table
/// needs rebuilding inside an open transaction, or a statement fails.
///
/// # Examples
///
/// ```rust,no_run
/// use std::sync::{Arc, Mutex};
/// use runkon_flow::traits::persistence::prelude::*;
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let conn = rusqlite::Connection::open("workflow.db")?;
/// let p = runkon_flow::SqliteWorkflowPersistence::open_checked(Arc::new(Mutex::new(conn)))?;
/// p.migrate()?;
/// # Ok(())
/// # }
/// ```
pub fn create_canonical_schema(conn: &Connection) -> Result<(), EngineError> {
    refuse_narrower_checks(conn)?;
    conn.execute_batch(CANONICAL_SCHEMA_DDL).map_err(db_err)?;
    conn.execute_batch(SCHEMA_HISTORY_DDL).map_err(db_err)?;
    record_version(conn, 1, "canonical schema")?;
    migrate_v2_widen_step_role_check(conn)?;
    migrate_v3_widen_status_checks(conn)?;
    migrate_v4_add_step_progress_columns(conn)?;
    migrate_v5_list_runs_indexes(conn)?;
    migrate_v6_add_step_script_columns(conn)?;
    migrate_v7_add_wake_counter(conn)?;
    migrate_v8_add_step_usage_table(conn)?;
    migrate_v9_add_run_waits_table(conn)?;
    migrate_v10_add_run_pause_columns(conn)?;
    migrate_v11_add_step_failure_cause_column(conn)?;
    migrate_v12_add_step_script_wait_column(conn)?;
    migrate_v13_add_step_progress_at_column(conn)
}

fn record_version(conn: &Connection, version: i64, description: &str) -> Result<(), EngineError> {
    conn.execute(
        "INSERT OR IGNORE INTO runkon_flow_schema_versions (version, description, applied_at) \
         VALUES (?1, ?2, ?3)",
        rusqlite::params![version, description, sqlite_time(Utc::now())],
    )
    .map(|_| ())
    .map_err(db_err)
}

/// The highest version recorded in `runkon_flow_schema_versions`, or `None` when the
/// table is missing or empty (the database was never migrated).
fn stored_schema_version(conn: &Connection) -> Result<Option<i64>, EngineError> {
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'runkon_flow_schema_versions')",
            [],
            |r| r.get(0),
        )
        .map_err(db_err)?;
    if !has_table {
        return Ok(None);
    }
    conn.query_row(
        "SELECT MAX(version) FROM runkon_flow_schema_versions",
        [],
        |r| r.get(0),
    )
    .map_err(db_err)
}

/// The versions this build expects and `conn` holds.
fn schema_versions(conn: &Connection) -> Result<SchemaVersions, EngineError> {
    Ok(SchemaVersions {
        expected: FLOW_SCHEMA_VERSION,
        stored: stored_schema_version(conn)?,
    })
}

/// Refuse a database whose schema is newer than this build's.
fn refuse_newer_schema(conn: &Connection) -> Result<(), EngineError> {
    let versions = schema_versions(conn)?;
    if versions.is_newer() {
        return Err(newer_schema_error(versions));
    }
    Ok(())
}

const V2_DESCRIPTION: &str = "widen workflow_run_steps.role CHECK (#169)";
const V3_DESCRIPTION: &str =
    "widen workflow_runs.status and workflow_run_steps.status CHECKs for 'stopped' (#256) \
     and workflow_run_steps.role CHECK for 'loop' (#257)";

const V4_DESCRIPTION: &str =
    "add workflow_run_steps.progress and last_output_at for live script progress (#388)";

const V7_DESCRIPTION: &str =
    "add runkon_wake, the counter that wakes the queue runner when a run ends (#390)";

/// v7: create `runkon_wake`, the wake counter this store raises when a run ends or
/// suspends and when a gate is answered (see `runkon_pool::wake`). The queue and pool
/// migrations create the same table, so a database holding any of them has one counter.
fn migrate_v7_add_wake_counter(conn: &Connection) -> Result<(), EngineError> {
    runkon_pool::create_wake_table(conn).map_err(db_err)?;
    record_version(conn, 7, V7_DESCRIPTION)
}

const V8_DESCRIPTION: &str =
    "add workflow_step_usage, each agent step attempt's tokens and cost (#415)";

/// v8: `workflow_step_usage` and its `run_id` index (#415). [`CANONICAL_SCHEMA_DDL`]
/// creates them, also on an existing database (`IF NOT EXISTS`), so this only records
/// the version, as v5 does.
fn migrate_v8_add_step_usage_table(conn: &Connection) -> Result<(), EngineError> {
    record_version(conn, 8, V8_DESCRIPTION)
}

const V9_DESCRIPTION: &str =
    "add workflow_run_waits, pool waits and the gap before a resume (#393)";

/// v9: `workflow_run_waits` and its `run_id` index (#393). [`CANONICAL_SCHEMA_DDL`]
/// creates them, also on an existing database (`IF NOT EXISTS`), so this only records
/// the version, as v8 does.
fn migrate_v9_add_run_waits_table(conn: &Connection) -> Result<(), EngineError> {
    record_version(conn, 9, V9_DESCRIPTION)
}

const V10_DESCRIPTION: &str =
    "add workflow_runs.pause_requested_by, pause_reason and pause_requested_at (#447)";

/// The nullable columns v10 adds to `workflow_runs`, with their types: the pause asked for
/// a run tree, on its root run.
const V10_RUN_COLUMNS: [(&str, &str); 3] = [
    ("pause_requested_by", "TEXT"),
    ("pause_reason", "TEXT"),
    ("pause_requested_at", "TEXT"),
];

/// v10: add the pause columns to `workflow_runs` (#447), each only when the table lacks
/// it, as v4 does for steps. No table is rebuilt and no `CHECK` changes.
fn migrate_v10_add_run_pause_columns(conn: &Connection) -> Result<(), EngineError> {
    add_missing_columns(conn, "workflow_runs", &V10_RUN_COLUMNS)?;
    record_version(conn, 10, V10_DESCRIPTION)
}

const V11_DESCRIPTION: &str =
    "add workflow_run_steps.failure_cause, why a step attempt failed (#493)";

/// The nullable column v11 adds to `workflow_run_steps`, with its type.
const V11_STEP_COLUMNS: [(&str, &str); 1] = [("failure_cause", "TEXT")];

/// v11: add `workflow_run_steps.failure_cause` (#493), the JSON of a failed attempt's
/// [`StepFailureCause`], only when the table lacks it, as v6 does.
fn migrate_v11_add_step_failure_cause_column(conn: &Connection) -> Result<(), EngineError> {
    add_missing_step_columns(conn, &V11_STEP_COLUMNS)?;
    record_version(conn, 11, V11_DESCRIPTION)
}

const V12_DESCRIPTION: &str =
    "add workflow_run_steps.script_wait, what a running script waits for (#482)";

/// The nullable column v12 adds to `workflow_run_steps`, with its type.
const V12_STEP_COLUMNS: [(&str, &str); 1] = [("script_wait", "TEXT")];

/// v12: add `workflow_run_steps.script_wait` (#482), the JSON of what a running script
/// says it waits for ([`ScriptWait`]), only when the table lacks it, as v11 does.
fn migrate_v12_add_step_script_wait_column(conn: &Connection) -> Result<(), EngineError> {
    add_missing_step_columns(conn, &V12_STEP_COLUMNS)?;
    record_version(conn, 12, V12_DESCRIPTION)
}

const V13_DESCRIPTION: &str =
    "add workflow_run_steps.progress_at, when a script's progress last changed (#525)";

/// The nullable column v13 adds to `workflow_run_steps`, with its type.
const V13_STEP_COLUMNS: [(&str, &str); 1] = [("progress_at", "TEXT")];

/// v13: add `workflow_run_steps.progress_at` (#525), when a running script's progress last
/// changed (RFC 3339), only when the table lacks it, as v12 does.
fn migrate_v13_add_step_progress_at_column(conn: &Connection) -> Result<(), EngineError> {
    add_missing_step_columns(conn, &V13_STEP_COLUMNS)?;
    record_version(conn, 13, V13_DESCRIPTION)
}

/// Whether `conn` has the table `name`.
fn has_table(conn: &Connection, name: &str) -> Result<bool, EngineError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [name],
        |r| r.get(0),
    )
    .map_err(db_err)
}

/// Whether `conn` has the `workflow_step_usage` table. A host that mirrors an older
/// [`CANONICAL_SCHEMA_DDL`] in its own migrations may not have it yet: then the usage
/// reads give nothing and a usage write is an error, and `list_runs` keeps working.
fn has_usage_table(conn: &Connection) -> Result<bool, EngineError> {
    has_table(conn, "workflow_step_usage")
}

/// Whether `conn` has the `workflow_run_waits` table. A host that mirrors an older
/// [`CANONICAL_SCHEMA_DDL`] may not have it yet: then no wait is recorded, the wait reads
/// give nothing, `open_run_wait` is an error, and every other write works as before.
fn has_waits_table(conn: &Connection) -> Result<bool, EngineError> {
    has_table(conn, "workflow_run_waits")
}

/// The column list the wait reads use, in [`row_to_run_wait`]'s order.
const WAIT_COLUMNS: &str = "id, run_id, step_id, kind, detail, started_at, ended_at";

/// A `workflow_run_waits` row read with [`WAIT_COLUMNS`].
fn row_to_run_wait(row: &rusqlite::Row) -> rusqlite::Result<RunWaitRow> {
    let kind: String = row.get("kind")?;
    let kind = RunWaitKind::try_from(kind.as_str()).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(
            3,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
        )
    })?;
    Ok(RunWaitRow {
        id: row.get("id")?,
        run_id: row.get("run_id")?,
        step_id: row.get("step_id")?,
        kind,
        detail: row.get("detail")?,
        started_at: row.get("started_at")?,
        ended_at: row.get("ended_at")?,
    })
}

/// Close every open `pool` wait of `run_id` at `now`, on the caller's transaction or
/// savepoint. Does nothing on a database without the table.
fn close_pool_waits_on(conn: &Connection, run_id: &str, now: &str) -> Result<(), EngineError> {
    if !has_waits_table(conn)? {
        return Ok(());
    }
    conn.execute(
        "UPDATE workflow_run_waits SET ended_at = ?2 \
         WHERE run_id = ?1 AND kind = 'pool' AND ended_at IS NULL",
        rusqlite::params![run_id, now],
    )
    .map_err(db_err)?;
    Ok(())
}

/// Open a `pool` wait for `run_id` when `waiting_on` is the run's own pool wait and the
/// run has no open one, on the caller's transaction or savepoint. Does nothing on a
/// database without the table.
fn open_pool_wait_on(
    conn: &Connection,
    run_id: &str,
    waiting_on: &WaitingOn,
) -> Result<(), EngineError> {
    let WaitingOn::Resource {
        run_id: waiting_run,
        pool,
        since,
        ..
    } = waiting_on
    else {
        return Ok(());
    };
    if waiting_run != run_id || !has_waits_table(conn)? {
        return Ok(());
    }
    conn.execute(
        "INSERT INTO workflow_run_waits (id, run_id, step_id, kind, detail, started_at) \
         SELECT ?1, ?2, NULL, 'pool', ?3, ?4 \
         WHERE NOT EXISTS (SELECT 1 FROM workflow_run_waits \
         WHERE run_id = ?2 AND kind = 'pool' AND ended_at IS NULL)",
        rusqlite::params![new_id(), run_id, pool.as_str(), since],
    )
    .map_err(db_err)?;
    Ok(())
}

/// Raise the wake counter inside the caller's transaction or savepoint, after a write that
/// can let something start. A database not yet migrated to v7 has no counter, and then it
/// does nothing.
fn raise_wake(conn: &Connection) -> Result<(), EngineError> {
    runkon_pool::raise_wake(conn).map_err(db_err)
}

/// The nullable columns v4 adds to `workflow_run_steps`, with their types.
const V4_STEP_COLUMNS: [(&str, &str); 2] = [("progress", "TEXT"), ("last_output_at", "TEXT")];

/// v4: add `workflow_run_steps.progress` and `last_output_at` (#388). Each column is
/// added only when the table lacks it, so a table already at v4, or a host table that
/// already has the columns, is left as it is. Adding a nullable column changes no
/// existing column or row.
fn migrate_v4_add_step_progress_columns(conn: &Connection) -> Result<(), EngineError> {
    add_missing_step_columns(conn, &V4_STEP_COLUMNS)?;
    record_version(conn, 4, V4_DESCRIPTION)
}

const V6_DESCRIPTION: &str =
    "add workflow_run_steps.script_file and script_layer for the script a step ran (#389)";

/// The nullable columns v6 adds to `workflow_run_steps`, with their types.
const V6_STEP_COLUMNS: [(&str, &str); 2] = [("script_file", "TEXT"), ("script_layer", "TEXT")];

/// v6: add `workflow_run_steps.script_file` and `script_layer` (#389), each only when
/// the table lacks it, as v4 does.
fn migrate_v6_add_step_script_columns(conn: &Connection) -> Result<(), EngineError> {
    add_missing_step_columns(conn, &V6_STEP_COLUMNS)?;
    record_version(conn, 6, V6_DESCRIPTION)
}

/// Add each of `columns` to `workflow_run_steps` that the table lacks. A nullable column
/// added this way changes no existing column or row.
fn add_missing_step_columns(
    conn: &Connection,
    columns: &[(&str, &str)],
) -> Result<(), EngineError> {
    add_missing_columns(conn, "workflow_run_steps", columns)
}

/// Add each of `columns` to `table` that it lacks. A nullable column added this way changes
/// no existing column or row. `table` and `columns` are fixed names from this file's
/// consts, never user input.
///
/// The columns are read first with no lock: a table that lacks none of them is left as it
/// is, and no write lock is taken (a column is never dropped, so that answer holds). When
/// one is missing, the columns are read again and the missing ones added in one
/// transaction that holds the write lock: [`immediate`] when `conn` is in autocommit mode,
/// otherwise the transaction the caller opened, whose write lock is the caller's to take.
/// A second connection migrating at the same time waits for the lock, then finds the
/// columns there and adds none.
fn add_missing_columns(
    conn: &Connection,
    table: &str,
    columns: &[(&str, &str)],
) -> Result<(), EngineError> {
    if missing_columns(conn, table, columns)?.is_empty() {
        return Ok(());
    }
    if conn.is_autocommit() {
        let tx = immediate(conn)?;
        add_columns_still_missing(&tx, table, columns)?;
        tx.commit().map_err(db_err)
    } else {
        add_columns_still_missing(conn, table, columns)
    }
}

/// Read `table`'s columns again, inside the transaction `conn` holds, and add each of
/// `columns` it still lacks.
fn add_columns_still_missing(
    conn: &Connection,
    table: &str,
    columns: &[(&str, &str)],
) -> Result<(), EngineError> {
    let missing = missing_columns(conn, table, columns)?;
    if missing.is_empty() {
        return Ok(());
    }
    #[cfg(test)]
    tests::after_add_columns_read(table);
    for (column, ty) in missing {
        // Fixed names and types from the consts above, never user input.
        conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {ty}"))
            .map_err(db_err)?;
    }
    Ok(())
}

/// The ones of `columns` that `table` lacks, in their order.
fn missing_columns<'a>(
    conn: &Connection,
    table: &str,
    columns: &[(&'a str, &'a str)],
) -> Result<Vec<(&'a str, &'a str)>, EngineError> {
    let existing: HashSet<String> = {
        let mut stmt = conn
            .prepare("SELECT name FROM pragma_table_info(?1)")
            .map_err(db_err)?;
        let names = stmt
            .query_map([table], |r| r.get(0))
            .map_err(db_err)?
            .collect::<rusqlite::Result<HashSet<String>>>()
            .map_err(db_err)?;
        names
    };
    Ok(columns
        .iter()
        .filter(|(column, _)| !existing.contains(*column))
        .copied()
        .collect())
}

/// v2: rebuild a legacy runkon-made `workflow_run_steps` so its role CHECK admits
/// the roles the engine writes. Tables without the legacy CHECK are not touched (a
/// narrower one was refused before this runs).
fn migrate_v2_widen_step_role_check(conn: &Connection) -> Result<(), EngineError> {
    widen_checks_of_version(conn, 2)?;
    record_version(conn, 2, V2_DESCRIPTION)
}

/// v3: rebuild runkon-made `workflow_runs` and `workflow_run_steps` so their status
/// CHECKs admit `'stopped'` (#256), and so the steps role CHECK admits `'loop'` (#257).
/// Tables without runkon's exact older CHECK text (a host's own schema) are not
/// touched (a narrower one was refused before this runs). Each widening checks the stored SQL again, so a database already at v3
/// is left as it is.
fn migrate_v3_widen_status_checks(conn: &Connection) -> Result<(), EngineError> {
    widen_checks_of_version(conn, 3)?;
    record_version(conn, 3, V3_DESCRIPTION)
}

const V5_DESCRIPTION: &str = "indexes for list_runs (#374)";

/// v5: the `workflow_runs` indexes [`RunStore::list_runs`] reads by, one per filter and
/// ordered by id: `(workflow_name, id)`, `(parent_workflow_run_id, id)` and
/// `(status, id)`. [`CANONICAL_SCHEMA_DDL`] creates them, also on an existing database
/// (`IF NOT EXISTS`); this step records the version.
fn migrate_v5_list_runs_indexes(conn: &Connection) -> Result<(), EngineError> {
    record_version(conn, 5, V5_DESCRIPTION)
}

/// Rebuild `table` with `old_check` replaced by `new_check` when its stored CREATE SQL
/// contains `old_check`; otherwise do nothing. The new table is made from the stored
/// CREATE SQL with only the CHECK clause rewritten, so host-added columns, indexes and
/// triggers survive. Callers record the schema version after the rebuild.
fn widen_table_check(
    conn: &Connection,
    table: &str,
    old_check: &str,
    new_check: &str,
    what: &str,
) -> Result<(), EngineError> {
    let stored = stored_table_sql(conn, table)?;
    let Some(stored) = stored.filter(|sql| sql.contains(old_check)) else {
        return Ok(());
    };
    if !conn.is_autocommit() {
        return Err(EngineError::Persistence(format!(
            "create_canonical_schema must rebuild {table} to widen {what}, which cannot run \
             inside a transaction; call it outside one"
        )));
    }
    let fk_was_on: bool = conn
        .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
        .map_err(db_err)?;
    let legacy_was_on: bool = conn
        .query_row("PRAGMA legacy_alter_table", [], |r| r.get(0))
        .map_err(db_err)?;
    // `legacy_alter_table` keeps the RENAME from re-parsing every view and trigger in
    // the schema, so a host view or trigger on another table that mentions `table`
    // does not fail it while `table` is briefly absent.
    conn.execute_batch("PRAGMA foreign_keys = OFF; PRAGMA legacy_alter_table = ON;")
        .map_err(db_err)?;
    let result = rebuild_table(conn, table, &stored, old_check, new_check);
    let restored = conn
        .execute_batch(&format!(
            "PRAGMA legacy_alter_table = {}; PRAGMA foreign_keys = {};",
            if legacy_was_on { "ON" } else { "OFF" },
            if fk_was_on { "ON" } else { "OFF" },
        ))
        .map_err(db_err);
    match (result, restored) {
        (Err(e), Err(r)) => Err(EngineError::Persistence(format!(
            "{e}; additionally failed to restore pragmas: {r}"
        ))),
        (Err(e), Ok(())) => Err(e),
        (Ok(()), r) => r,
    }
}

fn rebuild_table(
    conn: &Connection,
    table: &str,
    stored: &str,
    old_check: &str,
    new_check: &str,
) -> Result<(), EngineError> {
    let new_table = format!("{table}_new");
    let header = stored.find(table).ok_or_else(|| {
        EngineError::Persistence(format!("{table} CREATE statement has no table name"))
    })?;
    let new_sql = format!(
        "{}{new_table}{}",
        &stored[..header],
        &stored[header + table.len()..]
    )
    .replacen(old_check, new_check, 1);

    // `widen_table_check` has made sure `conn` is in autocommit mode.
    let tx = immediate(conn)?;
    // Violations that predate the rebuild belong to the host; only new ones fail it.
    let violations_before = foreign_key_violations(&tx)?;
    let dependents: Vec<String> = {
        let mut stmt = tx
            .prepare(
                "SELECT sql FROM sqlite_master WHERE tbl_name = ?1 \
                 AND type IN ('index','trigger') AND sql IS NOT NULL",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([table], |r| r.get(0))
            .map_err(db_err)?
            .collect::<rusqlite::Result<Vec<String>>>()
            .map_err(db_err)?;
        rows
    };
    tx.execute_batch(&new_sql).map_err(db_err)?;
    // Table names are the fixed canonical names above, never user input.
    tx.execute_batch(&format!(
        "INSERT INTO {new_table} SELECT * FROM {table};
         DROP TABLE {table};
         ALTER TABLE {new_table} RENAME TO {table};"
    ))
    .map_err(db_err)?;
    for sql in &dependents {
        tx.execute_batch(sql).map_err(db_err)?;
    }
    let violations = foreign_key_violations(&tx)?;
    if violations > violations_before {
        return Err(EngineError::Persistence(format!(
            "{table} rebuild added {} foreign key violation(s); rolled back",
            violations - violations_before
        )));
    }
    tx.commit().map_err(db_err)
}

/// Database-wide count of foreign key violations.
fn foreign_key_violations(conn: &Connection) -> Result<i64, EngineError> {
    conn.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
        r.get(0)
    })
    .map_err(db_err)
}

/// The stored `CREATE TABLE` text of `table`, or `None` when there is no such table.
fn stored_table_sql(conn: &Connection, table: &str) -> Result<Option<String>, EngineError> {
    conn.query_row(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [table],
        |r| r.get(0),
    )
    .optional()
    .map_err(db_err)
}

// ---------------------------------------------------------------------------
// The CHECKs a host's table carries on runkon's enum columns (#473)
// ---------------------------------------------------------------------------

/// The columns whose CHECK [`create_canonical_schema`] compares with this build's:
/// (table, column, this build's CHECK on it).
const CHECKED_COLUMNS: [(&str, &str, &str); 3] = [
    ("workflow_runs", "status", RUN_STATUS_CHECK),
    ("workflow_run_steps", "role", ROLE_CHECK),
    ("workflow_run_steps", "status", STEP_STATUS_CHECK),
];

/// The legacy CHECK texts that the v2 and v3 migrations widen, as
/// (schema version, table, legacy text, current text, label), in the order the
/// migrations apply them. The single source: the migrations run the entries of their
/// version, and [`refuse_narrower_checks`] applies all of them in memory.
const LEGACY_CHECK_WIDENINGS: [(i64, &str, &str, &str, &str); 4] = [
    (
        2,
        "workflow_run_steps",
        LEGACY_ROLE_CHECK,
        ROLE_CHECK,
        "the role CHECK (#169)",
    ),
    (
        3,
        "workflow_runs",
        LEGACY_RUN_STATUS_CHECK,
        RUN_STATUS_CHECK,
        "the status CHECK (#256)",
    ),
    (
        3,
        "workflow_run_steps",
        LEGACY_STEP_STATUS_CHECK,
        STEP_STATUS_CHECK,
        "the status CHECK (#256)",
    ),
    (
        3,
        "workflow_run_steps",
        PRE_257_ROLE_CHECK,
        ROLE_CHECK,
        "the role CHECK (#257)",
    ),
];

/// Run the widenings of schema `version` from [`LEGACY_CHECK_WIDENINGS`].
fn widen_checks_of_version(conn: &Connection, version: i64) -> Result<(), EngineError> {
    for (_, table, old_check, new_check, what) in LEGACY_CHECK_WIDENINGS
        .iter()
        .filter(|(v, ..)| *v == version)
    {
        widen_table_check(conn, table, old_check, new_check, what)?;
    }
    Ok(())
}

/// Refuse a `workflow_runs` or `workflow_run_steps` table whose CHECK on one of
/// [`CHECKED_COLUMNS`] would refuse a value runkon-flow writes, or can't be read as a
/// list of values. It reads the stored `CREATE` text, widens the known legacy CHECKs in
/// memory as the v2/v3 migrations will, and writes nothing. A missing table, or a
/// column with no CHECK, is accepted.
fn refuse_narrower_checks(conn: &Connection) -> Result<(), EngineError> {
    for table in ["workflow_runs", "workflow_run_steps"] {
        let Some(mut sql) = stored_table_sql(conn, table)? else {
            continue;
        };
        for (_, _, old, new, _) in LEGACY_CHECK_WIDENINGS
            .iter()
            .filter(|(_, t, ..)| *t == table)
        {
            sql = sql.replacen(old, new, 1);
        }
        let checks = check_exprs(&sql).map_err(|reason| {
            EngineError::Persistence(format!(
                "runkon-flow can't read the CHECKs of {table}'s stored CREATE statement: {reason}"
            ))
        })?;
        for (_, column, own_check) in CHECKED_COLUMNS.iter().filter(|(t, ..)| *t == table) {
            let wanted = check_values(own_check, column)?;
            for check in checks.iter().filter(|c| names_column(&c.body, column)) {
                let Some(allowed) = as_value_list(&check.body, column) else {
                    return Err(EngineError::Persistence(format!(
                        "{table}.{column} has a CHECK runkon-flow can't read as a list of \
                         values: {}; make it `{column} IN (...)` listing at least the values \
                         runkon-flow writes, or drop it (docs/storage/workflow-tables.md, \
                         \"What a host may add\")",
                        check.text
                    )));
                };
                let missing: Vec<String> = wanted
                    .iter()
                    .filter(|v| !allowed.contains(*v))
                    .map(|v| format!("'{}'", v.replace('\'', "''")))
                    .collect();
                if !missing.is_empty() {
                    return Err(EngineError::Persistence(format!(
                        "{table}.{column} has a CHECK that refuses {}, which runkon-flow \
                         writes; widen it to admit them (docs/storage/workflow-tables.md, \
                         \"What a host may add\")",
                        missing.join(", ")
                    )));
                }
            }
        }
    }
    Ok(())
}

/// The values one of runkon-flow's own CHECK consts allows on `column`.
fn check_values(check: &str, column: &str) -> Result<Vec<String>, EngineError> {
    check_exprs(check)
        .ok()
        .and_then(|checks| checks.first().and_then(|c| as_value_list(&c.body, column)))
        .ok_or_else(|| {
            EngineError::Persistence(format!(
                "runkon-flow's own CHECK on {column} can't be read as a list of values: {check}"
            ))
        })
}

/// A token of SQLite's SQL, as far as reading a CHECK needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlTokenKind {
    /// A `'…'` string literal, with `''` read as one quote.
    Str(String),
    /// An identifier or keyword, ASCII-lowercased as SQLite compares them. `bare` is
    /// false for one quoted with `"…"`, `` `…` `` or `[…]`.
    Ident {
        name: String,
        bare: bool,
    },
    Open,
    Close,
    Comma,
    /// Any other character, such as an operator.
    Punct(char),
}

/// A token with its byte range in the SQL text.
struct SqlToken {
    kind: SqlTokenKind,
    start: usize,
    end: usize,
}

/// One `CHECK (…)` of a CREATE statement.
#[derive(Debug)]
struct CheckExpr {
    /// The source text from `CHECK` to its closing parenthesis.
    text: String,
    /// The tokens inside the parentheses.
    body: Vec<SqlTokenKind>,
}

type SqlChars<'a> = std::iter::Peekable<std::str::CharIndices<'a>>;

/// Read up to the closing `quote`, a doubled one standing for itself.
fn read_quoted(chars: &mut SqlChars<'_>, quote: char, start: usize) -> Result<String, String> {
    let mut text = String::new();
    while let Some((_, c)) = chars.next() {
        if c != quote {
            text.push(c);
        } else if chars.next_if(|&(_, next)| next == quote).is_some() {
            text.push(quote);
        } else {
            return Ok(text);
        }
    }
    Err(format!("unterminated {quote} at byte {start}"))
}

fn is_ident_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
}

/// Split SQL text into tokens, skipping whitespace and comments.
fn lex_sql(sql: &str) -> Result<Vec<SqlToken>, String> {
    let mut tokens = Vec::new();
    let mut chars = sql.char_indices().peekable();
    while let Some((start, c)) = chars.next() {
        let kind = match c {
            c if c.is_whitespace() => continue,
            '-' if chars.next_if(|&(_, next)| next == '-').is_some() => {
                for (_, c) in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
                continue;
            }
            '/' if chars.next_if(|&(_, next)| next == '*').is_some() => {
                let mut prev = '\0';
                let mut closed = false;
                for (_, c) in chars.by_ref() {
                    if prev == '*' && c == '/' {
                        closed = true;
                        break;
                    }
                    prev = c;
                }
                if !closed {
                    return Err(format!("unterminated comment at byte {start}"));
                }
                continue;
            }
            '\'' => SqlTokenKind::Str(read_quoted(&mut chars, '\'', start)?),
            '"' | '`' => SqlTokenKind::Ident {
                name: read_quoted(&mut chars, c, start)?.to_ascii_lowercase(),
                bare: false,
            },
            '[' => {
                let mut name = String::new();
                let mut closed = false;
                for (_, c) in chars.by_ref() {
                    if c == ']' {
                        closed = true;
                        break;
                    }
                    name.push(c);
                }
                if !closed {
                    return Err(format!("unterminated [ at byte {start}"));
                }
                SqlTokenKind::Ident {
                    name: name.to_ascii_lowercase(),
                    bare: false,
                }
            }
            '(' => SqlTokenKind::Open,
            ')' => SqlTokenKind::Close,
            ',' => SqlTokenKind::Comma,
            c if is_ident_char(c) => {
                let mut name = String::from(c);
                while let Some((_, c)) = chars.next_if(|&(_, next)| is_ident_char(next)) {
                    name.push(c);
                }
                SqlTokenKind::Ident {
                    name: name.to_ascii_lowercase(),
                    bare: true,
                }
            }
            c => SqlTokenKind::Punct(c),
        };
        let end = chars.peek().map_or(sql.len(), |&(i, _)| i);
        tokens.push(SqlToken { kind, start, end });
    }
    Ok(tokens)
}

/// Every `CHECK (…)` in `sql`, column and table constraints alike.
fn check_exprs(sql: &str) -> Result<Vec<CheckExpr>, String> {
    let tokens = lex_sql(sql)?;
    let mut checks = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let is_check = matches!(
            &tokens[i].kind,
            SqlTokenKind::Ident { name, bare: true } if name == "check"
        ) && matches!(tokens.get(i + 1).map(|t| &t.kind), Some(SqlTokenKind::Open));
        if !is_check {
            i += 1;
            continue;
        }
        let mut depth = 0usize;
        let mut close = None;
        for (j, token) in tokens.iter().enumerate().skip(i + 1) {
            match token.kind {
                SqlTokenKind::Open => depth += 1,
                SqlTokenKind::Close => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(j);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(close) = close else {
            return Err(format!(
                "unbalanced parentheses in {}",
                &sql[tokens[i].start..]
            ));
        };
        checks.push(CheckExpr {
            text: sql[tokens[i].start..tokens[close].end].to_string(),
            body: tokens[i + 2..close]
                .iter()
                .map(|t| t.kind.clone())
                .collect(),
        });
        i = close + 1;
    }
    Ok(checks)
}

/// Whether a CHECK's tokens name `column` (a whole identifier, not part of one, and not
/// inside a string).
fn names_column(body: &[SqlTokenKind], column: &str) -> bool {
    body.iter()
        .any(|t| matches!(t, SqlTokenKind::Ident { name, .. } if name == column))
}

/// The values of a CHECK whose tokens are exactly `column IN ('a', …)`, or `None` for
/// any other expression.
fn as_value_list(body: &[SqlTokenKind], column: &str) -> Option<Vec<String>> {
    let [SqlTokenKind::Ident { name, .. }, SqlTokenKind::Ident {
        name: keyword,
        bare: true,
    }, SqlTokenKind::Open, rest @ ..] = body
    else {
        return None;
    };
    if name != column || keyword != "in" {
        return None;
    }
    let (SqlTokenKind::Close, items) = rest.split_last()? else {
        return None;
    };
    if items.len().is_multiple_of(2) {
        return None;
    }
    let mut values = Vec::new();
    for (k, token) in items.iter().enumerate() {
        match (k % 2, token) {
            (0, SqlTokenKind::Str(value)) => values.push(value.clone()),
            (1, SqlTokenKind::Comma) => {}
            _ => return None,
        }
    }
    Some(values)
}

// ---------------------------------------------------------------------------
// SqliteWorkflowPersistence
// ---------------------------------------------------------------------------

/// SQLite-backed implementation of
/// [`WorkflowPersistence`](crate::traits::persistence::WorkflowPersistence).
///
/// Wraps a [`rusqlite::Connection`] behind `Arc<Mutex<_>>` so it satisfies the
/// `Send + Sync` requirement of the trait. Each method acquires the lock and
/// runs its own SQL directly against the connection — no manager-layer
/// indirection.
///
/// Open a store with [`open_checked`](Self::open_checked) (or [`open`](Self::open)),
/// which refuses a database whose schema is newer than this build's and never
/// migrates, then call [`SchemaStore::migrate`] at startup to create or upgrade the
/// tables (`workflow_runs`, `workflow_run_steps`, `workflow_run_step_fan_out_items`).
/// Harnesses that manage their own migrations can mirror [`CANONICAL_SCHEMA_DDL`] and
/// wrap their connection with [`from_shared_connection`](Self::from_shared_connection).
/// The tables are described in neutral terms in `docs/storage/workflow-tables.md`.
///
/// ```rust,no_run
/// use std::sync::{Arc, Mutex};
/// use runkon_flow::traits::persistence::prelude::*;
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let conn = Arc::new(Mutex::new(rusqlite::Connection::open("workflow.db")?));
/// let p = runkon_flow::SqliteWorkflowPersistence::open_checked(conn)?;
/// p.migrate()?;
/// # Ok(())
/// # }
/// ```
pub struct SqliteWorkflowPersistence {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteWorkflowPersistence {
    /// Open a new SQLite connection at `path`, configured with sensible defaults
    /// for a workflow store: WAL journal mode, foreign-key enforcement, and a
    /// 5-second busy timeout. Creates the file if it does not exist.
    ///
    /// Most callers in production should construct the connection themselves
    /// (alongside their own schema migrations) and pass it via
    /// [`from_shared_connection`](Self::from_shared_connection); this helper is
    /// for tests and small standalone harnesses.
    ///
    /// Like [`open_checked`](Self::open_checked), it refuses a database whose schema is
    /// newer than this build's with `EngineError::Persistence`, and never migrates: call
    /// [`SchemaStore::migrate`] to create or upgrade the tables.
    pub fn open(path: &std::path::Path) -> Result<Self, EngineError> {
        let conn = Connection::open(path).map_err(db_err)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(db_err)?;
        conn.pragma_update(None, "foreign_keys", true)
            .map_err(db_err)?;
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(db_err)?;
        refuse_newer_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Wrap an existing shared connection after checking its schema version.
    ///
    /// Returns `EngineError::Persistence` when the database's stored schema version
    /// (`runkon_flow_schema_versions`) is newer than this build's
    /// [`FLOW_SCHEMA_VERSION`]. It never migrates: an unmigrated or older database opens
    /// as it is, and the host calls [`SchemaStore::migrate`] at startup.
    pub fn open_checked(conn: Arc<Mutex<Connection>>) -> Result<Self, EngineError> {
        let store = Self { conn };
        {
            let conn = store.lock()?;
            refuse_newer_schema(&conn)?;
        }
        Ok(store)
    }

    /// Wrap an existing shared connection without checking its schema version. Used by
    /// callers that need to share one [`Connection`] between setup and the engine (e.g.
    /// `execute_workflow_standalone` in conductor-core).
    ///
    /// For hosts that own the workflow tables and their migrations themselves (#131).
    /// A host that lets runkon-flow manage the tables uses
    /// [`open_checked`](Self::open_checked) and [`SchemaStore::migrate`] instead.
    pub fn from_shared_connection(conn: Arc<Mutex<Connection>>) -> Self {
        Self { conn }
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, EngineError> {
        self.conn.lock().map_err(|_| {
            EngineError::Persistence("SqliteWorkflowPersistence: mutex poisoned".into())
        })
    }

    /// Test helper: set the `dismissed` flag of `run_id`, as a host does. Nothing in
    /// runkon writes it. Mirrors `InMemoryWorkflowPersistence::set_run_dismissed`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_run_dismissed(&self, run_id: &str, dismissed: bool) {
        self.lock()
            .expect("test helper: connection mutex is not poisoned")
            .execute(
                "UPDATE workflow_runs SET dismissed = ?2 WHERE id = ?1",
                rusqlite::params![run_id, dismissed as i64],
            )
            .expect("test helper: setting dismissed succeeds");
    }

    /// Test helper: set the `inputs` of `run_id`, as a host does when it starts a run.
    /// Nothing in the store traits writes them. Mirrors
    /// `InMemoryWorkflowPersistence::set_run_inputs`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_run_inputs(&self, run_id: &str, inputs: &HashMap<String, String>) {
        let json = serde_json::to_string(inputs).expect("test helper: inputs serialize");
        self.lock()
            .expect("test helper: connection mutex is not poisoned")
            .execute(
                "UPDATE workflow_runs SET inputs = ?2 WHERE id = ?1",
                rusqlite::params![run_id, json],
            )
            .expect("test helper: setting inputs succeeds");
    }

    /// Test helper: clear the lease owner for `run_id` and keep a `grace_secs` lease, as a
    /// host does when it releases a run for resume. The next `acquire_lease` succeeds
    /// immediately and bumps the generation, even if the previous owner is still alive.
    /// Mirrors `InMemoryWorkflowPersistence::clear_lease_owner`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn clear_lease_owner(&self, run_id: &str, grace_secs: i64) {
        self.lock()
            .expect("test helper: connection mutex is not poisoned")
            .execute(
                "UPDATE workflow_runs SET owner_token = NULL, lease_until = ?2 WHERE id = ?1",
                rusqlite::params![
                    run_id,
                    sqlite_time(Utc::now() + chrono::Duration::seconds(grace_secs))
                ],
            )
            .expect("test helper: clearing the lease owner succeeds");
    }

    /// Bulk-update a list of stuck workflow steps to their resolved status.
    ///
    /// Inherent (NOT trait) method — `bulk_recover_steps` is a conductor-domain
    /// recovery operation, not an engine-facing storage primitive. Keeping it
    /// off the `WorkflowPersistence` trait prevents third-party harnesses from
    /// inheriting conductor's recovery idiom (per #2853 disambiguation: route
    /// raw-SQL bypasses through trait *primitives*, not new trait methods).
    ///
    /// Conductor-core's `recover_stuck_steps` calls this directly. Wraps the
    /// chunked CASE-based UPDATE in one writing transaction so the bulk write is atomic;
    /// the `status NOT IN (terminal statuses)` predicate guards against
    /// overwriting already-terminal rows.
    ///
    /// This sets `context_out`, `markers_out` and `structured_output` to NULL, so it
    /// must not be run against the steps of a live executor. If the engine's terminal
    /// write loses that race, `update_step` backfills the outputs on a `completed` row.
    pub fn bulk_recover_steps(
        &self,
        items: &[(String, WorkflowStepStatus, Option<String>)],
        ended_at: &str,
    ) -> Result<(), EngineError> {
        if items.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let sp = write_tx(&mut conn)?;
        for chunk in items.chunks(199) {
            let n = chunk.len();
            let case_arms = (0..n)
                .map(|_| "WHEN ? THEN ?")
                .collect::<Vec<_>>()
                .join(" ");
            let in_placeholders = (1..=n).map(|_| "?").collect::<Vec<_>>().join(", ");
            let sql = format!(
                "UPDATE workflow_run_steps \
                 SET status      = CASE id {case_arms} END, \
                     ended_at    = ?, \
                     result_text = CASE id {case_arms} END, \
                     context_out = NULL, \
                     markers_out = NULL, \
                     structured_output = NULL, \
                     step_error  = NULL, \
                     failure_cause = NULL, \
                     script_wait = NULL \
                 WHERE id IN ({in_placeholders}) \
                 AND status NOT IN ({TERMINAL_STATUSES_SQL})"
            );

            // Status enum needs owned String allocs (Display impl), but step_id
            // and result_text are already owned in the chunk — borrow them across
            // all three loops instead of cloning. For a full 199-item chunk this
            // saves ~600 String allocations vs the previous Box<dyn ToSql> shape.
            let status_strings: Vec<String> = chunk.iter().map(|(_, s, _)| s.to_string()).collect();

            let mut params: Vec<&dyn rusqlite::ToSql> = Vec::with_capacity(5 * n + 1);
            // Loop 1: (id, status) pairs feeding the status CASE arms.
            for (i, (step_id, _, _)) in chunk.iter().enumerate() {
                params.push(step_id);
                params.push(&status_strings[i]);
            }
            params.push(&ended_at);
            // Loop 2: (id, result_text) pairs feeding the result_text CASE arms.
            for (step_id, _, result_text) in chunk {
                params.push(step_id);
                params.push(result_text);
            }
            // Loop 3: ids for the WHERE id IN (...) clause.
            for (step_id, _, _) in chunk {
                params.push(step_id);
            }

            sp.execute(&sql, rusqlite::params_from_iter(params))
                .map_err(db_err)?;
        }
        sp.commit()?;
        Ok(())
    }
}

fn db_err(e: rusqlite::Error) -> EngineError {
    EngineError::Persistence(e.to_string())
}

// Write transactions: begin. Every transaction or savepoint the store opens is opened
// here; `opens_transactions_only_through_write_tx` fails on one opened anywhere else.

/// A writing transaction that holds SQLite's write lock from its first statement, or a
/// savepoint inside a transaction the host opened. Dropping it without
/// [`commit`](Self::commit) rolls back what it wrote.
enum WriteTx<'c> {
    Immediate(rusqlite::Transaction<'c>),
    Nested(rusqlite::Savepoint<'c>),
}

impl std::ops::Deref for WriteTx<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        match self {
            Self::Immediate(tx) => tx,
            Self::Nested(sp) => sp,
        }
    }
}

impl WriteTx<'_> {
    fn commit(self) -> Result<(), EngineError> {
        match self {
            Self::Immediate(tx) => tx.commit(),
            Self::Nested(sp) => sp.commit(),
        }
        .map_err(db_err)
    }
}

/// `BEGIN IMMEDIATE` on `conn`, which must be in autocommit mode: the transaction takes the
/// write lock before its first statement, waiting for the busy timeout when another
/// connection holds it.
fn immediate(conn: &Connection) -> Result<rusqlite::Transaction<'_>, EngineError> {
    rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)
        .map_err(db_err)
}

/// The transaction of a method that writes in more than one statement, or reads before it
/// writes: [`immediate`] when `conn` is in autocommit mode, otherwise a savepoint inside the
/// host's own transaction, whose write lock is the host's to take.
fn write_tx(conn: &mut Connection) -> Result<WriteTx<'_>, EngineError> {
    if conn.is_autocommit() {
        Ok(WriteTx::Immediate(immediate(conn)?))
    } else {
        conn.savepoint().map(WriteTx::Nested).map_err(db_err)
    }
}

// Write transactions: end.

impl GateDecisionStore for SqliteWorkflowPersistence {
    fn get_gate_approval(&self, step_id: &str) -> Result<GateApprovalState, EngineError> {
        let conn = self.lock()?;
        #[allow(clippy::type_complexity)]
        let row: Option<(Option<String>, String, Option<String>, Option<String>)> = conn
            .query_row(
                "SELECT gate_approved_at, status, gate_feedback, gate_selections \
                 FROM workflow_run_steps WHERE id = ?1",
                rusqlite::params![step_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(db_err)?;

        let Some((approved_at, status_str, feedback, selections_json)) = row else {
            return Ok(GateApprovalState::Pending);
        };
        let status = status_str
            .parse::<WorkflowStepStatus>()
            .unwrap_or_else(|_| {
                tracing::warn!(
                    step_id = %step_id,
                    status = %status_str,
                    "get_gate_approval_state: unrecognised step status; treating as Waiting",
                );
                WorkflowStepStatus::Waiting
            });
        let selections = selections_json.and_then(|json| {
            serde_json::from_str::<Vec<String>>(&json)
                .map_err(|e| {
                    tracing::warn!(
                        step_id = %step_id,
                        "get_gate_approval_state: failed to deserialize gate_selections: {e}",
                    );
                })
                .ok()
        });
        Ok(gate_approval_state_from_fields(
            approved_at.as_deref(),
            status,
            feedback,
            selections,
        ))
    }

    fn approve_gate(
        &self,
        run_id: &str,
        step_id: &str,
        approved_by: &str,
        feedback: Option<&str>,
        selections: Option<&[String]>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError> {
        let context_out = selections
            .filter(|s| !s.is_empty())
            .map(crate::helpers::format_gate_selection_context);

        let selections_json = serialize_gate_selections(selections)?;
        let now = now.to_rfc3339();
        let mut conn = self.lock()?;
        // One transaction, so the checks hold for the answer, and the answer and the
        // wake-up commit together.
        let tx = write_tx(&mut conn)?;
        if let Some(sels) = selections {
            // Selections are checked against a gate of this run only: for any other
            // step the answer changes nothing, and says why, without an error.
            if let Some(answer) = gate_unanswerable(&tx, run_id, step_id)? {
                return Ok(answer);
            }
            validate_gate_selections(&tx, step_id, sels)?;
        }
        let changed = tx
            .execute(
                &format!(
                    "UPDATE workflow_run_steps SET gate_approved_at = :now, gate_approved_by = :approved_by, \
                 gate_feedback = :feedback, gate_selections = :selections_json, \
                 context_out = COALESCE(:context_out, context_out), \
                 status = 'completed', ended_at = :now \
                 WHERE {ANSWERABLE_GATE_WHERE}"
                ),
                named_params![
                    ":now": now,
                    ":approved_by": approved_by,
                    ":feedback": feedback,
                    ":selections_json": selections_json,
                    ":context_out": context_out,
                    ":id": step_id,
                    ":run_id": run_id,
                ],
            )
            .map_err(db_err)?;
        answer_gate(tx, run_id, step_id, changed)
    }

    fn reject_gate(
        &self,
        run_id: &str,
        step_id: &str,
        rejected_by: &str,
        feedback: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError> {
        let mut conn = self.lock()?;
        let now = now.to_rfc3339();
        // One transaction, so the answer and the wake-up commit together.
        let tx = write_tx(&mut conn)?;
        let changed = tx
            .execute(
                &format!(
                    "UPDATE workflow_run_steps SET gate_approved_by = :rejected_by, gate_feedback = :feedback, \
                 status = 'failed', ended_at = :ended_at \
                 WHERE {ANSWERABLE_GATE_WHERE}"
                ),
                named_params![
                    ":rejected_by": rejected_by,
                    ":feedback": feedback,
                    ":ended_at": now,
                    ":id": step_id,
                    ":run_id": run_id,
                ],
            )
            .map_err(db_err)?;
        answer_gate(tx, run_id, step_id, changed)
    }
}

/// Finish a gate answer's transaction `tx`, whose update changed `changed` rows: a recorded
/// answer raises the wake counter (the run can go on) and commits; otherwise the
/// transaction is dropped, rolling back nothing, and the answer is read as [`gate_answer`]
/// does.
fn answer_gate(
    tx: WriteTx<'_>,
    run_id: &str,
    step_id: &str,
    changed: usize,
) -> Result<GateAnswer, EngineError> {
    if changed > 0 {
        raise_wake(&tx)?;
        tx.commit()?;
        return Ok(GateAnswer::Recorded);
    }
    gate_answer(&tx, run_id, step_id, changed)
}

/// The result of a gate answer that changed `changed` rows. On 0 changes, reads the
/// step under the same lock to say why.
fn gate_answer(
    conn: &Connection,
    run_id: &str,
    step_id: &str,
    changed: usize,
) -> Result<GateAnswer, EngineError> {
    if changed > 0 {
        return Ok(GateAnswer::Recorded);
    }
    Ok(
        gate_unanswerable(conn, run_id, step_id)?.unwrap_or(GateAnswer::NotWaiting {
            // The guarded write changed nothing although the step reads as a waiting gate
            // of the run: only another connection's write in between does that, and it
            // has since put the step back to waiting. Report it as still waiting.
            status: WorkflowStepStatus::Waiting,
        }),
    )
}

/// The `WHERE` of both gate answer writes: step `:id` is a waiting gate of run `:run_id`.
/// [`gate_unanswerable`] reads the same facts to say why a write changed nothing, so change
/// them together.
const ANSWERABLE_GATE_WHERE: &str = "id = :id AND workflow_run_id = :run_id \
     AND gate_type IS NOT NULL AND status = 'waiting'";

/// Why an answer to step `step_id` of run `run_id` would change nothing, or `None`
/// when the step is a waiting gate of that run.
fn gate_unanswerable(
    conn: &Connection,
    run_id: &str,
    step_id: &str,
) -> Result<Option<GateAnswer>, EngineError> {
    let row: Option<(String, Option<String>, String)> = conn
        .query_row(
            "SELECT workflow_run_id, gate_type, status FROM workflow_run_steps WHERE id = ?1",
            [step_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(db_err)?;
    let row = row
        .map(|(step_run, gate_type, status)| -> Result<_, EngineError> {
            let status = status.parse::<WorkflowStepStatus>().map_err(|e| {
                EngineError::Persistence(format!(
                    "step {step_id}: unrecognised status '{status}': {e}"
                ))
            })?;
            Ok((step_run, gate_type.is_some(), status))
        })
        .transpose()?;
    Ok(gate_unanswerable_reason(
        run_id,
        row.as_ref()
            .map(|(step_run, is_gate, status)| (step_run.as_str(), *is_gate, status)),
    ))
}

/// SQL predicate on `status` (the run's current status) and `:status` (the requested
/// one) that mirrors [`WorkflowRunStatus::can_transition_to`].
const RUN_TRANSITION_GUARD_SQL: &str =
    "status NOT IN ('completed', 'failed', 'cancelled', 'stopped') \
     AND (status <> 'cancelling' OR :status IN ('cancelled', 'cancelling'))";

/// SQL predicate fencing a run row by `:token` and `:generation`.
const RUN_FENCE_SQL: &str = "owner_token = :token AND generation = :generation";

/// A run's status, owner token and generation, or `None` when the run is missing.
fn run_status_and_fence(
    conn: &Connection,
    run_id: &str,
) -> Result<Option<(WorkflowRunStatus, Option<String>, i64)>, EngineError> {
    let row: Option<(String, Option<String>, i64)> = conn
        .query_row(
            "SELECT status, owner_token, generation FROM workflow_runs WHERE id = ?1",
            [run_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(db_err)?;
    row.map(|(status, token, generation)| {
        let status = status.parse::<WorkflowRunStatus>().map_err(|e| {
            EngineError::Persistence(format!("run {run_id}: unrecognised status: {e}"))
        })?;
        Ok((status, token, generation))
    })
    .transpose()
}

/// Write a guarded (and, with `fence`, lease-fenced) run status in one transaction:
/// the run update and, when it applies `Cancelled`, the settle of the run's waiting step
/// rows. On 0 changes, reads the run inside the transaction to tell a missing run,
/// a lost lease and a refused transition apart.
fn write_run_status(
    conn: &mut Connection,
    run_id: &str,
    fence: Option<(&str, i64)>,
    status: WorkflowRunStatus,
    result_summary: Option<&str>,
    error: Option<&str>,
    now: DateTime<Utc>,
) -> Result<RunStatusWrite, EngineError> {
    refuse_waiting_status(&status)?;
    let now = now.to_rfc3339();
    let ended_at = status.is_terminal().then_some(now.as_str());
    // `:fenced = 0` switches the fence off for an unfenced write, so one statement and one
    // parameter list serve both.
    let sql = format!(
        "UPDATE workflow_runs SET status = :status, result_summary = :result_summary, \
         ended_at = :ended_at, blocked_on = NULL, error = :error \
         WHERE id = :id AND (:fenced = 0 OR ({RUN_FENCE_SQL})) AND {RUN_TRANSITION_GUARD_SQL}"
    );
    let (token, generation) = fence.unwrap_or_default();
    let tx = write_tx(conn)?;
    let changed = tx
        .execute(
            &sql,
            named_params![
                ":status": status,
                ":result_summary": result_summary,
                ":ended_at": ended_at,
                ":error": error,
                ":id": run_id,
                ":fenced": fence.is_some(),
                ":token": token,
                ":generation": generation,
            ],
        )
        .map_err(db_err)?;
    if changed == 0 {
        let (current, owner, run_generation) =
            run_status_and_fence(&tx, run_id)?.ok_or_else(|| run_not_found(run_id))?;
        if let Some((token, generation)) = fence {
            if !fence_holds(owner.as_deref(), run_generation, token, generation) {
                return Err(lease_lost());
            }
        }
        return Ok(RunStatusWrite::Kept { status: current });
    }
    after_status_write(&tx, run_id, &now, &status)?;
    tx.commit()?;
    Ok(RunStatusWrite::Applied)
}

/// What every applied run-status write does after the run row, on the caller's savepoint:
/// settle the run's waiting steps when `status` is `cancelled`, close its open `pool`
/// waits at `now`, recompute its ancestors' waits, and raise the wake when `status` is
/// terminal.
fn after_status_write(
    conn: &Connection,
    run_id: &str,
    now: &str,
    status: &WorkflowRunStatus,
) -> Result<(), EngineError> {
    if *status == WorkflowRunStatus::Cancelled {
        conn.execute(
            "UPDATE workflow_run_steps SET status = 'failed', step_error = 'cancelled', \
             ended_at = :now WHERE workflow_run_id = :id AND status = 'waiting'",
            named_params![":now": now, ":id": run_id],
        )
        .map_err(db_err)?;
    }
    close_pool_waits_on(conn, run_id, now)?;
    recompute_ancestor_waits_on(conn, run_id)?;
    if status.is_terminal() {
        // An ended run has nothing left to pause.
        conn.execute(
            "UPDATE workflow_runs SET pause_requested_by = NULL, pause_reason = NULL, \
             pause_requested_at = NULL WHERE id = ?1 AND pause_requested_by IS NOT NULL",
            [run_id],
        )
        .map_err(db_err)?;
        // The run ended: its item can move on, and its places are free.
        raise_wake(conn)?;
    }
    Ok(())
}

/// [`RunStore::cancel_ended_run`] in one writing transaction: cancel a `failed` or `stopped` run
/// whose lease is free at `now`, by the rule `acquire_lease` takes a lease by.
fn cancel_ended_run(
    conn: &mut Connection,
    run_id: &str,
    error: &str,
    now: DateTime<Utc>,
) -> Result<bool, EngineError> {
    let ended_at = now.to_rfc3339();
    let tx = write_tx(conn)?;
    let changed = tx
        .execute(
            "UPDATE workflow_runs SET status = 'cancelled', ended_at = :ended_at, \
             blocked_on = NULL, error = :error \
             WHERE id = :id AND status IN ('failed', 'stopped') \
             AND (owner_token IS NULL OR lease_until < :now)",
            named_params![
                ":ended_at": ended_at,
                ":error": error,
                ":id": run_id,
                ":now": sqlite_time(now),
            ],
        )
        .map_err(db_err)?;
    if changed == 0 {
        run_status_and_fence(&tx, run_id)?.ok_or_else(|| run_not_found(run_id))?;
        return Ok(false);
    }
    after_status_write(&tx, run_id, &ended_at, &WorkflowRunStatus::Cancelled)?;
    tx.commit()?;
    Ok(true)
}

/// The ancestor-wait walk's reads and writes on one connection, transaction or savepoint,
/// so the ancestors change atomically with the write that triggered it. Reads select only
/// the columns the walk needs, not the run's snapshot and inputs.
struct SqliteAncestors<'a>(&'a Connection);

impl AncestorWaitStore for SqliteAncestors<'_> {
    fn ancestor(&mut self, run_id: &str) -> Result<Option<AncestorState>, EngineError> {
        let row: Option<(Option<String>, String, WorkflowRunStatus, Option<String>)> = self
            .0
            .query_row(
                "SELECT parent_workflow_run_id, started_at, status, blocked_on \
                 FROM workflow_runs WHERE id = ?1",
                [run_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(db_err)?;
        Ok(row.map(|(parent, started_at, status, blocked_on)| {
            let waiting_on = read_waiting_on(blocked_on.as_deref(), run_id, &started_at);
            AncestorState {
                parent,
                started_at,
                status,
                waiting_on,
            }
        }))
    }

    fn child_waits(&mut self, run_id: &str) -> Result<Vec<WaitingOn>, EngineError> {
        let mut stmt = self
            .0
            .prepare(
                "SELECT id, started_at, blocked_on FROM workflow_runs \
                 WHERE parent_workflow_run_id = ?1 AND +status = 'waiting'",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map([run_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(db_err)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .filter_map(|(id, started_at, blocked_on)| {
                read_waiting_on(blocked_on.as_deref(), &id, &started_at)
            })
            .collect())
    }

    fn own_gate_waits(
        &mut self,
        run_id: &str,
        started_at: &str,
    ) -> Result<Vec<WaitingOn>, EngineError> {
        let mut stmt = self
            .0
            .prepare(&format!(
                "SELECT {STEP_COLUMNS} FROM workflow_run_steps \
                 WHERE workflow_run_id = ?1 AND status = 'waiting' \
                 AND gate_type IS NOT NULL"
            ))
            .map_err(db_err)?;
        let steps = stmt
            .query_map([run_id], row_to_step)
            .map_err(db_err)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(db_err)?;
        Ok(GateWait::waits_from_rows(&steps, started_at))
    }

    fn apply(&mut self, run_id: &str, decision: AncestorWait) -> Result<(), EngineError> {
        match decision {
            AncestorWait::Keep => {}
            AncestorWait::Show(wait) => {
                self.0
                    .execute(
                        "UPDATE workflow_runs SET status = 'waiting', blocked_on = ?2 \
                         WHERE id = ?1 AND status IN ('running', 'waiting')",
                        rusqlite::params![run_id, waiting_on_json(&wait)?],
                    )
                    .map_err(db_err)?;
            }
            AncestorWait::Clear => {
                self.0
                    .execute(
                        "UPDATE workflow_runs SET status = 'running', blocked_on = NULL \
                         WHERE id = ?1 AND status = 'waiting'",
                        [run_id],
                    )
                    .map_err(db_err)?;
            }
        }
        Ok(())
    }
}

/// Recompute the waits of `run_id`'s ancestors after its wait changed. Runs on the
/// caller's transaction or savepoint.
fn recompute_ancestor_waits_on(conn: &Connection, run_id: &str) -> Result<(), EngineError> {
    recompute_ancestor_waits(&mut SqliteAncestors(conn), run_id)
}

fn new_id() -> String {
    ulid::Ulid::new().to_string()
}

impl RunStore for SqliteWorkflowPersistence {
    fn create_run(&self, new_run: NewRun, now: DateTime<Utc>) -> Result<WorkflowRun, EngineError> {
        let conn = self.lock()?;
        let id = new_id();
        let now = now.to_rfc3339();

        let workflow_title = extract_workflow_title(new_run.definition_snapshot.as_deref());
        conn.execute(
            "INSERT INTO workflow_runs (id, workflow_name, \
             parent_run_id, status, dry_run, trigger, started_at, definition_snapshot, \
             parent_workflow_run_id, workflow_title) \
             VALUES (:id, :workflow_name, :parent_run_id, \
             :status, :dry_run, :trigger, :started_at, :definition_snapshot, \
             :parent_workflow_run_id, :workflow_title)",
            named_params![
                ":id": id,
                ":workflow_name": new_run.workflow_name,
                ":parent_run_id": new_run.parent_run_id,
                ":status": "pending",
                ":dry_run": new_run.dry_run as i64,
                ":trigger": new_run.trigger,
                ":started_at": now,
                ":definition_snapshot": new_run.definition_snapshot,
                ":parent_workflow_run_id": new_run.parent_workflow_run_id,
                ":workflow_title": workflow_title,
            ],
        )
        .map_err(db_err)?;
        Ok(WorkflowRun {
            id,
            workflow_name: new_run.workflow_name,
            parent_run_id: new_run.parent_run_id,
            status: WorkflowRunStatus::Pending,
            dry_run: new_run.dry_run,
            trigger: new_run.trigger,
            started_at: now,
            ended_at: None,
            result_summary: None,
            error: None,
            definition_snapshot: new_run.definition_snapshot,
            inputs: HashMap::new(),
            parent_workflow_run_id: new_run.parent_workflow_run_id,
            iteration: 0,
            waiting_on: None,
            workflow_title,
            total_duration_ms: None,
            dismissed: false,
            pause: None,
            extensions: Extensions::default(),
            owner_token: None,
            lease_until: None,
            generation: 0,
        })
    }

    fn get_run(&self, run_id: &str) -> Result<Option<WorkflowRun>, EngineError> {
        let conn = self.lock()?;
        conn.query_row(
            &format!("SELECT {RUN_COLUMNS} FROM workflow_runs WHERE id = :id"),
            named_params! { ":id": run_id },
            row_to_run,
        )
        .optional()
        .map_err(db_err)
    }

    fn list_active_runs(
        &self,
        statuses: &[WorkflowRunStatus],
    ) -> Result<Vec<WorkflowRun>, EngineError> {
        let conn = self.lock()?;
        let effective: &[WorkflowRunStatus] = if statuses.is_empty() {
            &WorkflowRunStatus::ACTIVE
        } else {
            statuses
        };
        let placeholders = (1..=effective.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {RUN_COLUMNS} FROM workflow_runs \
             WHERE status IN ({placeholders}) \
             ORDER BY started_at DESC \
             LIMIT {ACTIVE_RUNS_LIMIT}"
        );
        let status_strings: Vec<String> = effective.iter().map(|s| s.to_string()).collect();
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt
            .query_map(
                rusqlite::params_from_iter(status_strings.iter()),
                row_to_run,
            )
            .map_err(db_err)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(db_err)
    }

    fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RunSummary>, EngineError> {
        let after = check_list_args(after, limit)?;
        let conn = self.lock()?;
        let with_usage = has_usage_table(&conn)?;
        let (sql, params) = list_runs_query(filter, after.as_deref(), limit, with_usage);
        let row_mapper: fn(&rusqlite::Row) -> rusqlite::Result<RunSummary> = if with_usage {
            row_to_listed_run
        } else {
            row_to_listed_run_without_usage
        };
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params), row_mapper)
            .map_err(db_err)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(db_err)
    }

    fn child_runs(&self, parent_ids: &[String]) -> Result<Vec<RunSummary>, EngineError> {
        let conn = self.lock()?;
        let mut out = query_in_chunks(
            &conn,
            &format!(
                "SELECT {} FROM workflow_runs WHERE parent_workflow_run_id IN ({{in}})",
                *RUN_SUMMARY_COLUMNS
            ),
            parent_ids,
            row_to_listed_run_without_usage,
        )?;
        out.sort_by(|a, b| b.id.cmp(&a.id));
        out.dedup_by(|a, b| a.id == b.id);
        Ok(out)
    }

    fn get_runs(&self, run_ids: &[String]) -> Result<Vec<RunSummary>, EngineError> {
        let conn = self.lock()?;
        let mut out = query_in_chunks(
            &conn,
            &format!(
                "SELECT {} FROM workflow_runs WHERE id IN ({{in}})",
                *RUN_SUMMARY_COLUMNS
            ),
            run_ids,
            row_to_listed_run_without_usage,
        )?;
        out.sort_by(|a, b| b.id.cmp(&a.id));
        out.dedup_by(|a, b| a.id == b.id);
        Ok(out)
    }

    fn update_run_status(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RunStatusWrite, EngineError> {
        let mut conn = self.lock()?;
        write_run_status(&mut conn, run_id, None, status, result_summary, error, now)
    }

    fn update_run_status_fenced(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        status: WorkflowRunStatus,
        result_summary: Option<&str>,
        error: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RunStatusWrite, EngineError> {
        let mut conn = self.lock()?;
        write_run_status(
            &mut conn,
            run_id,
            Some((token, generation)),
            status,
            result_summary,
            error,
            now,
        )
    }

    fn reopen_ended_run(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError> {
        let mut conn = self.lock()?;
        reopen_run(&mut conn, run_id, token, generation, None)
    }

    fn cancel_ended_run(
        &self,
        run_id: &str,
        error: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, EngineError> {
        let mut conn = self.lock()?;
        cancel_ended_run(&mut conn, run_id, error, now)
    }

    fn set_run_waiting(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        waiting_on: &WaitingOn,
    ) -> Result<bool, EngineError> {
        let json = waiting_on_json(waiting_on)?;
        let mut conn = self.lock()?;
        let tx = write_tx(&mut conn)?;
        let changed = tx
            .execute(
                &format!(
                    "UPDATE workflow_runs SET status = 'waiting', blocked_on = :blocked_on \
                     WHERE id = :id AND {RUN_FENCE_SQL} \
                     AND status IN ('pending', 'running', 'waiting')"
                ),
                named_params![
                    ":blocked_on": json,
                    ":id": run_id,
                    ":token": token,
                    ":generation": generation,
                ],
            )
            .map_err(db_err)?;
        if changed > 0 {
            open_pool_wait_on(&tx, run_id, waiting_on)?;
            recompute_ancestor_waits_on(&tx, run_id)?;
            // The run suspended: the runner may resume it once it can go on.
            raise_wake(&tx)?;
            tx.commit()?;
        }
        Ok(changed > 0)
    }

    fn clear_run_waiting(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError> {
        let mut conn = self.lock()?;
        let tx = write_tx(&mut conn)?;
        let changed = tx
            .execute(
                &format!(
                    "UPDATE workflow_runs SET status = 'running', blocked_on = NULL \
                     WHERE id = :id AND {RUN_FENCE_SQL} AND status = 'waiting'"
                ),
                named_params![":id": run_id, ":token": token, ":generation": generation],
            )
            .map_err(db_err)?;
        if changed > 0 {
            recompute_ancestor_waits_on(&tx, run_id)?;
            tx.commit()?;
        }
        Ok(changed > 0)
    }

    fn request_pause(
        &self,
        run_id: &str,
        request: &PauseRequest,
    ) -> Result<PauseWrite, EngineError> {
        let mut conn = self.lock()?;
        let tx = write_tx(&mut conn)?;
        let changed = tx
            .execute(
                "UPDATE workflow_runs SET pause_requested_by = :by, pause_reason = :reason, \
                 pause_requested_at = :at \
                 WHERE id = :id AND pause_requested_by IS NULL \
                 AND status IN ('pending', 'running', 'waiting')",
                named_params![
                    ":by": request.by,
                    ":reason": request.reason,
                    ":at": request.requested_at,
                    ":id": run_id,
                ],
            )
            .map_err(db_err)?;
        if changed > 0 {
            // The runner looks at the run: its item may give its place back.
            raise_wake(&tx)?;
            tx.commit()?;
            return Ok(PauseWrite::Requested);
        }
        let (status, pause) = tx
            .query_row(
                "SELECT status, pause_requested_by, pause_reason, pause_requested_at \
                 FROM workflow_runs WHERE id = ?1",
                [run_id],
                |r| Ok((r.get::<_, WorkflowRunStatus>(0)?, read_pause(r)?)),
            )
            .optional()
            .map_err(db_err)?
            .ok_or_else(|| run_not_found(run_id))?;
        Ok(match pause {
            Some(pause) if status.accepts_pause_request() => PauseWrite::AlreadyRequested(pause),
            _ => PauseWrite::Kept { status },
        })
    }

    fn clear_pause_request(&self, run_id: &str) -> Result<Option<PauseRequest>, EngineError> {
        let mut conn = self.lock()?;
        let tx = write_tx(&mut conn)?;
        let pause = tx
            .query_row(
                "SELECT pause_requested_by, pause_reason, pause_requested_at \
                 FROM workflow_runs WHERE id = ?1",
                [run_id],
                read_pause,
            )
            .optional()
            .map_err(db_err)?
            .ok_or_else(|| run_not_found(run_id))?;
        if pause.is_some() {
            tx.execute(
                "UPDATE workflow_runs SET pause_requested_by = NULL, pause_reason = NULL, \
                 pause_requested_at = NULL WHERE id = ?1",
                [run_id],
            )
            .map_err(db_err)?;
            // A queue runner resumes the item whose run was paused.
            raise_wake(&tx)?;
            tx.commit()?;
        }
        Ok(pause)
    }

    /// One read: a recursive walk up `parent_workflow_run_id`, at most
    /// `MAX_ANCESTOR_DEPTH` levels, keeping the last run it reaches.
    fn pause_request(&self, run_id: &str) -> Result<Option<PauseRequest>, EngineError> {
        let conn = self.lock()?;
        conn.query_row(
            "WITH RECURSIVE up(id, parent, depth) AS ( \
                 SELECT id, parent_workflow_run_id, 0 FROM workflow_runs WHERE id = ?1 \
                 UNION ALL \
                 SELECT r.id, r.parent_workflow_run_id, up.depth + 1 \
                 FROM workflow_runs r JOIN up ON r.id = up.parent \
                 WHERE up.depth < ?2 \
             ) \
             SELECT w.pause_requested_by AS pause_requested_by, \
             w.pause_reason AS pause_reason, w.pause_requested_at AS pause_requested_at \
             FROM up JOIN workflow_runs w ON w.id = up.id \
             ORDER BY up.depth DESC LIMIT 1",
            rusqlite::params![run_id, MAX_ANCESTOR_DEPTH as i64],
            read_pause,
        )
        .optional()
        .map(Option::flatten)
        .map_err(db_err)
    }

    /// `true` when the database has `workflow_run_waits` (schema v9, or a host that added
    /// the table); `false` when it hasn't, or it can't be read.
    fn records_waits(&self) -> bool {
        match self.lock().and_then(|conn| has_waits_table(&conn)) {
            Ok(has) => has,
            Err(e) => {
                tracing::warn!("records_waits: could not read the schema: {e}");
                false
            }
        }
    }

    fn open_run_wait(&self, wait: NewRunWait) -> Result<Option<String>, EngineError> {
        let conn = self.lock()?;
        if !has_waits_table(&conn)? {
            return Err(EngineError::Persistence(
                "open_run_wait: the database has no workflow_run_waits table; migrate it, \
                 or add the table from CANONICAL_SCHEMA_DDL"
                    .into(),
            ));
        }
        // The run must exist even when the connection has foreign keys off.
        let run_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM workflow_runs WHERE id = ?1)",
                [&wait.run_id],
                |r| r.get(0),
            )
            .map_err(db_err)?;
        if !run_exists {
            return Err(run_not_found(&wait.run_id));
        }
        let id = new_id();
        conn.execute(
            &format!(
                "INSERT INTO workflow_run_waits ({WAIT_COLUMNS}) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL)"
            ),
            rusqlite::params![
                id,
                wait.run_id,
                wait.step_id,
                wait.kind.as_str(),
                wait.detail,
                wait.started_at.to_rfc3339(),
            ],
        )
        .map_err(db_err)?;
        Ok(Some(id))
    }

    fn close_run_wait(&self, wait_id: &str, now: DateTime<Utc>) -> Result<bool, EngineError> {
        let conn = self.lock()?;
        if !has_waits_table(&conn)? {
            return Ok(false);
        }
        let changed = conn
            .execute(
                "UPDATE workflow_run_waits SET ended_at = ?2 WHERE id = ?1 AND ended_at IS NULL",
                rusqlite::params![wait_id, now.to_rfc3339()],
            )
            .map_err(db_err)?;
        Ok(changed > 0)
    }

    fn run_waits(&self, run_ids: &[String]) -> Result<Vec<RunWaitRow>, EngineError> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.lock()?;
        if !has_waits_table(&conn)? {
            return Ok(Vec::new());
        }
        let mut rows = query_in_chunks(&conn, &run_waits_sql(), run_ids, row_to_run_wait)?;
        // Each chunk is read apart, so order the whole.
        rows.sort_by(|a, b| {
            a.started_at
                .cmp(&b.started_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(rows)
    }

    fn reopen_ended_run_at(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, EngineError> {
        let mut conn = self.lock()?;
        reopen_run(&mut conn, run_id, token, generation, Some(now))
    }
}

/// The query [`RunStore::run_waits`] runs, `{in}` standing for the run ids. It reads
/// through `idx_workflow_run_waits_run`.
fn run_waits_sql() -> String {
    format!("SELECT {WAIT_COLUMNS} FROM workflow_run_waits WHERE run_id IN ({{in}})")
}

/// Reopen a `failed` or `stopped` run, fenced, in one writing transaction. With `now` (from
/// [`RunStore::reopen_ended_run_at`]) and a database that has `workflow_run_waits`, it
/// also writes the closed `stopped` row from the run's old `ended_at` to `now` and closes
/// the run's open `pool` rows.
fn reopen_run(
    conn: &mut Connection,
    run_id: &str,
    token: &str,
    generation: i64,
    now: Option<DateTime<Utc>>,
) -> Result<bool, EngineError> {
    // The write lock is taken here, so the read below holds for the update after it.
    let tx = write_tx(conn)?;
    // The status and end the run had, read before the reopen clears them.
    let ended: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT status, ended_at FROM workflow_runs WHERE id = ?1",
            [run_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_err)?;
    #[cfg(test)]
    tests::between_reopen_read_and_write();
    let changed = tx
        .execute(
            &format!(
                "UPDATE workflow_runs SET status = 'running', ended_at = NULL, error = NULL, \
                 result_summary = NULL, blocked_on = NULL \
                 WHERE id = :id AND {RUN_FENCE_SQL} AND status IN ('failed', 'stopped')"
            ),
            named_params![":id": run_id, ":token": token, ":generation": generation],
        )
        .map_err(db_err)?;
    if changed > 0 {
        if let Some(now) = now {
            let now = now.to_rfc3339();
            if has_waits_table(&tx)? {
                if let Some((status, Some(ended_at))) = &ended {
                    tx.execute(
                        &format!(
                            "INSERT INTO workflow_run_waits ({WAIT_COLUMNS}) \
                             VALUES (?1, ?2, NULL, 'stopped', ?3, ?4, ?5)"
                        ),
                        rusqlite::params![new_id(), run_id, status, ended_at, now],
                    )
                    .map_err(db_err)?;
                }
            }
            close_pool_waits_on(&tx, run_id, &now)?;
        }
        recompute_ancestor_waits_on(&tx, run_id)?;
        tx.commit()?;
        return Ok(true);
    }
    let (_, owner, run_generation) =
        run_status_and_fence(&tx, run_id)?.ok_or_else(|| run_not_found(run_id))?;
    if !fence_holds(owner.as_deref(), run_generation, token, generation) {
        return Err(lease_lost());
    }
    Ok(false)
}

impl StepStore for SqliteWorkflowPersistence {
    fn insert_step(&self, new_step: NewStep, now: DateTime<Utc>) -> Result<String, EngineError> {
        let conn = self.lock()?;
        let id = new_id();
        let gate = new_step.gate_columns();
        // retry_count Some -> running with started_at set atomically; None -> pending.
        // A pending step stores retry_count 0: the column is NOT NULL DEFAULT 0, and this
        // single INSERT always names it, so the default no longer applies (#128).
        let (status, started_at, retry_count) = match new_step.retry_count {
            Some(rc) => ("running", Some(now.to_rfc3339()), rc),
            None => ("pending", None, 0),
        };
        let inserted = conn
            .execute(
            "INSERT INTO workflow_run_steps \
             (id, workflow_run_id, step_name, role, can_commit, status, position, iteration, \
              started_at, retry_count, gate_type, gate_prompt, gate_timeout, gate_options, \
              script_file, script_layer) \
             SELECT :id, :workflow_run_id, :step_name, :role, :can_commit, :status, :position, :iteration, :started_at, :retry_count, :gate_type, :gate_prompt, :gate_timeout, :gate_options, :script_file, :script_layer \
             WHERE (SELECT generation FROM workflow_runs WHERE id = :workflow_run_id) = :generation",
            named_params![
                ":id": id,
                ":generation": new_step.generation,
                ":workflow_run_id": new_step.workflow_run_id,
                ":step_name": new_step.step_name,
                ":role": new_step.role,
                ":can_commit": new_step.can_commit as i64,
                ":status": status,
                ":position": new_step.position,
                ":iteration": new_step.iteration,
                ":started_at": started_at,
                ":retry_count": retry_count,
                ":gate_type": gate.gate_type,
                ":gate_prompt": gate.gate_prompt,
                ":gate_timeout": gate.gate_timeout,
                ":gate_options": gate.gate_options,
                ":script_file": new_step.script.as_ref().map(|s| s.file.as_str()),
                ":script_layer": new_step.script.as_ref().map(|s| s.layer.as_str()),
            ],
        )
        .map_err(db_err)?;
        if inserted == 0 {
            // The fence refused the row: either the run is gone or its generation moved on.
            let exists: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM workflow_runs WHERE id = ?1)",
                    [&new_step.workflow_run_id],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            return Err(if exists {
                lease_lost()
            } else {
                EngineError::Persistence(format!(
                    "workflow run {} not found",
                    new_step.workflow_run_id
                ))
            });
        }
        Ok(id)
    }

    fn update_step(
        &self,
        step_id: &str,
        update: StepUpdate,
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let mut conn = self.lock()?;
        let now = now.to_rfc3339();
        // One transaction: the terminal branch can write, read and write again.
        let tx = write_tx(&mut conn)?;
        let affected = if update.status.is_starting() {
            tx.execute(
                "UPDATE workflow_run_steps SET status = :status, child_run_id = :child_run_id, \
                 started_at = :started_at, progress = NULL, progress_at = NULL, \
                 last_output_at = NULL, failure_cause = NULL, script_wait = NULL WHERE id = :id \
                 AND (SELECT generation FROM workflow_runs \
                      WHERE id = workflow_run_steps.workflow_run_id) = :generation",
                named_params![
                    ":status": update.status,
                    ":child_run_id": update.child_run_id,
                    ":started_at": now,
                    ":id": step_id,
                    ":generation": update.generation,
                ],
            )
            .map_err(db_err)?
        } else if update.status.is_terminal() {
            let failure_cause = update.failure_cause.as_ref().map(StepFailureCause::to_json);
            let n = tx
                .execute(
                    &SQL_UPDATE_TERMINAL,
                    named_params![
                        ":status": update.status,
                        ":child_run_id": update.child_run_id,
                        ":ended_at": now,
                        ":result_text": update.result_text,
                        ":context_out": update.context_out,
                        ":markers_out": update.markers_out,
                        ":retry_count": update.retry_count,
                        ":structured_output": update.structured_output,
                        ":step_error": update.step_error,
                        ":failure_cause": failure_cause,
                        ":output_file": update.output_file,
                        ":id": step_id,
                        ":generation": update.generation,
                    ],
                )
                .map_err(db_err)?;
            if n == 0 {
                // Disambiguate: already terminal with correct generation (benign no-op) vs
                // generation truly mismatched (caller lost the lease).
                let already_terminal = tx
                    .query_row(
                        &SQL_CHECK_TERMINAL,
                        named_params![":id": step_id, ":generation": update.generation],
                        |_| Ok(()),
                    )
                    .optional()
                    .map_err(db_err)?
                    .is_some();
                if already_terminal {
                    let has_outputs = update.context_out.is_some()
                        || update.markers_out.is_some()
                        || update.structured_output.is_some();
                    if !has_outputs {
                        tracing::debug!(
                            step_id = %step_id,
                            "update_step: step already terminal, skipping overwrite"
                        );
                        return tx.commit();
                    }
                    let filled = if update.status == WorkflowStepStatus::Completed {
                        tx.execute(
                            &SQL_BACKFILL_OUTPUTS,
                            named_params![
                                ":context_out": update.context_out,
                                ":markers_out": update.markers_out,
                                ":structured_output": update.structured_output,
                                ":id": step_id,
                                ":generation": update.generation,
                            ],
                        )
                        .map_err(db_err)?
                    } else {
                        0
                    };
                    if filled > 0 {
                        tracing::warn!(
                            step_id = %step_id,
                            "update_step: step was already terminal with NULL outputs \
                             (likely a host recovery pass); filled in outputs from the \
                             engine's write"
                        );
                    } else {
                        tracing::warn!(
                            step_id = %step_id,
                            status = %update.status,
                            "update_step: step already terminal; dropped a terminal write \
                             that carried outputs"
                        );
                    }
                    return tx.commit();
                }
                return Err(lease_lost());
            }
            n
        } else {
            tx.execute(
                "UPDATE workflow_run_steps SET status = :status WHERE id = :id \
                 AND (SELECT generation FROM workflow_runs \
                      WHERE id = workflow_run_steps.workflow_run_id) = :generation",
                named_params![
                    ":status": update.status,
                    ":id": step_id,
                    ":generation": update.generation,
                ],
            )
            .map_err(db_err)?
        };
        if affected == 0 {
            return Err(lease_lost());
        }
        tx.commit()
    }

    fn get_steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, EngineError> {
        let conn = self.lock()?;
        let sql = format!(
            "SELECT {cols} FROM workflow_run_steps s \
             WHERE s.workflow_run_id = :workflow_run_id \
             ORDER BY s.position",
            cols = *STEP_COLUMNS_WITH_PREFIX,
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt
            .query_map(named_params! { ":workflow_run_id": run_id }, row_to_step)
            .map_err(db_err)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(db_err)
    }

    fn get_steps_many(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<WorkflowRunStep>>, EngineError> {
        let mut out: HashMap<String, Vec<WorkflowRunStep>> =
            run_ids.iter().map(|id| (id.clone(), Vec::new())).collect();
        let conn = self.lock()?;
        let sql = format!(
            "SELECT {cols} FROM workflow_run_steps s \
             WHERE s.workflow_run_id IN ({{in}}) \
             ORDER BY s.workflow_run_id, s.position",
            cols = *STEP_COLUMNS_WITH_PREFIX,
        );
        for step in query_in_chunks(&conn, &sql, run_ids, row_to_step)? {
            out.entry(step.workflow_run_id.clone())
                .or_default()
                .push(step);
        }
        Ok(out)
    }

    fn set_step_progress(
        &self,
        step_id: &str,
        update: StepProgressUpdate,
    ) -> Result<(), EngineError> {
        let progress = update
            .progress
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| {
                EngineError::Persistence(format!("step progress serialization failed: {e}"))
            })?;
        let conn = self.lock()?;
        let affected = conn
            .execute(
                &SQL_SET_STEP_PROGRESS,
                named_params![
                    ":output_file": update.output_file,
                    ":progress": progress,
                    ":progress_at": update.progress_at.map(|t| t.to_rfc3339()),
                    ":last_output_at": update.last_output_at.map(|t| t.to_rfc3339()),
                    ":script_wait": update.script_wait.as_ref().map(ScriptWait::to_json),
                    ":id": step_id,
                    ":generation": update.generation,
                ],
            )
            .map_err(db_err)?;
        if affected > 0 {
            return Ok(());
        }
        // Nothing changed: tell a missing step from a lost lease from a step that isn't
        // running (a benign no-op).
        let fence_holds: Option<bool> = conn
            .query_row(
                &SQL_STEP_FENCE_HOLDS,
                named_params![":id": step_id, ":generation": update.generation],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_err)?;
        match fence_holds {
            None => Err(EngineError::Persistence(format!(
                "step {step_id} not found"
            ))),
            Some(false) => Err(lease_lost()),
            Some(true) => Ok(()),
        }
    }

    fn record_step_usage(
        &self,
        run_id: &str,
        step_id: &str,
        attempt: u32,
        usage: &StepUsage,
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let conn = self.lock()?;
        if !has_usage_table(&conn)? {
            return Err(EngineError::Persistence(
                "record_step_usage: the database has no workflow_step_usage table; \
                 migrate it, or add the table from CANONICAL_SCHEMA_DDL"
                    .into(),
            ));
        }
        // The run must exist even when the connection has foreign keys off.
        let run_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM workflow_runs WHERE id = ?1)",
                [run_id],
                |r| r.get(0),
            )
            .map_err(db_err)?;
        if !run_exists {
            return Err(run_not_found(run_id));
        }
        conn.execute(
            &format!(
                "INSERT INTO workflow_step_usage ({USAGE_COLUMNS}) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
            ),
            rusqlite::params![
                new_id(),
                run_id,
                step_id,
                attempt,
                usage.model,
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
                usage.cost_usd,
                now.to_rfc3339(),
            ],
        )
        .map_err(db_err)?;
        Ok(())
    }

    fn step_usage(&self, run_id: &str) -> Result<Vec<StepUsageRow>, EngineError> {
        let conn = self.lock()?;
        if !has_usage_table(&conn)? {
            return Ok(Vec::new());
        }
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {USAGE_COLUMNS} FROM workflow_step_usage WHERE run_id = ?1 \
                 ORDER BY recorded_at, id"
            ))
            .map_err(db_err)?;
        let rows = stmt.query_map([run_id], row_to_usage).map_err(db_err)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(db_err)
    }

    fn run_usage(
        &self,
        run_id: &str,
        include_children: bool,
    ) -> Result<Option<UsageTotals>, EngineError> {
        let conn = self.lock()?;
        if !has_usage_table(&conn)? {
            return Ok(None);
        }
        let ids = if include_children {
            walk_descendants(run_id, |level| {
                query_in_chunks(
                    &conn,
                    "SELECT id FROM workflow_runs WHERE parent_workflow_run_id IN ({in})",
                    level,
                    |r| r.get::<_, String>(0),
                )
            })?
        } else {
            vec![run_id.to_string()]
        };
        let mut found = false;
        let mut totals = UsageTotals::default();
        let sums = query_in_chunks(
            &conn,
            &format!(
                "SELECT COUNT(*), {USAGE_SUMS_SQL} FROM workflow_step_usage \
                 WHERE run_id IN ({{in}})"
            ),
            &ids,
            |r| Ok((r.get::<_, i64>(0)?, usage_totals(r)?)),
        )?;
        for (count, chunk_totals) in sums {
            if count > 0 {
                found = true;
                totals.merge(&chunk_totals);
            }
        }
        Ok(found.then_some(totals))
    }

    fn run_usage_many(
        &self,
        run_ids: &[String],
        include_children: bool,
    ) -> Result<HashMap<String, UsageTotals>, EngineError> {
        let conn = self.lock()?;
        if run_ids.is_empty() || !has_usage_table(&conn)? {
            return Ok(HashMap::new());
        }
        if !include_children {
            return own_usage(&conn, run_ids);
        }
        // The edges of every run's tree, read a level at a time for all the runs together.
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        let mut seen: HashSet<String> = run_ids.iter().cloned().collect();
        let mut level: Vec<String> = seen.iter().cloned().collect();
        let mut depth = 0;
        while !level.is_empty() && depth <= MAX_ANCESTOR_DEPTH {
            let mut next = Vec::new();
            let edges = query_in_chunks(
                &conn,
                "SELECT parent_workflow_run_id, id FROM workflow_runs \
                 WHERE parent_workflow_run_id IN ({in})",
                &level,
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )?;
            for (parent, child) in edges {
                if seen.insert(child.clone()) {
                    next.push(child.clone());
                }
                children.entry(parent).or_default().push(child);
            }
            level = next;
            depth += 1;
        }
        let all: Vec<String> = seen.into_iter().collect();
        let own = own_usage(&conn, &all)?;
        let mut out = HashMap::new();
        for root in run_ids {
            let tree = walk_descendants(root, |level| {
                Ok(level
                    .iter()
                    .filter_map(|parent| children.get(parent))
                    .flatten()
                    .cloned()
                    .collect())
            })?;
            let mut found = false;
            let mut totals = UsageTotals::default();
            for id in &tree {
                if let Some(own_totals) = own.get(id) {
                    found = true;
                    totals.merge(own_totals);
                }
            }
            if found {
                out.insert(root.clone(), totals);
            }
        }
        Ok(out)
    }
}

/// Each of `ids`' own summed usage, in chunked reads; a run with no rows has no entry.
fn own_usage(
    conn: &Connection,
    ids: &[String],
) -> Result<HashMap<String, UsageTotals>, EngineError> {
    let rows = query_in_chunks(
        conn,
        &format!(
            "SELECT run_id, {USAGE_SUMS_SQL} FROM workflow_step_usage \
             WHERE run_id IN ({{in}}) GROUP BY run_id"
        ),
        ids,
        |r| Ok((r.get::<_, String>("run_id")?, usage_totals(r)?)),
    )?;
    Ok(rows.into_iter().collect())
}

/// One row of `USAGE_SUMS_SQL` as totals.
fn usage_totals(r: &rusqlite::Row<'_>) -> rusqlite::Result<UsageTotals> {
    Ok(UsageTotals {
        cost_usd: r.get("cost_usd")?,
        input_tokens: r.get("input_tokens")?,
        output_tokens: r.get("output_tokens")?,
        cache_read_tokens: r.get("cache_read_tokens")?,
        cache_write_tokens: r.get("cache_write_tokens")?,
    })
}

/// Run `sql` for `ids` a chunk at a time, `{in}` standing for the chunk's placeholders,
/// and map every row with `map_row`. The one place that builds the `IN` list, splits the
/// ids to stay under SQLite's variable limit and maps errors.
fn query_in_chunks<T>(
    conn: &Connection,
    sql: &str,
    ids: &[String],
    map_row: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, EngineError> {
    let mut out = Vec::new();
    for chunk in ids.chunks(USAGE_ID_CHUNK) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn
            .prepare(&sql.replace("{in}", &placeholders))
            .map_err(db_err)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(chunk), &map_row)
            .map_err(db_err)?;
        for row in rows {
            out.push(row.map_err(db_err)?);
        }
    }
    Ok(out)
}

impl FanOutStore for SqliteWorkflowPersistence {
    fn insert_fan_out_item(
        &self,
        step_run_id: &str,
        item_type: &str,
        item_id: &str,
        item_ref: &str,
        context: &std::collections::HashMap<String, String>,
    ) -> Result<String, EngineError> {
        let conn = self.lock()?;
        let id = new_id();
        let context_json = serde_json::to_string(context).map_err(|e| {
            EngineError::Persistence(format!("fan-out item context serialization failed: {e}"))
        })?;
        conn.execute(
            "INSERT OR IGNORE INTO workflow_run_step_fan_out_items \
             (id, step_run_id, item_type, item_id, item_ref, status, context) \
             VALUES (:id, :step_run_id, :item_type, :item_id, :item_ref, 'pending', :context)",
            named_params![
                ":id": id,
                ":step_run_id": step_run_id,
                ":item_type": item_type,
                ":item_id": item_id,
                ":item_ref": item_ref,
                ":context": context_json,
            ],
        )
        .map_err(db_err)?;
        Ok(id)
    }

    fn update_fan_out_item(
        &self,
        item_id: &str,
        update: FanOutItemUpdate,
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let conn = self.lock()?;
        let now = now.to_rfc3339();
        match update {
            FanOutItemUpdate::Running { child_run_id } => {
                conn.execute(
                    "UPDATE workflow_run_step_fan_out_items \
                     SET status = 'running', child_run_id = :child_run_id, dispatched_at = :now \
                     WHERE id = :id",
                    named_params![
                        ":child_run_id": child_run_id,
                        ":now": now,
                        ":id": item_id,
                    ],
                )
                .map_err(db_err)?;
            }
            FanOutItemUpdate::Terminal { status } => {
                conn.execute(
                    "UPDATE workflow_run_step_fan_out_items \
                     SET status = :status, completed_at = :now \
                     WHERE id = :id",
                    named_params![
                        ":status": status.as_str(),
                        ":now": now,
                        ":id": item_id,
                    ],
                )
                .map_err(db_err)?;
            }
        }
        Ok(())
    }

    fn batch_update_fan_out_items(
        &self,
        updates: &[(String, FanOutItemUpdate)],
        now: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock()?;
        let tx = write_tx(&mut conn)?;
        let now = now.to_rfc3339();
        for (item_id, update) in updates {
            let rows_changed = match update {
                FanOutItemUpdate::Running { child_run_id } => tx
                    .execute(
                        "UPDATE workflow_run_step_fan_out_items \
                         SET status = 'running', child_run_id = :child_run_id, dispatched_at = :now \
                         WHERE id = :id",
                        named_params![
                            ":child_run_id": child_run_id,
                            ":now": now,
                            ":id": item_id,
                        ],
                    )
                    .map_err(db_err)?,
                FanOutItemUpdate::Terminal { status } => tx
                    .execute(
                        "UPDATE workflow_run_step_fan_out_items \
                         SET status = :status, completed_at = :now \
                         WHERE id = :id",
                        named_params![
                            ":status": status.as_str(),
                            ":now": now,
                            ":id": item_id,
                        ],
                    )
                    .map_err(db_err)?,
            };
            if rows_changed == 0 {
                return Err(EngineError::Persistence(format!(
                    "fan-out item {item_id} not found"
                )));
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn get_fan_out_items(
        &self,
        step_run_id: &str,
        status_filter: Option<FanOutItemStatus>,
    ) -> Result<Vec<FanOutItemRow>, EngineError> {
        let conn = self.lock()?;
        let select = "SELECT id, step_run_id, item_type, item_id, item_ref, child_run_id, \
                      status, dispatched_at, completed_at, context \
                      FROM workflow_run_step_fan_out_items";
        if let Some(status) = status_filter {
            let sql = format!(
                "{select} WHERE step_run_id = :step_run_id AND status = :status ORDER BY id ASC"
            );
            let mut stmt = conn.prepare(&sql).map_err(db_err)?;
            let rows = stmt
                .query_map(
                    named_params![":step_run_id": step_run_id, ":status": status.as_str()],
                    row_to_fan_out_item,
                )
                .map_err(db_err)?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(db_err)
        } else {
            let sql = format!("{select} WHERE step_run_id = :step_run_id ORDER BY id ASC");
            let mut stmt = conn.prepare(&sql).map_err(db_err)?;
            let rows = stmt
                .query_map(
                    named_params![":step_run_id": step_run_id],
                    row_to_fan_out_item,
                )
                .map_err(db_err)?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(db_err)
        }
    }
}

impl LeaseStore for SqliteWorkflowPersistence {
    fn acquire_lease(
        &self,
        run_id: &str,
        token: &str,
        ttl_seconds: i64,
        now: DateTime<Utc>,
    ) -> Result<Option<i64>, EngineError> {
        // Both sides of the expiry check are `sqlite_time` text, from the caller's `now`.
        let lease_until = sqlite_time(lease_expiry(run_id, ttl_seconds, now)?);
        let mut conn = self.lock()?;
        // One transaction, so the generation read is the one this write produced.
        let tx = write_tx(&mut conn)?;
        tx.execute(
            "UPDATE workflow_runs \
             SET owner_token = :token, \
                 lease_until = :lease_until, \
                 generation  = CASE WHEN owner_token = :token THEN generation ELSE generation + 1 END \
             WHERE id = :run_id \
               AND (owner_token IS NULL \
                    OR lease_until < :now \
                    OR owner_token = :token)",
            named_params! {
                ":token": token,
                ":lease_until": lease_until,
                ":now": sqlite_time(now),
                ":run_id": run_id,
            },
        )
        .map_err(|e| EngineError::Persistence(format!("acquire_lease UPDATE: {e}")))?;

        if tx.changes() == 0u64 {
            return Ok(None);
        }
        let gen: i64 = tx
            .query_row(
                "SELECT generation FROM workflow_runs WHERE id = ?1",
                [run_id],
                |r| r.get(0),
            )
            .map_err(|e| EngineError::Persistence(format!("acquire_lease read generation: {e}")))?;
        tx.commit()?;
        Ok(Some(gen))
    }

    fn release_lease(
        &self,
        run_id: &str,
        token: &str,
        generation: i64,
    ) -> Result<bool, EngineError> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE workflow_runs \
             SET owner_token = NULL, lease_until = NULL \
             WHERE id = :run_id AND owner_token = :token AND generation = :generation",
            named_params! { ":run_id": run_id, ":token": token, ":generation": generation },
        )
        .map_err(|e| EngineError::Persistence(format!("release_lease UPDATE: {e}")))?;
        Ok(conn.changes() == 1u64)
    }

    fn is_run_cancelled(&self, run_id: &str) -> Result<bool, EngineError> {
        let conn = self.lock()?;
        let status: Option<String> = conn
            .query_row(
                "SELECT status FROM workflow_runs WHERE id = ?1",
                rusqlite::params![run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_err)?;
        Ok(matches!(
            status.as_deref(),
            Some("cancelled") | Some("cancelling")
        ))
    }
}

impl SchemaStore for SqliteWorkflowPersistence {
    fn schema_version(&self) -> Result<SchemaVersions, EngineError> {
        let conn = self.lock()?;
        schema_versions(&conn)
    }

    /// Refuse a newer schema, then run [`create_canonical_schema`], which is idempotent.
    /// Like `create_canonical_schema`, it must run outside an open transaction when a
    /// table needs rebuilding, and it refuses, writing nothing, a table whose CHECK on
    /// `status` or `role` would refuse a value runkon-flow writes.
    fn migrate(&self) -> Result<(), EngineError> {
        let conn = self.lock()?;
        refuse_newer_schema(&conn)?;
        create_canonical_schema(&conn)
    }
}

/// Validate that gate selections are within the allowed options for this step.
///
/// The allowed-values set is parsed from the step's `gate_options` JSON column,
/// which the engine writes when a gate starts. Returns an
/// `EngineError::Persistence` describing the violation when a selection is
/// outside the configured option set.
fn validate_gate_selections(
    conn: &Connection,
    step_id: &str,
    selections: &[String],
) -> Result<(), EngineError> {
    let gate_options: Option<String> = conn
        .query_row(
            "SELECT gate_options FROM workflow_run_steps WHERE id = :id",
            named_params![":id": step_id],
            |row| row.get::<_, Option<String>>("gate_options"),
        )
        .map_err(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => {
                EngineError::Persistence(format!("Step not found: {step_id}"))
            }
            other => db_err(other),
        })?;

    let options_json = match gate_options {
        Some(json) => json,
        None => {
            if !selections.is_empty() {
                return Err(EngineError::Persistence(
                    "Gate selections provided but no options configured for this gate".into(),
                ));
            }
            return Ok(());
        }
    };

    let allowed_options: Vec<serde_json::Value> =
        serde_json::from_str(&options_json).map_err(|e| {
            EngineError::Persistence(format!("Invalid gate options JSON in database: {e}"))
        })?;

    let allowed_set: HashSet<String> = allowed_options
        .iter()
        .filter_map(|opt| {
            opt.get("value")
                .and_then(|v| v.as_str().map(|s| s.to_string()))
        })
        .collect();

    if allowed_set.is_empty() {
        return Err(EngineError::Persistence(
            "No valid options found in gate configuration".into(),
        ));
    }

    for selection in selections {
        if !allowed_set.contains(selection.as_str()) {
            let mut sorted: Vec<&str> = allowed_set.iter().map(|s| s.as_str()).collect();
            sorted.sort_unstable();
            return Err(EngineError::Persistence(format!(
                "Invalid gate selection '{selection}' - not in allowed options: [{}]",
                sorted.join(", ")
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use super::{
        add_missing_columns, as_value_list, check_exprs, check_values, create_canonical_schema,
        names_column, record_version, SqliteWorkflowPersistence, CANONICAL_SCHEMA_DDL,
        LEGACY_ROLE_CHECK, LEGACY_RUN_STATUS_CHECK, LEGACY_STEP_STATUS_CHECK, PRE_257_ROLE_CHECK,
        ROLE_CHECK, RUN_STATUS_CHECK, SCHEMA_HISTORY_DDL, STEP_STATUS_CHECK, USAGE_ID_CHUNK,
        V10_RUN_COLUMNS, V11_STEP_COLUMNS, V12_STEP_COLUMNS, V13_STEP_COLUMNS, V4_STEP_COLUMNS,
        V6_STEP_COLUMNS,
    };
    use crate::engine_error::EngineError;
    use crate::traits::persistence::prelude::*;
    use crate::traits::persistence::{GateAnswer, RunStatusWrite};

    fn steps_sql(conn: &rusqlite::Connection) -> String {
        conn.query_row(
            "SELECT sql FROM sqlite_master WHERE name = 'workflow_run_steps'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    /// The versions a fully migrated database records: 1 up to `FLOW_SCHEMA_VERSION`.
    fn all_versions() -> Vec<i64> {
        (1..=FLOW_SCHEMA_VERSION).collect()
    }

    fn history_versions(conn: &rusqlite::Connection) -> Vec<i64> {
        let mut stmt = conn
            .prepare("SELECT version FROM runkon_flow_schema_versions ORDER BY version")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// A DB holding the pre-#169 canonical tables, with a run, an `agent` step and a
    /// fan-out item that references the step. Foreign keys are ON.
    fn legacy_db() -> rusqlite::Connection {
        assert!(CANONICAL_SCHEMA_DDL.contains(ROLE_CHECK));
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&CANONICAL_SCHEMA_DDL.replace(ROLE_CHECK, LEGACY_ROLE_CHECK))
            .unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             INSERT INTO workflow_runs (id, workflow_name) VALUES ('r1', 'wf');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role)
                 VALUES ('s1', 'r1', 'old', 'agent');
             INSERT INTO workflow_run_step_fan_out_items (id, step_run_id, item_type, item_id)
                 VALUES ('f1', 's1', 't', 'i');",
        )
        .unwrap();
        conn
    }

    /// A database that already has a `runkon_flow_schema_history` table in the
    /// refinery shape (`version, name, applied_on, checksum`), as conductor-ai's
    /// does from its earlier refinery migrations, must not stop
    /// `create_canonical_schema`: its version table has a different name.
    #[test]
    fn create_canonical_schema_ignores_a_refinery_history_table() {
        let conn = legacy_db();
        conn.execute_batch(
            "CREATE TABLE runkon_flow_schema_history (
                 version INT4 PRIMARY KEY, name VARCHAR(255),
                 applied_on VARCHAR(255), checksum VARCHAR(255));
             INSERT INTO runkon_flow_schema_history VALUES
                 (1, 'create_workflow_tables', '2026-05-07T03:09:17Z', '753259979722612854');",
        )
        .unwrap();
        create_canonical_schema(&conn).unwrap();
        assert!(history_versions(&conn).contains(&2));
        let refinery_rows: i64 = conn
            .query_row("SELECT count(*) FROM runkon_flow_schema_history", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(
            refinery_rows, 1,
            "the host's refinery table is left as it was"
        );
    }

    #[test]
    fn every_engine_step_role_passes_the_role_check() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        conn.execute(
            "INSERT INTO workflow_runs (id, workflow_name) VALUES ('r', 'wf')",
            [],
        )
        .unwrap();
        let roles = ROLE_CHECK
            .split_once("IN (")
            .and_then(|(_, rest)| rest.strip_suffix("))"))
            .expect("ROLE_CHECK has the form CHECK (role IN (...))")
            .split(',')
            .map(|r| r.trim_matches('\''))
            .collect::<Vec<_>>();
        assert!(roles.len() >= 7, "{roles:?}");
        for role in roles {
            conn.execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role) \
                 VALUES (?1, 'r', ?1, ?1)",
                [role],
            )
            .unwrap_or_else(|e| panic!("role {role} must pass the CHECK: {e}"));
        }
        let err = conn
            .execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role) \
                 VALUES ('b', 'r', 'b', 'bogus')",
                [],
            )
            .unwrap_err();
        assert!(err.to_string().contains("CHECK"), "{err}");
    }

    #[test]
    fn create_canonical_schema_rebuilds_a_pre_169_steps_table() {
        let conn = legacy_db();
        create_canonical_schema(&conn).unwrap();

        assert!(steps_sql(&conn).contains(ROLE_CHECK));
        let kept: String = conn
            .query_row(
                "SELECT role FROM workflow_run_steps WHERE id = 's1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(kept, "agent");
        let fan_out: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM workflow_run_step_fan_out_items",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(fan_out, 1);
        conn.execute(
            "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role) \
             VALUES ('s2', 'r1', 'new', 'actor')",
            [],
        )
        .unwrap();
        for idx in [
            "idx_workflow_run_steps_run",
            "idx_steps_status_gate",
            "idx_workflow_run_steps_child_run_id",
        ] {
            let n: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                    [idx],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "index {idx} must survive the rebuild");
        }
        let fk: i64 = conn
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1, "foreign_keys must be restored");
        let violations: i64 = conn
            .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(violations, 0);
        assert_eq!(history_versions(&conn), all_versions());
    }

    #[test]
    fn create_canonical_schema_rebuild_is_idempotent() {
        let conn = legacy_db();
        create_canonical_schema(&conn).unwrap();
        let sql = steps_sql(&conn);
        create_canonical_schema(&conn).unwrap();
        assert_eq!(steps_sql(&conn), sql);
        assert_eq!(history_versions(&conn), all_versions());
    }

    /// `legacy_db()` plus a host-added column and a trigger. `ALTER TABLE ADD COLUMN`
    /// appends to the stored SQL, so the legacy CHECK is still there and the rebuild runs.
    fn legacy_db_with_host_column_and_trigger() -> rusqlite::Connection {
        let conn = legacy_db();
        conn.execute_batch(
            "ALTER TABLE workflow_run_steps ADD COLUMN worktree_id TEXT;
             UPDATE workflow_run_steps SET worktree_id = 'wt-1' WHERE id = 's1';
             CREATE TRIGGER steps_mark AFTER INSERT ON workflow_run_steps
             BEGIN UPDATE workflow_run_steps SET result_text = 'trigger-ran' WHERE id = NEW.id; END;",
        )
        .unwrap();
        assert!(steps_sql(&conn).contains(LEGACY_ROLE_CHECK));
        conn
    }

    #[test]
    fn rebuild_keeps_host_columns_and_triggers() {
        let conn = legacy_db_with_host_column_and_trigger();
        create_canonical_schema(&conn).unwrap();

        assert!(steps_sql(&conn).contains(ROLE_CHECK));
        let wt: String = conn
            .query_row(
                "SELECT worktree_id FROM workflow_run_steps WHERE id = 's1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(wt, "wt-1");
        conn.execute(
            "INSERT INTO workflow_run_steps (id, workflow_run_id, role, worktree_id) \
             VALUES ('s2', 'r1', 'actor', 'wt-2')",
            [],
        )
        .unwrap();
        let text: String = conn
            .query_row(
                "SELECT result_text FROM workflow_run_steps WHERE id = 's2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(text, "trigger-ran", "the trigger must survive the rebuild");
    }

    #[test]
    fn rebuild_leaves_foreign_keys_off_when_they_were_off() {
        let conn = legacy_db_with_host_column_and_trigger();
        conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        create_canonical_schema(&conn).unwrap();
        let fk: i64 = conn
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 0);
        assert!(steps_sql(&conn).contains(ROLE_CHECK));
    }

    #[test]
    fn rebuild_ignores_foreign_key_violations_that_predate_it() {
        let conn = legacy_db();
        // An orphan fan-out item inserted while foreign keys were not enforced: the
        // host's data, not something the rebuild caused.
        conn.execute_batch(
            "PRAGMA foreign_keys = OFF;
             INSERT INTO workflow_run_step_fan_out_items (id, step_run_id, item_type, item_id)
                 VALUES ('orphan', 'missing', 't', 'i2');
             PRAGMA foreign_keys = ON;",
        )
        .unwrap();
        create_canonical_schema(&conn).unwrap();
        assert!(steps_sql(&conn).contains(ROLE_CHECK));
        let orphans: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM workflow_run_step_fan_out_items WHERE id = 'orphan'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(orphans, 1);
        let fk: i64 = conn
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1, "foreign_keys must be restored after the rebuild");
        assert_eq!(history_versions(&conn), all_versions());
    }

    #[test]
    fn rebuild_survives_a_host_view_and_trigger_on_another_table() {
        let conn = pre_256_db();
        conn.execute_batch(
            "CREATE TABLE host_audit (run_id TEXT);
             CREATE VIEW host_failed_runs AS
                 SELECT id FROM workflow_runs WHERE status = 'failed';
             CREATE TRIGGER host_audit_on_audit AFTER INSERT ON host_audit
             BEGIN
                 UPDATE workflow_runs SET worktree_id = worktree_id WHERE id = NEW.run_id;
             END;",
        )
        .unwrap();
        create_canonical_schema(&conn).unwrap();
        assert!(runs_sql(&conn).contains(RUN_STATUS_CHECK));
        let n: i64 = conn
            .query_row("SELECT COUNT(*) FROM host_failed_runs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 1);
        conn.execute("INSERT INTO host_audit (run_id) VALUES ('r1')", [])
            .unwrap();
        let legacy: i64 = conn
            .query_row("PRAGMA legacy_alter_table", [], |r| r.get(0))
            .unwrap();
        assert_eq!(legacy, 0, "legacy_alter_table must be restored");
    }

    fn runs_sql(conn: &rusqlite::Connection) -> String {
        conn.query_row(
            "SELECT sql FROM sqlite_master WHERE name = 'workflow_runs'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    /// A DB holding the pre-#256 canonical tables (status CHECKs without `'stopped'`),
    /// with a run, a step, a fan-out item, and a host column on `workflow_runs`.
    /// Foreign keys are ON.
    fn pre_256_db() -> rusqlite::Connection {
        assert!(CANONICAL_SCHEMA_DDL.contains(RUN_STATUS_CHECK));
        assert!(CANONICAL_SCHEMA_DDL.contains(STEP_STATUS_CHECK));
        assert!(CANONICAL_SCHEMA_DDL.contains(ROLE_CHECK));
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            &CANONICAL_SCHEMA_DDL
                .replace(RUN_STATUS_CHECK, LEGACY_RUN_STATUS_CHECK)
                .replace(STEP_STATUS_CHECK, LEGACY_STEP_STATUS_CHECK)
                .replace(ROLE_CHECK, PRE_257_ROLE_CHECK),
        )
        .unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             ALTER TABLE workflow_runs ADD COLUMN worktree_id TEXT;
             INSERT INTO workflow_runs (id, workflow_name, status, worktree_id)
                 VALUES ('r1', 'wf', 'failed', 'wt-1');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status)
                 VALUES ('s1', 'r1', 'check', 'script', 'failed');
             INSERT INTO workflow_run_step_fan_out_items (id, step_run_id, item_type, item_id)
                 VALUES ('f1', 's1', 't', 'i');",
        )
        .unwrap();
        assert!(conn
            .execute(
                "UPDATE workflow_runs SET status = 'stopped' WHERE id = 'r1'",
                []
            )
            .is_err());
        conn
    }

    #[test]
    fn fresh_canonical_schema_admits_stopped_runs_and_steps() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, status) VALUES ('r', 'wf', 'stopped');
             INSERT INTO workflow_run_steps (id, workflow_run_id, role, status)
                 VALUES ('s', 'r', 'script', 'stopped');",
        )
        .unwrap();
        assert_eq!(history_versions(&conn), all_versions());
    }

    #[test]
    fn create_canonical_schema_widens_pre_256_status_checks() {
        let conn = pre_256_db();
        create_canonical_schema(&conn).unwrap();

        assert!(runs_sql(&conn).contains(RUN_STATUS_CHECK));
        assert!(steps_sql(&conn).contains(STEP_STATUS_CHECK));
        let (status, wt): (String, String) = conn
            .query_row(
                "SELECT status, worktree_id FROM workflow_runs WHERE id = 'r1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((status.as_str(), wt.as_str()), ("failed", "wt-1"));
        let step_status: String = conn
            .query_row(
                "SELECT status FROM workflow_run_steps WHERE id = 's1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(step_status, "failed");
        conn.execute_batch(
            "UPDATE workflow_runs SET status = 'stopped' WHERE id = 'r1';
             UPDATE workflow_run_steps SET status = 'stopped' WHERE id = 's1';",
        )
        .unwrap();
        for idx in [
            "idx_workflow_runs_status",
            "idx_workflow_runs_parent_workflow_run_id",
            "idx_workflow_run_steps_run",
            "idx_steps_status_gate",
        ] {
            let n: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                    [idx],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "index {idx} must survive the rebuild");
        }
        let fk: i64 = conn
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1, "foreign_keys must be restored");
        let violations: i64 = conn
            .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(violations, 0);
        // The steps table still references workflow_runs, and the reference is enforced.
        assert!(conn
            .execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, role) \
                 VALUES ('s2', 'missing', 'script')",
                [],
            )
            .is_err());
        assert_eq!(history_versions(&conn), all_versions());
    }

    /// A v2-era database (runkon's DDL before #256 and #257: no `'stopped'`, no
    /// `'loop'` role) migrates, keeps its rows, and accepts a `loop` step row.
    #[test]
    fn v2_era_db_migrates_and_accepts_a_loop_row() {
        let conn = pre_256_db();
        assert!(steps_sql(&conn).contains(PRE_257_ROLE_CHECK));
        assert!(conn
            .execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role) \
                 VALUES ('l0', 'r1', 'review.blocking:over_budget', 'loop')",
                [],
            )
            .is_err());

        create_canonical_schema(&conn).unwrap();

        let sql = steps_sql(&conn);
        assert!(sql.contains(ROLE_CHECK), "{sql}");
        assert!(!sql.contains(PRE_257_ROLE_CHECK), "{sql}");
        let kept: String = conn
            .query_row(
                "SELECT step_name FROM workflow_run_steps WHERE id = 's1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(kept, "check");
        conn.execute(
            "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status) \
             VALUES ('l1', 'r1', 'review.blocking:over_budget', 'loop', 'completed')",
            [],
        )
        .expect("a migrated table must admit role 'loop'");
        assert_eq!(history_versions(&conn), all_versions());
    }

    /// A database already at the current v3 is not rebuilt again.
    #[test]
    fn current_v3_db_is_a_no_op() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        let (runs, steps) = (runs_sql(&conn), steps_sql(&conn));
        assert!(steps.contains(ROLE_CHECK));
        let applied_at: String = conn
            .query_row(
                "SELECT applied_at FROM runkon_flow_schema_versions WHERE version = 3",
                [],
                |r| r.get(0),
            )
            .unwrap();
        conn.execute(
            "INSERT INTO workflow_runs (id, workflow_name) VALUES ('r', 'wf')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role) \
             VALUES ('l', 'r', 'x.y:over_budget', 'loop')",
            [],
        )
        .unwrap();

        create_canonical_schema(&conn).unwrap();

        assert_eq!(runs_sql(&conn), runs);
        assert_eq!(steps_sql(&conn), steps);
        assert_eq!(history_versions(&conn), all_versions());
        let applied_again: String = conn
            .query_row(
                "SELECT applied_at FROM runkon_flow_schema_versions WHERE version = 3",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(applied_again, applied_at);
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM workflow_run_steps", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 1);
    }

    #[test]
    fn status_check_widening_is_idempotent() {
        let conn = pre_256_db();
        create_canonical_schema(&conn).unwrap();
        let (runs, steps) = (runs_sql(&conn), steps_sql(&conn));
        create_canonical_schema(&conn).unwrap();
        assert_eq!(runs_sql(&conn), runs);
        assert_eq!(steps_sql(&conn), steps);
        assert_eq!(history_versions(&conn), all_versions());
    }

    /// A host's status CHECKs that list fewer values than runkon's are refused, and
    /// nothing is written (#473).
    #[test]
    fn create_canonical_schema_refuses_a_narrower_host_status_check() {
        let host_check = "CHECK (status IN ('pending','running','completed','failed'))";
        let conn = host_db(&[
            (RUN_STATUS_CHECK, host_check),
            (STEP_STATUS_CHECK, host_check),
        ]);
        let (runs, steps) = (runs_sql(&conn), steps_sql(&conn));
        let msg = persistence_message(create_canonical_schema(&conn).unwrap_err());
        assert!(msg.contains("workflow_runs.status"), "{msg}");
        assert!(msg.contains("'cancelled'"), "{msg}");
        assert_eq!(runs_sql(&conn), runs);
        assert_eq!(steps_sql(&conn), steps);
        assert!(!has_history_table(&conn));
    }

    // --- The CHECKs of a host's tables (#473) ---

    /// A database made from `CANONICAL_SCHEMA_DDL` with each `(from, to)` replaced, as a
    /// host's own migrations might have made it.
    fn host_db(replacements: &[(&str, &str)]) -> rusqlite::Connection {
        let mut ddl = CANONICAL_SCHEMA_DDL.to_string();
        for (from, to) in replacements {
            assert!(ddl.contains(from), "the DDL has {from}");
            ddl = ddl.replace(from, to);
        }
        let conn = runkon_test_support::sql::memory_conn();
        conn.execute_batch(&ddl).unwrap();
        conn
    }

    fn has_history_table(conn: &rusqlite::Connection) -> bool {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'runkon_flow_schema_versions')",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn persistence_message(err: EngineError) -> String {
        match err {
            EngineError::Persistence(msg) => msg,
            other => panic!("expected EngineError::Persistence, got {other:?}"),
        }
    }

    /// The values runkon writes to one column, from this build's CHECK.
    fn own_values(check: &str, column: &str) -> Vec<String> {
        check_values(check, column).unwrap()
    }

    /// `CHECK (column IN ('a','b',…))` for `values`.
    fn list_check(column: &str, values: &[String]) -> String {
        let list: Vec<String> = values.iter().map(|v| format!("'{v}'")).collect();
        format!("CHECK ({column} IN ({}))", list.join(","))
    }

    /// Asserts that `create_canonical_schema` refuses `conn` with a message naming
    /// `table.column` and `missing`, leaves both tables' SQL as it was and creates no
    /// history table.
    fn assert_refused(conn: &rusqlite::Connection, table_column: &str, missing: &str) -> String {
        let (runs, steps) = (runs_sql(conn), steps_sql(conn));
        let msg = persistence_message(create_canonical_schema(conn).unwrap_err());
        assert!(msg.contains(table_column), "{msg}");
        assert!(msg.contains(missing), "{msg}");
        assert_eq!(runs_sql(conn), runs, "nothing is written");
        assert_eq!(steps_sql(conn), steps, "nothing is written");
        assert!(!has_history_table(conn), "no version is recorded");
        msg
    }

    /// Asserts that `create_canonical_schema` accepts `conn` without rebuilding either
    /// table, records every version, and that every value runkon writes fits.
    fn assert_accepted(conn: &rusqlite::Connection) {
        let (runs, steps) = (runs_sql(conn), steps_sql(conn));
        create_canonical_schema(conn).unwrap();
        assert_eq!(runs_sql(conn), runs, "no rebuild");
        assert_eq!(steps_sql(conn), steps, "no rebuild");
        assert_eq!(history_versions(conn), all_versions());
        for status in own_values(RUN_STATUS_CHECK, "status") {
            conn.execute(
                "INSERT INTO workflow_runs (id, workflow_name, status) VALUES (?1, 'wf', ?1)",
                [&status],
            )
            .unwrap();
        }
        for role in own_values(ROLE_CHECK, "role") {
            conn.execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, role) \
                 VALUES ('role-' || ?1, 'pending', ?1)",
                [&role],
            )
            .unwrap();
        }
        for status in own_values(STEP_STATUS_CHECK, "status") {
            conn.execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, role, status) \
                 VALUES ('status-' || ?1, 'pending', 'actor', ?1)",
                [&status],
            )
            .unwrap();
        }
    }

    #[test]
    fn a_role_check_without_one_role_is_refused() {
        // Not 'loop': the list without it is PRE_257_ROLE_CHECK, which is widened.
        let narrower = ROLE_CHECK.replace("'script',", "");
        assert_ne!(narrower, ROLE_CHECK);
        assert_ne!(narrower, PRE_257_ROLE_CHECK);
        let conn = host_db(&[(ROLE_CHECK, narrower.as_str())]);
        let msg = assert_refused(&conn, "workflow_run_steps.role", "'script'");
        assert!(!msg.contains("'loop'"), "only the missing role: {msg}");
    }

    #[test]
    fn a_run_status_check_without_one_status_is_refused() {
        let narrower = RUN_STATUS_CHECK.replace("'needs_resume',", "");
        assert_ne!(narrower, RUN_STATUS_CHECK);
        let conn = host_db(&[(RUN_STATUS_CHECK, narrower.as_str())]);
        let msg = assert_refused(&conn, "workflow_runs.status", "'needs_resume'");
        assert!(!msg.contains("'pending'"), "only the missing status: {msg}");
    }

    #[test]
    fn a_step_status_check_without_one_status_is_refused() {
        let narrower = STEP_STATUS_CHECK.replace("'timed_out',", "");
        assert_ne!(narrower, STEP_STATUS_CHECK);
        let conn = host_db(&[(STEP_STATUS_CHECK, narrower.as_str())]);
        let msg = assert_refused(&conn, "workflow_run_steps.status", "'timed_out'");
        assert!(!msg.contains("'pending'"), "only the missing status: {msg}");
    }

    #[test]
    fn a_narrower_check_records_no_new_version() {
        let narrower = STEP_STATUS_CHECK.replace("'timed_out',", "");
        let conn = host_db(&[(STEP_STATUS_CHECK, narrower.as_str())]);
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        for version in 1..=9 {
            record_version(&conn, version, "an earlier build").unwrap();
        }
        let steps = steps_sql(&conn);
        let msg = persistence_message(create_canonical_schema(&conn).unwrap_err());
        assert!(msg.contains("workflow_run_steps.status"), "{msg}");
        assert!(msg.contains("'timed_out'"), "{msg}");
        assert_eq!(history_versions(&conn), vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
        assert_eq!(steps_sql(&conn), steps);
    }

    #[test]
    fn migrate_refuses_a_narrower_check() {
        let narrower = RUN_STATUS_CHECK.replace("'needs_resume',", "");
        let conn = shared(host_db(&[(RUN_STATUS_CHECK, narrower.as_str())]));
        let runs = runs_sql(&conn.lock().unwrap());
        let p = SqliteWorkflowPersistence::from_shared_connection(conn.clone());
        let msg = persistence_message(p.migrate().unwrap_err());
        assert!(msg.contains("workflow_runs.status"), "{msg}");
        assert!(msg.contains("'needs_resume'"), "{msg}");
        let c = conn.lock().unwrap();
        assert_eq!(runs_sql(&c), runs);
        assert!(!has_history_table(&c));
    }

    #[test]
    fn a_wider_check_is_accepted() {
        let role = ROLE_CHECK.replace("'loop'", "'loop','host_only'");
        let run_status = RUN_STATUS_CHECK.replace("'stopped'", "'stopped','host_only'");
        let step_status = STEP_STATUS_CHECK.replace("'stopped'", "'host_only','stopped'");
        let conn = host_db(&[
            (ROLE_CHECK, role.as_str()),
            (RUN_STATUS_CHECK, run_status.as_str()),
            (STEP_STATUS_CHECK, step_status.as_str()),
        ]);
        assert_accepted(&conn);
    }

    #[test]
    fn a_check_in_another_order_is_accepted() {
        let reversed = |check: &str, column: &str| {
            let mut values = own_values(check, column);
            values.reverse();
            list_check(column, &values)
        };
        let role = reversed(ROLE_CHECK, "role");
        let run_status = reversed(RUN_STATUS_CHECK, "status");
        let step_status = reversed(STEP_STATUS_CHECK, "status");
        let conn = host_db(&[
            (ROLE_CHECK, role.as_str()),
            (RUN_STATUS_CHECK, run_status.as_str()),
            (STEP_STATUS_CHECK, step_status.as_str()),
        ]);
        assert_accepted(&conn);
    }

    #[test]
    fn a_check_with_other_whitespace_is_accepted() {
        let spaced = |check: &str, column: &str| {
            let list: Vec<String> = own_values(check, column)
                .iter()
                .map(|v| format!("'{v}'"))
                .collect();
            format!(
                "check(\n  {column}   in(/* runkon's */ {} \n) )",
                list.join(" ,\n\t")
            )
        };
        let role = spaced(ROLE_CHECK, "role");
        let run_status = spaced(RUN_STATUS_CHECK, "status");
        let step_status = spaced(STEP_STATUS_CHECK, "status");
        let conn = host_db(&[
            (ROLE_CHECK, role.as_str()),
            (RUN_STATUS_CHECK, run_status.as_str()),
            (STEP_STATUS_CHECK, step_status.as_str()),
        ]);
        assert_accepted(&conn);
    }

    #[test]
    fn a_table_without_checks_is_accepted() {
        let conn = host_db(&[
            (ROLE_CHECK, ""),
            (RUN_STATUS_CHECK, ""),
            (STEP_STATUS_CHECK, ""),
        ]);
        // A host CHECK on a host column is the host's own and is not compared.
        conn.execute_batch(
            "ALTER TABLE workflow_runs ADD COLUMN host_status TEXT CHECK (host_status IN ('a'));",
        )
        .unwrap();
        assert_accepted(&conn);
    }

    #[test]
    fn a_role_check_that_is_not_a_list_is_refused() {
        let conn = host_db(&[(ROLE_CHECK, "CHECK (length(role) > 0)")]);
        assert_refused(&conn, "workflow_run_steps.role", "CHECK (length(role) > 0)");
    }

    /// The rebuild of `workflow_runs` (#256) keeps a host's column, index and trigger,
    /// as the one of `workflow_run_steps` does.
    #[test]
    fn rebuild_of_workflow_runs_keeps_host_columns_index_and_trigger() {
        let conn = pre_256_db();
        conn.execute_batch(
            "CREATE INDEX host_runs_worktree ON workflow_runs(worktree_id);
             CREATE TRIGGER host_runs_mark AFTER INSERT ON workflow_runs
             BEGIN UPDATE workflow_runs SET result_summary = 'trigger-ran' WHERE id = NEW.id; END;",
        )
        .unwrap();
        assert!(runs_sql(&conn).contains(LEGACY_RUN_STATUS_CHECK));

        create_canonical_schema(&conn).unwrap();

        assert!(runs_sql(&conn).contains(RUN_STATUS_CHECK));
        let wt: String = conn
            .query_row(
                "SELECT worktree_id FROM workflow_runs WHERE id = 'r1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(wt, "wt-1");
        let index: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master \
                 WHERE type = 'index' AND name = 'host_runs_worktree' AND tbl_name = 'workflow_runs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(index, 1, "the host's index must survive the rebuild");
        conn.execute(
            "INSERT INTO workflow_runs (id, workflow_name, status, worktree_id) \
             VALUES ('r2', 'wf', 'stopped', 'wt-2')",
            [],
        )
        .unwrap();
        let summary: String = conn
            .query_row(
                "SELECT result_summary FROM workflow_runs WHERE id = 'r2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            summary, "trigger-ran",
            "the trigger must survive the rebuild"
        );
    }

    #[test]
    fn runkon_checks_parse_to_their_values() {
        assert_eq!(
            own_values(ROLE_CHECK, "role"),
            ["actor", "reviewer", "gate", "workflow", "script", "foreach", "agent", "loop"]
        );
        assert_eq!(
            own_values(RUN_STATUS_CHECK, "status"),
            [
                "pending",
                "running",
                "completed",
                "failed",
                "cancelled",
                "waiting",
                "needs_resume",
                "cancelling",
                "stopped"
            ]
        );
        assert_eq!(
            own_values(STEP_STATUS_CHECK, "status"),
            [
                "pending",
                "running",
                "completed",
                "failed",
                "skipped",
                "waiting",
                "timed_out",
                "stopped"
            ]
        );
    }

    #[test]
    fn check_parser_reads_quoted_identifiers_any_case() {
        let checks = check_exprs(
            "CREATE TABLE t (\"Status\" TEXT CHECK ([status] IN ('a')), \
             `role` TEXT ChEcK (`ROLE` in ('b')))",
        )
        .unwrap();
        assert_eq!(checks.len(), 2);
        assert_eq!(as_value_list(&checks[0].body, "status").unwrap(), ["a"]);
        assert_eq!(as_value_list(&checks[1].body, "role").unwrap(), ["b"]);
    }

    #[test]
    fn check_parser_reads_doubled_quotes_in_values() {
        let checks = check_exprs("CHECK (status IN ('it''s', 'b'))").unwrap();
        assert_eq!(
            as_value_list(&checks[0].body, "status").unwrap(),
            ["it's", "b"]
        );
    }

    #[test]
    fn check_parser_skips_comments() {
        let checks = check_exprs(
            "CREATE TABLE t (status TEXT -- CHECK (status IN ('x'))\n\
             /* CHECK (status IN ('y')) */ CHECK (status IN ('a')))",
        )
        .unwrap();
        assert_eq!(checks.len(), 1);
        assert_eq!(as_value_list(&checks[0].body, "status").unwrap(), ["a"]);
    }

    #[test]
    fn check_parser_reads_a_named_table_constraint() {
        let checks = check_exprs(
            "CREATE TABLE t (status TEXT, CONSTRAINT status_ok CHECK (status IN ('a','b')))",
        )
        .unwrap();
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].text, "CHECK (status IN ('a','b'))");
        assert_eq!(
            as_value_list(&checks[0].body, "status").unwrap(),
            ["a", "b"]
        );
    }

    #[test]
    fn check_parser_matches_whole_identifiers_outside_strings() {
        let checks = check_exprs(
            "CREATE TABLE t (worktree_status TEXT CHECK (worktree_status IN ('a')), \
             note TEXT CHECK (note <> 'status'))",
        )
        .unwrap();
        assert_eq!(checks.len(), 2);
        assert!(!names_column(&checks[0].body, "status"));
        assert!(!names_column(&checks[1].body, "status"));
    }

    #[test]
    fn check_parser_reads_only_a_plain_value_list() {
        for sql in [
            "CHECK (status IN ('a') OR status IS NULL)",
            "CHECK (status NOT IN ('a'))",
            "CHECK (status IN ())",
            "CHECK (status IN ('a',))",
            "CHECK (status IN ('a' 'b'))",
            "CHECK (status IN (1, 2))",
            "CHECK (length(status) > 0)",
        ] {
            let checks = check_exprs(sql).unwrap();
            assert!(names_column(&checks[0].body, "status"), "{sql}");
            assert_eq!(as_value_list(&checks[0].body, "status"), None, "{sql}");
        }
    }

    #[test]
    fn check_parser_keeps_the_check_text_and_refuses_unbalanced_parens() {
        let checks = check_exprs("x CHECK ( length(role) > 0 ) y").unwrap();
        assert_eq!(checks[0].text, "CHECK ( length(role) > 0 )");
        assert!(check_exprs("CHECK (status IN ('a')").is_err());
        assert!(check_exprs("CHECK (status IN ('a))").is_err());
    }

    #[test]
    fn create_canonical_schema_refuses_status_rebuild_inside_a_transaction() {
        let conn = pre_256_db();
        let before = runs_sql(&conn);
        conn.execute_batch("BEGIN").unwrap();
        let err = create_canonical_schema(&conn).unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
        conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(runs_sql(&conn), before);
    }

    #[test]
    fn create_canonical_schema_refuses_rebuild_inside_a_transaction() {
        let conn = legacy_db();
        let before = steps_sql(&conn);
        conn.execute_batch("BEGIN").unwrap();
        let err = create_canonical_schema(&conn).unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
        conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(steps_sql(&conn), before);
    }

    #[test]
    fn create_canonical_schema_creates_three_tables() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).expect("create_canonical_schema must succeed");

        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        let tables: Vec<String> = stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();

        assert!(
            tables.contains(&"workflow_run_step_fan_out_items".to_string()),
            "workflow_run_step_fan_out_items table must exist"
        );
        assert!(
            tables.contains(&"workflow_run_steps".to_string()),
            "workflow_run_steps table must exist"
        );
        assert!(
            tables.contains(&"workflow_runs".to_string()),
            "workflow_runs table must exist"
        );
        assert!(
            tables.contains(&"workflow_step_usage".to_string()),
            "workflow_step_usage table must exist"
        );
        assert!(
            tables.contains(&"workflow_run_waits".to_string()),
            "workflow_run_waits table must exist"
        );
        assert!(
            tables.contains(&"runkon_flow_schema_versions".to_string()),
            "runkon_flow_schema_versions table must exist"
        );

        let mut idx_stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' \
                 AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )
            .unwrap();
        let indexes: Vec<String> = idx_stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();

        for expected in &[
            "idx_fan_out_items_step",
            "idx_steps_status_gate",
            "idx_workflow_run_steps_child_run_id",
            "idx_workflow_run_steps_run",
            "idx_workflow_runs_parent_id",
            "idx_workflow_runs_parent_workflow_run_id",
            "idx_workflow_runs_status",
            "idx_workflow_runs_status_id",
            "idx_workflow_runs_workflow_name_id",
            "idx_workflow_step_usage_run",
            "idx_workflow_run_waits_run",
        ] {
            assert!(
                indexes.contains(&(*expected).to_string()),
                "expected index {expected} to exist"
            );
        }
    }

    #[test]
    fn insert_step_persists_gate_metadata_at_insert() {
        use crate::traits::persistence::{GateOption, GateStepInfo, NewRun, NewStep};
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        let p = SqliteWorkflowPersistence::from_shared_connection(std::sync::Arc::new(
            std::sync::Mutex::new(conn),
        ));
        let run = p
            .create_run(
                NewRun {
                    workflow_name: "gate-wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        for (name, gate, retry) in [
            (
                "g",
                Some(GateStepInfo {
                    gate_type: "human".into(),
                    prompt: Some("ok?".into()),
                    timeout_secs: Some(60),
                    options: vec![GateOption {
                        value: "a".into(),
                        label: "Alpha".into(),
                    }],
                }),
                None,
            ),
            (
                "g_running",
                Some(GateStepInfo {
                    gate_type: "human".into(),
                    prompt: None,
                    timeout_secs: Some(5),
                    options: vec![],
                }),
                Some(0),
            ),
            (
                "g_no_limit",
                Some(GateStepInfo {
                    gate_type: "human_approval".into(),
                    prompt: None,
                    timeout_secs: None,
                    options: vec![],
                }),
                None,
            ),
            ("plain", None, Some(0)),
        ] {
            p.insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: name.to_string(),
                    role: "gate".to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: retry,
                    gate,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        }
        let steps = p.get_steps(&run.id).unwrap();
        let g = steps.iter().find(|s| s.step_name == "g").unwrap();
        assert_eq!(g.gate_type.as_deref(), Some("human"));
        assert_eq!(g.gate_prompt.as_deref(), Some("ok?"));
        assert_eq!(g.gate_timeout.as_deref(), Some("60s"));
        assert_eq!(
            g.gate_options.as_deref(),
            Some(r#"[{"label":"Alpha","value":"a"}]"#)
        );
        let gr = steps.iter().find(|s| s.step_name == "g_running").unwrap();
        assert_eq!(gr.status, crate::status::WorkflowStepStatus::Running);
        assert_eq!(gr.gate_type.as_deref(), Some("human"));
        assert!(gr.gate_prompt.is_none());
        assert_eq!(gr.gate_timeout.as_deref(), Some("5s"));
        assert!(gr.gate_options.is_none());
        // A gate with no time limit (`timeout = none`) stores `gate_timeout` as NULL.
        let nl = steps.iter().find(|s| s.step_name == "g_no_limit").unwrap();
        assert_eq!(nl.gate_type.as_deref(), Some("human_approval"));
        assert_eq!(nl.gate_timeout, None);
        let plain = steps.iter().find(|s| s.step_name == "plain").unwrap();
        assert!(plain.gate_type.is_none() && plain.gate_options.is_none());
    }

    /// #128: `retry_count: None` must store 0, not NULL, against the canonical schema's
    /// `retry_count INTEGER NOT NULL DEFAULT 0`. A waiting gate inserts with `None`.
    #[test]
    fn insert_step_stores_retry_count_zero_for_pending_and_given_value_for_running() {
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::{GateStepInfo, NewRun, NewStep};
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        let p = SqliteWorkflowPersistence::from_shared_connection(std::sync::Arc::new(
            std::sync::Mutex::new(conn),
        ));
        let run = p
            .create_run(
                NewRun {
                    workflow_name: "retry-wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let waiting_gate = Some(GateStepInfo {
            gate_type: "human_approval".into(),
            prompt: Some("approve?".into()),
            timeout_secs: Some(60),
            options: vec![],
        });
        for (name, role, gate, retry) in [
            ("pending", "agent", None, None),
            ("waiting-gate", "gate", waiting_gate, None),
            ("running", "agent", None, Some(3)),
        ] {
            p.insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: name.to_string(),
                    role: role.to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: retry,
                    gate,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap_or_else(|e| panic!("insert_step({name}) must succeed: {e:?}"));
        }
        let steps = p.get_steps(&run.id).unwrap();
        let step = |n: &str| steps.iter().find(|s| s.step_name == n).unwrap();
        assert_eq!(step("pending").status, WorkflowStepStatus::Pending);
        assert_eq!(step("pending").retry_count, 0);
        assert_eq!(step("waiting-gate").status, WorkflowStepStatus::Pending);
        assert_eq!(step("waiting-gate").retry_count, 0);
        assert_eq!(
            step("waiting-gate").gate_type.as_deref(),
            Some("human_approval")
        );
        assert_eq!(step("running").status, WorkflowStepStatus::Running);
        assert_eq!(step("running").retry_count, 3);
    }

    #[test]
    fn create_canonical_schema_is_idempotent() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).expect("first call must succeed");
        create_canonical_schema(&conn).expect("second call must also succeed (idempotent)");

        let table_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            table_count, 7,
            "table count must remain 7 (5 canonical + schema history + wake counter) \
             after second call"
        );
    }

    #[test]
    fn create_canonical_schema_supports_full_persistence_round_trip() {
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::{NewRun, NewStep, StepUpdate};

        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).expect("schema setup must succeed");
        runkon_test_support::sql::record_sql(&mut conn);
        let conn = Arc::new(Mutex::new(conn));
        let p = SqliteWorkflowPersistence::from_shared_connection(Arc::clone(&conn));

        let run = p
            .create_run(
                NewRun {
                    workflow_name: "round-trip-wf".to_string(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".to_string(),
                    definition_snapshot: None,
                    parent_workflow_run_id: None,
                },
                chrono::Utc::now(),
            )
            .expect("create_run must succeed against canonical schema");

        let step_id = p
            .insert_step(
                NewStep {
                    generation: 0,
                    workflow_run_id: run.id.clone(),
                    step_name: "step-1".to_string(),
                    role: "agent".to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: None,
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .expect("insert_step must succeed");

        p.update_step(
            &step_id,
            StepUpdate {
                result_text: Some("ok".to_string()),
                retry_count: Some(0),
                ..StepUpdate::new(run.generation, WorkflowStepStatus::Completed)
            },
            chrono::Utc::now(),
        )
        .expect("update_step must succeed");

        let fetched = p
            .get_run(&run.id)
            .expect("get_run must not error")
            .expect("run must exist");
        assert_eq!(fetched.workflow_name, "round-trip-wf");
        assert_eq!(fetched.generation, 0);

        let steps = p.get_steps(&run.id).expect("get_steps must not error");
        assert_eq!(steps.len(), 1, "one step must be present");
        assert_eq!(steps[0].step_name, "step-1");
        assert_eq!(steps[0].status, WorkflowStepStatus::Completed);
        assert_eq!(steps[0].result_text.as_deref(), Some("ok"));
    }

    /// Create an in-memory SQLite DB with the minimal schema for acquire_lease tests.
    fn make_lease_db() -> (SqliteWorkflowPersistence, String) {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE workflow_runs (
                id TEXT PRIMARY KEY,
                owner_token TEXT,
                lease_until TEXT,
                generation INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO workflow_runs (id) VALUES ('run-1');",
        )
        .unwrap();
        let p = SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn)));
        (p, "run-1".to_string())
    }

    #[test]
    fn acquire_lease_increments_generation_on_new_owner() {
        let (p, run_id) = make_lease_db();

        let gen1 = p
            .acquire_lease(&run_id, "tok", 60, chrono::Utc::now())
            .unwrap();
        assert_eq!(gen1, Some(1), "first acquire should return generation 1");

        // Same-token renewal must NOT increment generation.
        let gen2 = p
            .acquire_lease(&run_id, "tok", 60, chrono::Utc::now())
            .unwrap();
        assert_eq!(
            gen2,
            Some(1),
            "same-token re-acquire must not increment generation"
        );
    }

    /// create a minimal DB with workflow_runs + workflow_run_steps for update_step tests.
    fn make_step_db() -> (SqliteWorkflowPersistence, String, String) {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE workflow_runs (
                id TEXT PRIMARY KEY,
                owner_token TEXT,
                lease_until TEXT,
                generation INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE workflow_run_steps (
                id TEXT PRIMARY KEY,
                workflow_run_id TEXT NOT NULL REFERENCES workflow_runs(id),
                step_name TEXT NOT NULL DEFAULT '',
                role TEXT NOT NULL DEFAULT 'actor',
                can_commit INTEGER NOT NULL DEFAULT 0,
                condition_expr TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                started_at TEXT,
                ended_at TEXT,
                result_text TEXT,
                context_out TEXT,
                markers_out TEXT,
                retry_count INTEGER NOT NULL DEFAULT 0,
                structured_output TEXT,
                step_error TEXT,
                child_run_id TEXT,
                position INTEGER NOT NULL DEFAULT 0,
                iteration INTEGER NOT NULL DEFAULT 0,
                output_file TEXT,
                gate_options TEXT,
                gate_type TEXT,
                gate_approved_by TEXT,
                gate_approved_at TEXT,
                gate_feedback TEXT,
                progress TEXT,
                last_output_at TEXT,
                script_file TEXT,
                script_layer TEXT,
                failure_cause TEXT,
                script_wait TEXT,
                progress_at TEXT
            );
            INSERT INTO workflow_runs (id, generation) VALUES ('run-1', 1);
            INSERT INTO workflow_run_steps (id, workflow_run_id, status) VALUES ('step-1', 'run-1', 'running');",
        )
        .unwrap();
        let p = SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn)));
        (p, "run-1".to_string(), "step-1".to_string())
    }

    fn make_run_db() -> (SqliteWorkflowPersistence, String) {
        use crate::traits::persistence::NewRun;
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        let p = SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn)));
        let run = p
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
            .unwrap();
        (p, run.id)
    }

    fn new_step_with_generation(
        run_id: &str,
        generation: i64,
    ) -> crate::traits::persistence::NewStep {
        crate::traits::persistence::NewStep {
            generation,
            workflow_run_id: run_id.to_string(),
            step_name: "s".to_string(),
            role: "actor".to_string(),
            can_commit: false,
            position: 0,
            iteration: 0,
            retry_count: None,
            gate: None,
            script: None,
        }
    }

    #[test]
    fn insert_step_returns_lease_lost_on_stale_generation() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;

        let (p, run_id) = make_run_db();
        // Acquire lease -> generation becomes 1.
        p.acquire_lease(&run_id, "tok", 60, chrono::Utc::now())
            .unwrap();

        let result = p.insert_step(new_step_with_generation(&run_id, 0), chrono::Utc::now());
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "stale generation should return LeaseLost; got {result:?}"
        );
        assert!(p.get_steps(&run_id).unwrap().is_empty());

        p.insert_step(new_step_with_generation(&run_id, 1), chrono::Utc::now())
            .unwrap();
        assert_eq!(p.get_steps(&run_id).unwrap().len(), 1);
    }

    #[test]
    fn insert_step_refused_after_lease_takeover() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;

        let (p, run_id) = make_run_db();
        let t0 = chrono::Utc::now();
        let gen_a = p.acquire_lease(&run_id, "a", 60, t0).unwrap().unwrap();
        // A's lease has expired by B's `now`; B takes over and the generation moves on.
        let gen_b = p
            .acquire_lease(&run_id, "b", 60, t0 + chrono::Duration::seconds(70))
            .unwrap()
            .unwrap();
        assert_ne!(gen_a, gen_b);

        let result = p.insert_step(new_step_with_generation(&run_id, gen_a), chrono::Utc::now());
        assert!(matches!(
            result,
            Err(EngineError::Cancelled(CancellationReason::LeaseLost))
        ));
        assert!(p.get_steps(&run_id).unwrap().is_empty());
    }

    #[test]
    fn insert_step_unknown_run_is_a_persistence_error() {
        use crate::engine_error::EngineError;

        let (p, _run_id) = make_run_db();
        let result = p.insert_step(new_step_with_generation("missing", 0), chrono::Utc::now());
        assert!(
            matches!(result, Err(EngineError::Persistence(_))),
            "{result:?}"
        );
    }

    #[test]
    fn update_step_starting_branch_returns_lease_lost_on_stale_generation() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::StepUpdate;

        let (p, _run_id, step_id) = make_step_db();

        // DB has generation=1; send generation=0 (stale).
        let result = p.update_step(
            &step_id,
            StepUpdate::new(0, WorkflowStepStatus::Running),
            chrono::Utc::now(),
        );
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "starting branch should return LeaseLost on stale generation; got {result:?}"
        );
    }

    #[test]
    fn update_step_terminal_branch_returns_lease_lost_on_stale_generation() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::StepUpdate;

        let (p, _run_id, step_id) = make_step_db();

        // DB has generation=1; send generation=0 (stale).
        let result = p.update_step(
            &step_id,
            StepUpdate::new(0, WorkflowStepStatus::Completed),
            chrono::Utc::now(),
        );
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "terminal branch should return LeaseLost on stale generation; got {result:?}"
        );
    }

    #[test]
    fn update_step_does_not_overwrite_a_stopped_step() {
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::StepUpdate;

        let (p, _run_id, step_id) = make_step_db();
        p.update_step(
            &step_id,
            StepUpdate::stopped(1, "not ready", 0, None),
            chrono::Utc::now(),
        )
        .expect("stopping the step must succeed");
        p.update_step(
            &step_id,
            StepUpdate::failed(1, "overwrite attempt", 0),
            chrono::Utc::now(),
        )
        .expect("a write to a terminal row is a no-op, not an error");
        let (status, error): (String, String) = p
            .lock()
            .unwrap()
            .query_row(
                "SELECT status, step_error FROM workflow_run_steps WHERE id = ?",
                rusqlite::params![step_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(status, WorkflowStepStatus::Stopped.to_string());
        assert_eq!(error, "not ready");
    }

    #[test]
    fn update_step_terminal_branch_noop_when_already_completed() {
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::StepUpdate;

        let (p, run_id, step_id) = make_step_db();

        // Mark the step as completed (generation=1 matches the DB seed).
        p.update_step(
            &step_id,
            StepUpdate {
                result_text: Some("success".to_string()),
                ..StepUpdate::new(1, WorkflowStepStatus::Completed)
            },
            chrono::Utc::now(),
        )
        .expect("first update to completed must succeed");

        // Capture the ended_at written by the first update.
        let (status_after_first, ended_at_after_first): (String, String) = p
            .lock()
            .unwrap()
            .query_row(
                "SELECT status, ended_at FROM workflow_run_steps WHERE id = ?",
                rusqlite::params![step_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("row must exist");
        assert_eq!(status_after_first, "completed");

        // Try to overwrite with Failed — must be a no-op.
        let result = p.update_step(
            &step_id,
            StepUpdate {
                result_text: Some("overwrite attempt".to_string()),
                step_error: Some("cancelled".to_string()),
                ..StepUpdate::new(1, WorkflowStepStatus::Failed)
            },
            chrono::Utc::now(),
        );
        assert!(
            result.is_ok(),
            "update_step on already-completed step must return Ok; got {result:?}"
        );

        // Row must be unchanged.
        let (status_final, ended_at_final): (String, String) = p
            .lock()
            .unwrap()
            .query_row(
                "SELECT status, ended_at FROM workflow_run_steps WHERE id = ?",
                rusqlite::params![step_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("row must still exist");
        assert_eq!(status_final, "completed", "status must remain completed");
        assert_eq!(
            ended_at_final, ended_at_after_first,
            "ended_at must be unchanged after no-op"
        );

        // run_id is read by other tests; suppress the unused warning.
        let _ = run_id;
    }

    fn step_outputs(
        p: &SqliteWorkflowPersistence,
    ) -> (
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    ) {
        p.lock()
            .unwrap()
            .query_row(
                "SELECT status, result_text, context_out, markers_out, structured_output \
                 FROM workflow_run_steps WHERE id = 'step-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap()
    }

    fn completed_with_outputs(
        ctx: &str,
        markers: &str,
        so: &str,
    ) -> crate::traits::persistence::StepUpdate {
        use crate::status::WorkflowStepStatus;
        crate::traits::persistence::StepUpdate {
            result_text: Some("engine".to_string()),
            context_out: Some(ctx.to_string()),
            markers_out: Some(markers.to_string()),
            structured_output: Some(so.to_string()),
            ..crate::traits::persistence::StepUpdate::new(1, WorkflowStepStatus::Completed)
        }
    }

    /// A step row that `bulk_recover_steps` already marked `completed` with NULL outputs.
    fn make_recovered_step_db() -> (SqliteWorkflowPersistence, String, String) {
        use crate::status::WorkflowStepStatus;
        let (p, run_id, step_id) = make_step_db();
        p.bulk_recover_steps(
            &[(
                step_id.clone(),
                WorkflowStepStatus::Completed,
                Some("recovered".into()),
            )],
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        (p, run_id, step_id)
    }

    #[test]
    fn update_step_completed_backfills_outputs_after_bulk_recover() {
        let (p, _run_id, step_id) = make_recovered_step_db();
        p.update_step(
            &step_id,
            completed_with_outputs("ctx", "[\"m\"]", "{\"a\":1}"),
            chrono::Utc::now(),
        )
        .unwrap();
        let (status, result_text, ctx, markers, so) = step_outputs(&p);
        assert_eq!(status, "completed");
        assert_eq!(result_text.as_deref(), Some("recovered"));
        assert_eq!(ctx.as_deref(), Some("ctx"));
        assert_eq!(markers.as_deref(), Some("[\"m\"]"));
        assert_eq!(so.as_deref(), Some("{\"a\":1}"));
    }

    #[test]
    fn update_step_completed_does_not_overwrite_existing_outputs() {
        let (p, _run_id, step_id) = make_step_db();
        p.update_step(
            &step_id,
            completed_with_outputs("A", "[\"a\"]", "{\"a\":1}"),
            chrono::Utc::now(),
        )
        .unwrap();
        p.update_step(
            &step_id,
            completed_with_outputs("B", "[\"b\"]", "{\"b\":2}"),
            chrono::Utc::now(),
        )
        .unwrap();
        let (_, _, ctx, markers, so) = step_outputs(&p);
        assert_eq!(ctx.as_deref(), Some("A"));
        assert_eq!(markers.as_deref(), Some("[\"a\"]"));
        assert_eq!(so.as_deref(), Some("{\"a\":1}"));
    }

    #[test]
    fn update_step_completed_no_backfill_when_recovered_as_failed() {
        use crate::status::WorkflowStepStatus;
        let (p, _run_id, step_id) = make_step_db();
        p.bulk_recover_steps(
            &[(
                step_id.clone(),
                WorkflowStepStatus::Failed,
                Some("lost".into()),
            )],
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        p.update_step(
            &step_id,
            completed_with_outputs("ctx", "[\"m\"]", "{}"),
            chrono::Utc::now(),
        )
        .unwrap();
        let (status, _, ctx, markers, so) = step_outputs(&p);
        assert_eq!(status, "failed");
        assert!(ctx.is_none() && markers.is_none() && so.is_none());
    }

    /// The engine's write for a gate with `on_reject = continue` (#247).
    fn completed_rejected() -> crate::traits::persistence::StepUpdate {
        crate::traits::persistence::StepUpdate {
            result_text: Some("rejected, continuing".into()),
            markers_out: Some("[\"rejected\"]".into()),
            ..crate::traits::persistence::StepUpdate::new(
                1,
                crate::status::WorkflowStepStatus::Completed,
            )
        }
    }

    fn make_gate_step_db() -> (SqliteWorkflowPersistence, String, String) {
        let (p, run_id, step_id) = make_step_db();
        p.lock()
            .unwrap()
            .execute(
                "UPDATE workflow_run_steps SET gate_type = 'human_review', status = 'waiting' \
                 WHERE id = ?1",
                [&step_id],
            )
            .unwrap();
        (p, run_id, step_id)
    }

    fn gate_row(
        p: &SqliteWorkflowPersistence,
    ) -> (String, Option<String>, Option<String>, Option<String>) {
        p.lock()
            .unwrap()
            .query_row(
                "SELECT status, markers_out, gate_feedback, gate_approved_at \
                 FROM workflow_run_steps WHERE id = 'step-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap()
    }

    #[test]
    fn update_step_completes_a_rejected_gate_that_continues() {
        // A person's rejection through reject_gate, then the engine continuing past it.
        let (p, run_id, step_id) = make_gate_step_db();
        assert_eq!(
            p.reject_gate(
                &run_id,
                &step_id,
                "alice",
                Some("another round"),
                chrono::Utc::now()
            )
            .unwrap(),
            GateAnswer::Recorded
        );
        p.update_step(&step_id, completed_rejected(), chrono::Utc::now())
            .unwrap();
        let (status, markers, feedback, approved_at) = gate_row(&p);
        assert_eq!(status, "completed");
        assert_eq!(markers.as_deref(), Some("[\"rejected\"]"));
        assert_eq!(feedback.as_deref(), Some("another round"));
        assert!(approved_at.is_none(), "a rejection is not an approval");
    }

    #[test]
    fn update_step_keeps_a_rejected_gate_failed_on_a_failed_write() {
        // Without on_reject = continue the engine writes failed: nothing changes.
        let (p, run_id, step_id) = make_gate_step_db();
        assert_eq!(
            p.reject_gate(&run_id, &step_id, "alice", None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        let mut update = completed_rejected();
        update.status = crate::status::WorkflowStepStatus::Failed;
        update.markers_out = None;
        p.update_step(&step_id, update, chrono::Utc::now()).unwrap();
        assert_eq!(gate_row(&p).0, "failed");
    }

    #[test]
    fn update_step_does_not_complete_a_failed_gate_nobody_rejected() {
        // A gate that failed another way (a timeout, a recovery pass) has no rejecter.
        let (p, _run_id, step_id) = make_gate_step_db();
        p.lock()
            .unwrap()
            .execute(
                "UPDATE workflow_run_steps SET status = 'failed' WHERE id = ?1",
                [&step_id],
            )
            .unwrap();
        p.update_step(&step_id, completed_rejected(), chrono::Utc::now())
            .unwrap();
        assert_eq!(gate_row(&p).0, "failed");
    }

    #[test]
    fn update_step_rejected_gate_completion_respects_the_lease_fence() {
        let (p, run_id, step_id) = make_gate_step_db();
        assert_eq!(
            p.reject_gate(&run_id, &step_id, "alice", None, chrono::Utc::now())
                .unwrap(),
            GateAnswer::Recorded
        );
        let mut update = completed_rejected();
        update.generation = 0;
        assert!(p.update_step(&step_id, update, chrono::Utc::now()).is_err());
        assert_eq!(gate_row(&p).0, "failed");
    }

    fn step_output_file(p: &SqliteWorkflowPersistence) -> Option<String> {
        p.lock()
            .unwrap()
            .query_row(
                "SELECT output_file FROM workflow_run_steps WHERE id = 'step-1'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    #[test]
    fn terminal_update_stores_output_file() {
        use crate::traits::persistence::StepUpdate;
        let (p, _run_id, step_id) = make_step_db();
        p.update_step(
            &step_id,
            StepUpdate::completed(1, None, None, None, None, 0, None)
                .with_output_file(Some("/tmp/script.log".to_string())),
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(step_output_file(&p).as_deref(), Some("/tmp/script.log"));
    }

    #[test]
    fn terminal_update_without_output_file_leaves_column_null() {
        use crate::traits::persistence::StepUpdate;
        let (p, _run_id, step_id) = make_step_db();
        p.update_step(
            &step_id,
            StepUpdate::completed(1, None, None, None, None, 0, None),
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(step_output_file(&p), None);
    }

    #[test]
    fn terminal_update_without_output_file_keeps_stored_path() {
        use crate::traits::persistence::StepUpdate;
        let (p, _run_id, step_id) = make_step_db();
        p.lock()
            .unwrap()
            .execute(
                "UPDATE workflow_run_steps SET output_file = '/tmp/existing' WHERE id = 'step-1'",
                [],
            )
            .unwrap();
        p.update_step(
            &step_id,
            StepUpdate::completed(1, None, None, None, None, 0, None),
            chrono::Utc::now(),
        )
        .unwrap();
        assert_eq!(step_output_file(&p).as_deref(), Some("/tmp/existing"));
    }

    #[test]
    fn update_step_terminal_without_outputs_on_terminal_row_is_noop() {
        let (p, _run_id, step_id) = make_recovered_step_db();
        let mut u = completed_with_outputs("", "", "");
        u.context_out = None;
        u.markers_out = None;
        u.structured_output = None;
        p.update_step(&step_id, u, chrono::Utc::now()).unwrap();
        let (status, result_text, ctx, markers, so) = step_outputs(&p);
        assert_eq!(status, "completed");
        assert_eq!(result_text.as_deref(), Some("recovered"));
        assert!(ctx.is_none() && markers.is_none() && so.is_none());
    }

    #[test]
    fn update_step_completed_no_backfill_when_outputs_partially_set() {
        let (p, _run_id, step_id) = make_recovered_step_db();
        p.lock()
            .unwrap()
            .execute(
                "UPDATE workflow_run_steps SET context_out = 'existing' WHERE id = ?",
                rusqlite::params![step_id],
            )
            .unwrap();
        p.update_step(
            &step_id,
            completed_with_outputs("ctx", "[\"m\"]", "{}"),
            chrono::Utc::now(),
        )
        .unwrap();
        let (_, _, ctx, markers, so) = step_outputs(&p);
        assert_eq!(ctx.as_deref(), Some("existing"));
        assert!(markers.is_none() && so.is_none());
    }

    #[test]
    fn update_step_completed_stale_generation_does_not_backfill() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;
        let (p, _run_id, step_id) = make_recovered_step_db();
        let mut u = completed_with_outputs("ctx", "[\"m\"]", "{}");
        u.generation = 0;
        let result = p.update_step(&step_id, u, chrono::Utc::now());
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "got {result:?}"
        );
        let (_, _, ctx, markers, so) = step_outputs(&p);
        assert!(ctx.is_none() && markers.is_none() && so.is_none());
    }

    #[test]
    fn update_step_status_only_branch_returns_lease_lost_on_stale_generation() {
        use crate::cancellation_reason::CancellationReason;
        use crate::engine_error::EngineError;
        use crate::status::WorkflowStepStatus;
        use crate::traits::persistence::StepUpdate;

        let (p, _run_id, step_id) = make_step_db();

        // DB has generation=1; send generation=0 (stale). Status=Pending is the
        // only value that is neither `is_starting()` nor `is_terminal()`, so
        // it's the only one that hits the third (status-only) UPDATE branch.
        let result = p.update_step(
            &step_id,
            StepUpdate::new(0, WorkflowStepStatus::Pending),
            chrono::Utc::now(),
        );
        assert!(
            matches!(
                result,
                Err(EngineError::Cancelled(CancellationReason::LeaseLost))
            ),
            "status-only branch should return LeaseLost on stale generation; got {result:?}"
        );
    }

    #[test]
    fn acquire_lease_returns_none_when_held_by_other() {
        let (p, run_id) = make_lease_db();

        // Acquire with token 'x' and a 1-hour TTL.
        let gen = p
            .acquire_lease(&run_id, "x", 3600, chrono::Utc::now())
            .unwrap();
        assert_eq!(gen, Some(1));

        // Attempt to acquire with a different token 'y' — lease is still held.
        let result = p
            .acquire_lease(&run_id, "y", 3600, chrono::Utc::now())
            .unwrap();
        assert_eq!(
            result, None,
            "different-token acquire on held lease should return None"
        );
    }

    fn make_fan_out_db() -> (SqliteWorkflowPersistence, String) {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE workflow_run_step_fan_out_items (
                id TEXT PRIMARY KEY,
                step_run_id TEXT NOT NULL,
                item_type TEXT NOT NULL,
                item_id TEXT NOT NULL,
                item_ref TEXT NOT NULL DEFAULT '',
                child_run_id TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                dispatched_at TEXT,
                completed_at TEXT,
                context TEXT
            );",
        )
        .unwrap();
        let p = SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn)));
        (p, "step-1".to_string())
    }

    #[test]
    fn batch_update_fan_out_items_mixed_terminal_statuses() {
        use crate::traits::persistence::{FanOutItemStatus, FanOutItemUpdate};

        let (p, step_id) = make_fan_out_db();

        let id1 = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        let id2 = p
            .insert_fan_out_item(&step_id, "ticket", "t-2", "ref-2", &Default::default())
            .unwrap();
        let id3 = p
            .insert_fan_out_item(&step_id, "ticket", "t-3", "ref-3", &Default::default())
            .unwrap();

        let updates = vec![
            (
                id1.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Completed,
                },
            ),
            (
                id2.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Failed,
                },
            ),
            (
                id3.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Skipped,
                },
            ),
        ];

        p.batch_update_fan_out_items(&updates, chrono::Utc::now())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        let get = |id: &str| items.iter().find(|i| i.id == id).unwrap().clone();

        let item1 = get(&id1);
        assert_eq!(item1.status, "completed");
        assert!(item1.completed_at.is_some(), "completed_at must be set");

        let item2 = get(&id2);
        assert_eq!(item2.status, "failed");
        assert!(item2.completed_at.is_some());

        let item3 = get(&id3);
        assert_eq!(item3.status, "skipped");
        assert!(item3.completed_at.is_some());
    }

    #[test]
    fn batch_update_fan_out_items_empty_is_noop() {
        use crate::traits::persistence::FanOutItemUpdate;

        let (p, step_id) = make_fan_out_db();
        let _id = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();

        p.batch_update_fan_out_items(&[] as &[(String, FanOutItemUpdate)], chrono::Utc::now())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        assert_eq!(items[0].status, "pending", "empty batch must be a no-op");
    }

    #[test]
    fn batch_update_fan_out_items_running_variant() {
        use crate::traits::persistence::FanOutItemUpdate;

        let (p, step_id) = make_fan_out_db();
        let id1 = p
            .insert_fan_out_item(&step_id, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();

        let updates = vec![(
            id1.clone(),
            FanOutItemUpdate::Running {
                child_run_id: "run-child-abc".to_string(),
            },
        )];
        p.batch_update_fan_out_items(&updates, chrono::Utc::now())
            .unwrap();

        let items = p.get_fan_out_items(&step_id, None).unwrap();
        let item = items.iter().find(|i| i.id == id1).unwrap();
        assert_eq!(item.status, "running");
        assert_eq!(item.child_run_id.as_deref(), Some("run-child-abc"));
        assert!(item.dispatched_at.is_some(), "dispatched_at must be set");
        assert!(item.completed_at.is_none(), "completed_at must not be set");
    }

    #[test]
    fn batch_update_fan_out_items_missing_item_returns_error() {
        use crate::traits::persistence::{FanOutItemStatus, FanOutItemUpdate};

        let (p, _step_id) = make_fan_out_db();

        let updates = vec![(
            "does-not-exist".to_string(),
            FanOutItemUpdate::Terminal {
                status: FanOutItemStatus::Completed,
            },
        )];
        assert!(
            p.batch_update_fan_out_items(&updates, chrono::Utc::now())
                .is_err(),
            "should error for non-existent item"
        );
    }

    #[test]
    fn acquire_lease_succeeds_when_expired() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE workflow_runs (
                id TEXT PRIMARY KEY,
                owner_token TEXT,
                lease_until TEXT,
                generation INTEGER NOT NULL DEFAULT 0
            );
            -- A row with a lease held by 'old-engine', in SQLite's own text form.
            INSERT INTO workflow_runs (id, owner_token, lease_until, generation)
            VALUES ('run-exp', 'old-engine', '2030-01-01 12:00:00', 5);",
        )
        .unwrap();
        let p = SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn)));
        let at = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s)
                .unwrap()
                .with_timezone(&chrono::Utc)
        };

        // The caller's `now` decides expiry, never the database clock: before the stored
        // lease_until the lease still holds.
        let early = p
            .acquire_lease("run-exp", "new-engine", 60, at("2030-01-01T11:59:59Z"))
            .unwrap();
        assert_eq!(early, None, "the lease has not expired at the caller's now");

        let result = p
            .acquire_lease("run-exp", "new-engine", 60, at("2030-01-01T12:00:01Z"))
            .unwrap();
        let lease_until: String = p
            .lock()
            .unwrap()
            .query_row(
                "SELECT lease_until FROM workflow_runs WHERE id = 'run-exp'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            lease_until, "2030-01-01 12:01:01",
            "now + ttl, in SQLite's text form"
        );
        assert!(
            result.is_some(),
            "acquire on expired lease should succeed; got None"
        );
        assert_eq!(
            result,
            Some(6),
            "generation should be incremented from 5 to 6"
        );
    }

    #[test]
    fn bulk_recover_steps_atomic_update_with_savepoint() {
        use crate::status::WorkflowStepStatus;

        // Use the existing make_step_db helper which has a basic schema
        let (p, _run_id, _existing_step) = make_step_db();

        // Insert additional steps for the bulk test
        {
            let conn = p.lock().unwrap();
            conn.execute_batch(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, status) VALUES
                    ('step-2', 'run-1', 'running'),
                    ('step-3', 'run-1', 'completed'),
                    ('step-4', 'run-1', 'running');",
            )
            .unwrap();
        }

        // Bulk recover steps 1, 2, and 4 (step 3 already completed, so shouldn't change)
        let items = vec![
            (
                "step-1".to_string(),
                WorkflowStepStatus::Failed,
                Some("error 1".to_string()),
            ),
            ("step-2".to_string(), WorkflowStepStatus::TimedOut, None),
            (
                "step-3".to_string(),
                WorkflowStepStatus::Failed,
                Some("shouldn't update".to_string()),
            ),
            (
                "step-4".to_string(),
                WorkflowStepStatus::Failed,
                Some("error 4".to_string()),
            ),
        ];

        let result = p.bulk_recover_steps(&items, "2023-01-01T12:00:00Z");
        assert!(
            result.is_ok(),
            "bulk_recover_steps should succeed; got {result:?}"
        );

        // Verify the atomic update by directly querying the database
        let conn = p.lock().unwrap();

        // Check step-1: should be updated to failed
        let (status, ended_at, result_text): (String, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT status, ended_at, result_text FROM workflow_run_steps WHERE id = 'step-1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(status, "failed");
        assert_eq!(ended_at, Some("2023-01-01T12:00:00Z".to_string()));
        assert_eq!(result_text, Some("error 1".to_string()));

        // Check step-2: should be updated to timed_out
        let (status, ended_at, result_text): (String, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT status, ended_at, result_text FROM workflow_run_steps WHERE id = 'step-2'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(status, "timed_out");
        assert_eq!(ended_at, Some("2023-01-01T12:00:00Z".to_string()));
        assert_eq!(result_text, None);

        // Check step-3: should be unchanged (completed -> completed)
        let (status, ended_at): (String, Option<String>) = conn
            .query_row(
                "SELECT status, ended_at FROM workflow_run_steps WHERE id = 'step-3'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(status, "completed"); // Terminal status, shouldn't change
        assert_eq!(ended_at, None); // Should remain unchanged

        // Check step-4: should be updated to failed
        let (status, ended_at, result_text): (String, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT status, ended_at, result_text FROM workflow_run_steps WHERE id = 'step-4'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(status, "failed");
        assert_eq!(ended_at, Some("2023-01-01T12:00:00Z".to_string()));
        assert_eq!(result_text, Some("error 4".to_string()));
    }

    fn fresh_db() -> SqliteWorkflowPersistence {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        super::create_canonical_schema(&conn).unwrap();
        runkon_test_support::sql::record_sql(&mut conn);
        SqliteWorkflowPersistence::from_shared_connection(Arc::new(Mutex::new(conn)))
    }

    crate::test_helpers::run_status_contract_tests!(
        fresh_db(),
        |p: &SqliteWorkflowPersistence, id: &str| p.clear_lease_owner(id, 0)
    );

    crate::test_helpers::step_progress_contract_tests!(fresh_db());

    /// `blocked_on` values written before `WaitingOn` (the removed `BlockedOn`) read as
    /// `Person` or `Automatic`, with the run's id and start filled in.
    #[test]
    fn legacy_blocked_on_rows_read_as_waiting_on() {
        use crate::dsl::GateKind;
        use crate::types::{GateWait, WaitingOn};

        let (p, id) = make_run_db();
        let started_at = p.get_run(&id).unwrap().unwrap().started_at;
        type Check = fn(&WaitingOn) -> bool;
        let cases: [(&str, Check); 5] = [
            (
                r#"{"type":"human_approval","gate_name":"g","prompt":"ok?","options":["a"]}"#,
                |w| matches!(w, WaitingOn::Person(GateWait { kind: GateKind::HumanApproval, prompt: Some(pr), options, .. }) if pr == "ok?" && options == &["a"]),
            ),
            (
                r#"{"type":"human_review","gate_name":"g","prompt":null}"#,
                |w| {
                    matches!(
                        w,
                        WaitingOn::Person(GateWait {
                            kind: GateKind::HumanReview,
                            ..
                        })
                    )
                },
            ),
            (
                r#"{"type":"pr_approval","gate_name":"g","approvals_needed":2}"#,
                |w| {
                    matches!(
                        w,
                        WaitingOn::Automatic(GateWait {
                            kind: GateKind::PrApproval,
                            approvals_needed: Some(2),
                            ..
                        })
                    )
                },
            ),
            (r#"{"type":"pr_checks","gate_name":"g"}"#, |w| {
                matches!(
                    w,
                    WaitingOn::Automatic(GateWait {
                        kind: GateKind::PrChecks,
                        ..
                    })
                )
            }),
            (
                r#"{"type":"gate","gate_name":"g","gate_type":"slack","prompt":null,"options":[]}"#,
                |w| matches!(w, WaitingOn::Person(GateWait { kind: GateKind::Custom(k), .. }) if k == "slack"),
            ),
        ];
        for (json, expected) in cases {
            p.lock()
                .unwrap()
                .execute(
                    "UPDATE workflow_runs SET status = 'waiting', blocked_on = ?1 WHERE id = ?2",
                    rusqlite::params![json, id],
                )
                .unwrap();
            let run = p.get_run(&id).unwrap().unwrap();
            let wait = run.waiting_on.expect(json);
            assert!(expected(&wait), "{json}: {wait:?}");
            assert_eq!(wait.run_id(), id, "{json}");
            assert_eq!(wait.since(), started_at, "{json}");
            match &wait {
                WaitingOn::Person(g) | WaitingOn::Automatic(g) => assert_eq!(g.gate_name, "g"),
                WaitingOn::Resource { .. } | WaitingOn::Paused { .. } => {
                    panic!("{json}: {wait:?}")
                }
            }
        }
    }

    /// No query outside the DDL's column defaults reads the database's clock: every time
    /// is bound from the caller's `now` (or, for `applied_at`, the crate's clock).
    #[test]
    fn no_query_reads_the_database_clock() {
        let code = store_source().replace("DEFAULT (datetime('now'))", "");
        for clock in ["datetime(", "strftime(", "julianday(", "CURRENT_TIMESTAMP"] {
            assert!(!code.contains(clock), "non-test code calls {clock}");
        }
    }

    /// The store's own source, without this test module.
    fn store_source() -> &'static str {
        let src = include_str!("persistence_sqlite.rs");
        let end = src
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("the source has a tests module");
        &src[..end]
    }

    // --- Writing transactions take the write lock up front (#460) ---

    type Hook = Box<dyn FnOnce()>;

    thread_local! {
        static BETWEEN_REOPEN_READ_AND_WRITE: std::cell::RefCell<Option<Hook>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Called by `reopen_run` between its read and its update: runs, once, the hook the
    /// test on this thread set.
    pub(super) fn between_reopen_read_and_write() {
        let hook = BETWEEN_REOPEN_READ_AND_WRITE.with(|h| h.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }

    fn new_run() -> crate::traits::persistence::NewRun {
        crate::traits::persistence::NewRun {
            workflow_name: "wf".to_string(),
            parent_run_id: String::new(),
            dry_run: false,
            trigger: "manual".to_string(),
            definition_snapshot: None,
            parent_workflow_run_id: None,
        }
    }

    /// A store on a WAL file database in `dir`, with a `failed` run whose lease `tok`
    /// holds and a second run. Returns the store, the database's path, the failed run, its
    /// generation and the second run.
    fn failed_run_on_file(
        dir: &std::path::Path,
    ) -> (
        SqliteWorkflowPersistence,
        std::path::PathBuf,
        String,
        i64,
        String,
    ) {
        use crate::status::WorkflowRunStatus;
        let path = dir.join("flow.db");
        let conn = runkon_test_support::sql::file_conn(&path);
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        create_canonical_schema(&conn).unwrap();
        let p = SqliteWorkflowPersistence::from_shared_connection(
            runkon_test_support::sql::shared(conn),
        );
        let now = chrono::Utc::now();
        let run = p.create_run(new_run(), now).unwrap().id;
        let other = p.create_run(new_run(), now).unwrap().id;
        let generation = p.acquire_lease(&run, "tok", 60, now).unwrap().unwrap();
        assert_eq!(
            p.update_run_status_fenced(
                &run,
                "tok",
                generation,
                WorkflowRunStatus::Failed,
                None,
                Some("boom"),
                now,
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        (p, path, run, generation, other)
    }

    /// The write another connection makes to run `other_run`.
    fn write_other_run(conn: &rusqlite::Connection, other_run: &str) -> rusqlite::Result<usize> {
        conn.execute(
            "UPDATE workflow_runs SET error = 'written elsewhere' WHERE id = ?1",
            [other_run],
        )
    }

    /// Another connection tries to commit a write between the reopen's read and its update.
    /// The reopen holds the write lock from its first statement, so that write is refused
    /// at once (its busy timeout is 0), the reopen succeeds and the write commits after it.
    /// With a deferred transaction the other write committed, and the reopen's update then
    /// failed at once with "database is locked".
    fn reopen_with_a_commit_in_between(
        reopen: impl FnOnce(&SqliteWorkflowPersistence, &str, i64) -> Result<bool, EngineError>,
    ) {
        use crate::status::WorkflowRunStatus;
        let dir = tempfile::tempdir().unwrap();
        let (p, path, run, generation, other_run) = failed_run_on_file(dir.path());
        let other = std::rc::Rc::new(runkon_test_support::sql::file_conn(&path));
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let in_between = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let other = other.clone();
            let other_run = other_run.clone();
            let in_between = in_between.clone();
            BETWEEN_REOPEN_READ_AND_WRITE.with(|h| {
                *h.borrow_mut() = Some(Box::new(move || {
                    *in_between.borrow_mut() = Some(write_other_run(&other, &other_run));
                }))
            });
        }

        let reopened = reopen(&p, &run, generation);

        assert!(
            matches!(reopened, Ok(true)),
            "the reopen succeeds: {reopened:?}"
        );
        let refused = in_between.borrow_mut().take().expect("the hook ran");
        match refused {
            Err(rusqlite::Error::SqliteFailure(e, _)) => {
                assert_eq!(e.code, rusqlite::ErrorCode::DatabaseBusy, "{e}")
            }
            result => {
                panic!("the reopen holds the write lock, so the other write waits: {result:?}")
            }
        }
        assert_eq!(
            write_other_run(&other, &other_run).unwrap(),
            1,
            "the other write commits once the reopen has"
        );
        assert_eq!(
            p.get_run(&run).unwrap().unwrap().status,
            WorkflowRunStatus::Running
        );
        assert_eq!(
            p.get_run(&other_run).unwrap().unwrap().error.as_deref(),
            Some("written elsewhere")
        );
    }

    #[test]
    fn a_reopen_succeeds_when_another_connection_commits_between_its_read_and_write() {
        reopen_with_a_commit_in_between(|p, run, generation| {
            p.reopen_ended_run(run, "tok", generation)
        });
    }

    #[test]
    fn a_reopen_at_succeeds_when_another_connection_commits_between_its_read_and_write() {
        reopen_with_a_commit_in_between(|p, run, generation| {
            p.reopen_ended_run_at(run, "tok", generation, chrono::Utc::now())
        });
    }

    /// Another connection holds the write lock, and writes, for 100 ms, well under the
    /// 5-second busy timeout: the reopen waits for it and succeeds.
    #[test]
    fn a_reopen_waits_for_a_write_lock_another_connection_holds_for_a_moment() {
        use crate::status::WorkflowRunStatus;
        let dir = tempfile::tempdir().unwrap();
        let (p, path, run, generation, other_run) = failed_run_on_file(dir.path());
        let (locked, is_locked) = std::sync::mpsc::channel();
        let holder = {
            let other_run = other_run.clone();
            std::thread::spawn(move || {
                let other = runkon_test_support::sql::file_conn(&path);
                other.execute_batch("BEGIN IMMEDIATE").unwrap();
                write_other_run(&other, &other_run).unwrap();
                locked.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(100));
                other.execute_batch("COMMIT").unwrap();
            })
        };
        is_locked.recv().unwrap();

        let reopened = p.reopen_ended_run(&run, "tok", generation);
        holder.join().unwrap();

        assert!(
            matches!(reopened, Ok(true)),
            "the reopen waits and succeeds: {reopened:?}"
        );
        assert_eq!(
            p.get_run(&run).unwrap().unwrap().status,
            WorkflowRunStatus::Running
        );
        assert_eq!(
            p.get_run(&other_run).unwrap().unwrap().error.as_deref(),
            Some("written elsewhere")
        );
    }

    /// What the writers below change: the runs, their steps, the fan-out item, the waits
    /// and the wake counter.
    fn written_state(p: &SqliteWorkflowPersistence, runs: &[String], step: &str) -> String {
        let runs_and_steps: Vec<String> = runs
            .iter()
            .map(|id| {
                format!(
                    "{:?}\n{:?}",
                    p.get_run(id).unwrap(),
                    p.get_steps(id).unwrap()
                )
            })
            .collect();
        format!(
            "{}\n{:?}\n{:?}\nwake {}",
            runs_and_steps.join("\n"),
            p.get_fan_out_items(step, None).unwrap(),
            p.run_waits(runs).unwrap(),
            wake_count(p)
        )
    }

    /// Inside a transaction the host opened on the shared connection, every writer that
    /// runs in a writing transaction works, a write that changes nothing leaves the host's
    /// transaction open, and the host's rollback undoes them all.
    #[test]
    fn the_writers_work_inside_a_host_transaction_and_roll_back_with_it() {
        use crate::status::{WorkflowRunStatus, WorkflowStepStatus};
        use crate::traits::persistence::{
            FanOutItemStatus, FanOutItemUpdate, PauseWrite, StepUpdate,
        };
        use crate::types::{PauseRequest, PoolKey, WaitingOn};

        let p = fresh_db();
        let now = chrono::Utc::now();
        let run = p.create_run(new_run(), now).unwrap().id;
        let ended = p.create_run(new_run(), now).unwrap().id;
        let step = p
            .insert_step(new_step_with_generation(&run, 0), now)
            .unwrap();
        let stuck = p
            .insert_step(new_step_with_generation(&run, 0), now)
            .unwrap();
        let approved = p
            .insert_step(new_step_with_generation(&run, 0), now)
            .unwrap();
        let rejected = p
            .insert_step(new_step_with_generation(&run, 0), now)
            .unwrap();
        for gate in [&approved, &rejected] {
            p.lock()
                .unwrap()
                .execute(
                    "UPDATE workflow_run_steps SET gate_type = 'human_review', status = 'waiting' \
                     WHERE id = ?1",
                    [gate],
                )
                .unwrap();
        }
        let item = p
            .insert_fan_out_item(&step, "ticket", "t-1", "ref-1", &Default::default())
            .unwrap();
        let runs = [run.clone(), ended.clone()];
        let before = written_state(&p, &runs, &step);

        p.lock().unwrap().execute_batch("BEGIN").unwrap();

        let generation = p.acquire_lease(&run, "tok", 60, now).unwrap().unwrap();
        assert_eq!(generation, 1);
        let step_update = |status| StepUpdate {
            result_text: Some("done".into()),
            context_out: Some("ctx".into()),
            ..StepUpdate::new(generation, status)
        };
        p.update_step(&step, step_update(WorkflowStepStatus::Running), now)
            .unwrap();
        p.update_step(&step, step_update(WorkflowStepStatus::Completed), now)
            .unwrap();
        assert_eq!(
            p.approve_gate(&run, &approved, "me", Some("ok"), None, now)
                .unwrap(),
            GateAnswer::Recorded
        );
        assert_eq!(
            p.reject_gate(&run, &rejected, "me", Some("no"), now)
                .unwrap(),
            GateAnswer::Recorded
        );
        p.batch_update_fan_out_items(
            &[(
                item.clone(),
                FanOutItemUpdate::Terminal {
                    status: FanOutItemStatus::Completed,
                },
            )],
            now,
        )
        .unwrap();
        p.bulk_recover_steps(
            &[(
                stuck.clone(),
                WorkflowStepStatus::Failed,
                Some("recovered".into()),
            )],
            &now.to_rfc3339(),
        )
        .unwrap();
        let waiting_on = WaitingOn::Resource {
            run_id: run.clone(),
            pool: PoolKey::new("p"),
            step: "s".to_string(),
            since: now.to_rfc3339(),
        };
        assert!(p
            .set_run_waiting(&run, "tok", generation, &waiting_on)
            .unwrap());
        assert!(p.clear_run_waiting(&run, "tok", generation).unwrap());
        let pause = PauseRequest {
            by: "me".into(),
            reason: None,
            requested_at: now.to_rfc3339(),
        };
        assert_eq!(
            p.request_pause(&run, &pause).unwrap(),
            PauseWrite::Requested
        );
        // A second request changes nothing and leaves the host's transaction open.
        assert_eq!(
            p.request_pause(&run, &pause).unwrap(),
            PauseWrite::AlreadyRequested(pause.clone())
        );
        assert!(!p.lock().unwrap().is_autocommit());
        assert_eq!(p.clear_pause_request(&run).unwrap(), Some(pause));
        assert_eq!(
            p.update_run_status_fenced(
                &run,
                "tok",
                generation,
                WorkflowRunStatus::Failed,
                None,
                Some("boom"),
                now,
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        assert!(p.reopen_ended_run(&run, "tok", generation).unwrap());
        // A running run isn't reopened: the write changes nothing and its savepoint is
        // dropped, which leaves the host's transaction open.
        assert!(!p.reopen_ended_run(&run, "tok", generation).unwrap());
        assert!(!p.lock().unwrap().is_autocommit());
        assert_eq!(
            p.update_run_status_fenced(
                &run,
                "tok",
                generation,
                WorkflowRunStatus::Stopped,
                None,
                None,
                now,
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        assert!(p.reopen_ended_run_at(&run, "tok", generation, now).unwrap());
        assert_eq!(
            p.update_run_status(&ended, WorkflowRunStatus::Failed, None, Some("boom"), now)
                .unwrap(),
            RunStatusWrite::Applied
        );
        assert!(p.cancel_ended_run(&ended, "gone", now).unwrap());

        // Each write took effect inside the host's transaction.
        assert_eq!(
            p.get_run(&run).unwrap().unwrap().status,
            WorkflowRunStatus::Running
        );
        assert_eq!(
            p.get_run(&ended).unwrap().unwrap().status,
            WorkflowRunStatus::Cancelled
        );
        let statuses: HashMap<String, WorkflowStepStatus> = p
            .get_steps(&run)
            .unwrap()
            .into_iter()
            .map(|s| (s.id, s.status))
            .collect();
        assert_eq!(statuses[&step], WorkflowStepStatus::Completed);
        assert_eq!(statuses[&stuck], WorkflowStepStatus::Failed);
        assert_eq!(statuses[&approved], WorkflowStepStatus::Completed);
        assert_eq!(statuses[&rejected], WorkflowStepStatus::Failed);
        assert_eq!(
            p.get_fan_out_items(&step, None).unwrap()[0].status,
            "completed"
        );
        assert!(
            !p.lock().unwrap().is_autocommit(),
            "the host's transaction is open"
        );

        p.lock().unwrap().execute_batch("ROLLBACK").unwrap();

        assert_eq!(
            written_state(&p, &runs, &step),
            before,
            "the host's rollback undoes every write"
        );
    }

    /// Every transaction or savepoint the store opens comes from `write_tx` (or, for the
    /// migration's rebuild, `immediate`), so none can be deferred: the source outside the
    /// helper and this test module opens none.
    #[test]
    fn opens_transactions_only_through_write_tx() {
        let src = store_source();
        let begin = "// Write transactions: begin.";
        let end = "// Write transactions: end.";
        let start = src.find(begin).expect("the helper's begin marker");
        let stop = src.find(end).expect("the helper's end marker");
        assert!(start < stop, "the markers are in order");
        assert!(
            src[start..stop].contains("fn write_tx(") && src[start..stop].contains("fn immediate("),
            "the helpers sit between the markers"
        );
        let outside = format!("{}{}", &src[..start], &src[stop + end.len()..]);
        let openers = [
            ".savepoint(",
            "savepoint_with_name(",
            "Savepoint::",
            ".transaction(",
            "unchecked_transaction(",
            "transaction_with_behavior(",
            "Transaction::new",
            "TransactionBehavior::",
            "\"BEGIN",
            "\"SAVEPOINT",
        ];
        let found: Vec<String> = outside
            .lines()
            .enumerate()
            .filter(|(_, line)| openers.iter().any(|o| line.contains(o)))
            .map(|(n, line)| format!("{}: {}", n + 1, line.trim()))
            .collect();
        assert!(
            found.is_empty(),
            "open writing transactions with write_tx, not:\n{}",
            found.join("\n")
        );
    }

    // --- Schema versioning (SchemaStore, open_checked) ---

    fn shared(conn: rusqlite::Connection) -> Arc<Mutex<rusqlite::Connection>> {
        Arc::new(Mutex::new(conn))
    }

    fn table_names(conn: &rusqlite::Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// A migrated database whose version table also records `FLOW_SCHEMA_VERSION + 1`,
    /// as a newer build would leave it.
    fn newer_db() -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        conn.execute(
            "INSERT INTO runkon_flow_schema_versions (version, description, applied_at) \
             VALUES (?1, 'from a newer build', '2030-01-01 00:00:00')",
            [FLOW_SCHEMA_VERSION + 1],
        )
        .unwrap();
        conn
    }

    #[test]
    fn fresh_database_has_no_stored_schema_version() {
        let p = SqliteWorkflowPersistence::open_checked(shared(
            rusqlite::Connection::open_in_memory().unwrap(),
        ))
        .unwrap();
        let v = p.schema_version().unwrap();
        assert_eq!(v.expected, FLOW_SCHEMA_VERSION);
        assert_eq!(v.stored, None);
        assert!(!v.is_newer());
        assert!(!v.is_current());
    }

    #[test]
    fn migrate_brings_the_schema_to_the_expected_version() {
        let p = SqliteWorkflowPersistence::open_checked(shared(
            rusqlite::Connection::open_in_memory().unwrap(),
        ))
        .unwrap();
        p.migrate().unwrap();
        let v = p.schema_version().unwrap();
        assert_eq!(v.stored, Some(FLOW_SCHEMA_VERSION));
        assert!(v.is_current());
    }

    #[test]
    fn migrate_twice_is_idempotent() {
        let conn = shared(rusqlite::Connection::open_in_memory().unwrap());
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        p.migrate().unwrap();
        let (tables, versions, steps) = {
            let c = conn.lock().unwrap();
            (table_names(&c), history_versions(&c), steps_sql(&c))
        };
        p.migrate().unwrap();
        let c = conn.lock().unwrap();
        assert_eq!(table_names(&c), tables);
        assert_eq!(history_versions(&c), versions);
        assert_eq!(versions, all_versions());
        assert_eq!(steps_sql(&c), steps);
    }

    #[test]
    fn migrate_writes_applied_at_from_the_crate() {
        let conn = shared(rusqlite::Connection::open_in_memory().unwrap());
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        p.migrate().unwrap();
        let applied: Vec<String> = {
            let c = conn.lock().unwrap();
            let mut stmt = c
                .prepare("SELECT applied_at FROM runkon_flow_schema_versions")
                .unwrap();
            let rows = stmt
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            rows
        };
        assert!(!applied.is_empty());
        for at in applied {
            assert!(
                chrono::NaiveDateTime::parse_from_str(&at, "%Y-%m-%d %H:%M:%S").is_ok(),
                "{at}"
            );
        }
    }

    #[test]
    fn open_checked_refuses_a_newer_schema_without_writing() {
        let conn = shared(newer_db());
        let before = {
            let c = conn.lock().unwrap();
            (table_names(&c), history_versions(&c))
        };
        let err = SqliteWorkflowPersistence::open_checked(conn.clone())
            .err()
            .expect("a newer schema is refused");
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
        let c = conn.lock().unwrap();
        assert_eq!((table_names(&c), history_versions(&c)), before);
    }

    #[test]
    fn migrate_refuses_a_newer_schema() {
        let conn = shared(newer_db());
        // from_shared_connection doesn't check, so migrate's own check is what refuses.
        let p = SqliteWorkflowPersistence::from_shared_connection(conn.clone());
        assert!(p.schema_version().unwrap().is_newer());
        let before = history_versions(&conn.lock().unwrap());
        let err = p.migrate().unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
        assert_eq!(history_versions(&conn.lock().unwrap()), before);
    }

    #[test]
    fn open_refuses_a_newer_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("newer.db");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            create_canonical_schema(&conn).unwrap();
            conn.execute(
                "INSERT INTO runkon_flow_schema_versions (version, description, applied_at) \
                 VALUES (?1, 'x', '2030-01-01 00:00:00')",
                [FLOW_SCHEMA_VERSION + 1],
            )
            .unwrap();
        }
        assert!(SqliteWorkflowPersistence::open(&path).is_err());
    }

    #[test]
    fn open_checked_never_migrates() {
        // Unmigrated: no tables appear.
        let conn = shared(rusqlite::Connection::open_in_memory().unwrap());
        SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert!(table_names(&conn.lock().unwrap()).is_empty());

        // Older (pre-#169 tables at v1): opens as it is, not rebuilt or recorded.
        let legacy = legacy_db();
        legacy.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        record_version(&legacy, 1, "canonical schema").unwrap();
        let before = steps_sql(&legacy);
        let conn = shared(legacy);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(1));
        let c = conn.lock().unwrap();
        assert_eq!(steps_sql(&c), before);
        assert_eq!(history_versions(&c), vec![1]);
    }

    /// The canonical DDL as v3 left it: without the columns v4 adds.
    fn v3_steps_ddl() -> String {
        let v4_columns = ",\n    progress          TEXT,\n    last_output_at    TEXT";
        assert!(CANONICAL_SCHEMA_DDL.contains(v4_columns));
        CANONICAL_SCHEMA_DDL.replace(v4_columns, "")
    }

    fn step_columns(conn: &rusqlite::Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare("SELECT name FROM pragma_table_info('workflow_run_steps')")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// A v3 database with a step row: migrating adds the two nullable columns, keeps the
    /// row, and records v4; a second migrate changes nothing.
    #[test]
    fn migrate_from_v3_adds_the_progress_columns() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v3_steps_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        for v in 1..=3 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name) VALUES ('r1', 'wf');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role)
                 VALUES ('s1', 'r1', 'old', 'script');",
        )
        .unwrap();
        assert!(!step_columns(&conn).contains(&"progress".to_string()));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(3));
        p.migrate().unwrap();
        let (columns, sql) = {
            let c = conn.lock().unwrap();
            let columns = step_columns(&c);
            assert!(columns.contains(&"progress".to_string()));
            assert!(columns.contains(&"last_output_at".to_string()));
            assert_eq!(history_versions(&c), all_versions());
            (columns, steps_sql(&c))
        };
        let steps = p.get_steps("r1").unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].progress, None);
        assert_eq!(steps[0].last_output_at, None);

        p.migrate().unwrap();
        let c = conn.lock().unwrap();
        assert_eq!(step_columns(&c), columns);
        assert_eq!(steps_sql(&c), sql);
        assert_eq!(history_versions(&c), all_versions());
    }

    /// A host table that already has the columns (its own migration added them) isn't
    /// altered.
    #[test]
    fn migrate_leaves_a_host_table_that_has_the_progress_columns() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v3_steps_ddl()).unwrap();
        conn.execute_batch(
            "ALTER TABLE workflow_run_steps ADD COLUMN last_output_at TEXT;
             ALTER TABLE workflow_run_steps ADD COLUMN worktree_id TEXT;
             ALTER TABLE workflow_run_steps ADD COLUMN progress TEXT;",
        )
        .unwrap();
        let before = (steps_sql(&conn), step_columns(&conn));
        create_canonical_schema(&conn).unwrap();
        assert_eq!((steps_sql(&conn), step_columns(&conn)), before);
        assert_eq!(history_versions(&conn), all_versions());
    }

    /// A v4 database without the `list_runs` indexes: migrating creates them, keeps the
    /// row and a host column, and records the later versions.
    #[test]
    fn migrate_from_v4_adds_the_list_runs_indexes() {
        let indexes = [
            "idx_workflow_runs_workflow_name_id",
            "idx_workflow_runs_parent_id",
            "idx_workflow_runs_status_id",
        ];
        let existing = |conn: &rusqlite::Connection| -> Vec<&str> {
            indexes
                .into_iter()
                .filter(|name| {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' \
                         AND tbl_name = 'workflow_runs' AND name = ?1)",
                        [name],
                        |r| r.get(0),
                    )
                    .unwrap()
                })
                .collect()
        };

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(CANONICAL_SCHEMA_DDL).unwrap();
        for name in indexes {
            conn.execute_batch(&format!("DROP INDEX {name}")).unwrap();
        }
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        for v in 1..=4 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "ALTER TABLE workflow_runs ADD COLUMN worktree_id TEXT;
             INSERT INTO workflow_runs (id, workflow_name, worktree_id)
                 VALUES ('r1', 'wf', 'wt1');",
        )
        .unwrap();
        assert!(existing(&conn).is_empty());

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        p.migrate().unwrap();
        let c = conn.lock().unwrap();
        assert_eq!(existing(&c), indexes);
        let row: (String, String) = c
            .query_row("SELECT id, worktree_id FROM workflow_runs", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(row, ("r1".to_string(), "wt1".to_string()));
        assert_eq!(history_versions(&c), all_versions());
    }

    /// The canonical DDL as v5 left it: without the columns v6 adds.
    fn v5_steps_ddl() -> String {
        let v6_columns = ",\n    script_file       TEXT,\n    script_layer      TEXT";
        assert!(CANONICAL_SCHEMA_DDL.contains(v6_columns));
        CANONICAL_SCHEMA_DDL.replace(v6_columns, "")
    }

    /// A v5 database with a step row: migrating adds the two nullable script columns,
    /// keeps the row, and records v6; a second migrate changes nothing. A step inserted
    /// afterwards with a script source reads it back.
    #[test]
    fn migrate_from_v5_adds_the_script_columns() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v5_steps_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        for v in 1..=5 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name) VALUES ('r1', 'wf');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role)
                 VALUES ('s1', 'r1', 'old', 'script');",
        )
        .unwrap();
        assert!(!step_columns(&conn).contains(&"script_file".to_string()));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(5));
        p.migrate().unwrap();
        let (columns, sql) = {
            let c = conn.lock().unwrap();
            let columns = step_columns(&c);
            assert!(columns.contains(&"script_file".to_string()));
            assert!(columns.contains(&"script_layer".to_string()));
            assert_eq!(history_versions(&c), all_versions());
            (columns, steps_sql(&c))
        };
        let steps = p.get_steps("r1").unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].script_file, None);
        assert_eq!(steps[0].script_layer, None);

        p.migrate().unwrap();
        {
            let c = conn.lock().unwrap();
            assert_eq!(step_columns(&c), columns);
            assert_eq!(steps_sql(&c), sql);
            assert_eq!(history_versions(&c), all_versions());
        }

        let id = p
            .insert_step(
                crate::traits::persistence::NewStep {
                    generation: 0,
                    workflow_run_id: "r1".to_string(),
                    step_name: "verify".to_string(),
                    role: "script".to_string(),
                    can_commit: false,
                    position: 1,
                    iteration: 0,
                    retry_count: Some(0),
                    gate: None,
                    script: Some(crate::traits::persistence::ScriptSource {
                        file: "/repo/scripts/verify.py".to_string(),
                        layer: "repo".to_string(),
                    }),
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let steps = p.get_steps("r1").unwrap();
        let row = steps.iter().find(|s| s.id == id).unwrap();
        assert_eq!(row.script_file.as_deref(), Some("/repo/scripts/verify.py"));
        assert_eq!(row.script_layer.as_deref(), Some("repo"));
    }

    /// A stored progress value that doesn't parse reads as none instead of failing.
    #[test]
    fn malformed_stored_progress_reads_as_none() {
        let (p, run_id) = make_run_db();
        p.lock()
            .unwrap()
            .execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, progress, \
                 last_output_at) VALUES ('s1', ?1, 'x', 'script', '{not json', '2026-01-01T00:00:00+00:00')",
                [&run_id],
            )
            .unwrap();
        let steps = p.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].progress, None);
        assert_eq!(
            steps[0].last_output_at.as_deref(),
            Some("2026-01-01T00:00:00+00:00")
        );
    }

    /// A stored failure cause that doesn't parse reads as none instead of failing.
    #[test]
    fn unreadable_stored_failure_cause_reads_as_none() {
        let (p, run_id) = make_run_db();
        p.lock()
            .unwrap()
            .execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status, \
                 failure_cause) VALUES ('s1', ?1, 'x', 'actor', 'failed', '{not json')",
                [&run_id],
            )
            .unwrap();
        let steps = p.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].failure_cause, None);
    }

    /// The canonical DDL as v10 left it: `workflow_run_steps` without `failure_cause` and
    /// `script_wait`.
    fn v10_ddl() -> String {
        let v11_column = ",\n    failure_cause     TEXT\n);";
        let v11 = v11_ddl();
        assert!(v11.contains(v11_column), "the DDL has the v11 column");
        v11.replacen(v11_column, "\n);", 1)
    }

    /// The canonical DDL as v11 left it: `workflow_run_steps` without `script_wait` and
    /// `progress_at`.
    fn v11_ddl() -> String {
        let v12_column = ",\n    script_wait       TEXT\n);";
        let v12 = v12_ddl();
        assert!(v12.contains(v12_column), "the DDL has the v12 column");
        v12.replacen(v12_column, "\n);", 1)
    }

    /// The canonical DDL as v12 left it: `workflow_run_steps` without `progress_at`.
    fn v12_ddl() -> String {
        let v13_column = ",\n    progress_at       TEXT\n);";
        assert!(
            CANONICAL_SCHEMA_DDL.contains(v13_column),
            "the DDL has the v13 column"
        );
        CANONICAL_SCHEMA_DDL.replacen(v13_column, "\n);", 1)
    }

    /// A stored script wait that doesn't parse reads as none instead of failing.
    #[test]
    fn unreadable_stored_script_wait_reads_as_none() {
        let (p, run_id) = make_run_db();
        p.lock()
            .unwrap()
            .execute(
                "INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status, \
                 script_wait) VALUES ('s1', ?1, 'x', 'script', 'running', '{not json')",
                [&run_id],
            )
            .unwrap();
        let steps = p.get_steps(&run_id).unwrap();
        assert_eq!(steps[0].script_wait, None);
    }

    /// A v11 database with a running step row (the last release's schema): migrating adds
    /// the nullable `script_wait` column without rebuilding the table, keeps the row with
    /// no wait, and records v12; a second migrate changes nothing. A progress write with a
    /// wait then reads back with it.
    #[test]
    fn migrate_from_v11_adds_the_script_wait_column() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v11_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=11 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, parent_run_id, status) \
                 VALUES ('r1', 'wf', '', 'running');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status) \
                 VALUES ('s1', 'r1', 'old', 'script', 'running');",
        )
        .unwrap();
        assert!(!step_columns(&conn).contains(&"script_wait".to_string()));
        let steps_sql_before = steps_sql(&conn);
        assert!(steps_sql_before.contains("CHECK"));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(11));
        p.migrate().unwrap();
        let (columns, sql) = {
            let c = conn.lock().unwrap();
            let columns = step_columns(&c);
            assert!(columns.contains(&"script_wait".to_string()));
            assert_eq!(history_versions(&c), all_versions());
            (columns, steps_sql(&c))
        };
        assert!(sql.contains("CHECK"), "the table is not rebuilt: {sql}");
        let steps = p.get_steps("r1").unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].step_name, "old");
        assert_eq!(steps[0].script_wait, None);

        p.migrate().unwrap();
        {
            let c = conn.lock().unwrap();
            assert_eq!(step_columns(&c), columns);
            assert_eq!(steps_sql(&c), sql);
            assert_eq!(history_versions(&c), all_versions());
        }

        let wait = crate::types::ScriptWait::Person {
            message: "Unlock the keychain".to_string(),
            since_at: chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
        };
        p.set_step_progress(
            "s1",
            crate::traits::persistence::StepProgressUpdate {
                generation: 0,
                output_file: None,
                progress: None,
                progress_at: None,
                last_output_at: None,
                script_wait: Some(wait.clone()),
            },
        )
        .unwrap();
        assert_eq!(p.get_steps("r1").unwrap()[0].script_wait, Some(wait));
    }

    /// A host table that already has `script_wait` (the host added it with its own
    /// migration): migrating adds nothing and records v12.
    #[test]
    fn migrate_leaves_a_host_table_that_has_the_script_wait_column() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(CANONICAL_SCHEMA_DDL).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=11 {
            record_version(&conn, v, "earlier").unwrap();
        }
        let columns_before = step_columns(&conn);
        assert!(columns_before.contains(&"script_wait".to_string()));
        let sql_before = steps_sql(&conn);

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        let (migrated, statements) = runkon_test_support::sql::traced(&conn, || p.migrate());
        migrated.unwrap();
        assert!(
            !statements
                .iter()
                .any(|s| s.to_ascii_uppercase().contains("ALTER TABLE")),
            "no column is added: {statements:?}"
        );
        let c = conn.lock().unwrap();
        assert_eq!(step_columns(&c), columns_before);
        assert_eq!(steps_sql(&c), sql_before);
        assert_eq!(history_versions(&c), all_versions());
    }

    /// A v12 database with a running step row: migrating adds the nullable `progress_at`
    /// column without rebuilding the table, keeps the row with no time, and records v13; a
    /// second migrate changes nothing. A progress write with a time then reads back with it.
    #[test]
    fn migrate_from_v12_adds_the_progress_at_column() {
        let conn = runkon_test_support::sql::memory_conn();
        conn.execute_batch(&v12_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=12 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, parent_run_id, status) \
                 VALUES ('r1', 'wf', '', 'running');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status) \
                 VALUES ('s1', 'r1', 'old', 'script', 'running');",
        )
        .unwrap();
        assert!(!step_columns(&conn).contains(&"progress_at".to_string()));
        assert!(step_columns(&conn).contains(&"script_wait".to_string()));
        let steps_sql_before = steps_sql(&conn);
        assert!(steps_sql_before.contains("CHECK"));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(12));
        p.migrate().unwrap();
        let (columns, sql) = {
            let c = conn.lock().unwrap();
            let columns = step_columns(&c);
            assert!(columns.contains(&"progress_at".to_string()));
            assert_eq!(history_versions(&c), all_versions());
            (columns, steps_sql(&c))
        };
        assert!(sql.contains("CHECK"), "the table is not rebuilt: {sql}");
        assert_eq!(p.schema_version().unwrap().stored, Some(13));
        let steps = p.get_steps("r1").unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].step_name, "old");
        assert_eq!(steps[0].progress_at, None);

        p.migrate().unwrap();
        {
            let c = conn.lock().unwrap();
            assert_eq!(step_columns(&c), columns);
            assert_eq!(steps_sql(&c), sql);
            assert_eq!(history_versions(&c), all_versions());
        }

        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        p.set_step_progress(
            "s1",
            crate::traits::persistence::StepProgressUpdate {
                generation: 0,
                output_file: None,
                progress: Some(crate::types::StepProgress {
                    doing: "UI tests".to_string(),
                    done: Some(43),
                    total: Some(74),
                }),
                progress_at: Some(at),
                last_output_at: Some(at),
                script_wait: None,
            },
        )
        .unwrap();
        assert_eq!(
            p.get_steps("r1").unwrap()[0].progress_at,
            Some(at.to_rfc3339())
        );
    }

    /// A host table that already has `progress_at` (the host added it with its own
    /// migration): migrating adds nothing and records v13.
    #[test]
    fn migrate_leaves_a_host_table_that_has_the_progress_at_column() {
        let conn = runkon_test_support::sql::memory_conn();
        conn.execute_batch(CANONICAL_SCHEMA_DDL).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=12 {
            record_version(&conn, v, "earlier").unwrap();
        }
        let columns_before = step_columns(&conn);
        assert!(columns_before.contains(&"progress_at".to_string()));
        let sql_before = steps_sql(&conn);

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(12));
        let (migrated, statements) = runkon_test_support::sql::traced(&conn, || p.migrate());
        migrated.unwrap();
        assert!(
            !statements
                .iter()
                .any(|s| s.to_ascii_uppercase().contains("ALTER TABLE")),
            "no column is added: {statements:?}"
        );
        let c = conn.lock().unwrap();
        assert_eq!(step_columns(&c), columns_before);
        assert_eq!(steps_sql(&c), sql_before);
        assert_eq!(history_versions(&c), all_versions());
    }

    /// A v10 database with a step row (the last release's schema): migrating adds the
    /// nullable `failure_cause` column without rebuilding the table, keeps the row with no
    /// cause, and records v11; a second migrate changes nothing. A failed update with a
    /// cause then reads back with it.
    #[test]
    fn migrate_from_v10_adds_the_failure_cause_column() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v10_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=10 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, parent_run_id, status) \
                 VALUES ('r1', 'wf', '', 'running');
             INSERT INTO workflow_run_steps (id, workflow_run_id, step_name, role, status, \
                 step_error) VALUES ('s1', 'r1', 'old', 'actor', 'failed', 'boom');",
        )
        .unwrap();
        assert!(!step_columns(&conn).contains(&"failure_cause".to_string()));
        let steps_sql_before = steps_sql(&conn);
        assert!(steps_sql_before.contains("CHECK"));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(10));
        p.migrate().unwrap();
        let (columns, sql) = {
            let c = conn.lock().unwrap();
            let columns = step_columns(&c);
            assert!(columns.contains(&"failure_cause".to_string()));
            assert_eq!(history_versions(&c), all_versions());
            (columns, steps_sql(&c))
        };
        let steps = p.get_steps("r1").unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].step_error.as_deref(), Some("boom"));
        assert_eq!(steps[0].failure_cause, None);

        p.migrate().unwrap();
        {
            let c = conn.lock().unwrap();
            assert_eq!(step_columns(&c), columns);
            assert_eq!(steps_sql(&c), sql);
            assert_eq!(history_versions(&c), all_versions());
        }

        let id = p
            .insert_step(
                crate::traits::persistence::NewStep {
                    generation: 0,
                    workflow_run_id: "r1".to_string(),
                    step_name: "implement".to_string(),
                    role: "actor".to_string(),
                    can_commit: true,
                    position: 1,
                    iteration: 0,
                    retry_count: Some(0),
                    gate: None,
                    script: None,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let cause = crate::types::StepFailureCause::TurnLimit {
            turns: 40,
            limit: 40,
        };
        p.update_step(
            &id,
            crate::traits::persistence::StepUpdate::failed(0, "turn_cap_reached: 40 turns", 0)
                .with_failure_cause(Some(cause.clone())),
            chrono::Utc::now(),
        )
        .unwrap();
        let steps = p.get_steps("r1").unwrap();
        let row = steps.iter().find(|s| s.id == id).unwrap();
        assert_eq!(row.failure_cause, Some(cause));
    }

    fn wake_count(p: &SqliteWorkflowPersistence) -> u64 {
        let count: i64 = p
            .lock()
            .unwrap()
            .query_row("SELECT count FROM runkon_wake WHERE id = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        u64::try_from(count).unwrap()
    }

    #[test]
    fn migrate_creates_the_wake_counter_at_zero() {
        let conn = shared(rusqlite::Connection::open_in_memory().unwrap());
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        p.migrate().unwrap();
        assert!(table_names(&conn.lock().unwrap()).contains(&"runkon_wake".to_string()));
        assert_eq!(wake_count(&p), 0);
        const { assert!(FLOW_SCHEMA_VERSION >= 7) };
    }

    #[test]
    fn run_end_suspend_and_gate_answers_raise_the_wake_counter() {
        let (p, _) = make_run_db();
        crate::test_helpers::run_status_contract::raises_wake_on_end_suspend_and_answers(
            &p,
            &|| wake_count(&p),
        );
    }

    #[test]
    fn a_raise_commits_with_its_write_inside_a_host_transaction() {
        use crate::status::WorkflowRunStatus;
        let (p, id) = make_run_db();
        p.lock().unwrap().execute_batch("BEGIN").unwrap();
        assert_eq!(
            p.update_run_status(
                &id,
                WorkflowRunStatus::Completed,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        p.lock().unwrap().execute_batch("ROLLBACK").unwrap();
        assert_eq!(
            wake_count(&p),
            0,
            "the raise rolls back with the host's transaction"
        );
    }

    #[test]
    fn a_status_write_works_inside_a_host_transaction() {
        use crate::status::WorkflowRunStatus;
        let (p, id) = make_run_db();
        p.lock().unwrap().execute_batch("BEGIN").unwrap();
        assert_eq!(
            p.update_run_status(
                &id,
                WorkflowRunStatus::Cancelled,
                None,
                None,
                chrono::Utc::now()
            )
            .unwrap(),
            RunStatusWrite::Applied
        );
        p.lock().unwrap().execute_batch("COMMIT").unwrap();
        assert_eq!(
            p.get_run(&id).unwrap().unwrap().status,
            WorkflowRunStatus::Cancelled
        );
    }

    /// The plan SQLite picks for the query `list_runs` runs: each step's parent step
    /// and its description.
    fn list_runs_plan(
        conn: &rusqlite::Connection,
        filter: &crate::traits::persistence::RunFilter,
        after: Option<&str>,
    ) -> Vec<(i64, String)> {
        let (sql, params) = super::list_runs_query(filter, after, 50, true);
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        stmt.query_map(rusqlite::params_from_iter(params), |r| {
            Ok((r.get::<_, i64>(1)?, r.get::<_, String>(3)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    /// Whether the plan sorts rows straight from `workflow_runs`, which reads every
    /// match before `LIMIT` applies: a sort step beside the step that reads the table.
    fn sorts_all_matches(plan: &[(i64, String)]) -> bool {
        plan.iter().any(|(parent, line)| {
            line.starts_with("SEARCH workflow_runs")
                && plan
                    .iter()
                    .any(|(p, l)| p == parent && l.contains("TEMP B-TREE FOR ORDER BY"))
        })
    }

    /// Whether a plan line reads every row of `workflow_runs` with no index.
    fn is_full_scan(line: &str) -> bool {
        let line = line.replace("SCAN TABLE ", "SCAN ");
        line.starts_with("SCAN workflow_runs") && !line.contains(" USING ")
    }

    #[test]
    fn list_runs_uses_an_index_for_each_common_filter() {
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::RunFilter;

        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        // Several thousand runs, with no ANALYZE: hosts don't run it.
        let statuses = ["pending", "running", "completed", "failed", "cancelled"];
        let tx = conn.transaction().unwrap();
        let mut ids: Vec<String> = Vec::new();
        for i in 0..5000usize {
            let id = ulid::Ulid::new().to_string();
            let parent = (i % 3 == 0).then(|| ids.last().cloned()).flatten();
            tx.execute(
                "INSERT INTO workflow_runs \
                 (id, workflow_name, parent_run_id, status, started_at, \
                  parent_workflow_run_id, dismissed) \
                 VALUES (?1, ?2, '', ?3, '2026-01-01T00:00:00Z', ?4, ?5)",
                rusqlite::params![
                    id,
                    format!("wf-{}", i % 40),
                    statuses[i % statuses.len()],
                    parent,
                    (i % 10 == 0) as i64,
                ],
            )
            .unwrap();
            ids.push(id);
        }
        // Usage rows for most runs, two each, so the planner has a table worth indexing.
        for (i, id) in ids.iter().enumerate().filter(|(i, _)| i % 4 != 0) {
            for attempt in 0..2 {
                tx.execute(
                    "INSERT INTO workflow_step_usage \
                     (id, run_id, step_id, attempt, input_tokens, cost_usd, recorded_at) \
                     VALUES (?1, ?2, ?3, ?4, 10, 0.01, '2026-01-01 00:00:00')",
                    rusqlite::params![
                        ulid::Ulid::new().to_string(),
                        id,
                        format!("step-{i}"),
                        attempt
                    ],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();
        let cursor = ids[2500].clone();

        // No filter: the walk of the primary key in id order, which LIMIT bounds, and a
        // search on the id with a cursor.
        for filter in [RunFilter::new(), RunFilter::new().include_dismissed(true)] {
            let plan = list_runs_plan(&conn, &filter, None);
            assert!(
                !plan.iter().any(|(_, l)| is_full_scan(l)),
                "{filter:?}: {plan:?}"
            );
            assert_reads_usage_by_index(&plan, &format!("{filter:?}"));
            let plan = list_runs_plan(&conn, &filter, Some(&cursor));
            assert_reads_usage_by_index(&plan, &format!("{filter:?} with a cursor"));
            assert!(
                plan.iter()
                    .any(|(_, l)| l.starts_with("SEARCH workflow_runs") && l.contains("id<?")),
                "{filter:?} with a cursor: {plan:?}"
            );
        }

        // Each selective filter: a search on an index led by its own column.
        let selective = [
            (RunFilter::new().workflow_name("wf-7"), "(workflow_name=?"),
            (
                RunFilter::new().children_of(ids[10].clone()),
                "(parent_workflow_run_id=?",
            ),
            (RunFilter::new().roots_only(), "(parent_workflow_run_id=?"),
            (
                RunFilter::new().statuses([WorkflowRunStatus::Failed]),
                "(status=?",
            ),
            (
                RunFilter::new()
                    .statuses([WorkflowRunStatus::Completed, WorkflowRunStatus::Failed]),
                "(status=?",
            ),
        ];
        for (filter, search) in selective {
            // One search per status, each on the index that keeps its ids in order.
            let by_status = !filter.statuses.is_empty();
            for after in [None, Some(cursor.as_str())] {
                let plan = list_runs_plan(&conn, &filter, after);
                assert!(
                    !plan.iter().any(|(_, l)| is_full_scan(l)),
                    "{filter:?}: {plan:?}"
                );
                let searches: Vec<&str> = plan
                    .iter()
                    .map(|(_, l)| l.as_str())
                    .filter(|l| l.starts_with("SEARCH workflow_runs"))
                    .collect();
                assert_eq!(
                    searches.len(),
                    filter.statuses.len().max(1),
                    "{filter:?}, cursor {after:?}: {plan:?}"
                );
                assert!(
                    searches.iter().all(|l| l.contains(search)
                        && (!by_status || l.contains("idx_workflow_runs_status_id "))),
                    "{filter:?}, cursor {after:?}: expected a search on {search}: {plan:?}"
                );
                assert!(
                    !sorts_all_matches(&plan),
                    "{filter:?}, cursor {after:?}: {plan:?}"
                );
                assert_reads_usage_by_index(&plan, &format!("{filter:?}, cursor {after:?}"));
            }
        }
    }

    /// `created_since` is a range on the primary key: with an input and a status filter
    /// too, the read still starts at the window's edge and never scans the table.
    #[test]
    fn list_runs_created_since_searches_the_primary_key() {
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::RunFilter;

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        for i in 0..2000usize {
            conn.execute(
                "INSERT INTO workflow_runs \
                 (id, workflow_name, parent_run_id, status, started_at, inputs) \
                 VALUES (?1, 'wf', '', 'completed', '2026-01-01T00:00:00Z', '{\"repo\":\"x\"}')",
                rusqlite::params![ulid::Ulid::from_parts(1_000 + i as u64, 0).to_string()],
            )
            .unwrap();
        }
        let since = chrono::DateTime::from_timestamp_millis(2_000).unwrap();
        let filters = [
            RunFilter::new().created_since(since),
            RunFilter::new()
                .created_since(since)
                .workflow_name("wf")
                .statuses([WorkflowRunStatus::Completed])
                .input_equals("repo", "x"),
        ];
        for filter in filters {
            let plan = list_runs_plan(&conn, &filter, None);
            assert!(
                !plan.iter().any(|(_, l)| is_full_scan(l)),
                "{filter:?}: {plan:?}"
            );
            assert!(
                plan.iter()
                    .any(|(_, l)| l.starts_with("SEARCH workflow_runs") && l.contains("id>?")),
                "{filter:?}: expected a range on the id: {plan:?}"
            );
        }
    }

    /// The page's usage totals come from one grouped read of `workflow_step_usage` that
    /// searches its `run_id` index: never a full scan of the table, and no subquery run
    /// once per run.
    fn assert_reads_usage_by_index(plan: &[(i64, String)], what: &str) {
        let lines: Vec<String> = plan
            .iter()
            .map(|(_, l)| {
                l.replace("SCAN TABLE ", "SCAN ")
                    .replace("SEARCH TABLE ", "SEARCH ")
            })
            .collect();
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("SEARCH workflow_step_usage")
                    && l.contains("idx_workflow_step_usage_run")),
            "{what}: expected a search on idx_workflow_step_usage_run: {plan:?}"
        );
        assert!(
            !lines
                .iter()
                .any(|l| l.starts_with("SCAN workflow_step_usage")),
            "{what}: a full scan of workflow_step_usage: {plan:?}"
        );
        assert!(
            !lines.iter().any(|l| l.contains("CORRELATED")),
            "{what}: a subquery run once per row: {plan:?}"
        );
    }

    // --- Step usage (#415) ---

    fn usage(input: i64, cost: Option<f64>) -> crate::types::StepUsage {
        crate::types::StepUsage {
            model: Some("m".to_string()),
            input_tokens: Some(input),
            output_tokens: Some(1),
            cache_read_tokens: None,
            cache_write_tokens: None,
            cost_usd: cost,
        }
    }

    /// The canonical DDL as v7 left it: without `workflow_step_usage` and its index.
    fn v7_ddl() -> String {
        let start = CANONICAL_SCHEMA_DDL
            .find("CREATE TABLE IF NOT EXISTS workflow_step_usage")
            .expect("the DDL creates workflow_step_usage");
        let end = start
            + CANONICAL_SCHEMA_DDL[start..]
                .find(");\n")
                .expect("the table's CREATE ends")
            + ");\n".len();
        let index = "CREATE INDEX IF NOT EXISTS idx_workflow_step_usage_run\n    \
                     ON workflow_step_usage(run_id);\n";
        assert!(CANONICAL_SCHEMA_DDL.contains(index));
        let mut ddl = CANONICAL_SCHEMA_DDL.to_string();
        ddl.replace_range(start..end, "");
        ddl.replace(index, "")
    }

    /// A v7 database with a run: migrating creates the usage table and its index, keeps
    /// the run, and records v8; a second migrate changes nothing.
    #[test]
    fn migrate_from_v7_adds_the_step_usage_table() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v7_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=7 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, parent_run_id) VALUES ('r1', 'wf', '');",
        )
        .unwrap();
        assert!(!table_names(&conn).contains(&"workflow_step_usage".to_string()));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(7));
        p.migrate().unwrap();
        let has_index = |c: &rusqlite::Connection| -> bool {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' \
                 AND tbl_name = 'workflow_step_usage' AND name = 'idx_workflow_step_usage_run')",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let tables = {
            let c = conn.lock().unwrap();
            let tables = table_names(&c);
            assert!(tables.contains(&"workflow_step_usage".to_string()));
            assert!(has_index(&c));
            assert_eq!(history_versions(&c), all_versions());
            tables
        };
        assert!(p.get_run("r1").unwrap().is_some());
        assert_eq!(p.run_usage("r1", false).unwrap(), None);

        p.migrate().unwrap();
        {
            let c = conn.lock().unwrap();
            assert_eq!(table_names(&c), tables);
            assert!(has_index(&c));
            assert_eq!(history_versions(&c), all_versions());
        }

        p.record_step_usage("r1", "s1", 0, &usage(5, Some(0.5)), chrono::Utc::now())
            .unwrap();
        assert_eq!(p.step_usage("r1").unwrap().len(), 1);
    }

    /// A host database without `workflow_step_usage` (its own migrations mirror an older
    /// DDL) still lists runs, with no totals; the usage reads give nothing and a usage
    /// write is an error.
    #[test]
    fn a_database_without_the_usage_table_lists_runs_without_totals() {
        let (p, run_id) = make_run_db();
        p.lock()
            .unwrap()
            .execute_batch("DROP TABLE workflow_step_usage")
            .unwrap();
        let runs = p
            .list_runs(&crate::traits::persistence::RunFilter::new(), None, 10)
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].id, run_id);
        assert_eq!(runs[0].cost_usd, None);
        assert_eq!(runs[0].input_tokens, None);
        assert_eq!(p.run_usage(&run_id, true).unwrap(), None);
        assert!(p.step_usage(&run_id).unwrap().is_empty());
        let err = p
            .record_step_usage(&run_id, "s1", 0, &usage(1, None), chrono::Utc::now())
            .unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
    }

    /// Deleting a run deletes its usage rows with it, with foreign keys on.
    #[test]
    fn deleting_a_run_deletes_its_usage_rows() {
        let (p, run_id) = make_run_db();
        p.record_step_usage(&run_id, "s1", 0, &usage(5, Some(0.5)), chrono::Utc::now())
            .unwrap();
        assert_eq!(p.step_usage(&run_id).unwrap().len(), 1);
        {
            let c = p.lock().unwrap();
            c.pragma_update(None, "foreign_keys", true).unwrap();
            c.execute("DELETE FROM workflow_runs WHERE id = ?1", [&run_id])
                .unwrap();
            let left: i64 = c
                .query_row("SELECT COUNT(*) FROM workflow_step_usage", [], |r| r.get(0))
                .unwrap();
            assert_eq!(left, 0);
        }
    }

    /// A write for a run that doesn't exist is refused even with foreign keys off.
    #[test]
    fn a_usage_write_for_a_missing_run_is_refused_with_foreign_keys_off() {
        let (p, _) = make_run_db();
        p.lock()
            .unwrap()
            .execute_batch("PRAGMA foreign_keys = OFF")
            .unwrap();
        let err = p
            .record_step_usage("no-such-run", "s1", 0, &usage(1, None), chrono::Utc::now())
            .unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
        assert!(p.step_usage("no-such-run").unwrap().is_empty());
    }

    /// A tree wider than one query's bound variables is summed in chunks.
    #[test]
    fn run_usage_sums_a_tree_wider_than_one_chunk() {
        let (p, root) = make_run_db();
        let now = chrono::Utc::now();
        {
            let c = p.lock().unwrap();
            for i in 0..(USAGE_ID_CHUNK + 20) {
                let id = format!("child-{i}");
                c.execute(
                    "INSERT INTO workflow_runs (id, workflow_name, parent_workflow_run_id) \
                     VALUES (?1, 'wf', ?2)",
                    rusqlite::params![id, root],
                )
                .unwrap();
            }
        }
        for i in 0..(USAGE_ID_CHUNK + 20) {
            p.record_step_usage(&format!("child-{i}"), "s", 0, &usage(1, None), now)
                .unwrap();
        }
        let totals = p.run_usage(&root, true).unwrap().unwrap();
        assert_eq!(totals.input_tokens, Some((USAGE_ID_CHUNK + 20) as i64));
        assert_eq!(totals.cost_usd, None);
        assert_eq!(p.run_usage(&root, false).unwrap(), None);
    }

    // --- Run waits (#393) ---

    /// The canonical DDL as v8 left it: without `workflow_run_waits` and its index.
    fn v8_ddl() -> String {
        let start = CANONICAL_SCHEMA_DDL
            .find("CREATE TABLE IF NOT EXISTS workflow_run_waits")
            .expect("the DDL creates workflow_run_waits");
        let end = start
            + CANONICAL_SCHEMA_DDL[start..]
                .find(");\n")
                .expect("the table's CREATE ends")
            + ");\n".len();
        let index = "CREATE INDEX IF NOT EXISTS idx_workflow_run_waits_run\n    \
                     ON workflow_run_waits(run_id);\n";
        assert!(CANONICAL_SCHEMA_DDL.contains(index));
        let mut ddl = CANONICAL_SCHEMA_DDL.to_string();
        ddl.replace_range(start..end, "");
        ddl.replace(index, "")
    }

    fn has_waits_index(c: &rusqlite::Connection) -> bool {
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' \
             AND tbl_name = 'workflow_run_waits' AND name = 'idx_workflow_run_waits_run')",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    /// A v8 database with a run: it records no waits until migrated; migrating creates the
    /// table and its index, keeps the run, and records v9; a second migrate changes
    /// nothing.
    #[test]
    fn migrate_from_v8_adds_the_run_waits_table() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v8_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=8 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, parent_run_id) VALUES ('r1', 'wf', '');",
        )
        .unwrap();
        assert!(!table_names(&conn).contains(&"workflow_run_waits".to_string()));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(8));
        assert!(!p.records_waits());
        p.migrate().unwrap();
        let tables = {
            let c = conn.lock().unwrap();
            let tables = table_names(&c);
            assert!(tables.contains(&"workflow_run_waits".to_string()));
            assert!(has_waits_index(&c));
            assert_eq!(history_versions(&c), all_versions());
            tables
        };
        assert!(p.get_run("r1").unwrap().is_some());
        assert!(p.records_waits());
        assert!(p.run_waits(&["r1".to_string()]).unwrap().is_empty());

        p.migrate().unwrap();
        {
            let c = conn.lock().unwrap();
            assert_eq!(table_names(&c), tables);
            assert!(has_waits_index(&c));
            assert_eq!(history_versions(&c), all_versions());
        }
    }

    // --- Two connections add the missing columns at once (#500) ---

    type ColumnsHook = Box<dyn FnMut(&str)>;

    thread_local! {
        static AFTER_ADD_COLUMNS_READ: std::cell::RefCell<Option<ColumnsHook>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Called by `add_missing_columns` after it has read, in its transaction, that `table`
    /// still lacks a column, before it adds one: runs the hook the test on this thread set,
    /// each time.
    pub(super) fn after_add_columns_read(table: &str) {
        AFTER_ADD_COLUMNS_READ.with(|h| {
            if let Some(hook) = h.borrow_mut().as_mut() {
                hook(table);
            }
        });
    }

    /// Where two threads meet: the `n`th arrival of each thread waits for the other's `n`th
    /// arrival, or for [`Self::WAIT`] when the other can't come (the locking keeps it out).
    #[derive(Clone, Default)]
    struct Rendezvous(Arc<(Mutex<HashMap<usize, usize>>, std::sync::Condvar)>);

    impl Rendezvous {
        /// Far under the 5-second busy timeout, so a connection waiting for the write lock
        /// the other holds here doesn't give up.
        const WAIT: std::time::Duration = std::time::Duration::from_millis(400);

        fn arrive(&self, n: usize) {
            let (arrived, met) = &*self.0;
            let mut arrived = arrived.lock().unwrap();
            *arrived.entry(n).or_insert(0) += 1;
            met.notify_all();
            let (_arrived, _timed_out) = met
                .wait_timeout_while(arrived, Self::WAIT, |a| a[&n] < 2)
                .unwrap();
        }
    }

    /// A file database holding `ddl` with versions 1 to `recorded_up_to` recorded, which two
    /// threads, each on its own connection, migrate at once. Each read that finds a column
    /// missing waits for the other thread's read where the locking lets that come, so
    /// without one write transaction around the read and the add both would add the column.
    /// Both succeed; the database is at the current version and has each column once.
    fn two_connections_migrate_at_once(ddl: &str, recorded_up_to: i64) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flow.db");
        {
            let conn = runkon_test_support::sql::file_conn(&path);
            conn.execute_batch(ddl).unwrap();
            conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
            if recorded_up_to >= 7 {
                runkon_pool::create_wake_table(&conn).unwrap();
            }
            for v in 1..=recorded_up_to {
                record_version(&conn, v, "earlier").unwrap();
            }
        }
        let rendezvous = Rendezvous::default();
        let start = Arc::new(std::sync::Barrier::new(2));
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let path = path.clone();
                let rendezvous = rendezvous.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    let mut calls = 0;
                    AFTER_ADD_COLUMNS_READ.with(|h| {
                        *h.borrow_mut() = Some(Box::new(move |_table: &str| {
                            rendezvous.arrive(calls);
                            calls += 1;
                        }))
                    });
                    let p =
                        SqliteWorkflowPersistence::open_checked(runkon_test_support::sql::shared(
                            runkon_test_support::sql::file_conn(&path),
                        ));
                    start.wait();
                    p?.migrate()
                })
            })
            .collect();
        for thread in threads {
            let migrated = thread.join().unwrap();
            assert!(migrated.is_ok(), "both connections migrate: {migrated:?}");
        }

        let conn = runkon_test_support::sql::file_conn(&path);
        assert_eq!(history_versions(&conn), all_versions());
        let step_added = [
            &V4_STEP_COLUMNS[..],
            &V6_STEP_COLUMNS[..],
            &V11_STEP_COLUMNS[..],
            &V12_STEP_COLUMNS[..],
            &V13_STEP_COLUMNS[..],
        ]
        .concat();
        for (table, added) in [
            ("workflow_run_steps", step_added),
            ("workflow_runs", V10_RUN_COLUMNS.to_vec()),
        ] {
            let columns: Vec<String> = {
                let mut stmt = conn
                    .prepare("SELECT name FROM pragma_table_info(?1)")
                    .unwrap();
                let names = stmt
                    .query_map([table], |r| r.get(0))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                names
            };
            let distinct: std::collections::HashSet<&String> = columns.iter().collect();
            assert_eq!(
                distinct.len(),
                columns.len(),
                "{table} has each column once: {columns:?}"
            );
            for (column, _) in added {
                assert_eq!(
                    columns.iter().filter(|c| c.as_str() == column).count(),
                    1,
                    "{table} has {column} once: {columns:?}"
                );
            }
        }
    }

    #[test]
    fn two_connections_migrate_a_v10_database_at_once() {
        two_connections_migrate_at_once(&v10_ddl(), 10);
    }

    /// The canonical DDL as v3 left it: without the columns v4, v6, v10, v11, v12 and v13
    /// add.
    fn v3_ddl_without_added_columns() -> String {
        let mut ddl = CANONICAL_SCHEMA_DDL.to_string();
        for (with, without) in [
            (
                ",\n    progress          TEXT,\n    last_output_at    TEXT",
                "",
            ),
            (
                ",\n    script_file       TEXT,\n    script_layer      TEXT",
                "",
            ),
            (
                ",\n    failure_cause     TEXT,\n    script_wait       TEXT,\n    \
                 progress_at       TEXT\n);",
                "\n);",
            ),
            (
                "    generation                        INTEGER NOT NULL DEFAULT 0,\n    \
                 pause_requested_by                TEXT,\n    \
                 pause_reason                      TEXT,\n    \
                 pause_requested_at                TEXT\n);",
                "    generation                        INTEGER NOT NULL DEFAULT 0\n);",
            ),
        ] {
            assert!(ddl.contains(with), "the DDL has {with:?}");
            ddl = ddl.replacen(with, without, 1);
        }
        ddl
    }

    #[test]
    fn two_connections_migrate_a_database_without_the_v4_v6_and_v10_columns_at_once() {
        two_connections_migrate_at_once(&v3_ddl_without_added_columns(), 3);
    }

    /// A database that lacks no column is migrated again with no `BEGIN` and no
    /// `ALTER TABLE`, and `add_missing_columns` returns at once while another connection
    /// holds the write lock and this one's busy timeout is 0: it asks for no write lock.
    #[test]
    fn migrate_of_a_database_that_lacks_no_column_takes_no_write_lock_for_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flow.db");
        let conn = runkon_test_support::sql::file_shared(&path);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        p.migrate().unwrap();

        let (migrated, statements) = runkon_test_support::sql::traced(&conn, || p.migrate());
        migrated.unwrap();
        assert!(!statements.is_empty(), "the migration's SQL is traced");
        let locking: Vec<&String> = statements
            .iter()
            .filter(|s| {
                let s = s.trim_start().to_ascii_uppercase();
                s.starts_with("BEGIN") || s.contains("ALTER TABLE")
            })
            .collect();
        assert!(
            locking.is_empty(),
            "no transaction and no column add: {locking:?}"
        );

        let other = runkon_test_support::sql::file_conn(&path);
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let c = conn.lock().unwrap();
        c.busy_timeout(std::time::Duration::ZERO).unwrap();
        match c.execute_batch("BEGIN IMMEDIATE") {
            Err(rusqlite::Error::SqliteFailure(e, _)) => {
                assert_eq!(e.code, rusqlite::ErrorCode::DatabaseBusy, "{e}")
            }
            result => panic!("the other connection holds the write lock: {result:?}"),
        }
        for (table, columns) in [
            ("workflow_run_steps", &V4_STEP_COLUMNS[..]),
            ("workflow_run_steps", &V6_STEP_COLUMNS[..]),
            ("workflow_runs", &V10_RUN_COLUMNS[..]),
            ("workflow_run_steps", &V11_STEP_COLUMNS[..]),
            ("workflow_run_steps", &V12_STEP_COLUMNS[..]),
            ("workflow_run_steps", &V13_STEP_COLUMNS[..]),
        ] {
            add_missing_columns(&c, table, columns).unwrap();
        }
        assert!(c.is_autocommit());
        other.execute_batch("COMMIT").unwrap();
    }

    /// Inside a transaction the caller opened, the missing column is added in it: the
    /// connection stays in that transaction, and its rollback takes the column away.
    #[test]
    fn add_missing_columns_adds_them_in_the_transaction_the_caller_opened() {
        let conn = runkon_test_support::sql::memory_conn();
        conn.execute_batch(&v10_ddl()).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();

        add_missing_columns(&conn, "workflow_run_steps", &V11_STEP_COLUMNS).unwrap();

        assert!(
            !conn.is_autocommit(),
            "the caller's transaction is still open"
        );
        assert!(step_columns(&conn).contains(&"failure_cause".to_string()));
        conn.execute_batch("ROLLBACK").unwrap();
        assert!(!step_columns(&conn).contains(&"failure_cause".to_string()));
    }

    // --- Pause columns (#447) ---

    /// The canonical DDL as v9 left it, the schema of the last release (0.25.0-alpha):
    /// `workflow_runs` without the pause columns.
    fn v9_ddl() -> String {
        let v10 = "    generation                        INTEGER NOT NULL DEFAULT 0,\n    \
                   pause_requested_by                TEXT,\n    \
                   pause_reason                      TEXT,\n    \
                   pause_requested_at                TEXT\n);";
        let v9 = "    generation                        INTEGER NOT NULL DEFAULT 0\n);";
        assert!(
            CANONICAL_SCHEMA_DDL.contains(v10),
            "the DDL has the v10 columns"
        );
        CANONICAL_SCHEMA_DDL.replacen(v10, v9, 1)
    }

    fn run_columns(c: &rusqlite::Connection) -> Vec<String> {
        let mut stmt = c
            .prepare("SELECT name FROM pragma_table_info('workflow_runs') ORDER BY cid")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// A v9 database with a run (the last release's schema): migrating adds the three pause
    /// columns without rebuilding the table, keeps the run with no pause, and records v10;
    /// a second migrate changes nothing.
    #[test]
    fn migrate_from_v9_adds_the_pause_columns() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v9_ddl()).unwrap();
        conn.execute_batch(SCHEMA_HISTORY_DDL).unwrap();
        runkon_pool::create_wake_table(&conn).unwrap();
        for v in 1..=9 {
            record_version(&conn, v, "earlier").unwrap();
        }
        conn.execute_batch(
            "INSERT INTO workflow_runs (id, workflow_name, parent_run_id, status) \
             VALUES ('r1', 'wf', '', 'running');",
        )
        .unwrap();
        assert!(!run_columns(&conn).contains(&"pause_requested_by".to_string()));
        let runs_sql_before: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = 'workflow_runs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(runs_sql_before.contains("CHECK"));

        let conn = shared(conn);
        let p = SqliteWorkflowPersistence::open_checked(conn.clone()).unwrap();
        assert_eq!(p.schema_version().unwrap().stored, Some(9));
        p.migrate().unwrap();
        let columns = {
            let c = conn.lock().unwrap();
            let columns = run_columns(&c);
            for column in ["pause_requested_by", "pause_reason", "pause_requested_at"] {
                assert!(
                    columns.contains(&column.to_string()),
                    "{column}: {columns:?}"
                );
            }
            assert_eq!(history_versions(&c), all_versions());
            columns
        };
        let run = p.get_run("r1").unwrap().expect("the run is kept");
        assert_eq!(run.pause, None);
        assert_eq!(run.status, crate::status::WorkflowRunStatus::Running);

        // The migrated columns hold a request.
        let request = crate::types::PauseRequest {
            by: "ana".to_string(),
            reason: Some("upgrade".to_string()),
            requested_at: "2026-12-24T10:00:00+00:00".to_string(),
        };
        assert_eq!(
            p.request_pause("r1", &request).unwrap(),
            crate::traits::persistence::PauseWrite::Requested
        );
        assert_eq!(p.get_run("r1").unwrap().unwrap().pause, Some(request));

        p.migrate().unwrap();
        let c = conn.lock().unwrap();
        assert_eq!(run_columns(&c), columns);
        assert_eq!(history_versions(&c), all_versions());
    }

    /// A host-owned `workflow_runs` that already has the pause columns is left as it is.
    #[test]
    fn migrate_leaves_pause_columns_a_host_added() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(&v9_ddl()).unwrap();
        conn.execute_batch(
            "ALTER TABLE workflow_runs ADD COLUMN pause_requested_by TEXT; \
             ALTER TABLE workflow_runs ADD COLUMN pause_reason TEXT; \
             ALTER TABLE workflow_runs ADD COLUMN pause_requested_at TEXT;",
        )
        .unwrap();
        let before = run_columns(&conn);
        create_canonical_schema(&conn).unwrap();
        assert_eq!(run_columns(&conn), before);
        assert!(history_versions(&conn).contains(&10));
    }

    fn pool_wait(run_id: &str) -> crate::types::NewRunWait {
        crate::types::NewRunWait {
            run_id: run_id.to_string(),
            step_id: None,
            kind: crate::types::RunWaitKind::Pool,
            detail: "agents".to_string(),
            started_at: chrono::Utc::now(),
        }
    }

    /// A host database without `workflow_run_waits` (its own migrations mirror an older
    /// DDL) records no waits: the reads give nothing, opening a wait is an error, and
    /// status writes work as before.
    #[test]
    fn a_database_without_the_waits_table_records_no_waits() {
        let (p, run_id) = make_run_db();
        p.lock()
            .unwrap()
            .execute_batch("DROP TABLE workflow_run_waits")
            .unwrap();
        assert!(!p.records_waits());
        assert!(p
            .run_waits(std::slice::from_ref(&run_id))
            .unwrap()
            .is_empty());
        assert!(!p.close_run_wait("w", chrono::Utc::now()).unwrap());
        let err = p.open_run_wait(pool_wait(&run_id)).unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
        let write = p
            .update_run_status(
                &run_id,
                crate::status::WorkflowRunStatus::Failed,
                None,
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        assert_eq!(write, crate::traits::persistence::RunStatusWrite::Applied);
    }

    /// Deleting a run deletes its wait rows with it, with foreign keys on.
    #[test]
    fn deleting_a_run_deletes_its_wait_rows() {
        let (p, run_id) = make_run_db();
        p.open_run_wait(pool_wait(&run_id)).unwrap();
        assert_eq!(p.run_waits(std::slice::from_ref(&run_id)).unwrap().len(), 1);
        let c = p.lock().unwrap();
        c.pragma_update(None, "foreign_keys", true).unwrap();
        c.execute("DELETE FROM workflow_runs WHERE id = ?1", [&run_id])
            .unwrap();
        let left: i64 = c
            .query_row("SELECT COUNT(*) FROM workflow_run_waits", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0);
    }

    /// A wait for a run that doesn't exist is refused even with foreign keys off.
    #[test]
    fn a_wait_for_a_missing_run_is_refused_with_foreign_keys_off() {
        let (p, _) = make_run_db();
        p.lock()
            .unwrap()
            .execute_batch("PRAGMA foreign_keys = OFF")
            .unwrap();
        let err = p.open_run_wait(pool_wait("no-such-run")).unwrap_err();
        assert!(matches!(err, EngineError::Persistence(_)), "{err:?}");
    }

    /// A run with malformed `inputs` is a non-match of `RunFilter::input_equals`, not an
    /// error. (The matching itself is in the shared conformance cases.)
    #[test]
    fn list_runs_input_filter_skips_malformed_inputs() {
        use crate::traits::persistence::RunFilter;
        let (p, a) = make_run_db();
        p.set_run_inputs(&a, &HashMap::from([("repo".to_string(), "x".to_string())]));
        p.lock()
            .unwrap()
            .execute(
                "UPDATE workflow_runs SET inputs = '{oops' WHERE id = ?1",
                [&a],
            )
            .unwrap();
        let listed = p
            .list_runs(&RunFilter::new().input_equals("repo", "x"), None, 10)
            .unwrap();
        assert!(listed.is_empty());
    }

    /// More run ids than one query binds are read in chunks, still in order.
    #[test]
    fn run_waits_reads_more_ids_than_one_chunk() {
        let (p, root) = make_run_db();
        let mut ids = Vec::new();
        {
            let c = p.lock().unwrap();
            for i in 0..(USAGE_ID_CHUNK + 20) {
                let id = format!("run-{i:04}");
                c.execute(
                    "INSERT INTO workflow_runs (id, workflow_name, parent_workflow_run_id) \
                     VALUES (?1, 'wf', ?2)",
                    rusqlite::params![id, root],
                )
                .unwrap();
                ids.push(id);
            }
        }
        let start = chrono::Utc::now();
        for (i, id) in ids.iter().enumerate().rev() {
            let mut wait = pool_wait(id);
            wait.started_at = start + chrono::Duration::seconds(i as i64);
            p.open_run_wait(wait).unwrap();
        }
        let rows = p.run_waits(&ids).unwrap();
        assert_eq!(rows.len(), ids.len());
        let order: Vec<&str> = rows.iter().map(|r| r.run_id.as_str()).collect();
        let expected: Vec<&str> = ids.iter().map(String::as_str).collect();
        assert_eq!(order, expected);
    }

    /// A database with many runs and wait rows, for the query-plan tests. Returns the
    /// connection and the run ids.
    fn history_db() -> (rusqlite::Connection, Vec<String>) {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        create_canonical_schema(&conn).unwrap();
        // Several thousand runs, with no ANALYZE: hosts don't run it.
        let statuses = ["running", "completed", "failed", "cancelled", "stopped"];
        let tx = conn.transaction().unwrap();
        let mut ids: Vec<String> = Vec::new();
        for i in 0..5000usize {
            let id = ulid::Ulid::new().to_string();
            let parent = (i % 3 == 0).then(|| ids.last().cloned()).flatten();
            tx.execute(
                "INSERT INTO workflow_runs \
                 (id, workflow_name, parent_run_id, status, started_at, \
                  parent_workflow_run_id, dismissed) \
                 VALUES (?1, ?2, '', ?3, '2026-01-01T00:00:00Z', ?4, ?5)",
                rusqlite::params![
                    id,
                    format!("wf-{}", i % 40),
                    statuses[i % statuses.len()],
                    parent,
                    (i % 10 == 0) as i64,
                ],
            )
            .unwrap();
            for kind in ["pool", "stopped"] {
                tx.execute(
                    "INSERT INTO workflow_run_waits \
                     (id, run_id, kind, detail, started_at, ended_at) \
                     VALUES (?1, ?2, ?3, 'p', '2026-01-01T00:00:00Z', '2026-01-01T00:01:00Z')",
                    rusqlite::params![ulid::Ulid::new().to_string(), id, kind],
                )
                .unwrap();
            }
            ids.push(id);
        }
        tx.commit().unwrap();
        (conn, ids)
    }

    fn plan_lines(conn: &rusqlite::Connection, sql: &str, params: &[String]) -> Vec<String> {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        stmt.query_map(rusqlite::params_from_iter(params), |r| {
            r.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<String>>>()
        .unwrap()
        .into_iter()
        .map(|l| {
            l.replace("SCAN TABLE ", "SCAN ")
                .replace("SEARCH TABLE ", "SEARCH ")
        })
        .collect()
    }

    /// `run_waits` searches the `run_id` index: it never reads the whole table.
    #[test]
    fn run_waits_searches_the_run_index() {
        let (conn, ids) = history_db();
        let params: Vec<String> = ids[100..103].to_vec();
        let plan = plan_lines(
            &conn,
            &super::run_waits_sql().replace("{in}", &vec!["?"; params.len()].join(", ")),
            &params,
        );
        assert!(
            plan.iter()
                .any(|l| l.starts_with("SEARCH workflow_run_waits")
                    && l.contains("idx_workflow_run_waits_run")),
            "expected a search on idx_workflow_run_waits_run: {plan:?}"
        );
        assert!(
            !plan
                .iter()
                .any(|l| l.starts_with("SCAN workflow_run_waits")),
            "a full scan of workflow_run_waits: {plan:?}"
        );
    }

    /// The list a reader of run history pages through (the ended statuses of one
    /// workflow, dismissed runs included, roots only or not) reads by an index ordered by
    /// id: no full scan of `workflow_runs`, and no sort of every match.
    #[test]
    fn the_ended_runs_of_a_workflow_are_listed_by_index() {
        use crate::status::WorkflowRunStatus;
        use crate::traits::persistence::RunFilter;

        let (conn, ids) = history_db();
        let ended = RunFilter::new()
            .workflow_name("wf-7")
            .statuses([
                WorkflowRunStatus::Completed,
                WorkflowRunStatus::Failed,
                WorkflowRunStatus::Cancelled,
                WorkflowRunStatus::Stopped,
            ])
            .include_dismissed(true);
        for filter in [ended.clone(), ended.roots_only()] {
            for after in [None, Some(ids[2500].as_str())] {
                let plan = list_runs_plan(&conn, &filter, after);
                assert!(
                    !plan.iter().any(|(_, l)| is_full_scan(l)),
                    "{filter:?}, cursor {after:?}: {plan:?}"
                );
                assert!(
                    !sorts_all_matches(&plan),
                    "{filter:?}, cursor {after:?}: {plan:?}"
                );
                assert_reads_usage_by_index(&plan, &format!("{filter:?}, cursor {after:?}"));
            }
        }
    }
}
