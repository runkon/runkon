//! Whether a running run or its steps are slow.

use std::collections::HashMap;

use chrono::{DateTime, Duration, Utc};
use runkon_flow::constants::STEP_ROLE_SCRIPT;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::types::WorkflowRunStep;
use serde::{Deserialize, Serialize};

use crate::error::StatsError;
use crate::history::{HistorySource, Scope};
use crate::interval;
use crate::options::StatsOptions;
use crate::usual::{step_samples, Figure};
use crate::working::{is_gate, load_tree, millis, parse_time, samples, step_groups, Timeline};

/// Why a step is slow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SlowReason {
    /// Its working time is past its limit.
    PastLimit {
        worked_ms: i64,
        limit_ms: i64,
        /// Whether the limit comes from history (`max(p95 × margin, floor)`) rather than
        /// the default for too little history.
        from_history: bool,
    },
    /// It has shown no sign of progress since `since`, longer than
    /// [`StatsOptions::stall_after`].
    NoProgress { since: DateTime<Utc> },
}

/// A slow step of a running run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlowStep {
    pub step_name: String,
    /// The open row the reason is about: for a past limit, the step's newest open row.
    pub step_id: String,
    pub reason: SlowReason,
}

/// A run's working time against its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunPace {
    pub worked_ms: i64,
    pub limit_ms: i64,
    /// Whether the limit comes from history rather than the default.
    pub from_history: bool,
    /// `worked_ms > limit_ms`.
    pub past_limit: bool,
}

/// The limit for a figure: `max(p95 × margin, floor)`, or `default` without a figure.
fn limit(figure: Option<Figure>, opts: &StatsOptions, default: Duration) -> (i64, bool) {
    match figure {
        Some(f) => {
            let scaled = (f.p95_ms as f64 * opts.slow_margin).round();
            let scaled = if scaled.is_finite() && scaled < i64::MAX as f64 {
                scaled as i64
            } else {
                i64::MAX
            };
            (scaled.max(millis(opts.slow_floor)), true)
        }
        None => (millis(default), false),
    }
}

/// The steps of run `run_id` that are slow now: a step whose working time (over its
/// attempts and iterations so far) is past its limit, and a running step that has shown
/// no sign of progress for [`StatsOptions::stall_after`].
///
/// - **Limit:** `max(p95 × slow_margin, slow_floor)` of the step's working time in the
///   sample runs of the run's workflow (in `scope`, when given), or
///   [`StatsOptions::step_default_limit`] with too few samples. A gate has no limit.
/// - **No sign of progress:** a running script row whose `last_output_at` (or
///   `started_at`, when it printed nothing) is older than `stall_after`. Any other working
///   row is judged only when `last_activity` holds its step id: the host's own sign of
///   activity. A row that waits (a gate, a `waiting` row, a row with an open recorded
///   wait) is never judged.
pub fn slow_steps(
    src: &dyn HistorySource,
    run_id: &str,
    scope: Option<&Scope>,
    last_activity: &HashMap<String, DateTime<Utc>>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<Vec<SlowStep>, StatsError> {
    opts.validate()?;
    let run = src
        .run(run_id)?
        .ok_or_else(|| StatsError::RunNotFound(run_id.to_string()))?;
    let workflow = run.workflow_name.clone();
    let facts = load_tree(src, run, opts)?;
    let timeline = Timeline::new(src, &facts, opts, now)?;
    let groups = step_groups(&facts, run_id);
    let is_open = |row: &WorkflowRunStep| {
        row.ended_at.is_none()
            && matches!(
                row.status,
                WorkflowStepStatus::Running | WorkflowStepStatus::Waiting
            )
    };
    if !groups
        .iter()
        .any(|(_, rows)| rows.iter().any(|r| is_open(r)))
    {
        return Ok(vec![]);
    }
    let waiting_rows: Vec<&str> = facts
        .waits
        .iter()
        .filter(|w| w.ended_at.is_none())
        .filter_map(|w| w.step_id.as_deref())
        .collect();

    let samples = samples(
        src,
        &workflow,
        scope,
        opts.max_runs,
        Some(run_id),
        opts,
        now,
    )?;
    let records_waits = src.records_waits();
    let mut out = Vec::new();
    for (step_name, rows) in &groups {
        let open: Vec<_> = rows.iter().filter(|r| is_open(r)).collect();
        let Some(newest) = open.last() else {
            continue;
        };
        if !rows.iter().any(|r| is_gate(r)) {
            let worked = millis(timeline.step_working(rows, now));
            let figure =
                Figure::from_samples(step_samples(&samples, step_name, now), opts, records_waits);
            let (limit_ms, from_history) = limit(figure, opts, opts.step_default_limit);
            if worked > limit_ms {
                out.push(SlowStep {
                    step_name: step_name.clone(),
                    step_id: newest.id.clone(),
                    reason: SlowReason::PastLimit {
                        worked_ms: worked,
                        limit_ms,
                        from_history,
                    },
                });
            }
        }
        for row in open {
            if is_gate(row)
                || row.status != WorkflowStepStatus::Running
                || !opts.is_working_role(&row.role)
                || waiting_rows.contains(&row.id.as_str())
            {
                continue;
            }
            let last = if row.role == STEP_ROLE_SCRIPT {
                row.last_output_at
                    .as_deref()
                    .or(row.started_at.as_deref())
                    .and_then(parse_time)
            } else {
                last_activity.get(&row.id).copied()
            };
            let Some(since) = last else {
                continue;
            };
            if now - since > opts.stall_after {
                out.push(SlowStep {
                    step_name: step_name.clone(),
                    step_id: row.id.clone(),
                    reason: SlowReason::NoProgress { since },
                });
            }
        }
    }
    Ok(out)
}

/// Run `run_id`'s working time so far against its limit: `max(p95 × slow_margin,
/// slow_floor)` of the sample runs' working time (of its workflow, in `scope` when given),
/// or [`StatsOptions::run_default_limit`] with too few samples.
pub fn run_pace(
    src: &dyn HistorySource,
    run_id: &str,
    scope: Option<&Scope>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<RunPace, StatsError> {
    opts.validate()?;
    let run = src
        .run(run_id)?
        .ok_or_else(|| StatsError::RunNotFound(run_id.to_string()))?;
    let workflow = run.workflow_name.clone();
    let facts = load_tree(src, run, opts)?;
    let timeline = Timeline::new(src, &facts, opts, now)?;
    let worked_ms = millis(interval::total(&timeline.working()));
    let samples = samples(
        src,
        &workflow,
        scope,
        opts.max_runs,
        Some(run_id),
        opts,
        now,
    )?;
    let figure = Figure::from_samples(
        samples.iter().map(|s| millis(s.working())).collect(),
        opts,
        src.records_waits(),
    );
    let (limit_ms, from_history) = limit(figure, opts, opts.run_default_limit);
    Ok(RunPace {
        worked_ms,
        limit_ms,
        from_history,
        past_limit: worked_ms > limit_ms,
    })
}
