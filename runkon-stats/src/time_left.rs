//! How much working time a run likely has left.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::error::StatsError;
use crate::history::{HistorySource, Scope};
use crate::interval::Interval;
use crate::options::StatsOptions;
use crate::usual::UsualTime;
use crate::working::{first_start, load_tree, millis, samples, step_groups, Timeline};

/// Which figure [`TimeLeft::left_ms`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeLeftSource {
    /// History's median.
    History,
    /// The host's estimate, given when history is too short.
    HostEstimate,
    /// Neither: not enough history and no estimate.
    Unknown,
}

/// How much working time a run likely has left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeLeft {
    /// The figure from history: over the sample runs that reached the current step, the
    /// working time from that step's first start to the run's end, minus `spent_ms`
    /// (floored at 0). Its median is the estimate, p25–p75 the range.
    pub history: UsualTime,
    /// The host's own estimate, as given, returned next to the history figure.
    pub host_estimate_ms: Option<i64>,
    /// The working time since the current step first started in this run.
    pub spent_ms: i64,
    /// The estimate used: history's median when there is one, else the host's estimate.
    pub left_ms: Option<i64>,
    /// Where `left_ms` comes from.
    pub source: TimeLeftSource,
}

/// How much working time run `run_id` likely has left, now that it is at `current_step`.
///
/// The samples are the completed, non-dry runs of the run's workflow (in `scope`, when
/// given) in the window that reached `current_step`, the run itself not counted. For each,
/// the working time from the step's first start to the run's end. The working time the run
/// has spent since the step first started is subtracted from each, floored at 0. With too
/// few samples, `host_estimate` is used when given.
pub fn time_left(
    src: &dyn HistorySource,
    run_id: &str,
    scope: Option<&Scope>,
    current_step: &str,
    host_estimate: Option<Duration>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<TimeLeft, StatsError> {
    opts.validate()?;
    let run = src
        .run(run_id)?
        .ok_or_else(|| StatsError::RunNotFound(run_id.to_string()))?;
    let workflow = run.workflow_name.clone();
    let facts = load_tree(src, run, opts)?;
    let timeline = Timeline::new(src, &facts, opts, now)?;
    let spent = step_groups(&facts, run_id)
        .iter()
        .find(|(name, _)| name == current_step)
        .and_then(|(_, rows)| first_start(rows))
        .map(|start| timeline.working_within(Interval::new(start, now)))
        .unwrap_or_else(Duration::zero);
    let spent_ms = millis(spent);

    let samples = samples(
        src,
        &workflow,
        scope,
        opts.max_runs,
        Some(run_id),
        opts,
        now,
    )?;
    let left: Vec<i64> = samples
        .iter()
        .filter_map(|s| {
            let groups = s.groups();
            let (_, rows) = groups.iter().find(|(name, _)| name == current_step)?;
            let start = first_start(rows)?;
            let rest = millis(s.timeline.working_within(Interval::new(start, s.end(now))));
            Some((rest - spent_ms).max(0))
        })
        .collect();
    let history = UsualTime::from_samples(left, opts, src.records_waits());
    let host_estimate_ms = host_estimate.map(millis);
    let (left_ms, source) = match (history.figure(), host_estimate_ms) {
        (Some(figure), _) => (Some(figure.median_ms), TimeLeftSource::History),
        (None, Some(estimate)) => (Some(estimate), TimeLeftSource::HostEstimate),
        (None, None) => (None, TimeLeftSource::Unknown),
    };
    Ok(TimeLeft {
        history,
        host_estimate_ms,
        spent_ms,
        left_ms,
        source,
    })
}
