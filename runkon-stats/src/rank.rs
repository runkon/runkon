//! How a run ranks among the recent runs of its workflow.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::StatsError;
use crate::history::{HistorySource, Scope};
use crate::interval;
use crate::numeric::rank_percent;
use crate::options::StatsOptions;
use crate::working::{load_tree, millis, samples, Timeline};

/// Where a run lies among the recent runs of its workflow, as a percent from 0 (less than
/// every other) to 100 (more than every other). Working time and cost are ranked apart.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RunRank {
    /// The run's working time.
    pub worked_ms: i64,
    /// Its rank by working time; `None` with fewer than [`StatsOptions::min_samples`]
    /// others.
    pub time_percent: Option<u8>,
    /// The run's cost in US dollars, its descendants included, when one is recorded.
    pub cost_usd: Option<f64>,
    /// Its rank by cost; `None` when the run has no cost, or fewer than
    /// [`StatsOptions::min_samples`] of the others have one.
    pub cost_percent: Option<u8>,
    /// How many other runs it was ranked among by time.
    pub compared: usize,
    /// How many of them had a cost.
    pub compared_cost: usize,
}

/// How run `run_id` ranks among the eligible runs (completed, not dry runs) of its
/// workflow, in `scope` when given, among the last [`StatsOptions::rank_runs`] ended runs
/// in the window, the run itself not counted.
///
/// `rank = round_half_up(100 · (below + 0.5 · equal) / n)`: ties take the mid-rank.
/// A running run is ranked by its working time so far.
pub fn rank_run(
    src: &dyn HistorySource,
    run_id: &str,
    scope: Option<&Scope>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<RunRank, StatsError> {
    opts.validate()?;
    let run = src
        .run(run_id)?
        .ok_or_else(|| StatsError::RunNotFound(run_id.to_string()))?;
    let workflow = run.workflow_name.clone();
    let facts = load_tree(src, run, opts)?;
    let worked_ms = millis(interval::total(
        &Timeline::new(src, &facts, opts, now)?.working(),
    ));

    let mut others = samples(
        src,
        &workflow,
        scope,
        opts.rank_runs.saturating_add(1),
        Some(run_id),
        opts,
        now,
    )?;
    others.truncate(opts.rank_runs);
    let compared = others.len();
    let other_ms: Vec<i64> = others.iter().map(|s| millis(s.working())).collect();
    let time_percent = if compared >= opts.min_samples {
        rank_percent(&worked_ms, &other_ms)
    } else {
        None
    };

    let mut ids: Vec<String> = others.iter().map(|s| s.run.id.clone()).collect();
    ids.push(run_id.to_string());
    let costs = src.costs(&ids)?;
    let cost_usd = costs.get(run_id).copied();
    let other_costs: Vec<f64> = others
        .iter()
        .filter_map(|s| costs.get(&s.run.id).copied())
        .collect();
    let compared_cost = other_costs.len();
    let cost_percent = match cost_usd {
        Some(cost) if compared_cost >= opts.min_samples => rank_percent(&cost, &other_costs),
        _ => None,
    };
    Ok(RunRank {
        worked_ms,
        time_percent,
        cost_usd,
        cost_percent,
        compared,
        compared_cost,
    })
}
