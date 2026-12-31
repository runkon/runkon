//! The working time of a set of runs that overlap.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Utc};
use runkon_flow::types::RunSummary;
use serde::{Deserialize, Serialize};

use crate::error::StatsError;
use crate::history::{HistorySource, WaitKind};
use crate::interval::{self, Interval};
use crate::options::StatsOptions;
use crate::working::{collect_runs, load_facts, millis, Holds, Timeline};

/// When a set of runs (and their child runs) was running, waiting and working. Runs
/// overlap, so each moment is counted once: these are unions, never sums. Every list of
/// intervals is sorted, with no two overlapping or touching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSetTimes {
    /// When any of the runs was running: the union of their spans (an unended run's span
    /// ends now).
    pub running: Vec<Interval>,
    pub running_ms: i64,
    /// Each kind's waits, counted once, minus the time any run's step worked: a wait in
    /// one run doesn't count while another works. Every pool's waits are together under
    /// `WaitKind::Pool`, their usage-hold time included; [`pool_waits`](Self::pool_waits)
    /// splits them by pool.
    pub waits: BTreeMap<WaitKind, Vec<Interval>>,
    pub wait_ms: BTreeMap<WaitKind, i64>,
    /// Running time minus every wait.
    pub working: Vec<Interval>,
    pub working_ms: i64,
    /// The stretches between the first start and the last end when none of the runs was
    /// running, for the host to label from its own data.
    pub idle: Vec<Interval>,
    pub idle_ms: i64,
    /// The kinds of wait the history doesn't record, so the figures can't hold them:
    /// `Pool` and `Stopped` when the source doesn't record waits, `UsageHold` when it
    /// doesn't know usage holds.
    pub unrecorded: Vec<WaitKind>,
    /// How many runs were read, roots and descendants.
    pub runs: usize,
    /// The pool waits by pool key. A pool nobody waited for has no entry, and the map is
    /// empty when the history doesn't record waits (`unrecorded` has `WaitKind::Pool` then).
    /// Different pools can be waited for at the same time, so these can add up to more
    /// than `wait_ms[&WaitKind::Pool]`; they leave out the time a pool was held for a usage
    /// limit, which `wait_ms[&WaitKind::Pool]` keeps, so they can also add up to less.
    #[serde(default)]
    pub pool_waits: BTreeMap<String, PoolWait>,
}

/// How long the runs waited for one pool.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolWait {
    /// When any of the runs waited for it, by the rules of `RunSetTimes::waits`: overlaps
    /// count once, not while a step of one of the runs worked, and without the time the
    /// pool was held for a usage limit.
    pub waits: Vec<Interval>,
    pub wait_ms: i64,
    /// The longest single wait of one run, less the time the pool was held for a usage
    /// limit. A step that worked beside it takes nothing off.
    pub longest_ms: i64,
}

/// When the runs `run_ids` and their descendants were running, waiting by kind, working
/// and idle, as intervals and totals. The host chooses the runs; their order doesn't
/// matter and a repeated id counts once.
///
/// **Bounded:** more than [`StatsOptions::max_set_roots`] ids, or more than
/// [`StatsOptions::max_set_runs`] runs once descendants (at most
/// [`StatsOptions::max_depth`] levels down) are added, is refused with
/// [`StatsError::TooManyRuns`] before anything else is read; the answer is never cut short.
/// An unknown id is [`StatsError::RunNotFound`].
pub fn run_set_times(
    src: &dyn HistorySource,
    run_ids: &[String],
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<RunSetTimes, StatsError> {
    let ids = bounded_roots(run_ids.iter(), |id| id.as_str(), opts)?;
    let wanted: Vec<String> = ids.into_iter().cloned().collect();
    let mut found = src.runs(&wanted)?;
    let mut roots = Vec::with_capacity(wanted.len());
    for id in wanted {
        roots.push(found.remove(&id).ok_or(StatsError::RunNotFound(id))?);
    }
    times_of_roots(src, roots, opts, now)
}

/// Check `opts`, drop the repeats of an id (the first copy is kept) and refuse more than
/// [`StatsOptions::max_set_roots`] roots, before anything is read.
fn bounded_roots<T>(
    roots: impl IntoIterator<Item = T>,
    id: impl Fn(&T) -> &str,
    opts: &StatsOptions,
) -> Result<Vec<T>, StatsError> {
    opts.validate()?;
    let mut seen = HashSet::new();
    let roots: Vec<T> = roots
        .into_iter()
        .filter(|root| seen.insert(id(root).to_string()))
        .collect();
    if roots.len() > opts.max_set_roots {
        return Err(StatsError::TooManyRuns {
            roots: roots.len(),
            runs: roots.len(),
            limit: opts.max_set_roots,
        });
    }
    Ok(roots)
}

/// [`run_set_times`] of runs the caller has already read, so they aren't read again: a
/// host that has just listed the runs passes their summaries, in any status. Their order
/// doesn't matter and a repeated id counts once (the first copy is kept). Their
/// descendants, steps and waits are read from `src` as `run_set_times` reads them, and the
/// answer is the same as `run_set_times` gives for their ids.
///
/// **Bounded** as `run_set_times`: more than [`StatsOptions::max_set_roots`] runs, or more
/// than [`StatsOptions::max_set_runs`] once descendants are added, is refused with
/// [`StatsError::TooManyRuns`].
pub fn run_set_times_of(
    src: &dyn HistorySource,
    roots: Vec<RunSummary>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<RunSetTimes, StatsError> {
    let roots = bounded_roots(roots, |run| run.id.as_str(), opts)?;
    times_of_roots(src, roots, opts, now)
}

/// The times of `roots`, already checked and deduplicated by [`bounded_roots`].
fn times_of_roots(
    src: &dyn HistorySource,
    roots: Vec<RunSummary>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<RunSetTimes, StatsError> {
    let runs = collect_runs(src, roots, opts, Some(opts.max_set_runs))?;
    let facts = load_facts(src, runs)?;
    let holds = Holds::read(src, &[&facts], now)?;
    let timeline = Timeline::new(&facts, &holds, opts, now);

    let working = timeline.working();
    let idle = match (timeline.running.first(), timeline.running.last()) {
        (Some(first), Some(last)) => {
            interval::subtract(&[Interval::new(first.start, last.end)], &timeline.running)
        }
        _ => vec![],
    };
    let mut unrecorded = Vec::new();
    if !src.records_waits() {
        unrecorded.extend([WaitKind::Pool, WaitKind::Stopped]);
    }
    if !src.records_usage_holds() {
        unrecorded.push(WaitKind::UsageHold);
    }
    let pool_waits = if src.records_waits() {
        timeline.pool_waits(&facts, &holds, now)
    } else {
        BTreeMap::new()
    };
    let wait_ms = timeline
        .waits
        .iter()
        .map(|(kind, spans)| (*kind, millis(interval::total(spans))))
        .collect();
    Ok(RunSetTimes {
        running_ms: millis(interval::total(&timeline.running)),
        running: timeline.running,
        wait_ms,
        waits: timeline.waits,
        working_ms: millis(interval::total(&working)),
        working,
        idle_ms: millis(interval::total(&idle)),
        idle,
        unrecorded,
        runs: facts.runs.len(),
        pool_waits,
    })
}
