//! The timeline of a run tree, which every answer is built from: when its steps worked,
//! what it waited on, and its working time.
//!
//! - **Active** is the union of the step rows of working roles (every role but those in
//!   [`StatsOptions::non_working_roles`]), over every attempt, across the run and its
//!   descendants, skipped rows left out. A row's own recorded waits (those with its step
//!   id) are cut out of it. Gate rows are never active.
//! - **Waits by kind** is the union of that kind's intervals minus Active, so a wait in one
//!   parallel branch doesn't count while a sibling works. A gate row is a
//!   [`WaitKind::PersonGate`] when a person answers it, else [`WaitKind::External`];
//!   recorded waits give `Pool`, `External` and `Stopped`; a pool wait ∩ the pool's usage
//!   holds is a `UsageHold`.
//! - **Working** is the running time minus the union of all waits, so each moment counts
//!   once even when kinds overlap.
//!
//! An open row or wait ends when its run ended, or at `now` while the run lasts.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use chrono::{DateTime, Duration, Utc};
use runkon_flow::constants::STEP_ROLE_GATE;
use runkon_flow::dsl::GateKind;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::types::{RunSummary, WorkflowRun, WorkflowRunStep};
use runkon_pool::PoolKey;

use crate::error::StatsError;
use crate::history::{HistoryQuery, HistorySource, Scope, WaitKind, WaitRecord};
use crate::interval::{self, Interval};
use crate::options::StatsOptions;

/// Parse a stored time.
pub(crate) fn parse_time(value: &str) -> Option<DateTime<Utc>> {
    WorkflowRun::parse_stored_time(value)
}

/// Whether a run is a sample: completed, and not a dry run.
pub(crate) fn is_sample(run: &RunSummary) -> bool {
    run.status == WorkflowRunStatus::Completed && !run.dry_run
}

/// Whether a step row is a gate: it has a gate type, or the gate role.
pub(crate) fn is_gate(row: &WorkflowRunStep) -> bool {
    row.gate_type.is_some() || row.role == STEP_ROLE_GATE
}

/// The milliseconds of a duration, never negative.
pub(crate) fn millis(d: Duration) -> i64 {
    d.num_milliseconds().max(0)
}

/// A run tree's rows and recorded waits, as read from a [`HistorySource`].
#[derive(Debug, Default)]
pub(crate) struct Facts {
    /// The runs, each root before its descendants, breadth first.
    pub runs: Vec<RunSummary>,
    /// Each run's step rows, by run id.
    pub steps: HashMap<String, Vec<WorkflowRunStep>>,
    /// The recorded waits of every run.
    pub waits: Vec<WaitRecord>,
}

/// The runs below `roots`, the roots included, breadth first and at most
/// `opts.max_depth` levels down. With `limit`, more than `limit` runs found is
/// [`StatsError::TooManyRuns`]; nothing is cut short.
pub(crate) fn collect_runs(
    src: &dyn HistorySource,
    roots: Vec<RunSummary>,
    opts: &StatsOptions,
    limit: Option<usize>,
) -> Result<Vec<RunSummary>, StatsError> {
    let root_count = roots.len();
    let too_many = |runs: usize, limit: usize| StatsError::TooManyRuns {
        roots: root_count,
        runs,
        limit,
    };
    if let Some(limit) = limit {
        if root_count > limit {
            return Err(too_many(root_count, limit));
        }
    }
    let mut seen: HashSet<String> = roots.iter().map(|r| r.id.clone()).collect();
    let mut queue: VecDeque<(String, usize)> = roots.iter().map(|r| (r.id.clone(), 0)).collect();
    let mut runs = roots;
    while let Some((id, depth)) = queue.pop_front() {
        if depth >= opts.max_depth {
            continue;
        }
        for child in src.children(&id)? {
            if !seen.insert(child.id.clone()) {
                continue;
            }
            queue.push_back((child.id.clone(), depth + 1));
            runs.push(child);
            if let Some(limit) = limit {
                if runs.len() > limit {
                    return Err(too_many(runs.len(), limit));
                }
            }
        }
    }
    Ok(runs)
}

/// Read the rows and waits of `runs` (already collected): one `steps` call per run and
/// one `waits` call for them all.
pub(crate) fn load_facts(
    src: &dyn HistorySource,
    runs: Vec<RunSummary>,
) -> Result<Facts, StatsError> {
    let mut steps = HashMap::with_capacity(runs.len());
    for run in &runs {
        steps.insert(run.id.clone(), src.steps(&run.id)?);
    }
    let ids: Vec<String> = runs.iter().map(|r| r.id.clone()).collect();
    let waits = src.waits(&ids)?;
    Ok(Facts { runs, steps, waits })
}

/// The rows and waits of `root` and its descendants.
pub(crate) fn load_tree(
    src: &dyn HistorySource,
    root: RunSummary,
    opts: &StatsOptions,
) -> Result<Facts, StatsError> {
    let runs = collect_runs(src, vec![root], opts, None)?;
    load_facts(src, runs)
}

/// The working time and waits of a set of runs, computed from their [`Facts`].
#[derive(Debug, Clone)]
pub(crate) struct Timeline {
    /// The union of every run's span.
    pub running: Vec<Interval>,
    /// Each kind's union, minus `active`.
    pub waits: BTreeMap<WaitKind, Vec<Interval>>,
    /// The union of every kind in `waits`.
    pub all_waits: Vec<Interval>,
}

impl Timeline {
    /// Build the timeline of `facts` as of `now`.
    pub(crate) fn new(
        src: &dyn HistorySource,
        facts: &Facts,
        opts: &StatsOptions,
        now: DateTime<Utc>,
    ) -> Result<Self, StatsError> {
        let run_ends: HashMap<&str, DateTime<Utc>> = facts
            .runs
            .iter()
            .map(|r| (r.id.as_str(), run_end(r, now)))
            .collect();
        let end_of = |run_id: &str| run_ends.get(run_id).copied().unwrap_or(now);

        let running = interval::union(facts.runs.iter().filter_map(|r| run_span(r, now)));

        let mut raw: BTreeMap<WaitKind, Vec<Interval>> = BTreeMap::new();
        let mut row_waits: HashMap<&str, Vec<Interval>> = HashMap::new();
        for wait in &facts.waits {
            let end = wait.ended_at.unwrap_or_else(|| end_of(&wait.run_id));
            let span = Interval::new(wait.started_at, end);
            if span.is_empty() {
                continue;
            }
            raw.entry(wait.kind).or_default().push(span);
            if let Some(step_id) = wait.step_id.as_deref() {
                row_waits.entry(step_id).or_default().push(span);
            }
            if wait.kind == WaitKind::Pool && src.records_usage_holds() {
                let holds = src.usage_holds(&PoolKey::new(wait.detail.clone()), span)?;
                raw.entry(WaitKind::UsageHold)
                    .or_default()
                    .extend(interval::clip(&holds, span));
            }
        }

        let mut active = Vec::new();
        for (run_id, rows) in &facts.steps {
            let end = end_of(run_id);
            for row in rows {
                if row.status == WorkflowStepStatus::Skipped {
                    continue;
                }
                let Some(span) = row_span(row, end) else {
                    continue;
                };
                if is_gate(row) {
                    let person = row
                        .gate_type
                        .as_deref()
                        .is_none_or(|t| GateKind::parse(t).waits_on_person());
                    let kind = if person {
                        WaitKind::PersonGate
                    } else {
                        WaitKind::External
                    };
                    raw.entry(kind).or_default().push(span);
                } else if opts.is_working_role(&row.role) {
                    match row_waits.get(row.id.as_str()) {
                        Some(own) => active.extend(interval::subtract(&[span], own)),
                        None => active.push(span),
                    }
                }
            }
        }
        let active = interval::union(active);

        let mut waits = BTreeMap::new();
        let mut all = Vec::new();
        for (kind, spans) in raw {
            let net = interval::subtract(&spans, &active);
            if net.is_empty() {
                continue;
            }
            all.extend(net.iter().copied());
            waits.insert(kind, net);
        }
        Ok(Self {
            running,
            waits,
            all_waits: interval::union(all),
        })
    }

    /// The working intervals: running time minus every wait.
    pub(crate) fn working(&self) -> Vec<Interval> {
        interval::subtract(&self.running, &self.all_waits)
    }

    /// The working time within `span`.
    pub(crate) fn working_within(&self, span: Interval) -> Duration {
        interval::total(&interval::subtract(
            &interval::clip(&self.running, span),
            &self.all_waits,
        ))
    }

    /// The working time of a group of rows of one step: per iteration, the union of its
    /// rows (every attempt) minus every wait, summed over the iterations. A gate's rows
    /// have none.
    pub(crate) fn step_working(&self, rows: &[&WorkflowRunStep], end: DateTime<Utc>) -> Duration {
        let mut by_iteration: BTreeMap<i64, Vec<Interval>> = BTreeMap::new();
        for row in rows {
            if is_gate(row) || row.status == WorkflowStepStatus::Skipped {
                continue;
            }
            if let Some(span) = row_span(row, end) {
                by_iteration.entry(row.iteration).or_default().push(span);
            }
        }
        by_iteration.values().fold(Duration::zero(), |sum, spans| {
            sum + interval::total(&interval::subtract(spans, &self.all_waits))
        })
    }
}

/// When a run ended, or `now` while it lasts.
pub(crate) fn run_end(run: &RunSummary, now: DateTime<Utc>) -> DateTime<Utc> {
    run.ended_at.as_deref().and_then(parse_time).unwrap_or(now)
}

/// A run's span: its start until it ended, or until `now`. `None` when its start can't be
/// read.
pub(crate) fn run_span(run: &RunSummary, now: DateTime<Utc>) -> Option<Interval> {
    let start = parse_time(&run.started_at)?;
    Some(Interval::new(start, run_end(run, now)))
}

/// A row's span: its start until it ended, or until `end` (its run's end) while open.
/// `None` for a row that never started.
pub(crate) fn row_span(row: &WorkflowRunStep, end: DateTime<Utc>) -> Option<Interval> {
    let start = parse_time(row.started_at.as_deref()?)?;
    let row_end = row.ended_at.as_deref().and_then(parse_time).unwrap_or(end);
    Some(Interval::new(start, row_end))
}

/// A run's own step rows (not its children's) by step name, skipped rows left out, in the
/// order the steps first started.
pub(crate) fn step_groups<'a>(
    facts: &'a Facts,
    run_id: &str,
) -> Vec<(String, Vec<&'a WorkflowRunStep>)> {
    let mut groups: Vec<(String, Vec<&WorkflowRunStep>)> = Vec::new();
    let Some(rows) = facts.steps.get(run_id) else {
        return groups;
    };
    let mut rows: Vec<&WorkflowRunStep> = rows
        .iter()
        .filter(|r| r.status != WorkflowStepStatus::Skipped)
        .collect();
    rows.sort_by(|a, b| {
        (a.started_at.as_deref().and_then(parse_time), a.position)
            .cmp(&(b.started_at.as_deref().and_then(parse_time), b.position))
    });
    for row in rows {
        match groups.iter_mut().find(|(name, _)| *name == row.step_name) {
            Some((_, group)) => group.push(row),
            None => groups.push((row.step_name.clone(), vec![row])),
        }
    }
    groups
}

/// The first start of any row of `step_name` in a run.
pub(crate) fn first_start(rows: &[&WorkflowRunStep]) -> Option<DateTime<Utc>> {
    rows.iter()
        .filter_map(|r| r.started_at.as_deref().and_then(parse_time))
        .min()
}

/// One sample run of a workflow, with its tree's facts and timeline.
pub(crate) struct Sample {
    pub run: RunSummary,
    pub facts: Facts,
    pub timeline: Timeline,
}

impl Sample {
    /// The run's working time.
    pub(crate) fn working(&self) -> Duration {
        interval::total(&self.timeline.working())
    }

    /// The run's own rows by step name.
    pub(crate) fn groups(&self) -> Vec<(String, Vec<&WorkflowRunStep>)> {
        step_groups(&self.facts, &self.run.id)
    }

    /// The run's end.
    pub(crate) fn end(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        run_end(&self.run, now)
    }
}

/// The samples of a workflow: the eligible runs (completed, not dry runs) among its last
/// ended runs in the window, each with its tree loaded. `except` leaves one run out.
pub(crate) fn samples(
    src: &dyn HistorySource,
    workflow: &str,
    scope: Option<&Scope>,
    max_runs: usize,
    except: Option<&str>,
    opts: &StatsOptions,
    now: DateTime<Utc>,
) -> Result<Vec<Sample>, StatsError> {
    let mut query = HistoryQuery::new(workflow, scope.cloned(), opts, now);
    query.max_runs = max_runs;
    let ended = src.ended_runs(&query)?;
    if ended.truncated {
        tracing::debug!(
            workflow,
            "runkon-stats: history read stopped at the scan cap"
        );
    }
    let mut out = Vec::new();
    for run in ended.runs {
        if !is_sample(&run) || except == Some(run.id.as_str()) {
            continue;
        }
        let facts = load_tree(src, run.clone(), opts)?;
        let timeline = Timeline::new(src, &facts, opts, now)?;
        out.push(Sample {
            run,
            facts,
            timeline,
        });
    }
    Ok(out)
}
