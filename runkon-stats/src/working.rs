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

use std::collections::{BTreeMap, HashMap, HashSet};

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
use crate::run_set::PoolWait;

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
/// `opts.max_depth` levels down, each with the index of the root it hangs under. One
/// [`HistorySource::children_of`] call reads a whole level, for every root together. With
/// `limit`, more than `limit` runs found is [`StatsError::TooManyRuns`]; nothing is cut
/// short.
fn walk(
    src: &dyn HistorySource,
    roots: Vec<RunSummary>,
    opts: &StatsOptions,
    limit: Option<usize>,
) -> Result<Vec<(RunSummary, usize)>, StatsError> {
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
    let mut level: Vec<(String, usize)> = roots
        .iter()
        .enumerate()
        .map(|(i, r)| (r.id.clone(), i))
        .collect();
    let mut found: Vec<(RunSummary, usize)> = roots.into_iter().zip(0..).collect();
    let mut depth = 0;
    while !level.is_empty() && depth < opts.max_depth {
        let ids: Vec<String> = level.iter().map(|(id, _)| id.clone()).collect();
        let mut children = src.children_of(&ids)?;
        let mut next = Vec::new();
        for (parent, root) in level {
            for child in children.remove(&parent).unwrap_or_default() {
                if !seen.insert(child.id.clone()) {
                    continue;
                }
                next.push((child.id.clone(), root));
                found.push((child, root));
                if let Some(limit) = limit {
                    if found.len() > limit {
                        return Err(too_many(found.len(), limit));
                    }
                }
            }
        }
        level = next;
        depth += 1;
    }
    Ok(found)
}

/// The runs below `roots`, the roots included: see [`walk`].
pub(crate) fn collect_runs(
    src: &dyn HistorySource,
    roots: Vec<RunSummary>,
    opts: &StatsOptions,
    limit: Option<usize>,
) -> Result<Vec<RunSummary>, StatsError> {
    Ok(walk(src, roots, opts, limit)?
        .into_iter()
        .map(|(run, _)| run)
        .collect())
}

/// Read the rows and waits of `runs` (already collected): one `steps_of` call and one
/// `waits` call for them all.
pub(crate) fn load_facts(
    src: &dyn HistorySource,
    runs: Vec<RunSummary>,
) -> Result<Facts, StatsError> {
    let ids: Vec<String> = runs.iter().map(|r| r.id.clone()).collect();
    let mut by_run = src.steps_of(&ids)?;
    let steps = ids
        .iter()
        .map(|id| (id.clone(), by_run.remove(id).unwrap_or_default()))
        .collect();
    let waits = src.waits(&ids)?;
    Ok(Facts { runs, steps, waits })
}

/// The rows and waits of each of `roots` and its descendants, in the roots' order. All the
/// trees are read together: one `children_of` call for each level, then one `steps_of`
/// and one `waits` call.
pub(crate) fn load_forest(
    src: &dyn HistorySource,
    roots: Vec<RunSummary>,
    opts: &StatsOptions,
) -> Result<Vec<Facts>, StatsError> {
    let root_count = roots.len();
    let found = walk(src, roots, opts, None)?;
    let ids: Vec<String> = found.iter().map(|(run, _)| run.id.clone()).collect();
    let mut by_run = src.steps_of(&ids)?;
    let waits = src.waits(&ids)?;
    let mut owner: HashMap<String, usize> = HashMap::with_capacity(found.len());
    let mut forest: Vec<Facts> = (0..root_count).map(|_| Facts::default()).collect();
    for (run, root) in found {
        owner.insert(run.id.clone(), root);
        let rows = by_run.remove(&run.id).unwrap_or_default();
        forest[root].steps.insert(run.id.clone(), rows);
        forest[root].runs.push(run);
    }
    for wait in waits {
        if let Some(&root) = owner.get(&wait.run_id) {
            forest[root].waits.push(wait);
        }
    }
    Ok(forest)
}

/// The rows and waits of `root` and its descendants.
pub(crate) fn load_tree(
    src: &dyn HistorySource,
    root: RunSummary,
    opts: &StatsOptions,
) -> Result<Facts, StatsError> {
    Ok(load_forest(src, vec![root], opts)?
        .into_iter()
        .next()
        .unwrap_or_default())
}

/// When each run of `facts` ended, or `now` while it lasts.
fn run_ends(facts: &Facts, now: DateTime<Utc>) -> HashMap<&str, DateTime<Utc>> {
    facts
        .runs
        .iter()
        .map(|r| (r.id.as_str(), run_end(r, now)))
        .collect()
}

/// A wait's interval: an open wait ends when its run did, or at `now`.
fn wait_interval(
    wait: &WaitRecord,
    ends: &HashMap<&str, DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Interval {
    let end = wait
        .ended_at
        .unwrap_or_else(|| ends.get(wait.run_id.as_str()).copied().unwrap_or(now));
    Interval::new(wait.started_at, end)
}

/// The usage holds of every pool the runs waited on, read once for each pool.
#[derive(Debug, Default)]
pub(crate) struct Holds(HashMap<String, Vec<Interval>>);

impl Holds {
    /// Ask the source once for each pool that `facts` have a pool wait on, over the span
    /// from the first such wait's start to the last one's end. Nothing is read when the
    /// source doesn't record holds.
    pub(crate) fn read(
        src: &dyn HistorySource,
        facts: &[&Facts],
        now: DateTime<Utc>,
    ) -> Result<Self, StatsError> {
        if !src.records_usage_holds() {
            return Ok(Self::default());
        }
        let mut hulls: BTreeMap<&str, Interval> = BTreeMap::new();
        for f in facts {
            let ends = run_ends(f, now);
            for wait in f.waits.iter().filter(|w| w.kind == WaitKind::Pool) {
                let span = wait_interval(wait, &ends, now);
                if span.is_empty() {
                    continue;
                }
                hulls
                    .entry(wait.detail.as_str())
                    .and_modify(|hull| {
                        *hull = Interval::new(hull.start.min(span.start), hull.end.max(span.end));
                    })
                    .or_insert(span);
            }
        }
        let mut pools = HashMap::with_capacity(hulls.len());
        for (pool, hull) in hulls {
            let holds = src.usage_holds(&PoolKey::new(pool.to_string()), hull)?;
            pools.insert(pool.to_string(), interval::union(holds));
        }
        Ok(Self(pools))
    }

    /// The holds of `pool` within `span`.
    fn within(&self, pool: &str, span: Interval) -> Vec<Interval> {
        self.0
            .get(pool)
            .map(|holds| interval::clip_sorted(holds, span))
            .unwrap_or_default()
    }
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
    /// When a step of a working role worked, its own waits cut out: what `waits` leaves
    /// out.
    pub active: Vec<Interval>,
}

impl Timeline {
    /// Build the timeline of `facts` as of `now`, with the pools' usage `holds`.
    pub(crate) fn new(
        facts: &Facts,
        holds: &Holds,
        opts: &StatsOptions,
        now: DateTime<Utc>,
    ) -> Self {
        let run_ends = run_ends(facts, now);
        let end_of = |run_id: &str| run_ends.get(run_id).copied().unwrap_or(now);

        let running = interval::union(facts.runs.iter().filter_map(|r| run_span(r, now)));

        let mut raw: BTreeMap<WaitKind, Vec<Interval>> = BTreeMap::new();
        let mut row_waits: HashMap<&str, Vec<Interval>> = HashMap::new();
        for wait in &facts.waits {
            let span = wait_interval(wait, &run_ends, now);
            if span.is_empty() {
                continue;
            }
            raw.entry(wait.kind).or_default().push(span);
            if let Some(step_id) = wait.step_id.as_deref() {
                row_waits.entry(step_id).or_default().push(span);
            }
            if wait.kind == WaitKind::Pool {
                raw.entry(WaitKind::UsageHold)
                    .or_default()
                    .extend(holds.within(&wait.detail, span));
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
        Self {
            running,
            waits,
            all_waits: interval::union(all),
            active,
        }
    }

    /// The pool waits of `facts` by pool key. Each wait loses the time its pool was held
    /// for a usage limit; per pool, `longest_ms` is the longest of what is left, and `waits`
    /// is the union of what is left minus `active`. A pool gets an entry when one of its
    /// waits has time outside a usage hold, even if steps worked through all of it.
    pub(crate) fn pool_waits(
        &self,
        facts: &Facts,
        holds: &Holds,
        now: DateTime<Utc>,
    ) -> BTreeMap<String, PoolWait> {
        let ends = run_ends(facts, now);
        let mut pools: BTreeMap<&str, (Vec<Interval>, Duration)> = BTreeMap::new();
        for wait in facts.waits.iter().filter(|w| w.kind == WaitKind::Pool) {
            let span = wait_interval(wait, &ends, now);
            if span.is_empty() {
                continue;
            }
            let free = interval::subtract(&[span], &holds.within(&wait.detail, span));
            let length = interval::total(&free);
            if length <= Duration::zero() {
                continue;
            }
            let (pieces, longest) = pools
                .entry(wait.detail.as_str())
                .or_insert_with(|| (Vec::new(), Duration::zero()));
            pieces.extend(free);
            *longest = (*longest).max(length);
        }
        pools
            .into_iter()
            .map(|(pool, (pieces, longest))| {
                let waits = interval::subtract(&pieces, &self.active);
                let wait = PoolWait {
                    wait_ms: millis(interval::total(&waits)),
                    waits,
                    longest_ms: millis(longest),
                };
                (pool.to_string(), wait)
            })
            .collect()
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

/// The indices of `rows` grouped by step name, skipped rows left out, in the order the
/// steps first started (then by position).
fn group_indices(rows: &[WorkflowRunStep]) -> Vec<(String, Vec<usize>)> {
    let mut order: Vec<usize> = (0..rows.len())
        .filter(|&i| rows[i].status != WorkflowStepStatus::Skipped)
        .collect();
    order.sort_by(|&a, &b| {
        let (a, b) = (&rows[a], &rows[b]);
        (a.started_at.as_deref().and_then(parse_time), a.position)
            .cmp(&(b.started_at.as_deref().and_then(parse_time), b.position))
    });
    let mut groups: Vec<(String, Vec<usize>)> = Vec::new();
    let mut at: HashMap<&str, usize> = HashMap::new();
    for i in order {
        let name = rows[i].step_name.as_str();
        match at.get(name) {
            Some(&group) => groups[group].1.push(i),
            None => {
                at.insert(name, groups.len());
                groups.push((name.to_string(), vec![i]));
            }
        }
    }
    groups
}

/// A run's own step rows (not its children's) by step name, skipped rows left out, in the
/// order the steps first started.
pub(crate) fn step_groups<'a>(
    facts: &'a Facts,
    run_id: &str,
) -> Vec<(String, Vec<&'a WorkflowRunStep>)> {
    let Some(rows) = facts.steps.get(run_id) else {
        return Vec::new();
    };
    group_indices(rows)
        .into_iter()
        .map(|(name, indices)| (name, indices.into_iter().map(|i| &rows[i]).collect()))
        .collect()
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
    /// The run's own rows by step name, grouped once: indices into its rows.
    groups: Vec<(String, Vec<usize>)>,
    /// The position of each step name in `groups`.
    by_name: HashMap<String, usize>,
}

impl Sample {
    fn new(run: RunSummary, facts: Facts, timeline: Timeline) -> Self {
        let groups = facts
            .steps
            .get(&run.id)
            .map(|rows| group_indices(rows))
            .unwrap_or_default();
        let by_name = groups
            .iter()
            .enumerate()
            .map(|(i, (name, _))| (name.clone(), i))
            .collect();
        Self {
            run,
            facts,
            timeline,
            groups,
            by_name,
        }
    }

    /// The run's working time.
    pub(crate) fn working(&self) -> Duration {
        interval::total(&self.timeline.working())
    }

    /// The names of the run's steps, in the order they first started.
    pub(crate) fn step_names(&self) -> impl Iterator<Item = &str> {
        self.groups.iter().map(|(name, _)| name.as_str())
    }

    /// The run's own rows of the step `step_name`, when it has the step.
    pub(crate) fn rows(&self, step_name: &str) -> Option<Vec<&WorkflowRunStep>> {
        let group = *self.by_name.get(step_name)?;
        let rows = self.facts.steps.get(&self.run.id)?;
        Some(self.groups[group].1.iter().map(|&i| &rows[i]).collect())
    }

    /// The run's end.
    pub(crate) fn end(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        run_end(&self.run, now)
    }
}

/// A run asked about: its workflow, and its tree's facts and timeline as of `now`.
pub(crate) struct RunView {
    pub run_id: String,
    pub workflow: String,
    pub facts: Facts,
    pub timeline: Timeline,
}

impl RunView {
    /// Read run `run_id` and its descendants. An unknown run is
    /// [`StatsError::RunNotFound`].
    pub(crate) fn load(
        src: &dyn HistorySource,
        run_id: &str,
        opts: &StatsOptions,
        now: DateTime<Utc>,
    ) -> Result<Self, StatsError> {
        let run = src
            .run(run_id)?
            .ok_or_else(|| StatsError::RunNotFound(run_id.to_string()))?;
        let workflow = run.workflow_name.clone();
        let facts = load_tree(src, run, opts)?;
        let holds = Holds::read(src, &[&facts], now)?;
        let timeline = Timeline::new(&facts, &holds, opts, now);
        Ok(Self {
            run_id: run_id.to_string(),
            workflow,
            facts,
            timeline,
        })
    }

    /// The samples of the run's workflow, the run itself left out.
    pub(crate) fn others(
        &self,
        src: &dyn HistorySource,
        scope: Option<&Scope>,
        max_runs: usize,
        opts: &StatsOptions,
        now: DateTime<Utc>,
    ) -> Result<Vec<Sample>, StatsError> {
        samples(
            src,
            &self.workflow,
            scope,
            max_runs,
            Some(&self.run_id),
            opts,
            now,
        )
    }
}

/// The samples of a workflow: the eligible runs (completed, not dry runs) among its last
/// ended runs in the window, each with its tree loaded. `except` leaves one run out. The
/// trees are read together, not one at a time.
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
    let roots: Vec<RunSummary> = ended
        .runs
        .into_iter()
        .filter(|run| is_sample(run) && except != Some(run.id.as_str()))
        .collect();
    let forest = load_forest(src, roots.clone(), opts)?;
    let holds = Holds::read(src, &forest.iter().collect::<Vec<_>>(), now)?;
    Ok(roots
        .into_iter()
        .zip(forest)
        .map(|(run, facts)| {
            let timeline = Timeline::new(&facts, &holds, opts, now);
            Sample::new(run, facts, timeline)
        })
        .collect())
}
