//! What the answers read: the [`HistorySource`] trait and its types.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use runkon_flow::types::{RunSummary, WorkflowRunStep};
use runkon_pool::PoolKey;
use serde::{Deserialize, Serialize};

use crate::error::StatsError;
use crate::interval::Interval;
use crate::options::StatsOptions;

/// The runs a figure is drawn from: those whose input `input` was `value` (for example,
/// the runs of one project).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Scope {
    pub input: String,
    pub value: String,
}

impl Scope {
    pub fn new(input: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            input: input.into(),
            value: value.into(),
        }
    }

    /// Whether `run` is in the scope: its input `input` is `value`.
    pub fn matches(&self, run: &RunSummary) -> bool {
        run.inputs.get(&self.input) == Some(&self.value)
    }
}

/// Which ended runs to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryQuery {
    /// The workflow, by name.
    pub workflow: String,
    /// Only runs in this scope; `None` for every run of the workflow.
    pub scope: Option<Scope>,
    /// Only runs started at or after this time.
    pub since: DateTime<Utc>,
    /// The most runs returned.
    pub max_runs: usize,
    /// Only root runs, not runs a `call workflow` step started.
    pub roots_only: bool,
    /// The most runs scanned to find `max_runs`; reaching it sets
    /// [`EndedRuns::truncated`].
    pub scan_cap: usize,
}

impl HistoryQuery {
    /// The query the answers make: `max_runs` and `scan_cap` from `opts`, `since` = `now`
    /// minus `opts.window`, roots and child runs alike.
    pub fn new(
        workflow: impl Into<String>,
        scope: Option<Scope>,
        opts: &StatsOptions,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            workflow: workflow.into(),
            scope,
            since: now - opts.window,
            max_runs: opts.max_runs,
            roots_only: false,
            scan_cap: opts.scan_cap,
        }
    }
}

/// Ended runs, newest first.
#[derive(Debug, Clone, Default)]
pub struct EndedRuns {
    pub runs: Vec<RunSummary>,
    /// The read stopped at [`HistoryQuery::scan_cap`] before finding `max_runs` runs or
    /// reaching `since`: there may be more matching runs in the window.
    pub truncated: bool,
}

/// What a run waited on. Ordered so it can key a `BTreeMap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaitKind {
    /// A gate a person answers.
    PersonGate,
    /// An outside source: a gate a resolver decides on its own (checks, a quality gate),
    /// or an external pool.
    External,
    /// A place in a pool.
    Pool,
    /// The part of a pool wait while the pool was held for a usage limit.
    UsageHold,
    /// A failed or stopped run, until it was resumed.
    Stopped,
}

/// One recorded wait. An open wait (`ended_at` is `None`) lasts until now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitRecord {
    pub run_id: String,
    /// The step row that waited, when the wait belongs to one.
    pub step_id: Option<String>,
    pub kind: WaitKind,
    /// The pool key for a pool wait, the status the run ended with for a stopped gap.
    pub detail: String,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

impl WaitRecord {
    /// The wait's interval; an open wait ends at `now`.
    pub fn span(&self, now: DateTime<Utc>) -> Interval {
        Interval::new(self.started_at, self.ended_at.unwrap_or(now))
    }
}

/// Where the answers read run history from. [`FlowHistory`](crate::FlowHistory) reads a
/// runkon-flow store; a host with tables of its own implements this itself.
///
/// Every method is a read. A source never returns more than it's asked for: the answers
/// bound their reads by [`StatsOptions`].
pub trait HistorySource: Send + Sync {
    /// Ended runs (completed, failed, cancelled, stopped) of `q.workflow`, newest first,
    /// dismissed ones included, at most `q.max_runs` of them, none started before
    /// `q.since`.
    fn ended_runs(&self, q: &HistoryQuery) -> Result<EndedRuns, StatsError>;
    /// One run, in any status; `None` when there is no such run.
    fn run(&self, run_id: &str) -> Result<Option<RunSummary>, StatsError>;
    /// These runs, in any status, by id; an id with no run has no entry. A source that can
    /// read several runs at once overrides this; the default calls [`run`](Self::run) for
    /// each id.
    fn runs(&self, run_ids: &[String]) -> Result<HashMap<String, RunSummary>, StatsError> {
        let mut out = HashMap::with_capacity(run_ids.len());
        for id in run_ids {
            if let Some(run) = self.run(id)? {
                out.insert(id.clone(), run);
            }
        }
        Ok(out)
    }
    /// Every step row of a run, every attempt and iteration.
    fn steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, StatsError>;
    /// The runs a run started directly (not their children), dismissed ones included.
    fn children(&self, run_id: &str) -> Result<Vec<RunSummary>, StatsError>;
    /// The runs each of these runs started directly (not their children), dismissed ones
    /// included, by the parent's id. A source that can read several runs' children at once
    /// overrides this; the default calls [`children`](Self::children) for each id. The
    /// answers read a tree one level at a time through it.
    fn children_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<RunSummary>>, StatsError> {
        let mut out = HashMap::with_capacity(run_ids.len());
        for id in run_ids {
            out.insert(id.clone(), self.children(id)?);
        }
        Ok(out)
    }
    /// Every step row of each of these runs, by run id; a run with none has an empty list
    /// (or no entry). A source that can read several runs' rows at once overrides this;
    /// the default calls [`steps`](Self::steps) for each id.
    fn steps_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<WorkflowRunStep>>, StatsError> {
        let mut out = HashMap::with_capacity(run_ids.len());
        for id in run_ids {
            out.insert(id.clone(), self.steps(id)?);
        }
        Ok(out)
    }
    /// The recorded waits of these runs (not of their children), by start. The default
    /// records none.
    fn waits(&self, run_ids: &[String]) -> Result<Vec<WaitRecord>, StatsError> {
        let _ = run_ids;
        Ok(vec![])
    }
    /// Whether [`waits`](Self::waits) holds pool waits and stopped gaps. When it doesn't,
    /// working times may hold waits, and every figure's trust is one level lower.
    fn records_waits(&self) -> bool {
        false
    }
    /// The cost in US dollars of each run, its descendants included. A run with no cost
    /// recorded is left out, never given 0.
    fn costs(&self, run_ids: &[String]) -> Result<HashMap<String, f64>, StatsError>;
    /// The stretches within `span` when `pool` was held for a usage limit. The default
    /// records none. The answers ask once for each pool, over the span from the first
    /// pool wait's start to the last one's end among the runs they read, and cut the
    /// result down to each wait.
    fn usage_holds(&self, pool: &PoolKey, span: Interval) -> Result<Vec<Interval>, StatsError> {
        let _ = (pool, span);
        Ok(vec![])
    }
    /// Whether [`usage_holds`](Self::usage_holds) knows the holds. Default `false`.
    fn records_usage_holds(&self) -> bool {
        false
    }
}
