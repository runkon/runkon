//! [`FlowHistory`]: the [`HistorySource`] over a runkon-flow store.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::{RunFilter, WorkflowPersistence, LIST_RUNS_LIMIT};
use runkon_flow::types::{RunSummary, RunWaitKind, RunWaitRow, WorkflowRun, WorkflowRunStep};
use runkon_pool::PoolKey;

use crate::error::StatsError;
use crate::history::{EndedRuns, HistoryQuery, HistorySource, WaitKind, WaitRecord};
use crate::interval::Interval;

/// How a host tells [`FlowHistory`] when a pool was held for a usage limit: the stretches
/// within the interval when the pool was held. See [`FlowHistory::with_usage_holds`].
pub type UsageHolds =
    Arc<dyn Fn(&PoolKey, Interval) -> Result<Vec<Interval>, StatsError> + Send + Sync>;

/// The statuses of an ended run.
const ENDED: [WorkflowRunStatus; 4] = [
    WorkflowRunStatus::Completed,
    WorkflowRunStatus::Failed,
    WorkflowRunStatus::Cancelled,
    WorkflowRunStatus::Stopped,
];

/// The [`HistorySource`] over any runkon-flow store, the SQLite and in-memory ones
/// included. It reads only through the store traits ([`list_runs`], `get_steps`,
/// `run_waits`, `child_runs`, `get_runs`, `get_steps_many` and `run_usage_many`), never through SQL.
///
/// - **Ended runs** are read a page of [`list_runs`] at a time, newest first. The store
///   matches the window and the scope ([`RunFilter::created_since`] and
///   [`RunFilter::input_equals`]), so it reads only runs created since `since` and a page
///   holds only runs in scope. The read stops at the first of: `max_runs` runs kept, the
///   end of the window, or `scan_cap` in-scope runs read, which marks the result
///   truncated. The scope reads no index, so a rare scope still reads the runs of the
///   window between its matches, but never one from before it. A run started before
///   `since` is left out too.
/// - **Waits** are the store's `workflow_run_waits` rows; trust is lower when the store
///   doesn't record them.
/// - **Costs** are each run's summed usage, its descendants included; a run with no cost
///   is left out.
/// - **Usage holds** come from the hook set with
///   [`with_usage_holds`](Self::with_usage_holds); without one there are none, and they
///   are reported as not recorded.
///
/// [`list_runs`]: runkon_flow::traits::persistence::RunStore::list_runs
#[derive(Clone)]
pub struct FlowHistory {
    store: Arc<dyn WorkflowPersistence>,
    usage_holds: Option<UsageHolds>,
}

impl fmt::Debug for FlowHistory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowHistory")
            .field("usage_holds", &self.usage_holds.is_some())
            .finish_non_exhaustive()
    }
}

impl FlowHistory {
    pub fn new(store: Arc<dyn WorkflowPersistence>) -> Self {
        Self {
            store,
            usage_holds: None,
        }
    }

    /// Read usage holds through `holds`: given a pool and an interval, the stretches of it
    /// when the pool was held. A host running runkon-queue's runner answers from
    /// `RunnerStore::hold_log` (see the crate README).
    pub fn with_usage_holds(mut self, holds: UsageHolds) -> Self {
        self.usage_holds = Some(holds);
        self
    }
}

/// The creation time of a run id, in milliseconds since the epoch; `None` when the id
/// isn't a ULID.
fn id_millis(id: &str) -> Option<i64> {
    let ulid = ulid::Ulid::from_string(&id.to_ascii_uppercase()).ok()?;
    i64::try_from(ulid.timestamp_ms()).ok()
}

/// A wait row as a [`WaitRecord`]; `None` (with a warning) for a row whose times can't be
/// read or whose kind this crate doesn't know.
fn wait_record(row: RunWaitRow) -> Option<WaitRecord> {
    let kind = match row.kind {
        RunWaitKind::Pool => WaitKind::Pool,
        RunWaitKind::External => WaitKind::External,
        RunWaitKind::Stopped => WaitKind::Stopped,
        #[allow(unreachable_patterns)]
        other => {
            tracing::warn!(wait = %row.id, kind = %other, "runkon-stats: unknown wait kind");
            return None;
        }
    };
    let Some(started_at) = WorkflowRun::parse_stored_time(&row.started_at) else {
        tracing::warn!(wait = %row.id, "runkon-stats: unreadable wait start, left out");
        return None;
    };
    let ended_at = match row.ended_at.as_deref() {
        None => None,
        Some(raw) => match WorkflowRun::parse_stored_time(raw) {
            Some(t) => Some(t),
            None => {
                tracing::warn!(wait = %row.id, "runkon-stats: unreadable wait end, left out");
                return None;
            }
        },
    };
    Some(WaitRecord {
        run_id: row.run_id,
        step_id: row.step_id,
        kind,
        detail: row.detail,
        started_at,
        ended_at,
    })
}

impl HistorySource for FlowHistory {
    fn ended_runs(&self, q: &HistoryQuery) -> Result<EndedRuns, StatsError> {
        let mut out = EndedRuns::default();
        if q.max_runs == 0 {
            return Ok(out);
        }
        let mut filter = RunFilter::new()
            .workflow_name(q.workflow.clone())
            .statuses(ENDED)
            .include_dismissed(true);
        if q.roots_only {
            filter = filter.roots_only();
        }
        // The store reads only runs created in the window: its ids are ULIDs, so this
        // is a bound on the primary key, however rare the scope.
        filter = filter.created_since(q.since);
        if let Some(scope) = &q.scope {
            // The store matches the scope, so a page holds only runs in it.
            filter = filter.input_equals(scope.input.clone(), scope.value.clone());
        }
        let since_ms = q.since.timestamp_millis();
        let mut after: Option<String> = None;
        let mut scanned = 0usize;
        loop {
            let limit = q.scan_cap.saturating_sub(scanned).min(LIST_RUNS_LIMIT);
            if limit == 0 {
                out.truncated = true;
                return Ok(out);
            }
            let page = self.store.list_runs(&filter, after.as_deref(), limit)?;
            let last_page = page.len() < limit;
            after = page.last().map(|run| run.id.clone());
            for run in page {
                scanned += 1;
                if id_millis(&run.id).is_some_and(|ms| ms < since_ms) {
                    // Past the window's edge; the store's bound should have stopped here.
                    return Ok(out);
                }
                let started = WorkflowRun::parse_stored_time(&run.started_at);
                if started.is_none_or(|t| t < q.since) {
                    continue;
                }
                out.runs.push(run);
                if out.runs.len() >= q.max_runs {
                    return Ok(out);
                }
            }
            if last_page {
                return Ok(out);
            }
        }
    }

    fn run(&self, run_id: &str) -> Result<Option<RunSummary>, StatsError> {
        Ok(self.store.get_run(run_id)?.as_ref().map(RunSummary::from))
    }

    fn runs(&self, run_ids: &[String]) -> Result<HashMap<String, RunSummary>, StatsError> {
        if run_ids.is_empty() {
            return Ok(HashMap::new());
        }
        Ok(self
            .store
            .get_runs(run_ids)?
            .into_iter()
            .map(|run| (run.id.clone(), run))
            .collect())
    }

    fn steps(&self, run_id: &str) -> Result<Vec<WorkflowRunStep>, StatsError> {
        Ok(self.store.get_steps(run_id)?)
    }

    fn children(&self, run_id: &str) -> Result<Vec<RunSummary>, StatsError> {
        Ok(self.store.child_runs(&[run_id.to_string()])?)
    }

    fn children_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<RunSummary>>, StatsError> {
        let mut out: HashMap<String, Vec<RunSummary>> = HashMap::new();
        if run_ids.is_empty() {
            return Ok(out);
        }
        for child in self.store.child_runs(run_ids)? {
            if let Some(parent) = child.parent_workflow_run_id.clone() {
                out.entry(parent).or_default().push(child);
            }
        }
        Ok(out)
    }

    fn steps_of(
        &self,
        run_ids: &[String],
    ) -> Result<HashMap<String, Vec<WorkflowRunStep>>, StatsError> {
        if run_ids.is_empty() {
            return Ok(HashMap::new());
        }
        Ok(self.store.get_steps_many(run_ids)?)
    }

    fn waits(&self, run_ids: &[String]) -> Result<Vec<WaitRecord>, StatsError> {
        if run_ids.is_empty() {
            return Ok(vec![]);
        }
        Ok(self
            .store
            .run_waits(run_ids)?
            .into_iter()
            .filter_map(wait_record)
            .collect())
    }

    fn records_waits(&self) -> bool {
        self.store.records_waits()
    }

    fn costs(&self, run_ids: &[String]) -> Result<HashMap<String, f64>, StatsError> {
        if run_ids.is_empty() {
            return Ok(HashMap::new());
        }
        Ok(self
            .store
            .run_usage_many(run_ids, true)?
            .into_iter()
            .filter_map(|(id, usage)| usage.cost_usd.map(|cost| (id, cost)))
            .collect())
    }

    fn usage_holds(&self, pool: &PoolKey, span: Interval) -> Result<Vec<Interval>, StatsError> {
        match &self.usage_holds {
            Some(holds) => holds(pool, span),
            None => Ok(vec![]),
        }
    }

    fn records_usage_holds(&self) -> bool {
        self.usage_holds.is_some()
    }
}
