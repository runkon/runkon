//! [`RunOps`]: list and read workflow runs, cancel and resume them, answer their gates, and
//! list what waits for a person.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use runkon_flow::dsl::GateKind;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::persistence::{
    GateAnswer, PauseWrite, RunFilter, RunStatusWrite, WorkflowPersistence, LIST_RUNS_LIMIT,
};
use runkon_flow::types::{
    PauseRequest, RunSummary, ScriptWait, StepProgress, WaitingOn, WorkflowRun, WorkflowRunStep,
};
use runkon_pool::PoolStore;
use runkon_queue::cancel::{
    is_held, is_summary_held, root_of, roots_of, RunEnder, UNENDED_STATUSES,
};
use runkon_queue::{QueueStore, RetryOption, RunnerStore, StoredItem};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{IdKind, OpError, Refusal, RefusalCode};
use crate::host::OpsHost;
use crate::queue::{ItemFilter, ItemView, QueueOps, QueueReads};
use crate::queue_changes::{ItemChanged, QueueChanges};

/// The host's words for a run, or `None` for the default.
type LabelHook = dyn Fn(&RunView) -> Option<String> + Send + Sync;

/// The host's resume of a run outside the queue: it starts the run's engine.
type ResumeHook = dyn Fn(&WorkflowRun, &ResumeRun) -> Result<(), OpError> + Send + Sync;

/// The host's plan to resume an ended run later, as [`RunOps::cancel`] asks for it: set
/// with [`RunOps::with_planned_resume`].
///
/// A host may plan to resume a `failed` or `stopped` run at a later time, for example when
/// a usage limit resets. runkon stores no such plan: the host keeps it, and `cancel` asks.
pub trait PlannedResume: Send + Sync {
    /// Whether the host plans to resume `run`, a root run that is `failed` or `stopped` as
    /// stored. A read, with no side effects: `cancel` may ask and then not cancel. Its
    /// error goes back to the caller of `cancel` as it is, and nothing has changed.
    fn is_planned(&self, run: &WorkflowRun, now: DateTime<Utc>) -> Result<bool, OpError>;

    /// `run` was cancelled (it is the run as read after the write, `cancelled`): drop the
    /// plan, by stopping a process that waits or clearing a time. A plan that fires before
    /// this is refused by the engine's resume, since `cancelled` is final. An error is
    /// logged, and the cancel stands.
    fn drop_plan(&self, run: &WorkflowRun, now: DateTime<Utc>) -> Result<(), OpError>;
}

/// How many times [`RunOps::cancel`] reads a run again while a resume holds it but hasn't
/// reopened it yet, and how long it waits between two reads.
const RESUME_WAIT_ROUNDS: u32 = 50;
/// See [`RESUME_WAIT_ROUNDS`].
const RESUME_WAIT_STEP: std::time::Duration = std::time::Duration::from_millis(20);

/// Which gates a resolver decides a person may also answer through
/// [`RunOps::answer_gate`], as the host allows with [`RunOps::with_person_answers`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResolverGateAnswers {
    /// Every gate a resolver decides (`pr_approval`, `pr_checks`, `quality`).
    All,
    /// Only the gates of the kinds named.
    Only(Vec<GateKind>),
}

impl ResolverGateAnswers {
    /// Only the gates of the kinds in `kinds`.
    pub fn only(kinds: impl IntoIterator<Item = GateKind>) -> Self {
        Self::Only(kinds.into_iter().collect())
    }

    /// Whether a person may answer a gate of `kind`.
    fn allows(&self, kind: &GateKind) -> bool {
        match self {
            Self::All => true,
            Self::Only(kinds) => kinds.contains(kind),
        }
    }
}

/// How many runs [`RunOps::list`] returns when the query sets no limit.
pub const DEFAULT_RUN_PAGE: usize = 50;

/// What a person does with workflow runs, over the workflow store and the pool store the
/// engines use.
///
/// It works from any process on the stores: no engine and no runner has to be live. Each
/// call blocks on the stores, so an async host runs it on a blocking thread.
///
/// - **Views are a chosen set of fields.** [`RunView`] and [`StepView`] never have the
///   run's lease token or generation; a run's inputs and its definition snapshot are the
///   separate reads [`inputs`](Self::inputs) and [`definition`](Self::definition).
/// - **A gate answer names its run and step.** The store checks that the step is a waiting
///   gate of that run in the same write that records the answer, so an answer never lands
///   on another run's gate or on a later gate of the same run.
/// - **The queue is optional.** With [`with_queue`](Self::with_queue), [`resume`](Self::resume)
///   resumes a queued run, [`cancel`](Self::cancel) knows whether a runner is live, and
///   [`needs_person`](Self::needs_person) lists parked items too.
/// - **runkon owns the rules, the host owns the process.** With
///   [`with_resume`](Self::with_resume), [`resume`](Self::resume) checks a run outside the
///   queue and hands it to the host's hook, which starts its engine. With
///   [`with_planned_resume`](Self::with_planned_resume), [`cancel`](Self::cancel) also
///   ends a `failed` or `stopped` run the host plans to resume later, and the host drops
///   its plan.
/// - **A resolver's gate is the resolver's, unless the host says otherwise.** With
///   [`with_person_answers`](Self::with_person_answers), a person may also answer a gate a
///   resolver decides, for all such gates or for the kinds the host names.
///
/// # Cost
///
/// [`needs_person`](Self::needs_person) reads the steps of every waiting run, and the
/// [`ChangeWatcher`](crate::ChangeWatcher)'s runs topic the steps of every run that hasn't
/// ended, at each call. That is fine for tens of runs.
#[derive(Clone)]
pub struct RunOps {
    runs: Arc<dyn WorkflowPersistence>,
    pools: Arc<dyn PoolStore>,
    queue: Option<RunQueue>,
    label: Option<Arc<LabelHook>>,
    resume: Option<Arc<ResumeHook>>,
    planned: Option<Arc<dyn PlannedResume>>,
    person_answers: Option<ResolverGateAnswers>,
}

/// The queue's stores and changes, as [`RunOps`] uses them.
#[derive(Clone)]
struct RunQueue {
    items: Arc<dyn QueueStore>,
    runner: Arc<dyn RunnerStore>,
    changes: Arc<dyn QueueChanges>,
}

impl RunQueue {
    /// The open item whose current phase's run is `root`, if there is one.
    fn open_item_of_run(&self, root: &str) -> Result<Option<StoredItem>, OpError> {
        let items = self
            .items
            .list_open()
            .map_err(OpError::during("reading the queue"))?;
        Ok(items
            .into_iter()
            .find(|item| item.phase_run() == Some(root)))
    }
}

impl fmt::Debug for RunOps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunOps")
            .field("has_queue", &self.queue.is_some())
            .field("has_labels", &self.label.is_some())
            .field("has_resume", &self.resume.is_some())
            .field("has_planned_resume", &self.planned.is_some())
            .field("person_answers", &self.person_answers)
            .finish_non_exhaustive()
    }
}

impl RunOps {
    /// Operations on the runs in `runs`, whose engines hold places in `pools`: the same
    /// stores the host's engines use. Without a queue and with the default labels.
    pub fn new(runs: Arc<dyn WorkflowPersistence>, pools: Arc<dyn PoolStore>) -> Self {
        Self {
            runs,
            pools,
            queue: None,
            label: None,
            resume: None,
            planned: None,
            person_answers: None,
        }
    }

    /// The operations, with the queue's: `queue` is the [`QueueOps`] over the same stores.
    /// See the [type's docs](Self) for what it adds.
    #[must_use]
    pub fn with_queue<P, H>(mut self, queue: QueueOps<P, H>) -> Self
    where
        P: Serialize + DeserializeOwned + 'static,
        H: OpsHost<P> + 'static,
    {
        self.queue = Some(RunQueue {
            items: Arc::clone(&queue.stores.queue),
            runner: Arc::clone(&queue.stores.runner),
            changes: Arc::new(queue),
        });
        self
    }

    /// Label runs with `label`. Where it returns `None`, the label is the run's workflow
    /// title, else its workflow's name.
    ///
    /// It is called for every run in every view, with the view's other fields filled in. So
    /// it must be quick: read the host's own data, never the network.
    #[must_use]
    pub fn with_labels(
        mut self,
        label: impl Fn(&RunView) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.label = Some(Arc::new(label));
        self
    }

    /// Resume runs outside the queue with `resume`. Without it, [`resume`](Self::resume)
    /// refuses such a run as `run_not_queued`.
    ///
    /// - It is called after every check has passed, with the root run of the tree as stored
    ///   and the request as it came, `host` included.
    /// - It starts the resume (a process, a thread, a job) and returns without waiting for
    ///   the run to end.
    /// - The engine it starts takes the run's lease through the engine's own `resume`, so of
    ///   two resumes one starts.
    /// - Its error goes back to the caller as it is, and [`RunOps`] changed nothing.
    #[must_use]
    pub fn with_resume(
        mut self,
        resume: impl Fn(&WorkflowRun, &ResumeRun) -> Result<(), OpError> + Send + Sync + 'static,
    ) -> Self {
        self.resume = Some(Arc::new(resume));
        self
    }

    /// Ask `planned` whether the host plans to resume an ended run, so that
    /// [`cancel`](Self::cancel) can end it. Without it, `cancel` refuses every ended run as
    /// `run_ended`.
    ///
    /// - It is asked only about a root run that is `failed` or `stopped`, at a cancel of
    ///   that run.
    /// - When it answers yes, `cancel` makes the run `cancelled` in one guarded write, then
    ///   calls [`drop_plan`](PlannedResume::drop_plan).
    #[must_use]
    pub fn with_planned_resume(mut self, planned: impl PlannedResume + 'static) -> Self {
        self.planned = Some(Arc::new(planned));
        self
    }

    /// Let a person answer the gates a resolver decides that `allowed` names, through
    /// [`answer_gate`](Self::answer_gate). Without it, such an answer is refused as
    /// `gate_not_for_person`.
    ///
    /// - The answer is written as a person's gate's is: in the same guarded write, so the
    ///   first answer stored is kept, whether the person's or the resolver's, and the other
    ///   changes nothing. `gate_approved_by` names the person.
    /// - The engine prefers a decision it finds stored over asking its resolver, and goes on
    ///   from it, or fails the gate, as for a person's gate.
    /// - [`needs_person`](Self::needs_person) still doesn't list such a gate: it waits for its
    ///   resolver, and a person only may answer it.
    /// - A `quality` gate never waits, so an answer to it is refused as `gate_not_waiting`.
    #[must_use]
    pub fn with_person_answers(mut self, allowed: ResolverGateAnswers) -> Self {
        self.person_answers = Some(allowed);
        self
    }

    /// A page of runs that `query` selects, newest first, and the cursor of the next page
    /// when this one is full.
    ///
    /// Refusals: `invalid_cursor` for an `after` that isn't a run id; `invalid_limit` for a
    /// limit of 0 or over [`LIST_RUNS_LIMIT`].
    pub fn list(&self, query: &RunQuery, now: DateTime<Utc>) -> Result<RunPage, OpError> {
        let limit = query.limit.unwrap_or(DEFAULT_RUN_PAGE);
        if !(1..=LIST_RUNS_LIMIT).contains(&limit) {
            return Err(Refusal::new(
                RefusalCode::InvalidLimit,
                format!("the limit must be between 1 and {LIST_RUNS_LIMIT}, not {limit}"),
            )
            .into());
        }
        if let Some(after) = &query.after {
            if !is_ulid(after) {
                return Err(Refusal::new(
                    RefusalCode::InvalidCursor,
                    format!("'{after}' isn't a run id"),
                )
                .into());
            }
        }
        let mut filter = RunFilter::new().statuses(query.statuses.iter().cloned());
        if let Some(workflow) = &query.workflow {
            filter = filter.workflow_name(workflow.clone());
        }
        if query.roots_only {
            filter = filter.roots_only();
        }
        let summaries = self
            .runs
            .list_runs(&filter, query.after.as_deref(), limit)
            .map_err(OpError::during("listing runs"))?;
        let next = (summaries.len() == limit)
            .then(|| summaries.last().map(|run| run.id.clone()))
            .flatten();
        let runs = summaries
            .iter()
            .map(|run| self.labelled(RunView::of(run, now)))
            .collect();
        Ok(RunPage { runs, next })
    }

    /// One run, with its steps in order and the runs it started.
    ///
    /// Refusals: `run_not_found`.
    pub fn get(&self, run: &str, now: DateTime<Utc>) -> Result<RunDetail, OpError> {
        let stored = self.stored(run)?;
        let steps = self.steps(run)?.iter().map(StepView::of).collect();
        let children = self.children(run, now)?;
        Ok(RunDetail {
            run: self.view(&stored, now),
            steps,
            children,
        })
    }

    /// The inputs `run` was started with, by name.
    ///
    /// Refusals: `run_not_found`.
    pub fn inputs(&self, run: &str) -> Result<BTreeMap<String, String>, OpError> {
        Ok(self.stored(run)?.inputs.into_iter().collect())
    }

    /// The definition snapshot `run` was started with, if it has one.
    ///
    /// Refusals: `run_not_found`.
    pub fn definition(&self, run: &str) -> Result<Option<String>, OpError> {
        Ok(self.stored(run)?.definition_snapshot)
    }

    /// Cancel `run` with `reason`, which becomes the run's error.
    ///
    /// It writes `cancelling`, which an engine holding the run acts on at its next step
    /// boundary or gate poll, in any process, and so does a live queue runner for a run no
    /// engine holds. With neither, the operation ends the run itself, through
    /// [`RunEnder::finish_cancelled`]: the runs under it that no engine holds first, then
    /// the run, freeing their pool places and places in line. A queued item's own place is
    /// the runner's to give back when it next runs. A cancel of a run already `cancelling`
    /// is no refusal.
    ///
    /// The result has the run as it is now: `cancelling` while an engine or the runner still
    /// has to act, `cancelled` once ended.
    ///
    /// **A run the host plans to resume.** A `failed` or `stopped` root run is cancelled
    /// when the host's [`PlannedResume`] (set with
    /// [`with_planned_resume`](Self::with_planned_resume)) says a resume of it is planned.
    /// One guarded write, the store's
    /// [`cancel_ended_run`](runkon_flow::traits::persistence::RunStore::cancel_ended_run),
    /// makes it `cancelled` while no engine holds it; then the host drops its plan. If a
    /// resume took the run first, the write doesn't apply, and the run is cancelled as a run
    /// under way once the resume has reopened it. A queued item whose run is cancelled so
    /// ends at the runner's next poll as for any cancelled run. Without the hook, for a run
    /// under another one, and when no resume is planned, an ended run is refused as before.
    ///
    /// Refusals: `run_not_found`; `run_ended`, with the run's status; `changed_meanwhile`
    /// when an engine holds a failed run the host plans to resume and doesn't reopen it
    /// within about a second; [`PlannedResume::is_planned`]'s own.
    pub fn cancel(
        &self,
        run: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<Cancelled, OpError> {
        let stored = self.stored(run)?;
        let reason = match reason.trim() {
            "" => "cancelled by a person",
            reason => reason,
        };
        match stored.status {
            WorkflowRunStatus::Completed | WorkflowRunStatus::Cancelled => {
                Err(run_ended(run, &stored.status))
            }
            WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped => {
                self.cancel_planned(&stored, reason, now)
            }
            _ => self.cancel_under_way(run, reason, now),
        }
    }

    /// [`cancel`](Self::cancel) of a `failed` or `stopped` run: refused as `run_ended`
    /// unless it is a root whose resume the host plans.
    fn cancel_planned(
        &self,
        stored: &WorkflowRun,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<Cancelled, OpError> {
        let run = stored.id.as_str();
        let Some(planned) = &self.planned else {
            return Err(run_ended(run, &stored.status));
        };
        if self.root(stored)? != run || !planned.is_planned(stored, now)? {
            return Err(run_ended(run, &stored.status));
        }
        for _ in 0..RESUME_WAIT_ROUNDS {
            let current = self.stored(run)?;
            match current.status {
                WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped
                    if !is_held(&current, now) =>
                {
                    let applied = self
                        .runs
                        .cancel_ended_run(run, reason, now)
                        .map_err(OpError::during(format!("cancelling run {run}")))?;
                    if applied {
                        // The cancel is stored: a failed read from here on must not
                        // skip `drop_plan` or turn the cancel into an error.
                        let after = self.stored(run).unwrap_or_else(|e| {
                            tracing::warn!(
                                "run {run} was cancelled, but reading it again failed: {e}"
                            );
                            let mut after = current.clone();
                            after.status = WorkflowRunStatus::Cancelled;
                            after
                        });
                        if let Err(e) = planned.drop_plan(&after, now) {
                            tracing::warn!(
                                "run {run} was cancelled, but the host could not drop its \
                                 planned resume: {e}"
                            );
                        }
                        let runner_live = self.runner_live(now).unwrap_or_else(|e| {
                            tracing::warn!(
                                "run {run} was cancelled, but reading the runner failed: {e}"
                            );
                            false
                        });
                        return Ok(Cancelled {
                            run: self.view(&after, now),
                            runner_live,
                        });
                    }
                    // Something changed between the read and the write: read again.
                }
                WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped => {
                    // A resume holds the run and hasn't reopened it yet.
                    std::thread::sleep(RESUME_WAIT_STEP);
                }
                WorkflowRunStatus::Cancelled => {
                    // Another cancel ended it.
                    return Ok(Cancelled {
                        run: self.view(&current, now),
                        runner_live: self.runner_live(now)?,
                    });
                }
                WorkflowRunStatus::Completed => return Err(run_ended(run, &current.status)),
                // A resume reopened it: cancel it as a run under way.
                _ => return self.cancel_under_way(run, reason, now),
            }
        }
        Err(Refusal::new(
            RefusalCode::ChangedMeanwhile,
            format!(
                "an engine holds run {run} ({}) and hasn't resumed it, so it can't be \
                 cancelled now",
                stored.status
            ),
        )
        .about(IdKind::Run, run)
        .into())
    }

    /// [`cancel`](Self::cancel) of a run that hasn't ended: write `cancelling`, and end the
    /// run when neither an engine nor a runner will.
    fn cancel_under_way(
        &self,
        run: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<Cancelled, OpError> {
        let write = self
            .runs
            .update_run_status(run, WorkflowRunStatus::Cancelling, None, Some(reason), now)
            .map_err(OpError::during(format!("cancelling run {run}")))?;
        if let RunStatusWrite::Kept { status } = write {
            if status.is_terminal() {
                return Err(run_ended(run, &status));
            }
        }
        let runner_live = self.runner_live(now)?;
        let stored = self.stored(run)?;
        if !runner_live && !is_held(&stored, now) {
            RunEnder::new(self.runs.as_ref(), self.pools.as_ref())
                .finish_cancelled(&stored, now)
                .map_err(OpError::during(format!("ending run {run}")))?;
        }
        let stored = self.stored(run)?;
        Ok(Cancelled {
            run: self.view(&stored, now),
            runner_live,
        })
    }

    /// Pause the tree of `run` at its next step, for `by` (the person asking) with an
    /// optional `reason`. The request goes on the root of the tree, and holds for every run
    /// under it.
    ///
    /// - An engine that holds a run of the tree pauses it at its next step boundary, at its
    ///   next poll of a waiting gate, or before a retry; a step that is running finishes.
    /// - A tree no engine holds (suspended on a pool, waiting at a gate with no engine, or
    ///   whose engine is gone) is paused at once: it leaves every pool's line and gives
    ///   back its places ([`runkon_flow::pause::pause_now`]).
    /// - A gate that waits keeps its waiting row: it is still listed and can be answered,
    ///   and the answer is kept for the resume.
    /// - A second request keeps the first, and says so.
    ///
    /// [`resume`](Self::resume) takes the request back, or continues the paused run.
    ///
    /// Refusals: `run_not_found`; `run_ended`, with the root's status; `run_cancelling` for a
    /// root being cancelled.
    pub fn pause(
        &self,
        run: &str,
        by: &str,
        reason: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RunPaused, OpError> {
        let stored = self.stored(run)?;
        let root = self.root(&stored)?;
        let about = |refusal: Refusal| -> OpError {
            let refusal = refusal.about(IdKind::Run, run);
            if root == run {
                refusal.into()
            } else {
                refusal.about(IdKind::Run, root.as_str()).into()
            }
        };
        let refuse = |status: &WorkflowRunStatus| -> OpError {
            if *status == WorkflowRunStatus::Cancelling {
                about(Refusal::new(
                    RefusalCode::RunCancelling,
                    format!("run {root} is being cancelled, so it can't be paused"),
                ))
            } else {
                about(
                    Refusal::new(
                        RefusalCode::RunEnded,
                        format!("run {root} has ended ({status})"),
                    )
                    .with_status(status.to_string()),
                )
            }
        };
        let root_run = if root == run {
            stored
        } else {
            self.stored(&root)?
        };
        if root_run.status.is_terminal() || root_run.status == WorkflowRunStatus::Cancelling {
            return Err(refuse(&root_run.status));
        }
        let request = PauseRequest {
            by: by.to_string(),
            reason: reason
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .map(String::from),
            requested_at: now.to_rfc3339(),
        };
        let already_requested = match self
            .runs
            .request_pause(&root, &request)
            .map_err(OpError::during(format!("pausing run {root}")))?
        {
            PauseWrite::Requested => false,
            PauseWrite::AlreadyRequested(_) => true,
            PauseWrite::Kept { status } => return Err(refuse(&status)),
        };
        if !is_held(&root_run, now) {
            runkon_flow::pause::pause_now(
                self.runs.as_ref(),
                Some(self.pools.as_ref()),
                &root,
                now,
            )
            .map_err(OpError::during(format!("pausing run {root}")))?;
        }
        let after = self.stored(&root)?;
        Ok(RunPaused {
            in_effect: after.is_paused(),
            already_requested,
            run: self.view(&after, now),
        })
    }

    /// Resume `run`, from `request.step`, or from the step that stopped it when `None`. A
    /// run under another one resumes through the root of its tree; `step` is then a step of
    /// the root.
    ///
    /// - **The root has a pause request that hasn't taken effect yet:** the request is
    ///   taken back and the run goes on as if it had never been asked
    ///   ([`RunResumed::PauseTakenBack`]). Nothing else is called.
    /// - **The root is paused and is the current run of an open queue item:** its request
    ///   is cleared, and the runner resumes it from where it paused
    ///   ([`RunResumed::Unpaused`]). A `host` or `step` value is refused.
    /// - **Any other paused root** goes on through the host's hook, as below; its engine
    ///   ends the pause as it resumes the run.
    ///
    /// - **The root is the current run of an open queue item:** a
    ///   [`retry`](QueueOps::retry) of the item with [`RetryOption::ResumeFrom`], when it is
    ///   parked with an offer to resume that run, among the options the host's
    ///   [`OpsHost::retry_options`](crate::OpsHost::retry_options) answers or else the
    ///   stored ones. The runner resumes it, and the result is
    ///   [`RunResumed::Runner`]. A `host` value is refused: the runner takes none.
    /// - **Any other run:** the host's hook, set with [`with_resume`](Self::with_resume),
    ///   when the root is `failed` or `stopped`, or hasn't ended and no engine holds it (its
    ///   engine is gone). `step`, when given, must be a step of the root. The result is
    ///   [`RunResumed::Host`], with the root as read after the hook returned.
    ///
    /// Refusals: `run_not_found`. On the queue path: `invalid_request` for a `host` value;
    /// `run_not_resumable`, naming the item; the retry's own (`changed_meanwhile`, the
    /// host's). On any other: `run_not_queued`, also when [`RunOps`] has no queue, when there
    /// is no hook; `run_ended`, with the root's status, for a `completed` or `cancelled`
    /// root; `run_not_resumable` for a `cancelling` one; `run_held`, with its status, for
    /// one an engine holds; `step_not_found` for a step the root doesn't have; the hook's.
    pub fn resume(
        &self,
        run: &str,
        request: &ResumeRun,
        now: DateTime<Utc>,
    ) -> Result<RunResumed, OpError> {
        let stored = self.stored(run)?;
        let root = self.root(&stored)?;
        let root_run = if root == run {
            stored
        } else {
            self.stored(&root)?
        };
        if root_run.pause.is_some() {
            if !root_run.is_paused() {
                self.clear_pause(&root)?;
                let after = self.stored(&root)?;
                return Ok(RunResumed::PauseTakenBack {
                    run: Box::new(self.view(&after, now)),
                });
            }
            if let Some(queue) = &self.queue {
                if let Some(item) = queue.open_item_of_run(&root)? {
                    if request.host.is_some() || request.step.is_some() {
                        return Err(Refusal::new(
                            RefusalCode::InvalidRequest,
                            format!(
                                "paused run {root} is resumed by the queue's runner where it \
                                 paused, which takes no host value or step"
                            ),
                        )
                        .about(IdKind::Run, run)
                        .about(IdKind::Item, item.id.to_string())
                        .into());
                    }
                    self.clear_pause(&root)?;
                    let after = self.stored(&root)?;
                    return Ok(RunResumed::Unpaused {
                        run: Box::new(self.view(&after, now)),
                        item: item.id.to_string(),
                    });
                }
            }
        }
        if let Some(queue) = &self.queue {
            if let Some(item) = queue.open_item_of_run(&root)? {
                return self.resume_queued(queue, &item, run, &root, request, now);
            }
        }
        let Some(hook) = &self.resume else {
            return Err(not_queued(run));
        };
        let about = |refusal: Refusal| -> OpError {
            let refusal = refusal.about(IdKind::Run, run);
            if root == run {
                refusal.into()
            } else {
                refusal.about(IdKind::Run, root.as_str()).into()
            }
        };
        match &root_run.status {
            WorkflowRunStatus::Completed | WorkflowRunStatus::Cancelled => {
                return Err(about(
                    Refusal::new(
                        RefusalCode::RunEnded,
                        format!("run {root} has ended ({})", root_run.status),
                    )
                    .with_status(root_run.status.to_string()),
                ));
            }
            WorkflowRunStatus::Cancelling => {
                return Err(about(Refusal::new(
                    RefusalCode::RunNotResumable,
                    format!("run {root} is being cancelled"),
                )));
            }
            WorkflowRunStatus::Failed | WorkflowRunStatus::Stopped => {}
            WorkflowRunStatus::Pending
            | WorkflowRunStatus::Running
            | WorkflowRunStatus::Waiting
            | WorkflowRunStatus::NeedsResume => {
                if is_held(&root_run, now) {
                    return Err(about(
                        Refusal::new(
                            RefusalCode::RunHeld,
                            format!(
                                "an engine holds run {root} ({}), so it can't be resumed now",
                                root_run.status
                            ),
                        )
                        .with_status(root_run.status.to_string()),
                    ));
                }
            }
        }
        if let Some(step) = &request.step {
            if !self.steps(&root)?.iter().any(|row| row.step_name == *step) {
                return Err(about(
                    Refusal::new(
                        RefusalCode::StepNotFound,
                        format!("run {root} has no step {step}"),
                    )
                    .about(IdKind::Step, step.as_str()),
                ));
            }
        }
        hook(&root_run, request)?;
        let after = self.stored(&root)?;
        Ok(RunResumed::Host {
            run: Box::new(self.view(&after, now)),
        })
    }

    /// [`resume`](Self::resume) of a run whose root `root` is the current run of `item`.
    fn resume_queued(
        &self,
        queue: &RunQueue,
        item: &StoredItem,
        run: &str,
        root: &str,
        request: &ResumeRun,
        now: DateTime<Utc>,
    ) -> Result<RunResumed, OpError> {
        if request.host.is_some() {
            return Err(Refusal::new(
                RefusalCode::InvalidRequest,
                format!("run {root} is resumed by the queue's runner, which takes no host value"),
            )
            .about(IdKind::Run, run)
            .about(IdKind::Item, item.id.to_string())
            .into());
        }
        // The options the park offers now, the host's or the stored ones.
        let view = queue.changes.get(&item.id.to_string(), now)?;
        let offered = view.park.as_ref().is_some_and(|park| {
            park.options.iter().any(
                |option| matches!(option, RetryOption::ResumeFrom { run_id, .. } if run_id == root),
            )
        });
        if !offered {
            return Err(Refusal::new(
                RefusalCode::RunNotResumable,
                format!(
                    "item {} isn't parked with an offer to resume run {root}",
                    item.id
                ),
            )
            .about(IdKind::Run, run)
            .about(IdKind::Item, item.id.to_string())
            .into());
        }
        let option = RetryOption::ResumeFrom {
            run_id: root.to_string(),
            step: request.step.clone(),
        };
        let changed = queue
            .changes
            .retry(&item.id.to_string(), Some(option), now)?;
        Ok(RunResumed::Runner {
            changed: Box::new(changed),
        })
    }

    /// The gate `step` of `run`, while it waits: its prompt and options, and the answers
    /// to earlier rounds of the same gate in the run.
    ///
    /// Refusals: `step_id_missing`; `run_not_found`; `gate_not_found`, also for a step of
    /// another run; `gate_not_waiting`, with the gate's status.
    pub fn gate(&self, run: &str, step: &str) -> Result<GateView, OpError> {
        check_step(step)?;
        self.stored(run)?;
        let steps = self.steps(run)?;
        let Some(view) = gate_at(&steps, step) else {
            return Err(gate_not_found(run, step));
        };
        if view.status != WorkflowStepStatus::Waiting {
            return Err(gate_not_waiting(run, step, &view.status));
        }
        Ok(view)
    }

    /// Answer the gate `step` of `run` as `by`, who is recorded as the gate's
    /// `gate_approved_by`. The caller names `by`, never the request.
    ///
    /// The check that `step` is a waiting gate of `run` and the write are one step in the
    /// store, so of two answers the first is kept and the second refused with the gate's
    /// status, and an answer for another run's step or an earlier gate changes nothing.
    /// Only a gate that waits for a person ([`GateKind::waits_on_person`]) is answered: a
    /// resolver decides a `pr_approval`, `pr_checks` or `quality` gate, and no answer here
    /// skips it, unless the host allowed it with
    /// [`with_person_answers`](Self::with_person_answers).
    /// The result has the gate and run as they are now, and what the run waits for next.
    ///
    /// Refusals: `step_id_missing`; `run_not_found`; `gate_not_for_person` for a gate a
    /// resolver decides that the host didn't allow; `unknown_selection` for a selection
    /// that isn't among the gate's options, or for selections with a rejection or to a
    /// gate without options; `gate_of_other_run`; `gate_not_found`; `gate_not_waiting`,
    /// with the gate's status.
    ///
    /// A [`OpError::Failed`] that says the answer was recorded came from reading what came
    /// of it: don't answer again.
    pub fn answer_gate(
        &self,
        run: &str,
        step: &str,
        answer: &AnswerGate,
        by: &str,
        now: DateTime<Utc>,
    ) -> Result<GateAnswered, OpError> {
        check_step(step)?;
        self.stored(run)?;
        // A gate's kind never changes, so it is safe to check before the write.
        if let Some(gate) = gate_at(&self.steps(run)?, step) {
            let allowed = self
                .person_answers
                .as_ref()
                .is_some_and(|answers| answers.allows(&gate.kind));
            if !gate.kind.waits_on_person() && !allowed {
                return Err(gate_not_for_person(run, step, &gate.kind));
            }
            check_selections(&gate, answer, run, step)?;
        }
        let feedback = answer.feedback.as_deref();
        let written = match answer.decision {
            GateDecision::Approve => {
                let selections = (!answer.selections.is_empty()).then_some(&answer.selections[..]);
                self.runs
                    .approve_gate(run, step, by, feedback, selections, now)
            }
            GateDecision::Reject => self.runs.reject_gate(run, step, by, feedback, now),
        }
        .map_err(OpError::during(format!(
            "answering gate {step} of run {run}"
        )))?;
        match written {
            GateAnswer::Recorded => {}
            GateAnswer::NotWaiting { status } => return Err(gate_not_waiting(run, step, &status)),
            GateAnswer::OtherRun => {
                return Err(gate_refusal(
                    RefusalCode::GateOfOtherRun,
                    run,
                    step,
                    format!("step {step} is a step of another run, not of run {run}"),
                )
                .into())
            }
            GateAnswer::NoGate => return Err(gate_not_found(run, step)),
            other => {
                return Err(OpError::failed(format!(
                    "the store answered {other:?} to an answer for gate {step} of run {run}"
                )))
            }
        }
        self.answered(run, step, now)
            .map_err(OpError::during(format!(
                "the answer to gate {step} of run {run} was recorded, but reading what came \
                 of it failed"
            )))
    }

    /// The result of the answer just recorded for the gate `step` of `run`.
    fn answered(&self, run: &str, step: &str, now: DateTime<Utc>) -> Result<GateAnswered, OpError> {
        let gate = gate_at(&self.steps(run)?, step)
            .ok_or_else(|| OpError::failed(format!("gate {step} of run {run} is gone")))?;
        let stored = self.stored(run)?;
        let next = self.next_wait(&stored, step, now)?;
        Ok(GateAnswered {
            gate,
            run: self.view(&stored, now),
            next,
        })
    }

    /// What a person must act on, oldest first: each gate that waits for a person, and,
    /// with a queue, each parked item nobody marked as being fixed. An item's park shows
    /// the options it offers now, the host's
    /// ([`OpsHost::retry_options`](crate::OpsHost::retry_options)) or the stored ones.
    ///
    /// A gate is listed once, under its own run and step: a gate of a run under another one
    /// is listed with the run it is in, never again with an ancestor that shows its wait.
    /// A gate a resolver decides isn't listed, even when the host lets a person answer it
    /// ([`with_person_answers`](Self::with_person_answers)): it waits for its resolver.
    ///
    /// Never refused.
    pub fn needs_person(&self, now: DateTime<Utc>) -> Result<NeedsPerson, OpError> {
        let waiting = self
            .runs
            .list_active_runs(&[WorkflowRunStatus::Waiting])
            .map_err(OpError::during("listing waiting runs"))?;
        let mut seen = HashSet::new();
        let mut tasks = Vec::new();
        for run in &waiting {
            let steps = self.steps(&run.id)?;
            for gate in waiting_person_gates(&steps) {
                if !seen.insert(gate.step_id.clone()) {
                    continue;
                }
                let since = gate
                    .since
                    .as_deref()
                    .and_then(WorkflowRun::parse_stored_time)
                    .or_else(|| WorkflowRun::parse_stored_time(&run.started_at))
                    .unwrap_or(now);
                tasks.push(PersonTask {
                    since,
                    gate: Some(gate),
                    item: None,
                });
            }
        }
        if let Some(queue) = &self.queue {
            let view = queue.changes.list(ItemFilter::Open, now)?;
            for item in view.items {
                let Some(park) = &item.park else {
                    continue;
                };
                if park
                    .being_fixed
                    .as_ref()
                    .is_some_and(|mark| mark.counts_at(now))
                {
                    continue;
                }
                tasks.push(PersonTask {
                    since: park.since,
                    gate: None,
                    item: Some(item),
                });
            }
        }
        tasks.sort_by_key(|task| task.since);
        Ok(NeedsPerson { tasks })
    }

    /// Each run that hasn't ended, as [`RunView`]s, with the ids and statuses of its steps:
    /// what the [`ChangeWatcher`](crate::ChangeWatcher)'s runs topic compares.
    pub(crate) fn active_fingerprints(
        &self,
        now: DateTime<Utc>,
    ) -> Result<BTreeMap<String, RunFingerprint>, OpError> {
        let mut prints = BTreeMap::new();
        for run in &self.unended()? {
            let mut view = self.view(run, now);
            // Held or not moves when a lease runs out, which isn't a change of the run.
            view.held = false;
            let steps = self
                .steps(&run.id)?
                .into_iter()
                .map(|step| (step.id, step.status))
                .collect();
            prints.insert(run.id.clone(), RunFingerprint { view, steps });
        }
        Ok(prints)
    }

    /// What the run waits for after a gate `answered` of `run` was answered.
    fn next_wait(
        &self,
        run: &WorkflowRun,
        answered: &str,
        now: DateTime<Utc>,
    ) -> Result<NextWait, OpError> {
        let root = self.root(run)?;
        let tree = self.tree(&root)?;
        let mut gates = Vec::new();
        for member in tree
            .iter()
            .filter(|r| r.status == WorkflowRunStatus::Waiting)
        {
            let steps = self.steps(&member.id)?;
            gates.extend(waiting_person_gates(&steps).filter(|gate| gate.step_id != answered));
        }
        gates.sort_by(|a, b| a.since.cmp(&b.since));
        if let Some(gate) = gates.into_iter().next() {
            return Ok(NextWait::Gate {
                run_id: gate.run_id,
                step_id: gate.step_id,
            });
        }
        if tree
            .iter()
            .any(|member| member.id == root && member.is_paused())
        {
            return Ok(NextWait::Paused);
        }
        if tree.iter().any(|member| is_held(member, now)) {
            return Ok(NextWait::Engine);
        }
        let Some(queue) = &self.queue else {
            return Ok(NextWait::Host);
        };
        if queue.open_item_of_run(&root)?.is_none() {
            return Ok(NextWait::Host);
        }
        if self.runner_live(now)? {
            Ok(NextWait::Runner)
        } else {
            Ok(NextWait::RunnerStopped)
        }
    }

    /// The runs of the tree under `root` that haven't ended, `root` among them.
    fn tree(&self, root: &str) -> Result<Vec<WorkflowRun>, OpError> {
        let rooted = roots_of(self.runs.as_ref(), self.unended()?).map_err(OpError::during(
            format!("finding the runs of the tree of run {root}"),
        ))?;
        Ok(rooted
            .into_iter()
            .filter_map(|(run, of)| (of == root).then_some(run))
            .collect())
    }

    /// The runs that haven't ended.
    fn unended(&self) -> Result<Vec<WorkflowRun>, OpError> {
        self.runs
            .list_active_runs(&UNENDED_STATUSES)
            .map_err(OpError::during("listing runs that haven't ended"))
    }

    /// The root of `run`'s run tree.
    fn root(&self, run: &WorkflowRun) -> Result<String, OpError> {
        root_of(self.runs.as_ref(), run).map_err(OpError::during(format!(
            "finding the root of run {}",
            run.id
        )))
    }

    /// The runs `run` started, newest first, every page of them.
    fn children(&self, run: &str, now: DateTime<Utc>) -> Result<Vec<RunView>, OpError> {
        let filter = RunFilter::new().children_of(run).include_dismissed(true);
        let mut children = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self
                .runs
                .list_runs(&filter, after.as_deref(), LIST_RUNS_LIMIT)
                .map_err(OpError::during(format!("listing the runs of run {run}")))?;
            let full = page.len() == LIST_RUNS_LIMIT;
            after = page.last().map(|child| child.id.clone());
            children.extend(
                page.iter()
                    .map(|child| self.labelled(RunView::of(child, now))),
            );
            if !full {
                return Ok(children);
            }
        }
    }

    /// Whether a queue runner is live. `false` without a queue.
    fn runner_live(&self, now: DateTime<Utc>) -> Result<bool, OpError> {
        let Some(queue) = &self.queue else {
            return Ok(false);
        };
        let record = queue
            .runner
            .runner()
            .map_err(OpError::during("reading the runner record"))?;
        Ok(record.is_some_and(|record| record.is_live(now)))
    }

    /// Take back the pause request of the root `root`.
    fn clear_pause(&self, root: &str) -> Result<(), OpError> {
        self.runs
            .clear_pause_request(root)
            .map(|_| ())
            .map_err(OpError::during(format!(
                "taking back the pause of run {root}"
            )))
    }

    /// The run `run`, or `run_not_found`.
    fn stored(&self, run: &str) -> Result<WorkflowRun, OpError> {
        self.runs
            .get_run(run)
            .map_err(OpError::during(format!("reading run {run}")))?
            .ok_or_else(|| {
                Refusal::new(RefusalCode::RunNotFound, format!("there is no run {run}"))
                    .about(IdKind::Run, run)
                    .into()
            })
    }

    /// The steps of `run`.
    fn steps(&self, run: &str) -> Result<Vec<WorkflowRunStep>, OpError> {
        self.runs
            .get_steps(run)
            .map_err(OpError::during(format!("reading the steps of run {run}")))
    }

    fn view(&self, run: &WorkflowRun, now: DateTime<Utc>) -> RunView {
        self.labelled(RunView::of(&RunSummary::from(run), now))
    }

    /// `view` with the host's label, where it gives one.
    fn labelled(&self, mut view: RunView) -> RunView {
        if let Some(label) = self.label.as_ref().and_then(|hook| hook(&view)) {
            view.label = label;
        }
        view
    }
}

/// What the [`ChangeWatcher`](crate::ChangeWatcher)'s runs topic compares of a run.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunFingerprint {
    view: RunView,
    steps: Vec<(String, WorkflowStepStatus)>,
}

/// The gate of the step `step` among a run's `steps`, or `None` when there is no such
/// step or it isn't a gate.
fn gate_at(steps: &[WorkflowRunStep], step: &str) -> Option<GateView> {
    let row = steps.iter().find(|row| row.id == step)?;
    GateView::of(row, steps)
}

/// The gates among a run's `steps` that wait for a person.
fn waiting_person_gates(steps: &[WorkflowRunStep]) -> impl Iterator<Item = GateView> + '_ {
    steps
        .iter()
        .filter(|row| row.status == WorkflowStepStatus::Waiting)
        .filter_map(|row| GateView::of(row, steps))
        .filter(|gate| gate.kind.waits_on_person())
}

/// Whether `text` is a ULID, in either case: 26 characters of Crockford's base 32, the
/// first at most `7`.
fn is_ulid(text: &str) -> bool {
    const ALPHABET: &str = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    text.len() == 26
        && text.starts_with(|c: char| ('0'..='7').contains(&c))
        && text
            .chars()
            .all(|c| ALPHABET.contains(c.to_ascii_uppercase()))
}

fn check_step(step: &str) -> Result<(), OpError> {
    if step.trim().is_empty() {
        return Err(Refusal::new(RefusalCode::StepIdMissing, "no step id was given").into());
    }
    Ok(())
}

/// Refuse selections that `gate` doesn't take.
fn check_selections(
    gate: &GateView,
    answer: &AnswerGate,
    run: &str,
    step: &str,
) -> Result<(), OpError> {
    if answer.selections.is_empty() {
        return Ok(());
    }
    let refuse = |message: String| -> OpError {
        gate_refusal(RefusalCode::UnknownSelection, run, step, message).into()
    };
    if answer.decision == GateDecision::Reject {
        return Err(refuse("a rejection takes no selections".to_string()));
    }
    if gate.options.is_empty() {
        return Err(refuse(format!(
            "gate {} has no options to select",
            gate.step_name
        )));
    }
    for selection in &answer.selections {
        if !gate.options.iter().any(|option| option.value == *selection) {
            let values: Vec<&str> = gate.options.iter().map(|o| o.value.as_str()).collect();
            return Err(refuse(format!(
                "'{selection}' isn't an option of gate {}; its options are {}",
                gate.step_name,
                values.join(", ")
            )));
        }
    }
    Ok(())
}

fn not_queued(run: &str) -> OpError {
    Refusal::new(
        RefusalCode::RunNotQueued,
        format!("run {run} isn't the run of a queue item, so only its host can resume it"),
    )
    .about(IdKind::Run, run)
    .into()
}

fn run_ended(run: &str, status: &WorkflowRunStatus) -> OpError {
    Refusal::new(
        RefusalCode::RunEnded,
        format!("run {run} has ended ({status})"),
    )
    .about(IdKind::Run, run)
    .with_status(status.to_string())
    .into()
}

/// A refusal about the gate `step` of `run`.
fn gate_refusal(code: RefusalCode, run: &str, step: &str, message: String) -> Refusal {
    Refusal::new(code, message)
        .about(IdKind::Run, run)
        .about(IdKind::Step, step)
}

fn gate_not_for_person(run: &str, step: &str, kind: &GateKind) -> OpError {
    gate_refusal(
        RefusalCode::GateNotForPerson,
        run,
        step,
        format!("gate {step} of run {run} is a {kind} gate, which no person answers"),
    )
    .into()
}

fn gate_not_found(run: &str, step: &str) -> OpError {
    gate_refusal(
        RefusalCode::GateNotFound,
        run,
        step,
        format!("run {run} has no gate step {step}"),
    )
    .into()
}

fn gate_not_waiting(run: &str, step: &str, status: &WorkflowStepStatus) -> OpError {
    gate_refusal(
        RefusalCode::GateNotWaiting,
        run,
        step,
        format!("gate {step} of run {run} isn't waiting ({status})"),
    )
    .with_status(status.to_string())
    .into()
}

// ---------------------------------------------------------------------------------------
// Requests

/// What [`RunOps::list`] lists.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RunQuery {
    /// The statuses a run may have. Empty means any.
    #[serde(default)]
    pub statuses: Vec<WorkflowRunStatus>,
    /// The workflow a run must be of, by name.
    #[serde(default)]
    pub workflow: Option<String>,
    /// Only runs that no other run started.
    #[serde(default)]
    pub roots_only: bool,
    /// The cursor: the `next` of the page before, to list the runs older than it.
    #[serde(default)]
    pub after: Option<String>,
    /// How many runs at most, between 1 and 500; [`DEFAULT_RUN_PAGE`] when `None`.
    #[serde(default)]
    pub limit: Option<usize>,
}

impl RunQuery {
    /// Every run, the first page.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only runs with one of `statuses`.
    #[must_use]
    pub fn statuses(mut self, statuses: impl IntoIterator<Item = WorkflowRunStatus>) -> Self {
        self.statuses = statuses.into_iter().collect();
        self
    }

    /// Only runs of the workflow `name`.
    #[must_use]
    pub fn workflow(mut self, name: impl Into<String>) -> Self {
        self.workflow = Some(name.into());
        self
    }

    /// Only runs that no other run started.
    #[must_use]
    pub fn roots_only(mut self) -> Self {
        self.roots_only = true;
        self
    }

    /// The page after the one whose `next` is `cursor`.
    #[must_use]
    pub fn after(mut self, cursor: impl Into<String>) -> Self {
        self.after = Some(cursor.into());
        self
    }

    /// At most `limit` runs.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// The body of a cancel.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CancelRun {
    /// Why, which becomes the run's error. Empty gives a default.
    #[serde(default)]
    pub reason: String,
}

/// The body of a pause. Who pauses is the caller, not a field of the body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct PauseRun {
    /// Why, shown with the pause.
    #[serde(default)]
    pub reason: Option<String>,
}

/// The body of a resume.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ResumeRun {
    /// The step to resume from, by name; `None` re-runs the step that stopped the run.
    #[serde(default)]
    pub step: Option<String>,
    /// The host's own value for its hook ([`RunOps::with_resume`]), such as a check of its
    /// own to skip. Opaque to runkon and passed to the hook as it came. Refused for a queued
    /// run, which the runner resumes.
    #[serde(default)]
    pub host: Option<serde_json::Value>,
}

/// An answer to a gate. Who answers is the caller, not part of the answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AnswerGate {
    /// Approve or reject.
    pub decision: GateDecision,
    /// What the person says, which the workflow reads as the gate's feedback.
    #[serde(default)]
    pub feedback: Option<String>,
    /// The options chosen, by value; only with an approval of a gate with options.
    #[serde(default)]
    pub selections: Vec<String>,
}

impl AnswerGate {
    /// An approval with no feedback and no selections.
    pub fn approve() -> Self {
        Self {
            decision: GateDecision::Approve,
            feedback: None,
            selections: Vec::new(),
        }
    }

    /// A rejection with no feedback.
    pub fn reject() -> Self {
        Self {
            decision: GateDecision::Reject,
            feedback: None,
            selections: Vec::new(),
        }
    }

    /// The answer with `feedback`.
    #[must_use]
    pub fn with_feedback(mut self, feedback: impl Into<String>) -> Self {
        self.feedback = Some(feedback.into());
        self
    }

    /// The answer with `selections`.
    #[must_use]
    pub fn with_selections(mut self, selections: impl IntoIterator<Item = String>) -> Self {
        self.selections = selections.into_iter().collect();
        self
    }
}

/// Approve or reject a gate. A client must accept a value it doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GateDecision {
    Approve,
    Reject,
}

// ---------------------------------------------------------------------------------------
// Views and results

runkon_pool::__schema_twin! {
    /// A workflow run as a person sees it: a chosen set of its fields. Never its lease token,
    /// generation, inputs or definition snapshot.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[non_exhaustive]
    pub struct RunView {
        /// The run's id, to pass back to an operation.
        pub id: String,
        pub workflow_name: String,
        pub workflow_title: Option<String>,
        /// The host's words for it, by default its workflow title, else its workflow's name.
        pub label: String,
        pub status: WorkflowRunStatus,
        /// The run that started it, if any.
        pub parent_run_id: Option<String>,
        /// When it started, as stored (RFC 3339).
        pub started_at: String,
        pub ended_at: Option<String>,
        /// Why it failed, stopped or was cancelled.
        pub error: Option<String>,
        pub result_summary: Option<String>,
        /// What it waits for, its own wait or that of a run under it. A paused run waits on
        /// [`WaitingOn::Paused`].
        pub waiting_on: Option<WaitingOn>,
        /// The pause asked for its tree, on a root run, from the request until the resume.
        /// With `waiting_on` not [`WaitingOn::Paused`], it hasn't taken effect yet.
        #[serde(default)]
        pub pause: Option<PauseRequest>,
        pub dry_run: bool,
        pub trigger: String,
        pub iteration: i64,
        pub total_duration_ms: Option<i64>,
        /// Whether it has a definition snapshot, which [`RunOps::definition`] reads.
        pub has_definition_snapshot: bool,
        /// Whether an engine holds it now: it has an owner whose lease hasn't run out.
        pub held: bool,
    }
}

impl RunView {
    /// The view of `run`: of a listed run, or of a whole one through its summary.
    fn of(run: &RunSummary, now: DateTime<Utc>) -> Self {
        Self {
            id: run.id.clone(),
            workflow_name: run.workflow_name.clone(),
            workflow_title: run.workflow_title.clone(),
            label: default_label(run.workflow_title.as_deref(), &run.workflow_name),
            status: run.status.clone(),
            parent_run_id: run.parent_workflow_run_id.clone(),
            started_at: run.started_at.clone(),
            ended_at: run.ended_at.clone(),
            error: run.error.clone(),
            result_summary: run.result_summary.clone(),
            waiting_on: run.waiting_on.clone(),
            pause: run.pause.clone(),
            dry_run: run.dry_run,
            trigger: run.trigger.clone(),
            iteration: run.iteration,
            total_duration_ms: run.total_duration_ms,
            has_definition_snapshot: run.has_definition_snapshot,
            held: is_summary_held(run, now),
        }
    }
}

fn default_label(title: Option<&str>, name: &str) -> String {
    title.filter(|t| !t.is_empty()).unwrap_or(name).to_string()
}

runkon_pool::__schema_twin! {
    /// A step of a run as a person sees it. Leaves out its outputs (`context_out`,
    /// `markers_out`, `structured_output`, `result_text`), which may be large or shaped by the
    /// host.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[non_exhaustive]
    pub struct StepView {
        /// The step row's id: a gate's is the `{step}` to answer it by.
        pub id: String,
        pub name: String,
        pub role: String,
        pub status: WorkflowStepStatus,
        pub position: i64,
        pub iteration: i64,
        pub retry_count: i64,
        pub started_at: Option<String>,
        pub ended_at: Option<String>,
        /// The run it started, for a step that calls a workflow.
        pub child_run_id: Option<String>,
        /// The gate, for a gate step.
        pub gate: Option<StepGate>,
        pub step_error: Option<String>,
        /// How far a running script is, as it reported.
        pub progress: Option<StepProgress>,
        /// When `progress` last changed, RFC 3339. `None` for a script that reported none.
        /// It stays while the script only prints, so a script that goes on printing without
        /// moving on can be told from one that makes progress.
        pub progress_at: Option<String>,
        pub last_output_at: Option<String>,
        /// Whether it has an output file.
        pub has_output_file: bool,
        /// How far a fan-out is, for a fan-out step.
        pub fan_out: Option<FanOutView>,
        /// What a running script says it waits for: a person, or a time it expects to be
        /// quiet. `null` for a script that doesn't wait, for every other step, and for a
        /// step that ended. The step's status stays `running`.
        pub script_wait: Option<ScriptWait>,
    }
}

impl StepView {
    fn of(step: &WorkflowRunStep) -> Self {
        Self {
            id: step.id.clone(),
            name: step.step_name.clone(),
            role: step.role.clone(),
            status: step.status.clone(),
            position: step.position,
            iteration: step.iteration,
            retry_count: step.retry_count,
            started_at: step.started_at.clone(),
            ended_at: step.ended_at.clone(),
            child_run_id: step.child_run_id.clone(),
            gate: step.gate_kind().map(|kind| StepGate {
                kind,
                prompt: step.gate_prompt.clone(),
                answered_by: step.gate_approved_by.clone(),
                approved_at: step.gate_approved_at.clone(),
                feedback: step.gate_feedback.clone(),
            }),
            step_error: step.step_error.clone(),
            progress: step.progress.clone(),
            progress_at: step.progress_at.clone(),
            last_output_at: step.last_output_at.clone(),
            has_output_file: step.output_file.is_some(),
            fan_out: step.fan_out_total.map(|total| FanOutView {
                total,
                completed: step.fan_out_completed,
                failed: step.fan_out_failed,
                skipped: step.fan_out_skipped,
            }),
            script_wait: step.script_wait.clone(),
        }
    }
}

/// The gate of a gate step, in a [`StepView`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct StepGate {
    pub kind: GateKind,
    pub prompt: Option<String>,
    /// Who answered it, when someone did.
    pub answered_by: Option<String>,
    /// When it was approved; `None` for a rejection.
    pub approved_at: Option<String>,
    pub feedback: Option<String>,
}

/// How far a fan-out step is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct FanOutView {
    pub total: i64,
    pub completed: i64,
    pub failed: i64,
    pub skipped: i64,
}

runkon_pool::__schema_twin! {
    /// A gate as a person sees it to answer it.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[non_exhaustive]
    pub struct GateView {
        /// The run the gate is in.
        pub run_id: String,
        /// The gate's step row, the `{step}` to answer it by.
        pub step_id: String,
        pub step_name: String,
        pub kind: GateKind,
        pub prompt: Option<String>,
        /// The options to select from, in order.
        pub options: Vec<GateChoice>,
        /// The gate's time limit, as stored.
        pub timeout: Option<String>,
        pub status: WorkflowStepStatus,
        /// When it began to wait, as stored (RFC 3339).
        pub since: Option<String>,
        /// Its answer, once answered.
        pub answer: Option<GateAnswerView>,
        /// The answers to earlier rounds of the same gate in the run, oldest first: the
        /// feedback so far.
        pub earlier: Vec<GateAnswerView>,
    }
}

impl GateView {
    /// The view of `row` among the run's `steps`, or `None` when it isn't a gate.
    fn of(row: &WorkflowRunStep, steps: &[WorkflowRunStep]) -> Option<Self> {
        let kind = row.gate_kind()?;
        // Earlier rounds of the same gate: its other rows, which began to wait before it.
        let mut earlier: Vec<&WorkflowRunStep> = steps
            .iter()
            .filter(|other| {
                other.id != row.id
                    && other.step_name == row.step_name
                    && other.gate_type.is_some()
                    && other.started_at <= row.started_at
            })
            .collect();
        earlier.sort_by(|a, b| a.started_at.cmp(&b.started_at));
        Some(Self {
            run_id: row.workflow_run_id.clone(),
            step_id: row.id.clone(),
            step_name: row.step_name.clone(),
            kind,
            prompt: row.gate_prompt.clone(),
            options: gate_choices(row),
            timeout: row.gate_timeout.clone(),
            status: row.status.clone(),
            since: row.started_at.clone(),
            answer: GateAnswerView::of(row),
            earlier: earlier.into_iter().filter_map(GateAnswerView::of).collect(),
        })
    }
}

/// The options of a gate row, from its stored `gate_options` JSON. A malformed list reads
/// as no options, and an entry without a string `value` is left out, each with a warning.
fn gate_choices(row: &WorkflowRunStep) -> Vec<GateChoice> {
    stored_json::<Vec<serde_json::Value>>(row, "gate_options", row.gate_options.as_deref())
        .into_iter()
        .filter_map(|option| {
            let Some(value) = option.get("value").and_then(|value| value.as_str()) else {
                tracing::warn!(
                    "step {} of run {} has a gate option without a value: {option}",
                    row.id,
                    row.workflow_run_id
                );
                return None;
            };
            let label = option
                .get("label")
                .and_then(|label| label.as_str())
                .unwrap_or(value)
                .to_string();
            Some(GateChoice {
                value: value.to_string(),
                label,
            })
        })
        .collect()
}

/// The JSON in `column` of `row` as `T`; the default, with a warning, when it can't be
/// read.
fn stored_json<T: DeserializeOwned + Default>(
    row: &WorkflowRunStep,
    column: &str,
    json: Option<&str>,
) -> T {
    let Some(json) = json else {
        return T::default();
    };
    serde_json::from_str(json).unwrap_or_else(|e| {
        tracing::warn!(
            "can't read the {column} of step {} of run {}: {e}",
            row.id,
            row.workflow_run_id
        );
        T::default()
    })
}

/// One option of a gate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct GateChoice {
    /// What to send as a selection.
    pub value: String,
    /// What to show.
    pub label: String,
}

/// An answer a gate got.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct GateAnswerView {
    pub decision: GateDecision,
    /// Who answered.
    pub by: Option<String>,
    /// When, as stored.
    pub at: Option<String>,
    pub feedback: Option<String>,
    /// The options chosen, for an approval.
    pub selections: Vec<String>,
}

impl GateAnswerView {
    /// The answer `row` got, or `None` when nobody answered it (it waits, timed out, or
    /// ended with its run).
    fn of(row: &WorkflowRunStep) -> Option<Self> {
        let decision = if row.gate_approved_at.is_some() {
            GateDecision::Approve
        } else if row.gate_approved_by.is_some() {
            GateDecision::Reject
        } else {
            return None;
        };
        let selections = stored_json(row, "gate_selections", row.gate_selections.as_deref());
        Some(Self {
            decision,
            by: row.gate_approved_by.clone(),
            at: row
                .gate_approved_at
                .clone()
                .or_else(|| row.ended_at.clone()),
            feedback: row.gate_feedback.clone(),
            selections,
        })
    }
}

/// A page of [`RunOps::list`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RunPage {
    /// The runs, newest first.
    pub runs: Vec<RunView>,
    /// The cursor of the next page, as the query's `after`; `None` on the last page.
    pub next: Option<String>,
}

/// A run with its steps and the runs it started, from [`RunOps::get`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RunDetail {
    pub run: RunView,
    /// Its steps, in the order the store keeps them.
    pub steps: Vec<StepView>,
    /// The runs it started, newest first.
    pub children: Vec<RunView>,
}

/// What [`RunOps::cancel`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Cancelled {
    /// The run as it is now: `cancelling` while an engine or the runner still has to act,
    /// `cancelled` once ended.
    pub run: RunView,
    /// Whether a queue runner is live to finish it.
    pub runner_live: bool,
}

/// What [`RunOps::pause`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RunPaused {
    /// The root of the run's tree as it is now, with its pause request.
    pub run: RunView,
    /// Whether the pause has taken effect: the root is `waiting` on [`WaitingOn::Paused`].
    /// `false` while an engine still runs a step of the tree; it pauses at its next step.
    pub in_effect: bool,
    /// Whether a pause had been asked already. The first request is kept.
    pub already_requested: bool,
}

/// What [`RunOps::answer_gate`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct GateAnswered {
    /// The gate, with its answer.
    pub gate: GateView,
    /// Its run as it is now.
    pub run: RunView,
    /// What the run waits for next.
    pub next: NextWait,
}

/// What [`RunOps::resume`] did. A client must accept a `by` it doesn't know.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "by", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunResumed<D = serde_json::Value> {
    /// The run is a queue item's: its parked item was retried, and the runner resumes it.
    Runner {
        /// The item, as the retry left it. Boxed: it is much larger than the `Host` variant.
        changed: Box<ItemChanged<D>>,
    },
    /// The host's hook started the resume.
    Host {
        /// The root of the run's tree, the run that was resumed, as read after the hook
        /// returned.
        run: Box<RunView>,
    },
    /// The run's pause hadn't taken effect yet, so it was taken back: the run goes on.
    PauseTakenBack {
        /// The root of the run's tree, with no pause request.
        run: Box<RunView>,
    },
    /// The paused run is a queue item's: its pause request was cleared, and the runner
    /// resumes it from where it paused.
    Unpaused {
        /// The root of the run's tree, still `waiting` on its pause until the runner
        /// resumes it.
        run: Box<RunView>,
        /// The item whose run it is.
        item: String,
    },
}

runkon_pool::__schema_twin! {
    /// What a run waits for after a gate was answered.
    ///
    /// A client must accept a `for` it doesn't know.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "for", rename_all = "snake_case")]
    #[non_exhaustive]
    pub enum NextWait {
        /// Another gate of the run's tree waits for a person: answer it too.
        Gate {
            /// The run the gate is in.
            run_id: String,
            /// The gate's step.
            step_id: String,
        },
        /// The run's tree is paused: it goes on once it is resumed.
        Paused,
        /// An engine holds the run, so it goes on now.
        Engine,
        /// The run is queued and a runner is live, so the runner resumes it.
        Runner,
        /// The run is queued but no runner is live: it goes on once one runs.
        RunnerStopped,
        /// No engine holds the run and it isn't queued: the host must resume it.
        Host,
    }
}

/// What a person must act on, from [`RunOps::needs_person`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct NeedsPerson<D = serde_json::Value> {
    /// Oldest first.
    pub tasks: Vec<PersonTask<D>>,
}

/// One thing a person must act on: a gate or a parked item, exactly one of the two.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PersonTask<D = serde_json::Value> {
    /// Since when: when the gate began to wait, or the item was parked.
    pub since: DateTime<Utc>,
    /// A gate that waits for a person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<GateView>,
    /// A parked item nobody is fixing, with the host's detail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item: Option<ItemView<D>>,
}

/// The schemas of the results that carry the host's detail, written by hand like
/// [`ItemView`]'s.
#[cfg(feature = "utoipa")]
mod schema {
    use std::borrow::Cow;

    use utoipa::openapi::schema::{
        KnownFormat, ObjectBuilder, OneOfBuilder, Schema, SchemaFormat, Type,
    };
    use utoipa::openapi::RefOr;
    use utoipa::ToSchema;

    use super::*;
    use crate::queue::schema::{array, collect, object, reference, Schemas};

    impl<D: ToSchema> utoipa::PartialSchema for PersonTask<D> {
        fn schema() -> RefOr<Schema> {
            let since = ObjectBuilder::new()
                .schema_type(Type::String)
                .format(Some(SchemaFormat::KnownFormat(KnownFormat::DateTime)))
                .into();
            let fields = [
                ("since", since, true),
                ("gate", reference::<GateView>(), false),
                ("item", reference::<ItemView<D>>(), false),
            ];
            object(
                fields,
                "One thing a person must act on: a gate or a parked item, exactly one of the two.",
            )
        }
    }

    impl<D: ToSchema> ToSchema for PersonTask<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("PersonTask")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<GateView>(schemas);
            collect::<ItemView<D>>(schemas);
        }
    }

    /// An object variant of an enum tagged `by`, with `by` the one value `tag`.
    fn tagged<const N: usize>(
        tag: &str,
        fields: [(&str, RefOr<Schema>, bool); N],
        description: &str,
    ) -> RefOr<Schema> {
        let by: RefOr<Schema> = ObjectBuilder::new()
            .schema_type(Type::String)
            .enum_values(Some([tag]))
            .into();
        let mut object = ObjectBuilder::new()
            .schema_type(Type::Object)
            .description(Some(description))
            .property("by", by)
            .required("by");
        for (name, schema, required) in fields {
            object = object.property(name, schema);
            if required {
                object = object.required(name);
            }
        }
        object.into()
    }

    /// [`RunResumed`]'s schema as a `oneOf` of its variants, inline, with `by` their tag.
    fn run_resumed<D: ToSchema>() -> RefOr<Schema> {
        let runner = tagged(
            "runner",
            [("changed", reference::<ItemChanged<D>>(), true)],
            "The run is a queue item's: its parked item was retried, and the runner \
             resumes it.",
        );
        let host = tagged(
            "host",
            [("run", reference::<RunView>(), true)],
            "The host's hook started the resume. `run` is the root of the run's tree, as \
             read after the hook returned.",
        );
        let taken_back = tagged(
            "pause_taken_back",
            [("run", reference::<RunView>(), true)],
            "The run's pause hadn't taken effect yet, so it was taken back: the run goes on. \
             `run` is the root of the run's tree, with no pause request.",
        );
        let unpaused = tagged(
            "unpaused",
            [
                ("run", reference::<RunView>(), true),
                ("item", <String as utoipa::PartialSchema>::schema(), true),
            ],
            "The paused run is a queue item's: its pause request was cleared, and the runner \
             resumes it from where it paused. `run` is the root of the run's tree, `item` the \
             item whose run it is.",
        );
        OneOfBuilder::new()
            .description(Some(
                "What a resume did: the runner resumes a queued run, the host's hook started \
                 it, or its pause was taken back or cleared. A client must accept a `by` it \
                 doesn't know.",
            ))
            .item(runner)
            .item(host)
            .item(taken_back)
            .item(unpaused)
            .into()
    }

    /// [`run_resumed`] as a `oneOf` of `$ref`s to the variants `RunResumed{By}`, with a
    /// `discriminator` on `by`, and the variants' schemas.
    fn run_resumed_named<D: ToSchema>() -> (RefOr<Schema>, Schemas) {
        runkon_pool::__openapi::normalize("RunResumed", run_resumed::<D>(), &[], &[])
    }

    impl<D: ToSchema> utoipa::PartialSchema for RunResumed<D> {
        fn schema() -> RefOr<Schema> {
            run_resumed_named::<D>().0
        }
    }

    impl<D: ToSchema> ToSchema for RunResumed<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("RunResumed")
        }

        fn schemas(schemas: &mut Schemas) {
            schemas.extend(run_resumed_named::<D>().1);
            collect::<ItemChanged<D>>(schemas);
            collect::<RunView>(schemas);
        }
    }

    impl<D: ToSchema> utoipa::PartialSchema for NeedsPerson<D> {
        fn schema() -> RefOr<Schema> {
            let fields = [("tasks", array(reference::<PersonTask<D>>()), true)];
            object(fields, "What a person must act on, oldest first.")
        }
    }

    impl<D: ToSchema> ToSchema for NeedsPerson<D> {
        fn name() -> Cow<'static, str> {
            Cow::Borrowed("NeedsPerson")
        }

        fn schemas(schemas: &mut Schemas) {
            collect::<PersonTask<D>>(schemas);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ulid_is_26_base32_characters_in_either_case() {
        assert!(is_ulid("01ARZ3NDEKTSV4RRFFQ69G5FAV"));
        assert!(is_ulid("01arz3ndektsv4rrffq69g5fav"));
        assert!(!is_ulid("01ARZ3NDEKTSV4RRFFQ69G5FA"));
        assert!(!is_ulid("81ARZ3NDEKTSV4RRFFQ69G5FAV"));
        assert!(!is_ulid("01ARZ3NDEKTSV4RRFFQ69G5FAU"));
        assert!(!is_ulid("not a run id"));
    }

    #[test]
    fn a_decision_is_its_snake_case_name() {
        let answer: AnswerGate =
            serde_json::from_value(serde_json::json!({ "decision": "approve" })).unwrap();
        assert_eq!(answer, AnswerGate::approve());
        assert!(serde_json::from_value::<AnswerGate>(
            serde_json::json!({ "decision": "approve", "by": "someone" })
        )
        .is_err());
    }

    #[test]
    fn next_wait_is_tagged_by_what_it_waits_for() {
        assert_eq!(
            serde_json::to_value(NextWait::Gate {
                run_id: "r".into(),
                step_id: "s".into()
            })
            .unwrap(),
            serde_json::json!({ "for": "gate", "run_id": "r", "step_id": "s" })
        );
        assert_eq!(
            serde_json::to_value(NextWait::RunnerStopped).unwrap(),
            serde_json::json!({ "for": "runner_stopped" })
        );
    }
}
