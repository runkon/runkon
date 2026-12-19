//! Starts that fail: asking the host what to do, counting the failed starts of a created
//! run, and cancelling a run that never started once its item leaves it.

use chrono::{DateTime, Utc};
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::RunStatusWrite;
use runkon_flow::types::WorkflowRun;
use runkon_pool::Place;
use serde::de::DeserializeOwned;

use super::{flow_err, with_causes, Runner};
use crate::claim::ClaimEnd;
use crate::error::QueueError;
use crate::host::{QueueHost, StartVerdict};
use crate::item::StoredItem;
use crate::park::ParkReason;
use crate::phase::PhaseDef;
use crate::state::{PhaseState, StartOutcome};

/// The lease the runner takes on a run while it ends it, in seconds.
const END_LEASE_SECS: i64 = 30;

/// A start of a phase's run that failed.
#[derive(Clone, Copy)]
pub(super) struct FailedStart<'a> {
    /// The item, as last stored, with its claim.
    pub(super) item: &'a StoredItem,
    pub(super) def: &'a PhaseDef,
    /// The place the item holds for the phase, if any.
    pub(super) place: Option<&'a Place>,
    /// The run that was created for the phase and recorded on the item. `None` when the start
    /// failed before that.
    pub(super) created: Option<&'a str>,
}

/// What became of an item whose start failed.
pub(super) enum AfterFailure {
    /// It stays with its created run, which is to be started again: the item as stored now.
    Retry(Box<StoredItem>),
    /// A failed attempt was counted, and its place and claim given back.
    Attempt,
    /// It was parked or moved on, and its place and claim given back.
    Left,
    /// The created run isn't waiting to start any more: an engine took it after all, or
    /// something else ended it. Nothing changed, and the next poll acts on the run.
    Taken,
}

/// How an item leaves a phase it couldn't start.
enum Leave {
    Park(ParkReason),
    Skip(Option<String>),
}

impl<P, H> Runner<P, H>
where
    P: DeserializeOwned,
    H: QueueHost<P>,
{
    /// The host's `prepare`, `launch` or `create_run` failed with `error`, which isn't
    /// transient: do what the host says. By default that is a failed attempt. A restart may
    /// fail here too: whatever the host says, the item then leaves the run it had.
    pub(super) fn cannot_start(
        &self,
        start: FailedStart<'_>,
        error: &QueueError,
        now: DateTime<Utc>,
    ) -> Result<AfterFailure, QueueError> {
        let FailedStart {
            item, def, place, ..
        } = start;
        tracing::warn!(
            "runner: could not start item {}'s phase {}: {}",
            item.id,
            def.name,
            with_causes(error)
        );
        if let Some(leave) = self.ask_start_failed(start, error)? {
            return self.leave_phase(start, leave, error, now);
        }
        if !self.cancel_created(start, error, now)? {
            return Ok(AfterFailure::Taken);
        }
        self.fail_phase(
            &item.id,
            item.claim.as_ref(),
            place,
            with_causes(error),
            now,
        )?;
        Ok(AfterFailure::Attempt)
    }

    /// The created run `run_id` of `start`'s item, started at `at`, failed to start with
    /// `error`. A transient error is only noted. Otherwise do what the host says: by default,
    /// count a failed start, and park the item as failed once it has `max_attempts` of them.
    pub(super) fn run_not_started(
        &self,
        start: FailedStart<'_>,
        run_id: &str,
        error: &QueueError,
        at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<AfterFailure, QueueError> {
        let item = start.item;
        tracing::warn!(
            "runner: starting item {}'s run {run_id} (phase {}) failed: {}",
            item.id,
            start.def.name,
            with_causes(error)
        );
        let outcome = if matches!(error, QueueError::Transient { .. }) {
            self.check_lease()?;
            StartOutcome::Transient
        } else {
            if let Some(leave) = self.ask_start_failed(start, error)? {
                return self.leave_phase(start, leave, error, now);
            }
            let failed = item.starts().map_or(0, |starts| starts.failed) + 1;
            if failed >= item.max_attempts {
                let times = match failed {
                    1 => "once".to_string(),
                    n => format!("{n} times"),
                };
                let leave = Leave::Park(ParkReason::failed(
                    &start.def.name,
                    named_run(start),
                    format!(
                        "run {run_id} failed to start {times}: {}",
                        with_causes(error)
                    ),
                ));
                return self.leave_phase(start, leave, error, now);
            }
            StartOutcome::Failed
        };
        let counted = self.update_item(item, now, |it| {
            it.record_start(run_id, outcome, at)?;
            Ok(Vec::new())
        })?;
        match counted {
            Some(item) => Ok(AfterFailure::Retry(Box::new(item))),
            None => Err(QueueError::backend(format!(
                "item {} changed while a failed start of its run {run_id} was recorded",
                item.id
            ))),
        }
    }

    /// Ask the host what to do about `start`, which failed with `error`: how the item leaves
    /// its phase, or `None` for [`StartVerdict::Default`]. An error (the host's, or a payload
    /// the host can't be shown) is logged and counts as `Default`.
    ///
    /// Errors: the runner's lease is gone, or can't be confirmed, once the host answered. The
    /// item is then left as it is.
    fn ask_start_failed(
        &self,
        start: FailedStart<'_>,
        error: &QueueError,
    ) -> Result<Option<Leave>, QueueError> {
        let FailedStart { item, def, .. } = start;
        let verdict = self.ask_host(
            item,
            |decoded| self.host.start_failed(decoded, def, error),
            |e| {
                tracing::warn!(
                    "runner: could not ask the host about item {}'s failed start of phase {}; \
                     counting it: {}",
                    item.id,
                    def.name,
                    with_causes(&e)
                );
                StartVerdict::Default
            },
        );
        self.check_lease()?;
        Ok(match verdict {
            StartVerdict::Default => None,
            StartVerdict::Fail { error } => Some(Leave::Park(ParkReason::failed(
                &def.name,
                named_run(start),
                error,
            ))),
            StartVerdict::Park { kind, reason } => Some(Leave::Park(ParkReason::needs_person(
                &def.name,
                named_run(start),
                kind,
                reason,
            ))),
            StartVerdict::Skip { note } => Some(Leave::Skip(note)),
        })
    }

    /// Cancel `start`'s created run, if there is one, then park the item or move it on and
    /// give back its place and claim, with no attempt recorded. The run goes first: should
    /// the rest fail, the next poll finds a cancelled run, never one that starts later.
    fn leave_phase(
        &self,
        start: FailedStart<'_>,
        leave: Leave,
        error: &QueueError,
        now: DateTime<Utc>,
    ) -> Result<AfterFailure, QueueError> {
        if !self.cancel_created(start, error, now)? {
            return Ok(AfterFailure::Taken);
        }
        let FailedStart {
            item,
            def,
            place,
            created,
        } = start;
        match leave {
            // A cancelled run can't be resumed. With none created, the only run the reason
            // can name is one a person's retry was resuming, which still can be.
            Leave::Park(reason) => {
                self.park_ended(item, place, created.is_none(), reason, false, now)?;
            }
            Leave::Skip(note) => {
                tracing::info!(
                    "runner: item {} goes on without phase {}: {}",
                    item.id,
                    def.name,
                    note.as_deref().unwrap_or("the host gave no note")
                );
                let why = with_causes(error);
                let skipped = self.update_item(item, now, |it| {
                    it.skip_phase(created, &why, note.clone(), now)
                })?;
                if skipped.is_none() {
                    return Err(QueueError::backend(format!(
                        "item {} changed while its phase {} was skipped{}",
                        item.id,
                        def.name,
                        created.map_or_else(String::new, |run| format!(" after run {run}"))
                    )));
                }
                self.release_place(place)?;
                self.end_claim(item.claim.as_ref(), ClaimEnd::Succeeded, now)?;
            }
        }
        Ok(AfterFailure::Left)
    }

    /// Cancel `start`'s created run because of `error`. True when the item may leave it: it is
    /// cancelled, or none was created.
    fn cancel_created(
        &self,
        start: FailedStart<'_>,
        error: &QueueError,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        let Some(run_id) = start.created else {
            return Ok(true);
        };
        let why = format!("the run never started: {}", with_causes(error));
        let cancelled = self.cancel_unstarted(run_id, &why, now)?;
        if !cancelled {
            tracing::info!(
                "runner: run {run_id} is no longer waiting to start; item {} stays with it",
                start.item.id
            );
        }
        Ok(cancelled)
    }

    /// Cancel `run_id` if it is still `pending` and no engine holds it, and return whether it
    /// was: a failed start may have left an engine about to take the run.
    pub(super) fn cancel_unstarted(
        &self,
        run_id: &str,
        why: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        let pending = |run: &WorkflowRun| run.status == WorkflowRunStatus::Pending;
        self.end_unheld(run_id, WorkflowRunStatus::Cancelled, why, pending, now)
    }

    /// End `run_id` with `status` and the error `why` if no engine holds it and `may_end`
    /// still says so, and return whether it was. The runner takes the run's lease to do so:
    /// of the runner and an engine about to take the run, or still renewing it, only one can.
    pub(super) fn end_unheld(
        &self,
        run_id: &str,
        status: WorkflowRunStatus,
        why: &str,
        may_end: impl Fn(&WorkflowRun) -> bool,
        now: DateTime<Utc>,
    ) -> Result<bool, QueueError> {
        let runs = &self.stores.runs;
        let token = ulid::Ulid::new().to_string();
        let Some(generation) = runs
            .acquire_lease(run_id, &token, END_LEASE_SECS, now)
            .map_err(flow_err)?
        else {
            return Ok(false);
        };
        // Read under the lease: an engine may have run it and let go before.
        let ended = self.get_run(run_id).and_then(|run| {
            if !run.is_some_and(|run| may_end(&run)) {
                return Ok(false);
            }
            let written = runs
                .update_run_status_fenced(run_id, &token, generation, status, None, Some(why), now)
                .map_err(flow_err)?;
            Ok(written == RunStatusWrite::Applied)
        });
        // On an error too: a lease left to run out would make the run look like a dead one.
        if let Err(e) = runs.release_lease(run_id, &token, generation) {
            tracing::warn!("runner: could not release the lease of run {run_id}: {e}");
        }
        ended
    }
}

/// The run a park for `start` names: the one created, else the one a person's retry was
/// resuming, so the park still offers to resume it.
fn named_run(start: FailedStart<'_>) -> Option<String> {
    let resuming = match &start.item.phase {
        PhaseState::InPhase {
            resume: Some(from), ..
        } => Some(from.run_id.as_str()),
        _ => None,
    };
    start.created.or(resuming).map(str::to_string)
}
