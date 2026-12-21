use chrono::{DateTime, Utc};

use crate::engine_error::EngineError;
use crate::status::WorkflowStepStatus;

/// Current approval state of a gate step.
#[derive(Debug, Clone)]
pub enum GateApprovalState {
    Pending,
    Approved {
        feedback: Option<String>,
        selections: Option<Vec<String>>,
    },
    Rejected {
        feedback: Option<String>,
    },
}

/// A gate's approval state from its decision fields: `Approved` only when
/// `gate_approved_at` is set, `Rejected` when the step failed, `Pending` otherwise. A
/// `completed` step without `gate_approved_at` is still `Pending`.
pub fn gate_approval_state_from_fields(
    approved_at: Option<&str>,
    status: WorkflowStepStatus,
    feedback: Option<String>,
    selections: Option<Vec<String>>,
) -> GateApprovalState {
    if approved_at.is_some() {
        return GateApprovalState::Approved {
            feedback,
            selections,
        };
    }
    if status == WorkflowStepStatus::Failed {
        return GateApprovalState::Rejected { feedback };
    }
    GateApprovalState::Pending
}

/// Outcome of [`GateDecisionStore::approve_gate`] and [`GateDecisionStore::reject_gate`].
///
/// Only [`Recorded`](Self::Recorded) wrote anything; every other variant says why the
/// write changed nothing. Non-exhaustive, so a later variant isn't a breaking change:
/// a caller's match needs a `_` arm.
#[must_use]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateAnswer {
    /// The step was a waiting gate of the run and the decision was recorded.
    Recorded,
    /// The step was a gate of the run but not waiting (already answered, timed out, or
    /// cancelled with its run); nothing was written. `status` is the step's current
    /// status. An earlier gate of the same run, already answered, lands here.
    NotWaiting { status: WorkflowStepStatus },
    /// The step is a step of another run; nothing was written.
    OtherRun,
    /// The run has no gate step with this id: the step is missing, or it is not a gate
    /// (for example a step suspended for a pool place, which is also `waiting`). Nothing
    /// was written.
    NoGate,
}

/// Why an answer to a step, named as one of run `run_id`, changes nothing, or `None`
/// when the step is a waiting gate of that run. `step` is the stored row's run, whether
/// it is a gate, and its status; `None` when there is no such row. The built-in backends
/// share it, so they can't disagree.
pub(crate) fn gate_unanswerable_reason(
    run_id: &str,
    step: Option<(&str, bool, &WorkflowStepStatus)>,
) -> Option<GateAnswer> {
    let Some((step_run, is_gate, status)) = step else {
        return Some(GateAnswer::NoGate);
    };
    if step_run != run_id {
        return Some(GateAnswer::OtherRun);
    }
    if !is_gate {
        return Some(GateAnswer::NoGate);
    }
    if *status != WorkflowStepStatus::Waiting {
        return Some(GateAnswer::NotWaiting {
            status: status.clone(),
        });
    }
    None
}

/// Gate decisions: reading a gate step's approval state and recording an approval or a
/// rejection.
///
/// One of the five stores whose union is
/// [`WorkflowPersistence`](crate::traits::persistence::WorkflowPersistence), so the
/// engine's gate executor calls `state.persistence.get_gate_approval()` through its
/// `dyn WorkflowPersistence`. Renamed from `GateApprovalStore`.
///
/// **Contract** (see the
/// [backend contract](crate::traits::persistence#backend-contract)): an answer is a
/// compare-and-set, atomic with its write, on four facts of the step: its id, its run
/// (`workflow_run_id`), that it is a gate (`gate_type` is set), and its `waiting`
/// status. So a gate is answered at most once, and an answer naming the wrong run, or a
/// waiting step that isn't a gate, changes nothing. `gate_approved_at` and `ended_at`
/// come from the caller's `now`.
pub trait GateDecisionStore: Send + Sync {
    fn get_gate_approval(&self, step_id: &str) -> Result<GateApprovalState, EngineError>;
    /// Approve the gate step `step_id` of run `run_id`. Applies only while the step is a
    /// gate of that run and its status is `waiting`: otherwise nothing is written (not
    /// even `gate_approved_by` or feedback) and the result says why:
    /// [`GateAnswer::NotWaiting`] with the step's status, [`GateAnswer::OtherRun`] for a
    /// step of another run, or [`GateAnswer::NoGate`] for a missing step or one that
    /// isn't a gate. A missing step is not an error. An applied approval sets
    /// `gate_approved_at` and `ended_at` to `now`.
    fn approve_gate(
        &self,
        run_id: &str,
        step_id: &str,
        approved_by: &str,
        feedback: Option<&str>,
        selections: Option<&[String]>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError>;
    /// Reject the gate step `step_id` of run `run_id`. Applies only while the step is a
    /// waiting gate of that run, like [`approve_gate`](Self::approve_gate), with the
    /// same results; an applied rejection sets `ended_at = now`.
    fn reject_gate(
        &self,
        run_id: &str,
        step_id: &str,
        rejected_by: &str,
        feedback: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError>;
}

/// Renamed [`GateDecisionStore`]; this alias is removed in the next breaking release.
pub use GateDecisionStore as GateApprovalStore;
