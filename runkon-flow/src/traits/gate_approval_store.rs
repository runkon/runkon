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
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateAnswer {
    /// The step was waiting and the decision was recorded.
    Recorded,
    /// The step was not waiting (already answered, timed out, or cancelled with its
    /// run); nothing was written. `status` is the step's current status.
    NotWaiting { status: WorkflowStepStatus },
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
/// compare-and-set on the step's `waiting` status, atomic with its write, so a gate is
/// answered at most once. `gate_approved_at` and `ended_at` come from the caller's `now`.
pub trait GateDecisionStore: Send + Sync {
    fn get_gate_approval(&self, step_id: &str) -> Result<GateApprovalState, EngineError>;
    /// Approve a gate step. Applies only while the step's status is `waiting`: otherwise
    /// nothing is written (not even `gate_approved_by` or feedback) and the result is
    /// [`GateAnswer::NotWaiting`] with the step's status. A missing step is an error.
    /// An applied approval sets `gate_approved_at` and `ended_at` to `now`.
    fn approve_gate(
        &self,
        step_id: &str,
        approved_by: &str,
        feedback: Option<&str>,
        selections: Option<&[String]>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError>;
    /// Reject a gate step. Applies only while the step is `waiting`, like
    /// [`approve_gate`](Self::approve_gate); an applied rejection sets `ended_at = now`.
    fn reject_gate(
        &self,
        step_id: &str,
        rejected_by: &str,
        feedback: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GateAnswer, EngineError>;
}

/// Renamed [`GateDecisionStore`]; this alias is removed in the next breaking release.
pub use GateDecisionStore as GateApprovalStore;
