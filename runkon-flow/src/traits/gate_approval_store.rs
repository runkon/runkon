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

/// Outcome of [`GateApprovalStore::approve_gate`] and [`GateApprovalStore::reject_gate`].
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateAnswer {
    /// The step was waiting and the decision was recorded.
    Recorded,
    /// The step was not waiting (already answered, timed out, or cancelled with its
    /// run); nothing was written. `status` is the step's current status.
    NotWaiting { status: WorkflowStepStatus },
}

/// Abstracts human-approval gate reads and writes for a persistence backend.
///
/// Extracted from `WorkflowPersistence` as a supertrait so the engine's gate
/// executor can call `state.persistence.get_gate_approval()` without any
/// structural changes to `ExecutionState` — any `dyn WorkflowPersistence` is
/// also a `dyn GateApprovalStore` through the supertrait bound.
pub trait GateApprovalStore: Send + Sync {
    fn get_gate_approval(&self, step_id: &str) -> Result<GateApprovalState, EngineError>;
    /// Approve a gate step. Applies only while the step's status is `waiting`: otherwise
    /// nothing is written (not even `gate_approved_by` or feedback) and the result is
    /// [`GateAnswer::NotWaiting`] with the step's status. A missing step is an error.
    fn approve_gate(
        &self,
        step_id: &str,
        approved_by: &str,
        feedback: Option<&str>,
        selections: Option<&[String]>,
    ) -> Result<GateAnswer, EngineError>;
    /// Reject a gate step. Applies only while the step is `waiting`, like
    /// [`approve_gate`](Self::approve_gate).
    fn reject_gate(
        &self,
        step_id: &str,
        rejected_by: &str,
        feedback: Option<&str>,
    ) -> Result<GateAnswer, EngineError>;
}
