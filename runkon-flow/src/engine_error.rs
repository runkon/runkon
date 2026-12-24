use crate::cancellation_reason::CancellationReason;
use crate::extensions::RunStopCause;
use crate::types::RunSuspension;
use thiserror::Error;

pub type Result<T, E = EngineError> = std::result::Result<T, E>;

#[allow(dead_code)]
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("workflow cancelled: {0:?}")]
    Cancelled(CancellationReason),
    /// A step stopped the run on purpose. Not a failure: the engine ends the run
    /// [`WorkflowRunStatus::Stopped`](crate::status::WorkflowRunStatus::Stopped).
    #[error("workflow stopped: {}", .0.reason)]
    Stopped(RunStopCause),
    /// The run must wait for a pool place its next step needs, or its tree was paused
    /// ([`RunSuspension::kind`]). Not a failure and not an ending: it unwinds the run to
    /// the engine, which leaves the run `waiting` and returns a
    /// [`WorkflowResult`](crate::types::WorkflowResult) whose `suspended` is set. Code that
    /// turns step errors into failures, retries or `on_fail` must pass it through
    /// untouched.
    #[error("workflow suspended: {} at step '{}'", .0.kind, .0.step)]
    Suspended(RunSuspension),
    #[error("persistence error: {0}")]
    Persistence(String),
    #[error("workflow error: {0}")]
    Workflow(String),
    #[error("workflow not found: {0}")]
    WorkflowNotFound(String),
    #[error("workflow run already owned by another engine: {0}")]
    AlreadyOwned(String),
}
