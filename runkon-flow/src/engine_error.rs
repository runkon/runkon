use crate::cancellation_reason::CancellationReason;
use crate::extensions::RunStopCause;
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
    #[error("persistence error: {0}")]
    Persistence(String),
    #[error("workflow error: {0}")]
    Workflow(String),
    #[error("workflow not found: {0}")]
    WorkflowNotFound(String),
    #[error("workflow run already owned by another engine: {0}")]
    AlreadyOwned(String),
}
