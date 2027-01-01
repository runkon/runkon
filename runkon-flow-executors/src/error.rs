//! Typed errors for agent output that fails to parse or validate.
//!
//! The `Display` text of every variant is the wording hosts have always seen in
//! step errors, so logs and stored messages read the same as before.

use runkon_flow::engine_error::EngineError;
use runkon_flow::types::StepFailureCause;
use runkon_runtimes::PollError;

/// Why an agent's `<<<FLOW_OUTPUT>>>` block could not be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum OutputError {
    /// The agent's text has no complete `<<<FLOW_OUTPUT>>>` block.
    #[error("No <<<FLOW_OUTPUT>>> block found in agent output")]
    Missing,
    /// The block's contents are not valid JSON.
    #[error("Invalid JSON in FLOW_OUTPUT: {message}")]
    InvalidJson {
        /// The JSON parser's message.
        message: String,
        /// 1-based line of the block's opening marker in the result text.
        block_line: usize,
    },
    /// The block is valid JSON but does not conform to the step's schema.
    #[error("{message}")]
    Validation {
        /// What the validator found wrong.
        message: String,
        /// 1-based line of the block's opening marker in the result text.
        block_line: usize,
    },
}

impl OutputError {
    /// The 1-based line of the block's opening marker, or `None` when no block
    /// was found.
    pub fn block_line(&self) -> Option<usize> {
        match self {
            OutputError::Missing => None,
            OutputError::InvalidJson { block_line, .. }
            | OutputError::Validation { block_line, .. } => Some(*block_line),
        }
    }
}

/// Why an agent executor's `execute` failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AgentError {
    /// The run completed but its output failed to parse or validate.
    #[error("structured output validation: {error}{}", correction_suffix(*correction_attempts))]
    Output {
        error: OutputError,
        /// Correction runs made before giving up (0 when none were possible).
        correction_attempts: u32,
    },
    /// The agent was stopped at its turn limit (`max_turns`): the runtime returned
    /// `PollError::TurnCapReached`, for the run or for an output correction run. The text
    /// is `turn_cap_reached: N turns`, as it has always been.
    #[error("turn_cap_reached: {turns} turns")]
    TurnLimit {
        /// The whole turns the runtime counted before it stopped the agent.
        turns: u32,
        /// The turn limit in effect.
        limit: u32,
    },
    /// The agent's process was ended by SIGTERM, SIGINT or SIGHUP without a result: the
    /// runtime returned `PollError::Signalled`, for the run or for an output correction
    /// run. Maybe a shutdown that stops the host too, so the engine waits before it
    /// records the step ([`StepFailureCause::Signal`]).
    #[error("agent was ended by signal {signal} ({}) without result", signal_name(*signal))]
    Signal {
        /// The signal number (15 for SIGTERM).
        signal: i32,
    },
    /// Any other failure: spawn, poll, runtime, API call, a failed correction run.
    #[error("{0}")]
    Other(String),
}

fn signal_name(signal: i32) -> &'static str {
    runkon_runtimes::process_utils::signal_name(signal)
}

fn correction_suffix(attempts: u32) -> String {
    if attempts > 0 {
        format!(" (after {attempts} output correction attempt(s))")
    } else {
        String::new()
    }
}

impl AgentError {
    /// The output error, when this failure is a FLOW_OUTPUT parse or validation failure.
    pub fn output_error(&self) -> Option<&OutputError> {
        match self {
            AgentError::Output { error, .. } => Some(error),
            AgentError::TurnLimit { .. } | AgentError::Signal { .. } | AgentError::Other(_) => None,
        }
    }

    /// The structured cause the engine stores with the failed step, when this failure has
    /// one: [`StepFailureCause::TurnLimit`] for [`AgentError::TurnLimit`], and
    /// [`StepFailureCause::Signal`] for [`AgentError::Signal`].
    pub fn failure_cause(&self) -> Option<StepFailureCause> {
        match self {
            AgentError::TurnLimit { turns, limit } => Some(StepFailureCause::TurnLimit {
                turns: *turns,
                limit: *limit,
            }),
            AgentError::Signal { signal } => Some(StepFailureCause::Signal { signal: *signal }),
            AgentError::Output { .. } | AgentError::Other(_) => None,
        }
    }
}

/// Map a `poll` error to the executor's error: a stop at the turn limit and an end by a
/// signal keep their cause, a shutdown and every other error become [`AgentError::Other`]
/// with their text.
impl From<PollError> for AgentError {
    fn from(e: PollError) -> Self {
        match e {
            PollError::TurnCapReached { turns, limit } => AgentError::TurnLimit { turns, limit },
            PollError::Signalled { signal } => AgentError::Signal { signal },
            other => AgentError::Other(other.to_string()),
        }
    }
}

/// Turn an agent executor's failure into the engine's error, for a host's
/// `ActionExecutor::execute`.
///
/// [`AgentError::TurnLimit`] becomes [`EngineError::StepFailed`] with its text and
/// [`StepFailureCause::TurnLimit`], so the engine stores the cause on the failed step and
/// retries the stop once in a row at most. [`AgentError::Signal`] becomes
/// [`EngineError::StepFailed`] with [`StepFailureCause::Signal`], which the engine waits
/// for before it records the step. Every other variant becomes
/// [`EngineError::Workflow`] with the error's text, an ordinary failure.
impl From<AgentError> for EngineError {
    fn from(e: AgentError) -> Self {
        match e.failure_cause() {
            Some(cause) => EngineError::StepFailed {
                message: e.to_string(),
                cause,
            },
            None => EngineError::Workflow(e.to_string()),
        }
    }
}

impl From<String> for AgentError {
    fn from(message: String) -> Self {
        AgentError::Other(message)
    }
}

impl From<AgentError> for String {
    fn from(e: AgentError) -> Self {
        e.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_error_display_is_unchanged() {
        assert_eq!(
            OutputError::Missing.to_string(),
            "No <<<FLOW_OUTPUT>>> block found in agent output"
        );
        assert_eq!(
            OutputError::InvalidJson {
                message: "boom".into(),
                block_line: 3
            }
            .to_string(),
            "Invalid JSON in FLOW_OUTPUT: boom"
        );
        assert_eq!(
            OutputError::Validation {
                message: "Missing required field: 'id'".into(),
                block_line: 1
            }
            .to_string(),
            "Missing required field: 'id'"
        );
    }

    #[test]
    fn block_line_accessor() {
        assert_eq!(OutputError::Missing.block_line(), None);
        let e = OutputError::Validation {
            message: "x".into(),
            block_line: 4,
        };
        assert_eq!(e.block_line(), Some(4));
    }

    #[test]
    fn agent_error_display_is_unchanged() {
        let error = OutputError::Validation {
            message: "Missing required field: 'id'".into(),
            block_line: 2,
        };
        let none = AgentError::Output {
            error: error.clone(),
            correction_attempts: 0,
        };
        assert_eq!(
            none.to_string(),
            "structured output validation: Missing required field: 'id'"
        );
        let two = AgentError::Output {
            error,
            correction_attempts: 2,
        };
        assert_eq!(
            two.to_string(),
            "structured output validation: Missing required field: 'id' \
             (after 2 output correction attempt(s))"
        );
        assert_eq!(AgentError::Other("nope".into()).to_string(), "nope");
    }

    #[test]
    fn turn_limit_keeps_the_turn_cap_text_and_gives_its_cause() {
        let e = AgentError::TurnLimit {
            turns: 40,
            limit: 40,
        };
        assert_eq!(e.to_string(), "turn_cap_reached: 40 turns");
        assert!(e.output_error().is_none());
        assert_eq!(
            e.failure_cause(),
            Some(StepFailureCause::TurnLimit {
                turns: 40,
                limit: 40
            })
        );
        assert_eq!(AgentError::Other("nope".into()).failure_cause(), None);
    }

    #[test]
    fn a_poll_turn_cap_becomes_a_turn_limit() {
        let e = AgentError::from(PollError::TurnCapReached { turns: 7, limit: 7 });
        assert_eq!(e, AgentError::TurnLimit { turns: 7, limit: 7 });
        assert_eq!(
            AgentError::from(PollError::Cancelled),
            AgentError::Other("executor shutdown requested".into())
        );
        assert_eq!(
            AgentError::from(PollError::Failed("stall_timeout: no events for 5s".into())),
            AgentError::Other("stall_timeout: no events for 5s".into())
        );
    }

    #[test]
    fn a_poll_signal_end_becomes_a_step_failure_with_its_cause() {
        let e = AgentError::from(PollError::Signalled { signal: 15 });
        assert_eq!(e, AgentError::Signal { signal: 15 });
        assert!(e.output_error().is_none());
        assert_eq!(
            e.failure_cause(),
            Some(StepFailureCause::Signal { signal: 15 })
        );
        let err = EngineError::from(e);
        match err {
            EngineError::StepFailed {
                ref message,
                ref cause,
            } => {
                assert_eq!(
                    message,
                    "agent was ended by signal 15 (SIGTERM) without result"
                );
                assert_eq!(cause, &StepFailureCause::Signal { signal: 15 });
            }
            ref other => panic!("expected StepFailed, got {other:?}"),
        }
    }

    #[test]
    fn a_turn_limit_becomes_a_step_failure_with_its_cause() {
        let err = EngineError::from(AgentError::TurnLimit { turns: 5, limit: 5 });
        match err {
            EngineError::StepFailed {
                ref message,
                ref cause,
            } => {
                assert_eq!(message, "turn_cap_reached: 5 turns");
                assert_eq!(cause, &StepFailureCause::TurnLimit { turns: 5, limit: 5 });
            }
            ref other => panic!("expected StepFailed, got {other:?}"),
        }
        assert_eq!(err.to_string(), "turn_cap_reached: 5 turns");
    }

    #[test]
    fn other_agent_errors_become_workflow_errors() {
        let err = EngineError::from(AgentError::Other("spawn failed".into()));
        assert!(
            matches!(err, EngineError::Workflow(ref m) if m == "spawn failed"),
            "{err:?}"
        );
        let err = EngineError::from(AgentError::Output {
            error: OutputError::Missing,
            correction_attempts: 0,
        });
        assert!(
            matches!(err, EngineError::Workflow(ref m)
                if m == "structured output validation: No <<<FLOW_OUTPUT>>> block found in agent output"),
            "{err:?}"
        );
    }

    #[test]
    fn conversions() {
        let e: AgentError = "spawn failed".to_string().into();
        assert_eq!(e, AgentError::Other("spawn failed".into()));
        assert!(e.output_error().is_none());
        assert_eq!(String::from(e), "spawn failed");
    }
}
