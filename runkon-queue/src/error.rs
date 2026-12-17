//! The crate's error type.

use crate::item::ItemId;
use crate::phase::PhaseName;

/// An error from the queue: a store, a transition or a host.
///
/// A stale claim or a stale item revision is not an error: the store returns
/// [`Fenced::Stale`](crate::Fenced::Stale). No backend or host type appears here; their own
/// errors are boxed into [`QueueError::Backend`]'s and [`QueueError::Host`]'s sources.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum QueueError {
    /// No item with this id is in the store.
    #[error("queue item {0} not found")]
    NotFound(ItemId),

    /// The text is not an item id (a ULID).
    #[error("invalid queue item id: {0}")]
    InvalidId(String),

    /// The item can't make this move from where it is (a phase move on a parked or done
    /// item, a retry option the park doesn't offer, …). Nothing changed.
    #[error("queue item can't {action} while {from}")]
    InvalidTransition {
        /// Where the item is, in words.
        from: String,
        /// What was asked of it.
        action: &'static str,
    },

    /// The item is malformed: an empty phase plan, or a `max_attempts` of 0.
    #[error("invalid queue item: {0}")]
    InvalidItem(String),

    /// The host's phases, or an item's phase plan, are invalid (empty, a duplicate or
    /// unknown phase, out of the host's order, or a required phase skipped).
    #[error("invalid phases: {0}")]
    InvalidPhases(String),

    /// The phase is not one of the host's phases.
    #[error("unknown phase {0}")]
    UnknownPhase(PhaseName),

    /// An `after` hold that may not be set: on the item itself, on a done or missing
    /// item, or one that would close a cycle.
    #[error("invalid after: {0}")]
    InvalidAfter(String),

    /// The lease is zero, negative, or runs past the latest representable time.
    #[error("invalid lease: {0}")]
    InvalidLease(String),

    /// The host's payload could not be written to or read from JSON.
    #[error("queue item payload: {source}")]
    Payload {
        /// serde's error.
        #[source]
        source: serde_json::Error,
    },

    /// The database's queue schema is newer than this build's; upgrade runkon-queue.
    #[error(
        "queue schema version {stored} is newer than this build's {expected}; upgrade runkon-queue"
    )]
    NewerSchema {
        /// The version the database holds.
        stored: i64,
        /// The version this build expects.
        expected: i64,
    },

    /// A [`QueueHost`](crate::QueueHost) method failed.
    #[error("queue host error: {message}")]
    Host {
        /// What failed.
        message: String,
        /// The host's own error, when there is one.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// The backend failed, or returned data the crate can't read.
    #[error("queue store backend error: {message}")]
    Backend {
        /// What failed.
        message: String,
        /// The backend's own error, when there is one.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

impl QueueError {
    /// A host error with no underlying source.
    pub fn host(message: impl Into<String>) -> Self {
        Self::Host {
            message: message.into(),
            source: None,
        }
    }

    /// A host error wrapping the host's own error.
    pub fn host_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Host {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// A backend error with no underlying source.
    pub fn backend(message: impl Into<String>) -> Self {
        Self::Backend {
            message: message.into(),
            source: None,
        }
    }

    /// A backend error wrapping the backend's own error.
    pub fn backend_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Backend {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// An [`InvalidTransition`](Self::InvalidTransition).
    pub(crate) fn transition(from: impl Into<String>, action: &'static str) -> Self {
        Self::InvalidTransition {
            from: from.into(),
            action,
        }
    }
}

impl From<serde_json::Error> for QueueError {
    fn from(source: serde_json::Error) -> Self {
        Self::Payload { source }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_error_keeps_its_source() {
        let io = std::io::Error::other("disk");
        let err = QueueError::backend_source("write", io);
        assert!(err.to_string().contains("write"));
        let source = std::error::Error::source(&err).expect("source");
        assert_eq!(source.to_string(), "disk");
    }

    #[test]
    fn host_error_keeps_its_source() {
        let err = QueueError::host_source("admit", std::io::Error::other("api down"));
        assert!(err.to_string().contains("admit"));
        let source = std::error::Error::source(&err).expect("source");
        assert_eq!(source.to_string(), "api down");
        assert!(std::error::Error::source(&QueueError::host("no source")).is_none());
    }

    #[test]
    fn payload_error_comes_from_serde() {
        let serde_err = serde_json::from_str::<u32>("\"x\"").unwrap_err();
        let err = QueueError::from(serde_err);
        assert!(matches!(err, QueueError::Payload { .. }));
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn newer_schema_names_both_versions() {
        let msg = QueueError::NewerSchema {
            stored: 7,
            expected: 1,
        }
        .to_string();
        assert!(msg.contains('7') && msg.contains('1'), "{msg}");
    }

    #[test]
    fn invalid_transition_says_what_and_where() {
        let msg = QueueError::transition("parked", "start a phase").to_string();
        assert_eq!(msg, "queue item can't start a phase while parked");
    }
}
