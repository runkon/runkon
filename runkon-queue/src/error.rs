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
    #[error("queue item {item} can't {action} while {from}")]
    InvalidTransition {
        /// The item that was asked to move.
        item: ItemId,
        /// Where the item is, in words.
        from: String,
        /// What was asked of it.
        action: &'static str,
    },

    /// A send-back that may not be made: an empty kind or text, a phase that isn't one of
    /// the item's or doesn't come before its current one, or an item that isn't where a
    /// send-back starts ([`QueueItem::send_back`](crate::QueueItem::send_back),
    /// [`RunVerdict::SendBack`](crate::RunVerdict::SendBack)). Nothing changed.
    #[error("queue item {item} can't be sent back: {reason}")]
    InvalidSendBack {
        /// The item.
        item: ItemId,
        /// Why not, in words.
        reason: String,
    },

    /// The item is malformed: an empty phase plan, a `max_attempts` of 0, or an empty
    /// unique key.
    #[error("invalid queue item: {0}")]
    InvalidItem(String),

    /// An [`update`](crate::QueueStore::update) would give an item that isn't done a unique
    /// key that another item that isn't done has. Nothing changed.
    #[error("unique key {key:?} is taken by queue item {holder}")]
    KeyTaken {
        /// The key.
        key: String,
        /// The item that has it.
        holder: ItemId,
    },

    /// A placement that can't be made, for
    /// [`QueueStore::reposition`](crate::QueueStore::reposition) and
    /// [`QueueStore::enqueue_at`](crate::QueueStore::enqueue_at): no items, an id given
    /// twice, or the anchor among the items placed. Nothing changed.
    #[error("invalid placement: {0}")]
    InvalidPlacement(String),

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

    /// A pause that may not be set: an empty reason, or an `until` not after now
    /// ([`RunnerStore::set_paused`](crate::RunnerStore::set_paused)). Nothing changed.
    #[error("invalid pause: {0}")]
    InvalidPause(String),

    /// The host's payload could not be written to or read from JSON.
    #[error("queue item {item} payload: {source}")]
    Payload {
        /// The item whose payload it is.
        item: ItemId,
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

    /// Another runner holds the runner lease on this database: a second runner refuses to
    /// start (or a runner whose lease was taken over stops). Names the live runner.
    #[error(
        "a runner is already running on this queue: {} ({}), lease until {}",
        runner.runner_id,
        runner.label,
        runner.lease_until
    )]
    RunnerHeld {
        /// The live runner's record.
        runner: Box<crate::runner_store::RunnerRecord>,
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

    /// A start that failed for a reason that should pass on its own (a network error, a busy
    /// lock). From [`QueueHost::prepare`](crate::QueueHost::prepare),
    /// [`launch`](crate::QueueHost::launch) or [`create_run`](crate::QueueHost::create_run),
    /// the runner gives the start back, counts no attempt, and tries again next poll. From
    /// [`start_run`](crate::QueueHost::start_run), it starts the same run again after its
    /// `start_grace` and counts no failed start. From any other host method it is treated
    /// like [`Host`](Self::Host).
    ///
    /// Nothing limits the tries: the host says what is transient, and one that wants a limit
    /// stops answering this.
    #[error("transient queue host error: {message}")]
    Transient {
        /// What failed.
        message: String,
        /// The host's own error, when there is one.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// A phase's run was created and started, but was still `pending` with no engine after
    /// the runner's [`start_grace`](crate::RunnerConfig::start_grace). The runner passes it to
    /// [`QueueHost::start_failed`](crate::QueueHost::start_failed).
    #[error("run {run_id} was started, but no engine took it in time")]
    StartTimedOut {
        /// The run.
        run_id: String,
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

    /// A [`Transient`](Self::Transient) host error with no underlying source.
    pub fn transient(message: impl Into<String>) -> Self {
        Self::Transient {
            message: message.into(),
            source: None,
        }
    }

    /// A [`Transient`](Self::Transient) host error wrapping the host's own error.
    pub fn transient_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Transient {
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
    pub(crate) fn transition(item: ItemId, from: impl Into<String>, action: &'static str) -> Self {
        Self::InvalidTransition {
            item,
            from: from.into(),
            action,
        }
    }

    /// A [`Payload`](Self::Payload) error for `item`, to pass to `map_err`.
    pub(crate) fn payload(item: ItemId) -> impl FnOnce(serde_json::Error) -> Self {
        move |source| Self::Payload { item, source }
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
    fn transient_error_keeps_its_source() {
        let err = QueueError::transient_source("fetch", std::io::Error::other("timed out"));
        assert!(matches!(err, QueueError::Transient { .. }));
        assert!(err.to_string().contains("fetch"));
        let source = std::error::Error::source(&err).expect("source");
        assert_eq!(source.to_string(), "timed out");
        assert!(std::error::Error::source(&QueueError::transient("no source")).is_none());
    }

    #[test]
    fn payload_error_names_the_item_and_keeps_serdes_error() {
        let id = ItemId::new();
        let serde_err = serde_json::from_str::<u32>("\"x\"").unwrap_err();
        let err = QueueError::payload(id)(serde_err);
        assert!(matches!(err, QueueError::Payload { item, .. } if item == id));
        assert!(err.to_string().contains(&id.to_string()), "{err}");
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
        let id = ItemId::new();
        let msg = QueueError::transition(id, "parked", "start a phase").to_string();
        assert_eq!(
            msg,
            format!("queue item {id} can't start a phase while parked")
        );
    }
}
