//! The crate's error type.

use crate::types::PoolKey;

/// An error from a pool store.
///
/// A stale holder's `renew` or `release` is not an error: it returns
/// [`Fenced::Stale`](crate::Fenced::Stale). No backend type appears here; a backend's own
/// error is boxed into [`PoolError::Backend`]'s source.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PoolError {
    /// No spec matches the key, so the pool has no capacity.
    #[error("unknown pool {0}: no pool spec matches it")]
    UnknownPool(PoolKey),

    /// `set_capacity` or `reset_capacity` on an unlimited pool: a key or pattern recorded
    /// as unlimited, or a concrete key an unlimited pattern sizes. Nothing changed.
    #[error("pool {0} is unlimited: its size can't be set")]
    Unlimited(PoolKey),

    /// The specs passed at open are invalid (a duplicate key, or a `*` that isn't last).
    #[error("invalid pool spec: {0}")]
    InvalidSpec(String),

    /// The text isn't the [`PoolId`](crate::PoolId) of any key.
    #[error("invalid pool id {0:?}")]
    InvalidPoolId(String),

    /// The end time given for a capacity override isn't after `now`, or is past the year
    /// 9999.
    #[error("invalid until: {0}")]
    InvalidUntil(String),

    /// The lease is zero, negative, or runs past the latest representable time.
    #[error("invalid lease: {0}")]
    InvalidLease(String),

    /// A `transfer` whose new holder already holds a place in the pool (or is the
    /// place's own holder), so handing the place over would give it two.
    #[error("invalid transfer in pool {pool}: {reason}")]
    InvalidTransfer {
        /// The pool of the place.
        pool: PoolKey,
        /// Why the transfer is refused.
        reason: String,
    },

    /// The database's pool schema is newer than this build's; upgrade runkon-pool.
    #[error(
        "pool schema version {stored} is newer than this build's {expected}; upgrade runkon-pool"
    )]
    NewerSchema {
        /// The version the database holds.
        stored: i64,
        /// The version this build expects.
        expected: i64,
    },

    /// The backend failed, or returned data the crate can't read.
    #[error("pool store backend error: {message}")]
    Backend {
        /// What failed.
        message: String,
        /// The backend's own error, when there is one.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

impl PoolError {
    /// A backend error with no underlying source.
    pub(crate) fn backend(message: impl Into<String>) -> Self {
        Self::Backend {
            message: message.into(),
            source: None,
        }
    }

    /// A backend error wrapping the backend's own error.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn backend_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Backend {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_error_keeps_its_source() {
        let io = std::io::Error::other("disk");
        let err = PoolError::backend_source("write", io);
        assert!(err.to_string().contains("write"));
        let source = std::error::Error::source(&err).expect("source");
        assert_eq!(source.to_string(), "disk");
    }

    #[test]
    fn newer_schema_names_both_versions() {
        let msg = PoolError::NewerSchema {
            stored: 7,
            expected: 1,
        }
        .to_string();
        assert!(msg.contains('7') && msg.contains('1'), "{msg}");
    }
}
