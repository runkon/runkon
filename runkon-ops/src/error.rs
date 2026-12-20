//! [`OpError`], what an operation returns when it didn't succeed, and [`Refusal`], the part
//! a caller can act on.

use std::error::Error;
use std::fmt;

use serde::{Deserialize, Serialize};

/// Why an operation didn't succeed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpError {
    /// The operation was refused: it changed nothing, and the caller can act on the reason.
    #[error("{0}")]
    Refused(Refusal),

    /// A store or the host failed, with its own error as the source. The caller can't fix
    /// this by asking differently.
    ///
    /// A change may have been made all the same: an operation that writes reads again
    /// afterwards to build its result, and that read can fail too.
    #[error("the operation failed: {0}")]
    Failed(#[source] Box<dyn Error + Send + Sync>),
}

impl OpError {
    /// A failure with `source` as its cause.
    pub fn failed(source: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self::Failed(source.into())
    }

    /// The refusal, or `None` for a failure.
    pub fn refusal(&self) -> Option<&Refusal> {
        match self {
            Self::Refused(refusal) => Some(refusal),
            Self::Failed(_) => None,
        }
    }
}

impl From<Refusal> for OpError {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

/// A refused operation: nothing changed, and the caller can act on it.
///
/// Programs decide by [`code`](Self::code), which is stable. [`message`](Self::message) is
/// for a person, and its wording may change in any release.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct Refusal {
    /// The kind of refusal.
    pub code: RefusalCode,
    /// What is wrong, for a person.
    pub message: String,
    /// The ids the refusal is about, as the caller gave them.
    pub ids: Vec<RefusedId>,
}

impl Refusal {
    /// A refusal about no id in particular; add them with [`about`](Self::about).
    pub fn new(code: RefusalCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            ids: Vec::new(),
        }
    }

    /// The refusal with one more id it is about.
    #[must_use]
    pub fn about(mut self, kind: IdKind, id: impl Into<String>) -> Self {
        self.ids.push(RefusedId {
            kind,
            id: id.into(),
        });
        self
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// The kind of a [`Refusal`]. Serialized as its [`as_str`](Self::as_str) text.
///
/// A release may add codes, so treat one you don't know as a refusal all the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RefusalCode {
    /// The pool is neither configured nor in use.
    UnknownPool,
    /// The text isn't the id of a pool, or of a key that can have a size.
    InvalidPoolId,
    /// The end time isn't after now, or is too far away.
    InvalidUntil,
    /// The capacity is over the host's limit.
    CapacityTooLarge,
    /// No queue item has the id.
    ItemNotFound,
    /// The text isn't the id of a queue item.
    InvalidItemId,
}

impl RefusalCode {
    /// The code's stable text, such as `unknown_pool`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownPool => "unknown_pool",
            Self::InvalidPoolId => "invalid_pool_id",
            Self::InvalidUntil => "invalid_until",
            Self::CapacityTooLarge => "capacity_too_large",
            Self::ItemNotFound => "item_not_found",
            Self::InvalidItemId => "invalid_item_id",
        }
    }

    /// What kind of reason it is, for a caller that answers with a status of its own, as an
    /// HTTP layer does. Codes that a later release adds have one too.
    pub fn kind(self) -> RefusalKind {
        match self {
            Self::UnknownPool | Self::ItemNotFound => RefusalKind::NotFound,
            Self::InvalidPoolId
            | Self::InvalidUntil
            | Self::CapacityTooLarge
            | Self::InvalidItemId => RefusalKind::Invalid,
        }
    }
}

impl fmt::Display for RefusalCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The kinds of [`RefusalCode`]. There are no others, so a `match` needs no wildcard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefusalKind {
    /// What the request names isn't there. 404 in HTTP.
    NotFound,
    /// The request is fine, but the state doesn't allow it now. 409 in HTTP. No code is of
    /// this kind yet.
    Conflict,
    /// The request can't be right, whatever the state. 422 in HTTP.
    Invalid,
}

/// An id a [`Refusal`] is about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[non_exhaustive]
pub struct RefusedId {
    /// What the id names.
    pub kind: IdKind,
    /// The id as the caller gave it, which for `invalid_pool_id` and `invalid_item_id` isn't
    /// a valid id.
    pub id: String,
}

/// What a [`RefusedId`] names. A release may add kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum IdKind {
    /// A pool, by its [`PoolId`](runkon_pool::PoolId).
    Pool,
    /// A queue item, by its [`ItemId`](runkon_queue::ItemId).
    Item,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_code_is_serialized_as_its_text() {
        for code in [
            RefusalCode::UnknownPool,
            RefusalCode::InvalidPoolId,
            RefusalCode::InvalidUntil,
            RefusalCode::CapacityTooLarge,
            RefusalCode::ItemNotFound,
            RefusalCode::InvalidItemId,
        ] {
            assert_eq!(serde_json::to_value(code).unwrap(), code.as_str());
            assert_eq!(code.to_string(), code.as_str());
        }
    }

    #[test]
    fn each_code_has_its_kind() {
        for (code, kind) in [
            (RefusalCode::UnknownPool, RefusalKind::NotFound),
            (RefusalCode::InvalidPoolId, RefusalKind::Invalid),
            (RefusalCode::InvalidUntil, RefusalKind::Invalid),
            (RefusalCode::CapacityTooLarge, RefusalKind::Invalid),
            (RefusalCode::ItemNotFound, RefusalKind::NotFound),
            (RefusalCode::InvalidItemId, RefusalKind::Invalid),
        ] {
            assert_eq!(code.kind(), kind, "{code}");
        }
    }

    #[test]
    fn a_refusal_is_its_code_message_and_ids() {
        let refusal = Refusal::new(RefusalCode::UnknownPool, "no such pool")
            .about(IdKind::Pool, "a")
            .about(IdKind::Pool, "b");
        let json = serde_json::json!({
            "code": "unknown_pool",
            "message": "no such pool",
            "ids": [{ "kind": "pool", "id": "a" }, { "kind": "pool", "id": "b" }],
        });
        assert_eq!(serde_json::to_value(&refusal).unwrap(), json);
        assert_eq!(serde_json::from_value::<Refusal>(json).unwrap(), refusal);

        let error = OpError::from(refusal.clone());
        assert_eq!(error.to_string(), "no such pool");
        assert_eq!(error.refusal(), Some(&refusal));
    }

    #[test]
    fn an_item_is_named_as_an_item() {
        let refusal =
            Refusal::new(RefusalCode::ItemNotFound, "no such item").about(IdKind::Item, "x");
        assert_eq!(
            serde_json::to_value(&refusal).unwrap()["ids"],
            serde_json::json!([{ "kind": "item", "id": "x" }])
        );
    }

    #[test]
    fn a_failure_keeps_its_source() {
        let error = OpError::failed("the disk is full");
        assert_eq!(error.to_string(), "the operation failed: the disk is full");
        assert_eq!(error.source().unwrap().to_string(), "the disk is full");
        assert_eq!(error.refusal(), None);
    }
}
