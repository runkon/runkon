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

/// A failure's cause with what was being done when it happened.
#[derive(Debug)]
struct Context {
    what: String,
    source: Box<dyn Error + Send + Sync>,
}

impl fmt::Display for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.what, self.source)
    }
}

impl Error for Context {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

impl OpError {
    /// A failure with `source` as its cause.
    pub fn failed(source: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self::Failed(source.into())
    }

    /// A closure for `map_err`: a failure of `what`, with the error as its cause.
    pub(crate) fn during<E>(what: impl fmt::Display) -> impl FnOnce(E) -> Self
    where
        E: Into<Box<dyn Error + Send + Sync>>,
    {
        move |source| {
            Self::failed(Context {
                what: what.to_string(),
                source: source.into(),
            })
        }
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
    /// The status of what the refusal is about, when that is the reason: a gate's status
    /// for `gate_not_waiting`, a run's for `run_ended`. Left out of the JSON when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

impl Refusal {
    /// A refusal about no id in particular; add them with [`about`](Self::about).
    pub fn new(code: RefusalCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            ids: Vec::new(),
            status: None,
        }
    }

    /// The refusal with the status of what it is about.
    #[must_use]
    pub fn with_status(mut self, status: impl Into<String>) -> Self {
        self.status = Some(status.into());
        self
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

    /// The refusal with each of `ids` as one more id it is about.
    #[must_use]
    pub fn about_all<I: Into<String>>(
        self,
        kind: IdKind,
        ids: impl IntoIterator<Item = I>,
    ) -> Self {
        ids.into_iter()
            .fold(self, |refusal, id| refusal.about(kind, id))
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// The kind of a [`Refusal`]. Serialized as its [`as_str`](Self::as_str) text.
///
/// A release may add codes, so treat one you don't know as a refusal all the same. A client
/// must accept a value it doesn't know.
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
    /// The pool is unlimited (an unlimited or external pool, or one an unlimited pattern
    /// sizes), so it has no size to set or reset.
    PoolUnlimited,
    /// No queue item has the id.
    ItemNotFound,
    /// The text isn't the id of a queue item.
    InvalidItemId,
    /// The item to place the others before or after isn't in the queue.
    AnchorNotFound,
    /// Someone else changed the item each time the operation tried, so it gave up. Read it
    /// again and decide again.
    ChangedMeanwhile,
    /// The item's run hasn't ended, or the runner is starting or resuming it. The refusal
    /// names each item and its run.
    ItemInFlight,
    /// The item isn't parked, so there is nothing to retry or mark.
    ItemNotParked,
    /// The item is parked: retry it instead.
    ItemParked,
    /// The item is done.
    ItemDone,
    /// The item has no `after` hold to release.
    NoAfterHold,
    /// The item's park doesn't offer that retry option. The message lists those it does.
    OptionNotOffered,
    /// The runner was already told to stop, so the stop can't be withdrawn: it is stopping.
    StopAlreadyDelivered,
    /// The host doesn't allow it.
    NotAllowed,
    /// The items can't be placed so: none given, one given twice, or the anchor among them.
    InvalidPlacement,
    /// The item can't wait for that one: itself, a done item or one not in the queue, or one
    /// that waits for it in turn.
    InvalidAfter,
    /// The pause has no reason, or ends before now.
    InvalidPause,
    /// The request isn't one the host takes, such as an item to add that it can't read.
    InvalidRequest,
    /// No workflow run has the id.
    RunNotFound,
    /// The run has ended. The refusal's `status` is the run's.
    RunEnded,
    /// The run's queue item isn't parked with an offer to resume that run.
    RunNotResumable,
    /// The run isn't the run of a queue item, so only its host can resume it.
    RunNotQueued,
    /// An engine holds the run: it has an owner whose lease hasn't run out, so it can't be
    /// resumed now. The refusal's `status` is the run's.
    RunHeld,
    /// The run is being cancelled, so it can't be paused.
    RunCancelling,
    /// The run has no step with the name.
    StepNotFound,
    /// The cursor isn't a run id.
    InvalidCursor,
    /// The page size is 0 or over the store's limit.
    InvalidLimit,
    /// The run has no gate step with the id. A step of another run reads as not found too.
    GateNotFound,
    /// The gate isn't waiting: it was answered, timed out, or ended with its run. The
    /// refusal's `status` is the gate step's.
    GateNotWaiting,
    /// The step is a step of another run.
    GateOfOtherRun,
    /// The gate isn't one a person answers: a resolver decides it (`pr_approval`,
    /// `pr_checks`, `quality`), and the host didn't let a person answer its kind
    /// (`RunOps::with_person_answers`).
    GateNotForPerson,
    /// No step id was given.
    StepIdMissing,
    /// A selection isn't among the gate's options, or selections came with a rejection or
    /// for a gate without options.
    UnknownSelection,
    /// The item can't be sent back so: the reason has no kind or text, the phase isn't one
    /// of the item's or doesn't come before the one it waits in, or the item isn't waiting
    /// for a phase with no claim (the runner may be starting it).
    InvalidSendBack,
}

impl RefusalCode {
    /// The code's stable text, such as `unknown_pool`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownPool => "unknown_pool",
            Self::InvalidPoolId => "invalid_pool_id",
            Self::InvalidUntil => "invalid_until",
            Self::CapacityTooLarge => "capacity_too_large",
            Self::PoolUnlimited => "pool_unlimited",
            Self::ItemNotFound => "item_not_found",
            Self::InvalidItemId => "invalid_item_id",
            Self::AnchorNotFound => "anchor_not_found",
            Self::ChangedMeanwhile => "changed_meanwhile",
            Self::ItemInFlight => "item_in_flight",
            Self::ItemNotParked => "item_not_parked",
            Self::ItemParked => "item_parked",
            Self::ItemDone => "item_done",
            Self::NoAfterHold => "no_after_hold",
            Self::OptionNotOffered => "option_not_offered",
            Self::StopAlreadyDelivered => "stop_already_delivered",
            Self::NotAllowed => "not_allowed",
            Self::InvalidPlacement => "invalid_placement",
            Self::InvalidAfter => "invalid_after",
            Self::InvalidPause => "invalid_pause",
            Self::InvalidRequest => "invalid_request",
            Self::RunNotFound => "run_not_found",
            Self::RunEnded => "run_ended",
            Self::RunNotResumable => "run_not_resumable",
            Self::RunNotQueued => "run_not_queued",
            Self::RunHeld => "run_held",
            Self::RunCancelling => "run_cancelling",
            Self::StepNotFound => "step_not_found",
            Self::InvalidCursor => "invalid_cursor",
            Self::InvalidLimit => "invalid_limit",
            Self::GateNotFound => "gate_not_found",
            Self::GateNotWaiting => "gate_not_waiting",
            Self::GateOfOtherRun => "gate_of_other_run",
            Self::GateNotForPerson => "gate_not_for_person",
            Self::StepIdMissing => "step_id_missing",
            Self::UnknownSelection => "unknown_selection",
            Self::InvalidSendBack => "invalid_send_back",
        }
    }

    /// What kind of reason it is, for a caller that answers with a status of its own, as an
    /// HTTP layer does. Codes that a later release adds have one too.
    pub fn kind(self) -> RefusalKind {
        match self {
            Self::UnknownPool
            | Self::ItemNotFound
            | Self::AnchorNotFound
            | Self::RunNotFound
            | Self::GateNotFound => RefusalKind::NotFound,
            Self::ChangedMeanwhile
            | Self::ItemInFlight
            | Self::ItemNotParked
            | Self::ItemParked
            | Self::ItemDone
            | Self::NoAfterHold
            | Self::OptionNotOffered
            | Self::StopAlreadyDelivered
            | Self::NotAllowed
            | Self::RunEnded
            | Self::RunNotResumable
            | Self::RunNotQueued
            | Self::RunHeld
            | Self::RunCancelling
            | Self::GateNotWaiting => RefusalKind::Conflict,
            Self::InvalidPoolId
            | Self::InvalidUntil
            | Self::CapacityTooLarge
            | Self::PoolUnlimited
            | Self::InvalidItemId
            | Self::InvalidPlacement
            | Self::InvalidAfter
            | Self::InvalidPause
            | Self::InvalidRequest
            | Self::InvalidCursor
            | Self::InvalidLimit
            | Self::GateOfOtherRun
            | Self::GateNotForPerson
            | Self::StepIdMissing
            | Self::StepNotFound
            | Self::UnknownSelection
            | Self::InvalidSendBack => RefusalKind::Invalid,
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
    /// The request is fine, but the state doesn't allow it now, or the host doesn't. 409 in
    /// HTTP.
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

/// What a [`RefusedId`] names. A release may add kinds: a client must accept a value it
/// doesn't know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum IdKind {
    /// A pool, by its [`PoolId`](runkon_pool::PoolId).
    Pool,
    /// A queue item, by its [`ItemId`](runkon_queue::ItemId).
    Item,
    /// A workflow run, by its id.
    Run,
    /// A step of a workflow run, by its id.
    Step,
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
            RefusalCode::PoolUnlimited,
            RefusalCode::ItemNotFound,
            RefusalCode::InvalidItemId,
            RefusalCode::AnchorNotFound,
            RefusalCode::ChangedMeanwhile,
            RefusalCode::ItemInFlight,
            RefusalCode::ItemNotParked,
            RefusalCode::ItemParked,
            RefusalCode::ItemDone,
            RefusalCode::NoAfterHold,
            RefusalCode::OptionNotOffered,
            RefusalCode::StopAlreadyDelivered,
            RefusalCode::NotAllowed,
            RefusalCode::InvalidPlacement,
            RefusalCode::InvalidAfter,
            RefusalCode::InvalidPause,
            RefusalCode::InvalidRequest,
            RefusalCode::RunNotFound,
            RefusalCode::RunEnded,
            RefusalCode::RunNotResumable,
            RefusalCode::RunNotQueued,
            RefusalCode::RunHeld,
            RefusalCode::RunCancelling,
            RefusalCode::StepNotFound,
            RefusalCode::InvalidCursor,
            RefusalCode::InvalidLimit,
            RefusalCode::GateNotFound,
            RefusalCode::GateNotWaiting,
            RefusalCode::GateOfOtherRun,
            RefusalCode::GateNotForPerson,
            RefusalCode::StepIdMissing,
            RefusalCode::UnknownSelection,
            RefusalCode::InvalidSendBack,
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
            (RefusalCode::PoolUnlimited, RefusalKind::Invalid),
            (RefusalCode::ItemNotFound, RefusalKind::NotFound),
            (RefusalCode::InvalidItemId, RefusalKind::Invalid),
            (RefusalCode::AnchorNotFound, RefusalKind::NotFound),
            (RefusalCode::ChangedMeanwhile, RefusalKind::Conflict),
            (RefusalCode::ItemInFlight, RefusalKind::Conflict),
            (RefusalCode::ItemNotParked, RefusalKind::Conflict),
            (RefusalCode::ItemParked, RefusalKind::Conflict),
            (RefusalCode::ItemDone, RefusalKind::Conflict),
            (RefusalCode::NoAfterHold, RefusalKind::Conflict),
            (RefusalCode::OptionNotOffered, RefusalKind::Conflict),
            (RefusalCode::StopAlreadyDelivered, RefusalKind::Conflict),
            (RefusalCode::NotAllowed, RefusalKind::Conflict),
            (RefusalCode::InvalidPlacement, RefusalKind::Invalid),
            (RefusalCode::InvalidAfter, RefusalKind::Invalid),
            (RefusalCode::InvalidPause, RefusalKind::Invalid),
            (RefusalCode::InvalidRequest, RefusalKind::Invalid),
            (RefusalCode::RunNotFound, RefusalKind::NotFound),
            (RefusalCode::RunEnded, RefusalKind::Conflict),
            (RefusalCode::RunNotResumable, RefusalKind::Conflict),
            (RefusalCode::RunNotQueued, RefusalKind::Conflict),
            (RefusalCode::RunHeld, RefusalKind::Conflict),
            (RefusalCode::RunCancelling, RefusalKind::Conflict),
            (RefusalCode::StepNotFound, RefusalKind::Invalid),
            (RefusalCode::InvalidCursor, RefusalKind::Invalid),
            (RefusalCode::InvalidLimit, RefusalKind::Invalid),
            (RefusalCode::GateNotFound, RefusalKind::NotFound),
            (RefusalCode::GateNotWaiting, RefusalKind::Conflict),
            (RefusalCode::GateOfOtherRun, RefusalKind::Invalid),
            (RefusalCode::GateNotForPerson, RefusalKind::Invalid),
            (RefusalCode::StepIdMissing, RefusalKind::Invalid),
            (RefusalCode::UnknownSelection, RefusalKind::Invalid),
            (RefusalCode::InvalidSendBack, RefusalKind::Invalid),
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
    fn a_run_is_named_as_a_run() {
        let refusal = Refusal::new(RefusalCode::ItemInFlight, "its run hasn't ended")
            .about(IdKind::Item, "x")
            .about(IdKind::Run, "r1");
        assert_eq!(
            serde_json::to_value(&refusal).unwrap()["ids"],
            serde_json::json!([{ "kind": "item", "id": "x" }, { "kind": "run", "id": "r1" }])
        );
    }

    #[test]
    fn a_status_is_in_the_json_only_when_set() {
        let refusal = Refusal::new(RefusalCode::GateNotWaiting, "the gate was answered")
            .about(IdKind::Run, "r1")
            .about(IdKind::Step, "s1")
            .with_status("completed");
        let json = serde_json::json!({
            "code": "gate_not_waiting",
            "message": "the gate was answered",
            "ids": [{ "kind": "run", "id": "r1" }, { "kind": "step", "id": "s1" }],
            "status": "completed",
        });
        assert_eq!(serde_json::to_value(&refusal).unwrap(), json);
        assert_eq!(serde_json::from_value::<Refusal>(json).unwrap(), refusal);

        let plain = Refusal::new(RefusalCode::RunNotFound, "no such run");
        let json = serde_json::to_value(&plain).unwrap();
        assert!(json.get("status").is_none(), "{json}");
    }

    #[test]
    fn a_failure_keeps_its_source() {
        let error = OpError::failed("the disk is full");
        assert_eq!(error.to_string(), "the operation failed: the disk is full");
        assert_eq!(error.source().unwrap().to_string(), "the disk is full");
        assert_eq!(error.refusal(), None);
    }

    #[test]
    fn about_all_names_each_id_in_order() {
        let refusal = Refusal::new(RefusalCode::ItemNotFound, "x")
            .about(IdKind::Run, "r")
            .about_all(IdKind::Item, ["a", "b"]);
        let ids: Vec<(IdKind, &str)> = refusal
            .ids
            .iter()
            .map(|id| (id.kind, id.id.as_str()))
            .collect();
        assert_eq!(
            ids,
            [(IdKind::Run, "r"), (IdKind::Item, "a"), (IdKind::Item, "b")]
        );
    }

    #[test]
    fn during_says_what_failed_and_keeps_the_cause() {
        let error = OpError::during("reading item 7")("the disk is full");
        assert_eq!(
            error.to_string(),
            "the operation failed: reading item 7: the disk is full"
        );
        let cause = error.source().and_then(Error::source).expect("cause");
        assert_eq!(cause.to_string(), "the disk is full");
    }
}
