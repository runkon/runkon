//! The serializable types have OpenAPI schemas, in the shapes a generated client needs, and
//! their JSON is what it was (`utoipa` feature).

use std::path::Path;

use chrono::{DateTime, TimeZone, Utc};
use runkon_pool::Holder;
use runkon_queue::{
    Admission, After, AfterEnd, AfterStatus, Attempt, AttemptEnd, BaseConflict, BeingFixed,
    Blocker, BlockerStatus, Claim, ClaimEnd, ClaimEnded, ClaimOutcome, ClaimRefusal, Claimant,
    ClaimantKind, Claimed, GateDeath, HoldLogEntry, ItemId, ItemLabel, ItemRef, ItemRevision,
    NewItem, Park, ParkReason, Pause, PauseAllow, PersonRequest, PhaseDef, PhaseLaunch, PhaseMemo,
    PhaseName, PhaseState, PhaseStep, Placement, PoolHold, PoolKey, PoolLine, QueueEvent,
    QueueItem, RememberedOutcome, RememberedResult, RemoveBlock, RemoveBlocked, RemoveOutcome,
    ResumeFrom, ResumeReason, RetryOption, RunPause, RunResume, RunStart, RunVerdict, RunnerBeat,
    RunnerClaim, RunnerInfo, RunnerLease, RunnerRecord, RunnerState, SendBack, SendBackReason,
    SendBackStart, StartGate, StartHold, StartTries, StartVerdict, StoredItem, UsageHold, Wait,
    WaitFacts,
};
use runkon_test_support::openapi::{
    assert_lint_clean, assert_lists_every_type, assert_wire, refs, resolve, schema,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use utoipa::{OpenApi, ToSchema};

/// A host's payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
struct Ticket {
    number: u32,
}

/// Declares `Api` with the schemas of the types given, and their names as `NAMES`.
macro_rules! api {
    ($($name:ident,)*) => {
        #[derive(OpenApi)]
        #[openapi(components(schemas($($name,)* Ticket, QueueItem<Ticket>, NewItem<Ticket>)))]
        struct Api;

        const NAMES: &[&str] = &[$(stringify!($name),)*];
    };
}

api!(
    Admission,
    After,
    AfterEnd,
    AfterStatus,
    Attempt,
    AttemptEnd,
    BaseConflict,
    BeingFixed,
    Blocker,
    BlockerStatus,
    Claim,
    ClaimEnd,
    ClaimEnded,
    ClaimOutcome,
    ClaimRefusal,
    Claimant,
    ClaimantKind,
    Claimed,
    GateDeath,
    HoldLogEntry,
    ItemId,
    ItemLabel,
    ItemRef,
    ItemRevision,
    Park,
    ParkReason,
    Pause,
    PauseAllow,
    PersonRequest,
    PhaseDef,
    PhaseLaunch,
    PhaseMemo,
    PhaseName,
    PhaseState,
    PhaseStep,
    Placement,
    PoolHold,
    PoolLine,
    QueueEvent,
    RememberedOutcome,
    RememberedResult,
    RemoveBlock,
    RemoveBlocked,
    RemoveOutcome,
    ResumeFrom,
    ResumeReason,
    RetryOption,
    RunPause,
    RunResume,
    RunStart,
    RunVerdict,
    RunnerBeat,
    RunnerClaim,
    RunnerInfo,
    RunnerLease,
    RunnerRecord,
    RunnerState,
    SendBack,
    SendBackReason,
    SendBackStart,
    StartGate,
    StartHold,
    StartTries,
    StartVerdict,
    UsageHold,
    Wait,
    WaitFacts,
);

fn api() -> Value {
    serde_json::to_value(Api::openapi()).unwrap()
}

#[test]
fn every_serializable_type_has_a_schema() {
    let api = api();
    let schemas = &api["components"]["schemas"];
    for name in NAMES {
        assert!(schemas[name].is_object(), "{name} has no schema");
    }
    for name in ["QueueItem_Ticket", "NewItem_Ticket", "GatePlace", "Holder"] {
        assert!(schemas[name].is_object(), "{name} has no schema");
    }

    let mut found = Vec::new();
    refs(&api, &mut found);
    assert!(!found.is_empty());
    for target in found {
        let name = target.trim_start_matches("#/components/schemas/");
        assert!(schemas[name].is_object(), "{target} leads nowhere");
    }
}

#[test]
fn the_schemas_match_the_json() {
    let api = api();
    let schemas = &api["components"]["schemas"];
    assert_eq!(schemas["ItemId"]["type"], "string");
    assert_eq!(schemas["PhaseName"]["type"], "string");

    let record = &schemas["RunnerRecord"]["properties"];
    assert_eq!(record["heartbeat_at"]["format"], "date-time");
    assert_eq!(record["stopped_at"]["format"], "date-time");
    // `DateTime` fields carry no attribute: utoipa's `chrono` feature gives their schemas.
    assert_eq!(record["heartbeat_at"]["type"], "string");
    assert_eq!(record["stopped_at"]["type"], json!(["string", "null"]));
    assert_eq!(
        record["start_holds"]["items"]["$ref"],
        "#/components/schemas/StartHold"
    );
    assert_eq!(
        schemas["StartHold"]["required"],
        json!(["item", "phase", "reason"])
    );

    assert_eq!(
        schemas["QueueItem_Ticket"]["properties"]["send_backs"]["items"]["$ref"],
        "#/components/schemas/SendBack"
    );
    assert_eq!(
        schemas["SendBack"]["properties"]["reason"]["$ref"],
        "#/components/schemas/SendBackReason"
    );
    assert_eq!(
        schemas["SendBack"]["properties"]["at"]["format"],
        "date-time"
    );
    let reason = &schemas["SendBackReason"];
    assert!(reason["properties"]["details"].is_object());
    let required = reason["required"].as_array().unwrap();
    assert!(required.contains(&json!("kind")) && required.contains(&json!("text")));
    assert_eq!(
        schemas["SendBackStart"]["enum"],
        json!(["continue", "fresh"])
    );

    let reasons = schemas["ParkReason"]["oneOf"].as_array().unwrap();
    let nested = |reason: &Value| {
        let variant = resolve(&api, reason["$ref"].as_str().unwrap());
        variant["properties"]["other_reason"].is_object()
    };
    assert!(reasons.iter().any(nested), "the field's serialized name");
}

/// An item as a store returns it, with a JSON payload.
#[test]
fn a_stored_item_has_a_schema() {
    let mut found = Vec::new();
    StoredItem::schemas(&mut found);
    assert!(found.iter().any(|(name, _)| name == "PhaseState"));
}

#[test]
fn the_schemas_have_the_shapes_a_generated_client_needs() {
    assert_lint_clean(&api());
}

#[test]
fn the_description_has_every_type_with_a_schema() {
    assert_lists_every_type(&api(), &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
}

/// The named variant schemas of the tagged and externally tagged enums.
const VARIANTS: &[&str] = &[
    "AdmissionAdmitted",
    "AdmissionHeld",
    "AfterStatusEnded",
    "AttemptEndFailed",
    "AttemptEndExpired",
    "BlockerStatusDone",
    "BlockerStatusOpen",
    "BlockerStatusUnknown",
    "ClaimEndSucceeded",
    "ClaimEndFailed",
    "ClaimOutcomeGranted",
    "ClaimOutcomeRefused",
    "ClaimRefusalHeld",
    "ClaimRefusalAttemptsExhausted",
    "ClaimRefusalParked",
    "ClaimRefusalDone",
    "ClaimRefusalNotAdmitted",
    "ItemRefItem",
    "ItemRefExternal",
    "ParkReasonFailed",
    "ParkReasonNeedsPerson",
    "ParkReasonAttemptsExhausted",
    "ParkReasonAfterEnded",
    "ParkReasonHeld",
    "ParkReasonRunDied",
    "PersonRequestParked",
    "PersonRequestGate",
    "PhaseStatePending",
    "PhaseStateInPhase",
    "PhaseStateDone",
    "PhaseStepWaiting",
    "PhaseStepRunning",
    "PhaseStepGated",
    "PhaseStepDone",
    "PlacementBefore",
    "PlacementAfter",
    "PlacementBeforeUnstarted",
    "QueueEventQueueItemAdded",
    "QueueEventQueuePhaseStarted",
    "QueueEventQueuePhaseDone",
    "QueueEventQueuePhaseSkipped",
    "QueueEventQueuePhaseReused",
    "QueueEventQueuePhaseRechecked",
    "QueueEventQueueItemGated",
    "QueueEventQueueItemParked",
    "QueueEventQueueBeingFixedEnded",
    "QueueEventQueueItemSentBack",
    "QueueEventQueueItemRetried",
    "QueueEventQueueItemDone",
    "QueueEventQueueItemRemoved",
    "QueueEventQueueClaimStarted",
    "QueueEventQueueClaimEnded",
    "QueueEventQueueItemsNotReady",
    "QueueEventQueueEmpty",
    "QueueEventPoolGranted",
    "QueueEventPoolWaiting",
    "QueueEventRunSuspended",
    "QueueEventRunResumed",
    "QueueEventQueueRunnerStarted",
    "QueueEventQueueRunnerStopped",
    "QueueEventQueuePaused",
    "QueueEventQueueResumed",
    "RememberedOutcomeAdvance",
    "RememberedOutcomePark",
    "RemoveBlockedGone",
    "RemoveBlockedChanged",
    "RemoveBlockedClaimed",
    "RemoveOutcomeBlocked",
    "ResumeReasonGranted",
    "ResumeReasonDied",
    "ResumeReasonRetried",
    "ResumeReasonUnpaused",
    "RetryOptionResumeFrom",
    "RetryOptionRunPhaseAgain",
    "RetryOptionStartOver",
    "RetryOptionCloseAsDone",
    "RunVerdictDefault",
    "RunVerdictAdvance",
    "RunVerdictPark",
    "RunVerdictFail",
    "RunVerdictWait",
    "RunVerdictSendBack",
    "RunnerClaimGranted",
    "RunnerClaimHeld",
    "StartGateGo",
    "StartGateNotYet",
    "StartVerdictDefault",
    "StartVerdictFail",
    "StartVerdictPark",
    "StartVerdictSkip",
    "WaitPerson",
    "WaitBeingFixed",
    "WaitBlocker",
    "WaitAfter",
    "WaitBaseConflict",
    "WaitPaused",
    "WaitRunPaused",
    "WaitHost",
    "WaitSlot",
    "WaitRunnerStopped",
    "WaitUsageHold",
];

#[test]
fn every_variant_of_an_enum_with_fields_is_a_named_schema() {
    let api = api();
    for name in VARIANTS {
        schema(&api, name);
    }
    let queue_event = schema(&api, "QueueEvent");
    assert_eq!(queue_event["discriminator"]["propertyName"], "event");
    assert_eq!(
        queue_event["discriminator"]["mapping"]["queue.item_added"],
        "#/components/schemas/QueueEventQueueItemAdded"
    );
    assert_eq!(
        queue_event["discriminator"]["mapping"]["pool.granted"],
        "#/components/schemas/QueueEventPoolGranted"
    );
    assert_eq!(
        queue_event["discriminator"]["mapping"]["queue.being_fixed_ended"],
        "#/components/schemas/QueueEventQueueBeingFixedEnded"
    );
}

#[test]
fn the_item_retried_event_says_whether_a_person_retried() {
    let api = api();
    let retried = schema(&api, "QueueEventQueueItemRetried");
    assert_eq!(retried["properties"]["by_person"]["type"], "boolean");
    let required = retried["required"].as_array().cloned().unwrap_or_default();
    assert!(
        !required.contains(&json!("by_person")),
        "by_person reads as true when absent: {required:?}"
    );
}

#[test]
fn item_ref_and_placement_name_their_object_variants_and_keep_text_inline() {
    let api = api();
    for (variant, field) in [
        ("ItemRefItem", "item"),
        ("ItemRefExternal", "external"),
        ("PlacementBefore", "before"),
        ("PlacementAfter", "after"),
        ("PlacementBeforeUnstarted", "before_unstarted"),
    ] {
        let variant_schema = schema(&api, variant);
        assert_eq!(variant_schema["required"], json!([field]), "{variant}");
        assert!(
            variant_schema["properties"][field].is_object(),
            "{variant}.{field}"
        );
    }
    for (name, variants) in [
        ("ItemRef", &["ItemRefItem", "ItemRefExternal"][..]),
        (
            "Placement",
            &[
                "PlacementBefore",
                "PlacementAfter",
                "PlacementBeforeUnstarted",
            ][..],
        ),
    ] {
        let branches = schema(&api, name)["oneOf"].as_array().unwrap();
        for variant in variants {
            let reference = json!({ "$ref": format!("#/components/schemas/{variant}") });
            assert!(
                branches.contains(&reference),
                "{name} has no $ref to {variant}"
            );
        }
    }
    let placement = schema(&api, "Placement")["oneOf"].as_array().unwrap();
    for text in ["first", "last"] {
        let inline = |branch: &Value| {
            branch["type"] == "string"
                && branch["enum"]
                    .as_array()
                    .is_some_and(|e| e.contains(&json!(text)))
        };
        assert!(placement.iter().any(inline), "`{text}` is inline text");
    }
}

#[test]
fn an_option_of_a_named_type_is_any_of_or_a_plain_ref_when_left_out() {
    let api = api();
    let reference = |name: &str| format!("#/components/schemas/{name}");
    let nullable = |name: &str| json!([{ "$ref": reference(name) }, { "type": "null" }]);
    let not_required = |schema: &Value, field: &str| {
        let required = schema["required"].as_array().cloned().unwrap_or_default();
        !required.contains(&json!(field))
    };

    let after = schema(&api, "After");
    assert_eq!(
        after["properties"]["then"]["anyOf"],
        nullable("RetryOption")
    );
    assert_eq!(after["properties"]["phase"]["$ref"], reference("PhaseName"));
    assert!(not_required(after, "phase"));

    let item = schema(&api, "QueueItem_Ticket");
    for (field, target) in [("after", "After"), ("park", "Park"), ("claim", "Claim")] {
        assert_eq!(
            item["properties"][field]["anyOf"],
            nullable(target),
            "{field}"
        );
    }
    let base_conflict = &item["properties"]["base_conflict"];
    assert_eq!(base_conflict["$ref"], reference("BaseConflict"));
    assert!(not_required(item, "base_conflict"));

    let memo = schema(&api, "PhaseMemo");
    assert_eq!(
        memo["properties"]["starts"]["$ref"],
        reference("StartTries")
    );
    assert_eq!(
        memo["properties"]["gate_pool"]["$ref"],
        reference("PoolKey")
    );
    assert!(not_required(memo, "starts") && not_required(memo, "gate_pool"));

    let after_ended = schema(&api, "ParkReasonAfterEnded");
    let other_reason = &after_ended["properties"]["other_reason"];
    assert_eq!(other_reason["$ref"], reference("ParkReason"));
    assert!(not_required(after_ended, "other_reason"));
    let failed = schema(&api, "ParkReasonFailed");
    assert_eq!(
        failed["properties"]["phase"]["anyOf"],
        nullable("PhaseName")
    );

    let facts = schema(&api, "WaitFacts");
    for (field, target) in [
        ("after", "AfterStatus"),
        ("pool_line", "PoolLine"),
        ("usage_hold", "UsageHold"),
        ("pause", "Pause"),
        ("run_paused", "RunPause"),
    ] {
        assert_eq!(
            facts["properties"][field]["anyOf"],
            nullable(target),
            "{field}"
        );
    }
}

// The JSON of every variant, written as serde wrote it before the schemas were reshaped.

const ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const AT: &str = "2026-01-02T03:04:05Z";
const LATER: &str = "2026-01-02T04:04:05Z";

fn id() -> ItemId {
    ID.parse().unwrap()
}

fn at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap()
}

fn later() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 2, 4, 4, 5).unwrap()
}

fn agent() -> Claimant {
    Claimant::agent("runner-1")
}

fn agent_json() -> Value {
    json!({ "kind": "agent", "id": "runner-1" })
}

fn attempt() -> Attempt {
    Attempt {
        claimant: agent(),
        run_id: Some("run-1".into()),
        started: at(),
        ended: later(),
        end: AttemptEnd::Expired,
    }
}

fn attempt_json() -> Value {
    json!({
        "claimant": agent_json(),
        "run_id": "run-1",
        "started": AT,
        "ended": LATER,
        "end": { "end": "expired" },
    })
}

fn claim() -> Claim {
    Claim {
        item: id(),
        claimant: agent(),
        token: "tok".into(),
        generation: 1,
        lease_until: later(),
        since: at(),
        run_id: None,
    }
}

fn claim_json() -> Value {
    json!({
        "item": ID,
        "claimant": agent_json(),
        "token": "tok",
        "generation": 1,
        "lease_until": LATER,
        "since": AT,
        "run_id": null,
    })
}

#[test]
fn the_json_of_every_claim_enum_is_as_before() {
    let api = api();
    for (value, wire) in [
        (
            ClaimRefusal::Held {
                by: agent(),
                lease_until: later(),
            },
            json!({ "refusal": "held", "by": agent_json(), "lease_until": LATER }),
        ),
        (
            ClaimRefusal::AttemptsExhausted,
            json!({ "refusal": "attempts_exhausted" }),
        ),
        (ClaimRefusal::Parked, json!({ "refusal": "parked" })),
        (ClaimRefusal::Done, json!({ "refusal": "done" })),
        (
            ClaimRefusal::NotAdmitted {
                until: None,
                reason: "budget".into(),
            },
            json!({ "refusal": "not_admitted", "until": null, "reason": "budget" }),
        ),
        (
            ClaimRefusal::NotAdmitted {
                until: Some(later()),
                reason: "budget".into(),
            },
            json!({ "refusal": "not_admitted", "until": LATER, "reason": "budget" }),
        ),
    ] {
        assert_wire(&api, "ClaimRefusal", &value, wire);
    }

    assert_wire(
        &api,
        "ClaimOutcome",
        &ClaimOutcome::Granted(claim()),
        json!({ "granted": claim_json() }),
    );
    assert_wire(
        &api,
        "ClaimOutcome",
        &ClaimOutcome::Refused(ClaimRefusal::Parked),
        json!({ "refused": { "refusal": "parked" } }),
    );

    assert_wire(
        &api,
        "ClaimEnd",
        &ClaimEnd::Succeeded,
        json!({ "end": "succeeded" }),
    );
    assert_wire(
        &api,
        "ClaimEnd",
        &ClaimEnd::Failed { why: "boom".into() },
        json!({ "end": "failed", "why": "boom" }),
    );
    assert_wire(
        &api,
        "AttemptEnd",
        &AttemptEnd::Failed { why: "boom".into() },
        json!({ "end": "failed", "why": "boom" }),
    );
    assert_wire(
        &api,
        "AttemptEnd",
        &AttemptEnd::Expired,
        json!({ "end": "expired" }),
    );
}

#[test]
fn the_json_of_a_claim_call_writes_its_missing_parts_as_null() {
    let api = api();
    assert_wire(
        &api,
        "Claimed",
        &Claimed {
            outcome: ClaimOutcome::Refused(ClaimRefusal::Done),
            expired: None,
        },
        json!({ "outcome": { "refused": { "refusal": "done" } }, "expired": null }),
    );
    assert_wire(
        &api,
        "Claimed",
        &Claimed {
            outcome: ClaimOutcome::Granted(claim()),
            expired: Some(ClaimEnded {
                item: id(),
                claim: claim(),
                attempt: Some(attempt()),
                parked: None,
            }),
        },
        json!({
            "outcome": { "granted": claim_json() },
            "expired": {
                "item": ID,
                "claim": claim_json(),
                "attempt": attempt_json(),
                "parked": null,
            },
        }),
    );
}

#[test]
fn the_json_of_an_after_hold_and_its_status_is_as_before() {
    let api = api();
    // `phase` is left out when it is `None`; `then` is written as `null`.
    assert_wire(
        &api,
        "After",
        &After {
            item: id(),
            then: None,
            phase: None,
            since: at(),
        },
        json!({ "item": ID, "then": null, "since": AT }),
    );
    assert_wire(
        &api,
        "After",
        &After {
            item: id(),
            then: Some(RetryOption::StartOver),
            phase: Some("finish".into()),
            since: at(),
        },
        json!({ "item": ID, "then": { "option": "start_over" }, "phase": "finish", "since": AT }),
    );

    assert_wire(&api, "AfterStatus", &AfterStatus::Holding, json!("holding"));
    assert_wire(
        &api,
        "AfterStatus",
        &AfterStatus::Released,
        json!("released"),
    );
    assert_wire(
        &api,
        "AfterStatus",
        &AfterStatus::Ended(AfterEnd::OtherFailed),
        json!({ "ended": "other_failed" }),
    );
}

#[test]
fn the_json_of_every_park_reason_and_retry_option_is_as_before() {
    let api = api();
    for (value, wire) in [
        (
            ParkReason::Failed {
                phase: Some("run".into()),
                run_id: Some("run-1".into()),
                error: "boom".into(),
            },
            json!({ "reason": "failed", "phase": "run", "run_id": "run-1", "error": "boom" }),
        ),
        (
            ParkReason::Failed {
                phase: None,
                run_id: None,
                error: "boom".into(),
            },
            json!({ "reason": "failed", "phase": null, "run_id": null, "error": "boom" }),
        ),
        (
            ParkReason::NeedsPerson {
                phase: Some("check".into()),
                run_id: None,
                kind: "sign_off".into(),
                message: "sign it".into(),
            },
            json!({
                "reason": "needs_person",
                "phase": "check",
                "run_id": null,
                "kind": "sign_off",
                "message": "sign it",
            }),
        ),
        (
            ParkReason::AttemptsExhausted {
                attempts: vec![attempt()],
            },
            json!({ "reason": "attempts_exhausted", "attempts": [attempt_json()] }),
        ),
        // `other_reason` is left out when it is `None`.
        (
            ParkReason::AfterEnded {
                item: id(),
                end: AfterEnd::OtherLeft,
                reason: None,
            },
            json!({ "reason": "after_ended", "item": ID, "end": "other_left" }),
        ),
        (
            ParkReason::AfterEnded {
                item: id(),
                end: AfterEnd::OtherNeedsPerson,
                reason: Some(Box::new(ParkReason::Held {
                    note: "wait".into(),
                })),
            },
            json!({
                "reason": "after_ended",
                "item": ID,
                "end": "other_needs_person",
                "other_reason": { "reason": "held", "note": "wait" },
            }),
        ),
        (
            ParkReason::Held {
                note: "wait".into(),
            },
            json!({ "reason": "held", "note": "wait" }),
        ),
        (
            ParkReason::RunDied {
                phase: "run".into(),
                run_id: "run-1".into(),
                resumes: 3,
                last_error: None,
            },
            json!({ "reason": "run_died", "phase": "run", "run_id": "run-1", "resumes": 3 }),
        ),
        (
            ParkReason::RunDied {
                phase: "run".into(),
                run_id: "run-1".into(),
                resumes: 3,
                last_error: Some("gone".into()),
            },
            json!({
                "reason": "run_died",
                "phase": "run",
                "run_id": "run-1",
                "resumes": 3,
                "last_error": "gone",
            }),
        ),
    ] {
        assert_wire(&api, "ParkReason", &value, wire);
    }

    for (value, wire) in [
        (
            RetryOption::ResumeFrom {
                run_id: "run-1".into(),
                step: None,
            },
            json!({ "option": "resume_from", "run_id": "run-1", "step": null }),
        ),
        (
            RetryOption::ResumeFrom {
                run_id: "run-1".into(),
                step: Some("build".into()),
            },
            json!({ "option": "resume_from", "run_id": "run-1", "step": "build" }),
        ),
        (
            RetryOption::RunPhaseAgain,
            json!({ "option": "run_phase_again" }),
        ),
        (RetryOption::StartOver, json!({ "option": "start_over" })),
        (
            RetryOption::CloseAsDone,
            json!({ "option": "close_as_done" }),
        ),
    ] {
        assert_wire(&api, "RetryOption", &value, wire);
    }

    assert_wire(
        &api,
        "Park",
        &Park {
            reason: ParkReason::Held {
                note: "wait".into(),
            },
            options: vec![RetryOption::CloseAsDone],
            since: at(),
            being_fixed: None,
        },
        json!({
            "reason": { "reason": "held", "note": "wait" },
            "options": [{ "option": "close_as_done" }],
            "since": AT,
            "being_fixed": null,
        }),
    );
}

#[test]
fn the_json_of_every_placement_and_item_ref_is_as_before() {
    let api = api();
    for (value, wire) in [
        (Placement::Before(id()), json!({ "before": ID })),
        (Placement::After(id()), json!({ "after": ID })),
        (Placement::First, json!("first")),
        (Placement::Last, json!("last")),
        (
            Placement::BeforeUnstarted {
                preparatory: vec!["check".into()],
            },
            json!({ "before_unstarted": { "preparatory": ["check"] } }),
        ),
    ] {
        assert_wire(&api, "Placement", &value, wire);
    }

    assert_wire(&api, "ItemRef", &ItemRef::Item(id()), json!({ "item": ID }));
    assert_wire(
        &api,
        "ItemRef",
        &ItemRef::external("pr", "42"),
        json!({ "external": { "kind": "pr", "id": "42" } }),
    );
}

#[test]
fn the_json_of_every_remembered_outcome_and_removal_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "RememberedOutcome",
        &RememberedOutcome::Advance { note: None },
        json!({ "outcome": "advance" }),
    );
    assert_wire(
        &api,
        "RememberedOutcome",
        &RememberedOutcome::Advance {
            note: Some("read it".into()),
        },
        json!({ "outcome": "advance", "note": "read it" }),
    );
    assert_wire(
        &api,
        "RememberedOutcome",
        &RememberedOutcome::Park {
            kind: "questions".into(),
            reason: "which page?".into(),
        },
        json!({ "outcome": "park", "kind": "questions", "reason": "which page?" }),
    );

    assert_wire(
        &api,
        "RemoveOutcome",
        &RemoveOutcome::Removed,
        json!("removed"),
    );
    assert_wire(
        &api,
        "RemoveOutcome",
        &RemoveOutcome::Blocked(vec![RemoveBlock {
            item: id(),
            why: RemoveBlocked::Gone,
        }]),
        json!({ "blocked": [{ "item": ID, "why": { "blocked": "gone" } }] }),
    );
    for (value, wire) in [
        (RemoveBlocked::Gone, json!({ "blocked": "gone" })),
        (
            RemoveBlocked::Changed { revision: 4 },
            json!({ "blocked": "changed", "revision": 4 }),
        ),
        (
            RemoveBlocked::Claimed {
                by: agent(),
                lease_until: later(),
            },
            json!({ "blocked": "claimed", "by": agent_json(), "lease_until": LATER }),
        ),
    ] {
        assert_wire(&api, "RemoveBlocked", &value, wire);
    }
}

#[test]
fn the_json_of_every_phase_step_and_state_is_as_before() {
    let api = api();
    for (value, wire) in [
        (PhaseStep::Waiting, json!({ "kind": "waiting" })),
        (PhaseStep::Running, json!({ "kind": "running" })),
        (
            PhaseStep::Gated { gate: None },
            json!({ "kind": "gated", "gate": null }),
        ),
        (PhaseStep::Done, json!({ "kind": "done" })),
    ] {
        assert_wire(&api, "PhaseStep", &value, wire);
    }

    // `PhaseMemo` is `non_exhaustive`: read one, as a store does.
    let memo: PhaseMemo = serde_json::from_value(json!({ "fingerprint": "v1" })).unwrap();
    for (value, wire) in [
        (PhaseState::Pending, json!({ "state": "pending" })),
        // An empty memo is left out.
        (
            PhaseState::in_phase("run", PhaseStep::Running),
            json!({
                "state": "in_phase",
                "name": "run",
                "step": { "kind": "running" },
                "run_id": null,
                "resume": null,
            }),
        ),
        (
            PhaseState::InPhase {
                name: "run".into(),
                step: PhaseStep::Waiting,
                run_id: Some("run-1".into()),
                resume: Some(ResumeFrom {
                    run_id: "run-1".into(),
                    step: Some("build".into()),
                }),
                memo,
            },
            json!({
                "state": "in_phase",
                "name": "run",
                "step": { "kind": "waiting" },
                "run_id": "run-1",
                "resume": { "run_id": "run-1", "step": "build" },
                "memo": { "fingerprint": "v1", "forced": false, "parked": false },
            }),
        ),
        (
            PhaseState::Done {
                closed_by_person: true,
                at: at(),
            },
            json!({ "state": "done", "closed_by_person": true, "at": AT }),
        ),
    ] {
        assert_wire(&api, "PhaseState", &value, wire);
    }
}

#[test]
fn the_json_of_a_phase_memo_leaves_out_what_it_lacks() {
    let api = api();
    assert_wire(
        &api,
        "PhaseMemo",
        &PhaseMemo::default(),
        json!({ "forced": false, "parked": false }),
    );
    // `PhaseMemo` and `StartTries` are `non_exhaustive`: read them, as a store does.
    let starts: StartTries =
        serde_json::from_value(json!({ "failed": 2, "settled": true, "at": AT })).unwrap();
    let memo: PhaseMemo = serde_json::from_value(json!({
        "forced": true,
        "starts": starts,
        "gate_pool": "agent",
    }))
    .unwrap();
    assert_eq!(memo.starts.as_ref(), Some(&starts));
    assert_eq!(memo.gate_pool, Some(PoolKey::new("agent")));
    assert_wire(
        &api,
        "PhaseMemo",
        &memo,
        json!({
            "forced": true,
            "parked": false,
            "starts": { "failed": 2, "settled": true, "at": AT },
            "gate_pool": "agent",
        }),
    );
}

fn queue_item() -> QueueItem<Ticket> {
    QueueItem {
        id: id(),
        position: 1,
        payload: Ticket { number: 7 },
        phases: vec!["check".into(), "run".into()],
        phase: PhaseState::Pending,
        depends_on: vec![],
        after: None,
        park: None,
        claim: None,
        attempts: vec![],
        max_attempts: 1,
        unique_key: None,
        base_conflict: None,
        send_backs: vec![],
        claim_generation: 0,
        revision: 1,
        created_at: at(),
        updated_at: at(),
    }
}

#[test]
fn the_json_of_a_queue_item_writes_null_and_leaves_out_as_before() {
    let api = api();
    // `after`, `park` and `claim` are written as `null`; `base_conflict` is left out.
    assert_wire(
        &api,
        "QueueItem_Ticket",
        &queue_item(),
        json!({
            "id": ID,
            "position": 1,
            "payload": { "number": 7 },
            "phases": ["check", "run"],
            "phase": { "state": "pending" },
            "depends_on": [],
            "after": null,
            "park": null,
            "claim": null,
            "attempts": [],
            "max_attempts": 1,
            "claim_generation": 0,
            "revision": 1,
            "created_at": AT,
            "updated_at": AT,
        }),
    );
    let mut item = queue_item();
    item.depends_on = vec![ItemRef::external("pr", "42")];
    item.after = Some(After {
        item: id(),
        then: None,
        phase: None,
        since: at(),
    });
    item.claim = Some(claim());
    item.base_conflict = Some(BaseConflict {
        files: vec!["a.rs".into()],
        since: at(),
    });
    assert_wire(
        &api,
        "QueueItem_Ticket",
        &item,
        json!({
            "id": ID,
            "position": 1,
            "payload": { "number": 7 },
            "phases": ["check", "run"],
            "phase": { "state": "pending" },
            "depends_on": [{ "external": { "kind": "pr", "id": "42" } }],
            "after": { "item": ID, "then": null, "since": AT },
            "park": null,
            "claim": claim_json(),
            "attempts": [],
            "max_attempts": 1,
            "base_conflict": { "files": ["a.rs"], "since": AT },
            "claim_generation": 0,
            "revision": 1,
            "created_at": AT,
            "updated_at": AT,
        }),
    );
}

#[test]
fn the_json_of_every_wait_and_person_request_is_as_before() {
    let api = api();
    let parked = PersonRequest::Parked {
        reason: ParkReason::Held {
            note: "wait".into(),
        },
        options: vec![RetryOption::CloseAsDone],
    };
    let gate = PersonRequest::Gate {
        phase: "run".into(),
        gate: None,
    };
    assert_wire(
        &api,
        "PersonRequest",
        &parked,
        json!({
            "request": "parked",
            "reason": { "reason": "held", "note": "wait" },
            "options": [{ "option": "close_as_done" }],
        }),
    );
    assert_wire(
        &api,
        "PersonRequest",
        &gate,
        json!({ "request": "gate", "phase": "run", "gate": null }),
    );

    for (value, wire) in [
        (
            Wait::Person(parked),
            json!({
                "wait": "person",
                "request": "parked",
                "reason": { "reason": "held", "note": "wait" },
                "options": [{ "option": "close_as_done" }],
            }),
        ),
        (
            Wait::Person(gate),
            json!({ "wait": "person", "request": "gate", "phase": "run", "gate": null }),
        ),
        (
            Wait::BeingFixed(BeingFixed {
                note: "on it".into(),
                by: None,
                since: at(),
                until: later(),
            }),
            json!({
                "wait": "being_fixed",
                "note": "on it",
                "by": null,
                "since": AT,
                "until": LATER,
            }),
        ),
        (
            Wait::Blocker {
                blockers: vec![Blocker {
                    item: ItemRef::Item(id()),
                    label: "#1".into(),
                }],
            },
            json!({ "wait": "blocker", "blockers": [{ "item": { "item": ID }, "label": "#1" }] }),
        ),
        (
            Wait::After {
                item: id(),
                phase: None,
            },
            json!({ "wait": "after", "item": ID, "phase": null }),
        ),
        (
            Wait::After {
                item: id(),
                phase: Some("finish".into()),
            },
            json!({ "wait": "after", "item": ID, "phase": "finish" }),
        ),
        (
            Wait::BaseConflict(BaseConflict {
                files: vec!["a.rs".into()],
                since: at(),
            }),
            json!({ "wait": "base_conflict", "files": ["a.rs"], "since": AT }),
        ),
        (
            Wait::Paused {
                reason: "deploy".into(),
                since: at(),
            },
            json!({ "wait": "paused", "reason": "deploy", "since": AT }),
        ),
        (
            Wait::RunPaused(RunPause {
                run_id: "run-1".into(),
                by: "ann".into(),
                reason: None,
                since: AT.into(),
            }),
            json!({
                "wait": "run_paused",
                "run_id": "run-1",
                "by": "ann",
                "reason": null,
                "since": AT,
            }),
        ),
        (
            Wait::Host {
                reason: "not yet".into(),
            },
            json!({ "wait": "host", "reason": "not yet" }),
        ),
        (
            Wait::Slot {
                pool: PoolKey::new("agent"),
                place_in_line: Some(2),
            },
            json!({ "wait": "slot", "pool": "agent", "place_in_line": 2 }),
        ),
        (
            Wait::Slot {
                pool: PoolKey::new("agent"),
                place_in_line: None,
            },
            json!({ "wait": "slot", "pool": "agent", "place_in_line": null }),
        ),
        (Wait::RunnerStopped, json!({ "wait": "runner_stopped" })),
        (
            Wait::UsageHold(UsageHold {
                until: None,
                reason: "limit".into(),
            }),
            json!({ "wait": "usage_hold", "until": null, "reason": "limit" }),
        ),
    ] {
        assert_wire(&api, "Wait", &value, wire);
    }

    for (value, wire) in [
        (BlockerStatus::Done, json!({ "status": "done" })),
        (
            BlockerStatus::Open {
                label: "PR #4".into(),
            },
            json!({ "status": "open", "label": "PR #4" }),
        ),
        (BlockerStatus::Unknown, json!({ "status": "unknown" })),
    ] {
        assert_wire(&api, "BlockerStatus", &value, wire);
    }
}

#[test]
fn the_json_of_wait_facts_writes_its_missing_parts_as_null() {
    let api = api();
    assert_wire(
        &api,
        "WaitFacts",
        &WaitFacts::default(),
        json!({
            "blockers": [],
            "after": null,
            "pool_line": null,
            "runner": "running",
            "usage_hold": null,
            "pause": null,
            "host_hold": null,
            "run_paused": null,
        }),
    );
}

#[test]
fn the_json_of_every_host_answer_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "Admission",
        &Admission::Admitted,
        json!({ "admission": "admitted" }),
    );
    assert_wire(
        &api,
        "Admission",
        &Admission::Held {
            until: Some(later()),
            reason: "budget".into(),
        },
        json!({ "admission": "held", "until": LATER, "reason": "budget" }),
    );

    assert_wire(&api, "StartGate", &StartGate::Go, json!({ "gate": "go" }));
    assert_wire(
        &api,
        "StartGate",
        &StartGate::NotYet {
            reason: "freeze".into(),
        },
        json!({ "gate": "not_yet", "reason": "freeze" }),
    );

    for (value, wire) in [
        (RunVerdict::Default, json!({ "verdict": "default" })),
        // `note` is left out when `None`, and `remember` when it is `true`.
        (RunVerdict::advance(), json!({ "verdict": "advance" })),
        (
            RunVerdict::advance_with_note("looked"),
            json!({ "verdict": "advance", "note": "looked" }),
        ),
        (
            RunVerdict::advance_unremembered(),
            json!({ "verdict": "advance", "remember": false }),
        ),
        (
            RunVerdict::Park {
                kind: "hold_merge".into(),
                reason: "wait".into(),
            },
            json!({ "verdict": "park", "kind": "hold_merge", "reason": "wait" }),
        ),
        (
            RunVerdict::Fail {
                error: "boom".into(),
            },
            json!({ "verdict": "fail", "error": "boom" }),
        ),
        (RunVerdict::Wait, json!({ "verdict": "wait" })),
        (
            RunVerdict::send_back("check", "base_moved", "the base moved"),
            json!({
                "verdict": "send_back",
                "phase": "check",
                "reason": { "kind": "base_moved", "text": "the base moved", "start": "continue" },
            }),
        ),
    ] {
        assert_wire(&api, "RunVerdict", &value, wire);
    }

    for (value, wire) in [
        (StartVerdict::Default, json!({ "verdict": "default" })),
        (
            StartVerdict::Fail {
                error: "boom".into(),
            },
            json!({ "verdict": "fail", "error": "boom" }),
        ),
        (
            StartVerdict::Park {
                kind: "broken".into(),
                reason: "look".into(),
            },
            json!({ "verdict": "park", "kind": "broken", "reason": "look" }),
        ),
        (
            StartVerdict::Skip { note: None },
            json!({ "verdict": "skip" }),
        ),
        (
            StartVerdict::Skip {
                note: Some("not needed".into()),
            },
            json!({ "verdict": "skip", "note": "not needed" }),
        ),
    ] {
        assert_wire(&api, "StartVerdict", &value, wire);
    }

    for (value, wire) in [
        (
            ResumeReason::Granted {
                pool: PoolKey::new("agent"),
            },
            json!({ "reason": "granted", "pool": "agent" }),
        ),
        (ResumeReason::Died, json!({ "reason": "died" })),
        (
            ResumeReason::Retried { step: None },
            json!({ "reason": "retried", "step": null }),
        ),
        (
            ResumeReason::Retried {
                step: Some("build".into()),
            },
            json!({ "reason": "retried", "step": "build" }),
        ),
        (ResumeReason::Unpaused, json!({ "reason": "unpaused" })),
    ] {
        assert_wire(&api, "ResumeReason", &value, wire);
    }
}

#[test]
fn the_json_of_a_run_start_and_resume_writes_its_missing_places_as_null() {
    let api = api();
    assert_wire(
        &api,
        "RunStart",
        &RunStart {
            launch: PhaseLaunch {
                workflow: "ticket-to-pr".into(),
                inputs: Default::default(),
            },
            start_place: None,
            agent_pool: Some(PoolKey::new("agent")),
            pool_priority: 3,
            gate_place: None,
        },
        json!({
            "launch": { "workflow": "ticket-to-pr", "inputs": {} },
            "start_place": null,
            "agent_pool": "agent",
            "pool_priority": 3,
            "gate_place": null,
        }),
    );
    assert_wire(
        &api,
        "RunResume",
        &RunResume {
            reason: ResumeReason::Died,
            pool_priority: 0,
            agent_pool: None,
            start_place: None,
            gate_place: None,
        },
        json!({
            "reason": { "reason": "died" },
            "pool_priority": 0,
            "agent_pool": null,
            "start_place": null,
            "gate_place": null,
        }),
    );
}

fn lease() -> RunnerLease {
    RunnerLease {
        runner_id: "runner-1".into(),
        token: "tok".into(),
        generation: 2,
        lease_until: later(),
    }
}

fn lease_json() -> Value {
    json!({ "runner_id": "runner-1", "token": "tok", "generation": 2, "lease_until": LATER })
}

#[test]
fn the_json_of_every_runner_claim_and_beat_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "RunnerClaim",
        &RunnerClaim::Granted(lease()),
        json!({ "granted": lease_json() }),
    );
    let record = RunnerRecord {
        runner_id: "runner-1".into(),
        label: "host 1".into(),
        generation: 2,
        started_at: at(),
        heartbeat_at: at(),
        lease_until: later(),
        stopped_at: None,
        stop_requested: false,
        stop_delivered: false,
        holds: vec![],
        drop_holds_requested: false,
        start_holds: vec![],
        paused: Some(Pause::new("deploy", at()).allowing(PauseAllow::FinishPhases)),
    };
    assert_wire(
        &api,
        "RunnerClaim",
        &RunnerClaim::Held(record),
        json!({ "held": {
            "runner_id": "runner-1",
            "label": "host 1",
            "generation": 2,
            "started_at": AT,
            "heartbeat_at": AT,
            "lease_until": LATER,
            "stopped_at": null,
            "stop_requested": false,
            "stop_delivered": false,
            "holds": [],
            "drop_holds_requested": false,
            "start_holds": [],
            "paused": { "reason": "deploy", "since": AT, "until": null, "allow": "finish_phases" },
        } }),
    );
    assert_wire(
        &api,
        "RunnerBeat",
        &RunnerBeat {
            lease: lease(),
            stop_requested: false,
            drop_holds: true,
            paused: None,
        },
        json!({
            "lease": lease_json(),
            "stop_requested": false,
            "drop_holds": true,
            "paused": null,
        }),
    );
}

#[test]
fn the_json_of_every_queue_event_is_as_before() {
    let api = api();
    let phase = || PhaseName::new("run");
    let send_back: SendBack = serde_json::from_value(json!({
        "from": "finish",
        "to": "check",
        "run_id": "run-1",
        "at": AT,
        "reason": { "kind": "base_moved", "text": "the base moved", "start": "continue" },
        "counted": true,
    }))
    .unwrap();
    let events = [
        (
            QueueEvent::ItemAdded { item: id() },
            json!({ "event": "queue.item_added", "item": ID }),
        ),
        (
            QueueEvent::PhaseStarted {
                item: id(),
                phase: phase(),
                run_id: "run-1".into(),
            },
            json!({
                "event": "queue.phase_started",
                "item": ID,
                "phase": "run",
                "run_id": "run-1",
            }),
        ),
        (
            QueueEvent::PhaseDone {
                item: id(),
                phase: phase(),
            },
            json!({ "event": "queue.phase_done", "item": ID, "phase": "run" }),
        ),
        (
            QueueEvent::PhaseSkipped {
                item: id(),
                phase: phase(),
                run_id: None,
                error: "boom".into(),
                note: Some("skip it".into()),
            },
            json!({
                "event": "queue.phase_skipped",
                "item": ID,
                "phase": "run",
                "run_id": null,
                "error": "boom",
                "note": "skip it",
            }),
        ),
        (
            QueueEvent::PhaseReused {
                item: id(),
                phase: phase(),
                subject: "ticket-1".into(),
                fingerprint: "v1".into(),
                outcome: RememberedOutcome::Advance { note: None },
                run_id: Some("run-1".into()),
            },
            json!({
                "event": "queue.phase_reused",
                "item": ID,
                "phase": "run",
                "subject": "ticket-1",
                "fingerprint": "v1",
                "outcome": { "outcome": "advance" },
                "run_id": "run-1",
            }),
        ),
        (
            QueueEvent::PhaseRechecked {
                item: id(),
                phase: phase(),
                fingerprint: "v2".into(),
            },
            json!({
                "event": "queue.phase_rechecked",
                "item": ID,
                "phase": "run",
                "fingerprint": "v2",
            }),
        ),
        (
            QueueEvent::ItemGated {
                item: id(),
                phase: phase(),
                gate: None,
            },
            json!({ "event": "queue.item_gated", "item": ID, "phase": "run", "gate": null }),
        ),
        (
            QueueEvent::ItemParked {
                item: id(),
                reason: ParkReason::Held {
                    note: "wait".into(),
                },
                options: vec![RetryOption::StartOver, RetryOption::CloseAsDone],
            },
            json!({
                "event": "queue.item_parked",
                "item": ID,
                "reason": { "reason": "held", "note": "wait" },
                "options": [{ "option": "start_over" }, { "option": "close_as_done" }],
            }),
        ),
        (
            QueueEvent::BeingFixedEnded {
                item: id(),
                mark: BeingFixed {
                    note: "repairing the flaky test".into(),
                    by: Some("dana".into()),
                    since: at(),
                    until: later(),
                },
                reason: ParkReason::Failed {
                    phase: Some(phase()),
                    run_id: Some("run-1".into()),
                    error: "verify failed".into(),
                },
                options: vec![
                    RetryOption::ResumeFrom {
                        run_id: "run-1".into(),
                        step: None,
                    },
                    RetryOption::RunPhaseAgain,
                    RetryOption::StartOver,
                    RetryOption::CloseAsDone,
                ],
            },
            json!({
                "event": "queue.being_fixed_ended",
                "item": ID,
                "mark": {
                    "note": "repairing the flaky test",
                    "by": "dana",
                    "since": AT,
                    "until": LATER,
                },
                "reason": {
                    "reason": "failed",
                    "phase": "run",
                    "run_id": "run-1",
                    "error": "verify failed",
                },
                "options": [
                    { "option": "resume_from", "run_id": "run-1", "step": null },
                    { "option": "run_phase_again" },
                    { "option": "start_over" },
                    { "option": "close_as_done" },
                ],
            }),
        ),
        (
            QueueEvent::ItemSentBack {
                item: id(),
                from: "finish".into(),
                to: "check".into(),
                record: send_back,
            },
            json!({
                "event": "queue.item_sent_back",
                "item": ID,
                "from": "finish",
                "to": "check",
                "record": {
                    "from": "finish",
                    "to": "check",
                    "run_id": "run-1",
                    "at": AT,
                    "reason": {
                        "kind": "base_moved",
                        "text": "the base moved",
                        "start": "continue",
                    },
                    "counted": true,
                },
            }),
        ),
        (
            QueueEvent::ItemRetried {
                item: id(),
                option: RetryOption::RunPhaseAgain,
                by_person: true,
            },
            json!({
                "event": "queue.item_retried",
                "item": ID,
                "option": { "option": "run_phase_again" },
                "by_person": true,
            }),
        ),
        (
            QueueEvent::ItemRetried {
                item: id(),
                option: RetryOption::RunPhaseAgain,
                by_person: false,
            },
            json!({
                "event": "queue.item_retried",
                "item": ID,
                "option": { "option": "run_phase_again" },
                "by_person": false,
            }),
        ),
        (
            QueueEvent::ItemDone {
                item: id(),
                closed_by_person: false,
            },
            json!({ "event": "queue.item_done", "item": ID, "closed_by_person": false }),
        ),
        (
            QueueEvent::ItemRemoved { item: id() },
            json!({ "event": "queue.item_removed", "item": ID }),
        ),
        (
            QueueEvent::ClaimStarted {
                item: id(),
                claimant: Claimant::person("ann"),
            },
            json!({
                "event": "queue.claim_started",
                "item": ID,
                "claimant": { "kind": "person", "id": "ann" },
            }),
        ),
        (
            QueueEvent::ClaimEnded {
                item: id(),
                claimant: agent(),
                attempt: Some(attempt()),
            },
            json!({
                "event": "queue.claim_ended",
                "item": ID,
                "claimant": agent_json(),
                "attempt": attempt_json(),
            }),
        ),
        (
            QueueEvent::ClaimEnded {
                item: id(),
                claimant: agent(),
                attempt: None,
            },
            json!({
                "event": "queue.claim_ended",
                "item": ID,
                "claimant": agent_json(),
                "attempt": null,
            }),
        ),
        (
            QueueEvent::ItemsNotReady { items: vec![id()] },
            json!({ "event": "queue.items_not_ready", "items": [ID] }),
        ),
        (QueueEvent::Empty, json!({ "event": "queue.empty" })),
        (
            QueueEvent::PoolGranted {
                pool: PoolKey::new("agent"),
                holder: Holder::queue_item(ID, "run"),
                item: Some(id()),
            },
            json!({
                "event": "pool.granted",
                "pool": "agent",
                "holder": { "kind": "queue_item", "item_id": ID, "phase": "run" },
                "item": ID,
            }),
        ),
        (
            QueueEvent::PoolWaiting {
                pool: PoolKey::new("agent"),
                holder: Holder::run("run-2", "review"),
                item: None,
            },
            json!({
                "event": "pool.waiting",
                "pool": "agent",
                "holder": { "kind": "run", "run_id": "run-2", "step": "review" },
                "item": null,
            }),
        ),
        (
            QueueEvent::RunSuspended {
                run_id: "run-2".into(),
                pool: PoolKey::new("agent"),
                step: "review".into(),
                item: None,
            },
            json!({
                "event": "run.suspended",
                "run_id": "run-2",
                "pool": "agent",
                "step": "review",
                "item": null,
            }),
        ),
        (
            QueueEvent::RunResumed {
                run_id: "run-1".into(),
                reason: ResumeReason::Died,
                item: Some(id()),
            },
            json!({
                "event": "run.resumed",
                "run_id": "run-1",
                "reason": { "reason": "died" },
                "item": ID,
            }),
        ),
        (
            QueueEvent::RunnerStarted {
                runner: "runner-1".into(),
            },
            json!({ "event": "queue.runner_started", "runner": "runner-1" }),
        ),
        (
            QueueEvent::RunnerStopped {
                runner: "runner-1".into(),
            },
            json!({ "event": "queue.runner_stopped", "runner": "runner-1" }),
        ),
        (
            QueueEvent::Paused {
                runner: "runner-1".into(),
                reason: "deploy".into(),
                since: at(),
                until: None,
                allow: PauseAllow::FinishPhases,
            },
            json!({
                "event": "queue.paused",
                "runner": "runner-1",
                "reason": "deploy",
                "since": AT,
                "until": null,
                "allow": "finish_phases",
            }),
        ),
        (
            QueueEvent::Resumed {
                runner: "runner-1".into(),
            },
            json!({ "event": "queue.resumed", "runner": "runner-1" }),
        ),
    ];
    let mut names = std::collections::BTreeSet::new();
    for (value, wire) in events {
        names.insert(value.name());
        assert_wire(&api, "QueueEvent", &value, wire);
    }
    assert_eq!(names.len(), 25, "every event: {names:?}");
}

/// The plain text enums keep their values, and say a client must accept others.
#[test]
fn a_plain_enum_says_a_client_must_accept_a_value_it_doesnt_know() {
    let api = api();
    for name in [
        "AfterEnd",
        "ClaimantKind",
        "GateDeath",
        "PauseAllow",
        "RunnerState",
        "SendBackStart",
    ] {
        let description = schema(&api, name)["description"]
            .as_str()
            .unwrap_or_default();
        assert!(
            description.contains("A client must accept a value it doesn't know."),
            "{name}: {description}"
        );
    }
    assert_wire(&api, "ClaimantKind", &ClaimantKind::Person, json!("person"));
    assert_wire(&api, "GateDeath", &GateDeath::Resumed, json!("resumed"));
    assert_wire(&api, "RunnerState", &RunnerState::Stopped, json!("stopped"));
    assert_wire(&api, "SendBackStart", &SendBackStart::Fresh, json!("fresh"));
    assert_wire(
        &api,
        "PauseAllow",
        &PauseAllow::StartedRunsAndFinishPhases,
        json!("started_runs_and_finish_phases"),
    );
}
