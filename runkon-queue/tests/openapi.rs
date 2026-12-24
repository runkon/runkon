//! The serializable types have OpenAPI schemas (`utoipa` feature).

use runkon_queue::{
    Admission, After, AfterEnd, AfterStatus, Attempt, AttemptEnd, BeingFixed, Blocker,
    BlockerStatus, Claim, ClaimEnd, ClaimEnded, ClaimOutcome, ClaimRefusal, Claimant, ClaimantKind,
    Claimed, GateDeath, ItemId, ItemLabel, ItemRef, ItemRevision, NewItem, Park, ParkReason, Pause,
    PauseAllow, PersonRequest, PhaseDef, PhaseLaunch, PhaseMemo, PhaseName, PhaseState, PhaseStep,
    Placement, PoolHold, PoolLine, QueueEvent, QueueItem, RememberedOutcome, RememberedResult,
    RemoveBlock, RemoveBlocked, RemoveOutcome, ResumeFrom, ResumeReason, RetryOption, RunPause,
    RunResume, RunStart, RunVerdict, RunnerBeat, RunnerClaim, RunnerInfo, RunnerLease,
    RunnerRecord, RunnerState, SendBack, SendBackReason, SendBackStart, StartGate, StartHold,
    StartTries, StartVerdict, StoredItem, UsageHold, Wait, WaitFacts,
};
use serde_json::{json, Value};
use utoipa::{OpenApi, ToSchema};

/// A host's payload.
#[derive(ToSchema)]
#[allow(dead_code)]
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

/// Every `$ref` in `json`.
fn refs<'a>(json: &'a Value, found: &mut Vec<&'a str>) {
    match json {
        Value::Object(fields) => {
            for (name, value) in fields {
                match value.as_str() {
                    Some(target) if name == "$ref" => found.push(target),
                    _ => refs(value, found),
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| refs(item, found)),
        _ => {}
    }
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
    let nested = |reason: &Value| reason["properties"]["other_reason"].is_object();
    assert!(reasons.iter().any(nested), "the field's serialized name");
}

/// An item as a store returns it, with a JSON payload.
#[test]
fn a_stored_item_has_a_schema() {
    let mut found = Vec::new();
    StoredItem::schemas(&mut found);
    assert!(found.iter().any(|(name, _)| name == "PhaseState"));
}
