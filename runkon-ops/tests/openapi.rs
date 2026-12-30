//! The types a web API shows or takes have OpenAPI schemas (`utoipa` feature), with the
//! shapes a generated client needs, and their JSON is what it was (#505).

use std::path::Path;

use runkon_ops::{
    Added, AnswerGate, BaseConflictCleared, BeingFixedCleared, CancelRun, Cancelled, CapacityReset,
    CapacitySet, Changes, ClaimView, FanOutView, GateAnswerView, GateAnswered, GateChoice,
    GateDecision, GateView, HolderView, HoldsDropped, IdKind, ItemChanged, ItemFilter, ItemView,
    MarkBeingFixed, MoveItems, Moved, NeedsPerson, NextWait, NoAdd, PauseRequest, PauseRun, Paused,
    PoolRef, PoolView, QueueView, Refusal, RefusalCode, RefusedId, RemoveItems, Removed, ResumeRun,
    Resumed, RetryItem, RunDetail, RunPage, RunPaused, RunQuery, RunResumed, RunView, RunnerView,
    SetAfter, SetCapacity, StepGate, StepView, StopAsked, StopCancelled, Topic,
};
use runkon_test_support::openapi::{
    assert_lint_clean, assert_lists_every_type, assert_wire, resolve,
};
use serde_json::{json, Value};
use utoipa::openapi::schema::Schema;
use utoipa::openapi::RefOr;
use utoipa::{OpenApi, ToSchema};

#[derive(OpenApi)]
#[openapi(components(schemas(
    CapacityReset,
    CapacitySet,
    Changes,
    ClaimView,
    HolderView,
    HoldsDropped,
    IdKind,
    ItemFilter,
    MarkBeingFixed,
    MoveItems,
    Moved,
    NoAdd,
    PauseRequest,
    Paused,
    PoolRef,
    PoolView,
    Refusal,
    RefusalCode,
    RefusedId,
    RemoveItems,
    Resumed,
    RetryItem,
    RunnerView,
    SetAfter,
    SetCapacity,
    StopAsked,
    StopCancelled,
    Topic,
    RunPage,
    RunDetail,
    Cancelled,
    GateView,
    GateAnswered,
    AnswerGate,
    CancelRun,
    ResumeRun,
    PauseRun,
    RunPaused,
    RunQuery,
    RunView,
    StepView,
    StepGate,
    FanOutView,
    GateChoice,
    GateAnswerView,
    GateDecision,
    NextWait,
)))]
struct Api;

/// The description of every ops type with a schema: [`Api`], and the types generic over the
/// host's detail, which are named without it (`ItemView`), with [`TicketDetail`].
fn api() -> Value {
    let mut api = serde_json::to_value(Api::openapi()).unwrap();
    let components = api["components"]["schemas"].as_object_mut().unwrap();
    for schemas in [
        schemas_of::<QueueView<TicketDetail>>(),
        schemas_of::<Added<TicketDetail>>(),
        schemas_of::<Removed<TicketDetail>>(),
        schemas_of::<ItemChanged<TicketDetail>>(),
        schemas_of::<BeingFixedCleared<TicketDetail>>(),
        schemas_of::<BaseConflictCleared<TicketDetail>>(),
        schemas_of::<NeedsPerson<TicketDetail>>(),
        schemas_of::<RunResumed<TicketDetail>>(),
    ] {
        for (name, schema) in schemas.as_object().unwrap() {
            components.insert(name.clone(), schema.clone());
        }
    }
    api
}

/// `schemas` (a map of schemas by name) as a description, to follow its `$ref`s.
fn as_api(schemas: &Value) -> Value {
    json!({ "components": { "schemas": schemas } })
}

#[test]
fn the_schemas_have_the_shapes_a_generated_client_needs() {
    // `NoAdd` is an empty enum, `enum: []`: no value matches it, so there is no value a
    // client could have to accept, and the lint skips it.
    assert_lint_clean(&api());
}

#[test]
fn the_description_has_every_type_with_a_schema() {
    assert_lists_every_type(&api(), &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
}

#[test]
fn a_next_wait_is_a_named_variant_per_for_with_a_discriminator() {
    let api = api();
    let next = &api["components"]["schemas"]["NextWait"];
    let reference = |name: &str| format!("#/components/schemas/{name}");
    let variants = [
        ("gate", "NextWaitGate"),
        ("paused", "NextWaitPaused"),
        ("engine", "NextWaitEngine"),
        ("runner", "NextWaitRunner"),
        ("runner_stopped", "NextWaitRunnerStopped"),
        ("host", "NextWaitHost"),
    ];
    let one_of: Vec<Value> = variants
        .iter()
        .map(|(_, name)| json!({ "$ref": reference(name) }))
        .collect();
    assert_eq!(next["oneOf"], Value::Array(one_of));
    let mapping: serde_json::Map<String, Value> = variants
        .iter()
        .map(|(value, name)| (value.to_string(), json!(reference(name))))
        .collect();
    assert_eq!(
        next["discriminator"],
        json!({ "propertyName": "for", "mapping": mapping })
    );
    assert!(next["description"]
        .as_str()
        .unwrap()
        .contains("A client must accept a `for` it doesn't know."));
    for (value, name) in variants {
        let variant = resolve(&api, &reference(name));
        assert_eq!(
            variant["properties"]["for"]["enum"],
            json!([value]),
            "{name}"
        );
    }
}

#[test]
fn the_json_of_each_next_wait_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "NextWait",
        &NextWait::Gate {
            run_id: "run-1".into(),
            step_id: "step-1".into(),
        },
        json!({ "for": "gate", "run_id": "run-1", "step_id": "step-1" }),
    );
    for (value, wire) in [
        (NextWait::Paused, "paused"),
        (NextWait::Engine, "engine"),
        (NextWait::Runner, "runner"),
        (NextWait::RunnerStopped, "runner_stopped"),
        (NextWait::Host, "host"),
    ] {
        assert_wire(&api, "NextWait", &value, json!({ "for": wire }));
    }
}

/// A run's JSON, as [`RunView`] writes it.
fn run_json() -> Value {
    json!({
        "id": "run-1",
        "workflow_name": "ship",
        "workflow_title": null,
        "label": "ship",
        "status": "waiting",
        "parent_run_id": null,
        "started_at": "2026-01-02T03:04:05Z",
        "ended_at": null,
        "error": null,
        "result_summary": null,
        "waiting_on": null,
        "pause": null,
        "dry_run": false,
        "trigger": "manual",
        "iteration": 0,
        "total_duration_ms": null,
        "has_definition_snapshot": true,
        "held": false,
    })
}

/// An item's JSON, as [`ItemView`] writes it with a [`TicketDetail`].
fn item_json() -> Value {
    json!({
        "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "position": 1,
        "label": "Fix the build",
        "link": null,
        "phases": ["build"],
        "phase": { "state": "pending" },
        "next_phase": "build",
        "depends_on": [],
        "after": null,
        "park": null,
        "base_conflict": null,
        "send_backs": [],
        "claim": null,
        "attempts": [],
        "max_attempts": 3,
        "created_at": "2026-01-02T03:04:05Z",
        "updated_at": "2026-01-02T03:04:05Z",
        "wait": null,
        "detail": { "repo": "shop", "number": 7 },
    })
}

#[test]
fn the_json_of_each_run_resumed_is_as_before() {
    let api = api();
    for wire in [
        json!({
            "by": "runner",
            "changed": { "item": item_json(), "runner_live": true },
        }),
        json!({ "by": "host", "run": run_json() }),
        json!({ "by": "pause_taken_back", "run": run_json() }),
        json!({ "by": "unpaused", "run": run_json(), "item": "01ARZ3NDEKTSV4RRFFQ69G5FAV" }),
    ] {
        // The views can't be built outside the crate: read the value from its JSON, which
        // assert_wire writes again and checks against the schema.
        let value: RunResumed<TicketDetail> = serde_json::from_value(wire.clone()).unwrap();
        assert_wire(&api, "RunResumed", &value, wire);
    }
}

#[test]
fn a_phase_left_out_is_a_plain_ref_outside_required() {
    let api = api();
    assert_wire(
        &api,
        "SetAfter",
        &SetAfter::on("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
        json!({ "other": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "option": null }),
    );
    assert_wire(
        &api,
        "SetAfter",
        &SetAfter::on("01ARZ3NDEKTSV4RRFFQ69G5FAV").at_phase("review"),
        json!({ "other": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "option": null, "phase": "review" }),
    );
    let set_after = &api["components"]["schemas"]["SetAfter"];
    let phase = &set_after["properties"]["phase"];
    assert_eq!(phase["$ref"], "#/components/schemas/PhaseName", "{phase}");
    assert!(
        phase.get("oneOf").is_none() && phase.get("anyOf").is_none(),
        "{phase}"
    );
    let required = set_after["required"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(!required.contains(&json!("phase")), "{set_after}");
}

#[test]
fn an_option_written_as_null_is_any_of_its_schema_or_null() {
    let api = api();
    assert_wire(
        &api,
        "RetryItem",
        &RetryItem::default(),
        json!({ "option": null }),
    );
    let option = &api["components"]["schemas"]["RetryItem"]["properties"]["option"];
    assert_eq!(
        option["anyOf"],
        json!([{ "$ref": "#/components/schemas/RetryOption" }, { "type": "null" }]),
        "{option}"
    );
}

/// Every `$ref` in `json`.
fn refs<'a>(json: &'a serde_json::Value, found: &mut Vec<&'a str>) {
    match json {
        serde_json::Value::Object(fields) => {
            for (name, value) in fields {
                match value.as_str() {
                    Some(target) if name == "$ref" => found.push(target),
                    _ => refs(value, found),
                }
            }
        }
        serde_json::Value::Array(items) => items.iter().for_each(|item| refs(item, found)),
        _ => {}
    }
}

#[test]
fn every_view_request_result_and_refusal_has_a_schema() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let schemas = &api["components"]["schemas"];
    for name in [
        "CapacityReset",
        "CapacitySet",
        "Changes",
        "ClaimView",
        "HolderView",
        "HoldsDropped",
        "IdKind",
        "ItemFilter",
        "MarkBeingFixed",
        "MoveItems",
        "Moved",
        "NoAdd",
        "PauseRequest",
        "Paused",
        "PoolCapacity",
        "LiveCapacity",
        "PoolRef",
        "PoolView",
        "Refusal",
        "RefusalCode",
        "RefusedId",
        "RemoveItems",
        "Resumed",
        "RetryItem",
        "RunnerView",
        "SetAfter",
        "SetCapacity",
        "StopAsked",
        "StopCancelled",
        "Topic",
        "RunPage",
        "RunView",
        "RunDetail",
        "StepView",
        "StepGate",
        "FanOutView",
        "Cancelled",
        "GateView",
        "GateChoice",
        "GateAnswerView",
        "GateAnswered",
        "NextWait",
        "AnswerGate",
        "GateDecision",
        "CancelRun",
        "ResumeRun",
        "PauseRun",
        "RunPaused",
        "RunPauseRequest",
    ] {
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
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let schemas = &api["components"]["schemas"];
    assert_eq!(
        schemas["RefusalCode"]["enum"],
        serde_json::json!([
            "unknown_pool",
            "invalid_pool_id",
            "invalid_until",
            "capacity_too_large",
            "pool_unlimited",
            "item_not_found",
            "invalid_item_id",
            "anchor_not_found",
            "changed_meanwhile",
            "item_in_flight",
            "item_not_parked",
            "item_parked",
            "item_done",
            "no_after_hold",
            "option_not_offered",
            "stop_already_delivered",
            "not_allowed",
            "invalid_placement",
            "invalid_after",
            "invalid_pause",
            "invalid_request",
            "run_not_found",
            "run_ended",
            "run_not_resumable",
            "run_not_queued",
            "run_held",
            "run_cancelling",
            "step_not_found",
            "invalid_cursor",
            "invalid_limit",
            "gate_not_found",
            "gate_not_waiting",
            "gate_of_other_run",
            "gate_not_for_person",
            "step_id_missing",
            "unknown_selection",
            "invalid_send_back"
        ])
    );
    assert_eq!(
        schemas["Topic"]["enum"],
        serde_json::json!(["pools", "queue", "runs"])
    );
    let since = &schemas["HolderView"]["properties"]["since"];
    assert_eq!(since["format"], "date-time");
    // A holder may be a process outside any run.
    assert!(
        schemas["Holder"].to_string().contains("\"process\""),
        "{}",
        schemas["Holder"]
    );
    let required = &schemas["SetCapacity"]["required"];
    assert_eq!(*required, serde_json::json!(["capacity"]));

    // A pool's size is one value; the six fields it replaces are still there, deprecated.
    let view = &schemas["PoolView"]["properties"];
    assert_eq!(view["size"]["$ref"], "#/components/schemas/PoolCapacity");
    assert!(view["size"]["deprecated"].is_null());
    for old in [
        "capacity",
        "unlimited",
        "external",
        "default_capacity",
        "override_capacity",
        "override_until",
    ] {
        assert_eq!(view[old]["deprecated"], true, "PoolView.{old}");
    }

    // A request's optional fields aren't required.
    let required = &schemas["SetAfter"]["required"];
    assert_eq!(*required, serde_json::json!(["other"]));
    assert!(schemas["RetryItem"]["required"].is_null());
    let required = &schemas["PauseRequest"]["required"];
    assert_eq!(*required, serde_json::json!(["reason"]));
    // A host that adds nothing takes no request: no value fits.
    assert_eq!(schemas["NoAdd"]["enum"], serde_json::json!([]));
}

#[test]
fn the_change_results_have_schemas_with_the_hosts_detail() {
    let added = schemas_of::<Added<TicketDetail>>();
    let removed = schemas_of::<Removed<TicketDetail>>();
    let changed = schemas_of::<ItemChanged<TicketDetail>>();
    let cleared = schemas_of::<BeingFixedCleared<TicketDetail>>();
    let unmarked = schemas_of::<BaseConflictCleared<TicketDetail>>();
    for (schemas, names) in [
        (
            &added,
            &["Added", "AddedItem", "ItemView", "TicketDetail"][..],
        ),
        (&removed, &["Removed", "ItemView", "TicketDetail"][..]),
        (&changed, &["ItemChanged", "ItemView", "TicketDetail"][..]),
        (
            &cleared,
            &["BeingFixedCleared", "ItemView", "TicketDetail"][..],
        ),
        (
            &unmarked,
            &[
                "BaseConflictCleared",
                "ItemView",
                "BaseConflict",
                "TicketDetail",
            ][..],
        ),
    ] {
        for name in names {
            assert!(schemas[*name].is_object(), "{name} has no schema");
        }
        assert_eq!(
            schemas["ItemView"]["properties"]["detail"]["$ref"],
            "#/components/schemas/TicketDetail"
        );
        let mut found = Vec::new();
        refs(schemas, &mut found);
        for target in found {
            let name = target.trim_start_matches("#/components/schemas/");
            assert!(schemas[name].is_object(), "{target} leads nowhere");
        }
    }
    for (schemas, name) in [
        (&added, "Added"),
        (&removed, "Removed"),
        (&changed, "ItemChanged"),
        (&cleared, "BeingFixedCleared"),
        (&unmarked, "BaseConflictCleared"),
    ] {
        let required = schemas[name]["required"].as_array().unwrap();
        assert!(
            required.contains(&serde_json::json!("runner_live")),
            "{name}"
        );
    }
}

#[test]
fn a_resume_result_is_the_runners_or_the_hosts() {
    let schemas = schemas_of::<RunResumed<TicketDetail>>();
    for name in [
        "RunResumed",
        "ItemChanged",
        "ItemView",
        "RunView",
        "TicketDetail",
    ] {
        assert!(schemas[name].is_object(), "{name} has no schema");
    }
    let mut found = Vec::new();
    refs(&schemas, &mut found);
    for target in found {
        let name = target.trim_start_matches("#/components/schemas/");
        assert!(schemas[name].is_object(), "{target} leads nowhere");
    }
    // Each variant is a named schema: follow the `$ref`s of the `oneOf`.
    let api = as_api(&schemas);
    let variants: Vec<&Value> = schemas["RunResumed"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .map(|branch| resolve(&api, branch["$ref"].as_str().unwrap()))
        .collect();
    let tags: Vec<Option<&str>> = variants
        .iter()
        .map(|variant| variant["properties"]["by"]["enum"][0].as_str())
        .collect();
    assert_eq!(
        tags,
        [
            Some("runner"),
            Some("host"),
            Some("pause_taken_back"),
            Some("unpaused")
        ]
    );
    let reference = |name: &str| format!("#/components/schemas/{name}");
    assert_eq!(
        schemas["RunResumed"]["discriminator"],
        json!({
            "propertyName": "by",
            "mapping": {
                "runner": reference("RunResumedRunner"),
                "host": reference("RunResumedHost"),
                "pause_taken_back": reference("RunResumedPauseTakenBack"),
                "unpaused": reference("RunResumedUnpaused"),
            },
        })
    );
    assert!(schemas["RunResumed"]["description"]
        .as_str()
        .unwrap()
        .contains("A client must accept a `by` it doesn't know."));
    assert_eq!(
        variants[0]["properties"]["changed"]["$ref"],
        "#/components/schemas/ItemChanged"
    );
    assert_eq!(
        variants[1]["properties"]["run"]["$ref"],
        "#/components/schemas/RunView"
    );
    for variant in variants {
        let required = variant["required"].as_array().unwrap();
        assert!(required.contains(&serde_json::json!("by")), "{variant}");
    }
    // The body's host value is optional.
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let resume = &api["components"]["schemas"]["ResumeRun"];
    assert!(resume["properties"]["host"].is_object(), "{resume}");
    assert!(resume["required"].is_null(), "{resume}");
}

/// A host's detail.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[allow(dead_code)]
struct TicketDetail {
    repo: String,
    number: u32,
}

/// Another host's detail.
#[derive(serde::Serialize, utoipa::ToSchema)]
#[allow(dead_code)]
struct MessageDetail {
    words: usize,
}

/// The schemas of `T` and of every type in it, as an OpenAPI description would have them.
fn schemas_of<T: ToSchema>() -> serde_json::Value {
    let mut schemas: Vec<(String, RefOr<Schema>)> = vec![(T::name().into_owned(), T::schema())];
    T::schemas(&mut schemas);
    let map: serde_json::Map<String, serde_json::Value> = schemas
        .into_iter()
        .map(|(name, schema)| (name, serde_json::to_value(schema).unwrap()))
        .collect();
    serde_json::Value::Object(map)
}

#[test]
fn the_queue_views_have_schemas_with_the_hosts_detail() {
    for (detail, field) in [("TicketDetail", "repo"), ("MessageDetail", "words")] {
        let schemas = match detail {
            "TicketDetail" => schemas_of::<QueueView<TicketDetail>>(),
            _ => schemas_of::<QueueView<MessageDetail>>(),
        };
        for name in [
            "QueueView",
            "ItemView",
            "RunnerView",
            "ClaimView",
            "Wait",
            "BaseConflict",
            "SendBack",
            "SendBackReason",
            "Pause",
            detail,
        ] {
            assert!(schemas[name].is_object(), "{name} has no schema");
        }
        let item = &schemas["ItemView"];
        assert_eq!(
            item["properties"]["detail"]["$ref"],
            format!("#/components/schemas/{detail}")
        );
        assert!(item["required"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("detail")));
        assert!(schemas[detail]["properties"][field].is_object());
        assert_eq!(
            item["properties"]["send_backs"]["items"]["$ref"],
            "#/components/schemas/SendBack"
        );
        assert_eq!(
            schemas["QueueView"]["properties"]["items"]["items"]["$ref"],
            "#/components/schemas/ItemView"
        );

        // Every reference leads to a schema that is there.
        let mut found = Vec::new();
        refs(&schemas, &mut found);
        for target in found {
            let name = target.trim_start_matches("#/components/schemas/");
            assert!(schemas[name].is_object(), "{target} leads nowhere");
        }
    }
}

#[test]
fn the_views_never_describe_a_token() {
    let schemas = schemas_of::<ItemView<TicketDetail>>();
    for name in ["ItemView", "ClaimView"] {
        let properties = schemas[name]["properties"].as_object().unwrap();
        assert!(!properties.contains_key("token"), "{name}");
        assert!(!properties.contains_key("generation"), "{name}");
    }
    let runner = schemas_of::<RunnerView>();
    let properties = runner["RunnerView"]["properties"].as_object().unwrap();
    assert!(!properties.contains_key("generation"));
}

#[test]
fn the_runs_have_schemas_without_the_lease_token() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let schemas = &api["components"]["schemas"];
    let run = schemas["RunView"]["properties"]
        .as_object()
        .expect("properties");
    for hidden in [
        "owner_token",
        "lease_until",
        "generation",
        "inputs",
        "definition_snapshot",
    ] {
        assert!(!run.contains_key(hidden), "RunView shows {hidden}");
    }
    assert!(run.contains_key("held"));
    let required = &schemas["AnswerGate"]["required"];
    assert_eq!(*required, serde_json::json!(["decision"]));
    assert_eq!(
        schemas["GateDecision"]["enum"],
        serde_json::json!(["approve", "reject"])
    );
    assert!(schemas["Refusal"]["properties"]["status"].is_object());
}

#[test]
fn what_needs_a_person_has_a_schema_with_the_hosts_detail() {
    let schemas = schemas_of::<NeedsPerson<TicketDetail>>();
    for name in [
        "NeedsPerson",
        "PersonTask",
        "GateView",
        "ItemView",
        "TicketDetail",
    ] {
        assert!(schemas[name].is_object(), "{name} has no schema");
    }
    let mut found = Vec::new();
    refs(&schemas, &mut found);
    for target in found {
        let name = target.trim_start_matches("#/components/schemas/");
        assert!(schemas[name].is_object(), "{target} leads nowhere");
    }
}
