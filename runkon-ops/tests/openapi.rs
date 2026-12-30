//! The types a web API shows or takes have OpenAPI schemas (`utoipa` feature).

use runkon_ops::{
    Added, AnswerGate, BaseConflictCleared, BeingFixedCleared, CancelRun, Cancelled, CapacityReset,
    CapacitySet, Changes, ClaimView, GateAnswered, GateView, HolderView, HoldsDropped, IdKind,
    ItemChanged, ItemFilter, ItemView, MarkBeingFixed, MoveItems, Moved, NeedsPerson, NoAdd,
    PauseRequest, PauseRun, Paused, PoolRef, PoolView, QueueView, Refusal, RefusalCode, RefusedId,
    RemoveItems, Removed, ResumeRun, Resumed, RetryItem, RunDetail, RunPage, RunPaused, RunResumed,
    RunnerView, SetAfter, SetCapacity, StopAsked, StopCancelled, Topic,
};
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
)))]
struct Api;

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
    let variants = schemas["RunResumed"]["oneOf"].as_array().unwrap();
    let tags: Vec<Option<&str>> = variants
        .iter()
        .map(|variant| variant["properties"]["by"]["enum"][0].as_str())
        .collect();
    assert_eq!(tags, [Some("runner"), Some("host")]);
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
#[derive(serde::Serialize, utoipa::ToSchema)]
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
