//! The types a web API shows or takes have OpenAPI schemas (`utoipa` feature).

use runkon_ops::{
    CapacityReset, CapacitySet, Changes, HolderView, IdKind, PoolRef, PoolView, Refusal,
    RefusalCode, RefusedId, SetCapacity, Topic,
};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(
    CapacityReset,
    CapacitySet,
    Changes,
    HolderView,
    IdKind,
    PoolRef,
    PoolView,
    Refusal,
    RefusalCode,
    RefusedId,
    SetCapacity,
    Topic,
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
        "HolderView",
        "IdKind",
        "PoolRef",
        "PoolView",
        "Refusal",
        "RefusalCode",
        "RefusedId",
        "SetCapacity",
        "Topic",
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
            "capacity_too_large"
        ])
    );
    assert_eq!(schemas["Topic"]["enum"], serde_json::json!(["pools"]));
    let since = &schemas["HolderView"]["properties"]["since"];
    assert_eq!(since["format"], "date-time");
    let required = &schemas["SetCapacity"]["required"];
    assert_eq!(*required, serde_json::json!(["capacity"]));
}
