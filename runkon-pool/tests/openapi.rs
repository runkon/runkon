//! The `DateTime` fields have date-time string schemas, a pool's size is one value with a
//! schema per kind, a spec keeps its JSON form, a holder may be a process, and the schemas
//! have the shapes a generated client needs (`utoipa` feature).

use std::path::Path;

use chrono::{TimeZone, Utc};
use runkon_pool::{
    Holder, LiveCapacity, Place, PoolCapacity, PoolId, PoolKey, PoolSize, PoolSpec, PoolStatus,
    Waiter,
};
use runkon_test_support::openapi::{assert_lint_clean, assert_lists_every_type, assert_wire};
use serde_json::{json, Value};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(
    Holder,
    LiveCapacity,
    Place,
    PoolCapacity,
    PoolId,
    PoolKey,
    PoolSize,
    PoolSpec,
    PoolStatus,
    Waiter
)))]
struct Api;

fn api() -> Value {
    serde_json::to_value(Api::openapi()).unwrap()
}

#[test]
fn the_schemas_have_the_shapes_a_generated_client_needs() {
    assert_lint_clean(&api());
}

#[test]
fn the_description_has_every_type_with_a_schema() {
    assert_lists_every_type(&api(), &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
}

#[test]
fn a_holder_is_a_named_variant_per_kind_with_a_discriminator() {
    let api = api();
    let schemas = &api["components"]["schemas"];
    let holder = &schemas["Holder"];
    let reference = |name: &str| format!("#/components/schemas/{name}");
    assert_eq!(
        holder["oneOf"],
        json!([
            { "$ref": reference("HolderRun") },
            { "$ref": reference("HolderQueueItem") },
            { "$ref": reference("HolderProcess") },
        ])
    );
    assert_eq!(
        holder["discriminator"],
        json!({
            "propertyName": "kind",
            "mapping": {
                "run": reference("HolderRun"),
                "queue_item": reference("HolderQueueItem"),
                "process": reference("HolderProcess"),
            },
        })
    );
    assert!(holder["description"]
        .as_str()
        .unwrap()
        .contains("A client must accept a `kind` it doesn't know."));
    for (variant, kind, fields) in [
        ("HolderRun", "run", ["run_id", "step"]),
        ("HolderQueueItem", "queue_item", ["item_id", "phase"]),
        ("HolderProcess", "process", ["id", "label"]),
    ] {
        let schema = &schemas[variant];
        assert_eq!(schema["type"], "object", "{variant}");
        assert_eq!(
            schema["properties"]["kind"]["enum"],
            json!([kind]),
            "{variant}"
        );
        let mut required: Vec<&str> = schema["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n.as_str().unwrap())
            .collect();
        required.sort();
        let mut expected = vec!["kind", fields[0], fields[1]];
        expected.sort();
        assert_eq!(required, expected, "{variant}");
        for field in fields {
            assert_eq!(
                schema["properties"][field]["type"], "string",
                "{variant}.{field}"
            );
        }
    }
}

#[test]
fn the_json_of_each_holder_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "Holder",
        &Holder::run("run-1", "build"),
        json!({ "kind": "run", "run_id": "run-1", "step": "build" }),
    );
    assert_wire(
        &api,
        "Holder",
        &Holder::queue_item("item-1", "merge"),
        json!({ "kind": "queue_item", "item_id": "item-1", "phase": "merge" }),
    );
    assert_wire(
        &api,
        "Holder",
        &Holder::Process {
            id: "p-1".into(),
            label: "make".into(),
        },
        json!({ "kind": "process", "id": "p-1", "label": "make" }),
    );
}

#[test]
fn sized_by_is_any_of_a_key_or_null_and_null_on_the_wire() {
    let api = api();
    let sized_by = &api["components"]["schemas"]["PoolStatus"]["properties"]["sized_by"];
    assert_eq!(
        sized_by["anyOf"],
        json!([{ "$ref": "#/components/schemas/PoolKey" }, { "type": "null" }])
    );
    let at = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
    let mut status = PoolStatus {
        pool: PoolKey::new("agent"),
        size: PoolCapacity::Limited {
            places: 2,
            default: Some(2),
            live: None,
        },
        sized_by: None,
        places: vec![],
        waiters: vec![Waiter {
            holder: Holder::run("run-1", "build"),
            priority: 0,
            waiting_since: at,
            lease_until: None,
        }],
    };
    let wire = |sized_by: Value| {
        json!({
            "pool": "agent",
            "size": { "kind": "limited", "places": 2, "default": 2, "live": null },
            "sized_by": sized_by,
            "places": [],
            "waiters": [{
                "holder": { "kind": "run", "run_id": "run-1", "step": "build" },
                "priority": 0,
                "waiting_since": "2026-01-02T03:04:05Z",
                "lease_until": null,
            }],
        })
    };
    assert_wire(&api, "PoolStatus", &status, wire(Value::Null));
    status.sized_by = Some(PoolKey::new("agent"));
    assert_wire(&api, "PoolStatus", &status, wire(json!("agent")));
}

#[test]
fn date_time_fields_are_date_time_strings() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let field = |ty: &str, name: &str| -> Value {
        api["components"]["schemas"][ty]["properties"][name].clone()
    };
    for (ty, name) in [
        ("Place", "lease_until"),
        ("Place", "granted_at"),
        ("Waiter", "waiting_since"),
    ] {
        let schema = field(ty, name);
        assert_eq!(schema["type"], "string", "{ty}.{name}");
        assert_eq!(schema["format"], "date-time", "{ty}.{name}");
    }
    let until = field("LiveCapacity", "until");
    assert_eq!(until["type"], json!(["string", "null"]));
    assert_eq!(until["format"], "date-time");
}

#[test]
fn size_is_one_value_with_a_schema_per_kind() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let schema = |ty: &str| api["components"]["schemas"][ty].clone();
    for ty in ["PoolStatus", "PoolSize"] {
        let s = schema(ty);
        assert_eq!(
            s["properties"]["size"]["$ref"], "#/components/schemas/PoolCapacity",
            "{ty}"
        );
        for old in [
            "capacity",
            "unlimited",
            "external",
            "default_capacity",
            "override_capacity",
            "override_until",
        ] {
            assert!(s["properties"].get(old).is_none(), "{ty}.{old}");
        }
    }
    let capacity = schema("PoolCapacity");
    let variants: Vec<Value> = capacity["oneOf"]
        .as_array()
        .expect("one schema per kind")
        .iter()
        .map(|v| runkon_test_support::openapi::resolve(&api, v["$ref"].as_str().unwrap()).clone())
        .collect();
    let kind = |v: &Value| v["properties"]["kind"]["enum"][0].clone();
    let kinds: Vec<Value> = variants.iter().map(kind).collect();
    assert_eq!(
        kinds,
        [
            json!("limited"),
            json!("unlimited"),
            json!("external"),
            json!("not_configured")
        ]
    );
    let limited = &variants[0];
    let required = limited["required"].as_array().expect("required fields");
    for name in ["kind", "places", "default", "live"] {
        assert!(
            required.contains(&json!(name)),
            "limited.{name} is required"
        );
    }
    let description = capacity["description"].as_str().expect("a description");
    assert!(
        description.contains("must accept a `kind` it doesn't know"),
        "{description}"
    );
    assert_eq!(schema("Place")["properties"]["external"]["type"], "boolean");
}

#[test]
fn a_spec_keeps_its_json_form() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let spec = &api["components"]["schemas"]["PoolSpec"];
    assert_eq!(spec["properties"]["capacity"]["type"], "integer");
    for name in ["unlimited", "external"] {
        assert_eq!(spec["properties"][name]["type"], "boolean", "{name}");
    }
}

#[test]
fn a_holder_may_be_a_process_and_a_waiter_has_an_optional_lease() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let schemas = &api["components"]["schemas"];
    let variants = schemas["Holder"]["oneOf"]
        .as_array()
        .expect("one schema per kind");
    let process = variants
        .iter()
        .map(|v| runkon_test_support::openapi::resolve(&api, v["$ref"].as_str().unwrap()))
        .find(|v| v.to_string().contains("\"process\""))
        .expect("a process variant");
    for field in ["id", "label"] {
        assert_eq!(process["properties"][field]["type"], "string", "{field}");
    }
    let lease = &schemas["Waiter"]["properties"]["lease_until"];
    assert_eq!(lease["type"], json!(["string", "null"]));
    assert_eq!(lease["format"], "date-time");
}
