//! The `DateTime` fields have date-time string schemas, a pool's size is one value with a
//! schema per kind, a spec keeps its JSON form, and a holder may be a process (`utoipa`
//! feature).

use runkon_pool::{
    Holder, LiveCapacity, Place, PoolCapacity, PoolSize, PoolSpec, PoolStatus, Waiter,
};
use serde_json::{json, Value};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(
    Holder,
    LiveCapacity,
    Place,
    PoolCapacity,
    PoolSize,
    PoolSpec,
    PoolStatus,
    Waiter
)))]
struct Api;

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
    let variants = capacity["oneOf"].as_array().expect("one schema per kind");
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
        .find(|v| v.to_string().contains("\"process\""))
        .expect("a process variant");
    for field in ["id", "label"] {
        assert_eq!(process["properties"][field]["type"], "string", "{field}");
    }
    let lease = &schemas["Waiter"]["properties"]["lease_until"];
    assert_eq!(lease["type"], json!(["string", "null"]));
    assert_eq!(lease["format"], "date-time");
}
