//! The `DateTime` fields have date-time string schemas, an unlimited pool's capacity is
//! null, and a holder may be a process (`utoipa` feature).

use runkon_pool::{Holder, Place, PoolSize, PoolStatus, Waiter};
use serde_json::{json, Value};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(Holder, Place, PoolSize, PoolStatus, Waiter)))]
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
    for ty in ["PoolStatus", "PoolSize"] {
        let schema = field(ty, "override_until");
        assert_eq!(schema["type"], json!(["string", "null"]), "{ty}");
        assert_eq!(schema["format"], "date-time", "{ty}");
    }
}

#[test]
fn capacity_is_nullable_and_the_kinds_are_booleans() {
    let api = serde_json::to_value(Api::openapi()).unwrap();
    let schema = |ty: &str| api["components"]["schemas"][ty].clone();
    for ty in ["PoolStatus", "PoolSize"] {
        let s = schema(ty);
        assert_eq!(
            s["properties"]["capacity"]["type"],
            json!(["integer", "null"]),
            "{ty}"
        );
        for name in ["unlimited", "external"] {
            assert_eq!(s["properties"][name]["type"], "boolean", "{ty}.{name}");
        }
    }
    assert_eq!(schema("Place")["properties"]["external"]["type"], "boolean");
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
