//! The `DateTime` fields have date-time string schemas, and an unlimited pool's capacity is
//! null (`utoipa` feature).

use runkon_pool::{Place, PoolSize, PoolStatus, Waiter};
use serde_json::{json, Value};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(Place, PoolSize, PoolStatus, Waiter)))]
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
