//! The OpenAPI description says what the router does: the same statuses and codes, no more
//! and no fewer, and bodies that match their schemas.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::Body;
use axum::http::Request;
use axum::Router;
use chrono::{DateTime, Utc};
use common::{
    disk_error, empty, full_queue_ops_with, json_request, request, send, working_ops,
    working_queue_ops, Events, Fixed, Reply, BUSY_ITEM, DONE_ITEM, NO_ITEM, OPEN_ITEM, PARKED_ITEM,
};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_http::{openapi, read_only, with_changes, Actor, Denied, HttpConfig, Ops};
use runkon_ops::RunOps;
use runkon_pool::{InMemoryPoolStore, PoolSpec};
use serde_json::{json, Value};

/// An operation, a status, and the `code` if it is an error.
type Answer = (String, u16, Option<String>);

/// Each described operation as its id, method and path.
fn operations(api: &Value) -> Vec<(String, String, String)> {
    let mut found = Vec::new();
    for (path, methods) in api["paths"].as_object().unwrap() {
        for (method, operation) in methods.as_object().unwrap() {
            let id = operation["operationId"].as_str().unwrap().to_string();
            found.push((id, method.to_uppercase(), path.clone()));
        }
    }
    found
}

/// Every answer the description lists: an error's codes are the names of its examples.
fn described(api: &Value) -> BTreeSet<Answer> {
    let mut found = BTreeSet::new();
    for (id, method, path) in operations(api) {
        let responses = &api["paths"][&path][method.to_lowercase()]["responses"];
        for (status, response) in responses.as_object().unwrap() {
            let status: u16 = status.parse().unwrap();
            match response["content"]["application/json"]["examples"].as_object() {
                Some(examples) => {
                    for code in examples.keys() {
                        found.insert((id.clone(), status, Some(code.clone())));
                    }
                }
                None => {
                    found.insert((id.clone(), status, None));
                }
            }
        }
    }
    found
}

/// The bodies of [`requests`]: between them, every route's refusals, on the queue of
/// [`full_queue_ops_with`].
fn bodies() -> Vec<Value> {
    let until = Utc::now() + chrono::Duration::hours(1);
    let option = |name: &str| json!({ "option": name });
    vec![
        // The pools.
        json!({ "capacity": 2 }),
        json!({ "capacity": 2, "until": until }),
        // Adding: one, one the host can't read, one it refuses, and next to no item.
        json!({ "items": [{ "number": 9 }] }),
        json!({ "items": [{ "nope": 1 }] }),
        json!({ "items": [{ "number": 0 }] }),
        json!({ "items": [{ "number": 9 }], "place": { "before": NO_ITEM } }),
        // Moving.
        json!({ "items": [OPEN_ITEM], "place": "first" }),
        json!({ "items": ["x"], "place": "first" }),
        json!({ "items": [NO_ITEM], "place": "first" }),
        json!({ "items": [DONE_ITEM], "place": "first" }),
        json!({ "items": [OPEN_ITEM], "place": { "before": NO_ITEM } }),
        json!({ "items": [], "place": "first" }),
        // Removing.
        json!({ "items": [OPEN_ITEM] }),
        json!({ "items": ["x"] }),
        json!({ "items": [NO_ITEM] }),
        json!({ "items": [DONE_ITEM] }),
        json!({ "items": [BUSY_ITEM] }),
        // Retrying.
        json!({}),
        json!({ "option": option("run_phase_again") }),
        json!({ "option": option("close_as_done") }),
        // Holding on another item.
        json!({ "other": PARKED_ITEM }),
        json!({ "other": OPEN_ITEM }),
        json!({ "other": BUSY_ITEM }),
        json!({ "other": "x" }),
        json!({ "other": OPEN_ITEM, "option": option("run_phase_again") }),
        json!({ "other": OPEN_ITEM, "option": option("close_as_done") }),
        // Marking as being fixed.
        json!({ "note": "on it", "until": until }),
        json!({ "note": "on it", "until": "2020-01-01T00:00:00Z" }),
        // Pausing, and a pause longer than the test host allows.
        json!({ "reason": "release" }),
        json!({ "reason": "" }),
        json!({ "reason": "release", "until": "2999-01-01T00:00:00Z" }),
    ]
}

/// Requests for one route that between them get every answer its operation can give.
fn requests(method: &str, path: &str) -> Vec<Request<Body>> {
    let at = |id: &str| path.replace("{pool}", id).replace("{item}", id);
    let agent = at("agent");
    let typed = |body: String| {
        request(method, &agent)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap()
    };
    let mut requests = vec![
        empty(
            Request::builder()
                .method(method)
                .uri(&agent)
                .header("host", "example.com"),
        ),
        empty(request(method, &agent).header("origin", "http://a.example")),
        typed("{".to_string()),
        typed(" ".repeat(64 * 1024 + 1)),
        typed(json!({ "capacity": "two" }).to_string()),
        typed(json!({ "capacity": 9 }).to_string()),
        typed(json!({ "capacity": 2, "until": "2020-01-01T00:00:00Z" }).to_string()),
        request(method, &agent).body(Body::from("{}")).unwrap(),
        empty(request(method, &format!("{agent}?items=done"))),
        empty(request(method, &format!("{agent}?items=all"))),
    ];
    let targets: Vec<String> = if path.contains("{pool}") {
        [
            "agent",
            "merge:*",
            "merge:shop~2Fmain",
            "wait:ci",
            "merg:*",
            "a~2",
        ]
        .map(at)
        .to_vec()
    } else if path.contains("{item}") {
        let items = [
            OPEN_ITEM,
            DONE_ITEM,
            NO_ITEM,
            PARKED_ITEM,
            BUSY_ITEM,
            "not-an-id",
        ];
        items.map(at).to_vec()
    } else {
        vec![path.to_string()]
    };
    for target in &targets {
        requests.push(empty(request(method, target)));
        // A read takes no body.
        if method != "GET" {
            for body in bodies() {
                requests.push(json_request(method, target, &body));
            }
        }
    }
    requests
}

/// Makes a router, as it is before any request.
type Make = Box<dyn Fn() -> Router>;

/// Send every request to a new router of each kind, check each body, and collect the answers.
async fn seen(api: &Value, routers: &[Make]) -> BTreeSet<Answer> {
    let mut seen = BTreeSet::new();
    for (id, method, path) in operations(api) {
        for router in routers {
            for request in requests(&method, &path) {
                // A new one each time, so a change doesn't decide the next answer.
                let reply = send(&router(), request).await;
                let operation = &api["paths"][&path][method.to_lowercase()];
                check_reply(api, operation, &reply, &id);
                let code = reply.body.get("code").map(|_| reply.code().to_string());
                seen.insert((id.clone(), reply.status, code));
            }
        }
    }
    seen
}

#[track_caller]
fn check_reply(api: &Value, operation: &Value, reply: &Reply, id: &str) {
    let what = format!("{id} {}", reply.status);
    let response = &operation["responses"][reply.status.to_string()];
    let media = reply.headers["content-type"].to_str().unwrap();
    let content = &response["content"][media];
    assert!(content.is_object(), "{what} isn't described as {media}");
    if media == "text/event-stream" {
        // Its messages have a test of their own.
        assert!(content["schema"].is_object(), "{what} has no schema");
    } else {
        assert_eq!(media, "application/json", "{what}");
        check(api, &content["schema"], &reply.body, &what);
    }
    let described: BTreeSet<String> = response["headers"]
        .as_object()
        .map(|headers| headers.keys().map(|name| name.to_lowercase()).collect())
        .unwrap_or_default();
    let has_challenge = reply.headers.contains_key("www-authenticate");
    assert_eq!(described.contains("www-authenticate"), has_challenge);
}

/// Check that `value` matches `schema`. It knows what utoipa writes for our types and panics
/// on anything else, so a new keyword can't go unchecked.
#[track_caller]
fn check(api: &Value, schema: &Value, value: &Value, at: &str) {
    if let Err(problem) = matches(api, schema, value, at) {
        panic!("{problem}");
    }
}

fn matches(api: &Value, schema: &Value, value: &Value, at: &str) -> Result<(), String> {
    let wrong = |why: String| Err(format!("{at}: {why}: {value}"));
    let known = schema.as_object().expect("a schema is an object");
    for (keyword, rule) in known {
        match keyword.as_str() {
            "title" | "description" | "example" | "examples" | "default" | "deprecated" => {}
            "$ref" => matches(api, resolve(api, rule.as_str().unwrap()), value, at)?,
            "type" => {
                let types = match rule {
                    Value::Array(types) => types.clone(),
                    one => vec![one.clone()],
                };
                if !types.iter().any(|name| is_a(value, name.as_str().unwrap())) {
                    return wrong(format!("not of type {rule}"));
                }
            }
            "enum" => {
                if !rule.as_array().unwrap().contains(value) {
                    return wrong(format!("not one of {rule}"));
                }
            }
            "minimum" => {
                if value.as_f64().is_some_and(|n| n < rule.as_f64().unwrap()) {
                    return wrong(format!("under {rule}"));
                }
            }
            "format" => match (rule.as_str().unwrap(), value.as_str()) {
                ("date-time", Some(text)) => {
                    if DateTime::parse_from_rfc3339(text).is_err() {
                        return wrong("not a date-time".to_string());
                    }
                }
                ("date-time" | "int32" | "int64", None) => {}
                (other, _) => panic!("{at}: unknown format {other}"),
            },
            "oneOf" => {
                let all = rule.as_array().unwrap().iter();
                let hits = all.filter(|one| matches(api, one, value, at).is_ok());
                let hits = hits.count();
                if hits != 1 {
                    return wrong(format!("matches {hits} of {rule}"));
                }
            }
            "allOf" => {
                // Each part describes some of the fields, so a part sees only its own, and
                // between them they must describe every one.
                let parts = rule.as_array().unwrap();
                let own: Vec<BTreeSet<&str>> = parts
                    .iter()
                    .map(|part| described_fields(api, part))
                    .collect();
                for (name, _) in value.as_object().into_iter().flatten() {
                    if !own.iter().any(|names| names.contains(name.as_str())) {
                        return wrong(format!("{name} isn't described"));
                    }
                }
                for (part, names) in parts.iter().zip(&own) {
                    let mut seen = value.clone();
                    if let Some(fields) = seen.as_object_mut() {
                        fields.retain(|name, _| names.contains(name.as_str()));
                    }
                    matches(api, part, &seen, at)?;
                }
            }
            "items" => {
                for (index, item) in value.as_array().into_iter().flatten().enumerate() {
                    matches(api, rule, item, &format!("{at}[{index}]"))?;
                }
            }
            "required" => {
                for name in rule.as_array().unwrap() {
                    let name = name.as_str().unwrap();
                    if value.is_object() && value.get(name).is_none() {
                        return wrong(format!("no {name}"));
                    }
                }
            }
            "properties" => {
                let described = rule.as_object().unwrap();
                for (name, field) in value.as_object().into_iter().flatten() {
                    // Stricter than JSON schema: a field that isn't described is a mistake.
                    let Some(schema) = described.get(name) else {
                        return wrong(format!("{name} isn't described"));
                    };
                    matches(api, schema, field, &format!("{at}.{name}"))?;
                }
            }
            other => panic!("{at}: the checker doesn't know the keyword {other}: {schema}"),
        }
    }
    Ok(())
}

/// The names of the fields `schema` describes, through its `$ref` and `allOf`.
fn described_fields<'a>(api: &'a Value, schema: &'a Value) -> BTreeSet<&'a str> {
    let mut names = BTreeSet::new();
    if let Some(target) = schema["$ref"].as_str() {
        names.extend(described_fields(api, resolve(api, target)));
    }
    if let Some(parts) = schema["allOf"].as_array().or(schema["oneOf"].as_array()) {
        for part in parts {
            names.extend(described_fields(api, part));
        }
    }
    if let Some(properties) = schema["properties"].as_object() {
        names.extend(properties.keys().map(String::as_str));
    }
    names
}

fn is_a(value: &Value, name: &str) -> bool {
    match name {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        other => panic!("unknown type {other}"),
    }
}

/// The schema a `$ref` leads to.
fn resolve<'a>(api: &'a Value, target: &str) -> &'a Value {
    let name = target
        .strip_prefix("#/components/schemas/")
        .unwrap_or_else(|| panic!("{target} isn't a schema"));
    let schema = &api["components"]["schemas"][name];
    assert!(schema.is_object(), "{target} leads nowhere");
    schema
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

/// The descriptions of the routers over `ops`: the reads, and with the changes.
fn descriptions_of(ops: &Ops) -> [Value; 2] {
    [openapi::read_only(ops), openapi::with_changes(ops)]
        .map(|api| serde_json::to_value(api).unwrap())
}

/// The descriptions of the routers over the pools and the queue of the tests.
fn descriptions() -> [Value; 2] {
    descriptions_of(&working_queue_ops())
}

/// Every store read or change fails, on the queue of [`full_queue_ops_with`].
fn failing_ops() -> Ops {
    full_queue_ops_with(|| Err(disk_error()))
}

/// The answers described that no request here gets, each with why. The others must all be
/// seen.
const UNSEEN: &[(&str, u16, &str)] = &[
    // The host makes a new id for each item, so none is given twice.
    ("queue.add", 422, "invalid_placement"),
    // Only a writer racing each try gets these.
    ("queue.remove", 409, "changed_meanwhile"),
    ("queue.retry", 409, "changed_meanwhile"),
    ("queue.set_after", 409, "changed_meanwhile"),
    ("queue.release_after", 409, "changed_meanwhile"),
    ("queue.mark_being_fixed", 409, "changed_meanwhile"),
    ("queue.clear_being_fixed", 409, "changed_meanwhile"),
    // The test host refuses these on ticket 2 only, which is done and so refused first.
    ("queue.release_after", 409, "not_allowed"),
    ("queue.mark_being_fixed", 409, "not_allowed"),
    ("queue.clear_being_fixed", 409, "not_allowed"),
    // The test host refuses only a pause of the queue-wide changes.
    ("queue.resume", 409, "not_allowed"),
    ("queue.stop_runner", 409, "not_allowed"),
    ("queue.cancel_stop", 409, "not_allowed"),
    ("queue.drop_holds", 409, "not_allowed"),
];

/// Every answer `seen` is described, and every answer described is seen, but those in
/// [`UNSEEN`].
#[track_caller]
fn check_answers(seen: &BTreeSet<Answer>, described: &BTreeSet<Answer>) {
    let undescribed: Vec<&Answer> = seen.difference(described).collect();
    assert!(undescribed.is_empty(), "not described: {undescribed:?}");
    let unseen: Vec<&Answer> = described
        .difference(seen)
        .filter(|(id, status, code)| {
            !UNSEEN
                .iter()
                .any(|(unseen_id, unseen_status, unseen_code)| {
                    id == unseen_id
                        && status == unseen_status
                        && code.as_deref() == Some(*unseen_code)
                })
        })
        .collect();
    assert!(unseen.is_empty(), "described, never seen: {unseen:?}");
}

#[tokio::test]
async fn the_read_only_description_is_what_the_router_does() {
    let [api, _] = descriptions();
    let config = HttpConfig::default;
    let routers: [Make; 2] = [
        Box::new(move || read_only(working_queue_ops(), config())),
        Box::new(move || read_only(failing_ops(), config())),
    ];
    // The reads have nothing unseen.
    assert_eq!(seen(&api, &routers).await, described(&api));
}

#[tokio::test]
async fn the_description_with_changes_is_what_the_router_does() {
    let [_, api] = descriptions();
    let config = HttpConfig::default;
    let answering = |answer: Result<Actor, Denied>| -> Make {
        Box::new(move || with_changes(working_queue_ops(), config(), Fixed::new(answer.clone())))
    };
    let routers: [Make; 5] = [
        answering(Ok(Actor::new("ann"))),
        answering(Err(Denied::unauthenticated("log in first"))),
        answering(Err(Denied::forbidden("not you"))),
        Box::new(move || with_changes(failing_ops(), config(), Fixed::yes())),
        Box::new(move || with_changes(common::full_queue_ops(), config(), Fixed::yes())),
    ];
    check_answers(&seen(&api, &routers).await, &described(&api));
}

#[tokio::test]
async fn a_message_of_the_event_stream_matches_its_schema() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    let message = Events::open(&router).await.next().await.unwrap();
    for api in descriptions() {
        let answer = &api["paths"]["/events"]["get"]["responses"]["200"];
        let schema = &answer["content"]["text/event-stream"]["schema"];
        check(&api, schema, &message, "a message");
    }
}

#[test]
fn the_descriptions_list_their_routes() {
    let [reads, all] = descriptions().map(|api| {
        let mut ids: Vec<String> = operations(&api).into_iter().map(|(id, ..)| id).collect();
        ids.sort();
        ids
    });
    assert_eq!(
        reads,
        [
            "events.watch",
            "pools.get",
            "pools.list",
            "queue.get",
            "queue.list"
        ]
    );
    assert_eq!(
        all,
        [
            "events.watch",
            "pools.get",
            "pools.list",
            "pools.reset_capacity",
            "pools.set_capacity",
            "queue.add",
            "queue.cancel_stop",
            "queue.clear_being_fixed",
            "queue.drop_holds",
            "queue.get",
            "queue.list",
            "queue.mark_being_fixed",
            "queue.move",
            "queue.pause",
            "queue.release_after",
            "queue.remove",
            "queue.resume",
            "queue.retry",
            "queue.set_after",
            "queue.stop_runner"
        ]
    );
}

#[test]
fn without_a_queue_the_descriptions_have_no_queue_routes() {
    let ops = Ops::from(common::working_ops());
    for api in descriptions_of(&ops) {
        let paths = api["paths"].as_object().unwrap();
        assert!(paths.keys().all(|path| !path.starts_with("/queue")));
        assert!(api["components"]["schemas"].get("ItemView").is_none());
    }
}

#[test]
fn an_items_detail_has_the_hosts_schema() {
    for api in descriptions() {
        let schemas = &api["components"]["schemas"];
        let detail = &schemas["ItemView"]["properties"]["detail"];
        assert_eq!(detail["$ref"], "#/components/schemas/TicketDetail");
        let properties = schemas["TicketDetail"]["properties"].as_object().unwrap();
        let mut names: Vec<&str> = properties.keys().map(String::as_str).collect();
        names.sort();
        assert_eq!(names, ["number", "repo"]);

        let answer = &api["paths"]["/queue/{item}"]["get"]["responses"]["200"];
        let schema = &answer["content"]["application/json"]["schema"]["$ref"];
        assert_eq!(*schema, "#/components/schemas/ItemView");
        let items = &api["paths"]["/queue"]["get"]["parameters"][0];
        assert_eq!(items["name"], "items");
        assert_eq!(items["in"], "query");
        assert_eq!(items["schema"]["enum"], json!(["open", "all"]));
    }
}

#[test]
fn the_holder_schema_has_the_process_kind() {
    for api in descriptions() {
        let holder = &api["components"]["schemas"]["Holder"];
        assert!(holder.is_object(), "the Holder schema is described");
        assert!(holder.to_string().contains("\"process\""), "{holder}");
    }
}

#[test]
fn the_descriptions_have_the_crates_version_and_every_schema() {
    for api in descriptions() {
        assert_eq!(api["info"]["version"], env!("CARGO_PKG_VERSION"));
        let mut found = Vec::new();
        refs(&api, &mut found);
        assert!(!found.is_empty());
        for target in found {
            resolve(&api, target);
        }
        for (_, method, path) in operations(&api) {
            let operation = &api["paths"][&path][method.to_lowercase()];
            let parameters = operation["parameters"].as_array().map_or(0, |parameters| {
                let in_path = parameters
                    .iter()
                    .filter(|parameter| parameter["in"] == "path");
                in_path.count()
            });
            assert_eq!(parameters, path.matches('{').count(), "{path}");
        }
    }
}

/// Runs on stores of their own.
fn run_ops() -> RunOps {
    let pools = Arc::new(InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)]).unwrap());
    RunOps::new(Arc::new(InMemoryWorkflowPersistence::new()), pools)
}

/// The operations of [`working_queue_ops`], with runs.
fn ops_with_runs() -> Ops {
    working_queue_ops().with_runs(run_ops())
}

/// The pools and runs of the tests, with no queue.
fn ops_with_runs_and_no_queue() -> Ops {
    Ops::from(working_ops()).with_runs(run_ops())
}

#[test]
fn with_runs_the_descriptions_have_the_run_routes_and_every_schema() {
    assert_run_routes(&ops_with_runs());
}

#[test]
fn with_runs_and_no_queue_the_descriptions_have_the_run_routes_and_every_schema() {
    assert_run_routes(&ops_with_runs_and_no_queue());
}

/// The descriptions over `ops` have every run route, and every schema they name.
fn assert_run_routes(ops: &Ops) {
    let [reads, all] = descriptions_of(ops).map(|api| {
        let mut found = Vec::new();
        refs(&api, &mut found);
        for target in found {
            resolve(&api, target);
        }
        let mut ids: Vec<String> = operations(&api)
            .into_iter()
            .map(|(id, ..)| id)
            .filter(|id| id.starts_with("runs."))
            .collect();
        ids.sort();
        (ids, api)
    });
    assert_eq!(
        reads.0,
        ["runs.gate", "runs.get", "runs.list", "runs.needs_person"]
    );
    assert_eq!(
        all.0,
        [
            "runs.answer_gate",
            "runs.cancel",
            "runs.gate",
            "runs.get",
            "runs.list",
            "runs.needs_person",
            "runs.pause",
            "runs.resume"
        ]
    );
    let api = all.1;
    let schemas = &api["components"]["schemas"];
    let fields = schemas["RunView"]["properties"].as_object().unwrap();
    for secret in ["owner_token", "lease_until", "generation"] {
        assert!(!fields.contains_key(secret), "{secret}");
    }
    let answer = &api["paths"]["/runs/{run}/gates/{step}"]["post"]["responses"]["409"];
    assert!(!answer.is_null(), "a second answer is described");

    // A cancel of a run the host plans to resume can meet a resume that holds the run.
    let cancel = &api["paths"]["/runs/{run}/cancel"]["post"]["responses"]["409"];
    for code in ["run_ended", "changed_meanwhile"] {
        let examples = &cancel["content"]["application/json"]["examples"];
        assert!(examples[code].is_object(), "409 {code}: {examples}");
    }

    // A resume is the runner's or the host's, and its refusals include the hook path's.
    let resume = &api["paths"]["/runs/{run}/resume"]["post"]["responses"];
    let done = &resume["200"]["content"]["application/json"]["schema"]["$ref"];
    assert_eq!(*done, "#/components/schemas/RunResumed");
    assert!(schemas["RunResumed"]["oneOf"].is_array());
    for (status, code) in [
        ("409", "run_not_queued"),
        ("409", "run_held"),
        ("409", "run_ended"),
        ("409", "run_not_resumable"),
        ("422", "step_not_found"),
        ("422", "invalid_request"),
    ] {
        let examples = &resume[status]["content"]["application/json"]["examples"];
        assert!(examples[code].is_object(), "{status} {code}: {examples}");
    }
}

#[test]
fn without_runs_the_descriptions_have_no_run_routes() {
    for api in descriptions() {
        let paths = api["paths"].as_object().unwrap();
        assert!(paths
            .keys()
            .all(|path| !path.starts_with("/runs") && path != "/needs-person"));
    }
}
