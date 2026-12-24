//! The queue's routes: `GET /queue` and `GET /queue/{item}`, and the changes, an item's
//! base conflict and send-backs as they show them, and the resume of a queued run.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::Router;
use chrono::{Duration, Utc};
use common::{
    disk_error, empty, full_queue_ops, json_request, phases, queue_ops, request, send, working_ops,
    working_queue_ops, Fixed, Reply, Ticket, Tickets, BUSY_ITEM, DONE_ITEM, MAX_MARK_DAYS,
    MAX_NOTE, MAX_PAUSE_HOURS, MAX_PAUSE_REASON, NO_ITEM, OPEN_ITEM, PARKED_ITEM,
};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::WorkflowPersistence;
use runkon_http::{read_only, with_changes, Action, HttpConfig, Operation, Ops};
use runkon_ops::{ItemText, NoAdd, OpsHost, PoolOps, QueueOps, RunOps};
use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore};
use runkon_queue::{
    Fenced, InMemoryQueueStore, ItemId, NewItem, ParkReason, Pause, PhaseDef, PhaseName,
    PhaseState, PhaseStep, Phases, QueueItem, QueueStore, RunnerStore, RunnerStores,
    SendBackReason,
};
use serde_json::{json, Value};

runkon_test_support::run_fixtures!();

fn get(path: &str) -> axum::http::Request<axum::body::Body> {
    empty(request("GET", path))
}

#[tokio::test]
async fn the_queue_lists_its_open_items_with_what_each_waits_for() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    let reply = send(&router, get("/queue")).await;
    assert_eq!(reply.status, 200);
    let body = &reply.body;
    assert_eq!(body["runner"], json!(null));
    assert_eq!(body["busy"], json!(false));
    assert_eq!(body["pause"], json!(null));
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(item["id"], OPEN_ITEM);
    assert_eq!(item["label"], "shop#1");
    assert_eq!(item["link"], "https://example.com/shop/issues/1");
    assert_eq!(item["next_phase"], "run");
    assert_eq!(item["detail"], json!({ "repo": "shop", "number": 1 }));
    // No runner is live, so nothing would start it.
    assert_eq!(item["wait"], json!({ "wait": "runner_stopped" }));
}

#[tokio::test]
async fn all_items_are_listed_when_asked() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    for (path, ids) in [
        ("/queue?items=open", vec![OPEN_ITEM]),
        ("/queue?items=all", vec![OPEN_ITEM, DONE_ITEM]),
        ("/queue?items=all&other=ignored", vec![OPEN_ITEM, DONE_ITEM]),
    ] {
        let reply = send(&router, get(path)).await;
        assert_eq!(reply.status, 200, "{path}");
        let listed: Vec<&str> = reply.body["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"].as_str().unwrap())
            .collect();
        assert_eq!(listed, ids, "{path}");
    }
}

#[tokio::test]
async fn a_wrong_items_value_is_an_invalid_query() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    for path in ["/queue?items=done", "/queue?items="] {
        let reply = send(&router, get(path)).await;
        assert_eq!(reply.status, 422, "{path}");
        assert_eq!(reply.code(), "invalid_query", "{path}");
    }
}

#[tokio::test]
async fn one_item_open_or_done() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    let reply = send(&router, get(&format!("/queue/{OPEN_ITEM}"))).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["id"], OPEN_ITEM);
    assert_eq!(reply.body["wait"], json!({ "wait": "runner_stopped" }));

    let reply = send(&router, get(&format!("/queue/{DONE_ITEM}"))).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["phase"]["state"], "done");
    assert_eq!(reply.body["wait"], json!(null));
    assert_eq!(reply.body["detail"], json!({ "repo": "shop", "number": 2 }));
}

#[tokio::test]
async fn a_bad_or_unknown_item_is_refused() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    let reply = send(&router, get(&format!("/queue/{NO_ITEM}"))).await;
    assert_eq!(reply.status, 404);
    assert_eq!(reply.code(), "item_not_found");
    assert_eq!(
        reply.body["ids"],
        json!([{ "kind": "item", "id": NO_ITEM }])
    );

    for path in ["/queue/not-an-id", "/queue/%FF"] {
        let reply = send(&router, get(path)).await;
        assert_eq!(reply.status, 422, "{path}");
        assert_eq!(reply.code(), "invalid_item_id", "{path}");
    }
}

#[tokio::test]
async fn a_failing_store_is_a_failure_that_says_nothing() {
    let (ops, _) = queue_ops(|| Err(disk_error()));
    let router = read_only(ops, HttpConfig::default());
    for path in ["/queue".to_string(), format!("/queue/{OPEN_ITEM}")] {
        let reply = send(&router, get(&path)).await;
        assert_eq!(reply.status, 500, "{path}");
        assert_eq!(reply.code(), "failed");
        assert!(!reply.body.to_string().contains("secret"));
    }
}

#[tokio::test]
async fn the_pause_is_shown_while_it_holds() {
    let (ops, queue) = queue_ops(|| Ok(()));
    let pause = Pause::new("release", Utc::now()).until(Utc::now() + chrono::Duration::hours(1));
    queue
        .set_paused(Some(pause), Utc::now())
        .expect("set_paused");
    let router = read_only(ops, HttpConfig::default());
    let reply = send(&router, get("/queue")).await;
    assert_eq!(reply.body["pause"]["reason"], "release");
    let wait = &reply.body["items"][0]["wait"];
    assert_eq!(wait["wait"], "paused");
    assert_eq!(wait["reason"], "release");
}

#[tokio::test]
async fn the_authorizer_is_asked_about_the_queue_with_the_item() {
    let authorizer = Fixed::yes();
    let router = with_changes(
        working_queue_ops(),
        HttpConfig::default(),
        authorizer.clone(),
    );
    assert_eq!(send(&router, get("/queue")).await.status, 200);
    let path = format!("/queue/{OPEN_ITEM}");
    assert_eq!(send(&router, get(&path)).await.status, 200);
    assert_eq!(
        authorizer.take_asked(),
        [
            Action::new(Operation::ListQueue),
            Action::new(Operation::GetItem).with_item(OPEN_ITEM),
        ]
    );
    assert_eq!(Operation::ListQueue.as_str(), "queue.list");
    assert_eq!(Operation::GetItem.as_str(), "queue.get");
    assert!(Operation::ListQueue.is_read() && Operation::GetItem.is_read());
}

#[tokio::test]
async fn a_router_without_a_queue_has_no_queue_routes() {
    let routers = [
        read_only(working_ops(), HttpConfig::default()),
        with_changes(working_ops(), HttpConfig::default(), Fixed::yes()),
    ];
    for router in routers {
        for path in ["/queue".to_string(), format!("/queue/{OPEN_ITEM}")] {
            assert_eq!(send(&router, get(&path)).await.status, 404, "{path}");
        }
        assert_eq!(send(&router, get("/pools")).await.status, 200);
    }
}

// ---------------------------------------------------------------------------------------
// The changes

/// A router with the changes, whose authorizer says yes to `ann`.
fn changing(ops: Ops) -> Router {
    with_changes(ops, HttpConfig::default(), Fixed::yes())
}

async fn post(router: &Router, path: &str, body: Value) -> Reply {
    send(router, json_request("POST", path, &body)).await
}

async fn bare(router: &Router, method: &str, path: &str) -> Reply {
    send(router, empty(request(method, path))).await
}

/// The ids of the open items, in queue order.
async fn open_ids(router: &Router) -> Vec<String> {
    let reply = send(router, get("/queue")).await;
    reply.body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn an_item_is_added_once_and_moved() {
    let router = changing(full_queue_ops());
    let add = json!({ "items": [{ "number": 9 }], "place": "first" });
    let reply = post(&router, "/queue", add.clone()).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let added = &reply.body["items"][0];
    assert_eq!(added["already_queued"], false);
    assert_eq!(added["item"]["label"], "shop#9");
    assert_eq!(reply.body["runner_live"], true);
    let id = added["item"]["id"].as_str().unwrap().to_string();
    assert_eq!(open_ids(&router).await[0], id);

    // The host's unique key finds it.
    let reply = post(&router, "/queue", add).await;
    assert_eq!(reply.body["items"][0]["already_queued"], true);
    assert_eq!(reply.body["items"][0]["item"]["id"], id.as_str());

    let reply = post(
        &router,
        "/queue/move",
        json!({ "items": [id], "place": "last" }),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let order = reply.body["order"].as_array().unwrap();
    assert_eq!(order.last().unwrap(), &json!(id));
    assert_eq!(open_ids(&router).await.last().unwrap(), &id);
}

#[tokio::test]
async fn a_parked_item_is_marked_cleared_and_retried() {
    let router = changing(full_queue_ops());
    let until = Utc::now() + Duration::hours(1);
    let path = format!("/queue/{PARKED_ITEM}/fixing");
    let reply = post(&router, &path, json!({ "note": "on it", "until": until })).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let mark = &reply.body["item"]["park"]["being_fixed"];
    assert_eq!(mark["note"], "on it");
    assert_eq!(reply.body["item"]["wait"]["wait"], "being_fixed");

    let reply = bare(&router, "DELETE", &path).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["cleared"], true);
    assert_eq!(reply.body["item"]["park"]["being_fixed"], json!(null));

    let reply = post(&router, &format!("/queue/{PARKED_ITEM}/retry"), json!({})).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["item"]["park"], json!(null));
    assert_eq!(reply.body["runner_live"], true);
}

#[tokio::test]
async fn whoever_is_fixing_an_item_is_the_caller() {
    let router = changing(full_queue_ops());
    let until = Utc::now() + Duration::hours(1);
    let path = format!("/queue/{PARKED_ITEM}/fixing");
    let reply = post(&router, &path, json!({ "note": "on it", "until": until })).await;
    assert_eq!(reply.body["item"]["park"]["being_fixed"]["by"], "ann");

    // A body can't name someone else.
    let body = json!({ "note": "on it", "until": until, "by": "mallory" });
    let reply = post(&router, &path, body).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_body");
    let reply = send(&router, get(&format!("/queue/{PARKED_ITEM}"))).await;
    assert_eq!(reply.body["park"]["being_fixed"]["by"], "ann");
}

#[tokio::test]
async fn the_host_refuses_a_mark_by_its_note_and_its_time() {
    let router = changing(full_queue_ops());
    let path = format!("/queue/{PARKED_ITEM}/fixing");
    let soon = Utc::now() + Duration::hours(1);

    // The host's `may` gets the note, and refuses one too long.
    let note = "x".repeat(MAX_NOTE + 1);
    let reply = post(&router, &path, json!({ "note": note, "until": soon })).await;
    assert_eq!(reply.status, 409, "{}", reply.body);
    assert_eq!(reply.code(), "not_allowed");
    assert!(
        reply.body["message"]
            .as_str()
            .unwrap()
            .contains(&MAX_NOTE.to_string()),
        "{}",
        reply.body
    );

    // And the time, and refuses one too far off.
    let far = Utc::now() + Duration::days(MAX_MARK_DAYS + 1);
    let reply = post(&router, &path, json!({ "note": "on it", "until": far })).await;
    assert_eq!(reply.status, 409, "{}", reply.body);
    assert_eq!(reply.code(), "not_allowed");
    assert!(
        reply.body["message"]
            .as_str()
            .unwrap()
            .contains(&format!("{MAX_MARK_DAYS} days")),
        "{}",
        reply.body
    );

    let reply = send(&router, get(&format!("/queue/{PARKED_ITEM}"))).await;
    assert_eq!(reply.body["park"]["being_fixed"], json!(null));

    // Within the limits, the mark is stored.
    let note = "x".repeat(MAX_NOTE);
    let reply = post(&router, &path, json!({ "note": note, "until": soon })).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(
        reply.body["item"]["park"]["being_fixed"]["note"],
        note.as_str()
    );
}

#[tokio::test]
async fn an_item_is_held_on_another_and_released() {
    let router = changing(full_queue_ops());
    let path = format!("/queue/{OPEN_ITEM}/after");
    let reply = post(&router, &path, json!({ "other": PARKED_ITEM })).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["item"]["after"]["item"], PARKED_ITEM);

    let reply = bare(&router, "DELETE", &path).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["item"]["after"], json!(null));

    // Waiting for an item that waits for it closes a cycle.
    let reply = post(&router, &path, json!({ "other": BUSY_ITEM })).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_after");
}

#[tokio::test]
async fn an_item_is_held_before_one_phase_and_after_an_item_already_done() {
    let router = changing(full_queue_ops());
    let path = format!("/queue/{OPEN_ITEM}/after");
    let body = json!({ "other": PARKED_ITEM, "phase": "merge" });
    let reply = post(&router, &path, body).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["item"]["after"]["item"], PARKED_ITEM);
    assert_eq!(reply.body["item"]["after"]["phase"], "merge");

    // A phase the item doesn't have.
    let body = json!({ "other": PARKED_ITEM, "phase": "deploy" });
    let reply = post(&router, &path, body).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_after");

    // A done item, refused unless the body accepts one.
    let reply = post(&router, &path, json!({ "other": DONE_ITEM })).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_after");
    let body = json!({ "other": DONE_ITEM, "accept_done": true });
    let reply = post(&router, &path, body).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["item"]["after"]["item"], DONE_ITEM);
    assert_eq!(reply.body["item"]["after"]["phase"], json!(null));
}

#[tokio::test]
async fn the_queue_is_paused_and_resumed() {
    let router = changing(working_queue_ops());
    let body = json!({ "reason": "release", "allow": "finish_phases" });
    let reply = send(&router, json_request("PUT", "/queue/pause", &body)).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["pause"]["reason"], "release");
    assert_eq!(reply.body["pause"]["allow"], "finish_phases");
    let listed = send(&router, get("/queue")).await;
    assert_eq!(listed.body["pause"]["reason"], "release");

    let reply = bare(&router, "DELETE", "/queue/pause").await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["cleared"]["reason"], "release");
    let reply = bare(&router, "DELETE", "/queue/pause").await;
    assert_eq!(reply.body["cleared"], json!(null));

    let empty_reason = json!({ "reason": " " });
    let reply = send(&router, json_request("PUT", "/queue/pause", &empty_reason)).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_pause");
}

#[tokio::test]
async fn the_host_refuses_a_pause_by_its_length_and_by_its_reasons_length() {
    let router = changing(working_queue_ops());
    let too_long = (Utc::now() + Duration::hours(MAX_PAUSE_HOURS + 1)).to_rfc3339();
    let bodies = [
        json!({ "reason": "release", "until": too_long }),
        json!({ "reason": "r".repeat(MAX_PAUSE_REASON + 1) }),
    ];
    for body in bodies {
        let reply = send(&router, json_request("PUT", "/queue/pause", &body)).await;
        assert_eq!(reply.status, 409, "{}", reply.body);
        assert_eq!(reply.code(), "not_allowed");
        // Nothing stored.
        let listed = send(&router, get("/queue")).await;
        assert_eq!(listed.status, 200, "{}", listed.body);
        assert_eq!(listed.body["pause"], json!(null));
    }

    // Within both limits, it is stored.
    let within = (Utc::now() + Duration::hours(MAX_PAUSE_HOURS - 1)).to_rfc3339();
    let body = json!({ "reason": "r".repeat(MAX_PAUSE_REASON), "until": within });
    let reply = send(&router, json_request("PUT", "/queue/pause", &body)).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let listed = send(&router, get("/queue")).await;
    assert_eq!(listed.body["pause"]["reason"], "r".repeat(MAX_PAUSE_REASON));
}

#[tokio::test]
async fn with_no_runner_every_change_says_so() {
    let router = changing(working_queue_ops());
    for path in [
        "/queue/runner/stop",
        "/queue/runner/cancel-stop",
        "/queue/runner/drop-holds",
    ] {
        let reply = bare(&router, "POST", path).await;
        assert_eq!(reply.status, 200, "{path}: {}", reply.body);
        assert_eq!(reply.body["runner_live"], false, "{path}");
    }
    let reply = bare(&router, "POST", "/queue/runner/cancel-stop").await;
    assert_eq!(reply.body["withdrawn"], false);

    let reply = post(&router, "/queue", json!({ "items": [{ "number": 9 }] })).await;
    assert_eq!(reply.body["runner_live"], false);
    // Nothing would start it.
    assert_eq!(
        reply.body["items"][0]["item"]["wait"],
        json!({ "wait": "runner_stopped" })
    );
    let reply = post(&router, "/queue/remove", json!({ "items": [OPEN_ITEM] })).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["runner_live"], false);
}

#[tokio::test]
async fn a_live_runner_told_to_stop_is_stopping() {
    let router = changing(full_queue_ops());
    let reply = bare(&router, "POST", "/queue/runner/drop-holds").await;
    assert_eq!(reply.body["runner_live"], true);
    let reply = bare(&router, "POST", "/queue/runner/cancel-stop").await;
    assert_eq!(reply.status, 409);
    assert_eq!(reply.code(), "stop_already_delivered");
}

#[tokio::test]
async fn a_refusal_has_the_status_of_its_kind_and_changes_nothing() {
    let router = changing(full_queue_ops());
    let before = open_ids(&router).await;

    // An item being started is in flight, and nothing is removed.
    let body = json!({ "items": [OPEN_ITEM, BUSY_ITEM] });
    let reply = post(&router, "/queue/remove", body).await;
    assert_eq!(reply.status, 409);
    assert_eq!(reply.code(), "item_in_flight");
    assert_eq!(
        reply.body["ids"],
        json!([{ "kind": "item", "id": BUSY_ITEM }])
    );

    let reply = post(&router, &format!("/queue/{NO_ITEM}/retry"), json!({})).await;
    assert_eq!(reply.status, 404);
    assert_eq!(reply.code(), "item_not_found");

    let body = json!({ "items": [OPEN_ITEM], "place": { "before": OPEN_ITEM } });
    let reply = post(&router, "/queue/move", body).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_placement");

    // The host's own refusal.
    let body = json!({ "option": { "option": "close_as_done" } });
    let reply = post(&router, &format!("/queue/{PARKED_ITEM}/retry"), body).await;
    assert_eq!(reply.status, 409);
    assert_eq!(reply.code(), "not_allowed");
    let reply = post(&router, "/queue", json!({ "items": [{ "number": 0 }] })).await;
    assert_eq!(reply.status, 409);
    assert_eq!(reply.code(), "not_allowed");

    assert_eq!(open_ids(&router).await, before);
    let reply = send(&router, get(&format!("/queue/{PARKED_ITEM}"))).await;
    assert_eq!(reply.body["park"]["reason"]["reason"], "held");
}

#[tokio::test]
async fn an_item_the_host_cant_read_adds_nothing() {
    let router = changing(working_queue_ops());
    let before = open_ids(&router).await;
    let body = json!({ "items": [{ "number": 9 }, { "title": "no number" }] });
    let reply = post(&router, "/queue", body).await;
    assert_eq!(reply.status, 422);
    assert_eq!(reply.code(), "invalid_request");
    assert_eq!(open_ids(&router).await, before);
}

/// Shows an item by its JSON, and adds none.
struct Plain;

impl OpsHost<Value> for Plain {
    type ItemDetail = String;
    type AddRequest = NoAdd;

    fn item(&self, item: &QueueItem<Value>) -> ItemText<String> {
        ItemText::new(item.payload.to_string(), String::new())
    }
}

#[tokio::test]
async fn a_host_that_adds_nothing_adds_nothing() {
    let pools = InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)]).unwrap();
    let pools: Arc<dyn PoolStore> = Arc::new(pools);
    let queue = Arc::new(InMemoryQueueStore::new());
    let stores = RunnerStores {
        queue: queue.clone(),
        runner: queue.clone(),
        pools: Arc::clone(&pools),
        runs: Arc::new(InMemoryWorkflowPersistence::new()),
    };
    let phases = Phases::new(vec![PhaseDef::new("run", "build", "agent")]).unwrap();
    let ops = Ops::from(PoolOps::new(pools)).with_queue(QueueOps::new(stores, phases, Plain));
    let router = changing(ops);
    for item in [json!({ "number": 1 }), json!({}), json!(null)] {
        let reply = post(&router, "/queue", json!({ "items": [item] })).await;
        assert_eq!(reply.status, 422, "{item}");
        assert_eq!(reply.code(), "invalid_request", "{item}");
    }
    assert!(queue.list().unwrap().is_empty());
}

#[tokio::test]
async fn the_authorizer_is_asked_about_each_change() {
    let authorizer = Fixed::yes();
    let router = with_changes(
        working_queue_ops(),
        HttpConfig::default(),
        authorizer.clone(),
    );
    let body = json!({ "items": [OPEN_ITEM], "place": "first" });
    assert_eq!(post(&router, "/queue/move", body).await.status, 200);
    let path = format!("/queue/{OPEN_ITEM}/retry");
    assert_eq!(post(&router, &path, json!({})).await.status, 409);
    assert_eq!(
        bare(&router, "POST", "/queue/runner/stop").await.status,
        200
    );
    assert_eq!(
        authorizer.take_asked(),
        [
            // The items to move are in the body, which the authorizer doesn't see.
            Action::new(Operation::MoveItems),
            Action::new(Operation::RetryItem).with_item(OPEN_ITEM),
            Action::new(Operation::StopRunner),
        ]
    );
    assert_eq!(Operation::RetryItem.as_str(), "queue.retry");
    assert!(!Operation::RetryItem.is_read());
}

#[tokio::test]
async fn read_only_has_no_changes_of_the_queue() {
    let router = read_only(working_queue_ops(), HttpConfig::default());
    let reply = post(&router, "/queue", json!({ "items": [{ "number": 9 }] })).await;
    assert_eq!(reply.status, 405);
    let reply = post(&router, "/queue/remove", json!({ "items": [OPEN_ITEM] })).await;
    assert_eq!(reply.status, 405);
    assert_eq!(open_ids(&router).await, [OPEN_ITEM]);
}

// ---------------------------------------------------------------------------------------
// Send-backs

/// The queue's item views show every time an item was sent back to an earlier phase,
/// oldest first, with the host's reason.
#[tokio::test]
async fn an_item_sent_back_shows_its_records() {
    let queue = Arc::new(InMemoryQueueStore::new());
    let specs = vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 1)];
    let pools: Arc<dyn PoolStore> = Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"));
    let runs: Arc<dyn WorkflowPersistence> = Arc::new(InMemoryWorkflowPersistence::new());
    let stores = RunnerStores {
        queue: queue.clone(),
        runner: queue.clone(),
        pools: Arc::clone(&pools),
        runs: Arc::clone(&runs),
    };
    let now = Utc::now();
    let plan = phases().plan(&[]).expect("a plan");
    let id: ItemId = OPEN_ITEM.parse().expect("a valid id");
    let new = NewItem::new(Ticket { number: 1 }, plan).with_id(id);
    queue
        .enqueue(new.encode().expect("encode"), now)
        .expect("enqueue");
    let queue_ops = QueueOps::new(stores.clone(), phases(), Tickets);
    for kind in ["base_moved", "checks_failed"] {
        let mut stored = queue.get(&id).expect("get").expect("stored");
        stored.phase = PhaseState::in_phase("merge", PhaseStep::Waiting);
        assert!(queue.update(&stored, now).expect("update").is_applied());
        let reason = SendBackReason::new(kind, format!("the merge found: {kind}"))
            .with_details(json!({ "files": ["src/cart.rs"] }));
        queue_ops
            .send_back(OPEN_ITEM, &PhaseName::new("run"), reason, now)
            .expect("send_back");
    }

    let ops = Ops::from(PoolOps::new(Arc::clone(&pools))).with_queue(queue_ops);
    let router = read_only(ops, HttpConfig::default());
    let reply = send(&router, get(&format!("/queue/{OPEN_ITEM}"))).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let records = reply.body["send_backs"].as_array().expect("an array");
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["reason"]["kind"], "base_moved");
    assert_eq!(records[1]["reason"]["kind"], "checks_failed");
    assert_eq!(records[0]["from"], "merge");
    assert_eq!(records[0]["to"], "run");
    assert_eq!(
        records[0]["reason"]["details"]["files"],
        json!(["src/cart.rs"])
    );
    assert_eq!(reply.body["park"], json!(null));

    let reply = send(&router, get("/queue")).await;
    assert_eq!(reply.status, 200);
    let item = &reply.body["items"][0];
    assert_eq!(item["send_backs"], Value::Array(records.clone()));
}

// ---------------------------------------------------------------------------------------
// A base conflict

/// The queue's item views show a base conflict the host set, with its files and as the
/// item's wait, and `GET /needs-person` doesn't list the item: the host's merge resolves it
/// at the item's turn.
#[tokio::test]
async fn an_item_with_a_base_conflict_shows_it_and_needs_no_person() {
    let queue = Arc::new(InMemoryQueueStore::new());
    let specs = vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 1)];
    let pools: Arc<dyn PoolStore> = Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"));
    let runs: Arc<dyn WorkflowPersistence> = Arc::new(InMemoryWorkflowPersistence::new());
    let stores = RunnerStores {
        queue: queue.clone(),
        runner: queue.clone(),
        pools: Arc::clone(&pools),
        runs: Arc::clone(&runs),
    };
    let now = Utc::now();
    let plan = phases().plan(&[]).expect("a plan");
    let id: ItemId = OPEN_ITEM.parse().expect("a valid id");
    let new = NewItem::new(Ticket { number: 1 }, plan).with_id(id);
    queue
        .enqueue(new.encode().expect("encode"), now)
        .expect("enqueue");
    let files = vec!["src/cart.rs".to_string(), "Cargo.lock".to_string()];
    QueueOps::new(stores.clone(), phases(), Tickets)
        .set_base_conflict(OPEN_ITEM, files, now)
        .expect("set_base_conflict");

    let run_ops = RunOps::new(Arc::clone(&runs), Arc::clone(&pools)).with_queue(QueueOps::new(
        stores.clone(),
        phases(),
        Tickets,
    ));
    let ops = Ops::from(PoolOps::new(Arc::clone(&pools)))
        .with_queue(QueueOps::new(stores, phases(), Tickets))
        .with_runs(run_ops);
    let router = read_only(ops, HttpConfig::default());

    let shown = json!(["src/cart.rs", "Cargo.lock"]);
    let reply = send(&router, get(&format!("/queue/{OPEN_ITEM}"))).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["base_conflict"]["files"], shown);
    assert!(reply.body["base_conflict"]["since"].is_string());
    assert_eq!(reply.body["wait"]["wait"], "base_conflict");
    assert_eq!(reply.body["wait"]["files"], shown);
    assert_eq!(reply.body["park"], json!(null));

    let reply = send(&router, get("/queue")).await;
    assert_eq!(reply.status, 200);
    let item = &reply.body["items"][0];
    assert_eq!(item["id"], OPEN_ITEM);
    assert_eq!(item["base_conflict"]["files"], shown);
    assert_eq!(item["wait"]["wait"], "base_conflict");

    let reply = send(&router, get("/needs-person")).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["tasks"], json!([]));
}

// ---------------------------------------------------------------------------------------
// The resume of a queued run

/// A run under a queue item's run resumes through the root, by a retry of the item: never
/// through the host's hook, and with no host value.
#[tokio::test]
async fn a_queued_run_resumes_through_its_parked_item() {
    let queue = Arc::new(InMemoryQueueStore::new());
    let specs = vec![PoolSpec::new("agent", 1), PoolSpec::new("merge:*", 1)];
    let pools: Arc<dyn PoolStore> = Arc::new(InMemoryPoolStore::new(specs).expect("valid specs"));
    let runs: Arc<dyn WorkflowPersistence> = Arc::new(InMemoryWorkflowPersistence::new());
    let stores = RunnerStores {
        queue: queue.clone(),
        runner: queue.clone(),
        pools: Arc::clone(&pools),
        runs: Arc::clone(&runs),
    };
    let now = Utc::now();
    let run = run_fixtures::create_run(runs.as_ref(), "ticket-to-pr", None, now);
    run_fixtures::set_status(runs.as_ref(), &run, WorkflowRunStatus::Failed, now);
    let child = run_fixtures::create_run(runs.as_ref(), "review", Some(&run), now);
    run_fixtures::set_status(runs.as_ref(), &child, WorkflowRunStatus::Failed, now);

    // An item in its phase, running the run.
    let plan = phases().plan(&[]).expect("a plan");
    let new = NewItem::new(Ticket { number: 1 }, plan);
    let mut item = queue
        .enqueue(new.encode().expect("encode"), now)
        .expect("enqueue");
    let mut phase = PhaseState::in_phase("run", PhaseStep::Running);
    if let PhaseState::InPhase { run_id, .. } = &mut phase {
        *run_id = Some(run.clone());
    }
    item.phase = phase;
    let Fenced::Applied(mut item) = queue.update(&item, now).expect("update") else {
        panic!("stale");
    };

    let hooked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&hooked);
    let run_ops = RunOps::new(Arc::clone(&runs), Arc::clone(&pools))
        .with_queue(QueueOps::new(stores.clone(), phases(), Tickets))
        .with_resume(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
    let ops = Ops::from(PoolOps::new(Arc::clone(&pools)))
        .with_queue(QueueOps::new(stores, phases(), Tickets))
        .with_runs(run_ops);
    let router = with_changes(ops, HttpConfig::default(), Fixed::yes());
    let path = format!("/runs/{child}/resume");

    // Not parked: nothing to resume.
    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!(
        (reply.status, reply.code()),
        (409, "run_not_resumable"),
        "{}",
        reply.body
    );

    // Parked because its run failed, which offers to resume the run.
    let reason = ParkReason::Failed {
        phase: Some(PhaseName::new("run")),
        run_id: Some(run.clone()),
        error: "the build broke".into(),
    };
    item.park(reason, now).expect("park");
    let Fenced::Applied(_) = queue.update(&item, now).expect("update") else {
        panic!("stale");
    };

    // The runner takes no host value.
    let body = json!({ "step": "build", "host": { "skip_checks": true } });
    let reply = send(&router, json_request("POST", &path, &body)).await;
    assert_eq!(
        (reply.status, reply.code()),
        (422, "invalid_request"),
        "{}",
        reply.body
    );

    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "step": "build" })),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["by"], "runner");
    let resume = &reply.body["changed"]["item"]["phase"]["resume"];
    assert_eq!(resume["run_id"], run.as_str());
    assert_eq!(resume["step"], "build");
    assert_eq!(reply.body["changed"]["item"]["park"], json!(null));
    assert_eq!(hooked.load(Ordering::SeqCst), 0);
}
