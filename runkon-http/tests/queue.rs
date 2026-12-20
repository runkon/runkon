//! `GET /queue` and `GET /queue/{item}`.

mod common;

use chrono::Utc;
use common::{
    disk_error, empty, queue_ops, request, send, working_ops, working_queue_ops, Fixed, DONE_ITEM,
    NO_ITEM, OPEN_ITEM,
};
use runkon_http::{read_only, with_changes, Action, HttpConfig, Operation};
use runkon_queue::{Pause, RunnerStore};
use serde_json::json;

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
