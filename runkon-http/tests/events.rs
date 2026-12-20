//! `GET /events` and `LiveUpdates`.
//!
//! Most tests run on tokio's paused clock, which jumps to the next timer when nothing else is
//! left to do, and stands still while a poll runs on its blocking thread.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use chrono::Utc;
use common::{disk_error, empty, ops_and_store, queue_ops, request, send, Events, Fixed};
use runkon_http::{read_only, with_changes, Action, HttpConfig, LiveUpdates, Operation};
use runkon_ops::{ChangeWatcher, PoolOps, Topic};
use runkon_pool::{InMemoryPoolStore, PoolKey, PoolStore};
use runkon_queue::{Pause, RunnerStore};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, timeout, Instant};

/// Pools whose reads are counted and can be made to fail.
struct Pools {
    ops: PoolOps,
    /// Another handle on them.
    store: InMemoryPoolStore,
    reads: Arc<AtomicUsize>,
    broken: Arc<AtomicBool>,
}

impl Pools {
    fn new() -> Self {
        let reads = Arc::new(AtomicUsize::new(0));
        let broken = Arc::new(AtomicBool::new(false));
        let (ops, store) = ops_and_store({
            let (reads, broken) = (Arc::clone(&reads), Arc::clone(&broken));
            move || {
                reads.fetch_add(1, Ordering::SeqCst);
                if broken.load(Ordering::SeqCst) {
                    Err(disk_error())
                } else {
                    Ok(())
                }
            }
        });
        Self {
            ops,
            store,
            reads,
            broken,
        }
    }

    fn live(&self) -> LiveUpdates {
        LiveUpdates::new(ChangeWatcher::new(self.ops.clone()))
    }

    fn router(&self) -> Router {
        read_only(self.ops.clone(), HttpConfig::default())
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn set_broken(&self, broken: bool) {
        self.broken.store(broken, Ordering::SeqCst);
    }

    /// A change that the routes know nothing of. Each call must give another capacity.
    fn change(&self, capacity: u32) {
        self.store
            .set_capacity(&PoolKey::new("agent"), capacity, None, Utc::now())
            .expect("set_capacity");
    }
}

fn every_topic() -> Option<Value> {
    Some(json!({ "topics": ["pools"] }))
}

/// Check that no message comes for `seconds`.
#[track_caller]
fn quiet(events: &mut Events, seconds: u64) -> impl std::future::Future<Output = ()> + '_ {
    let caller = std::panic::Location::caller();
    async move {
        let early = timeout(Duration::from_secs(seconds), events.next()).await;
        assert!(early.is_err(), "{caller}: {early:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_connection_gets_every_topic() {
    let pools = Pools::new();
    let authorizer = Fixed::yes();
    let asking = Arc::clone(&authorizer);
    let changing = with_changes(pools.ops.clone(), HttpConfig::default(), asking);
    for router in [pools.router(), changing] {
        let mut events = Events::open(&router).await;
        assert_eq!(events.next().await, every_topic());
        quiet(&mut events, 10).await;
    }
    let asked = authorizer.take_asked();
    assert_eq!(asked, [Action::new(Operation::WatchEvents)]);
}

#[tokio::test(start_paused = true)]
async fn each_connection_gets_a_change_once_and_they_share_the_reads() {
    let pools = Pools::new();
    let config = HttpConfig::default().with_live_updates(pools.live());
    let one = read_only(pools.ops.clone(), config.clone());
    let other = with_changes(pools.ops.clone(), config, Fixed::yes());
    let mut connections = [Events::open(&one).await, Events::open(&other).await];
    for events in &mut connections {
        assert_eq!(events.next().await, every_topic());
    }
    assert_eq!(pools.reads(), 1);

    pools.change(2);
    for events in &mut connections {
        assert_eq!(events.next().await, every_topic());
    }
    assert_eq!(pools.reads(), 2);

    // Four polls, 2 seconds apart.
    let [first, second] = &mut connections;
    tokio::join!(quiet(first, 9), quiet(second, 9));
    assert_eq!(pools.reads(), 6);
}

#[tokio::test(start_paused = true)]
async fn a_change_right_after_the_first_message_is_not_lost() {
    let pools = Pools::new();
    let router = pools.router();
    for capacity in [2, 4] {
        let mut events = Events::open(&router).await;
        assert_eq!(events.next().await, every_topic());
        pools.change(capacity);
        assert_eq!(events.next().await, every_topic());
        quiet(&mut events, 10).await;
        drop(events);

        // The next connection's first message covers a change made while nobody listened.
        sleep(Duration::from_secs(10)).await;
        pools.change(capacity + 1);
        let mut events = Events::open(&router).await;
        assert_eq!(events.next().await, every_topic());
        quiet(&mut events, 10).await;
        drop(events);
        sleep(Duration::from_secs(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_that_falls_behind_gets_every_topic_and_the_stream_goes_on() {
    let pools = Pools::new();
    let router = pools.router();
    let mut slow = Events::open(&router).await;
    let mut quick = Events::open(&router).await;
    assert_eq!(slow.next().await, every_topic());
    assert_eq!(quick.next().await, every_topic());
    for capacity in 2..22 {
        pools.change(capacity);
        assert_eq!(quick.next().await, every_topic());
    }

    // One message in place of the twenty.
    assert_eq!(slow.next().await, every_topic());
    quiet(&mut slow, 10).await;

    pools.change(30);
    assert_eq!(slow.next().await, every_topic());
    quiet(&mut slow, 10).await;
}

#[tokio::test(start_paused = true)]
async fn the_store_is_not_read_while_nobody_is_connected() {
    let pools = Pools::new();
    let router = pools.router();
    let idle = || sleep(Duration::from_secs(60));
    idle().await;
    let head = send(&router, empty(request("HEAD", "/events"))).await;
    assert_eq!(head.status, 200);
    idle().await;
    assert_eq!(pools.reads(), 0);

    for round in 1..=2 {
        let mut events = Events::open(&router).await;
        assert_eq!(events.next().await, every_topic());
        drop(events);
        idle().await;
        assert_eq!(pools.reads(), round);
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_message_waits_for_a_store_that_fails() {
    let pools = Pools::new();
    pools.set_broken(true);
    let mut events = Events::open(&pools.router()).await;
    quiet(&mut events, 10).await;
    assert!(pools.reads() > 1);

    pools.set_broken(false);
    assert_eq!(events.next().await, every_topic());
    quiet(&mut events, 10).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_poll_neither_ends_the_stream_nor_loses_a_change() {
    let pools = Pools::new();
    let mut events = Events::open(&pools.router()).await;
    assert_eq!(events.next().await, every_topic());

    pools.set_broken(true);
    pools.change(2);
    quiet(&mut events, 10).await;
    pools.set_broken(false);
    assert_eq!(events.next().await, every_topic());
    quiet(&mut events, 10).await;
}

#[tokio::test(start_paused = true)]
async fn a_panicking_label_hook_does_not_end_the_stream() {
    let pools = Pools::new();
    let panics = Arc::new(AtomicBool::new(false));
    let hook = Arc::clone(&panics);
    let ops = pools.ops.clone().with_labels(move |_| {
        assert!(!hook.load(Ordering::SeqCst), "the host's hook is broken");
        None
    });
    let mut events = Events::open(&read_only(ops, HttpConfig::default())).await;
    assert_eq!(events.next().await, every_topic());

    panics.store(true, Ordering::SeqCst);
    pools.change(2);
    quiet(&mut events, 5).await;
    panics.store(false, Ordering::SeqCst);
    assert_eq!(events.next().await, every_topic());
}

#[tokio::test(start_paused = true)]
async fn a_quiet_stream_gets_a_comment() {
    let pools = Pools::new();
    let mut events = Events::open(&pools.router()).await;
    assert_eq!(events.next().await, every_topic());
    for _ in 0..2 {
        let before = Instant::now();
        let block = events.block().await.expect("the stream goes on");
        assert!(block.starts_with(':'), "{block}");
        assert!(before.elapsed() >= Duration::from_secs(15));
    }
}

#[tokio::test(start_paused = true)]
async fn an_interval_of_zero_still_pauses() {
    let pools = Pools::new();
    let live = LiveUpdates::with_interval(ChangeWatcher::new(pools.ops.clone()), Duration::ZERO);
    let mut listener = live.subscribe();
    assert!(listener.next().await.is_some());
    sleep(Duration::from_secs(1)).await;
    let reads = pools.reads();
    assert!((5..=11).contains(&reads), "{reads}");
}

#[tokio::test(start_paused = true)]
async fn the_host_can_listen_too_and_close_ends_every_stream() {
    let pools = Pools::new();
    let live = pools.live();
    let config = HttpConfig::default().with_live_updates(live.clone());
    let router = read_only(pools.ops.clone(), config);
    let mut host = live.subscribe();
    let mut events = Events::open(&router).await;
    assert_eq!(host.next().await.unwrap().topics, [Topic::Pools]);
    assert_eq!(events.next().await, every_topic());

    pools.change(2);
    assert_eq!(host.next().await.unwrap().topics, [Topic::Pools]);
    assert_eq!(events.next().await, every_topic());

    live.close();
    assert_eq!(host.next().await, None);
    assert_eq!(events.next().await, None);

    let reads = pools.reads();
    assert_eq!(Events::open(&router).await.next().await, None);
    assert_eq!(live.subscribe().next().await, None);
    sleep(Duration::from_secs(10)).await;
    assert_eq!(pools.reads(), reads);
}

#[test]
fn subscribing_needs_no_runtime() {
    let pools = Pools::new();
    drop(pools.live().subscribe());
    assert_eq!(pools.reads(), 0);
}

/// With a real server, socket and clock.
#[tokio::test]
async fn an_open_stream_ends_when_the_server_shuts_down() {
    let pools = Pools::new();
    let live = pools.live();
    let config = HttpConfig::default().with_live_updates(live.clone());
    let router = read_only(pools.ops.clone(), config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = stopped.await;
                live.close();
            })
            .await
    });

    let client = async {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!("GET /events HTTP/1.1\r\nHost: {address}\r\n\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut received = Vec::new();
        while !String::from_utf8_lossy(&received).contains("event: changed") {
            let read = socket.read_buf(&mut received).await.unwrap();
            assert_ne!(read, 0, "the stream ended early");
        }
        stop.send(()).unwrap();
        // To the end, which only comes when the server closes the connection.
        socket.read_to_end(&mut received).await.unwrap();
        server.await.unwrap().unwrap();
    };
    let limit = Duration::from_secs(30);
    timeout(limit, client).await.expect("the shutdown hangs");
}

/// With the real clock: the pause runs out by the time of day.
#[tokio::test]
async fn a_pause_that_runs_out_is_reported_on_the_queue_topic() {
    let (ops, queue) = queue_ops(|| Ok(()));
    let until = Utc::now() + chrono::Duration::seconds(3);
    let pause = Pause::new("release", Utc::now()).until(until);
    queue
        .set_paused(Some(pause), Utc::now())
        .expect("set_paused");
    let live = LiveUpdates::with_interval(ops.watcher(), Duration::from_millis(100));
    let config = HttpConfig::default().with_live_updates(live);
    let router = read_only(ops, config);
    let mut events = Events::open(&router).await;
    let first = events.next().await;
    assert_eq!(first, Some(json!({ "topics": ["pools", "queue"] })));

    let next = timeout(Duration::from_secs(30), events.next()).await;
    assert_eq!(
        next.expect("a message"),
        Some(json!({ "topics": ["queue"] }))
    );
    assert!(Utc::now() >= until);
}
