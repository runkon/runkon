//! [`LiveUpdates`]: one change watcher for every open `GET /events`, and for the host's own
//! event stream.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::Utc;
use runkon_ops::{ChangeWatcher, Changes};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::dispatch::cause;

const DEFAULT_INTERVAL: Duration = Duration::from_secs(2);

/// A shorter interval would keep the store busy, and zero would never pause.
const MIN_INTERVAL: Duration = Duration::from_millis(100);

/// How many changes wait for a listener that doesn't take them. One that falls further
/// behind gets every topic instead.
const BACKLOG: usize = 16;

/// Tells everyone who listens what changed, from one [`ChangeWatcher`].
///
/// It reads the store only while someone listens, however many they are. Clones share the
/// watcher, and so do all routers that get the same one with
/// [`HttpConfig::with_live_updates`](crate::HttpConfig::with_live_updates).
///
/// **Call [`close`](Self::close) when your server begins to shut down.** axum's graceful
/// shutdown waits for every open response and doesn't tell them, so an open `GET /events`
/// would hold it up for as long as the client stays:
///
/// ```no_run
/// use runkon_http::{read_only, HttpConfig, LiveUpdates};
/// use runkon_ops::{ChangeWatcher, PoolOps};
///
/// async fn serve(
///     listener: tokio::net::TcpListener,
///     pools: PoolOps,
///     stop: impl std::future::Future<Output = ()> + Send + 'static,
/// ) -> std::io::Result<()> {
///     let live = LiveUpdates::new(ChangeWatcher::new(pools.clone()));
///     let config = HttpConfig::default().with_live_updates(live.clone());
///     axum::serve(listener, read_only(pools, config))
///         .with_graceful_shutdown(async move {
///             stop.await;
///             live.close();
///         })
///         .await
/// }
/// ```
///
/// A poll runs on one of tokio's blocking threads, at most one at a time. It isn't counted
/// in [`HttpConfig::with_max_blocking`](crate::HttpConfig::with_max_blocking).
#[derive(Clone)]
pub struct LiveUpdates {
    inner: Arc<Inner>,
}

impl fmt::Debug for LiveUpdates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveUpdates")
            .field("interval", &self.inner.interval)
            .field("status", &*self.inner.status.borrow())
            .finish_non_exhaustive()
    }
}

impl LiveUpdates {
    /// Poll `watcher` every 2 seconds while someone listens.
    pub fn new(watcher: ChangeWatcher) -> Self {
        Self::with_interval(watcher, DEFAULT_INTERVAL)
    }

    /// Poll `watcher` while someone listens, with a pause of `interval` after each poll. Less
    /// than 100 milliseconds counts as 100 milliseconds.
    pub fn with_interval(watcher: ChangeWatcher, interval: Duration) -> Self {
        let inner = Inner {
            every_topic: watcher.every_topic(),
            watcher: Arc::new(Mutex::new(watcher)),
            interval: interval.max(MIN_INTERVAL),
            polling: Mutex::default(),
            changes: broadcast::Sender::new(BACKLOG),
            status: watch::Sender::new(Status::Starting),
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Listen, for example to pass the changes on in the host's own event stream. It counts
    /// as listening from the first [`next`](Subscription::next) until it is dropped.
    pub fn subscribe(&self) -> Subscription {
        Subscription {
            inner: Arc::clone(&self.inner),
            status: self.inner.status.subscribe(),
            changes: self.inner.changes.subscribe(),
            counted: false,
            greeted: false,
        }
    }

    /// End every stream, and any that is opened later as soon as it starts. Nothing is read
    /// any more. This can't be undone.
    pub fn close(&self) {
        self.inner.set_status(Status::Closed);
    }
}

/// Someone who listens to [`LiveUpdates`].
pub struct Subscription {
    inner: Arc<Inner>,
    status: watch::Receiver<Status>,
    changes: broadcast::Receiver<Changes>,
    /// Whether it is one of `Polling::listeners`.
    counted: bool,
    /// Whether it had its first message.
    greeted: bool,
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription").finish_non_exhaustive()
    }
}

impl Subscription {
    /// What changed, once something did. `None` after [`LiveUpdates::close`].
    ///
    /// The first call returns every topic, as soon as the store could be read: whoever reads
    /// what they show after that misses no later change. One that fell behind gets every
    /// topic too, in place of what it missed.
    ///
    /// It is cancel-safe: dropping the future loses no change.
    ///
    /// # Panics
    ///
    /// When it is polled outside a tokio runtime, or in one without a timer.
    pub async fn next(&mut self) -> Option<Changes> {
        if !self.counted {
            self.inner.arrive();
            self.counted = true;
        }
        if !self.greeted {
            let ready = match self.status.wait_for(|now| *now != Status::Starting).await {
                Ok(status) => *status == Status::Ready,
                // Can't happen: `inner` has the sender.
                Err(_) => false,
            };
            if !ready {
                return None;
            }
            self.greeted = true;
            return Some(self.start_over());
        }
        let received = tokio::select! {
            biased;
            () = closed(&mut self.status) => return None,
            received = self.changes.recv() => received,
        };
        match received {
            Ok(changes) => Some(changes),
            Err(RecvError::Lagged(_)) => Some(self.start_over()),
            // Can't happen: `inner` has the sender.
            Err(RecvError::Closed) => None,
        }
    }

    /// Every topic, in place of all that still waits: that is older than what the listener
    /// will read now.
    fn start_over(&mut self) -> Changes {
        self.changes = self.changes.resubscribe();
        self.inner.every_topic.clone()
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if self.counted {
            // The task sees it before its next poll.
            lock(&self.inner.polling).listeners -= 1;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    /// The polling task that runs, or will, hasn't read the store yet.
    Starting,
    /// It has, so whatever changes from now on is reported.
    Ready,
    /// Final.
    Closed,
}

#[derive(Default)]
struct Polling {
    listeners: usize,
    /// There is one while someone listens, and for up to an interval longer.
    task: Option<JoinHandle<()>>,
}

struct Inner {
    /// Locked on blocking threads only, as a poll holds it while it reads the store.
    watcher: Arc<Mutex<ChangeWatcher>>,
    every_topic: Changes,
    interval: Duration,
    polling: Mutex<Polling>,
    changes: broadcast::Sender<Changes>,
    status: watch::Sender<Status>,
}

impl Inner {
    /// Count a listener, and see that a task polls for it.
    fn arrive(self: &Arc<Self>) {
        let mut polling = lock(&self.polling);
        // A task also ends with the runtime it ran on.
        let running = polling
            .task
            .as_ref()
            .is_some_and(|task| !task.is_finished());
        if !running && !self.is_closed() {
            self.set_status(Status::Starting);
            polling.task = Some(tokio::spawn(watch_store(Arc::clone(self))));
        }
        // Last, as `spawn` panics outside a runtime. The task can't look before the lock is
        // free.
        polling.listeners += 1;
    }

    /// Whether the task is to poll again. If not, it counts as gone from here on: under the
    /// same lock as [`arrive`](Self::arrive), so a new listener never relies on a task that
    /// is about to end.
    fn keep_polling(&self) -> bool {
        let mut polling = lock(&self.polling);
        let keep = polling.listeners > 0 && !self.is_closed();
        if !keep {
            polling.task = None;
        }
        keep
    }

    fn is_closed(&self) -> bool {
        *self.status.borrow() == Status::Closed
    }

    fn set_status(&self, new: Status) {
        self.status.send_if_modified(|status| {
            let changes = *status != Status::Closed && *status != new;
            if changes {
                *status = new;
            }
            changes
        });
    }
}

/// Poll until nobody listens.
async fn watch_store(inner: Arc<Inner>) {
    let mut status = inner.status.subscribe();
    let mut failing = false;
    while inner.keep_polling() {
        let watcher = Arc::clone(&inner.watcher);
        let poll = tokio::task::spawn_blocking(move || lock(&watcher).poll(Utc::now()));
        let failure = match poll.await {
            Ok(Ok(changes)) => {
                if !changes.is_empty() {
                    // An error means that nobody listens any more.
                    let _ = inner.changes.send(changes);
                }
                // After the send: a listener that waits for this drops what was sent before,
                // which after an idle time is everything since the last listener left.
                inner.set_status(Status::Ready);
                None
            }
            Ok(Err(error)) => Some(cause(&error)),
            Err(error) if error.is_panic() => Some(error.to_string()),
            // The runtime is shutting down.
            Err(_) => return,
        };
        match failure {
            Some(error) if failing => tracing::debug!(error, "polling for changes still fails"),
            Some(error) => {
                failing = true;
                tracing::error!(error, "polling for changes failed; trying again");
            }
            None if failing => {
                failing = false;
                tracing::info!("polling for changes works again");
            }
            None => {}
        }
        // Either way the loop's condition decides.
        let _ = tokio::time::timeout(inner.interval, closed(&mut status)).await;
    }
}

async fn closed(status: &mut watch::Receiver<Status>) {
    // An error means that the sender is gone, which both callers rule out by holding it.
    let _ = status.wait_for(|status| *status == Status::Closed).await;
}

/// A panic in the host's label hook may poison the watcher, which keeps its last reading then.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
