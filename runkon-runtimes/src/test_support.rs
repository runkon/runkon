//! Test doubles shared by the runtime crates' tests. Enabled by `cfg(test)`
//! here and by the `test-utils` feature for downstream crates.

use crate::error::Result;
use crate::run::RunHandle;
use crate::tracker::RunTracker;

type RowFn = Box<dyn Fn() -> Result<Option<RunHandle>> + Send + Sync>;

/// A [`RunTracker`] whose `get_run` is supplied by the test and whose other
/// methods are no-ops. Stands in for a host whose write of the terminal event
/// failed, or succeeded, depending on the row it returns.
pub struct FixedRowTracker(RowFn);

impl FixedRowTracker {
    /// `get_run` always returns `Ok(Some(row))`.
    pub fn new(row: RunHandle) -> Self {
        Self(Box::new(move || Ok(Some(row.clone()))))
    }

    /// `get_run` returns whatever `f` produces, including errors or no row.
    pub fn from_fn(f: impl Fn() -> Result<Option<RunHandle>> + Send + Sync + 'static) -> Self {
        Self(Box::new(f))
    }
}

impl RunTracker for FixedRowTracker {
    fn record_pid(&self, _: &str, _: u32) -> Result<()> {
        Ok(())
    }
    fn record_runtime(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    fn mark_cancelled(&self, _: &str) -> Result<()> {
        Ok(())
    }
    fn mark_failed_if_running(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    fn get_run(&self, _: &str) -> Result<Option<RunHandle>> {
        (self.0)()
    }
}

/// A [`RuntimeEventSink`] that keeps every event it receives.
#[derive(Default, Clone)]
pub struct RecordingSink {
    /// The events received, in order.
    pub events: std::sync::Arc<std::sync::Mutex<Vec<crate::tracker::RuntimeEvent>>>,
}

impl crate::tracker::RuntimeEventSink for RecordingSink {
    fn on_event(&self, _run_id: &str, event: crate::tracker::RuntimeEvent) {
        self.events.lock().unwrap().push(event);
    }
}

/// Drains `lines` through `parser` with a turn cap of `max_turns`, using a temp log file that is
/// removed afterwards. Returns the outcome and the events the sink recorded.
pub fn drain_with_cap<L: AsRef<str>>(
    lines: &[L],
    max_turns: Option<u32>,
    parser: impl crate::headless::LineEventParser,
) -> (crate::headless::DrainOutcome, RecordingSink) {
    let input = lines
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<_>>()
        .join("\n");
    let log_file = std::env::temp_dir().join(format!(
        "test-drain-cap-{:?}.log",
        std::thread::current().id()
    ));
    let sink = RecordingSink::default();
    let outcome = crate::headless::drain_stream_json(
        std::io::Cursor::new(input.into_bytes()),
        "run-cap",
        &log_file,
        &sink,
        None,
        max_turns,
        parser,
    );
    let _ = std::fs::remove_file(&log_file);
    (outcome, sink)
}
