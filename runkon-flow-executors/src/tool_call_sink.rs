//! Passes an agent's tool calls from its runtime's events to the engine.

use std::sync::Arc;

use runkon_flow::extensions::{Extensions, ToolCallReporter};
use runkon_runtimes::tracker::{RunEventSink, RuntimeEvent, RuntimeEventSink};

/// `inner`, or `inner` wrapped so the agent's tool calls also reach the engine, when
/// `extensions` (a step's `ActionParams.extensions`) holds a [`ToolCallReporter`].
///
/// The engine puts a reporter there for an agent step that may give its pool place back
/// while its agent waits for long tool calls (`LongToolCalls` in runkon-flow). An agent
/// executor builds its runtime's event sink with it, so the runtime's
/// [`RuntimeEvent::ToolCallStarted`] and [`RuntimeEvent::ToolCallEnded`] reach the engine:
///
/// ```ignore
/// let event_sink = with_tool_call_reporter(host_sink, &params.extensions);
/// ```
///
/// Every event and raw value still goes to `inner`, in the same order.
pub fn with_tool_call_reporter(
    inner: Arc<dyn RunEventSink>,
    extensions: &Extensions,
) -> Arc<dyn RunEventSink> {
    match extensions.get::<ToolCallReporter>() {
        Some(reporter) => Arc::new(ToolCallSink {
            inner,
            reporter: (*reporter).clone(),
        }),
        None => inner,
    }
}

/// Reports tool-call events to the engine and passes every event on to `inner`.
struct ToolCallSink {
    inner: Arc<dyn RunEventSink>,
    reporter: ToolCallReporter,
}

impl RuntimeEventSink for ToolCallSink {
    fn on_event(&self, run_id: &str, event: RuntimeEvent) {
        match &event {
            RuntimeEvent::ToolCallStarted { id, runs_agent } => {
                self.reporter.started(id, *runs_agent)
            }
            RuntimeEvent::ToolCallEnded { id } => self.reporter.ended(id),
            _ => {}
        }
        self.inner.on_event(run_id, event);
    }

    fn on_raw_value(&self, run_id: &str, value: &serde_json::Value) {
        self.inner.on_raw_value(run_id, value);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use runkon_flow::extensions::ToolCallListener;

    use super::*;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl ToolCallListener for Recorder {
        fn started(&self, id: &str, runs_agent: bool) {
            self.0
                .lock()
                .unwrap()
                .push(format!("started {id} {runs_agent}"));
        }
        fn ended(&self, id: &str) {
            self.0.lock().unwrap().push(format!("ended {id}"));
        }
    }

    impl RuntimeEventSink for Recorder {
        fn on_event(&self, _run_id: &str, event: RuntimeEvent) {
            self.0.lock().unwrap().push(format!("event {event:?}"));
        }
        fn on_raw_value(&self, _run_id: &str, value: &serde_json::Value) {
            self.0.lock().unwrap().push(format!("raw {value}"));
        }
    }

    fn init() -> RuntimeEvent {
        RuntimeEvent::Init {
            model: None,
            session_id: None,
        }
    }

    #[test]
    fn without_a_reporter_the_sink_is_returned_unchanged() {
        let inner: Arc<dyn RunEventSink> = Arc::new(Recorder::default());
        let sink = with_tool_call_reporter(Arc::clone(&inner), &Extensions::default());
        assert!(Arc::ptr_eq(&inner, &sink));
    }

    #[test]
    fn tool_calls_reach_the_reporter_and_every_event_the_inner_sink() {
        let reported = Arc::new(Recorder::default());
        let mut extensions = Extensions::default();
        let listener: Arc<dyn ToolCallListener> = reported.clone();
        extensions.insert(ToolCallReporter::new(listener));
        let inner = Arc::new(Recorder::default());
        let sink = with_tool_call_reporter(inner.clone(), &extensions);

        sink.on_raw_value("r", &serde_json::json!({"type": "assistant"}));
        sink.on_event(
            "r",
            RuntimeEvent::ToolCallStarted {
                id: "t1".into(),
                runs_agent: true,
            },
        );
        sink.on_event("r", init());
        sink.on_event("r", RuntimeEvent::ToolCallEnded { id: "t1".into() });

        assert_eq!(
            *reported.0.lock().unwrap(),
            vec!["started t1 true".to_string(), "ended t1".to_string()]
        );
        let passed = inner.0.lock().unwrap();
        assert_eq!(passed.len(), 4, "{passed:?}");
        assert!(passed[0].starts_with("raw "));
        assert!(passed[1].contains("ToolCallStarted"));
        assert!(passed[2].contains("Init"));
        assert!(passed[3].contains("ToolCallEnded"));
    }
}
