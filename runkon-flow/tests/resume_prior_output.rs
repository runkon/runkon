//! On resume, the first attempt of a step whose earlier attempt failed carries a
//! `PriorStepAttempt` in `ActionParams.extensions`, so an agent executor can reuse that
//! attempt's output instead of re-running it (#143).

mod common;

use std::sync::{Arc, Mutex};

use runkon_flow::dsl::{AgentRef, ParallelNode, WorkflowNode};
use runkon_flow::engine_error::EngineError;
use runkon_flow::extensions::PriorStepAttempt;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::action_executor::{
    ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::{NewRun, NewStep, StepUpdate};
use runkon_flow::traits::run_context::RunContext;
use runkon_flow::FlowEngineBuilder;

use common::{call_node, make_def, make_persistence, named_executors};

/// Records the `PriorStepAttempt` (if any) of every dispatch; fails the first
/// `fail_times` dispatches.
struct Recorder {
    name: &'static str,
    seen: Arc<Mutex<Vec<Option<String>>>>,
    fail_times: usize,
}

impl ActionExecutor for Recorder {
    fn name(&self) -> &str {
        self.name
    }

    fn execute(
        &self,
        _: &dyn RunContext,
        _: &StepInfo,
        params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        let mut seen = self.seen.lock().unwrap();
        seen.push(
            params
                .extensions
                .get::<PriorStepAttempt>()
                .map(|p| p.child_run_id.clone()),
        );
        if seen.len() <= self.fail_times {
            return Err(EngineError::Workflow("boom".to_string()));
        }
        Ok(ActionOutput::default())
    }
}

fn new_run(p: &InMemoryWorkflowPersistence, name: &str) -> String {
    p.create_run(
        NewRun {
            workflow_name: name.to_string(),
            parent_run_id: String::new(),
            parent_workflow_run_id: None,
            dry_run: false,
            trigger: "test".to_string(),
            definition_snapshot: None,
        },
        chrono::Utc::now(),
    )
    .unwrap()
    .id
}

/// Seed a step row for `step` at `pos` with the given terminal status.
fn seed(
    p: &InMemoryWorkflowPersistence,
    run_id: &str,
    step: &str,
    pos: i64,
    status: WorkflowStepStatus,
    child: Option<&str>,
) {
    let id = p
        .insert_step(
            NewStep {
                generation: 0,
                workflow_run_id: run_id.to_string(),
                step_name: step.to_string(),
                role: "actor".to_string(),
                can_commit: false,
                position: pos,
                iteration: 0,
                retry_count: Some(0),
                gate: None,
                script: None,
            },
            chrono::Utc::now(),
        )
        .unwrap();
    p.update_step(
        &id,
        StepUpdate {
            child_run_id: child.map(String::from),
            result_text: Some("structured output validation: bad".to_string()),
            ..StepUpdate::new(0, status)
        },
        chrono::Utc::now(),
    )
    .unwrap();
}

fn resume(
    p: &Arc<InMemoryWorkflowPersistence>,
    run_id: &str,
    def: &runkon_flow::dsl::WorkflowDef,
    execs: Vec<Box<dyn ActionExecutor>>,
) -> runkon_flow::types::WorkflowResult {
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(p) as Arc<dyn WorkflowPersistence>,
        run_id.to_string(),
    );
    state.action_registry = Arc::new(ActionRegistry::from_executors(named_executors(execs), None));
    state.workflow_name = def.name.clone();
    let engine = FlowEngineBuilder::new().build().unwrap();
    engine.resume(def, &mut state).unwrap()
}

#[test]
fn resumed_step_gets_prior_attempt_on_first_dispatch_only() {
    let p = make_persistence();
    let run_id = new_run(&p, "wf");
    seed(
        &p,
        &run_id,
        "plan",
        0,
        WorkflowStepStatus::Failed,
        Some("agent-run-1"),
    );
    let seen = Arc::new(Mutex::new(vec![]));
    let def = make_def(
        "wf",
        vec![WorkflowNode::Call({
            let WorkflowNode::Call(mut c) = call_node("plan") else {
                unreachable!()
            };
            c.retries = 1;
            c
        })],
    );
    let exec = Recorder {
        name: "plan",
        seen: Arc::clone(&seen),
        fail_times: 1,
    };
    let result = resume(&p, &run_id, &def, vec![Box::new(exec)]);
    assert!(result.all_succeeded);
    assert_eq!(
        *seen.lock().unwrap(),
        vec![Some("agent-run-1".to_string()), None],
        "the retry attempt must run fresh"
    );
}

#[test]
fn fresh_run_and_unlinked_failure_get_no_prior_attempt() {
    // A failed row with no child run: nothing to recover from.
    let p = make_persistence();
    let run_id = new_run(&p, "wf");
    seed(&p, &run_id, "plan", 0, WorkflowStepStatus::Failed, None);
    seed(&p, &run_id, "other", 1, WorkflowStepStatus::Completed, None);
    let seen = Arc::new(Mutex::new(vec![]));
    let def = make_def("wf", vec![call_node("plan"), call_node("other")]);
    let result = resume(
        &p,
        &run_id,
        &def,
        vec![
            Box::new(Recorder {
                name: "plan",
                seen: Arc::clone(&seen),
                fail_times: 0,
            }),
            Box::new(Recorder {
                name: "other",
                seen: Arc::clone(&seen),
                fail_times: 0,
            }),
        ],
    );
    assert!(result.all_succeeded);
    // `other` completed earlier, so it is skipped; `plan` ran once with no extension.
    assert_eq!(*seen.lock().unwrap(), vec![None]);

    // A non-resume run never carries it.
    let p = make_persistence();
    let seen = Arc::new(Mutex::new(vec![]));
    let mut state = common::make_state(
        "wf",
        Arc::clone(&p),
        named_executors([Box::new(Recorder {
            name: "plan",
            seen: Arc::clone(&seen),
            fail_times: 0,
        }) as Box<dyn ActionExecutor>]),
    );
    let engine = FlowEngineBuilder::new().build().unwrap();
    engine
        .run(&make_def("wf", vec![call_node("plan")]), &mut state)
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec![None]);
}

#[test]
fn parallel_branch_gets_prior_attempt_on_resume() {
    let p = make_persistence();
    let run_id = new_run(&p, "wf");
    seed(&p, &run_id, "a", 0, WorkflowStepStatus::Completed, None);
    seed(
        &p,
        &run_id,
        "b",
        1,
        WorkflowStepStatus::Failed,
        Some("agent-run-b"),
    );
    let seen_a = Arc::new(Mutex::new(vec![]));
    let seen_b = Arc::new(Mutex::new(vec![]));
    let def = make_def(
        "wf",
        vec![WorkflowNode::Parallel(ParallelNode {
            fail_fast: true,
            min_success: None,
            calls: vec![AgentRef::Name("a".into()), AgentRef::Name("b".into())],
            output: None,
            call_outputs: Default::default(),
            with: vec![],
            call_with: Default::default(),
            call_if: Default::default(),
            call_retries: Default::default(),
            call_require_output: Default::default(),
            resource: None,
        })],
    );
    let result = resume(
        &p,
        &run_id,
        &def,
        vec![
            Box::new(Recorder {
                name: "a",
                seen: Arc::clone(&seen_a),
                fail_times: 0,
            }),
            Box::new(Recorder {
                name: "b",
                seen: Arc::clone(&seen_b),
                fail_times: 0,
            }),
        ],
    );
    assert!(result.all_succeeded);
    assert!(
        seen_a.lock().unwrap().is_empty(),
        "completed branch skipped"
    );
    assert_eq!(
        *seen_b.lock().unwrap(),
        vec![Some("agent-run-b".to_string())]
    );
}

/// A script step's attempt left `running` with a wait and a progress (an engine that
/// stopped while the script waited for a person): the resumed run's attempt of the step
/// starts without a wait and without `progress_at`, shows neither while it runs, and ends
/// with neither.
#[test]
fn a_resumed_script_step_starts_without_a_wait() {
    use runkon_flow::dsl::ScriptNode;
    use runkon_flow::traits::persistence::StepProgressUpdate;
    use runkon_flow::ScriptWait;

    let p = make_persistence();
    let run_id = new_run(&p, "wf");
    let old = p
        .insert_step(
            NewStep {
                generation: 0,
                workflow_run_id: run_id.clone(),
                step_name: "waits".to_string(),
                role: runkon_flow::constants::STEP_ROLE_SCRIPT.to_string(),
                can_commit: false,
                position: 0,
                iteration: 0,
                retry_count: Some(0),
                gate: None,
                script: None,
            },
            chrono::Utc::now(),
        )
        .unwrap();
    p.set_step_progress(
        &old,
        StepProgressUpdate {
            generation: 0,
            output_file: None,
            progress: Some(runkon_flow::types::StepProgress {
                doing: "UI tests".to_string(),
                done: Some(43),
                total: Some(74),
            }),
            progress_at: Some(chrono::Utc::now()),
            last_output_at: None,
            script_wait: Some(ScriptWait::Person {
                message: "Unlock the keychain".to_string(),
                since_at: chrono::Utc::now(),
            }),
        },
    )
    .unwrap();
    assert!(p.get_steps(&run_id).unwrap()[0].script_wait.is_some());
    assert!(p.get_steps(&run_id).unwrap()[0].progress_at.is_some());

    let def = make_def(
        "wf",
        vec![WorkflowNode::Script(ScriptNode {
            name: "waits".to_string(),
            run: "sleep 0.5".to_string(),
            env: std::collections::HashMap::new(),
            timeout: Some(30),
            retries: 0,
            on_fail: None,
            as_identity: None,
            resource: None,
        })],
    );
    // Watch the resumed attempt's row while it runs.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let (p, run_id, old, stop) = (
            Arc::clone(&p),
            run_id.clone(),
            old.clone(),
            Arc::clone(&stop),
        );
        std::thread::spawn(move || {
            let (mut seen_running, mut seen_wait, mut seen_progress_at) = (false, false, false);
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                for s in p.get_steps(&run_id).unwrap() {
                    if s.id != old && s.status == WorkflowStepStatus::Running {
                        seen_running = true;
                        seen_wait |= s.script_wait.is_some();
                        seen_progress_at |= s.progress_at.is_some();
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            (seen_running, seen_wait, seen_progress_at)
        })
    };
    let result = resume(&p, &run_id, &def, vec![]);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (seen_running, seen_wait, seen_progress_at) = watcher.join().unwrap();
    assert!(result.all_succeeded);
    assert!(seen_running, "the resumed attempt was seen running");
    assert!(!seen_wait, "the resumed attempt never showed a wait");
    assert!(
        !seen_progress_at,
        "the resumed attempt never showed a progress_at"
    );
    let resumed: Vec<_> = p
        .get_steps(&run_id)
        .unwrap()
        .into_iter()
        .filter(|s| s.id != old)
        .collect();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].status, WorkflowStepStatus::Completed);
    assert_eq!(resumed[0].script_wait, None);
    assert_eq!(resumed[0].progress_at, None);
}
