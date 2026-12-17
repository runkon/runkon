//! Layered lookup: a `call workflow` child and its script resolve through the host's
//! fallback roots, and engine validation resolves the child the same way.
#![cfg(unix)]

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use runkon_flow::dsl::parse_workflow_str;
use runkon_flow::engine::{ChildWorkflowContext, ChildWorkflowInput, ChildWorkflowRunner};
use runkon_flow::engine_error::{EngineError, Result as EngineResult};
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowStepStatus;
use runkon_flow::traits::action_executor::{
    ActionExecutor, ActionOutput, ActionParams, ActionRegistry, StepInfo,
};
use runkon_flow::traits::persistence::prelude::*;
use runkon_flow::traits::persistence::NewRun;
use runkon_flow::traits::run_context::{NoopRunContext, RunContext};
use runkon_flow::traits::script_env_provider::NoOpScriptEnvProvider;
use runkon_flow::types::{WorkflowResult, WorkflowRun};
use runkon_flow::{
    ChildRunInput, DirectoryWorkflowResolver, FallbackRoots, FlowEngine, FlowEngineBuilder,
    ItemProviderRegistry, WorkflowResolver,
};

/// Records whether the run context it sees carries the expected fallback roots.
struct Recorder {
    expected: FallbackRoots,
    seen: Arc<Mutex<Vec<bool>>>,
}

impl ActionExecutor for Recorder {
    fn name(&self) -> &str {
        "recorder"
    }

    fn execute(
        &self,
        ctx: &dyn RunContext,
        _info: &StepInfo,
        _params: &ActionParams,
    ) -> Result<ActionOutput, EngineError> {
        self.seen
            .lock()
            .unwrap()
            .push(ctx.fallback_roots() == &self.expected);
        Ok(ActionOutput::default())
    }
}

/// Resolves the child through the (layered) directory resolver and runs it with
/// `FlowEngine::run_child`, as a host's runner does. `run_child` hands the parent's run
/// context to the child, which is what carries the fallback roots.
struct LayeredChildRunner {
    engine: Arc<FlowEngine>,
    persistence: Arc<InMemoryWorkflowPersistence>,
    registry: Arc<ActionRegistry>,
    resolver: DirectoryWorkflowResolver,
}

impl ChildWorkflowRunner for LayeredChildRunner {
    fn execute_child(
        &self,
        workflow_name: &str,
        parent_ctx: &ChildWorkflowContext,
        params: ChildWorkflowInput,
    ) -> EngineResult<WorkflowResult> {
        let def = self.resolver.resolve(workflow_name)?;
        let run = self.persistence.create_run(
            NewRun {
                workflow_name: workflow_name.to_string(),
                parent_run_id: parent_ctx.workflow_run_id.clone(),
                parent_workflow_run_id: Some(parent_ctx.workflow_run_id.clone()),
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
            },
            chrono::Utc::now(),
        )?;
        let input = ChildRunInput::new(
            run.id,
            Arc::clone(&self.persistence) as Arc<dyn WorkflowPersistence>,
            Arc::clone(&self.registry),
            Arc::new(ItemProviderRegistry::new()),
            Arc::new(NoOpScriptEnvProvider),
            params.depth,
            params.cancellation,
        );
        self.engine.run_child(&def, input, parent_ctx)
    }

    fn resume_child(
        &self,
        _id: &str,
        _model: Option<&str>,
        _ctx: &ChildWorkflowContext,
    ) -> EngineResult<WorkflowResult> {
        unimplemented!()
    }

    fn find_resumable_child(&self, _p: &str, _w: &str) -> EngineResult<Option<WorkflowRun>> {
        Ok(None)
    }
}

fn write(root: &Path, rel: &str, content: &str, mode: u32) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, content).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
}

const PARENT: &str = "workflow parent {\n    call workflow child {\n    }\n}\n";
const CHILD: &str = "workflow child {\n    script base-script {\n        run = \".conductor/scripts/base.sh\"\n    }\n    call recorder\n}\n";

#[test]
fn child_workflow_and_its_script_resolve_through_fallback_roots() {
    let repo = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    // The repo has no workflows or scripts; everything lives in the base.
    write(base.path(), ".conductor/workflows/child.wf", CHILD, 0o644);
    write(
        base.path(),
        ".conductor/scripts/base.sh",
        "#!/bin/sh\necho from-base\n",
        0o755,
    );
    let roots = FallbackRoots::new([base.path()]).unwrap();
    let repo_wf_dir = repo.path().join(".conductor/workflows");
    std::fs::create_dir_all(&repo_wf_dir).unwrap();

    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = || {
        Box::new(Recorder {
            expected: roots.clone(),
            seen: Arc::clone(&seen),
        }) as Box<dyn ActionExecutor>
    };
    let engine = Arc::new(
        FlowEngineBuilder::new()
            .action(recorder())
            .workflow_dir_with_fallbacks(&repo_wf_dir, &roots, ".conductor/workflows")
            .build()
            .expect("engine build"),
    );
    let registry = Arc::new(ActionRegistry::from_executors(
        HashMap::from([("recorder".to_string(), recorder())]),
        None,
    ));

    let parent = parse_workflow_str(PARENT, "parent.wf").unwrap();

    // Validation resolves the child (and so covers it) through the same layers.
    engine.validate(&parent).expect("validate");

    let persistence = Arc::new(InMemoryWorkflowPersistence::new());
    let run = persistence
        .create_run(
            NewRun {
                workflow_name: "parent".to_string(),
                parent_run_id: String::new(),
                parent_workflow_run_id: None,
                dry_run: false,
                trigger: "test".to_string(),
                definition_snapshot: None,
            },
            chrono::Utc::now(),
        )
        .unwrap();
    let parent_run_id = run.id.clone();
    let mut state = runkon_flow::test_helpers::make_test_execution_state(
        Arc::clone(&persistence) as Arc<dyn WorkflowPersistence>,
        run.id,
    );
    state.action_registry = Arc::clone(&registry);
    state.workflow_name = "parent".to_string();
    state.run_ctx = Arc::new(
        NoopRunContext::default()
            .with_working_dir(repo.path())
            .with_fallback_roots(roots.clone()),
    );
    state.child_runner = Some(Arc::new(LayeredChildRunner {
        engine: Arc::clone(&engine),
        persistence: Arc::clone(&persistence),
        registry: Arc::clone(&registry),
        resolver: DirectoryWorkflowResolver::new(&repo_wf_dir)
            .with_fallback_roots(&roots, ".conductor/workflows"),
    }));

    let result = engine.run(&parent, &mut state).expect("run");
    assert!(result.all_succeeded);

    // The child's script exists only in the base, and ran.
    let child_run_id = persistence
        .get_steps(&parent_run_id)
        .unwrap()
        .into_iter()
        .find_map(|s| s.child_run_id)
        .expect("parent step records its child run");
    let script_step = persistence
        .get_steps(&child_run_id)
        .unwrap()
        .into_iter()
        .find(|s| s.step_name == "base-script")
        .expect("script step recorded");
    assert_eq!(script_step.status, WorkflowStepStatus::Completed);
    assert!(script_step
        .context_out
        .as_deref()
        .unwrap_or_default()
        .contains("from-base"));

    // The child's executor saw the same fallback roots as the parent.
    assert_eq!(*seen.lock().unwrap(), vec![true]);
}

#[test]
fn validation_reports_a_child_missing_from_every_layer() {
    let repo = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    let repo_wf_dir = repo.path().join(".conductor/workflows");
    std::fs::create_dir_all(&repo_wf_dir).unwrap();
    std::fs::create_dir_all(base.path().join(".conductor/workflows")).unwrap();
    let roots = FallbackRoots::new([base.path()]).unwrap();
    let engine = FlowEngineBuilder::new()
        .workflow_dir_with_fallbacks(&repo_wf_dir, &roots, ".conductor/workflows")
        .build()
        .unwrap();
    let parent = parse_workflow_str(PARENT, "parent.wf").unwrap();
    assert!(engine.validate(&parent).is_err());

    write(
        base.path(),
        ".conductor/workflows/child.wf",
        "workflow child {\n}\n",
        0o644,
    );
    engine
        .validate(&parent)
        .expect("child now resolves from the fallback dir");
}
