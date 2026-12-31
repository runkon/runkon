//! The workflow run fixtures of the tests of the runs' operations and routes.

/// Declare `mod run_fixtures`: runs, gates and waiting steps made through a
/// `dyn WorkflowPersistence`, as an engine would leave them.
///
/// A macro, like the conformance suites, so that this crate needs no runkon crate: the
/// caller needs `runkon-flow` and `chrono`.
#[macro_export]
macro_rules! run_fixtures {
    () => {
        // Each test binary uses the fixtures it needs.
        #[allow(dead_code)]
        mod run_fixtures {
            use chrono::{DateTime, Utc};
            use runkon_flow::dsl::GateKind;
            use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
            use runkon_flow::traits::persistence::{
                GateOption, GateStepInfo, NewRun, NewStep, StepUpdate, WorkflowPersistence,
            };
            use runkon_flow::types::{PoolKey, WaitingOn};

            /// The lease token of a run an engine holds, which no result may show.
            pub const TOKEN: &str = "lease-token-that-must-not-leak";

            /// A pending run of `workflow`, under `parent` when given.
            pub fn create_run(
                runs: &dyn WorkflowPersistence,
                workflow: &str,
                parent: Option<&str>,
                now: DateTime<Utc>,
            ) -> String {
                let new = NewRun {
                    workflow_name: workflow.into(),
                    parent_run_id: String::new(),
                    dry_run: false,
                    trigger: "manual".into(),
                    definition_snapshot: None,
                    parent_workflow_run_id: parent.map(str::to_string),
                };
                runs.create_run(new, now).expect("create_run").id
            }

            /// The run's lease generation, which a write of its steps has to name.
            pub fn generation(runs: &dyn WorkflowPersistence, run: &str) -> i64 {
                runs.get_run(run)
                    .expect("get_run")
                    .expect("the run")
                    .generation
            }

            /// Put `run` in `status`; `waiting` as [`set_waiting`] does.
            pub fn set_status(
                runs: &dyn WorkflowPersistence,
                run: &str,
                status: WorkflowRunStatus,
                now: DateTime<Utc>,
            ) {
                if status == WorkflowRunStatus::Waiting {
                    return set_waiting(runs, run, now);
                }
                let _ = runs
                    .update_run_status(run, status, None, None, now)
                    .expect("status");
            }

            /// `run` left `waiting` as an engine leaves it: under a lease that it then
            /// gives up.
            pub fn set_waiting(runs: &dyn WorkflowPersistence, run: &str, now: DateTime<Utc>) {
                let engine = "an-engine-that-left";
                let generation = runs
                    .acquire_lease(run, engine, 60, now)
                    .expect("acquire_lease")
                    .expect("leased");
                let waiting_on = WaitingOn::Resource {
                    run_id: run.to_string(),
                    pool: PoolKey::new("agent"),
                    step: "build".into(),
                    since: now.to_rfc3339(),
                };
                assert!(runs
                    .set_run_waiting(run, engine, generation, &waiting_on)
                    .expect("set_run_waiting"));
                assert!(runs
                    .release_lease(run, engine, generation)
                    .expect("release_lease"));
            }

            /// A human approval gate with `options`, each labelled in capitals.
            pub fn person_gate(options: Vec<&str>) -> GateStepInfo {
                GateStepInfo {
                    gate_type: GateKind::HumanApproval,
                    prompt: Some("Ship it?".into()),
                    timeout_secs: None,
                    options: options
                        .into_iter()
                        .map(|value| GateOption {
                            value: value.to_string(),
                            label: value.to_uppercase(),
                        })
                        .collect(),
                }
            }

            /// A write of a step's status and nothing else.
            pub fn status_only(generation: i64, status: WorkflowStepStatus) -> StepUpdate {
                StepUpdate::new(generation, status)
            }

            /// Put the step `id` of `run` in `status`.
            pub fn set_step_status(
                runs: &dyn WorkflowPersistence,
                run: &str,
                id: &str,
                status: WorkflowStepStatus,
                now: DateTime<Utc>,
            ) {
                let update = status_only(generation(runs, run), status);
                runs.update_step(id, update, now).expect("update_step");
            }

            /// A pending step of `run` named `name`; a gate when `gate` is given.
            pub fn insert_step(
                runs: &dyn WorkflowPersistence,
                run: &str,
                name: &str,
                gate: Option<GateStepInfo>,
                now: DateTime<Utc>,
            ) -> String {
                let role = if gate.is_some() { "gate" } else { "actor" };
                insert_step_with_role(runs, run, name, role, gate, now)
            }

            /// A pending step of `run` named `name` with the given `role`.
            pub fn insert_step_with_role(
                runs: &dyn WorkflowPersistence,
                run: &str,
                name: &str,
                role: &str,
                gate: Option<GateStepInfo>,
                now: DateTime<Utc>,
            ) -> String {
                let new = NewStep {
                    generation: generation(runs, run),
                    workflow_run_id: run.to_string(),
                    step_name: name.to_string(),
                    role: role.to_string(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: None,
                    gate,
                    script: None,
                };
                runs.insert_step(new, now).expect("insert_step")
            }

            /// A step as [`insert_step`] makes it, made `waiting`.
            pub fn waiting_step(
                runs: &dyn WorkflowPersistence,
                run: &str,
                name: &str,
                gate: Option<GateStepInfo>,
                now: DateTime<Utc>,
            ) -> String {
                let id = insert_step(runs, run, name, gate, now);
                set_step_status(runs, run, &id, WorkflowStepStatus::Waiting, now);
                id
            }
        }
    };
}
