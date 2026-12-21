//! The runs' routes, end to end: listing and reading runs, cancelling, a resume without a
//! queue, reading and answering a gate as the caller, what needs a person, and no lease
//! token in any body.

mod common;

use std::sync::Arc;

use axum::Router;
use chrono::Utc;
use common::{empty, json_request, request, send, Events, Fixed, Reply};
use runkon_flow::dsl::GateKind;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::traits::persistence::{
    GateStepInfo, NewRun, NewStep, StepUpdate, WorkflowPersistence,
};
use runkon_flow::types::WaitingOn;
use runkon_http::{read_only, with_changes, Action, HttpConfig, Operation, Ops};
use runkon_ops::{PoolOps, RunOps};
use runkon_pool::{InMemoryPoolStore, PoolKey, PoolSpec, PoolStore};
use serde_json::{json, Value};

/// The lease token of a run an engine holds, which no body may show.
const TOKEN: &str = "lease-token-that-must-not-leak";

/// A run id no run has.
const NO_RUN: &str = "01JA0000000000000000000009";

/// Runs in memory, with operations on them and on one pool.
struct Runs {
    runs: Arc<dyn WorkflowPersistence>,
    pools: Arc<dyn PoolStore>,
}

impl Runs {
    fn new() -> Self {
        let pools = InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)]).expect("valid specs");
        Self {
            runs: Arc::new(InMemoryWorkflowPersistence::new()),
            pools: Arc::new(pools),
        }
    }

    fn ops(&self) -> Ops {
        Ops::from(PoolOps::new(Arc::clone(&self.pools)))
            .with_runs(RunOps::new(Arc::clone(&self.runs), Arc::clone(&self.pools)))
    }

    fn reads(&self) -> Router {
        read_only(self.ops(), HttpConfig::default())
    }

    fn changes(&self, authorizer: Arc<Fixed>) -> Router {
        with_changes(self.ops(), HttpConfig::default(), authorizer)
    }

    /// A pending run of `workflow`, under `parent` when given.
    fn run(&self, workflow: &str, parent: Option<&str>) -> String {
        let new = NewRun {
            workflow_name: workflow.into(),
            parent_run_id: String::new(),
            dry_run: false,
            trigger: "manual".into(),
            definition_snapshot: None,
            parent_workflow_run_id: parent.map(str::to_string),
        };
        self.runs
            .create_run(new, Utc::now())
            .expect("create_run")
            .id
    }

    /// The run's lease generation, which a write of its steps has to name.
    fn generation(&self, run: &str) -> i64 {
        self.runs
            .get_run(run)
            .expect("get_run")
            .expect("the run")
            .generation
    }

    fn set_status(&self, run: &str, status: WorkflowRunStatus) {
        if status == WorkflowRunStatus::Waiting {
            return self.set_waiting(run);
        }
        let _ = self
            .runs
            .update_run_status(run, status, None, None, Utc::now())
            .expect("status");
    }

    /// `run` left `waiting` as an engine leaves it: under a lease that it then gives up.
    fn set_waiting(&self, run: &str) {
        let engine = "an-engine-that-left";
        let generation = self
            .runs
            .acquire_lease(run, engine, 60, Utc::now())
            .expect("acquire_lease")
            .expect("leased");
        let waiting_on = WaitingOn::Resource {
            run_id: run.to_string(),
            pool: PoolKey::new("agent"),
            step: "build".into(),
            since: Utc::now().to_rfc3339(),
        };
        assert!(self
            .runs
            .set_run_waiting(run, engine, generation, &waiting_on)
            .expect("set_run_waiting"));
        assert!(self
            .runs
            .release_lease(run, engine, generation)
            .expect("release_lease"));
    }

    fn status(&self, run: &str) -> WorkflowRunStatus {
        self.runs
            .get_run(run)
            .expect("get_run")
            .expect("the run")
            .status
    }

    /// A gate for a person of `run`, waiting.
    fn gate(&self, run: &str) -> String {
        let gate = GateStepInfo {
            gate_type: GateKind::HumanApproval,
            prompt: Some("Ship it?".into()),
            timeout_secs: None,
            options: Vec::new(),
        };
        let id = self
            .runs
            .insert_step(
                NewStep {
                    generation: self.generation(run),
                    workflow_run_id: run.to_string(),
                    step_name: "sign_off".into(),
                    role: "gate".into(),
                    can_commit: false,
                    position: 0,
                    iteration: 0,
                    retry_count: None,
                    gate: Some(gate),
                },
                Utc::now(),
            )
            .expect("insert_step");
        let waiting = StepUpdate {
            generation: self.generation(run),
            status: WorkflowStepStatus::Waiting,
            child_run_id: None,
            result_text: None,
            context_out: None,
            markers_out: None,
            retry_count: None,
            structured_output: None,
            step_error: None,
            output_file: None,
        };
        self.runs
            .update_step(&id, waiting, Utc::now())
            .expect("waiting");
        id
    }

    /// A run waiting at a gate, held by an engine with [`TOKEN`].
    fn held_gate(&self) -> (String, String) {
        let run = self.run("ticket-to-pr", None);
        self.set_status(&run, WorkflowRunStatus::Waiting);
        let gate = self.gate(&run);
        self.runs
            .acquire_lease(&run, TOKEN, 600, Utc::now())
            .expect("acquire_lease")
            .expect("leased");
        (run, gate)
    }
}

fn get(path: &str) -> axum::http::Request<axum::body::Body> {
    empty(request("GET", path))
}

/// No body shows a lease.
#[track_caller]
fn no_lease(reply: &Reply) {
    let text = reply.body.to_string();
    for secret in [TOKEN, "owner_token", "lease_until", "generation"] {
        assert!(!text.contains(secret), "{secret} in {text}");
    }
}

#[tokio::test]
async fn runs_are_listed_and_read_with_their_children() {
    let runs = Runs::new();
    let parent = runs.run("ticket-to-pr", None);
    let child = runs.run("review", Some(&parent));
    let router = runs.reads();

    let reply = send(&router, get("/runs")).await;
    assert_eq!(reply.status, 200);
    let mut ids: Vec<&str> = reply.body["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|run| run["id"].as_str().unwrap())
        .collect();
    // Both began in the same instant, so their order is the store's.
    ids.sort();
    let mut both = [child.as_str(), parent.as_str()];
    both.sort();
    assert_eq!(ids, both);
    assert_eq!(reply.body["next"], Value::Null);

    let reply = send(&router, get("/runs?roots=true")).await;
    assert_eq!(reply.body["runs"].as_array().unwrap().len(), 1);
    assert_eq!(reply.body["runs"][0]["id"], parent.as_str());

    let reply = send(&router, get("/runs?workflow=review")).await;
    assert_eq!(reply.body["runs"].as_array().unwrap().len(), 1);
    assert_eq!(reply.body["runs"][0]["id"], child.as_str());

    let reply = send(&router, get(&format!("/runs/{parent}"))).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["run"]["id"], parent.as_str());
    assert_eq!(reply.body["run"]["status"], "pending");
    assert_eq!(reply.body["children"][0]["id"], child.as_str());
}

#[tokio::test]
async fn statuses_are_repeated_or_comma_separated() {
    let runs = Runs::new();
    let pending = runs.run("a", None);
    let running = runs.run("b", None);
    runs.set_status(&running, WorkflowRunStatus::Running);
    let failed = runs.run("c", None);
    runs.set_status(&failed, WorkflowRunStatus::Failed);
    let router = runs.reads();

    let ids = |reply: &Reply| -> Vec<String> {
        let mut ids: Vec<String> = reply.body["runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|run| run["id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        ids
    };
    let mut both = vec![pending.clone(), failed.clone()];
    both.sort();
    for query in ["status=pending,failed", "status=pending&status=failed"] {
        let reply = send(&router, get(&format!("/runs?{query}"))).await;
        assert_eq!(reply.status, 200, "{query}");
        assert_eq!(ids(&reply), both, "{query}");
    }
    let reply = send(&router, get("/runs?status=running")).await;
    assert_eq!(ids(&reply), [running]);
}

#[tokio::test]
async fn a_wrong_query_is_refused() {
    let router = Runs::new().reads();
    for (query, code) in [
        ("status=asleep", "invalid_query"),
        ("roots=maybe", "invalid_query"),
        ("limit=many", "invalid_query"),
        ("limit=0", "invalid_limit"),
        ("after=not-a-run", "invalid_cursor"),
    ] {
        let reply = send(&router, get(&format!("/runs?{query}"))).await;
        assert_eq!(reply.status, 422, "{query}");
        assert_eq!(reply.code(), code, "{query}");
    }
}

#[tokio::test]
async fn a_run_or_gate_that_isnt_there_is_not_found() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    let router = runs.reads();
    let reply = send(&router, get(&format!("/runs/{NO_RUN}"))).await;
    assert_eq!((reply.status, reply.code()), (404, "run_not_found"));
    let reply = send(&router, get(&format!("/runs/{run}/gates/{NO_RUN}"))).await;
    assert_eq!((reply.status, reply.code()), (404, "gate_not_found"));
}

#[tokio::test]
async fn a_gate_is_answered_as_the_caller_and_a_second_answer_is_a_conflict() {
    let runs = Runs::new();
    let (run, gate) = runs.held_gate();
    let authorizer = Fixed::yes();
    let router = runs.changes(Arc::clone(&authorizer));
    let path = format!("/runs/{run}/gates/{gate}");

    let reply = send(&router, get(&path)).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["status"], "waiting");
    assert_eq!(reply.body["prompt"], "Ship it?");
    no_lease(&reply);
    authorizer.take_asked();

    // The body can't name who answers.
    let named = json!({ "decision": "approve", "by": "mallory" });
    let reply = send(&router, json_request("POST", &path, &named)).await;
    assert_eq!((reply.status, reply.code()), (422, "invalid_body"));
    authorizer.take_asked();

    let answer = json!({ "decision": "approve", "feedback": "looks good" });
    let reply = send(&router, json_request("POST", &path, &answer)).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["gate"]["answer"]["decision"], "approve");
    assert_eq!(reply.body["gate"]["answer"]["by"], "ann");
    assert_eq!(reply.body["gate"]["answer"]["feedback"], "looks good");
    // An engine holds the run, so it goes on.
    assert_eq!(reply.body["next"], json!({ "for": "engine" }));
    no_lease(&reply);
    let step = runs
        .runs
        .get_steps(&run)
        .unwrap()
        .into_iter()
        .find(|step| step.id == gate)
        .unwrap();
    assert_eq!(step.gate_approved_by.as_deref(), Some("ann"));

    let asked = authorizer.take_asked();
    let expected = Action::new(Operation::AnswerGate)
        .with_run(run.clone())
        .with_step(gate.clone());
    assert_eq!(asked, [expected]);

    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "decision": "reject" })),
    )
    .await;
    assert_eq!((reply.status, reply.code()), (409, "gate_not_waiting"));
    assert_eq!(reply.body["status"], "completed");
}

#[tokio::test]
async fn a_gate_of_another_run_is_refused() {
    let runs = Runs::new();
    let (_, gate) = runs.held_gate();
    let other = runs.run("ticket-to-pr", None);
    let router = runs.changes(Fixed::yes());
    let path = format!("/runs/{other}/gates/{gate}");
    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "decision": "approve" })),
    )
    .await;
    assert_eq!((reply.status, reply.code()), (422, "gate_of_other_run"));
}

#[tokio::test]
async fn a_gate_answer_needs_a_change_router() {
    let runs = Runs::new();
    let (run, gate) = runs.held_gate();
    let path = format!("/runs/{run}/gates/{gate}");
    let reply = send(
        &runs.reads(),
        json_request("POST", &path, &json!({ "decision": "approve" })),
    )
    .await;
    assert_eq!(reply.status, 405);
}

#[tokio::test]
async fn a_cancel_ends_a_run_no_engine_holds() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    runs.set_status(&run, WorkflowRunStatus::Running);
    let router = runs.changes(Fixed::yes());
    let path = format!("/runs/{run}/cancel");

    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "reason": "wrong" })),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["run"]["status"], "cancelled");
    assert_eq!(reply.body["runner_live"], false);
    assert_eq!(runs.status(&run), WorkflowRunStatus::Cancelled);

    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!((reply.status, reply.code()), (409, "run_ended"));
}

#[tokio::test]
async fn a_cancel_leaves_a_held_run_to_its_engine() {
    let runs = Runs::new();
    let (run, _) = runs.held_gate();
    let router = runs.changes(Fixed::yes());
    let path = format!("/runs/{run}/cancel");
    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["run"]["status"], "cancelling");
    no_lease(&reply);
}

#[tokio::test]
async fn without_a_queue_a_run_is_not_resumed() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    runs.set_status(&run, WorkflowRunStatus::Failed);
    let router = runs.changes(Fixed::yes());
    let path = format!("/runs/{run}/resume");
    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!((reply.status, reply.code()), (409, "run_not_queued"));
}

#[tokio::test]
async fn a_waiting_gate_needs_a_person() {
    let runs = Runs::new();
    let (run, gate) = runs.held_gate();
    let reply = send(&runs.reads(), get("/needs-person")).await;
    assert_eq!(reply.status, 200);
    let tasks = reply.body["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["gate"]["run_id"], run.as_str());
    assert_eq!(tasks[0]["gate"]["step_id"], gate.as_str());
    assert!(tasks[0].get("item").is_none());
    no_lease(&reply);
}

#[tokio::test]
async fn no_body_shows_a_lease() {
    let runs = Runs::new();
    let (run, gate) = runs.held_gate();
    let router = runs.reads();
    for path in [
        "/runs".to_string(),
        format!("/runs/{run}"),
        format!("/runs/{run}/gates/{gate}"),
        "/needs-person".to_string(),
    ] {
        let reply = send(&router, get(&path)).await;
        assert_eq!(reply.status, 200, "{path}");
        no_lease(&reply);
    }
}

#[tokio::test]
async fn the_event_stream_has_the_runs_topic() {
    let runs = Runs::new();
    let mut events = Events::open(&runs.reads()).await;
    let first = events.next().await;
    assert_eq!(first, Some(json!({ "topics": ["pools", "runs"] })));
}

#[tokio::test]
async fn without_runs_a_run_route_is_not_found() {
    let pools = InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)]).expect("valid specs");
    let router = read_only(
        Ops::from(PoolOps::new(Arc::new(pools))),
        HttpConfig::default(),
    );
    let reply = send(&router, get("/runs")).await;
    assert_eq!(reply.status, 404);
    let reply = send(&router, get("/needs-person")).await;
    assert_eq!(reply.status, 404);
}
