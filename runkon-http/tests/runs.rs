//! The runs' routes, end to end: listing and reading runs, cancelling (a failed run the host
//! plans to resume included), a resume without a
//! queue through the host's hook, reading and answering a gate as the caller, what needs a person, and no lease
//! token in any body.

mod common;

use std::sync::{Arc, Mutex};

use axum::Router;
use chrono::{DateTime, Duration, Utc};
use common::{empty, json_request, request, send, Events, Fixed, Reply};
use runkon_flow::dsl::GateKind;
use runkon_flow::persistence_memory::InMemoryWorkflowPersistence;
use runkon_flow::status::WorkflowRunStatus;
use runkon_flow::traits::persistence::{GateStepInfo, WorkflowPersistence};
use runkon_flow::types::WorkflowRun;
use runkon_http::{read_only, with_changes, Action, HttpConfig, Operation, Ops};
use runkon_ops::{
    OpError, PlannedResume, PoolOps, Refusal, RefusalCode, ResolverGateAnswers, ResumeRun, RunOps,
};
use runkon_pool::{InMemoryPoolStore, PoolSpec, PoolStore};
use serde_json::{json, Value};

runkon_test_support::run_fixtures!();
use run_fixtures::{person_gate, TOKEN};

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
        self.ops_with(|runs| runs)
    }

    /// The operations, with the runs' as `runs` makes them.
    fn ops_with(&self, runs: impl FnOnce(RunOps) -> RunOps) -> Ops {
        let ops = RunOps::new(Arc::clone(&self.runs), Arc::clone(&self.pools));
        Ops::from(PoolOps::new(Arc::clone(&self.pools))).with_runs(runs(ops))
    }

    /// The changes' routes, with a resume hook that records what it is called with.
    fn resuming(&self) -> (Router, Resumes) {
        let resumes: Resumes = Arc::default();
        let record = Arc::clone(&resumes);
        let ops = self.ops_with(|runs| {
            runs.with_resume(move |run, request| {
                record
                    .lock()
                    .expect("the record")
                    .push((run.id.clone(), request.clone()));
                Ok(())
            })
        });
        let router = with_changes(ops, HttpConfig::default(), Fixed::yes());
        (router, resumes)
    }

    /// A pending step of `run` named `name`.
    fn step(&self, run: &str, name: &str) {
        run_fixtures::insert_step(self.runs.as_ref(), run, name, None, Utc::now());
    }

    fn reads(&self) -> Router {
        read_only(self.ops(), HttpConfig::default())
    }

    fn changes(&self, authorizer: Arc<Fixed>) -> Router {
        with_changes(self.ops(), HttpConfig::default(), authorizer)
    }

    /// A pending run of `workflow`, under `parent` when given.
    fn run(&self, workflow: &str, parent: Option<&str>) -> String {
        run_fixtures::create_run(self.runs.as_ref(), workflow, parent, Utc::now())
    }

    fn set_status(&self, run: &str, status: WorkflowRunStatus) {
        run_fixtures::set_status(self.runs.as_ref(), run, status, Utc::now());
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
        let gate = Some(person_gate(vec![]));
        run_fixtures::waiting_step(self.runs.as_ref(), run, "sign_off", gate, Utc::now())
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

/// What a resume hook was called with: the run's id and the request, call by call.
type Resumes = Arc<Mutex<Vec<(String, ResumeRun)>>>;

fn calls(resumes: &Resumes) -> Vec<(String, ResumeRun)> {
    resumes.lock().expect("the record").clone()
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
async fn a_path_that_isnt_utf8_is_not_found_as_what_it_names() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    let router = runs.reads();
    let reply = send(&router, get("/runs/%FF")).await;
    assert_eq!((reply.status, reply.code()), (404, "run_not_found"));
    let reply = send(&router, get(&format!("/runs/{run}/gates/%FF"))).await;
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
async fn a_resolver_gate_is_answered_only_when_the_host_allows_it() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    runs.set_status(&run, WorkflowRunStatus::Waiting);
    let info = GateStepInfo {
        gate_type: GateKind::PrChecks,
        ..person_gate(vec![])
    };
    let gate =
        run_fixtures::waiting_step(runs.runs.as_ref(), &run, "checks", Some(info), Utc::now());
    let path = format!("/runs/{run}/gates/{gate}");
    let answer = json!({ "decision": "approve", "feedback": "flaky" });

    let refusing = runs.changes(Fixed::yes());
    let reply = send(&refusing, json_request("POST", &path, &answer)).await;
    assert_eq!((reply.status, reply.code()), (422, "gate_not_for_person"));

    let ops =
        runs.ops_with(|r| r.with_person_answers(ResolverGateAnswers::only([GateKind::PrChecks])));
    let allowing = with_changes(ops, HttpConfig::default(), Fixed::yes());
    let reply = send(&allowing, json_request("POST", &path, &answer)).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["gate"]["answer"]["decision"], "approve");
    assert_eq!(reply.body["gate"]["answer"]["by"], "ann");
    assert_eq!(reply.body["gate"]["answer"]["feedback"], "flaky");
    let step = runs
        .runs
        .get_steps(&run)
        .unwrap()
        .into_iter()
        .find(|step| step.id == gate)
        .unwrap();
    assert_eq!(step.gate_approved_by.as_deref(), Some("ann"));

    let reply = send(
        &allowing,
        json_request("POST", &path, &json!({ "decision": "reject" })),
    )
    .await;
    assert_eq!((reply.status, reply.code()), (409, "gate_not_waiting"));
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

/// A host that plans to resume every run, and records the plans it dropped.
#[derive(Clone, Default)]
struct Plans(Arc<Mutex<Vec<String>>>);

impl PlannedResume for Plans {
    fn is_planned(&self, _run: &WorkflowRun, _now: DateTime<Utc>) -> Result<bool, OpError> {
        Ok(true)
    }

    fn drop_plan(&self, run: &WorkflowRun, _now: DateTime<Utc>) -> Result<(), OpError> {
        self.0.lock().expect("the record").push(run.id.clone());
        Ok(())
    }
}

#[tokio::test]
async fn a_cancel_ends_a_failed_run_the_host_plans_to_resume() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    runs.set_status(&run, WorkflowRunStatus::Failed);
    let path = format!("/runs/{run}/cancel");

    // Without the hook, a failed run has ended.
    let router = runs.changes(Fixed::yes());
    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!((reply.status, reply.code()), (409, "run_ended"));

    let plans = Plans::default();
    let hook = plans.clone();
    let ops = runs.ops_with(|r| r.with_planned_resume(hook));
    let router = with_changes(ops, HttpConfig::default(), Fixed::yes());
    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "reason": "not after the reset" })),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["run"]["status"], "cancelled");
    assert_eq!(reply.body["run"]["error"], "not after the reset");
    assert_eq!(runs.status(&run), WorkflowRunStatus::Cancelled);
    assert_eq!(*plans.0.lock().expect("the record"), vec![run.clone()]);
    no_lease(&reply);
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
async fn a_run_is_paused_as_the_caller_and_an_ended_one_is_refused() {
    let runs = Runs::new();
    let (run, _) = runs.held_gate();
    let authorizer = Fixed::yes();
    let router = runs.changes(Arc::clone(&authorizer));
    let path = format!("/runs/{run}/pause");

    // The body can't name who pauses.
    let named = json!({ "reason": "upgrade", "by": "mallory" });
    let reply = send(&router, json_request("POST", &path, &named)).await;
    assert_eq!((reply.status, reply.code()), (422, "invalid_body"));
    authorizer.take_asked();

    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "reason": "upgrade" })),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    // An engine holds the run: it pauses at its next step.
    assert_eq!(reply.body["in_effect"], false);
    assert_eq!(reply.body["already_requested"], false);
    assert_eq!(reply.body["run"]["pause"]["by"], "ann");
    assert_eq!(reply.body["run"]["pause"]["reason"], "upgrade");
    no_lease(&reply);
    assert_eq!(
        authorizer.take_asked(),
        [Action::new(Operation::PauseRun).with_run(run.clone())]
    );

    let ended = runs.run("ticket-to-pr", None);
    runs.set_status(&ended, WorkflowRunStatus::Failed);
    let path = format!("/runs/{ended}/pause");
    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!((reply.status, reply.code()), (409, "run_ended"));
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
async fn a_run_outside_the_queue_reaches_the_hook() {
    let runs = Runs::new();
    let [failed, stopped, lapsed] = [(); 3].map(|()| {
        let run = runs.run("ticket-to-pr", None);
        runs.step(&run, "build");
        run
    });
    runs.set_status(&failed, WorkflowRunStatus::Failed);
    runs.set_status(&stopped, WorkflowRunStatus::Stopped);
    // Running, under a lease that ran out: its engine is gone.
    runs.set_status(&lapsed, WorkflowRunStatus::Running);
    runs.runs
        .acquire_lease(&lapsed, TOKEN, 60, Utc::now() - Duration::hours(1))
        .expect("acquire_lease")
        .expect("leased");
    let (router, resumes) = runs.resuming();
    let body = json!({ "step": "build", "host": { "skip_checks": true } });
    let request = ResumeRun {
        step: Some("build".into()),
        host: Some(json!({ "skip_checks": true })),
    };

    for (run, status) in [
        (&failed, "failed"),
        (&stopped, "stopped"),
        (&lapsed, "running"),
    ] {
        let path = format!("/runs/{run}/resume");
        let reply = send(&router, json_request("POST", &path, &body)).await;
        assert_eq!(reply.status, 200, "{}", reply.body);
        assert_eq!(reply.body["by"], "host");
        assert_eq!(reply.body["run"]["id"], run.as_str());
        assert_eq!(reply.body["run"]["status"], status);
        assert_eq!(reply.body["run"]["held"], false);
        no_lease(&reply);
    }
    let expected: Vec<(String, ResumeRun)> = [failed, stopped, lapsed]
        .into_iter()
        .map(|run| (run, request.clone()))
        .collect();
    assert_eq!(calls(&resumes), expected);
}

#[tokio::test]
async fn a_resume_the_rules_refuse_never_reaches_the_hook() {
    let runs = Runs::new();
    let (held, _) = runs.held_gate();
    let cancelling = runs.run("ticket-to-pr", None);
    runs.set_status(&cancelling, WorkflowRunStatus::Running);
    runs.set_status(&cancelling, WorkflowRunStatus::Cancelling);
    let completed = runs.run("ticket-to-pr", None);
    runs.set_status(&completed, WorkflowRunStatus::Completed);
    let cancelled = runs.run("ticket-to-pr", None);
    runs.set_status(&cancelled, WorkflowRunStatus::Cancelled);
    let failed = runs.run("ticket-to-pr", None);
    runs.step(&failed, "build");
    runs.set_status(&failed, WorkflowRunStatus::Failed);
    let (router, resumes) = runs.resuming();

    for (run, body, status, code, run_status) in [
        (&held, json!({}), 409, "run_held", Some("waiting")),
        (&cancelling, json!({}), 409, "run_not_resumable", None),
        (&completed, json!({}), 409, "run_ended", Some("completed")),
        (&cancelled, json!({}), 409, "run_ended", Some("cancelled")),
        (
            &failed,
            json!({ "step": "deploy" }),
            422,
            "step_not_found",
            None,
        ),
        (
            &failed,
            json!({ "from": "build" }),
            422,
            "invalid_body",
            None,
        ),
    ] {
        let path = format!("/runs/{run}/resume");
        let reply = send(&router, json_request("POST", &path, &body)).await;
        assert_eq!(
            (reply.status, reply.code()),
            (status, code),
            "{}",
            reply.body
        );
        assert_eq!(reply.body["status"].as_str(), run_status, "{}", reply.body);
    }
    assert!(calls(&resumes).is_empty());
}

#[tokio::test]
async fn an_error_from_the_hook_is_the_reply() {
    let runs = Runs::new();
    let run = runs.run("ticket-to-pr", None);
    runs.set_status(&run, WorkflowRunStatus::Failed);
    let ops = runs.ops_with(|ops| {
        ops.with_resume(|_, _| {
            Err(Refusal::new(RefusalCode::NotAllowed, "the host is shutting down").into())
        })
    });
    let router = with_changes(ops, HttpConfig::default(), Fixed::yes());
    let path = format!("/runs/{run}/resume");
    let reply = send(&router, json_request("POST", &path, &json!({}))).await;
    assert_eq!((reply.status, reply.code()), (409, "not_allowed"));
    assert_eq!(reply.body["message"], "the host is shutting down");
    assert_eq!(runs.status(&run), WorkflowRunStatus::Failed);
}

#[tokio::test]
async fn a_child_run_resumes_through_its_root_by_the_hook() {
    let runs = Runs::new();
    let root = runs.run("ticket-to-pr", None);
    runs.step(&root, "build");
    runs.set_status(&root, WorkflowRunStatus::Failed);
    let child = runs.run("review", Some(&root));
    runs.set_status(&child, WorkflowRunStatus::Failed);
    let (router, resumes) = runs.resuming();

    let path = format!("/runs/{child}/resume");
    let reply = send(
        &router,
        json_request("POST", &path, &json!({ "step": "build" })),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["by"], "host");
    assert_eq!(reply.body["run"]["id"], root.as_str());
    let calls = calls(&resumes);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, root);
    assert_eq!(calls[0].1.step.as_deref(), Some("build"));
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
