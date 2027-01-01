//! The schemas of runkon-flow's types have the shapes a generated client needs, and the JSON
//! of the enums whose schemas changed is as before (`utoipa` feature).

use std::path::Path;

use runkon_flow::dsl::GateKind;
use runkon_flow::status::{WorkflowRunStatus, WorkflowStepStatus};
use runkon_flow::types::{
    FanOutItemRow, GatePlace, GateWait, PauseRequest, RunSummary, RunSuspension, RunWaitKind,
    RunWaitRow, ScriptWait, StepFailureCause, StepProgress, StepUsage, StepUsageRow,
    SuspensionKind, UsageTotals, WaitingOn, WorkflowRun, WorkflowRunStep,
};
use runkon_pool::PoolKey;
use runkon_test_support::openapi::{
    assert_lint_clean, assert_lists_every_type, assert_wire, check, schema,
};
use serde_json::{json, Value};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(
    FanOutItemRow,
    GateKind,
    GatePlace,
    GateWait,
    PauseRequest,
    RunSummary,
    RunSuspension,
    RunWaitKind,
    RunWaitRow,
    ScriptWait,
    StepFailureCause,
    StepProgress,
    StepUsage,
    StepUsageRow,
    SuspensionKind,
    UsageTotals,
    WaitingOn,
    WorkflowRun,
    WorkflowRunStatus,
    WorkflowRunStep,
    WorkflowStepStatus,
)))]
struct Api;

fn api() -> Value {
    serde_json::to_value(Api::openapi()).unwrap()
}

#[test]
fn the_schemas_have_the_shapes_a_generated_client_needs() {
    assert_lint_clean(&api());
}

#[test]
fn the_description_has_every_type_with_a_schema() {
    assert_lists_every_type(&api(), &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
}

/// The `oneOf` of `name` refers to `variants` in order, and its discriminator on `tag` maps
/// each wire value to its variant.
#[track_caller]
fn assert_named_variants(api: &Value, name: &str, tag: &str, variants: &[(&str, &str)]) {
    let enum_schema = schema(api, name);
    let reference = |variant: &str| format!("#/components/schemas/{variant}");
    let refs: Vec<Value> = variants
        .iter()
        .map(|(_, variant)| json!({ "$ref": reference(variant) }))
        .collect();
    assert_eq!(enum_schema["oneOf"], Value::Array(refs), "{name}");
    assert_eq!(enum_schema["discriminator"]["propertyName"], tag, "{name}");
    for (value, variant) in variants {
        assert_eq!(
            enum_schema["discriminator"]["mapping"][value],
            reference(variant),
            "{name}: {value}"
        );
        // The variant is a schema of its own.
        schema(api, variant);
    }
}

#[test]
fn the_tagged_enums_are_named_variants_with_a_discriminator() {
    let api = api();
    assert_named_variants(
        &api,
        "WaitingOn",
        "type",
        &[
            ("person", "WaitingOnPerson"),
            ("automatic", "WaitingOnAutomatic"),
            ("resource", "WaitingOnResource"),
            ("paused", "WaitingOnPaused"),
        ],
    );
    assert_named_variants(
        &api,
        "StepFailureCause",
        "kind",
        &[
            ("turn_limit", "StepFailureCauseTurnLimit"),
            ("signal", "StepFailureCauseSignal"),
        ],
    );
    assert_named_variants(
        &api,
        "ScriptWait",
        "kind",
        &[("person", "ScriptWaitPerson"), ("quiet", "ScriptWaitQuiet")],
    );
    assert_named_variants(
        &api,
        "SuspensionKind",
        "type",
        &[
            ("pool", "SuspensionKindPool"),
            ("paused", "SuspensionKindPaused"),
        ],
    );
}

fn gate_wait() -> GateWait {
    GateWait {
        run_id: "run-1".into(),
        step_id: Some("step-1".into()),
        gate_name: "review".into(),
        kind: GateKind::HumanReview,
        prompt: Some("Look?".into()),
        options: vec!["yes".into()],
        approvals_needed: None,
        since: "2026-01-02T03:04:05Z".into(),
    }
}

fn gate_wait_json(kind: &str, gate: &str) -> Value {
    json!({
        "type": kind,
        "run_id": "run-1",
        "step_id": "step-1",
        "gate_name": "review",
        "kind": gate,
        "prompt": "Look?",
        "options": ["yes"],
        "approvals_needed": null,
        "since": "2026-01-02T03:04:05Z",
    })
}

#[test]
fn the_json_of_every_waiting_on_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "WaitingOn",
        &WaitingOn::Person(gate_wait()),
        gate_wait_json("person", "human_review"),
    );
    let automatic = GateWait {
        kind: GateKind::PrChecks,
        ..gate_wait()
    };
    assert_wire(
        &api,
        "WaitingOn",
        &WaitingOn::Automatic(automatic),
        gate_wait_json("automatic", "pr_checks"),
    );
    assert_wire(
        &api,
        "WaitingOn",
        &WaitingOn::Resource {
            run_id: "run-1".into(),
            pool: PoolKey::new("agent"),
            step: "build".into(),
            since: "2026-01-02T03:04:05Z".into(),
        },
        json!({
            "type": "resource",
            "run_id": "run-1",
            "pool": "agent",
            "step": "build",
            "since": "2026-01-02T03:04:05Z",
        }),
    );
    assert_wire(
        &api,
        "WaitingOn",
        &WaitingOn::Paused {
            run_id: "run-1".into(),
            by: "ann".into(),
            reason: None,
            step: "build".into(),
            since: "2026-01-02T03:04:05Z".into(),
        },
        json!({
            "type": "paused",
            "run_id": "run-1",
            "by": "ann",
            "reason": null,
            "step": "build",
            "since": "2026-01-02T03:04:05Z",
        }),
    );
}

#[test]
fn the_json_of_every_step_failure_cause_is_as_before() {
    assert_wire(
        &api(),
        "StepFailureCause",
        &StepFailureCause::TurnLimit {
            turns: 40,
            limit: 40,
        },
        json!({ "kind": "turn_limit", "turns": 40, "limit": 40 }),
    );
    assert_wire(
        &api(),
        "StepFailureCause",
        &StepFailureCause::Signal { signal: 15 },
        json!({ "kind": "signal", "signal": 15 }),
    );
}

#[test]
fn the_json_of_every_script_wait_is_as_the_ticket_shows() {
    let api = api();
    let at = |s: &str| {
        chrono::DateTime::parse_from_rfc3339(s)
            .unwrap()
            .with_timezone(&chrono::Utc)
    };
    assert_wire(
        &api,
        "ScriptWait",
        &ScriptWait::Person {
            message: "Allow access in the dialog on this Mac".into(),
            since_at: at("2026-12-31T18:02:11Z"),
        },
        json!({
            "kind": "person",
            "message": "Allow access in the dialog on this Mac",
            "since_at": "2026-12-31T18:02:11Z",
        }),
    );
    assert_wire(
        &api,
        "ScriptWait",
        &ScriptWait::Quiet {
            message: "CI checks".into(),
            since_at: at("2026-12-31T18:02:11Z"),
            until: Some(at("2026-12-31T18:22:11Z")),
        },
        json!({
            "kind": "quiet",
            "message": "CI checks",
            "since_at": "2026-12-31T18:02:11Z",
            "until": "2026-12-31T18:22:11Z",
        }),
    );
    assert_wire(
        &api,
        "ScriptWait",
        &ScriptWait::Quiet {
            message: "CI checks".into(),
            since_at: at("2026-12-31T18:02:11Z"),
            until: None,
        },
        json!({
            "kind": "quiet",
            "message": "CI checks",
            "since_at": "2026-12-31T18:02:11Z",
            "until": null,
        }),
    );
}

#[test]
fn the_json_of_every_suspension_kind_is_as_before() {
    let api = api();
    assert_wire(
        &api,
        "SuspensionKind",
        &SuspensionKind::Pool {
            pool: PoolKey::new("agent"),
        },
        json!({ "type": "pool", "pool": "agent" }),
    );
    assert_wire(
        &api,
        "SuspensionKind",
        &SuspensionKind::Paused {
            by: "ann".into(),
            reason: Some("release".into()),
        },
        json!({ "type": "paused", "by": "ann", "reason": "release" }),
    );
}

#[test]
fn an_optional_enum_field_is_any_of_it_or_null_and_null_on_the_wire() {
    let api = api();
    let step = schema(&api, "WorkflowRunStep");
    for (field, target) in [
        ("failure_cause", "StepFailureCause"),
        ("progress", "StepProgress"),
        ("script_wait", "ScriptWait"),
    ] {
        assert_eq!(
            step["properties"][field]["anyOf"],
            json!([{ "$ref": format!("#/components/schemas/{target}") }, { "type": "null" }]),
            "WorkflowRunStep.{field}"
        );
    }
    for name in ["WorkflowRun", "RunSummary"] {
        let waiting_on = &schema(&api, name)["properties"]["waiting_on"];
        assert_eq!(
            waiting_on["anyOf"][0]["$ref"], "#/components/schemas/WaitingOn",
            "{name}"
        );
        assert_eq!(waiting_on["anyOf"][1]["type"], "null", "{name}");
    }

    let step_schema = json!({ "$ref": "#/components/schemas/WorkflowRunStep" });
    let wire = serde_json::to_value(WorkflowRunStep::default()).unwrap();
    assert_eq!(wire["failure_cause"], Value::Null);
    assert_eq!(wire["progress"], Value::Null);
    assert_eq!(wire["script_wait"], Value::Null);
    assert_eq!(wire["progress_at"], Value::Null);
    check(&api, &step_schema, &wire, "a step");
    let reported = WorkflowRunStep {
        status: WorkflowStepStatus::Running,
        progress: Some(StepProgress {
            doing: "UI tests".into(),
            done: Some(43),
            total: Some(74),
        }),
        progress_at: Some("2026-12-31T18:02:11+00:00".into()),
        last_output_at: Some("2026-12-31T18:09:40+00:00".into()),
        ..WorkflowRunStep::default()
    };
    let wire = serde_json::to_value(reported).unwrap();
    assert_eq!(wire["progress_at"], json!("2026-12-31T18:02:11+00:00"));
    check(&api, &step_schema, &wire, "a step with progress");
    let failed = WorkflowRunStep {
        status: WorkflowStepStatus::Failed,
        failure_cause: Some(StepFailureCause::TurnLimit { turns: 3, limit: 3 }),
        ..WorkflowRunStep::default()
    };
    let wire = serde_json::to_value(failed).unwrap();
    assert_eq!(
        wire["failure_cause"],
        json!({ "kind": "turn_limit", "turns": 3, "limit": 3 })
    );
    check(&api, &step_schema, &wire, "a failed step");
}

#[test]
fn the_plain_enums_say_a_client_must_accept_a_value_it_doesnt_know() {
    let api = api();
    for name in [
        "WorkflowRunStatus",
        "WorkflowStepStatus",
        "RunWaitKind",
        "GateKind",
    ] {
        let description = schema(&api, name)["description"]
            .as_str()
            .unwrap_or_default();
        assert!(
            description.contains("A client must accept a value it doesn't know."),
            "{name}: {description}"
        );
    }
}
