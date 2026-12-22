//! A workflow drawn as a graph and as a Mermaid flowchart (#422).
//!
//! Each test parses a `.wf` source, builds its [`WorkflowGraph`], renders it with
//! [`render::mermaid`], checks the output with the built-in Mermaid-subset checker, and
//! compares it with the expected text.
//!
//! The DSL's `parallel` holds only agent calls, so "`do` inside `while` inside
//! `parallel`" can't be written: the combined workflow nests `do` inside `while` and has a
//! `parallel` block beside it.

mod mermaid_check;

use std::sync::Arc;

use runkon_flow::dsl::{
    parse_workflow_str, validate_workflow_semantics, AgentRef, AlwaysNode, Condition,
    ValidationContext, WorkflowDef, WorkflowLoadError, WorkflowNode,
};
use runkon_flow::engine_error::EngineError;
use runkon_flow::graph::{GraphError, GraphOptions, NodeKind, WorkflowGraph};
use runkon_flow::render;
use runkon_flow::{InMemoryWorkflowResolver, ItemProviderRegistry, WorkflowResolver};

/// The lines every diagram starts with.
const HEAD: &str = "flowchart TD
  classDef optional stroke-dasharray: 5 5
  classDef cycle stroke-dasharray: 5 5
  classDef error fill:#fde2e2,stroke:#c0392b,color:#000
";

fn parse(src: &str) -> WorkflowDef {
    parse_workflow_str(src, "test.wf").expect("test workflow must parse")
}

/// Render `graph`, and check the output is in the Mermaid subset.
fn render_checked(graph: &WorkflowGraph) -> String {
    let out = render::mermaid(graph);
    if let Err(e) = mermaid_check::check(&out) {
        panic!("invalid Mermaid: {e}\n{out}");
    }
    out
}

fn draw_with(
    def: &WorkflowDef,
    options: &GraphOptions,
    resolver: Option<&dyn WorkflowResolver>,
) -> String {
    let graph = WorkflowGraph::from_def(def, options, resolver).expect("graph must build");
    render_checked(&graph)
}

fn draw(src: &str) -> String {
    draw_with(&parse(src), &GraphOptions::default(), None)
}

/// `HEAD` followed by `lines`, one per line.
fn diagram(lines: &[&str]) -> String {
    let mut out = HEAD.to_string();
    for line in lines {
        out.push_str(line);
        out.push('\n');
    }
    out
}

fn assert_diagram(actual: &str, expected: &[&str]) {
    let expected = diagram(expected);
    assert_eq!(
        actual, expected,
        "\n--- actual ---\n{actual}\n--- expected ---\n{expected}"
    );
}

// ---------------------------------------------------------------------------
// One test per node kind
// ---------------------------------------------------------------------------

#[test]
fn call_and_optional_call() {
    let out = draw(
        r#"workflow calls {
  call plan
  call lint { optional = true }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  lint["lint"]"#,
            r#"  class lint optional"#,
            r#"  done(("end"))"#,
            r#"  start --> plan"#,
            r#"  plan --> lint"#,
            r#"  lint --> done"#,
        ],
    );
}

#[test]
fn script() {
    let out = draw(
        r#"workflow scripts {
  script lint {
    run = "./lint.sh"
  }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  lint[["lint"]]"#,
            r#"  done(("end"))"#,
            r#"  start --> lint"#,
            r#"  lint --> done"#,
        ],
    );
}

#[test]
fn gate() {
    let out = draw(
        r#"workflow gates {
  call plan
  gate human_approval {
    prompt = "Ship it?"
  }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  human_approval{{"human_approval"}}"#,
            r#"  done(("end"))"#,
            r#"  start --> plan"#,
            r#"  plan --> human_approval"#,
            r#"  human_approval --> done"#,
        ],
    );
}

#[test]
fn if_block() {
    let out = draw(
        r#"workflow ifs {
  call verify
  if verify.has_failures {
    call fix
  }
  call push
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  verify["verify"]"#,
            r#"  if_verify_has_failures{"if verify.has_failures"}"#,
            r#"  fix["fix"]"#,
            r#"  push["push"]"#,
            r#"  done(("end"))"#,
            r#"  start --> verify"#,
            r#"  verify --> if_verify_has_failures"#,
            r#"  if_verify_has_failures -->|"verify.has_failures"| fix"#,
            r#"  fix --> push"#,
            r#"  if_verify_has_failures -->|"else"| push"#,
            r#"  push --> done"#,
        ],
    );
}

#[test]
fn unless_block() {
    let out = draw(
        r#"workflow unlesses {
  inputs {
    skip_tests boolean
  }
  unless skip_tests {
    call run_tests
  }
  call ship
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  unless_skip_tests{"unless skip_tests"}"#,
            r#"  run_tests["run_tests"]"#,
            r#"  ship["ship"]"#,
            r#"  done(("end"))"#,
            r#"  start --> unless_skip_tests"#,
            r#"  unless_skip_tests -->|"not skip_tests"| run_tests"#,
            r#"  run_tests --> ship"#,
            r#"  unless_skip_tests -->|"skip_tests"| ship"#,
            r#"  ship --> done"#,
        ],
    );
}

#[test]
fn stop_ends_its_branch() {
    let out = draw(
        r#"workflow stops {
  call check
  if check.not_ready {
    stop "not ready"
  }
  call merge
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  check["check"]"#,
            r#"  if_check_not_ready{"if check.not_ready"}"#,
            r#"  stop((("stop: not ready")))"#,
            r#"  merge["merge"]"#,
            r#"  done(("end"))"#,
            r#"  start --> check"#,
            r#"  check --> if_check_not_ready"#,
            r#"  if_check_not_ready -->|"check.not_ready"| stop"#,
            r#"  if_check_not_ready -->|"else"| merge"#,
            r#"  merge --> done"#,
        ],
    );
}

#[test]
fn while_loop_with_cost_ceiling() {
    let out = draw(
        r#"workflow loops {
  call review
  while review.blocking {
    max_iterations = 5
    max_cost_usd = 8
    call fix
  }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  review["review"]"#,
            r#"  subgraph while_review_blocking["while review.blocking"]"#,
            r#"    while_review_blocking_check{"review.blocking"}"#,
            r#"    fix["fix"]"#,
            r#"  end"#,
            r#"  done(("end"))"#,
            r#"  start --> review"#,
            r#"  review --> while_review_blocking_check"#,
            r#"  while_review_blocking_check -->|"review.blocking"| fix"#,
            r#"  fix -->|"review.blocking, max 5, max $8"| while_review_blocking_check"#,
            r#"  while_review_blocking_check -->|"else"| done"#,
        ],
    );
}

#[test]
fn do_while_loop() {
    let out = draw(
        r#"workflow dowhile {
  call review
  do {
    max_iterations = 3
    call fix
    call review_again
  } while review.needs_revision
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  review["review"]"#,
            r#"  subgraph dowhile_review_needs_revision["do … while review.needs_revision"]"#,
            r#"    fix["fix"]"#,
            r#"    review_again["review_again"]"#,
            r#"  end"#,
            r#"  done(("end"))"#,
            r#"  start --> review"#,
            r#"  review --> fix"#,
            r#"  fix --> review_again"#,
            r#"  review_again -->|"review.needs_revision, max 3"| fix"#,
            r#"  review_again --> done"#,
        ],
    );
}

const DO_SRC: &str = r#"workflow doblock {
  do {
    call plan
    call refine
  }
  call build
}"#;

#[test]
fn do_block() {
    assert_diagram(
        &draw(DO_SRC),
        &[
            r#"  start(("start"))"#,
            r#"  subgraph do_plan["do"]"#,
            r#"    plan["plan"]"#,
            r#"    refine["refine"]"#,
            r#"  end"#,
            r#"  build["build"]"#,
            r#"  done(("end"))"#,
            r#"  start --> plan"#,
            r#"  plan --> refine"#,
            r#"  refine --> build"#,
            r#"  build --> done"#,
        ],
    );
}

#[test]
fn do_block_collapsed() {
    let options = GraphOptions {
        collapse_do: true,
        ..GraphOptions::default()
    };
    assert_diagram(
        &draw_with(&parse(DO_SRC), &options, None),
        &[
            r#"  start(("start"))"#,
            r#"  do_plan["do (2 steps)"]"#,
            r#"  build["build"]"#,
            r#"  done(("end"))"#,
            r#"  start --> do_plan"#,
            r#"  do_plan --> build"#,
            r#"  build --> done"#,
        ],
    );
}

#[test]
fn parallel_block_with_options_and_a_call_if() {
    let out = draw(
        r#"workflow par {
  call plan
  parallel {
    fail_fast = false
    min_success = 1
    call review_a
    call review_b { if = plan.has_ui }
  }
  call merge
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  subgraph par_review_a["parallel (min_success 1)"]"#,
            r#"    review_a["review_a"]"#,
            r#"    review_b["review_b"]"#,
            r#"  end"#,
            r#"  merge["merge"]"#,
            r#"  done(("end"))"#,
            r#"  start --> plan"#,
            r#"  plan --> review_a"#,
            r#"  plan -->|"if plan.has_ui"| review_b"#,
            r#"  review_a --> merge"#,
            r#"  review_b --> merge"#,
            r#"  merge --> done"#,
        ],
    );
}

#[test]
fn foreach() {
    let out = draw(
        r#"workflow fan {
  foreach tickets {
    over = tickets
    max_parallel = 4
    workflow = handle_ticket
  }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  tickets@{ shape: st-rect, label: "handle_ticket × tickets, max_parallel 4" }"#,
            r#"  done(("end"))"#,
            r#"  start --> tickets"#,
            r#"  tickets --> done"#,
        ],
    );
}

#[test]
fn workflow_always_block_is_joined_by_a_dotted_edge() {
    let out = draw(
        r#"workflow cleanup {
  call build
  always {
    call notify
  }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  build["build"]"#,
            r#"  done(("end"))"#,
            r#"  subgraph always["always"]"#,
            r#"    notify["notify"]"#,
            r#"  end"#,
            r#"  start --> build"#,
            r#"  build --> done"#,
            r#"  done -.->|"whatever the outcome"| notify"#,
        ],
    );
}

#[test]
fn always_node_in_a_body() {
    let mut def = parse("workflow nested {\n  call a\n}");
    let inner = parse("workflow inner {\n  call b\n}").body;
    def.body
        .push(WorkflowNode::Always(AlwaysNode { body: inner }));
    assert_diagram(
        &draw_with(&def, &GraphOptions::default(), None),
        &[
            r#"  start(("start"))"#,
            r#"  a["a"]"#,
            r#"  subgraph always_b["always"]"#,
            r#"    b["b"]"#,
            r#"  end"#,
            r#"  done(("end"))"#,
            r#"  start --> a"#,
            r#"  a --> b"#,
            r#"  b --> done"#,
        ],
    );
}

#[test]
fn call_workflow_at_depth_zero() {
    let out = draw(
        r#"workflow parent {
  call plan
  call workflow review-pr
  call workflow notify { optional = true }
}"#,
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  review_pr("review-pr")"#,
            r#"  notify("notify")"#,
            r#"  class notify optional"#,
            r#"  done(("end"))"#,
            r#"  start --> plan"#,
            r#"  plan --> review_pr"#,
            r#"  review_pr --> notify"#,
            r#"  notify --> done"#,
        ],
    );
}

// ---------------------------------------------------------------------------
// A combined workflow
// ---------------------------------------------------------------------------

const COMBINED_SRC: &str = r#"workflow ship {
  call plan
  parallel {
    call lint
    call test
  }
  while test.failing {
    max_iterations = 3
    do {
      call fix
      call test_again
    }
  }
  call workflow review
  foreach tickets {
    over = tickets
    max_parallel = 2
    workflow = handle_ticket
  }
  always {
    call notify
  }
}"#;

const CHILD_SRC: &str = r#"workflow review {
  call reviewer
  gate human_review {
    prompt = "ok?"
  }
  always {
    script cleanup {
      run = "./cleanup.sh"
    }
  }
}"#;

fn child_resolver() -> InMemoryWorkflowResolver {
    InMemoryWorkflowResolver::new([("review", parse(CHILD_SRC))])
}

#[test]
fn combined_workflow_at_depth_zero() {
    let resolver = child_resolver();
    let out = draw_with(
        &parse(COMBINED_SRC),
        &GraphOptions::default(),
        Some(&resolver),
    );
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  subgraph par_lint["parallel (fail_fast)"]"#,
            r#"    lint["lint"]"#,
            r#"    test["test"]"#,
            r#"  end"#,
            r#"  subgraph while_test_failing["while test.failing"]"#,
            r#"    while_test_failing_check{"test.failing"}"#,
            r#"    subgraph do_fix["do"]"#,
            r#"      fix["fix"]"#,
            r#"      test_again["test_again"]"#,
            r#"    end"#,
            r#"  end"#,
            r#"  review("review")"#,
            r#"  tickets@{ shape: st-rect, label: "handle_ticket × tickets, max_parallel 2" }"#,
            r#"  done(("end"))"#,
            r#"  subgraph always["always"]"#,
            r#"    notify["notify"]"#,
            r#"  end"#,
            r#"  start --> plan"#,
            r#"  plan --> lint"#,
            r#"  plan --> test"#,
            r#"  lint --> while_test_failing_check"#,
            r#"  test --> while_test_failing_check"#,
            r#"  while_test_failing_check -->|"test.failing"| fix"#,
            r#"  fix --> test_again"#,
            r#"  test_again -->|"test.failing, max 3"| while_test_failing_check"#,
            r#"  while_test_failing_check -->|"else"| review"#,
            r#"  review --> tickets"#,
            r#"  tickets --> done"#,
            r#"  done -.->|"whatever the outcome"| notify"#,
        ],
    );
}

#[test]
fn combined_workflow_at_depth_one_draws_the_child() {
    let resolver = child_resolver();
    let options = GraphOptions {
        depth: 1,
        ..GraphOptions::default()
    };
    let out = draw_with(&parse(COMBINED_SRC), &options, Some(&resolver));
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  subgraph par_lint["parallel (fail_fast)"]"#,
            r#"    lint["lint"]"#,
            r#"    test["test"]"#,
            r#"  end"#,
            r#"  subgraph while_test_failing["while test.failing"]"#,
            r#"    while_test_failing_check{"test.failing"}"#,
            r#"    subgraph do_fix["do"]"#,
            r#"      fix["fix"]"#,
            r#"      test_again["test_again"]"#,
            r#"    end"#,
            r#"  end"#,
            r#"  subgraph review["review"]"#,
            r#"    review__reviewer["reviewer"]"#,
            r#"    review__human_review{{"human_review"}}"#,
            r#"    review__cleanup[["cleanup"]]"#,
            r#"  end"#,
            r#"  tickets@{ shape: st-rect, label: "handle_ticket × tickets, max_parallel 2" }"#,
            r#"  done(("end"))"#,
            r#"  subgraph always["always"]"#,
            r#"    notify["notify"]"#,
            r#"  end"#,
            r#"  start --> plan"#,
            r#"  plan --> lint"#,
            r#"  plan --> test"#,
            r#"  lint --> while_test_failing_check"#,
            r#"  test --> while_test_failing_check"#,
            r#"  while_test_failing_check -->|"test.failing"| fix"#,
            r#"  fix --> test_again"#,
            r#"  test_again -->|"test.failing, max 3"| while_test_failing_check"#,
            r#"  while_test_failing_check -->|"else"| review__reviewer"#,
            r#"  review__reviewer --> review__human_review"#,
            r#"  review__human_review -.->|"whatever the outcome"| review__cleanup"#,
            r#"  review__cleanup --> tickets"#,
            r#"  tickets --> done"#,
            r#"  done -.->|"whatever the outcome"| notify"#,
        ],
    );
}

// ---------------------------------------------------------------------------
// Stable output
// ---------------------------------------------------------------------------

/// The lines removed from `old` and added in `new`, by a longest-common-subsequence diff.
fn line_diff<'a>(old: &'a str, new: &'a str) -> (Vec<&'a str>, Vec<&'a str>) {
    let a: Vec<&str> = old.lines().collect();
    let b: Vec<&str> = new.lines().collect();
    let mut lcs = vec![vec![0usize; b.len() + 1]; a.len() + 1];
    for i in (0..a.len()).rev() {
        for j in (0..b.len()).rev() {
            lcs[i][j] = if a[i] == b[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let (mut removed, mut added) = (Vec::new(), Vec::new());
    while i < a.len() || j < b.len() {
        if i < a.len() && j < b.len() && a[i] == b[j] {
            i += 1;
            j += 1;
        } else if j < b.len() && (i == a.len() || lcs[i][j + 1] >= lcs[i + 1][j]) {
            added.push(b[j]);
            j += 1;
        } else {
            removed.push(a[i]);
            i += 1;
        }
    }
    (removed, added)
}

#[test]
fn inserting_a_step_changes_only_its_lines() {
    let before = draw(
        r#"workflow steps {
  call a
  call b
  if b.flag {
    call c
  }
  parallel {
    call d
    call e
  }
  call f
}"#,
    );
    let after = draw(
        r#"workflow steps {
  call a
  call x
  call b
  if b.flag {
    call c
  }
  parallel {
    call d
    call e
  }
  call f
}"#,
    );
    let (removed, added) = line_diff(&before, &after);
    assert_eq!(removed, vec!["  a --> b"], "\n{before}\n{after}");
    assert_eq!(
        added,
        vec![r#"  x["x"]"#, "  a --> x", "  x --> b"],
        "\n{before}\n{after}"
    );
}

// ---------------------------------------------------------------------------
// Escaping
// ---------------------------------------------------------------------------

#[test]
fn every_label_is_escaped() {
    let name = r#"say "hi" [a] {b} |c| <d> #e"#;
    let mut def = parse(
        r#"workflow escapes {
  call placeholder
  if placeholder.flag {
    call inner
  }
}"#,
    );
    if let WorkflowNode::Call(c) = &mut def.body[0] {
        c.agent = AgentRef::Name(name.to_string());
    }
    if let WorkflowNode::If(n) = &mut def.body[1] {
        n.condition = Condition::StepMarker {
            step: r#"ok"[x]"#.to_string(),
            marker: "{y}|<z>".to_string(),
        };
    }
    let out = draw_with(&def, &GraphOptions::default(), None);

    let label = "say #quot;hi#quot; #91;a#93; #123;b#125; #124;c#124; #lt;d#gt; #35;e";
    assert!(out.contains(&format!("[\"{label}\"]")), "{out}");
    let cond = "ok#quot;#91;x#93;.#123;y#125;#124;#lt;z#gt;";
    assert!(out.contains(&format!("{{\"if {cond}\"}}")), "{out}");
    assert!(out.contains(&format!("-->|\"{cond}\"|")), "{out}");
    // The ids keep only letters, digits and `_`.
    assert!(out.contains("  say__hi___a___b___c___d___e[\""), "{out}");
}

// ---------------------------------------------------------------------------
// Validation errors
// ---------------------------------------------------------------------------

fn no_children(name: &str) -> Result<WorkflowDef, WorkflowLoadError> {
    Err(WorkflowLoadError::NotFound(format!("no workflow '{name}'")))
}

#[test]
fn a_step_with_a_validation_error_is_in_the_error_class() {
    let mut def = parse(
        r#"workflow gated {
  call plan
  gate quality_gate {
    source = plan
    threshold = 70
  }
}"#,
    );
    // The parser refuses a quality gate without `source`; a definition built in code
    // can have one, and validation reports it.
    if let WorkflowNode::Gate(g) = &mut def.body[1] {
        g.quality_gate = None;
    }
    let registry = ItemProviderRegistry::new();
    let ctx = ValidationContext {
        registry: &registry,
        valid_targets: &[],
        agent_exists: None,
    };
    let report = validate_workflow_semantics(&def, &no_children, &ctx);
    assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
    assert_eq!(report.errors[0].step.as_deref(), Some("quality_gate"));

    let graph = WorkflowGraph::from_def(&def, &GraphOptions::default(), None)
        .unwrap()
        .with_validation(&report);
    let gate = graph.nodes.iter().find(|n| n.id == "quality_gate").unwrap();
    assert!(
        gate.errors[0].contains("missing required"),
        "{:?}",
        gate.errors
    );
    assert_diagram(
        &render_checked(&graph),
        &[
            r#"  start(("start"))"#,
            r#"  plan["plan"]"#,
            r#"  quality_gate{{"quality_gate"}}"#,
            r#"  class quality_gate error"#,
            r#"  done(("end"))"#,
            r#"  start --> plan"#,
            r#"  plan --> quality_gate"#,
            r#"  quality_gate --> done"#,
        ],
    );
}

#[test]
fn a_workflow_level_error_goes_in_a_note() {
    let def = parse(
        r#"workflow targeted {
  meta {
    description = "d"
    trigger = "manual"
    targets = ["nowhere"]
  }
  call plan
}"#,
    );
    let registry = ItemProviderRegistry::new();
    let ctx = ValidationContext {
        registry: &registry,
        valid_targets: &["worktree"],
        agent_exists: None,
    };
    let report = validate_workflow_semantics(&def, &no_children, &ctx);
    assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
    assert_eq!(report.errors[0].step, None);

    let graph = WorkflowGraph::from_def(&def, &GraphOptions::default(), None)
        .unwrap()
        .with_validation(&report);
    assert_eq!(graph.nodes[0].kind, NodeKind::Note);
    let out = render_checked(&graph);
    let lines: Vec<&str> = out.lines().collect();
    assert!(
        lines[4]
            .starts_with(r#"  workflow_errors>"Unknown target 'nowhere' in workflow 'targeted'"#),
        "{out}"
    );
    assert_eq!(lines[5], "  class workflow_errors error", "{out}");
}

// ---------------------------------------------------------------------------
// Focus
// ---------------------------------------------------------------------------

#[test]
fn focus_draws_only_the_named_block() {
    let options = GraphOptions {
        focus: Some("while_test_failing".to_string()),
        ..GraphOptions::default()
    };
    assert_diagram(
        &draw_with(&parse(COMBINED_SRC), &options, None),
        &[
            r#"  start(("start"))"#,
            r#"  subgraph while_test_failing["while test.failing"]"#,
            r#"    while_test_failing_check{"test.failing"}"#,
            r#"    subgraph do_fix["do"]"#,
            r#"      fix["fix"]"#,
            r#"      test_again["test_again"]"#,
            r#"    end"#,
            r#"  end"#,
            r#"  done(("end"))"#,
            r#"  start --> while_test_failing_check"#,
            r#"  while_test_failing_check -->|"test.failing"| fix"#,
            r#"  fix --> test_again"#,
            r#"  test_again -->|"test.failing, max 3"| while_test_failing_check"#,
            r#"  while_test_failing_check -->|"else"| done"#,
        ],
    );
}

#[test]
fn focus_draws_only_the_named_step() {
    let options = GraphOptions {
        focus: Some("tickets".to_string()),
        ..GraphOptions::default()
    };
    assert_diagram(
        &draw_with(&parse(COMBINED_SRC), &options, None),
        &[
            r#"  start(("start"))"#,
            r#"  tickets@{ shape: st-rect, label: "handle_ticket × tickets, max_parallel 2" }"#,
            r#"  done(("end"))"#,
            r#"  start --> tickets"#,
            r#"  tickets --> done"#,
        ],
    );
}

#[test]
fn focus_on_an_unknown_step_is_an_error_naming_it() {
    let options = GraphOptions {
        focus: Some("no_such_step".to_string()),
        ..GraphOptions::default()
    };
    let err = WorkflowGraph::from_def(&parse(COMBINED_SRC), &options, None).unwrap_err();
    assert_eq!(
        err,
        GraphError::UnknownStep {
            step: "no_such_step".to_string(),
            workflow: "ship".to_string(),
        }
    );
    assert!(err.to_string().contains("no_such_step"), "{err}");
}

// ---------------------------------------------------------------------------
// Depth: missing children and cycles
// ---------------------------------------------------------------------------

fn depth(n: u32) -> GraphOptions {
    GraphOptions {
        depth: n,
        ..GraphOptions::default()
    }
}

#[test]
fn a_missing_child_is_drawn_in_the_error_class() {
    let resolver = InMemoryWorkflowResolver::new(Vec::<(String, WorkflowDef)>::new());
    let def = parse("workflow p {\n  call workflow missing_child\n}");
    let graph = WorkflowGraph::from_def(&def, &depth(1), Some(&resolver)).unwrap();
    assert!(!graph.nodes[1].errors.is_empty());
    assert_diagram(
        &render_checked(&graph),
        &[
            r#"  start(("start"))"#,
            r#"  missing_child("missing_child (not found)")"#,
            r#"  class missing_child error"#,
            r#"  done(("end"))"#,
            r#"  start --> missing_child"#,
            r#"  missing_child --> done"#,
        ],
    );
}

struct BrokenResolver;

impl WorkflowResolver for BrokenResolver {
    fn resolve(&self, _name: &str) -> Result<Arc<WorkflowDef>, EngineError> {
        Err(EngineError::Workflow("parse error at line 3".to_string()))
    }
}

#[test]
fn a_child_that_cannot_load_is_drawn_in_the_error_class() {
    let def = parse("workflow p {\n  call workflow broken\n}");
    let out = draw_with(&def, &depth(1), Some(&BrokenResolver));
    assert!(out.contains(r#"  broken("broken (can't load)")"#), "{out}");
    assert!(out.contains("  class broken error\n"), "{out}");
}

#[test]
fn a_cycle_is_drawn_once_and_marked() {
    let a = parse("workflow a {\n  call workflow b\n}");
    let b = parse("workflow b {\n  call workflow a\n}");
    let resolver = InMemoryWorkflowResolver::new([("a", a.clone()), ("b", b)]);
    let out = draw_with(&a, &depth(5), Some(&resolver));
    assert_diagram(
        &out,
        &[
            r#"  start(("start"))"#,
            r#"  subgraph b["b"]"#,
            r#"    b__a("a ↻ (cycle, not expanded)")"#,
            r#"    class b__a cycle"#,
            r#"  end"#,
            r#"  done(("end"))"#,
            r#"  start --> b__a"#,
            r#"  b__a --> done"#,
        ],
    );
}

// ---------------------------------------------------------------------------
// Serialization
// ---------------------------------------------------------------------------

#[test]
fn the_graph_serializes_with_snake_case_kinds() {
    let resolver = child_resolver();
    let graph = WorkflowGraph::from_def(&parse(COMBINED_SRC), &depth(1), Some(&resolver)).unwrap();
    let value = serde_json::to_value(&graph).unwrap();
    assert_eq!(value["name"], "ship");
    let kinds = |key: &str| -> Vec<String> {
        value[key]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["kind"].as_str().unwrap().to_string())
            .collect()
    };
    let nodes = kinds("nodes");
    assert!(nodes.contains(&"foreach".to_string()), "{nodes:?}");
    assert!(nodes.contains(&"decision".to_string()), "{nodes:?}");
    let edges = kinds("edges");
    assert!(edges.contains(&"loop_back".to_string()), "{edges:?}");
    assert!(edges.contains(&"condition_true".to_string()), "{edges:?}");
    let subgraphs = kinds("subgraphs");
    assert!(
        subgraphs.contains(&"call_workflow".to_string()),
        "{subgraphs:?}"
    );
    assert!(subgraphs.contains(&"parallel".to_string()), "{subgraphs:?}");
}

// ---------------------------------------------------------------------------
// The README example
// ---------------------------------------------------------------------------

const WF_START: &str = "<!-- graph-example:wf -->\n";
const WF_END: &str = "<!-- /graph-example:wf -->";
const MERMAID_START: &str = "<!-- graph-example:mermaid -->\n";
const MERMAID_END: &str = "<!-- /graph-example:mermaid -->";

/// The byte range between `start` and `end` in `text`.
fn section(text: &str, start: &str, end: &str) -> std::ops::Range<usize> {
    let from = text
        .find(start)
        .unwrap_or_else(|| panic!("README has no {start:?}"))
        + start.len();
    let to = from
        + text[from..]
            .find(end)
            .unwrap_or_else(|| panic!("README has no {end:?}"));
    from..to
}

/// The README's example diagram is the renderer's output for its example workflow. Run
/// with `RUNKON_UPDATE_README=1` to rewrite the diagram.
#[test]
fn readme_example_matches_the_renderer() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md");
    let readme = std::fs::read_to_string(&path).expect("read README.md");

    let wf_block = &readme[section(&readme, WF_START, WF_END)];
    let wf: String = wf_block
        .lines()
        .filter(|l| !l.starts_with("```"))
        .map(|l| format!("{l}\n"))
        .collect();
    let rendered = format!("```mermaid\n{}```\n", draw(&wf));

    let range = section(&readme, MERMAID_START, MERMAID_END);
    if std::env::var("RUNKON_UPDATE_README").as_deref() == Ok("1") {
        let mut updated = readme.clone();
        updated.replace_range(range, &rendered);
        std::fs::write(&path, updated).expect("write README.md");
        return;
    }
    assert_eq!(
        &readme[range], rendered,
        "the README's diagram is stale; run with RUNKON_UPDATE_README=1 to rewrite it"
    );
}

// ---------------------------------------------------------------------------
// Shared block ids and the child cache
// ---------------------------------------------------------------------------

#[test]
fn a_do_block_led_by_a_path_agent_parallel_is_focused_by_its_drawn_id() {
    let def = parse(
        r#"workflow p {
  do {
    parallel {
      call ".claude/agents/plan.md"
      call other
    }
  }
}"#,
    );
    let out = draw_with(&def, &GraphOptions::default(), None);
    assert!(out.contains("subgraph do_plan[\"do\"]"), "{out}");
    let options = GraphOptions {
        focus: Some("do_plan".to_string()),
        ..GraphOptions::default()
    };
    let focused = draw_with(&def, &options, None);
    assert!(focused.contains("subgraph do_plan[\"do\"]"), "{focused}");
}

struct CountingResolver {
    inner: InMemoryWorkflowResolver,
    calls: std::sync::atomic::AtomicUsize,
}

impl WorkflowResolver for CountingResolver {
    fn resolve(&self, name: &str) -> Result<Arc<WorkflowDef>, EngineError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.resolve(name)
    }
}

#[test]
fn a_child_called_twice_is_resolved_once() {
    let def = parse("workflow p {\n  call workflow review\n  call workflow review\n}");
    let resolver = CountingResolver {
        inner: child_resolver(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    draw_with(&def, &depth(1), Some(&resolver));
    assert_eq!(resolver.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}
