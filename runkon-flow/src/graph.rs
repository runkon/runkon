//! A workflow drawn as a graph: nodes, edges and subgraphs built from a parsed
//! [`WorkflowDef`], with no store, no runs and no host.
//!
//! [`WorkflowGraph::from_def`] walks the parsed tree. It works on a workflow that fails
//! validation too; pass the [`ValidationReport`] to [`WorkflowGraph::with_validation`] to
//! mark the steps that have errors. [`crate::render::mermaid`] draws the graph as a
//! Mermaid flowchart, and the graph serializes, so a host can draw it its own way or
//! overlay run data on it.
//!
//! Node ids come from step names, made safe for Mermaid, so a small change to a `.wf` file
//! gives a small change in the graph. Blocks with no name of their own (`if`, loops, `do`,
//! `parallel`, `always`) take an id from their content: their condition or their first
//! step. Two items that would get the same id are told apart by a `_2`, `_3`, … suffix in
//! tree order.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde::Serialize;

use crate::dsl::{Condition, ValidationReport, WorkflowDef, WorkflowLoadError, WorkflowNode};
use crate::traits::workflow_resolver::WorkflowResolver;

/// What [`WorkflowGraph::from_def`] draws.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GraphOptions {
    /// How many levels of `call workflow` to draw as the child's own graph. `0` (the
    /// default) draws each `call workflow` as one node. Expanding a child needs a
    /// resolver.
    pub depth: u32,
    /// Draw each plain `do { … }` block as one node instead of a subgraph.
    pub collapse_do: bool,
    /// Draw only this step: a step name (a call's step key, or the name of a script,
    /// gate, `foreach` or `call workflow`), or a block's id as this graph would give it
    /// (`while_review_blocking`). The first match in tree order is drawn, with its
    /// contents. A name that matches nothing is [`GraphError::UnknownStep`].
    pub focus: Option<String>,
}

/// Why a graph could not be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphError {
    /// [`GraphOptions::focus`] names no step or block of the workflow.
    #[error("no step named '{step}' in workflow '{workflow}'")]
    UnknownStep { step: String, workflow: String },
}

/// A workflow as nodes, edges and subgraphs.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WorkflowGraph {
    /// The name of the workflow drawn.
    pub name: String,
    /// Every node, in tree order. The nodes of one subgraph are next to each other.
    pub nodes: Vec<GraphNode>,
    /// Every edge, in tree order.
    pub edges: Vec<GraphEdge>,
    /// Every subgraph, in tree order (a subgraph comes before the subgraphs inside it).
    pub subgraphs: Vec<Subgraph>,
}

/// A node of a [`WorkflowGraph`].
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GraphNode {
    /// The node's id, unique among the graph's node and subgraph ids, made of ASCII
    /// letters, digits and `_`.
    pub id: String,
    pub kind: NodeKind,
    /// The text drawn on the node, unescaped.
    pub label: String,
    /// An optional call or `call workflow` (`optional = true`), such as a hook: drawn
    /// with a dashed border.
    pub dashed: bool,
    /// The id of the subgraph the node is in; `None` at the top level.
    pub subgraph: Option<String>,
    /// The step's name: a call's step key, or the name of a script, gate, `foreach` or
    /// `call workflow`. `None` for nodes with no step (start, end, decisions, `stop`).
    pub step: Option<String>,
    /// The name of the workflow the step belongs to: the drawn workflow, or a child
    /// drawn inside a `call workflow` subgraph.
    pub workflow: String,
    /// Errors about this node: validation errors added by
    /// [`WorkflowGraph::with_validation`], or why a `call workflow` child could not be
    /// loaded. Drawn in the `error` class.
    pub errors: Vec<String>,
    /// A `call workflow` that would call a workflow already being drawn higher up the
    /// same path. It is drawn once, not expanded.
    pub cycle: bool,
}

/// What a [`GraphNode`] stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    /// Where the run starts.
    Start,
    /// Where the body ends; the workflow's `always` block follows it.
    End,
    /// An agent `call`, also inside `parallel`.
    Call,
    Script,
    Gate,
    Stop,
    /// The test of an `if`, `unless` or `while`.
    Decision,
    #[serde(rename = "foreach")]
    ForEach,
    CallWorkflow,
    /// A `do` block drawn as one node ([`GraphOptions::collapse_do`]).
    Do,
    /// The workflow's errors that belong to no drawn step
    /// ([`WorkflowGraph::with_validation`]).
    Note,
}

/// An edge of a [`WorkflowGraph`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GraphEdge {
    pub from: String,
    pub to: String,
    /// The text drawn on the edge, unescaped.
    pub label: Option<String>,
    pub kind: EdgeKind,
}

/// What an [`GraphEdge`] stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    /// The next step.
    Next,
    /// Taken when a condition holds.
    ConditionTrue,
    /// Taken when a condition doesn't hold.
    ConditionFalse,
    /// Back to the start of a loop.
    LoopBack,
    /// Into an `always` block, which runs whatever the outcome.
    Always,
}

/// A subgraph of a [`WorkflowGraph`]: a block drawn as a box around its steps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Subgraph {
    /// The subgraph's id, unique among the graph's node and subgraph ids.
    pub id: String,
    pub kind: SubgraphKind,
    /// The text drawn as the subgraph's title, unescaped.
    pub title: String,
    /// The id of the subgraph this one is in; `None` at the top level.
    pub parent: Option<String>,
}

/// What a [`Subgraph`] stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubgraphKind {
    Do,
    Parallel,
    While,
    DoWhile,
    Always,
    /// A child workflow drawn in place ([`GraphOptions::depth`]).
    CallWorkflow,
}

/// The label of the edge from the end of a body into its `always` block.
const ALWAYS_EDGE_LABEL: &str = "whatever the outcome";

/// The label of the edge taken when a condition doesn't hold.
const ELSE_LABEL: &str = "else";

/// The id of the note node holding errors that belong to no drawn step.
const NOTE_ID: &str = "workflow_errors";

/// Ids a step name may not take: Mermaid keywords, and the ids of the start and end
/// nodes and of the workflow's `always` block.
const RESERVED_IDS: &[&str] = &[
    "end",
    "subgraph",
    "graph",
    "flowchart",
    "class",
    "classdef",
    "click",
    "style",
    "linkstyle",
    "default",
    "direction",
    "call",
    "href",
    "start",
    "done",
    "always",
];

const START_ID: &str = "start";
const DONE_ID: &str = "done";
const ALWAYS_ID: &str = "always";

impl WorkflowGraph {
    /// Build the graph of `def`. `resolver` loads the children of `call workflow` steps
    /// when `options.depth` is above 0; without one, each `call workflow` is one node.
    ///
    /// A child the resolver can't load is drawn as one node with the error, labelled
    /// `(not found)` or `(can't load)`, and the rest of the graph is still drawn. A child
    /// already being drawn higher up the same path (a cycle) is drawn once, marked
    /// [`GraphNode::cycle`], and not expanded.
    pub fn from_def(
        def: &WorkflowDef,
        options: &GraphOptions,
        resolver: Option<&dyn WorkflowResolver>,
    ) -> Result<WorkflowGraph, GraphError> {
        let (body, always): (&[WorkflowNode], &[WorkflowNode]) = match &options.focus {
            Some(name) => {
                let node = find_focus(&def.body, name)
                    .or_else(|| find_focus(&def.always, name))
                    .ok_or_else(|| GraphError::UnknownStep {
                        step: name.clone(),
                        workflow: def.name.clone(),
                    })?;
                (std::slice::from_ref(node), &[] as &[WorkflowNode])
            }
            None => (def.body.as_slice(), def.always.as_slice()),
        };

        let mut b = Builder {
            nodes: Vec::new(),
            edges: Vec::new(),
            subgraphs: Vec::new(),
            used: [START_ID, DONE_ID, ALWAYS_ID]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            resolver,
            collapse_do: options.collapse_do,
            path: vec![def.name.clone()],
            resolved: HashMap::new(),
        };
        let root = Scope {
            prefix: String::new(),
            subgraph: None,
            workflow: def.name.clone(),
            depth: options.depth,
        };

        b.push_node(
            &root,
            START_ID.to_string(),
            NodeKind::Start,
            "start".to_string(),
        );
        let flow = b.seq(body, &root, vec![Exit::next(START_ID)]);
        b.push_node(&root, DONE_ID.to_string(), NodeKind::End, "end".to_string());
        b.connect(&flow.exits, &[Entry::next(DONE_ID)]);

        if !always.is_empty() {
            b.subgraphs.push(Subgraph {
                id: ALWAYS_ID.to_string(),
                kind: SubgraphKind::Always,
                title: "always".to_string(),
                parent: None,
            });
            let scope = root.inside(ALWAYS_ID);
            let incoming = vec![Exit {
                from: DONE_ID.to_string(),
                label: Some(ALWAYS_EDGE_LABEL.to_string()),
                kind: EdgeKind::Always,
            }];
            let flow = b.seq(always, &scope, incoming);
            if flow.entries.is_empty() {
                b.drop_subgraph(ALWAYS_ID);
            }
        }

        Ok(WorkflowGraph {
            name: def.name.clone(),
            nodes: b.nodes,
            edges: b.edges,
            subgraphs: b.subgraphs,
        })
    }

    /// Mark the steps `report` has errors about. An error whose
    /// [`step`](crate::dsl::ValidationError::step) names a node of this workflow is added
    /// to that node's [`errors`](GraphNode::errors). The others, errors about the
    /// workflow as a whole or about a step that isn't drawn (with
    /// [`focus`](GraphOptions::focus)), go in one [`NodeKind::Note`] node put first.
    pub fn with_validation(mut self, report: &ValidationReport) -> Self {
        let name = self.name.clone();
        let mut unplaced: Vec<String> = Vec::new();
        for err in &report.errors {
            let text = err.to_string();
            let mut placed = false;
            if let Some(step) = &err.step {
                for node in self
                    .nodes
                    .iter_mut()
                    .filter(|n| n.workflow == name && n.step.as_deref() == Some(step.as_str()))
                {
                    node.errors.push(text.clone());
                    placed = true;
                }
            }
            if !placed {
                unplaced.push(text);
            }
        }
        if !unplaced.is_empty() {
            let taken: HashSet<&str> = self
                .nodes
                .iter()
                .map(|n| n.id.as_str())
                .chain(self.subgraphs.iter().map(|s| s.id.as_str()))
                .collect();
            let id = first_free(NOTE_ID, |c| taken.contains(c));
            let note = GraphNode {
                id,
                kind: NodeKind::Note,
                label: unplaced.join("; "),
                dashed: false,
                subgraph: None,
                step: None,
                workflow: self.name.clone(),
                errors: unplaced,
                cycle: false,
            };
            self.nodes.insert(0, note);
        }
        self
    }
}

/// Where a node is being built: the id prefix of a child workflow, the subgraph it is
/// in, the workflow it belongs to, and how many more `call workflow` levels to expand.
#[derive(Clone)]
struct Scope {
    prefix: String,
    subgraph: Option<String>,
    workflow: String,
    depth: u32,
}

impl Scope {
    fn inside(&self, subgraph: &str) -> Scope {
        Scope {
            subgraph: Some(subgraph.to_string()),
            ..self.clone()
        }
    }
}

/// How a step is entered: an edge to `to`, with a label and kind of its own (a
/// `parallel` call's `if`).
struct Entry {
    to: String,
    label: Option<String>,
    kind: EdgeKind,
}

impl Entry {
    fn next(to: &str) -> Entry {
        Entry {
            to: to.to_string(),
            label: None,
            kind: EdgeKind::Next,
        }
    }
}

/// An edge leaving a step whose target isn't known yet: the next step.
#[derive(Clone)]
struct Exit {
    from: String,
    label: Option<String>,
    kind: EdgeKind,
}

impl Exit {
    fn next(from: &str) -> Exit {
        Exit {
            from: from.to_string(),
            label: None,
            kind: EdgeKind::Next,
        }
    }
}

/// What drawing a step or a sequence gave: how it is entered and the edges leaving it.
/// A step that draws nothing (an empty block) has no entries, and its exits are the
/// incoming ones.
struct Flow {
    entries: Vec<Entry>,
    exits: Vec<Exit>,
}

struct Builder<'a> {
    nodes: Vec<GraphNode>,
    edges: Vec<GraphEdge>,
    subgraphs: Vec<Subgraph>,
    used: HashSet<String>,
    resolver: Option<&'a dyn WorkflowResolver>,
    collapse_do: bool,
    /// The workflows being drawn, outermost first, for cycle detection.
    path: Vec<String>,
    /// Each child workflow resolved so far in this build, errors included, so a child
    /// called more than once is loaded once.
    resolved: HashMap<String, Result<Arc<WorkflowDef>, crate::dsl::WorkflowLoadError>>,
}

impl Builder<'_> {
    /// A free id for `raw` in `scope`: `raw` made safe for Mermaid, after the scope's
    /// prefix, with a `_2`, `_3`, … suffix when it is taken.
    fn alloc(&mut self, scope: &Scope, raw: &str) -> String {
        let base = if scope.prefix.is_empty() {
            safe_id(raw)
        } else {
            let s = sanitize(raw);
            format!("{}{}", scope.prefix, if s.is_empty() { "n" } else { &s })
        };
        self.claim(&base)
    }

    /// `base`, or `base` with a suffix when it is taken, marked as taken.
    fn claim(&mut self, base: &str) -> String {
        let id = first_free(base, |c| self.used.contains(c));
        self.used.insert(id.clone());
        id
    }

    fn push_node(&mut self, scope: &Scope, id: String, kind: NodeKind, label: String) {
        self.nodes.push(GraphNode {
            id,
            kind,
            label,
            dashed: false,
            subgraph: scope.subgraph.clone(),
            step: None,
            workflow: scope.workflow.clone(),
            errors: Vec::new(),
            cycle: false,
        });
    }

    /// Add a node for a named step, connect `incoming` to it, and return its flow.
    fn step(
        &mut self,
        scope: &Scope,
        name: &str,
        kind: NodeKind,
        label: String,
        dashed: bool,
        incoming: Vec<Exit>,
    ) -> Flow {
        let id = self.alloc(scope, name);
        self.push_node(scope, id.clone(), kind, label);
        if let Some(node) = self.nodes.last_mut() {
            node.dashed = dashed;
            node.step = Some(name.to_string());
        }
        self.single(id, incoming)
    }

    /// Connect `incoming` to the node `id`, and return a flow that leaves from it.
    fn single(&mut self, id: String, incoming: Vec<Exit>) -> Flow {
        let entry = Entry::next(&id);
        self.connect(&incoming, std::slice::from_ref(&entry));
        Flow {
            entries: vec![entry],
            exits: vec![Exit::next(&id)],
        }
    }

    fn connect(&mut self, exits: &[Exit], entries: &[Entry]) {
        for exit in exits {
            for entry in entries {
                let kind = if exit.kind == EdgeKind::Next {
                    entry.kind
                } else {
                    exit.kind
                };
                let label = match (&exit.label, &entry.label) {
                    (Some(a), Some(b)) => Some(format!("{a}, {b}")),
                    (a, b) => a.clone().or_else(|| b.clone()),
                };
                self.edges.push(GraphEdge {
                    from: exit.from.clone(),
                    to: entry.to.clone(),
                    label,
                    kind,
                });
            }
        }
    }

    fn edge(&mut self, from: &str, to: &str, label: Option<String>, kind: EdgeKind) {
        self.edges.push(GraphEdge {
            from: from.to_string(),
            to: to.to_string(),
            label,
            kind,
        });
    }

    fn open_subgraph(
        &mut self,
        scope: &Scope,
        raw_id: &str,
        kind: SubgraphKind,
        title: String,
    ) -> String {
        let id = self.alloc(scope, raw_id);
        self.subgraphs.push(Subgraph {
            id: id.clone(),
            kind,
            title,
            parent: scope.subgraph.clone(),
        });
        id
    }

    /// Remove a subgraph that ended up with nothing in it.
    fn drop_subgraph(&mut self, id: &str) {
        self.subgraphs.retain(|s| s.id != id);
    }

    /// Draw `nodes` one after another, the first entered from `incoming`.
    fn seq(&mut self, nodes: &[WorkflowNode], scope: &Scope, incoming: Vec<Exit>) -> Flow {
        let mut entries: Vec<Entry> = Vec::new();
        let mut pending = incoming;
        for node in nodes {
            let flow = self.node(node, scope, pending);
            if entries.is_empty() {
                entries = flow.entries;
            }
            pending = flow.exits;
        }
        Flow {
            entries,
            exits: pending,
        }
    }

    fn node(&mut self, node: &WorkflowNode, scope: &Scope, incoming: Vec<Exit>) -> Flow {
        match node {
            WorkflowNode::Call(n) => {
                let key = n.agent.step_key();
                self.step(
                    scope,
                    &key,
                    NodeKind::Call,
                    n.agent.label().to_string(),
                    n.optional,
                    incoming,
                )
            }
            WorkflowNode::Script(n) => self.step(
                scope,
                &n.name,
                NodeKind::Script,
                n.name.clone(),
                false,
                incoming,
            ),
            WorkflowNode::Gate(n) => {
                let label = if n.name == n.gate_type.as_str() {
                    n.name.clone()
                } else {
                    format!("{} ({})", n.name, n.gate_type)
                };
                self.step(scope, &n.name, NodeKind::Gate, label, false, incoming)
            }
            WorkflowNode::ForEach(n) => {
                let label = format!(
                    "{} × {}, max_parallel {}",
                    n.workflow, n.over, n.max_parallel
                );
                self.step(scope, &n.name, NodeKind::ForEach, label, false, incoming)
            }
            WorkflowNode::Stop(n) => {
                let id = self.alloc(scope, "stop");
                self.push_node(
                    scope,
                    id.clone(),
                    NodeKind::Stop,
                    format!("stop: {}", n.reason),
                );
                let mut flow = self.single(id, incoming);
                // A stop ends the run: nothing follows it.
                flow.exits.clear();
                flow
            }
            WorkflowNode::If(n) => {
                let cond = condition_text(&n.condition);
                self.conditional(scope, "if", &cond, &n.body, false, incoming)
            }
            WorkflowNode::Unless(n) => {
                let cond = condition_text(&n.condition);
                self.conditional(scope, "unless", &cond, &n.body, true, incoming)
            }
            WorkflowNode::While(n) => {
                let cond = format!("{}.{}", n.step, n.marker);
                let sg = self.open_subgraph(
                    scope,
                    &block_raw_id(node).unwrap_or_default(),
                    SubgraphKind::While,
                    format!("while {cond}"),
                );
                let inner = scope.inside(&sg);
                let check = self.claim(&format!("{sg}_check"));
                self.push_node(&inner, check.clone(), NodeKind::Decision, cond.clone());
                self.connect(&incoming, &[Entry::next(&check)]);
                let into_body = Exit {
                    from: check.clone(),
                    label: Some(cond.clone()),
                    kind: EdgeKind::ConditionTrue,
                };
                let body = self.seq(&n.body, &inner, vec![into_body]);
                let back = loop_label(&cond, n.max_iterations, n.max_cost_usd.as_deref());
                for exit in &body.exits {
                    self.edge(&exit.from, &check, Some(back.clone()), EdgeKind::LoopBack);
                }
                Flow {
                    entries: vec![Entry::next(&check)],
                    exits: vec![Exit {
                        from: check,
                        label: Some(ELSE_LABEL.to_string()),
                        kind: EdgeKind::ConditionFalse,
                    }],
                }
            }
            WorkflowNode::DoWhile(n) => {
                let cond = format!("{}.{}", n.step, n.marker);
                let sg = self.open_subgraph(
                    scope,
                    &block_raw_id(node).unwrap_or_default(),
                    SubgraphKind::DoWhile,
                    format!("do … while {cond}"),
                );
                let inner = scope.inside(&sg);
                let body = self.seq(&n.body, &inner, incoming);
                if body.entries.is_empty() {
                    self.drop_subgraph(&sg);
                    return body;
                }
                let back = loop_label(&cond, n.max_iterations, n.max_cost_usd.as_deref());
                for exit in &body.exits {
                    for entry in &body.entries {
                        self.edge(
                            &exit.from,
                            &entry.to,
                            Some(back.clone()),
                            EdgeKind::LoopBack,
                        );
                    }
                }
                body
            }
            WorkflowNode::Do(n) => {
                let raw = block_raw_id(node).unwrap_or_default();
                if self.collapse_do {
                    let id = self.alloc(scope, &raw);
                    let count = n.body.len();
                    let label = format!("do ({count} step{})", if count == 1 { "" } else { "s" });
                    self.push_node(scope, id.clone(), NodeKind::Do, label);
                    return self.single(id, incoming);
                }
                self.block(
                    scope,
                    &raw,
                    SubgraphKind::Do,
                    "do".to_string(),
                    &n.body,
                    incoming,
                )
            }
            WorkflowNode::Always(n) => {
                let raw = block_raw_id(node).unwrap_or_default();
                self.block(
                    scope,
                    &raw,
                    SubgraphKind::Always,
                    "always".to_string(),
                    &n.body,
                    incoming,
                )
            }
            WorkflowNode::Parallel(n) => {
                let mut title = "parallel".to_string();
                let mut opts: Vec<String> = Vec::new();
                if n.fail_fast {
                    opts.push("fail_fast".to_string());
                }
                if let Some(min) = n.min_success {
                    opts.push(format!("min_success {min}"));
                }
                if !opts.is_empty() {
                    title = format!("{title} ({})", opts.join(", "));
                }
                let sg = self.open_subgraph(
                    scope,
                    &block_raw_id(node).unwrap_or_default(),
                    SubgraphKind::Parallel,
                    title,
                );
                let inner = scope.inside(&sg);
                let mut entries = Vec::new();
                let mut exits = Vec::new();
                for (i, call) in n.calls.iter().enumerate() {
                    let key = call.step_key();
                    let id = self.alloc(&inner, &key);
                    self.push_node(&inner, id.clone(), NodeKind::Call, call.label().to_string());
                    if let Some(node) = self.nodes.last_mut() {
                        node.step = Some(key);
                    }
                    let entry = match n.call_if.get(&i.to_string()) {
                        Some((step, marker)) => Entry {
                            to: id.clone(),
                            label: Some(format!("if {step}.{marker}")),
                            kind: EdgeKind::ConditionTrue,
                        },
                        None => Entry::next(&id),
                    };
                    self.connect(&incoming, std::slice::from_ref(&entry));
                    entries.push(entry);
                    exits.push(Exit::next(&id));
                }
                if entries.is_empty() {
                    self.drop_subgraph(&sg);
                    return Flow {
                        entries,
                        exits: incoming,
                    };
                }
                Flow { entries, exits }
            }
            WorkflowNode::CallWorkflow(n) => self.call_workflow(n, scope, incoming),
        }
    }

    /// An `if` (`negated` false) or `unless` (`negated` true): a decision node, an edge
    /// into the body, and an edge past it.
    fn conditional(
        &mut self,
        scope: &Scope,
        keyword: &str,
        cond: &str,
        body: &[WorkflowNode],
        negated: bool,
        incoming: Vec<Exit>,
    ) -> Flow {
        let id = self.alloc(scope, &conditional_raw_id(keyword, cond));
        self.push_node(
            scope,
            id.clone(),
            NodeKind::Decision,
            format!("{keyword} {cond}"),
        );
        self.connect(&incoming, &[Entry::next(&id)]);
        let (into_label, into_kind, past_label, past_kind) = if negated {
            (
                format!("not {cond}"),
                EdgeKind::ConditionFalse,
                cond.to_string(),
                EdgeKind::ConditionTrue,
            )
        } else {
            (
                cond.to_string(),
                EdgeKind::ConditionTrue,
                ELSE_LABEL.to_string(),
                EdgeKind::ConditionFalse,
            )
        };
        let into_body = Exit {
            from: id.clone(),
            label: Some(into_label),
            kind: into_kind,
        };
        let flow = self.seq(body, scope, vec![into_body]);
        let mut exits = flow.exits;
        exits.push(Exit {
            from: id.clone(),
            label: Some(past_label),
            kind: past_kind,
        });
        Flow {
            entries: vec![Entry::next(&id)],
            exits,
        }
    }

    /// A `do` or `always` block drawn as a subgraph around its body.
    fn block(
        &mut self,
        scope: &Scope,
        raw_id: &str,
        kind: SubgraphKind,
        title: String,
        body: &[WorkflowNode],
        incoming: Vec<Exit>,
    ) -> Flow {
        let sg = self.open_subgraph(scope, raw_id, kind, title);
        let inner = scope.inside(&sg);
        let flow = self.seq(body, &inner, incoming);
        if flow.entries.is_empty() {
            self.drop_subgraph(&sg);
        }
        flow
    }

    fn call_workflow(
        &mut self,
        n: &crate::dsl::CallWorkflowNode,
        scope: &Scope,
        incoming: Vec<Exit>,
    ) -> Flow {
        let name = n.workflow.as_str();
        let resolver = match self.resolver {
            Some(r) if scope.depth > 0 => r,
            _ => {
                return self.step(
                    scope,
                    name,
                    NodeKind::CallWorkflow,
                    name.to_string(),
                    n.optional,
                    incoming,
                )
            }
        };
        if self.path.iter().any(|p| p == name) {
            let flow = self.step(
                scope,
                name,
                NodeKind::CallWorkflow,
                format!("{name} ↻ (cycle, not expanded)"),
                n.optional,
                incoming,
            );
            if let Some(node) = self.nodes.last_mut() {
                node.cycle = true;
            }
            return flow;
        }
        let loaded = self
            .resolved
            .entry(name.to_string())
            .or_insert_with(|| resolver.resolve(name).map_err(WorkflowLoadError::from))
            .clone();
        let child = match loaded {
            Ok(child) => child,
            Err(err) => {
                let why = match &err {
                    WorkflowLoadError::NotFound(_) => "not found",
                    WorkflowLoadError::Invalid(_) => "can't load",
                };
                let flow = self.step(
                    scope,
                    name,
                    NodeKind::CallWorkflow,
                    format!("{name} ({why})"),
                    n.optional,
                    incoming,
                );
                if let Some(node) = self.nodes.last_mut() {
                    node.errors.push(err.to_string());
                }
                return flow;
            }
        };
        if child.body.is_empty() && child.always.is_empty() {
            return self.step(
                scope,
                name,
                NodeKind::CallWorkflow,
                name.to_string(),
                n.optional,
                incoming,
            );
        }

        let sg = self.open_subgraph(scope, name, SubgraphKind::CallWorkflow, name.to_string());
        let inner = Scope {
            prefix: format!("{sg}__"),
            subgraph: Some(sg.clone()),
            workflow: child.name.clone(),
            depth: scope.depth - 1,
        };
        self.path.push(name.to_string());
        let body = self.seq(&child.body, &inner, incoming);
        let flow = if child.always.is_empty() {
            body
        } else {
            let into_always: Vec<Exit> = body
                .exits
                .into_iter()
                .map(|e| Exit {
                    from: e.from,
                    label: Some(ALWAYS_EDGE_LABEL.to_string()),
                    kind: EdgeKind::Always,
                })
                .collect();
            let always = self.seq(&child.always, &inner, into_always);
            let entries = if body.entries.is_empty() {
                always.entries
            } else {
                body.entries
            };
            Flow {
                entries,
                exits: always.exits,
            }
        };
        self.path.pop();
        if flow.entries.is_empty() {
            self.drop_subgraph(&sg);
        }
        flow
    }
}

/// The text of a condition: `step.marker` or the input's name.
fn condition_text(cond: &Condition) -> String {
    match cond {
        Condition::StepMarker { step, marker } => format!("{step}.{marker}"),
        Condition::BoolInput { input } => input.clone(),
    }
}

/// The label of a loop's back edge: the condition and the loop's limits.
fn loop_label(cond: &str, max_iterations: u32, max_cost_usd: Option<&str>) -> String {
    match max_cost_usd {
        Some(cost) => format!("{cond}, max {max_iterations}, max ${cost}"),
        None => format!("{cond}, max {max_iterations}"),
    }
}

/// The name of a node's step: a call's step key, or the name of a script, gate,
/// `foreach` or `call workflow`.
fn step_name(node: &WorkflowNode) -> Option<String> {
    match node {
        WorkflowNode::Call(n) => Some(n.agent.step_key()),
        WorkflowNode::Script(n) => Some(n.name.clone()),
        WorkflowNode::Gate(n) => Some(n.name.clone()),
        WorkflowNode::ForEach(n) => Some(n.name.clone()),
        WorkflowNode::CallWorkflow(n) => Some(n.workflow.clone()),
        _ => None,
    }
}

/// The first step name in `nodes`, depth first, for a block's id.
fn first_name(nodes: &[WorkflowNode]) -> Option<String> {
    nodes.iter().find_map(|node| match node {
        WorkflowNode::Parallel(n) => n.calls.first().map(|c| c.step_key()),
        other => step_name(other).or_else(|| other.body().and_then(first_name)),
    })
}

/// The raw id of an `if` or `unless` block: what `conditional` allocates and
/// `block_id` matches.
fn conditional_raw_id(keyword: &str, cond: &str) -> String {
    format!("{keyword}_{cond}")
}

/// The id a block is allocated from, before it is made safe or suffixed. The one place
/// block ids are formatted, shared by drawing (`Builder::node`) and `focus` matching.
fn block_raw_id(node: &WorkflowNode) -> Option<String> {
    Some(match node {
        WorkflowNode::If(n) => conditional_raw_id("if", &condition_text(&n.condition)),
        WorkflowNode::Unless(n) => conditional_raw_id("unless", &condition_text(&n.condition)),
        WorkflowNode::While(n) => format!("while_{}_{}", n.step, n.marker),
        WorkflowNode::DoWhile(n) => format!("dowhile_{}_{}", n.step, n.marker),
        WorkflowNode::Do(n) => {
            format!("do_{}", first_name(&n.body).as_deref().unwrap_or("block"))
        }
        WorkflowNode::Always(n) => {
            format!(
                "always_{}",
                first_name(&n.body).as_deref().unwrap_or("block")
            )
        }
        WorkflowNode::Parallel(n) => format!(
            "par_{}",
            n.calls.first().map(|c| c.step_key()).unwrap_or_default()
        ),
        _ => return None,
    })
}

/// The id a block would get, before any suffix: what `focus` matches a block against.
fn block_id(node: &WorkflowNode) -> Option<String> {
    block_raw_id(node).map(|raw| safe_id(&raw))
}

/// The first node in `nodes`, depth first, whose step name or block id is `name`.
fn find_focus<'n>(nodes: &'n [WorkflowNode], name: &str) -> Option<&'n WorkflowNode> {
    for node in nodes {
        if step_name(node).as_deref() == Some(name) || block_id(node).as_deref() == Some(name) {
            return Some(node);
        }
        if let WorkflowNode::Parallel(p) = node {
            // A call inside `parallel` is drawn with its block.
            if p.calls.iter().any(|c| c.step_key() == name) {
                return Some(node);
            }
        }
        if let Some(found) = node.body().and_then(|b| find_focus(b, name)) {
            return Some(found);
        }
    }
    None
}

/// `raw` with every character other than an ASCII letter, digit or `_` replaced by `_`.
fn sanitize(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// `raw` as a top-level Mermaid id: sanitized, with `n_` in front when it is empty,
/// starts with a digit, or is a Mermaid keyword or a reserved id.
fn safe_id(raw: &str) -> String {
    let s = sanitize(raw);
    let lower = s.to_ascii_lowercase();
    let needs_prefix = s.is_empty()
        || s.starts_with(|c: char| c.is_ascii_digit())
        || RESERVED_IDS.contains(&lower.as_str());
    if needs_prefix {
        format!("n_{s}")
    } else {
        s
    }
}

/// `base`, or `base_2`, `base_3`, … : the first one `taken` says is free.
fn first_free(base: &str, taken: impl Fn(&str) -> bool) -> String {
    if !taken(base) {
        return base.to_string();
    }
    let mut n = 2u32;
    loop {
        let candidate = format!("{base}_{n}");
        if !taken(&candidate) {
            return candidate;
        }
        n += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::{first_free, safe_id};

    #[test]
    fn ids_are_safe_for_mermaid() {
        assert_eq!(safe_id("review-pr"), "review_pr");
        assert_eq!(safe_id("end"), "n_end");
        assert_eq!(safe_id("End"), "n_End");
        assert_eq!(safe_id("2fast"), "n_2fast");
        assert_eq!(safe_id(""), "n_");
        assert_eq!(safe_id("start"), "n_start");
    }

    #[test]
    fn taken_ids_get_a_suffix() {
        let taken = ["a", "a_2"];
        assert_eq!(first_free("a", |c| taken.contains(&c)), "a_3");
        assert_eq!(first_free("b", |c| taken.contains(&c)), "b");
    }
}
