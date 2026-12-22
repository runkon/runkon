//! Draw a [`WorkflowGraph`] as text.

use std::collections::HashMap;
use std::fmt::Write as _;

use crate::graph::{EdgeKind, GraphNode, NodeKind, Subgraph, WorkflowGraph};

/// The class of nodes with errors: validation errors, or a child workflow that can't be
/// loaded.
const ERROR_CLASS: &str = "error";
/// The class of a `call workflow` drawn once because of a cycle.
const CYCLE_CLASS: &str = "cycle";
/// The class of an optional call or `call workflow`, such as a hook.
const OPTIONAL_CLASS: &str = "optional";

/// Draw `graph` as a Mermaid `flowchart TD`, which renders on GitHub and in Obsidian.
///
/// One node, subgraph line or edge per line, in tree order, so a small change to the
/// workflow gives a small diff. Every label and title is quoted, with Mermaid's special
/// characters written as entity codes (`#quot;`, `#91;`, …). Nodes with errors are in
/// the `error` class, a `call workflow` cycle in the `cycle` class, and optional calls in
/// the `optional` class (dashed).
///
/// | Node | Shape |
/// |---|---|
/// | agent `call`, collapsed `do` | rectangle |
/// | `script` | subroutine |
/// | `gate` | hexagon |
/// | `stop` | double circle |
/// | `if`, `unless`, `while` test | diamond |
/// | `foreach` | stacked rectangle |
/// | `call workflow` | rounded rectangle |
/// | start, end | circle |
/// | errors note | flag |
pub fn mermaid(graph: &WorkflowGraph) -> String {
    let mut out = String::from("flowchart TD\n");
    out.push_str("  classDef optional stroke-dasharray: 5 5\n");
    out.push_str("  classDef cycle stroke-dasharray: 5 5\n");
    out.push_str("  classDef error fill:#fde2e2,stroke:#c0392b,color:#000\n");

    let subgraphs: HashMap<&str, &Subgraph> =
        graph.subgraphs.iter().map(|s| (s.id.as_str(), s)).collect();
    let mut open: Vec<&str> = Vec::new();
    for node in &graph.nodes {
        let chain = ancestors(node.subgraph.as_deref(), &subgraphs);
        let common = open
            .iter()
            .zip(&chain)
            .take_while(|(a, b)| a == b)
            .count();
        while open.len() > common {
            open.pop();
            let _ = writeln!(out, "{}end", indent(open.len()));
        }
        for &id in &chain[common..] {
            let title = subgraphs.get(id).map(|s| s.title.as_str()).unwrap_or(id);
            let _ = writeln!(
                out,
                "{}subgraph {id}[\"{}\"]",
                indent(open.len()),
                escape(title)
            );
            open.push(id);
        }
        let pad = indent(open.len());
        let _ = writeln!(out, "{pad}{}", node_shape(node));
        if let Some(class) = node_class(node) {
            let _ = writeln!(out, "{pad}class {} {class}", node.id);
        }
    }
    while !open.is_empty() {
        open.pop();
        let _ = writeln!(out, "{}end", indent(open.len()));
    }

    for edge in &graph.edges {
        let arrow = match edge.kind {
            EdgeKind::Always => "-.->",
            _ => "-->",
        };
        match &edge.label {
            Some(label) => {
                let _ = writeln!(
                    out,
                    "  {} {arrow}|\"{}\"| {}",
                    edge.from,
                    escape(label),
                    edge.to
                );
            }
            None => {
                let _ = writeln!(out, "  {} {arrow} {}", edge.from, edge.to);
            }
        }
    }
    out
}

/// The ids of the subgraphs around a node, outermost first.
fn ancestors<'g>(
    mut current: Option<&'g str>,
    subgraphs: &HashMap<&'g str, &'g Subgraph>,
) -> Vec<&'g str> {
    let mut chain = Vec::new();
    // Bounded by the number of subgraphs, so a malformed parent chain can't loop.
    while let Some(id) = current {
        if chain.len() > subgraphs.len() {
            break;
        }
        chain.push(id);
        current = subgraphs.get(id).copied().and_then(|s| s.parent.as_deref());
    }
    chain.reverse();
    chain
}

/// Two spaces per level, plus one level for the flowchart itself.
fn indent(level: usize) -> String {
    "  ".repeat(level + 1)
}

fn node_shape(node: &GraphNode) -> String {
    let id = &node.id;
    let label = escape(&node.label);
    match node.kind {
        NodeKind::Call | NodeKind::Do => format!("{id}[\"{label}\"]"),
        NodeKind::Script => format!("{id}[[\"{label}\"]]"),
        NodeKind::Gate => format!("{id}{{{{\"{label}\"}}}}"),
        NodeKind::Stop => format!("{id}(((\"{label}\")))"),
        NodeKind::Decision => format!("{id}{{\"{label}\"}}"),
        NodeKind::ForEach => format!("{id}@{{ shape: st-rect, label: \"{label}\" }}"),
        NodeKind::CallWorkflow => format!("{id}(\"{label}\")"),
        NodeKind::Start | NodeKind::End => format!("{id}((\"{label}\"))"),
        NodeKind::Note => format!("{id}>\"{label}\"]"),
    }
}

fn node_class(node: &GraphNode) -> Option<&'static str> {
    if !node.errors.is_empty() || node.kind == NodeKind::Note {
        Some(ERROR_CLASS)
    } else if node.cycle {
        Some(CYCLE_CLASS)
    } else if node.dashed {
        Some(OPTIONAL_CLASS)
    } else {
        None
    }
}

/// `text` safe inside a quoted Mermaid label: Mermaid's special characters as entity
/// codes, and line breaks as spaces.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '#' => out.push_str("#35;"),
            '"' => out.push_str("#quot;"),
            '[' => out.push_str("#91;"),
            ']' => out.push_str("#93;"),
            '{' => out.push_str("#123;"),
            '}' => out.push_str("#125;"),
            '|' => out.push_str("#124;"),
            '<' => out.push_str("#lt;"),
            '>' => out.push_str("#gt;"),
            '`' => out.push_str("#96;"),
            '\n' | '\r' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::escape;

    #[test]
    fn escape_writes_special_characters_as_entities() {
        assert_eq!(
            escape("a\"[]{}|<>#`b\nc"),
            "a#quot;#91;#93;#123;#125;#124;#lt;#gt;#35;#96;b c"
        );
        assert_eq!(escape("plain text"), "plain text");
    }
}
