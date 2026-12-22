//! A checker for the subset of Mermaid flowchart syntax `runkon_flow::render::mermaid`
//! writes, so the tests can tell its output is valid without a JavaScript dependency.
//!
//! The subset: a `flowchart TD` header; `classDef` lines; `subgraph id["title"]` …
//! `end`, balanced; node lines `id` + one shape around a quoted label; `class id name`
//! lines for a declared node and class; and edges `a --> b`, `a -.-> b`, with an optional
//! `|"label"|`, between declared ids. Ids are ASCII letters, digits and `_`, not starting
//! with a digit, not a keyword, and declared once. Quoted text holds no `"`, none of
//! `[ ] { } | < >` and no backtick, and a `#` only to start an entity code (`#quot;`).

use std::collections::HashSet;

const KEYWORDS: &[&str] = &[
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
];

/// The shapes around a node's quoted label, longest opening first.
const SHAPES: &[(&str, &str)] = &[
    ("(((", ")))"),
    ("((", "))"),
    ("[[", "]]"),
    ("{{", "}}"),
    ("[", "]"),
    ("{", "}"),
    ("(", ")"),
    (">", "]"),
];

/// `Ok` when `src` is in the subset, else the first problem and its line.
pub fn check(src: &str) -> Result<(), String> {
    let mut lines = src.lines().enumerate();
    match lines.next() {
        Some((_, "flowchart TD")) => {}
        other => return Err(format!("first line must be `flowchart TD`, got {other:?}")),
    }
    let mut classes: HashSet<String> = HashSet::new();
    let mut ids: HashSet<String> = HashSet::new();
    let mut depth = 0usize;
    for (n, raw) in lines {
        let at = |msg: String| format!("line {}: {msg}: {raw:?}", n + 1);
        if !raw.starts_with("  ") || raw.trim() != raw.trim_start() {
            return Err(at("must be indented and have no trailing space".into()));
        }
        let line = raw.trim_start();
        if let Some(rest) = line.strip_prefix("classDef ") {
            let (name, style) = rest
                .split_once(' ')
                .ok_or_else(|| at("classDef needs a style".into()))?;
            if !is_id(name) || style.is_empty() {
                return Err(at("bad classDef".into()));
            }
            classes.insert(name.to_string());
            continue;
        }
        if line == "end" {
            if depth == 0 {
                return Err(at("`end` without `subgraph`".into()));
            }
            depth -= 1;
            continue;
        }
        if let Some(rest) = line.strip_prefix("subgraph ") {
            let (id, after) = split_id(rest);
            declare(&mut ids, id).map_err(at)?;
            let text = after
                .strip_prefix('[')
                .and_then(quoted)
                .and_then(|(t, rest)| (rest == "]").then_some(t))
                .ok_or_else(|| at("subgraph needs a quoted title".into()))?;
            check_text(text).map_err(at)?;
            depth += 1;
            continue;
        }
        if let Some(rest) = line.strip_prefix("class ") {
            let (id, class) = rest
                .split_once(' ')
                .ok_or_else(|| at("class needs a name".into()))?;
            if !ids.contains(id) {
                return Err(at(format!("class on undeclared id `{id}`")));
            }
            if !classes.contains(class) {
                return Err(at(format!("undeclared class `{class}`")));
            }
            continue;
        }
        let (id, rest) = split_id(line);
        if rest.starts_with(' ') {
            check_edge(id, rest, &ids).map_err(at)?;
        } else {
            declare(&mut ids, id).map_err(at)?;
            let text = node_label(rest).ok_or_else(|| at("unknown node shape".into()))?;
            check_text(text).map_err(at)?;
        }
    }
    if depth != 0 {
        return Err(format!("{depth} subgraph(s) not closed"));
    }
    Ok(())
}

fn is_id(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !KEYWORDS.contains(&s.to_ascii_lowercase().as_str())
}

fn declare(ids: &mut HashSet<String>, id: &str) -> Result<(), String> {
    if !is_id(id) {
        return Err(format!("bad id `{id}`"));
    }
    if !ids.insert(id.to_string()) {
        return Err(format!("id `{id}` declared twice"));
    }
    Ok(())
}

/// The leading run of id characters, and the rest.
fn split_id(s: &str) -> (&str, &str) {
    let end = s
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(s.len());
    s.split_at(end)
}

/// The text of a leading `"…"`, and what follows it.
fn quoted(s: &str) -> Option<(&str, &str)> {
    let s = s.strip_prefix('"')?;
    let end = s.find('"')?;
    Some((&s[..end], &s[end + 1..]))
}

fn node_label(rest: &str) -> Option<&str> {
    if let Some(r) = rest.strip_prefix("@{ shape: st-rect, label: ") {
        let (text, after) = quoted(r)?;
        return (after == " }").then_some(text);
    }
    for (open, close) in SHAPES {
        if let Some(r) = rest.strip_prefix(open) {
            if let Some((text, after)) = quoted(r) {
                if after == *close {
                    return Some(text);
                }
            }
        }
    }
    None
}

fn check_edge(from: &str, rest: &str, ids: &HashSet<String>) -> Result<(), String> {
    if !ids.contains(from) {
        return Err(format!("edge from undeclared id `{from}`"));
    }
    let rest = rest.strip_prefix(' ').unwrap_or(rest);
    let rest = rest
        .strip_prefix("-.->")
        .or_else(|| rest.strip_prefix("-->"))
        .ok_or("unknown arrow")?;
    let target = match rest.strip_prefix('|') {
        Some(r) => {
            let (text, after) = quoted(r).ok_or("edge label must be quoted")?;
            check_text(text)?;
            after
                .strip_prefix("| ")
                .ok_or("edge label must end with `| `")?
        }
        None => rest
            .strip_prefix(' ')
            .ok_or("arrow must be followed by a space")?,
    };
    if !ids.contains(target) {
        return Err(format!("edge to undeclared id `{target}`"));
    }
    Ok(())
}

fn check_text(text: &str) -> Result<(), String> {
    if let Some(c) = text.chars().find(|c| {
        matches!(
            c,
            '"' | '[' | ']' | '{' | '}' | '|' | '<' | '>' | '`' | '\n'
        )
    }) {
        return Err(format!("unescaped `{c}` in text"));
    }
    let mut rest = text;
    while let Some(pos) = rest.find('#') {
        let after = &rest[pos + 1..];
        let end = after.find(';').ok_or("`#` without an entity code")?;
        let code = &after[..end];
        if code.is_empty() || !code.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(format!("bad entity code `#{code};`"));
        }
        rest = &after[end + 1..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::check;

    const HEAD: &str = "flowchart TD\n  classDef error fill:#fde2e2\n";

    #[test]
    fn accepts_the_subset() {
        let src = format!(
            "{HEAD}  a[\"a #quot;b#quot;\"]\n  subgraph s[\"box\"]\n    b{{{{\"b\"}}}}\n    class b error\n  end\n  a -->|\"go\"| b\n  b -.-> s\n"
        );
        check(&src).unwrap();
    }

    #[test]
    fn rejects_an_unescaped_quote() {
        let src = format!("{HEAD}  a[\"say \"hi\"\"]\n");
        assert!(check(&src).is_err());
    }

    #[test]
    fn rejects_a_raw_bracket_or_bare_hash() {
        assert!(check(&format!("{HEAD}  a[\"x [y]\"]\n")).is_err());
        assert!(check(&format!("{HEAD}  a[\"#1 step\"]\n")).is_err());
    }

    #[test]
    fn rejects_unbalanced_subgraphs() {
        assert!(check(&format!("{HEAD}  subgraph s[\"box\"]\n    a[\"a\"]\n")).is_err());
        assert!(check(&format!("{HEAD}  a[\"a\"]\n  end\n")).is_err());
    }

    #[test]
    fn rejects_an_edge_to_an_undeclared_id() {
        assert!(check(&format!("{HEAD}  a[\"a\"]\n  a --> b\n")).is_err());
    }

    #[test]
    fn rejects_a_keyword_or_repeated_id() {
        assert!(check(&format!("{HEAD}  end[\"a\"]\n")).is_err());
        assert!(check(&format!("{HEAD}  a[\"a\"]\n  a[\"b\"]\n")).is_err());
    }

    #[test]
    fn rejects_an_undeclared_class_and_a_missing_header() {
        assert!(check(&format!("{HEAD}  a[\"a\"]\n  class a nope\n")).is_err());
        assert!(check("graph LR\n  a[\"a\"]\n").is_err());
    }
}
