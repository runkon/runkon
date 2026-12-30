//! Checks of the OpenAPI schemas behind runkon's `utoipa` features (#505).
//!
//! - [`lint`] finds the shapes a generated client breaks on, each with the type and the field:
//!   a `oneOf` with a `null` branch, an unnamed object as a branch of a `oneOf`, a tagged
//!   `oneOf` without a `discriminator` (or whose `mapping` misses a value), an enum whose
//!   description doesn't say a client must accept a value it doesn't know, and a `$ref` to a
//!   schema that isn't there.
//! - [`assert_lists_every_type`] fails when a crate's description misses a type its sources
//!   give a schema, so a type added later is linted without being listed by hand.
//! - [`matches`] checks a JSON value against a schema, and [`assert_wire`] checks a value's
//!   JSON both ways and against its schema.

use std::collections::BTreeSet;
use std::path::Path;

use chrono::DateTime;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};

/// The components of `api`, by name.
fn components(api: &Value) -> &Map<String, Value> {
    static EMPTY: std::sync::OnceLock<Map<String, Value>> = std::sync::OnceLock::new();
    api["components"]["schemas"]
        .as_object()
        .unwrap_or_else(|| EMPTY.get_or_init(Map::new))
}

/// What is wrong with the schemas of `api` (a document with `components.schemas`), one line
/// each, led by the type and the field (`PoolStatus.sized_by`, `Holder.oneOf[1]`). Empty when
/// nothing is.
pub fn lint(api: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    for (name, schema) in components(api) {
        if is_enum(schema) && !says_unknown_values_are_accepted(schema) {
            problems.push(format!(
                "{name}: an enum whose description doesn't say that a client must accept a \
                 value it doesn't know"
            ));
        }
        walk(api, schema, name, &mut problems);
    }
    problems
}

/// Panics with every problem [`lint`] finds in `api`.
#[track_caller]
pub fn assert_lint_clean(api: &Value) {
    let problems = lint(api);
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// An enum: text values (`NoAdd`'s empty `enum` matches nothing, so it has no value to
/// accept), or a `oneOf`.
fn is_enum(schema: &Value) -> bool {
    let values = schema["enum"].as_array().is_some_and(|v| !v.is_empty());
    values || schema["oneOf"].is_array()
}

fn says_unknown_values_are_accepted(schema: &Value) -> bool {
    schema["description"]
        .as_str()
        .is_some_and(|d| d.contains("must accept") && d.contains("doesn't know"))
}

fn walk(api: &Value, schema: &Value, at: &str, problems: &mut Vec<String>) {
    let Some(fields) = schema.as_object() else {
        return;
    };
    if let Some(target) = fields.get("$ref").and_then(Value::as_str) {
        if target_of(api, target).is_none() {
            problems.push(format!("{at}: $ref {target} leads nowhere"));
        }
    }
    if let Some(branches) = fields.get("oneOf").and_then(Value::as_array) {
        one_of(api, schema, branches, at, problems);
        for (i, branch) in branches.iter().enumerate() {
            walk(api, branch, &format!("{at}.oneOf[{i}]"), problems);
        }
    }
    for keyword in ["anyOf", "allOf"] {
        for (i, part) in fields
            .get(keyword)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .enumerate()
        {
            walk(api, part, &format!("{at}.{keyword}[{i}]"), problems);
        }
    }
    if let Some(properties) = fields.get("properties").and_then(Value::as_object) {
        for (name, property) in properties {
            walk(api, property, &format!("{at}.{name}"), problems);
        }
    }
    if let Some(items) = fields.get("items") {
        walk(api, items, &format!("{at}[]"), problems);
    }
    if let Some(values) = fields.get("additionalProperties") {
        walk(api, values, &format!("{at}{{}}"), problems);
    }
}

fn one_of(api: &Value, schema: &Value, branches: &[Value], at: &str, problems: &mut Vec<String>) {
    for (i, branch) in branches.iter().enumerate() {
        if branch["type"] == "null" {
            problems.push(format!("{at}: a oneOf with a null branch (use anyOf)"));
        } else if branch.get("$ref").is_none() && is_object(branch) {
            problems.push(format!(
                "{at}.oneOf[{i}]: an unnamed object as a branch of a oneOf"
            ));
        }
    }
    let Some(tag) = common_tag(api, branches) else {
        return;
    };
    let discriminator = &schema["discriminator"];
    if discriminator["propertyName"] != tag.as_str() {
        problems.push(format!(
            "{at}: a oneOf tagged on `{tag}` without a discriminator on it"
        ));
        return;
    }
    let mapping = discriminator["mapping"].as_object();
    let mut seen = BTreeSet::new();
    for branch in branches {
        let target = branch["$ref"].as_str().unwrap_or_default();
        for value in tag_values(api, branch, &tag) {
            let mapped = mapping.and_then(|m| m.get(&value)).and_then(Value::as_str);
            if mapped != Some(target) {
                problems.push(format!(
                    "{at}: the discriminator's mapping doesn't take `{tag}: {value}` to {target}"
                ));
            }
        }
    }
    for target in mapping
        .into_iter()
        .flat_map(|m| m.values())
        .map(|v| v.as_str().unwrap_or_default())
    {
        if !seen.insert(target) {
            problems.push(format!("{at}: two values map to {target}"));
        }
    }
}

/// An object schema: one with properties, or an `allOf` of some.
fn is_object(schema: &Value) -> bool {
    schema["type"] == "object"
        || schema.get("properties").is_some()
        || schema.get("allOf").is_some()
}

/// The tag every branch has: a required property whose schema is one text value.
fn common_tag(api: &Value, branches: &[Value]) -> Option<String> {
    let all: Vec<Vec<(String, String)>> = branches.iter().map(|b| tags(api, b)).collect();
    let first = all.first()?;
    first
        .iter()
        .map(|(key, _)| key.clone())
        .find(|key| all.iter().all(|t| t.iter().any(|(k, _)| k == key)))
}

fn tag_values(api: &Value, branch: &Value, tag: &str) -> Vec<String> {
    tags(api, branch)
        .into_iter()
        .filter(|(key, _)| key == tag)
        .map(|(_, value)| value)
        .collect()
}

/// The required properties of `schema` with one text value, through its `$ref` and `allOf`.
fn tags(api: &Value, schema: &Value) -> Vec<(String, String)> {
    let mut found = Vec::new();
    if let Some(target) = schema["$ref"].as_str().and_then(|t| target_of(api, t)) {
        found.extend(tags(api, target));
    }
    for part in schema["allOf"].as_array().into_iter().flatten() {
        found.extend(tags(api, part));
    }
    let required = schema["required"].as_array();
    for (key, property) in schema["properties"].as_object().into_iter().flatten() {
        let is_required = required.is_some_and(|r| r.iter().any(|n| n == key.as_str()));
        if !is_required || property["type"] != "string" {
            continue;
        }
        if let Some([Value::String(value)]) = property["enum"].as_array().map(Vec::as_slice) {
            found.push((key.clone(), value.clone()));
        }
    }
    found
}

fn target_of<'a>(api: &'a Value, target: &str) -> Option<&'a Value> {
    let name = target.strip_prefix("#/components/schemas/")?;
    components(api).get(name)
}

/// The schema a `$ref` leads to. Panics when it leads nowhere.
#[track_caller]
pub fn resolve<'a>(api: &'a Value, target: &str) -> &'a Value {
    target_of(api, target).unwrap_or_else(|| panic!("{target} leads nowhere"))
}

/// The component `name` of `api`. Panics when there is none.
#[track_caller]
pub fn schema<'a>(api: &'a Value, name: &str) -> &'a Value {
    components(api)
        .get(name)
        .unwrap_or_else(|| panic!("no schema {name}"))
}

/// Every `$ref` in `json`, pushed on `found`.
pub fn refs<'a>(json: &'a Value, found: &mut Vec<&'a str>) {
    match json {
        Value::Object(fields) => {
            for (name, value) in fields {
                match value.as_str() {
                    Some(target) if name == "$ref" => found.push(target),
                    _ => refs(value, found),
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| refs(item, found)),
        _ => {}
    }
}

/// Checks that `value` matches `schema`. Panics with what doesn't.
#[track_caller]
pub fn check(api: &Value, schema: &Value, value: &Value, at: &str) {
    if let Err(problem) = matches(api, schema, value, at) {
        panic!("{problem}");
    }
}

/// `value`'s JSON is `wire`, `wire` reads back to the same JSON, and it matches the schema
/// `name` of `api`: the JSON of a type is what it was, and what its schema says.
#[track_caller]
pub fn assert_wire<T: Serialize + DeserializeOwned>(
    api: &Value,
    name: &str,
    value: &T,
    wire: Value,
) {
    let written = serde_json::to_value(value).expect("the value serializes");
    assert_eq!(written, wire, "{name}: the JSON changed");
    let read: T = serde_json::from_value(wire.clone())
        .unwrap_or_else(|e| panic!("{name}: {wire} doesn't read: {e}"));
    let again = serde_json::to_value(&read).expect("the value serializes");
    assert_eq!(again, wire, "{name}: the JSON doesn't read back the same");
    let reference = serde_json::json!({ "$ref": format!("#/components/schemas/{name}") });
    check(api, &reference, &wire, name);
}

/// Whether `value` matches `schema`, or why not. It knows what utoipa writes for runkon's
/// types and panics on anything else, so a new keyword can't go unchecked.
pub fn matches(api: &Value, schema: &Value, value: &Value, at: &str) -> Result<(), String> {
    let wrong = |why: String| Err(format!("{at}: {why}: {value}"));
    let known = schema.as_object().expect("a schema is an object");
    for (keyword, rule) in known {
        match keyword.as_str() {
            "title" | "description" | "example" | "examples" | "default" | "deprecated"
            | "readOnly" | "writeOnly" => {}
            "$ref" => matches(api, resolve(api, rule.as_str().unwrap()), value, at)?,
            "type" => {
                let types = match rule {
                    Value::Array(types) => types.clone(),
                    one => vec![one.clone()],
                };
                if !types.iter().any(|name| is_a(value, name.as_str().unwrap())) {
                    return wrong(format!("not of type {rule}"));
                }
            }
            "enum" => {
                if !rule.as_array().unwrap().contains(value) {
                    return wrong(format!("not one of {rule}"));
                }
            }
            "minimum" => {
                if value.as_f64().is_some_and(|n| n < rule.as_f64().unwrap()) {
                    return wrong(format!("under {rule}"));
                }
            }
            "maximum" => {
                if value.as_f64().is_some_and(|n| n > rule.as_f64().unwrap()) {
                    return wrong(format!("over {rule}"));
                }
            }
            "format" => match (rule.as_str().unwrap(), value.as_str()) {
                ("date-time", Some(text)) => {
                    if DateTime::parse_from_rfc3339(text).is_err() {
                        return wrong("not a date-time".to_string());
                    }
                }
                (
                    "date-time" | "int8" | "int16" | "int32" | "int64" | "uint8" | "uint16"
                    | "uint32" | "uint64" | "float" | "double",
                    _,
                ) => {}
                (other, _) => panic!("{at}: unknown format {other}"),
            },
            "oneOf" => {
                let all = rule.as_array().unwrap().iter();
                let hits = all.filter(|one| matches(api, one, value, at).is_ok());
                let hits = hits.count();
                if hits != 1 {
                    return wrong(format!("matches {hits} of {rule}"));
                }
            }
            "anyOf" => {
                let mut all = rule.as_array().unwrap().iter();
                if !all.any(|one| matches(api, one, value, at).is_ok()) {
                    return wrong(format!("matches none of {rule}"));
                }
            }
            "discriminator" => {
                // The `oneOf` beside it checks the value; this checks the mapping picks the
                // branch the value matches.
                let property = rule["propertyName"].as_str().unwrap();
                if let Some(tag) = value.get(property).and_then(Value::as_str) {
                    match rule["mapping"][tag].as_str() {
                        Some(target) => matches(api, resolve(api, target), value, at)?,
                        None => return wrong(format!("{property} {tag} isn't mapped")),
                    }
                }
            }
            "allOf" => {
                // Each part describes some of the fields, so a part sees only its own, and
                // between them they must describe every one.
                let parts = rule.as_array().unwrap();
                let own: Vec<BTreeSet<&str>> = parts
                    .iter()
                    .map(|part| described_fields(api, part))
                    .collect();
                for (name, _) in value.as_object().into_iter().flatten() {
                    if !own.iter().any(|names| names.contains(name.as_str())) {
                        return wrong(format!("{name} isn't described"));
                    }
                }
                for (part, names) in parts.iter().zip(&own) {
                    let mut seen = value.clone();
                    if let Some(fields) = seen.as_object_mut() {
                        fields.retain(|name, _| names.contains(name.as_str()));
                    }
                    matches(api, part, &seen, at)?;
                }
            }
            "items" => {
                for (index, item) in value.as_array().into_iter().flatten().enumerate() {
                    matches(api, rule, item, &format!("{at}[{index}]"))?;
                }
            }
            "required" => {
                for name in rule.as_array().unwrap() {
                    let name = name.as_str().unwrap();
                    if value.is_object() && value.get(name).is_none() {
                        return wrong(format!("no {name}"));
                    }
                }
            }
            "properties" => {
                let described = rule.as_object().unwrap();
                let open = known.contains_key("additionalProperties");
                for (name, field) in value.as_object().into_iter().flatten() {
                    // Stricter than JSON schema: a field that isn't described is a mistake.
                    match described.get(name) {
                        Some(schema) => matches(api, schema, field, &format!("{at}.{name}"))?,
                        None if open => {}
                        None => return wrong(format!("{name} isn't described")),
                    }
                }
            }
            "additionalProperties" => {
                let described = known.get("properties").and_then(Value::as_object);
                for (name, field) in value.as_object().into_iter().flatten() {
                    if described.is_some_and(|d| d.contains_key(name)) {
                        continue;
                    }
                    match rule {
                        Value::Bool(true) => {}
                        Value::Bool(false) => return wrong(format!("{name} isn't described")),
                        schema => matches(api, schema, field, &format!("{at}.{name}"))?,
                    }
                }
            }
            "propertyNames" => {
                for name in value.as_object().into_iter().flat_map(|o| o.keys()) {
                    matches(
                        api,
                        rule,
                        &Value::String(name.clone()),
                        &format!("{at}.{name}"),
                    )?;
                }
            }
            other => panic!("{at}: the checker doesn't know the keyword {other}: {schema}"),
        }
    }
    Ok(())
}

/// The names of the fields `schema` describes, through its `$ref`, `allOf`, `oneOf` and
/// `anyOf`.
fn described_fields<'a>(api: &'a Value, schema: &'a Value) -> BTreeSet<&'a str> {
    let mut names = BTreeSet::new();
    if let Some(target) = schema["$ref"].as_str() {
        names.extend(described_fields(api, resolve(api, target)));
    }
    for keyword in ["allOf", "oneOf", "anyOf"] {
        for part in schema[keyword].as_array().into_iter().flatten() {
            names.extend(described_fields(api, part));
        }
    }
    if let Some(properties) = schema["properties"].as_object() {
        names.extend(properties.keys().map(String::as_str));
    }
    names
}

fn is_a(value: &Value, name: &str) -> bool {
    match name {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        other => panic!("unknown type {other}"),
    }
}

/// The schema names that the Rust sources under `src_dir` give a type: the types after a
/// `derive(... ToSchema ...)` (or their `schema(as = ...)` name), the types inside a
/// `__schema_twin!`, and the types of an `impl ... ToSchema for`. A plain scan of the text:
/// comments, test modules (`#[cfg(test)] mod ...` to its closing `}` at the line start) and
/// names made inside a macro (`$name`, `__Twin`) are skipped.
pub fn schema_types(src_dir: &Path) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let mut files = Vec::new();
    rust_files(src_dir, &mut files);
    for file in files {
        let text =
            std::fs::read_to_string(&file).unwrap_or_else(|e| panic!("{}: {e}", file.display()));
        scan(&text, &mut names);
    }
    names
}

fn rust_files(dir: &Path, found: &mut Vec<std::path::PathBuf>) {
    let entries = std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
    for entry in entries {
        let path = entry.expect("a directory entry").path();
        if path.is_dir() {
            rust_files(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}

/// What the next item line names, once a schema is known to follow.
enum Pending {
    None,
    /// After a derive or `__schema_twin!`, with a `schema(as = ...)` name if one was seen.
    Item(Option<String>),
}

fn scan(text: &str, names: &mut BTreeSet<String>) {
    let lines: Vec<&str> = text.lines().collect();
    let mut pending = Pending::None;
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i].trim();
        i += 1;
        if line.starts_with("//") {
            continue;
        }
        if line == "#[cfg(test)]" && lines.get(i).is_some_and(|l| is_mod(l.trim())) {
            // Skip the test module: to the `}` that closes it at the start of a line.
            let indent = lines[i].len() - lines[i].trim_start().len();
            i += 1;
            while i < lines.len() {
                let l = lines[i];
                i += 1;
                if l.trim() == "}" && l.len() - l.trim_start().len() == indent {
                    break;
                }
            }
            continue;
        }
        if line.contains("derive(") && line.contains("ToSchema") {
            pending = Pending::Item(None);
            continue;
        }
        if line.contains("__schema_twin! {") {
            pending = Pending::Item(None);
            continue;
        }
        if let Some(rest) = line.split_once("schema(as = ").map(|(_, r)| r) {
            if let Pending::Item(name) = &mut pending {
                let path: String = rest
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == ':')
                    .collect();
                let last = path.rsplit("::").next().unwrap_or_default().to_string();
                *name = Some(last);
            }
            continue;
        }
        if line.starts_with("impl") && line.contains("ToSchema for ") {
            if let Some(name) = ident_after(line, "ToSchema for ") {
                keep(name, names);
            }
            continue;
        }
        if let Pending::Item(renamed) = &pending {
            if let Some(name) = item_name(line) {
                keep(renamed.clone().unwrap_or(name), names);
                pending = Pending::None;
            }
        }
    }
}

fn is_mod(line: &str) -> bool {
    let line = line.strip_prefix("pub ").unwrap_or(line);
    line.starts_with("mod ") && line.ends_with('{')
}

fn keep(name: String, names: &mut BTreeSet<String>) {
    if !name.is_empty() && !name.starts_with('$') && !name.starts_with("__") {
        names.insert(name);
    }
}

/// The last segment of the path after `marker` in `line`.
fn ident_after(line: &str, marker: &str) -> Option<String> {
    let rest = line.split_once(marker)?.1;
    let path: String = rest
        .chars()
        .take_while(|c| c.is_alphanumeric() || matches!(c, '_' | '$' | ':'))
        .collect();
    path.rsplit("::").next().map(str::to_string)
}

/// The name of the struct or enum `line` declares.
fn item_name(line: &str) -> Option<String> {
    let mut rest = line;
    if let Some(r) = rest.strip_prefix("pub") {
        rest = r.trim_start();
        if rest.starts_with('(') {
            rest = rest.split_once(')')?.1.trim_start();
        }
    }
    let rest = rest
        .strip_prefix("struct ")
        .or_else(|| rest.strip_prefix("enum "))?;
    let name: String = rest
        .trim_start()
        .chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '$')
        .collect();
    Some(name)
}

/// Panics unless every type that [`schema_types`] finds under `src_dir` is a component of
/// `api`, by its name or, for a generic type, as `Name_...`.
#[track_caller]
pub fn assert_lists_every_type(api: &Value, src_dir: &Path) {
    let components = components(api);
    let missing: Vec<String> = schema_types(src_dir)
        .into_iter()
        .filter(|name| {
            let generic = format!("{name}_");
            !components.contains_key(name) && !components.keys().any(|k| k.starts_with(&generic))
        })
        .collect();
    assert!(
        missing.is_empty(),
        "the description misses these types with a schema in {}: {missing:?}",
        src_dir.display()
    );
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn api(schemas: Value) -> Value {
        json!({ "components": { "schemas": schemas } })
    }

    const ACCEPTS: &str = "A client must accept a value it doesn't know.";

    #[test]
    fn a_one_of_with_a_null_branch_names_the_type_and_the_field() {
        let problems = lint(&api(json!({
            "Pool": { "type": "object", "properties": { "sized_by": {
                "oneOf": [{ "type": "null" }, { "$ref": "#/components/schemas/Key" }]
            } } },
            "Key": { "type": "string" },
        })));
        assert_eq!(
            problems,
            ["Pool.sized_by: a oneOf with a null branch (use anyOf)"]
        );
    }

    #[test]
    fn an_unnamed_object_in_a_one_of_is_named_with_its_branch() {
        let problems = lint(&api(json!({
            "Place": { "description": ACCEPTS, "oneOf": [
                { "type": "string", "enum": ["first"] },
                { "type": "object", "required": ["before"], "properties": {
                    "before": { "type": "string" } } },
            ] },
        })));
        assert_eq!(
            problems,
            ["Place.oneOf[1]: an unnamed object as a branch of a oneOf"]
        );
    }

    fn holder(discriminator: Value) -> Value {
        let variant = |kind: &str| {
            json!({ "type": "object", "required": ["kind"], "properties": {
                "kind": { "type": "string", "enum": [kind] } } })
        };
        let mut holder = json!({ "description": ACCEPTS, "oneOf": [
            { "$ref": "#/components/schemas/HolderRun" },
            { "$ref": "#/components/schemas/HolderProcess" },
        ] });
        if !discriminator.is_null() {
            holder["discriminator"] = discriminator;
        }
        api(json!({
            "Holder": holder,
            "HolderRun": variant("run"),
            "HolderProcess": variant("process"),
        }))
    }

    #[test]
    fn a_tagged_one_of_needs_a_discriminator_that_maps_every_value() {
        assert_eq!(
            lint(&holder(Value::Null)),
            ["Holder: a oneOf tagged on `kind` without a discriminator on it"]
        );
        let partial = json!({ "propertyName": "kind", "mapping": {
            "run": "#/components/schemas/HolderRun" } });
        assert_eq!(
            lint(&holder(partial)),
            [
                "Holder: the discriminator's mapping doesn't take `kind: process` to \
              #/components/schemas/HolderProcess"
            ]
        );
        let whole = json!({ "propertyName": "kind", "mapping": {
            "run": "#/components/schemas/HolderRun",
            "process": "#/components/schemas/HolderProcess" } });
        assert!(lint(&holder(whole)).is_empty());
    }

    #[test]
    fn an_enum_says_a_client_must_accept_a_value_it_doesnt_know() {
        let problems = lint(&api(json!({
            "Status": { "type": "string", "enum": ["a", "b"], "description": "A status." },
            "Fine": { "type": "string", "enum": ["a"], "description": ACCEPTS },
            "Never": { "enum": [] },
        })));
        assert_eq!(
            problems,
            [
                "Status: an enum whose description doesn't say that a client must accept a \
              value it doesn't know"
            ]
        );
    }

    #[test]
    fn a_ref_that_leads_nowhere_is_named() {
        let problems = lint(&api(json!({
            "Item": { "type": "object", "properties": { "id": {
                "$ref": "#/components/schemas/Missing" } } },
        })));
        assert_eq!(
            problems,
            ["Item.id: $ref #/components/schemas/Missing leads nowhere"]
        );
    }

    #[test]
    fn any_of_with_null_matches_both() {
        let api = api(json!({ "Key": { "type": "string" } }));
        let schema =
            json!({ "anyOf": [{ "$ref": "#/components/schemas/Key" }, { "type": "null" }] });
        assert!(matches(&api, &schema, &json!("a"), "x").is_ok());
        assert!(matches(&api, &schema, &Value::Null, "x").is_ok());
        assert!(matches(&api, &schema, &json!(1), "x").is_err());
    }

    #[test]
    fn the_scan_finds_derived_twinned_and_hand_written_schemas() {
        let mut names = BTreeSet::new();
        scan(
            r#"
#[derive(Debug, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
/// A thing.
pub struct Derived {
}
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "utoipa", schema(as = Renamed))]
pub(crate) enum Original {}
crate::__schema_twin! {
    omitted("x");
    /// Twinned.
    pub enum Twinned {
    }
}
impl<D: ToSchema> utoipa::ToSchema for HandWritten<D> {}
// impl ToSchema for Commented {}
            impl<D: ToSchema> ToSchema for $name<D> {}
#[cfg(test)]
mod tests {
    #[derive(ToSchema)]
    struct InATest;
}
"#,
            &mut names,
        );
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(names, ["Derived", "HandWritten", "Renamed", "Twinned"]);
    }

    #[test]
    fn refs_finds_every_ref_however_deep() {
        let json = serde_json::json!({
            "a": {"$ref": "#/x"},
            "b": [{"anyOf": [{"$ref": "#/y"}, {"type": "null"}]}],
            "$ref": "#/z"
        });
        let mut found = Vec::new();
        refs(&json, &mut found);
        found.sort_unstable();
        assert_eq!(found, ["#/x", "#/y", "#/z"]);
    }
}
