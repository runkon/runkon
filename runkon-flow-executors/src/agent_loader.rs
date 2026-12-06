use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use runkon_flow::constants::FLOW_OUTPUT_INSTRUCTION;
use runkon_flow::lookup::{FallbackRoots, PipelineLayers};
use runkon_flow::output_schema::{ArrayItems, FieldDef, FieldType, OutputSchema};
use runkon_runtimes::{AgentDef, AgentRole};
use serde::Deserialize;

// ---------------------------------------------------------------------------
// Frontmatter parsing
// ---------------------------------------------------------------------------

/// Split a file's content into `(frontmatter_yaml, body)`.
///
/// Returns `None` if the content doesn't start with `---` or has no closing `---`.
fn parse_frontmatter(content: &str) -> Option<(&str, &str)> {
    let trimmed = content.trim_start();
    if !trimmed.starts_with("---") {
        return None;
    }
    let after_open = &trimmed[3..];
    let after_open = after_open.strip_prefix('\n').unwrap_or(after_open);
    let close_pos = after_open.find("\n---")?;
    let yaml = &after_open[..close_pos];
    let rest = &after_open[close_pos + 4..]; // skip "\n---"
    let body = rest.strip_prefix('\n').unwrap_or(rest);
    Some((yaml, body))
}

#[derive(Debug, Clone, Deserialize)]
struct AgentFrontmatter {
    #[serde(default = "default_role")]
    role: String,
    #[serde(default)]
    can_commit: bool,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    runtime: Option<String>,
}

fn default_role() -> String {
    "reviewer".to_string()
}

/// Parse an agent file. `path` is the configured path (used for the agent name and error
/// text); `read_from` is the validated canonical path the content is read from.
fn parse_agent_file(
    path: &Path,
    read_from: &Path,
    default_runtime: Option<&str>,
) -> Result<AgentDef, String> {
    let content = fs::read_to_string(read_from)
        .map_err(|e| format!("Failed to read agent file {}: {e}", path.display()))?;

    let file_stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("unknown")
        .to_string();

    let (frontmatter, body) = match parse_frontmatter(&content) {
        Some(pair) => pair,
        None => {
            return Ok(AgentDef {
                name: file_stem,
                role: AgentRole::Reviewer,
                can_commit: false,
                model: None,
                runtime: default_runtime.unwrap_or("claude").to_string(),
                prompt: content.trim().to_string(),
            });
        }
    };

    let fm: AgentFrontmatter = serde_yml::from_str(frontmatter)
        .map_err(|e| format!("Invalid YAML frontmatter in {}: {e}", path.display()))?;

    let role: AgentRole = fm
        .role
        .parse()
        .map_err(|e: String| format!("In {}: {e}", path.display()))?;

    if fm.can_commit && role != AgentRole::Actor {
        return Err(format!(
            "In {}: can_commit requires role: actor",
            path.display()
        ));
    }

    let runtime = fm
        .runtime
        .as_deref()
        .or(default_runtime)
        .unwrap_or("claude")
        .to_string();

    Ok(AgentDef {
        name: file_stem,
        role,
        can_commit: fm.can_commit,
        model: fm.model,
        runtime,
        prompt: body.trim().to_string(),
    })
}

// ---------------------------------------------------------------------------
// Config directory
// ---------------------------------------------------------------------------

/// Default root directory name for agent and prompt lookup.
pub const DEFAULT_CONFIG_DIR: &str = ".runkon";

/// Validated, relative root directory name under which agents and prompts are searched:
/// `<root>/agents`, `<root>/prompts` and `<root>/workflows/<workflow>/{agents,prompts}`.
///
/// The base directories (worktree, repo) are passed separately to the loaders. Use
/// `ConfigDir::default()` for [`DEFAULT_CONFIG_DIR`], or `ConfigDir::new(..)`
/// with the host's own directory name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigDir(PathBuf);

impl ConfigDir {
    /// Validate and wrap a root directory name.
    ///
    /// Rejects empty values, values containing NUL, and any path with a component other
    /// than a plain name (absolute paths, `.` and `..`).
    pub fn new(dir: impl AsRef<Path>) -> Result<Self, String> {
        let path = dir.as_ref();
        let valid = !path.as_os_str().is_empty()
            && !path.to_string_lossy().contains('\0')
            && path
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_)));
        if !valid {
            return Err(format!(
                "invalid agent config dir {:?}: must be a non-empty relative path with no '.', '..' or root components",
                path.to_string_lossy()
            ));
        }
        Ok(Self(path.to_path_buf()))
    }

    /// The validated relative root path.
    pub fn as_path(&self) -> &Path {
        &self.0
    }
}

impl Default for ConfigDir {
    fn default() -> Self {
        Self(PathBuf::from(DEFAULT_CONFIG_DIR))
    }
}

impl std::fmt::Display for ConfigDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

// ---------------------------------------------------------------------------
// Path safety helpers
// ---------------------------------------------------------------------------

fn validate_path_within_base(path: &Path, base: &str, kind: &str) -> Result<PathBuf, String> {
    let canonical = path.canonicalize().map_err(|e| {
        format!(
            "{kind} file '{}' could not be resolved: {e}",
            path.display()
        )
    })?;
    let canonical_base = PathBuf::from(base)
        .canonicalize()
        .map_err(|e| format!("Failed to canonicalize base '{base}': {e}"))?;
    if !canonical.starts_with(&canonical_base) {
        return Err(format!(
            "{kind} path '{}' escapes the base directory — path traversal is not allowed",
            path.display()
        ));
    }
    Ok(canonical)
}

fn workflow_subdir(config_dir: &ConfigDir, workflow: &str, kind: &str) -> PathBuf {
    config_dir
        .as_path()
        .join("workflows")
        .join(workflow)
        .join(kind)
}

// ---------------------------------------------------------------------------
// Agent loading
// ---------------------------------------------------------------------------

/// Load an agent definition by name from the standard search order.
///
/// Resolution order (first match wins). Each tier is tried in `working_dir`, then
/// `repo_path`; then the same tiers in each of `fallback_roots`, in order; then the
/// plugin directories:
/// 1. `<config_dir>/workflows/<workflow_name>/agents/<name>.md` — workflow-local override
/// 2. `<config_dir>/agents/<name>.md` — shared agents
/// 3. `.claude/agents/<name>.md` — Claude Code agents fallback
/// 4. `<plugin_dir>/agents/<name>.md` — extra plugin directories (lowest priority)
///
/// A hit in a fallback root must stay inside that root, symlinks included.
#[allow(clippy::too_many_arguments)]
pub fn load_agent(
    working_dir: &str,
    repo_path: &str,
    name: &str,
    workflow_name: Option<&str>,
    config_dir: &ConfigDir,
    fallback_roots: &FallbackRoots,
    plugin_dirs: &[String],
    default_runtime: Option<&str>,
) -> Result<AgentDef, String> {
    match locate_agent(
        working_dir,
        repo_path,
        name,
        workflow_name,
        config_dir,
        fallback_roots,
        plugin_dirs,
    )? {
        AgentLookup::Found { path, canonical } => {
            parse_agent_file(&path, &canonical, default_runtime)
        }
        AgentLookup::NotFound { searched } => {
            Err(format!("Agent '{name}' not found. {searched}"))
        }
    }
}

/// Check whether an agent definition exists, without reading or parsing it.
///
/// Searches exactly the way [`load_agent`] does, in the same order and with the same
/// root-escape checks. `Ok(Some(path))` is the canonical path of the file `load_agent`
/// would read, `Ok(None)` means no file exists in any search root, and `Err` is an
/// invalid name or a hit that escapes its root. Use it for `optional = true` calls: only
/// `Ok(None)` means "missing".
pub fn find_agent(
    working_dir: &str,
    repo_path: &str,
    name: &str,
    workflow_name: Option<&str>,
    config_dir: &ConfigDir,
    fallback_roots: &FallbackRoots,
    plugin_dirs: &[String],
) -> Result<Option<PathBuf>, String> {
    Ok(
        match locate_agent(
            working_dir,
            repo_path,
            name,
            workflow_name,
            config_dir,
            fallback_roots,
            plugin_dirs,
        )? {
            AgentLookup::Found { canonical, .. } => Some(canonical),
            AgentLookup::NotFound { .. } => None,
        },
    )
}

enum AgentLookup {
    Found {
        /// The configured path (used for the agent name and error text).
        path: PathBuf,
        /// The validated canonical path to read from.
        canonical: PathBuf,
    },
    NotFound {
        /// The "Searched ..." listing for the not-found error.
        searched: String,
    },
}

fn locate_agent(
    working_dir: &str,
    repo_path: &str,
    name: &str,
    workflow_name: Option<&str>,
    config_dir: &ConfigDir,
    fallback_roots: &FallbackRoots,
    plugin_dirs: &[String],
) -> Result<AgentLookup, String> {
    validate_name_segment(name, "Agent")?;
    if let Some(wf) = workflow_name {
        validate_name_segment(wf, "Workflow")?;
    }

    let filename = format!("{name}.md");
    let bases = [working_dir, repo_path];

    // Tiers in priority order (each tried in the worktree, then the repo). The
    // not-found listing is derived from this same list, so it cannot drift.
    let mut tiers: Vec<PathBuf> = Vec::new();
    if let Some(wf_name) = workflow_name {
        tiers.push(workflow_subdir(config_dir, wf_name, "agents"));
    }
    tiers.push(config_dir.as_path().join("agents"));
    tiers.push(PathBuf::from(".claude/agents"));

    let layers = PipelineLayers::new(Path::new(working_dir), Path::new(repo_path), fallback_roots);
    if let Some(hit) = layers.find_first(&tiers, &filename, "Agent")? {
        tracing::debug!("agent '{name}' resolved from {:?}", hit.origin);
        return Ok(AgentLookup::Found {
            path: hit.path,
            canonical: hit.canonical,
        });
    }

    // 4. Extra plugin directories (lowest priority)
    for dir in plugin_dirs {
        let path = Path::new(dir).join("agents").join(&filename);
        if path.is_file() {
            let canonical = validate_path_within_base(&path, dir, "Agent")?;
            return Ok(AgentLookup::Found { path, canonical });
        }
    }

    let plugin_paths: Vec<PathBuf> = plugin_dirs
        .iter()
        .map(|dir| Path::new(dir).join("agents").join(&filename))
        .collect();
    Ok(AgentLookup::NotFound {
        searched: searched_listing(&bases, &tiers, fallback_roots, &filename, &plugin_paths),
    })
}

/// Render the "Searched ..." part of a not-found error from the paths actually tried.
///
/// `subdirs` are relative to each base (worktree, then repo) and to each fallback root;
/// `extra` are complete paths (plugin directories).
fn searched_listing(
    bases: &[&str],
    subdirs: &[PathBuf],
    fallback_roots: &FallbackRoots,
    filename: &str,
    extra: &[PathBuf],
) -> String {
    let mut base_list = vec![bases[0]];
    for b in &bases[1..] {
        if !base_list.contains(b) {
            base_list.push(b);
        }
    }
    let mut out = format!("Searched (under {}):", base_list.join(", then "));
    for subdir in subdirs {
        out.push_str(&format!("\n  {}", subdir.join(filename).display()));
    }
    for root in fallback_roots.iter() {
        out.push_str(&format!("\nThen under fallback root {}:", root.display()));
        for subdir in subdirs {
            out.push_str(&format!("\n  {}", subdir.join(filename).display()));
        }
    }
    for path in extra {
        out.push_str(&format!("\n  {}", path.display()));
    }
    out
}

// ---------------------------------------------------------------------------
// Snippet loading
// ---------------------------------------------------------------------------

fn validate_name_segment(name: &str, kind: &str) -> Result<(), String> {
    if name.contains("..") || name.contains('/') || name.contains('\\') || name.contains('\0') {
        return Err(format!(
            "{kind} name '{name}' contains invalid characters (path separators or '..' are not allowed)"
        ));
    }
    Ok(())
}

fn load_snippet_by_name(
    working_dir: &str,
    repo_path: &str,
    name: &str,
    workflow_name: Option<&str>,
    config_dir: &ConfigDir,
    fallback_roots: &FallbackRoots,
) -> Result<String, String> {
    validate_name_segment(name, "Snippet")?;
    if let Some(wf) = workflow_name {
        validate_name_segment(wf, "Workflow")?;
    }

    let filename = format!("{name}.md");
    let bases = [working_dir, repo_path];

    let mut tiers: Vec<PathBuf> = Vec::new();
    if let Some(wf_name) = workflow_name {
        tiers.push(workflow_subdir(config_dir, wf_name, "prompts"));
    }
    tiers.push(config_dir.as_path().join("prompts"));

    let layers = PipelineLayers::new(Path::new(working_dir), Path::new(repo_path), fallback_roots);
    if let Some(hit) = layers.find_first(&tiers, &filename, "Prompt snippet")? {
        tracing::debug!("snippet '{name}' resolved from {:?}", hit.origin);
        return fs::read_to_string(&hit.canonical)
            .map(|s| s.trim().to_string())
            .map_err(|e| format!("Failed to read snippet {}: {e}", hit.path.display()));
    }

    Err(format!(
        "Prompt snippet '{name}' not found. {}",
        searched_listing(&bases, &tiers, fallback_roots, &filename, &[])
    ))
}

fn load_snippet_by_path(
    repo_path: &str,
    rel_path: &str,
    fallback_roots: &FallbackRoots,
) -> Result<String, String> {
    let repo = Path::new(repo_path);
    let layers = PipelineLayers::new(repo, repo, fallback_roots);
    let hit = layers
        .resolve_relative(rel_path, "Prompt snippet")?
        .ok_or_else(|| format!("Prompt snippet file not found: '{rel_path}'"))?;
    tracing::debug!("snippet path '{rel_path}' resolved from {:?}", hit.origin);
    fs::read_to_string(&hit.canonical)
        .map(|s| s.trim().to_string())
        .map_err(|e| {
            format!(
                "Failed to read snippet file {}: {e}",
                hit.canonical.display()
            )
        })
}

/// Load and concatenate multiple prompt snippets into a single string.
///
/// Snippet refs containing `/` or `\` are treated as explicit paths relative to
/// `repo_path`, then to each of `fallback_roots`; all others are resolved by name via the
/// standard search order under `config_dir` (`<config_dir>/workflows/<workflow_name>/prompts`,
/// then `<config_dir>/prompts`; worktree before repo, then each fallback root).
pub fn load_and_concat_snippets(
    working_dir: &str,
    repo_path: &str,
    refs: &[String],
    workflow_name: Option<&str>,
    config_dir: &ConfigDir,
    fallback_roots: &FallbackRoots,
) -> Result<String, String> {
    if refs.is_empty() {
        return Ok(String::new());
    }

    let mut parts = Vec::with_capacity(refs.len());
    for name in refs {
        let content = if name.contains('/') || name.contains('\\') {
            load_snippet_by_path(repo_path, name, fallback_roots)?
        } else {
            load_snippet_by_name(
                working_dir,
                repo_path,
                name,
                workflow_name,
                config_dir,
                fallback_roots,
            )?
        };
        parts.push(content);
    }
    Ok(parts.join("\n\n"))
}

// ---------------------------------------------------------------------------
// Prompt generation
// ---------------------------------------------------------------------------

fn substitute_variables(template: &str, vars: &HashMap<&str, &str>) -> String {
    runkon_flow::prompt_builder::substitute_with(
        template,
        |k| vars.get(k).copied(),
        |v, out| out.push_str(v),
        runkon_flow::prompt_builder::Unresolved::Strip,
    )
}

/// Generate schema-specific output instructions to append to an agent prompt.
pub fn generate_prompt_instructions(schema: &OutputSchema) -> String {
    let mut out = String::new();
    out.push_str(
        "When you have finished your work, output the following block exactly as the\n\
         last thing in your response. Do not include this block in code examples or\n\
         anywhere else — only as the final output.\n\n\
         <<<FLOW_OUTPUT>>>\n",
    );

    let json_example = generate_json_example(&schema.fields, 0);
    out.push_str(&json_example);
    out.push_str("\n<<<END_FLOW_OUTPUT>>>\n");

    let hints = generate_field_hints(&schema.fields, "");
    if !hints.is_empty() {
        out.push('\n');
        out.push_str(&hints);
    }

    out
}

fn generate_json_example(fields: &[FieldDef], indent: usize) -> String {
    let pad = "  ".repeat(indent);
    let inner_pad = "  ".repeat(indent + 1);
    let mut lines = Vec::new();

    lines.push(format!("{pad}{{"));
    for (i, field) in fields.iter().enumerate() {
        let comma = if i + 1 < fields.len() { "," } else { "" };
        let value = generate_field_example_value(field, indent + 1);
        lines.push(format!("{inner_pad}\"{}\": {value}{comma}", field.name));
    }
    lines.push(format!("{pad}}}"));

    lines.join("\n")
}

fn generate_field_example_value(field: &FieldDef, indent: usize) -> String {
    let inner_pad = "  ".repeat(indent + 1);
    match &field.field_type {
        FieldType::String => {
            if let Some(ref desc) = field.desc {
                format!("\"{}\"", desc)
            } else {
                "\"...\"".to_string()
            }
        }
        FieldType::Number => "0".to_string(),
        FieldType::Boolean => "true".to_string(),
        FieldType::Enum(variants) => {
            let joined = variants.join("|");
            format!("\"{joined}\"")
        }
        FieldType::Array {
            items: ArrayItems::Scalar(ft),
        } => {
            let example = match ft.as_ref() {
                FieldType::String => "\"...\", \"...\"",
                FieldType::Number => "0, 0",
                FieldType::Boolean => "true, false",
                FieldType::Enum(variants) => {
                    let joined = variants.join("|");
                    return format!("[\"{joined}\"]");
                }
                _ => return "[]".to_string(),
            };
            format!("[{example}]")
        }
        FieldType::Array {
            items: ArrayItems::Object(fields),
        } if fields.is_empty() => "[]".to_string(),
        FieldType::Array {
            items: ArrayItems::Object(fields),
        } => {
            let item_json = generate_json_example(fields, indent + 1);
            format!("[\n{item_json}\n{inner_pad}]")
        }
        FieldType::Array {
            items: ArrayItems::Untyped,
        } => "[]".to_string(),
        FieldType::Object { fields } if fields.is_empty() => "{}".to_string(),
        FieldType::Object { fields } => generate_json_example(fields, indent),
    }
}

fn generate_field_hints(fields: &[FieldDef], prefix: &str) -> String {
    let mut hints = Vec::new();
    for field in fields {
        let full_name = if prefix.is_empty() {
            field.name.clone()
        } else {
            format!("{prefix}.{}", field.name)
        };

        let optional_tag = if !field.required { " (optional)" } else { "" };

        let push_examples = |hints: &mut Vec<String>, field: &FieldDef| {
            if let Some(ref examples) = field.examples {
                let examples_str = examples
                    .iter()
                    .map(|e| format!("\"{e}\""))
                    .collect::<Vec<_>>()
                    .join(", ");
                hints.push(format!("  examples: [{examples_str}]"));
            }
        };

        match &field.field_type {
            FieldType::Array {
                items: ArrayItems::Scalar(ft),
            } => {
                let type_label = match ft.as_ref() {
                    FieldType::String => "string".to_owned(),
                    FieldType::Number => "number".to_owned(),
                    FieldType::Boolean => "boolean".to_owned(),
                    FieldType::Enum(v) => {
                        let joined = v.join(", ");
                        format!("enum({joined})")
                    }
                    _ => "unknown".to_owned(),
                };
                if let Some(ref desc) = field.desc {
                    hints.push(format!(
                        "\"{full_name}\"{optional_tag}: {desc} (array of {type_label})"
                    ));
                } else {
                    hints.push(format!(
                        "\"{full_name}\"{optional_tag}: array of {type_label}"
                    ));
                }
                push_examples(&mut hints, field);
            }
            FieldType::Array {
                items: ArrayItems::Object(sub_fields),
            } if !sub_fields.is_empty() => {
                if let Some(ref desc) = field.desc {
                    hints.push(format!("\"{full_name}\"{optional_tag}: {desc}"));
                }
                let sub_hints = generate_field_hints(sub_fields, &format!("{full_name}[]"));
                if !sub_hints.is_empty() {
                    hints.push(sub_hints);
                }
            }
            FieldType::Object { fields: sub } if !sub.is_empty() => {
                if let Some(ref desc) = field.desc {
                    hints.push(format!("\"{full_name}\"{optional_tag}: {desc}"));
                }
                let sub_hints = generate_field_hints(sub, &full_name);
                if !sub_hints.is_empty() {
                    hints.push(sub_hints);
                }
            }
            _ => {
                if let Some(ref desc) = field.desc {
                    hints.push(format!("\"{full_name}\"{optional_tag}: {desc}"));
                }
                push_examples(&mut hints, field);
                if field.desc.is_none() && !field.required {
                    hints.push(format!("\"{full_name}\" is optional and may be omitted."));
                }
            }
        }
    }
    hints.join("\n")
}

fn build_prompt_core(
    agent_def: &AgentDef,
    vars: &HashMap<&str, &str>,
    schema: Option<&OutputSchema>,
    snippets: &[&str],
    retry_error: Option<&str>,
    dry_run: bool,
) -> String {
    let substituted = substitute_variables(&agent_def.prompt, vars);
    let mut prompt = String::with_capacity(substituted.len() * 2);

    if dry_run {
        prompt.push_str("DO NOT commit or push any changes. This is a dry run.\n\n");
    }
    if let Some(msg) = retry_error {
        prompt.push_str("[Previous attempt failed]\nError: ");
        prompt.push_str(msg);
        prompt.push_str("\nPlease re-read the instructions below and correct your output.\n\n");
    }
    prompt.push_str(
        "Your task below is your ONLY priority. Complete it fully before considering anything else.\n\n",
    );
    prompt.push_str(&substituted);

    if let Some(fsm_path) = vars.get("fsm_path") {
        if !fsm_path.is_empty() {
            prompt.push_str("\n\n## Mandatory First Action\n\n");
            prompt.push_str("Before doing ANYTHING else, read the FSM definition file at:\n");
            prompt.push('`');
            prompt.push_str(fsm_path);
            prompt.push_str("`\n\n");
            prompt.push_str(
                "This file defines the state machine that governs your behavior in this workflow. ",
            );
            prompt
                .push_str("You MUST read and understand it before proceeding with any other work.");
        }
    }

    if !vars.is_empty() {
        prompt.push_str("\n\n## Template Variables\n\n");
        prompt.push_str(
            "The following template placeholders are available and have been substituted in this prompt:\n\n",
        );
        for (key, value) in vars {
            prompt.push_str("- `{{");
            prompt.push_str(key);
            prompt.push_str("}}` = `");
            prompt.push_str(value);
            prompt.push_str("`\n");
        }
    }

    for snippet in snippets {
        if !snippet.is_empty() {
            let substituted = substitute_variables(snippet, vars);
            prompt.push_str("\n\n");
            prompt.push_str(&substituted);
        }
    }

    match schema {
        Some(s) => {
            prompt.push('\n');
            prompt.push_str(&generate_prompt_instructions(s));
        }
        None => {
            prompt.push_str(FLOW_OUTPUT_INSTRUCTION);
        }
    }
    prompt
}

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

/// Prompt-building parameters for [`load_agent_and_build_prompt`].
///
/// Groups the prompt-building inputs to keep `load_agent_and_build_prompt`'s
/// parameter count under clippy's limit.
pub struct BuildPromptParams<'a> {
    /// Resolved template variable map.
    pub inputs: &'a HashMap<String, String>,
    /// Raw snippet names/paths from the DSL `with` field (unresolved).
    pub snippet_refs: &'a [String],
    /// Error from the previous failed attempt, if any.
    pub retry_error: Option<&'a str>,
    /// If true and the agent has `can_commit: true`, prefix with dry-run notice.
    pub dry_run: bool,
    /// Optional output schema for structured output enforcement.
    pub schema: Option<&'a OutputSchema>,
    /// Default runtime name applied when the agent frontmatter omits `runtime:`.
    /// Falls back to `"claude"` when `None`.
    pub default_runtime: Option<&'a str>,
    /// Root directory name under which agents and prompt snippets are searched.
    /// Required: pass `&ConfigDir::default()` for the neutral default, or
    /// `&ConfigDir::new("<host dir>")?` for a host-specific root.
    pub config_dir: &'a ConfigDir,
    /// Host fallback roots searched after the worktree and repo for agents and prompt
    /// snippets. Pass `&FallbackRoots::default()` for repo-only lookup.
    pub fallback_roots: &'a FallbackRoots,
}

/// Load an agent and build the fully-substituted prompt.
///
/// - `working_dir` — worktree root path (used for agent file search)
/// - `repo_path` — repo root path (used for agent file search and snippet resolution)
/// - `plugin_dirs` — extra directories to search for agent definitions
/// - `workflow_name` — parent workflow name (for workflow-local agent/snippet overrides)
/// - `agent_name` — short agent name (e.g. `"plan"`)
/// - `params` — prompt-building parameters (inputs, snippets, schema, flags, and the
///   `config_dir` root under which agents and snippets are searched)
pub fn load_agent_and_build_prompt(
    working_dir: &str,
    repo_path: &str,
    plugin_dirs: &[String],
    workflow_name: &str,
    agent_name: &str,
    params: &BuildPromptParams<'_>,
) -> Result<(AgentDef, String), String> {
    let agent_def = load_agent(
        working_dir,
        repo_path,
        agent_name,
        Some(workflow_name),
        params.config_dir,
        params.fallback_roots,
        plugin_dirs,
        params.default_runtime,
    )?;

    let resolved_snippets = if !params.snippet_refs.is_empty() {
        let text = load_and_concat_snippets(
            working_dir,
            repo_path,
            params.snippet_refs,
            Some(workflow_name),
            params.config_dir,
            params.fallback_roots,
        )?;
        if text.is_empty() {
            vec![]
        } else {
            vec![text]
        }
    } else {
        vec![]
    };

    let vars: HashMap<&str, &str> = params
        .inputs
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    let snippet_refs_str: Vec<&str> = resolved_snippets.iter().map(String::as_str).collect();

    let effective_dry_run = agent_def.can_commit && params.dry_run;

    let prompt = build_prompt_core(
        &agent_def,
        &vars,
        params.schema,
        &snippet_refs_str,
        params.retry_error,
        effective_dry_run,
    );

    Ok((agent_def, prompt))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use runkon_flow::output_schema::{ArrayItems, FieldDef, FieldType, OutputSchema};
    use tempfile::TempDir;

    fn make_field(name: &str, required: bool, field_type: FieldType) -> FieldDef {
        FieldDef {
            name: name.to_string(),
            required,
            field_type,
            desc: None,
            examples: None,
        }
    }

    fn make_schema(name: &str, fields: Vec<FieldDef>) -> OutputSchema {
        OutputSchema {
            name: name.to_string(),
            fields,
            markers: None,
        }
    }

    fn cd() -> ConfigDir {
        ConfigDir::new(".conductor").unwrap()
    }

    fn write_file(dir: &TempDir, rel: &str, content: &str) {
        let path = dir.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }

    // ── load_agent ──────────────────────────────────────────────────────────

    #[test]
    fn load_agent_from_conductor_agents() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/agents/worker.md", "Do the work.");

        let agent = load_agent(
            &dir,
            &dir,
            "worker",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.name, "worker");
        assert_eq!(agent.prompt, "Do the work.");
        assert_eq!(agent.role, runkon_runtimes::AgentRole::Reviewer);
    }

    #[test]
    fn load_agent_with_frontmatter_actor_role() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(
            &tmp,
            ".conductor/agents/committer.md",
            "---\nrole: actor\ncan_commit: true\n---\nMake changes.",
        );

        let agent = load_agent(
            &dir,
            &dir,
            "committer",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.role, runkon_runtimes::AgentRole::Actor);
        assert!(agent.can_commit);
        assert_eq!(agent.prompt, "Make changes.");
    }

    #[test]
    fn load_agent_workflow_local_takes_priority_over_shared() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/agents/worker.md", "Shared agent.");
        write_file(
            &tmp,
            ".conductor/workflows/my-wf/agents/worker.md",
            "Workflow-local agent.",
        );

        let agent = load_agent(
            &dir,
            &dir,
            "worker",
            Some("my-wf"),
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.prompt, "Workflow-local agent.");
    }

    #[test]
    fn load_agent_falls_back_to_claude_agents() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".claude/agents/fallback.md", "Claude fallback.");

        let agent = load_agent(
            &dir,
            &dir,
            "fallback",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.prompt, "Claude fallback.");
    }

    #[test]
    fn load_agent_missing_returns_descriptive_error() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        let err = load_agent(
            &dir,
            &dir,
            "ghost",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(err.contains("ghost"), "got: {err}");
        assert!(err.contains("not found"), "got: {err}");
    }

    #[test]
    fn find_agent_missing_is_none() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        let got = find_agent(
            &dir,
            &dir,
            "ghost",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
        )
        .unwrap();
        assert!(got.is_none());
    }

    #[test]
    fn find_agent_hits_fallback_root() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        write_file(&base, ".conductor/agents/hook.md", "Base hook.");
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let dir = repo.path().to_str().unwrap().to_string();
        let got = find_agent(&dir, &dir, "hook", None, &cd(), &fb, &[]).unwrap();
        assert!(got.expect("found").ends_with(".conductor/agents/hook.md"));
    }

    #[test]
    fn find_agent_hits_plugin_dir() {
        let repo = TempDir::new().unwrap();
        let plugin = TempDir::new().unwrap();
        write_file(&plugin, "agents/hook.md", "Plugin hook.");
        let dir = repo.path().to_str().unwrap().to_string();
        let plugins = vec![plugin.path().to_str().unwrap().to_string()];
        let got = find_agent(
            &dir,
            &dir,
            "hook",
            None,
            &cd(),
            &FallbackRoots::default(),
            &plugins,
        )
        .unwrap();
        assert!(got.is_some());
    }

    #[test]
    fn find_agent_rejects_invalid_name() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        let err = find_agent(
            &dir,
            &dir,
            "../x",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
        )
        .unwrap_err();
        assert!(err.contains("invalid characters"), "got: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn find_agent_symlink_out_of_fallback_root_is_error() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        write_file(&outside, "evil.md", "Evil.");
        write_file(&base, ".conductor/agents/keep", "");
        std::os::unix::fs::symlink(
            outside.path().join("evil.md"),
            base.path().join(".conductor/agents/evil.md"),
        )
        .unwrap();
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let dir = repo.path().to_str().unwrap().to_string();
        let err = find_agent(&dir, &dir, "evil", None, &cd(), &fb, &[]).unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
    }

    #[test]
    fn load_agent_malformed_frontmatter_returns_error() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        // Unclosed bracket → invalid YAML
        write_file(
            &tmp,
            ".conductor/agents/bad.md",
            "---\nrole: [unclosed\n---\nPrompt.",
        );

        let err = load_agent(
            &dir,
            &dir,
            "bad",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("Invalid YAML") || err.contains("frontmatter"),
            "got: {err}"
        );
    }

    #[test]
    fn load_agent_can_commit_without_actor_role_is_error() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(
            &tmp,
            ".conductor/agents/bad.md",
            "---\nrole: reviewer\ncan_commit: true\n---\nPrompt.",
        );

        let err = load_agent(
            &dir,
            &dir,
            "bad",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(err.contains("can_commit"), "got: {err}");
    }

    // ── load_and_concat_snippets ─────────────────────────────────────────────

    #[test]
    fn load_and_concat_snippets_empty_list_returns_empty() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        let result =
            load_and_concat_snippets(&dir, &dir, &[], None, &cd(), &FallbackRoots::default())
                .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn load_and_concat_snippets_single_snippet() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/prompts/intro.md", "Hello world.");

        let result = load_and_concat_snippets(
            &dir,
            &dir,
            &["intro".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(result, "Hello world.");
    }

    #[test]
    fn load_and_concat_snippets_preserves_order() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/prompts/first.md", "First.");
        write_file(&tmp, ".conductor/prompts/second.md", "Second.");

        let result = load_and_concat_snippets(
            &dir,
            &dir,
            &["first".to_string(), "second".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(result, "First.\n\nSecond.");
    }

    #[test]
    fn load_and_concat_snippets_missing_returns_error() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        let err = load_and_concat_snippets(
            &dir,
            &dir,
            &["missing".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap_err();
        assert!(err.contains("missing"), "got: {err}");
    }

    #[test]
    fn load_and_concat_snippets_workflow_local_overrides_shared() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/prompts/ctx.md", "Shared.");
        write_file(
            &tmp,
            ".conductor/workflows/my-wf/prompts/ctx.md",
            "Workflow-local.",
        );

        let result = load_and_concat_snippets(
            &dir,
            &dir,
            &["ctx".to_string()],
            Some("my-wf"),
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(result, "Workflow-local.");
    }

    // ── generate_prompt_instructions ─────────────────────────────────────────

    #[test]
    fn generate_prompt_instructions_contains_flow_output_markers() {
        let schema = make_schema("test", vec![make_field("status", true, FieldType::String)]);
        let out = generate_prompt_instructions(&schema);
        assert!(out.contains("<<<FLOW_OUTPUT>>>"), "got: {out}");
        assert!(out.contains("<<<END_FLOW_OUTPUT>>>"), "got: {out}");
        assert!(out.contains("\"status\""), "got: {out}");
    }

    #[test]
    fn generate_prompt_instructions_optional_field_is_labeled() {
        let schema = make_schema(
            "test",
            vec![
                make_field("required_field", true, FieldType::String),
                make_field("opt_field", false, FieldType::String),
            ],
        );
        let out = generate_prompt_instructions(&schema);
        assert!(out.contains("opt_field"), "got: {out}");
        assert!(out.contains("optional"), "got: {out}");
    }

    #[test]
    fn generate_prompt_instructions_array_field() {
        let schema = make_schema(
            "test",
            vec![make_field(
                "tags",
                true,
                FieldType::Array {
                    items: ArrayItems::Scalar(Box::new(FieldType::String)),
                },
            )],
        );
        let out = generate_prompt_instructions(&schema);
        assert!(out.contains("\"tags\""), "got: {out}");
        assert!(out.contains("["), "got: {out}");
    }

    #[test]
    fn generate_prompt_instructions_nested_object() {
        let schema = make_schema(
            "test",
            vec![FieldDef {
                name: "meta".to_string(),
                required: true,
                field_type: FieldType::Object {
                    fields: vec![make_field("count", true, FieldType::Number)],
                },
                desc: None,
                examples: None,
            }],
        );
        let out = generate_prompt_instructions(&schema);
        assert!(out.contains("\"meta\""), "got: {out}");
        assert!(out.contains("\"count\""), "got: {out}");
    }

    #[test]
    fn generate_prompt_instructions_enum_field_shows_variants() {
        let schema = make_schema(
            "test",
            vec![make_field(
                "status",
                true,
                FieldType::Enum(vec!["open".to_string(), "closed".to_string()]),
            )],
        );
        let out = generate_prompt_instructions(&schema);
        assert!(out.contains("open|closed"), "got: {out}");
    }

    // ── load_agent_and_build_prompt ──────────────────────────────────────────

    #[test]
    fn load_agent_and_build_prompt_substitutes_template_vars() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/agents/worker.md", "Process {{task}}.");

        let mut inputs = HashMap::new();
        inputs.insert("task".to_string(), "build".to_string());

        let params = BuildPromptParams {
            config_dir: &cd(),
            fallback_roots: &FallbackRoots::default(),
            inputs: &inputs,
            snippet_refs: &[],
            retry_error: None,
            dry_run: false,
            schema: None,
            default_runtime: None,
        };

        let (agent_def, prompt) =
            load_agent_and_build_prompt(&dir, &dir, &[], "my-wf", "worker", &params).unwrap();

        assert_eq!(agent_def.name, "worker");
        assert!(prompt.contains("Process build."), "got: {prompt}");
    }

    #[test]
    fn load_agent_and_build_prompt_keeps_text_after_literal_braces() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        let mut brief = String::from("If it still shows a literal `{{`, this is a dry run.\n");
        for i in 0..20 {
            brief.push_str(&format!("step line {i}\n"));
        }
        brief.push_str("Base: {{feature_base_branch}}\n");
        brief.push_str("{{#if gate_feedback}}Feedback: {{gate_feedback}}{{/if}}\n");
        write_file(&tmp, ".conductor/agents/worker.md", &brief);

        let mut inputs = HashMap::new();
        inputs.insert("feature_base_branch".to_string(), "release/1".to_string());

        let build = |inputs: &HashMap<String, String>| {
            let params = BuildPromptParams {
                config_dir: &cd(),
                fallback_roots: &FallbackRoots::default(),
                inputs,
                snippet_refs: &[],
                retry_error: None,
                dry_run: false,
                schema: None,
                default_runtime: None,
            };
            load_agent_and_build_prompt(&dir, &dir, &[], "my-wf", "worker", &params)
                .unwrap()
                .1
        };

        let prompt = build(&inputs);
        assert!(
            prompt.contains("literal `{{`, this is a dry run."),
            "got: {prompt}"
        );
        assert!(prompt.contains("step line 0\n"), "got: {prompt}");
        assert!(prompt.contains("step line 19\n"), "got: {prompt}");
        assert!(prompt.contains("Base: release/1"), "got: {prompt}");
        assert!(!prompt.contains("Feedback:"), "got: {prompt}");

        inputs.insert("gate_feedback".to_string(), "do X".to_string());
        let prompt = build(&inputs);
        assert!(prompt.contains("Feedback: do X"), "got: {prompt}");
    }

    #[test]
    fn load_agent_and_build_prompt_appends_snippet() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/agents/worker.md", "Main prompt.");
        write_file(&tmp, ".conductor/prompts/extra.md", "Extra context.");

        let inputs = HashMap::new();
        let snippet_refs = vec!["extra".to_string()];
        let params = BuildPromptParams {
            config_dir: &cd(),
            fallback_roots: &FallbackRoots::default(),
            inputs: &inputs,
            snippet_refs: &snippet_refs,
            retry_error: None,
            dry_run: false,
            schema: None,
            default_runtime: None,
        };

        let (_, prompt) =
            load_agent_and_build_prompt(&dir, &dir, &[], "my-wf", "worker", &params).unwrap();

        assert!(prompt.contains("Main prompt."), "got: {prompt}");
        assert!(prompt.contains("Extra context."), "got: {prompt}");
    }

    #[test]
    fn load_agent_and_build_prompt_with_schema_adds_flow_output_block() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(&tmp, ".conductor/agents/reviewer.md", "Review the code.");

        let schema = make_schema(
            "review",
            vec![make_field("approved", true, FieldType::Boolean)],
        );
        let inputs = HashMap::new();
        let params = BuildPromptParams {
            config_dir: &cd(),
            fallback_roots: &FallbackRoots::default(),
            inputs: &inputs,
            snippet_refs: &[],
            retry_error: None,
            dry_run: false,
            schema: Some(&schema),
            default_runtime: None,
        };

        let (_, prompt) =
            load_agent_and_build_prompt(&dir, &dir, &[], "my-wf", "reviewer", &params).unwrap();

        assert!(prompt.contains("<<<FLOW_OUTPUT>>>"), "got: {prompt}");
        assert!(prompt.contains("\"approved\""), "got: {prompt}");
    }

    #[test]
    fn load_agent_and_build_prompt_dry_run_prefix_for_actor() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        write_file(
            &tmp,
            ".conductor/agents/committer.md",
            "---\nrole: actor\ncan_commit: true\n---\nMake changes.",
        );

        let inputs = HashMap::new();
        let params = BuildPromptParams {
            config_dir: &cd(),
            fallback_roots: &FallbackRoots::default(),
            inputs: &inputs,
            snippet_refs: &[],
            retry_error: None,
            dry_run: true,
            schema: None,
            default_runtime: None,
        };

        let (_, prompt) =
            load_agent_and_build_prompt(&dir, &dir, &[], "my-wf", "committer", &params).unwrap();

        assert!(prompt.contains("dry run"), "got: {prompt}");
    }

    #[test]
    fn load_agent_and_build_prompt_missing_agent_returns_error() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        let inputs = HashMap::new();
        let params = BuildPromptParams {
            config_dir: &cd(),
            fallback_roots: &FallbackRoots::default(),
            inputs: &inputs,
            snippet_refs: &[],
            retry_error: None,
            dry_run: false,
            schema: None,
            default_runtime: None,
        };

        let err =
            load_agent_and_build_prompt(&dir, &dir, &[], "my-wf", "ghost", &params).unwrap_err();
        assert!(err.contains("ghost"), "got: {err}");
    }

    // ── ConfigDir ────────────────────────────────────────────────────────────

    #[test]
    fn config_dir_default_is_runkon() {
        assert_eq!(ConfigDir::default().as_path(), Path::new(".runkon"));
        assert_eq!(DEFAULT_CONFIG_DIR, ".runkon");
    }

    #[test]
    fn config_dir_rejects_invalid() {
        for bad in ["", "/abs", "..", "a/../b", ".", "./x", "a\0b"] {
            let err = ConfigDir::new(bad).unwrap_err();
            assert!(
                err.contains(&format!("{bad:?}")),
                "error for {bad:?} should name the value, got: {err}"
            );
        }
    }

    #[test]
    fn config_dir_accepts_relative() {
        for ok in [".conductor", ".runkon", "config/flow"] {
            assert_eq!(ConfigDir::new(ok).unwrap().as_path(), Path::new(ok));
        }
    }

    #[test]
    fn load_agent_uses_configured_root_without_fallback() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        write_file(&tmp, ".runkon/agents/a.md", "Default root.");
        write_file(&tmp, ".conductor/agents/b.md", "Conductor root.");

        let def = ConfigDir::default();
        let agent = load_agent(
            &dir,
            &dir,
            "a",
            None,
            &def,
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.prompt, "Default root.");
        let err = load_agent(
            &dir,
            &dir,
            "b",
            None,
            &def,
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(err.contains("not found"), "got: {err}");
    }

    #[test]
    fn load_agent_worktree_before_repo() {
        let wt = TempDir::new().unwrap();
        let repo = TempDir::new().unwrap();
        let (w, r) = (
            wt.path().to_str().unwrap().to_string(),
            repo.path().to_str().unwrap().to_string(),
        );
        write_file(&wt, ".conductor/agents/x.md", "worktree shared");
        write_file(&repo, ".conductor/agents/x.md", "repo shared");
        let agent = load_agent(
            &w,
            &r,
            "x",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.prompt, "worktree shared");

        write_file(&wt, ".conductor/workflows/wf/agents/y.md", "worktree local");
        write_file(&repo, ".conductor/workflows/wf/agents/y.md", "repo local");
        let agent = load_agent(
            &w,
            &r,
            "y",
            Some("wf"),
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap();
        assert_eq!(agent.prompt, "worktree local");
    }

    #[test]
    fn load_snippet_uses_configured_root_without_fallback() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        write_file(&tmp, ".runkon/prompts/a.md", "Default root.");
        write_file(&tmp, ".conductor/prompts/b.md", "Conductor root.");

        let def = ConfigDir::default();
        let ok = load_and_concat_snippets(
            &dir,
            &dir,
            &["a".to_string()],
            None,
            &def,
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(ok, "Default root.");
        let err = load_and_concat_snippets(
            &dir,
            &dir,
            &["b".to_string()],
            None,
            &def,
            &FallbackRoots::default(),
        )
        .unwrap_err();
        assert!(err.contains("not found"), "got: {err}");
    }

    #[test]
    fn load_snippet_worktree_before_repo() {
        let wt = TempDir::new().unwrap();
        let repo = TempDir::new().unwrap();
        let (w, r) = (
            wt.path().to_str().unwrap().to_string(),
            repo.path().to_str().unwrap().to_string(),
        );
        write_file(&wt, ".conductor/prompts/x.md", "worktree");
        write_file(&repo, ".conductor/prompts/x.md", "repo");
        let out = load_and_concat_snippets(
            &w,
            &r,
            &["x".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(out, "worktree");
    }

    #[test]
    fn load_agent_not_found_lists_configured_paths() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        let custom = ConfigDir::new("custom/dir").unwrap();

        let err = load_agent(
            &dir,
            &dir,
            "ghost",
            Some("my-wf"),
            &custom,
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("custom/dir/workflows/my-wf/agents/ghost.md"),
            "got: {err}"
        );
        assert!(err.contains("custom/dir/agents/ghost.md"), "got: {err}");
        assert!(err.contains(".claude/agents/ghost.md"), "got: {err}");
        assert!(err.contains(&dir), "should name the base, got: {err}");
        assert!(!err.contains(".conductor"), "got: {err}");
    }

    #[test]
    fn load_snippet_not_found_lists_configured_paths() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        let custom = ConfigDir::new("custom/dir").unwrap();

        let err = load_and_concat_snippets(
            &dir,
            &dir,
            &["missing".to_string()],
            Some("my-wf"),
            &custom,
            &FallbackRoots::default(),
        )
        .unwrap_err();
        assert!(
            err.contains("custom/dir/workflows/my-wf/prompts/missing.md"),
            "got: {err}"
        );
        assert!(err.contains("custom/dir/prompts/missing.md"), "got: {err}");
        assert!(!err.contains(".conductor"), "got: {err}");
    }

    #[cfg(unix)]
    fn s(t: &TempDir) -> String {
        t.path().to_str().unwrap().to_string()
    }

    #[cfg(unix)]
    #[test]
    fn validate_path_within_base_reports_canonicalize_cause() {
        let base = TempDir::new().unwrap();
        let link = base.path().join("loop.md");
        std::os::unix::fs::symlink(&link, &link).unwrap();
        let err = validate_path_within_base(&link, &s(&base), "Prompt snippet").unwrap_err();
        assert!(err.contains("could not be resolved"), "got: {err}");
        assert!(!err.contains("not found"), "got: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn load_snippet_symlink_outside_base_is_rejected() {
        let base = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        write_file(&outside, "secret.md", "SECRET");
        write_file(&base, ".conductor/prompts/keep", "");
        std::os::unix::fs::symlink(
            outside.path().join("secret.md"),
            base.path().join(".conductor/prompts/x.md"),
        )
        .unwrap();
        let b = s(&base);
        let err = load_and_concat_snippets(
            &b,
            &b,
            &["x".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
        assert!(!err.contains("SECRET"));
    }

    #[cfg(unix)]
    #[test]
    fn load_snippet_symlinked_prompts_dir_outside_base_is_rejected() {
        let base = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        write_file(&outside, "x.md", "SECRET");
        std::fs::create_dir_all(base.path().join(".conductor")).unwrap();
        std::os::unix::fs::symlink(outside.path(), base.path().join(".conductor/prompts")).unwrap();
        let b = s(&base);
        let err = load_and_concat_snippets(
            &b,
            &b,
            &["x".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn load_snippet_symlink_within_base_is_allowed() {
        let base = TempDir::new().unwrap();
        write_file(&base, "docs/real.md", "real content");
        write_file(&base, ".conductor/prompts/keep", "");
        std::os::unix::fs::symlink(
            base.path().join("docs/real.md"),
            base.path().join(".conductor/prompts/x.md"),
        )
        .unwrap();
        let b = s(&base);
        let out = load_and_concat_snippets(
            &b,
            &b,
            &["x".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(out, "real content");
    }

    #[cfg(unix)]
    #[test]
    fn load_snippet_symlink_from_worktree_into_repo_is_allowed() {
        let wt = TempDir::new().unwrap();
        let repo = TempDir::new().unwrap();
        write_file(&repo, "shared/real.md", "from repo");
        write_file(&wt, ".conductor/prompts/keep", "");
        std::os::unix::fs::symlink(
            repo.path().join("shared/real.md"),
            wt.path().join(".conductor/prompts/x.md"),
        )
        .unwrap();
        let out = load_and_concat_snippets(
            &s(&wt),
            &s(&repo),
            &["x".to_string()],
            None,
            &cd(),
            &FallbackRoots::default(),
        )
        .unwrap();
        assert_eq!(out, "from repo");
    }

    #[cfg(unix)]
    #[test]
    fn load_agent_symlink_outside_base_is_rejected() {
        let base = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        write_file(&outside, "a.md", "SECRET");
        write_file(&base, ".conductor/agents/keep", "");
        std::os::unix::fs::symlink(
            outside.path().join("a.md"),
            base.path().join(".conductor/agents/a.md"),
        )
        .unwrap();
        let b = s(&base);
        let err = load_agent(
            &b,
            &b,
            "a",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
    }

    #[test]
    fn load_agent_rejects_invalid_name_and_workflow_name() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        let err = load_agent(
            &dir,
            &dir,
            "../x",
            None,
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(err.contains("invalid characters"), "got: {err}");
        let err = load_agent(
            &dir,
            &dir,
            "x",
            Some("a/b"),
            &cd(),
            &FallbackRoots::default(),
            &[],
            None,
        )
        .unwrap_err();
        assert!(err.contains("invalid characters"), "got: {err}");
    }

    // ── fallback roots ──────────────────────────────────────────────────────

    fn fb(dirs: &[&TempDir]) -> FallbackRoots {
        FallbackRoots::new(dirs.iter().map(|d| d.path().to_path_buf())).unwrap()
    }

    #[test]
    fn fallback_agent_resolves_and_repo_shadows_it() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        write_file(&base, ".conductor/agents/a.md", "base agent");
        let roots = fb(&[&base]);
        let agent = load_agent(&r, &r, "a", None, &cd(), &roots, &[], None).unwrap();
        assert_eq!(agent.prompt, "base agent");

        write_file(&repo, ".conductor/agents/a.md", "repo agent");
        let agent = load_agent(&r, &r, "a", None, &cd(), &roots, &[], None).unwrap();
        assert_eq!(agent.prompt, "repo agent");
    }

    #[test]
    fn repo_shared_agent_beats_fallback_workflow_local_agent() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        write_file(&repo, ".conductor/agents/a.md", "repo shared");
        write_file(&base, ".conductor/workflows/wf/agents/a.md", "base local");
        let agent = load_agent(&r, &r, "a", Some("wf"), &cd(), &fb(&[&base]), &[], None).unwrap();
        assert_eq!(agent.prompt, "repo shared");
    }

    #[test]
    fn fallback_root_beats_plugin_dir() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let plugin = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        write_file(&base, ".conductor/agents/a.md", "base agent");
        write_file(&plugin, "agents/a.md", "plugin agent");
        let plugins = vec![plugin.path().to_str().unwrap().to_string()];
        let agent = load_agent(&r, &r, "a", None, &cd(), &fb(&[&base]), &plugins, None).unwrap();
        assert_eq!(agent.prompt, "base agent");
        let agent = load_agent(
            &r,
            &r,
            "a",
            None,
            &cd(),
            &FallbackRoots::default(),
            &plugins,
            None,
        )
        .unwrap();
        assert_eq!(agent.prompt, "plugin agent");
    }

    #[test]
    fn agent_not_found_lists_fallback_paths() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        let roots = fb(&[&base]);
        let err = load_agent(&r, &r, "ghost", None, &cd(), &roots, &[], None).unwrap_err();
        let root = roots.iter().next().unwrap().display().to_string();
        assert!(err.contains(&root), "got: {err}");
        assert!(err.contains(".conductor/agents/ghost.md"), "got: {err}");
    }

    #[test]
    fn fallback_snippet_by_name_and_by_path() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        write_file(&base, ".conductor/prompts/n.md", "base by name");
        write_file(&base, "docs/p.md", "base by path");
        let roots = fb(&[&base]);
        let refs = ["n".to_string(), "docs/p.md".to_string()];
        let out = load_and_concat_snippets(&r, &r, &refs, None, &cd(), &roots).unwrap();
        assert_eq!(out, "base by name\n\nbase by path");

        write_file(&repo, ".conductor/prompts/n.md", "repo by name");
        write_file(&repo, "docs/p.md", "repo by path");
        let out = load_and_concat_snippets(&r, &r, &refs, None, &cd(), &roots).unwrap();
        assert_eq!(out, "repo by name\n\nrepo by path");
    }

    #[test]
    fn snippet_path_traversal_is_refused_with_fallback_roots() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        let roots = fb(&[&base]);
        let err = load_and_concat_snippets(&r, &r, &["../x.md".to_string()], None, &cd(), &roots)
            .unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn fallback_symlink_escape_is_refused_for_agent_and_snippets() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let r = repo.path().to_str().unwrap().to_string();
        write_file(&outside, "secret.md", "SECRET");
        write_file(&base, ".conductor/agents/keep", "");
        write_file(&base, ".conductor/prompts/keep", "");
        write_file(&base, "docs/keep", "");
        for rel in [
            ".conductor/agents/a.md",
            ".conductor/prompts/s.md",
            "docs/link.md",
        ] {
            std::os::unix::fs::symlink(outside.path().join("secret.md"), base.path().join(rel))
                .unwrap();
        }
        let roots = fb(&[&base]);
        let err = load_agent(&r, &r, "a", None, &cd(), &roots, &[], None).unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
        let err =
            load_and_concat_snippets(&r, &r, &["s".to_string()], None, &cd(), &roots).unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
        let err =
            load_and_concat_snippets(&r, &r, &["docs/link.md".to_string()], None, &cd(), &roots)
                .unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
        assert!(!err.contains("SECRET"));
    }
}
