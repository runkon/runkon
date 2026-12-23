//! Path resolution utilities for workflow script steps.

use crate::lookup::{FallbackRoots, LayerOrigin, PipelineLayers};
use std::path::{Path, PathBuf};

/// The endings a script found by its name without the ending may have, lower-case and
/// compared case-insensitively.
///
/// A `run` such as `scripts/verify` finds `scripts/verify` or `scripts/verify.<ending>`
/// for one ending in this list. It is an allowlist so that backup and data files
/// (`verify.sh.bak`, `verify.old`, `verify.md`, `verify.json`) never match. A script in a
/// language that isn't listed is still run when `run` names its ending.
pub const SCRIPT_ENDINGS: &[&str] = &[
    "sh", "bash", "zsh", "ksh", "fish", "py", "rb", "pl", "php", "js", "mjs", "cjs", "ts", "lua",
    "tcl", "r", "jl", "nu", "ps1", "swift", "exs", "groovy", "awk",
];

/// The endings a script found by its name without the ending may have, as a run uses
/// them: the defaults in [`SCRIPT_ENDINGS`] plus the extras a host adds.
///
/// Extras only add: the list stays an allowlist, so a stray file such as the
/// `verify.sh-E` that `sed -i -E` leaves behind never counts as a script. Every extra is
/// checked when the value is built ([`ScriptExtensions::with_extras`]), so a lookup never
/// meets a bad one. Endings are kept in lower case and compared ignoring ASCII case.
///
/// A host with extras returns them from
/// [`RunContext::script_extensions`](crate::traits::run_context::RunContext::script_extensions)
/// and passes the same value to [`make_layered_script_lookup`] or [`find_script`], so a
/// check agrees with the run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScriptExtensions {
    /// Only the extras not in [`SCRIPT_ENDINGS`]: lower case, without repeats, in the
    /// order given.
    extras: Vec<String>,
}

/// The default list, for the run context's default and the functions that keep using
/// [`SCRIPT_ENDINGS`].
pub(crate) static DEFAULT_SCRIPT_EXTENSIONS: ScriptExtensions =
    ScriptExtensions { extras: Vec::new() };

impl ScriptExtensions {
    /// The default endings plus `extras`.
    ///
    /// An extra that is empty, or has a `.`, `/` or whitespace, is refused with a
    /// [`ScriptExtensionError`] naming it (the first bad one, in the order given). An
    /// extra already on the list, ignoring ASCII case, is accepted and not repeated.
    pub fn with_extras<I, S>(extras: I) -> Result<Self, ScriptExtensionError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut out: Vec<String> = Vec::new();
        for extra in extras {
            let value = extra.as_ref();
            if value.is_empty() {
                return Err(ScriptExtensionError::Empty);
            }
            if value.contains('.') {
                return Err(ScriptExtensionError::HasDot {
                    value: value.to_string(),
                });
            }
            if value.contains('/') {
                return Err(ScriptExtensionError::HasSlash {
                    value: value.to_string(),
                });
            }
            if value.chars().any(char::is_whitespace) {
                return Err(ScriptExtensionError::HasWhitespace {
                    value: value.to_string(),
                });
            }
            let lower = value.to_ascii_lowercase();
            if !SCRIPT_ENDINGS.contains(&lower.as_str()) && !out.contains(&lower) {
                out.push(lower);
            }
        }
        Ok(Self { extras: out })
    }

    /// Whether `ending` (without the dot) is on the list, ignoring ASCII case.
    pub fn contains(&self, ending: &str) -> bool {
        self.iter().any(|e| e.eq_ignore_ascii_case(ending))
    }

    /// Every ending on the list: the defaults in [`SCRIPT_ENDINGS`] order, then the
    /// extras in the order given.
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        SCRIPT_ENDINGS
            .iter()
            .copied()
            .chain(self.extras.iter().map(String::as_str))
    }

    /// The extras added to the defaults: lower case, without repeats and without the
    /// ones already in [`SCRIPT_ENDINGS`].
    pub fn extras(&self) -> &[String] {
        &self.extras
    }
}

/// The list space-separated, defaults first: the value of `RUNKON_SCRIPT_EXTENSIONS`.
impl std::fmt::Display for ScriptExtensions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, ending) in self.iter().enumerate() {
            if i > 0 {
                f.write_str(" ")?;
            }
            f.write_str(ending)?;
        }
        Ok(())
    }
}

/// Why [`ScriptExtensions::with_extras`] refused an extra. Each message names the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScriptExtensionError {
    /// The extra is empty.
    Empty,
    /// The extra has a `.`; give it without the dot (`kts`, not `.kts`).
    HasDot { value: String },
    /// The extra has a `/`.
    HasSlash { value: String },
    /// The extra has whitespace.
    HasWhitespace { value: String },
}

impl std::fmt::Display for ScriptExtensionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => f.write_str("script extension '' is empty"),
            Self::HasDot { value } => write!(
                f,
                "script extension '{value}' contains '.'; give it without the dot"
            ),
            Self::HasSlash { value } => {
                write!(f, "script extension '{value}' contains '/'")
            }
            Self::HasWhitespace { value } => {
                // Debug quoting shows a tab or newline, which plain quotes would hide.
                write!(f, "script extension {value:?} contains whitespace")
            }
        }
    }
}

impl std::error::Error for ScriptExtensionError {}

/// The layer a script search root belongs to, in search order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScriptLayer {
    /// The run's working directory (worktree) and its `<config_dir>/scripts`.
    Worktree,
    /// The repository root and its `<config_dir>/scripts`.
    Repo,
    /// The fallback root at this index of the
    /// [`FallbackRoots`](crate::lookup::FallbackRoots), and its `<config_dir>/scripts`.
    Fallback(usize),
    /// The skills directory.
    Skills,
}

impl ScriptLayer {
    /// The layer as stored in a step's `script_layer` column: `worktree`, `repo`,
    /// `fallback:<i>` or `skills`.
    pub fn label(&self) -> String {
        self.to_string()
    }
}

impl std::fmt::Display for ScriptLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Worktree => f.write_str("worktree"),
            Self::Repo => f.write_str("repo"),
            Self::Fallback(i) => write!(f, "fallback:{i}"),
            Self::Skills => f.write_str("skills"),
        }
    }
}

/// A script file found by [`find_script`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedScript {
    /// The path as found: the search root joined with `run`, or with the file's name for
    /// a match by ending, before canonicalization.
    pub candidate: PathBuf,
    /// The canonical path, validated to be inside `root`.
    pub path: PathBuf,
    /// The search root the file was found under.
    pub root: PathBuf,
    /// The layer of `root`.
    pub layer: ScriptLayer,
}

/// Why [`find_script`] found no single file for a `run`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScriptLookupError {
    /// `run` is an absolute path, which is never looked up.
    Absolute { run: String },
    /// No search root has the file. `searched` lists the paths tried, one per root.
    NotFound { run: String, searched: Vec<PathBuf> },
    /// One folder has two or more files that match `run` by ending.
    Ambiguous {
        run: String,
        dir: PathBuf,
        matches: Vec<PathBuf>,
    },
    /// A file is present but can't be used: it can't be resolved, or it leaves its
    /// search root through a symlink.
    Invalid(String),
}

impl std::fmt::Display for ScriptLookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Absolute { run } => write!(
                f,
                "absolute paths are not allowed in `run:` (got '{run}'); use a path relative to the configured search roots"
            ),
            Self::NotFound { run, searched } => write!(
                f,
                "'{run}' not found. Searched: {}",
                join_paths(searched)
            ),
            Self::Ambiguous { run, dir, matches } => {
                let names: Vec<String> = matches
                    .iter()
                    .map(|m| {
                        m.file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or_else(|| m.display().to_string())
                    })
                    .collect();
                write!(
                    f,
                    "'{run}' matches more than one file in '{}': {}; rename or remove all but \
                     one, or name the ending in `run`",
                    dir.display(),
                    names.join(", ")
                )
            }
            Self::Invalid(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for ScriptLookupError {}

fn join_paths(paths: &[PathBuf]) -> String {
    paths
        .iter()
        .map(|p| p.display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Returns the ordered list of `(search_root, candidate_path)` pairs for a
/// script name. The caller must pass a relative `run`; absolute paths are
/// rejected up-front by [`resolve_script_path`].
pub(crate) fn script_search_paths(run: &str, search_roots: &[&Path]) -> Vec<(PathBuf, PathBuf)> {
    search_roots
        .iter()
        .map(|root| (root.to_path_buf(), root.join(run)))
        .collect()
}

/// Whether `run` may be looked up under a search root: not absolute and without `..`.
///
/// The single guard shared by script resolution and by the run-time miss classifier.
pub(crate) fn is_root_relative_script(run: &str) -> bool {
    !Path::new(run).is_absolute() && !run.contains("..")
}

/// Whether `run` is one plain token: not empty, with no whitespace and no shell
/// metacharacters. Such a value can name a file; anything else is a shell command.
pub(crate) fn is_plain_script_token(run: &str) -> bool {
    !run.is_empty()
        && !run
            .chars()
            .any(|c| c.is_whitespace() || "|&;<>()$`\\\"'*?[]{}!#~".contains(c))
}

/// Whether `run` is looked up by its name without the ending: a plain, root-relative
/// token that contains a `/`, whose last component has no ending and isn't hidden.
///
/// The `/` keeps a bare command such as `make` a shell command: without it, a `make.py`
/// at the repo root would suddenly be run instead.
pub(crate) fn uses_ending_lookup(run: &str) -> bool {
    if !is_plain_script_token(run)
        || !is_root_relative_script(run)
        || !run.contains('/')
        || run.ends_with('/')
    {
        return false;
    }
    let path = Path::new(run);
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    !name.starts_with('.') && path.extension().is_none()
}

/// The files in `candidate`'s folder named `<name>.<ending>`, where `<name>` is
/// `candidate`'s file name and `<ending>` is one segment in `exts`. Only
/// files and symlinks to files count; a symlink that can't be followed counts too, so
/// that containment reports it instead of the lookup skipping it. Sorted. A missing
/// folder has none.
fn ending_matches(
    candidate: &Path,
    exts: &ScriptExtensions,
) -> Result<Vec<PathBuf>, ScriptLookupError> {
    let (Some(dir), Some(stem)) = (
        candidate.parent(),
        candidate.file_name().and_then(|n| n.to_str()),
    ) else {
        return Ok(Vec::new());
    };
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let entries = std::fs::read_dir(dir).map_err(|e| {
        ScriptLookupError::Invalid(format!(
            "script folder '{}' could not be read: {e}",
            dir.display()
        ))
    })?;
    let mut matches = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| {
            ScriptLookupError::Invalid(format!(
                "script folder '{}' could not be read: {e}",
                dir.display()
            ))
        })?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(ending) = name
            .strip_prefix(stem)
            .and_then(|rest| rest.strip_prefix('.'))
        else {
            continue;
        };
        if ending.is_empty() || ending.contains('.') || !exts.contains(ending) {
            continue;
        }
        let path = entry.path();
        let is_file = match entry.file_type() {
            Ok(ft) if ft.is_file() => true,
            Ok(ft) if ft.is_symlink() => match std::fs::metadata(&path) {
                Ok(meta) => meta.is_file(),
                Err(_) => true,
            },
            _ => false,
        };
        if is_file {
            matches.push(path);
        }
    }
    matches.sort();
    Ok(matches)
}

/// The lookup core: the first search root holding `run`, as
/// `(root index, joined candidate, canonical path)`.
///
/// Absolute and `..` values are `Ok(None)`. Per root, in order: the exact
/// `root/run` (present on disk, a dangling symlink included) is the hit; for a `run` that
/// [`uses_ending_lookup`], a folder at `root/run` is skipped and otherwise the one file
/// matching by an ending in `exts` is the hit, and two or more are [`ScriptLookupError::Ambiguous`].
/// The first root with a hit wins. Every hit must stay inside its root
/// ([`crate::lookup::contain_path`]), or it is [`ScriptLookupError::Invalid`].
fn find_in_roots(
    run: &str,
    search_roots: &[&Path],
    exts: &ScriptExtensions,
) -> Result<Option<(usize, PathBuf, PathBuf)>, ScriptLookupError> {
    if !is_root_relative_script(run) {
        return Ok(None);
    }
    let by_ending = uses_ending_lookup(run);
    for (i, (root, candidate)) in script_search_paths(run, search_roots)
        .into_iter()
        .enumerate()
    {
        let present = candidate.symlink_metadata().is_ok();
        if present && !(by_ending && candidate.is_dir()) {
            let canonical = crate::lookup::contain_path(&candidate, &root, "script")
                .map_err(ScriptLookupError::Invalid)?;
            return Ok(Some((i, candidate, canonical)));
        }
        if !by_ending {
            continue;
        }
        let mut matches = ending_matches(&candidate, exts)?;
        match matches.len() {
            0 => continue,
            1 => {
                let found = matches.remove(0);
                let canonical = crate::lookup::contain_path(&found, &root, "script")
                    .map_err(ScriptLookupError::Invalid)?;
                return Ok(Some((i, found, canonical)));
            }
            _ => {
                return Err(ScriptLookupError::Ambiguous {
                    run: run.to_string(),
                    dir: candidate
                        .parent()
                        .map(Path::to_path_buf)
                        .unwrap_or_else(|| root.clone()),
                    matches,
                })
            }
        }
    }
    Ok(None)
}

/// The first search root holding `run`, as `(joined candidate, canonical path)`.
///
/// Absolute and `..` values are `Ok(None)`. A candidate that is present on disk (a
/// dangling symlink counts) but cannot be validated, or two files matching by ending in
/// one folder, is an `Err`.
fn resolve_script_candidate(
    run: &str,
    search_roots: &[&Path],
) -> Result<Option<(PathBuf, PathBuf)>, String> {
    find_in_roots(run, search_roots, &DEFAULT_SCRIPT_EXTENSIONS)
        .map(|hit| hit.map(|(_, candidate, canonical)| (candidate, canonical)))
        .map_err(|e| e.to_string())
}

/// Resolve a script name to an existing path using the provided search roots.
///
/// Absolute paths are rejected unconditionally: a workflow `run:` value that
/// resolves outside the supplied search roots cannot be executed, even if it
/// exists on disk. This blocks a hostile `.wf` file from invoking arbitrary
/// system binaries via `run: /etc/shadow` or similar. A candidate that fails
/// containment, or a name that matches two files by ending, is `None`; use
/// [`resolve_script_path_checked`] to get the cause.
///
/// A `run` that contains a `/` and has no ending (`scripts/verify`) also finds
/// `scripts/verify.<ending>` for one ending in [`SCRIPT_ENDINGS`]; see [`find_script`] for
/// the rules. A host's extra endings aren't used here; call [`find_script`] with its
/// [`ScriptExtensions`] for those.
pub fn resolve_script_path(run: &str, search_roots: &[&Path]) -> Option<PathBuf> {
    resolve_script_candidate(run, search_roots)
        .ok()
        .flatten()
        .map(|(candidate, _)| candidate)
}

/// Like [`resolve_script_path`], but a candidate that exists and cannot be validated
/// (it cannot be canonicalized, it is a dangling symlink, or it escapes its root through
/// a symlink), or a name that matches two files by ending in one folder, is an `Err`
/// naming the paths, not a silent skip. `Ok(None)` means no root has the file. On a hit
/// the canonical path is returned.
pub fn resolve_script_path_checked(
    run: &str,
    search_roots: &[&Path],
) -> Result<Option<PathBuf>, String> {
    resolve_script_candidate(run, search_roots).map(|hit| hit.map(|(_, canonical)| canonical))
}

/// Like [`find_script`], but no match (or an absolute or `..` value) is `Ok(None)`.
pub(crate) fn find_script_opt(
    run: &str,
    layers: &[(PathBuf, ScriptLayer)],
    exts: &ScriptExtensions,
) -> Result<Option<ResolvedScript>, ScriptLookupError> {
    let roots: Vec<&Path> = layers.iter().map(|(p, _)| p.as_path()).collect();
    Ok(
        find_in_roots(run, &roots, exts)?.map(|(i, candidate, path)| {
            let (root, layer) = &layers[i];
            ResolvedScript {
                candidate,
                path,
                root: root.clone(),
                layer: *layer,
            }
        }),
    )
}

/// Find the file a script step's `run` names, searching `layers` in order (as built by
/// [`script_search_layers`]).
///
/// - A `run` with an ending (`scripts/verify.sh`, `x.sh`) is exactly that file, as
///   always.
/// - A `run` that contains a `/` and has no ending (`scripts/verify`) finds
///   `scripts/verify` or `scripts/verify.<ending>`, for one ending in `exts` (the
///   defaults in [`SCRIPT_ENDINGS`] plus a host's extras; pass
///   `&ScriptExtensions::default()` for the defaults, or the run context's
///   `script_extensions()` so the answer is the run's).
///   In one folder the exact file wins over files with an ending; two files with an
///   ending are [`ScriptLookupError::Ambiguous`], naming both. Hidden files, folders,
///   and names with two endings (`verify.sh.bak`, `verify.test.sh`) never match. The
///   executable bit doesn't count, so the match is the same on every platform.
/// - The search roots decide first: the first root with any match wins, so a repo's
///   `verify.py` wins over a fallback root's `verify.sh`.
/// - Every match must stay inside its root, symlinks included
///   ([`ScriptLookupError::Invalid`] otherwise).
pub fn find_script(
    run: &str,
    layers: &[(PathBuf, ScriptLayer)],
    exts: &ScriptExtensions,
) -> Result<ResolvedScript, ScriptLookupError> {
    if Path::new(run).is_absolute() {
        return Err(ScriptLookupError::Absolute {
            run: run.to_string(),
        });
    }
    find_script_opt(run, layers, exts)?.ok_or_else(|| ScriptLookupError::NotFound {
        run: run.to_string(),
        searched: layers.iter().map(|(root, _)| root.join(run)).collect(),
    })
}

/// Returns the default skills directory (`$HOME/.claude/skills`), or `None`
/// if the `HOME` environment variable is not set.
///
/// Deprecated: a run doesn't search the skills dir, and neither does
/// `check_script_steps`, so nothing needs this path.
#[deprecated(
    since = "0.25.0",
    note = "a run doesn't search the skills dir, and check_script_steps doesn't either; nothing needs this path"
)]
pub fn default_skills_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|h| PathBuf::from(&h).join(".claude/skills"))
}

/// Build a resolver closure for the deprecated `validate_script_steps`.
///
/// The closure's `Err` is the whole message, the [`ScriptLookupError`] as text: an
/// absolute path, no match (with the paths searched), two matches by ending in one folder,
/// or a file that can't be used.
///
/// Deprecated: use [`make_layered_script_lookup`] with `check_script_steps`, which decide
/// each `run` as the run does (shell commands included) and report the file and layer each
/// step runs.
#[deprecated(
    since = "0.25.0",
    note = "use make_layered_script_lookup with check_script_steps, which decide each `run` as the run does"
)]
pub fn make_script_resolver(
    search_roots: Vec<PathBuf>,
) -> impl Fn(&str) -> Result<PathBuf, String> {
    move |run| {
        let root_refs: Vec<&Path> = search_roots.iter().map(|p| p.as_path()).collect();
        let error = if Path::new(run).is_absolute() {
            ScriptLookupError::Absolute {
                run: run.to_string(),
            }
        } else {
            match find_in_roots(run, &root_refs, &DEFAULT_SCRIPT_EXTENSIONS) {
                Ok(Some((_, candidate, _))) => return Ok(candidate),
                Ok(None) => ScriptLookupError::NotFound {
                    run: run.to_string(),
                    searched: script_search_paths(run, &root_refs)
                        .into_iter()
                        .map(|(_, candidate)| candidate)
                        .collect(),
                },
                Err(e) => e,
            }
        };
        Err(error.to_string())
    }
}

/// Whether `run` names a script file rather than a shell command: one token with no
/// whitespace or shell metacharacters, relative, and either containing a `/` or ending in
/// a common script extension. A miss for such a value fails visibly; anything else (`make`,
/// `echo hi`, `python3.11`, an absolute path) is left for the shell.
pub(crate) fn looks_like_script_path(run: &str) -> bool {
    const SCRIPT_EXTS: [&str; 7] = ["sh", "bash", "zsh", "py", "rb", "js", "pl"];
    if !is_plain_script_token(run) || !is_root_relative_script(run) {
        return false;
    }
    run.contains('/')
        || Path::new(run)
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| SCRIPT_EXTS.contains(&e))
}

/// The file a script step with this `run` executes, or `None` when `run` is left to the
/// shell as written. The one decision shared by the run and `check_script_steps`.
///
/// - A `run` with an ending, or without a `/`, that is present in `working_dir` runs as
///   written. It names that file only when it is relative and contains a `/`; otherwise
///   the shell searches `PATH`.
/// - Any other `run` is looked up in `layers`. A miss is an error for a `run` that is
///   looked up by ending or [`looks_like_script_path`], and a shell command otherwise.
pub(crate) fn resolve_run(
    run: &str,
    working_dir: &Path,
    layers: &[(PathBuf, ScriptLayer)],
    exts: &ScriptExtensions,
) -> Result<Option<ResolvedScript>, ScriptLookupError> {
    let by_ending = uses_ending_lookup(run);
    let written = working_dir.join(run);
    if !by_ending && written.exists() {
        let names_file = run.contains('/') && !Path::new(run).is_absolute();
        return Ok(names_file.then(|| ResolvedScript {
            path: written.canonicalize().unwrap_or_else(|_| written.clone()),
            candidate: written,
            root: working_dir.to_path_buf(),
            layer: ScriptLayer::Worktree,
        }));
    }
    match find_script_opt(run, layers, exts)? {
        None if by_ending || looks_like_script_path(run) => Err(ScriptLookupError::NotFound {
            run: run.to_string(),
            searched: layers.iter().map(|(root, _)| root.join(run)).collect(),
        }),
        found => Ok(found),
    }
}

/// The ordered script search roots shared by validation and run time, each with its
/// layer: `dir` and `dir/<config_dir>/scripts` for the worktree and the repo, then the
/// same pair for each fallback root (repo first, fallback after), then the skills dir
/// last.
pub fn script_search_layers(
    working_dir: &Path,
    repo_path: &Path,
    fallback: &FallbackRoots,
    config_dir: &Path,
    skills_dir: Option<&Path>,
) -> Vec<(PathBuf, ScriptLayer)> {
    let mut layers = Vec::new();
    for (dir, origin) in PipelineLayers::new(working_dir, repo_path, fallback).roots() {
        let layer = match origin {
            LayerOrigin::Worktree => ScriptLayer::Worktree,
            LayerOrigin::Repo => ScriptLayer::Repo,
            LayerOrigin::Fallback(i) => ScriptLayer::Fallback(i),
        };
        let scripts = dir.join(config_dir).join("scripts");
        layers.push((dir, layer));
        layers.push((scripts, layer));
    }
    layers.extend(skills_dir.map(|d| (d.to_path_buf(), ScriptLayer::Skills)));
    layers
}

/// The ordered script search roots shared by validation and run time: `dir` and
/// `dir/<config_dir>/scripts` for the worktree and the repo, then the same pair for each
/// fallback root (repo first, fallback after), then the skills dir last. The roots of
/// [`script_search_layers`], without their layers.
pub fn script_search_roots(
    working_dir: &Path,
    repo_path: &Path,
    fallback: &FallbackRoots,
    config_dir: &Path,
    skills_dir: Option<&Path>,
) -> Vec<PathBuf> {
    script_search_layers(working_dir, repo_path, fallback, config_dir, skills_dir)
        .into_iter()
        .map(|(root, _)| root)
        .collect()
}

/// Build a resolver closure for the deprecated `validate_script_steps` that searches the
/// worktree, repo and fallback roots, then `skills_dir` when one is given. The run doesn't
/// search a skills dir, so a script found only there passes this check and then fails the
/// run.
///
/// Deprecated: use [`make_layered_script_lookup`] with `check_script_steps`, which search
/// the same layers as the run (no skills dir) and decide each `run` as the run does.
#[deprecated(
    since = "0.25.0",
    note = "use make_layered_script_lookup with check_script_steps, which decide each `run` as the run does"
)]
pub fn make_layered_script_resolver(
    working_dir: &Path,
    repo_path: &Path,
    fallback: &FallbackRoots,
    config_dir: &Path,
    skills_dir: Option<&Path>,
) -> impl Fn(&str) -> Result<PathBuf, String> {
    #[allow(deprecated)]
    make_script_resolver(script_search_roots(
        working_dir,
        repo_path,
        fallback,
        config_dir,
        skills_dir,
    ))
}

/// Build a lookup closure for `check_script_steps` that decides each `run` as the run
/// does: the same layers (worktree, repo, fallback roots; the run doesn't search a skills
/// dir) and the same rules for what is a shell command. `Ok(Some(_))` is the file the
/// step runs, with its layer; `Ok(None)` is a `run` left to the shell.
///
/// `exts` is the endings a `run` without one may have; pass the run context's
/// `script_extensions()` so the check finds the file the run does, or
/// `&ScriptExtensions::default()` for the defaults in [`SCRIPT_ENDINGS`]. The closure
/// keeps its own copy.
pub fn make_layered_script_lookup(
    working_dir: &Path,
    repo_path: &Path,
    fallback: &FallbackRoots,
    config_dir: &Path,
    exts: &ScriptExtensions,
) -> impl Fn(&str) -> Result<Option<ResolvedScript>, ScriptLookupError> {
    let layers = script_search_layers(working_dir, repo_path, fallback, config_dir, None);
    let working_dir = working_dir.to_path_buf();
    let exts = exts.clone();
    move |run| resolve_run(run, &working_dir, &layers, &exts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_script_path_rejects_absolute_path_even_if_it_exists() {
        // /bin/sh exists on every Unix system the test runs on; it must still be
        // rejected because it lies outside the standard script search roots.
        let tmp = tempfile::tempdir().expect("tempdir");
        let wd = tmp.path();
        assert_eq!(resolve_script_path("/bin/sh", &[wd]), None);
    }

    #[test]
    fn resolve_script_path_rejects_traversal_back_into_search_root() {
        // A relative path that lexically escapes the search root via `..`
        // must be rejected (existing behavior; covered here to lock it in).
        let tmp = tempfile::tempdir().expect("tempdir");
        let wd = tmp.path();
        assert_eq!(resolve_script_path("../foo.sh", &[wd]), None);
    }

    #[test]
    #[allow(deprecated)]
    fn make_script_resolver_returns_explicit_error_for_absolute_path() {
        let resolver = make_script_resolver(vec![PathBuf::from("/tmp")]);
        let err = resolver("/etc/shadow").expect_err("absolute path must error");
        assert!(
            err.contains("absolute paths are not allowed"),
            "error should explain why absolute paths fail; got: {err}"
        );
    }

    #[test]
    #[allow(deprecated)]
    fn layered_resolver_finds_fallback_script_and_repo_shadows_it() {
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(base.path().join(".conductor/scripts")).unwrap();
        std::fs::write(base.path().join(".conductor/scripts/x.sh"), "").unwrap();
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let resolver = make_layered_script_resolver(
            repo.path(),
            repo.path(),
            &fb,
            Path::new(".conductor"),
            None,
        );
        let hit = resolver("x.sh").unwrap();
        assert!(hit.starts_with(base.path().canonicalize().unwrap()));

        std::fs::create_dir_all(repo.path().join(".conductor/scripts")).unwrap();
        std::fs::write(repo.path().join(".conductor/scripts/x.sh"), "").unwrap();
        let hit = resolver("x.sh").unwrap();
        assert!(hit.starts_with(repo.path()));
        assert!(resolver("../x.sh").is_err());
    }

    fn touch(root: &Path, rel: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, "#!/bin/sh\n").unwrap();
    }

    #[test]
    fn checked_absolute_and_dotdot_are_none() {
        let tmp = tempfile::tempdir().unwrap();
        let roots = [tmp.path()];
        assert_eq!(resolve_script_path_checked("/bin/sh", &roots), Ok(None));
        assert_eq!(resolve_script_path_checked("../x.sh", &roots), Ok(None));
        assert_eq!(resolve_script_path_checked("a/../x.sh", &roots), Ok(None));
    }

    #[test]
    fn checked_no_root_has_the_file_is_none() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_script_path_checked("x.sh", &[a.path(), b.path()]),
            Ok(None)
        );
    }

    #[test]
    fn checked_first_root_wins_and_returns_canonical_path() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        touch(a.path(), "x.sh");
        touch(b.path(), "x.sh");
        let hit = resolve_script_path_checked("x.sh", &[a.path(), b.path()])
            .unwrap()
            .unwrap();
        assert_eq!(hit, a.path().join("x.sh").canonicalize().unwrap());
        // Only the later root has it: that one is found.
        let c = tempfile::tempdir().unwrap();
        let hit = resolve_script_path_checked("x.sh", &[c.path(), b.path()])
            .unwrap()
            .unwrap();
        assert_eq!(hit, b.path().join("x.sh").canonicalize().unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn checked_symlink_escaping_its_root_is_an_error() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        touch(outside.path(), "evil.sh");
        std::os::unix::fs::symlink(outside.path().join("evil.sh"), root.path().join("x.sh"))
            .unwrap();
        let err = resolve_script_path_checked("x.sh", &[root.path()]).unwrap_err();
        assert!(err.contains("escapes the base directory"), "got: {err}");
        assert!(err.contains("x.sh"), "got: {err}");
        // The unchecked variant refuses it too.
        assert_eq!(resolve_script_path("x.sh", &[root.path()]), None);
    }

    #[cfg(unix)]
    #[test]
    fn checked_dangling_symlink_is_an_error_naming_the_path() {
        // Pinned: a candidate that is present but unresolvable fails visibly instead of
        // being skipped to a later root.
        let root = tempfile::tempdir().unwrap();
        let later = tempfile::tempdir().unwrap();
        touch(later.path(), "x.sh");
        std::os::unix::fs::symlink(root.path().join("gone.sh"), root.path().join("x.sh")).unwrap();
        let err = resolve_script_path_checked("x.sh", &[root.path(), later.path()]).unwrap_err();
        assert!(err.contains("could not be resolved"), "got: {err}");
        assert!(err.contains("x.sh"), "got: {err}");
    }

    // ---- lookup by name without the ending (#389) ----

    fn layers(roots: &[(&Path, ScriptLayer)]) -> Vec<(PathBuf, ScriptLayer)> {
        roots.iter().map(|(p, l)| (p.to_path_buf(), *l)).collect()
    }

    fn found_name(r: &ResolvedScript) -> String {
        r.candidate
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn name_without_ending_finds_sh_py_or_exact_file() {
        for name in ["x.sh", "x.py", "x"] {
            let root = tempfile::tempdir().unwrap();
            touch(root.path(), &format!("scripts/{name}"));
            let hit = find_script(
                "scripts/x",
                &layers(&[(root.path(), ScriptLayer::Worktree)]),
                &ScriptExtensions::default(),
            )
            .unwrap();
            assert_eq!(found_name(&hit), name);
            assert_eq!(
                hit.path,
                root.path()
                    .join("scripts")
                    .join(name)
                    .canonicalize()
                    .unwrap()
            );
            assert_eq!(hit.layer, ScriptLayer::Worktree);
        }
    }

    #[test]
    fn exact_file_wins_over_ending_matches_in_one_folder() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x");
        touch(root.path(), "scripts/x.sh");
        touch(root.path(), "scripts/x.py");
        let hit = find_script(
            "scripts/x",
            &layers(&[(root.path(), ScriptLayer::Repo)]),
            &ScriptExtensions::default(),
        )
        .unwrap();
        assert_eq!(found_name(&hit), "x");
    }

    #[test]
    fn earlier_layer_wins_over_later_layer_whatever_the_ending() {
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        touch(repo.path(), "scripts/x.py");
        touch(base.path(), "scripts/x.sh");
        touch(base.path(), "scripts/x");
        let hit = find_script(
            "scripts/x",
            &layers(&[
                (repo.path(), ScriptLayer::Repo),
                (base.path(), ScriptLayer::Fallback(0)),
            ]),
            &ScriptExtensions::default(),
        )
        .unwrap();
        assert_eq!(found_name(&hit), "x.py");
        assert_eq!(hit.layer, ScriptLayer::Repo);
        assert_eq!(hit.root, repo.path());

        // Without the repo's file, the fallback's exact file wins over its `x.sh`.
        std::fs::remove_file(repo.path().join("scripts/x.py")).unwrap();
        let hit = find_script(
            "scripts/x",
            &layers(&[
                (repo.path(), ScriptLayer::Repo),
                (base.path(), ScriptLayer::Fallback(0)),
            ]),
            &ScriptExtensions::default(),
        )
        .unwrap();
        assert_eq!(found_name(&hit), "x");
        assert_eq!(hit.layer, ScriptLayer::Fallback(0));
    }

    #[test]
    #[allow(deprecated)]
    fn two_ending_matches_are_ambiguous_and_name_both() {
        let root = tempfile::tempdir().unwrap();
        let later = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x.sh");
        touch(root.path(), "scripts/x.py");
        touch(later.path(), "scripts/x.rb");
        let err = find_script(
            "scripts/x",
            &layers(&[
                (root.path(), ScriptLayer::Worktree),
                (later.path(), ScriptLayer::Repo),
            ]),
            &ScriptExtensions::default(),
        )
        .unwrap_err();
        assert!(
            matches!(&err, ScriptLookupError::Ambiguous { matches, .. } if matches.len() == 2),
            "{err:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains("x.sh") && msg.contains("x.py"), "{msg}");
        assert!(!msg.contains("x.rb"), "{msg}");
        // The string APIs report it too.
        let roots = [root.path(), later.path()];
        let checked = resolve_script_path_checked("scripts/x", &roots).unwrap_err();
        assert!(
            checked.contains("x.sh") && checked.contains("x.py"),
            "{checked}"
        );
        assert_eq!(resolve_script_path("scripts/x", &roots), None);
        let resolver = make_script_resolver(vec![root.path().into(), later.path().into()]);
        let err = resolver("scripts/x").unwrap_err();
        assert!(err.contains("x.sh") && err.contains("x.py"), "{err}");
    }

    #[test]
    fn backup_hidden_data_files_and_folders_never_match() {
        let root = tempfile::tempdir().unwrap();
        for name in [
            "x.sh.bak",
            "x.test.sh",
            ".x.sh",
            "x.md",
            "x.toml",
            "x.json",
            "x.yaml",
            "x.",
            "xy.sh",
        ] {
            touch(root.path(), &format!("scripts/{name}"));
        }
        std::fs::create_dir_all(root.path().join("scripts/x.sh")).unwrap();
        let l = layers(&[(root.path(), ScriptLayer::Worktree)]);
        let err = find_script("scripts/x", &l, &ScriptExtensions::default()).unwrap_err();
        assert!(matches!(err, ScriptLookupError::NotFound { .. }), "{err:?}");

        // A folder named exactly `x` is skipped too, and the real script still found.
        std::fs::create_dir_all(root.path().join("scripts/x")).unwrap();
        touch(root.path(), "scripts/x.py");
        let hit = find_script("scripts/x", &l, &ScriptExtensions::default()).unwrap();
        assert_eq!(found_name(&hit), "x.py");
    }

    #[test]
    fn ending_is_case_insensitive() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x.PY");
        let hit = find_script(
            "scripts/x",
            &layers(&[(root.path(), ScriptLayer::Worktree)]),
            &ScriptExtensions::default(),
        )
        .unwrap();
        assert_eq!(found_name(&hit), "x.PY");
    }

    #[cfg(unix)]
    #[test]
    fn ending_match_symlink_escaping_its_root_is_an_error() {
        let root = tempfile::tempdir().unwrap();
        let later = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        touch(outside.path(), "evil.sh");
        touch(later.path(), "scripts/x.sh");
        std::fs::create_dir_all(root.path().join("scripts")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("evil.sh"),
            root.path().join("scripts/x.sh"),
        )
        .unwrap();
        let err = find_script(
            "scripts/x",
            &layers(&[
                (root.path(), ScriptLayer::Worktree),
                (later.path(), ScriptLayer::Repo),
            ]),
            &ScriptExtensions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, ScriptLookupError::Invalid(_)), "{err:?}");
        assert!(
            err.to_string().contains("escapes the base directory"),
            "{err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn ending_match_symlink_inside_its_root_is_found() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "lib/real.py");
        std::fs::create_dir_all(root.path().join("scripts")).unwrap();
        std::os::unix::fs::symlink(
            root.path().join("lib/real.py"),
            root.path().join("scripts/x.py"),
        )
        .unwrap();
        let hit = find_script(
            "scripts/x",
            &layers(&[(root.path(), ScriptLayer::Worktree)]),
            &ScriptExtensions::default(),
        )
        .unwrap();
        assert_eq!(found_name(&hit), "x.py");
        assert_eq!(
            hit.path,
            root.path().join("lib/real.py").canonicalize().unwrap()
        );
    }

    #[test]
    fn name_with_an_ending_is_exact_only() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x.sh.py");
        let l = layers(&[(root.path(), ScriptLayer::Worktree)]);
        assert!(matches!(
            find_script("scripts/x.sh", &l, &ScriptExtensions::default()),
            Err(ScriptLookupError::NotFound { .. })
        ));
        touch(root.path(), "scripts/x.sh");
        let hit = find_script("scripts/x.sh", &l, &ScriptExtensions::default()).unwrap();
        assert_eq!(found_name(&hit), "x.sh");
    }

    #[test]
    fn name_without_a_slash_gets_no_ending_lookup() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "make.py");
        touch(root.path(), "x.sh");
        let l = layers(&[(root.path(), ScriptLayer::Worktree)]);
        assert!(matches!(
            find_script("make", &l, &ScriptExtensions::default()),
            Err(ScriptLookupError::NotFound { .. })
        ));
        assert!(matches!(
            find_script("x", &l, &ScriptExtensions::default()),
            Err(ScriptLookupError::NotFound { .. })
        ));
        assert!(!uses_ending_lookup("make"));
        assert!(!uses_ending_lookup("echo hi"));
        assert!(!uses_ending_lookup("scripts/x.sh"));
        assert!(!uses_ending_lookup("scripts/.x"));
        assert!(!uses_ending_lookup("scripts/"));
        assert!(!uses_ending_lookup("../scripts/x"));
        assert!(!uses_ending_lookup("/abs/scripts/x"));
        assert!(uses_ending_lookup("scripts/x"));
        assert!(uses_ending_lookup(".conductor/scripts/verify"));
    }

    #[test]
    fn absolute_run_is_its_own_error() {
        let root = tempfile::tempdir().unwrap();
        let err = find_script(
            "/bin/sh",
            &layers(&[(root.path(), ScriptLayer::Worktree)]),
            &ScriptExtensions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, ScriptLookupError::Absolute { .. }), "{err:?}");
    }

    #[test]
    fn search_roots_are_the_layers_without_their_layers() {
        let wt = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let skills = tempfile::tempdir().unwrap();
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let config = Path::new(".conductor");
        let layers = script_search_layers(wt.path(), repo.path(), &fb, config, Some(skills.path()));
        let roots = script_search_roots(wt.path(), repo.path(), &fb, config, Some(skills.path()));
        assert_eq!(
            layers.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            roots
        );
        let labels: Vec<String> = layers.iter().map(|(_, l)| l.label()).collect();
        assert_eq!(
            labels,
            [
                "worktree",
                "worktree",
                "repo",
                "repo",
                "fallback:0",
                "fallback:0",
                "skills"
            ]
        );
    }

    #[test]
    fn layered_lookup_reports_the_file_and_layer() {
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        touch(base.path(), ".conductor/scripts/verify.py");
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let lookup = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            Path::new(".conductor"),
            &ScriptExtensions::default(),
        );
        let hit = lookup(".conductor/scripts/verify")
            .unwrap()
            .expect("a script name, not a shell command");
        assert_eq!(hit.layer, ScriptLayer::Fallback(0));
        assert_eq!(
            hit.path,
            base.path()
                .join(".conductor/scripts/verify.py")
                .canonicalize()
                .unwrap()
        );
    }

    // ---- extra script endings a host adds (#412) ----

    fn kts() -> ScriptExtensions {
        ScriptExtensions::with_extras(["kts"]).unwrap()
    }

    #[test]
    fn with_extras_lowercases_and_skips_repeats_and_defaults() {
        let exts = ScriptExtensions::with_extras(["KTS", "sh", "SH", "kts", "nim"]).unwrap();
        assert_eq!(exts.extras(), ["kts".to_string(), "nim".to_string()]);
        assert!(exts.contains("kts") && exts.contains("KTS") && exts.contains("Sh"));
        assert!(!exts.contains("foo"));
        let all: Vec<&str> = exts.iter().collect();
        let mut want: Vec<&str> = SCRIPT_ENDINGS.to_vec();
        want.extend(["kts", "nim"]);
        assert_eq!(all, want);
        assert_eq!(exts.to_string(), want.join(" "));

        let default = ScriptExtensions::default();
        assert!(default.extras().is_empty());
        assert_eq!(default.to_string(), SCRIPT_ENDINGS.join(" "));
        assert_eq!(default, DEFAULT_SCRIPT_EXTENSIONS);
        assert_eq!(ScriptExtensions::with_extras(["SH"]).unwrap(), default);
    }

    #[test]
    fn empty_extra_is_refused() {
        let err = ScriptExtensions::with_extras(["kts", ""]).unwrap_err();
        assert_eq!(err, ScriptExtensionError::Empty);
        assert!(err.to_string().contains("''"), "{err}");
    }

    #[test]
    fn extra_with_a_dot_is_refused_naming_it() {
        let err = ScriptExtensions::with_extras([".kts"]).unwrap_err();
        assert_eq!(
            err,
            ScriptExtensionError::HasDot {
                value: ".kts".into()
            }
        );
        assert!(err.to_string().contains("'.kts'"), "{err}");
    }

    #[test]
    fn extra_with_a_slash_is_refused_naming_it() {
        let err = ScriptExtensions::with_extras(["a/b"]).unwrap_err();
        assert_eq!(
            err,
            ScriptExtensionError::HasSlash {
                value: "a/b".into()
            }
        );
        assert!(err.to_string().contains("'a/b'"), "{err}");
    }

    #[test]
    fn extra_with_whitespace_is_refused_naming_it() {
        let err = ScriptExtensions::with_extras(["k ts"]).unwrap_err();
        assert_eq!(
            err,
            ScriptExtensionError::HasWhitespace {
                value: "k ts".into()
            }
        );
        assert!(err.to_string().contains("\"k ts\""), "{err}");
        let err = ScriptExtensions::with_extras(["k\tts"]).unwrap_err();
        assert_eq!(
            err,
            ScriptExtensionError::HasWhitespace {
                value: "k\tts".into()
            }
        );
        assert!(err.to_string().contains("\"k\\tts\""), "{err}");
    }

    #[test]
    fn an_extra_ending_resolves_and_is_not_found_without_it() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x.kts");
        let l = layers(&[(root.path(), ScriptLayer::Worktree)]);
        let hit = find_script("scripts/x", &l, &kts()).unwrap();
        assert_eq!(found_name(&hit), "x.kts");
        let err = find_script("scripts/x", &l, &ScriptExtensions::default()).unwrap_err();
        assert!(matches!(err, ScriptLookupError::NotFound { .. }), "{err:?}");
        // The default-list string functions don't see the extra.
        assert_eq!(resolve_script_path("scripts/x", &[root.path()]), None);
    }

    #[test]
    fn extras_only_add_every_default_still_resolves() {
        let exts = kts();
        for ending in SCRIPT_ENDINGS {
            let root = tempfile::tempdir().unwrap();
            touch(root.path(), &format!("scripts/x.{ending}"));
            touch(root.path(), "scripts/x.foo");
            let hit = find_script(
                "scripts/x",
                &layers(&[(root.path(), ScriptLayer::Worktree)]),
                &exts,
            )
            .unwrap();
            assert_eq!(found_name(&hit), format!("x.{ending}"));
        }
        // A file whose ending is on neither list is ignored.
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x.foo");
        let err = find_script(
            "scripts/x",
            &layers(&[(root.path(), ScriptLayer::Worktree)]),
            &exts,
        )
        .unwrap_err();
        assert!(matches!(err, ScriptLookupError::NotFound { .. }), "{err:?}");
    }

    #[test]
    fn a_default_and_an_extra_match_in_one_folder_are_ambiguous() {
        let root = tempfile::tempdir().unwrap();
        touch(root.path(), "scripts/x.sh");
        touch(root.path(), "scripts/x.kts");
        let l = layers(&[(root.path(), ScriptLayer::Worktree)]);
        let err = find_script("scripts/x", &l, &kts()).unwrap_err();
        assert!(
            matches!(&err, ScriptLookupError::Ambiguous { matches, .. } if matches.len() == 2),
            "{err:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains("x.sh") && msg.contains("x.kts"), "{msg}");
        // Without the extra, only `x.sh` matches.
        let hit = find_script("scripts/x", &l, &ScriptExtensions::default()).unwrap();
        assert_eq!(found_name(&hit), "x.sh");
    }

    #[test]
    fn layered_lookup_uses_the_extras_it_was_given() {
        let repo = tempfile::tempdir().unwrap();
        touch(repo.path(), ".conductor/scripts/verify.kts");
        let fb = FallbackRoots::default();
        let config = Path::new(".conductor");
        let with = make_layered_script_lookup(repo.path(), repo.path(), &fb, config, &kts());
        let hit = with(".conductor/scripts/verify").unwrap().unwrap();
        assert_eq!(found_name(&hit), "verify.kts");
        let without = make_layered_script_lookup(
            repo.path(),
            repo.path(),
            &fb,
            config,
            &ScriptExtensions::default(),
        );
        assert!(matches!(
            without(".conductor/scripts/verify"),
            Err(ScriptLookupError::NotFound { .. })
        ));
    }
}
