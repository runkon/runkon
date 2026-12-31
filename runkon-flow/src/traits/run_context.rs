use crate::dsl::ScriptExtensions;
use crate::lookup::FallbackRoots;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicBool, Arc};

/// Abstraction over the per-run context consumed by executors and prompt builders.
///
/// # Stability
///
/// This trait is **alpha-unstable**. Method signatures may change in a minor
/// version while the crate is pre-1.0. Do not implement outside of this
/// workspace without pinning to an exact version.
pub trait RunContext: Send + Sync {
    /// Returns the subset of variables that the engine injects from run metadata.
    fn injected_variables(&self) -> HashMap<&'static str, String>;

    /// Absolute path to the working directory for this run.
    fn working_dir(&self) -> &Path;

    /// Working directory as an owned `String` (convenience over `to_string_lossy`).
    fn working_dir_str(&self) -> String {
        self.working_dir().to_string_lossy().into_owned()
    }

    /// Look up a single injected variable by key.
    ///
    /// Default impl calls `injected_variables()` and removes the matching value.
    /// Impls with a persistent internal map (e.g. `WorktreeRunContext`) should
    /// override this to avoid the full map allocation.
    fn get(&self, key: &str) -> Option<String> {
        self.injected_variables().remove(key)
    }

    /// Unique ID for this workflow run (matches the `workflow_runs.id` row).
    fn run_id(&self) -> &str;

    /// Name of the workflow being executed (matches `WorkflowDef::name`).
    fn workflow_name(&self) -> &str;

    /// Parent workflow run ID, or `None` for top-level runs.
    fn parent_run_id(&self) -> Option<&str> {
        None
    }

    /// Cooperative shutdown signal shared with the workflow engine.
    ///
    /// Harnesses without cancellation support return `None`.
    fn shutdown(&self) -> Option<&Arc<AtomicBool>> {
        None
    }

    /// The repository root searched after the working directory (the worktree). Defaults
    /// to the working directory, which is right when the run is not in a separate worktree.
    fn repo_path(&self) -> &Path {
        self.working_dir()
    }

    /// Config directory (relative to each root) that holds `scripts/` and the other
    /// pipeline subdirs. Defaults to `.conductor`.
    fn config_dir(&self) -> &Path {
        Path::new(".conductor")
    }

    /// Pipeline roots searched after the worktree and repo for every pipeline file
    /// (agents, prompt snippets, scripts, workflows, schemas). Empty by default.
    ///
    /// A host sets this once; `call workflow` children share the parent's run context,
    /// so they resolve through the same layers.
    fn fallback_roots(&self) -> &FallbackRoots {
        FallbackRoots::empty()
    }

    /// The endings a script step's `run` without one (`scripts/verify`) may have: the
    /// defaults in [`SCRIPT_ENDINGS`](crate::dsl::SCRIPT_ENDINGS) unless the host adds
    /// extras ([`ScriptExtensions::with_extras`]). Every script step also sees the list in
    /// `RUNKON_SCRIPT_EXTENSIONS`.
    ///
    /// A host that overrides this should pass the same value to
    /// [`make_layered_script_lookup`](crate::dsl::make_layered_script_lookup), so its
    /// check agrees with the run.
    fn script_extensions(&self) -> &ScriptExtensions {
        &crate::dsl::DEFAULT_SCRIPT_EXTENSIONS
    }

    /// The executable that scripts call to report events. `None`, the default,
    /// leaves `RUNKON_EVENT` unset.
    ///
    /// It is one path without arguments, since scripts call it as one word: typically the
    /// host's own binary, through a link named `runkon-event`, which calls
    /// [`runkon_events::command::run`]. Every script step's attempt gets it in
    /// `RUNKON_EVENT`; a step's `env`, the inputs and the env provider can't change it.
    fn event_command(&self) -> Option<PathBuf> {
        None
    }
}

/// No-op `RunContext` implementation for tests.
///
/// Returns an empty injected-variables map and `/tmp` as the working directory
/// by default. Use [`NoopRunContext::with_vars`] to inject specific values.
///
/// Only available when the `test-utils` feature is enabled or in `#[cfg(test)]`
/// contexts. Do not use in production code.
#[cfg(any(test, feature = "test-utils"))]
pub struct NoopRunContext {
    vars: HashMap<&'static str, String>,
    working_dir: PathBuf,
    run_id: String,
    workflow_name: String,
    fallback_roots: FallbackRoots,
    repo_path: Option<PathBuf>,
    config_dir: Option<PathBuf>,
    script_extensions: ScriptExtensions,
    event_command: Option<PathBuf>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Default for NoopRunContext {
    fn default() -> Self {
        Self {
            vars: HashMap::new(),
            working_dir: PathBuf::from("/tmp"),
            run_id: "noop-run".to_string(),
            workflow_name: "noop-wf".to_string(),
            fallback_roots: FallbackRoots::default(),
            repo_path: None,
            config_dir: None,
            script_extensions: ScriptExtensions::default(),
            event_command: None,
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl NoopRunContext {
    /// Build a `NoopRunContext` with the given variable overrides.
    pub fn with_vars(vars: HashMap<&'static str, String>) -> Self {
        Self {
            vars,
            ..Self::default()
        }
    }

    /// Set a specific working directory.
    pub fn with_working_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.working_dir = dir.into();
        self
    }

    /// Set the fallback roots returned by `fallback_roots()`.
    pub fn with_fallback_roots(mut self, roots: FallbackRoots) -> Self {
        self.fallback_roots = roots;
        self
    }

    /// Set the repo path returned by `repo_path()` (defaults to the working directory).
    pub fn with_repo_path(mut self, dir: impl Into<PathBuf>) -> Self {
        self.repo_path = Some(dir.into());
        self
    }

    /// Set the config dir returned by `config_dir()` (defaults to `.conductor`).
    pub fn with_config_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.config_dir = Some(dir.into());
        self
    }

    /// Set the endings returned by `script_extensions()` (defaults to
    /// [`SCRIPT_ENDINGS`](crate::dsl::SCRIPT_ENDINGS)).
    pub fn with_script_extensions(mut self, exts: ScriptExtensions) -> Self {
        self.script_extensions = exts;
        self
    }

    /// Set the path returned by `event_command()` (defaults to `None`).
    pub fn with_event_command(mut self, path: impl Into<PathBuf>) -> Self {
        self.event_command = Some(path.into());
        self
    }

    /// Override the run ID returned by `run_id()`.
    pub fn with_run_id(mut self, id: impl Into<String>) -> Self {
        self.run_id = id.into();
        self
    }

    /// Override the workflow name returned by `workflow_name()`.
    pub fn with_workflow_name(mut self, name: impl Into<String>) -> Self {
        self.workflow_name = name.into();
        self
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl RunContext for NoopRunContext {
    fn injected_variables(&self) -> HashMap<&'static str, String> {
        self.vars.clone()
    }

    fn working_dir(&self) -> &Path {
        if self.working_dir == PathBuf::default() {
            Path::new("/tmp")
        } else {
            &self.working_dir
        }
    }

    fn get(&self, key: &str) -> Option<String> {
        self.vars.get(key).cloned()
    }

    fn run_id(&self) -> &str {
        &self.run_id
    }

    fn workflow_name(&self) -> &str {
        &self.workflow_name
    }

    fn parent_run_id(&self) -> Option<&str> {
        None
    }

    fn shutdown(&self) -> Option<&Arc<AtomicBool>> {
        None
    }

    fn repo_path(&self) -> &Path {
        self.repo_path
            .as_deref()
            .unwrap_or_else(|| self.working_dir())
    }

    fn config_dir(&self) -> &Path {
        self.config_dir
            .as_deref()
            .unwrap_or(Path::new(".conductor"))
    }

    fn fallback_roots(&self) -> &FallbackRoots {
        &self.fallback_roots
    }

    fn script_extensions(&self) -> &ScriptExtensions {
        &self.script_extensions
    }

    fn event_command(&self) -> Option<PathBuf> {
        self.event_command.clone()
    }
}
