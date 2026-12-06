use std::path::PathBuf;
use std::sync::Arc;

use crate::dsl::parse_workflow_file;
use crate::dsl::WorkflowDef;
use crate::engine_error::EngineError;
use crate::traits::workflow_resolver::WorkflowResolver;

pub struct DirectoryWorkflowResolver {
    root: PathBuf,
    fallback_dirs: Vec<PathBuf>,
}

impl DirectoryWorkflowResolver {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            fallback_dirs: Vec::new(),
        }
    }

    /// Also search these workflow directories, in order, after the primary root.
    ///
    /// The primary root wins on a name collision. A file found in a fallback dir is
    /// canonicalized and must stay inside that dir (symlinks included); an escape is
    /// an `EngineError::Workflow`. The primary root keeps its existing behaviour.
    pub fn with_fallback_dirs(
        mut self,
        dirs: impl IntoIterator<Item = impl Into<PathBuf>>,
    ) -> Self {
        self.fallback_dirs = dirs.into_iter().map(Into::into).collect();
        self
    }
}

impl WorkflowResolver for DirectoryWorkflowResolver {
    fn resolve(&self, name: &str) -> Result<Arc<WorkflowDef>, EngineError> {
        if !name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '_')
        {
            return Err(EngineError::WorkflowNotFound(name.to_string()));
        }
        let filename = format!("{name}.wf");
        let path = self.root.join(&filename);
        if path.exists() {
            return parse_workflow_file(&path)
                .map(Arc::new)
                .map_err(EngineError::Workflow);
        }
        for dir in &self.fallback_dirs {
            let candidate = dir.join(&filename);
            if !candidate.exists() {
                continue;
            }
            let canonical_dir = dir.canonicalize().map_err(|e| {
                EngineError::Workflow(format!(
                    "Failed to canonicalize workflow dir '{}': {e}",
                    dir.display()
                ))
            })?;
            let canonical = candidate.canonicalize().map_err(|e| {
                EngineError::Workflow(format!(
                    "Workflow file '{}' could not be resolved: {e}",
                    candidate.display()
                ))
            })?;
            if !canonical.starts_with(&canonical_dir) {
                return Err(EngineError::Workflow(format!(
                    "Workflow path '{}' escapes the base directory — path traversal is not allowed",
                    candidate.display()
                )));
            }
            return parse_workflow_file(&canonical)
                .map(Arc::new)
                .map_err(EngineError::Workflow);
        }
        Err(EngineError::WorkflowNotFound(name.to_string()))
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn write_wf(dir: &std::path::Path, name: &str, content: &str) {
        std::fs::write(dir.join(format!("{name}.wf")), content).unwrap();
    }

    #[test]
    fn resolves_valid_workflow() {
        let dir = tempfile::TempDir::new().unwrap();
        write_wf(dir.path(), "deploy", "workflow deploy {\n}");
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let def = resolver.resolve("deploy").unwrap();
        assert_eq!(def.name, "deploy");
    }

    #[test]
    fn returns_not_found_for_missing_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let err = resolver.resolve("missing").unwrap_err();
        assert!(matches!(err, EngineError::WorkflowNotFound(n) if n == "missing"));
    }

    #[test]
    fn returns_not_found_for_invalid_chars_slash() {
        let dir = tempfile::TempDir::new().unwrap();
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let err = resolver.resolve("foo/bar").unwrap_err();
        assert!(matches!(err, EngineError::WorkflowNotFound(n) if n == "foo/bar"));
    }

    #[test]
    fn returns_not_found_for_dot_dot() {
        let dir = tempfile::TempDir::new().unwrap();
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let err = resolver.resolve("..").unwrap_err();
        assert!(matches!(err, EngineError::WorkflowNotFound(_)));
    }

    #[test]
    fn returns_not_found_for_name_with_spaces() {
        let dir = tempfile::TempDir::new().unwrap();
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let err = resolver.resolve("foo bar").unwrap_err();
        assert!(matches!(err, EngineError::WorkflowNotFound(_)));
    }

    #[test]
    fn returns_workflow_error_for_invalid_content() {
        let dir = tempfile::TempDir::new().unwrap();
        write_wf(dir.path(), "bad", "this is not valid wf syntax @@@@");
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let err = resolver.resolve("bad").unwrap_err();
        assert!(matches!(err, EngineError::Workflow(_)));
    }

    #[test]
    fn accepts_hyphens_and_underscores_in_name() {
        let dir = tempfile::TempDir::new().unwrap();
        write_wf(dir.path(), "my-flow_v2", "workflow my-flow_v2 {\n}");
        let resolver = DirectoryWorkflowResolver::new(dir.path());
        let def = resolver.resolve("my-flow_v2").unwrap();
        assert_eq!(def.name, "my-flow_v2");
    }

    #[test]
    fn fallback_dir_resolves_missing_and_primary_shadows() {
        let primary = tempfile::TempDir::new().unwrap();
        let base = tempfile::TempDir::new().unwrap();
        write_wf(base.path(), "child", "workflow child {\n}");
        write_wf(base.path(), "both", "workflow base_both {\n}");
        write_wf(primary.path(), "both", "workflow both {\n}");
        let resolver =
            DirectoryWorkflowResolver::new(primary.path()).with_fallback_dirs([base.path()]);
        assert_eq!(resolver.resolve("child").unwrap().name, "child");
        assert_eq!(resolver.resolve("both").unwrap().name, "both");
        assert!(matches!(
            resolver.resolve("nope").unwrap_err(),
            EngineError::WorkflowNotFound(_)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn fallback_dir_symlink_escape_is_a_workflow_error() {
        let primary = tempfile::TempDir::new().unwrap();
        let base = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        write_wf(outside.path(), "evil", "workflow evil {\n}");
        std::os::unix::fs::symlink(outside.path().join("evil.wf"), base.path().join("evil.wf"))
            .unwrap();
        let resolver =
            DirectoryWorkflowResolver::new(primary.path()).with_fallback_dirs([base.path()]);
        let err = resolver.resolve("evil").unwrap_err();
        assert!(
            matches!(&err, EngineError::Workflow(m) if m.contains("escapes")),
            "{err:?}"
        );
    }
}
