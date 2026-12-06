//! Path resolution utilities for workflow script steps.

use crate::lookup::{FallbackRoots, PipelineLayers};
use std::path::{Path, PathBuf};

fn path_is_within_dir(dir: &Path, file: &Path) -> bool {
    match (dir.canonicalize(), file.canonicalize()) {
        (Ok(canon_dir), Ok(canon_file)) => canon_file.starts_with(&canon_dir),
        _ => false,
    }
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

/// Resolve a script name to an existing path using the provided search roots.
///
/// Absolute paths are rejected unconditionally: a workflow `run:` value that
/// resolves outside the supplied search roots cannot be executed, even if it
/// exists on disk. This blocks a hostile `.wf` file from invoking arbitrary
/// system binaries via `run: /etc/shadow` or similar.
pub fn resolve_script_path(run: &str, search_roots: &[&Path]) -> Option<PathBuf> {
    if Path::new(run).is_absolute() {
        return None;
    }
    if run.contains("..") {
        return None;
    }
    let pairs = script_search_paths(run, search_roots);
    for (root, candidate) in &pairs {
        if candidate.exists() && path_is_within_dir(root, candidate) {
            return Some(candidate.clone());
        }
    }
    None
}

/// Like [`resolve_script_path`], but a candidate that exists and cannot be validated
/// (it cannot be canonicalized, or it escapes its root through a symlink) is an `Err`
/// naming the path, not a silent skip. `Ok(None)` means no root has the file.
pub fn resolve_script_path_checked(
    run: &str,
    search_roots: &[&Path],
) -> Result<Option<PathBuf>, String> {
    if Path::new(run).is_absolute() || run.contains("..") {
        return Ok(None);
    }
    for (root, candidate) in script_search_paths(run, search_roots) {
        if !candidate.exists() {
            continue;
        }
        let canonical = candidate.canonicalize().map_err(|e| {
            format!(
                "script '{}' could not be resolved: {e}",
                candidate.display()
            )
        })?;
        let canonical_root = root
            .canonicalize()
            .map_err(|e| format!("Failed to canonicalize base '{}': {e}", root.display()))?;
        if !canonical.starts_with(&canonical_root) {
            return Err(format!(
                "script '{}' escapes the base directory '{}' — path traversal is not allowed",
                candidate.display(),
                root.display()
            ));
        }
        return Ok(Some(canonical));
    }
    Ok(None)
}

/// Returns the default skills directory (`$HOME/.claude/skills`), or `None`
/// if the `HOME` environment variable is not set.
pub fn default_skills_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|h| PathBuf::from(&h).join(".claude/skills"))
}

/// Build a resolver closure suitable for passing to `validate_script_steps`.
pub fn make_script_resolver(
    search_roots: Vec<PathBuf>,
) -> impl Fn(&str) -> Result<PathBuf, String> {
    move |run| {
        let root_refs: Vec<&Path> = search_roots.iter().map(|p| p.as_path()).collect();
        resolve_script_path(run, &root_refs).ok_or_else(|| {
            if Path::new(run).is_absolute() {
                format!(
                    "absolute paths are not allowed in `run:` (got '{run}'); use a path relative to the configured search roots"
                )
            } else {
                let pairs = script_search_paths(run, &root_refs);
                let searched: Vec<String> =
                    pairs.iter().map(|(_, c)| c.display().to_string()).collect();
                searched.join(", ")
            }
        })
    }
}

/// The ordered script search roots shared by validation and run time: `dir` and
/// `dir/<config_dir>/scripts` for the worktree and the repo, then the same pair for each
/// fallback root (repo first, fallback after), then the skills dir last.
pub fn script_search_roots(
    working_dir: &Path,
    repo_path: &Path,
    fallback: &FallbackRoots,
    config_dir: &Path,
    skills_dir: Option<&Path>,
) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    for (dir, _) in PipelineLayers::new(working_dir, repo_path, fallback).roots() {
        let scripts = dir.join(config_dir).join("scripts");
        roots.push(dir);
        roots.push(scripts);
    }
    roots.extend(skills_dir.map(Path::to_path_buf));
    roots
}

/// Build a resolver closure for `validate_script_steps` that searches the same layers
/// as the run: worktree, repo, fallback roots, then the skills dir.
pub fn make_layered_script_resolver(
    working_dir: &Path,
    repo_path: &Path,
    fallback: &FallbackRoots,
    config_dir: &Path,
    skills_dir: Option<&Path>,
) -> impl Fn(&str) -> Result<PathBuf, String> {
    make_script_resolver(script_search_roots(
        working_dir,
        repo_path,
        fallback,
        config_dir,
        skills_dir,
    ))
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
    fn make_script_resolver_returns_explicit_error_for_absolute_path() {
        let resolver = make_script_resolver(vec![PathBuf::from("/tmp")]);
        let err = resolver("/etc/shadow").expect_err("absolute path must error");
        assert!(
            err.contains("absolute paths are not allowed"),
            "error should explain why absolute paths fail; got: {err}"
        );
    }

    #[test]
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
}
