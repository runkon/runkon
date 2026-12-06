//! Path resolution utilities for workflow script steps.

use crate::lookup::{FallbackRoots, PipelineLayers};
use std::path::{Path, PathBuf};

/// Returns the ordered list of `(search_root, candidate_path)` pairs for a
/// script name. The caller must pass a relative `run`; absolute paths are
/// rejected up-front by [`resolve_script_path`].
pub(crate) fn script_search_paths(run: &str, search_roots: &[&Path]) -> Vec<(PathBuf, PathBuf)> {
    search_roots
        .iter()
        .map(|root| (root.to_path_buf(), root.join(run)))
        .collect()
}

/// The first search root holding `run`, as `(joined candidate, canonical path)`.
///
/// Absolute and `..` values are `Ok(None)`. A candidate that is present on disk (a
/// dangling symlink counts) but cannot be validated is an `Err`, via the shared
/// [`crate::lookup::contain_path`].
/// Whether `run` may be looked up under a search root: not absolute and without `..`.
///
/// The single guard shared by script resolution and by the run-time miss classifier.
pub(crate) fn is_root_relative_script(run: &str) -> bool {
    !Path::new(run).is_absolute() && !run.contains("..")
}

fn resolve_script_candidate(
    run: &str,
    search_roots: &[&Path],
) -> Result<Option<(PathBuf, PathBuf)>, String> {
    if !is_root_relative_script(run) {
        return Ok(None);
    }
    for (root, candidate) in script_search_paths(run, search_roots) {
        if candidate.symlink_metadata().is_err() {
            continue;
        }
        let canonical = crate::lookup::contain_path(&candidate, &root, "script")?;
        return Ok(Some((candidate, canonical)));
    }
    Ok(None)
}

/// Resolve a script name to an existing path using the provided search roots.
///
/// Absolute paths are rejected unconditionally: a workflow `run:` value that
/// resolves outside the supplied search roots cannot be executed, even if it
/// exists on disk. This blocks a hostile `.wf` file from invoking arbitrary
/// system binaries via `run: /etc/shadow` or similar. A candidate that fails
/// containment is `None`; use [`resolve_script_path_checked`] to get the cause.
pub fn resolve_script_path(run: &str, search_roots: &[&Path]) -> Option<PathBuf> {
    resolve_script_candidate(run, search_roots)
        .ok()
        .flatten()
        .map(|(candidate, _)| candidate)
}

/// Like [`resolve_script_path`], but a candidate that exists and cannot be validated
/// (it cannot be canonicalized, it is a dangling symlink, or it escapes its root through
/// a symlink) is an `Err` naming the path, not a silent skip. `Ok(None)` means no root
/// has the file. On a hit the canonical path is returned.
pub fn resolve_script_path_checked(
    run: &str,
    search_roots: &[&Path],
) -> Result<Option<PathBuf>, String> {
    resolve_script_candidate(run, search_roots).map(|hit| hit.map(|(_, canonical)| canonical))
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
}
