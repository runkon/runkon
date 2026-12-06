//! Layered lookup of pipeline files across the repo and host-supplied fallback roots.
//!
//! A host (for example conductor, with a pinned pipeline base cached outside the repo)
//! supplies one ordered list of [`FallbackRoots`]. Every pipeline-file lookup searches
//! the worktree and repo first and the fallback roots after them, so a repo file shadows
//! a fallback file with the same relative path. A fallback root mirrors a repo root: it
//! is the directory that *contains* the config dir (`<root>/.conductor/agents/x.md`).
//!
//! A hit is canonicalized and must stay inside the root it was found under, symlinks
//! included. An escape is an error, never a silent skip.

use std::path::{Component, Path, PathBuf};

/// Ordered list of validated, canonical, absolute fallback root directories.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FallbackRoots(Vec<PathBuf>);

static EMPTY: FallbackRoots = FallbackRoots(Vec::new());

impl FallbackRoots {
    /// A shared empty list (the `RunContext` default).
    pub fn empty() -> &'static FallbackRoots {
        &EMPTY
    }

    /// Validate and canonicalize the roots, keeping their order.
    ///
    /// Fails on the first root that is relative, contains NUL, or is not an existing
    /// directory. A bad root is never dropped silently.
    pub fn new<I, P>(roots: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        let mut out = Vec::new();
        for root in roots {
            let root: PathBuf = root.into();
            if root.to_string_lossy().contains('\0') {
                return Err(format!(
                    "invalid fallback root {:?}: contains a NUL byte",
                    root.to_string_lossy()
                ));
            }
            if !root.is_absolute() {
                return Err(format!(
                    "invalid fallback root '{}': must be an absolute path",
                    root.display()
                ));
            }
            if !root.is_dir() {
                return Err(format!(
                    "invalid fallback root '{}': not an existing directory",
                    root.display()
                ));
            }
            let canonical = root.canonicalize().map_err(|e| {
                format!(
                    "invalid fallback root '{}': could not be resolved: {e}",
                    root.display()
                )
            })?;
            out.push(canonical);
        }
        Ok(Self(out))
    }

    /// Iterate the roots in search order.
    pub fn iter(&self) -> impl Iterator<Item = &Path> {
        self.0.iter().map(PathBuf::as_path)
    }

    /// The roots in search order.
    pub fn as_slice(&self) -> &[PathBuf] {
        &self.0
    }

    /// True when no fallback root is configured.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Number of fallback roots.
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// Which layer a resolved file came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerOrigin {
    /// The run's working directory (worktree).
    Worktree,
    /// The repository root.
    Repo,
    /// The fallback root at this index of the [`FallbackRoots`].
    Fallback(usize),
}

/// A file found by [`PipelineLayers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedFile {
    /// The path as joined (root + relative path), before canonicalization.
    pub path: PathBuf,
    /// The canonical path, validated to be inside the root it was found under.
    /// Read the file from this path so exactly what was validated is read.
    pub canonical: PathBuf,
    /// The root the file was found under.
    pub root: PathBuf,
    /// The layer the file came from.
    pub origin: LayerOrigin,
}

/// The ordered search layers for one run: worktree, repo, then each fallback root.
#[derive(Debug, Clone, Copy)]
pub struct PipelineLayers<'a> {
    pub working_dir: &'a Path,
    pub repo_path: &'a Path,
    pub fallback: &'a FallbackRoots,
}

impl<'a> PipelineLayers<'a> {
    pub fn new(working_dir: &'a Path, repo_path: &'a Path, fallback: &'a FallbackRoots) -> Self {
        Self {
            working_dir,
            repo_path,
            fallback,
        }
    }

    /// The ordered `(root, origin)` list: worktree, repo (omitted when it is the same
    /// directory as the worktree), then each fallback root.
    pub fn roots(&self) -> Vec<(PathBuf, LayerOrigin)> {
        let mut out = vec![(self.working_dir.to_path_buf(), LayerOrigin::Worktree)];
        if self.repo_path != self.working_dir {
            out.push((self.repo_path.to_path_buf(), LayerOrigin::Repo));
        }
        for (i, root) in self.fallback.iter().enumerate() {
            out.push((root.to_path_buf(), LayerOrigin::Fallback(i)));
        }
        out
    }

    /// First existing `<root>/<subdir>/<filename>`.
    ///
    /// Order: every `subdir` in the worktree, then in the repo (tier-major, the order
    /// agents and snippets always used), then every `subdir` in fallback root 0, then in
    /// root 1, and so on. The hit is canonicalized and must stay inside the root it was
    /// found under (a worktree hit may also stay inside the repo and vice versa, as
    /// before). An escape returns `Err`. `kind` names the file type in error text.
    pub fn find_first(
        &self,
        subdirs: &[PathBuf],
        filename: &str,
        kind: &str,
    ) -> Result<Option<ResolvedFile>, String> {
        let roots = self.roots();
        let (local, fallback): (Vec<_>, Vec<_>) = roots
            .iter()
            .map(|(r, o)| (r.as_path(), *o))
            .partition(|(_, o)| !matches!(o, LayerOrigin::Fallback(_)));
        if let Some((path, root, origin)) = probe(&local, subdirs, filename, true) {
            return self.contain_local(path, root, origin, kind).map(Some);
        }
        if let Some((path, root, origin)) = probe(&fallback, subdirs, filename, false) {
            return contain(path, root, origin, kind).map(Some);
        }
        Ok(None)
    }

    /// Resolve an explicit relative path (a snippet path, a schema path, a script `run`).
    ///
    /// Rejects absolute paths and `..` components. Tries the repo, then each fallback
    /// root; each hit is contained in its own root.
    pub fn resolve_relative(&self, rel: &str, kind: &str) -> Result<Option<ResolvedFile>, String> {
        let rel_path = Path::new(rel);
        if rel_path.is_absolute() {
            return Err(format!(
                "{kind} path '{rel}' must be relative, not absolute"
            ));
        }
        if rel_path
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::Prefix(_)))
            || rel.contains('\0')
        {
            return Err(format!(
                "{kind} path '{rel}' escapes the base directory — path traversal is not allowed"
            ));
        }
        // Repo tier onward: the worktree entry stands for the repo only when they are
        // the same directory (`roots()` omits the repo entry then).
        let same_dir = self.repo_path == self.working_dir;
        let roots: Vec<(PathBuf, LayerOrigin)> = self
            .roots()
            .into_iter()
            .filter_map(|(r, o)| match o {
                LayerOrigin::Worktree if same_dir => Some((r, LayerOrigin::Repo)),
                LayerOrigin::Worktree => None,
                other => Some((r, other)),
            })
            .collect();
        let borrowed: Vec<(&Path, LayerOrigin)> =
            roots.iter().map(|(r, o)| (r.as_path(), *o)).collect();
        match probe(&borrowed, &[PathBuf::new()], rel, true) {
            Some((path, root, origin)) => contain(path, root, origin, kind).map(Some),
            None => Ok(None),
        }
    }

    /// Containment for a worktree/repo hit: inside the worktree or the repo.
    fn contain_local(
        &self,
        path: PathBuf,
        root: &Path,
        origin: LayerOrigin,
        kind: &str,
    ) -> Result<ResolvedFile, String> {
        match contain(path.clone(), root, origin, kind) {
            Ok(f) => Ok(f),
            Err(first) => {
                let other = if root == self.working_dir {
                    self.repo_path
                } else {
                    self.working_dir
                };
                contain(path, other, origin, kind)
                    .map(|mut f| {
                        f.root = root.to_path_buf();
                        f
                    })
                    .map_err(|_| first)
            }
        }
    }
}

/// First `<root>/<subdir>/<filename>` that is a file, with its root and origin.
///
/// `subdir_major` picks the loop nesting: every root for the first subdir before the next
/// subdir (`true`), or every subdir of the first root before the next root (`false`).
fn probe<'r>(
    roots: &[(&'r Path, LayerOrigin)],
    subdirs: &[PathBuf],
    filename: &str,
    subdir_major: bool,
) -> Option<(PathBuf, &'r Path, LayerOrigin)> {
    let candidate = |root: &'r Path, origin: LayerOrigin, subdir: &PathBuf| {
        let path = root.join(subdir).join(filename);
        path.is_file().then_some((path, root, origin))
    };
    if subdir_major {
        subdirs
            .iter()
            .find_map(|s| roots.iter().find_map(|&(r, o)| candidate(r, o, s)))
    } else {
        roots
            .iter()
            .find_map(|&(r, o)| subdirs.iter().find_map(|s| candidate(r, o, s)))
    }
}

/// Canonicalize `path` and require it to stay inside `root`, symlinks included.
///
/// The single containment check for every pipeline-file lookup; callers map its
/// `String` error into their own error type.
pub(crate) fn contain(
    path: PathBuf,
    root: &Path,
    origin: LayerOrigin,
    kind: &str,
) -> Result<ResolvedFile, String> {
    let canonical = contain_path(&path, root, kind)?;
    Ok(ResolvedFile {
        path,
        canonical,
        root: root.to_path_buf(),
        origin,
    })
}

/// Canonicalize `path` and require it to stay inside `root`; returns the canonical path.
///
/// The single containment check: every lookup (layered files, scripts, workflow scans)
/// goes through here so they share one rule and one set of error messages.
pub(crate) fn contain_path(path: &Path, root: &Path, kind: &str) -> Result<PathBuf, String> {
    let canonical = path.canonicalize().map_err(|e| {
        format!(
            "{kind} file '{}' could not be resolved: {e}",
            path.display()
        )
    })?;
    let canonical_root = root
        .canonicalize()
        .map_err(|e| format!("Failed to canonicalize base '{}': {e}", root.display()))?;
    if !canonical.starts_with(&canonical_root) {
        return Err(format!(
            "{kind} path '{}' escapes the base directory — path traversal is not allowed",
            path.display()
        ));
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn write(root: &TempDir, rel: &str, content: &str) {
        let p = root.path().join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, content).unwrap();
    }

    fn subdirs() -> Vec<PathBuf> {
        vec![PathBuf::from(".conductor/agents")]
    }

    fn roots_of(dirs: &[&TempDir]) -> FallbackRoots {
        FallbackRoots::new(dirs.iter().map(|d| d.path().to_path_buf())).unwrap()
    }

    #[test]
    fn file_only_in_fallback_resolves() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        write(&base, ".conductor/agents/a.md", "base");
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let hit = layers
            .find_first(&subdirs(), "a.md", "Agent")
            .unwrap()
            .expect("found");
        assert_eq!(hit.origin, LayerOrigin::Fallback(0));
        assert_eq!(fs::read_to_string(&hit.canonical).unwrap(), "base");
    }

    #[test]
    fn repo_file_shadows_fallback_file() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        write(&repo, ".conductor/agents/a.md", "repo");
        write(&base, ".conductor/agents/a.md", "base");
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let hit = layers
            .find_first(&subdirs(), "a.md", "Agent")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Worktree);
        assert_eq!(fs::read_to_string(&hit.canonical).unwrap(), "repo");

        let wt = TempDir::new().unwrap();
        let layers = PipelineLayers::new(wt.path(), repo.path(), &fb);
        let hit = layers
            .find_first(&subdirs(), "a.md", "Agent")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Repo);
    }

    #[test]
    fn first_fallback_root_wins() {
        let repo = TempDir::new().unwrap();
        let b0 = TempDir::new().unwrap();
        let b1 = TempDir::new().unwrap();
        write(&b0, ".conductor/agents/a.md", "zero");
        write(&b1, ".conductor/agents/a.md", "one");
        let fb = roots_of(&[&b0, &b1]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let hit = layers
            .find_first(&subdirs(), "a.md", "Agent")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Fallback(0));
        assert_eq!(fs::read_to_string(&hit.canonical).unwrap(), "zero");
    }

    #[test]
    fn repo_later_tier_beats_fallback_earlier_tier() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        write(&repo, ".claude/agents/a.md", "repo-claude");
        write(&base, ".conductor/agents/a.md", "base-shared");
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let subs = vec![
            PathBuf::from(".conductor/agents"),
            PathBuf::from(".claude/agents"),
        ];
        let hit = layers.find_first(&subs, "a.md", "Agent").unwrap().unwrap();
        assert_eq!(fs::read_to_string(&hit.canonical).unwrap(), "repo-claude");
    }

    #[test]
    fn missing_everywhere_is_none() {
        let repo = TempDir::new().unwrap();
        let fb = FallbackRoots::default();
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        assert!(layers
            .find_first(&subdirs(), "a.md", "Agent")
            .unwrap()
            .is_none());
        assert!(layers
            .resolve_relative("x/y.md", "Schema")
            .unwrap()
            .is_none());
    }

    #[cfg(unix)]
    #[test]
    fn symlink_out_of_fallback_root_is_refused() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        write(&outside, "secret.md", "SECRET");
        write(&base, ".conductor/agents/keep", "");
        std::os::unix::fs::symlink(
            outside.path().join("secret.md"),
            base.path().join(".conductor/agents/a.md"),
        )
        .unwrap();
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let err = layers.find_first(&subdirs(), "a.md", "Agent").unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");

        write(&outside, "s.md", "SECRET");
        std::os::unix::fs::symlink(outside.path().join("s.md"), base.path().join("s.md")).unwrap();
        let err = layers.resolve_relative("s.md", "Schema").unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
    }

    #[test]
    fn parent_dir_and_absolute_paths_are_refused() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let err = layers.resolve_relative("../x.md", "Schema").unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
        let err = layers
            .resolve_relative("a/../../x.md", "Schema")
            .unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
        let err = layers
            .resolve_relative("/etc/passwd", "Schema")
            .unwrap_err();
        assert!(err.contains("absolute"), "got: {err}");
    }

    #[test]
    fn resolve_relative_repo_first_then_fallback() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        write(&base, ".conductor/schemas/s.yaml", "base");
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let hit = layers
            .resolve_relative(".conductor/schemas/s.yaml", "Schema")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Fallback(0));
        write(&repo, ".conductor/schemas/s.yaml", "repo");
        let hit = layers
            .resolve_relative(".conductor/schemas/s.yaml", "Schema")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Repo);
    }

    #[test]
    fn roots_are_ordered_and_deduplicated() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let roots = layers.roots();
        assert_eq!(roots.len(), 2);
        assert_eq!(roots[0].1, LayerOrigin::Worktree);
        assert_eq!(roots[1].1, LayerOrigin::Fallback(0));
    }

    #[test]
    fn constructor_rejects_bad_roots() {
        let err = FallbackRoots::new(["relative/dir"]).unwrap_err();
        assert!(err.contains("absolute"), "got: {err}");
        let tmp = TempDir::new().unwrap();
        let err = FallbackRoots::new([tmp.path().join("missing")]).unwrap_err();
        assert!(err.contains("not an existing directory"), "got: {err}");
        write(&tmp, "f", "");
        let err = FallbackRoots::new([tmp.path().join("f")]).unwrap_err();
        assert!(err.contains("not an existing directory"), "got: {err}");
        let err = FallbackRoots::new(["/tmp/a\0b"]).unwrap_err();
        assert!(err.contains("NUL"), "got: {err}");
    }

    #[test]
    fn resolve_relative_reports_repo_when_worktree_is_the_repo() {
        let repo = TempDir::new().unwrap();
        write(&repo, "s.yaml", "repo");
        let fb = FallbackRoots::default();
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let hit = layers
            .resolve_relative("s.yaml", "Schema")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Repo);
    }

    #[test]
    fn resolve_relative_skips_a_distinct_worktree() {
        let wt = TempDir::new().unwrap();
        let repo = TempDir::new().unwrap();
        write(&wt, "s.yaml", "worktree");
        let fb = FallbackRoots::default();
        let layers = PipelineLayers::new(wt.path(), repo.path(), &fb);
        assert!(layers
            .resolve_relative("s.yaml", "Schema")
            .unwrap()
            .is_none());
        write(&repo, "s.yaml", "repo");
        let hit = layers
            .resolve_relative("s.yaml", "Schema")
            .unwrap()
            .unwrap();
        assert_eq!(hit.origin, LayerOrigin::Repo);
        assert_eq!(fs::read_to_string(&hit.canonical).unwrap(), "repo");
    }

    #[test]
    fn find_first_local_tiers_are_subdir_major() {
        // Worktree's later subdir loses to the repo's earlier subdir? No: local tiers
        // are subdir-major, so the earlier subdir wins across roots.
        let wt = TempDir::new().unwrap();
        let repo = TempDir::new().unwrap();
        write(&wt, ".claude/agents/a.md", "wt-claude");
        write(&repo, ".conductor/agents/a.md", "repo-conductor");
        let fb = FallbackRoots::default();
        let layers = PipelineLayers::new(wt.path(), repo.path(), &fb);
        let subs = vec![
            PathBuf::from(".conductor/agents"),
            PathBuf::from(".claude/agents"),
        ];
        let hit = layers.find_first(&subs, "a.md", "Agent").unwrap().unwrap();
        assert_eq!(hit.origin, LayerOrigin::Repo);
        assert_eq!(
            fs::read_to_string(&hit.canonical).unwrap(),
            "repo-conductor"
        );
    }

    #[test]
    fn find_first_fallback_tiers_are_root_major() {
        // A fallback root's later subdir beats the next root's earlier subdir.
        let repo = TempDir::new().unwrap();
        let b0 = TempDir::new().unwrap();
        let b1 = TempDir::new().unwrap();
        write(&b0, ".claude/agents/a.md", "b0-claude");
        write(&b1, ".conductor/agents/a.md", "b1-conductor");
        let fb = roots_of(&[&b0, &b1]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let subs = vec![
            PathBuf::from(".conductor/agents"),
            PathBuf::from(".claude/agents"),
        ];
        let hit = layers.find_first(&subs, "a.md", "Agent").unwrap().unwrap();
        assert_eq!(hit.origin, LayerOrigin::Fallback(0));
        assert_eq!(fs::read_to_string(&hit.canonical).unwrap(), "b0-claude");
    }

    #[test]
    fn find_first_with_no_subdirs_finds_nothing() {
        let repo = TempDir::new().unwrap();
        let base = TempDir::new().unwrap();
        write(&repo, "a.md", "x");
        write(&base, "a.md", "y");
        let fb = roots_of(&[&base]);
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        assert!(layers.find_first(&[], "a.md", "Agent").unwrap().is_none());
    }
}
