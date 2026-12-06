use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::lookup::{LayerOrigin, PipelineLayers};

use super::parser::parse_workflow_file;
use super::types::{collect_workflow_refs, WorkflowDef, WorkflowWarning};
use super::validation::WorkflowLoadError;

// ---------------------------------------------------------------------------
// Public API / loaders
// ---------------------------------------------------------------------------

fn deduplicate_warnings(warnings: Vec<WorkflowWarning>) -> HashMap<String, WorkflowWarning> {
    let mut map: HashMap<String, WorkflowWarning> = HashMap::new();
    for w in warnings {
        let key = Path::new(&w.file)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or(&w.file)
            .to_string();
        map.insert(key, w);
    }
    map
}

/// Load all workflow definitions from the given directories.
///
/// Each directory is scanned for `*.wf` files. Later-listed directories
/// override earlier ones on name collision (highest-priority last), so
/// callers should pass lower-priority directories first
/// (e.g. `[repo_dir, worktree_dir]` to give the worktree priority).
pub fn load_workflow_defs(
    workflow_dirs: &[&Path],
) -> Result<(Vec<WorkflowDef>, Vec<WorkflowWarning>), String> {
    let mut map: HashMap<String, WorkflowDef> = HashMap::new();
    let mut warnings_map: HashMap<String, WorkflowWarning> = HashMap::new();

    for dir in workflow_dirs {
        if dir.is_dir() {
            let (defs, warnings) = scan_wf_dir(dir)?;
            for def in defs {
                map.insert(def.name.clone(), def);
            }
            warnings_map.extend(deduplicate_warnings(warnings));
        }
    }

    let mut defs: Vec<WorkflowDef> = map.into_values().collect();
    defs.sort_by(|a, b| a.name.cmp(&b.name));

    let mut all_warnings: Vec<WorkflowWarning> = warnings_map.into_values().collect();
    all_warnings.sort_by(|a, b| a.file.cmp(&b.file));

    Ok((defs, all_warnings))
}

fn scan_wf_dir(dir: &Path) -> Result<(Vec<WorkflowDef>, Vec<WorkflowWarning>), String> {
    let mut entries = filter_wf_dir_entries(
        fs::read_dir(dir).map_err(|e| format!("Failed to read {}: {e}", dir.display()))?,
        dir,
    );

    entries.sort_by_key(|e| e.file_name());

    let mut defs = Vec::new();
    let mut warnings = Vec::new();
    for entry in entries {
        let path = entry.path();
        match parse_workflow_file(&path) {
            Ok(def) => defs.push(def),
            Err(e) => {
                let file = path
                    .file_name()
                    .unwrap_or(path.as_os_str())
                    .to_string_lossy()
                    .into_owned();
                tracing::warn!("Failed to parse {file}: {e}");
                warnings.push(WorkflowWarning {
                    file,
                    message: e.to_string(),
                });
            }
        }
    }
    Ok((defs, warnings))
}

pub(crate) fn filter_wf_dir_entries(
    iter: impl Iterator<Item = std::io::Result<fs::DirEntry>>,
    dir_path: &std::path::Path,
) -> Vec<fs::DirEntry> {
    iter.filter_map(|e| match e {
        Ok(entry) => Some(entry),
        Err(err) => {
            tracing::warn!(
                "Failed to read directory entry in {}: {err}",
                dir_path.display()
            );
            None
        }
    })
    .filter(|e| e.path().extension().is_some_and(|ext| ext == "wf"))
    .collect()
}

/// Validate that a workflow name is safe for use in filesystem paths.
pub fn validate_workflow_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("Workflow name must not be empty".to_string());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(format!(
            "Invalid workflow name '{name}': only alphanumeric characters, hyphens, and underscores are allowed"
        ));
    }
    Ok(())
}

/// Load a single workflow definition by name.
///
/// Searches `workflow_dirs` in reverse order (highest-priority first), returning
/// the first directory that contains `<name>.wf`.
pub fn load_workflow_by_name(
    workflow_dirs: &[&Path],
    name: &str,
) -> Result<WorkflowDef, WorkflowLoadError> {
    validate_workflow_name(name)?;

    let filename = format!("{name}.wf");
    let workflows_dir = workflow_dirs
        .iter()
        .rev()
        .find(|d| d.join(&filename).exists())
        .ok_or_else(|| {
            WorkflowLoadError::NotFound(format!(
                "Workflow '{name}' not found in any of the configured workflow directories"
            ))
        })?;

    Ok(parse_workflow_file(&workflows_dir.join(&filename))?)
}

/// Load one workflow by name through the pipeline layers.
///
/// `workflows_subdir` is relative to each layer root (for example
/// `.conductor/workflows`). The first match wins: worktree, repo, then each fallback root
/// in order. Every hit is canonicalized and must stay inside its root (symlinks
/// included); an escape is an error. Returns the layer the definition came from.
pub fn load_workflow_layered(
    layers: &PipelineLayers<'_>,
    workflows_subdir: &Path,
    name: &str,
) -> Result<(WorkflowDef, LayerOrigin), WorkflowLoadError> {
    validate_workflow_name(name)?;
    let filename = format!("{name}.wf");
    let hit = layers
        .find_first(&[workflows_subdir.to_path_buf()], &filename, "Workflow")?
        .ok_or_else(|| {
            WorkflowLoadError::NotFound(format!(
                "Workflow '{name}' not found in any of the configured workflow directories"
            ))
        })?;
    tracing::debug!("workflow '{name}' resolved from {:?}", hit.origin);
    Ok((parse_workflow_file(&hit.canonical)?, hit.origin))
}

/// Definitions (each paired with its layer) and warnings from a layered load.
pub type LayeredWorkflowDefs = (Vec<(WorkflowDef, LayerOrigin)>, Vec<WorkflowWarning>);

/// Load all workflow definitions through the pipeline layers.
///
/// The union of names across the worktree, repo and fallback roots; when a name appears
/// in several layers the earlier layer wins (repo before fallback). Each definition is
/// paired with its layer. A `.wf` file in a fallback root that resolves outside that
/// root is an error.
pub fn load_workflow_defs_layered(
    layers: &PipelineLayers<'_>,
    workflows_subdir: &Path,
) -> Result<LayeredWorkflowDefs, String> {
    let mut map: HashMap<String, (WorkflowDef, LayerOrigin)> = HashMap::new();
    let mut warnings_map: HashMap<String, WorkflowWarning> = HashMap::new();

    for (root, origin) in layers.roots() {
        let dir: PathBuf = root.join(workflows_subdir);
        if !dir.is_dir() {
            continue;
        }
        if matches!(origin, LayerOrigin::Fallback(_)) {
            ensure_wf_files_within(&dir, &root, origin)?;
        }
        let (defs, warnings) = scan_wf_dir(&dir)?;
        for def in defs {
            map.entry(def.name.clone()).or_insert((def, origin));
        }
        for (key, w) in deduplicate_warnings(warnings) {
            warnings_map.entry(key).or_insert(w);
        }
    }

    let mut defs: Vec<(WorkflowDef, LayerOrigin)> = map.into_values().collect();
    defs.sort_by(|a, b| a.0.name.cmp(&b.0.name));
    let mut all_warnings: Vec<WorkflowWarning> = warnings_map.into_values().collect();
    all_warnings.sort_by(|a, b| a.file.cmp(&b.file));
    Ok((defs, all_warnings))
}

fn ensure_wf_files_within(dir: &Path, root: &Path, origin: LayerOrigin) -> Result<(), String> {
    let entries = filter_wf_dir_entries(
        fs::read_dir(dir).map_err(|e| format!("Failed to read {}: {e}", dir.display()))?,
        dir,
    );
    for entry in entries {
        crate::lookup::contain(entry.path(), root, origin, "Workflow")?;
    }
    Ok(())
}

/// Maximum allowed workflow nesting depth.
pub const MAX_WORKFLOW_DEPTH: u32 = 5;

/// Detect circular workflow references via static reachability analysis.
pub fn detect_workflow_cycles<F>(root_name: &str, loader: &F) -> std::result::Result<(), String>
where
    F: Fn(&str) -> std::result::Result<WorkflowDef, WorkflowLoadError>,
{
    let mut visited = Vec::new();
    detect_cycles_inner(root_name, loader, &mut visited)
}

fn detect_cycles_inner<F>(
    name: &str,
    loader: &F,
    stack: &mut Vec<String>,
) -> std::result::Result<(), String>
where
    F: Fn(&str) -> std::result::Result<WorkflowDef, WorkflowLoadError>,
{
    if stack.contains(&name.to_string()) {
        stack.push(name.to_string());
        let cycle_path = stack.join(" -> ");
        return Err(format!("Circular workflow reference: {cycle_path}"));
    }

    if stack.len() >= MAX_WORKFLOW_DEPTH as usize {
        return Err(format!(
            "Workflow nesting depth exceeds maximum of {MAX_WORKFLOW_DEPTH}: {}",
            stack.join(" -> ")
        ));
    }

    stack.push(name.to_string());

    // Skip unloadable sub-workflows rather than failing — load errors are
    // reported by the caller's validation pass, which collects all of them.
    // Failing here would only surface the first one.
    let def = match loader(name) {
        Ok(d) => d,
        Err(_) => {
            stack.pop();
            return Ok(());
        }
    };
    let mut child_refs = collect_workflow_refs(&def.body);
    child_refs.extend(collect_workflow_refs(&def.always));
    child_refs.sort();
    child_refs.dedup();

    for child_name in &child_refs {
        detect_cycles_inner(child_name, loader, stack)?;
    }

    stack.pop();
    Ok(())
}

#[cfg(test)]
mod layered_tests {
    use super::*;
    use crate::lookup::FallbackRoots;

    fn write_wf(root: &Path, name: &str) {
        let dir = root.join(".conductor/workflows");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(format!("{name}.wf")),
            format!("workflow {name} {{\n}}"),
        )
        .unwrap();
    }

    #[test]
    fn load_by_name_classifies_not_found_and_invalid() {
        let dir = tempfile::tempdir().unwrap();
        write_wf(dir.path(), "good");
        let wf_dir = dir.path().join(".conductor/workflows");
        fs::write(wf_dir.join("broken.wf"), "this is not a workflow {{{").unwrap();
        let dirs = [wf_dir.as_path()];

        assert_eq!(load_workflow_by_name(&dirs, "good").unwrap().name, "good");

        let err = load_workflow_by_name(&dirs, "missing").unwrap_err();
        assert!(matches!(err, WorkflowLoadError::NotFound(_)), "got: {err}");

        // A malformed file exists, so it must not read as missing (and be skipped as an
        // absent optional call).
        let err = load_workflow_by_name(&dirs, "broken").unwrap_err();
        assert!(matches!(err, WorkflowLoadError::Invalid(_)), "got: {err}");

        let err = load_workflow_by_name(&dirs, "../escape").unwrap_err();
        assert!(matches!(err, WorkflowLoadError::Invalid(_)), "got: {err}");
    }

    #[test]
    fn layered_load_finds_fallback_only_and_repo_shadows() {
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        write_wf(base.path(), "only-base");
        write_wf(base.path(), "both");
        write_wf(repo.path(), "both");
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let sub = Path::new(".conductor/workflows");

        let (def, origin) = load_workflow_layered(&layers, sub, "only-base").unwrap();
        assert_eq!(def.name, "only-base");
        assert_eq!(origin, LayerOrigin::Fallback(0));
        let (_, origin) = load_workflow_layered(&layers, sub, "both").unwrap();
        assert_eq!(origin, LayerOrigin::Worktree);
        let err = load_workflow_layered(&layers, sub, "nope").unwrap_err();
        assert!(matches!(err, WorkflowLoadError::NotFound(_)), "got: {err}");
        assert!(err.to_string().contains("not found"));

        let (defs, _) = load_workflow_defs_layered(&layers, sub).unwrap();
        let got: Vec<_> = defs.iter().map(|(d, o)| (d.name.as_str(), *o)).collect();
        assert_eq!(
            got,
            vec![
                ("both", LayerOrigin::Worktree),
                ("only-base", LayerOrigin::Fallback(0))
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn layered_load_refuses_symlink_out_of_fallback_root() {
        let repo = tempfile::tempdir().unwrap();
        let base = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        write_wf(outside.path(), "evil");
        fs::create_dir_all(base.path().join(".conductor/workflows")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join(".conductor/workflows/evil.wf"),
            base.path().join(".conductor/workflows/evil.wf"),
        )
        .unwrap();
        let fb = FallbackRoots::new([base.path()]).unwrap();
        let layers = PipelineLayers::new(repo.path(), repo.path(), &fb);
        let sub = Path::new(".conductor/workflows");
        let err = load_workflow_layered(&layers, sub, "evil").unwrap_err();
        assert!(matches!(err, WorkflowLoadError::Invalid(_)), "got: {err}");
        assert!(err.to_string().contains("escapes"), "got: {err}");
        let err = load_workflow_defs_layered(&layers, sub).unwrap_err();
        assert!(err.contains("escapes"), "got: {err}");
    }
}
