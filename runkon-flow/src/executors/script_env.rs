//! A script step's environment variables that are too large for one environment string.
//!
//! On Linux, `execve` rejects any single `NAME=value` string longer than the kernel's
//! `MAX_ARG_STRLEN` (32 pages) with `E2BIG`, whatever the total size. Such a value is
//! written to a file in a private temporary directory made for the step, and the script
//! gets `NAME_FILE` with the file's absolute path instead of `NAME`.

use std::collections::HashMap;
use std::path::PathBuf;

/// The suffix of the variable that holds the path of a value passed through a file.
const FILE_SUFFIX: &str = "_FILE";

/// The longest single environment string the kernel accepts, in bytes, counting
/// `NAME`, `=`, the value and the terminating NUL: Linux's `MAX_ARG_STRLEN`, 32 pages.
/// `None` on systems with no limit for one string (they only limit the total).
pub(super) fn single_string_limit() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: sysconf has no preconditions; it only reads a system setting.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = usize::try_from(page)
            .ok()
            .filter(|p| *p > 0)
            .unwrap_or(4096);
        Some(32 * page)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// The length the kernel counts for `NAME=value`: the name, `=`, the value and the NUL.
fn env_string_len(name: &str, value: &str) -> usize {
    name.len() + 1 + value.len() + 1
}

/// The private directory that holds a step's values passed through files.
///
/// The step holds it until `execute_script` returns, so the files exist for every
/// attempt of the step and are removed when the step ends: on success, failure,
/// timeout, cancel, stop and every early return.
pub(super) struct EnvFiles {
    dir: Option<tempfile::TempDir>,
}

impl EnvFiles {
    #[cfg(test)]
    pub(super) fn path(&self) -> &std::path::Path {
        self.dir
            .as_ref()
            .expect("the directory is only taken on drop")
            .path()
    }
}

impl Drop for EnvFiles {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take() {
            let path = dir.path().to_path_buf();
            if let Err(e) = dir.close() {
                tracing::warn!(
                    "could not remove the script environment directory {}: {e}",
                    path.display()
                );
            }
        }
    }
}

/// A variable name made safe as a file name: anything outside `[A-Za-z0-9_]` becomes `_`.
fn file_name(index: usize, name: &str) -> String {
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{index}-{safe}")
}

/// Move each value of `env` whose `NAME=value` string is over `limit` into a file, and
/// set `NAME_FILE` to the file's absolute path in place of `NAME`.
///
/// Returns `Ok(None)` when nothing is over the limit, or when there is no limit; no
/// directory is made then. Every check runs before anything is written: a variable in
/// `sensitive` that is too large, or a `NAME_FILE` the step already sets, is an error
/// naming the variables. The error never holds a value.
pub(super) fn spill_oversized(
    step: &str,
    env: &mut HashMap<String, String>,
    limit: Option<usize>,
    sensitive: &[&str],
) -> Result<Option<EnvFiles>, String> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    let mut over: Vec<String> = env
        .iter()
        .filter(|(k, v)| env_string_len(k, v) > limit)
        .map(|(k, _)| k.clone())
        .collect();
    if over.is_empty() {
        return Ok(None);
    }
    over.sort();

    for name in &over {
        let size = env[name].len();
        if sensitive.contains(&name.as_str()) {
            return Err(format!(
                "Script '{step}': variable {name} is {size} bytes, over the {limit}-byte limit \
                 for one environment variable; it can't be passed through a file"
            ));
        }
        let file_var = format!("{name}{FILE_SUFFIX}");
        if env.contains_key(&file_var) {
            return Err(format!(
                "Script '{step}': variable {name} is too large for one environment variable \
                 ({size} bytes, over the {limit}-byte limit) and would be passed in {file_var}, \
                 but the step already sets {file_var}"
            ));
        }
    }

    let dir = tempfile::Builder::new()
        .prefix("runkon-script-env-")
        .tempdir()
        .map_err(|e| {
            format!("Script '{step}': could not create a directory for large variables: {e}")
        })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).map_err(
            |e| {
                format!(
                    "Script '{step}': could not restrict the directory for large variables: {e}"
                )
            },
        )?;
    }
    let dir_path: PathBuf =
        std::path::absolute(dir.path()).unwrap_or_else(|_| dir.path().to_path_buf());
    let files = EnvFiles { dir: Some(dir) };

    for (index, name) in over.iter().enumerate() {
        let Some(value) = env.remove(name) else {
            continue;
        };
        let path = dir_path.join(file_name(index, name));
        if let Err(e) = super::script::write_private_file(&path, value.as_bytes()) {
            return Err(format!(
                "Script '{step}': could not write variable {name} to a file: {e}"
            ));
        }
        tracing::info!(
            "script '{step}': variable {name} ({} bytes) is too large for one environment \
             variable; passing it in {name}{FILE_SUFFIX} = {}",
            value.len(),
            path.display()
        );
        env.insert(
            format!("{name}{FILE_SUFFIX}"),
            path.to_string_lossy().into_owned(),
        );
    }
    Ok(Some(files))
}

/// The `n` largest variables of the environment the script would get (the inherited
/// one overlaid with `env`), as `NAME (<n> bytes), …`, largest first. Names and value
/// sizes only, never values.
pub(super) fn largest_vars_summary(env: &HashMap<String, String>, n: usize) -> String {
    let mut sizes: HashMap<String, usize> = std::env::vars_os()
        .map(|(k, v)| (k.to_string_lossy().into_owned(), v.len()))
        .collect();
    for (k, v) in env {
        sizes.insert(k.clone(), v.len());
    }
    let mut sizes: Vec<(String, usize)> = sizes.into_iter().collect();
    sizes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    sizes
        .iter()
        .take(n)
        .map(|(k, size)| format!("{k} ({size} bytes)"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: usize = 64;

    fn env_of(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn the_longest_value_that_fits_stays_and_one_more_byte_spills() {
        let fits = "a".repeat(LIMIT - "BIG".len() - 2);
        let mut env = env_of(&[("BIG", &fits)]);
        let files = spill_oversized("s", &mut env, Some(LIMIT), &[]).unwrap();
        assert!(files.is_none());
        assert_eq!(env.get("BIG"), Some(&fits));
        assert!(!env.contains_key("BIG_FILE"));

        let over = format!("{fits}b");
        let mut env = env_of(&[("BIG", &over)]);
        let files = spill_oversized("s", &mut env, Some(LIMIT), &[]).unwrap();
        assert!(files.is_some());
        assert!(!env.contains_key("BIG"));
        let path = PathBuf::from(&env["BIG_FILE"]);
        assert!(path.is_absolute());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), over);
    }

    #[test]
    fn no_limit_leaves_every_value_as_it_is() {
        let big = "x".repeat(1_000_000);
        let mut env = env_of(&[("BIG", &big)]);
        let files = spill_oversized("s", &mut env, None, &[]).unwrap();
        assert!(files.is_none());
        assert_eq!(env.get("BIG"), Some(&big));
        assert!(!env.contains_key("BIG_FILE"));
    }

    #[test]
    fn a_too_large_sensitive_variable_is_an_error() {
        let big = "x".repeat(LIMIT);
        let mut env = env_of(&[("PATH", &big)]);
        let err = spill_oversized("s", &mut env, Some(LIMIT), &["PATH"])
            .err()
            .expect("a sensitive variable can't be passed through a file");
        assert!(err.contains("PATH"), "{err}");
        assert!(!err.contains(&big), "{err}");
        assert_eq!(env.get("PATH"), Some(&big));
        assert!(!env.contains_key("PATH_FILE"));
    }

    #[test]
    fn an_existing_name_file_is_an_error_naming_both() {
        let big = "x".repeat(LIMIT);
        let mut env = env_of(&[("BIG", &big), ("BIG_FILE", "mine")]);
        let err = spill_oversized("s", &mut env, Some(LIMIT), &[])
            .err()
            .expect("the step's own BIG_FILE is not overwritten");
        assert!(err.contains("BIG "), "{err}");
        assert!(err.contains("BIG_FILE"), "{err}");
        assert!(!err.contains(&big), "{err}");
        assert_eq!(env.get("BIG_FILE").map(String::as_str), Some("mine"));
        assert_eq!(env.get("BIG"), Some(&big));
    }

    #[test]
    fn the_file_holds_the_exact_bytes() {
        let value = format!("line one\nzwei – ünïcödé ✓\n{}\n", "y".repeat(LIMIT));
        let mut env = env_of(&[("BIG", &value)]);
        let _files = spill_oversized("s", &mut env, Some(LIMIT), &[])
            .unwrap()
            .unwrap();
        assert_eq!(std::fs::read(&env["BIG_FILE"]).unwrap(), value.as_bytes());
    }

    #[test]
    fn an_odd_name_stays_inside_the_directory() {
        let big = "x".repeat(LIMIT);
        let mut env = env_of(&[("../../a b", &big)]);
        let files = spill_oversized("s", &mut env, Some(LIMIT), &[])
            .unwrap()
            .unwrap();
        let path = PathBuf::from(&env["../../a b_FILE"]);
        assert_eq!(
            path.parent().unwrap(),
            std::path::absolute(files.path()).unwrap()
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), big);
    }

    #[cfg(unix)]
    #[test]
    fn the_directory_and_file_are_private_and_removed_on_drop() {
        use std::os::unix::fs::PermissionsExt;
        let big = "x".repeat(LIMIT);
        let mut env = env_of(&[("BIG", &big)]);
        let files = spill_oversized("s", &mut env, Some(LIMIT), &[])
            .unwrap()
            .unwrap();
        let file = PathBuf::from(&env["BIG_FILE"]);
        let dir = file.parent().unwrap().to_path_buf();
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&file), 0o600);
        drop(files);
        assert!(!file.exists());
        assert!(!dir.exists());
    }

    #[test]
    fn the_summary_has_names_and_sizes_and_no_value() {
        let value = "SECRETVALUE".repeat(100_000);
        let env = env_of(&[("RUNKON_TEST_SUMMARY_BIG", &value)]);
        let summary = largest_vars_summary(&env, 5);
        assert!(
            summary.starts_with("RUNKON_TEST_SUMMARY_BIG (1100000 bytes)"),
            "{summary}"
        );
        assert!(!summary.contains("SECRETVALUE"), "{summary}");
    }
}
