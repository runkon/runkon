//! The command line of a host's check binary, so that its `main` is short:
//!
//! ```no_run
//! use std::process::ExitCode;
//!
//! fn main() -> ExitCode {
//!     let config = runkon_sql_check::CheckConfig::new(|| {
//!         Ok(rusqlite::Connection::open_in_memory()?)
//!     });
//!     runkon_sql_check::cli::run(&config, std::env::args().skip(1))
//! }
//! ```
//!
//! Arguments: `--records <dir>...` (the folders the tests recorded to), `--full` (the whole
//! suite was recorded, so a stale exception is an error), `--report <file>` (also write the
//! verbose report there) and `--verbose`. The exceptions file and the sources come from the
//! config, so a run can't point them at the wrong file.
//!
//! Exit codes: 0 when every plan passes, 1 on a violation or a stale exception, 2 when the check
//! couldn't run.

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use crate::{check, read_records, CheckConfig, Exceptions, Origins, Report};

const USAGE: &str = "usage: --records <dir>... [--full] [--report <file>] [--verbose]";

/// The parsed arguments.
#[derive(Debug, Default)]
struct Args {
    records: Vec<PathBuf>,
    full: bool,
    report: Option<PathBuf>,
    verbose: bool,
}

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut parsed = Self::default();
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            let mut path = || {
                args.next_if(|value| !value.starts_with("--"))
                    .map(PathBuf::from)
                    .ok_or_else(|| format!("{arg} needs a path\n{USAGE}"))
            };
            match arg.as_str() {
                "--records" => {
                    parsed.records.push(path()?);
                    while let Ok(dir) = path() {
                        parsed.records.push(dir);
                    }
                }
                "--report" => parsed.report = Some(path()?),
                "--full" => parsed.full = true,
                "--verbose" => parsed.verbose = true,
                _ => return Err(format!("unknown argument: {arg}\n{USAGE}")),
            }
        }
        if parsed.records.is_empty() {
            return Err(USAGE.to_owned());
        }
        Ok(parsed)
    }
}

fn check_records(config: &CheckConfig, args: &Args) -> Result<Report, String> {
    let statements = read_records(&args.records, &config.record_var).map_err(|e| e.to_string())?;
    let exceptions = Exceptions::load(config.exceptions_path()).map_err(|e| e.to_string())?;
    let origins = Origins::scan(config).map_err(|e| e.to_string())?;
    let report =
        check(config, &statements, &exceptions, &origins, args.full).map_err(|e| e.to_string())?;
    if let Some(path) = &args.report {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)
                .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        }
        std::fs::write(path, report.text(true))
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    Ok(report)
}

/// Run the check with the command line `args` (without the program's name), print the report
/// and return the exit code: 0 when it passed, 1 on a violation or a stale exception, 2 when it
/// couldn't run.
pub fn run(config: &CheckConfig, args: impl Iterator<Item = String>) -> ExitCode {
    let result = Args::parse(args).and_then(|args| {
        let report = check_records(config, &args)?;
        // Not `print!`: it panics when stdout is closed.
        let _ = write!(std::io::stdout(), "{}", report.text(args.verbose));
        Ok(report.passed())
    });
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            let _ = writeln!(std::io::stderr(), "error: check-query-plans: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, String> {
        Args::parse(args.iter().map(|a| a.to_string()))
    }

    #[test]
    fn the_arguments_are_parsed() {
        let args = parse(&["--records", "a", "b", "--full", "--report", "r.txt"]).unwrap();
        assert_eq!(args.records, [PathBuf::from("a"), PathBuf::from("b")]);
        assert!(args.full);
        assert_eq!(args.report, Some(PathBuf::from("r.txt")));
        assert!(!args.verbose);
    }

    #[test]
    fn bad_arguments_are_an_error() {
        assert!(parse(&[]).is_err(), "no records");
        assert!(parse(&["--full"]).is_err(), "no records");
        assert!(parse(&["--records"]).is_err());
        assert!(parse(&["--records", "a", "--exceptions", "x"]).is_err());
        assert!(parse(&["--records", "a", "--report"]).is_err());
    }
}
