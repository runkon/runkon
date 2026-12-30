//! Lists the pools in a SQLite database and sets their sizes, from a process that runs no
//! queue and no workflow.
//!
//! ```bash
//! cargo run -p runkon-ops --example pools -- <database> list
//! cargo run -p runkon-ops --example pools -- <database> set <pool id> <capacity> [minutes]
//! cargo run -p runkon-ops --example pools -- <database> reset <pool id>
//! ```
//!
//! With no arguments it shows the same on a temporary database that another store, standing
//! in for the host's runner, has a place in.

use std::error::Error;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use chrono::{DateTime, Duration, Local, Utc};
use runkon_ops::{HolderView, OpError, PoolOps, PoolView, SetCapacity};
use runkon_pool::{
    Holder, PoolCapacity, PoolKey, PoolSpec, PoolStore, SchemaStore, SqlitePoolStore,
};

const USAGE: &str = "usage: pools <database> list | set <pool id> <capacity> [minutes] \
                     | reset <pool id>";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args.split_first() {
        None => demo(),
        Some((database, command)) => {
            open(Path::new(database)).and_then(|pools| run(&pools, command))
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", describe(error.as_ref()));
            ExitCode::FAILURE
        }
    }
}

/// A refusal with its code, or any other error as it is.
fn describe(error: &(dyn Error + 'static)) -> String {
    match error.downcast_ref::<OpError>() {
        Some(OpError::Refused(refusal)) => format!("refused ({}): {refusal}", refusal.code),
        _ => format!("error: {error}"),
    }
}

/// The pools in an existing database. Opened with no specs, so it changes no default size.
fn open(database: &Path) -> Result<PoolOps, Box<dyn Error>> {
    // SQLite would create a missing file.
    if !database.is_file() {
        return Err(format!("no database at {}", database.display()).into());
    }
    let store = SqlitePoolStore::open(database, Vec::new())?;
    Ok(PoolOps::new(Arc::new(store)).with_max_capacity(100))
}

fn run(pools: &PoolOps, command: &[&str]) -> Result<(), Box<dyn Error>> {
    let now = Utc::now();
    match command {
        ["list"] => print(&pools.list(now)?),
        ["set", pool, capacity] => {
            let request = SetCapacity {
                capacity: capacity.parse()?,
                until: None,
            };
            print(&pools.set_capacity(pool, &request, now)?.pools);
        }
        ["set", pool, capacity, minutes] => {
            let until = Duration::try_minutes(minutes.parse()?)
                .and_then(|length| now.checked_add_signed(length))
                .ok_or("too many minutes")?;
            let request = SetCapacity {
                capacity: capacity.parse()?,
                until: Some(until),
            };
            print(&pools.set_capacity(pool, &request, now)?.pools);
        }
        ["reset", pool] => {
            let reset = pools.reset_capacity(pool, now)?;
            if !reset.had_override {
                println!("nothing to reset: {pool} has no override of its own");
            }
            print(&reset.pools);
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

fn print(pools: &[PoolView]) {
    for pool in pools {
        let capacity = match &pool.size {
            PoolCapacity::Limited { places, .. } => places.to_string(),
            PoolCapacity::External => "unlimited (external)".to_string(),
            PoolCapacity::Unlimited => "unlimited".to_string(),
            PoolCapacity::NotConfigured => "not configured".to_string(),
            // A kind this example doesn't know: show the pool without a size.
            _ => "?".to_string(),
        };
        let places = if pool.is_pattern {
            format!("{capacity} each")
        } else {
            format!("{}/{capacity} taken", pool.holders.len())
        };
        let mut line = format!("{:<24} {places}", pool.id.as_str());
        if let Some(by) = pool.sized_by.as_ref().filter(|by| by.id != pool.id) {
            line.push_str(&format!(", sized by {}", by.id));
        }
        if let Some(until) = pool.size.live().and_then(|live| live.until) {
            line.push_str(&format!(", until {}", clock(until)));
        }
        println!("{line}");
        print_holders("held by", &pool.holders);
        print_holders("waiting:", &pool.waiters);
    }
}

fn print_holders(what: &str, holders: &[HolderView]) {
    for holder in holders {
        let part = holder.holder.part();
        println!(
            "    {what} {} ({part}) since {}",
            holder.label,
            clock(holder.since)
        );
    }
}

fn clock(time: DateTime<Utc>) -> String {
    time.with_timezone(&Local)
        .format("%Y-%m-%d %H:%M")
        .to_string()
}

fn demo() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let database = dir.path().join("pools.db");

    // The host's own process: it sizes the pools, and a run of it holds a merge lane.
    let host = SqlitePoolStore::open(
        &database,
        vec![PoolSpec::new("agent", 2), PoolSpec::new("merge:*", 1)],
    )?;
    host.migrate()?;
    let lane = PoolKey::new("merge:shop/main");
    let holder = Holder::run("run-1", "merge");
    host.acquire(&lane, &holder, 0, Duration::minutes(5), Utc::now())?;

    // This process: the same file, and no runner.
    let pools = open(&database)?;
    for command in [
        &["list"][..],
        &["set", "merge:*", "2", "60"],
        &["reset", "merge:*"],
        &["set", "merg:*", "2"],
    ] {
        println!("$ pools {}", command.join(" "));
        if let Err(error) = run(&pools, command) {
            println!("{}", describe(error.as_ref()));
        }
        println!();
    }
    Ok(())
}
