//! Which query plans fail the check.

use rusqlite::Connection;

use crate::config::CheckConfig;
use crate::error::{Error, Result};
use crate::sql::{self, TableNames};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reason {
    /// The plan reads the whole table, or a whole index of it.
    FullRead,
    /// The plan searches by broad columns only, although the statement gives ids.
    BroadSearch,
    /// SQLite can't explain the statement; holds its message.
    NotExplained(String),
}

/// Why a statement fails.
#[derive(Debug, Clone)]
pub(crate) struct Problem {
    pub table: String,
    pub reason: Reason,
    pub plan: Vec<String>,
    /// The explained text, which can differ from the recorded one in the length of an `IN` list.
    pub sql: String,
}

pub(crate) enum Outcome {
    Passes,
    Fails(Problem),
    /// SQLite can't explain it, and it names no big table.
    Skipped,
}

/// How a plan reads one big table once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Access {
    Full,
    Broad,
    ById,
    Other,
}

/// Explains statements on empty databases that the host's function made. They have no
/// statistics, as real databases have none, and no recorder.
pub(crate) struct Planner<'a> {
    config: &'a CheckConfig,
    conn: Connection,
    /// For each big table, a database without that table's indexes that start with a broad
    /// column. Its plan shows whether a statement gives ids to search by instead.
    without_broad: Vec<(&'a str, Connection)>,
}

impl<'a> Planner<'a> {
    pub fn new(config: &'a CheckConfig) -> Result<Self> {
        let conn = empty_database(config)?;
        let mut without_broad = Vec::new();
        for table in &config.big_tables {
            let conn = empty_database(config)?;
            drop_broad_indexes(config, &conn, table)?;
            without_broad.push((table.as_str(), conn));
        }
        Ok(Self {
            config,
            conn,
            without_broad,
        })
    }

    /// Check the recorded text `sql` and its variants; the first bad one decides.
    pub fn check(&self, sql: &str) -> Outcome {
        let tokens = sql::tokenize(sql);
        let names = sql::table_names(&tokens);
        for variant in sql::variants(sql, &tokens) {
            match self.problem(&variant, &names) {
                Ok(None) => {}
                Ok(Some(problem)) => return Outcome::Fails(problem),
                Err(e) => {
                    let named = self
                        .config
                        .big_tables
                        .iter()
                        .find(|table| sql::names_any(&tokens, &[table.as_str()]));
                    return match named {
                        None => Outcome::Skipped,
                        Some(table) => Outcome::Fails(Problem {
                            table: table.clone(),
                            reason: Reason::NotExplained(e.to_string()),
                            plan: Vec::new(),
                            sql: variant,
                        }),
                    };
                }
            }
        }
        Outcome::Passes
    }

    fn problem(&self, sql: &str, names: &TableNames) -> rusqlite::Result<Option<Problem>> {
        let plan = explain(&self.conn, sql)?;
        let before = self.accesses(&plan, names);
        let problem = |table: &str, reason| Problem {
            table: table.to_owned(),
            reason,
            plan: plan.clone(),
            sql: sql.to_owned(),
        };
        if let Some((table, _)) = before.iter().find(|(_, a)| *a == Access::Full) {
            return Ok(Some(problem(*table, Reason::FullRead)));
        }
        for (table, conn) in &self.without_broad {
            if !before.contains(&(*table, Access::Broad)) {
                continue;
            }
            let after = self.accesses(&explain(conn, sql)?, names);
            // Ids that only come from another table's broad search don't count: that plan reads
            // the other table as broadly, so it has as many weak reads.
            if count(&after, (*table, Access::ById)) > count(&before, (*table, Access::ById))
                && weak_reads(&after) < weak_reads(&before)
            {
                return Ok(Some(problem(*table, Reason::BroadSearch)));
            }
        }
        Ok(None)
    }

    /// How `plan` reads the big tables, one entry per line that reads one.
    fn accesses(&self, plan: &[String], names: &TableNames) -> Vec<(&'a str, Access)> {
        let config = self.config;
        plan.iter()
            .filter_map(|line| {
                let (is_search, rest) = match line.strip_prefix("SEARCH ") {
                    Some(rest) => (true, rest),
                    None => (false, line.strip_prefix("SCAN ")?),
                };
                // The plan prints the alias where there is one.
                let name = rest.split(' ').next()?.to_ascii_lowercase();
                let tables = names.get(&name)?;
                let table = config
                    .big_tables
                    .iter()
                    .find(|t| tables.contains(t.as_str()))?;
                let access = if is_search {
                    search_access(config, table, rest)
                } else {
                    Access::Full
                };
                Some((table.as_str(), access))
            })
            .collect()
    }
}

/// A database from the host's function, checked to have no statistics.
fn empty_database(config: &CheckConfig) -> Result<Connection> {
    let conn = config.database().map_err(Error::Database)?;
    let has_statistics: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = 'sqlite_stat1')",
        [],
        |r| r.get(0),
    )?;
    if has_statistics {
        return Err(Error::Database(
            "it has statistics (sqlite_stat1), which the databases of a host's users may not have"
                .into(),
        ));
    }
    Ok(conn)
}

fn drop_broad_indexes(config: &CheckConfig, conn: &Connection, table: &str) -> Result<()> {
    let indexes: Vec<(String, Option<String>)> = conn
        .prepare(
            "SELECT l.name, (SELECT i.name FROM pragma_index_info(l.name) i WHERE i.seqno = 0) \
             FROM pragma_index_list(?1) l WHERE l.origin = 'c'",
        )?
        .query_map([table], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (index, first_column) in indexes {
        if first_column.is_some_and(|c| config.is_broad(&c)) {
            let quoted = index.replace('"', "\"\"");
            conn.execute_batch(&format!("DROP INDEX \"{quoted}\""))?;
        }
    }
    Ok(())
}

/// The plan's lines. The parameters stay unbound: the plan doesn't depend on them.
fn explain(conn: &Connection, sql: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let plan = stmt
        .raw_query()
        .mapped(|r| r.get(3))
        .collect::<rusqlite::Result<_>>()?;
    Ok(plan)
}

fn search_access(config: &CheckConfig, table: &str, line: &str) -> Access {
    // Building an automatic index reads the whole table.
    if line.contains(" USING AUTOMATIC ") {
        return Access::Full;
    }
    let columns = searched_columns(line);
    if columns.is_empty() {
        // MIN() or MAX(): one step into an index, or the whole table without one.
        return if line.contains(" USING ") {
            Access::Other
        } else {
            Access::Full
        };
    }
    let ids = config.ids_of(table);
    if columns
        .iter()
        .any(|c| ids.iter().any(|id| id.eq_ignore_ascii_case(c)))
    {
        Access::ById
    } else if columns.iter().all(|c| config.is_broad(c)) {
        Access::Broad
    } else {
        Access::Other
    }
}

/// The columns in a line's constraint, as in `… (status=? AND kind>?)`.
fn searched_columns(line: &str) -> Vec<&str> {
    let Some((start, end)) = line.find(" (").zip(line.rfind(')')) else {
        return Vec::new();
    };
    line.get(start + 2..end)
        .unwrap_or("")
        .split(" AND ")
        .filter_map(|term| term.split(['=', '<', '>']).next())
        // A comparison of row values: `(a,b)>(?,?)`.
        .flat_map(|columns| columns.trim_matches(['(', ')']).split(','))
        .filter(|column| !column.is_empty())
        .collect()
}

fn count(accesses: &[(&str, Access)], wanted: (&str, Access)) -> usize {
    accesses.iter().filter(|a| **a == wanted).count()
}

/// Reads that can touch most of a big table.
fn weak_reads(accesses: &[(&str, Access)]) -> usize {
    accesses
        .iter()
        .filter(|(_, a)| matches!(a, Access::Full | Access::Broad))
        .count()
}
