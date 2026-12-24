//! What the host tells the check: its big tables, its broad columns, its empty database, its
//! exceptions file and its sources. Nothing about a host is built in.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use rusqlite::Connection;

use crate::error::BoxError;

/// The attributes that mark test code when the host gives none of its own.
const DEFAULT_TEST_ATTRIBUTES: [&str; 2] = ["#[cfg(test)]", "#[cfg(all(test,"];

/// The function that makes the empty database the statements are explained on.
type Database = Box<dyn Fn() -> Result<Connection, BoxError>>;

/// The host's configuration of the check.
///
/// ```
/// use runkon_sql_check::CheckConfig;
///
/// let config = CheckConfig::new(|| {
///     let conn = rusqlite::Connection::open_in_memory()?;
///     conn.execute_batch(
///         "CREATE TABLE events (id TEXT PRIMARY KEY, state TEXT NOT NULL);
///          CREATE INDEX idx_events_state ON events (state);",
///     )?;
///     Ok(conn)
/// })
/// .big_tables(["events"])
/// .broad_columns(["state"])
/// .exceptions("query-plan-exceptions.toml")
/// .sources(".")
/// .record_var("MYAPP_SQL_RECORD_DIR");
/// # let _ = config;
/// ```
pub struct CheckConfig {
    pub(crate) big_tables: Vec<String>,
    pub(crate) broad_columns: Vec<String>,
    id_columns: HashMap<String, Vec<String>>,
    database: Database,
    pub(crate) exceptions: PathBuf,
    pub(crate) sources: PathBuf,
    pub(crate) test_attributes: Vec<String>,
    pub(crate) test_crates: Vec<String>,
    pub(crate) record_var: String,
}

impl CheckConfig {
    /// A configuration whose empty database `database` makes. The check calls it once for
    /// the main planner and once for each big table. The database must have the host's
    /// tables and indexes, no rows, no statistics (`sqlite_stat1`), and no recorder.
    ///
    /// The rest starts empty: no big table, no broad column, `id` as each table's id
    /// column, `query-plan-exceptions.toml` and the current folder as the sources, the
    /// attributes `#[cfg(test)]` and `#[cfg(all(test, …))]` as test code, and
    /// `SQL_RECORD_DIR` as the variable.
    pub fn new(database: impl Fn() -> Result<Connection, BoxError> + 'static) -> Self {
        Self {
            big_tables: Vec::new(),
            broad_columns: Vec::new(),
            id_columns: HashMap::new(),
            database: Box::new(database),
            exceptions: PathBuf::from("query-plan-exceptions.toml"),
            sources: PathBuf::from("."),
            test_attributes: DEFAULT_TEST_ATTRIBUTES.map(str::to_owned).to_vec(),
            test_crates: Vec::new(),
            record_var: "SQL_RECORD_DIR".to_owned(),
        }
    }

    /// The tables that grow with use, so that reading one of them whole gets slower for
    /// ever. Only reads of these can fail the check.
    pub fn big_tables<I, S>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.big_tables = lower(tables);
        self
    }

    /// Columns with few different values: an index that starts with one of them can still
    /// match most of a table.
    pub fn broad_columns<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.broad_columns = lower(columns);
        self
    }

    /// The columns of `table` that hold the id of its row or of its parent's row, such as a
    /// child table's foreign key. Without it a table's id column is `id`.
    pub fn id_columns<I, S>(mut self, table: &str, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.id_columns
            .insert(table.to_ascii_lowercase(), lower(columns));
        self
    }

    /// The checked-in exceptions file. The report names it in its advice.
    pub fn exceptions(mut self, path: impl Into<PathBuf>) -> Self {
        self.exceptions = path.into();
        self
    }

    /// The workspace root: the crates directly under it are read, to leave out SQL that only
    /// test code writes.
    pub fn sources(mut self, root: impl Into<PathBuf>) -> Self {
        self.sources = root.into();
        self
    }

    /// One more attribute that marks test code, by the start of its text, such as
    /// `#[cfg(any(test, feature = "test-utils"))]`.
    pub fn test_attribute(mut self, prefix: impl Into<String>) -> Self {
        self.test_attributes.push(prefix.into());
        self
    }

    /// A crate folder under the sources whose whole code is test code, such as a crate of
    /// test helpers.
    pub fn test_crate(mut self, folder: impl Into<String>) -> Self {
        self.test_crates.push(folder.into());
        self
    }

    /// The environment variable the host's recording reads. The check names it when no SQL
    /// was recorded.
    pub fn record_var(mut self, var: impl Into<String>) -> Self {
        self.record_var = var.into();
        self
    }

    /// The exceptions file.
    pub fn exceptions_path(&self) -> &Path {
        &self.exceptions
    }

    /// The workspace root of the sources.
    pub fn sources_root(&self) -> &Path {
        &self.sources
    }

    /// The columns of `table` that hold ids.
    pub(crate) fn ids_of(&self, table: &str) -> Vec<&str> {
        match self.id_columns.get(table) {
            Some(columns) => columns.iter().map(String::as_str).collect(),
            None => vec!["id"],
        }
    }

    pub(crate) fn is_broad(&self, column: &str) -> bool {
        self.broad_columns
            .iter()
            .any(|c| c.eq_ignore_ascii_case(column))
    }

    pub(crate) fn database(&self) -> Result<Connection, BoxError> {
        (self.database)()
    }
}

fn lower<I, S>(names: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    names
        .into_iter()
        .map(|n| n.into().to_ascii_lowercase())
        .collect()
}
