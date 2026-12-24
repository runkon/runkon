//! The checked-in list of statements that may keep a bad plan.
//!
//! ```toml
//! [[exception]]
//! statement = "SELECT id FROM events ORDER BY id DESC LIMIT ?"
//! reason = "The newest page: it reads the primary key and stops at the limit."
//! ```

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

use crate::error::{io, Error, Result};
use crate::sql;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default, rename = "exception")]
    exceptions: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    statement: String,
    reason: String,
}

/// The exceptions: a statement's key to the reason it is allowed.
#[derive(Debug, Default)]
pub struct Exceptions {
    by_key: BTreeMap<String, String>,
}

impl Exceptions {
    /// Read the exceptions file at `path`.
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(io(path))?;
        Self::parse(&text).map_err(|message| Error::Exceptions {
            path: path.to_path_buf(),
            message,
        })
    }

    /// Parse the file's text. An unknown key, an empty statement or reason, and two entries for
    /// one statement are errors.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        let file: File = toml::from_str(text).map_err(|e| e.to_string())?;
        let mut by_key = BTreeMap::new();
        for entry in file.exceptions {
            let key = sql::key(&entry.statement);
            if key.is_empty() {
                return Err("an exception has an empty statement".into());
            }
            if entry.reason.trim().is_empty() {
                return Err(format!("the exception for `{key}` has no reason"));
            }
            if by_key.contains_key(&key) {
                return Err(format!("two exceptions for `{key}`"));
            }
            by_key.insert(key, entry.reason);
        }
        Ok(Self { by_key })
    }

    /// How many entries the file has.
    pub fn len(&self) -> usize {
        self.by_key.len()
    }

    /// Whether the file has no entry.
    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    pub(crate) fn reason(&self, key: &str) -> Option<&str> {
        self.by_key.get(key).map(String::as_str)
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &String> {
        self.by_key.keys()
    }
}
