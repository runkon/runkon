//! Whether a statement is the host's or only a test's, and which crate writes it, found in the
//! string literals of the Rust sources.
//!
//! Tests run a lot of SQL of their own, such as `SELECT COUNT(*) FROM events`, on the same
//! connections as the code they test. A statement is left out of the check only when its text is
//! in test code and not in the host's; in any unclear case it counts as the host's.

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::path::{Path, PathBuf};

use regex_lite::Regex;

use crate::config::CheckConfig;
use crate::error::{io, Error, Result};
use crate::sql::{self, WILD};

/// The crate a statement is counted under when no source has its text.
pub(crate) const UNKNOWN_CRATE: &str = "unknown";

#[derive(Default)]
struct Literals {
    /// Keys of the literals without a `{…}`, with the crates that hold them.
    exact: HashMap<String, BTreeSet<String>>,
    /// Those with one, as patterns over keys, with the crate that holds each.
    templates: Vec<(Regex, String)>,
}

impl Literals {
    fn matches_template(&self, key: &str) -> bool {
        self.templates.iter().any(|(t, _)| t.is_match(key))
    }

    /// The crate whose literal matches `key`: an exact one first.
    fn crate_of(&self, key: &str) -> Option<&str> {
        if let Some(crates) = self.exact.get(key) {
            return crates.iter().next().map(String::as_str);
        }
        self.templates
            .iter()
            .find(|(t, _)| t.is_match(key))
            .map(|(_, krate)| krate.as_str())
    }
}

/// The SQL in the string literals of a workspace's sources.
#[derive(Default)]
pub struct Origins {
    host: Literals,
    test: Literals,
}

/// A source file: its crate folder, whether it is all test code, its text and its test items.
struct Source {
    krate: String,
    path: PathBuf,
    is_test: bool,
    text: String,
    ranges: Vec<Range<usize>>,
}

impl Origins {
    /// Read the sources of the crates directly under the config's
    /// [`sources`](CheckConfig::sources). A crate's `tests/` folder, the items under one of its
    /// test attributes, the files of the test modules declared there, and the crates named by
    /// [`test_crate`](CheckConfig::test_crate) are test code.
    pub fn scan(config: &CheckConfig) -> Result<Self> {
        let root = config.sources_root();
        let mut files = Vec::new();
        for entry in std::fs::read_dir(root).map_err(io(root))? {
            let krate = entry.map_err(io(root))?.path();
            if !krate.join("Cargo.toml").is_file() {
                continue;
            }
            let name = krate
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let all_test = config.test_crates.iter().any(|c| *c == name);
            for (dir, is_test) in [("src", all_test), ("tests", true)] {
                let dir = krate.join(dir);
                if dir.is_dir() {
                    let mut found = Vec::new();
                    rust_files(&dir, is_test, &mut found)?;
                    files.extend(found.into_iter().map(|(p, t)| (name.clone(), p, t)));
                }
            }
        }
        if files.is_empty() {
            return Err(Error::NoSources(root.to_path_buf()));
        }

        let mut sources = Vec::new();
        let mut test_modules: Vec<PathBuf> = Vec::new();
        for (krate, path, is_test) in files {
            let text = std::fs::read_to_string(&path).map_err(io(&path))?;
            let test_code = TestCode::find(&text, &config.test_attributes);
            let base = module_dir(&path);
            test_modules.extend(test_code.modules.iter().map(|m| base.join(m)));
            sources.push(Source {
                krate,
                path,
                is_test,
                text,
                ranges: test_code.ranges,
            });
        }

        let mut origins = Self::default();
        for source in &sources {
            let path = &source.path;
            let is_test = source.is_test
                || test_modules
                    .iter()
                    .any(|m| path.with_extension("") == *m || path.starts_with(m));
            let ranges = &source.ranges;
            origins.add_source(&source.krate, &source.text, |at| {
                is_test || ranges.iter().any(|r| r.contains(&at))
            });
        }
        Ok(origins)
    }

    /// Add the literals of one source file of `krate`; `is_test` tells whether the code at a
    /// byte offset is test code.
    fn add_source(&mut self, krate: &str, text: &str, is_test: impl Fn(usize) -> bool) {
        for (at, literal) in string_literals(text) {
            let test = is_test(at);
            let side = if test { &mut self.test } else { &mut self.host };
            side.add(krate, &literal, test);
        }
    }

    /// Whether the statement with this key is in test code and not in the host's. A literal
    /// without `{…}` counts before one with it, and the host's code wins a tie.
    pub(crate) fn is_test_only(&self, key: &str) -> bool {
        if self.host.exact.contains_key(key) {
            return false;
        }
        self.test.exact.contains_key(key)
            || (!self.host.matches_template(key) && self.test.matches_template(key))
    }

    /// The crate that writes the statement with this key: the host's code first, then a
    /// test's, else [`UNKNOWN_CRATE`].
    pub(crate) fn crate_of(&self, key: &str) -> &str {
        if !self.is_test_only(key) {
            if let Some(krate) = self.host.crate_of(key) {
                return krate;
            }
        }
        self.test.crate_of(key).unwrap_or(UNKNOWN_CRATE)
    }

    /// Origins from source texts, each of the crate `krate`, with the default test attributes.
    #[cfg(test)]
    pub(crate) fn of_sources(krate: &str, sources: &[&str]) -> Self {
        let attributes = ["#[cfg(test)]".to_owned(), "#[cfg(all(test,".to_owned()];
        let mut origins = Self::default();
        for source in sources {
            let ranges = TestCode::find(source, &attributes).ranges;
            origins.add_source(krate, source, |at| ranges.iter().any(|r| r.contains(&at)));
        }
        origins
    }
}

const VERBS: [&str; 6] = ["select", "with", "update", "delete", "insert", "replace"];

impl Literals {
    /// Add the statements in `literal`, which may hold several with `;` between them.
    fn add(&mut self, krate: &str, literal: &str, is_test: bool) {
        // Most literals aren't SQL.
        let lower = literal.to_ascii_lowercase();
        if !VERBS.iter().any(|verb| lower.contains(verb)) {
            return;
        }
        let text = replace_arguments(literal);
        let tokens = sql::tokenize(&text);
        for statement in tokens.split(|t| t.is_op(";")) {
            let Some(first) = statement.first() else {
                continue;
            };
            let has_verb = if first.text.starts_with(WILD) {
                VERBS.iter().any(|v| statement.iter().any(|t| t.is_word(v)))
            } else {
                VERBS.iter().any(|v| first.is_word(v))
            };
            if !has_verb {
                continue;
            }
            let key = sql::key_of(statement);
            if !key.contains(WILD) {
                self.exact.entry(key).or_default().insert(krate.to_owned());
            } else if let Some(template) = template(&key, is_test) {
                self.templates.push((template, krate.to_owned()));
            }
        }
    }
}

/// `literal` with each `{…}` of a format string replaced by [`WILD`], and `{{` by `{`.
fn replace_arguments(literal: &str) -> String {
    let mut out = String::with_capacity(literal.len());
    let mut rest = literal;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        if let Some(escaped) = after.strip_prefix('{') {
            out.push('{');
            rest = escaped;
        } else if let Some(close) = after.find('}') {
            out.push(WILD);
            rest = &after[close + 1..];
        } else {
            out.push('{');
            rest = after;
        }
    }
    out.push_str(rest);
    out.replace("}}", "}")
}

/// The pattern for a key with [`WILD`] in it. A `{…}` in the host's code can stand for any text,
/// also none; in a test it stands for one word, or a test's `SELECT {cols} FROM {table}` would
/// hide the host's queries.
fn template(key: &str, is_test: bool) -> Option<Regex> {
    let mut pattern = String::from("^");
    let mut rest = key;
    while let Some(at) = rest.find(WILD) {
        let before = &rest[..at];
        rest = rest[at..].trim_start_matches(WILD);
        if is_test {
            pattern.push_str(&regex_lite::escape(before));
            pattern.push_str(r"[\w?]+");
        } else {
            pattern.push_str(&regex_lite::escape(before.trim_end()));
            pattern.push_str(".*");
            rest = rest.trim_start();
        }
    }
    pattern.push_str(&regex_lite::escape(rest));
    pattern.push('$');
    Regex::new(&pattern).ok()
}

// ── The sources ─────────────────────────────────────────────────────────────

fn rust_files(dir: &Path, is_test: bool, out: &mut Vec<(PathBuf, bool)>) -> Result<()> {
    for entry in std::fs::read_dir(dir).map_err(io(dir))? {
        let path = entry.map_err(io(dir))?.path();
        if path.is_dir() {
            rust_files(&path, is_test, out)?;
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push((path, is_test));
        }
    }
    Ok(())
}

/// The folder that holds the files of the modules declared in `file`.
fn module_dir(file: &Path) -> PathBuf {
    let is_root = file
        .file_stem()
        .is_some_and(|s| s == "mod" || s == "lib" || s == "main");
    if is_root {
        file.parent().unwrap_or(file).to_path_buf()
    } else {
        file.with_extension("")
    }
}

/// The parts of a source file that only tests compile.
#[derive(Default)]
struct TestCode {
    /// Byte ranges of the items under a test attribute.
    ranges: Vec<Range<usize>>,
    /// Names of the modules among them.
    modules: Vec<String>,
}

impl TestCode {
    /// Found by the layout that rustfmt gives: an item ends at the first line that closes it at
    /// the indentation of its attribute.
    fn find(text: &str, attributes: &[String]) -> Self {
        let mut found = Self::default();
        let mut offset = 0;
        let mut lines = text.split_inclusive('\n').map(|line| {
            let start = offset;
            offset += line.len();
            (start, line.trim_end())
        });
        while let Some((start, line)) = lines.next() {
            let code = line.trim_start();
            if !attributes.iter().any(|a| code.starts_with(a.as_str())) {
                continue;
            }
            let indent = &line[..line.len() - code.len()];
            let mut end = start + line.len();
            let mut item_started = false;
            let mut opened = false;
            for (at, line) in lines.by_ref() {
                end = at + line.len();
                let code = line.trim_start();
                if !item_started && (code.starts_with("#[") || code.starts_with("//")) {
                    continue;
                }
                if !item_started {
                    found.modules.extend(module_name(code).map(str::to_owned));
                    // A field or a match arm.
                    if code.ends_with(',') {
                        break;
                    }
                    item_started = true;
                }
                let closes = line
                    .strip_prefix(indent)
                    .is_some_and(|l| l.starts_with(['}', ']']));
                if opened && closes {
                    break;
                }
                if code.ends_with('{') {
                    opened = true;
                } else if !opened && (code.ends_with(';') || code.ends_with('}')) {
                    break;
                }
            }
            found.ranges.push(start..end);
        }
        found
    }
}

/// The name in `[pub] mod name;` or `[pub] mod name {`.
fn module_name(code: &str) -> Option<&str> {
    let (before, after) = code.split_once("mod ")?;
    let is_declaration = before.is_empty() || (before.starts_with("pub") && before.ends_with(' '));
    let name = after.trim_end_matches(['{', ';', ' ']);
    let is_name = !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_');
    (is_declaration && is_name).then_some(name)
}

/// Every string literal of a Rust source, with its byte offset and its value.
fn string_literals(text: &str) -> Vec<(usize, String)> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let rest = &bytes[i..];
        match bytes[i] {
            b'/' if rest.starts_with(b"//") => {
                i += rest.iter().position(|b| *b == b'\n').unwrap_or(rest.len());
            }
            b'/' if rest.starts_with(b"/*") => i += block_comment_len(rest),
            b'\'' => i += char_len(&text[i..]),
            b'"' => {
                let (value, len) = read_string(&text[i..]);
                out.push((i, value));
                i += len;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let word = rest
                    .iter()
                    .position(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
                    .unwrap_or(rest.len());
                let is_raw = matches!(&rest[..word], b"r" | b"br");
                match is_raw.then(|| read_raw_string(&text[i + word..])).flatten() {
                    Some((value, len)) => {
                        out.push((i, value.to_owned()));
                        i += word + len;
                    }
                    None => i += word,
                }
            }
            // A byte of a longer character never equals one of the ASCII bytes above, so `i` is
            // on a character boundary wherever `text` is sliced.
            _ => i += 1,
        }
    }
    out
}

/// Length of the block comment at the start of `bytes`; block comments nest.
fn block_comment_len(bytes: &[u8]) -> usize {
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i..].starts_with(b"/*") {
            depth += 1;
            i += 2;
        } else if bytes[i..].starts_with(b"*/") {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return i;
            }
        } else {
            i += 1;
        }
    }
    bytes.len()
}

/// Length of the character literal at the start of `text`, or of the quote alone when it starts a
/// lifetime.
fn char_len(text: &str) -> usize {
    let mut chars = text.char_indices().skip(1);
    match chars.next() {
        // An escape: skip the escaped character, which can be a quote.
        Some((_, '\\')) => text
            .get(3..)
            .and_then(|rest| rest.find('\''))
            .map_or(1, |close| 3 + close + 1),
        Some(_) => match chars.next() {
            Some((close, '\'')) => close + 1,
            _ => 1,
        },
        None => 1,
    }
}

/// The value and the length of the string literal at the start of `text`.
fn read_string(text: &str) -> (String, usize) {
    let mut value = String::new();
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return (value, i + 1),
            '\\' => match chars.next() {
                Some((_, 'n')) => value.push('\n'),
                Some((_, 't')) => value.push('\t'),
                Some((_, 'r')) => value.push('\r'),
                // A line continuation drops the line break and the next line's indentation.
                Some((_, '\n')) => while chars.next_if(|(_, c)| c.is_whitespace()).is_some() {},
                // A character by its code, which SQL here doesn't use: keep the braces out.
                Some((_, 'u')) => while chars.next_if(|(_, c)| *c != '}' && *c != '"').is_some() {},
                Some((_, escaped)) => value.push(escaped),
                None => break,
            },
            _ => value.push(c),
        }
    }
    (value, text.len())
}

/// The value and the length of the raw string at the start of `text`, after its `r`; `None` when
/// it is none, as in a raw identifier.
fn read_raw_string(text: &str) -> Option<(&str, usize)> {
    let hashes = text.len() - text.trim_start_matches('#').len();
    let inner = text[hashes..].strip_prefix('"')?;
    let close = format!("\"{}", "#".repeat(hashes));
    let len = inner.find(&close)?;
    Some((&inner[..len], hashes + 1 + len + close.len()))
}
