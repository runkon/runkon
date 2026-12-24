//! A small SQL tokenizer, and what the check derives from the tokens: the key that identifies a
//! statement, the tables its aliases stand for, and its variants with other `IN` list lengths.
//!
//! It never fails: text that isn't SQL gives tokens that match nothing.

use std::collections::{BTreeSet, HashMap};

/// Stands for the `{…}` of a format string in the SQL of a source literal. It counts as a letter,
/// so it can be part of a word.
pub(crate) const WILD: char = '\u{1}';

/// How many entries an `IN` list of placeholders is also explained with: SQLite can choose
/// another plan for a list than for one value.
const LIST_LENGTHS: [usize; 2] = [1, 25];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Word,
    /// An identifier in `"…"`, `` `…` `` or `[…]`.
    Quoted,
    Param,
    /// A string, blob or number.
    Literal,
    Op,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Token<'a> {
    pub kind: Kind,
    pub text: &'a str,
    /// Byte offset of `text` in the statement.
    pub start: usize,
}

impl Token<'_> {
    pub fn is_word(&self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }

    pub fn is_op(&self, op: &str) -> bool {
        self.kind == Kind::Op && self.text == op
    }

    fn end(&self) -> usize {
        self.start + self.text.len()
    }

    /// The name this token gives as an identifier, lower case.
    fn name(&self) -> Option<String> {
        match self.kind {
            Kind::Word => Some(self.text.to_ascii_lowercase()),
            Kind::Quoted => {
                let inner = self.text.get(1..self.text.len().saturating_sub(1))?;
                Some(inner.to_ascii_lowercase())
            }
            _ => None,
        }
    }
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == WILD
}

/// Length in bytes of the longest prefix of `s` whose characters all satisfy `pred`.
fn prefix_len(s: &str, pred: impl Fn(char) -> bool) -> usize {
    s.find(|c: char| !pred(c)).unwrap_or(s.len())
}

/// Length of the quoted text at the start of `s`, which begins with a quote. A doubled closing
/// quote is part of the text. Without a closing quote it runs to the end.
fn quoted_len(s: &str, close: char) -> usize {
    let mut chars = s.char_indices().skip(1).peekable();
    while let Some((i, c)) = chars.next() {
        if c != close {
            continue;
        }
        if close != ']' && chars.peek().is_some_and(|&(_, next)| next == close) {
            chars.next();
            continue;
        }
        return i + close.len_utf8();
    }
    s.len()
}

fn number_len(s: &str) -> usize {
    let mut len = prefix_len(s, |c| c.is_ascii_alphanumeric() || c == '.');
    // The sign of an exponent: 1e-3.
    let exponent = !s.starts_with("0x") && s[..len].ends_with(['e', 'E']);
    if exponent && s[len..].starts_with(['+', '-']) {
        len += 1 + prefix_len(&s[len + 1..], |c| c.is_ascii_digit());
    }
    len
}

const LONG_OPS: &[&str] = &["->>", "->", "||", "<=", ">=", "<>", "!=", "==", "<<", ">>"];

/// The tokens of `sql`, without whitespace and comments.
pub(crate) fn tokenize(sql: &str) -> Vec<Token<'_>> {
    let mut tokens = Vec::new();
    let mut pos = 0;
    while let Some(c) = sql[pos..].chars().next() {
        let rest = &sql[pos..];
        if c.is_whitespace() {
            pos += c.len_utf8();
            continue;
        }
        if rest.starts_with("--") {
            pos += rest.find('\n').unwrap_or(rest.len());
            continue;
        }
        if rest.starts_with("/*") {
            pos += rest.find("*/").map_or(rest.len(), |i| i + 2);
            continue;
        }
        let blob = matches!(c, 'x' | 'X') && rest[1..].starts_with('\'');
        let (kind, len) = if blob {
            (Kind::Literal, 1 + quoted_len(&rest[1..], '\''))
        } else if c == '\'' {
            (Kind::Literal, quoted_len(rest, '\''))
        } else if matches!(c, '"' | '`') {
            (Kind::Quoted, quoted_len(rest, c))
        } else if c == '[' {
            (Kind::Quoted, quoted_len(rest, ']'))
        } else if c == '?' {
            let len = prefix_len(&rest[1..], |c| c.is_ascii_digit() || c == WILD);
            (Kind::Param, 1 + len)
        } else if matches!(c, ':' | '@' | '$') {
            (Kind::Param, 1 + prefix_len(&rest[1..], is_word_char))
        } else if c.is_ascii_digit() {
            (Kind::Literal, number_len(rest))
        } else if is_word_char(c) {
            (Kind::Word, prefix_len(rest, is_word_char))
        } else {
            let long = LONG_OPS.iter().find(|op| rest.starts_with(**op));
            (Kind::Op, long.map_or(c.len_utf8(), |op| op.len()))
        };
        tokens.push(Token {
            kind,
            text: &rest[..len],
            start: pos,
        });
        pos += len;
    }
    tokens
}

/// Whether `EXPLAIN QUERY PLAN` is worth running: the statement searches for rows.
pub(crate) fn is_explainable(tokens: &[Token<'_>]) -> bool {
    let Some(first) = tokens.first() else {
        return false;
    };
    if first.is_word("insert") || first.is_word("replace") {
        return tokens.iter().any(|t| t.is_word("select"));
    }
    ["select", "with", "update", "delete"]
        .iter()
        .any(|verb| first.is_word(verb))
}

/// Whether the statement names one of `tables`.
pub(crate) fn names_any(tokens: &[Token<'_>], tables: &[&str]) -> bool {
    tokens
        .iter()
        .filter_map(Token::name)
        .any(|name| tables.contains(&name.as_str()))
}

// ── The key ─────────────────────────────────────────────────────────────────

/// What identifies a statement: its text with one spelling of the whitespace, `?` for every value
/// and placeholder, and one entry in each `IN` list and `VALUES` list.
pub(crate) fn key(sql: &str) -> String {
    key_of(&tokenize(sql))
}

/// A token of a key.
#[derive(Clone, PartialEq)]
struct KeyToken<'a> {
    text: &'a str,
    is_op: bool,
}

pub(crate) fn key_of(tokens: &[Token<'_>]) -> String {
    let mut parts: Vec<KeyToken<'_>> = tokens
        .iter()
        .map(|t| KeyToken {
            text: match t.kind {
                Kind::Param | Kind::Literal => "?",
                _ => t.text,
            },
            is_op: t.kind == Kind::Op,
        })
        .collect();
    while parts.last().is_some_and(|p| p.text == ";") {
        parts.pop();
    }
    let parts = collapse_values(collapse_in_lists(parts, &in_lists(tokens)));
    render(&parts)
}

/// `IN (?, ?, ?)` and `IN ()` become `IN (?)`; `lists` says where they are.
fn collapse_in_lists<'a>(parts: Vec<KeyToken<'a>>, lists: &[InList]) -> Vec<KeyToken<'a>> {
    let mut out: Vec<KeyToken<'a>> = Vec::with_capacity(parts.len());
    let mut lists = lists.iter().peekable();
    let mut i = 0;
    while i < parts.len() {
        if let Some(list) = lists.next_if(|l| l.first == i) {
            out.push(KeyToken {
                text: "?",
                is_op: false,
            });
            i += list.len;
            continue;
        }
        out.push(parts[i].clone());
        i += 1;
    }
    out
}

/// `VALUES (…), (…)` becomes `VALUES (…)` when the groups are the same.
fn collapse_values(parts: Vec<KeyToken<'_>>) -> Vec<KeyToken<'_>> {
    let mut out: Vec<KeyToken<'_>> = Vec::with_capacity(parts.len());
    let mut i = 0;
    while i < parts.len() {
        out.push(parts[i].clone());
        let is_values = parts[i].text.eq_ignore_ascii_case("values");
        i += 1;
        if !is_values {
            continue;
        }
        let Some(first) = group_len(&parts[i..]) else {
            continue;
        };
        let group = &parts[i..i + first];
        out.extend_from_slice(group);
        i += first;
        while parts.get(i).is_some_and(|p| p.text == ",") && parts[i + 1..].starts_with(group) {
            i += 1 + first;
        }
    }
    out
}

/// Number of tokens of the parenthesised group at the start of `parts`.
fn group_len(parts: &[KeyToken<'_>]) -> Option<usize> {
    let mut depth = 0usize;
    for (i, part) in parts.iter().enumerate() {
        match part.text {
            "(" => depth += 1,
            ")" => depth = depth.checked_sub(1)?,
            _ => {}
        }
        if depth == 0 {
            return (i > 0).then_some(i + 1);
        }
    }
    None
}

/// Words after which a `+` or `-` is a sign and not an operation.
const BEFORE_SIGN: &[&str] = &[
    "and", "between", "by", "else", "having", "limit", "not", "on", "or", "select", "then", "where",
];

fn render(parts: &[KeyToken<'_>]) -> String {
    let mut out = String::new();
    let mut after_sign = false;
    for (i, part) in parts.iter().enumerate() {
        let prev = i.checked_sub(1).map(|p| &parts[p]);
        let is_sign_char = part.is_op && matches!(part.text, "+" | "-");
        let glued = match prev {
            None => true,
            Some(p) => {
                matches!(part.text, "," | ")" | ".")
                    || matches!(p.text, "(" | ".")
                    // Two signs in a row would read as a comment.
                    || (after_sign && !is_sign_char)
            }
        };
        if !glued {
            out.push(' ');
        }
        out.push_str(part.text);
        after_sign = is_sign_char
            && prev.is_some_and(|p| {
                (p.is_op && p.text != ")")
                    || BEFORE_SIGN.iter().any(|w| p.text.eq_ignore_ascii_case(w))
            });
    }
    out
}

// ── Aliases ─────────────────────────────────────────────────────────────────

/// Words that can follow a table and aren't its alias.
const NOT_AN_ALIAS: &[&str] = &[
    "as",
    "cross",
    "default",
    "except",
    "full",
    "group",
    "having",
    "indexed",
    "inner",
    "intersect",
    "join",
    "left",
    "limit",
    "natural",
    "not",
    "on",
    "order",
    "outer",
    "returning",
    "right",
    "select",
    "set",
    "union",
    "using",
    "values",
    "where",
];

/// What the names in a query plan stand for: alias or table name to the tables it is used for,
/// all lower case.
pub(crate) type TableNames = HashMap<String, BTreeSet<String>>;

pub(crate) fn table_names(tokens: &[Token<'_>]) -> TableNames {
    let mut names = TableNames::new();
    // One entry per open parenthesis: whether a comma there separates tables.
    let mut in_from = vec![false];
    // The next token names a table.
    let mut expects = false;
    let mut i = 0;
    while i < tokens.len() {
        let token = &tokens[i];
        let after_distinct = i > 0 && tokens[i - 1].is_word("distinct");
        let mut next = i + 1;
        if token.is_op("(") {
            // `FROM (a JOIN b)`: a table, unless a SELECT follows.
            in_from.push(expects);
        } else if token.is_op(")") {
            if in_from.len() > 1 {
                in_from.pop();
            }
            expects = false;
        } else if token.is_op(",") {
            expects = in_from.last().copied().unwrap_or(false);
        } else if token.is_word("from") && !after_distinct {
            set_last(&mut in_from, true);
            expects = true;
        } else if ["join", "update", "into"].iter().any(|w| token.is_word(w)) {
            expects = true;
        } else if ends_from(token) {
            set_last(&mut in_from, false);
            expects = false;
        } else if expects && token.is_word("or") {
            // `UPDATE OR IGNORE t`: skip the word after OR.
            next = i + 2;
        } else if expects {
            expects = false;
            next = read_table(tokens, i, &mut names);
        }
        i = next;
    }
    names
}

fn set_last(stack: &mut [bool], value: bool) {
    if let Some(last) = stack.last_mut() {
        *last = value;
    }
}

/// Whether `token` ends a `FROM` list, or starts a query of its own.
fn ends_from(token: &Token<'_>) -> bool {
    [
        "select",
        "set",
        "where",
        "group",
        "order",
        "limit",
        "union",
        "having",
        "returning",
    ]
    .iter()
    .any(|w| token.is_word(w))
}

/// Read `[schema.]table [[AS] alias]` at `i` into `names`; returns the index after it.
fn read_table(tokens: &[Token<'_>], mut i: usize, names: &mut TableNames) -> usize {
    if tokens.get(i + 1).is_some_and(|t| t.is_op(".")) {
        i += 2;
    }
    let Some(table) = tokens.get(i).and_then(Token::name) else {
        return i + 1;
    };
    i += 1;
    names
        .entry(table.clone())
        .or_default()
        .insert(table.clone());
    if tokens.get(i).is_some_and(|t| t.is_word("as")) {
        i += 1;
    }
    let alias = tokens
        .get(i)
        .and_then(Token::name)
        .filter(|name| !NOT_AN_ALIAS.contains(&name.as_str()));
    if let Some(alias) = alias {
        names.entry(alias).or_default().insert(table);
        i += 1;
    }
    i
}

// ── Variants ────────────────────────────────────────────────────────────────

/// `sql` itself, then `sql` with each `IN` list of placeholders at other lengths.
pub(crate) fn variants(sql: &str, tokens: &[Token<'_>]) -> Vec<String> {
    let mut out = vec![sql.to_owned()];
    for (start, end) in in_lists(tokens)
        .into_iter()
        .filter(|l| l.placeholders)
        .map(|l| entry_range(tokens, l))
    {
        for len in LIST_LENGTHS {
            let list = vec!["?"; len].join(", ");
            let variant = format!("{}{list}{}", &sql[..start], &sql[end..]);
            if !out.contains(&variant) {
                out.push(variant);
            }
        }
    }
    out
}

/// An `IN (…)` list that holds only placeholders or literals: the index of its first entry (the
/// `)` for an empty list) and how many tokens its entries take.
#[derive(Debug, Clone, Copy)]
struct InList {
    first: usize,
    len: usize,
    /// Whether every entry is a placeholder, so that a variant can write others in its place.
    placeholders: bool,
}

/// Every `IN (…)` list of only placeholders and literals. An empty `IN ()` is one too. This is
/// the one place that decides what counts as such a list, for the key and for the variants.
fn in_lists(tokens: &[Token<'_>]) -> Vec<InList> {
    let mut lists = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        if !(token.is_word("in") && tokens.get(i + 1).is_some_and(|t| t.is_op("("))) {
            continue;
        }
        let list = &tokens[i + 2..];
        let len = list
            .iter()
            .position(|t| !matches!(t.kind, Kind::Param | Kind::Literal) && !t.is_op(","))
            .unwrap_or(list.len());
        if list.get(len).is_some_and(|t| t.is_op(")")) {
            let placeholders = list[..len].iter().all(|t| t.kind != Kind::Literal);
            lists.push(InList {
                first: i + 2,
                len,
                placeholders,
            });
        }
    }
    lists
}

/// The byte range of the entries of `list`; empty, just after the `(`, for an empty list.
fn entry_range(tokens: &[Token<'_>], list: InList) -> (usize, usize) {
    match list.len {
        0 => (tokens[list.first - 1].end(), tokens[list.first - 1].end()),
        n => (tokens[list.first].start, tokens[list.first + n - 1].end()),
    }
}
