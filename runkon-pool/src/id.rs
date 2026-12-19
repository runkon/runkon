//! [`PoolId`]: a pool key as an id that fits in one segment of a URL path.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::PoolError;
use crate::types::PoolKey;

/// An id for a pool, worked out from its [`PoolKey`] and turned back into it, so a route
/// can name a pool whose key contains a `/`.
///
/// ASCII letters, digits and `:`, `.`, `_`, `-`, `*` stand for themselves. Every other
/// byte of the key's UTF-8 text, `~` included, is written as `~` and two upper-case hex
/// digits: `merge:shop/release/1.2` has the id `merge:shop~2Frelease~2F1.2`. A pattern
/// such as `merge:*` has an id too.
///
/// Each key has exactly one id: [`parse`](Self::parse), `FromStr`, `TryFrom<String>` and
/// deserializing all refuse text that isn't what encoding a key gives, with
/// [`PoolError::InvalidPoolId`]. Nothing about an id is stored.
///
/// The keys `.` and `..` are their own ids, and URL clients collapse such path segments,
/// so a host that puts ids in paths shouldn't name a pool that way. The empty key has the
/// empty id; no store accepts it as a pool to size.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(try_from = "String")]
pub struct PoolId(String);

impl PoolKey {
    /// The key's id, for a URL path.
    pub fn id(&self) -> PoolId {
        PoolId(encode(self.as_str()))
    }
}

impl PoolId {
    /// The id written as `id`.
    ///
    /// Errors: [`PoolError::InvalidPoolId`] when no key has exactly this id: a raw byte
    /// that should be encoded, an encoded byte that should be raw, a cut-off or
    /// lower-case escape, or bytes that aren't UTF-8.
    pub fn parse(id: &str) -> Result<Self, PoolError> {
        match decode(id) {
            Some(key) if encode(&key) == id => Ok(Self(id.to_string())),
            _ => Err(PoolError::InvalidPoolId(id.to_string())),
        }
    }

    /// The key this is the id of.
    pub fn key(&self) -> PoolKey {
        // Can't fail: an id is only made by `encode`, or by `parse`, which decoded it.
        let key = decode(&self.0).expect("every PoolId decodes to the key it was made from");
        PoolKey::new(key)
    }

    /// The id's text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The id of a key's text.
fn encode(key: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut id = String::with_capacity(key.len());
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || b":._-*".contains(&byte) {
            id.push(char::from(byte));
        } else {
            id.push('~');
            id.push(char::from(HEX[usize::from(byte >> 4)]));
            id.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
    id
}

/// The text `id` decodes to, or `None` for a broken escape or bytes that aren't UTF-8. It
/// is lenient about everything else, so the caller compares the text's own id with `id`.
fn decode(id: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(id.len());
    let mut at = 0;
    while let Some(&byte) = id.as_bytes().get(at) {
        if byte == b'~' {
            bytes.push(u8::from_str_radix(id.get(at + 1..at + 3)?, 16).ok()?);
            at += 3;
        } else {
            bytes.push(byte);
            at += 1;
        }
    }
    String::from_utf8(bytes).ok()
}

impl fmt::Display for PoolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&PoolKey> for PoolId {
    fn from(key: &PoolKey) -> Self {
        key.id()
    }
}

impl FromStr for PoolId {
    type Err = PoolError;

    fn from_str(id: &str) -> Result<Self, PoolError> {
        Self::parse(id)
    }
}

impl TryFrom<String> for PoolId {
    type Error = PoolError;

    fn try_from(id: String) -> Result<Self, PoolError> {
        Self::parse(&id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::de::value::{Error as ValueError, StrDeserializer};
    use serde::de::IntoDeserializer;

    const KEYS: [&str; 14] = [
        "agent",
        "merge:*",
        "merge:shop/release/1.2",
        "a/b",
        "a~2Fb",
        "a%2Fb",
        "a b",
        "a+b",
        "a~b",
        "100%",
        "café",
        "合并/主",
        "line\nbreak?#&",
        "",
    ];

    const MALFORMED: [&str; 13] = [
        "a/b", "a%2Fb", "a b", "café", "~", "~2", "a~2", "~2f", "~61", "~zz", "~+F", "~FF", "~é",
    ];

    #[test]
    fn every_key_round_trips() {
        for text in KEYS {
            let key = PoolKey::new(text);
            let id = key.id();
            assert!(
                id.as_str()
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b":._-*~".contains(&b)),
                "{id}"
            );
            assert_eq!(id.key(), key);
            assert_eq!(PoolId::parse(id.as_str()).unwrap(), id);
            assert_eq!(id.to_string().parse::<PoolId>().unwrap().key(), key);
            assert_eq!(PoolId::from(&key), id);
        }
    }

    #[test]
    fn ids_are_spelled_as_documented() {
        for (key, id) in [
            ("merge:shop/release/1.2", "merge:shop~2Frelease~2F1.2"),
            ("merge:*", "merge:*"),
            ("a_b-c.d", "a_b-c.d"),
            ("~", "~7E"),
            ("% é", "~25~20~C3~A9"),
        ] {
            assert_eq!(PoolKey::new(key).id().as_str(), id);
        }
    }

    #[test]
    fn two_keys_never_share_an_id() {
        let ids: std::collections::BTreeSet<PoolId> =
            KEYS.iter().map(|k| PoolKey::new(*k).id()).collect();
        assert_eq!(ids.len(), KEYS.len());
    }

    #[test]
    fn a_malformed_id_is_refused() {
        for bad in MALFORMED {
            assert!(
                matches!(PoolId::parse(bad), Err(PoolError::InvalidPoolId(id)) if id == bad),
                "{bad}"
            );
            assert!(PoolId::try_from(bad.to_string()).is_err(), "{bad}");
        }
    }

    fn deserialize(text: &str) -> Result<PoolId, ValueError> {
        let deserializer: StrDeserializer<'_, ValueError> = text.into_deserializer();
        PoolId::deserialize(deserializer)
    }

    #[test]
    fn deserializing_refuses_a_malformed_id() {
        assert_eq!(deserialize("a~2Fb").unwrap().key(), PoolKey::new("a/b"));
        for bad in MALFORMED {
            assert!(deserialize(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_id_serializes_as_its_text() {
        struct Serialized(PoolId);
        impl fmt::Display for Serialized {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.serialize(f)
            }
        }
        let id = PoolKey::new("a/b").id();
        assert_eq!(Serialized(id).to_string(), "a~2Fb");
    }
}
