//! [`Symbol`] is a symbol value, as edn has them: qualified (`ns/name`)
//! or unqualified (`name`).

use std::cmp::Ordering;
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::hash::{Hash, Hasher};
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{DialogCorpusError, RELATION_LENGTH, Relation};

/// A symbol value: qualified, `ns/name`, or unqualified, `name`.
///
/// A qualified symbol is a [`Relation`], and admits what a relation
/// admits: text of at most [`RELATION_LENGTH`] bytes that holds a `/`
/// and no NUL. That is wider than edn's grammar, so every symbol an
/// earlier release stored reads back, and its bytes are the relation's.
/// `/name` is a qualified symbol whose namespace is empty; it is not
/// `name`.
///
/// An unqualified symbol holds no `/` and follows edn's grammar for a
/// symbol: at most [`RELATION_LENGTH`] bytes of ASCII alphanumerics and
/// `. * + ! - _ ? $ % & = < >`, with `:` and `#` after the first byte;
/// it does not start with a digit, and when it starts with `-`, `+` or
/// `.`, its second byte is no digit. It is stored as its name.
///
/// Symbols compare, order and hash by their text, which is the order of
/// their bytes in an index: `b` sorts after `a/z` and before `b/a`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct Symbol(Inner);

#[derive(Clone)]
enum Inner {
    Qualified(Relation),
    Unqualified(Arc<str>),
}

impl Symbol {
    /// The symbol's text, `ns/name` or `name`.
    pub fn as_str(&self) -> &str {
        match &self.0 {
            Inner::Qualified(relation) => relation.as_str(),
            Inner::Unqualified(name) => name,
        }
    }

    /// Whether the symbol has a namespace part, that is, a `/`.
    pub fn is_qualified(&self) -> bool {
        matches!(self.0, Inner::Qualified(_))
    }

    /// The relation a qualified symbol is; `None` for an unqualified one.
    pub fn relation(&self) -> Option<&Relation> {
        match &self.0 {
            Inner::Qualified(relation) => Some(relation),
            Inner::Unqualified(_) => None,
        }
    }

    /// The bytes the symbol takes in a stored value: its text, padded
    /// with zeros to [`RELATION_LENGTH`].
    pub fn key_bytes(&self) -> [u8; RELATION_LENGTH] {
        match &self.0 {
            Inner::Qualified(relation) => *relation.key_bytes(),
            Inner::Unqualified(name) => {
                let mut bytes = [0; RELATION_LENGTH];
                bytes[..name.len()].copy_from_slice(name.as_bytes());
                bytes
            }
        }
    }

    /// Reads a symbol from what a store holds. A qualified one is read as
    /// a relation is; an unqualified one that breaks the grammar is a
    /// corrupt entry.
    pub(crate) fn from_stored(text: String) -> Result<Self, DialogCorpusError> {
        if text.contains('/') {
            return Ok(Symbol(Inner::Qualified(Relation::try_from(text)?)));
        }
        Self::check_stored(&text)?;
        Ok(Symbol(Inner::Unqualified(text.into())))
    }

    /// What [`from_stored`](Self::from_stored) checks, on borrowed text,
    /// with every failure a corrupt entry: a qualified symbol is checked
    /// as a stored relation is, an unqualified one against the grammar.
    pub(crate) fn check_stored(text: &str) -> Result<(), DialogCorpusError> {
        if text.contains('/') {
            return super::view::check_relation(text);
        }
        unqualified(text).map_err(|reason| {
            DialogCorpusError::CorruptEntry(format!("stored symbol {text:?} {reason}"))
        })
    }
}

/// Checks an unqualified symbol against edn's grammar, saying what is
/// wrong when it is not one.
fn unqualified(text: &str) -> Result<(), &'static str> {
    let bytes = text.as_bytes();
    let Some(&first) = bytes.first() else {
        return Err("is empty");
    };
    if bytes.len() > RELATION_LENGTH {
        return Err("is longer than a symbol can be");
    }
    if first.is_ascii_digit() {
        return Err("starts with a digit");
    }
    if matches!(first, b'-' | b'+' | b'.') && bytes.get(1).is_some_and(u8::is_ascii_digit) {
        return Err("reads as a number");
    }
    if matches!(first, b':' | b'#') {
        return Err("starts with a byte edn reserves");
    }
    if !bytes.iter().all(|byte| SYMBOL[usize::from(*byte)]) {
        return Err("holds a byte no symbol holds");
    }
    Ok(())
}

/// The bytes an unqualified symbol may hold.
static SYMBOL: [bool; 256] = {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = (byte as u8).is_ascii_alphanumeric();
        byte += 1;
    }
    let others = b".*+!-_?$%&=<>:#";
    let mut index = 0;
    while index < others.len() {
        table[others[index] as usize] = true;
        index += 1;
    }
    table
};

impl From<Relation> for Symbol {
    fn from(relation: Relation) -> Self {
        Symbol(Inner::Qualified(relation))
    }
}

impl TryFrom<Symbol> for Relation {
    type Error = DialogCorpusError;

    fn try_from(symbol: Symbol) -> Result<Self, Self::Error> {
        match symbol.0 {
            Inner::Qualified(relation) => Ok(relation),
            Inner::Unqualified(name) => Err(DialogCorpusError::UnqualifiedSymbol(name.to_string())),
        }
    }
}

impl TryFrom<String> for Symbol {
    type Error = DialogCorpusError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        if text.contains('/') {
            return Relation::try_from(text)
                .map(Symbol::from)
                .map_err(|error| DialogCorpusError::InvalidSymbol(error.to_string()));
        }
        match unqualified(&text) {
            Ok(()) => Ok(Symbol(Inner::Unqualified(text.into()))),
            Err(reason) => Err(DialogCorpusError::InvalidSymbol(format!(
                "{text:?} {reason}"
            ))),
        }
    }
}

impl FromStr for Symbol {
    type Err = DialogCorpusError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Symbol::try_from(text.to_owned())
    }
}

impl From<Symbol> for String {
    fn from(symbol: Symbol) -> Self {
        match symbol.0 {
            Inner::Qualified(relation) => relation.into(),
            Inner::Unqualified(name) => name.to_string(),
        }
    }
}

impl From<&Symbol> for String {
    fn from(symbol: &Symbol) -> Self {
        symbol.as_str().to_owned()
    }
}

impl PartialEq for Symbol {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for Symbol {}

impl PartialOrd for Symbol {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Symbol {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for Symbol {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl PartialEq<Relation> for Symbol {
    fn eq(&self, other: &Relation) -> bool {
        self.relation() == Some(other)
    }
}

impl Debug for Symbol {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_tuple("Symbol").field(&self.as_str()).finish()
    }
}

impl Display for Symbol {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(self.as_str())
    }
}
