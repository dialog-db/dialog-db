//! A claim as it is stored, so that a document that does not write it can
//! be read against the database that holds it.
//!
//! What is stored is one map of plain data, no form of the notation, of
//! three entries, each key a text:
//!
//! | key | value |
//! |---|---|
//! | `"the"` | the relation in full, a symbol: `app.todo/title`. A keyed collection is kept in a domain and has no name of its own: the symbol is the domain after a slash, `/app.todo.list` |
//! | `"many"` | a boolean: whether a subject holds many values |
//! | `"type"` | the type of a value, as data |
//!
//! | a type | as data |
//! |---|---|
//! | a word, `any`, `keyword` | its text, `"integer"` |
//! | an enum, `[:todo :done]` | the set of its cases, each the entity its keyword is, `todo:` and `done:`, and no text |
//! | a record, `{:b (option integer)}` | `{"record" {"b" {"option" "integer"}}}` |
//! | a keyed collection, `{text entity}` | `{"key" "text" "value" "entity"}` |
//!
//! The entity is `claim:` and the reference of that map, so a claim is one
//! claim whatever it is called and in whatever order its members were
//! written. `tests/claimed_names.rs` holds the entity of a claim of each
//! type, spelled out. Its short name is a fact beside it, `dialog.meta/name`, with
//! neither the star, which the map says, nor the `!` of the channel. A
//! claim may have several, and one name may be several claims'.
//!
//! What a concept declares for itself is stored as no claim: no author
//! wrote it, and it is worked out again whenever the concept is defined. A
//! document that names the concept finds it by its rules
//! ([`check_on`](crate::check_on)).

use std::str::FromStr;

use base58::ToBase58;
use dialog_corpus::tree::{CLAIM_VALUE, META_NAME};
use dialog_corpus::{Cardinality as Kept, Composite, Entity, Relation, Value};
use dialog_query::{Statement, Update};

use crate::phase::claim::{Cardinality, Type, bare};
use crate::phase::{Claim, keyword};
use crate::{Error, Syntax};

#[cfg(feature = "repository")]
mod read;
#[cfg(feature = "repository")]
pub(crate) use read::read;

/// The scheme of the entity a claim is stored as.
const SCHEME: &str = "claim:";

/// A claim as it is stored: the value that says it, the entity that value
/// names, and one short name of it.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredClaim {
    /// Its entity: `claim:` and the reference of its value.
    pub this: Entity,
    /// Its short name, `todo/title`, with no star.
    pub name: String,
    /// The relation, whether it holds many, and the type of a value.
    pub value: Value,
}

impl Statement for StoredClaim {
    fn assert(self, update: &mut impl Update) {
        self.write(|the, of, is| update.record(the, of, is, Kept::Many));
    }

    fn retract(self, update: &mut impl Update) {
        self.write(|the, of, is| update.unrecord(the, of, is));
    }
}

impl StoredClaim {
    /// `claim` as it is stored.
    pub fn of(claim: &Claim) -> Result<StoredClaim, Error> {
        let value = map([
            ("the", symbol(&claim.the)?),
            (
                "many",
                Value::Boolean(claim.cardinality == Cardinality::Many),
            ),
            ("type", data(&claim.value)?),
        ])?;
        Ok(StoredClaim {
            this: entity(&value)?,
            name: bare(&claim.name).to_string(),
            value,
        })
    }

    fn write(self, mut write: impl FnMut(Relation, Entity, Value)) {
        let named = called(&self.name);
        for (the, is) in [(CLAIM_VALUE, Some(self.value)), (META_NAME, named)] {
            if let (Ok(the), Some(is)) = (the.parse(), is) {
                write(the, self.this.clone(), is);
            }
        }
    }
}

/// A claim a document took from a database for a name it does not claim.
#[derive(Debug, Clone, PartialEq)]
pub struct Taken {
    /// The name, as a claim of it is written: `todo/tag*`.
    pub name: String,
    /// The claim's entity.
    pub this: Entity,
    /// The claim, as a document writes it: written in the document, it
    /// says what the name is there whatever a database comes to hold.
    pub claim: String,
}

/// A name a database holds that names no claim that can be used.
#[derive(Debug, Clone, PartialEq)]
pub struct SetAside {
    /// The name the document uses, `todo/tag`.
    pub name: String,
    /// The entity the name is on.
    pub this: Entity,
    /// Why it is set aside.
    pub why: Aside,
}

/// Why a claim a database holds is set aside.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Aside {
    /// The entity holds no claim's value.
    #[error("no claim is stored under it")]
    Absent,
    /// The entity is not the reference of the value under it: what is
    /// there is not the claim the entity is of.
    #[error("what is stored under it is not the claim it is the entity of")]
    Foreign,
    /// The value is no claim this release reads.
    #[error("what is stored under it is no claim this release reads")]
    Unread,
}

impl std::fmt::Display for SetAside {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`:{}` is also a name of `{}` in the database, which is set aside: {}",
            self.name, self.this, self.why
        )
    }
}

/// Whether `entity` is of the scheme claims are stored under.
pub(crate) fn is_claim(entity: &Entity) -> bool {
    entity.as_str().starts_with(SCHEME)
}

/// The value a name is stored as: the entity a keyword is.
pub(crate) fn called(name: &str) -> Option<Value> {
    match keyword(name) {
        Syntax::Constant(name) => Some(name),
        _ => None,
    }
}

/// `kind` as plain data.
pub(crate) fn data(kind: &Type) -> Result<Value, Error> {
    let text = |word: &str| Value::String(word.to_string());
    Ok(match kind {
        Type::Any => text("any"),
        Type::Keyword => text("keyword"),
        Type::Word(word) => text(word),
        Type::Enum(cases) => {
            let cases = cases.iter().map(|case| {
                called(case).ok_or_else(|| Error::Refused(format!("`:{case}` is no keyword")))
            });
            composite(Composite::set(cases.collect::<Result<Vec<_>, _>>()?))?
        }
        Type::Record(members) => {
            let mut held = Vec::with_capacity(members.len());
            for (name, field) in members {
                let kind = data(&field.kind)?;
                let kind = match field.optional {
                    true => map([("option", kind)])?,
                    false => kind,
                };
                held.push((text(name), kind));
            }
            map([("record", composite(Composite::map(held))?)])?
        }
        Type::Keyed { key, value } => map([("key", text(key)), ("value", data(value)?)])?,
    })
}

fn entity(value: &Value) -> Result<Entity, Error> {
    let reference = value.reference().as_bytes().to_base58();
    Entity::from_str(&format!("{SCHEME}{reference}"))
        .map_err(|error| Error::Refused(error.to_string()))
}

/// The relation `the` is, or the domain a collection is kept in, which has
/// no name of its own.
fn symbol(the: &str) -> Result<Value, Error> {
    let spelled = match the.contains('/') {
        true => the.to_string(),
        false => format!("/{the}"),
    };
    Relation::from_str(&spelled)
        .map(Value::Symbol)
        .map_err(|error| Error::InvalidRelation(error.to_string()))
}

fn map<const N: usize>(entries: [(&str, Value); N]) -> Result<Value, Error> {
    composite(Composite::map(
        entries.map(|(key, value)| (Value::String(key.to_string()), value)),
    ))
}

fn composite(made: Result<Composite, dialog_corpus::CompositeError>) -> Result<Value, Error> {
    made.map(Value::Composite)
        .map_err(|error| Error::Refused(error.to_string()))
}
