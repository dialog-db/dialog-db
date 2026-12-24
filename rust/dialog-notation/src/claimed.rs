//! A claim as it is stored, so that a document that does not write it can
//! be read against the database that holds it.
//!
//! What is stored is one map of plain data, no form of the notation: the
//! relation in full, whether it holds many values a subject, and the type
//! of a value.
//!
//! | a type | as data |
//! |---|---|
//! | a word, `any`, `keyword` | its text, `"integer"` |
//! | an enum, `[:todo :done]` | the set of its cases |
//! | a record, `{:b (option integer)}` | `{"record" {"b" {"option" "integer"}}}` |
//! | a keyed collection, `{text entity}` | `{"key" "text" "value" "entity"}` |
//!
//! The entity is `claim:` and the reference of that map, so a claim is one
//! claim whatever it is called and in whatever order its members were
//! written. Its short name is a fact beside it, `dialog.meta/name`, with
//! neither the star, which the map says, nor the `!` of the channel. A
//! claim may have several, and one name may be several claims'.
//!
//! What a concept declares for itself is stored as no claim: no author
//! wrote it, and it is worked out again whenever the concept is defined.

use std::str::FromStr;

use base58::ToBase58;
use dialog_corpus::tree::{CLAIM_VALUE, META_NAME};
use dialog_corpus::{Cardinality as Kept, Composite, CompositeKind, Entity, Relation, Value};
use dialog_query::{Statement, Update};

use crate::phase::claim::{Cardinality, Field, Type, bare};
use crate::phase::{Claim, apply, keyword};
use crate::{Error, Syntax};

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

/// The claim stored under `this` as `value`, by the short name `name`.
///
/// Whoever wrote it, it is taken only where it is a claim a document could
/// have written, and `this` is the entity that claim is stored as.
pub(crate) fn read(name: &str, this: &Entity, value: &Value) -> Result<Claim, Aside> {
    if entity(value).ok().as_ref() != Some(this) {
        return Err(Aside::Foreign);
    }
    let claim = form(name, value)
        .and_then(|form| Claim::read(&form).ok())
        .ok_or(Aside::Unread)?;
    match StoredClaim::of(&claim) {
        Ok(stored) if stored.this == *this => Ok(claim),
        _ => Err(Aside::Unread),
    }
}

/// The form of the claim `value` is, by the short name `name`: `None`
/// where it is none.
fn form(name: &str, value: &Value) -> Option<Syntax> {
    let (Value::Symbol(the), Value::Boolean(many), kind) = (
        member(value, "the")?,
        member(value, "many")?,
        member(value, "type")?,
    ) else {
        return None;
    };
    let name = match many {
        true => format!("{name}*"),
        false => name.to_string(),
    };
    let head = Syntax::Application(
        Box::new(keyword(&name)),
        crate::syntax::Parameters {
            items: vec![kind_of(&kind)?.form()],
            terms: Default::default(),
        },
    );
    let the = the.as_str();
    let the = keyword(the.strip_prefix('/').unwrap_or(the));
    Some(apply("claim", vec![head, the]))
}

/// The type `value` says, by [`data`]. What it gives is read again as a
/// claim's before it is used, so a word that is none is found there.
fn kind_of(value: &Value) -> Option<Type> {
    if let Value::String(word) = value {
        return Some(match word.as_str() {
            "any" => Type::Any,
            "keyword" => Type::Keyword,
            word => Type::Word(word.to_string()),
        });
    }
    let Value::Composite(composite) = value else {
        return None;
    };
    if composite.kind() == CompositeKind::Set {
        let cases = composite.items().map(|case| match case {
            Value::Entity(case) => case.as_str().strip_suffix(':').map(str::to_string),
            _ => None,
        });
        return cases.collect::<Option<Vec<_>>>().map(Type::Enum);
    }
    if let Some(Value::Composite(members)) = member(value, "record") {
        let mut fields = Vec::new();
        for (name, held) in members.entries() {
            let Value::String(name) = name else {
                return None;
            };
            let option = member(&held, "option");
            let optional = option.is_some();
            // A claim's record holds no record: a member's type is a word
            // or a set, and what nests deeper is none.
            let kind = match option.unwrap_or(held) {
                kind @ Value::String(_) => kind_of(&kind)?,
                Value::Composite(cases) if cases.kind() == CompositeKind::Set => {
                    kind_of(&Value::Composite(cases))?
                }
                _ => return None,
            };
            fields.push((name, Field { kind, optional }));
        }
        return Some(Type::Record(fields));
    }
    let (Value::String(key), held) = (member(value, "key")?, member(value, "value")?) else {
        return None;
    };
    if member(&held, "key").is_some() || member(&held, "record").is_some() {
        return None;
    }
    Some(Type::Keyed {
        key,
        value: Box::new(kind_of(&held)?),
    })
}

/// `kind` as plain data.
fn data(kind: &Type) -> Result<Value, Error> {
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

/// What the map `value` holds under `key`.
fn member(value: &Value, key: &str) -> Option<Value> {
    let Value::Composite(composite) = value else {
        return None;
    };
    composite
        .entries()
        .find(|(held, _)| matches!(held, Value::String(held) if held == key))
        .map(|(_, value)| value)
}
