//! A claim as it is stored, so that a document that does not write it can
//! be read against the database that holds it.
//!
//! What is stored is one map of plain data, no form of the notation, of
//! two entries, each key a text:
//!
//! | key | value |
//! |---|---|
//! | `"the"` | the relation in full, a symbol: `app.todo/title`. A keyed collection is kept in a domain and has no name of its own: the symbol is the domain after a slash, `/app.todo.list` |
//! | `"type"` | the type of a value, as data |
//!
//! | a type | as data |
//! |---|---|
//! | one a subject may have no value of, `(option text)` | `{"option" "text"}`, around any type but a record or a collection |
//! | one only rules give, `(virtual integer)` | `{"virtual" "integer"}`, and `{"option" {"virtual" "integer"}}` of one a subject may have no value of |
//! | a word, `any`, `keyword` | its text, `"integer"` |
//! | an enum, `[:todo :done]` | the set of its cases, each the entity its keyword is, `todo:` and `done:`, and no text |
//! | a record, `{:b (option integer)}` | `{"record" {"b" {"option" "integer"}}}` |
//! | a keyed collection, `{text entity}` | `{"key" "text" "value" "entity"}` |
//!
//! The entity is `concept:` and the reference of that map, so a claim is one
//! claim whatever it is called and in whatever order its members were
//! written. `tests/claimed_names.rs` holds the entity of a claim of each
//! type, spelled out.
//!
//! It is stored under its short name: one fact, `dialog.concept/value`, whose
//! entity is the name, `todo/title:`, with neither the star nor the `!` of the
//! channel, which a use of it says, and whose value is the map. So one read
//! by the name gives every claim of it, and nothing says which claim a name
//! means but the claim. A claim may have several names, a fact of each, and
//! one name may be several claims'.
//!
//! The same fact is stored under its relation, `app.todo/title:`, or the
//! domain of a collection, `app.todo.list:`, so that a write that names the
//! relation and no short name can be held to it. A short name is never
//! spelled as a relation is, so the two are told apart. Neither fact needs
//! the other: a claim found under its relation alone, as where a peer took
//! its name back, is a claim of that relation that no name means, and one
//! found under a name alone is what the name means. Applying a document that
//! makes the claim stores whichever is missing.
//!
//! Whether a subject may have no value, and whether only rules give one, are
//! part of what a claim says, so a claim with a mark and one without are stored
//! as two. They are one relation of one type all the same, and a name both are
//! stored under is not left open. A subject may have no value where either says
//! so, and a read has to say it; only rules give the values where both say so.
//! What a document claims itself is what the name means there.
//!
//! A member of a record may be marked `{"virtual" "integer"}` too. No document
//! declares, reads or writes one yet, and the other members of a record a later
//! release stored so are read and written as ever.
//!
//! A view needs no claim: where none declares its name, it brings one of its
//! own, of the relation `concept.todo/page` for `:todo/page`, and that is
//! stored too. No author wrote it, but without it a replica that holds the
//! view could not ask for it by its name. A claim an author writes of the name
//! later, of the same type, is what the name means from then on.

use std::str::FromStr;

#[cfg(feature = "repository")]
use crate::names::META_DESCRIPTION;
use base58::ToBase58;
use dialog_corpus::tree::CLAIM_VALUE;
use dialog_corpus::{Cardinality as Kept, Composite, Entity, Relation, Value};
use dialog_query::{Statement, Update};

use crate::phase::claim::{Type, VIRTUAL, bare};
use crate::phase::{Claim, keyword};
use crate::{Error, Syntax};

#[cfg(feature = "repository")]
mod read;
#[cfg(feature = "repository")]
pub(crate) use read::{marks, read, read_of};

/// What texts said of claims that no commit has stored yet: the next commit
/// takes it along.
#[cfg(feature = "repository")]
#[derive(Debug, Clone, Default)]
pub(crate) struct Owed {
    /// The claims.
    pub(crate) claims: Vec<StoredClaim>,
    /// What was said of them, another name or a description.
    pub(crate) said: Vec<crate::Meta>,
}

#[cfg(feature = "repository")]
impl Owed {
    /// Owe what `checked` claims, and what it says of its claims.
    pub(crate) fn owe(&mut self, checked: &crate::Checked) {
        for declaration in checked.declarations() {
            if let crate::Declaration::Claim(claim) = declaration
                && !self.claims.contains(&claim.stored)
            {
                self.claims.push((*claim.stored).clone());
            }
        }
        for step in checked.steps() {
            if let crate::Step::Relate(said) = step
                && !self.said.contains(said)
            {
                self.said.push(said.clone());
            }
        }
    }

    /// Let go of each description of a claim that `checked`, a later text,
    /// gives another of: a claim has one, the last given, and two saved in one
    /// commit tie. Two that one text gives tie where they are saved at once
    /// too, so [`owe`](Self::owe) keeps both.
    pub(crate) fn settle(&mut self, checked: &crate::Checked) {
        self.said.retain(|owed| {
            let anew = |step: &crate::Step| {
                matches!(step, crate::Step::Relate(said)
                    if said.the == owed.the && said.of == owed.of)
            };
            owed.the.as_str() != META_DESCRIPTION || !checked.steps().iter().any(anew)
        });
    }

    /// Let go of each claim `gone` names, and of what was said of it.
    pub(crate) fn forget(&mut self, gone: impl Fn(&Entity) -> bool) {
        self.claims.retain(|claim| !gone(&claim.this));
        self.said
            .retain(|said| !of_claim(said).is_some_and(|this| gone(&this)));
    }
}

/// The claim `said` is said of, where it is of one: the one under another
/// name, or the entity a description is on.
#[cfg(feature = "repository")]
pub(crate) fn of_claim(said: &crate::Meta) -> Option<Entity> {
    let of = match said.the.as_str() == CLAIM_VALUE {
        true => entity(&said.is).ok()?,
        false => said.of.clone(),
    };
    is_claim(&of).then_some(of)
}

/// The scheme of the entity a claim is stored as. A concept declared in Rust
/// has it too, whose reference is of its descriptor, so an entity of the scheme
/// is a claim only where [`CLAIM_VALUE`] says so.
const SCHEME: &str = "concept:";

/// A claim as it is stored: the value that says it, one short name, which
/// it is stored under beside its relation, and the entity the value names.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredClaim {
    /// Its entity: `concept:` and the reference of its value.
    pub this: Entity,
    /// Its short name, `todo/title`, with no star.
    pub name: String,
    /// The relation, and the type of a value.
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
        let kind = marked(data(&claim.value)?, claim.optional(), claim.deduced())?;
        let value = map([("the", symbol(&claim.the)?), ("type", kind)])?;
        Ok(StoredClaim {
            this: entity(&value)?,
            name: bare(&claim.name).to_string(),
            value,
        })
    }

    /// The entities it is stored on: its short name's and its relation's.
    pub(crate) fn places(&self) -> impl Iterator<Item = Entity> + use<> {
        let name = called(&self.name);
        name.into_iter().chain(kept_under(&self.value))
    }

    fn write(self, mut write: impl FnMut(Relation, Entity, Value)) {
        let Ok(the) = CLAIM_VALUE.parse::<Relation>() else {
            return;
        };
        for of in self.places() {
            write(the.clone(), of, self.value.clone());
        }
    }
}

/// A claim a document took from a database for a name it does not claim.
#[derive(Debug, Clone, PartialEq)]
pub struct Taken {
    /// The name, as a claim of it is written: `todo/tag`, with no star.
    pub name: String,
    /// The claim's entity.
    pub this: Entity,
    /// The claim, as a document writes it: written in the document, it
    /// says what the name is there whatever a database comes to hold.
    pub claim: String,
}

/// What a database holds under a name that is no claim that can be used.
#[derive(Debug, Clone, PartialEq)]
pub struct SetAside {
    /// The name the document uses, `todo/tag`, or the relation it names in the
    /// primitive form, `app.todo/tag`, or the domain of a collection.
    pub name: String,
    /// The entity a claim stored as this would be, `concept:<reference>`.
    pub this: Entity,
    /// Why it is set aside.
    pub why: Aside,
}

/// Why a claim a database holds is set aside.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Aside {
    /// The value is no claim this release reads.
    #[error("it is no concept this release reads")]
    Unread,
    /// It is stored under a relation, and claims another.
    #[error("it claims another relation")]
    Elsewhere,
}

impl std::fmt::Display for SetAside {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`:{}` also names `{}` in the database, which is set aside: {}",
            self.name, self.this, self.why
        )
    }
}

/// Whether `entity` is of the scheme claims are stored under, and so may be one.
pub(crate) fn is_claim(entity: &Entity) -> bool {
    entity.as_str().starts_with(SCHEME)
}

/// The entity a claim called `name` is stored on: the one the keyword is.
pub(crate) fn called(name: &str) -> Option<Entity> {
    match keyword(name) {
        Syntax::Constant(Value::Entity(name)) => Some(name),
        _ => None,
    }
}

/// The entity the claim stored as `value` is stored on for its relation:
/// `app.todo/title:`, or `app.todo.list:` of the domain of a collection.
pub(crate) fn kept_under(value: &Value) -> Option<Entity> {
    let Value::Composite(claim) = value else {
        return None;
    };
    let mut entries = claim.entries();
    let (_, the) = entries.find(|(key, _)| matches!(key, Value::String(key) if key == "the"))?;
    let Value::Symbol(the) = the else {
        return None;
    };
    let the = the.as_str();
    called(the.strip_prefix('/').unwrap_or(the))
}

/// `kind`, a type as data, with its marks: `{"option" {"virtual" "integer"}}`.
pub(crate) fn marked(kind: Value, optional: bool, deduced: bool) -> Result<Value, Error> {
    let kind = match deduced {
        true => map([(VIRTUAL, kind)])?,
        false => kind,
    };
    match optional {
        true => map([("option", kind)]),
        false => Ok(kind),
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
                called(case)
                    .map(Value::Entity)
                    .ok_or_else(|| Error::Refused(format!("`:{case}` is no keyword")))
            });
            composite(Composite::set(cases.collect::<Result<Vec<_>, _>>()?))?
        }
        Type::Record(members) => {
            let mut held = Vec::with_capacity(members.len());
            for (name, field) in members {
                let kind = marked(data(&field.kind)?, field.optional, field.deduced)?;
                held.push((text(name), kind));
            }
            map([("record", composite(Composite::map(held))?)])?
        }
        Type::Keyed { key, value } => map([("key", text(key)), ("value", data(value)?)])?,
    })
}

/// The entity the claim stored as `value` is.
pub(crate) fn entity(value: &Value) -> Result<Entity, Error> {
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
