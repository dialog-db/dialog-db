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
//! | a word, `any`, `keyword` | its text, `"integer"` |
//! | a choice, `#[:todo :done]` | the list of its cases in the order written, the least first, each the entity its keyword is, `todo:` and `done:`, and no text |
//! | a record, `{:b (option integer)}` | `{"record" {"b" {"option" "integer"}}}` |
//! | a keyed collection, `{text entity}` | `{"key" "text" "value" "entity"}` |
//!
//! The entity is `concept:` and the reference of that map with the set of a
//! choice's cases in place of their list, so a claim is one claim whatever it
//! is called and in whatever order its members and its cases were written. Two
//! who write the cases in two orders claim one concept and store its map twice,
//! once in each order. The facts are shared, and a document that says the order
//! itself reads by that. To one that does not, the cases have no order
//! ([`settled`]), nor have they where the map holds the set itself, as builds
//! before the first tag of 0.6 stored it. `tests/claimed_names.rs` holds the entity of a claim of each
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
//! Whether a subject may have no value is part of what a claim says, so a claim
//! with `(option …)` and one without are stored as two. They are one relation of
//! one type all the same, and a name both are stored under is not left open: a
//! subject may have no value where either says so, and a read has to say it.
//! What a document claims itself is what the name means there.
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
use dialog_corpus::{Cardinality as Kept, Composite, CompositeKind, Entity, Relation, Value};
use dialog_query::{Statement, Update};

#[cfg(feature = "repository")]
use crate::phase::claim::Cases;
use crate::phase::claim::{Type, bare};
use crate::phase::{Claim, keyword};
use crate::{Error, Syntax};

#[cfg(feature = "repository")]
mod read;
#[cfg(feature = "repository")]
pub(crate) use read::{read, read_of};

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
                // With its cases in another order it is the same claim.
                let (this, name) = (&claim.stored.this, &claim.stored.name);
                self.claims
                    .retain(|owed| (&owed.this, &owed.name) != (this, name));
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
        let kind = data(&claim.value)?;
        let kind = match claim.optional() {
            true => map([("option", kind)])?,
            false => kind,
        };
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

/// `kind` as plain data.
pub(crate) fn data(kind: &Type) -> Result<Value, Error> {
    let text = |word: &str| Value::String(word.to_string());
    Ok(match kind {
        Type::Any => text("any"),
        Type::Keyword => text("keyword"),
        Type::Word(word) => text(word),
        Type::Enum(cases) => {
            let ranked = cases.is_ranked();
            let cases = cases.iter().map(|case| {
                called(case)
                    .map(Value::Entity)
                    .ok_or_else(|| Error::Refused(format!("`:{case}` is no keyword")))
            });
            let held = cases_held(ranked, cases.collect::<Result<Vec<_>, _>>()?);
            composite(held)?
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

/// The cases of a choice as they are stored: a list where they are `ranked`,
/// and a set otherwise.
pub(crate) fn cases_held(
    ranked: bool,
    cases: Vec<Value>,
) -> Result<Composite, dialog_corpus::CompositeError> {
    match ranked {
        true => Composite::tuple(cases),
        false => Composite::set(cases),
    }
}

/// The cases `held` lists, each the entity its keyword is: ranked where they
/// are a list, and of no rank where they are a set.
#[cfg(feature = "repository")]
pub(crate) fn cases_of(held: &Composite) -> Option<Cases> {
    let names = held.items().map(|case| match case {
        Value::Entity(case) => case.as_str().strip_suffix(':').map(str::to_string),
        _ => None,
    });
    let names = names.collect::<Option<Vec<_>>>()?;
    Some(match held.kind() {
        CompositeKind::Tuple => Cases::ranked(names),
        _ => names.into_iter().collect(),
    })
}

/// `value`, a claim as it is stored or its type, with the cases of each choice
/// in no order: what two who write them in two orders say alike.
pub(crate) fn unranked(value: &Value) -> Value {
    let Value::Composite(held) = value else {
        return value.clone();
    };
    let plain = match held.kind() {
        CompositeKind::Map => {
            Composite::map((held.entries()).map(|(key, value)| (key, unranked(&value))))
        }
        CompositeKind::Tuple => Composite::set(held.items()),
        CompositeKind::Set | CompositeKind::List => return value.clone(),
    };
    plain.map_or_else(|_| value.clone(), Value::Composite)
}

/// The one value that says the claim `values` are, all of one entity: the one
/// that says an order of its cases, or the claim in no order where two say
/// different ones.
#[cfg(feature = "repository")]
pub(crate) fn settled(values: impl IntoIterator<Item = Value>) -> Option<Value> {
    let mut said: Option<Value> = None;
    let mut plain = None;
    for value in values {
        let of_none = unranked(&value);
        if value != of_none && said.as_ref().is_some_and(|said| *said != value) {
            return Some(of_none);
        }
        if value != of_none {
            said = Some(value);
        }
        plain = Some(of_none);
    }
    said.or(plain)
}

/// The entity the claim stored as `value` is.
pub(crate) fn entity(value: &Value) -> Result<Entity, Error> {
    let reference = unranked(value).reference().as_bytes().to_base58();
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
