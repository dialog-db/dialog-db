//! Claims: what a short name refers to. The word for one is `concept`: it
//! declares a qualified relation, the short name a document uses, the
//! attribute its facts are kept under (`:the`), and its value's type (`:as`):
//!
//! ```clj
//! (concept :grocery/done :the demo.grocery/done :as boolean)
//! ```
//!
//! What follows the name may be said in any order. In this crate a claim is
//! also held in a form of its own, its name applied to its type with the
//! rest in a map ([`Claim::form`]). That form is what it is known and stored
//! by. No document writes it, and none is shown it ([`Claim::spelled`]).
//!
//! A claim says no layer (R46–R48; decision A', taken by agents
//! 2026-12-20, to confirm): one saying `:in :layer` is refused,
//! [`Error::ClaimLayer`]. Where a fact is kept is said on the fact,
//! `(?t :grocery/done ?d :in :session)`; a write naming none is written into
//! the primary, and a read naming none reads the primary, in a definition as
//! anywhere.
//!
//! A claim says no count: `:grocery/tag` is the last value where it is
//! used, and `:grocery/tag*` every one ([`Claim::starred`]). The star is
//! the short name's, not the attribute's.
//!
//! A claim names a short relation: one written in full, a dotted domain
//! and a name, `(concept :demo.grocery/done …)`, is refused, since the
//! attribute is what `:the` says. No rule declares one either: what it
//! concludes is a relation a claim is declared for.
//!
//! A command is a claim like any other, `(concept :todo/create :the
//! app.todo/create :as {…})`, sent and read in the channel by its `!` name,
//! `(:todo/create! {…})` for `(:todo/create {…} :in :channel)` (R46,
//! [`Relations::sent`]): one value a subject as any claim with no star,
//! each send the fact of its own invocation. A fact of any
//! claim may be written with no subject, `(:todo/create {…})`, the fact
//! of the entity its relation and value derive ([`invocation`]), and a
//! premise may read one so, `(:todo/create {…})` for `(_ :todo/create
//! {…})`. What a page's handler may post is a claim kept in the channel.
//!
//! A claim is identified by its name and its signature, the value's
//! type, not by its name alone (the maintainer,
//! 2026-12-06): two claims of one name and different types are both
//! kept, and a use resolves to the one its terms fit ([`Relations::fitting`]).
//! A claim declared again with the same signature replaces the one
//! before it.
//!
//! The claim a view declares for what it concludes is the exception: it is
//! identified by its name alone. Its members' types are inferred from
//! what its rules read, and one conclusion read below another is typed
//! only once the one below is, so a better-typed inference replaces the
//! earlier one rather than standing beside it (`Relations::infer`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use dialog_corpus::Value;
use dialog_corpus::tree::APPROVED_WITH;

use crate::Error;
use crate::primitive::VARIANT;
use crate::syntax::{Syntax, unspelled};
use crate::written::{Path, Segment};

use super::resolve::{self, Fit};
use super::view::Bound;
use super::{
    Refusal, apply, is_type_word, listing, member, option, recorded, typed, typed_number,
    written_type,
};

/// The type of a relation's value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Type {
    /// Any value: `any`.
    Any,
    /// A type word: `text`, `boolean`, `entity`, `natural`, …
    Word(String),
    /// A keyword, `:todo`, which is the entity it names.
    Keyword,
    /// One of the keywords listed, `#[:todo :done]`.
    Enum(Cases),
    /// A record of members, kept whole as one value: `{:title text :due
    /// (option text)}`.
    Record(Vec<(String, Field)>),
    /// A keyed collection, an entry a key: `{text entity}`. The key is
    /// `text` or `keyword`, a dictionary, or `position`, a positional
    /// relation whose members stand at fractional positions
    /// (`dialog_corpus::position`, [`Type::positional`]). The star
    /// decides how many a key holds, as for any relation: unstarred, one
    /// member a key, elected; starred, `(:todo/item* {position entity})`,
    /// every member written at it, an ordered bag in which none overrides
    /// another.
    Keyed {
        /// The key's type word.
        key: String,
        /// The type of an entry's value.
        value: Box<Type>,
    },
}

/// The cases of a choice, each once, and whether they stand in the order of
/// their rank, the least first, as an author wrote them. Two choices of the
/// same cases are one type in any order: the rank says what `<` and `max`
/// answer and nothing else.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cases {
    names: Vec<String>,
    ranked: bool,
}

impl Cases {
    /// The cases `names`, ranked as they stand.
    pub fn ranked(names: impl IntoIterator<Item = String>) -> Cases {
        let mut kept: Vec<String> = Vec::new();
        for name in names {
            if !kept.contains(&name) {
                kept.push(name);
            }
        }
        Cases {
            names: kept,
            ranked: true,
        }
    }

    /// The cases `written` where a value of `held` is read, `(#[:done :open]
    /// ?state)`: as they are written, and of no rank where the choice `held`
    /// ranks them in another order.
    pub(crate) fn read<S: AsRef<str>>(written: &[S], held: &Type) -> Cases {
        let written = Cases::ranked(written.iter().map(|case| case.as_ref().to_string()));
        match held {
            Type::Enum(held) if held.ranked => written.shared(held),
            _ => written,
        }
    }

    /// Whether the cases stand in the order of their rank.
    pub fn is_ranked(&self) -> bool {
        self.ranked
    }

    /// These cases of no rank, in the order of their names.
    pub(crate) fn unranked(&self) -> Cases {
        self.names.iter().cloned().collect()
    }

    /// Whether both rank the cases they share alike. One of no rank says
    /// nothing against another.
    pub(crate) fn agrees(&self, other: &Cases) -> bool {
        let shared = |one: &Cases, other: &Cases| -> Vec<String> {
            let shared = one.names.iter().filter(|case| other.names.contains(case));
            shared.cloned().collect()
        };
        !(self.ranked && other.ranked) || shared(self, other) == shared(other, self)
    }

    /// Whether every case of `other` is one of these.
    pub(crate) fn holds(&self, other: &Cases) -> bool {
        other.names.iter().all(|case| self.names.contains(case))
    }

    /// Where `case` stands among them.
    pub(crate) fn rank(&self, case: &str) -> Option<usize> {
        self.names.iter().position(|name| name == case)
    }

    /// The cases both have, ranked as the one that ranks them does, or as
    /// both do where they agree.
    fn shared(&self, other: &Cases) -> Cases {
        let (ranks, beside) = match self.ranked {
            true => (self, other),
            false => (other, self),
        };
        let shared = ranks
            .names
            .iter()
            .filter(|case| beside.names.contains(case));
        let shared = Cases {
            names: shared.cloned().collect(),
            ranked: ranks.ranked,
        };
        match self.agrees(other) {
            true => shared,
            false => shared.unranked(),
        }
    }
}

/// Cases of no rank, in the order of their names.
impl FromIterator<String> for Cases {
    fn from_iter<T: IntoIterator<Item = String>>(names: T) -> Cases {
        let names: BTreeSet<String> = names.into_iter().collect();
        Cases {
            names: names.into_iter().collect(),
            ranked: false,
        }
    }
}

impl std::ops::Deref for Cases {
    type Target = [String];

    fn deref(&self) -> &[String] {
        &self.names
    }
}

/// A member of a record type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    /// Its type.
    pub kind: Type,
    /// Whether it is typed `(option …)`: a write may leave it out.
    pub optional: bool,
}

/// How many members, those of its records within records counted, the type
/// a concept's value reads as may have ([`Type::bounded`]).
const MEMBERS: usize = 1000;

impl Type {
    /// The type, where it has more than [`MEMBERS`] members, without the
    /// levels of records past those that come to as many: a record there
    /// is one of no members, so it is told from any other type still, and
    /// beside the record it was, it is a record ([`either`]). A
    /// record of members each of the record before doubles its type at
    /// every step, in a document as long as the steps are many. The
    /// outermost level, which a head writes out, is always kept, and a
    /// claim declares no record within a record, so no write is told
    /// otherwise for what is left out.
    pub(crate) fn bounded(self) -> Type {
        /// The records of `kinds`, those that key a collection among them.
        fn members<'a>(kinds: impl Iterator<Item = &'a Type>) -> Vec<&'a Type> {
            kinds
                .filter_map(|mut kind| {
                    while let Type::Keyed { value, .. } = kind {
                        kind = value;
                    }
                    match kind {
                        Type::Record(members) => Some(members),
                        _ => None,
                    }
                })
                .flatten()
                .map(|(_, field)| &field.kind)
                .collect()
        }
        fn cut(kind: &mut Type, levels: usize) {
            match kind {
                Type::Keyed { value, .. } => cut(value, levels),
                Type::Record(members) if levels == 0 => members.clear(),
                Type::Record(members) => {
                    for (_, field) in members {
                        cut(&mut field.kind, levels - 1);
                    }
                }
                _ => {}
            }
        }
        let mut level = members(std::iter::once(&self));
        let mut count = level.len();
        let mut levels = 1;
        while !level.is_empty() {
            level = members(level.into_iter());
            count += level.len();
            if count > MEMBERS && !level.is_empty() {
                let mut bounded = self;
                cut(&mut bounded, levels);
                return bounded;
            }
            levels += 1;
        }
        self
    }

    /// Whether no choice in it ranks its cases otherwise than the one in its
    /// place in `other` does.
    pub(crate) fn ranks_as(&self, other: &Type) -> bool {
        match (self, other) {
            (Type::Enum(one), Type::Enum(other)) => one.agrees(other),
            (Type::Record(one), Type::Record(other)) => one.iter().all(|(name, field)| {
                let mut same = other.iter().filter(|(held, _)| held == name);
                same.all(|(_, held)| field.kind.ranks_as(&held.kind))
            }),
            (Type::Keyed { value: one, .. }, Type::Keyed { value: other, .. }) => {
                one.ranks_as(other)
            }
            _ => true,
        }
    }

    /// The type with the cases of each choice in it of no rank.
    #[cfg(feature = "repository")]
    pub(crate) fn of_no_rank(self) -> Type {
        match self {
            Type::Enum(cases) => Type::Enum(cases.unranked()),
            Type::Record(members) => Type::Record(
                (members.into_iter())
                    .map(|(name, field)| {
                        let kind = field.kind.of_no_rank();
                        (name, Field { kind, ..field })
                    })
                    .collect(),
            ),
            Type::Keyed { key, value } => Type::Keyed {
                key,
                value: Box::new(value.of_no_rank()),
            },
            kind => kind,
        }
    }

    /// The type as a claim writes it.
    pub fn form(&self) -> Syntax {
        match self {
            Type::Any => Syntax::Reference("any".into()),
            Type::Word(word) => Syntax::Reference(word.clone()),
            Type::Keyword => Syntax::Reference("keyword".into()),
            Type::Enum(cases) => {
                super::variant(cases.iter().map(|case| super::keyword(case)).collect())
            }
            Type::Record(members) => Syntax::Map(
                members
                    .iter()
                    .map(|(name, field)| {
                        let key = match is_type_word(name) {
                            true => super::keyword(name),
                            false => Syntax::Reference(name.clone()),
                        };
                        let kind = match field.optional {
                            true => super::apply("option", vec![field.kind.form()]),
                            false => field.kind.form(),
                        };
                        (key, kind)
                    })
                    .collect(),
            ),
            Type::Keyed { key, value } => {
                Syntax::Map(vec![(Syntax::Reference(key.clone()), value.form())])
            }
        }
    }

    /// The type as the `:cases` of a premise of the engine holds it: the
    /// cases of a choice as a list, which is a value, and any other type as
    /// a claim writes it.
    pub(crate) fn cell(&self) -> Syntax {
        match self {
            Type::Enum(cases) => {
                Syntax::Tuple(cases.iter().map(|case| super::keyword(case)).collect())
            }
            kind => kind.form(),
        }
    }

    /// The type that `held` says, as [`cell`](Type::cell) gives one.
    pub(crate) fn of_cell(held: &Syntax) -> Result<Type, Error> {
        match held {
            Syntax::Tuple(cases) => Type::read(&super::variant(cases.clone())),
            held => Type::read(held),
        }
    }

    /// Whether it is a positional relation, `{position entity}`: a
    /// collection whose key is a position.
    pub fn positional(&self) -> bool {
        matches!(self, Type::Keyed { key, .. } if key == POSITION)
    }

    /// What a read of a keyed collection gives its key as: a text, whatever
    /// the collection says of its keys, `{keyword text}` too. An entry is kept
    /// under a relation named by the key, and that name is what is read back
    /// (#2460).
    pub(crate) fn key_read() -> Type {
        Type::Word("text".into())
    }

    /// The type word a variable of this type is annotated with,
    /// `(boolean ?done)`: none for `any`, a record or a collection. A
    /// keyword, and a case of an enum, is an entity.
    pub fn word(&self) -> Option<&str> {
        match self {
            Type::Word(word) => Some(word),
            Type::Keyword | Type::Enum(_) => Some("entity"),
            Type::Any | Type::Record(_) | Type::Keyed { .. } => None,
        }
    }

    /// The type `written` says, as a claim writes one.
    pub fn read(written: &Syntax) -> Result<Type, Error> {
        match written {
            Syntax::Map(entries) if entries.len() == 1 && member(&entries[0].0).is_none() => {
                let (key, value) = &entries[0];
                let word = match key {
                    Syntax::Reference(word) if is_type_word(word) => word,
                    _ => {
                        return Err(Error::Refused(format!(
                            "the collection {written}: a keyed collection is one entry whose key \
                             is a type, `{{text entity}}`"
                        )));
                    }
                };
                if word != "text" && word != "keyword" && word != POSITION {
                    return Err(Error::Unsupported(format!(
                        "the keyed collection {written}: a key is `text`, `keyword` or \
                         `position`"
                    )));
                }
                let value = Type::read(value).map_err(|error| match error {
                    Error::ListForChoice(..) | Error::Cases(..) => error,
                    _ => Error::Unsupported(format!(
                        "the keyed collection {written}: an entry's value is typed `text`, \
                         `entity`, `boolean`, a number, `keyword`, `any` or a choice, \
                         `#[:todo :done]`"
                    )),
                })?;
                if matches!(value, Type::Record(_) | Type::Keyed { .. }) {
                    return Err(Error::Unsupported(format!(
                        "the keyed collection {written}: an entry's value is typed `text`, \
                         `entity`, `boolean`, a number, `keyword`, `any` or a choice, \
                         `#[:todo :done]`"
                    )));
                }
                Ok(Type::Keyed {
                    key: word.clone(),
                    value: Box::new(value),
                })
            }
            Syntax::Map(entries) => {
                let mut members = Vec::new();
                for (key, kind) in entries {
                    let Some(name) = member(key) else {
                        return Err(Error::Refused(format!(
                            "the record {written} names the member {key}: a member is a \
                             keyword, `:title`, and a keyed collection is one entry whose key \
                             is a type, `{{text entity}}`"
                        )));
                    };
                    let (kind, optional) = match option(kind) {
                        Some(inner) => (inner, true),
                        None => (kind, false),
                    };
                    let kind = Type::read(kind)?;
                    if matches!(kind, Type::Record(_) | Type::Keyed { .. }) {
                        return Err(Error::Unsupported(format!(
                            "the member `:{name}` typed {}: a member of a record is typed \
                             `text`, `entity`, `boolean`, a number, `keyword`, `any` or a choice, \
                             `#[:todo :done]`",
                            kind.form()
                        )));
                    }
                    members.push((name.to_string(), Field { kind, optional }));
                }
                // A record's members have no order: they are one record
                // in any order written.
                members.sort_by(|(a, _), (b, _)| a.cmp(b));
                Ok(Type::Record(members))
            }
            Syntax::Application(operator, _) if matches!(&**operator, Syntax::Reference(word) if word == "list") => {
                Err(Error::Unsupported(format!(
                    "the list {written}: a value typed `(list …)` is a later step"
                )))
            }
            _ if option(written).is_some() => Err(Error::Refused(format!(
                "{written}: `(option …)` stands around the whole type a concept gives, `(option \
                 text)`, or around a member's of a record, and inside no other type"
            ))),
            Syntax::Reference(word) if word == "any" => Ok(Type::Any),
            Syntax::Reference(word) if word == "keyword" => Ok(Type::Keyword),
            Syntax::Reference(word) if crate::primitive::TYPES.contains(&word.as_str()) => {
                Ok(Type::Word(word.clone()))
            }
            written if written.applies() == Some(VARIANT) => match super::cases(written) {
                Some(cases) => Ok(Type::Enum(Cases::ranked(
                    cases.into_iter().map(str::to_string),
                ))),
                None => Err(Error::Cases(written.to_string())),
            },
            Syntax::Tuple(cases) if super::labels(cases).is_some() => Err(Error::ListForChoice(
                written.to_string(),
                super::variant(cases.clone()).to_string(),
            )),
            other => Err(Error::Refused(format!(
                "{other} is no type: {} value is typed `text`, `entity`, `boolean`, `natural`, \
                 `integer`, `float`, `keyword`, `any`, a choice `#[:todo :done]`, a record \
                 `{{:title text}}` or a keyed collection `{{text entity}}`",
                match other {
                    Syntax::Reference(word) => crate::meant::near_type(word),
                    _ => None,
                }
                .map_or("a".to_string(), |near| format!("did you mean `{near}`? A"))
            ))),
        }
    }

    /// Whether each type written in `value`, `(text ?x)`, itself or a
    /// member's, is exactly the one declared where it stands: of several
    /// claims that hold a value written so, it names this one. `None`
    /// where `value` writes no type.
    fn named(&self, value: &Syntax) -> Option<bool> {
        if let Some(inner) = option(value) {
            return self.named(inner);
        }
        if let Some((cases, _)) = listing(value) {
            return Some(matches!(self, Type::Enum(own)
                if own.iter().map(String::as_str).collect::<BTreeSet<_>>()
                    == cases.into_iter().collect()));
        }
        if let Some((written, _)) = recorded(value) {
            return Some(
                matches!(self, Type::Record(_))
                    && Type::read(written).is_ok_and(|written| written == *self),
            );
        }
        if let Some((written, _)) = written_type(value) {
            return Some(match self {
                Type::Any => written == "any",
                Type::Keyword => written == "keyword",
                Type::Word(word) => word == written,
                Type::Enum(_) | Type::Record(_) | Type::Keyed { .. } => false,
            });
        }
        let Syntax::Map(entries) = value else {
            return None;
        };
        entries
            .iter()
            .filter_map(|(key, value)| match self {
                Type::Record(members) => {
                    let name = member(key)?;
                    let (_, field) = members.iter().find(|(known, _)| known == name)?;
                    field.kind.named(value)
                }
                Type::Keyed { value: kind, .. } => kind.named(value),
                _ => None,
            })
            .reduce(|one, other| one && other)
    }

    /// Why `value`, a term or a record written where a value of this
    /// type stands, does not fit it; `None` where it does. A variable
    /// or `_` fits anything, `(option …)` what it holds, and a typed
    /// variable one of its type, a number one whose kind and size the
    /// type holds ([`number_holds`]); a constant fits by its own type, a
    /// number written out where it is a value of the type with nothing
    /// lost ([`as_number`]). A tuple, a list and a map are values of no type a
    /// word names.
    pub fn misfit(&self, value: &Syntax) -> Option<String> {
        if let Some(inner) = option(value) {
            return self.misfit(inner);
        }
        // The value a `(max ?x :by ?rank)` picks is one of those ?x holds.
        if let Some(of) = crate::primitive::picked(value) {
            return self.misfit(of);
        }
        if let Some((cases, _)) = listing(value) {
            let unheld = |case: &&str| match self {
                Type::Any | Type::Keyword => false,
                Type::Word(word) => word != "entity",
                Type::Enum(own) => !own.iter().any(|known| known == case),
                Type::Record(_) | Type::Keyed { .. } => true,
            };
            return cases
                .into_iter()
                .find(unheld)
                .map(|case| format!("{value} lists `:{case}`, and the value is {}", self.form()));
        }
        if let Some((written, _)) = recorded(value) {
            let said = match Type::read(written) {
                Ok(Type::Record(said)) => said,
                Ok(other) => {
                    return Some(format!("{value} is typed {}, no record", other.form()));
                }
                Err(error) => return Some(error.to_string()),
            };
            // Each member is asked as one typed where it is read by name.
            let members = said
                .iter()
                .filter(|(_, field)| field.kind != Type::Any)
                .map(|(name, field)| {
                    let term = super::stated(&field.kind, Syntax::Blank);
                    (super::keyword(name), term)
                });
            return match self {
                Type::Any => None,
                Type::Record(_) => self.misfit(&Syntax::Map(members.collect())),
                _ => Some(format!(
                    "{value} is typed a record, and the value is {}",
                    self.form()
                )),
            };
        }
        if let Some(("any", _)) = written_type(value) {
            return (*self != Type::Any)
                .then(|| format!("{value} is typed any, and the value is {}", self.form()));
        }
        if let Some((word, _)) = typed(value) {
            return match self.word() {
                None if matches!(self, Type::Any) => None,
                Some(own)
                    if own == word || (number(own) && number(word) && number_holds(own, word)) =>
                {
                    None
                }
                _ => Some(format!(
                    "{value} is typed {}, and the value is {}",
                    written_type(value).map_or(word, |(written, _)| written),
                    self.form()
                )),
            };
        }
        // One written with its type, `(natural 1)`, is held as the bare number
        // is, whatever type wrote it. A read by a type of whole numbers would
        // answer `(float 1.5)` with 1, so none takes it.
        if let Some((_, number)) = typed_number(value) {
            return self.misfit(number).map(|_| {
                let instead = match (self, number) {
                    (Type::Word(word), _) if word == "text" => {
                        format!(": as text it is `\"{number}\"`")
                    }
                    (Type::Word(word), Syntax::Constant(Value::Float(float)))
                        if self::number(word) && float.fract() != 0.0 =>
                    {
                        ": write the whole number meant".to_string()
                    }
                    _ => String::new(),
                };
                format!("`{value}` is no {}{instead}", self.form())
            });
        }
        match (self, value) {
            (_, Syntax::Variable(_) | Syntax::Blank) | (Type::Any, _) => None,
            (Type::Record(members), Syntax::Map(entries)) => {
                for (key, member_value) in entries {
                    if matches!(key, Syntax::Reference(rest) if rest == crate::pattern::REST) {
                        continue;
                    }
                    let Some(field) = member(key)
                        .and_then(|name| members.iter().find(|(known, _)| known == name))
                    else {
                        return Some(format!(
                            "has the member `:{}`, which is none of the record's: {}",
                            member(key).map_or_else(|| key.to_string(), str::to_string),
                            members
                                .iter()
                                .map(|(name, _)| format!("`:{name}`"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ));
                    };
                    if let Some(why) = field.1.kind.misfit(member_value) {
                        return Some(why);
                    }
                }
                None
            }
            (Type::Keyed { value: kind, .. }, Syntax::Map(entries)) => match entries.as_slice() {
                [(_, entry)] => kind.misfit(entry),
                _ => Some(format!("{value}: a fact names one entry, `{{key value}}`")),
            },
            (Type::Record(_) | Type::Keyed { .. }, other) => Some(format!(
                "{other} where a {} stands",
                match self {
                    Type::Record(_) => "record, `{:member value}`, or a variable binding it whole,",
                    _ => "keyed collection's entry, `{key value}`,",
                }
            )),
            (Type::Enum(cases), Syntax::Map(_) | Syntax::Tuple(_)) => {
                let cases: Vec<String> = cases.iter().map(|case| format!("`:{case}`")).collect();
                Some(format!("{value} where one of {} stands", cases.join(", ")))
            }
            (_, Syntax::Map(_) | Syntax::Tuple(_)) => {
                Some(format!("{value} where {} stands", self.form()))
            }
            (kind, Syntax::Constant(constant)) => {
                let fits = match (kind, constant) {
                    (Type::Word(word), Value::String(_)) => word == "text",
                    (Type::Word(word), Value::Boolean(_)) => word == "boolean",
                    (Type::Word(word), Value::Entity(_)) => word == "entity",
                    (
                        Type::Word(word),
                        Value::UnsignedInt(_)
                        | Value::SignedInt(_)
                        | Value::Float(_)
                        | Value::Decimal(_),
                    ) => as_number(word, constant).is_some(),
                    (Type::Keyword, Value::Entity(_)) => true,
                    (Type::Enum(cases), Value::Entity(_)) => value
                        .as_label()
                        .is_some_and(|case| cases.iter().any(|c| c == case)),
                    (Type::Word(word), Value::Symbol(_)) => word == "symbol",
                    (Type::Word(word), Value::Bytes(_)) => word == "bytes",
                    _ => false,
                };
                (!fits).then(|| format!("`{value}` is no {}", kind.form()))
            }
            (Type::Word(word), quoted) if super::is_symbol(quoted) => {
                let text = if word == "text" {
                    ": text stands in double quotes"
                } else {
                    ""
                };
                (word != "symbol")
                    .then(|| format!("{value} is a symbol, and no {}{text}", self.form()))
            }
            // A form as data, `'(1 2)` or `` `(todo ?t) ``, is a value only
            // where any value is.
            (_, quoted)
                if matches!(
                    quoted.applies(),
                    Some(crate::primitive::QUOTE | crate::primitive::QUASIQUOTE)
                ) =>
            {
                Some(format!("{value} where {} stands", self.form()))
            }
            // No value written out: a name, or an application that is
            // resolved or refused elsewhere.
            (_, Syntax::Application(..) | Syntax::Reference(_) | Syntax::Said(..)) => None,
        }
    }
}

/// The refusal of a name in `value` that stands bare where a value does, and
/// so is none: the first of them. `kind` is what the claim says the value is.
pub(super) fn unquoted(kind: Option<&Type>, value: &Syntax) -> Option<Error> {
    match value {
        Syntax::Reference(name) if name != crate::pattern::REST => {
            let entity = match kind {
                Some(Type::Keyword | Type::Enum(_)) => true,
                Some(Type::Word(word)) => word == "entity",
                _ => false,
            };
            Some(match entity {
                true => Error::Uncoloned(name.clone()),
                false => Error::Unquoted(name.clone()),
            })
        }
        Syntax::Tuple(items) => items.iter().find_map(|item| unquoted(None, item)),
        Syntax::Map(entries) => entries.iter().find_map(|(key, value)| {
            let kind = match kind {
                Some(Type::Record(members)) => member(key)
                    .and_then(|name| members.iter().find(|(known, _)| known == name))
                    .map(|(_, field)| &field.kind),
                Some(Type::Keyed { value, .. }) => Some(&**value),
                _ => None,
            };
            unquoted(kind, value)
        }),
        // What a word gathers is of a type no claim says.
        Syntax::Application(_, operand)
            if value.applies().is_some_and(|word| GATHERS.contains(&word)) =>
        {
            (operand.items.iter().chain(operand.terms.values()))
                .find_map(|held| unquoted(None, held))
        }
        _ => None,
    }
}

/// The words that gather what a head concludes.
const GATHERS: [&str; 5] = ["list", "count", "distinct", "max", "min"];

/// The key type of a positional relation, `{position entity}`.
pub const POSITION: &str = "position";

/// Whether `word` is a number type, sized or not.
pub(crate) fn number(word: &str) -> bool {
    matches!(
        crate::primitive::sized(word).0,
        "natural" | "integer" | "float"
    )
}

/// The bits a sized number type word says, `16` of `natural16`; `None`
/// for an unsized one.
fn bits(word: &str) -> Option<u32> {
    crate::primitive::sized(word)
        .1
        .and_then(|size| size.parse().ok())
}

/// Whether a field of the number type `field` holds every value of the
/// number type `value`, a variable's: two number annotations that
/// disagree, the variable's type not contained in the field's, are a
/// compile error (the maintainer, 2026-12-14: "We share one number band
/// but if two type annotations disagree that should be a compile
/// error"). A value of the field's kind fits, and a
/// natural fits an integer field, every natural an integer is; an
/// integer or a float does not fit a natural field, a float an integer
/// field, nor a natural or an integer a float field. A sized field holds
/// a value of no more bits, a natural one of fewer bits than an integer
/// field's; an unsized value, of no size the check can tell, fits no
/// sized field. Both are taken to be number words.
pub(crate) fn number_holds(field: &str, value: &str) -> bool {
    let (field_kind, value_kind) = (
        crate::primitive::sized(field).0,
        crate::primitive::sized(value).0,
    );
    let widened = value_kind == "natural" && field_kind == "integer";
    if field_kind != value_kind && !widened {
        return false;
    }
    match (bits(field), bits(value)) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(field), Some(value)) if widened => value < field,
        (Some(field), Some(value)) => value <= field,
    }
}

/// `value`, a number written out, as a value of the number type `word`,
/// where the type, a lens on the one band of numbers, holds it exactly:
/// a number written out has no type annotation of its own, and `2`, `2.0`
/// and `+2` are one number (the maintainer, 2026-12-14: "We share one
/// number band but if two type annotations disagree that should be a
/// compile error"). So `5` and `5.0` are a natural, an integer, a float
/// and a `natural8`; `-5` is no natural; `300` no `natural8`; `2.5` a
/// float alone. A float type holds the float nearest a number written
/// out, and refuses only one past its range (the maintainer, 2026-12-15:
/// a literal flowing into a float type takes the nearest value of that
/// type): `9007199254740993` is a float. `None` where it is none, or `word`
/// is no number type.
/// A number a float type holds only to its nearest value is kept as that
/// value where it is written (`super::resolve::nearest`); every other is
/// kept as written.
pub(crate) fn as_number(word: &str, value: &Value) -> Option<Value> {
    let size = bits(word);
    match (crate::primitive::sized(word).0, value) {
        ("natural", Value::UnsignedInt(natural)) => {
            let max = size.map_or(u128::MAX, |bits| u128::MAX >> (128 - bits.clamp(1, 128)));
            (*natural <= max).then_some(Value::UnsignedInt(*natural))
        }
        ("natural", Value::SignedInt(integer)) => u128::try_from(*integer)
            .ok()
            .and_then(|natural| as_number(word, &Value::UnsignedInt(natural))),
        ("integer", Value::UnsignedInt(natural)) => i128::try_from(*natural)
            .ok()
            .and_then(|integer| as_number(word, &Value::SignedInt(integer))),
        ("integer", Value::SignedInt(integer)) => {
            let bits = size.unwrap_or(128).clamp(1, 128);
            let (min, max) = match bits {
                128 => (i128::MIN, i128::MAX),
                bits => (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1),
            };
            (min..=max)
                .contains(integer)
                .then_some(Value::SignedInt(*integer))
        }
        ("float", Value::UnsignedInt(natural)) => finite(*natural as f64),
        ("float", Value::SignedInt(integer)) => finite(*integer as f64),
        ("float", Value::Float(float)) => finite(*float),
        ("float", Value::Decimal(decimal)) => finite(decimal.to_f64()),
        // A number written with a point is the number it is: `5.0` is 5,
        // one number with `5`, so a whole-number field holds it.
        ("natural" | "integer", Value::Float(_) | Value::Decimal(_)) => {
            let number = value.number()?;
            match (number.to_u128(), number.to_i128()) {
                (Some(natural), _) => as_number(word, &Value::UnsignedInt(natural)),
                (None, Some(integer)) => as_number(word, &Value::SignedInt(integer)),
                (None, None) => None,
            }
        }
        _ => None,
    }
}

/// `float` as a value, `None` where it is an infinity.
fn finite(float: f64) -> Option<Value> {
    float.is_finite().then_some(Value::Float(float))
}

/// Validate a stored attribute using the engine's relation grammar and the
/// notation's dotted-domain spelling.
pub(crate) fn validate_attribute(attribute: &str) -> Result<(), Error> {
    dialog_query::Relation::validate(attribute)
        .map_err(|reason| Error::InvalidRelation(reason.to_string()))?;
    if let Some(reason) = crate::syntax::unkept(attribute) {
        return Err(Error::InvalidRelation(reason));
    }
    Ok(())
}

/// Whether `attribute` is one a claim may keep its facts under:
/// `domain/name`, its domain holding a `.` (the maintainer, 2026-12-06),
/// and each half what Dialog-DB keeps (`Relation::split`,
/// `dialog-corpus/src/model/relation.rs:89`: the domain a symbol, the
/// name a symbol or a position). Dialog-DB itself asks only for a `/`
/// (`relation.rs:110`), so the `.` is the notation's to hold.
pub fn attribute_shape(attribute: &str) -> bool {
    attribute
        .split_once('/')
        .is_some_and(|(domain, _)| domain.contains('.'))
        && dialog_corpus::Relation::try_from(attribute.to_string())
            .and_then(|relation| relation.split())
            .is_ok()
}

/// Whether `domain` is one a collection claim may keep its entries in:
/// a dotted domain with no name, `app.list.item`, each entry kept under
/// `<domain>/<key>`, the domain what Dialog-DB keeps as one.
pub fn domain_shape(domain: &str) -> bool {
    !domain.contains('/') && domain.contains('.') && attribute_shape(&format!("{domain}/key"))
}

/// The domain the claim a concept infers for itself keeps its facts
/// under, before the domain of its short name: `:todo/model` is kept
/// under `concept.todo/model` ([`Claim::inferred`]).
pub const INFERRED: &str = "concept";

/// How many claims a cell holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cardinality {
    /// The newest replaces the one before.
    One,
    /// Claims accumulate.
    Many,
}

/// A relation a `concept` declares, or a rule declares for what it concludes.
#[derive(Clone, Debug, PartialEq)]
pub struct Claim {
    /// Its short name, `grocery/done`.
    pub name: String,
    /// The type of its value.
    pub value: Type,
    /// The attribute its facts are kept under: `demo.grocery/done`.
    pub the: String,
    /// One or many.
    pub cardinality: Cardinality,
    /// The layer its facts are kept in: `channel` for the claim a `!`
    /// name derives ([`Relations::sent`]), and `None` for every claim a
    /// document declares, which says no layer ([`Error::ClaimLayer`]).
    pub layer: Option<String>,
    /// The form it is known by, which its reference is taken of: its short
    /// name applied to its type, `(:grocery/done boolean)`, the type as a
    /// claim writes it ([`Type::form`]), and what else it says in a map. An
    /// author writes it, and is shown it, another way ([`Claim::spelled`]).
    pub form: Syntax,
    /// Whether a `concept` declared it.
    pub concept: bool,
    /// What a read of a concept binds, where `value` does not say: a
    /// variable its head concludes, `(rule (deduce (?x :k/w ?v)) …)`, and a
    /// record's member read from one, which `value` types as the record of
    /// no members. Only the warning on a write asks ([`reads`](Self::reads)):
    /// a concept can gain a definition of another type later, so what is
    /// refused, what reads match and what rules compile to stay with
    /// `value`.
    pub(crate) read: Option<Arc<Type>>,
    /// What it [refers](Self::refers) to, worked out once for it and every
    /// copy of it.
    referred: Uncompared<Arc<OnceLock<String>>>,
}

/// The claim to write for the relation `name` of the type `kind`. A name
/// written in full is the attribute itself, and a claim gives it a short
/// one: `(concept :k/w :the demo.k/w :as text)`. A star is of the use it was
/// written at, and no claim has one.
pub(crate) fn to_declare(name: &str, kind: &str) -> String {
    to_declare_in(name, kind, "domain.name")
}

/// [`to_declare`], of a short name whose facts are kept in `kept`.
pub(crate) fn to_declare_in(name: &str, kind: &str, kept: &str) -> String {
    let name = name.trim_end_matches('*');
    let (domain, own) = name.split_once('/').unwrap_or(("", name));
    match domain.rsplit_once('.') {
        Some((_, last)) => format!("(concept :{last}/{own} :the {domain}/{own} :as {kind})"),
        None => format!("(concept :{name} :the {kept}/{own} :as {kind})"),
    }
}

/// What to say after `claim`, of [`to_declare`]: a relation that was written
/// in full is typed only where it is read by the short name.
pub(crate) fn used_by(claim: &str) -> &'static str {
    match claim.contains(" :the domain.name/") {
        true => "",
        false => ", and use the name it gives",
    }
}

/// The first of `members`, a record's that a document declares, that is not
/// spelled as a declared name is.
pub(super) fn misspelled<'a>(
    members: impl IntoIterator<Item = &'a String>,
) -> Option<(&'a String, Error)> {
    members.into_iter().find_map(|member| {
        let why = unspelled(member)?;
        Some((member, Error::Unspelled(format!(":{member}"), why)))
    })
}

/// Why a document may not declare the relation `name`: its spelling
/// ([`unspelled`](crate::syntax::unspelled)), or an attribute's, where it is
/// written in full, `demo.grocery/to_do`.
pub(super) fn misnamed(name: &str) -> Option<Error> {
    let unstarred = name.trim_end_matches('*');
    if attribute_shape(unstarred) {
        return None;
    }
    let why = unspelled(unstarred)?;
    let in_full = unstarred
        .split_once('/')
        .is_some_and(|(domain, _)| domain.contains('.'));
    let refused = in_full
        .then(|| validate_attribute(unstarred).err())
        .flatten();
    Some(refused.unwrap_or_else(|| Error::Unspelled(format!(":{name}"), why)))
}

impl Claim {
    /// Whether `other` is this claim, whatever a read of either binds
    /// ([`read`](Self::read)), which is found from every definition held
    /// and declared by none.
    fn alike(&self, other: &Claim) -> bool {
        self.name == other.name
            && self.the == other.the
            && self.concept == other.concept
            && self.cardinality == other.cardinality
            && self.layer == other.layer
            && self.value == other.value
            && self.form == other.form
    }

    /// This claim with the cases of each choice in its type of no rank.
    #[cfg(feature = "repository")]
    pub(crate) fn of_no_rank(self) -> Claim {
        Claim {
            value: self.value.of_no_rank(),
            ..self
        }
    }

    /// The type its value is declared or inferred as.
    pub(crate) fn value(&self) -> &Type {
        &self.value
    }

    /// The type a claim written for it says, which a write is judged by:
    /// `any` of a concept none is written for, whatever shape the
    /// definitions known here have.
    pub(crate) fn written(&self) -> &Type {
        match self.concept {
            true => &Type::Any,
            false => &self.value,
        }
    }

    /// The type of what a read of it binds, for the warning on a write, as
    /// far as its definitions are known ([`read`](Self::read)).
    pub(crate) fn reads(&self) -> &Type {
        self.read.as_deref().unwrap_or(&self.value)
    }

    /// The claim to write for a concept none is written for, typed as its
    /// definitions known here bind it, `(concept :k/r :the domain.name/r :as
    /// {:a #[:done :todo]})`; what they do not say is `any`.
    pub(crate) fn to_write(&self) -> String {
        fn said(kind: &Type) -> Type {
            match kind {
                Type::Record(members) if members.is_empty() => Type::Any,
                Type::Record(members) => Type::Record(
                    members
                        .iter()
                        .map(|(name, field)| {
                            let kind = said(&field.kind);
                            let optional = field.optional;
                            (name.clone(), Field { kind, optional })
                        })
                        .collect(),
                ),
                kind => kind.clone(),
            }
        }
        self.to_write_as(&said(self.reads()))
    }

    /// The claim to write for it, typed `kind`.
    pub(crate) fn to_write_as(&self, kind: &Type) -> String {
        to_declare(&self.name, &kind.form().to_string())
    }

    /// What it is called where a use names it: the entity a claim is
    /// stored as ([`StoredClaim`](crate::StoredClaim)), its short name no
    /// part of it, or, of what a concept declares for itself, which is
    /// stored as none, `inferred:` and the reference of the form that
    /// declared it.
    pub fn refers(&self) -> String {
        self.referred.get_or_init(|| self.reference()).clone()
    }

    /// This claim called `name`, which says nothing of what it refers to.
    #[cfg(feature = "repository")]
    pub(crate) fn called(self, name: String) -> Claim {
        Claim { name, ..self }
    }

    fn reference(&self) -> String {
        if !self.concept
            && let Ok(stored) = crate::claimed::StoredClaim::of(self)
        {
            return stored.this.to_string();
        }
        match self.form.reference() {
            Ok(reference) => {
                use base58::ToBase58;
                format!("inferred:{}", reference.as_bytes().to_base58())
            }
            Err(_) => format!("inferred:{}", self.name),
        }
    }

    /// The claim as a document writes it, on one line: `(concept :todo/title
    /// :the app.todo/title :as text)`, its name with no star, whichever of
    /// its names this is of.
    pub(crate) fn line(&self) -> String {
        let kind = match self.optional() {
            true => super::apply("option", vec![self.value.form()]),
            false => self.value.form(),
        };
        let items = vec![
            super::keyword(bare(&self.name)),
            super::keyword("the"),
            Syntax::Reference(self.the.clone()),
            super::keyword("as"),
            kind,
        ];
        super::apply("concept", items).to_string()
    }

    /// Its signature, as a refusal names it: `(:grocery/done boolean)`.
    pub fn signature(&self) -> String {
        head(&self.name, &self.value).to_string()
    }

    /// Whether `other` has this one's signature: its value's type, in whatever
    /// order the cases of a choice are ranked.
    pub fn same_signature(&self, other: &Claim) -> bool {
        alike(&self.value, &other.value)
    }

    /// Whether this is `other`, declared again: of the same attribute and type,
    /// in whatever order the type's cases or members are written.
    fn is_again(&self, other: &Claim) -> bool {
        self.the == other.the && (self.same_signature(other) || self.refers() == other.refers())
    }

    /// The refusal of this claim where one of `beside`, those its text makes of
    /// the relation, is the same one with its cases in another order: a text has
    /// no order of its lines, so neither is the later.
    pub(crate) fn ranked_apart(&self, beside: &[&Claim]) -> Option<crate::Error> {
        let apart =
            |other: &&&Claim| !other.value.ranks_as(&self.value) && other.refers() == self.refers();
        let other = beside.iter().find(apart)?;
        let mut said = [&self.value, &other.value].map(|kind| kind.form().to_string());
        said.sort();
        let [one, other] = said;
        Some(crate::Error::RankedApart(
            format!(":{}", self.the),
            one,
            other,
        ))
    }

    /// The line that takes it back, `(uninstall concept:…)`.
    pub(crate) fn taking_back(&self) -> String {
        format!("(uninstall {})", self.refers())
    }

    /// The selector its facts are read and written through.
    pub fn selector(&self) -> super::primitive::Selector {
        match self.cardinality {
            Cardinality::One => super::primitive::Selector::One,
            Cardinality::Many => super::primitive::Selector::Many,
        }
    }

    /// Read a `(concept …)` a document declares, written or expanded from
    /// a rule about syntax: its head `(:grocery/done
    /// boolean)`.
    ///
    /// A relation named in full in its head, `(:demo.grocery/done
    /// boolean)`, is refused: a claim names a short relation, and keeps
    /// its facts under the attribute `:the` says.
    ///
    /// The name, and each member's of the record it holds, is spelled as
    /// every declared name is ([`unspelled`](crate::syntax::unspelled)).
    pub fn read(tree: &Syntax) -> Result<Claim, Refusal> {
        let (claim, name_at) = Claim::marked(tree)?;
        if let Some(error) = misnamed(&claim.name) {
            return Err((name_at, error));
        }
        if let Some((member, error)) = claim.misspelled() {
            let member = tree
                .locate(&Syntax::Reference(member.clone()))
                .or_else(|| tree.locate(&super::keyword(member)));
            return Err((member.unwrap_or_default(), error));
        }
        Ok(claim)
    }

    /// What is wrong with how the claim's name or a member's is spelled.
    #[cfg(feature = "repository")]
    pub(crate) fn unspelled(&self) -> Option<Error> {
        misnamed(&self.name).or_else(|| Some(self.misspelled()?.1))
    }

    /// The first member of the claim's record that is misspelled.
    fn misspelled(&self) -> Option<(&String, Error)> {
        let Type::Record(members) = &self.value else {
            return None;
        };
        misspelled(members.iter().map(|(member, _)| member))
    }

    /// [`read`](Self::read), whatever the names are spelled as: of a claim an
    /// expansion marked, `:grocery/item<2>`, or one stored with a rule, which
    /// another release may have taken. It means what it says all the same.
    pub(crate) fn marked(tree: &Syntax) -> Result<(Claim, Path), Refusal> {
        if !names_its_parts(tree) {
            return Err((Path::new(), Error::Refused(no_claim(tree))));
        }
        Claim::held(tree)
    }

    /// [`marked`](Self::marked), of a claim in the form one is held in too
    /// ([`Claim::form`]), its name applied to its type.
    pub(crate) fn held(tree: &Syntax) -> Result<(Claim, Path), Refusal> {
        let (claim, name_at) = Claim::declared(tree)?;
        let bare = claim.name.trim_end_matches('*');
        if let Some((domain, name)) = bare.split_once('/').filter(|_| attribute_shape(bare)) {
            let short = format!("{}/{name}", domain.rsplit('.').next().unwrap_or(domain));
            return Err((
                name_at,
                Error::Refused(format!(
                    "{} names the relation :{bare} in full: a concept names a short relation, and \
                     puts the attribute its facts are kept under in `:the`, `(concept {} :the {} \
                     :as {})`",
                    spelled(&claim.form),
                    super::keyword(&short),
                    claim.the,
                    claim.value.form()
                )),
            ));
        }
        Ok((claim, name_at))
    }

    /// Read a `(concept …)`, its relation named short or in full, and the
    /// way to the name as written.
    ///
    /// Its form is the claim with its name applied to its type and the rest
    /// in a map ([`Claim::form`]), and a claim held in that form is read
    /// here too. One that says a layer is refused ([`Error::ClaimLayer`]).
    ///
    /// A name may end in `*` ([`Claim::starred`]) in a claim held so, and
    /// gives the relation both names either way.
    fn declared(tree: &Syntax) -> Result<(Claim, Path), Refusal> {
        match named_parts(tree)? {
            Some((read, places)) => Claim::declared_in_head(&read)
                .map(|(claim, _)| (claim, vec![Segment::Item(0)]))
                .map_err(|(path, error)| (places.written(&path), error)),
            None => Claim::declared_in_head(tree),
        }
    }

    /// [`declared`](Self::declared), of a claim whose head is its name
    /// applied to its type.
    fn declared_in_head(tree: &Syntax) -> Result<(Claim, Path), Refusal> {
        let refused = |path: Path, message: String| (path, Error::Refused(message));
        let shape = || no_claim(tree);
        let operand = tree
            .operand()
            .ok_or_else(|| refused(Path::new(), shape()))?;
        if !operand.terms.is_empty() {
            return Err(refused(Path::new(), shape()));
        }
        // A `:description` read from the comment above is about the
        // claim, and no part of what it declares. It is held to what any
        // form's is: text, said once.
        let mut items: Vec<(usize, &Syntax)> = Vec::new();
        let mut described = false;
        let mut at = 0;
        while at < operand.items.len() {
            if at > 0 && operand.items[at].as_label() == Some("description") {
                if std::mem::replace(&mut described, true) {
                    let message = format!("{tree} says `:description` twice");
                    return Err(refused(vec![Segment::Item(at)], message));
                }
                if !matches!(
                    operand.items.get(at + 1),
                    Some(Syntax::Constant(dialog_corpus::Value::String(_)))
                ) {
                    let unread = Error::Unread(vec!["`:description`".into()]);
                    return Err((vec![Segment::Item(at)], unread));
                }
                at += 2;
                continue;
            }
            items.push((at, &operand.items[at]));
            at += 1;
        }
        let [(_, relation), (map_at, map)] = items.as_slice() else {
            return Err(refused(Path::new(), shape()));
        };
        let map_at = *map_at;
        let Syntax::Application(operator, parts) = relation else {
            return Err(refused(vec![Segment::Item(0)], shape()));
        };
        let at = |segments: &[Segment]| {
            let mut path = vec![Segment::Item(0)];
            path.extend_from_slice(segments);
            path
        };
        // The layer that ends a head, `… :in :memory`, from the part
        // `from` of its parts on, where the head says one.
        let layered = |from: usize| -> Result<Option<String>, Refusal> {
            match parts.items.get(from..).unwrap_or_default() {
                [] => Ok(None),
                [key, layer] if key.as_label() == Some("in") => match layer.as_label() {
                    Some(word) => Ok(Some(word.to_string())),
                    None => Err(refused(
                        at(&[Segment::Item(from + 1)]),
                        format!("{tree} gives `:in` {layer}: a layer is a keyword, `:memory`"),
                    )),
                },
                _ => Err(refused(at(&[]), shape())),
            }
        };
        // The head, `(:grocery/done boolean)`: the name, the type as
        // written, where each was written, and the layer it ends with. A
        // record the head applies its name to, `(:todo/create {:title
        // text})`, reads as the call of its fields, and is the record
        // again.
        let (name, value, name_at, value_at, head_layer) = match &**operator {
            name if name.as_label().is_some() => match (parts.items.as_slice(), &parts.terms) {
                ([value, ..], terms) if terms.is_empty() => (
                    name,
                    value.clone(),
                    at(&[Segment::Operator]),
                    at(&[Segment::Item(0)]),
                    layered(1)?,
                ),
                ([] | [_], terms) if !terms.is_empty() => (
                    name,
                    super::called_record(parts),
                    at(&[Segment::Operator]),
                    at(&[]),
                    None,
                ),
                _ => return Err(refused(at(&[]), shape())),
            },
            _ if parts.items.len() == 2 => {
                return Err(refused(
                    at(&[Segment::Operator]),
                    format!(
                        "{tree} is of {operator}: a concept says its short name, its attribute and \
                         its value's type, `(concept :todo/title :the app.todo/title :as text)`; a \
                         command is a concept, `(concept :todo/create :the app.todo/create :as \
                         {{…}})`, sent as `(:todo/create! {{…}})`"
                    ),
                ));
            }
            name => (
                name,
                parts.items.first().cloned().unwrap_or(Syntax::Blank),
                at(&[Segment::Operator]),
                at(&[Segment::Item(0)]),
                None,
            ),
        };
        // What follows the head: a bare keyword is the attribute, `:the`.
        let bare = !matches!(map, Syntax::Map(_));
        let said: Vec<(Syntax, Syntax)> = match map {
            Syntax::Map(entries) => entries.clone(),
            the if the.as_label().is_some() => {
                vec![(Syntax::Reference("the".into()), (*the).clone())]
            }
            _ => return Err(refused(vec![Segment::Item(map_at)], shape())),
        };
        // The claim as it is shown: the head of the short name applied
        // to `value`, and the map of what it says, its layer among it.
        let shown = |value: Syntax, said: &[(Syntax, Syntax)]| {
            let mut shown = tree.clone();
            if let Some(operand) = shown.operand_mut() {
                if let Some(head) = operand.items.first_mut() {
                    *head = Syntax::Application(
                        Box::new(name.clone()),
                        crate::syntax::Parameters {
                            items: vec![value],
                            terms: Default::default(),
                        },
                    );
                }
                if let Some(map) = operand.items.get_mut(map_at) {
                    *map = Syntax::Map(said.to_vec());
                }
            }
            shown
        };
        let written = spelled(&shown(value.clone(), &said));
        let name = name.as_label().ok_or_else(|| {
            refused(
                name_at.clone(),
                format!(
                    "{written} names the relation {name}: a relation is named by a keyword, \
                     `:todo/title`"
                ),
            )
        })?;
        // A claim is declared by its plain name and sent by its `!` name,
        // which is the channel's (R46): a claim declared under a `!` name
        // would keep its facts where a write naming no layer goes.
        let unstarred = name.strip_suffix('*').unwrap_or(name);
        if let Some(plain) = unstarred.strip_suffix('!') {
            let star = if unstarred.len() < name.len() {
                "*"
            } else {
                ""
            };
            return Err((
                name_at,
                Error::BangClaim(
                    written.to_string(),
                    format!(":{name}"),
                    format!(":{plain}{star}"),
                ),
            ));
        }
        // `(option text)` says that a subject may have no value, and types
        // the value as `text` does.
        let (value, may_be_absent) = match option(&value) {
            Some(inner) => (inner.clone(), true),
            None => (value, false),
        };
        // A record and a collection are always there: what may be missing
        // is a member of the one, and the other has no entries.
        let parts = |kind: &Type| matches!(kind, Type::Record(_) | Type::Keyed { .. });
        // A record's own names read as the mark's, `(option {:t text})`.
        let named = value.applies() == Some("option")
            && value
                .operand()
                .is_some_and(|operand| !operand.terms.is_empty());
        let value = match Type::read(&value) {
            Ok(kind) if may_be_absent && parts(&kind) => Err(optional_whole(&written)),
            Err(_) if named => Err(optional_whole(&written)),
            read => read,
        }
        .map_err(|error| (value_at, error))?;
        let path = |at: usize| match bare {
            true => vec![Segment::Item(map_at)],
            false => vec![Segment::Item(map_at), Segment::Value(at)],
        };
        let as_said = |value: &Type| match may_be_absent {
            true => super::apply("option", vec![value.form()]),
            false => value.form(),
        };
        let mut the = None;
        let mut cardinality = None;
        let mut layer = None;
        {
            let tree = &spelled(&shown(as_said(&value), &said));
            for (at, (key, said)) in said.iter().enumerate() {
                match member(key) {
                    Some("the") => {
                        if let Some(starred) = said.as_label().filter(|the| the.ends_with('*')) {
                            return Err((path(at), Error::Starred(format!(":{starred}"))));
                        }
                        // A collection's entries are kept under
                        // `<domain>/<key>`, the key the attribute's name, so
                        // its claim names the domain; any other claim names
                        // the attribute its facts are kept under.
                        let collection = matches!(value, Type::Keyed { .. });
                        if let Some(label) = said.as_label() {
                            if collection && !label.contains('/') && label.contains('.') {
                                label.parse::<dialog_corpus::Symbol>().map_err(|reason| {
                                    (path(at), Error::InvalidRelation(reason.to_string()))
                                })?;
                                if let Some(reason) = crate::syntax::unkept(label) {
                                    return Err((path(at), Error::InvalidRelation(reason)));
                                }
                            } else if !collection && label.contains('/') {
                                validate_attribute(label).map_err(|error| (path(at), error))?;
                            }
                        }
                        match said.as_label() {
                            Some(attribute) if collection && attribute_shape(attribute) => {
                                return Err((
                                    path(at),
                                    Error::CollectionAttribute(
                                        tree.to_string(),
                                        format!(":{attribute}"),
                                        format!(":{}", attribute.replacen('/', ".", 1)),
                                    ),
                                ));
                            }
                            Some(domain) if collection && domain_shape(domain) => {
                                the = Some(domain.to_string());
                                continue;
                            }
                            Some(domain) if !collection && domain_shape(domain) => {
                                return Err((
                                    path(at),
                                    Error::AttributeDomain(tree.to_string(), format!(":{domain}")),
                                ));
                            }
                            Some(_) | None if collection => {
                                return Err(refused(
                                    path(at),
                                    format!(
                                        "{tree} keeps its entries under {said}: `:the` of a \
                                         collection is the dotted domain its entries are kept \
                                         in, `:app.list.item`, each under `<domain>/<key>`"
                                    ),
                                ));
                            }
                            _ => {}
                        }
                        let attribute = said
                            .as_label()
                            .filter(|attribute| attribute_shape(attribute));
                        let Some(attribute) = attribute else {
                            return Err(refused(
                                path(at),
                                format!(
                                    "{tree} keeps its facts under {said}: `:the` is an \
                                     attribute, a dotted domain and a name, `demo.grocery/done`"
                                ),
                            ));
                        };
                        the = Some(attribute.to_string());
                    }
                    Some("cardinality") => match said.as_label() {
                        Some("one") => cardinality = Some((Cardinality::One, at)),
                        Some("many") => cardinality = Some((Cardinality::Many, at)),
                        _ => {
                            return Err(refused(
                                path(at),
                                format!(
                                    "{tree} gives `:cardinality` {said}: it is `:one` or \
                                     `:many`, and need not be said: a use of the name reads \
                                     the last value, and one ending in `*`, `:todo/tag*`, \
                                     every one"
                                ),
                            ));
                        }
                    },
                    Some("in") => match said.as_label() {
                        Some(word) => layer = Some((word.to_string(), path(at))),
                        None => {
                            return Err(refused(
                                path(at),
                                format!(
                                    "{tree} gives `:in` {said}: a layer is a keyword, `:memory`"
                                ),
                            ));
                        }
                    },
                    _ => {
                        return Err(refused(
                            vec![Segment::Item(map_at), Segment::Key(at)],
                            format!(
                                "{tree} says {key}: a concept says `:the` and, for a layer, `:in`; \
                                 `:cardinality`, where it is said, agrees with its name"
                            ),
                        ));
                    }
                }
            }
        }
        // A claim says no layer (R46–R48, decision A' of 2026-12-20,
        // taken by agents, to confirm): where its facts are kept is
        // said on each fact, `(?t :x/y ?v :in :session)`, read or
        // written, and a fact naming none is written into the primary
        // and read where it is evaluated.
        if let Some((layer, at)) = head_layer
            .map(|layer| (layer, at(&[Segment::Item(2)])))
            .or(layer)
        {
            return Err((
                at,
                Error::ClaimLayer(tree.to_string(), format!(":{layer}"), format!(":{name}")),
            ));
        }
        let form = shown(as_said(&value), &said);
        let tree = &spelled(&form);
        let the = the.ok_or_else(|| {
            refused(
                vec![Segment::Item(map_at)],
                format!(
                    "{tree} says no `:the`, the attribute its facts are kept under: a dotted \
                     domain of yours and a name, `:the domain.name/{}`",
                    self::bare(name).rsplit('/').next().unwrap_or_default()
                ),
            )
        })?;
        // The one claim of a name of Dialog's is what Dialog says of it: the
        // relations of syntax are kept under their own domain.
        let is_dialogs = name
            .trim_end_matches('*')
            .strip_prefix("syntax-")
            .is_some_and(|short| the.strip_prefix("dialog.syntax/") == Some(short));
        if dialogs(name) && !is_dialogs {
            return Err((name_at, Error::DialogName(format!(":{name}"))));
        }
        let starred = name.ends_with('*');
        let cardinality = match (cardinality, starred) {
            (Some((cardinality, _)), _) => cardinality,
            (None, true) => Cardinality::Many,
            (None, false) => Cardinality::One,
        };
        let claim = Claim {
            name: name.to_string(),
            value,
            the,
            cardinality,
            layer: None,
            form,
            concept: false,
            read: None,
            referred: Uncompared::default(),
        };
        Ok((claim, name_at))
    }

    /// Whether it says that a subject may have no value, by `(option …)`
    /// around the type of its value. A macro may then leave the relation
    /// out of what it asserts, and a premise reads it by `(option ?x)`,
    /// never by a plain `?x` ([`super::optional`]).
    pub fn optional(&self) -> bool {
        self.value_form().is_some_and(|kind| option(kind).is_some())
    }

    /// The type of its value, as the claim writes it.
    pub fn value_form(&self) -> Option<&Syntax> {
        let head = self.form.operand()?.items.first()?;
        head.operand()?.items.last()
    }

    /// The claim as an author writes it, its parts named: `(concept :a/b :the
    /// x.a/b :as text)`. Its [`form`](Self::form) is what it is known by.
    pub fn spelled(&self) -> Syntax {
        spelled(&self.form)
    }

    /// The claim as an author writes it, whichever of its names this is of.
    #[cfg_attr(not(feature = "repository"), allow(dead_code))]
    pub(crate) fn unstarred(&self) -> Syntax {
        let mut spelled = self.spelled();
        if let Some(name) = (spelled.operand_mut()).and_then(|operand| operand.items.first_mut()) {
            *name = super::keyword(bare(&self.name));
        }
        spelled
    }

    /// The claim, once for each name a use may give its relation: with no
    /// star, of the last value, and with one, of every value. A position
    /// holds every member written at it, so a positional collection has its
    /// starred name alone; and what a concept infers, or Dialog itself
    /// names, is of the one name it has.
    pub(crate) fn names(&self) -> Vec<Claim> {
        if self.concept || dialogs(&self.name) {
            return vec![self.clone()];
        }
        let bare = self.name.trim_end_matches('*');
        let last = self.named(bare, Cardinality::One);
        let every = self.named(&format!("{bare}*"), Cardinality::Many);
        match self.value.positional() {
            true => vec![every],
            false => vec![last, every],
        }
    }

    /// The claim under the short name `name`, and its star where it has one.
    pub(super) fn called_short(&self, name: &str) -> Claim {
        let star = if self.starred() { "*" } else { "" };
        self.named(&format!("{name}{star}"), self.cardinality)
    }

    /// The claim under the name `name`, a use of which reads `cardinality`.
    fn named(&self, name: &str, cardinality: Cardinality) -> Claim {
        if self.name == name {
            return self.clone();
        }
        Claim {
            name: name.to_string(),
            cardinality,
            form: self.form_of(name),
            ..self.clone()
        }
    }

    /// Its form with `name` for its name, saying no count.
    fn form_of(&self, name: &str) -> Syntax {
        let mut form = self.form.clone();
        if let Syntax::Application(_, operand) = &mut form {
            for part in &mut operand.items {
                match part {
                    Syntax::Application(relation, _) => **relation = super::keyword(name),
                    // What the older spelling says of the count is of the
                    // name it was written with.
                    Syntax::Map(said) => said.retain(|(key, _)| member(key) != Some("cardinality")),
                    _ => {}
                }
            }
        }
        form
    }

    /// Whether its name ends in `*`: it holds many values a subject.
    pub fn starred(&self) -> bool {
        self.name.ends_with('*')
    }

    /// Whether it is kept in the channel: a command's, which a page's
    /// handler may post.
    pub fn in_channel(&self) -> bool {
        self.layer.as_deref() == Some(crate::primitive::CHANNEL)
    }

    /// The claim a view infers for itself where no
    /// claim declares its name: of `value`, in no layer, as `cardinality`
    /// says, kept under its short name without the star in the domain
    /// [`INFERRED`]: `concept.todo/model` for `:todo/model`,
    /// `concept.todo/tag` for `:todo/tag*`. A concept of premises is
    /// many, each match a fact. One written in full, `:demo.todo/page`, is
    /// kept under that name.
    ///
    /// The domain is a stand-in, flagged for the maintainer: Dialog-DB
    /// keeps the short name itself, `todo/model`, but the notation reads
    /// a domain with no `.` as the name of a concept of the older
    /// spelling (`syntax::named`, `Named::Declarable`), and refuses a
    /// read of it where none is declared (`primitive::read`).
    pub fn inferred(name: &str, value: Type, cardinality: Cardinality) -> Claim {
        let the = match attribute_shape(name) {
            true => name.to_string(),
            false => format!("{INFERRED}.{}", name.trim_end_matches(['*', '!'])),
        };
        let said = match cardinality {
            Cardinality::One => "one",
            Cardinality::Many => "many",
        };
        let form = super::apply(
            "concept",
            vec![
                head(name, &value),
                Syntax::Map(vec![
                    (Syntax::Reference("the".into()), super::keyword(&the)),
                    (
                        Syntax::Reference("cardinality".into()),
                        super::keyword(said),
                    ),
                ]),
            ],
        );
        Claim {
            name: name.to_string(),
            value,
            the,
            cardinality,
            layer: None,
            form,
            concept: true,
            read: None,
            referred: Uncompared::default(),
        }
    }

    /// This claim in the channel, under `sent`, its name with a `!`: a claim
    /// of no layer that no concept declared.
    fn sent_as(&self, sent: &str) -> Option<Claim> {
        (self.layer.is_none() && !self.concept).then(|| Claim {
            name: sent.to_string(),
            layer: Some(crate::primitive::CHANNEL.to_string()),
            referred: Uncompared::default(),
            ..self.clone()
        })
    }

    /// Whether it is the claim a view brings for its name where no claim
    /// declares one ([`inferred`](Self::inferred)), as its attribute says.
    fn brought(&self) -> bool {
        let own = self.the.strip_prefix(INFERRED);
        own.and_then(|own| own.strip_prefix('.')) == Some(bare(&self.name))
    }

    /// Whether it is no claim a view [brought](Self::brought).
    fn is_written(&self) -> bool {
        !(self.concept && self.brought())
    }

    /// The claim a view brings, taken from a database, once for each name a
    /// use may give the view's relation, and yielding as one a view of the
    /// document infers does.
    #[cfg(feature = "repository")]
    fn taken(&self) -> Vec<Claim> {
        let last = self.named(bare(&self.name), Cardinality::One);
        let every = self.named(&format!("{}*", bare(&self.name)), Cardinality::Many);
        [last, every]
            .map(|claim| Claim {
                concept: true,
                ..claim
            })
            .into()
    }

    /// This claim, a concept's, with `value` as its value: of the same
    /// attribute, which is its own where the concept is named in full.
    fn shaped(&self, value: Type) -> Claim {
        let mut form = self.form.clone();
        value_mut(&mut form, value.form());
        Claim {
            value,
            form,
            read: None,
            referred: Uncompared::default(),
            ..self.clone()
        }
    }
}

/// Whether writing its type in a use of `value`, which writes none, is
/// enough to choose any one of `claims`: each is of a type of one word, and
/// a variable of that type fits no other of them.
fn told_apart(claims: &[&Claim], value: &Syntax) -> bool {
    matches!(value, Syntax::Variable(_) | Syntax::Blank)
        && claims.iter().all(|claim| {
            let word = match &claim.value {
                Type::Word(word) => word.as_str(),
                Type::Keyword => "keyword",
                _ => return false,
            };
            let typed = super::apply(word, vec![Syntax::Variable("x".into())]);
            let mut fits = claims
                .iter()
                .filter(|claim| claim.value.misfit(&typed).is_none());
            fits.next().is_some() && fits.next().is_none()
        })
}

/// Whether the relation `name` is one Dialog names: with no namespace, short
/// for the same name under `dialog/`, or under that one.
pub(crate) fn dialogs(name: &str) -> bool {
    match name.split_once('/') {
        Some((namespace, _)) => namespace == "dialog",
        None => !name.contains('.'),
    }
}

/// The choice of every case `kinds` list, of no rank and sorted, so neither
/// the order of `kinds` nor of a choice's cases changes it. `None` where one
/// of them is no choice.
pub(crate) fn listed(kinds: &[Type]) -> Option<Type> {
    let mut all = BTreeSet::new();
    for kind in kinds {
        let Type::Enum(cases) = kind else {
            return None;
        };
        all.extend(cases.iter().cloned());
    }
    Some(Type::Enum(all.into_iter().collect()))
}

/// The choice of the cases every one of `choices` lists, whatever order
/// `choices` are in: what a value read by each of them may be. It is ranked
/// where one of them is and no two rank their cases differently. `None` where
/// one of them is no choice, or none is given.
pub(crate) fn common(choices: &[Type]) -> Option<Type> {
    let all: Vec<&Cases> = (choices.iter())
        .map(|kind| match kind {
            Type::Enum(cases) => Some(cases),
            _ => None,
        })
        .collect::<Option<_>>()?;
    let (first, rest) = all.split_first()?;
    let shared = rest
        .iter()
        .fold((*first).clone(), |cases, beside| cases.shared(beside));
    let agree = (all.iter().enumerate())
        .all(|(at, one)| all[at + 1..].iter().all(|other| one.agrees(other)));
    Some(Type::Enum(match agree {
        true => shared,
        false => shared.unranked(),
    }))
}

/// The type of a value that is of `one` or of `other`: of two records of
/// the same members, member by member, and of two of other members, a
/// record of none, which is what one of them may have been left as
/// ([`Type::bounded`]); of two listings, the cases they list between them
/// ([`listed`]); and `any` of two other types.
pub(crate) fn either(one: &Type, other: &Type) -> Type {
    match (one, other) {
        (one, other) if one == other => one.clone(),
        (Type::Record(members), Type::Record(others))
            if !members.is_empty()
                && members
                    .iter()
                    .map(|(name, _)| name)
                    .eq(others.iter().map(|(name, _)| name)) =>
        {
            Type::Record(
                members
                    .iter()
                    .zip(others)
                    .map(|((name, field), (_, of))| {
                        let kind = either(&field.kind, &of.kind);
                        let optional = field.optional || of.optional;
                        (name.clone(), Field { kind, optional })
                    })
                    .collect(),
            )
        }
        (Type::Record(_), Type::Record(_)) => Type::Record(Vec::new()),
        (one, other) => listed(&[one.clone(), other.clone()]).unwrap_or(Type::Any),
    }
}

/// The shape of a value that is of `one` or of `other`, two shapes of a
/// concept's heads, whichever is first: the one both are; of two records, one
/// of every member of either, of the shape both give it, each one that may be
/// missing unless both have it; and `any` otherwise.
pub(crate) fn shape(one: &Type, other: &Type) -> Type {
    if one == other {
        return one.clone();
    }
    let (Type::Record(members), Type::Record(others)) = (one, other) else {
        return Type::Any;
    };
    members_of_either(members, others, shape)
}

/// The type of a value that is of `one` or of `other`, as [`shape`] is of
/// their shapes: of two records, one of every member of either, each of the
/// type a value of either is ([`either`]).
pub(crate) fn between(one: &Type, other: &Type) -> Type {
    match (one, other) {
        (Type::Record(members), Type::Record(others)) => members_of_either(members, others, either),
        (one, other) => either(one, other),
    }
}

/// The record of every member of `members` or of `others`, one both have of
/// the type `kind` gives the two, and each that may be missing unless both
/// have it.
fn members_of_either(
    members: &[(String, Field)],
    others: &[(String, Field)],
    kind: fn(&Type, &Type) -> Type,
) -> Type {
    let mut between: BTreeMap<String, Field> = BTreeMap::new();
    for (name, field) in members {
        let field = match others.iter().find(|(other, _)| other == name) {
            Some((_, beside)) => Field {
                kind: kind(&field.kind, &beside.kind),
                optional: field.optional || beside.optional,
            },
            None => Field {
                kind: field.kind.clone(),
                optional: true,
            },
        };
        between.insert(name.clone(), field);
    }
    for (name, field) in others {
        between.entry(name.clone()).or_insert_with(|| Field {
            kind: field.kind.clone(),
            optional: true,
        });
    }
    Type::Record(between.into_iter().collect())
}

/// Whether one read can be of `one` and of `other`: of two records it can
/// where they share a member it can read in both, `{:m ?v}`, whatever else
/// either has, since a pattern names some members only, or where each may be
/// empty.
pub(crate) fn meets(one: &Type, other: &Type) -> bool {
    match (one, other) {
        (Type::Any, _) | (_, Type::Any) => true,
        (Type::Record(members), Type::Record(others)) => {
            let shared = members.iter().any(|(name, field)| {
                others
                    .iter()
                    .any(|(other, beside)| name == other && meets(&field.kind, &beside.kind))
            });
            shared
                || members
                    .iter()
                    .chain(others)
                    .all(|(_, field)| field.optional)
        }
        (
            Type::Keyed { key, value },
            Type::Keyed {
                key: other_key,
                value: other_value,
            },
        ) => key == other_key && meets(value, other_value),
        (Type::Enum(cases), Type::Enum(others)) => cases.iter().any(|case| others.contains(case)),
        (one, other) => one == other,
    }
}

/// Whether a value of `one` or of `other`, written out in full, is taken for
/// one of the other too ([`Type::misfit`]), so that no write of it says which
/// claim it is of (dialog-db#1187). A record is taken for one of another type
/// where that type has every member it needs, whatever more it asks for: what
/// a write leaves out is asked once its claim is known.
pub(crate) fn overlaps(one: &Type, other: &Type) -> bool {
    fn taken(one: &Type, other: &Type) -> bool {
        let needed = |members: &[(String, Field)], alone: Option<&str>| {
            members
                .iter()
                .all(|(name, field)| field.optional || alone == Some(name))
        };
        match (one, other) {
            (Type::Any, _) | (_, Type::Any) => true,
            (Type::Record(members), Type::Record(others)) => members
                .iter()
                .filter(|(_, field)| !field.optional)
                .all(|(name, field)| {
                    let beside = others.iter().find(|(other, _)| other == name);
                    beside.is_some_and(|(_, beside)| taken(&field.kind, &beside.kind))
                }),
            // An entry is written as a record of one member is.
            (Type::Record(members), Type::Keyed { value, .. }) => {
                members.iter().any(|(name, field)| {
                    needed(members, Some(name.as_str())) && taken(&field.kind, value)
                })
            }
            (Type::Keyed { key, value }, Type::Record(members)) => {
                key == "keyword" && members.iter().any(|(_, field)| taken(value, &field.kind))
            }
            (Type::Keyed { value, .. }, Type::Keyed { value: beside, .. }) => taken(value, beside),
            (Type::Word(one), Type::Word(other)) => {
                // Zero is of every number type.
                one == other || (number(one) && number(other))
            }
            (Type::Enum(cases), Type::Enum(others)) => {
                cases.iter().any(|case| others.contains(case))
            }
            // A keyword is the entity it names.
            (Type::Keyword | Type::Enum(_), Type::Keyword | Type::Enum(_)) => true,
            (Type::Keyword | Type::Enum(_), Type::Word(word))
            | (Type::Word(word), Type::Keyword | Type::Enum(_)) => word == "entity",
            _ => false,
        }
    }
    taken(one, other) || taken(other, one)
}

/// The type of a value that is of `one` and of `other`, where the check can say
/// one; `None` where no value is of both, or nothing says it.
pub(crate) fn both(one: &Type, other: &Type) -> Option<Type> {
    match (one, other) {
        (Type::Any, kind) | (kind, Type::Any) => Some(kind.clone()),
        (Type::Record(members), Type::Record(others)) => {
            let mut all: BTreeMap<String, Field> = members.iter().cloned().collect();
            for (name, beside) in others {
                let field = match all.get(name) {
                    Some(field) => Field {
                        kind: both(&field.kind, &beside.kind)?,
                        optional: field.optional && beside.optional,
                    },
                    None => beside.clone(),
                };
                all.insert(name.clone(), field);
            }
            Some(Type::Record(all.into_iter().collect()))
        }
        (Type::Enum(cases), Type::Enum(others)) => {
            let cases = cases.shared(others);
            (!cases.is_empty()).then_some(Type::Enum(cases))
        }
        (listing @ Type::Enum(_), Type::Keyword) | (Type::Keyword, listing @ Type::Enum(_)) => {
            Some(listing.clone())
        }
        (narrow @ (Type::Enum(_) | Type::Keyword), Type::Word(word))
        | (Type::Word(word), narrow @ (Type::Enum(_) | Type::Keyword)) => {
            (word == "entity").then(|| narrow.clone())
        }
        (Type::Word(word), Type::Word(beside)) if number(word) && number(beside) => {
            match (number_holds(word, beside), number_holds(beside, word)) {
                (true, _) => Some(other.clone()),
                (_, true) => Some(one.clone()),
                _ => None,
            }
        }
        (one, other) => (one == other).then(|| one.clone()),
    }
}

/// `held`, the type a value is read as, with what it has `any` for, itself or a
/// member, as `asked` types it. The rest stays as it is held: whether that fits
/// is judged where the value is written, by its name or whole.
pub(crate) fn asked_of(held: &Type, asked: &Type) -> Type {
    match (held, asked) {
        (Type::Any, asked) => asked.clone(),
        (Type::Record(members), Type::Record(others)) => {
            let members = members.iter().map(|(name, field)| {
                let beside = others.iter().find(|(known, _)| known == name);
                let kind = match beside {
                    Some((_, beside)) => asked_of(&field.kind, &beside.kind),
                    None => field.kind.clone(),
                };
                let optional = field.optional;
                (name.clone(), Field { kind, optional })
            });
            Type::Record(members.collect())
        }
        (held, _) => held.clone(),
    }
}

/// Whether `typed` is `other`, or says more of it: a member, an entry's
/// value or the value itself of a type where `other` has `any`.
pub(crate) fn refines(typed: &Type, other: &Type) -> bool {
    match (typed, other) {
        (_, Type::Any) => true,
        (Type::Record(members), Type::Record(others)) => {
            members.len() == others.len()
                && members
                    .iter()
                    .zip(others)
                    .all(|((name, field), (other, of))| {
                        name == other
                            && field.optional == of.optional
                            && refines(&field.kind, &of.kind)
                    })
        }
        (
            Type::Keyed { key, value },
            Type::Keyed {
                key: other_key,
                value: other_value,
            },
        ) => key == other_key && refines(value, other_value),
        (typed, other) => typed == other,
    }
}

/// Where the parts of a claim that names them, `(concept :a/b :the x.a/b :as
/// text)`, were written, for what is refused of the claim it is read as
/// ([`named_parts`]).
struct Places {
    /// The item its type is.
    kind: usize,
    /// The item each entry of the map it is read with is named by, in
    /// order. What an entry says is the item after it.
    entries: Vec<usize>,
    /// The item each part between its head and the map was: its
    /// description.
    rest: Vec<usize>,
}

impl Places {
    /// The way to what `path` leads to in the claim as read, in the claim
    /// as written.
    fn written(&self, path: &[Segment]) -> Path {
        let map = 1 + self.rest.len();
        let (at, inner) = match path {
            [Segment::Item(0), Segment::Operator, ..] => (0, &path[path.len()..]),
            [Segment::Item(0), Segment::Item(0), inner @ ..] => (self.kind, inner),
            [Segment::Item(0), ..] => (self.kind, &path[path.len()..]),
            [Segment::Item(at), Segment::Key(entry), ..] if *at == map => {
                match self.entries.get(*entry) {
                    Some(at) => (*at, &path[path.len()..]),
                    None => return Path::new(),
                }
            }
            [Segment::Item(at), Segment::Value(entry), inner @ ..] if *at == map => {
                match self.entries.get(*entry) {
                    Some(at) => (at + 1, inner),
                    None => return Path::new(),
                }
            }
            [Segment::Item(at), inner @ ..] => match self.rest.get(at - 1) {
                Some(at) => (*at, inner),
                None => return Path::new(),
            },
            _ => return Path::new(),
        };
        let mut written = vec![Segment::Item(at)];
        written.extend_from_slice(inner);
        written
    }
}

/// What refuses `tree`, which is no claim.
fn no_claim(tree: &Syntax) -> String {
    let parts = tree.operand().map_or(&[][..], |operand| &operand.items);
    let keyword = (parts.windows(2))
        .find(|pair| pair[0].as_label() == Some("the"))
        .and_then(|pair| pair[1].as_label());
    if let Some(name) = keyword {
        return format!(
            "{tree} names its attribute as a keyword: write it with no colon before it, \
             `:the {name}`"
        );
    }
    format!(
        "{tree} is no concept: a concept is `(concept :name :the domain.name/name :as type)`, \
         its short name, the attribute its facts are kept under and its value's type; a command \
         is a concept, sent as `(:name! {{…}})`"
    )
}

/// Whether the claim `tree` is written as a document writes one: its name
/// first, with no star, which a use of it says, and the attribute after
/// `:the` a name and not a keyword. A relation of Dialog's own has one name
/// ([`Claim::names`]), with a star or none, and that is what it is declared by.
fn names_its_parts(tree: &Syntax) -> bool {
    let Some([name, parts @ ..]) = tree.operand().map(|operand| operand.items.as_slice()) else {
        return false;
    };
    (name.as_label()).is_some_and(|name| !name.ends_with('*') || dialogs(name))
        && !parts.chunks(2).any(|part| {
            part[0].as_label() == Some("the")
                && part.iter().skip(1).any(|the| the.as_label().is_some())
        })
}

/// The claim `tree` with its name applied to its type, the form a claim is
/// held in ([`Claim::form`]), where it names its parts, `(concept :a/b :the
/// x.a/b :as text)`, and where each was written. `None` for one in that form
/// already, and for what is no claim.
fn named_parts(tree: &Syntax) -> Result<Option<(Syntax, Places)>, Refusal> {
    let Some(operand) = tree
        .operand()
        .filter(|operand| tree.applies() == Some("concept") && operand.terms.is_empty())
    else {
        return Ok(None);
    };
    let Some((name, parts)) =
        (operand.items.split_first()).filter(|(name, _)| name.as_label().is_some())
    else {
        return Ok(None);
    };
    let refused = |path: Path, said: String| Err((path, Error::Refused(said)));
    let mut kind = None;
    let mut entries = Vec::new();
    let mut said = Vec::new();
    let mut rest = Vec::new();
    let mut places = Vec::new();
    let mut seen = BTreeSet::new();
    for (pair, part) in parts.chunks(2).enumerate() {
        let at = 1 + pair * 2;
        let [key, value] = part else {
            return refused(
                vec![Segment::Item(at)],
                format!("{tree} ends with {}, which says nothing", part[0]),
            );
        };
        let word = key.as_label().unwrap_or_default();
        // One said twice is told of a description by what reads it.
        if word != "description" && !seen.insert(word) {
            return refused(
                vec![Segment::Item(at)],
                format!("{tree} says `:{word}` twice"),
            );
        }
        match word {
            "as" => kind = Some((at + 1, value.clone())),
            "description" => {
                rest.extend([key.clone(), value.clone()]);
                places.extend([at, at + 1]);
            }
            "the" | "in" => {
                let value = match value {
                    Syntax::Reference(attribute) if word == "the" => {
                        let the = super::keyword(attribute);
                        // One that is no keyword is told of as any name is.
                        if the.as_label().is_none() && attribute.contains('/') {
                            validate_attribute(attribute)
                                .map_err(|error| (vec![Segment::Item(at + 1)], error))?;
                        }
                        the
                    }
                    value => value.clone(),
                };
                said.push((Syntax::Reference(word.into()), value));
                entries.push(at);
            }
            _ => {
                return refused(
                    vec![Segment::Item(at)],
                    format!(
                        "{tree} says {key}: a concept says `:the`, the attribute its facts are \
                         kept under, and `:as`, its value's type, `(concept :todo/title :the \
                         app.todo/title :as text)`"
                    ),
                );
            }
        }
    }
    let Some((kind, value)) = kind else {
        return refused(
            Path::new(),
            format!(
                "{tree} says no `:as`: the type of its value, `(concept {name} :the \
                 domain.name/name :as text)`"
            ),
        );
    };
    let head = Syntax::Application(Box::new(name.clone()), applied(value));
    // Where a comment's description is put, so that one claim is one form
    // in either spelling.
    let mut items = vec![head];
    items.append(&mut rest);
    items.push(Syntax::Map(said));
    let places = Places {
        kind,
        entries,
        rest: places,
    };
    Ok(Some((super::apply("concept", items), places)))
}

/// What a name applied to the type `value` is applied to, as the reader
/// reads it: of a record with a member called `of` beside others, that member
/// is the part with no name. A fact is read so too, `(:app/drop! {:of ?x :at
/// ?y})`, so a claim has to be, in either spelling, for the two to agree. A
/// record whose only member is `:of` stays that record, as it does there
/// ([`Form::of`](crate::form::Form::of)).
fn applied(value: Syntax) -> crate::syntax::Parameters {
    let is_of = |(key, _): &(Syntax, Syntax)| member(key) == Some("of");
    match value {
        Syntax::Map(members) if members.len() > 1 && members.iter().any(is_of) => {
            let (of, named): (Vec<_>, Vec<_>) = members.into_iter().partition(is_of);
            crate::syntax::Parameters {
                items: of.into_iter().map(|(_, kind)| kind).collect(),
                terms: (named.into_iter())
                    .filter_map(|(key, kind)| Some((member(&key)?.to_string(), kind)))
                    .collect(),
            }
        }
        value => crate::syntax::Parameters {
            items: vec![value],
            terms: Default::default(),
        },
    }
}

/// The claim `tree` as it is read, its name applied to its type, whichever
/// way it was written: for what looks at a claim's parts before it is read.
#[cfg_attr(not(feature = "repository"), allow(dead_code))]
pub(crate) fn in_head(tree: &Syntax) -> std::borrow::Cow<'_, Syntax> {
    match named_parts(tree) {
        Ok(Some((read, _))) => std::borrow::Cow::Owned(read),
        _ => std::borrow::Cow::Borrowed(tree),
    }
}

/// The name of the relation the claim `tree` declares, as it is written.
#[cfg_attr(not(feature = "repository"), allow(dead_code))]
pub(crate) fn claimed(tree: &Syntax) -> Option<&str> {
    match tree.operand()?.items.first()? {
        Syntax::Application(relation, _) => relation.as_label(),
        relation => relation.as_label(),
    }
}

/// A claim's form as it is shown to an author, its parts named:
/// `(concept :a/b :the x.a/b :as text)`, for the form it is held in, its name
/// applied to its type.
/// Anything else is shown as it is.
pub(crate) fn spelled(form: &Syntax) -> Syntax {
    let parts = || {
        let (head, rest) = form.operand()?.items.split_first()?;
        let Syntax::Application(name, value) = head else {
            return None;
        };
        let map = (rest.iter()).position(|part| matches!(part, Syntax::Map(_)))?;
        let Syntax::Map(said) = &rest[map] else {
            return None;
        };
        let [value] = value.items.as_slice() else {
            return None;
        };
        let of = |word: &str| (said.iter()).find(|(key, _)| member(key) == Some(word));
        let mut items = vec![(**name).clone()];
        // Its description stands where a comment above it is read.
        let described = rest.iter().enumerate().filter(|(at, _)| *at != map);
        items.extend(described.map(|(_, part)| part.clone()));
        if let Some((_, the)) = of("the") {
            let the = match the.as_label() {
                Some(attribute) => Syntax::Reference(attribute.to_string()),
                None => the.clone(),
            };
            items.extend([super::keyword("the"), the]);
        }
        items.extend([super::keyword("as"), value.clone()]);
        // What the older spelling alone says, `:cardinality :many`, is
        // shown as it was said, since a refusal is about it.
        for (key, value) in said {
            match member(key) {
                Some("the") => {}
                Some(word) => items.extend([super::keyword(word), value.clone()]),
                None => items.extend([key.clone(), value.clone()]),
            }
        }
        Some(super::apply("concept", items))
    };
    parts().unwrap_or_else(|| form.clone())
}

/// A claim's head: its short name applied to its value's type as a claim
/// writes it, `(:grocery/done boolean)`, `(:todo/create {:title text})`.
fn head(name: &str, value: &Type) -> Syntax {
    Syntax::Application(
        Box::new(super::keyword(name)),
        crate::syntax::Parameters {
            items: vec![value.form()],
            terms: Default::default(),
        },
    )
}

/// The refusal of the claim `written`, of a record or a collection typed
/// `(option …)` whole.
fn optional_whole(written: &Syntax) -> Error {
    Error::Refused(format!(
        "{written} types a record or a collection `(option …)` whole: say it of the members of a \
         record that may be missing, `{{:title text :due (option text)}}`; a collection may \
         have no entries as it is"
    ))
}

/// Have `claim`, a claim's form, declare `value` as its relation's value.
fn value_mut(claim: &mut Syntax, value: Syntax) {
    let head = claim
        .operand_mut()
        .and_then(|operand| operand.items.first_mut());
    let Some(Syntax::Application(_, relation)) = head else {
        return;
    };
    relation.items = vec![value];
    relation.terms.clear();
}

/// Whether `one` and `other` are one type, whatever order their cases and
/// members are in, at any depth, as the value a claim is stored as says.
fn alike(one: &Type, other: &Type) -> bool {
    one == other
        || matches!(
            (crate::claimed::data(one), crate::claimed::data(other)),
            (Ok(one), Ok(other))
                if crate::claimed::unranked(&one) == crate::claimed::unranked(&other)
        )
}

/// The relations declared so far: what a short name may refer to.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Relations {
    /// Those of a name are shared by the copies of these: a check reads by a
    /// copy of its own, and there may be as many claims as a branch has
    /// authors.
    claims: BTreeMap<String, Arc<Vec<Claim>>>,
    /// The claim each `!` name is shorthand for: of every claim `:x/y`
    /// declared in no layer, the same claim kept in the channel, under
    /// `:x/y!` (R46): `(:x/y! …)` is `(:x/y … :in :channel)`. Derived
    /// from [`claims`](Self::claims) whenever it changes. No
    /// claim or concept is declared under a `!` name itself.
    channels: BTreeMap<String, Arc<Vec<Claim>>>,
    /// The relation each fold a premise reads in an aggregator's place is
    /// answered as, by Dialog-DB's domain of the fold
    /// ([`crate::phase::fold`]): the domain and the name folded.
    folded: BTreeMap<String, (String, String)>,
    /// Each attribute a view, or a concept no claim is declared for, derives
    /// into, with the relation it is named by and the relations its
    /// definitions read, each once: a write of it is refused ([`crate::Error::Derived`]), whichever
    /// claim, or primitive fact, names it.
    derived: Uncompared<DerivedMap>,
    /// What [`derived`](Self::derived) held before the document being
    /// read: each pass of its declaration starts from it.
    derived_before: Uncompared<Option<DerivedMap>>,
    /// What each tree of the document last read gave
    /// [`derived`](Self::derived), as
    /// [`fresh_definitions`](Self::fresh_definitions) is of the definitions.
    fresh_derived: Uncompared<Vec<(usize, Derivation)>>,
    /// What each view known by what a branch holds reads
    /// ([`draw`](Self::draw)): what one of a document may come to read by it.
    drawn: Uncompared<BTreeMap<String, BTreeSet<String>>>,
    /// The claims of what a select's head gathers the document last read
    /// declared, by name:
    /// forgotten when the next document begins, so a session declares
    /// no more of them than one document asks, however many selects it
    /// runs ([`crate::phase::fold`]).
    transient: Vec<String>,
    /// Each fold a document read, by the domain it was read as, and the
    /// domain its rule is stored under ([`store_fold`](Self::store_fold)).
    stored_folds: BTreeMap<String, String>,
    /// Every definition of a concept held, a document's or an earlier
    /// one's: what a read of the concept binds is found from all of them.
    defined: Uncompared<BTreeMap<Concept, Vec<Arc<Defined>>>>,
    /// The definitions the document last read gave, each by the tree that
    /// gave it, as [`fresh`](Self::fresh) is of the clauses it kept.
    fresh_definitions: Uncompared<Vec<(usize, Concept, Arc<Defined>)>>,
    /// The entities of the rules held that define each name, the name with
    /// no star: what the refusal of a retract by a name says to retract.
    named: Uncompared<BTreeMap<String, BTreeSet<String>>>,
    /// The claims taken from a database for the document being read, each
    /// among [`claims`](Self::claims) unless the document claims the name
    /// ([`supply`](Self::supply)).
    supplied: Vec<Claim>,
    /// The claims a database holds of the relations the document being read
    /// names in the primitive form, each called by its relation: no name
    /// means one of them, and only what is kept under the relation asks
    /// ([`kept_under`](Self::kept_under)).
    of_relations: Vec<Claim>,
    /// Each name, with no star and no `!`, that the claims held and those
    /// a database gave leave open, with those claims as a document writes
    /// them: no claim is found by it while the document is read.
    contested: BTreeMap<String, Vec<String>>,
    /// Whether what is read says again what ran in an earlier release
    /// ([`moving`](Self::moving)).
    moving: bool,
}

/// `name` with neither the star of a use of every value nor the `!` of
/// the channel: what every use of a claim's short name has in common.
pub(crate) fn bare(name: &str) -> &str {
    name.trim_end_matches(['*', '!'])
}

/// What a document changed of the relations declared: what putting it in
/// force ([`Relations::admit`]) changes of whatever is declared then.
#[derive(Clone, Debug, Default)]
pub(crate) struct Declared {
    /// By name, the claims the document took the place of, and the ones
    /// it gave.
    claims: BTreeMap<String, (Vec<Claim>, Vec<Claim>)>,
    /// What it derives into, with what the definitions read.
    derived: DerivedMap,
    /// What it answers folds as.
    folded: BTreeMap<String, (String, String)>,
}

impl Declared {
    /// Whether it changes no claim.
    pub(crate) fn claims_nothing(&self) -> bool {
        self.claims.is_empty()
    }

    /// The claims it gives that keep their facts under `attribute`.
    #[cfg(feature = "repository")]
    pub(crate) fn given_under(&self, attribute: &str) -> impl Iterator<Item = &Claim> {
        self.claims
            .values()
            .flat_map(|(_, given)| given)
            .filter(move |claim| claim.the == attribute)
    }

    /// Whether it changes only the relations the notation makes for the
    /// folds a document reads, each named by what it folds, so that another
    /// that reads the same fold declares the same. A document may write a
    /// rule under such a name: that is more than declaring it, and is told
    /// by the rule it keeps.
    pub(crate) fn is_generated(&self) -> bool {
        self.claims
            .values()
            .flat_map(|(dropped, given)| dropped.iter().chain(given))
            .all(|claim| super::fold::is_folded(&claim.the))
            && self.derived.keys().all(|of| super::fold::is_folded(of))
    }
}

/// A concept, by its name and the attribute it derives into.
pub(crate) type Concept = (String, String);

/// What a definition of a concept or a view derives into: the attribute,
/// the name it is written by, and the relations the definition reads.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Derivation {
    pub(crate) attribute: String,
    pub(crate) name: String,
    pub(crate) reads: Vec<String>,
    /// Whether the definition is a view.
    pub(crate) view: bool,
}

/// What the definitions that derive into one attribute say: its name, the
/// relations they read, and whether one is a view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Derived {
    name: String,
    reads: Vec<String>,
    view: bool,
}

/// A definition of a concept, as what a read of it binds is found from it
/// ([`Claim::read`]): the head and the premises, and the type the claim it
/// infers gives the value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Defined {
    pub(crate) head: Syntax,
    pub(crate) when: Vec<Syntax>,
    pub(crate) value: Type,
}

/// The relation a member approves two rules about syntax together by, as
/// a document names it: `(assert (deduce:A :syntax-approved-with* deduce:B))`.
pub(crate) const APPROVED: &str = "syntax-approved-with*";

/// The claim of [`APPROVED`], which every document has without writing it;
/// none for any other name. The warning that asks for an approval says the
/// form to write, and that form is whole.
fn approval(name: &str) -> &'static [Claim] {
    static CLAIM: std::sync::OnceLock<Vec<Claim>> = std::sync::OnceLock::new();
    if name != APPROVED {
        return &[];
    }
    CLAIM.get_or_init(|| {
        let written = format!("(concept :{APPROVED} :the {APPROVED_WITH} :as entity)");
        crate::read(&written)
            .ok()
            .and_then(|forms| Syntax::try_from(forms.first()?).ok())
            .and_then(|tree| Claim::read(&tree).ok())
            .into_iter()
            .collect()
    })
}

impl Relations {
    /// No relation declared.
    pub fn new() -> Self {
        Relations::default()
    }

    /// Takes what is read from here on for rules that ran already
    /// ([`crate::Analyzer::for_migration`]).
    pub(crate) fn move_rules(&mut self) {
        self.moving = true;
    }

    /// Whether what is read are rules that ran already: one that only may not
    /// be written anew is told of, and taken.
    pub(crate) fn moving(&self) -> bool {
        self.moving
    }

    /// The claim of a concept that `claim` would take the place of were it
    /// declared, whatever attribute `claim` names: one a definition of which a
    /// read can be of as well as of `claim` ([`meets`]), or that holds a value
    /// `claim` does ([`overlaps`]). The definition was not checked against
    /// `claim`, and a use of the value would fit both. Of several, the same
    /// whichever was told first.
    fn supplanted(&self, claim: &Claim) -> Option<&Claim> {
        let of = claim.names();
        let held = of
            .iter()
            .filter_map(|claim| self.claims.get(&claim.name))
            .flat_map(|claims| claims.iter())
            .filter(|known| known.concept);
        let again = held.clone().any(|known| known.the == claim.the);
        held.filter(|known| {
            let fits = |value: &Type| meets(value, &claim.value) || overlaps(value, &claim.value);
            let concept = (known.name.clone(), known.the.clone());
            if claim.concept {
                return !again;
            }
            match self.defined.get(&concept) {
                Some(held) => held.iter().any(|held| fits(&held.value)),
                None => fits(&known.value),
            }
        })
        .min_by_key(|known| known.form.to_string())
    }

    /// The claims `claim` cannot be declared beside: those of its name, held
    /// here or among `beside`, that hold a value it does ([`overlaps`]), of
    /// another attribute or of the same one under another type. A claim
    /// declared again as it was before is beside each held here already,
    /// whatever documents read apart from its own claimed the name for
    /// ([`admit`](Self::admit)). What a concept infers for itself is held
    /// against the claims of other attributes alone: one of its own attribute
    /// is the claim it stands on.
    fn overlapped<'a>(
        &'a self,
        claim: &Claim,
        beside: &'a [Claim],
    ) -> (Vec<&'a Claim>, Vec<&'a Claim>) {
        let of = claim.names();
        let held: Vec<&Claim> = of
            .iter()
            .filter_map(|claim| self.claims.get(&claim.name))
            .flat_map(|claims| claims.iter())
            .filter(|known| !known.concept)
            .collect();
        let overlapping = |known: &&Claim| {
            !known.is_again(claim)
                && !(claim.concept && known.the == claim.the)
                && overlaps(&known.value, &claim.value)
        };
        let held = match held.iter().any(|known| known.is_again(claim)) {
            true => Vec::new(),
            false => held.into_iter().filter(overlapping).collect(),
        };
        (held, beside.iter().filter(overlapping).collect())
    }

    /// The refusal of `claim` where it would take the place of a concept's
    /// claim ([`crate::Error::Supplants`]), or where nothing would tell it
    /// from another of its name ([`crate::Error::Overlapping`]), one held here
    /// or one of `beside`, those its document declares of the name. The claims
    /// are named sorted, so the refusal is the same whichever of them came
    /// first.
    ///
    /// Of those that stand, one made before the document is taken back by a line
    /// in it or before it. One the document makes again is by a line in it alone,
    /// which is said of it apart; so is one that `retracted`, the entities the
    /// document retracts, names.
    pub(crate) fn conflicting(
        &self,
        claim: &Claim,
        beside: &[Claim],
        retracted: &BTreeSet<String>,
    ) -> Option<crate::Error> {
        if let Some(known) = self.supplanted(claim) {
            return Some(crate::Error::Supplants(
                claim.spelled().to_string(),
                format!(":{}", known.name),
            ));
        }
        let (held, beside) = self.overlapped(claim, beside);
        if held.is_empty() && beside.is_empty() {
            return None;
        }
        let stands = |claim: &Claim| {
            let mut known = (self.claims.get(&claim.name).into_iter()).flat_map(|held| held.iter());
            retracted.contains(&claim.refers()) || known.any(|known| known.is_again(claim))
        };
        let written: Vec<&Claim> = beside.iter().copied().chain([claim]).collect();
        let again: BTreeSet<String> = written
            .iter()
            .filter(|claim| stands(claim))
            .map(|claim| claim.taking_back())
            .collect();
        let before: BTreeSet<String> = held
            .iter()
            .filter(|held| !written.iter().any(|claim| held.is_again(claim)))
            .map(|held| held.taking_back())
            .collect();
        let lines: BTreeSet<String> = held
            .into_iter()
            .chain(beside)
            .chain([claim])
            .map(Claim::line)
            .collect();
        Some(crate::Error::Overlapping(
            format!(":{}", bare(&claim.name)),
            lines.into_iter().collect(),
            Box::new(crate::TakingBack {
                before: before.into_iter().collect(),
                again: again.into_iter().collect(),
            }),
        ))
    }

    /// Let go of each claim among `retracted`, entities the document being read
    /// retracts, that `claim`, which it declares, could not stand beside: the
    /// document says the name means `claim` now, wherever in it the two lines
    /// stand. The others are let go once it is applied
    /// ([`unclaim`](Self::unclaim)).
    pub(crate) fn succeed(&mut self, claim: &Claim, retracted: &BTreeSet<String>) {
        if retracted.is_empty() {
            return;
        }
        let of = claim.names();
        let gone: Vec<Claim> = of
            .iter()
            .filter_map(|claim| self.claims.get(&claim.name))
            .flat_map(|claims| claims.iter())
            .filter(|known| !known.concept && overlaps(&known.value, &claim.value))
            .filter(|known| retracted.contains(&known.refers()))
            .cloned()
            .collect();
        gone.iter().for_each(|claim| self.leave(claim));
    }

    /// Leave the name of `claims`, those one document declares of it, open
    /// where two of them overlap: a use of it there is refused naming them, and
    /// is not read as of either.
    pub(crate) fn leave_open(&mut self, claims: &[Claim]) {
        let open = claims.iter().enumerate().any(|(at, one)| {
            claims[at + 1..]
                .iter()
                .any(|other| !one.is_again(other) && overlaps(&one.value, &other.value))
        });
        if let (true, Some(claim)) = (open, claims.first()) {
            let lines: BTreeSet<String> = claims.iter().map(Claim::line).collect();
            self.contested
                .insert(bare(&claim.name).to_string(), lines.into_iter().collect());
        }
    }

    /// Declare `claim`: kept beside the claims of its name with another
    /// signature, in place of the one with its own. The claim a concept
    /// infers is identified by its name alone, not by the type inferred
    /// for it, and replaces the one a concept inferred for that name
    /// before ([`infer`](Self::infer)).
    ///
    /// A claim says no count, so one an author wrote is of both its names,
    /// `:todo/tag` and `:todo/tag*`, whichever it was written with
    /// ([`Claim::names`]).
    pub fn declare(&mut self, claim: Claim) {
        for claim in claim.names() {
            self.declare_name(claim);
        }
    }

    /// Declare `claim` for the name it has, and no other.
    fn declare_name(&mut self, claim: Claim) {
        let name = claim.name.clone();
        let claims = Arc::make_mut(self.claims.entry(name.clone()).or_default());
        // Several of one signature stand where documents read apart each
        // claimed the name ([`admit`](Self::admit)): of those, its own.
        let replaced =
            |known: &Claim| known.same_signature(&claim) || (claim.concept && known.concept);
        let at = claims
            .iter()
            .position(|known| replaced(known) && known.the == claim.the)
            .or_else(|| claims.iter().position(replaced));
        match at {
            Some(at) => claims[at] = claim,
            None => claims.push(claim),
        }
        self.rechannel_name(&name);
    }

    /// Derive the `!` entry of the claims of `name`, or of the claim it
    /// is the `!` name of: one claim's declaration changes no other.
    fn rechannel_name(&mut self, name: &str) {
        let bare = name.strip_suffix('!').unwrap_or(name);
        let sent = format!("{bare}!");
        self.channels.remove(&sent);
        if self.claims.contains_key(&sent) {
            return;
        }
        let derived: Vec<Claim> = self
            .claims
            .get(bare)
            .into_iter()
            .flat_map(|claims| claims.iter())
            .filter_map(|claim| claim.sent_as(&sent))
            .collect();
        if !derived.is_empty() {
            self.channels.insert(sent, Arc::new(derived));
        }
    }

    /// The claims declared under `name` itself, a concept's among them,
    /// with no `!` shorthand ([`channels`](Self::channels)): what a concept
    /// of the name derives into. No concept is named `:x/y!`
    /// ([`Error::Concluded`]), so `(:x/y! …)` is the claim in the channel in
    /// either order the two were declared.
    pub(crate) fn declared(&self, name: &str) -> &[Claim] {
        if self.open(name) {
            return &[];
        }
        self.claims
            .get(name)
            .map(|claims| claims.as_slice())
            .unwrap_or_default()
    }

    /// Whether `name` is a `!` name read as the shorthand of a claim kept
    /// in no layer, `:x/y!` of `:x/y` ([`channels`](Self::channels)), and
    /// not declared under itself.
    pub(crate) fn sent(&self, name: &str) -> bool {
        !self.claims.contains_key(name) && self.channels.contains_key(name)
    }

    /// Declare the claims a document's concepts inferred, `inferred`,
    /// each in place of every claim a concept inferred for its name
    /// before: a relation's claim is its name, not the type inferred for
    /// it, so an inference made knowing more, a later pass's or an
    /// edited document's, replaces the one before, and a read of the
    /// relation does not fit both ([`Relations::fitting`]). Of two
    /// definitions of one relation, one whose type refines the other's, a
    /// member typed where the other's is `any`, is declared alone; two
    /// that differ otherwise are both kept, as two claims of one name.
    pub(crate) fn infer(&mut self, inferred: Vec<Claim>) {
        let mut changed = BTreeSet::new();
        for claim in &inferred {
            changed.insert(claim.name.clone());
            if let Some(claims) = self.claims.get_mut(&claim.name) {
                Arc::make_mut(claims).retain(|known| !known.concept);
            }
        }
        for mut claim in inferred {
            let concept = (claim.name.clone(), claim.the.clone());
            for held in self.defined.get(&concept).into_iter().flatten() {
                claim = claim.shaped(shape(&claim.value, &held.value));
            }
            let claims = Arc::make_mut(self.claims.entry(claim.name.clone()).or_default());
            match claims.iter_mut().find(|known| known.concept) {
                Some(known) => *known = known.shaped(shape(&known.value, &claim.value)),
                None => claims.push(claim),
            }
        }
        for name in changed {
            if self
                .claims
                .get(&name)
                .is_some_and(|claims| claims.is_empty())
            {
                self.claims.remove(&name);
            }
            self.rechannel_name(&name);
        }
    }

    /// What these relations declare that `before` did not, and what of
    /// `before` they no longer do: what the document read since changed.
    /// The claims of a select's head fold are the document's alone and are
    /// no part of it.
    ///
    /// The claim of a concept the document defines, in a tree not `refused`,
    /// is among what it declares though `before` declared it alike: another
    /// document may have retracted the definitions it stood by then, and
    /// the claim with them, before this one lands.
    pub(crate) fn declared_since(
        mut self,
        before: &Relations,
        refused: &BTreeSet<usize>,
    ) -> Declared {
        self.forget_transient();
        let defined: BTreeSet<&Concept> = self
            .fresh_definitions
            .iter()
            .filter(|(at, _, _)| !refused.contains(at))
            .map(|(_, concept, _)| concept)
            .collect();
        let own = |claim: &Claim| {
            let concept = (claim.name.clone(), claim.the.clone());
            claim.concept && defined.contains(&concept)
        };
        let mut known = before.clone();
        known.forget_transient();
        let missing = |from: &[Claim], of: &[Claim]| -> Vec<Claim> {
            of.iter()
                .filter(|claim| !from.iter().any(|other| other.alike(claim)))
                .cloned()
                .collect()
        };
        let mut claims = BTreeMap::new();
        for name in known.claims.keys().chain(self.claims.keys()) {
            let (old, new) = (known.declared(name), self.declared(name));
            let dropped = missing(new, old);
            let given: Vec<Claim> = new
                .iter()
                .filter(|claim| own(claim) || !old.iter().any(|other| other.alike(claim)))
                .cloned()
                .collect();
            if !dropped.is_empty() || !given.is_empty() {
                claims.insert(name.clone(), (dropped, given));
            }
        }
        let derived = self
            .derived
            .iter()
            .filter(|(attribute, now)| known.derived.get(*attribute) != Some(now))
            .map(|(attribute, now)| (attribute.clone(), now.clone()))
            .collect();
        let folded = self
            .folded
            .into_iter()
            .filter(|(fold, now)| known.folded.get(fold) != Some(now))
            .collect();
        Declared {
            claims,
            derived,
            folded,
        }
    }

    /// Declare what `declared`, a document's, does beside what is declared
    /// now. A claim it took the place of goes, where it still stands; one
    /// declared since the document was read, which the document did not
    /// see, stays beside the document's, and a use both fit is refused as
    /// ambiguous. So documents read apart give the same claims in either
    /// order.
    pub(crate) fn admit(&mut self, declared: &Declared) {
        self.forget_transient();
        for (name, (dropped, given)) in &declared.claims {
            let claims = Arc::make_mut(self.claims.entry(name.clone()).or_default());
            claims.retain(|known| !dropped.iter().any(|claim| claim.alike(known)));
            for claim in given {
                if claims.iter().any(|known| known.alike(claim)) {
                    continue;
                }
                // One concept has one claim, of the shape its definitions
                // have between them, as [`infer`](Self::infer) gives it.
                let concept =
                    |known: &&mut Claim| known.concept && claim.concept && known.the == claim.the;
                match claims.iter_mut().find(concept) {
                    Some(known) => *known = known.shaped(shape(&known.value, &claim.value)),
                    None => claims.push(claim.clone()),
                }
            }
            if claims.is_empty() {
                self.claims.remove(name);
            }
            self.rechannel_name(name);
        }
        for (attribute, derived) in &declared.derived {
            self.derive(&Derivation {
                attribute: attribute.clone(),
                name: derived.name.clone(),
                reads: derived.reads.clone(),
                view: derived.view,
            });
        }
        self.folded.extend(declared.folded.clone());
    }

    /// Hold `defined`, the definitions a document gives concepts, each
    /// with the tree that gives it, beside the ones before it; one held
    /// already is held once.
    pub(crate) fn define(&mut self, defined: &[(usize, Concept, Arc<Defined>)]) {
        self.fresh_definitions.0 = defined.to_vec();
        for (_, concept, definition) in defined {
            self.hold(concept, definition);
        }
    }

    /// Hold `definition` of `concept`, once.
    pub(crate) fn hold(&mut self, concept: &Concept, definition: &Arc<Defined>) {
        let held = self.defined.entry(concept.clone()).or_default();
        if !held.contains(definition) {
            held.push(definition.clone());
        }
    }

    /// Hold `definition` of `concept`, whose every rule is retracted, no
    /// more.
    pub(crate) fn undefine(&mut self, concept: &Concept, definition: &Defined) {
        if let Some(held) = self.defined.get_mut(concept) {
            held.retain(|known| **known != *definition);
            if held.is_empty() {
                self.defined.remove(concept);
            }
        }
        self.reshape(concept);
    }

    /// Have the claim inferred for `concept` be of the shape its definitions
    /// held have between them, and hold none where no definition is held.
    pub(crate) fn reshape(&mut self, concept: &Concept) {
        let (name, the) = concept;
        let shape = self
            .defined
            .get(concept)
            .into_iter()
            .flatten()
            .map(|held| held.value.clone())
            .reduce(|one, other| shape(&one, &other));
        let Some(claims) = self.claims.get_mut(name) else {
            return;
        };
        let claims = Arc::make_mut(claims);
        match shape {
            Some(shape) => {
                for claim in claims
                    .iter_mut()
                    .filter(|claim| claim.concept && claim.the == *the)
                {
                    *claim = claim.shaped(shape.clone());
                }
            }
            None => claims.retain(|claim| !claim.concept || claim.the != *the),
        }
        if claims.is_empty() {
            self.claims.remove(name);
        }
        self.rechannel_name(name);
    }

    /// Have `named` be the rules held, by the name each defines.
    pub(crate) fn name_rules(&mut self, named: BTreeMap<String, BTreeSet<String>>) {
        self.named.0 = named;
    }

    /// The entities of the rules held that define `name`, with its star or
    /// without, sorted.
    pub(crate) fn rules_named(&self, name: &str) -> Vec<String> {
        self.named
            .get(name.trim_end_matches('*'))
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    /// Every definition of a concept held, by the concept.
    pub(crate) fn defined(&self) -> &BTreeMap<Concept, Vec<Arc<Defined>>> {
        &self.defined
    }

    /// The definitions the document last read gave, each with the tree
    /// that gave it.
    pub(crate) fn fresh_definitions(&self) -> &[(usize, Concept, Arc<Defined>)] {
        &self.fresh_definitions
    }

    /// Have what a read of `concept` binds be `read`.
    pub(crate) fn read_as_found(&mut self, concept: &Concept, read: &Arc<Type>) -> bool {
        let (name, the) = concept;
        let mut otherwise = false;
        for claim in self
            .claims
            .get_mut(name)
            .into_iter()
            .flat_map(Arc::make_mut)
        {
            if claim.concept && claim.the == *the {
                let read = (**read != claim.value).then(|| read.clone());
                otherwise |= claim.read != read;
                claim.read = read;
            }
        }
        otherwise
    }

    /// Have every concept read as its claim says, before what its
    /// definitions bind is found: one none is held of stays so.
    pub(crate) fn forget_reads(&mut self) {
        for claims in self.claims.values_mut() {
            if claims.iter().any(|claim| claim.read.is_some()) {
                let claims = Arc::make_mut(claims);
                claims.iter_mut().for_each(|claim| claim.read = None);
            }
        }
    }

    /// The claims that keep their facts under `attribute`, every short
    /// name's.
    pub(crate) fn kept_under(&self, attribute: &str) -> Vec<&Claim> {
        let mut found: Vec<&Claim> = self
            .claims
            .values()
            .flat_map(|claims| claims.iter())
            .filter(|claim| claim.the == attribute)
            .collect();
        // One that has a name here is found by it.
        for claim in &self.of_relations {
            if claim.the == attribute && !found.iter().any(|held| alike(&held.value, &claim.value))
            {
                found.push(claim);
            }
        }
        found
    }

    /// Keep that a definition derives as `derivation` says, beside what
    /// others of its attribute read.
    pub(crate) fn derive(&mut self, derivation: &Derivation) {
        let kept = self
            .derived
            .entry(derivation.attribute.clone())
            .or_insert_with(|| Derived {
                name: derivation.name.clone(),
                reads: Vec::new(),
                view: false,
            });
        kept.view |= derivation.view;
        // Of two names, `:k/w` and `:k/w*`, one whichever came first.
        if derivation.name < kept.name {
            kept.name = derivation.name.clone();
        }
        for read in &derivation.reads {
            if !kept.reads.contains(read) {
                kept.reads.push(read.clone());
            }
        }
    }

    /// [`derive`](Self::derive) by the tree `at` of the document being read.
    pub(crate) fn derive_fresh(&mut self, at: usize, derivation: Derivation) {
        self.derive(&derivation);
        self.fresh_derived.0.push((at, derivation));
    }

    /// What each tree of the document last read derives.
    pub(crate) fn fresh_derived(&self) -> &[(usize, Derivation)] {
        &self.fresh_derived
    }

    /// Forget that a concept derives into `attribute`: no rule kept
    /// derives into it any more.
    pub(crate) fn underive(&mut self, attribute: &str) {
        self.derived.remove(attribute);
    }

    /// The relation of `attribute`, `:item/page`, where a view derives into
    /// it ([`derive`](Self::derive)): it holds the view's page, in the
    /// primary, and nothing written.
    pub(crate) fn viewed(&self, attribute: &str) -> Option<String> {
        let derived = self.derived.get(attribute)?;
        derived.view.then(|| format!(":{}", derived.name))
    }

    /// Whether what derives into `from` comes to read `to`, itself or through
    /// what derives into the relations it reads, or `from` is `to`. A relation
    /// is read as the document being read defines it, else as its view the
    /// branch holds is, else as those before it do.
    pub(crate) fn reads(&self, from: &str, to: &str) -> bool {
        let named = |read: &String| {
            let claims = self.claims(read.trim_start_matches(':'));
            claims.iter().map(|claim| claim.the.clone())
        };
        let mut open = vec![from.to_string()];
        let mut seen = BTreeSet::new();
        while let Some(attribute) = open.pop() {
            if attribute == to {
                return true;
            }
            let mut fresh = (self.fresh_derived.iter())
                .filter(|(_, derivation)| derivation.attribute == attribute)
                .peekable();
            if !seen.insert(attribute.clone()) {
                continue;
            }
            if fresh.peek().is_some() {
                open.extend(
                    fresh.flat_map(|(_, derivation)| derivation.reads.iter().flat_map(named)),
                );
            } else if let Some(reads) = self.drawn.get(&attribute) {
                open.extend(reads.iter().cloned());
            } else if let Some(derived) = self.derived.get(&attribute) {
                open.extend(derived.reads.iter().flat_map(named));
            }
        }
        false
    }

    /// Know `drawn`, the views a branch holds and the relations each reads,
    /// for the document being read.
    #[cfg(feature = "repository")]
    pub(crate) fn draw(&mut self, drawn: BTreeMap<String, BTreeSet<String>>) {
        self.drawn.0 = drawn;
    }

    /// The refusal of `write`, a write of `attribute`, where a concept or a
    /// view derives into it ([`derive`](Self::derive)): what it names to
    /// write instead leaves out a relation that is itself derived.
    pub(crate) fn derived_write(&self, attribute: &str, write: &Syntax) -> Option<crate::Error> {
        // A view the program knows by the claim it brought alone, stored by
        // another, is no more written than one of its own.
        let brought = || {
            let mut claims = self.kept_under(attribute).into_iter();
            let claim = claims.find(|claim| claim.concept && claim.brought())?;
            Some((bare(&claim.name).to_string(), Vec::new()))
        };
        let derived = self.derived.get(attribute);
        let derived = derived.map(|derived| (derived.name.clone(), derived.reads.clone()));
        let (name, reads) = derived.or_else(brought)?;
        let derived = |read: &str| {
            let short = read.trim_start_matches(':');
            self.claims(short)
                .iter()
                .any(|claim| self.derived.contains_key(&claim.the))
        };
        // In one order, whichever definition came first.
        let reads: BTreeSet<&String> = reads.iter().filter(|read| !derived(read)).collect();
        Some(crate::Error::Derived(Box::new(crate::Derived {
            write: write.to_string(),
            relation: format!(":{name}"),
            reads: reads.into_iter().cloned().collect(),
        })))
    }

    /// Declare `claim`, a claim of what a select's head gathers, for the
    /// document being read alone ([`transient`](Self::transient)).
    pub(crate) fn declare_transient(&mut self, claim: Claim) {
        self.transient.push(claim.name.clone());
        self.declare_name(claim);
    }

    /// Forget what the relation `name` is, for a query that concludes one of
    /// its own under it ([`super::query`]).
    pub(super) fn set_aside(&mut self, name: &str) {
        let bare = name.trim_end_matches(['*', '!']);
        for name in [bare.to_string(), format!("{bare}*")] {
            self.claims.remove(&name);
            self.rechannel_name(&name);
        }
    }

    /// Forget the claims [`declare_transient`]
    /// (Self::declare_transient) declared.
    fn forget_transient(&mut self) {
        for name in std::mem::take(&mut self.transient) {
            self.claims.remove(&name);
            self.rechannel_name(&name);
        }
    }

    /// Answer a select reporting the fold of Dialog-DB's domain `fold`
    /// as the relation folded, `domain` and `name`.
    pub(crate) fn answer_fold(&mut self, fold: String, domain: String, name: String) {
        self.folded.insert(fold, (domain, name));
    }

    /// The fold read as Dialog-DB's domain `read` is stored under
    /// `stored`, the name made from its rule
    /// ([`renamed_by_rule`](super::fold::renamed_by_rule)), and a select
    /// reporting it answers it as before.
    pub(crate) fn store_fold(&mut self, read: String, stored: String) {
        if let Some(answered) = self.folded.get(&read).cloned() {
            self.folded.insert(stored.clone(), answered);
        }
        self.stored_folds.insert(read, stored);
    }

    /// `tree`, resolved, with each fold it reads named as it is stored
    /// ([`store_fold`](Self::store_fold)). A shape a document before this
    /// one kept names its folds as they were read.
    pub(crate) fn fold_as_stored(&self, tree: Syntax) -> Syntax {
        match self.stored_folds.is_empty() {
            true => tree,
            false => super::fold::redomained_all(tree, &self.stored_folds),
        }
    }

    /// Begin reading a document: the claims the last one's folds declared
    /// are forgotten ([`transient`](Self::transient)), and no definition it
    /// keeps is known yet ([`fresh_definitions`](Self::fresh_definitions)).
    pub(crate) fn begin_document(&mut self) {
        self.fresh_definitions.0.clear();
        self.fresh_derived.0.clear();
        self.forget_transient();
        self.begin_declaration();
    }

    /// Begin declaring a document's forms: each pass of the declaration
    /// starts from what is derived now ([`begin_pass`](Self::begin_pass)).
    pub(crate) fn begin_declaration(&mut self) {
        self.derived_before = Uncompared(Some(self.derived.0.clone()));
    }

    /// Begin a pass of the document's declaration: what its concepts
    /// derive into is found again, from what was derived before the
    /// document, so a pass that typed a concept's record before every
    /// premise was leaves nothing behind.
    pub(crate) fn begin_pass(&mut self) {
        if let Some(before) = &self.derived_before.0 {
            self.derived = Uncompared(before.clone());
        }
        self.fresh_derived.0.clear();
    }

    /// What each fold is answered as ([`answer_fold`](Self::answer_fold)).
    pub(crate) fn folded(&self) -> &BTreeMap<String, (String, String)> {
        &self.folded
    }

    /// Take `claims`, what a database holds under `name`, a short name
    /// with no star, that the document read next uses and does not claim:
    /// for good, so of relations read for one document. Answers those no claim held
    /// already is.
    ///
    /// They stand beside the claims of the name held already: two of
    /// different types are two attributes, told apart by a use as ever
    /// ([`fitting`](Self::fitting)). Two no use can tell apart leave the
    /// name open, and none is taken ([`crate::Error::Contested`]): of one
    /// type and different relations. Which claims those are does not turn on
    /// the order they are given in, nor on which this analyzer held. A claim
    /// is of both its names, `:todo/tag` and `:todo/tag*` ([`Claim::names`]).
    #[cfg(feature = "repository")]
    pub(crate) fn supply(&mut self, name: &str, claims: Vec<Claim>) -> Vec<Claim> {
        let (brought, claims): (Vec<Claim>, Vec<Claim>) =
            claims.into_iter().partition(Claim::brought);
        let keys = [name.to_string(), format!("{name}*")];
        let held = keys.iter().filter_map(|key| self.claims.get(key));
        let mut all: BTreeMap<String, Claim> = held
            .flat_map(|claims| claims.iter())
            .filter(|claim| !claim.concept)
            .map(|claim| (claim.refers(), claim.clone()))
            .collect();
        let mut fresh = Vec::new();
        for claim in claims {
            let entity = claim.refers();
            if let std::collections::btree_map::Entry::Vacant(entry) = all.entry(entity) {
                entry.insert(claim.clone());
                fresh.push(claim);
            }
        }
        let open = all.values().enumerate().any(|(at, one)| {
            all.values()
                .skip(at + 1)
                .any(|other| one.the != other.the && alike(&one.value, &other.value))
        });
        if open {
            self.contested
                .insert(name.to_string(), all.values().map(Claim::line).collect());
            return Vec::new();
        }
        // What a view brings for a name nobody claimed yields to a claim of
        // its type: the author has claimed the name since.
        // One this session's own view brought yields as one stored does.
        let claimed = |claim: &Claim| all.values().any(|of| alike(&claim.value, &of.value));
        let brought: Vec<Claim> = brought.into_iter().filter(|of| !claimed(of)).collect();
        for key in &keys {
            if let Some(held) = self.claims.get_mut(key) {
                Arc::make_mut(held)
                    .retain(|claim| !(claim.concept && claim.brought() && claimed(claim)));
            }
        }
        for claim in fresh.iter().flat_map(Claim::names) {
            let claims = Arc::make_mut(self.claims.entry(claim.name.clone()).or_default());
            claims.push(claim.clone());
            self.rechannel_name(&claim.name);
            self.supplied.push(claim);
        }
        for claim in brought.iter().flat_map(Claim::taken) {
            let claims = Arc::make_mut(self.claims.entry(claim.name.clone()).or_default());
            // Of several views of one name each said what it holds.
            match claims.iter_mut().find(|known| known.concept) {
                Some(known) => *known = known.shaped(shape(&known.value, &claim.value)),
                None => claims.push(claim.clone()),
            }
            self.rechannel_name(&claim.name);
            self.supplied.push(claim);
        }
        fresh.extend(brought);
        fresh
    }

    /// Hold the document being read to `claims`, which a database holds of
    /// relations it names in the primitive form, whatever they are called.
    ///
    /// One a view brought ([`Claim::brought`]) is that view's here too, by the
    /// name its relation says, so that its relation is no more written in the
    /// primitive form than by its name.
    #[cfg(feature = "repository")]
    pub(crate) fn supply_of_relations(&mut self, claims: Vec<Claim>) {
        self.of_relations.extend(claims.into_iter().map(|claim| {
            let own = claim.the.strip_prefix(INFERRED);
            let own = own.and_then(|own| own.strip_prefix('.'));
            match own.filter(|own| own.contains('/')).map(str::to_string) {
                Some(name) => Claim {
                    name,
                    concept: true,
                    ..claim
                },
                None => claim,
            }
        }));
    }

    /// The claim each view of the document last read brings for a name no
    /// claim declares ([`Claim::inferred`]), with the tree that is the view.
    pub(crate) fn brought(&self) -> Vec<(usize, Claim)> {
        let views = self
            .fresh_derived
            .iter()
            .filter(|(_, derived)| derived.view);
        views
            .filter_map(|(at, derived)| {
                let mut claims = self.claims.get(&derived.name)?.iter();
                let claim = claims.find(|claim| claim.concept && claim.the == derived.attribute)?;
                claim.brought().then(|| (*at, claim.clone()))
            })
            .collect()
    }

    /// Have `name` mean what the document being read claims it to: what a
    /// database says of it is not looked at.
    pub(crate) fn claim_here(&mut self, name: &str) {
        self.contested.remove(bare(name));
        let (of, rest) = std::mem::take(&mut self.supplied)
            .into_iter()
            .partition(|claim| bare(&claim.name) == bare(name));
        self.supplied = rest;
        let of: Vec<Claim> = of;
        of.iter().for_each(|claim| self.leave(claim));
    }

    /// Hold no claim stored as the entity `entity`.
    pub(crate) fn unclaim(&mut self, entity: &str) {
        let of: Vec<Claim> = self
            .claims
            .values()
            .flat_map(|claims| claims.iter())
            .filter(|claim| claim.refers() == entity)
            .cloned()
            .collect();
        of.iter().for_each(|claim| self.leave(claim));
    }

    /// Hold no claim stored as `entity` of a name one of `trees` claims: the
    /// document uninstalls it, and its own claim takes the place.
    pub(crate) fn unclaim_for(&mut self, entity: &dialog_corpus::Entity, trees: &[Syntax]) {
        if !crate::claimed::is_claim(entity) {
            return;
        }
        let entity = entity.to_string();
        let claimed: Vec<Claim> = (trees.iter())
            .filter(|tree| tree.applies() == Some("concept"))
            .filter_map(|tree| Some(Claim::marked(tree).ok()?.0))
            .collect();
        let of: Vec<Claim> = (self.claims.values().flat_map(|claims| claims.iter()))
            .filter(|held| held.refers() == entity)
            .filter(|held| {
                claimed
                    .iter()
                    .any(|claim| bare(&claim.name) == bare(&held.name))
            })
            .cloned()
            .collect();
        of.iter().for_each(|claim| self.leave(claim));
    }

    /// Whether `claim` is held, as it is or declared again.
    pub(crate) fn holds(&self, claim: &Claim) -> bool {
        let known = self.claims.get(&claim.name);
        known.is_some_and(|known| known.iter().any(|known| known.is_again(claim)))
    }

    fn leave(&mut self, supplied: &Claim) {
        if let Some(claims) = self.claims.get_mut(&supplied.name) {
            Arc::make_mut(claims).retain(|claim| claim != supplied);
            if claims.is_empty() {
                self.claims.remove(&supplied.name);
            }
        }
        self.rechannel_name(&supplied.name);
    }

    fn open(&self, name: &str) -> bool {
        !self.contested.is_empty() && self.contested.contains_key(bare(name))
    }

    /// The refusal of a use of `name` where the claims of it leave it open
    /// ([`supply`](Self::supply)).
    pub(crate) fn contested(&self, name: &str) -> Option<Error> {
        let lines = self.contested.get(bare(name))?;
        Some(Error::Contested(format!(":{name}"), lines.clone()))
    }

    /// Every claim held, by name.
    pub(crate) fn every(&self) -> impl Iterator<Item = &Claim> {
        self.claims.values().flat_map(|claims| claims.iter())
    }

    /// The claims of the short name `name`, every signature: none where
    /// they leave it open ([`contested`](Self::contested)).
    pub fn claims(&self, name: &str) -> &[Claim] {
        if self.open(name) {
            return &[];
        }
        self.claims
            .get(name)
            .or_else(|| self.channels.get(name))
            .map(|claims| claims.as_slice())
            .unwrap_or_else(|| approval(name))
    }

    /// The [claims](Self::claims) of `name`, but for each that says a subject
    /// always has a value where another of the same relation and type says that
    /// it may have none. The two are one concept, and a read by the first would
    /// leave out who has none and not say so.
    ///
    /// Each stays among those held, since either may be taken back, and a
    /// document already on the branch may have been read by the first alone
    /// ([`hide`](Self::hide)).
    pub(crate) fn settled(&self, name: &str) -> Vec<&Claim> {
        let claims = self.claims(name);
        let optional: Vec<&Claim> = match claims.len() {
            0 | 1 => Vec::new(),
            _ => claims.iter().filter(|claim| claim.optional()).collect(),
        };
        let yields = |claim: &Claim| {
            let mut optional = optional.iter();
            !claim.concept
                && !claim.optional()
                && optional.any(|of| of.the == claim.the && alike(&of.value, &claim.value))
        };
        claims.iter().filter(|claim| !yields(claim)).collect()
    }

    /// The refusal of a use of `name`, which no claim declares: one
    /// naming the declared name it differs from by a trailing `!` or `*`,
    /// `:todo/toggle` where `:todo/toggle!` is declared
    /// ([`Error::Misnamed`]), or else [`Error::Undeclared`]. One several
    /// claims leave open is [`Error::Contested`].
    pub fn undeclared(&self, name: &str) -> Error {
        if let Some(error) = self.contested(name) {
            return error;
        }
        let bare = name.trim_end_matches(['!', '*']);
        // A `!` name is near the `!` names first, a starred claim's
        // written `*!` (R46): `:todo/tag!*` for `:todo/tag*!`.
        let near = match name.contains('!') {
            true => [
                format!("{bare}*!"),
                format!("{bare}!"),
                format!("{bare}!*"),
                bare.to_string(),
                format!("{bare}*"),
            ],
            false => [
                bare.to_string(),
                format!("{bare}!"),
                format!("{bare}*"),
                format!("{bare}!*"),
                format!("{bare}*!"),
            ],
        };
        match near
            .iter()
            .find(|near| near.as_str() != name && !self.claims(near).is_empty())
        {
            Some(near)
                if near.trim_end_matches('*') == name
                    && self
                        .claims(near)
                        .iter()
                        .any(|claim| claim.value.positional()) =>
            {
                Error::UnstarredPosition(format!(":{name}"), format!(":{near}"))
            }
            Some(near) => Error::Misnamed(format!(":{name}"), format!(":{near}")),
            None if matches!(name, "in" | "deduced") => Error::Modified(format!(":{name}")),
            None => Error::Undeclared(format!(":{name}")),
        }
    }

    /// The claim of `name` that a use of `value` fits, as
    /// [`fitting`](Self::fitting) finds it, where one does. It says nothing
    /// of why none does, which names every claim of `name`: many documents
    /// may each claim one.
    pub(crate) fn fits(&self, name: &str, value: &Syntax) -> Option<&Claim> {
        let claims = self.claims(name).iter();
        let mut fits: Vec<&Claim> = claims
            .filter(|claim| claim.value.misfit(value).is_none())
            .collect();
        // What a view brings is what the name means where no claim that is
        // written holds the value.
        if fits.iter().any(|claim| claim.is_written()) {
            fits.retain(|claim| claim.is_written());
        }
        if let [one] = fits.as_slice() {
            return Some(one);
        }
        // Between claims of which a database gave one, a type chooses none
        // ([`Error::Contested`]).
        if fits.iter().any(|claim| self.supplied.contains(claim)) {
            return None;
        }
        // A type written is the claim's of exactly that type: `(text ?x)`
        // is held by a claim of `any` too.
        let mut named = fits
            .into_iter()
            .filter(|claim| claim.value.named(value) == Some(true));
        named.next().filter(|_| named.next().is_none())
    }

    /// The claim of `name` a use `(subject :name value)` fits, by
    /// `value`.
    ///
    /// A name of one claim that the use does not fit is refused saying
    /// why; one of several, by naming them all. A use that fits more
    /// than one is the one's whose types it writes, `(text ?x)`
    /// ([`Type::named`]), and is refused where it writes none, naming those
    /// it fits. The refusal says which
    /// part it is about: `Some(2)` the value, `None` the relation.
    ///
    /// That choice by type is between claims the author wrote. Where one of
    /// those the use fits came from the database ([`supply`](Self::supply)),
    /// none is chosen: a peer may have written it since, and what the
    /// document reads and writes would change with nothing said. It is
    /// [`Error::Contested`], unless a type tells the claims apart and only
    /// has to be written.
    ///
    /// A retraction may be of any claim of the name, whatever types it, by
    /// the next rule. So it is contested wherever one of several came from
    /// the database.
    ///
    /// A retraction, `retracts`, of a value the one claim of `name` does
    /// not type is that claim's: what is stored is taken back whatever the
    /// claim says of it now, since it may be what was written before the
    /// claim said otherwise, or what a peer wrote (data never breaks a
    /// working system).
    pub fn fitting(
        &self,
        name: &str,
        subject: &Syntax,
        value: &Syntax,
        retracts: bool,
    ) -> Result<&Claim, (Option<usize>, Error)> {
        let claims = self.claims(name);
        let several = claims.len() > 1;
        let kind = claims
            .first()
            .filter(|_| !several)
            .map(|claim| &claim.value);
        if let Some(error) = unquoted(kind, value) {
            return Err((Some(2), error));
        }
        // What is retracted is a written claim's before a view's, whichever holds
        // the value, which `fits` does not tell.
        if !(retracts && several)
            && let Some(claim) = self.fits(name, value)
        {
            return Ok(claim);
        }
        let claims = self.settled(name);
        if claims.is_empty() {
            return Err((None, self.undeclared(name)));
        }
        // As [`fits`](Self::fits) has it of what a view brings.
        let claims = match claims
            .iter()
            .filter(|claim| claim.is_written())
            .any(|claim| retracts || claim.value.misfit(value).is_none())
        {
            true => (claims.into_iter())
                .filter(|claim| claim.is_written())
                .collect(),
            false => claims,
        };
        let written = format!("({subject} :{name} {value})");
        let misfit = |claim: &Claim| claim.value.misfit(value);
        // Claims are held in the order they were told, which is no part of
        // what is said of them: they are listed sorted.
        let listed = |claims: &[&Claim], say: &dyn Fn(&Claim) -> String| {
            let mut listed: Vec<String> = claims.iter().map(|claim| say(claim)).collect();
            listed.sort();
            listed
        };
        if retracts && claims.len() > 1 && claims.iter().any(|claim| self.supplied.contains(claim))
        {
            return Err((
                None,
                Error::Contested(format!(":{name}"), listed(&claims, &Claim::line)),
            ));
        }
        let fits: Vec<&Claim> = claims
            .iter()
            .copied()
            .filter(|claim| misfit(claim).is_none())
            .collect();
        match (fits.as_slice(), claims.as_slice()) {
            ([], [only]) if retracts => Ok(only),
            ([only], _) => Ok(only),
            ([], [only]) => {
                let why = misfit(only).unwrap_or_default();
                Err((Some(2), Error::Refused(format!("{written} {why}"))))
            }
            ([], several) => Err((
                None,
                Error::Unfitting(written, listed(several, &Claim::signature)),
            )),
            (several, _)
                if several.iter().any(|claim| self.supplied.contains(claim))
                    && !told_apart(several, value) =>
            {
                Err((
                    None,
                    Error::Contested(format!(":{name}"), listed(several, &Claim::line)),
                ))
            }
            (several, _) => {
                let named: Vec<&Claim> = several
                    .iter()
                    .copied()
                    .filter(|claim| claim.value.named(value) == Some(true))
                    .collect();
                let meant = match named.as_slice() {
                    [] => several,
                    named => named,
                };
                // No type tells them apart where they are of one, as
                // documents checked apart leave them, or where the value
                // holds no variable to type: a constant is held by each
                // (#1187). So each is said with what it is claimed for.
                let mut variables = Vec::new();
                value.variables(&mut variables);
                let apart =
                    "declare the attribute meant under a name of its own, and use that name";
                if variables.is_empty() || meant.iter().all(|claim| claim.same_signature(meant[0]))
                {
                    return Err((
                        None,
                        Error::Several(
                            written,
                            listed(meant, &|claim| claim.spelled().to_string()),
                            apart.into(),
                        ),
                    ));
                }
                Err((
                    None,
                    Error::Several(
                        written,
                        listed(several, &Claim::signature),
                        format!(
                            "type a variable of its value as the one meant is typed, `(text ?x)`, or {apart}"
                        ),
                    ),
                ))
            }
        }
    }

    /// A claim an expansion declares beside its rules for a relation of
    /// its own, read as it is written. It names its relation in full, which a
    /// claim a document declares may not ([`Claim::read`]): it is what a rule
    /// about syntax gives, so it is read here and not refused.
    pub fn own(claim: &Syntax) -> Result<Claim, Refusal> {
        Claim::declared(claim).map(|(claim, _)| claim)
    }

    /// Whether a claim of `name` has `value` for its value, of any
    /// entity: the claim a concept with no `:the` of its own derives
    /// into.
    /// A member the claim types `any` holds what the body types it as,
    /// whatever that is: a count a fold binds, `natural`, where no other
    /// premise binds its subject, as much as the value a group's fold
    /// gives, typed `any`.
    pub fn has_concept(&self, name: &str, value: &Type, concluded: &Syntax) -> bool {
        self.concept_claim(name, value, concluded).is_some()
    }

    /// The claim of `name` a concept whose record is `value` derives into,
    /// as [`has_concept`](Self::has_concept) finds it: the first declared
    /// claim whose value fits, or else the only one that does with a value
    /// the body leaves generic taken as the claim's, as a `deduce` takes it,
    /// a member that is always there one that may be missing, a listing one
    /// of more cases, any other type one that holds every value of it, as
    /// `integer` holds a natural, and a number written out in `concluded`, the
    /// value of the concept's head, of whichever number type of the claim
    /// holds it.
    pub(crate) fn concept_claim(
        &self,
        name: &str,
        value: &Type,
        concluded: &Syntax,
    ) -> Option<&Claim> {
        fn fits(declared: &Type, typed: &Type, loose: bool) -> bool {
            match (declared, typed) {
                (Type::Any, _) => true,
                (_, Type::Any) => loose,
                (Type::Record(declared), Type::Record(typed)) => {
                    declared.len() == typed.len()
                        && declared
                            .iter()
                            .zip(typed)
                            .all(|((name, field), (known, by))| {
                                name == known
                                    && (field.optional == by.optional || (loose && field.optional))
                                    && fits(&field.kind, &by.kind, loose)
                            })
                }
                // Two listings of the same cases are one type.
                (Type::Enum(cases), Type::Enum(others)) => {
                    let cases: BTreeSet<_> = cases.iter().collect();
                    let others: BTreeSet<_> = others.iter().collect();
                    cases == others || (loose && others.is_subset(&cases))
                }
                (declared, typed) => {
                    declared == typed
                        || (loose
                            && resolve::fit(declared, &Bound::Typed(typed.clone())) == Fit::Held)
                }
            }
        }
        let declared = self.declared(name);
        if let Some(claim) = declared
            .iter()
            .find(|claim| fits(&claim.value, value, false))
        {
            return Some(claim);
        }
        let mut fitting = declared.iter().filter(|claim| {
            fits(
                &claim.value,
                &numbered(&claim.value, value, concluded),
                true,
            )
        });
        fitting.next().filter(|_| fitting.next().is_none())
    }
}

/// `typed`, the type of what a concept concludes, `concluded`, with each
/// number written out in it of the type `declared` says where that holds it:
/// how a number is spelled types nothing, so `1` and `1.0` are each an
/// `integer` and a `float`.
fn numbered(declared: &Type, typed: &Type, concluded: &Syntax) -> Type {
    match (declared, typed, concluded) {
        (Type::Word(word), _, Syntax::Constant(constant))
            if as_number(word, constant).is_some() =>
        {
            declared.clone()
        }
        (Type::Record(declared), Type::Record(typed), Syntax::Map(entries)) => {
            let told = |name: &str| {
                let (_, field) = declared.iter().find(|(known, _)| known == name)?;
                let (_, value) = entries.iter().find(|(key, _)| member(key) == Some(name))?;
                Some((&field.kind, value))
            };
            let members = typed.iter().map(|(name, field)| {
                let kind = match told(name) {
                    Some((declared, value)) => numbered(declared, &field.kind, value),
                    None => field.kind.clone(),
                };
                let optional = field.optional;
                (name.clone(), Field { kind, optional })
            });
            Type::Record(members.collect())
        }
        _ => typed.clone(),
    }
}

/// What the entity of a send, a fact of any claim written with no
/// subject, a command's among them, is derived from, and by
/// what: the record of its attribute, `:relation`, and its whole value,
/// `:payload`, given to `entity-from` (the same derivation a rule asks
/// for by `({:todo ?task} entity-from ?todo)`).
/// The payload is one value, nested, so no name a payload's member may
/// have is taken by the derivation, and a record is the same value
/// whatever order its members are written in, and whether it is written
/// member by member or bound whole.
///
/// ```clj
/// (:todo/create {:list list:home :title "Buy milk" :position "a"})
/// ; its entity, ?invocation[0]:
/// ({:relation :app.todo/create
///   :payload  {:list list:home :title "Buy milk" :position "a"}}
///   entity-from ?invocation)
/// ```
///
/// A member that may be missing, `(option ?due)`, is left out of the
/// payload where it has no value, as a record built in a rule leaves out
/// an absent optional member: the send of a todo with no due date is
/// the send written without one.
///
/// Written, a send names its relation by its short name, `{:relation
/// :todo/create …}` (a fact given its entity is written so, and so
/// may a rule that binds the invocation itself); resolving gives the
/// attribute here. This is the one place the derivation is built: a
/// fact given its entity ([`super::subject`]), and a handler sent from
/// markup ([`super::handler::send`]), both build it here. Nothing is checked
/// when one is delivered; a check, when there is one, will assert more
/// facts on the same entity, a refusal among them.
pub fn invocation(the: &str, value: &Syntax, entity: &Syntax) -> super::primitive::Premise {
    super::primitive::Premise::Formula {
        input: Syntax::Map(vec![
            (Syntax::Reference("relation".into()), super::keyword(the)),
            (Syntax::Reference("payload".into()), value.clone()),
        ]),
        name: "entity-from".into(),
        output: entity.clone(),
    }
}

/// Each attribute a concept derives into, with the relation it is named
/// by and the relations its definitions read ([`Relations::derive`]).
pub(crate) type DerivedMap = BTreeMap<String, Derived>;

/// A part of [`Relations`] its equality leaves out: what the declaration's
/// fixpoint compares, pass to pass, is the claims, and what is derived is
/// found from the claims a pass starts with, so once they hold still it
/// holds still too ([`Relations::begin_pass`]).
#[derive(Clone, Debug, Default)]
pub(crate) struct Uncompared<T>(pub(crate) T);

impl<T> PartialEq for Uncompared<T> {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl<T> std::ops::Deref for Uncompared<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for Uncompared<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// Whether an entry of a record is `... _`, which lets the others be.
pub(crate) fn is_open(key: &Syntax, value: &Syntax) -> bool {
    matches!((key, value), (Syntax::Reference(key), Syntax::Blank) if key == crate::pattern::REST)
}

/// Whether a claim of the type `kind` says what the type word `word` says.
pub(crate) fn says(kind: &Type, word: &str) -> bool {
    kind.word() == Some(word)
        || match kind {
            Type::Any => word == "any",
            Type::Keyword | Type::Enum(_) => word == "keyword",
            _ => false,
        }
}

/// `is` with each type its claim, of the type `kind`, says already left out:
/// `(text ?n)` of a `text` is `?n`.
pub(crate) fn untyped(is: &Syntax, kind: &Type) -> Syntax {
    if let Some(inner) = option(is) {
        return apply("option", vec![untyped(inner, kind)]);
    }
    if let Some((cases, inner)) = listing(is) {
        let claimed = |case: &&str| matches!(kind, Type::Enum(known) if known.iter().any(|known| known == case));
        return match kind {
            Type::Enum(known) if known.len() == cases.len() && cases.iter().all(claimed) => {
                inner.clone()
            }
            _ => is.clone(),
        };
    }
    if let Some((word, inner)) = written_type(is).or_else(|| typed_number(is))
        && says(kind, word)
    {
        return inner.clone();
    }
    match (is, kind) {
        (Syntax::Map(entries), Type::Keyed { value: kind, .. }) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), untyped(value, kind)))
                .collect(),
        ),
        (Syntax::Map(entries), Type::Record(fields)) if !crate::select::is_set(is) => Syntax::Map(
            entries
                .iter()
                // A record in a fact is open, said or not.
                .filter(|(key, value)| !is_open(key, value))
                .map(|(key, value)| {
                    let field =
                        member(key).and_then(|name| fields.iter().find(|(field, _)| field == name));
                    let value = match field {
                        Some((_, Field { kind, .. })) => untyped(value, kind),
                        None => value.clone(),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        _ => is.clone(),
    }
}
