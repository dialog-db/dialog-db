//! Claims: what a short name refers to. A `claim` declares a stored
//! relation: its short name, the subject it is of, its value's type,
//! the attribute its facts are kept under (`:the`), its cardinality and
//! its layer.
//!
//! ```clj
//! (claim (entity :grocery/done boolean)
//!   {:the :demo.grocery/done :cardinality :one})
//! ```
//!
//! A claim is identified by its name and its signature, the subject and
//! the value's type, not by its name alone (the maintainer,
//! 2026-12-06): two claims of one name and different types are both
//! kept, and a use resolves to the one its terms fit ([`Relations::fitting`]).
//! A claim declared again with the same signature replaces the one
//! before it.
//!
//! What a `concept` declares is said in one place, [`Relations::concept`].

use std::collections::BTreeMap;

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::{Refusal, is_type_word, member, option, typed};

/// The type of a relation's value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Type {
    /// Any value: `any`.
    Any,
    /// A type word: `text`, `boolean`, `entity`, `natural`, …
    Word(String),
    /// A keyword, `:todo`, which is the entity it names.
    Keyword,
    /// One of the keywords listed, `[:todo :done]`.
    Enum(Vec<String>),
    /// A record of members, kept whole as one value: `{:title text :due
    /// (option text)}`.
    Record(Vec<(String, Field)>),
    /// A keyed collection, an entry a key: `{text entity}`. The key is
    /// `text` or `keyword`.
    Keyed {
        /// The key's type word.
        key: String,
        /// The type of an entry's value.
        value: Box<Type>,
    },
}

/// A member of a record type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    /// Its type.
    pub kind: Type,
    /// Whether it is typed `(option …)`: a write may leave it out.
    pub optional: bool,
}

impl Type {
    /// The type as a claim writes it.
    pub fn form(&self) -> Syntax {
        match self {
            Type::Any => Syntax::Reference("any".into()),
            Type::Word(word) => Syntax::Reference(word.clone()),
            Type::Keyword => Syntax::Reference("keyword".into()),
            Type::Enum(cases) => {
                Syntax::Tuple(cases.iter().map(|case| super::keyword(case)).collect())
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
                if word != "text" && word != "keyword" {
                    return Err(Error::Unsupported(format!(
                        "the keyed collection {written}: a key is `text` or `keyword`"
                    )));
                }
                let value = Type::read(value).map_err(|_| {
                    Error::Unsupported(format!(
                        "the keyed collection {written}: an entry's value is typed `text`, \
                         `entity`, `boolean`, a number, `keyword`, `any` or an enum"
                    ))
                })?;
                if matches!(value, Type::Record(_) | Type::Keyed { .. }) {
                    return Err(Error::Unsupported(format!(
                        "the keyed collection {written}: an entry's value is typed `text`, \
                         `entity`, `boolean`, a number, `keyword`, `any` or an enum"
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
                             `text`, `entity`, `boolean`, a number, `keyword`, `any` or an enum, \
                             `[:todo :done]`",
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
                "{written}: `(option …)` types a member of a record; a relation of a value that \
                 may be missing is read with `(option ?x)`"
            ))),
            Syntax::Reference(word) if word == "any" => Ok(Type::Any),
            Syntax::Reference(word) if word == "keyword" => Ok(Type::Keyword),
            Syntax::Reference(word) if crate::primitive::TYPES.contains(&word.as_str()) => {
                Ok(Type::Word(word.clone()))
            }
            Syntax::Tuple(cases)
                if !cases.is_empty() && cases.iter().all(|case| case.as_label().is_some()) =>
            {
                Ok(Type::Enum(
                    cases
                        .iter()
                        .filter_map(|case| case.as_label().map(str::to_string))
                        .collect(),
                ))
            }
            other => Err(Error::Refused(format!(
                "{other} is no type: a value is typed `text`, `entity`, `boolean`, `natural`, \
                 `integer`, `float`, `keyword`, `any`, an enum `[:todo :done]`, a record \
                 `{{:title text}}` or a keyed collection `{{text entity}}`"
            ))),
        }
    }

    /// Why `value`, a term or a record written where a value of this
    /// type stands, does not fit it; `None` where it does. A variable
    /// or `_` fits anything, `(option …)` what it holds, and a typed
    /// variable one of its type; a constant fits by its own type, all
    /// numbers in one band.
    pub fn misfit(&self, value: &Syntax) -> Option<String> {
        if let Some(inner) = option(value) {
            return self.misfit(inner);
        }
        if let Some((word, _)) = typed(value) {
            return match self.word() {
                None if matches!(self, Type::Any) => None,
                Some(own) if own == word || (number(own) && number(word)) => None,
                _ => Some(format!(
                    "{value} is typed {word}, and the value is {}",
                    self.form()
                )),
            };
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
                            "the member :{}, and the record has {}",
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
            (_, Syntax::Map(_)) => Some(format!("{value} where {} stands", self.form())),
            (kind, Syntax::Constant(constant)) => {
                let fits = match (kind, constant) {
                    (Type::Word(word), Value::String(_)) => word == "text",
                    (Type::Word(word), Value::Boolean(_)) => word == "boolean",
                    (Type::Word(word), Value::Entity(_)) => word == "entity",
                    (
                        Type::Word(word),
                        Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_),
                    ) => number(word),
                    (Type::Keyword, Value::Entity(_)) => true,
                    (Type::Enum(cases), Value::Entity(_)) => value
                        .as_label()
                        .is_some_and(|case| cases.iter().any(|c| c == case)),
                    (Type::Word(word), Value::Symbol(_)) => word == "symbol",
                    (Type::Word(word), Value::Bytes(_)) => word == "bytes",
                    _ => false,
                };
                (!fits).then(|| format!("{value} is no {}", kind.form()))
            }
            _ => None,
        }
    }
}

/// Whether `word` is a number type, sized or not.
fn number(word: &str) -> bool {
    matches!(
        crate::primitive::sized(word).0,
        "natural" | "integer" | "float"
    )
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

/// How many claims a cell holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cardinality {
    /// The newest replaces the one before.
    One,
    /// Claims accumulate.
    Many,
}

/// A relation a `claim` declares, or a `concept` declares for itself.
#[derive(Clone, Debug, PartialEq)]
pub struct Claim {
    /// Its short name, `grocery/done`.
    pub name: String,
    /// The subject it is of: `None` for any entity, the type word
    /// `entity`; the entity where the claim names one, `:invoke!`.
    pub subject: Option<Syntax>,
    /// The type of its value.
    pub value: Type,
    /// The attribute its facts are kept under: `demo.grocery/done`.
    pub the: String,
    /// One or many.
    pub cardinality: Cardinality,
    /// The layer its facts are kept in, `control`, where it says one.
    pub layer: Option<String>,
    /// The form that declared it, for what a refusal says, and what its
    /// reference is taken of.
    pub form: Syntax,
    /// Whether a `concept` declared it.
    pub concept: bool,
}

impl Claim {
    /// What it is called where a use names it: `claim:` or `concept:`
    /// and the reference of the form that declared it.
    pub fn refers(&self) -> String {
        let kind = match self.concept {
            true => "concept",
            false => "claim",
        };
        match self.form.reference() {
            Ok(reference) => {
                use base58::ToBase58;
                format!("{kind}:{}", reference.as_bytes().to_base58())
            }
            Err(_) => format!("{kind}:{}", self.name),
        }
    }

    /// Its signature, as a refusal names it: `(entity :grocery/done
    /// boolean)`.
    pub fn signature(&self) -> String {
        format!(
            "({} :{} {})",
            self.subject
                .as_ref()
                .map_or_else(|| "entity".to_string(), ToString::to_string),
            self.name,
            self.value.form()
        )
    }

    /// Whether `other` has this one's signature: subject and value type.
    pub fn same_signature(&self, other: &Claim) -> bool {
        self.subject == other.subject && self.value == other.value
    }

    /// The selector its facts are read and written through.
    pub fn selector(&self) -> super::primitive::Selector {
        match self.cardinality {
            Cardinality::One => super::primitive::Selector::One,
            Cardinality::Many => super::primitive::Selector::Many,
        }
    }

    /// Read a `(claim …)`.
    pub fn read(tree: &Syntax) -> Result<Claim, Refusal> {
        let refused = |path: Path, message: String| (path, Error::Refused(message));
        let shape = || {
            format!(
                "{tree} is no claim: a claim is `(claim (entity :name type) {{:the :domain/name \
                 :cardinality :one}})`"
            )
        };
        let operand = tree
            .operand()
            .ok_or_else(|| refused(Path::new(), shape()))?;
        if !operand.terms.is_empty() {
            return Err(refused(Path::new(), shape()));
        }
        // A `:description` read from the comment above is about the
        // claim, and no part of what it declares.
        let mut items: Vec<(usize, &Syntax)> = Vec::new();
        let mut at = 0;
        while at < operand.items.len() {
            if at > 0 && operand.items[at].as_label() == Some("description") {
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
        let Syntax::Application(subject, parts) = relation else {
            return Err(refused(vec![Segment::Item(0)], shape()));
        };
        let [name, value] = parts.items.as_slice() else {
            return Err(refused(vec![Segment::Item(0)], shape()));
        };
        let subject = match &**subject {
            Syntax::Reference(word) if word == "entity" => None,
            constant @ Syntax::Constant(Value::Entity(_)) => Some(constant.clone()),
            other => {
                return Err(refused(
                    vec![Segment::Item(0), Segment::Operator],
                    format!(
                        "{tree} is of {other}: a claim's subject is the type `entity`, or a \
                         named entity, `:invoke!`"
                    ),
                ));
            }
        };
        let name = name.as_label().ok_or_else(|| {
            refused(
                vec![Segment::Item(0), Segment::Item(0)],
                format!(
                    "{tree} names the relation {name}: a relation is named by a keyword, \
                     `:todo/title`"
                ),
            )
        })?;
        let value =
            Type::read(value).map_err(|error| (vec![Segment::Item(0), Segment::Item(1)], error))?;
        let Syntax::Map(entries) = map else {
            return Err(refused(vec![Segment::Item(map_at)], shape()));
        };
        let mut the = None;
        let mut cardinality = None;
        let mut layer = None;
        for (at, (key, said)) in entries.iter().enumerate() {
            let path = vec![Segment::Item(map_at), Segment::Value(at)];
            match member(key) {
                Some("the") => {
                    let attribute = said
                        .as_label()
                        .filter(|attribute| attribute_shape(attribute));
                    let Some(attribute) = attribute else {
                        return Err(refused(
                            path,
                            format!(
                                "{tree} keeps its facts under {said}: `:the` is an attribute, a \
                                 dotted domain and a name, `:demo.grocery/done`"
                            ),
                        ));
                    };
                    the = Some(attribute.to_string());
                }
                Some("cardinality") => match said.as_label() {
                    Some("one") => cardinality = Some(Cardinality::One),
                    Some("many") => cardinality = Some(Cardinality::Many),
                    _ => {
                        return Err(refused(
                            path,
                            format!("{tree} gives `:cardinality` {said}: it is `:one` or `:many`"),
                        ));
                    }
                },
                Some("in") => match said.as_label() {
                    Some(word) => layer = Some(word.to_string()),
                    None => {
                        return Err(refused(
                            path,
                            format!("{tree} gives `:in` {said}: a layer is a keyword, `:control`"),
                        ));
                    }
                },
                _ => {
                    return Err(refused(
                        vec![Segment::Item(map_at), Segment::Key(at)],
                        format!(
                            "{tree} says {key}: a claim says `:the`, `:cardinality` and, for a \
                             layer, `:in`"
                        ),
                    ));
                }
            }
        }
        let the = the.ok_or_else(|| {
            refused(
                vec![Segment::Item(map_at)],
                format!("{tree} says no `:the`: the attribute its facts are kept under"),
            )
        })?;
        let cardinality = cardinality.ok_or_else(|| {
            refused(
                vec![Segment::Item(map_at)],
                format!("{tree} says no `:cardinality`: `:one` or `:many`"),
            )
        })?;
        Ok(Claim {
            name: name.to_string(),
            subject,
            value,
            the,
            cardinality,
            layer,
            form: tree.clone(),
            concept: false,
        })
    }
}

/// A query in the agreed spelling: a relation computed when asked, and
/// never written. Not a form of the design; kept so a use of one is
/// told from a use of a claim.
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    /// Whether its value is a record of fields.
    pub record: bool,
}

/// The relations declared so far: what a short name may refer to.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Relations {
    claims: BTreeMap<String, Vec<Claim>>,
    queries: BTreeMap<String, Query>,
}

impl Relations {
    /// No relation declared.
    pub fn new() -> Self {
        Relations::default()
    }

    /// Declare `claim`: kept beside the claims of its name with another
    /// signature, in place of the one with its own.
    pub fn declare(&mut self, claim: Claim) {
        let claims = self.claims.entry(claim.name.clone()).or_default();
        match claims.iter_mut().find(|known| known.same_signature(&claim)) {
            Some(known) => *known = claim,
            None => claims.push(claim),
        }
    }

    /// Declare the query `name`.
    pub fn declare_query(&mut self, name: &str, record: bool) {
        self.queries.insert(name.to_string(), Query { record });
    }

    /// The claims of the short name `name`, every signature.
    pub fn claims(&self, name: &str) -> &[Claim] {
        self.claims.get(name).map(Vec::as_slice).unwrap_or_default()
    }

    /// The query of the short name `name`.
    pub fn query(&self, name: &str) -> Option<&Query> {
        self.queries.get(name)
    }

    /// Every claim on the named subject `subject`, `:invoke!`.
    pub fn on(&self, subject: &Syntax) -> Vec<&Claim> {
        self.claims
            .values()
            .flatten()
            .filter(|claim| claim.subject.as_ref() == Some(subject))
            .collect()
    }

    /// The claim of `name` a use with `subject` and `value` fits. A
    /// name of one claim that the use does not fit is refused saying
    /// why; one of several, by naming them all. A use that fits more
    /// than one is refused, naming those it fits.
    pub fn fitting(
        &self,
        name: &str,
        subject: &Syntax,
        value: &Syntax,
    ) -> Result<&Claim, (Option<usize>, Error)> {
        let claims = self.claims(name);
        if claims.is_empty() {
            return Err((None, Error::Undeclared(format!(":{name}"))));
        }
        let misfit = |claim: &Claim| -> Option<(Option<usize>, String)> {
            if let (Some(of), Syntax::Constant(_)) = (&claim.subject, subject)
                && of != subject
            {
                return Some((
                    Some(0),
                    format!(
                        "is of {subject}, and {} says `:{name}` is of {of}",
                        claim.form
                    ),
                ));
            }
            claim.value.misfit(value).map(|why| (Some(2), why))
        };
        let fits: Vec<&Claim> = claims
            .iter()
            .filter(|claim| misfit(claim).is_none())
            .collect();
        match (fits.as_slice(), claims) {
            ([one], _) => Ok(one),
            ([], [only]) => {
                let (at, why) = misfit(only).unwrap_or_default();
                Err((
                    at,
                    Error::Refused(format!("({subject} :{name} {value}) {why}")),
                ))
            }
            ([], several) => Err((
                None,
                Error::Unfitting(
                    format!("({subject} :{name} {value})"),
                    several.iter().map(Claim::signature).collect(),
                ),
            )),
            (several, _) => Err((
                None,
                Error::Several(
                    format!("({subject} :{name} {value})"),
                    several.iter().map(|claim| claim.signature()).collect(),
                    "type its value, `(text ?x)`, or write a constant of one type".into(),
                ),
            )),
        }
    }

    /// The claim a `concept` stands on, the one proposal of what a
    /// concept declares (kept here, and nowhere else, so that it is one
    /// place to change; the claim's form is what the concept expands to,
    /// [`super::expand`]):
    ///
    /// - `:the` is the relation the head writes in full,
    ///   `:demo.grocery/item`, held to what any claim's is. A head of a
    ///   short name declares no claim: it derives into one declared for
    ///   it ([`Relations::has_concept`]). Where a concept's attribute
    ///   comes from is otherwise not decided.
    /// - The value is the record of the head's members, each typed as
    ///   the body's facts type the variable it holds, `members`, optional
    ///   where the head or the body reads it through `(option …)`.
    /// - Cardinality many: every match is a fact, and two definitions
    ///   are alternatives that add records whole.
    /// - No layer: a deduction's layer is inferred from what it was
    ///   deduced from.
    ///
    /// `claim` is the form the concept expanded to, its members the
    /// variables of the head: it is declared with each typed.
    pub fn concept(claim: &Syntax, members: &[(String, Field)]) -> Result<Claim, Refusal> {
        let mut typed = claim.clone();
        if let Some(Syntax::Application(_, relation)) = typed
            .operand_mut()
            .and_then(|operand| operand.items.first_mut())
            && let Some(value) = relation.items.get_mut(1)
        {
            *value = Type::Record(members.to_vec()).form();
        }
        let mut claim = Claim::read(&typed)?;
        claim.concept = true;
        Ok(claim)
    }

    /// Whether a claim of `name` has `value` for its value, of any
    /// entity: the claim a concept with no `:the` of its own derives
    /// into.
    pub fn has_concept(&self, name: &str, value: &Type) -> bool {
        self.claims(name)
            .iter()
            .any(|claim| claim.subject.is_none() && &claim.value == value)
    }
}
