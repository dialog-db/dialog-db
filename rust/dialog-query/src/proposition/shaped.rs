//! A premise spelled as one where the engine runs it as several.
//!
//! An attribute read whose value is a map or a list of patterns, a read
//! of the entries of a keyed collection by their key, and a formula one
//! of whose cells holds a map or a list of patterns are each one premise
//! as a rule is written and stored:
//!
//! ```json
//! { "assert": { "the": { "symbol:": "todo/item" }, "cardinality": "many" },
//!   "where": { "of": { "?": { "name": "list" } },
//!              "is": { "match": { "map": [
//!                  [{ "text:": "title" }, { "?": { "name": "title" } }]
//!              ], "...": { "?": {} } } } } }
//!
//! { "assert": { "the": { "domain": "todo.list", "keyed": "dictionary" },
//!               "cardinality": "many" },
//!   "where": { "of": { "?": { "name": "list" } },
//!              "is": { "?": { "name": "item" } },
//!              "key": { "?": { "name": "key" } } } }
//!
//! { "assert": "entity/from",
//!   "where": { "of": { "match": { "map": [..] } }, "is": { "?": { "name": "invocation" } } } }
//! ```
//!
//! What runs them is the same machinery a concept premise holding a
//! pattern runs on ([`pattern::lower`](crate::pattern)): where a rule is
//! compiled or a query planned, the premise reads a variable standing for
//! the whole value in the cell, and an equality between that variable and
//! the pattern sits beside it, which builds the value where the pattern's
//! variables are bound and takes it apart where the read binds it. A read
//! by key reads the collection's whole domain into a variable of the
//! attribute, and `dialog/attribute-parts` gives its name half, the key;
//! a constant key reads the one entry it names.
//!
//! A rule keeps the premise as it was written: its identity and its
//! stored body hold the pattern in the cell, and a rule read back shows
//! the premise it was written with. A rule whose every cell holds a term
//! holds no such premise, and runs as it did.

use std::fmt;
use std::sync::Arc;

use serde::de::{self, Deserializer};
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};

use crate::attribute::{Relation, The};
use crate::constraint::{Constraint, Equality};
use crate::corpus::{CorpusRelation, Value};
use crate::error::TypeError;
use crate::formula::attribute::AttributeParts;
use crate::formula::query::FormulaQuery;
use crate::negation::Negation;
use crate::optional::OptionalAttributeQuery;
use crate::parameters::Parameters;
use crate::pattern::{Pattern, Shape};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::body;
use crate::selective::Ranking;
use crate::term::{Term, buffer};
use crate::types::{Any, Typed};
use crate::{AttributeQuery, Cardinality, Entity, Formula};

/// A premise spelled as one where the engine runs it as several. See the
/// [module](self).
#[derive(Debug, Clone, PartialEq)]
pub enum Shaped {
    /// An attribute read whose value is a map or a list of patterns, or
    /// that reads the entries of a keyed collection by their key.
    Read(Read),
    /// A formula one of whose cells holds a map or a list of patterns.
    Formula(Cells),
}

/// What an attribute read relates: one relation, or the entries of a
/// keyed collection.
#[derive(Debug, Clone, PartialEq)]
pub enum Selected {
    /// One relation, a constant or a variable.
    Relation(Term<Relation>),
    /// The entries of a keyed collection, each read under its key.
    Collection(The),
}

/// An attribute read as it is written, its value a pattern and, over a
/// keyed collection, the key of the entry it reads.
#[derive(Debug, Clone, PartialEq)]
pub struct Read {
    /// What the read relates.
    pub the: Selected,
    /// How many claims of a cell it answers.
    pub cardinality: Cardinality,
    /// The selective aggregator electing one claim of a cell, if any.
    pub pick: Option<Ranking>,
    /// Whether the read answers a row with no value.
    pub optional: bool,
    /// The entity.
    pub of: Term<Entity>,
    /// The value: a term, or a map or a list of patterns.
    pub is: Pattern,
    /// The key of the entry, for a read of a keyed collection: a
    /// variable, a text or a blank.
    pub key: Option<Term<Any>>,
    /// The claim's cause.
    pub cause: Term<Vec<u8>>,
    /// The layer read.
    pub layer: Term<Entity>,
    /// Whether the claims read were deduced.
    pub deduced: Term<bool>,
}

/// A formula whose cells hold patterns: the formula with the whole of
/// each pattern in its cell, and the patterns by cell, in cell order.
#[derive(Debug, Clone, PartialEq)]
pub struct Cells {
    formula: FormulaQuery,
    shapes: Vec<(String, Pattern)>,
}

/// The premise binding `key` to the name of `attribute`, an entry of a keyed
/// collection. Refuses a key whose type holds no text. [`Read::check`] asks
/// it of every key it accepts, so [`Read::lower`] can make it.
fn key_of(attribute: &Term<Relation>, key: &Term<Any>) -> Result<Premise, TypeError> {
    let mut terms = Parameters::new();
    terms.insert("of".to_string(), Term::<Any>::from(attribute));
    terms.insert("domain".to_string(), Term::blank());
    terms.insert("name".to_string(), key.clone());
    Ok(AttributeParts::apply(terms)?.into())
}

impl Read {
    /// The read as the engine runs it when nothing in it is shaped: a
    /// relation and a value that is a term.
    fn plain(&self) -> Option<Proposition> {
        let (Selected::Relation(the), Pattern::Term(is), None) = (&self.the, &self.is, &self.key)
        else {
            return None;
        };
        Some(self.run(the.clone(), is.clone()))
    }

    /// The read of `the` binding `is`, under every other term it holds.
    fn run(&self, the: Term<Relation>, is: Term<Any>) -> Proposition {
        if self.optional {
            let query = OptionalAttributeQuery::new(
                the,
                self.of.clone(),
                is,
                self.cause.clone(),
                Some(self.cardinality),
            )
            .with_layer(self.layer.clone())
            .with_deduced(self.deduced.clone());
            Proposition::OptionalAttribute(Box::new(match &self.pick {
                Some(ranking) => query.ranked(ranking.clone()),
                None => query,
            }))
        } else {
            let query = AttributeQuery::new(
                the,
                self.of.clone(),
                is,
                self.cause.clone(),
                Some(self.cardinality),
            )
            .with_layer(self.layer.clone())
            .with_deduced(self.deduced.clone());
            Proposition::Attribute(Box::new(match &self.pick {
                Some(ranking) => query.ranked(ranking.clone()),
                None => query,
            }))
        }
    }

    /// Refuse a read no premise can make: a key over a relation, none
    /// over a collection, a key that is no text, or what an optional
    /// read cannot take apart.
    fn check(&self) -> Result<(), String> {
        match (&self.the, &self.key) {
            (Selected::Relation(_), Some(_)) => {
                return Err("a read of a relation names no key".into());
            }
            (Selected::Collection(the), None) => {
                return Err(format!(
                    "a read of the collection {the} names the key it reads"
                ));
            }
            (Selected::Collection(the), Some(Term::Constant(key))) => {
                let Value::String(key) = key else {
                    return Err(format!(
                        "the key of an entry of {the} is a text, not {key:?}"
                    ));
                };
                the.entry(key).map_err(|error| error.to_string())?;
            }
            (Selected::Collection(The::Relation(the)), Some(_)) => {
                return Err(format!("{the} is a relation, and names no key"));
            }
            (Selected::Collection(the), Some(key @ Term::Variable { name: Some(_), .. })) => {
                key_of(&Term::var("attribute"), key)
                    .map_err(|error| format!("the key of an entry of {the} is a text: {error}"))?;
            }
            _ => {}
        }
        if self.optional {
            if self.is.is_composite() {
                return Err(
                    "an optional read binds its value or nothing, and takes no pattern apart"
                        .into(),
                );
            }
            if matches!(self.key, Some(Term::Variable { .. })) {
                return Err(
                    "an optional read is of one entry, and its key is a text, not a variable"
                        .into(),
                );
            }
        }
        Ok(())
    }

    /// Every term the read holds, by its place: the parameters it is
    /// labelled and renamed by.
    fn parameters(&self) -> Parameters {
        let mut parameters = Parameters::new();
        if let Selected::Relation(the) = &self.the {
            parameters.insert("the".to_string(), Term::<Any>::from(the));
        }
        parameters.insert("of".to_string(), Term::<Any>::from(&self.of));
        parameters.set("is".to_string(), self.is.clone());
        if let Some(key) = &self.key {
            parameters.insert("key".to_string(), key.clone());
        }
        parameters.insert("cause".to_string(), Term::<Any>::from(&self.cause));
        parameters.insert("in".to_string(), Term::from(&self.layer));
        if self.deduced.name().is_some() {
            parameters.insert("deduced".to_string(), Term::<Any>::from(&self.deduced));
        }
        parameters
    }

    /// The read with every term changed by `change`.
    fn map_terms(&self, change: &impl Fn(&Term<Any>) -> Term<Any>) -> Self {
        let entity = |term: &Term<Entity>| {
            change(&Term::<Any>::from(term))
                .narrow::<Entity>()
                .unwrap_or_else(|_| term.clone())
        };
        Read {
            the: match &self.the {
                Selected::Relation(the) => Selected::Relation(
                    change(&Term::<Any>::from(the))
                        .narrow::<Relation>()
                        .unwrap_or_else(|_| the.clone()),
                ),
                collection => collection.clone(),
            },
            of: entity(&self.of),
            is: self.is.map_terms(change),
            key: self.key.as_ref().map(change),
            cause: change(&Term::<Any>::from(&self.cause))
                .narrow::<Vec<u8>>()
                .unwrap_or_else(|_| self.cause.clone()),
            layer: entity(&self.layer),
            deduced: change(&Term::<Any>::from(&self.deduced))
                .narrow::<bool>()
                .unwrap_or_else(|_| self.deduced.clone()),
            ..self.clone()
        }
    }

    /// The one premise the engine runs the read as, where it is one: its
    /// value is a term, and its key a text or blank.
    fn alone(&self) -> Option<Proposition> {
        let Pattern::Term(is) = &self.is else {
            return None;
        };
        let the = match (&self.the, &self.key) {
            (Selected::Relation(the), _) => the.clone(),
            (Selected::Collection(the), Some(Term::Constant(Value::String(key)))) => {
                Term::from(Relation::from(the.entry(key).ok()?))
            }
            (Selected::Collection(the), Some(Term::Variable { name: None, .. })) => {
                Term::<Relation>::blank().with_kind(the.kind()?)
            }
            _ => return None,
        };
        Some(self.run(the, is.clone()))
    }

    /// The premises the engine runs the read as, the whole of a pattern
    /// numbered by `number`.
    fn lower(&self, number: &mut impl FnMut() -> u64, into: &mut Vec<Premise>) {
        let mut parts = None;
        let the = match (&self.the, &self.key) {
            (Selected::Relation(the), _) => the.clone(),
            (Selected::Collection(the), Some(Term::Constant(Value::String(key)))) => {
                match the.entry(key) {
                    Ok(attribute) => Term::from(Relation::from(attribute)),
                    // Refused where the read was made (`check`).
                    Err(_) => Term::blank(),
                }
            }
            (Selected::Collection(the), key) => {
                let variable = Term::<Relation>::var(format!("{the}#{}", number()));
                let variable = match the.kind() {
                    Some(kind) => variable.with_kind(kind),
                    None => variable,
                };
                if let Some(key @ Term::Variable { name: Some(_), .. }) = key {
                    parts = Some(
                        key_of(&variable, key)
                            .expect("a key that is no text is refused where the read is made"),
                    );
                }
                variable
            }
        };
        let (is, shape) = match &self.is {
            Pattern::Term(term) => (term.clone(), None),
            pattern => {
                let shape = Shape::numbered(Arc::new(pattern.clone()), &mut *number);
                (shape.whole.clone(), Some(shape))
            }
        };
        into.push(Premise::Assert(self.run(the, is)));
        if let Some(parts) = parts {
            into.push(parts);
        }
        if let Some(shape) = shape {
            into.push(Premise::from(Constraint::Equality(Equality::between(
                shape.whole,
                shape.pattern.as_ref().clone(),
            ))));
        }
    }
}

impl Cells {
    /// `formula` with `cell` holding `pattern`. A pattern that is a
    /// term or a value is the formula's own.
    pub fn new(
        formula: FormulaQuery,
        shapes: impl IntoIterator<Item = (String, Pattern)>,
    ) -> Result<Self, TypeError> {
        let mut parameters = formula.parameters();
        for (cell, pattern) in shapes {
            if !parameters.contains(&cell) {
                return Err(TypeError::TypeInference {
                    reason: format!("the formula {} has no cell `{cell}`", formula.name()),
                });
            }
            parameters.set(cell, pattern);
        }
        let shapes: Vec<(String, Pattern)> = parameters
            .shapes()
            .map(|(cell, pattern)| (cell.clone(), pattern.clone()))
            .collect();
        let formula = formula.with_parameters(parameters.plain())?;
        Ok(Cells { formula, shapes })
    }

    /// The formula, the whole of each pattern in its cell.
    pub fn formula(&self) -> &FormulaQuery {
        &self.formula
    }

    /// The patterns, by cell, in cell order.
    pub fn shapes(&self) -> &[(String, Pattern)] {
        &self.shapes
    }

    fn parameters(&self) -> Parameters {
        let mut parameters = self.formula.parameters();
        for (cell, pattern) in &self.shapes {
            parameters.set(cell.clone(), pattern.clone());
        }
        parameters
    }

    fn lower(&self, number: &mut impl FnMut() -> u64, into: &mut Vec<Premise>) {
        let mut parameters = self.formula.parameters();
        for (cell, pattern) in &self.shapes {
            let shape = Shape::numbered(Arc::new(pattern.clone()), &mut *number);
            parameters.insert(cell.clone(), shape.whole.clone());
            into.push(Premise::from(Constraint::Equality(Equality::between(
                shape.whole,
                shape.pattern.as_ref().clone(),
            ))));
        }
        let formula = self
            .formula
            .with_parameters(parameters)
            .expect("a formula takes a variable wherever it took the whole of a pattern");
        into.push(Premise::Assert(Proposition::Formula(formula)));
    }
}

impl Shaped {
    /// The proposition a read spells: shaped where it holds a pattern
    /// or reads by key, the engine's own read otherwise. Refuses a read
    /// no premise can make.
    pub fn read(read: Read) -> Result<Proposition, TypeError> {
        if let Some(plain) = read.plain() {
            return Ok(plain);
        }
        read.check()
            .map_err(|reason| TypeError::TypeInference { reason })?;
        Ok(Proposition::Shaped(Box::new(Shaped::Read(read))))
    }

    /// The proposition `formula` with each cell holding its pattern
    /// spells: shaped where one is a map or a list.
    pub fn formula(
        formula: FormulaQuery,
        shapes: impl IntoIterator<Item = (String, Pattern)>,
    ) -> Result<Proposition, TypeError> {
        let cells = Cells::new(formula, shapes)?;
        if cells.shapes.is_empty() {
            return Ok(Proposition::Formula(cells.formula));
        }
        Ok(Proposition::Shaped(Box::new(Shaped::Formula(cells))))
    }

    /// Every term the premise holds, by its place, a pattern as the
    /// shape of its cell.
    pub fn parameters(&self) -> Parameters {
        match self {
            Shaped::Read(read) => read.parameters(),
            Shaped::Formula(cells) => cells.parameters(),
        }
    }

    /// The premise with every term changed by `change`, inside its
    /// patterns too. A formula keeps its terms where `blank` asks.
    pub(crate) fn map_terms(
        &self,
        change: &impl Fn(&Term<Any>) -> Term<Any>,
    ) -> Result<Self, TypeError> {
        Ok(match self {
            Shaped::Read(read) => Shaped::Read(read.map_terms(change)),
            Shaped::Formula(cells) => {
                let parameters = cells.parameters().map_terms(change);
                let shapes: Vec<(String, Pattern)> = parameters
                    .shapes()
                    .map(|(cell, pattern)| (cell.clone(), pattern.clone()))
                    .collect();
                Shaped::Formula(Cells {
                    formula: cells.formula.with_parameters(parameters.plain())?,
                    shapes,
                })
            }
        })
    }

    /// Whether this is a formula, which keeps its variables where a
    /// read's used once are blanked.
    pub(crate) fn is_formula(&self) -> bool {
        matches!(self, Shaped::Formula(_))
    }

    /// The premises the engine runs this one as, appended to `into`.
    pub(crate) fn lower(&self, number: &mut impl FnMut() -> u64, into: &mut Vec<Premise>) {
        match self {
            Shaped::Read(read) => read.lower(number, into),
            Shaped::Formula(cells) => cells.lower(number, into),
        }
    }

    /// The one premise the engine runs this one as, or `None` where it is
    /// several.
    pub(crate) fn alone(&self) -> Option<Proposition> {
        match self {
            Shaped::Read(read) => read.alone(),
            Shaped::Formula(_) => None,
        }
    }

    /// The relation a read reads, or the collection: what a write a
    /// rule waits on is matched against.
    pub(crate) fn reads(&self) -> Option<Reads<'_>> {
        match self {
            Shaped::Read(read) => Some(match (&read.the, &read.key) {
                (Selected::Relation(the), _) => Reads::Relation(the),
                // A read by a text key reads the one entry the key names.
                (Selected::Collection(the), Some(Term::Constant(Value::String(key)))) => {
                    match the.entry(key) {
                        Ok(entry) => Reads::Entry(entry),
                        Err(_) => Reads::Collection(the),
                    }
                }
                (Selected::Collection(the), _) => Reads::Collection(the),
            }),
            Shaped::Formula(_) => None,
        }
    }
}

/// What a shaped read reads.
pub(crate) enum Reads<'a> {
    /// A relation, by its term.
    Relation(&'a Term<Relation>),
    /// The one entry of a keyed collection a text key names.
    Entry(CorpusRelation),
    /// A keyed collection.
    Collection(&'a The),
}

/// Whether `premise` is a shaped premise, which the engine runs as what it
/// lowers to.
pub(crate) fn lowers(premise: &Premise) -> bool {
    matches!(
        premise,
        Premise::Assert(Proposition::Shaped(_)) | Premise::Unless(Negation(Proposition::Shaped(_)))
    )
}

/// The first shaped premise under `unless` that is more than one premise,
/// as a read and its equality are: a negation is of one. A read of a
/// collection's entry at a text key or at any key, whose value is a term, is
/// one ([`Shaped::alone`]).
pub(crate) fn negated(premises: &[Premise]) -> Option<String> {
    premises.iter().find_map(|premise| match premise {
        Premise::Unless(Negation(Proposition::Shaped(shaped))) if shaped.alone().is_none() => {
            Some(shaped.to_string())
        }
        _ => None,
    })
}

impl fmt::Display for Shaped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Shaped::Read(read) => {
                let the = match &read.the {
                    Selected::Relation(the) => the.to_string(),
                    Selected::Collection(the) => the.to_string(),
                };
                write!(f, "{the} {{ of: {}, is: {}", read.of, read.is)?;
                if let Some(key) = &read.key {
                    write!(f, ", key: {key}")?;
                }
                write!(f, " }}")
            }
            Shaped::Formula(cells) => {
                write!(f, "{}(", cells.formula.name())?;
                let parameters = cells.parameters();
                for (at, (cell, term)) in parameters.iter().enumerate() {
                    if at > 0 {
                        write!(f, ", ")?;
                    }
                    match parameters.shape(cell) {
                        Some(pattern) => write!(f, "{cell}: {pattern}")?,
                        None => write!(f, "{cell}: {term}")?,
                    }
                }
                write!(f, ")")
            }
        }
    }
}

/// How a shaped read is spelled: an attribute read's spelling (see
/// [`attribute`](super::attribute)) with a pattern under `is` and, for a
/// keyed collection, the collection under `the` and the key under `key`.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadSpelling {
    assert: ReadHead,
    #[serde(rename = "where")]
    terms: ReadTerms,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadHead {
    the: SelectedSpelling,
    cardinality: Arity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pick: Option<Ranking>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    optional: bool,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Arity {
    One,
    Many,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadTerms {
    of: Term<Entity>,
    is: Pattern,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<Term<Any>>,
    #[serde(default = "Term::blank", skip_serializing_if = "plain_blank")]
    cause: Term<Vec<u8>>,
    #[serde(
        rename = "in",
        default = "Term::blank",
        skip_serializing_if = "Term::is_blank",
        deserialize_with = "super::attribute::in_layer"
    )]
    layer: Term<Entity>,
    #[serde(default = "Term::blank", skip_serializing_if = "plain_blank")]
    deduced: Term<bool>,
}

fn plain_blank<T: Typed>(term: &Term<T>) -> bool
where
    Term<T>: PartialEq,
{
    *term == Term::blank()
}

/// `the` as a shaped read spells it: a collection as a write's attribute
/// spells one, `{"domain": .., "keyed": ..}`, which no term is, and a
/// relation as a term.
struct SelectedSpelling(Selected);

impl Serialize for SelectedSpelling {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.0 {
            Selected::Relation(the) => the.serialize(serializer),
            Selected::Collection(the) => the.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for SelectedSpelling {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw: serde_json::Value = buffer(deserializer)?;
        if raw.get("domain").is_some() {
            return match serde_json::from_value::<The>(raw) {
                Ok(the @ The::Collection { .. }) => Ok(SelectedSpelling(Selected::Collection(the))),
                Ok(The::Relation(the)) => Err(de::Error::custom(format!(
                    "{the} is a relation, and a collection is read by its domain"
                ))),
                Err(error) => Err(de::Error::custom(error)),
            };
        }
        body::from_value::<Term<Relation>>(raw)
            .map(|the| SelectedSpelling(Selected::Relation(the)))
            .map_err(de::Error::custom)
    }
}

impl Read {
    fn spelling(&self) -> ReadSpelling {
        ReadSpelling {
            assert: ReadHead {
                the: SelectedSpelling(self.the.clone()),
                cardinality: match self.cardinality {
                    Cardinality::One => Arity::One,
                    Cardinality::Many => Arity::Many,
                },
                pick: self.pick.clone(),
                optional: self.optional,
            },
            terms: ReadTerms {
                of: self.of.clone(),
                is: self.is.clone(),
                key: self.key.clone(),
                cause: self.cause.clone(),
                layer: self.layer.clone(),
                deduced: self.deduced.clone(),
            },
        }
    }

    fn spelled(spelling: ReadSpelling) -> Self {
        let ReadSpelling { assert, terms } = spelling;
        Read {
            the: assert.the.0,
            cardinality: match assert.cardinality {
                Arity::One => Cardinality::One,
                Arity::Many => Cardinality::Many,
            },
            pick: assert.pick,
            optional: assert.optional,
            of: terms.of,
            is: terms.is,
            key: terms.key,
            cause: terms.cause,
            layer: terms.layer,
            deduced: terms.deduced,
        }
    }
}

impl Serialize for Shaped {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Shaped::Read(read) => read.spelling().serialize(serializer),
            Shaped::Formula(cells) => {
                let parameters = cells.parameters();
                let mut written = serializer.serialize_map(Some(2))?;
                written.serialize_entry("assert", cells.formula.name())?;
                written.serialize_entry("where", &Spelled(&parameters))?;
                written.end()
            }
        }
    }
}

/// A formula's cells as a shaped formula spells them: each cell's term,
/// or the pattern it holds.
struct Spelled<'a>(&'a Parameters);

impl Serialize for Spelled<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut written = serializer.serialize_map(Some(self.0.keys().count()))?;
        for (cell, term) in self.0.iter() {
            match self.0.shape(cell) {
                Some(pattern) => written.serialize_entry(cell, pattern)?,
                None => written.serialize_entry(cell, term)?,
            }
        }
        written.end()
    }
}

/// Whether `raw`, a premise as it is written, is a shaped attribute read:
/// a pattern under `is`, or a `key`.
pub(super) fn is_shaped_read(raw: &serde_json::Value) -> bool {
    let Some(terms) = raw.get("where").and_then(serde_json::Value::as_object) else {
        return false;
    };
    terms.contains_key("key") || terms.get("is").is_some_and(holds_match)
}

/// Whether `raw` is a pattern written under `match`.
fn holds_match(raw: &serde_json::Value) -> bool {
    raw.as_object()
        .is_some_and(|object| object.contains_key("match"))
}

/// A shaped read, from its spelling.
pub(super) fn read_from(raw: serde_json::Value) -> Result<Proposition, String> {
    let spelling: ReadSpelling = body::from_value(raw).map_err(|error| error.to_string())?;
    Shaped::read(Read::spelled(spelling)).map_err(|error| error.to_string())
}

/// Whether `raw`, a formula as it is written, holds a pattern in a cell.
pub(super) fn holds_cells(raw: &serde_json::Value) -> bool {
    raw.get("where")
        .and_then(serde_json::Value::as_object)
        .is_some_and(|terms| terms.values().any(holds_match))
}

/// A formula whose cells hold patterns, from its spelling.
pub(super) fn formula_from(mut raw: serde_json::Value) -> Result<Proposition, String> {
    let terms = raw
        .get_mut("where")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or("a formula's cells are a map")?;
    let cells: Vec<String> = terms
        .iter()
        .filter(|(_, term)| holds_match(term))
        .map(|(cell, _)| cell.clone())
        .collect();
    let mut shapes = Vec::with_capacity(cells.len());
    for cell in cells {
        let spelled = terms.remove(&cell).unwrap_or_default();
        let pattern: Pattern = body::from_value(spelled).map_err(|error| error.to_string())?;
        let whole =
            serde_json::to_value(Shape::whole_of(&pattern)).map_err(|error| error.to_string())?;
        terms.insert(cell.clone(), whole);
        shapes.push((cell, pattern));
    }
    let formula: FormulaQuery = body::from_value(raw).map_err(|error| error.to_string())?;
    Shaped::formula(formula, shapes).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
