//! A rule's head: a set of writes.
//!
//! A rule is one body and a set of writes. Each write is a fact pattern
//! over the body's variables: the attribute it writes (with the layer it
//! lands in, its type and its cardinality), the entity it is about, the
//! value it holds, and for a keyed collection the key of its entry. Each
//! write has its own entity term, any variable the body binds or a
//! constant entity, so one rule may write about several entities.
//!
//! A deductive rule concludes its writes ([`Writes::assert`] only): they
//! hold while the body's match holds and are never kept. An inductive
//! rule asserts some and retracts others when a match comes to hold:
//! every write of one match lands in one commit, the retractions first,
//! so a fact one match both retracts and asserts is asserted.
//!
//! The stored forms are
//!
//! ```text
//! { "deduce": writes, "when": [...], "unless": [...] }
//! { "induce": { "assert": writes, "retract": writes }, "when": [...], "unless": [...] }
//! ```
//!
//! the head beside the body, as a rule of one concept's head was stored.
//! A list of writes is spelled in one of two ways. Where every write is
//! about `this` and holds a variable of its own (the writes of a
//! concept's fields, which nearly every rule's head is), it is a map from
//! each value's variable to the attribute written, `optional` beside the
//! attribute's keys as a concept's field spells it: `{ "status": {
//! "the": "account/status", "as": "text:" } }`, a collection's entry
//! keyed by the variable's key operand (`status/key`). The entity, the
//! value and the key are then said once, by the name. Any other list is
//! a list of writes, each spelled `{ "attribute": <attribute>, "of": term,
//! "is": term, "key"?: term, "optional"?: true }`. The writes are a set:
//! two rules whose writes were given in another order are one rule (see
//! [`canonical`](crate::rule::canonical)).
//!
//! A rule written against a concept (`DeductiveRule::new`,
//! `InductiveRule::new`) is a set of writes of one entity, `this`: one
//! write per field, its value the field's variable.

use std::collections::{BTreeMap, BTreeSet};

use std::fmt;
use std::sync::Arc;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::ser::{self, SerializeMap};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::Cardinality;
use crate::attribute::{AttributeDescriptor, Relation, The};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor, serialize_field};
use crate::constraint::{Constraint, Equality};
use crate::corpus::{Entity, Value};
use crate::error::TypeError;
use crate::negation::Negation;
use crate::optional::OptionalAttributeQuery;
use crate::pattern::{Pattern, Shape};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::reduce::{Aggregator, ReduceSpec};
use crate::rule::canonical::{Label, Trigger};
use crate::rule::compile_defined;
use crate::rule::deductive::rename;
use crate::rule::{DeductiveRule, InductiveRule, RuleKind};
use crate::term::Term;
use crate::types::{Any, Typed};

/// What a write does with its fact when an inductive rule fires: assert
/// it into the next state, or retract it from it. A deductive rule's
/// writes all assert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Polarity {
    /// The fact is asserted.
    #[default]
    Assert,
    /// The fact is retracted.
    Retract,
}

/// One fact a rule writes: a fact pattern over the body's variables.
/// Read strictly: a key it does not know is refused, named, from JSON as
/// from a stored body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Write {
    /// The attribute written: its relation, type, cardinality, and the
    /// layer the fact lands in (`in:`), a constant or a body variable.
    pub attribute: AttributeDescriptor,
    /// The entity the fact is about: a body variable or an entity.
    pub of: Term<Any>,
    /// The value: a body variable, a constant, or a map or a list of
    /// patterns the body binds every variable of, which the write
    /// builds. A retraction's value may be a blank: it retracts every
    /// value the cell holds, and of an attribute of cardinality one the
    /// one a read returns, whatever it is.
    pub is: Pattern,
    /// The key of the entry, for a write into a keyed collection: a body
    /// variable or a text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Term<Any>>,
    /// Whether the write is made only where the body binds its value: a
    /// value the body may leave absent writes nothing there.
    #[serde(default, skip_serializing_if = "is_false")]
    pub optional: bool,
    /// The fold the value is, when it is one: the write holds, for each
    /// group of the body's matches, `is` folded over the group's rows.
    /// The group is the write's entity, and the value of every other
    /// write of the head. A write that folds nothing holds `is` for each
    /// match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fold: Option<Fold>,
}

/// A write's value as a fold over the matches of its group: `count`, how
/// many matches bind the value, `distinct`, the distinct values (see
/// [`Aggregator::Distinct`]), or `list`, the values in the order of the
/// positions `by` reads beside them (see [`Aggregator::List`]).
///
/// Stored beside the value it folds, `{"is": ?todo, "fold": {"apply":
/// "list", "by": ?position}}`, and absent from a write that folds
/// nothing, so such a write is spelled as it was.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fold {
    /// The fold.
    pub apply: Aggregator,
    /// The position each value is listed at, for a `list`, or what each
    /// value is ranked by, for a `max` or a `min` that ranks by something
    /// else than the value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<Term<Any>>,
    /// What the value a `max` or a `min` picks has to be, where the
    /// relation written holds less than any value: a pattern of blanks, each
    /// of the type its place takes. The pick comes first, among all the
    /// matches bind, and where what it picked does not fit nothing is
    /// written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fits: Option<Pattern>,
}

impl Fold {
    /// How many matches of the group bind the value.
    pub fn count() -> Self {
        Fold {
            apply: Aggregator::Count,
            by: None,
            fits: None,
        }
    }

    /// The distinct values of the group's matches.
    pub fn distinct() -> Self {
        Fold {
            apply: Aggregator::Distinct,
            by: None,
            fits: None,
        }
    }

    /// The values of the group's matches, in the order of the position
    /// `by` reads.
    pub fn list(by: impl Into<Term<Any>>) -> Self {
        Fold {
            apply: Aggregator::List,
            by: Some(by.into()),
            fits: None,
        }
    }

    /// This fold, whose value has to be of `fits` ([`Self::fits`]).
    pub fn fitting(mut self, fits: impl Into<Pattern>) -> Self {
        self.fits = Some(fits.into());
        self
    }
}

/// The variable a folding write's value stands for in the rule it runs
/// as: the field its fold defines, named by the write's place, which no
/// variable a body binds is named like.
pub(crate) fn folded_field(at: usize) -> String {
    format!("#{at}")
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Whether two terms are one: one variable by its name, or one constant.
fn same_term<T: Typed>(term: &Term<T>, other: &Term<T>) -> bool
where
    Term<T>: PartialEq,
{
    match (term.name(), other.name()) {
        (Some(name), Some(other)) => name == other,
        (None, None) => !term.is_blank() && term == other,
        _ => false,
    }
}

/// Whether two values a write holds are one: one term, or one pattern
/// whose every term is one.
fn same_value(value: &Pattern, other: &Pattern) -> bool {
    match (value, other) {
        (Pattern::Term(term), Pattern::Term(other)) => same_term(term, other),
        (value, other) => !value.has_blank() && value == other,
    }
}

impl Write {
    /// A write of `attribute` about `of` holding `is`.
    pub fn new(
        attribute: AttributeDescriptor,
        of: impl Into<Term<Any>>,
        is: impl Into<Pattern>,
    ) -> Self {
        Write {
            attribute,
            of: of.into(),
            is: is.into(),
            key: None,
            optional: false,
            fold: None,
        }
    }

    /// This write, holding its value folded by `fold` over its group.
    pub fn folded(mut self, fold: Fold) -> Self {
        self.fold = Some(fold);
        self
    }

    /// This write into the entry of a keyed collection named by `key`.
    pub fn keyed(mut self, key: impl Into<Term<Any>>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// This write, made only where the body binds its value.
    pub fn optional(mut self) -> Self {
        self.optional = true;
        self
    }

    /// The relation written.
    pub fn the(&self) -> &The {
        self.attribute.the()
    }

    /// The layer the write lands in, when it names one.
    pub fn layer(&self) -> Option<&Term<Entity>> {
        self.attribute.layer()
    }

    /// The write as a concept field: the attribute, optional or not.
    pub fn field(&self) -> ConceptFieldDescriptor {
        if self.optional {
            ConceptFieldDescriptor::optional(self.attribute.clone())
        } else {
            ConceptFieldDescriptor::required(self.attribute.clone())
        }
    }

    /// Every variable the write names: its entity, value (each inside a
    /// pattern) and key, and the variable its layer is, in that order.
    pub fn variables(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        names.extend(self.of.name());
        names.extend(self.value_terms().filter_map(Term::name));
        names.extend(self.key.as_ref().and_then(Term::name));
        if let Some(name) = self.layer().and_then(Term::name) {
            names.push(name);
        }
        names.extend(
            self.fold
                .as_ref()
                .and_then(|fold| fold.by.as_ref())
                .and_then(Term::name),
        );
        names
    }

    /// The write with its descriptions dropped: no part of any identity.
    pub(crate) fn without_description(&self) -> Self {
        Write {
            attribute: self.attribute.without_description(),
            ..self.clone()
        }
    }

    /// Every term the value holds: the term it is, or each inside its
    /// pattern. A term's is read without gathering it.
    pub fn value_terms(&self) -> impl Iterator<Item = &Term<Any>> {
        let (term, inside) = match &self.is {
            Pattern::Term(term) => (Some(term), Vec::new()),
            pattern => (None, pattern.terms()),
        };
        term.into_iter().chain(inside)
    }

    /// The value as the engine writes it: a term. A compiled rule's
    /// writes are lowered (see [`Writes::lowered`]), each value a term.
    pub fn value(&self) -> &Term<Any> {
        self.is
            .as_term()
            .expect("a compiled rule writes a term: its patterns are lowered")
    }

    /// Whether the entity, the value and the key are variables, no two of
    /// them one. A value that is folded is of its own: the fold defines it.
    pub(crate) fn has_operands_of_its_own(&self) -> bool {
        let Some(of) = self.of.name() else {
            return false;
        };
        let value = match &self.fold {
            Some(_) => None,
            None => match self.is.as_term().and_then(Term::name) {
                Some(value) => Some(value),
                None => return false,
            },
        };
        Some(of) != value
            && self.key.as_ref().is_none_or(|key| {
                key.name()
                    .is_some_and(|key| key != of && Some(key) != value)
            })
    }

    /// Whether the write retracts whatever its cell holds: a retraction
    /// whose value is a blank.
    pub fn retracts_cell(&self) -> bool {
        matches!(&self.is, Pattern::Term(term) if term.is_blank())
    }

    /// The value as an author reads it, its fold around it.
    fn written(&self) -> String {
        match &self.fold {
            None => self.is.to_string(),
            Some(Fold {
                apply, by: None, ..
            }) => format!("({apply} {})", self.is),
            Some(Fold {
                apply,
                by: Some(by),
                ..
            }) => format!("({apply} {} :by {by})", self.is),
        }
    }

    /// The fold as it is meant: `(max ?a :by ?a)` is `(max ?a)`.
    fn effective(&self) -> Option<Fold> {
        let mut fold = self.fold.clone()?;
        if let Pattern::Term(of) = &self.is
            && matches!(fold.apply, Aggregator::Max | Aggregator::Min)
            && fold.by.as_ref().is_some_and(|by| same_term(by, of))
        {
            fold.by = None;
        }
        Some(fold)
    }

    /// Refuse a write whose terms no write can hold.
    fn check(&self, polarity: Polarity) -> Result<(), TypeError> {
        let the = || self.the().to_string();
        if let Some(fold) = &self.fold {
            let refuse = |reason: &str| {
                Err(TypeError::WriteFold {
                    the: the(),
                    reason: reason.to_string(),
                })
            };
            if polarity == Polarity::Retract {
                return refuse("a retraction cannot: it takes back what a cell holds");
            }
            match (fold.apply, &fold.by) {
                (Aggregator::Count, None) => {}
                (Aggregator::Count, Some(_)) => return refuse("a count orders by no position"),
                (Aggregator::List, Some(Term::Variable { name: Some(_), .. })) => {}
                (Aggregator::List, _) => {
                    return refuse("a list orders by a position, a variable the body binds");
                }
                (Aggregator::Distinct, None) => {}
                (Aggregator::Distinct, Some(_)) => {
                    return refuse("a set of distinct values orders by no position");
                }
                (
                    Aggregator::Max | Aggregator::Min,
                    None | Some(Term::Variable { name: Some(_), .. }),
                ) => {}
                (Aggregator::Max | Aggregator::Min, Some(_)) => {
                    return refuse("a `max` or a `min` ranks by a variable the body binds");
                }
                _ => {
                    return refuse("a write folds by `count`, `distinct`, `list`, `max` or `min`");
                }
            }
            if let Some(fits) = &fold.fits {
                if !matches!(fold.apply, Aggregator::Max | Aggregator::Min) {
                    return refuse("only a `max` or a `min` picks a value that has to fit");
                }
                if !fits.variables().is_empty() {
                    return refuse("what its value has to be names no variable");
                }
            }
            if !matches!(
                &self.is,
                Pattern::Term(Term::Variable { name: Some(_), .. })
            ) {
                return refuse("folds a variable the body binds, and this is none");
            }
            if self.key.is_some() || matches!(self.the(), The::Collection { .. }) {
                return refuse("a collection's entry cannot hold, as it has a key of its own");
            }
            if self.optional {
                return refuse("an optional write cannot: a fold of no value is still a value");
            }
        }
        match &self.of {
            Term::Variable { name: Some(_), .. } | Term::Constant(Value::Entity(_)) => {}
            other => {
                return Err(TypeError::WriteTerm {
                    the: the(),
                    slot: "of".into(),
                    term: other.to_string(),
                    expected: "variable or entity".into(),
                });
            }
        }
        match (&self.is, polarity) {
            // A retraction of a blank retracts what the cell holds: an
            // entry of a collection whose key is a variable is one the
            // rule would have to read by that key, which a retraction
            // with nothing to read by does not.
            (Pattern::Term(term), Polarity::Retract) if term.is_blank() => {
                if self.optional {
                    return Err(TypeError::WriteTerm {
                        the: the(),
                        slot: "is".into(),
                        term: self.is.to_string(),
                        expected: "a blank of a write that is not optional".into(),
                    });
                }
                if matches!(self.key, Some(Term::Variable { .. })) {
                    return Err(TypeError::WriteTerm {
                        the: the(),
                        slot: "key".into(),
                        term: self
                            .key
                            .as_ref()
                            .map(ToString::to_string)
                            .unwrap_or_default(),
                        expected: "a text, for a retraction of what an entry holds".into(),
                    });
                }
            }
            (Pattern::Term(term), _) if term.is_blank() => {
                return Err(TypeError::WriteTerm {
                    the: the(),
                    slot: "is".into(),
                    term: self.is.to_string(),
                    expected: "variable or constant".into(),
                });
            }
            (pattern, _) if pattern.has_blank() => {
                return Err(TypeError::WriteTerm {
                    the: the(),
                    slot: "is".into(),
                    term: self.is.to_string(),
                    expected: "a pattern with no blank, which a write builds".into(),
                });
            }
            _ => {}
        }
        match (self.the(), &self.key) {
            (The::Relation(_), None) => {}
            (The::Relation(_), Some(_)) => {
                return Err(TypeError::WriteKey {
                    the: the(),
                    reason: "names a key, and a relation has none".into(),
                });
            }
            (The::Collection { .. }, None) => {
                return Err(TypeError::WriteKey {
                    the: the(),
                    reason: "names no key, and every entry of a collection needs one".into(),
                });
            }
            (The::Collection { .. }, Some(key)) => match key {
                Term::Variable { name: Some(_), .. } | Term::Constant(Value::String(_)) => {}
                other => {
                    return Err(TypeError::WriteTerm {
                        the: the(),
                        slot: "key".into(),
                        term: other.to_string(),
                        expected: "variable or text".into(),
                    });
                }
            },
        }
        Ok(())
    }
}

/// A rule's head: the facts it asserts and the facts it retracts.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Writes {
    /// The facts asserted (concluded, for a deductive rule).
    pub assert: Vec<Write>,
    /// The facts retracted. Only an inductive rule retracts.
    pub retract: Vec<Write>,
}

impl Writes {
    /// The relations it writes, each once, for an author to know the rule by.
    pub(crate) fn relations(&self) -> String {
        let writes = self.assert.iter().chain(&self.retract);
        let named = writes.map(|write| format!("`{}`", write.the()));
        let named: BTreeSet<_> = named.collect();
        named.into_iter().collect::<Vec<_>>().join(" and ")
    }

    /// A head asserting `writes`.
    pub fn asserting(writes: impl IntoIterator<Item = Write>) -> Self {
        Writes {
            assert: writes.into_iter().collect(),
            retract: Vec::new(),
        }
    }

    /// A head retracting `writes`.
    pub fn retracting(writes: impl IntoIterator<Item = Write>) -> Self {
        Writes {
            assert: Vec::new(),
            retract: writes.into_iter().collect(),
        }
    }

    /// The writes a rule concluding `concept` makes under `polarity`:
    /// one per field, about `this`, holding the field's variable, the
    /// entry of a collection field keyed by its key operand.
    pub fn of_concept(concept: &ConceptDescriptor, polarity: Polarity) -> Self {
        let writes = concept.with().iter().map(|(name, field)| Write {
            attribute: field.descriptor().clone(),
            of: Term::var("this"),
            is: Pattern::Term(Term::var(name)),
            key: matches!(field.the(), The::Collection { .. })
                .then(|| Term::var(The::key_operand(name))),
            optional: field.is_optional(),
            fold: None,
        });
        match polarity {
            Polarity::Assert => Writes::asserting(writes),
            Polarity::Retract => Writes::retracting(writes),
        }
    }

    /// Every write with its polarity: the retractions first, as a match
    /// writes them.
    pub fn iter(&self) -> impl Iterator<Item = (Polarity, &Write)> {
        self.retract
            .iter()
            .map(|write| (Polarity::Retract, write))
            .chain(self.assert.iter().map(|write| (Polarity::Assert, write)))
    }

    /// How many writes there are.
    pub fn len(&self) -> usize {
        self.assert.len() + self.retract.len()
    }

    /// Whether the head writes nothing.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The polarity every write shares, when they share one.
    pub fn polarity(&self) -> Option<Polarity> {
        match (self.assert.is_empty(), self.retract.is_empty()) {
            (false, true) => Some(Polarity::Assert),
            (true, false) => Some(Polarity::Retract),
            _ => None,
        }
    }

    /// Every variable the writes name.
    pub fn variables(&self) -> BTreeSet<String> {
        self.iter()
            .flat_map(|(_, write)| write.variables())
            .map(String::from)
            .collect()
    }

    /// Each write with every term renamed by `rename`.
    pub(crate) fn map_terms(&self, rename: impl Fn(&Term<Any>) -> Term<Any>) -> Self {
        let map = |write: &Write| {
            let mut renamed = write.clone();
            renamed.of = rename(&write.of);
            renamed.is = write.is.map_terms(&rename);
            renamed.key = write.key.as_ref().map(&rename);
            if let Some(fold) = &mut renamed.fold {
                fold.by = fold.by.as_ref().map(&rename);
            }
            if let Some(layer) = write.layer() {
                let layer: Term<Any> = layer.clone().into();
                let renamed_layer = rename(&layer);
                if let Ok(layer) = renamed_layer.narrow::<Entity>() {
                    renamed.attribute = renamed.attribute.in_layer(layer);
                }
            }
            renamed
        };
        Writes {
            assert: self.assert.iter().map(map).collect(),
            retract: self.retract.iter().map(map).collect(),
        }
    }

    /// Whether a write holds what the engine does not write as it
    /// stands: a pattern, or a blank a retraction takes every value of
    /// its cell by.
    pub(crate) fn lowers(&self) -> bool {
        self.iter().any(|(_, write)| {
            write.is.is_composite() || write.retracts_cell() || write.fold.is_some()
        })
    }

    /// Whether a write folds its value.
    pub fn folds(&self) -> bool {
        self.iter().any(|(_, write)| write.fold.is_some())
    }

    /// The writes of a head that folds, and its rule's premises, with each
    /// entity and each value written out, `cfg:sidebar`, read through a
    /// variable that an equality among the premises binds to it: a fold
    /// groups by variables.
    pub(crate) fn varied(mut self, mut premises: Vec<Premise>) -> (Self, Vec<Premise>) {
        for write in &mut self.assert {
            write.fold = write.effective();
        }
        let fixed = |write: &Write| {
            matches!(write.of, Term::Constant(_))
                || (write.fold.is_none() && matches!(write.is, Pattern::Term(Term::Constant(_))))
        };
        if !self.assert.iter().any(fixed) {
            return (self, premises);
        }
        let mut taken = rename::variables(&premises);
        taken.extend(self.variables());
        let mut named = |constant: Value| {
            let name = rename::fresh_name("fixed", &taken, &rename::Rename::new());
            taken.insert(name.clone());
            premises.push(Premise::from(Constraint::Equality(Equality::between(
                Term::<Any>::var(name.clone()),
                Pattern::Term(Term::Constant(constant)),
            ))));
            Term::<Any>::var(name)
        };
        // Every write about one entity goes on being about one.
        let mut entities: Vec<(Value, Term<Any>)> = Vec::new();
        for write in &mut self.assert {
            if let Term::Constant(entity) = &write.of {
                let known = entities.iter().find(|(known, _)| known == entity);
                write.of = match known {
                    Some((_, variable)) => variable.clone(),
                    None => {
                        let variable = named(entity.clone());
                        entities.push((entity.clone(), variable.clone()));
                        variable
                    }
                };
            }
            if write.fold.is_none()
                && let Pattern::Term(Term::Constant(value)) = &write.is
            {
                write.is = Pattern::Term(named(value.clone()));
            }
        }
        (self, premises)
    }

    /// The writes as the rule runs them when one folds its value, and
    /// the folds: each folding write holds the field its fold defines
    /// ([`folded_field`]), and the fold is that field's, over the value
    /// and the position the write named.
    pub(crate) fn unfolded(&self) -> (Writes, Vec<(String, ReduceSpec)>) {
        let mut reduce = Vec::new();
        let assert = self
            .assert
            .iter()
            .enumerate()
            .map(|(at, write)| match &write.fold {
                Some(fold) => {
                    let field = folded_field(at);
                    let input = write.is.as_term().cloned().unwrap_or_else(Term::blank);
                    let mut spec = ReduceSpec::new(fold.apply, input);
                    // A `max` or a `min` ranks by the value where it says
                    // nothing else: any two values rank, so none a peer
                    // wrote fails the read.
                    spec.by = fold.by.clone().or_else(|| {
                        matches!(fold.apply, Aggregator::Max | Aggregator::Min)
                            .then(|| spec.of.clone())
                    });
                    spec.fits = fold.fits.clone();
                    reduce.push((field.clone(), spec));
                    let mut unfolded = write.clone();
                    unfolded.fold = None;
                    unfolded.is = Pattern::Term(Term::var(field));
                    unfolded
                }
                None => write.clone(),
            })
            .collect();
        (
            Writes {
                assert,
                retract: self.retract.clone(),
            },
            reduce,
        )
    }

    /// The writes as the engine makes them, and the premises they need
    /// beside the body's, when a write holds a pattern or retracts a
    /// cell ([`lowers`](Self::lowers)); `None` when none does.
    ///
    /// A pattern is built where the body binds its variables: the write
    /// writes a variable standing for the whole, and an equality between
    /// it and the pattern builds it, as the pattern of a premise is
    /// lowered ([`pattern::lower`](crate::pattern)). A retraction of a
    /// blank reads every value its cell holds, written and not deduced,
    /// in the layer it retracts from, optionally, and retracts each: a
    /// match whose cell holds none still makes the rule's other writes,
    /// and this one retracts nothing. Its whole is numbered on from
    /// `number`.
    pub(crate) fn lowered(&self, number: &mut u64) -> Option<(Writes, Vec<Premise>)> {
        if !self.lowers() {
            return None;
        }
        let mut premises = Vec::new();
        let mut lower = |polarity: Polarity, at: usize, write: &Write| -> Write {
            let mut lowered = write.clone();
            // A folding write holds the field its fold defines; the fold
            // is the rule's (see `unfolded`).
            if write.fold.is_some() {
                lowered.fold = None;
                lowered.is = Pattern::Term(Term::var(folded_field(at)));
                return lowered;
            }
            match &write.is {
                Pattern::Term(term) if polarity == Polarity::Retract && term.is_blank() => {
                    *number += 1;
                    let value = Term::<Any>::var(format!("{}#{}", write.the(), *number));
                    let the = match (write.the(), &write.key) {
                        (The::Relation(the), _) => Term::from(the.clone()),
                        (the, Some(Term::Constant(Value::String(key)))) => match the.entry(key) {
                            Ok(attribute) => Term::from(Relation::from(attribute)),
                            Err(_) => Term::blank(),
                        },
                        // Refused where the write was checked.
                        (_, _) => Term::blank(),
                    };
                    // The cell is read in the layer the write retracts
                    // from, a constant or the variable the body binds it
                    // to, so no value another layer holds is retracted
                    // there; every layer where the write names none.
                    let layer = write.layer().cloned().unwrap_or_else(Term::blank);
                    let of = write
                        .of
                        .clone()
                        .narrow::<Entity>()
                        .unwrap_or_else(|_| Term::blank());
                    premises.push(Premise::Assert(Proposition::OptionalAttribute(Box::new(
                        OptionalAttributeQuery::new(
                            the,
                            of,
                            value.clone(),
                            Term::blank(),
                            Some(Cardinality::Many),
                        )
                        .with_layer(layer)
                        .with_deduced(Term::from(false)),
                    ))));
                    lowered.is = Pattern::Term(value);
                    lowered.optional = true;
                }
                Pattern::Term(_) => {}
                pattern => {
                    let shape = Shape::numbered(Arc::new(pattern.clone()), || {
                        *number += 1;
                        *number
                    });
                    premises.push(Premise::from(Constraint::Equality(Equality::between(
                        shape.whole.clone(),
                        pattern.clone(),
                    ))));
                    lowered.is = Pattern::Term(shape.whole);
                }
            }
            lowered
        };
        let retract = self
            .retract
            .iter()
            .enumerate()
            .map(|(at, write)| lower(Polarity::Retract, at, write))
            .collect();
        let assert = self
            .assert
            .iter()
            .enumerate()
            .map(|(at, write)| lower(Polarity::Assert, at, write))
            .collect();
        Some((Writes { assert, retract }, premises))
    }

    /// The writes with their descriptions dropped.
    pub(crate) fn without_descriptions(&self) -> Self {
        Writes {
            assert: self.assert.iter().map(Write::without_description).collect(),
            retract: self
                .retract
                .iter()
                .map(Write::without_description)
                .collect(),
        }
    }

    /// Refuse a head no rule of `kind` can have.
    pub(crate) fn check(&self, kind: RuleKind) -> Result<(), TypeError> {
        if self.is_empty() {
            return Err(TypeError::NoWrites);
        }
        if kind == RuleKind::Deductive && !self.retract.is_empty() {
            return Err(TypeError::RetractInDeduction);
        }
        for (polarity, write) in self.iter() {
            write.check(polarity)?;
        }
        self.check_cells()
    }

    /// Refuse two assertions of one cell of cardinality one holding
    /// values that are not one term folded alike: one match would write two values
    /// where the cell holds one, and which stood would be decided by
    /// neither the author nor the data. The cell is one only where that
    /// is certain: one relation, one entity term, one key term and one
    /// layer term (or none). Two entity variables may bind two entities,
    /// so writes about them are accepted.
    fn check_cells(&self) -> Result<(), TypeError> {
        for (at, write) in self.assert.iter().enumerate() {
            if write.attribute.cardinality() != Cardinality::One {
                continue;
            }
            for other in &self.assert[at + 1..] {
                let one_cell = other.the() == write.the()
                    && other.attribute.cardinality() == Cardinality::One
                    && same_term(&other.of, &write.of)
                    && match (&other.key, &write.key) {
                        (None, None) => true,
                        (Some(key), Some(other)) => same_term(key, other),
                        _ => false,
                    }
                    && match (other.layer(), write.layer()) {
                        (None, None) => true,
                        (Some(layer), Some(other)) => same_term(layer, other),
                        _ => false,
                    };
                if one_cell
                    && !(same_value(&other.is, &write.is) && other.effective() == write.effective())
                {
                    return Err(TypeError::ConflictingWrites {
                        the: write.the().to_string(),
                        of: write.of.to_string(),
                        is: write.written(),
                        other: other.written(),
                    });
                }
            }
        }
        Ok(())
    }

    /// The one entity variable every write is about, when the head is a
    /// concept's: every write about one variable, and each value, and each
    /// key of a collection's entry, a variable of its own. Such a head is
    /// a concept's fields, named by their values, each key the key
    /// operand of its field, and the rule is evaluated as one concluding
    /// that concept.
    pub(crate) fn subject(&self) -> Option<&str> {
        let mut subject: Option<&str> = None;
        let mut values: BTreeSet<&str> = BTreeSet::new();
        for (_, write) in self.iter() {
            let of = write.of.name()?;
            if subject.is_some_and(|known| known != of) {
                return None;
            }
            subject = Some(of);
            // A folding write's value is what it folds, no field of its
            // own.
            if write.fold.is_some() {
                continue;
            }
            let is = write.is.name()?;
            if is == of || !values.insert(is) || is.contains('/') {
                return None;
            }
        }
        for (_, write) in self.iter() {
            match (&write.key, write.the()) {
                (None, The::Relation(_)) => {}
                (Some(key), The::Collection { .. }) => {
                    let key = key.name()?;
                    if Some(key) == subject || values.contains(key) {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        // Each key is its own: two entries keyed by one variable are not
        // two fields.
        let keys: Vec<&str> = self
            .iter()
            .filter_map(|(_, write)| write.key.as_ref().and_then(Term::name))
            .collect();
        if keys.iter().collect::<BTreeSet<_>>().len() != keys.len() {
            return None;
        }
        // A layer variable named like the entity or a value would be one
        // operand standing for two things.
        for (_, write) in self.iter() {
            if let Some(layer) = write.layer().and_then(Term::name)
                && (Some(layer) == subject || values.contains(layer) || keys.contains(&layer))
            {
                return None;
            }
        }
        subject
    }

    /// The renaming that makes a head of one subject a concept's
    /// operands: the subject `this`, and each key the key operand of its
    /// value (see [`subject`](Self::subject)).
    pub(crate) fn operands(&self) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        // A concept's own writes need none: about `this`, no key.
        if self
            .iter()
            .all(|(_, write)| write.of.name() == Some("this") && write.key.is_none())
        {
            return map;
        }
        if let Some(subject) = self.subject() {
            map.insert(subject.to_string(), "this".to_string());
        }
        for (_, write) in self.iter() {
            if let (Some(key), Some(is)) =
                (write.key.as_ref().and_then(Term::name), write.is.name())
            {
                map.insert(key.to_string(), The::key_operand(is));
            }
        }
        map.retain(|from, to| from != to);
        map
    }

    /// The concept a head of one subject concludes: one field per write,
    /// named by its value, read as the write reads it. `None` when the
    /// head is no concept's (see [`subject`](Self::subject)). A head of
    /// one subject whose writes make no concept is refused with why:
    /// every write optional ([`TypeError::EmptyConcept`]), or an
    /// optional write into a collection
    /// ([`TypeError::OptionalCollection`]). Such a head arrives from JSON
    /// or a stored body as readily as any other, so it is an error, never
    /// a panic.
    pub(crate) fn concept(&self) -> Option<Result<ConceptDescriptor, TypeError>> {
        self.subject()?;
        let fields: Vec<(String, ConceptFieldDescriptor)> = self
            .iter()
            .map(|(_, write)| {
                (
                    write.is.name().unwrap_or_default().to_string(),
                    write.field(),
                )
            })
            .collect();
        Some(ConceptDescriptor::try_from(fields))
    }

    /// The concept a head is shown as when it is no concept's: one field
    /// per write, each required, named by its place. What it names is the
    /// set of attributes written, so a command's `dialog.concept/transient`
    /// marker and a rule's `dialog.rule/conclusion` index read it as they
    /// read a concept's.
    pub(crate) fn view(&self) -> ConceptDescriptor {
        let fields: Vec<(String, ConceptFieldDescriptor)> = self
            .iter()
            .enumerate()
            .map(|(at, (_, write))| {
                (
                    format!("#{at}"),
                    ConceptFieldDescriptor::required(write.attribute.clone()),
                )
            })
            .collect();
        ConceptDescriptor::try_from(fields).expect("a head that writes has a required field")
    }
}

/// The stored form of a deductive rule: `{ "deduce": writes, "when":
/// [...], "unless": [...] }` (see the [module](self) for how the writes
/// are spelled).
#[derive(Debug, Clone, PartialEq)]
pub struct DeduceDescriptor {
    /// The rule.
    pub deduce: Deduce,
}

/// A deductive rule: its body and the facts it concludes.
#[derive(Debug, Clone, PartialEq)]
pub struct Deduce {
    /// The positive premises.
    pub when: Vec<Proposition>,
    /// The negated premises.
    pub unless: Vec<Proposition>,
    /// The facts concluded.
    pub assert: Vec<Write>,
    /// The relations the rule reads that only a rule derives (see
    /// [`DeductiveRule::needing`]). Empty for nearly every rule, and then
    /// not written.
    pub needs: Vec<String>,
}

/// The stored form of an inductive rule: `{ "induce": { "assert":
/// writes, "retract": writes }, "when": [...], "unless": [...] }` (see
/// the [module](self) for how the writes are spelled).
#[derive(Debug, Clone, PartialEq)]
pub struct InduceDescriptor {
    /// The rule.
    pub induce: Induce,
}

/// An inductive rule: its body, and the facts a match asserts and
/// retracts.
#[derive(Debug, Clone, PartialEq)]
pub struct Induce {
    /// The positive premises.
    pub when: Vec<Proposition>,
    /// The negated premises.
    pub unless: Vec<Proposition>,
    /// The facts a match asserts.
    pub assert: Vec<Write>,
    /// The facts a match retracts.
    pub retract: Vec<Write>,
    /// The relations the rule reads that only a rule derives (see
    /// [`DeductiveRule::needing`]). Empty for nearly every rule, and then
    /// not written.
    pub needs: Vec<String>,
    /// The attribute the rule fires on, where it is written with one (see
    /// [`InductiveRule::labeled`]), and not written where it is not.
    pub label: Label,
}

/// A list of writes as it is written: a map of fields when every write
/// is one of a concept's fields ([`as_fields`]), else a list.
struct Spelled<'a>(&'a [Write]);

impl Spelled<'_> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for Spelled<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if !as_fields(self.0) {
            return serializer.collect_seq(self.0);
        }
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for write in self.0 {
            let name = write
                .is
                .name()
                .ok_or_else(|| <S::Error as ser::Error>::custom("a field's value is a variable"))?;
            map.serialize_entry(name, &AsField(write))?;
        }
        map.end()
    }
}

/// A write as the field of a concept it is ([`as_fields`]).
struct AsField<'a>(&'a Write);

impl Serialize for AsField<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_field(&self.0.attribute, self.0.optional, serializer)
    }
}

/// The variable `term` is, when it is one of no type: what a name alone
/// says.
fn untyped(term: &Term<Any>) -> Option<&str> {
    match term {
        Term::Variable {
            name: Some(name),
            descriptor: Any(None),
        } => Some(name),
        _ => None,
    }
}

/// Whether `writes` are a concept's fields, spelled as a map from each
/// value's variable: every write about `this`, its value a variable of
/// no type and its own (no two writes of the list share one, and none is
/// `this` or a key operand), and a collection's entry keyed by the
/// value's key operand. Read back, the map gives these writes, each term
/// as it was. A map is spelled in the order of its keys, so such writes
/// are spelled in the order of their values' variables' names.
pub fn as_fields(writes: &[Write]) -> bool {
    writes.iter().enumerate().all(|(at, write)| {
        if write.fold.is_some() {
            return false;
        }
        let Some(name) = write.is.as_term().and_then(untyped) else {
            return false;
        };
        untyped(&write.of) == Some("this")
            && name != "this"
            && !name.contains('/')
            && writes[..at]
                .iter()
                .all(|before| before.is.name() != Some(name))
            && match (write.the(), &write.key) {
                (The::Relation(_), None) => true,
                (The::Collection { .. }, Some(key)) => {
                    untyped(key).is_some_and(|key| The::is_key_operand(key, name))
                }
                _ => false,
            }
    })
}

/// A list of writes as it is read: either spelling.
#[derive(Default)]
struct Read(Vec<Write>);

impl<'de> Deserialize<'de> for Read {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ReadVisitor { deduce: false })
    }
}

/// [`Read`] of the writes under `deduce` (`deduce: true`) or under an
/// induction's `assert` or `retract`.
struct ReadVisitor {
    deduce: bool,
}

impl<'de> DeserializeSeed<'de> for ReadVisitor {
    type Value = Read;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Read, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ReadVisitor {
    type Value = Read;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a list of writes, or a map of a concept's fields")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Read, A::Error> {
        let mut writes = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(write) = seq.next_element::<Write>()? {
            writes.push(write);
        }
        Ok(Read(writes))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Read, A::Error> {
        let mut writes = Vec::with_capacity(map.size_hint().unwrap_or(0));
        // A field named `assert` or `retract` holding a list is a head
        // spelled as an induction's, which is no field: refused, by what
        // it says, once the whole map is seen.
        let mut listed: Option<&'static str> = None;
        while let Some(name) = map.next_key::<String>()? {
            let field = match name.as_str() {
                "assert" | "retract" => match map.next_value_seed(FieldOrList)? {
                    Some(field) => field,
                    None => {
                        if listed != Some("retract") {
                            listed = Some(if name == "retract" {
                                "retract"
                            } else {
                                "assert"
                            });
                        }
                        continue;
                    }
                },
                _ => map.next_value::<ConceptFieldDescriptor>()?,
            };
            // A write is made as its attribute says: how a concept reads
            // an attribute is no part of it.
            if field.pick().is_some() || field.conforms().is_some() {
                return Err(<A::Error as de::Error>::custom(format!(
                    "the write of `{name}` picks or conforms, which a write does not"
                )));
            }
            let key = matches!(field.the(), The::Collection { .. })
                .then(|| Term::var(The::key_operand(&name)));
            writes.push(Write {
                attribute: field.descriptor().clone(),
                of: Term::var("this"),
                is: Pattern::Term(Term::var(name)),
                key,
                optional: field.is_optional(),
                fold: None,
            });
        }
        match listed {
            Some("retract") if self.deduce => {
                return Err(<A::Error as de::Error>::custom(
                    TypeError::RetractInDeduction,
                ));
            }
            Some(head) if self.deduce => {
                return Err(<A::Error as de::Error>::custom(format!(
                    "a deduction lists its writes under `deduce`, which holds no `{head}`"
                )));
            }
            Some(head) => {
                return Err(<A::Error as de::Error>::custom(format!(
                    "the writes of an induction are listed under `assert` and `retract`, \
                     and a `{head}` within them holds a list, which no field is"
                )));
            }
            None => {}
        }
        if !as_fields(&writes) {
            return Err(<A::Error as de::Error>::custom(
                "a map of writes names each value by a variable of its own",
            ));
        }
        Ok(Read(writes))
    }
}

/// What a deductive rule is written as, borrowed.
#[derive(Serialize)]
struct DeduceOut<'a, P: Serialize> {
    deduce: Spelled<'a>,
    when: &'a [P],
    #[serde(skip_serializing_if = "<[P]>::is_empty")]
    unless: &'a [P],
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    needs: &'a [String],
}

/// What an inductive rule is written as, borrowed.
#[derive(Serialize)]
struct InduceOut<'a, P: Serialize> {
    induce: InduceHeadOut<'a>,
    when: &'a [P],
    #[serde(skip_serializing_if = "<[P]>::is_empty")]
    unless: &'a [P],
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    needs: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    trigger: Option<&'a Trigger>,
}

#[derive(Serialize)]
struct InduceHeadOut<'a> {
    #[serde(skip_serializing_if = "Spelled::is_empty")]
    assert: Spelled<'a>,
    #[serde(skip_serializing_if = "Spelled::is_empty")]
    retract: Spelled<'a>,
}

/// The value of a field named `assert` or `retract` in a map of writes:
/// the field it is (`Some`), or `None` when it holds a list of writes,
/// which no field does.
struct FieldOrList;

impl<'de> DeserializeSeed<'de> for FieldOrList {
    type Value = Option<ConceptFieldDescriptor>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for FieldOrList {
    type Value = Option<ConceptFieldDescriptor>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a concept's field")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        ConceptFieldDescriptor::deserialize(de::value::MapAccessDeserializer::new(map)).map(Some)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

/// A deduction as it is read: `deduce`, `when`, `unless` and `needs`,
/// and no other key. A `retract` beside them is refused as
/// [`TypeError::RetractInDeduction`], from JSON as from a stored body,
/// and any other key as unknown, named.
struct DeduceIn {
    deduce: Read,
    when: Vec<Proposition>,
    unless: Vec<Proposition>,
    needs: Vec<String>,
}

/// The keys of a deduction.
const DEDUCE_KEYS: &[&str] = &["deduce", "when", "unless", "needs"];

enum DeduceKey {
    Deduce,
    When,
    Unless,
    Needs,
}

impl<'de> Deserialize<'de> for DeduceKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl Visitor<'_> for KeyVisitor {
            type Value = DeduceKey;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a key of a deduction")
            }

            fn visit_str<E: de::Error>(self, key: &str) -> Result<DeduceKey, E> {
                match key {
                    "deduce" => Ok(DeduceKey::Deduce),
                    "when" => Ok(DeduceKey::When),
                    "unless" => Ok(DeduceKey::Unless),
                    "needs" => Ok(DeduceKey::Needs),
                    "retract" => Err(E::custom(TypeError::RetractInDeduction)),
                    other => Err(E::unknown_field(other, DEDUCE_KEYS)),
                }
            }
        }
        deserializer.deserialize_identifier(KeyVisitor)
    }
}

impl<'de> Deserialize<'de> for DeduceIn {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct InVisitor;
        impl<'de> Visitor<'de> for InVisitor {
            type Value = DeduceIn;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a deduction")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<DeduceIn, A::Error> {
                let mut deduce = None;
                let mut when = None;
                let mut unless = None;
                let mut needs = None;
                while let Some(key) = map.next_key::<DeduceKey>()? {
                    match key {
                        DeduceKey::Deduce if deduce.is_some() => {
                            return Err(de::Error::duplicate_field("deduce"));
                        }
                        DeduceKey::Deduce => {
                            deduce = Some(map.next_value_seed(ReadVisitor { deduce: true })?);
                        }
                        DeduceKey::When if when.is_some() => {
                            return Err(de::Error::duplicate_field("when"));
                        }
                        DeduceKey::When => when = Some(map.next_value()?),
                        DeduceKey::Unless if unless.is_some() => {
                            return Err(de::Error::duplicate_field("unless"));
                        }
                        DeduceKey::Unless => unless = Some(map.next_value()?),
                        DeduceKey::Needs if needs.is_some() => {
                            return Err(de::Error::duplicate_field("needs"));
                        }
                        DeduceKey::Needs => needs = Some(map.next_value()?),
                    }
                }
                Ok(DeduceIn {
                    deduce: deduce.ok_or_else(|| de::Error::missing_field("deduce"))?,
                    when: when.ok_or_else(|| de::Error::missing_field("when"))?,
                    unless: unless.unwrap_or_default(),
                    needs: needs.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_struct("DeduceIn", DEDUCE_KEYS, InVisitor)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InduceIn {
    induce: InduceHeadIn,
    when: Vec<Proposition>,
    #[serde(default)]
    unless: Vec<Proposition>,
    #[serde(default)]
    needs: Vec<String>,
    /// What an effect is called, which a body held before a name was a
    /// fact beside the rule. It is read so that such a rule is still found
    /// and moved, and is no part of the rule read. Read as the text it was:
    /// a strict reading refuses what it skips.
    #[serde(default, rename = "name")]
    _name: Option<String>,
    #[serde(default)]
    trigger: Option<Trigger>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InduceHeadIn {
    #[serde(default)]
    assert: Read,
    #[serde(default)]
    retract: Read,
}

impl Serialize for DeduceDescriptor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        DeduceOut {
            deduce: Spelled(&self.deduce.assert),
            when: &self.deduce.when,
            unless: &self.deduce.unless,
            needs: &self.deduce.needs,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DeduceDescriptor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let DeduceIn {
            deduce,
            when,
            unless,
            needs,
        } = DeduceIn::deserialize(deserializer)?;
        Ok(DeduceDescriptor {
            deduce: Deduce {
                when,
                unless,
                assert: deduce.0,
                needs,
            },
        })
    }
}

impl Serialize for InduceDescriptor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        InduceOut {
            induce: InduceHeadOut {
                assert: Spelled(&self.induce.assert),
                retract: Spelled(&self.induce.retract),
            },
            when: &self.induce.when,
            unless: &self.induce.unless,
            needs: &self.induce.needs,
            trigger: self.induce.label.trigger.as_ref(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for InduceDescriptor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let InduceIn {
            induce,
            when,
            unless,
            needs,
            _name,
            trigger,
        } = InduceIn::deserialize(deserializer)?;
        Ok(InduceDescriptor {
            induce: Induce {
                when,
                unless,
                assert: induce.assert.0,
                retract: induce.retract.0,
                needs,
                label: Label { trigger },
            },
        })
    }
}

/// A canonical body borrowed for its encoding, spelled as
/// [`DeduceDescriptor`] or [`InduceDescriptor`] is, so a body is encoded
/// without copying the rule.
pub(crate) enum Borrowed<'a> {
    Deduce {
        when: Vec<&'a Proposition>,
        unless: Vec<&'a Proposition>,
        assert: &'a [Write],
        needs: &'a [String],
    },
    Induce {
        when: Vec<&'a Proposition>,
        unless: Vec<&'a Proposition>,
        assert: &'a [Write],
        retract: &'a [Write],
        needs: &'a [String],
        label: &'a Label,
    },
}

impl Serialize for Borrowed<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Borrowed::Deduce {
                when,
                unless,
                assert,
                needs,
            } => DeduceOut {
                deduce: Spelled(assert),
                when,
                unless,
                needs,
            }
            .serialize(serializer),
            Borrowed::Induce {
                when,
                unless,
                assert,
                retract,
                needs,
                label,
            } => InduceOut {
                induce: InduceHeadOut {
                    assert: Spelled(assert),
                    retract: Spelled(retract),
                },
                when,
                unless,
                needs,
                trigger: label.trigger.as_ref(),
            }
            .serialize(serializer),
        }
    }
}

impl<'a> Borrowed<'a> {
    /// A body of `kind` making `writes` from `premises`.
    pub(crate) fn new(
        kind: RuleKind,
        writes: &'a Writes,
        premises: &'a [Premise],
        needs: &'a [String],
        label: &'a Label,
    ) -> Self {
        let mut when = Vec::with_capacity(premises.len());
        let mut unless = Vec::new();
        for premise in premises {
            match premise {
                Premise::Assert(proposition) => when.push(proposition),
                Premise::Unless(Negation(proposition)) => unless.push(proposition),
            }
        }
        match kind {
            RuleKind::Deductive => Borrowed::Deduce {
                when,
                unless,
                assert: &writes.assert,
                needs,
            },
            RuleKind::Inductive => Borrowed::Induce {
                when,
                unless,
                assert: &writes.assert,
                retract: &writes.retract,
                needs,
                label,
            },
        }
    }
}

/// The premises of a stored body: `when` asserted, `unless` negated.
pub(crate) fn premises(when: Vec<Proposition>, unless: Vec<Proposition>) -> Vec<Premise> {
    when.into_iter()
        .map(Proposition::conformed)
        .map(Premise::Assert)
        .chain(
            unless
                .into_iter()
                .map(|proposition| Premise::Unless(Negation::not(proposition.conformed()))),
        )
        .collect()
}

/// A body's premises split into `when` and `unless`.
pub(crate) fn split(premises: &[Premise]) -> (Vec<Proposition>, Vec<Proposition>) {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    for premise in premises {
        match premise {
            Premise::Assert(proposition) => when.push(proposition.clone()),
            Premise::Unless(Negation(proposition)) => unless.push(proposition.clone()),
        }
    }
    (when, unless)
}

impl DeduceDescriptor {
    /// The descriptor of a rule concluding `writes` from `premises`.
    pub fn new(writes: Vec<Write>, premises: &[Premise]) -> Self {
        let (when, unless) = split(premises);
        DeduceDescriptor {
            deduce: Deduce {
                when,
                unless,
                assert: writes,
                needs: Vec::new(),
            },
        }
    }

    /// Compile the rule.
    pub fn compile(self) -> Result<DeductiveRule, TypeError> {
        self.compile_undefined()?.defined()
    }

    /// [`compile`](Self::compile), of a rule an engine evaluates and no
    /// branch stores ([`DeductiveRule::unstored`]).
    pub fn compile_unstored(self) -> Result<DeductiveRule, TypeError> {
        self.compile_undefined()
    }

    /// [`compile`](Self::compile), of a rule whose definition is known already
    /// or not taken yet.
    pub(crate) fn compile_undefined(self) -> Result<DeductiveRule, TypeError> {
        let Deduce {
            when,
            unless,
            assert,
            needs,
        } = self.deduce;
        DeductiveRule::undefined(assert, premises(when, unless))?.undefined_needing(needs)
    }

    /// Compile the rule read from a definition, which the caller names it by.
    pub(crate) fn compile_defined(self) -> Result<DeductiveRule, TypeError> {
        let Deduce {
            when,
            unless,
            assert,
            needs,
        } = self.deduce;
        compile_defined::<DeductiveRule>(Writes::asserting(assert), premises(when, unless))?
            .undefined_needing(needs)
    }
}

impl InduceDescriptor {
    /// The descriptor of a rule making `writes` from `premises`.
    pub fn new(writes: Writes, premises: &[Premise]) -> Self {
        let (when, unless) = split(premises);
        InduceDescriptor {
            induce: Induce {
                when,
                unless,
                assert: writes.assert,
                retract: writes.retract,
                needs: Vec::new(),
                label: Label::default(),
            },
        }
    }

    /// Compile the rule.
    pub fn compile(self) -> Result<InductiveRule, TypeError> {
        self.compile_undefined()?.defined()
    }

    /// [`compile`](Self::compile), of a rule whose definition is known already
    /// or not taken yet.
    pub(crate) fn compile_undefined(self) -> Result<InductiveRule, TypeError> {
        let Induce {
            when,
            unless,
            assert,
            retract,
            needs,
            label,
        } = self.induce;
        InductiveRule::undefined(Writes { assert, retract }, premises(when, unless))?
            .undefined_needing(needs)?
            .undefined_labeled(label)
    }

    /// Compile the rule read from a definition, which the caller names it by.
    pub(crate) fn compile_defined(self) -> Result<InductiveRule, TypeError> {
        let Induce {
            when,
            unless,
            assert,
            retract,
            needs,
            label,
        } = self.induce;
        compile_defined::<InductiveRule>(Writes { assert, retract }, premises(when, unless))?
            .undefined_needing(needs)?
            .undefined_labeled(label)
    }
}

#[cfg(test)]
mod tests;
