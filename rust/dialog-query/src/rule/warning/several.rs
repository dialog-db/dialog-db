//! A rule that writes one value under a name and may find several for one
//! entity.
//!
//! The values one match after another writes land in one commit, so none of
//! them is the last: a read of one value shows one, and the others stay stored.
//! A text that says so is refused where it is checked. A rule that is stored
//! already, or that a peer wrote, runs, and this tells of it.
//!
//! The other way round, a rule that counts what it can find one value of says
//! `1` of each, where its author all but certainly meant every one
//! ([`GathersOne`]).

use super::Warning;
use crate::Cardinality;
use crate::attribute::DynamicAttributeQuery;
use crate::attribute::The;
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::formula::query::FormulaQuery;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::reduce::Aggregator;
use crate::rule::{DeductiveRule, InductiveRule};
use crate::term::Term;
use crate::types::{Any, Typed};
use dialog_corpus::is_channel;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::iter;

/// A relation a rule writes as one value, of an entity it may find several
/// values for.
#[derive(Clone, Debug, PartialEq)]
pub struct SeveralWritten {
    /// The relation written.
    pub the: The,
}

impl Display for SeveralWritten {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "several-written: {} is written as one value, and this rule may find several for one \
             entity, so those beyond the last stay stored",
            self.the
        )
    }
}

impl From<SeveralWritten> for Warning {
    fn from(several: SeveralWritten) -> Self {
        Warning::SeveralWritten(several)
    }
}

/// A gather of a rule that has one value to gather for each thing it concludes:
/// the count, the set, the list, the greatest or the least of one.
#[derive(Clone, Debug, PartialEq)]
pub struct GathersOne {
    /// How it gathers.
    pub by: Aggregator,
    /// The relation the value is read from, where a premise reads it.
    pub of: Option<String>,
}

impl Display for GathersOne {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "gathers-one: `{}`", self.by)?;
        if let Some(the) = &self.of {
            write!(f, " of {the}")?;
        }
        f.write_str(" gathers one value at most, as this rule reads one for each thing")
    }
}

impl From<GathersOne> for Warning {
    fn from(one: GathersOne) -> Self {
        Warning::GathersOne(one)
    }
}

/// The variables known to hold one value each.
type Known = BTreeSet<String>;

impl InductiveRule {
    /// Each relation this rule asserts as one value that what it writes to does
    /// not settle: its entity, its layer and its key, what the commands that
    /// fire the rule bring, and what is read as one value of any entity, which
    /// is taken for one. None of a rule that reads a source of rows, or the
    /// entries of a keyed collection as fields of a concept, which is not
    /// judged.
    pub fn several_written(&self) -> Vec<SeveralWritten> {
        let premises: Vec<&Proposition> = (self.analysis().premises())
            .filter_map(|premise| match premise {
                Premise::Assert(read) => Some(read),
                Premise::Unless(_) => None,
            })
            .collect();
        if !premises.iter().all(|read| is_judged(read)) {
            return Vec::new();
        }
        let given: Known = premises.iter().flat_map(|read| given(read)).collect();
        let mut several = Vec::new();
        for write in &self.writes().assert {
            let one = write.attribute.cardinality() == Cardinality::One;
            if !one || write.fold.is_some() {
                continue;
            }
            let mut known = given.clone();
            known.extend(named(&write.of));
            known.extend(write.layer().into_iter().flat_map(named));
            known.extend(write.key.iter().flat_map(named));
            let known = settled(known, &premises);
            if write
                .is
                .variables()
                .iter()
                .any(|name| !known.contains(*name))
            {
                several.push(SeveralWritten {
                    the: write.the().clone(),
                });
            }
        }
        several
    }
}

impl DeductiveRule {
    /// Each `count`, `distinct`, `max` and `min` of this rule and of the steps
    /// that work out what it gathers, where what the group says settles the
    /// value gathered. One that is settled without the group, a constant say, is
    /// none of them. Nor is one of a rule that is not judged, as
    /// [`InductiveRule::several_written`] is not.
    pub fn gathers_one(&self) -> Vec<GathersOne> {
        let rules = iter::once(self).chain(self.steps());
        rules.flat_map(DeductiveRule::gathers_one_itself).collect()
    }

    fn gathers_one_itself(&self) -> Vec<GathersOne> {
        let Some(reduce) = self.reducer() else {
            return Vec::new();
        };
        let premises: Vec<&Proposition> = (self.analysis().premises())
            .filter_map(|premise| match premise {
                Premise::Assert(read) => Some(read),
                Premise::Unless(_) => None,
            })
            .collect();
        if !premises.iter().all(|read| is_judged(read)) {
            return Vec::new();
        }
        let group = settled(reduce.groups.iter().cloned().collect(), &premises);
        let anywhere = settled(Known::new(), &premises);
        (reduce.entries.iter())
            .filter(|entry| {
                matches!(
                    entry.aggregator,
                    Aggregator::Count
                        | Aggregator::CountDistinct
                        | Aggregator::Distinct
                        | Aggregator::List
                        | Aggregator::Max
                        | Aggregator::Min
                )
            })
            .filter_map(|entry| {
                let name = entry.input.name()?;
                let of = (self.analysis().premises()).find_map(|read| super::reads(read, name));
                let mut one = group.contains(name) && !anywhere.contains(name);
                if entry.aggregator == Aggregator::List {
                    // Rows a rule builds, an element of a page say, are how it
                    // shows something only where a value is.
                    let by = entry.by.as_ref().and_then(Term::name);
                    one &= of.is_some() && by.is_none_or(|by| group.contains(by));
                }
                one.then_some(GathersOne {
                    by: entry.aggregator,
                    of,
                })
            })
            .collect()
    }
}

/// Whether what `read` settles can be told.
fn is_judged(read: &Proposition) -> bool {
    match read {
        Proposition::Resolver(_) | Proposition::Shaped(_) => false,
        Proposition::Concept(query) => (query.predicate.with().iter())
            .all(|(_, field)| !matches!(field.the(), The::Collection { .. })),
        _ => true,
    }
}

/// `known`, and every variable `premises` settle from it, again until nothing
/// more is.
fn settled(mut known: Known, premises: &[&Proposition]) -> Known {
    loop {
        let before = known.len();
        for premise in premises {
            let found = settles(premise, &known);
            known.extend(found);
        }
        if known.len() == before {
            return known;
        }
    }
}

/// The name of the variable `term` is, if it is one.
fn named<T: Typed>(term: &Term<T>) -> impl Iterator<Item = String> + use<T> {
    term.name().map(str::to_string).into_iter()
}

fn is_known<T: Typed>(term: &Term<T>, known: &Known) -> bool
where
    Term<T>: PartialEq,
{
    term.is_constant() || term.name().is_some_and(|name| known.contains(name))
}

fn on_channel(layer: Option<&Value>) -> bool {
    matches!(layer, Some(Value::Entity(layer)) if is_channel(layer))
}

/// What `read` gives before anything is known: what a command brings, and what
/// is read as one value of any entity.
fn given(read: &Proposition) -> Vec<String> {
    let of_read = |query: &DynamicAttributeQuery| {
        let command = on_channel(query.layer().as_constant());
        let anyone = query.of().is_blank() && reads_one(query, &Known::new());
        (command, anyone)
    };
    match read {
        Proposition::Attribute(query) => match of_read(query) {
            (true, _) => named(query.of()).chain(named(query.is())).collect(),
            (_, true) => named(query.is()).collect(),
            _ => Vec::new(),
        },
        Proposition::Concept(query) => {
            let this = query.terms.get("this");
            let fields = query.predicate.with();
            // Fields read together are of one entity, which what each holds
            // is found by.
            let anyone = this.is_none_or(Term::is_blank) && fields.iter().count() == 1;
            (fields.iter())
                .filter_map(|(name, field)| {
                    let attribute = field.descriptor();
                    let layer = attribute.layer();
                    let command = on_channel(layer.and_then(Term::as_constant));
                    let one = attribute.cardinality() == Cardinality::One
                        && layer.is_none_or(|layer| layer.name().is_none());
                    (command || anyone && one).then_some((name, command))
                })
                .flat_map(|(name, command)| {
                    let this = this.filter(|_| command);
                    this.into_iter()
                        .chain(query.terms.get(name))
                        .flat_map(named)
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

/// Whether `query` reads one value of an entity that is known.
fn reads_one(query: &DynamicAttributeQuery, known: &Known) -> bool {
    let layer = query.layer();
    query.cardinality() == Cardinality::One
        && is_known(query.the(), known)
        && (layer.is_blank() || is_known(layer, known))
}

/// The variables `premise` settles once those of `known` are.
fn settles(premise: &Proposition, known: &Known) -> Vec<String> {
    let read = |query: &DynamicAttributeQuery| {
        let one = is_known(query.of(), known) && reads_one(query, known);
        named(query.is()).filter(|_| one).collect()
    };
    match premise {
        Proposition::Attribute(query) => read(query),
        Proposition::OptionalAttribute(query) => read(query.query()),
        Proposition::Concept(query) => {
            let keyed = query
                .terms
                .get("this")
                .is_some_and(|of| is_known(of, known));
            let fields = query.predicate.with();
            (fields.iter())
                .filter(|(_, field)| {
                    let attribute = field.descriptor();
                    keyed
                        && attribute.cardinality() == Cardinality::One
                        && attribute
                            .layer()
                            .is_none_or(|layer| layer.is_blank() || is_known(layer, known))
                })
                .filter_map(|(name, _)| query.terms.get(name))
                .flat_map(named)
                .collect()
        }
        Proposition::Formula(formula) => worked_out(formula, known),
        Proposition::Constraint(constraint) => match constraint {
            Constraint::Equality(equality) => {
                let whole = |side: &Pattern| {
                    !side.has_blank() && side.variables().iter().all(|name| known.contains(*name))
                };
                match (whole(&equality.this), whole(&equality.is)) {
                    (true, _) => strings(equality.is.variables()),
                    (_, true) => strings(equality.this.variables()),
                    _ => Vec::new(),
                }
            }
            Constraint::Coalesce(coalesce) => {
                let given = |term: &Term<Any>| term.is_blank() || is_known(term, known);
                let both = given(&coalesce.source) && given(&coalesce.fallback);
                named(&coalesce.is).filter(|_| both).collect()
            }
            Constraint::Partition(partition) => {
                let whole = is_known(partition.of(), known);
                let parts = [partition.matched(), partition.rest()];
                parts
                    .into_iter()
                    .filter(|_| whole)
                    .flat_map(named)
                    .collect()
            }
            _ => Vec::new(),
        },
        Proposition::Resolver(_) | Proposition::Shaped(_) => Vec::new(),
    }
}

fn strings(names: Vec<&str>) -> Vec<String> {
    names.into_iter().map(str::to_string).collect()
}

/// What `formula` gives once its inputs are known. An entity derived from a
/// record is of that record alone, so the entity gives the record; and a key
/// gives the one entry of a collection it names.
fn worked_out(formula: &FormulaQuery, known: &Known) -> Vec<String> {
    match formula {
        FormulaQuery::EntityFrom(query) if is_known(&query.is, known) => {
            return named(&query.of).collect();
        }
        FormulaQuery::AttributeParts(query) if is_known(&query.name, known) => {
            return named(&query.of).collect();
        }
        _ => {}
    }
    let terms = formula.parameters();
    let (inputs, outputs): (Vec<_>, Vec<_>) = (formula.cells().iter())
        .filter_map(|(name, cell)| Some((cell, terms.get(name)?)))
        .partition(|(cell, _)| cell.requirement().is_required());
    let given = |(_, input): &(_, &Term<Any>)| input.is_blank() || is_known(input, known);
    match inputs.iter().all(given) {
        true => outputs
            .into_iter()
            .flat_map(|(_, output)| named(output))
            .collect(),
        false => Vec::new(),
    }
}
