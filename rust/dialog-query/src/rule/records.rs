//! The records a rule puts together from facts of the record's own subject.
//!
//! `(rule (deduce (?task :app/task {:title ?t})) (?task :task/title ?t))` says
//! of each task what its title says. A record stored under `app/task` by hand
//! stands beside what the rule gives, and holds nothing for whoever reads
//! `task/title`. That is allowed and means what it says, so a replica holding
//! one answers with it, and says so (`dialog.rule/bypassed`).

use crate::Term;
use crate::attribute::The;
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::deductive::DeductiveRule;
use crate::rule::write::Write;
use crate::types::Any;

/// The layer a read that names none reads.
const MEMORY: &str = "memory:";

impl DeductiveRule {
    /// The relations under which this rule puts a record together from facts
    /// of the record's own subject. A record that holds nothing says that the
    /// facts read are there. What a rule computes, hands on or folds is no such
    /// record, and neither is one concluded in a layer other than `:memory`.
    pub fn records(&self) -> Vec<&The> {
        let writes = self.writes().map(|writes| writes.assert.as_slice());
        let writes = writes.unwrap_or_default().iter();
        let records = writes.filter(|write| {
            let premises = || self.analysis().premises();
            let record = entries(&write.is).or_else(|| match &write.is {
                Pattern::Term(is) => premises().find_map(|premise| bound(is, premise)),
                _ => None,
            });
            record.is_some_and(|record| {
                premises().any(|premise| puts_together(write, record, premise))
            })
        });
        records.map(|write| write.attribute.the()).collect()
    }
}

/// The entries of the record `is` writes. One that holds nothing is a constant.
fn entries(is: &Pattern) -> Option<&[(Value, Pattern)]> {
    match is {
        Pattern::Map(record) => Some(record.entries()),
        Pattern::Term(Term::Constant(Value::Composite(held))) => {
            (held.is_map() && held.is_empty()).then_some(&[][..])
        }
        _ => None,
    }
}

/// The record `premise` says that `is` is, `(?is = {:title ?title})`.
fn bound<'r>(is: &Term<Any>, premise: &'r Premise) -> Option<&'r [(Value, Pattern)]> {
    let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise else {
        return None;
    };
    let of = |side: &Pattern| matches!(side, Pattern::Term(side) if side.name().is_some() && side.name() == is.name());
    let (one, other) = (&equality.this, &equality.is);
    match (of(one), of(other)) {
        (true, _) => entries(other),
        (_, true) => entries(one),
        _ => None,
    }
}

/// Whether `premise` reads a fact of the subject of `write` that is in `record`,
/// what it writes, or that a record of nothing says is there.
fn puts_together(write: &Write, record: &[(Value, Pattern)], premise: &Premise) -> bool {
    let elsewhere = write.attribute.layer().is_some()
        && (write.attribute.constant_layer()).is_none_or(|layer| layer.as_str() != MEMORY);
    if elsewhere || write.fold.is_some() || write.key.is_some() {
        return false;
    }
    let same = |of: Option<&str>| of.is_some() && of == write.of.name();
    let holds = |read: &Term<Any>| {
        record.is_empty()
            || record.iter().any(|(_, field)| {
                matches!(field, Pattern::Term(field)
                    if field.name().is_some() && field.name() == read.name())
            })
    };
    match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            // The two may be typed apart. A field whose value is `_` is not
            // among the terms.
            same(query.terms.get("this").and_then(Term::name))
                && (record.is_empty()
                    || query
                        .predicate
                        .with()
                        .iter()
                        .filter_map(|(name, _)| query.terms.get(name))
                        .any(holds))
        }
        Premise::Assert(Proposition::OptionalAttribute(read)) => {
            same(read.query().of().name()) && holds(read.is())
        }
        Premise::Assert(Proposition::Attribute(read)) => same(read.of().name()) && holds(read.is()),
        _ => false,
    }
}
