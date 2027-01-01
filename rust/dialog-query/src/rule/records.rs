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
            let record = match &write.is {
                Pattern::Term(is) if is.name().is_some() => {
                    premises().find_map(|premise| bound(is, premise))
                }
                is => fields(is),
            };
            record.is_some_and(|record| {
                premises().any(|premise| puts_together(write, record, premise))
            })
        });
        records.map(|write| write.attribute.the()).collect()
    }
}

/// The fields of the record `is` is, if it is one. A record written out holds no
/// variable, so of one that is there only that it holds nothing matters.
fn fields(is: &Pattern) -> Option<&[(Value, Pattern)]> {
    match is {
        Pattern::Map(record) => Some(record.entries()),
        Pattern::Term(Term::Constant(Value::Composite(record)))
            if record.is_map() && record.is_empty() =>
        {
            Some(&[])
        }
        _ => None,
    }
}

/// The fields of the record `premise` says that `is` is,
/// `(?is = {:title ?title})`.
fn bound<'r>(is: &Term<Any>, premise: &'r Premise) -> Option<&'r [(Value, Pattern)]> {
    let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise else {
        return None;
    };
    let of = |side: &Pattern| matches!(side, Pattern::Term(side) if side.name().is_some() && side.name() == is.name());
    match (&equality.this, &equality.is) {
        (side, record) | (record, side) if of(side) => fields(record),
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
            // The variable is the subject's, whichever of the two says its type.
            same(query.terms.get("this").and_then(Term::name))
                && query.predicate.with().iter().any(|(name, _)| {
                    // One whose value nothing asks for has no term.
                    let read = query.terms.get(name);
                    read.map_or(record.is_empty(), holds)
                })
        }
        Premise::Assert(Proposition::OptionalAttribute(read)) => {
            same(read.query().of().name()) && holds(read.is())
        }
        Premise::Assert(Proposition::Attribute(read)) => same(read.of().name()) && holds(read.is()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::DeductiveRule;
    use crate::rule::DeduceDescriptor;
    use anyhow::Result;
    use serde_json::json;

    /// A record of nothing says that a fact is there whose value no variable
    /// takes, in one layer or in any: the rule that puts it together is known
    /// as one that does, as it is written and as it is stored.
    #[dialog_common::test]
    fn it_knows_a_record_of_nothing_by_a_fact_whose_value_is_not_asked_for() -> Result<()> {
        let of = json!({ "?": { "name": "this" } });
        for layer in [
            None,
            Some(json!({ "?": {} })),
            Some(json!({ "?": { "name": "in" } })),
        ] {
            let mut read = json!({
                "assert": { "the": { "symbol:": "d.list/song" }, "cardinality": "one" },
                "where": { "of": of, "is": { "?": {} } }
            });
            if let Some(layer) = &layer {
                read["where"]["in"] = layer.clone();
            }
            let rule: DeduceDescriptor = serde_json::from_value(json!({
                "deduce": [{ "attribute": { "the": "d.app/list" }, "of": of, "is": { "match": { "map": [] } } }],
                "when": [read]
            }))?;
            let written = rule.compile()?.defined()?;
            let stored = DeductiveRule::restore(&written.stored())?;
            for (rule, how) in [(&written, "written"), (&stored, "stored")] {
                let premises: Vec<_> = rule
                    .analysis()
                    .premises()
                    .map(ToString::to_string)
                    .collect();
                assert_eq!(
                    rule.records().len(),
                    1,
                    "{how}, {layer:?}: {premises:?} {:?}",
                    rule.writes()
                );
            }
        }
        Ok(())
    }
}
