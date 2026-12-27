//! What the check says of a rule kept as a shape, which no commit stores
//! (#2041): that it is not stored, why, and what to write where a rule that
//! is stored gives the same.
//!
//! It is of the rule as its author wrote it, before the values of the rules
//! it reads are put in its own.

use std::collections::{BTreeMap, BTreeSet};

use super::spread::{self, Gather};
use super::{Shaped, names};
use crate::phase::primitive::{Definition, Fact, Premise, Selector, The};
use crate::syntax::Syntax;

/// What is said of `definition`, a rule of `relation` whose value is `value`,
/// beside the kept rules `shapes`.
pub(crate) fn said(
    relation: &str,
    definition: &Definition,
    value: &Syntax,
    shapes: &BTreeMap<String, Shaped>,
) -> String {
    let repeats = spread::all(value);
    let folds: BTreeSet<&str> = (repeats.iter())
        .filter_map(|repeat| Gather::of(repeat))
        .map(Gather::word)
        .collect();
    let lists = repeats.iter().any(|repeat| Gather::of(repeat).is_none());
    let reads: BTreeSet<&str> = facts(definition)
        .filter_map(|fact| match &fact.the {
            The::Attribute(read) if shapes.contains_key(read) => Some(read.as_str()),
            _ => None,
        })
        .collect();

    let mut because = Vec::new();
    if folds.contains("count") {
        because.push("its value holds a count inside a record or a list".to_string());
    }
    if folds.contains("distinct") {
        because.push("its value holds a set of what it matches inside a record or a list".into());
    }
    if lists {
        because.push("its value holds a list with an item for each match".into());
    }
    because.extend(
        reads
            .iter()
            .map(|read| format!("it reads {read}, which is not stored")),
    );
    if because.is_empty() {
        because.push("its value holds markup".into());
    }

    let mut said = format!(
        "this rule of {relation} is not stored: {}. It answers in this program until it stops. \
         Another device finds nothing of what it concludes, and neither does this one after a \
         restart, until the rule is defined there again",
        because.join(", and ")
    );
    let premises = !lists
        && reads.is_empty()
        && !folds.is_empty()
        && (repeats.iter()).all(|repeat| in_a_premise(repeat, definition));
    if premises {
        let shown = |word: &str| if word == "count" { "?many" } else { "?all" };
        let written: Vec<String> = (folds.iter())
            .map(|word| format!("`(?of :relation* ({word} {}))`", shown(word)))
            .collect();
        let shown: Vec<&str> = folds.iter().map(|word| shown(word)).collect();
        said.push_str(&format!(
            ". Fold in the premise that reads the values instead, {}, of every value the claim \
             takes, and show {} in the record: that rule is stored",
            written.join(" and "),
            shown.join(" and ")
        ));
    }
    said
}

/// The facts `definition` reads.
fn facts(definition: &Definition) -> impl Iterator<Item = &Fact> {
    let premises = definition.when.iter().chain(&definition.unless);
    premises.filter_map(|premise| match premise {
        Premise::Fact(fact) => Some(&**fact),
        _ => None,
    })
}

/// Whether what `repeat` folds can be folded where it is read: it is the
/// whole of one relation of the head's own subject, and nothing else
/// reads it. The advice names no layer, so neither does the read.
fn in_a_premise(repeat: &Syntax, definition: &Definition) -> bool {
    let Some((Syntax::Variable(folded), None)) = spread::parts(repeat) else {
        return false;
    };
    let [head] = definition.assert.as_slice() else {
        return false;
    };
    let mentions = (definition.when.iter().chain(&definition.unless))
        .filter(|premise| names(&premise.form()).contains(folded));
    let mentions: Vec<&Premise> = mentions.collect();
    let [Premise::Fact(fact)] = mentions.as_slice() else {
        return false;
    };
    let value = crate::phase::typed(&fact.is).map_or(&fact.is, |(_, value)| value);
    fact.of == head.of
        && fact.selector == Selector::Many
        && fact.layer.as_label() == Some(crate::primitive::MEMORY)
        && matches!(fact.the, The::Attribute(_))
        && matches!(value, Syntax::Variable(value) if value == folded)
        && definition.when.contains(mentions[0])
}
