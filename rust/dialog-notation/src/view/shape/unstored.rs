//! What the check says of a rule kept as a shape, which no commit stores
//! (#2041): that it is not stored, why, and what to write where a rule that
//! is stored gives the same.
//!
//! It is of the rule as its author wrote it, before the values of the rules
//! it reads are put in its own.

use std::collections::{BTreeMap, BTreeSet};

use super::spread::{self, Gather};
use super::{Shaped, names};
use crate::phase::Relations;
use crate::phase::primitive::{Definition, Fact, Premise, Selector, The};
use crate::syntax::Syntax;

/// What an author can write in place of a rule that is not stored: its folds
/// in the premises that read their values.
#[derive(Clone, Debug, PartialEq)]
pub struct Advice {
    /// The sentence said after what [`said`] says.
    said: String,
    /// Each relation whose values are folded and read as a type, with the
    /// type: a fold in a premise takes every value the claim does, so it is
    /// the same rule only where the claim is of that type.
    reads: Vec<(String, String)>,
}

impl Advice {
    /// The advice, where the rule it tells of answers as the one written.
    pub(crate) fn holding(&self, relations: &Relations) -> Option<&str> {
        let of_its_claims = |(relation, kind): &(String, String)| {
            let claims = relations.kept_under(relation);
            !claims.is_empty()
                && claims.iter().all(|claim| {
                    let form = claim.value.form();
                    match &form {
                        Syntax::Reference(word) if word == "keyword" => kind == "entity",
                        Syntax::Reference(word) => word == kind,
                        _ => false,
                    }
                })
        };
        self.reads
            .iter()
            .all(of_its_claims)
            .then_some(self.said.as_str())
    }
}

/// What is said of `definition`, a rule of `relation` whose value is `value`,
/// beside the kept rules `shapes`.
pub(crate) fn said(
    relation: &str,
    definition: &Definition,
    value: &Syntax,
    shapes: &BTreeMap<String, Shaped>,
) -> (String, Option<Advice>) {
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

    let said = format!(
        "this rule of {relation} is not stored: {}. It answers in this program until it stops. \
         Another device finds nothing of what it concludes, and neither does this one after a \
         restart, until the rule is defined there again",
        because.join(", and ")
    );
    if lists || !reads.is_empty() || folds.is_empty() {
        return (said, None);
    }
    let Some(reads) = (repeats.iter())
        .map(|repeat| in_a_premise(repeat, definition))
        .collect::<Option<Vec<_>>>()
    else {
        return (said, None);
    };
    let shown = |word: &str| if word == "count" { "?many" } else { "?all" };
    let written: Vec<String> = (folds.iter())
        .map(|word| format!("`(?of :relation* ({word} {}))`", shown(word)))
        .collect();
    let shown: Vec<&str> = folds.iter().map(|word| shown(word)).collect();
    let advice = Advice {
        said: format!(
            ". Fold in the premise that reads the values instead, {}, and show {} in the \
             record: that rule is stored",
            written.join(" and "),
            shown.join(" and ")
        ),
        reads: reads.into_iter().flatten().collect(),
    };
    (said, Some(advice))
}

/// The facts `definition` reads.
fn facts(definition: &Definition) -> impl Iterator<Item = &Fact> {
    let premises = definition.when.iter().chain(&definition.unless);
    premises.filter_map(|premise| match premise {
        Premise::Fact(fact) => Some(&**fact),
        _ => None,
    })
}

/// The relation and the type that what `repeat` folds is read as, or `None` where
/// it is read as no type, if it can be folded where it is read: it is the
/// whole of one relation of the head's own subject, and nothing else reads
/// it. The advice names no layer, so neither does the read.
fn in_a_premise(repeat: &Syntax, definition: &Definition) -> Option<Option<(String, String)>> {
    let Some((Syntax::Variable(folded), None)) = spread::parts(repeat) else {
        return None;
    };
    let [head] = definition.assert.as_slice() else {
        return None;
    };
    let mut mentions = (definition.when.iter().chain(&definition.unless))
        .filter(|premise| names(&premise.form()).contains(folded));
    let (Some(premise), None) = (mentions.next(), mentions.next()) else {
        return None;
    };
    let Premise::Fact(fact) = premise else {
        return None;
    };
    let The::Attribute(relation) = &fact.the else {
        return None;
    };
    // One of a few cases is narrower than any claim's type.
    if crate::phase::listing(&fact.is).is_some() {
        return None;
    }
    let (kind, value) = match crate::phase::typed(&fact.is) {
        Some((kind, value)) => (Some((relation.clone(), kind.to_string())), value),
        None => (None, &fact.is),
    };
    let whole = fact.of == head.of
        && fact.selector == Selector::Many
        && fact.layer.as_label() == Some(crate::primitive::MEMORY)
        && matches!(value, Syntax::Variable(value) if value == folded)
        && definition.when.contains(premise);
    whole.then_some(kind)
}
