//! Renaming the variables of a rule body.
//!
//! A head binds its body by variable name, so re-heading a rule onto a
//! concept whose operands are named differently means renaming the
//! body's variables to the new operand names, and renaming any body
//! variable the new names would capture out of the way first.

use std::collections::{BTreeMap, BTreeSet};

use crate::attribute::query::AttributeQuery;
use crate::concept::query::ConceptQuery;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::optional::OptionalAttributeQuery;
use crate::parameters::Parameters;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::stated::Held;
use crate::term::Term;
use crate::types::Typed;

/// A map from variable names to the names that replace them.
pub type Rename = BTreeMap<String, String>;

/// What a pass over a body does to its named variables.
enum Renaming<'a> {
    /// Rename each per the map, in every premise.
    To(&'a Rename),
    /// Make each of these a blank, in the premises that read facts.
    Blank(&'a BTreeSet<String>),
    /// Take off each the bound its type states.
    Unbounded(&'a Held),
}

/// Every named variable the premises mention.
pub fn variables(premises: &[Premise]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for premise in premises {
        // The variables inside a map or a list of terms are
        // the premise's own; the variable standing for the whole is not
        // one anybody wrote.
        let parameters = premise.parameters();
        if parameters.has_shapes() {
            for term in parameters.leaves() {
                if let Some(name) = term.name() {
                    names.insert(name.to_string());
                }
            }
        } else {
            for (_, term) in parameters.iter() {
                if let Some(name) = term.name() {
                    names.insert(name.to_string());
                }
            }
        }
    }
    names
}

/// A variable name derived from `base` that neither `taken` nor the
/// targets of `map` use.
pub(crate) fn fresh_name(base: &str, taken: &BTreeSet<String>, map: &Rename) -> String {
    let mut counter = 1usize;
    loop {
        let candidate = format!("{base}~{counter}");
        if !taken.contains(&candidate) && !map.values().any(|value| *value == candidate) {
            return candidate;
        }
        counter += 1;
    }
}

/// Rename the variables of each premise per `map`, leaving every other
/// term untouched. Names absent from the map are unchanged, and every
/// renaming applies simultaneously: a map swapping two names swaps
/// them.
pub fn rename_premises(premises: &[Premise], map: &Rename) -> Result<Vec<Premise>, TypeError> {
    if map.is_empty() {
        return Ok(premises.to_vec());
    }
    change_premises(premises, &Renaming::To(map))
}

/// Make each variable in `names` a blank where a premise reads facts
/// (a concept, an attribute, an optional attribute), inside `unless`
/// too. A formula, a resolver and a constraint keep their names: a
/// blank there would not mean what the name meant.
pub(crate) fn blank_premises(
    premises: &[Premise],
    names: &BTreeSet<String>,
) -> Result<Vec<Premise>, TypeError> {
    if names.is_empty() {
        return Ok(premises.to_vec());
    }
    change_premises(premises, &Renaming::Blank(names))
}

fn change_premises(premises: &[Premise], map: &Renaming<'_>) -> Result<Vec<Premise>, TypeError> {
    premises
        .iter()
        .map(|premise| {
            Ok(match premise {
                Premise::Assert(proposition) => {
                    Premise::Assert(rename_proposition(proposition, map)?)
                }
                Premise::Unless(Negation(proposition)) => {
                    Premise::Unless(Negation(rename_proposition(proposition, map)?))
                }
            })
        })
        .collect()
}

/// `proposition` with the bound each of its terms states taken off it, into
/// `held`.
pub(crate) fn change_terms(
    proposition: &Proposition,
    held: &Held,
) -> Result<Proposition, TypeError> {
    rename_proposition(proposition, &Renaming::Unbounded(held))
}

fn rename_proposition(
    proposition: &Proposition,
    map: &Renaming<'_>,
) -> Result<Proposition, TypeError> {
    Ok(match proposition {
        Proposition::Concept(query) => Proposition::Concept(ConceptQuery {
            terms: rename_parameters(&query.terms, map),
            predicate: query.predicate.clone(),
        }),
        Proposition::Attribute(query) => {
            let renamed = AttributeQuery::new(
                change_term(query.the(), map),
                change_term(query.of(), map),
                change_term(query.is(), map),
                change_term(query.cause(), map),
                Some(query.cardinality()),
            )
            .with_layer(change_term(query.layer(), map))
            .with_deduced(change_term(query.deduced(), map));
            Proposition::Attribute(Box::new(match query.ranking() {
                Some(pick) => renamed.ranked(pick.clone()),
                None => renamed,
            }))
        }
        Proposition::OptionalAttribute(query) => {
            let inner = query.query();
            let renamed = OptionalAttributeQuery::new(
                change_term(inner.the(), map),
                change_term(inner.of(), map),
                change_term(inner.is(), map),
                change_term(inner.cause(), map),
                Some(inner.cardinality()),
            )
            .with_layer(change_term(inner.layer(), map))
            .with_deduced(change_term(inner.deduced(), map));
            Proposition::OptionalAttribute(Box::new(match inner.ranking() {
                Some(pick) => renamed.ranked(pick.clone()),
                None => renamed,
            }))
        }
        // A shaped formula keeps its names as a formula does; a shaped
        // read's are blanked as a read's are, inside its pattern too,
        // where a variable used once takes the value apart and binds
        // nothing.
        Proposition::Shaped(shaped) if shaped.is_formula() && matches!(map, Renaming::Blank(_)) => {
            proposition.clone()
        }
        Proposition::Shaped(shaped) => {
            Proposition::Shaped(Box::new(shaped.map_terms(&|term| change_term(term, map))?))
        }
        Proposition::Formula(_) | Proposition::Resolver(_) | Proposition::Constraint(_)
            if matches!(map, Renaming::Blank(_)) =>
        {
            proposition.clone()
        }
        // Formulas, resolvers and constraints rebuild from their own
        // parameter maps, so a constant never leaves its typed form.
        Proposition::Formula(formula) => Proposition::Formula(
            formula.with_parameters(rename_parameters(&formula.parameters(), map))?,
        ),
        Proposition::Resolver(resolver) => Proposition::Resolver(Box::new(
            resolver.with_parameters(&rename_parameters(&resolver.parameters(), map)),
        )),
        Proposition::Constraint(constraint) => Proposition::Constraint(
            constraint.with_parameters(&rename_parameters(&constraint.parameters(), map)),
        ),
    })
}

fn rename_parameters(parameters: &Parameters, map: &Renaming<'_>) -> Parameters {
    parameters.map_terms(|term| change_term(term, map))
}

pub(crate) fn rename_term<T>(term: &Term<T>, map: &Rename) -> Term<T>
where
    T: Typed,
    <T as Typed>::Descriptor: Clone,
    Term<T>: Clone,
{
    change_term(term, &Renaming::To(map))
}

fn change_term<T>(term: &Term<T>, map: &Renaming<'_>) -> Term<T>
where
    T: Typed,
    <T as Typed>::Descriptor: Clone,
    Term<T>: Clone,
{
    let Term::Variable { name, descriptor } = term else {
        return term.clone();
    };
    let Some(name) = name else {
        // A blank has no name to change, and may state a bound.
        return match map {
            Renaming::Unbounded(held) => held.take(term),
            Renaming::To(_) | Renaming::Blank(_) => term.clone(),
        };
    };
    match map {
        Renaming::Unbounded(held) => held.take(term),
        Renaming::To(map) => match map.get(name.as_ref()) {
            Some(renamed) => Term::Variable {
                name: Some(renamed.as_str().into()),
                descriptor: descriptor.clone(),
            },
            None => term.clone(),
        },
        Renaming::Blank(names) if names.contains(name.as_ref()) => Term::Variable {
            name: None,
            descriptor: descriptor.clone(),
        },
        Renaming::Blank(_) => term.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cardinality;
    use crate::attribute::Relation;
    use crate::selective::{Ranking, Selective};
    use crate::types::Entity;

    /// A read that elects its cell's claim by a ranking (the read a
    /// `max` field makes) keeps that ranking when its variables are
    /// renamed, as when a rule is re-headed onto a concept whose operands
    /// are named differently. Losing it would elect the claim by standing
    /// alone, the ordinary election, and not by the ranking.
    #[test]
    fn it_keeps_a_reads_ranking_through_a_rename() -> anyhow::Result<()> {
        let ranked = AttributeQuery::new(
            Term::from("doc/rank".parse::<Relation>()?),
            Term::<Entity>::var("doc"),
            Term::var("rank"),
            Term::blank(),
            Some(Cardinality::One),
        )
        .ranked(Ranking::new(Selective::Max, Vec::new()));
        let premises = vec![Premise::Assert(Proposition::Attribute(Box::new(ranked)))];
        let map = Rename::from([("rank".to_string(), "score".to_string())]);

        let renamed = rename_premises(&premises, &map)?;

        let [Premise::Assert(Proposition::Attribute(query))] = renamed.as_slice() else {
            panic!("one attribute read, renamed: {renamed:?}");
        };
        assert_eq!(query.is().name(), Some("score"));
        assert_eq!(
            query.ranking(),
            Some(&Ranking::new(Selective::Max, Vec::new()))
        );
        Ok(())
    }
}
