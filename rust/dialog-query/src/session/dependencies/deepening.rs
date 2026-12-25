//! Which cycles of rules make a value deeper each time round.
//!
//! A rule that concludes `{:left ?n}` from `?n` holds what it read one level
//! deeper. Where what it concludes comes back to be read, through whatever
//! rules, and has come out deeper by then, each value the cycle derives gives
//! another. What counts is the whole way round: a cycle where one rule wraps
//! a value and another takes it out again brings back the value it began
//! with.
//!
//! Only maps and lists that rules build and take apart are followed. A value
//! a formula computes is not, as nothing says whether it goes on for ever.
//! What is bound to the rest of a map or a list is not either: it holds less
//! than the whole, so a rule that wraps it again may come to an end. Which
//! keys a map is put together and taken apart under is not compared.

use std::collections::{BTreeMap, HashMap, HashSet};

use super::{Node, ProgramAnalysis, RuleEdges};
use crate::Entity;
use crate::concept::descriptor::ConceptDescriptor;
use crate::constraint::Constraint;
use crate::corpus::Type as ValueType;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::deductive::DeductiveRule;
use crate::term::Term;
use crate::types::Any;

/// A cycle of rules that makes a value deeper each time round.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deepening {
    /// The least relation, by entity, that the value goes through.
    pub relation: Entity,
    /// The concepts of the cycle, sorted.
    pub cycle: Vec<Entity>,
}

/// Whether `rule` puts a value in a map or a list: one that does not makes
/// no value deeper.
pub(super) fn builds(rule: &DeductiveRule) -> bool {
    rule.analysis().premises().any(|premise| match premise {
        Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
            equality.this.is_composite() || equality.is.is_composite()
        }
        _ => false,
    })
}

/// The variables of `pattern` that may hold a map or a list, each with how
/// much deeper the pattern's value is, without those of a rest.
fn depths(pattern: &Pattern) -> Vec<(&str, isize)> {
    fn nests(term: &Term<Any>) -> bool {
        term.kind().is_none_or(|kind| {
            kind.primitive_part().iter().any(|kind| {
                matches!(
                    kind,
                    ValueType::Map
                        | ValueType::List
                        | ValueType::Record
                        | ValueType::CompositeRecord
                )
            })
        })
    }
    fn collect<'p>(pattern: &'p Pattern, depth: isize, found: &mut Vec<(&'p str, isize)>) {
        match pattern {
            Pattern::Term(term) if nests(term) => {
                found.extend(term.name().map(|name| (name, depth)));
            }
            Pattern::Term(_) => {}
            Pattern::Map(map) => {
                for (_, inner) in map.entries() {
                    collect(inner, depth + 1, found);
                }
            }
            Pattern::List(list) => {
                for inner in list.items() {
                    collect(inner, depth + 1, found);
                }
            }
        }
    }
    let mut found = Vec::new();
    collect(pattern, 0, &mut found);
    found
}

/// Where a value stands on its way round.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Place {
    /// In a relation.
    Relation(Entity),
    /// In a variable of a rule.
    Variable(usize, String),
}

/// How values move, each step with how much deeper it leaves them.
#[derive(Default)]
struct Moves {
    places: Vec<Place>,
    known: HashMap<Place, usize>,
    steps: Vec<(usize, usize, isize)>,
}

impl Moves {
    fn place(&mut self, place: Place) -> usize {
        let new = self.places.len();
        *self.known.entry(place.clone()).or_insert_with(|| {
            self.places.push(place);
            new
        })
    }

    fn step(&mut self, from: Place, to: Place, deeper: isize) {
        let step = (self.place(from), self.place(to), deeper);
        self.steps.push(step);
    }

    /// The places of a cycle that leaves a value deeper than it was.
    fn deepening(&self) -> Option<Vec<&Place>> {
        // The deepest each place is reached at, over ever longer ways. Ways
        // longer than there are places go round some cycle, so one that is
        // deeper still goes round a cycle that deepens.
        let mut deepest = vec![0; self.places.len()];
        let mut before = vec![None; self.places.len()];
        let mut last = None;
        for _ in 0..=self.places.len() {
            last = None;
            for (from, to, deeper) in &self.steps {
                let depth = deepest[*from] + deeper;
                if depth > deepest[*to] {
                    deepest[*to] = depth;
                    before[*to] = Some(*from);
                    last = Some(*to);
                }
            }
            last?;
        }
        let mut at = last?;
        for _ in 0..self.places.len() {
            at = before[at]?;
        }
        let start = at;
        let mut round = vec![&self.places[start]];
        loop {
            at = before[at]?;
            if at == start {
                return Some(round);
            }
            round.push(&self.places[at]);
        }
    }
}

/// Each relation `premise` reads for certain, with the pattern its value is
/// bound to.
fn reads(premise: &Premise) -> Vec<(Entity, Pattern)> {
    let query = match premise {
        Premise::Assert(Proposition::Concept(query)) => query.clone(),
        Premise::Assert(Proposition::Attribute(read)) => match read.relation_read() {
            Some((query, _)) => query,
            None => return Vec::new(),
        },
        _ => return Vec::new(),
    };
    let fields = query.predicate.with().iter();
    fields
        .filter_map(|(name, field)| {
            let relation = ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field));
            Some((relation, query.terms.pattern(name)?))
        })
        .collect()
}

/// A cycle among `rules`, all concluding one of `members` of one component,
/// that makes a value deeper each time round.
pub(super) fn deepening(members: &[Node], rules: &[RuleEdges<'_>]) -> Option<Deepening> {
    let inside: HashSet<&Node> = members.iter().collect();
    // By identity, so that the answer does not follow the order the rules
    // were read in. A concept's own rule only selects its fields.
    let sources: BTreeMap<&Entity, &DeductiveRule> = rules
        .iter()
        .filter(|rule| inside.contains(&rule.concept))
        .filter_map(|rule| Some((rule.rule()?, rule.source?)))
        .collect();
    if !sources.values().any(|rule| builds(rule)) {
        return None;
    }
    let is_inside = |relation: &Entity| inside.contains(&Node::Concept(relation.clone()));
    let mut moves = Moves::default();
    for (at, rule) in sources.values().enumerate() {
        let variable = |name: &str| Place::Variable(at, name.to_string());
        let read: Vec<(Entity, Pattern)> = rule.analysis().premises().flat_map(reads).collect();
        // What facts outside of the cycle hold is finitely many values,
        // whatever else binds the variable.
        let settled: HashSet<&str> = read
            .iter()
            .filter(|(relation, _)| !is_inside(relation))
            .flat_map(|(_, pattern)| depths(pattern))
            .map(|(name, _)| name)
            .collect();
        let is_open = |name: &str| !settled.contains(name);
        for (relation, pattern) in read.iter().filter(|(relation, _)| is_inside(relation)) {
            for (name, depth) in depths(pattern) {
                if is_open(name) {
                    let from = Place::Relation(relation.clone());
                    moves.step(from, variable(name), -depth);
                }
            }
        }
        for premise in rule.analysis().premises() {
            match premise {
                Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
                    let (this, is) = (depths(&equality.this), depths(&equality.is));
                    for (one, other) in [(&this, &is), (&is, &this)] {
                        for (from, builds) in one {
                            for (to, takes) in other.iter().filter(|(to, _)| is_open(to)) {
                                moves.step(variable(from), variable(to), builds - takes);
                            }
                        }
                    }
                }
                Premise::Assert(Proposition::Constraint(Constraint::Coalesce(coalesce))) => {
                    let Some(to) = coalesce.is.name().filter(|to| is_open(to)) else {
                        continue;
                    };
                    for from in [&coalesce.source, &coalesce.fallback] {
                        if let Some(from) = from.name() {
                            moves.step(variable(from), variable(to), 0);
                        }
                    }
                }
                _ => {}
            }
        }
        for (name, field) in rule.conclusion().with().iter() {
            let relation = ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field));
            if is_inside(&relation) {
                moves.step(variable(name), Place::Relation(relation), 0);
            }
        }
    }
    let round = moves.deepening()?;
    let relation = round.into_iter().filter_map(|place| match place {
        Place::Relation(relation) => Some(relation),
        Place::Variable(..) => None,
    });
    let mut cycle: Vec<Entity> = members.iter().map(Node::shown).collect();
    cycle.sort();
    cycle.dedup();
    Some(Deepening {
        relation: relation.min()?.clone(),
        cycle,
    })
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::concept::query::ConceptRules;
    use crate::rule::DeduceDescriptor;
    use anyhow::Result;
    use serde_json::{Value as Json, json};

    fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }

    /// `value` under `left` in a map, that many deep.
    fn left(depth: usize, value: Json) -> Json {
        let map = |inner| json!({ "map": [[{ "text:": "left" }, inner]] });
        match depth {
            0 => value,
            _ => json!({ "match": (0..depth).fold(value, |inner, _| map(inner)) }),
        }
    }

    /// A map of `value` under `left`, and of `?rest` beside it.
    fn with_rest(value: Json) -> Json {
        json!({ "match": { "map": [[{ "text:": "left" }, value]], "...": var("rest") } })
    }

    /// The relation the cycle of the rule concluding `is` of `x/v` from
    /// `from` of it makes a value deeper through.
    fn deepens(is: Json, from: Json) -> Result<Option<Entity>> {
        let descriptor: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{ "attribute": { "the": "x/v" }, "of": var("this"), "is": is }],
            "when": [{
                "assert": { "the": { "symbol:": "x/v" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": from }
            }]
        }))?;
        // As a query resolves it: the head into the relation alone.
        let rule = descriptor.compile()?.heads()?.remove(0).rule;
        let concept = rule.conclusion().clone();
        let node = ProgramAnalysis::node(&concept);
        let mut bundle = ConceptRules::new(&concept);
        bundle.install(rule);
        // Each of these is a cycle a rule is set aside over.
        let analysis =
            ProgramAnalysis::analyze_with([(&node, &bundle)], HashSet::from([node.clone()]));
        assert_eq!(analysis.quarantined().len(), 1);
        let deepening =
            ProgramAnalysis::deepening([(&node, &bundle)], &HashSet::from([node.clone()]));
        Ok(deepening.map(|deepening| deepening.relation))
    }

    #[dialog_common::test]
    fn it_sums_the_depth_round_a_cycle() -> Result<()> {
        let relation = Some("on:x/v".parse::<Entity>()?);
        let value = || var("v");
        let list = json!({ "match": { "list": [value()] } });
        for (is, from) in [
            (left(1, value()), value()),
            (list, value()),
            (left(3, value()), left(2, value())),
        ] {
            assert_eq!(deepens(is.clone(), from.clone())?, relation, "{is} {from}");
        }
        for (is, from) in [
            (value(), value()),
            (value(), left(1, value())),
            (left(2, value()), left(2, value())),
            (with_rest(value()), with_rest(value())),
            (left(1, var("rest")), with_rest(value())),
        ] {
            assert_eq!(deepens(is.clone(), from.clone())?, None, "{is} {from}");
        }
        Ok(())
    }

    /// A value of a type that is no map and no list is put in one once.
    #[dialog_common::test]
    fn it_follows_no_scalar() -> Result<()> {
        let number = serde_json::to_value(Term::<i64>::var("v"))?;
        assert_eq!(deepens(left(1, var("v")), number)?, None);
        Ok(())
    }
}
