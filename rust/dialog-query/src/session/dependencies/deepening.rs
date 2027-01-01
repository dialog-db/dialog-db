//! Which cycles of rules make a value deeper each time round.
//!
//! A rule that concludes `{:left ?n}` from `?n` holds what it read one level
//! deeper. Where what it concludes comes back to be read, through whatever
//! rules, and has come out deeper by then, each value the cycle derives gives
//! another. What counts is the whole way round: a cycle where one rule wraps
//! a value and another takes it out again brings back the value it began
//! with.
//!
//! Only maps, lists and sets that rules build and take apart are followed. A value
//! a formula computes is not, as nothing says whether it goes on for ever.
//! What is bound to the rest of a map, a list or a set is not either: it holds less
//! than the whole, so a rule that wraps it again may come to an end. Which
//! keys a map is put together and taken apart under is not compared, so a
//! cycle found here may come to an end after a round.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::{Node, ProgramAnalysis, RuleEdges, components};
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

/// Rules that move values round, and by some way round leave one deeper.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deepening {
    /// The relations the values go through.
    pub cycle: BTreeSet<Entity>,
    /// The rules that move them.
    pub rules: BTreeSet<Entity>,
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

/// Whether a value of `kind` is a map, a list or the like.
fn is_nested(kind: &ValueType) -> bool {
    matches!(
        kind,
        ValueType::Composite
            | ValueType::Map
            | ValueType::Tuple
            | ValueType::List
            | ValueType::Record
            | ValueType::CompositeRecord
    )
}

/// Whether `term`, as it is typed where it stands, may hold a map or a list.
fn nests(term: &Term<Any>) -> bool {
    term.kind()
        .is_none_or(|kind| kind.primitive_part().iter().any(|kind| is_nested(&kind)))
}

/// The variables of `pattern` whose types, as they stand in it, hold no map
/// and no list.
fn flat(pattern: &Pattern) -> Vec<&str> {
    let mut found = Vec::new();
    match pattern {
        Pattern::Term(term) if !nests(term) => found.extend(term.name()),
        Pattern::Term(_) => {}
        Pattern::Map(map) => {
            for (_, inner) in map.entries() {
                found.extend(flat(inner));
            }
        }
        Pattern::List(list) => {
            for inner in list.items() {
                found.extend(flat(inner));
            }
        }
        // A variable of a run holds a set, whatever its type says of a member.
        Pattern::Set(set) => {
            for part in set.parts().iter().filter(|part| !part.is_run()) {
                found.extend(flat(part.pattern()));
            }
        }
    }
    found
}

/// The variables of `pattern` that may hold a map or a list, each with how
/// much deeper the pattern's value is, without those of a rest.
fn depths(pattern: &Pattern) -> Vec<(&str, isize)> {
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
            Pattern::Set(set) => {
                for part in set.parts() {
                    match (part.is_run(), part.pattern()) {
                        (true, Pattern::Term(_)) => {}
                        // A variable of a run holds the set of what the
                        // members hold there: one level is its own.
                        (true, every) => collect(every, depth, found),
                        (false, one) => collect(one, depth + 1, found),
                    }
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

    /// The places that values go round among, each set of them once, where
    /// some way round leaves a value deeper than it was.
    fn deepening(&self) -> Vec<Vec<&Place>> {
        let mut out = vec![Vec::new(); self.places.len()];
        for (from, to, _) in &self.steps {
            out[*from].push(*to);
        }
        let component = components(&out);
        let mut within: BTreeMap<usize, Vec<&(usize, usize, isize)>> = BTreeMap::new();
        for step in &self.steps {
            if component[step.0] == component[step.1] {
                within.entry(component[step.0]).or_default().push(step);
            }
        }
        within
            .into_iter()
            .filter(|(_, steps)| self.deepens(steps))
            .map(|(at, _)| {
                let places = self.places.iter().zip(&component);
                let here = places.filter(|(_, component)| **component == at);
                here.map(|(place, _)| place).collect()
            })
            .collect()
    }

    /// Whether some way round `steps` leaves a value deeper: whether ever
    /// longer ways keep reaching some place deeper. A way longer than there
    /// are places goes round, so one deeper still went round deepening.
    fn deepens(&self, steps: &[&(usize, usize, isize)]) -> bool {
        let mut deepest = vec![0; self.places.len()];
        for _ in 0..=steps.len() {
            let mut moved = false;
            for (from, to, deeper) in steps {
                let depth = deepest[*from] + deeper;
                if depth > deepest[*to] {
                    deepest[*to] = depth;
                    moved = true;
                }
            }
            if !moved {
                return false;
            }
        }
        true
    }
}

/// Each relation `premise` reads, for certain or if it is there, with the pattern its value is
/// bound to, and whether it reads values of a type that holds no map and no list.
fn reads(premise: &Premise) -> Vec<(Entity, Pattern, bool)> {
    let query = match premise {
        Premise::Assert(Proposition::Concept(query)) => query.clone(),
        Premise::Assert(Proposition::Attribute(read)) => match read.relation_read() {
            Some((query, _)) => query,
            None => return Vec::new(),
        },
        Premise::Assert(Proposition::OptionalAttribute(read)) => {
            match read.query().relation_read() {
                Some((query, _)) => query,
                None => return Vec::new(),
            }
        }
        _ => return Vec::new(),
    };
    let fields = query.predicate.with().iter();
    fields
        .filter_map(|(name, field)| {
            let relation = ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field));
            let is_flat = field.content_type().is_some_and(|kind| !is_nested(&kind));
            Some((relation, query.terms.pattern(name)?, is_flat))
        })
        .collect()
}

/// The cycles among `rules`, all concluding one of `members` of one
/// component, that by some way round make a value deeper.
pub(super) fn deepening<'r, 'a: 'r>(
    members: &[Node],
    rules: impl IntoIterator<Item = &'r RuleEdges<'a>>,
) -> Vec<Deepening> {
    let inside: HashSet<&Node> = members.iter().collect();
    // By identity, so that the answer does not follow the order the rules
    // were read in. A concept's own rule only selects its fields.
    let sources: BTreeMap<&Entity, &DeductiveRule> = rules
        .into_iter()
        .filter(|rule| inside.contains(&rule.concept))
        .filter_map(|rule| Some((rule.rule()?, rule.source?)))
        .collect();
    if !sources.values().any(|rule| builds(rule)) {
        return Vec::new();
    }
    let is_inside = |relation: &Entity| inside.contains(&Node::Concept(relation.clone()));
    let mut moves = Moves::default();
    for (at, rule) in sources.values().enumerate() {
        let variable = |name: &str| Place::Variable(at, name.to_string());
        let read: Vec<(Entity, Pattern, bool)> =
            rule.analysis().premises().flat_map(reads).collect();
        // What facts outside of the cycle hold is finitely many values, and
        // so is what the rule says itself, whatever else binds the variable.
        let mut settled: HashSet<&str> = HashSet::new();
        for (relation, pattern, is_flat) in &read {
            match is_inside(relation) && !is_flat {
                true => settled.extend(flat(pattern)),
                false => settled.extend(pattern.variables()),
            }
        }
        for premise in rule.analysis().premises() {
            if let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) =
                premise
            {
                let (this, is) = (&equality.this, &equality.is);
                // A rule may say the type of a variable in one of the places
                // the variable stands in, and the variable is of it in all.
                settled.extend(flat(this).into_iter().chain(flat(is)));
                for (one, other) in [(this, is), (is, this)] {
                    if one.is_constant() {
                        settled.extend(other.variables());
                    }
                }
            }
        }
        let is_open = |name: &str| !settled.contains(name);
        for (relation, pattern, _) in read.iter().filter(|(relation, ..)| is_inside(relation)) {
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
    let named: Vec<&Entity> = sources.keys().copied().collect();
    let found = moves.deepening().into_iter().map(|places| {
        let mut deepening = Deepening {
            cycle: BTreeSet::new(),
            rules: BTreeSet::new(),
        };
        for place in places {
            match place {
                Place::Relation(relation) => deepening.cycle.insert(relation.clone()),
                Place::Variable(at, _) => deepening.rules.insert(named[*at].clone()),
            };
        }
        deepening
    });
    found.collect()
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

    /// `value` alone in a tuple, as a part of a pattern.
    fn tuple(value: Json) -> Json {
        json!({ "tuple": [value] })
    }

    /// A set with `value` in it, or, for a `run`, with every member that
    /// fits it.
    fn set(value: Json, run: bool) -> Json {
        json!({ "match": match run {
            true => json!({ "set": [], "runs": [value] }),
            false => json!({ "members": [value] }),
        } })
    }

    /// A map of `value` under `left`, and of `?rest` beside it.
    fn with_rest(value: Json) -> Json {
        json!({ "match": { "map": [[{ "text:": "left" }, value]], "...": var("rest") } })
    }

    /// The relations the cycle of the rule concluding `is` of `x/v` from
    /// `from` of it, and from `beside`, makes a value deeper through: the same
    /// whether the rule reads the relation or its concept.
    fn deepens_beside(is: Json, from: Json, beside: &[Json]) -> Result<Vec<Entity>> {
        let relation = json!({
            "assert": { "the": { "symbol:": "x/v" }, "cardinality": "one" },
            "where": { "of": var("this"), "is": from }
        });
        let concept = json!({
            "assert": { "with": { "held": { "the": "x/v", "cardinality": "one" } } },
            "where": { "this": var("this"), "held": from }
        });
        let found = deepens_reading(is.clone(), relation, beside)?;
        assert_eq!(deepens_reading(is, concept, beside)?, found);
        Ok(found)
    }

    fn deepens_reading(is: Json, read: Json, beside: &[Json]) -> Result<Vec<Entity>> {
        let mut when = vec![read];
        when.extend(beside.iter().cloned());
        let descriptor: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{ "attribute": { "the": "x/v" }, "of": var("this"), "is": is }],
            "when": when
        }))?;
        // As a query resolves it: the head into the relation alone.
        let rule = descriptor.compile()?.heads()?.remove(0).rule;
        let concept = rule.conclusion().clone();
        let id = rule.compiled_identity().expect("an installed rule has one");
        let node = ProgramAnalysis::node(&concept);
        let mut bundle = ConceptRules::new(&concept);
        bundle.install(rule);
        let deepening =
            ProgramAnalysis::deepening([(&node, &bundle)], &HashSet::from([node.clone()]));
        let analysis =
            ProgramAnalysis::analyze_with([(&node, &bundle)], HashSet::from([node.clone()]));
        for found in &deepening {
            assert_eq!(found.rules, BTreeSet::from([id.clone()]));
            assert_eq!(analysis.quarantined().len(), 1, "reads set it aside");
        }
        Ok(deepening
            .into_iter()
            .flat_map(|found| found.cycle)
            .collect())
    }

    fn deepens(is: Json, from: Json) -> Result<Vec<Entity>> {
        deepens_beside(is, from, &[])
    }

    #[dialog_common::test]
    fn it_sums_the_depth_round_a_cycle() -> Result<()> {
        let relation = vec!["on:x/v".parse::<Entity>()?];
        let value = || var("v");
        let list = json!({ "match": { "list": [value()] } });
        for (is, from) in [
            (left(1, value()), value()),
            (list, value()),
            (left(3, value()), left(2, value())),
            (set(value(), false), value()),
            (set(tuple(value()), true), value()),
        ] {
            assert_eq!(deepens(is.clone(), from.clone())?, relation, "{is} {from}");
        }
        for (is, from) in [
            (value(), value()),
            (value(), left(1, value())),
            (left(2, value()), left(2, value())),
            (with_rest(value()), with_rest(value())),
            (left(1, var("rest")), with_rest(value())),
            (set(value(), false), left(1, value())),
            (set(value(), true), set(tuple(value()), true)),
        ] {
            assert_eq!(
                deepens(is.clone(), from.clone())?,
                Vec::<Entity>::new(),
                "{is} {from}"
            );
        }
        Ok(())
    }

    /// A value of a type that is no map and no list is put in one once.
    #[dialog_common::test]
    fn it_follows_no_scalar() -> Result<()> {
        let number = serde_json::to_value(Term::<i64>::var("v"))?;
        assert_eq!(deepens(left(1, var("v")), number)?, Vec::<Entity>::new());
        Ok(())
    }

    /// Facts of a relation off the cycle bound the value, whatever type
    /// they are read under, and so does the rule itself.
    #[dialog_common::test]
    fn it_follows_no_value_bound_beside_the_cycle() -> Result<()> {
        let number = serde_json::to_value(Term::<i64>::var("v"))?;
        for is in [var("v"), number, left(1, var("v"))] {
            let read = json!({
                "assert": { "the": { "symbol:": "x/i" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": is }
            });
            assert_eq!(
                deepens_beside(left(1, var("v")), var("v"), &[read])?,
                Vec::<Entity>::new()
            );
        }
        let said = json!({ "assert": "==", "where": { "this": var("v"), "is": "a" } });
        assert_eq!(
            deepens_beside(left(1, var("v")), var("v"), &[said])?,
            Vec::<Entity>::new()
        );
        Ok(())
    }

    /// What is read under a type that is no map and no list is put in one once,
    /// whatever type the rule says of the variable where it writes it.
    #[dialog_common::test]
    fn it_follows_nothing_read_as_a_scalar() -> Result<()> {
        let read = |kind: Json| {
            json!({
                "assert": { "with": { "held": { "the": "x/v", "as": kind } } },
                "where": { "this": var("this"), "held": var("v") }
            })
        };
        let wrapped = left(1, var("v"));
        assert!(deepens_reading(wrapped.clone(), read(json!("text:")), &[])?.is_empty());
        let relation = vec!["on:x/v".parse::<Entity>()?];
        assert_eq!(deepens_reading(wrapped, read(json!(null)), &[])?, relation);
        Ok(())
    }
}
