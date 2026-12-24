//! Which recursions end by themselves, and when one that may not is
//! stopped.
//!
//! A fixpoint goes on for as long as its rounds derive rows it does not
//! hold. A rule that only passes values along derives rows of the values
//! its facts hold, and those are finitely many: however long a chain it
//! follows, it ends. A rule that makes a value out of one it derived, a
//! count of one more say, may never end. Whether it does is up to the
//! facts and to what the rule compares the value with, and no analysis of
//! the rule tells.
//!
//! So an operand of a concept of the cycle is *growing* where a value made
//! of a row's may come back to be made another of ([`growing`]). What a row
//! holds in its other operands is its *place*, and there are finitely many
//! places, since those operands only ever hold values of the facts. Only a
//! recursion that goes on making rows at the places it has been to may not
//! end. The first row at each place is not counted: the length of a path
//! along a chain is one row for each thing on it, however long the chain.
//!
//! So a recursion is stopped by the rows it *made*: those it derived beyond
//! the first at each place, rows that are there without it left aside
//! ([`Made`]). It may make [`MAX_MADE`] in all, and hold [`MAX_MADE_OF_ONE`]
//! at any one place. Both are read off the rows, a set the facts and the
//! rules decide. Neither the order they are read in nor whether the rows
//! were derived at once or kept up as the facts changed can matter.

use super::fixpoint::{Row, key_of};
use crate::Entity;
use crate::constraint::Constraint;
use crate::parameters::Parameters;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::Shaped;
use crate::session::dependencies::components;
use crate::term::Term;
use crate::types::Any;
use core::mem;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// How many rows a recursion may make, beyond the first at each place,
/// before it is stopped.
///
/// It bounds the time and the memory of a read: a row costs some ten
/// microseconds and between one and four kilobytes. A count of a thousand
/// things over the weeks of a year makes half as many. No host can set it,
/// so every replica of a release answers alike.
pub const MAX_MADE: usize = 100_000;

/// How many rows a recursion may make at one place before it is stopped.
///
/// The commonest rule without end counts one thing on for ever, and is
/// stopped by this well before [`MAX_MADE`]. The days since 1970 are some
/// 20,000, and may be counted.
pub const MAX_MADE_OF_ONE: usize = 25_000;

/// How many rows the evaluations that find which rules do not end may make
/// between them, those that were stopped alone counted. Once they did, the
/// rules not judged yet are left out unjudged. It is twice what one may
/// make, so one rule without end never costs another its judgement.
pub(super) const MAX_SPENT: usize = 2 * MAX_MADE;

/// A rule of a cycle: what [`growing`] reads of it.
pub(super) struct Body<'r> {
    /// The concept it derives, an index into the members of the cycle.
    pub(super) concludes: usize,
    /// The operands of that concept, each the variable the rule concludes it
    /// from.
    pub(super) operands: Vec<Arc<str>>,
    /// Its premises that read a concept of the cycle, each with the index of
    /// the concept.
    pub(super) occurrences: Vec<(usize, &'r Parameters)>,
    /// Its other premises.
    pub(super) base: &'r [Premise],
}

/// Whether `premise` may bind a variable to a value made of others, so that
/// a cycle holding none ends by itself.
fn makes(premise: &Premise) -> bool {
    match premise {
        Premise::Unless(_) => false,
        Premise::Assert(proposition) => match proposition {
            Proposition::Attribute(_)
            | Proposition::OptionalAttribute(_)
            | Proposition::Concept(_) => false,
            Proposition::Constraint(Constraint::Equality(equality)) => {
                equality.this.is_composite() || equality.is.is_composite()
            }
            Proposition::Constraint(_) => false,
            Proposition::Shaped(shaped) => !matches!(&**shaped, Shaped::Read(_)),
            Proposition::Formula(_) | Proposition::Resolver(_) => true,
        },
    }
}

/// Where a value may stand on its way round the cycle.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Node {
    /// An operand of a member of the cycle.
    Operand(usize, Arc<str>),
    /// A variable of a rule.
    Variable(usize, Arc<str>),
    /// A premise of a rule, making one value of several.
    Making(usize, usize),
}

/// What moves where.
#[derive(Default)]
struct Flow {
    nodes: HashMap<Node, usize>,
    /// The nodes a value goes on to from each.
    next: Vec<Vec<usize>>,
    /// Of those, the steps that make another value of it.
    making: Vec<(usize, usize)>,
}

impl Flow {
    fn node(&mut self, node: Node) -> usize {
        let new = self.next.len();
        let at = *self.nodes.entry(node).or_insert(new);
        if at == new {
            self.next.push(Vec::new());
        }
        at
    }

    /// A value at `from` goes on to `to`, as it is or `made` into another.
    fn goes(&mut self, from: Node, to: Node, made: bool) {
        let (from, to) = (self.node(from), self.node(to));
        self.next[from].push(to);
        if made {
            self.making.push((from, to));
        }
    }
}

/// The variables among `terms`.
fn names<'t>(terms: impl IntoIterator<Item = &'t Term<Any>>) -> Vec<Arc<str>> {
    let mut names: Vec<Arc<str>> = terms
        .into_iter()
        .filter_map(|term| term.shared_name().cloned())
        .collect();
    names.sort();
    names.dedup();
    names
}

/// The variables `body` binds to what facts below the cycle hold, which are
/// finitely many values whatever else binds the variable.
fn settled(body: &Body<'_>) -> HashSet<Arc<str>> {
    let mut settled = HashSet::new();
    for premise in body.base {
        let Premise::Assert(proposition) = premise else {
            continue;
        };
        match proposition {
            Proposition::Attribute(read) => settled.extend(names(read.parameters().leaves())),
            Proposition::Shaped(shaped) if matches!(&**shaped, Shaped::Read(read) if !read.optional) =>
            {
                settled.extend(names(shaped.parameters().leaves()));
            }
            Proposition::Concept(query) if !query.widens() => {
                for operand in query.predicate.required_operands() {
                    if let Some(pattern) = query.terms.pattern(&operand) {
                        settled.extend(names(pattern.terms()));
                    }
                }
            }
            _ => {}
        }
    }
    settled
}

/// How values go round the cycle of `bodies`.
///
/// A row satisfies every premise, so what any one of them binds a variable
/// to bounds the values it takes. A variable read from facts below the
/// cycle takes finitely many, and nothing leads to it. Else one read from
/// rows of the cycle takes what they hold. Else it takes what a premise
/// computes. None of that follows an order of the premises.
fn flow(bodies: &[Body<'_>]) -> Flow {
    let mut flow = Flow::default();
    for (rule, body) in bodies.iter().enumerate() {
        let settled = settled(body);
        let variable = |name: Arc<str>| Node::Variable(rule, name);
        let mut read: HashSet<Arc<str>> = HashSet::new();
        for (member, terms) in &body.occurrences {
            for operand in terms.keys() {
                let Some(pattern) = terms.pattern(operand) else {
                    continue;
                };
                for name in names(pattern.terms()) {
                    if settled.contains(&name) {
                        continue;
                    }
                    read.insert(name.clone());
                    let operand = Node::Operand(*member, operand.as_str().into());
                    flow.goes(operand, variable(name), false);
                }
            }
        }
        let computed = |name: &Arc<str>| !settled.contains(name) && !read.contains(name);
        for (index, premise) in body.base.iter().enumerate() {
            let Premise::Assert(proposition) = premise else {
                continue;
            };
            // What of one premise goes on to its variable `to`.
            let mut goes = |from: Vec<Arc<str>>, to: &Pattern, made: bool| {
                for to in names(to.terms()).into_iter().filter(computed) {
                    for from in &from {
                        flow.goes(variable(from.clone()), variable(to.clone()), made);
                    }
                }
            };
            let (schema, parameters) = match proposition {
                Proposition::Constraint(Constraint::Equality(equality)) => {
                    // Taking a value apart passes its parts on. Building one
                    // makes a value of its parts.
                    let (this, is) = (&equality.this, &equality.is);
                    goes(names(this.terms()), is, this.is_composite());
                    goes(names(is.terms()), this, is.is_composite());
                    continue;
                }
                Proposition::Constraint(Constraint::Coalesce(coalesce)) => {
                    let from = names([&coalesce.source, &coalesce.fallback]);
                    goes(from, &Pattern::Term(coalesce.is.clone()), false);
                    continue;
                }
                Proposition::Formula(query) => (query.schema(), query.parameters()),
                Proposition::Resolver(query) => (query.schema(), query.parameters()),
                Proposition::Shaped(shaped) => match &**shaped {
                    Shaped::Formula(cells) => (cells.formula().schema(), shaped.parameters()),
                    Shaped::Read(_) => continue,
                },
                Proposition::Constraint(_)
                | Proposition::Attribute(_)
                | Proposition::OptionalAttribute(_)
                | Proposition::Concept(_) => continue,
            };
            // Each cell it computes is made of all it needs.
            let making = Node::Making(rule, index);
            for cell in parameters.keys() {
                let Some(pattern) = parameters.pattern(cell) else {
                    continue;
                };
                let needed = schema
                    .get(cell)
                    .is_some_and(|field| field.requirement.is_required());
                for name in names(pattern.terms()) {
                    if needed {
                        flow.goes(variable(name), making.clone(), true);
                    } else if computed(&name) {
                        flow.goes(making.clone(), variable(name), false);
                    }
                }
            }
        }
        for operand in &body.operands {
            flow.goes(
                variable(operand.clone()),
                Node::Operand(body.concludes, operand.clone()),
                false,
            );
        }
    }
    flow
}

/// What makes values without end on a cycle of rules.
#[derive(Default)]
pub(super) struct Growing {
    /// The growing operands of each concept of the cycle (see the
    /// [module](self)). Empty for each where every recursion through them
    /// ends by itself.
    pub(super) operands: Vec<BTreeSet<Arc<str>>>,
    /// The rules that make a value out of one that may come from it. A
    /// recursion without them ends by itself.
    pub(super) makers: BTreeSet<usize>,
}

/// What of `members` concepts on a cycle of rules `bodies` is growing, and
/// the rules it grows by.
pub(super) fn growing(members: usize, bodies: &[Body<'_>]) -> Growing {
    let mut growing = Growing {
        operands: vec![BTreeSet::new(); members],
        makers: BTreeSet::new(),
    };
    if !bodies.iter().any(|body| body.base.iter().any(makes)) {
        return growing;
    }
    let flow = flow(bodies);
    // A step that makes a value, on a way round to itself, makes values
    // without end, and so does every node a value goes on to from there.
    let round = components(&flow.next);
    let endless = |(from, to): &&(usize, usize)| round[*from] == round[*to];
    let making: HashSet<usize> = flow
        .making
        .iter()
        .filter(endless)
        .map(|(at, _)| *at)
        .collect();
    let mut reached = vec![false; flow.next.len()];
    let mut ahead: Vec<usize> = flow
        .making
        .iter()
        .filter(endless)
        .map(|(_, to)| *to)
        .collect();
    while let Some(at) = ahead.pop() {
        if !mem::replace(&mut reached[at], true) {
            ahead.extend(&flow.next[at]);
        }
    }
    for (node, at) in flow.nodes {
        match node {
            Node::Operand(member, operand) if reached[at] => {
                growing.operands[member].insert(operand);
            }
            Node::Variable(rule, _) | Node::Making(rule, _) if making.contains(&at) => {
                growing.makers.insert(rule);
            }
            _ => {}
        }
    }
    growing
}

/// The rows a recursion made, counted by their places.
#[derive(Clone, Debug)]
pub(super) struct Made {
    /// What grows of each concept that has rows to count.
    growing: BTreeMap<Entity, BTreeSet<Arc<str>>>,
    places: BTreeMap<Entity, HashMap<Vec<u8>, usize>>,
    /// The rows beyond the first at each place.
    all: usize,
    too_many: bool,
}

impl Made {
    pub(super) fn new(growing: BTreeMap<Entity, BTreeSet<Arc<str>>>) -> Self {
        Made {
            growing,
            places: BTreeMap::new(),
            all: 0,
            too_many: false,
        }
    }

    /// Whether the rows are counted by these growing operands.
    pub(super) fn is_of(&self, growing: &BTreeMap<Entity, BTreeSet<Arc<str>>>) -> bool {
        self.growing == *growing
    }

    fn place(&self, concept: &Entity, row: &Row) -> Option<Vec<u8>> {
        let growing = self.growing.get(concept)?;
        let place = row
            .iter()
            .filter(|(operand, _)| !growing.contains(operand.as_str()));
        Some(key_of(place))
    }

    /// The recursion derived `row`, which it did not hold.
    pub(super) fn made(&mut self, concept: &Entity, row: &Row) {
        let Some(place) = self.place(concept, row) else {
            return;
        };
        let rows = self
            .places
            .entry(concept.clone())
            .or_default()
            .entry(place)
            .or_default();
        *rows += 1;
        self.all += usize::from(*rows > 1);
        self.too_many |= *rows > MAX_MADE_OF_ONE || self.all > MAX_MADE;
    }

    /// `row`, counted before, is held no longer, or is there without the
    /// recursion.
    pub(super) fn gone(&mut self, concept: &Entity, row: &Row) {
        let Some(place) = self.place(concept, row) else {
            return;
        };
        let Some(places) = self.places.get_mut(concept) else {
            return;
        };
        if let Entry::Occupied(mut rows) = places.entry(place) {
            if *rows.get() > 1 {
                *rows.get_mut() -= 1;
                self.all -= 1;
            } else {
                rows.remove();
            }
        }
    }

    /// Whether more rows were made than a read may.
    pub(super) fn too_many(&self) -> bool {
        self.too_many
    }

    /// How many rows were made, no fewer than those at any one place.
    pub(super) fn all(&self) -> usize {
        self.all
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Value;
    use crate::constraint::Equality;
    use crate::pattern::ListPattern;
    use serde_json::{Value as Json, json};

    fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }

    fn premise(json: Json) -> Premise {
        let proposition: Proposition = serde_json::from_value(json).expect("a premise");
        Premise::Assert(proposition)
    }

    fn read(the: &str, of: &str, is: &str) -> Premise {
        premise(json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var(of), "is": var(is) }
        }))
    }

    fn sum(of: &str, with: &str, is: &str) -> Premise {
        premise(json!({
            "assert": "math/sum",
            "where": { "of": var(of), "with": var(with), "is": var(is) }
        }))
    }

    fn equal(this: Pattern, is: Pattern) -> Premise {
        Premise::from(Constraint::Equality(Equality::between(this, is)))
    }

    fn leaf(name: &str) -> Pattern {
        Pattern::Term(Term::var(name))
    }

    /// The list of `item`, and of what `run` holds after it.
    fn list(item: &str, run: Option<&str>) -> Pattern {
        let list = ListPattern::new([leaf(item)]);
        Pattern::List(match run {
            Some(run) => list.with_run(Term::var(run)),
            None => list,
        })
    }

    /// The growing operands of one concept of `this` and `x`, whose rule
    /// reads it back as `reads` and joins `base`, in every order of `base`.
    fn of_one(reads: [&str; 2], base: &[Premise]) -> Vec<String> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var(reads[0]));
        terms.insert("x".into(), Term::var(reads[1]));
        let answers: BTreeSet<Vec<String>> = (0..base.len().max(1))
            .flat_map(|turn| {
                let mut turned = base.to_vec();
                turned.rotate_left(turn);
                let reversed = turned.iter().rev().cloned().collect();
                [turned, reversed]
            })
            .map(|base| {
                let body = Body {
                    concludes: 0,
                    operands: vec!["this".into(), "x".into()],
                    occurrences: vec![(0, &terms)],
                    base: &base,
                };
                growing(1, &[body]).operands[0]
                    .iter()
                    .map(ToString::to_string)
                    .collect()
            })
            .collect();
        assert_eq!(answers.len(), 1, "one answer in every order: {answers:?}");
        answers.into_iter().next().expect("one")
    }

    #[dialog_common::test]
    fn it_grows_by_what_is_made_of_a_row_alone() {
        let none: Vec<String> = Vec::new();
        // Passed along, or read from facts.
        assert_eq!(of_one(["a", "x"], &[read("l/n", "a", "this")]), none);
        // One more than the row's.
        assert_eq!(
            of_one(["a", "k"], &[read("l/n", "a", "this"), sum("k", "k", "x")]),
            ["x"]
        );
        // Made of what a fact holds.
        assert_eq!(
            of_one(
                ["a", "k"],
                &[read("l/n", "a", "this"), sum("this", "this", "x")]
            ),
            none
        );
        // Made of the row's, and among what facts hold.
        assert_eq!(
            of_one(
                ["a", "k"],
                &[
                    read("l/n", "a", "this"),
                    sum("k", "k", "x"),
                    read("l/m", "this", "x")
                ]
            ),
            none
        );
        // Made by one premise and passed on by the next.
        assert_eq!(
            of_one(
                ["this", "k"],
                &[sum("k", "k", "y"), equal(leaf("x"), leaf("y"))]
            ),
            ["x"]
        );
    }

    #[dialog_common::test]
    fn it_grows_by_a_value_built_and_not_by_one_taken_apart() {
        let none: Vec<String> = Vec::new();
        assert_eq!(
            of_one(["this", "k"], &[equal(leaf("k"), list("y", Some("x")))]),
            none
        );
        assert_eq!(
            of_one(["this", "k"], &[equal(leaf("x"), list("k", None))]),
            ["x"]
        );
    }

    /// A value made in one rule of a cycle grows in every member it goes on
    /// to, and in none where it does not come back.
    #[dialog_common::test]
    fn it_follows_a_value_through_every_rule_of_the_cycle() {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("x".into(), Term::var("k"));
        let operands = || vec!["this".into(), "x".into()];
        let makes = [sum("k", "k", "x")];
        let passes = [equal(leaf("k"), leaf("x"))];
        let drops = [read("l/n", "this", "x")];
        let body = |concludes, reads, base| Body {
            concludes,
            operands: operands(),
            occurrences: vec![(reads, &terms)],
            base,
        };
        let growing_x = |bodies: &[Body<'_>]| -> Vec<bool> {
            growing(2, bodies)
                .operands
                .iter()
                .map(|operands| operands.contains("x"))
                .collect()
        };
        assert_eq!(
            growing_x(&[body(1, 0, &makes), body(0, 1, &passes)]),
            [true, true]
        );
        assert_eq!(
            growing_x(&[body(1, 0, &makes), body(0, 1, &drops)]),
            [false, false]
        );
    }

    fn counted(growing: &[&str]) -> (Made, Entity) {
        let concept: Entity = "c:1".parse().expect("an entity");
        let growing = growing.iter().map(|operand| Arc::from(*operand)).collect();
        (Made::new([(concept.clone(), growing)].into()), concept)
    }

    fn row(values: &[(&str, u128)]) -> Row {
        values
            .iter()
            .map(|(operand, value)| (operand.to_string(), Value::UnsignedInt(*value)))
            .collect()
    }

    /// The rows are counted by what does not grow of them, in any order, and
    /// the count follows rows that come and go.
    #[dialog_common::test]
    fn it_counts_the_rows_beyond_the_first_at_each_place() {
        let rows: Vec<Row> = (0..60u128)
            .map(|at| row(&[("this", at % 3), ("k", at % 2), ("x", at), ("y", at * at)]))
            .collect();
        // Two operands that grow leave six places.
        let (mut ahead, concept) = counted(&["x", "y"]);
        rows.iter().for_each(|row| ahead.made(&concept, row));
        assert_eq!(ahead.all(), 54);
        let (mut back, _) = counted(&["x", "y"]);
        rows.iter().rev().for_each(|row| back.made(&concept, row));
        assert_eq!(back.places, ahead.places);
        // One that does not grow is a place of its own for each value.
        let (mut each, _) = counted(&["y"]);
        rows.iter().for_each(|row| each.made(&concept, row));
        assert_eq!(each.all(), 0);

        rows.iter()
            .skip(12)
            .for_each(|row| ahead.gone(&concept, row));
        assert_eq!(ahead.all(), 6);
        rows.iter()
            .take(12)
            .for_each(|row| ahead.gone(&concept, row));
        assert_eq!((ahead.all(), ahead.places[&concept].len()), (0, 0));
    }

    #[dialog_common::test]
    fn it_stops_at_too_many_of_one_place_and_at_too_many_in_all() {
        let (mut one, concept) = counted(&["x"]);
        let over = (0..).find(|x| {
            one.made(&concept, &row(&[("this", 1), ("x", *x)]));
            one.too_many()
        });
        assert_eq!(over, Some(MAX_MADE_OF_ONE as u128));
        let (mut many, _) = counted(&["x"]);
        let over = (0..).find(|x| {
            many.made(&concept, &row(&[("this", x % 1_000), ("x", *x)]));
            many.too_many()
        });
        assert_eq!(over, Some(1_000 + MAX_MADE as u128));
        let (mut chain, _) = counted(&["x"]);
        for x in 0..3 * MAX_MADE as u128 {
            chain.made(&concept, &row(&[("this", x), ("x", x)]));
        }
        assert!(!chain.too_many());
    }
}
