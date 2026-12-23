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
//! places. Each row is derived from one found before it, back to a row the
//! recursion started from. A derivation that goes to a new
//! place at each step, as the length of a path does along a chain, ends
//! with the places, and is never stopped. One that comes back to places it
//! was at makes new values about the same thing: it is stopped once more
//! than [`MAX_REVISITS`] of its steps did ([`Derivations`]).
//!
//! That is what a recursion counting without end does, and one walking
//! round a cycle of facts counting its steps. One that counts to a bound
//! about a single thing does it too, and answers for a bound up to the
//! limit.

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

/// How many steps of one derivation may come back to a place it was at,
/// where the steps make new values, before the recursion is refused.
pub const MAX_REVISITS: usize = 1000;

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

/// A row of a round: the member it is of, and its key in the table.
pub(super) type RowKey = (usize, Vec<u8>);

/// Which places the rows of a recursion led to which others, by any of their
/// derivations there were: what tells, of rows that changes were worked
/// into, how often the derivation of one can come back to a place it was at.
#[derive(Clone, Debug, Default)]
pub(super) struct Ways {
    places: HashMap<RowKey, usize>,
    /// The places the rows at each led to.
    next: Vec<BTreeSet<usize>>,
    /// Whether a row was derived from one whose place is not known.
    unsure: bool,
}

impl Ways {
    fn place(&mut self, place: RowKey) -> usize {
        let new = self.next.len();
        let at = *self.places.entry(place).or_insert(new);
        if at == new {
            self.next.push(BTreeSet::new());
        }
        at
    }

    /// A row at `to` was derived from one at `from`.
    pub(super) fn lead(&mut self, from: Option<RowKey>, to: RowKey) {
        let to = self.place(to);
        match from {
            Some(from) => {
                let from = self.place(from);
                self.next[from].insert(to);
            }
            None => self.unsure = true,
        }
    }

    /// No fewer than the steps of any one derivation of `rows`, each given
    /// by its place, that come back to a place it was at.
    ///
    /// Only a place on a way round to itself is come back to, and a derivation
    /// goes through a row once, as each is taken as it was first derived.
    pub(super) fn revisits(&self, rows: impl Iterator<Item = RowKey>) -> usize {
        if self.unsure {
            return rows.count();
        }
        let next: Vec<Vec<usize>> = self
            .next
            .iter()
            .map(|next| next.iter().copied().collect())
            .collect();
        let round = components(&next);
        let mut sizes: HashMap<usize, usize> = HashMap::new();
        for component in &round {
            *sizes.entry(*component).or_default() += 1;
        }
        let comes_back = |at: usize| sizes[&round[at]] > 1 || self.next[at].contains(&at);
        let mut visited = HashSet::new();
        let mut steps = 0;
        for at in rows.filter_map(|place| self.places.get(&place).copied()) {
            if comes_back(at) {
                steps += 1;
                visited.insert(at);
            }
        }
        steps - visited.len()
    }
}

/// One row, in the derivation of a later one.
struct Step {
    place: usize,
    /// The row it was derived from, unless the recursion started with it.
    from: Option<usize>,
    /// No fewer than the steps of its derivation that came back to a place
    /// the derivation was at.
    revisits: usize,
}

/// How the rows of a recursion with growing operands were derived, back to
/// what it started from: each as it was first. A row derived again, newer or
/// in another layer, makes no new value.
#[derive(Default)]
pub(super) struct Derivations {
    places: HashMap<RowKey, usize>,
    steps: Vec<Step>,
    /// The step of each row.
    known: HashMap<RowKey, usize>,
    /// The rows derived for the next round, each with the step it was
    /// derived from.
    derived: HashMap<RowKey, usize>,
}

impl Derivations {
    /// Starts a round over `rows`: each row's key and its place, the key of
    /// the row without its growing operands. Returns whether a derivation
    /// came back too often.
    pub(super) fn advance(&mut self, rows: BTreeMap<RowKey, RowKey>) -> bool {
        let derived = mem::take(&mut self.derived);
        let mut over = false;
        for (row, place) in rows {
            let Entry::Vacant(known) = self.known.entry(row) else {
                continue;
            };
            let from = derived.get(known.key()).copied();
            let places = self.places.len();
            let place = *self.places.entry(place).or_insert(places);
            let step = self.steps.len();
            known.insert(step);
            let revisits = from.map_or(0, |from| self.steps[from].revisits + 1);
            self.steps.push(Step {
                place,
                from,
                revisits,
            });
            // Counted by going back over the derivation, so only once it
            // may be over.
            if revisits > MAX_REVISITS {
                let revisits = self.revisits(step);
                self.steps[step].revisits = revisits;
                over |= revisits > MAX_REVISITS;
            }
        }
        over
    }

    /// How many steps of the derivation of `step` came back to a place it
    /// was at.
    fn revisits(&self, step: usize) -> usize {
        let mut visited = HashSet::new();
        let mut at = Some(step);
        let mut length = 0;
        while let Some(step) = at.map(|step| &self.steps[step]) {
            length += 1;
            visited.insert(step.place);
            at = step.from;
        }
        length - visited.len()
    }

    /// `row`, `staged` for the next round, was derived from `from`. One
    /// derived several ways is taken as derived from the first of them in
    /// the order the rows were found, whichever rule fired first.
    pub(super) fn derived(&mut self, row: RowKey, from: &RowKey, staged: bool) {
        let Some(from) = self.known.get(from).copied() else {
            return;
        };
        match self.derived.entry(row) {
            Entry::Vacant(slot) if staged => {
                slot.insert(from);
            }
            Entry::Occupied(mut slot) if from < *slot.get() => {
                slot.insert(from);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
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

    /// Runs a derivation of one row a round, each at the place `place` gives
    /// of its round, and returns the round it is stopped in.
    fn stopped(rounds: usize, place: impl Fn(usize) -> usize) -> Option<usize> {
        let key = |number: usize| (0, number.to_be_bytes().to_vec());
        let mut derivations = Derivations::default();
        (1..=rounds).find(|&round| {
            let rows = BTreeMap::from([(key(round), key(place(round)))]);
            let over = derivations.advance(rows);
            derivations.derived(key(round + 1), &key(round), true);
            over
        })
    }

    #[dialog_common::test]
    fn it_stops_a_derivation_that_comes_back_too_often() {
        let limit = MAX_REVISITS;
        assert_eq!(stopped(5 * limit, |round| round), None, "a new place each");
        assert_eq!(stopped(5 * limit, |_| 0), Some(limit + 2), "one place");
        assert_eq!(
            stopped(5 * limit, |round| round % (2 * limit)),
            Some(3 * limit + 1),
            "round a cycle"
        );
        // Back a few times at first, and on to new places since.
        assert_eq!(stopped(5 * limit, |round| round.max(limit / 2)), None);
    }

    /// A round that derives rows known already, newer or in another layer,
    /// makes no value, however many there are.
    #[dialog_common::test]
    fn it_does_not_count_a_row_derived_again() {
        let key = |number: usize| (0, number.to_be_bytes().to_vec());
        let mut derivations = Derivations::default();
        for round in 0..5 * MAX_REVISITS {
            let row = round % 2;
            assert!(!derivations.advance(BTreeMap::from([(key(row), key(9))])));
            derivations.derived(key(1 - row), &key(row), true);
        }
    }
}
