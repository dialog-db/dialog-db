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
//! at any one place.
//!
//! A rule that reads the recursion twice joins each row with those that hold
//! the same in what the two reads share, so its work grows with the square of
//! the rows. Such a recursion may have [`MAX_JOINED`] pairs of rows to join,
//! again beyond one for each pair of places: the cost of a path put together
//! from two shorter ones is not counted, however many there are.
//!
//! Neither counts how large a value is, and one that holds the value before it
//! twice is twice its size: thirty of them are more than there is memory. So
//! the text and composites a recursion makes may weigh [`MAX_WEIGHT`] bytes
//! in all, and one that would be made of more, or
//! nested deeper than a value may be, stops the recursion before it is made.
//!
//! The first four are read off the rows, a set the facts and the rules decide.
//! Neither the order they are read in nor whether the rows were derived at
//! once or kept up as the facts changed can matter. And all of them only grow
//! with the rows. What the plan of a rule yields of what is stored for one row
//! is limited to [`MAX_JOINED`] rows and [`MAX_WEIGHT`] bytes too. What it goes
//! through on the way is not: that is up to how the rule is joined, which its
//! author cannot see.

use super::fixpoint::{Answer, Row, key_of};
use super::turn::Turn;
use crate::attribute::layer::LayersRead;
use crate::constraint::Constraint;
use crate::parameters::Parameters;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::Shaped;
use crate::session::dependencies::components;
use crate::term::Term;
use crate::types::Any;
use crate::{Entity, EvaluationError, Value};
use core::mem;
#[cfg(any(test, feature = "set-limits"))]
use std::cell::Cell;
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
pub const MAX_MADE: usize = 250_000;

/// How many rows a recursion may make at one place before it is stopped.
///
/// The commonest rule without end counts one thing on for ever, and is
/// stopped by this well before [`MAX_MADE`]. The days since 1970 are some
/// 20,000, and may be counted.
pub const MAX_MADE_OF_ONE: usize = 25_000;

/// How many rows the rules of a recursion that read it more than once may
/// have to join, beyond one for each pair of places, before it is stopped.
///
/// No more may the plan of a rule that makes values yield of what is stored for
/// one row.
/// Joining two rows costs some two microseconds. A thing may be counted up to
/// 999 by a rule that joins every two of its counts.
pub const MAX_JOINED: usize = 1_000_000;

/// How many bytes of text and composites a recursion may make before it is
/// stopped.
///
/// They are held some thirty times over while a round is worked out. The way
/// along 1,800 links, gathered into a list at each, weighs as much.
pub const MAX_WEIGHT: usize = 32 << 20;

/// How many bytes of text and composites one value may be made of. One that is
/// written or read is not made, and may be larger.
///
/// On a cycle [`MAX_WEIGHT`] ends the recursion. Elsewhere the row that would
/// hold the value is no row, as where a value would nest too deep: forty rules,
/// each making its value of the one before twice, would else make one larger
/// than any memory.
pub const MAX_WEIGHT_OF_ONE: usize = 32 << 20;

/// A step of a rule holds no more than one part in this many of what the
/// limits allow in lookups it keeps. They are kept for speed alone, and what a
/// step holds costs memory: some 50 MB at this many.
const KEPT: usize = 16;

/// The limits, as a test may set them.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// In place of [`MAX_MADE`].
    pub made: usize,
    /// In place of [`MAX_MADE_OF_ONE`].
    pub of_one: usize,
    /// In place of [`MAX_JOINED`].
    pub joined: usize,
    /// In place of [`MAX_WEIGHT`].
    pub weight: usize,
    /// In place of [`MAX_WEIGHT_OF_ONE`].
    pub weight_of_one: usize,
}

impl Limits {
    /// What a read may do in a release.
    pub const RELEASED: Limits = Limits {
        made: MAX_MADE,
        of_one: MAX_MADE_OF_ONE,
        joined: MAX_JOINED,
        weight: MAX_WEIGHT,
        weight_of_one: MAX_WEIGHT_OF_ONE,
    };

    /// Those in force: the released ones, but in a test that set others.
    fn in_force() -> Limits {
        #[cfg(any(test, feature = "set-limits"))]
        if let Some(limits) = SET.get() {
            return limits;
        }
        Limits::RELEASED
    }

    /// Puts these in place of the released ones for every read on this
    /// thread, until what is answered is dropped. For tests: a release has
    /// one set, so that every replica answers alike.
    ///
    /// Behind the `set-limits` feature.
    #[cfg(any(test, feature = "set-limits"))]
    pub fn set(self) -> SetLimits {
        SetLimits(SET.replace(Some(self)))
    }
}

#[cfg(any(test, feature = "set-limits"))]
thread_local! {
    static SET: Cell<Option<Limits>> = const { Cell::new(None) };
}

/// Puts the limits back that [`Limits::set`] replaced once it is dropped.
#[cfg(any(test, feature = "set-limits"))]
#[must_use = "the limits are put back once this is dropped"]
pub struct SetLimits(Option<Limits>);

#[cfg(any(test, feature = "set-limits"))]
impl Drop for SetLimits {
    fn drop(&mut self) {
        SET.set(self.0);
    }
}

/// How many rows a recursion may make and join.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Limit {
    made: usize,
    pub(super) joined: usize,
    pub(super) weight: usize,
}

impl Limit {
    /// What a read may do.
    pub(super) fn large() -> Limit {
        let Limits {
            made,
            joined,
            weight,
            ..
        } = Limits::in_force();
        Limit {
            made,
            joined,
            weight,
        }
    }

    /// What one step of a rule may join while its lookups are kept, before
    /// none is (`Stages::keeping`). No rule is refused for it.
    pub(super) fn kept() -> Limit {
        let large = Limit::large();
        Limit {
            joined: large.joined / KEPT,
            weight: large.weight / KEPT,
            ..large
        }
    }

    /// What the rules that make values may do together before each is tried
    /// by itself. Where several have no end, each derives every row of the
    /// others again.
    pub(super) fn together() -> Limit {
        let Limits {
            made,
            joined,
            weight,
            ..
        } = Limits::in_force();
        Limit {
            made: made / 5 * 2,
            joined: joined / 2,
            weight: weight / 5 * 2,
        }
    }
}

/// The bytes of `value`, where it is of a kind that may be of any size: one
/// value weighs the same wherever it was read or made.
pub(crate) fn weight(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len(),
        Value::Bytes(bytes) | Value::Record(bytes) => bytes.len(),
        Value::Composite(composite) => composite.to_bytes().len(),
        _ => 0,
    }
}

/// How much more a value being made may be made of.
#[derive(Debug)]
pub(crate) struct Room {
    left: usize,
    exact: bool,
}

impl Room {
    /// Room for `limit` bytes, each part taking what it weighs. A composite
    /// nested in another is written on its own for it.
    pub(crate) fn exactly(limit: usize) -> Self {
        Room {
            left: limit,
            exact: true,
        }
    }

    /// Room for `limit` bytes, a composite taking the whole buffer it is in,
    /// which is no less than it weighs. What there is room for so there is
    /// [`exactly`](Self::exactly) too, and nothing is written to know it.
    pub(crate) fn roughly(limit: usize) -> Self {
        Room {
            left: limit,
            exact: false,
        }
    }

    /// Give `value` its room. `false` where there is none left for it.
    pub(crate) fn take(&mut self, value: &Value) -> bool {
        let weight = match value {
            Value::Composite(composite) if !self.exact => composite.buffer().0.len(),
            value => weight(value),
        };
        let left = self.left.checked_sub(weight);
        self.left = left.unwrap_or(0);
        left.is_some()
    }
}

/// How much one value may be made of: on a cycle, where it is `bounded`, no
/// more than all of them together.
pub(crate) fn largest(bounded: bool) -> usize {
    let limits = Limits::in_force();
    match bounded {
        true => limits.weight_of_one.min(limits.weight),
        false => limits.weight_of_one,
    }
}

/// How many rows a recursion may make at one place ([`MAX_MADE_OF_ONE`]).
pub(super) fn most_at_one_place() -> usize {
    Limits::in_force().of_one
}

/// What a rule on a cycle answers that would make too large a value: that its
/// recursion has no end, for the recursion to name itself.
pub(crate) fn outgrown() -> EvaluationError {
    EvaluationError::FixpointDivergence {
        concept: String::new(),
        rounds: 0,
    }
}

/// Whether `error` is [`outgrown`], and not that of a recursion already named.
pub(super) fn is_outgrown(error: &EvaluationError) -> bool {
    matches!(error, EvaluationError::FixpointDivergence { concept, .. } if concept.is_empty())
}

/// The bytes of text and composites a recursion made.
#[derive(Clone, Debug)]
pub(super) struct Weight {
    growing: BTreeMap<Entity, BTreeSet<Arc<str>>>,
    pub(super) finds: Finds,
    pub(super) bytes: usize,
}

impl Weight {
    pub(super) fn new(counting: Counting) -> Self {
        Weight {
            growing: counting.growing,
            finds: counting.finds,
            bytes: 0,
        }
    }

    /// Whether the rows are weighed by `counting`.
    pub(super) fn is_by(&self, counting: &Counting) -> bool {
        self.growing == counting.growing && self.finds == counting.finds
    }

    /// What grows of `row` weighs.
    pub(super) fn of(&self, concept: &Entity, row: &Row) -> usize {
        let Some(growing) = self.growing.get(concept) else {
            return 0;
        };
        row.iter()
            .filter(|(operand, _)| growing.contains(*operand))
            .map(|(_, value)| weight(value))
            .sum()
    }

    pub(super) fn holds(&mut self, concept: &Entity, row: &Row) {
        self.bytes += self.of(concept, row);
    }

    pub(super) fn drops(&mut self, concept: &Entity, row: &Row) {
        self.bytes = self.bytes.saturating_sub(self.of(concept, row));
    }
}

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

/// What the rows of a recursion are counted by.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Counting {
    /// The operands that grow of each concept that has any.
    pub(super) growing: BTreeMap<Entity, BTreeSet<Arc<str>>>,
    /// The rules that read the recursion more than once.
    pub(super) joins: Vec<Vec<Read>>,
    pub(super) finds: Finds,
}

/// Which answers the premises of a recursion find: the layers they read each
/// concept in whose stored facts are read in several ways, or which some rule
/// concludes in another layer than the primary. A read that leaves the
/// recursion may find rows that none of them does. The recursion does not join
/// those, so they do not count: were they to, a rule would be left out or not
/// by how the recursion is asked.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Finds(pub(super) BTreeMap<Entity, HashSet<LayersRead>>);

impl Finds {
    /// How the recursion holds a row of `concept` by `answers`: `None` where
    /// its premises find none of them, or else whether one they find is there
    /// without it.
    pub(super) fn holding<'a>(
        &self,
        concept: &Entity,
        answers: impl IntoIterator<Item = &'a Answer>,
    ) -> Option<bool> {
        let reads = self.0.get(concept);
        let found = |answer: &&Answer| {
            reads.is_none_or(|reads| reads.iter().any(|layers| answer.is_found(layers)))
        };
        let given = answers.into_iter().filter(found).map(|answer| answer.given);
        given.reduce(|one, other| one || other)
    }
}

/// One of several reads of a recursion in a rule's body.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Read {
    concept: Entity,
    /// The operands holding the variables all the reads of the rule share, in
    /// one order of the variables.
    shared: Vec<String>,
    /// The operands the rule asks a value of.
    asked: Vec<(String, Vec<u8>)>,
}

impl Read {
    /// The reads `occurrences` are, each a concept and the terms it is read
    /// with.
    pub(super) fn all(occurrences: &[(Entity, &Parameters)]) -> Vec<Read> {
        let names = |terms: &Parameters| -> BTreeMap<String, String> {
            let named = terms.iter().filter_map(|(operand, term)| {
                Some((term.name()?.to_string(), operand.to_string()))
            });
            named.collect()
        };
        let named: Vec<_> = occurrences.iter().map(|(_, terms)| names(terms)).collect();
        occurrences
            .iter()
            .zip(&named)
            .map(|((concept, terms), own)| Read {
                concept: concept.clone(),
                shared: own
                    .iter()
                    .filter(|(name, _)| named.iter().all(|names| names.contains_key(*name)))
                    .map(|(_, operand)| operand.clone())
                    .collect(),
                asked: terms
                    .iter()
                    .filter_map(|(operand, term)| {
                        Some((operand.to_string(), term.as_constant()?.identity_key()))
                    })
                    .collect(),
            })
            .collect()
    }

    /// What `row` of `concept` holds of the shared variables. `None` where
    /// this does not read it.
    fn key(&self, concept: &Entity, row: &Row) -> Option<Vec<Option<Vec<u8>>>> {
        let reads = self.concept == *concept
            && self.asked.iter().all(|(operand, asked)| {
                row.get(operand)
                    .is_some_and(|value| value.identity_key() == *asked)
            });
        reads.then(|| {
            self.shared
                .iter()
                .map(|operand| row.get(operand).map(Value::identity_key))
                .collect()
        })
    }
}

/// The rows of one join that hold the same in what its reads share: how many
/// each read has, and at how many places.
#[derive(Clone, Debug)]
struct Shared {
    rows: Vec<usize>,
    places: Vec<HashMap<Vec<u8>, usize>>,
}

impl Shared {
    /// The rows to join beyond one for each choice of places.
    fn joined(&self) -> usize {
        let product = |counts: &mut dyn Iterator<Item = usize>| {
            counts.fold(1usize, |product, count| product.saturating_mul(count))
        };
        product(&mut self.rows.iter().copied()) - product(&mut self.places.iter().map(HashMap::len))
    }
}

/// The rows a recursion made, counted by their places.
#[derive(Clone, Debug)]
pub(super) struct Made {
    counting: Counting,
    places: BTreeMap<Entity, HashMap<Vec<u8>, usize>>,
    /// The most rows at one place.
    most: usize,
    /// The rows beyond the first at each place.
    all: usize,
    /// For each join, its rows by what they share.
    shared: Vec<HashMap<Vec<Option<Vec<u8>>>, Shared>>,
    /// The rows to join beyond one for each choice of places.
    joined: usize,
    /// Which place leads to which, once so many rows were made that it
    /// matters.
    links: Option<Links>,
}

/// A place, or what a read that leaves operands open asks of one.
pub(super) type Site = (Entity, Vec<u8>);

/// One step of a derivation: the places of the rows it read, the place of the
/// row it gave, and whether its rule makes values.
pub(super) type Step = (Vec<Site>, Site, bool);

/// Which places lead to which.
#[derive(Clone, Debug, Default)]
pub(super) struct Links {
    ids: HashMap<Site, usize>,
    next: Vec<Vec<usize>>,
    seen: HashSet<(usize, usize, bool)>,
    /// By place, whether a cycle that makes values leads there.
    fed: Vec<bool>,
    /// The links, and the rows held, when that was last worked out.
    worked_out: (usize, usize),
    /// Whether rows were dropped since the links were found.
    stale: bool,
    /// Whether rules were added since.
    missing: bool,
}

impl Links {
    fn id(&mut self, node: Site) -> usize {
        let new = self.next.len();
        let id = *self.ids.entry(node).or_insert(new);
        if id == new {
            self.next.push(Vec::new());
        }
        id
    }

    fn link(&mut self, from: usize, to: usize, makes: bool) {
        if self.seen.insert((from, to, makes)) {
            self.next[from].push(to);
        }
    }

    /// Works out which places a cycle that makes values leads to.
    fn work_out(&mut self) {
        let round = components(&self.next);
        let mut fed = vec![false; self.next.len()];
        let mut ahead: Vec<usize> = self
            .seen
            .iter()
            .filter(|(from, to, makes)| *makes && round[*from] == round[*to])
            .map(|(from, _, _)| *from)
            .collect();
        while let Some(at) = ahead.pop() {
            if !mem::replace(&mut fed[at], true) {
                ahead.extend(&self.next[at]);
            }
        }
        self.fed = fed;
    }

    /// Whether rows at `node` are counted.
    fn feeds(&self, node: &Site) -> bool {
        self.ids
            .get(node)
            .is_some_and(|id| self.fed.get(*id).copied().unwrap_or(false))
    }
}

impl Made {
    pub(super) fn new(counting: Counting) -> Self {
        Made {
            places: BTreeMap::new(),
            all: 0,
            most: 0,
            shared: vec![HashMap::new(); counting.joins.len()],
            joined: 0,
            links: None,
            counting,
        }
    }

    /// How many rows a recursion must hold before it can have too many, where
    /// no rule reads it more than `reads` times.
    pub(super) fn counted_from(reads: usize) -> usize {
        let joined =
            |rows: usize| (0..reads).fold(1usize, |product, _| product.saturating_mul(rows));
        let Limits { made, of_one, .. } = Limits::in_force();
        let first = of_one.min(made / 5 * 2);
        match reads {
            0 | 1 => first,
            _ => (1..first)
                .find(|rows| joined(rows + 1) > Limit::together().joined)
                .unwrap_or(first),
        }
    }

    /// Whether the rows are counted by `counting`.
    pub(super) fn is_by(&self, counting: &Counting) -> bool {
        self.counting == *counting
    }

    /// The key of `row` without what grows of it.
    pub(super) fn place(&self, concept: &Entity, row: &Row) -> Vec<u8> {
        let growing = self.counting.growing.get(concept);
        key_of(
            row.iter()
                .filter(|(operand, _)| !growing.is_some_and(|growing| growing.contains(*operand))),
        )
    }

    /// The recursion holds `row`, which it did not: `given` where it is there
    /// without it.
    pub(super) fn holds(&mut self, concept: &Entity, row: &Row, given: bool) {
        if self.counting.growing.is_empty() {
            return;
        }
        let place = self.place(concept, row);
        if let Some(links) = &self.links
            && !links.feeds(&(concept.clone(), place.clone()))
        {
            return;
        }
        self.join(concept, row, &place, true);
        if !given && self.counting.growing.contains_key(concept) {
            let places = self.places.entry(concept.clone()).or_default();
            let rows = places.entry(place).or_default();
            *rows += 1;
            self.all += usize::from(*rows > 1);
            self.most = self.most.max(*rows);
        }
    }

    /// How the recursion holds a row ([`Finds::holding`]).
    pub(super) fn holding<'a>(
        &self,
        concept: &Entity,
        answers: impl IntoIterator<Item = &'a Answer>,
    ) -> Option<bool> {
        self.counting.finds.holding(concept, answers)
    }

    /// Whether the operand of `concept` grows.
    pub(super) fn grows(&self, concept: &Entity, operand: &str) -> bool {
        let growing = self.counting.growing.get(concept);
        growing.is_some_and(|growing| growing.contains(operand))
    }

    pub(super) fn links(&self) -> Option<&Links> {
        self.links.as_ref()
    }

    /// Whether links have to be found, or found again, to tell whether there
    /// are too many rows.
    pub(super) fn wants_links(&self, limit: Limit) -> bool {
        match &self.links {
            None => self.too_many(limit),
            Some(links) => links.missing || links.stale && self.too_many(limit),
        }
    }

    /// Rules were added: the links found are not all there are.
    pub(super) fn relink(&mut self) {
        if let Some(links) = &mut self.links {
            links.missing = true;
        }
    }

    /// Takes the links afresh.
    pub(super) fn unlink(&mut self) {
        self.links = Some(Links::default());
    }

    pub(super) fn step(&mut self, (reads, gives, makes): Step) {
        let Some(links) = &mut self.links else {
            return;
        };
        let to = links.id(gives);
        for read in reads {
            let from = links.id(read);
            links.link(from, to, makes);
        }
    }

    /// Whether which rows are counted should be worked out again, with
    /// `held` rows held: once a good part of the links or rows are new, or at
    /// the `end`.
    pub(super) fn outgrown(&self, held: usize, end: bool) -> bool {
        self.links.as_ref().is_some_and(|links| {
            let (linked, rows) = links.worked_out;
            let new = links.seen.len() != linked || held != rows;
            new && (end || links.seen.len() > linked + linked / 8 || held > rows + rows / 8)
        })
    }

    /// Works out from the links which rows of `rows` count, and counts them,
    /// with `held` rows held, of which these are the ones the recursion reads.
    /// `open` are the reads that leave operands open, with those they bind.
    pub(super) async fn recount(
        &mut self,
        rows: &[(&Entity, &Row, bool)],
        held: usize,
        open: &[(Entity, BTreeSet<String>)],
        turn: &mut Turn,
    ) {
        let Some(mut links) = self.links.take() else {
            return;
        };
        for &(concept, row, _) in rows {
            turn.took(1).await;
            for (read, bound) in open.iter().filter(|(read, _)| read == concept) {
                let from = links.id((concept.clone(), self.place(concept, row)));
                let to = links.id((read.clone(), opened(bound, row)));
                links.link(from, to, false);
            }
        }
        links.work_out();
        links.worked_out = (links.seen.len(), held);
        let mut made = Made::new(self.counting.clone());
        for &(concept, row, given) in rows {
            turn.took(1).await;
            if links.feeds(&(concept.clone(), self.place(concept, row))) {
                made.holds(concept, row, given);
            }
        }
        made.links = Some(links);
        *self = made;
    }

    /// The recursion no longer holds `row`, which was `given` or not.
    pub(super) fn drops(&mut self, concept: &Entity, row: &Row, given: bool) {
        if self.counting.growing.is_empty() {
            return;
        }
        let place = self.place(concept, row);
        if let Some(links) = &mut self.links {
            links.stale = true;
            if !links.feeds(&(concept.clone(), place.clone())) {
                return;
            }
        }
        self.join(concept, row, &place, false);
        if !given {
            self.uncount(concept, place);
        }
    }

    /// `row`, which the recursion made, is there without it now.
    pub(super) fn gives(&mut self, concept: &Entity, row: &Row) {
        let place = self.place(concept, row);
        self.uncount(concept, place);
    }

    fn uncount(&mut self, concept: &Entity, place: Vec<u8>) {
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

    /// Counts `row`, at `place`, into each join that reads it, or out of it.
    fn join(&mut self, concept: &Entity, row: &Row, place: &[u8], held: bool) {
        for (reads, shared) in self.counting.joins.iter().zip(&mut self.shared) {
            for (index, read) in reads.iter().enumerate() {
                let Some(key) = read.key(concept, row) else {
                    continue;
                };
                let shared = shared.entry(key).or_insert_with(|| Shared {
                    rows: vec![0; reads.len()],
                    places: vec![HashMap::new(); reads.len()],
                });
                self.joined = self.joined.saturating_sub(shared.joined());
                let places = &mut shared.places[index];
                if held {
                    shared.rows[index] += 1;
                    *places.entry(place.to_vec()).or_default() += 1;
                } else if let Some(rows) = places.get_mut(place) {
                    shared.rows[index] -= 1;
                    *rows -= 1;
                    if *rows == 0 {
                        places.remove(place);
                    }
                }
                self.joined = self.joined.saturating_add(shared.joined());
            }
        }
    }

    /// Whether more rows were made, or are to be joined, than `limit`.
    pub(super) fn too_many(&self, limit: Limit) -> bool {
        self.most > Limits::in_force().of_one || self.all > limit.made || self.joined > limit.joined
    }
}

/// The part a read asks of a row it leaves operands of open: those it binds.
/// Told from a place by the names it starts with.
pub(super) fn opened(bound: &BTreeSet<String>, row: &Row) -> Vec<u8> {
    let mut key = b"open:".to_vec();
    key.extend(key_of(
        row.iter().filter(|(operand, _)| bound.contains(*operand)),
    ));
    key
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

    /// The tuple of `item`, and of what `run` holds after it.
    fn list(item: &str, run: Option<&str>) -> Pattern {
        let list = ListPattern::tuple([leaf(item)]);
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
        let counting = Counting {
            growing: [(concept.clone(), growing)].into(),
            joins: Vec::new(),
            finds: Finds::default(),
        };
        (Made::new(counting), concept)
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
        rows.iter()
            .for_each(|row| ahead.holds(&concept, row, false));
        assert_eq!(ahead.all, 54);
        let (mut back, _) = counted(&["x", "y"]);
        rows.iter()
            .rev()
            .for_each(|row| back.holds(&concept, row, false));
        assert_eq!(back.places, ahead.places);
        // One that does not grow is a place of its own for each value.
        let (mut each, _) = counted(&["y"]);
        rows.iter().for_each(|row| each.holds(&concept, row, false));
        assert_eq!(each.all, 0);

        rows.iter()
            .skip(12)
            .for_each(|row| ahead.drops(&concept, row, false));
        assert_eq!(ahead.all, 6);
        rows.iter()
            .take(12)
            .for_each(|row| ahead.drops(&concept, row, false));
        assert_eq!((ahead.all, ahead.places[&concept].len()), (0, 0));
    }

    #[dialog_common::test]
    fn it_stops_at_too_many_of_one_place_and_at_too_many_in_all() {
        let (mut one, concept) = counted(&["x"]);
        let over = (0..).find(|x| {
            one.holds(&concept, &row(&[("this", 1), ("x", *x)]), false);
            one.too_many(Limit::large())
        });
        assert_eq!(over, Some(MAX_MADE_OF_ONE as u128));
        let (mut many, _) = counted(&["x"]);
        let over = (0..).find(|x| {
            many.holds(&concept, &row(&[("this", x % 1_000), ("x", *x)]), false);
            many.too_many(Limit::large())
        });
        assert_eq!(over, Some(1_000 + MAX_MADE as u128));
        let (mut chain, _) = counted(&["x"]);
        for x in 0..3 * MAX_MADE as u128 {
            chain.holds(&concept, &row(&[("this", x), ("x", x)]), false);
        }
        assert!(!chain.too_many(Limit::large()));
    }

    /// The rows to join are counted by what the reads share, beyond one for
    /// each pair of places, and the count follows rows that come and go.
    #[dialog_common::test]
    fn it_counts_the_rows_to_join_beyond_one_for_each_pair_of_places() {
        let concept: Entity = "c:1".parse().expect("an entity");
        let reading = |terms: &[(&str, &str)]| -> Parameters {
            let mut read = Parameters::new();
            for (operand, name) in terms {
                read.insert(operand.to_string(), Term::var(*name));
            }
            read
        };
        let made = |first: &[(&str, &str)], second: &[(&str, &str)]| {
            let (first, second) = (reading(first), reading(second));
            Made::new(Counting {
                growing: [(concept.clone(), [Arc::from("x")].into())].into(),
                joins: vec![Read::all(&[
                    (concept.clone(), &first),
                    (concept.clone(), &second),
                ])],
                finds: Finds::default(),
            })
        };
        let rows: Vec<Row> = (0..60u128)
            .map(|at| row(&[("this", at % 3), ("x", at)]))
            .collect();
        let holding = |mut made: Made| {
            for row in &rows {
                made.holds(&concept, row, false);
            }
            made
        };
        // Twenty rows for each of three things.
        let mut same = holding(made(
            &[("this", "a"), ("x", "m")],
            &[("this", "a"), ("x", "o")],
        ));
        assert_eq!(same.joined, 3 * (20 * 20 - 1));
        // Nothing shared: every two rows.
        let any = holding(made(
            &[("this", "a"), ("x", "m")],
            &[("this", "b"), ("x", "o")],
        ));
        assert_eq!(any.joined, 60 * 60 - 3 * 3);
        // The same count of the same thing: one row for one.
        let one = holding(made(
            &[("this", "a"), ("x", "m")],
            &[("this", "a"), ("x", "m")],
        ));
        assert_eq!(one.joined, 0);

        for row in &rows[3..] {
            same.drops(&concept, row, false);
        }
        assert_eq!((same.joined, same.all), (0, 0));
        assert_eq!(Made::counted_from(1), MAX_MADE_OF_ONE);
        let from = Made::counted_from(2);
        let first = Limit::together().joined;
        assert!(from * from <= first && (from + 1) * (from + 1) > first);
    }
}
