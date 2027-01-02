//! Semi-naive fixpoint evaluation for recursive concepts.
//!
//! When the queried concept participates in a dependency cycle (a
//! non-trivial SCC in the [`ProgramAnalysis`] graph), top-down
//! evaluation would recurse unboundedly. This module evaluates the
//! whole strongly connected component bottom-up instead:
//!
//! 1. **Seed round.** Every rule of every component member with no
//!    in-component concept premise evaluates on the ordinary
//!    top-down path; its rows seed the [`AnswerTable`].
//! 2. **Delta rounds.** Each round re-derives every rule with
//!    in-component premises, semi-naive style: per rule and per
//!    recursive occurrence, that occurrence reads the previous
//!    round's *delta* while the other occurrences read the running
//!    *total*, so only derivations involving at least one new row
//!    are recomputed. The occurrences bind their rows into a
//!    [`Match`]; the remaining (non-recursive) premises are planned
//!    against that binding scope and evaluated on the ordinary
//!    top-down path.
//! 3. **Termination.** The fixpoint is reached when a round stages
//!    nothing new. Values that facts hold are finitely many, so rules
//!    passing them along get there however long a way they follow. Rules
//!    that make values (e.g. through formulas) may not, and are refused
//!    once they go on about the same things ([`growth`](super::growth)).
//!
//! **Absence tests.** A premise that tests for absence (an `unless`
//! over a concept, a set-widened read of one, or a read under a ranked
//! pick, which negates the better candidates) has stratified
//! semantics when the concept it reads sits below the component: the
//! relation is derived in full before the fixpoint runs. When the
//! concept is a member of the same component the test has no
//! stratified meaning, and the program analysis quarantines a rule of
//! the cycle ([`ProgramAnalysis::quarantined`]) so no component
//! evaluated here holds one; a cycle with no rule to set aside fails
//! with [`EvaluationError::AbsenceThroughRecursion`]. A read under
//! `last` is not one: inside its component it reads every candidate the
//! fixpoint has derived, and its readers elect the newest at the exit.
//! A rule that rewrites a cell it reads under `last` is a set read
//! inside the component too; its row records the values of the cell it
//! displaced ([`Answer::displaced`]), and the exit ranks each cell's
//! candidates by those successions ([`rank_successions`]) before it
//! elects, so the rewrite wins over what it read, and a cycle of
//! rewrites, which no rank can order, is elected among as concurrent
//! candidates.
//! A fold inside a component has no reading at all and stays refused
//! ([`ProgramAnalysis::check`]).
//!
//! Goal-directed (magic-set) filtering of the component's answer
//! space is future work: this evaluator computes the component's
//! full fixpoint and joins the caller's bindings against the result
//! afterwards.

use super::affected::{MovedRead, moved_reads, relations_read};
use super::growth::{
    Body, Counting, Finds, Growing, Limit, Made, Read, Site, Step, Weight, growing, is_outgrown,
    most_at_one_place, opened, outgrown,
};
use super::lookup::Lookup;
use super::nesting::Descent;
use super::rules::{Installed, RuleSource, newer_source};
use super::turn::Turn;
use super::{ConceptQuery, Election, reads_any};
use crate::attribute::layer::{HeadLayer, layer_slot};
use crate::attribute::query::all::read_kind;
use crate::attribute::{LayersRead, Relation, The};
use crate::concept::descriptor::ConceptDescriptor;
use crate::corpus::Fact;
use crate::dependencies::Yielded;
use crate::error::EvaluationError;
use crate::matching::{self, Asked};
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::planner::fit::{self, Check, Given};
use crate::planner::{Conjunction, Planner, collected};
use crate::premise::Premise;
use crate::proposition::Proposition;
#[cfg(test)]
use crate::recall::evaluations;
use crate::rule::deductive::DeductiveRule;
use crate::rule::types::TypeEnv;
use crate::selection::{Binding, Match, Standing};
use crate::session::{ProgramAnalysis, Quarantine, QuarantineReason};
use crate::source::{SelectRules, Settled, Unsettled};
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::types::{Any, Typed};
use crate::unmade::{LimitsMet, Maker};
use crate::{Entity, Environment, Value};
use core::fmt;
use core::{iter, mem};
use dialog_capability::Provider;
use dialog_corpus::LayerId;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
use futures_util::future::try_join;
use futures_util::stream::FuturesUnordered;
use futures_util::{StreamExt, TryStreamExt, stream};
use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Deref;
use std::pin::pin;
use std::slice;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

pub(crate) mod beside;
use beside::{AT_ONCE, Allowance, Derived, ROWS, Turns, reads_stored};
mod carried;
mod laps;
mod reused;
use carried::Carried;
use laps::{Lap, Laps, Noted, Trial};
use reused::{Ahead, Reused, Room};
mod winners;
use winners::Cells;
pub(crate) use winners::keep_handed_on;

/// One derived conclusion: operand name to value. Operands resolved
/// to `Absent` (optional fields) are omitted.
///
/// A number is held as it was stored or concluded: each read of the row
/// reads it through its own type, inside the component
/// ([`reading_declared`]) and at the exit ([`read_out`]), so a number
/// written out is met by what was stored and not by what some type reads.
///
/// A recursion may hold a million of these, so a row is one allocation of its
/// few values, and its copies share it.
#[derive(Clone, Debug, PartialEq)]
pub struct Row(Arc<[(Arc<str>, Value)]>);

impl Row {
    /// The value of `operand`, if the row holds one.
    pub fn get(&self, operand: &str) -> Option<&Value> {
        let held = self.0.iter().find(|(name, _)| &**name == operand);
        held.map(|(_, value)| value)
    }

    /// The value of `operand` to change, of this row and none that shared it.
    pub(crate) fn get_mut(&mut self, operand: &str) -> Option<&mut Value> {
        let mut held = Arc::make_mut(&mut self.0).iter_mut();
        held.find(|(name, _)| &**name == operand)
            .map(|(_, value)| value)
    }

    /// Each operand and its value, by the name of the operand.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.0.iter().map(|(name, value)| (&**name, value))
    }

    /// The name of each operand the row holds, in the order the row holds
    /// them: the same for every row of a concept that holds the same operands.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(name, _)| &**name)
    }
}

impl<N: Into<Arc<str>>> FromIterator<(N, Value)> for Row {
    /// A row of `values`, the last of each operand.
    fn from_iter<I: IntoIterator<Item = (N, Value)>>(values: I) -> Self {
        let mut values: Vec<(Arc<str>, Value)> = values
            .into_iter()
            .map(|(name, value)| (name.into(), value))
            .collect();
        values.reverse();
        values.sort_by(|(one, _), (other, _)| one.cmp(other));
        values.dedup_by(|(later, _), (kept, _)| later == kept);
        Row(values.into())
    }
}

/// The rows the reducing rules of a relation fold to, and where each
/// entity's rows are among them. A premise read once a row asks for the
/// rows of the one entity that row binds, and a fold of every entity
/// holds a row for each: the rows are sorted by entity the first time
/// one is asked for, so each such read costs what it finds and not the
/// whole fold.
#[derive(Debug, Default)]
pub struct Folded {
    rows: Vec<Answer>,
    by_entity: OnceLock<HashMap<Value, Vec<usize>>>,
}

impl Folded {
    /// No folded rows, shared: a read that no reducing rule answers,
    /// which is nearly every read, holds this and allocates nothing for
    /// it.
    pub fn none() -> Arc<Self> {
        static NONE: LazyLock<Arc<Folded>> = LazyLock::new(Arc::default);
        Arc::clone(&NONE)
    }

    /// The folded `rows`, in the order the fold made them.
    pub fn new(rows: Vec<Answer>) -> Self {
        Self {
            rows,
            by_entity: OnceLock::new(),
        }
    }

    /// The rows concluding about `entity`, in the order the fold made
    /// them: every row for a read that binds no entity. A row that
    /// names no entity is in no entity's rows.
    pub fn about<'a>(&'a self, entity: Option<&Value>) -> impl Iterator<Item = &'a Answer> {
        let (all, found) = match entity {
            None => (Some(self.rows.iter()), None),
            Some(entity) => {
                let places = self.by_entity.get_or_init(|| {
                    let mut places: HashMap<Value, Vec<usize>> = HashMap::new();
                    for (place, answer) in self.rows.iter().enumerate() {
                        if let Some(this) = answer.row.get("this") {
                            places.entry(this.clone()).or_default().push(place);
                        }
                    }
                    places
                });
                (None, places.get(entity))
            }
        };
        all.into_iter()
            .flatten()
            .chain(found.into_iter().flatten().map(|place| &self.rows[*place]))
    }
}

impl Deref for Folded {
    type Target = [Answer];

    fn deref(&self) -> &[Answer] {
        &self.rows
    }
}

/// A derived row and the standing it holds: the newest fact any of its
/// derivations consumed, as a row a rule derives outside a cycle stands
/// as the facts it was bound from. `None` for a row no derivation bound
/// from a fact, as for a value a formula computed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Answer {
    /// The derived conclusion.
    pub row: Row,
    /// The newest standing among the row's derivations.
    pub standing: Option<Standing>,
    /// The rule that gave the row: of several, the one that ranks first
    /// where candidates stand equal ([`newer_source`]). `None` of a row that
    /// is stored.
    pub installed: Option<RuleSource>,
    /// What the newest single derivation of the row stands as, the one
    /// `installed` is the source of, where that is not what the row stands
    /// as: derivations raised together may stand above each of them, and
    /// the source of the row is asked of them one by one, so that it is the
    /// same in whatever order they are found.
    pub newest: Option<Box<Standing>>,
    /// Which reads of its concept find the row, where not all of those that
    /// find what is in the primary layer do.
    pub found: Option<Arc<Found>>,
    /// Whether a rule that reads nothing of the recursion gives the row. It
    /// is there without the recursion, which did not make it.
    pub given: bool,
    /// The newest standing of each operand's own fact among the row's
    /// derivations, in the order of `row`, for a row of a concept of several
    /// fields: a field stands as its own fact does, not as a newer one
    /// beside it, so what it is passed on to elects it by that. Empty for a
    /// row of an attribute concept, which `standing` speaks for.
    pub fields: Vec<Option<Standing>>,
    /// The other values of the row's own cell its derivations read, by
    /// identity key: what the row displaces as a candidate for the
    /// cell. The exit ranks a cell's candidates by these successions
    /// ([`rank_successions`]). Empty for a row of a concept that is not
    /// an attribute, or of a rule that does not read its own relation.
    pub displaced: BTreeSet<Vec<u8>>,
    /// The row as it was stored or concluded, where the types its concept
    /// declares read a number of it as another: set at the exit
    /// (`read_out`).
    pub held: Option<Box<Row>>,
    /// Whether the row reads as one before it in what a read answers
    /// (`mark_repeats`).
    pub repeats: bool,
    /// Whether the row lost to one that was elected before it, in a ring of
    /// cells that read each other ([`winners`]): a read of one value elects it
    /// only where it finds none that did not ([`keep_handed_on`]).
    pub passed_over: bool,
}

/// Which reads of its concept find a row a cycle holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Found {
    /// One read of the concept's stored facts, where the cycle reads them in
    /// several ways: a fact is in a layer, and one read finds it where
    /// another does not. With the layer the fact is in, for a read that binds
    /// it.
    Read(LayersRead, Option<LayerId>),
    /// Those that find what is deduced in this layer, another than the
    /// primary.
    In(LayerId),
}

impl Found {
    /// The reads that find what is deduced in `layer`.
    fn deduced(layer: LayerId) -> Option<Arc<Self>> {
        (!layer.is_primary()).then(|| Arc::new(Found::In(layer)))
    }
}

impl Answer {
    /// A row standing as `standing`, displacing nothing.
    pub fn new(row: Row, standing: Option<Standing>) -> Self {
        Answer {
            row,
            standing,
            installed: None,
            newest: None,
            found: None,
            given: false,
            fields: Vec::new(),
            displaced: BTreeSet::new(),
            held: None,
            repeats: false,
            passed_over: false,
        }
    }

    /// Whether a read of its concept in `layers` finds this row.
    pub(super) fn is_found(&self, layers: &LayersRead) -> bool {
        match self.found.as_deref() {
            Some(Found::Read(read, _)) => read == layers,
            Some(Found::In(layer)) => layers.find(*layer),
            None => layers.find_primary(),
        }
    }

    /// This row deduced in `layer`.
    pub(crate) fn in_layer(mut self, layer: LayerId) -> Self {
        self.found = Found::deduced(layer);
        self
    }

    /// The layer the row is in, as a read binding it finds it.
    pub(crate) fn layer(&self) -> LayerId {
        match self.found.as_deref() {
            Some(Found::Read(_, Some(layer)) | Found::In(layer)) => *layer,
            Some(Found::Read(_, None)) | None => LayerId::primary(),
        }
    }

    /// Whether a row derived from this one could differ for `derived`,
    /// another derivation of it found by the reads that find this one: one
    /// newer, itself or in a field.
    fn gains(&self, derived: &Answer) -> bool {
        raises(&derived.standing, &self.standing)
            || derived
                .fields
                .iter()
                .zip(&self.fields)
                .any(|(derived, held)| raises(derived, held))
    }

    /// Stand each field as the newer of its fact and that of `others`, the
    /// fields of another derivation of this row.
    fn raise_fields(&mut self, others: &[Option<Standing>]) {
        for (held, other) in self.fields.iter_mut().zip(others) {
            raise(held, other.as_ref());
        }
    }

    /// What the operand at `index` of the row stands as: its own fact, or
    /// the row where no fact is its own.
    fn standing_at(&self, index: usize) -> Option<&Standing> {
        self.fields
            .get(index)
            .and_then(Option::as_ref)
            .or(self.standing.as_ref())
    }

    /// Add `derived`, another derivation of this row found by the reads that
    /// find this one: the row stands as the newer, itself and in each field,
    /// and displaces what is displaced by either.
    fn take(&mut self, derived: Answer) {
        let sourced = self.newer_of(derived.sourced().cloned(), derived.installed);
        self.raise_fields(&derived.fields);
        raise(&mut self.standing, derived.standing.as_ref());
        self.displaced.extend(derived.displaced);
        self.given |= derived.given;
        self.source_at(sourced);
    }

    /// What the derivation `installed` is the source of stands as: the
    /// newest single one of the row.
    fn sourced(&self) -> Option<&Standing> {
        self.newest.as_deref().or(self.standing.as_ref())
    }

    /// Note that the derivation `installed` is the source of stands as
    /// `sourced`, once the row stands as it will.
    fn source_at(&mut self, sourced: Option<Standing>) {
        self.newest = match sourced {
            Some(sourced) if Some(&sourced) != self.standing.as_ref() => Some(Box::new(sourced)),
            _ => None,
        };
    }

    /// Count as given by `installed`, the source of another derivation of
    /// the row that stands as `standing`, where that one is newer than the
    /// newest counted so far, or stands equal and ranks first
    /// ([`newer_source`]). Answers what the one counted stands as, for
    /// [`source_at`](Self::source_at).
    fn newer_of(
        &mut self,
        standing: Option<Standing>,
        installed: Option<RuleSource>,
    ) -> Option<Standing> {
        let held = self.sourced().cloned();
        let one = (standing.as_ref(), installed.as_ref());
        match newer_source(one, (held.as_ref(), self.installed.as_ref())) {
            true => {
                self.installed = installed;
                standing
            }
            false => held,
        }
    }

    /// [`newer_of`](Self::newer_of) for a row that stands as it did.
    fn take_source(&mut self, standing: Option<&Standing>, installed: Option<RuleSource>) {
        let sourced = self.newer_of(standing.cloned(), installed);
        self.source_at(sourced);
    }
}

/// Whether `derived` says more than `held` ([`Standing::raises`]).
fn raises(derived: &Option<Standing>, held: &Option<Standing>) -> bool {
    match (derived, held) {
        (Some(derived), Some(held)) => derived.raises(held),
        (derived, held) => derived.is_some() && held.is_none(),
    }
}

/// Stand `held` as `other` too ([`Standing::raise`]).
pub(super) fn raise(held: &mut Option<Standing>, other: Option<&Standing>) {
    match (held.as_mut(), other) {
        (Some(held), Some(other)) => held.raise(other),
        (None, Some(other)) => *held = Some(other.clone()),
        (_, None) => {}
    }
}

/// Storage for the answers accumulated during a fixpoint run. The
/// trait is the swap point for bounded-memory (disk-backed)
/// implementations; the evaluator only ever appends, advances, and
/// scans.
pub trait AnswerTable {
    /// Stage a freshly derived row. Returns `true` when the row is new,
    /// or known but now stands newer than any earlier derivation of it
    /// found by the reads that find this one, or is found by one that found
    /// none (which must reach the rows derived from it, so the row re-enters
    /// the delta);
    /// `false` otherwise. What a known row
    /// displaces grows by what this derivation displaced either way:
    /// nothing derived from the row reads it, so it need not re-enter
    /// the delta for that.
    fn insert(&mut self, concept: &Entity, answer: Answer) -> bool;

    /// End the round: staged rows become the new delta and join the
    /// total. Returns `true` when the new delta is non-empty (the
    /// fixpoint has not converged).
    fn advance(&mut self) -> bool;

    /// Every row derived for the concept so far, including the
    /// current delta.
    fn total(&self, concept: &Entity) -> Vec<Answer>;

    /// The rows first derived, or raised to a newer standing, in the
    /// previous round.
    fn delta(&self, concept: &Entity) -> Vec<Answer>;
}

/// In-memory [`AnswerTable`]. [`Value`] has no total order (floats),
/// so rows are deduplicated by their [`row_key`] and stored in sorted
/// maps for deterministic iteration.
///
/// A row is held once for the reads of its concept that find all of them
/// ([`Answer::found`]), and once for each read of the stored facts alone that
/// finds it, where the cycle reads them in several ways: nearly always one.
///
/// Keeping the newest derivation of each loses nothing. A derived row stands
/// as the newest of the facts bound to its value, or of all it cites
/// ([`standing_of`]), a maximum either way, so a newer premise never gives
/// an older row. This needs a variable several premises bind to stand as the
/// newest of them whichever is joined last (`Match::cite_variable_standing`).
#[derive(Clone, Debug, Default)]
pub struct InMemoryAnswerTable {
    total: Rows,
    delta: Rows,
    staged: Rows,
    /// The rules left out of the rows ([`settle`]).
    left_out: LeftOut,
    /// The rows the recursion made, counted once there are enough that they
    /// may be too many.
    made: Option<Made>,
    /// What finds the rows a change meets and tells those it moved, for a
    /// table carried from change to change ([`carry`](Self::carry)). One that
    /// is read once is walked, and keeps none of it.
    carried: Option<Carried>,
    /// What the rows the recursion made weigh, those staged with them, where
    /// it makes any.
    weight: Option<Weight>,
    /// The rows of the total by the thing they are about, of each concept
    /// [`index`](Self::index) was asked to keep them of.
    about: BTreeMap<Entity, AboutEach>,
    /// The rows given by the rules that read nothing of the recursion, each
    /// as those alone give it, where a rule elects a value of what the
    /// recursion concludes.
    given: Option<Rows>,
    /// The rows by their cell, of each relation a value of which a rule of
    /// the recursion elects, where one does.
    cells: Option<Cells>,
    /// What the rows come to once nothing rests on a value that lost
    /// ([`winners`]), where something did.
    settled: Option<Box<InMemoryAnswerTable>>,
}

/// The keys ([`row_key`]) of the rows about each thing.
type AboutEach = HashMap<Entity, BTreeSet<Key>>;

/// How many rows of a concept are walked sooner than an index of them is
/// kept.
const INDEXED_FROM: usize = 256;

/// The thing `row` is about.
fn thing(row: &Row) -> Option<&Entity> {
    match row.get(THIS) {
        Some(Value::Entity(this)) => Some(this),
        _ => None,
    }
}

/// The operand that holds the thing a row is about.
const THIS: &str = "this";

/// The rules a recursion was evaluated without.
#[derive(Clone, Debug, Default)]
struct LeftOut {
    rules: BTreeSet<Entity>,
}

impl LeftOut {
    fn of(rules: &[Quarantine]) -> Self {
        LeftOut {
            rules: rules.iter().map(|left| left.rule.clone()).collect(),
        }
    }
}

/// The rows of each concept, by [`row_key`]. A component is a few concepts,
/// so finding one by order costs a comparison or two where a hash reads its
/// whole name.
type Rows = BTreeMap<Entity, BTreeMap<Key, Held>>;

/// The identity of a row ([`row_key`]), shared by all that hold the row.
type Key = Arc<[u8]>;

/// A row, once for each read that finds it apart from the others
/// ([`Answer::found`]): nearly always one, held in place.
#[derive(Debug, Clone)]
struct Held {
    first: Answer,
    others: Vec<Answer>,
}

impl Held {
    fn of(first: Answer) -> Self {
        Held {
            first,
            others: Vec::new(),
        }
    }

    fn iter(&self) -> iter::Chain<iter::Once<&Answer>, slice::Iter<'_, Answer>> {
        iter::once(&self.first).chain(&self.others)
    }

    /// The answer at `index` of [`iter`](Self::iter).
    fn at(&mut self, index: usize) -> &mut Answer {
        match index {
            0 => &mut self.first,
            index => &mut self.others[index - 1],
        }
    }

    /// The derivation held that is found by the reads that find `answer`.
    fn beside(&mut self, answer: &Answer) -> Option<&mut Answer> {
        iter::once(&mut self.first)
            .chain(&mut self.others)
            .find(|held| held.found == answer.found)
    }
}

/// Every answer `rows` hold.
fn answers(rows: Option<&BTreeMap<Key, Held>>) -> Vec<&Answer> {
    let mut answers = Vec::with_capacity(rows.map_or(0, BTreeMap::len));
    for held in rows.into_iter().flat_map(BTreeMap::values) {
        answers.push(&held.first);
        answers.extend(&held.others);
    }
    answers
}

/// The derivation a row stands by among `held`, the newest, displacing what
/// any of them does, each field as new as in any of them; `None` where there
/// is none.
fn stands_by<'t>(held: impl IntoIterator<Item = &'t Answer>) -> Option<Answer> {
    let mut held = held.into_iter();
    let mut chosen = held.next()?;
    let mut rest = Vec::new();
    for answer in held {
        let other = match answer.standing > chosen.standing {
            true => mem::replace(&mut chosen, answer),
            false => answer,
        };
        rest.push(other);
    }
    let mut answer = chosen.clone();
    let mut sourced = answer.sourced().cloned();
    answer.newest = None;
    for other in rest {
        // The source of the newest of them all, as one read's derivations
        // are counted ([`Answer::take`]).
        answer.newest = sourced.take().map(Box::new);
        sourced = answer.newer_of(other.sourced().cloned(), other.installed.clone());
        answer.newest = None;
        raise(&mut answer.standing, other.standing.as_ref());
        answer.displaced.extend(other.displaced.iter().cloned());
        answer.raise_fields(&other.fields);
    }
    answer.source_at(sourced);
    Some(answer)
}

/// Each of `rows` as it stands by the answers among its own that `finds`
/// takes, but the rows it takes none of. Nearly always it takes them all, so
/// the room for them is made at once.
fn standing(rows: Option<&BTreeMap<Key, Held>>, finds: impl Fn(&Answer) -> bool) -> Vec<Answer> {
    let mut answers = Vec::with_capacity(rows.map_or(0, BTreeMap::len));
    for held in rows.into_iter().flat_map(BTreeMap::values) {
        answers.extend(stands_by(held.iter().filter(|answer| finds(answer))));
    }
    answers
}

/// How a read of a concept from outside the component finds its rows.
struct Finding {
    layers: LayersRead,
    /// Whether it binds the layer of a row, and so finds one that is in
    /// several once in each.
    binds: bool,
}

impl Finding {
    fn of(concept: &ConceptDescriptor) -> Self {
        Finding {
            layers: read_of(concept, None),
            binds: layer_slot(concept).is_some(),
        }
    }

    /// The row `held` as the read finds it, with the layer it is in where the
    /// read binds that.
    fn each(&self, held: &Held) -> BTreeMap<Option<u32>, Answer> {
        let mut layers: BTreeMap<Option<u32>, Vec<&Answer>> = BTreeMap::new();
        for answer in held.iter().filter(|answer| answer.is_found(&self.layers)) {
            let layer = self.binds.then(|| answer.layer().get());
            layers.entry(layer).or_default().push(answer);
        }
        let each = layers.into_iter();
        each.filter_map(|(layer, held)| Some((layer, stands_by(held)?)))
            .collect()
    }
}

/// The identity of a row: each operand's name and value's
/// [`identity_key`](Value::identity_key), length-framed, in the row's
/// name order. Injective over values, so two rows share a key exactly
/// when they hold the same operands with the same values, a number
/// derived as the natural 3 and as the float 3.0 being one value as it
/// is one fact in storage, and a pure function of the row, so the sorted
/// tables iterate in one order in every process. Framed by hand rather
/// than through dag-cbor: the key is taken once per derived row, and the
/// serializer's dispatch was a twentieth of a recursive rule's
/// evaluation.
pub(crate) fn row_key(row: &Row) -> Vec<u8> {
    key_of(row.iter())
}

/// [`row_key`] of some operands of a row.
pub(super) fn key_of<'r>(row: impl Iterator<Item = (&'r str, &'r Value)>) -> Vec<u8> {
    let mut key = Vec::new();
    for (operand, value) in row {
        key.extend_from_slice(&(operand.len() as u32).to_be_bytes());
        key.extend_from_slice(operand.as_bytes());
        let bytes = value.identity_key();
        key.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        key.extend_from_slice(&bytes);
    }
    key
}

impl InMemoryAnswerTable {
    /// Every row derived for the concept so far, as each of its reads finds
    /// it.
    fn total_rows(&self, concept: &Entity) -> Vec<&Answer> {
        let rows = answers(self.total.get(concept));
        // A walk of a table that is carried reads what no change should.
        #[cfg(test)]
        if let Some(carried) = &self.carried {
            carried.reads(rows.len());
        }
        rows
    }

    /// [`total_rows`](Self::total_rows) of the previous round.
    fn delta_rows(&self, concept: &Entity) -> Vec<&Answer> {
        answers(self.delta.get(concept))
    }

    /// The table a read leaving the component reads.
    fn answering(&self) -> &Self {
        self.settled.as_deref().unwrap_or(self)
    }

    /// Settles what the rows come to where some rest on a value that lost.
    async fn settle<'a, Env>(
        &mut self,
        members: &BTreeMap<Entity, Member>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        self.settled = winners::settle(members, self, env, descent)
            .await?
            .map(Box::new);
        Ok(())
    }

    /// Finds the rows by the entities they hold from now on, and notes those
    /// that change.
    fn carry(&mut self, members: &BTreeMap<Entity, Member>) {
        if self.carried.is_none() {
            self.carried = Some(Carried::of(members, &self.total));
            self.about = BTreeMap::new();
        }
    }

    /// The rows of `concept` that can hold each of `bound`, whichever read finds
    /// them: every one that does, and perhaps some that do not. `None` where
    /// nothing of `bound` tells the rows it keeps apart: a table that is carried
    /// does by every operand, and one read once by the thing a row is about, of
    /// a concept it was asked to [`index`](Self::index).
    fn meeting(&self, concept: &Entity, bound: &[(&str, Entity)]) -> Option<Vec<&Answer>> {
        if let Some(carried) = &self.carried {
            return carried.find(&self.total, concept, bound);
        }
        let (_, this) = bound.iter().find(|(operand, _)| *operand == THIS)?;
        self.rows_about(concept, this)
    }

    /// The rows of `concept` about each of `things`, each as `finding` finds
    /// it.
    fn rows_of(
        &self,
        concept: &Entity,
        things: &BTreeSet<Entity>,
        finding: &Finding,
    ) -> Vec<Answer> {
        let rows = self.total.get(concept);
        let mut about = Vec::new();
        for of in things {
            let found = self.meeting(concept, &[(THIS, of.clone())]);
            let keys: BTreeSet<Vec<u8>> = found
                .unwrap_or_else(|| self.total_rows(concept))
                .iter()
                .filter(|answer| thing(&answer.row) == Some(of))
                .map(|answer| row_key(&answer.row))
                .collect();
            let held = keys.iter().filter_map(|key| rows?.get(&key[..]));
            about.extend(held.flat_map(|held| finding.each(held)).map(|(_, row)| row));
        }
        about
    }

    /// The rows of [`total_rows`](Self::total_rows) a premise reading the
    /// concept in `layers` joins with.
    fn total_found(&self, concept: &Entity, layers: &LayersRead) -> Vec<&Answer> {
        found(self.total_rows(concept), layers)
    }

    /// The rows of [`delta_rows`](Self::delta_rows) a premise reading the
    /// concept in `layers` joins with.
    fn delta_found(&self, concept: &Entity, layers: &LayersRead) -> Vec<&Answer> {
        found(self.delta_rows(concept), layers)
    }

    /// The rows a read of `concept` leaving the component finds, once in each
    /// layer where the read binds it.
    fn found(&self, concept: &ConceptDescriptor) -> Vec<Answer> {
        let finding = Finding::of(concept);
        let rows = self.total.get(&ProgramAnalysis::node(concept));
        if !finding.binds {
            return standing(rows, |answer| answer.is_found(&finding.layers));
        }
        let rows = rows.into_iter().flat_map(BTreeMap::values);
        rows.flat_map(|held| finding.each(held))
            .map(|(_, row)| row)
            .collect()
    }

    /// Keeps the rows of `concept` by the thing they are about from here on,
    /// once there are enough of them. A rule that reads the recursion more
    /// than once joins each new row with those about one thing, in each of as
    /// many rounds as the recursion takes. A table that is carried keeps them
    /// by every operand as it is.
    fn index(&mut self, concept: &Entity) {
        let Some(rows) = self.total.get(concept) else {
            return;
        };
        let kept = self.carried.is_some() || self.about.contains_key(concept);
        if kept || rows.len() < INDEXED_FROM {
            return;
        }
        let mut about = AboutEach::new();
        for (key, held) in rows {
            if let Some(this) = thing(&held.first.row) {
                let keys = about.entry(this.clone()).or_default();
                keys.insert(key.clone());
            }
        }
        self.about.insert(concept.clone(), about);
    }

    /// The rows of `concept` about `this`, whichever read finds them, where they
    /// are kept so.
    fn rows_about(&self, concept: &Entity, this: &Entity) -> Option<Vec<&Answer>> {
        let keys = self.about.get(concept)?.get(this);
        let rows = self.total.get(concept)?;
        let held = keys.into_iter().flatten().filter_map(|key| rows.get(key));
        Some(held.flat_map(Held::iter).collect())
    }

    /// Whether the total holds the row of `key` ([`row_key`]).
    fn holds(&self, concept: &Entity, key: &[u8]) -> bool {
        self.total
            .get(concept)
            .is_some_and(|rows| rows.contains_key(key))
    }

    /// Remove a row from the total (DRed's over-delete step), whichever
    /// read finds it. Between evaluations the delta and staging areas are drained,
    /// so the total is the only place a retained row lives.
    fn remove(&mut self, concept: &Entity, row: &Row) {
        let key = row_key(row);
        if let Some(rows) = self.given.as_mut().and_then(|given| given.get_mut(concept)) {
            rows.remove(&key[..]);
        }
        let removed = self
            .total
            .get_mut(concept)
            .and_then(|rows| rows.remove_entry(&key[..]));
        let Some((key, held)) = removed else {
            return;
        };
        if let Some(carried) = &mut self.carried {
            carried.note(concept, &key, Some(&held));
            carried.remove(concept, &key, &held.first.row);
        }
        if let Some(cells) = &mut self.cells {
            cells.remove(concept, &key, &held.first.row);
        }
        if let Some(about) = self.about.get_mut(concept)
            && let Some(this) = thing(row)
            && let Some(keys) = about.get_mut(this)
        {
            keys.remove(&key);
            if keys.is_empty() {
                about.remove(this);
            }
        }
        if let Some(made) = &mut self.made
            && let Some(given) = made.holding(concept, held.iter())
        {
            made.drops(concept, &held.first.row, given);
        }
        if let Some(weight) = &mut self.weight
            && weight.finds.holding(concept, held.iter()) == Some(false)
        {
            weight.drops(concept, &held.first.row);
        }
    }

    /// Stage a row a rule gave that reads nothing of the recursion.
    fn give(&mut self, concept: &Entity, answer: Answer) {
        self.stage(concept, answer, true);
    }

    fn stage(&mut self, concept: &Entity, mut answer: Answer, given: bool) -> bool {
        answer.given = given;
        let key = row_key(&answer.row);
        if given && let Some(rows) = &mut self.given {
            match rows
                .entry(concept.clone())
                .or_default()
                .entry(key[..].into())
            {
                Entry::Vacant(row) => {
                    row.insert(Held::of(answer.clone()));
                }
                Entry::Occupied(mut row) => match row.get_mut().beside(&answer) {
                    Some(held) => held.take(answer.clone()),
                    None => row.get_mut().others.push(answer.clone()),
                },
            }
        }
        let held = self
            .total
            .get_mut(concept)
            .and_then(|rows| rows.get_mut(&key[..]));
        if let Some(weight) = &mut self.weight {
            let staged = self.staged.get(concept).and_then(|rows| rows.get(&key[..]));
            let places = held.as_deref().into_iter().chain(staged);
            let before = weight
                .finds
                .holding(concept, places.clone().flat_map(Held::iter));
            let after = weight.finds.holding(
                concept,
                places.clone().flat_map(Held::iter).chain([&answer]),
            );
            let first = places.map(|places| &places.first.row).next();
            match (before == Some(false), after == Some(false)) {
                (false, true) => weight.holds(concept, &answer.row),
                (true, false) => weight.drops(concept, first.unwrap_or(&answer.row)),
                _ => {}
            }
        }
        let beside = |held: &Answer| held.found == answer.found;
        let at = held
            .as_deref()
            .and_then(|held| held.iter().position(beside));
        if let Some((held, at)) = held.zip(at) {
            if given && !held.at(at).given {
                let made = self.made.as_mut();
                let made = made.filter(|made| made.holding(concept, held.iter()) == Some(false));
                held.at(at).given = true;
                if let Some(made) = made
                    && made.holding(concept, held.iter()) == Some(true)
                {
                    made.gives(concept, &held.first.row);
                }
            }
            // What a held row displaces grows in place, below, and another
            // rule may become its source.
            let known = held.at(at);
            let sourced =
                known.installed != answer.installed || known.sourced() != answer.sourced();
            if let Some(carried) = &mut self.carried
                && (sourced || !answer.displaced.is_empty())
            {
                carried.note(concept, &key[..].into(), Some(held));
            }
            let known = held.at(at);
            if !known.gains(&answer) {
                let sourced = answer.sourced().cloned();
                known.displaced.extend(answer.displaced);
                known.take_source(sourced.as_ref(), answer.installed);
                return false;
            }
            let mut raised = known.clone();
            raised.take(answer);
            answer = raised;
        }
        let staged = self.staged.entry(concept.clone()).or_default();
        match staged.entry(key.into()) {
            Entry::Vacant(row) => {
                row.insert(Held::of(answer));
            }
            Entry::Occupied(mut row) => {
                let held = row.get_mut();
                match held.beside(&answer) {
                    Some(staged) => {
                        staged.take(answer);
                        return false;
                    }
                    None => held.others.push(answer),
                }
            }
        }
        true
    }

    fn held(&self) -> usize {
        self.total.values().map(BTreeMap::len).sum()
    }

    /// Begins to count the rows once there are more than `from`, which are too
    /// few to be too many: counting names the place of every row.
    fn count(&mut self, members: &BTreeMap<Entity, Member>, from: usize) {
        if self.made.is_none() && self.held() > from {
            let mut made = Made::new(counting(members));
            for (concept, rows) in &self.total {
                for places in rows.values() {
                    if let Some(given) = made.holding(concept, places.iter()) {
                        made.holds(concept, &places.first.row, given);
                    }
                }
            }
            self.made = Some(made);
        }
    }

    /// Weighs the rows held and staged, where the recursion through `members`
    /// makes any.
    fn weigh(&mut self, members: &BTreeMap<Entity, Member>) {
        let counting = counting(members);
        if counting.growing.is_empty() {
            self.weight = None;
            return;
        }
        if self
            .weight
            .as_ref()
            .is_some_and(|held| held.is_by(&counting))
        {
            return;
        }
        let mut weight = Weight::new(counting);
        for (concept, rows) in &self.total {
            for places in rows.values() {
                if weight.finds.holding(concept, places.iter()) == Some(false) {
                    weight.holds(concept, &places.first.row);
                }
            }
        }
        for (concept, rows) in &self.staged {
            for (key, places) in rows {
                let held = self.total.get(concept).and_then(|rows| rows.get(key));
                let held = held.into_iter().flat_map(Held::iter);
                let before = weight.finds.holding(concept, held.clone());
                let after = weight.finds.holding(concept, held.chain(places.iter()));
                match (before == Some(false), after == Some(false)) {
                    (false, true) => weight.holds(concept, &places.first.row),
                    (true, false) => weight.drops(concept, &places.first.row),
                    _ => {}
                }
            }
        }
        self.weight = Some(weight);
    }

    /// Whether the rows made weigh more than `limit`.
    fn too_heavy(&self, limit: Limit) -> bool {
        self.weight
            .as_ref()
            .is_some_and(|weight| weight.bytes > limit.weight)
    }

    /// Leaves of `derived` one of each row of `concept` not held yet, or
    /// that other reads find, once they weigh so much that they may be too
    /// heavy: what they weigh then.
    fn thin(&self, concept: &Entity, derived: &mut Vec<Answer>) -> usize {
        let Some(weight) = &self.weight else {
            return 0;
        };
        let staged = self.staged.get(concept);
        let mut seen: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        let mut kept: Vec<Answer> = Vec::new();
        let mut weighs = 0;
        for answer in mem::take(derived) {
            let key = row_key(&answer.row);
            let total = self.total.get(concept).and_then(|rows| rows.get(&key[..]));
            let staged = staged.and_then(|rows| rows.get(&key[..]));
            let places = total.into_iter().chain(staged);
            let known = weight
                .finds
                .holding(concept, places.flat_map(Held::iter))
                .is_some();
            let alike = seen.entry(key).or_default();
            if alike.is_empty() && !known {
                weighs += weight.of(concept, &answer.row);
            }
            match alike.iter().find(|at| kept[**at].found == answer.found) {
                Some(at) => kept[*at].take(answer),
                None => {
                    alike.push(kept.len());
                    kept.push(answer);
                }
            }
        }
        *derived = kept;
        weighs
    }

    /// Works out which rows count ([`Made::recount`]).
    async fn recount(&mut self, open: &[(Entity, BTreeSet<String>)], turn: &mut Turn) {
        let every = self.held();
        let Some(made) = &mut self.made else {
            return;
        };
        let mut rows = Vec::new();
        for (concept, held) in &self.total {
            for held in held.values() {
                if let Some(given) = made.holding(concept, held.iter()) {
                    rows.push((concept, &held.first.row, given));
                }
            }
        }
        made.recount(&rows, every, open, turn).await;
    }

    /// Drops the table. One that went over a limit holds so many rows that
    /// freeing them takes many turns.
    async fn let_go(self, turn: &mut Turn) {
        let given = self.given.unwrap_or_default();
        for tables in [self.staged, self.delta, self.total, given] {
            for mut rows in tables.into_values() {
                while let Some(row) = rows.pop_first() {
                    drop(row);
                    turn.took(1).await;
                }
            }
        }
        for mut keys in self.about.into_values().flat_map(HashMap::into_values) {
            while let Some(key) = keys.pop_first() {
                drop(key);
                turn.took(1).await;
            }
        }
    }
}

/// The answers among `rows` that a read in `layers` finds.
fn found<'t>(mut rows: Vec<&'t Answer>, layers: &LayersRead) -> Vec<&'t Answer> {
    rows.retain(|answer| answer.is_found(layers));
    rows
}

/// The operands `terms` bind to a value of their own.
fn bound(terms: &Parameters) -> BTreeSet<String> {
    let bound = terms
        .iter()
        .filter(|(_, term)| term.name().is_some() || term.as_constant().is_some());
    bound.map(|(operand, _)| operand.to_string()).collect()
}

/// The reads of the recursion that leave open an operand that does not grow,
/// each with those it binds.
fn open_reads(members: &BTreeMap<Entity, Member>, made: &Made) -> Vec<(Entity, BTreeSet<String>)> {
    let mut open = Vec::new();
    for split in members.values().flat_map(|member| &member.rules) {
        for read in &split.occurrences {
            let concept = ProgramAnalysis::node(&read.predicate);
            let binds = bound(&read.terms);
            if leaves_open(read, &concept, &binds, made) {
                open.push((concept, binds));
            }
        }
    }
    open.sort();
    open.dedup();
    open
}

fn leaves_open(
    read: &ConceptQuery,
    concept: &Entity,
    binds: &BTreeSet<String>,
    made: &Made,
) -> bool {
    read.predicate
        .operands()
        .any(|operand| !made.grows(concept, &operand) && !binds.contains(&operand))
}

/// The place `read` found its row at, as `matched` binds it. A layer the read
/// binds is no part of it: a row is at one place in whatever layer it is.
fn read_at(read: &ConceptQuery, matched: &Match, made: &Made) -> Site {
    let concept = ProgramAnalysis::node(&read.predicate);
    let binds = bound(&read.terms);
    let layer = layer_slot(&read.predicate);
    let row: Row = read
        .terms
        .iter()
        .filter(|(operand, _)| Some(operand.as_str()) != layer)
        .filter_map(|(operand, term)| match term.as_constant() {
            Some(value) => Some((operand.to_string(), value.clone())),
            None => match matched.lookup(term) {
                Ok(Binding::Present(value)) => Some((operand.to_string(), value)),
                _ => None,
            },
        })
        .collect();
    let place = match leaves_open(read, &concept, &binds, made) {
        true => opened(&binds, &row),
        false => made.place(&concept, &row),
    };
    (concept, place)
}

impl AnswerTable for InMemoryAnswerTable {
    fn insert(&mut self, concept: &Entity, answer: Answer) -> bool {
        self.stage(concept, answer, false)
    }

    fn advance(&mut self) -> bool {
        self.delta = mem::take(&mut self.staged);
        for (concept, rows) in &self.delta {
            let total = self.total.entry(concept.clone()).or_default();
            let mut about = self.about.get_mut(concept);
            for (key, raised) in rows {
                match total.entry(key.clone()) {
                    Entry::Vacant(row) => {
                        if let Some(about) = &mut about
                            && let Some(this) = thing(&raised.first.row)
                        {
                            let keys = about.entry(this.clone()).or_default();
                            keys.insert(key.clone());
                        }
                        if let Some(made) = &mut self.made
                            && let Some(given) = made.holding(concept, raised.iter())
                        {
                            made.holds(concept, &raised.first.row, given);
                        }
                        if let Some(carried) = &mut self.carried {
                            carried.note(concept, key, None);
                            carried.add(concept, key, &raised.first.row);
                        }
                        if let Some(cells) = &mut self.cells {
                            cells.add(concept, key, &raised.first.row);
                        }
                        row.insert(raised.clone());
                    }
                    Entry::Occupied(mut row) => {
                        if let Some(carried) = &mut self.carried {
                            carried.note(concept, key, Some(row.get()));
                        }
                        let held = row.get_mut();
                        let made = self.made.as_mut();
                        let made = made.map(|made| (made.holding(concept, held.iter()), made));
                        for answer in raised.iter() {
                            match held.beside(answer) {
                                // What it displaces may have grown since the
                                // raised one was copied from it.
                                Some(known) => {
                                    let given = known.given || answer.given;
                                    let displaced = mem::take(&mut known.displaced);
                                    // And another derivation may have
                                    // become its source.
                                    let sourced = known.sourced().cloned();
                                    let source = known.installed.take();
                                    *known = answer.clone();
                                    known.given = given;
                                    known.displaced.extend(displaced);
                                    known.take_source(sourced.as_ref(), source);
                                }
                                None => held.others.push(answer.clone()),
                            }
                        }
                        if let Some((before, made)) = made {
                            match (before, made.holding(concept, held.iter())) {
                                (None, Some(given)) => {
                                    made.holds(concept, &held.first.row, given);
                                }
                                (Some(false), Some(true)) => made.gives(concept, &held.first.row),
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
        self.delta.values().any(|rows| !rows.is_empty())
    }

    fn total(&self, concept: &Entity) -> Vec<Answer> {
        standing(self.total.get(concept), |_| true)
    }

    fn delta(&self, concept: &Entity) -> Vec<Answer> {
        standing(self.delta.get(concept), |_| true)
    }
}

/// The standing a row projected from `matched` holds: that of the newest
/// fact the match cites, drawn, for an attribute concept, from the fact
/// that bound its field ([`Match::derived_standing`]). This is how a
/// rule's row stands outside a cycle, so a value stands the same whether
/// or not its relation is recursive. What the row
/// displaces of its own cell is kept apart ([`Answer::displaced`]) and
/// ranked at the exit.
fn standing_of(descriptor: &ConceptDescriptor, matched: &Match) -> Option<Standing> {
    descriptor
        .attribute_field()
        .and_then(|(name, _)| matched.derived_standing(name))
        .or_else(|| matched.standing())
}

/// The standing of each operand of `row`, projected from `matched`, as
/// [`Answer::fields`] holds them.
fn fields_of(descriptor: &ConceptDescriptor, row: &Row, matched: &Match) -> Vec<Option<Standing>> {
    match descriptor.attribute_field() {
        Some(_) => Vec::new(),
        None => row
            .keys()
            .map(|operand| matched.standing_of(operand))
            .collect(),
    }
}

/// The key operand beside the canonical value operand, which an
/// occurrence of an attribute concept binds a keyed collection's key
/// under.
static VALUE_KEY: LazyLock<String> = LazyLock::new(|| The::key_operand(ConceptDescriptor::VALUE));

/// The values of its own cell a row `split` derived as `matched`
/// displaces: every other value of the cell an occurrence of the rule's
/// own relation read, by identity key. The values an occurrence read
/// are bound on the row under the occurrence's terms, so nothing is
/// recorded at the read; the row is asked once, here, when the
/// concept is an attribute concept and the row names its entity and
/// value. Empty for a rule with no such occurrence, at no cost.
fn displaced_by(member: &Member, split: &SplitRule, matched: &Match) -> BTreeSet<Vec<u8>> {
    let mut displaced = BTreeSet::new();
    if !split.own.iter().any(|own| *own) {
        return displaced;
    }
    let Some((name, _)) = member.descriptor.attribute_field() else {
        return displaced;
    };
    let (Some(this), Some(value)) = (matched.value_of("this"), matched.value_of(name)) else {
        return displaced;
    };
    let key = matched.value_of(&member.key_operand);
    for (occurrence, own) in split.occurrences.iter().zip(&split.own) {
        if !own {
            continue;
        }
        let read = |param: &str| -> Option<&Value> {
            match occurrence.terms.get(param)? {
                Term::Constant(constant) => Some(constant),
                Term::Variable {
                    name: Some(variable),
                    ..
                } => matched.value_of(variable),
                Term::Variable { name: None, .. } => None,
            }
        };
        if read("this") != Some(this) || read(&VALUE_KEY) != key {
            continue;
        }
        if let Some(found) = read(ConceptDescriptor::VALUE)
            && !found.same_number(value)
        {
            displaced.insert(found.identity_key());
        }
    }
    displaced
}

/// Rank each cell's candidates among `rows` by succession, writing the
/// rank into each row's standing, so the election that follows prefers
/// a rewrite to what it read. A candidate that displaces another ranks
/// after it; the rank is the longest chain of displacements leading to
/// the candidate. Rewrites that read each other back form a cycle,
/// which no rank orders: its members share the rank of the chain into
/// the cycle, and stand as concurrent candidates the election settles
/// by version, cause and value. `field` is the operand the rows hold
/// the cell's value under.
pub fn rank_successions(rows: &mut [Answer], field: &str) {
    // Nothing displaced, nothing to rank: the case of every relation no
    // rule rewrites from itself.
    if rows.iter().all(|answer| answer.displaced.is_empty()) {
        return;
    }
    let key_operand = The::key_operand(field);
    // The rows of each cell, by the cell's identity, with each row's
    // value identity.
    let mut cells: BTreeMap<Vec<u8>, Vec<(usize, Vec<u8>)>> = BTreeMap::new();
    for (index, answer) in rows.iter().enumerate() {
        let (Some(this), Some(value)) = (answer.row.get("this"), answer.row.get(field)) else {
            continue;
        };
        let mut cell = this.identity_key();
        if let Some(key) = answer.row.get(&key_operand) {
            cell.extend(key.identity_key());
        }
        cells
            .entry(cell)
            .or_default()
            .push((index, value.identity_key()));
    }
    for members in cells.values() {
        if members.len() < 2 {
            continue;
        }
        // Edges from each candidate to the candidates displacing it,
        // among the cell's rows.
        let position = |value: &[u8]| members.iter().position(|(_, held)| held == value);
        let count = members.len();
        let mut displaces: Vec<Vec<usize>> = vec![Vec::new(); count];
        for (to, (index, _)) in members.iter().enumerate() {
            for value in &rows[*index].displaced {
                if let Some(from) = position(value)
                    && from != to
                {
                    displaces[from].push(to);
                }
            }
        }
        // Reachability by displacement, closed: two candidates reaching
        // each other are one cycle.
        let mut reaches: Vec<Vec<bool>> = (0..count)
            .map(|from| {
                let mut seen = vec![false; count];
                let mut stack = displaces[from].clone();
                while let Some(next) = stack.pop() {
                    if !seen[next] {
                        seen[next] = true;
                        stack.extend(displaces[next].iter().copied());
                    }
                }
                seen
            })
            .collect();
        for (from, reached) in reaches.iter_mut().enumerate() {
            reached[from] = false;
        }
        let same_cycle = |a: usize, b: usize| reaches[a][b] && reaches[b][a];
        // The longest chain of displacements into each candidate,
        // counted across cycles only: relaxed until nothing moves,
        // which a chain of at most `count` steps bounds.
        let mut rank = vec![0u32; count];
        loop {
            let mut moved = false;
            for from in 0..count {
                for &to in &displaces[from] {
                    let through = if same_cycle(from, to) {
                        rank[from]
                    } else {
                        rank[from] + 1
                    };
                    if rank[to] < through {
                        rank[to] = through;
                        moved = true;
                    }
                }
            }
            if !moved {
                break;
            }
        }
        for (at, (index, _)) in members.iter().enumerate() {
            if rank[at] == 0 {
                continue;
            }
            let standing = rows[*index]
                .standing
                .get_or_insert_with(|| Standing::new(None));
            standing.succession = rank[at];
        }
    }
}

/// Join one caller row against one derived row: bind the caller's
/// terms to the row's operand values, treating conflicts (a term
/// already bound to a different value, or a constant that doesn't
/// match) as a non-match. Operands the row resolved to `Absent`
/// bind absent, so optional concept fields keep their left-join
/// semantics.
pub fn join(
    input: &Match,
    terms: &Parameters,
    row: &Row,
) -> Result<Option<Match>, EvaluationError> {
    join_in(input, terms, row, None)
}

/// The parameter a read binds the layer of each row under, with the layer
/// the row is in.
type Slot<'s> = (&'s str, Value);

/// [`join`], with the layer the row is in under its own parameter.
fn join_in(
    input: &Match,
    terms: &Parameters,
    row: &Row,
    slot: Option<&Slot<'_>>,
) -> Result<Option<Match>, EvaluationError> {
    let mut merged = input.clone();
    for (param, term) in terms.iter() {
        let layer = slot.filter(|(slot, _)| slot == param);
        match (
            layer.map(|(_, layer)| layer).or_else(|| row.get(param)),
            term,
        ) {
            (Some(value), Term::Variable { name: Some(_), .. }) => {
                if merged.bind(term, value.clone()).is_err() {
                    return Ok(None);
                }
            }
            (Some(value), Term::Constant(expected)) => {
                if !Asked::Written(expected).met_by(value) {
                    return Ok(None);
                }
            }
            (None, Term::Variable { name: Some(_), .. }) => {
                if merged.bind_absent(term).is_err() {
                    return Ok(None);
                }
            }
            (None, Term::Constant(_)) => return Ok(None),
            // A blank binds nothing, and is of its type all the same.
            (Some(value), Term::Variable { name: None, .. }) => {
                if term.kind().is_some_and(|kind| !kind.reads(value)) {
                    return Ok(None);
                }
            }
            (None, Term::Variable { name: None, .. }) => {}
        }
    }
    Ok(Some(merged))
}

/// The type of each field of `descriptor` that declares a number type.
fn number_fields(descriptor: &ConceptDescriptor) -> Vec<(String, Kind)> {
    descriptor
        .with()
        .iter()
        .filter_map(|(name, field)| {
            let declared = field
                .content_type()
                .filter(|declared| declared.is_number())?;
            Some((name.to_string(), Kind::from(declared)))
        })
        .collect()
}

/// Whether some field of `descriptor` has a type that reads several numbers
/// as one.
pub(crate) fn reads_several(descriptor: &ConceptDescriptor) -> bool {
    number_fields(descriptor)
        .iter()
        .any(|(_, kind)| matching::reads_several(kind))
}

/// The type `descriptor` declares for a field, where it is a number.
pub(crate) fn declared(descriptor: &ConceptDescriptor) -> impl Fn(&str) -> Option<Kind> {
    let fields = number_fields(descriptor);
    move |name| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, kind)| kind.clone())
    }
}

/// `occurrence` with each field read through the type its concept declares:
/// the table holds a value as it was stored or concluded, whichever rule of
/// the cycle concluded it and under which type, and a premise reads it as the
/// stored scan of the field would.
fn reading_declared(occurrence: ConceptQuery) -> ConceptQuery {
    let mut occurrence = occurrence.asking_floats();
    let fields = occurrence.predicate.with().iter();
    let typed: Vec<(String, Kind)> = fields
        .filter_map(|(name, field)| Some((name.to_string(), Kind::from(field.content_type()?))))
        .collect();
    for (name, declared) in typed {
        // A blank binds nothing, and reads values of the type all the same.
        // A field no term is given for is one.
        let term = match occurrence.terms.get(&name) {
            None => Term::blank(),
            Some(term @ Term::Variable { .. }) => term.clone(),
            Some(_) => continue,
        };
        let kind = match term.kind() {
            Some(own) => own.intersect(&declared).unwrap_or(declared),
            None => declared,
        };
        occurrence.terms.insert(name, term.with_kind(kind));
    }
    occurrence
}

/// `occurrence`, a field's read of its relation in the concept's own rule,
/// with a number read as the table holds it: the row it makes holds the
/// number stored or concluded, and is read through the field's type where it
/// is read.
fn reading_held(mut occurrence: ConceptQuery) -> ConceptQuery {
    for (name, _) in number_fields(&occurrence.predicate) {
        let held = occurrence.terms.get(&name).and_then(Term::name);
        if let Some(held) = held.map(str::to_string) {
            occurrence.terms.insert(name, Term::var(held));
        }
    }
    occurrence
}

/// The rows of a component as the types `descriptor` declares read them,
/// each keeping what it was read from where that is another number
/// ([`Answer::held`]). A row holding a number its field's type does not
/// read is no row.
pub(crate) fn read_out(rows: Vec<Answer>, descriptor: &ConceptDescriptor) -> Vec<Answer> {
    let fields: Vec<(String, Kind)> = match descriptor.attribute_field() {
        Some((name, field)) => field
            .content_type()
            .map(|declared| (name.to_string(), Kind::from(declared)))
            .into_iter()
            .collect(),
        None => number_fields(descriptor),
    };
    if fields.is_empty() {
        return rows;
    }
    rows.into_iter()
        .filter_map(|mut answer| {
            for (name, kind) in &fields {
                let Some(value) = answer.row.get(name) else {
                    continue;
                };
                if matches!(kind, Kind::Primitive(_)) && kind.admits(value) {
                    continue;
                }
                let read = kind.view(value.clone())?;
                if !read.same_number(value) && answer.held.is_none() {
                    answer.held = Some(Box::new(answer.row.clone()));
                }
                if let Some(value) = answer.row.get_mut(name) {
                    *value = read;
                }
            }
            Some(answer)
        })
        .collect()
}

/// Each of `rows` holding its numbers as they were stored or concluded, as
/// they were before their types read them ([`read_out`]).
pub(crate) fn hold(rows: &mut [Answer]) {
    for answer in rows {
        if let Some(held) = answer.held.take() {
            answer.row = *held;
        }
    }
}

/// Mark each of `rows` ([`read_out`]) that reads as a row before it: two
/// numbers of one cell that a field's type reads as one are one row to a
/// read of the field, and two only to a number written out.
pub(crate) fn mark_repeats(rows: &mut [Answer]) {
    if rows.iter().all(|answer| answer.held.is_none()) {
        return;
    }
    let mut seen = HashSet::new();
    for answer in rows {
        answer.repeats = !seen.insert(row_key(&answer.row));
    }
}

/// `input` joined with `answer`'s row, standing as it stands; `None` where
/// they do not meet ([`meet`]). `slot` is the parameter the read binds the
/// layer of the row under, if it does.
pub(crate) fn met(
    answer: &Answer,
    input: &Match,
    terms: &Parameters,
    written: &[(String, Value)],
    slot: Option<&str>,
) -> Result<Option<Match>, EvaluationError> {
    let slot = slot.map(|slot| (slot, Value::Entity(answer.layer().entity())));
    let Some(mut merged) = meet(answer, input, terms, written, slot.as_ref())? else {
        return Ok(None);
    };
    cite(&mut merged, terms, answer);
    Ok(Some(merged))
}

/// `input` joined with `answer`'s row; `None` where they do not meet. `written` names the operands `terms` asks
/// for by a number written out ([`written_in`]): each is met by what the row
/// was read from ([`Answer::held`]) and holds that number, whatever type
/// reads the row. Any other operand is met by what the row reads as.
#[inline(always)]
fn meet(
    answer: &Answer,
    input: &Match,
    terms: &Parameters,
    written: &[(String, Value)],
    slot: Option<&Slot<'_>>,
) -> Result<Option<Match>, EvaluationError> {
    let row = if written.is_empty() {
        if answer.repeats {
            return Ok(None);
        }
        Cow::Borrowed(&answer.row)
    } else {
        let held = answer.held.as_deref().unwrap_or(&answer.row);
        let mut row = answer.row.clone();
        for (operand, number) in written {
            if !held
                .get(operand)
                .is_some_and(|stored| Asked::Written(number).met_by(stored))
            {
                return Ok(None);
            }
            if let Some(value) = row.get_mut(operand) {
                *value = number.clone();
            }
        }
        Cow::Owned(row)
    };
    join_in(input, terms, &row, slot)
}

/// `input` joined with each row of `folded` it meets ([`meet`]), two rows
/// that read as one being one answer. `lookup` finds them, and is kept from
/// one input to the next.
pub(super) fn meeting(
    folded: &[Answer],
    lookup: &mut Lookup,
    input: &Match,
    terms: &Parameters,
) -> Result<Vec<Match>, EvaluationError> {
    let written = written_in(input, terms);
    // Rows that read as one may each meet a number written out.
    let mut answered =
        (!written.is_empty() && folded.iter().any(|answer| answer.repeats)).then(HashSet::new);
    let mut merged = Vec::new();
    let operands = terms.iter().map(|(operand, term)| (operand.as_str(), term));
    for answer in lookup.find(folded, operands, input) {
        if let Some(row) = meet(answer, input, terms, &written, None)?
            && answered
                .as_mut()
                .is_none_or(|answered| answered.insert(row_key(&answer.row)))
        {
            merged.push(row);
        }
    }
    Ok(merged)
}

/// The decimals written with their places that `input` asks `terms` for, by
/// operand.
pub(crate) fn written_in(input: &Match, terms: &Parameters) -> Vec<(String, Value)> {
    terms
        .iter()
        .filter_map(|(operand, term)| {
            let value = match term {
                Term::Constant(value) => value,
                Term::Variable {
                    name: Some(name), ..
                } if input.written(name) => input.value_of(name)?,
                Term::Variable { .. } => return None,
            };
            matching::by_places(value).then(|| (operand.clone(), value.clone()))
        })
        .collect()
}

/// A component member's rule split into its in-component concept
/// premises (the *recursive occurrences*, evaluated from the answer
/// table) and everything else (the *base premises*, evaluated
/// top-down).
#[derive(Clone)]
struct SplitRule {
    rule: DeductiveRule,
    /// Since when the rule is in force. `None` for the concept's own reading
    /// of what is stored.
    installed: Option<Installed>,
    /// The rule as the source of its rows, by its own install: what ranks
    /// them where they stand equal with another rule's, as a read off the
    /// cycle ranks them.
    source: Option<RuleSource>,
    /// The identities the rule is held under, sorted.
    held: Vec<Entity>,
    occurrences: Vec<ConceptQuery>,
    /// The concept each occurrence reads, as the table names it.
    reads: Vec<Entity>,
    /// For each occurrence, the layers it reads its concept in: which rows
    /// of the table it finds.
    layers: Vec<LayersRead>,
    /// For each occurrence, the parameter it binds the layer of each row
    /// under, if it does.
    slots: Vec<Option<String>>,
    /// For each occurrence, whether it reads the relation the rule
    /// derives: a cell it binds is one the conclusion may displace
    /// ([`displaced_by`]).
    own: Vec<bool>,
    /// For each occurrence, the slots of the body that a row of it may bind
    /// to a value they do not take (see [`fit::unsure`]). None for most.
    unsure: Vec<Vec<Check>>,
    base: Vec<Premise>,
    /// Whether it is the concept's own rule, which copies its stored facts:
    /// its rows hold each number as it is stored.
    stored: bool,
    /// The layers the concept's own rule reads its stored facts in, where the
    /// cycle reads them in several ways, with the parameter that read binds
    /// the layer of each fact under, if it does.
    read: Option<(LayersRead, Option<String>)>,
    /// The type the concept's own rule reads its stored facts through, where
    /// it copies them for a read of a type: of a cell of one value it copies
    /// the newest that type reads.
    lens: Option<Kind>,
    /// The layer an installed rule concludes in.
    head: HeadLayer,
    /// Which reads find what the rule concludes ([`Answer::found`]), where
    /// that is the same for all of it.
    found: Option<Arc<Found>>,
}

impl SplitRule {
    /// Whose the rule's premises are: the rules it is held under.
    fn maker(&self) -> Maker {
        Maker::held_as(self.held.as_slice(), self.rule.analysis()).about("this")
    }

    /// Split `rule`, one of the concept `descriptor`'s in the component of
    /// `root`, the cycle `on`; `stored` where it is the concept's own. `named` is the
    /// spelling of each concept its rows are held under, the first met,
    /// which an occurrence of a concept not met before adds to.
    fn of(
        rule: &DeductiveRule,
        stored: bool,
        descriptor: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        (root, on): (&Entity, usize),
        named: &mut HashMap<Entity, ConceptDescriptor>,
    ) -> Result<Self, EvaluationError> {
        let entity = ProgramAnalysis::node(descriptor);
        let mut occurrences = Vec::new();
        let mut reads = Vec::new();
        let mut layers = Vec::new();
        let mut slots = Vec::new();
        let mut own = Vec::new();
        let mut base = Vec::new();
        // The body is planned a few premises at a time, which do not tell what
        // the others read.
        let premises: Vec<Premise> = rule.analysis().premises().cloned().collect();
        let premises = match stored {
            true => premises,
            false => collected(premises),
        };
        for premise in &premises {
            match in_component(premise, analysis, root, on)? {
                Some(query) => {
                    // An occurrence names the concept under the
                    // premise's spelling; the table holds the rows of
                    // an attribute concept under its canonical one,
                    // and those of a concept of several fields, which
                    // is the same concept whatever its fields are
                    // called, under the first spelling met. A stored
                    // rule keeps none of its author's field names.
                    let query = query.canonical();
                    let target = ProgramAnalysis::node(&query.predicate);
                    let held = named
                        .entry(target.clone())
                        .or_insert_with(|| query.predicate.clone());
                    let query =
                        (query.respelled(held)).map_err(|error| EvaluationError::Planning {
                            message: error.to_string(),
                        })?;
                    let query = match stored {
                        true => reading_held(query),
                        // A premise planned with the rest of a body is
                        // given the types the rule infers, its head's among
                        // them. One read from the table gets them here.
                        false => {
                            let types = &rule.analysis().types;
                            reading_declared(Planner::typed(query, types))
                        }
                    };
                    own.push(
                        target == entity
                            && query.predicate.attribute_field().is_some()
                            && descriptor.attribute_field().is_some(),
                    );
                    layers.push(read_of(&query.predicate, Some(&query.terms)));
                    reads.push(target);
                    slots.push(layer_slot(&query.predicate).map(str::to_string));
                    occurrences.push(query);
                }
                None if stored => base.push(holding_stored(premise)),
                None => base.push(premise.clone()),
            }
        }
        let typed = rule.analysis().types.typed_slots();
        let head = HeadLayer::of(rule);
        Ok(SplitRule {
            unsure: occurrences
                .iter()
                .map(|occurrence| fit::unsure(typed, occurrence))
                .collect(),
            rule: rule.clone(),
            installed: None,
            source: None,
            held: Vec::new(),
            occurrences,
            reads,
            layers,
            slots,
            own,
            base,
            stored,
            read: None,
            lens: None,
            found: match &head {
                HeadLayer::In(layer) if !stored => Found::deduced(*layer),
                _ => None,
            },
            head,
        })
    }

    /// `plan`, of premises of this rule, each step of it that makes a value
    /// told apart as the rule's. The concept's own rule reads each value as it
    /// is stored.
    fn reading(&self, plan: Conjunction) -> Conjunction {
        let plan = plan.made_by(|| self.maker());
        if !self.stored {
            return plan;
        }
        let plan = plan.reading_stored();
        match &self.lens {
            Some(kind) => plan.narrowed(&[(ConceptDescriptor::VALUE.to_string(), kind.clone())]),
            None => plan,
        }
    }

    /// Which reads find what `row`, a row of the body, concludes
    /// ([`Answer::found`]); `None` where it concludes nothing, being bound to
    /// a layer no conclusion can be in.
    fn found(&self, row: &Match) -> Option<Option<Arc<Found>>> {
        if self.stored {
            // The fact it copies is in the layer the read binds, if it does.
            let Some((read, Some(slot))) = &self.read else {
                return Some(self.found.clone());
            };
            let Some(Value::Entity(layer)) = row.value_of(slot) else {
                return None;
            };
            let found = Found::Read(read.clone(), Some(LayerId::of(layer)));
            return Some(Some(Arc::new(found)));
        }
        match &self.head {
            HeadLayer::In(_) => Some(self.found.clone()),
            HeadLayer::Bound(_) => Some(Found::deduced(self.head.at(row)?)),
            HeadLayer::Nowhere => None,
        }
    }

    /// Bind the occurrence at `index` from a table row, as
    /// [`bind_occurrence`] does. `false` too where the row holds a value
    /// that a premise of the body reads by and cannot take.
    fn bind(&self, matched: &mut Match, index: usize, answer: &Answer) -> bool {
        let slot = self.slots[index].as_deref();
        bind_occurrence(matched, &self.occurrences[index], slot, answer)
            && self.unsure[index].iter().all(|check| check.admits(matched))
    }

    /// Whether `seed`, bound from a new fact or a row to derive again, holds
    /// only values that the premises of the body can take.
    fn takes(&self, seed: &Match) -> bool {
        fit::fits(self.rule.analysis().types.typed_slots(), seed)
    }
}

/// A component member: its descriptor (for row projection), its split
/// rules, and the key operand beside its attribute field when it is an
/// attribute concept over a keyed collection.
#[derive(Clone)]
struct Member {
    descriptor: ConceptDescriptor,
    /// Its operands, by the names its rows share.
    operands: Vec<Arc<str>>,
    rules: Vec<SplitRule>,
    /// The layers the component reads the concept in, once for each way.
    reads: Vec<LayersRead>,
    key_operand: String,
}

/// How a component reads the stored facts of `concept`, asked for `terms`:
/// the layers it reads and, of a relation, whether it elects one value of a
/// cell and the type it reads through, the one the concept declares or else
/// that of the caller's term. What another type holds is a fact of another
/// attribute, and takes no part in an election.
fn read_of(concept: &ConceptDescriptor, terms: Option<&Parameters>) -> LayersRead {
    let layers = LayersRead::of(concept, None);
    let Some((name, field)) = concept.attribute_field() else {
        return layers;
    };
    let kind = match field.content_type() {
        Some(declared) => Some(Kind::from(declared)),
        None => terms
            .and_then(|terms| terms.get(name))
            .and_then(read_kind)
            .map(|kind| kind.stored())
            .filter(|kind| !reads_any(kind)),
    };
    layers.through(kind, Election::of(field).elects())
}

/// The premise's in-component occurrence, when it reads what the cycle `on`
/// of `root` yields: an ordinary premise, joined from the
/// answer table. A negation or an optional read of such a concept
/// tests for absence in a set the cycle is still deriving, which the
/// program analysis quarantines a rule over; one left is an error.
///
/// An attribute premise reads its relation as the relation's attribute
/// concept does ([`AttributeQuery::relation_read`]), and is an
/// occurrence of that concept when the concept is in the cycle. One that
/// asks for a fact's cause, pick or whether it was deduced has no row of the
/// table to read them from, and is refused. A read in layers no rule of the
/// concept concludes in finds stored facts alone and is no occurrence.
///
/// [`AttributeQuery::relation_read`]: crate::AttributeQuery::relation_read
fn in_component(
    premise: &Premise,
    analysis: &ProgramAnalysis,
    root: &Entity,
    on: usize,
) -> Result<Option<ConceptQuery>, EvaluationError> {
    // An attribute read of a keyed collection's entries reads the
    // collection top-down: inside its own cycle it would read it anew at
    // every step. The analysis sets a rule of such a cycle aside
    // (`Polarity::Opaque`); one left is refused here, as an absence test
    // is, rather than recursing without end.
    let read = match premise {
        Premise::Assert(Proposition::Attribute(read))
        | Premise::Unless(Negation(Proposition::Attribute(read))) => Some(&**read),
        Premise::Assert(Proposition::OptionalAttribute(read)) => Some(read.query()),
        _ => None,
    };
    if let Some((collection, _, _)) = read.and_then(|read| read.unrewritten_collection_read())
        && analysis.yielding(&collection) == Yielded::By(on)
    {
        let target = ProgramAnalysis::node(&collection.predicate);
        return Err(EvaluationError::AbsenceThroughRecursion {
            concept: root.to_string(),
            target: target.to_string(),
        });
    }
    let (query, absence, plain) = match premise {
        Premise::Assert(Proposition::Concept(query)) => (query.clone(), query.widens(), true),
        Premise::Unless(Negation(Proposition::Concept(query))) => (query.clone(), true, true),
        Premise::Assert(Proposition::Attribute(read)) => match read.relation_read() {
            Some((query, ranking)) => {
                let plain = query.asks(ranking.as_ref()).is_none();
                (query, false, plain)
            }
            None => return Ok(None),
        },
        Premise::Unless(Negation(Proposition::Attribute(read))) => match read.relation_read() {
            Some((query, _)) => (query, true, true),
            None => return Ok(None),
        },
        Premise::Assert(Proposition::OptionalAttribute(read)) => {
            match read.query().relation_read() {
                Some((query, _)) => (query, true, true),
                None => return Ok(None),
            }
        }
        _ => return Ok(None),
    };
    if analysis.yielding(&query) != Yielded::By(on) || !analysis.reaches(&query.predicate) {
        return Ok(None);
    }
    let target = || ProgramAnalysis::node(&query.predicate);
    if absence {
        return Err(EvaluationError::AbsenceThroughRecursion {
            concept: root.to_string(),
            target: target().to_string(),
        });
    }
    if !plain {
        return Err(EvaluationError::Store(format!(
            "an attribute read of `{}` inside its own cycle of rules asks for a fact's \
             cause, pick or whether it was deduced, which the cycle's rows do not keep",
            target()
        )));
    }
    Ok(Some(query))
}

/// Bind one recursive occurrence's terms from a table row, as
/// [`join`] does: an operand the row lacks is an optional field the
/// row resolved to `Absent`, and binds so. Every variable the row
/// binds cites its operand's standing, so a value a rule passes on
/// stands as it does here. Returns `false` when the row conflicts
/// with the bindings accumulated so far (the combination is a
/// non-match).
fn bind_occurrence(
    matched: &mut Match,
    occurrence: &ConceptQuery,
    slot: Option<&str>,
    answer: &Answer,
) -> bool {
    let slot = slot.map(|slot| (slot, Value::Entity(answer.layer().entity())));
    match join_in(matched, &occurrence.terms, &answer.row, slot.as_ref()) {
        Ok(Some(merged)) => {
            *matched = merged;
            cite(matched, &occurrence.terms, answer);
            true
        }
        _ => false,
    }
}

/// Cite for every variable of `terms` that the row of `answer` binds what
/// its operand stands as, keeping a newer standing the variable already
/// cites. `matched` stands at least as new as the row, also where the read
/// binds nothing of it: one of constants alone.
pub(crate) fn cite(matched: &mut Match, terms: &Parameters, answer: &Answer) {
    let Some(standing) = &answer.standing else {
        return;
    };
    for (index, operand) in answer.row.keys().enumerate() {
        if let Some(name) = terms.get(operand).and_then(Term::shared_name)
            && let Some(standing) = answer.standing_at(index)
        {
            matched.cite_variable_standing(name, standing.clone());
        }
    }
    matched.stand_as_new(standing);
}

/// Add every named term of a read to `scope`.
fn add_terms(scope: &mut Environment, reading: &ConceptQuery) {
    for (_, term) in reading.terms.iter() {
        if let Some(name) = term.name() {
            scope.add(name);
        }
    }
}

/// `operand` as the rows hold it: the two names nearly every row has are held
/// once.
pub(crate) fn operand_name(operand: &str) -> Arc<str> {
    static THIS: LazyLock<Arc<str>> = LazyLock::new(|| Arc::from("this"));
    static VALUE: LazyLock<Arc<str>> = LazyLock::new(|| Arc::from(ConceptDescriptor::VALUE));
    match operand {
        "this" => THIS.clone(),
        ConceptDescriptor::VALUE => VALUE.clone(),
        _ => operand.into(),
    }
}

/// The operands of `descriptor` as its rows hold them.
pub(crate) fn operand_names(descriptor: &ConceptDescriptor) -> Vec<Arc<str>> {
    descriptor
        .operands()
        .map(|operand| operand_name(&operand))
        .collect()
}

/// Project a rule's result match into a conclusion [`Row`]: one
/// entry per conclusion operand bound to a present value; operands
/// resolved to `Absent` (or never bound) are omitted. `None` for a match
/// no fact can be concluded from: one about what is no entity, or into a
/// keyed collection under a key that is no text.
pub(crate) fn project(
    descriptor: &ConceptDescriptor,
    operands: &[Arc<str>],
    matched: &Match,
) -> Option<Row> {
    let present =
        operands.iter().filter_map(
            |operand| match matched.lookup(&Term::<Any>::var(&**operand)) {
                Ok(Binding::Present(value)) => Some((operand.clone(), value)),
                _ => None,
            },
        );
    let row: Row = present.collect();
    if !matches!(row.get("this"), Some(Value::Entity(_))) {
        return None;
    }
    let keyed = descriptor
        .with()
        .iter()
        .filter(|(_, field)| matches!(field.the(), The::Collection { .. }))
        .all(|(name, _)| {
            matches!(
                row.get(&The::key_operand(name)),
                None | Some(Value::String(_))
            )
        });
    keyed.then_some(row)
}

/// Discover the strongly connected component `on` of the queried concept:
/// starting from the root, follow in-component premises (each embeds
/// its target's full descriptor) and collect every member's rules,
/// split into recursive occurrences and base premises. Of a keyed collection,
/// the rules concluding an entry on the cycle, and those of what the cycle
/// reads together with it ([`ProgramAnalysis::is_read_with`]).
async fn discover<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    on: usize,
    env: &'a Env,
) -> Result<BTreeMap<Entity, Member>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let root_entity = ProgramAnalysis::node(root);
    let mut members: BTreeMap<Entity, Member> = BTreeMap::new();
    // The spelling of each concept its rows are held under: the first met.
    let mut named: HashMap<Entity, ConceptDescriptor> =
        HashMap::from([(root_entity.clone(), root.clone())]);
    let mut queue = vec![(root.clone(), read_of(root, None))];
    while let Some((descriptor, layers)) = queue.pop() {
        let entity = ProgramAnalysis::node(&descriptor);
        let known = members.get(&entity);
        if known.is_some_and(|member| member.reads.contains(&layers)) {
            continue;
        }
        let bundle = Provider::<SelectRules>::execute(env, descriptor.clone()).await?;
        // A concept read in other layers than before, or a relation read
        // through another type or of every value where it was of the last, is
        // another copy of its stored facts, and the same rules.
        let taken = match known {
            Some(_) => 1,
            None => usize::MAX,
        };
        // The type the cycle gives the concept: what is read with it takes
        // the rules of that type, as a read of it off the cycle does.
        let typed = (bundle.installed().iter())
            .filter(|rule| analysis.takes_apart() && analysis.is_on(rule, on))
            .find_map(|rule| rule.conclusion().attribute_field()?.1.content_type());
        let mut rules = Vec::new();
        let installs = iter::once(None).chain(bundle.installs().iter().cloned().map(Some));
        for (at, (rule, installed)) in bundle.rules().zip(installs).take(taken).enumerate() {
            // The concept's own rule comes first.
            let stored = at == 0;
            let read = || analysis.is_read_with(rule, on) && rule.concludes_for(typed);
            if !stored && !analysis.is_on(rule, on) && !read() {
                continue;
            }
            let identity = rule.compiled_identity();
            // As the bundle names it ([`ConceptRules::sources`]), so a read
            // on a cycle and one off it rank a rule's rows alike.
            let source = at
                .checked_sub(1)
                .and_then(|at| bundle.sources().get(at).cloned());
            let since = installed.map(|installed| match &identity {
                Some(rule) => analysis.in_force_since(rule, &installed).clone(),
                None => installed,
            });
            let mut split = SplitRule::of(
                rule,
                stored,
                &descriptor,
                analysis,
                (&root_entity, on),
                &mut named,
            )?;
            if stored {
                let slot = layer_slot(&descriptor).map(str::to_string);
                split.lens = layers.lens().cloned();
                split.read = Some((layers.clone(), slot));
                split.found = Some(Arc::new(Found::Read(layers.clone(), None)));
            }
            split.installed = since;
            split.source = source;
            split.held = identity.map_or_else(Vec::new, |rule| bundle.held_as(&rule));
            let reads = split.occurrences.iter().zip(&split.layers);
            queue.extend(reads.map(|(read, layers)| (read.predicate.clone(), layers.clone())));
            rules.push(split);
        }
        match members.entry(entity) {
            Entry::Occupied(mut member) => {
                member.get_mut().rules.extend(rules);
                member.get_mut().reads.push(layers);
            }
            Entry::Vacant(member) => {
                let key_operand = descriptor
                    .attribute_field()
                    .map(|(name, _)| The::key_operand(name))
                    .unwrap_or_default();
                member.insert(Member {
                    operands: operand_names(&descriptor),
                    descriptor,
                    rules,
                    reads: vec![layers],
                    key_operand,
                });
            }
        }
    }
    // A concept the cycle reads in one way has no fact that one read of it
    // finds and another does not.
    for member in members.values_mut() {
        let one = matches!(member.reads.as_slice(), [read] if read.find_primary());
        if one && layer_slot(&member.descriptor).is_none() {
            for split in member.rules.iter_mut().filter(|split| split.stored) {
                split.read = None;
                split.found = None;
            }
        }
    }
    Ok(members)
}

/// `premise`, a scan of stored facts, with its value read as it is stored.
fn holding_stored(premise: &Premise) -> Premise {
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => Premise::Assert(Proposition::Attribute(
            Box::new((**query).clone().holding_stored()),
        )),
        premise => premise.clone(),
    }
}

/// The rows `split` derives from `seed`, what a changed fact binds in the base
/// premise at `source`.
///
/// That premise is joined first, so all it binds tells the rows of `table`
/// apart, then the rows that share a variable with what is bound, then the
/// rest of the body ([`join_rest`]). The premise is evaluated, and not taken
/// as said: of a single-valued attribute it reads the one value that stands,
/// and of derived rows it binds what the change does not name.
#[allow(clippy::too_many_arguments)]
async fn fire_source<'a, Env>(
    member: &Member,
    split: &SplitRule,
    source: usize,
    (seed, mut scope): (Match, Environment),
    table: &InMemoryAnswerTable,
    settled: &mut Sourced,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut base = split.base.clone();
    let mut partials = vec![seed];
    let totals = Total::each(split, table);
    let mut held = Siblings::new(&totals);
    let mut siblings: Vec<usize> = (0..split.occurrences.len()).collect();
    let settled = settled.from(source, &scope);
    if !siblings.is_empty() && base[source].feasible(&scope).is_ok() {
        let premise = base.remove(source);
        let plan = match &settled.plan {
            Some(plan) => plan,
            None => settled
                .plan
                .insert(plan_stage(split, vec![premise], &scope)?),
        };
        partials = evaluate_stage(plan, partials, env, descent).await?;
        scope.absorb(&plan.binds);
        partials = held.join_connected(partials, split, &mut siblings, &mut scope)?;
    }
    if partials.is_empty() {
        return Ok(Vec::new());
    }
    let complete = join_rest(
        member,
        split,
        base,
        siblings,
        &mut held,
        partials,
        scope,
        &mut settled.stages,
        env,
        descent,
    )
    .await?;
    Ok(complete
        .iter()
        .filter_map(|complete| answer_complete(member, split, complete))
        .collect())
}

/// The plan of `premises` of the body of `split`, once what `scope` names is
/// bound. What a table or a new fact binds is checked as it is bound
/// ([`SplitRule`]), once, and not by each plan.
fn plan_stage(
    split: &SplitRule,
    premises: Vec<Premise>,
    scope: &Environment,
) -> Result<Conjunction, EvaluationError> {
    // The concept's own rule reads each value as it is stored.
    let types = match split.stored {
        true => Arc::new(TypeEnv::default()),
        false => split.rule.analysis().types.clone(),
    };
    let plan = Planner::with_types(premises, types)
        .plan_about(scope, Given::Fitting, false)
        .map_err(|error| EvaluationError::Planning {
            message: error.to_string(),
        })?;
    Ok(split.reading(plan))
}

/// Join `partials`, bound as `scope` says, through the rest of a
/// rule's body, in the order the bindings allow: a base premise as
/// soon as its inputs are bound, and a positive occurrence (an index
/// into the split's, read from `totals`) once nothing else can run,
/// preferring one that
/// shares a variable with what is bound. So a rule with several
/// occurrences joins them through the premises that connect them,
/// rather than pairing every row of one table with every row of
/// another and planning the body per pair. `stages` is the order the
/// first call from a scope settled, with each stage's plan: the order
/// is the same for every row that starts from that scope, so a later
/// call replays it without touching the premises.
///
/// A lookup that is kept joins one premise at a time and holds every row of
/// that step, those included that a plan of the premises together never holds.
/// Which premises make a step is chosen here, and not by who wrote the rule. So
/// where a rule goes over a limit with lookups kept, it keeps none from there
/// on, and is refused only where its plans go over one too.
#[allow(clippy::too_many_arguments)]
async fn join_rest<'a, Env>(
    member: &Member,
    split: &SplitRule,
    base: Vec<Premise>,
    siblings: Vec<usize>,
    held: &mut Siblings<'_, '_>,
    partials: Vec<Match>,
    scope: Environment,
    stages: &mut Stages,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let base = match stages.keeping {
        false => base,
        true => {
            let (siblings, partials, scope) = (siblings.clone(), partials.clone(), scope.clone());
            let joined = join_stages(
                member, split, base, siblings, held, partials, scope, stages, env, descent,
            );
            match joined.await {
                Err(error) if is_outgrown(&error) => {
                    stages.keeping = false;
                    stages.settled.clear();
                    split.base.clone()
                }
                joined => return joined,
            }
        }
    };
    join_stages(
        member, split, base, siblings, held, partials, scope, stages, env, descent,
    )
    .await
}

/// [`join_rest`], with lookups kept or not as `stages` says.
#[allow(clippy::too_many_arguments)]
async fn join_stages<'a, Env>(
    member: &Member,
    split: &SplitRule,
    mut base: Vec<Premise>,
    mut siblings: Vec<usize>,
    held: &mut Siblings<'_, '_>,
    mut partials: Vec<Match>,
    mut scope: Environment,
    stages: &mut Stages,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let ahead = stages.ahead;
    // Settled by an earlier row: replay. Every stage was settled then,
    // whatever that row derived, so nothing is left to decide here.
    if !stages.settled.is_empty() {
        for stage in &mut stages.settled {
            partials = match stage {
                Stage::Plan(plan, None) => evaluate_stage(plan, partials, env, descent).await?,
                Stage::Plan(plan, Some(reused)) => {
                    let room = &stages.room;
                    Box::pin(reused.join(split, plan, partials, ahead, room, env, descent)).await?
                }
                Stage::Lookup(plan, of, rows) => {
                    look_up(plan, of, rows, partials, env, descent).await?
                }
                Stage::Sibling(index) => {
                    let joined = light(held.join(partials, split, *index))?;
                    allow(descent, &joined).await;
                    joined
                }
            };
            if partials.is_empty() {
                break;
            }
        }
        return Ok(partials);
    }
    // The first row from this scope settles every stage, even once it
    // has nothing left to join (a stage over no rows costs its plan and
    // nothing else), so the rows after it only replay.
    // The concept's own rule reads each value as it is stored.
    let untyped = Arc::new(TypeEnv::default());
    let types = match split.stored {
        true => &untyped,
        false => &split.rule.analysis().types,
    };
    while !base.is_empty() || !siblings.is_empty() {
        let (mut ready, later): (Vec<Premise>, Vec<Premise>) = base
            .into_iter()
            .partition(|premise| premise.feasible(&scope).is_ok());
        base = later;
        if stages.keeping && ready.iter().any(|it| looks_up(it, &scope).is_some()) {
            // What binds nothing more only leaves rows out, and does so before
            // the lookups multiply them.
            let mut filters = Vec::new();
            let mut others = Vec::new();
            for premise in ready {
                let filters_only = looks_up(&premise, &scope).is_none()
                    && Planner::with_types(vec![premise.clone()], types.clone())
                        .plan_about(&scope, Given::Fitting, false)
                        .is_ok_and(|plan| plan.binds.iter().all(|name| scope.contains(name)));
                match filters_only {
                    true => filters.push(premise),
                    false => others.push(premise),
                }
            }
            ready = match filters.is_empty() {
                true => others,
                false => {
                    base.extend(others);
                    filters
                }
            };
        }
        let kept = ready.iter().enumerate().filter(|_| stages.keeping);
        let mut kept = kept.filter_map(|(at, premise)| Some((at, looks_up(premise, &scope)?)));
        if let Some((at, of)) = kept.next() {
            let premise = ready.remove(at);
            base.extend(ready);
            // Planned about the entity alone, as its rows answer for every
            // other binding.
            let mut about = Environment::new();
            of.name().into_iter().for_each(|name| {
                about.add(name);
            });
            let plan = Planner::with_types(vec![premise], types.clone())
                .plan_about(&about, Given::Fitting, false)
                .map_err(|error| EvaluationError::Planning {
                    message: error.to_string(),
                })?;
            let plan = split.reading(plan);
            let mut rows = HashMap::new();
            partials = look_up(&plan, &of, &mut rows, partials, env, descent).await?;
            scope.absorb(&plan.binds);
            stages.settled.push(Stage::Lookup(plan, of, rows));
        } else if !ready.is_empty() {
            let plan = plan_stage(split, ready, &scope)?;
            // What a rule that makes values joins is counted, and it is
            // refused by the count: that is of its plan alone.
            let mut reused = match stages.makes {
                true => None,
                false => Reused::of(&plan, &scope).map(Box::new),
            };
            partials = match &mut reused {
                None => evaluate_stage(&plan, partials, env, descent).await?,
                Some(reused) => {
                    let room = &stages.room;
                    Box::pin(reused.join(split, &plan, partials, ahead, room, env, descent)).await?
                }
            };
            scope.absorb(&plan.binds);
            stages.settled.push(Stage::Plan(plan, reused));
        } else if !siblings.is_empty() {
            let connected = siblings
                .iter()
                .position(|index| shares(&split.occurrences[*index], &scope));
            let index = siblings.remove(connected.unwrap_or(0));
            let occurrence = &split.occurrences[index];
            partials = light(held.join(partials, split, index))?;
            allow(descent, &partials).await;
            add_terms(&mut scope, occurrence);
            stages.settled.push(Stage::Sibling(index));
        } else {
            return Err(EvaluationError::Planning {
                message: format!(
                    "premises of a recursive rule for {} cannot be bound",
                    ProgramAnalysis::node(&member.descriptor)
                ),
            });
        }
    }
    Ok(partials)
}

/// One stage of a rule body after its leading rows are bound: a plan
/// over the premises that had become feasible, or a join with a sibling
/// occurrence's rows (an index into the split's occurrences).
enum Stage {
    /// A plan, and what of it is the same for each row, if any of it is.
    Plan(Conjunction, Option<Box<Reused>>),
    /// Lookups of what is stored of the entity a variable holds, kept with
    /// their rows by the entity.
    Lookup(Conjunction, Term<Any>, HashMap<Entity, Vec<Match>>),
    Sibling(usize),
}

/// The premises of `split` left to order once `stages` are settled: none,
/// or each of them where no row has settled any.
fn unsettled(split: &SplitRule, stages: &Stages) -> Vec<Premise> {
    match stages.settled.is_empty() {
        true => split.base.clone(),
        false => Vec::new(),
    }
}

/// How one rule's body is joined from what changed, by the premise that reads
/// the change and what the change binds: the same for every changed fact that
/// binds the same names there, so the first of them settles it and the others
/// replay it.
#[derive(Default)]
struct Sourced(Vec<((usize, Environment), FromSource)>);

/// The plan of the premise that reads the change, where it is joined first, and
/// the stages of what is joined after it.
#[derive(Default)]
struct FromSource {
    plan: Option<Conjunction>,
    stages: Stages,
}

impl Sourced {
    /// How the body is joined from the premise at `source` where `scope` is
    /// bound, empty until a change settles it.
    fn from(&mut self, source: usize, scope: &Environment) -> &mut FromSource {
        let mut known = self.0.iter();
        let known = known.position(|((at, bound), _)| *at == source && bound == scope);
        let at = known.unwrap_or_else(|| {
            let stages = Stages {
                room: room_of(self.0.iter().map(|(_, from)| &from.stages)),
                ..Stages::default()
            };
            let from = FromSource { plan: None, stages };
            self.0.push(((source, scope.clone()), from));
            self.0.len() - 1
        });
        &mut self.0[at].1
    }
}

/// The stages a rule body is joined by, once its first row settled them.
#[derive(Default)]
struct Stages {
    settled: Vec<Stage>,
    /// Whether to keep the rows of lookups by an entity: a rule of a recursion
    /// that makes values asks for those of the same few again for each made.
    /// Such a rule is joined from the whole of [`SplitRule::base`].
    keeping: bool,
    /// Whether the rule makes values, which are then bounded.
    makes: bool,
    /// What the stages may keep, with those of the rules beside it.
    room: Room,
    /// How many rows the rule has started from, and how many are left.
    ahead: Ahead,
}

/// The room the stages of `beside` share, or a new one where there are none.
fn room_of<'s>(beside: impl IntoIterator<Item = &'s Stages>) -> Room {
    let mut beside = beside.into_iter();
    beside.next().map(|it| it.room.clone()).unwrap_or_default()
}

/// The variable whose entity `premise` looks up what is stored of, about it or
/// of what names it, where `scope` binds that and not what is looked up.
fn looks_up(premise: &Premise, scope: &Environment) -> Option<Term<Any>> {
    let Premise::Assert(Proposition::Attribute(read)) = premise else {
        return None;
    };
    let of: Term<Any> = read.of().clone().into();
    let binds = |term: &Term<Any>| term.name().is_some_and(|name| scope.contains(name));
    let by = match (binds(&of), binds(read.is())) {
        (true, false) => of,
        (false, true) if of.name().is_some() => read.is().clone(),
        _ => return None,
    };
    let named = read.the().name().is_none_or(|name| !scope.contains(name));
    let cited = read.cause().name().is_some_and(|name| scope.contains(name));
    let layered = read.layer().name().is_some_and(|name| scope.contains(name));
    (named && !cited && !layered).then_some(by)
}

/// Each of `partials` with every row `plan` yields for the entity it holds
/// for `of`, those of one asked before out of `held`. The facts are the same
/// for as long as a recursion is evaluated.
async fn look_up<'a, Env>(
    plan: &Conjunction,
    of: &Term<Any>,
    held: &mut HashMap<Entity, Vec<Match>>,
    partials: Vec<Match>,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut next = Vec::new();
    let mut joined = Joined::of(Limit::kept());
    for partial in partials {
        let weight = partial.is_bounded().then(|| partial.weight());
        let Ok(Binding::Present(Value::Entity(entity))) = partial.lookup(of) else {
            next.extend(evaluate_counted(plan, vec![partial], &mut joined, env, descent).await?);
            continue;
        };
        if !held.contains_key(&entity) {
            let mut about = Match::eager();
            // Where the premise reads values of another type, no fact it reads
            // names an entity.
            let rows = match about.bind(of, Value::Entity(entity.clone())) {
                Ok(()) => evaluate_stage(plan, vec![about], env, descent).await?,
                Err(_) => Vec::new(),
            };
            held.insert(entity.clone(), rows);
        }
        for row in &held[&entity] {
            let Some(row) = partial.clone().combine(row) else {
                continue;
            };
            if let Some(weight) = weight {
                joined.take(&row, weight)?;
            }
            next.push(row);
        }
    }
    Ok(next)
}

/// What one stage joined the rows of a rule that makes values with: all of it
/// is held until the next stage, and a peer writes the rule and the facts.
struct Joined {
    rows: usize,
    weighs: usize,
    limit: Limit,
}

impl Joined {
    fn of(limit: Limit) -> Self {
        Joined {
            rows: 0,
            weighs: 0,
            limit,
        }
    }

    /// Count `row`, joined of one that weighed `before`.
    fn take(&mut self, row: &Match, before: usize) -> Result<(), EvaluationError> {
        self.rows += 1;
        self.weighs += row.weight().saturating_sub(before);
        match self.rows > self.limit.joined || self.weighs > self.limit.weight {
            true => Err(outgrown()),
            false => Ok(()),
        }
    }
}

/// Counts `rows`, which a rule read on `descent` goes on to hold.
async fn allow(descent: &Descent<'_>, rows: &[Match]) {
    for row in rows {
        descent.hold(row).await;
    }
}

/// Every row `plan` yields from each of `partials`.
async fn evaluate_stage<'a, Env>(
    plan: &Conjunction,
    partials: Vec<Match>,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut joined = Joined::of(Limit::large());
    evaluate_counted(plan, partials, &mut joined, env, descent).await
}

/// [`evaluate_stage`], counting what it joins in `joined`.
async fn evaluate_counted<'a, Env>(
    plan: &Conjunction,
    partials: Vec<Match>,
    joined: &mut Joined,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut next = Vec::new();
    for partial in partials {
        let held = partial.is_bounded().then(|| partial.weight());
        let plan = plan.clone().as_planned();
        let mut rows = pin!(plan.evaluate_within(partial.seed(), env, descent.clone()));
        let Some(held) = held else {
            while let Some(row) = rows.try_next().await? {
                descent.hold(&row).await;
                next.push(row);
            }
            continue;
        };
        while let Some(row) = rows.try_next().await? {
            joined.take(&row, held)?;
            next.push(row);
        }
    }
    Ok(next)
}

/// `rows`, those of one row joined with a table, unless they are of a rule
/// whose values are bounded and too heavy to go on with.
fn light(rows: Vec<Match>) -> Result<Vec<Match>, EvaluationError> {
    let bounded = rows.iter().filter(|row| row.is_bounded());
    match bounded.map(Match::weight).sum::<usize>() > Limit::large().weight {
        true => Err(outgrown()),
        false => Ok(rows),
    }
}

/// The rows of one occurrence by the entity an operand of them holds.
struct ByEntity<'t> {
    operand: String,
    rows: HashMap<&'t Entity, Vec<&'t Answer>>,
    /// The rows holding no entity there.
    others: Vec<&'t Answer>,
}

impl<'t> ByEntity<'t> {
    fn of(operand: &str, rows: &[&'t Answer]) -> Self {
        let mut by = ByEntity {
            operand: operand.to_string(),
            rows: HashMap::new(),
            others: Vec::new(),
        };
        for row in rows {
            match row.row.get(operand) {
                Some(Value::Entity(entity)) => by.rows.entry(entity).or_default().push(row),
                _ => by.others.push(row),
            }
        }
        by
    }
}

/// Whether `occurrence` reads a variable that `scope` binds.
fn shares(occurrence: &ConceptQuery, scope: &Environment) -> bool {
    let mut terms = occurrence.terms.iter();
    terms.any(|(_, term)| term.name().is_some_and(|name| scope.contains(name)))
}

/// The entities `matched` holds for the operands of `terms`.
fn entities_bound<'t>(matched: &Match, terms: &'t Parameters) -> Vec<(&'t str, Entity)> {
    terms
        .iter()
        .filter_map(|(operand, term)| match matched.lookup(term) {
            Ok(Binding::Present(Value::Entity(entity))) => Some((operand.as_str(), entity)),
            _ => None,
        })
        .collect()
}

/// The rows an occurrence is joined with.
enum Total<'t> {
    /// These.
    Rows(Vec<&'t Answer>),
    /// All the table holds of the concept, gathered where they are walked.
    Held {
        table: &'t InMemoryAnswerTable,
        concept: Entity,
        /// The layers the occurrence reads the concept in.
        layers: LayersRead,
        rows: OnceLock<Vec<&'t Answer>>,
    },
}

impl<'t> Total<'t> {
    /// What `table` holds for each occurrence of `split`.
    fn each(split: &SplitRule, table: &'t InMemoryAnswerTable) -> Vec<Self> {
        let concepts = split.reads.iter();
        concepts
            .zip(&split.layers)
            .map(|(concept, layers)| Total::Held {
                table,
                concept: concept.clone(),
                layers: layers.clone(),
                rows: OnceLock::new(),
            })
            .collect()
    }

    fn rows(&self) -> &[&'t Answer] {
        match self {
            Total::Rows(rows) => rows,
            Total::Held {
                table,
                concept,
                layers,
                rows,
            } => rows.get_or_init(|| table.total_found(concept, layers)),
        }
    }

    /// Those that can hold each of `bound`, where the table finds them.
    fn meeting(&self, bound: &[(&str, Entity)]) -> Option<Vec<&'t Answer>> {
        match self {
            Total::Rows(_) => None,
            Total::Held {
                table,
                concept,
                layers,
                ..
            } => Some(found(table.meeting(concept, bound)?, layers)),
        }
    }
}

/// The rows of one round that each occurrence is joined with.
struct Siblings<'s, 't> {
    totals: &'s [Total<'t>],
    /// Those of an occurrence joined more than once, by the entity it is
    /// joined about.
    by_entity: HashMap<usize, ByEntity<'t>>,
    /// The occurrences joined once.
    joined: BTreeSet<usize>,
}

impl<'s, 't> Siblings<'s, 't> {
    fn new(totals: &'s [Total<'t>]) -> Self {
        Siblings {
            totals,
            by_entity: HashMap::new(),
            joined: BTreeSet::new(),
        }
    }

    /// Each of `partials` joined with the rows of each of `siblings` that
    /// shares a variable with what is bound, which grows `scope`. Those that
    /// share none are left in `siblings`.
    fn join_connected(
        &mut self,
        mut partials: Vec<Match>,
        split: &SplitRule,
        siblings: &mut Vec<usize>,
        scope: &mut Environment,
    ) -> Result<Vec<Match>, EvaluationError> {
        while !partials.is_empty()
            && let Some(at) = siblings
                .iter()
                .position(|index| shares(&split.occurrences[*index], scope))
        {
            let index = siblings.remove(at);
            partials = light(self.join(partials, split, index))?;
            add_terms(scope, &split.occurrences[index]);
        }
        Ok(partials)
    }

    /// Each of `partials` joined with each row that binds against it as the
    /// occurrence of `split` at `index` reads them.
    fn join(&mut self, partials: Vec<Match>, split: &SplitRule, index: usize) -> Vec<Match> {
        let totals = self.totals;
        let mut next = Vec::new();
        for partial in &partials {
            // Most rows are about another thing than the one bound, told by
            // its name before anything is copied.
            let about = entities_bound(partial, &split.occurrences[index].terms);
            let elsewhere = |row: &Answer| {
                about.iter().any(|(operand, entity)| {
                    matches!(row.row.get(operand), Some(Value::Entity(held)) if held != entity)
                })
            };
            let mut add = |row: &Answer| {
                if elsewhere(row) {
                    return;
                }
                let mut joined = partial.clone();
                if split.bind(&mut joined, index, row) {
                    next.push(joined);
                }
            };
            if let Some(rows) = totals[index].meeting(&about) {
                rows.into_iter().for_each(&mut add);
                continue;
            }
            // Grouping the rows costs one walk over them, as joining once
            // does.
            if let Some((operand, _)) = about.first()
                && !self.joined.insert(index)
            {
                self.by_entity
                    .entry(index)
                    .or_insert_with(|| ByEntity::of(operand, totals[index].rows()));
            }
            let grouped = self.by_entity.get(&index).and_then(|by| {
                let (_, entity) = about.iter().find(|(operand, _)| *operand == by.operand)?;
                Some((by.rows.get(entity), &by.others))
            });
            match grouped {
                Some((rows, others)) => {
                    rows.into_iter().flatten().for_each(|row| add(row));
                    others.iter().for_each(|row| add(row));
                }
                None => totals[index].rows().iter().for_each(|row| add(row)),
            }
        }
        next
    }
}

/// [`project`], yielding nothing when a required operand is missing:
/// a fold that bound a required head field `Absent` derived no row.
pub(crate) fn project_complete(
    descriptor: &ConceptDescriptor,
    operands: &[Arc<str>],
    matched: &Match,
) -> Option<Row> {
    let row = project(descriptor, operands, matched)?;
    descriptor
        .required_operands()
        .all(|operand| row.get(&operand).is_some())
        .then_some(row)
}

/// `row`, of a body typed as `types`, with each number its rule reads through
/// a sized type of its head read so ([`TypeEnv::concluded`]). `None` for one
/// the head holds nothing of.
fn conclude(types: &TypeEnv, mut row: Match) -> Option<Match> {
    for (name, kind) in types.concluded() {
        if let Some(value) = row.value_of(name) {
            let read = kind.concluding(value.clone())?;
            row.rebind(name, read);
        }
    }
    Some(row)
}

/// [`project_complete`] with the standing the projected row holds and
/// the values of its cell it displaces, for a row `split` derived.
fn answer_complete(member: &Member, split: &SplitRule, matched: &Match) -> Option<Answer> {
    let types = &split.rule.analysis().types;
    let concluded = match types.concludes() {
        true => Some(conclude(types, matched.clone())?),
        false => None,
    };
    let matched = concluded.as_ref().unwrap_or(matched);
    let row = project_complete(&member.descriptor, &member.operands, matched)?;
    Some(Answer {
        fields: fields_of(&member.descriptor, &row, matched),
        row,
        standing: standing_of(&member.descriptor, matched),
        installed: split.source.clone(),
        newest: None,
        found: split.found(matched)?,
        given: false,
        displaced: displaced_by(member, split, matched),
        held: None,
        repeats: false,
        passed_over: false,
    })
}

/// What grows in the recursion through `members`: the members in one order
/// whichever way they were found, what of each is growing, and the rules it
/// grows by, each with the member it concludes.
fn grown(
    members: &BTreeMap<Entity, Member>,
) -> (Vec<&Entity>, Growing, Vec<(&Entity, &SplitRule)>) {
    let mut nodes: Vec<&Entity> = members.keys().collect();
    nodes.sort();
    let index: HashMap<&Entity, usize> = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| (*node, index))
        .collect();
    let rules: Vec<(&Entity, &Member, &SplitRule)> = members
        .iter()
        .flat_map(|(node, member)| member.rules.iter().map(move |split| (node, member, split)))
        .filter(|(_, _, split)| !split.occurrences.is_empty())
        .collect();
    let bodies: Vec<Body<'_>> = rules
        .iter()
        .map(|(node, member, split)| Body {
            concludes: index[*node],
            operands: member.descriptor.operands().map(Arc::from).collect(),
            occurrences: split
                .occurrences
                .iter()
                .filter_map(|occurrence| {
                    let read = index.get(&ProgramAnalysis::node(&occurrence.predicate))?;
                    Some((*read, &occurrence.terms))
                })
                .collect(),
            base: &split.base,
        })
        .collect();
    let growing = growing(nodes.len(), &bodies);
    let makers = growing
        .makers
        .iter()
        .map(|at| (rules[*at].0, rules[*at].2))
        .collect();
    (nodes, growing, makers)
}

/// The rules of `members` whose values may grow without end, by the identity
/// they are stored under.
fn makers(members: &BTreeMap<Entity, Member>) -> BTreeSet<Option<Entity>> {
    let makers = grown(members).2;
    makers
        .iter()
        .map(|(_, split)| split.rule.compiled_identity())
        .collect()
}

/// An empty row `split` is evaluated from: of bounded values where it is one
/// of `makers`.
fn seeded(split: &SplitRule, makers: &BTreeSet<Option<Entity>>) -> Match {
    match makers.contains(&split.rule.compiled_identity()) {
        true => Match::bounded(),
        false => Match::eager(),
    }
}

/// What the rows of the recursion through `members` are counted by. Nothing
/// where it ends by itself.
fn counting(members: &BTreeMap<Entity, Member>) -> Counting {
    let (nodes, growing, _) = grown(members);
    let mut joins = Vec::new();
    for node in &nodes {
        for split in &members[*node].rules {
            if split.occurrences.len() > 1 {
                let reads: Vec<_> = split
                    .occurrences
                    .iter()
                    .map(|read| (ProgramAnalysis::node(&read.predicate), &read.terms))
                    .collect();
                joins.push(Read::all(&reads));
            }
        }
    }
    let growing: BTreeMap<_, _> = nodes
        .into_iter()
        .cloned()
        .zip(growing.operands)
        .filter(|(_, operands)| !operands.is_empty())
        .collect();
    if growing.is_empty() {
        return Counting::default();
    }
    Counting {
        growing,
        joins,
        finds: finds(members),
    }
}

/// Which answers the premises of `members` find.
fn finds(members: &BTreeMap<Entity, Member>) -> Finds {
    let mut finds = Finds::default();
    for split in members.values().flat_map(|member| &member.rules) {
        for (read, layers) in split.occurrences.iter().zip(&split.layers) {
            let concept = ProgramAnalysis::node(&read.predicate);
            // Nearly always every answer of a concept is found by all.
            let primary = HeadLayer::In(LayerId::primary());
            let apart = |member: &Member| {
                let mut rules = member.rules.iter();
                rules.any(|split| split.read.is_some() || split.head != primary)
            };
            if members.get(&concept).is_some_and(apart) {
                let reads = finds.0.entry(concept).or_default();
                reads.insert(layers.clone());
            }
        }
    }
    finds
}

/// Run semi-naive delta rounds to convergence: per rule and per
/// recursive occurrence, that occurrence reads the previous round's
/// delta while its siblings read the running total.
///
/// A recursion over facts alone takes as many rounds as the longest way
/// through them, and ends. One that makes values is stopped once it made
/// more rows than a read may ([`growth`](super::growth)).
async fn delta_rounds<'a, Env>(
    root: &Entity,
    members: &BTreeMap<Entity, Member>,
    table: &mut InMemoryAnswerTable,
    limit: Limit,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<(), EvaluationError>
where
    Env: crate::Scope<'a>,
{
    table.weigh(members);
    let making = makers(members);
    if let Some(made) = &table.made
        && !made.is_by(&counting(members))
    {
        table.made = None;
    }
    let reads = members
        .values()
        .flat_map(|member| &member.rules)
        .map(|split| split.occurrences.len());
    let from = Made::counted_from(reads.max().unwrap_or(0));
    let mut rounds = 0;
    let mut turn = Turn::default();
    let mut stages: HashMap<Occurrence, Stages> = HashMap::new();
    let room = Room::default();
    // Which rules that make values are left out follows from what each may
    // hold ([`settle`]), so those are read one after another.
    let mut together = making.is_empty().then(Together::default);
    let mut laps = match making.is_empty() {
        true => None,
        false => Laps::of(members),
    };
    loop {
        let more = table.advance();
        rounds += 1;
        #[cfg(test)]
        evaluations::note_round();
        table.count(members, from);
        if table
            .made
            .as_ref()
            .is_some_and(|made| made.wants_links(limit))
        {
            // So many rows: find which places lead to which, and count those
            // alone that a cycle of them leads to. One row of each place
            // nearly always tells, and each step found is one there is, so
            // where those are too many no more are looked at.
            for all in [false, true] {
                let steps = find_links(members, &making, table, all, &mut turn, env, descent)
                    .await
                    .map_err(|error| named(error, root, rounds))?;
                if let Some(made) = &mut table.made {
                    if !all {
                        made.unlink();
                    }
                    steps.into_iter().for_each(|step| made.step(step));
                    let open = open_reads(members, made);
                    table.recount(&open, &mut turn).await;
                }
                if table.made.as_ref().is_some_and(|made| made.too_many(limit)) {
                    break;
                }
            }
        }
        if let Some(made) = &table.made
            && made.outgrown(table.held(), !more)
        {
            let open = open_reads(members, made);
            table.recount(&open, &mut turn).await;
        }
        let endless = || EvaluationError::FixpointDivergence {
            concept: root.to_string(),
            rounds,
        };
        if table.too_heavy(limit) || table.made.as_ref().is_some_and(|made| made.too_many(limit)) {
            return Err(endless());
        }
        if !more {
            break;
        }
        if let Some(laps) = &mut laps {
            let found = laps.round(table);
            let goes_on = goes_on(&found, laps, members, table, &mut turn, env, descent);
            if goes_on.await.map_err(|error| named(error, root, rounds))? {
                return Err(endless());
            }
        }

        let linking = |made: &Made| made.links().is_some();
        let mut read = HashSet::new();
        if let Some(rules) = &mut together
            && !rules.over
            && !table.made.as_ref().is_some_and(linking)
        {
            let beside = rules.read(members, table, limit, (&mut stages, &room), env, descent);
            read = beside.await.map_err(|error| named(error, root, rounds))?;
        }
        for member in members.values() {
            let node = ProgramAnalysis::node(&member.descriptor);
            for (at, split) in member.rules.iter().enumerate() {
                if split.occurrences.is_empty() {
                    continue;
                }
                if split.occurrences.len() > 1 {
                    for read in &split.occurrences {
                        table.index(&ProgramAnalysis::node(&read.predicate));
                    }
                }
                // What a rule derives is staged once it has fired for
                // every occurrence: a round reads the tables the previous
                // round left either way, and they are borrowed while it
                // fires.
                let mut derived = Vec::with_capacity(split.occurrences.len());
                let mut steps = HashSet::new();
                let linked = table
                    .made
                    .as_ref()
                    .filter(|made| made.links().is_some())
                    .map(|made| (made, making.contains(&split.rule.compiled_identity())));
                let totals = Total::each(split, table);
                for delta_index in 0..split.occurrences.len() {
                    let reads = &split.reads[delta_index];
                    let delta = table.delta_found(reads, &split.layers[delta_index]);
                    let occurrence = (node.clone(), at, delta_index);
                    if delta.is_empty() || read.contains(&occurrence) {
                        continue;
                    }
                    let noted = laps.as_mut().filter(|laps| laps.notes(&occurrence));
                    let reading = occurrence.clone();
                    let noted = noted.map(|laps| Noted::Steps(laps, &reading));
                    derived.push(
                        fire_occurrence(
                            member,
                            split,
                            delta_index,
                            &delta,
                            &totals,
                            linked,
                            noted,
                            (table, limit),
                            &mut steps,
                            stages.entry(occurrence).or_insert_with(|| Stages {
                                settled: Vec::new(),
                                keeping: !making.is_empty(),
                                makes: making.contains(&split.rule.compiled_identity()),
                                room: room.clone(),
                                ahead: Ahead::default(),
                            }),
                            &mut turn,
                            env,
                            descent,
                        )
                        .await
                        .map_err(|error| named(error, root, rounds))?,
                    );
                }
                if let Some(made) = &mut table.made {
                    steps.into_iter().for_each(|step| made.step(step));
                }
                let node = ProgramAnalysis::node(&member.descriptor);
                for answer in derived.into_iter().flatten() {
                    table.insert(&node, answer);
                }
                if table.too_heavy(limit) {
                    return Err(endless());
                }
            }
        }
    }
    Ok(())
}

/// Whether the rules of `members` take the numbers of one of `found` far on as
/// they took those it was seen with, so that it has no end.
///
/// The first trial of each is made before the others: it tells of most that
/// they end. The trials of one rule are made together, so that what it joins
/// besides is walked once however many there are.
async fn goes_on<'a, Env>(
    found: &[Lap],
    laps: &Laps,
    members: &BTreeMap<Entity, Member>,
    table: &InMemoryAnswerTable,
    turn: &mut Turn,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut goes_on = vec![true; found.len()];
    for first in [true, false] {
        let mut readings: BTreeMap<&Occurrence, Vec<(usize, &Trial)>> = BTreeMap::new();
        for (at, lap) in found.iter().enumerate() {
            let (one, others) = lap.trials().split_at(1);
            for trial in if first { one } else { others } {
                let trials = readings.entry(&trial.reading).or_default();
                trials.push((at, trial));
            }
        }
        for (reading, mut trials) in readings {
            trials.retain(|(lap, _)| goes_on[*lap]);
            if trials.is_empty() {
                continue;
            }
            let (node, rule, index) = reading;
            let member = &members[node];
            let split = &member.rules[*rule];
            let trying: Vec<&Trial> = trials.iter().map(|(_, trial)| *trial).collect();
            #[cfg(test)]
            evaluations::note_trials(trying.len());
            let from = trying.iter();
            let from: Vec<Answer> = from
                .map(|trial| laps.asks(&split.reads[*index], trial))
                .collect();
            let mut held = vec![false; trials.len()];
            let fired = fire_occurrence(
                member,
                split,
                *index,
                &from.iter().collect::<Vec<_>>(),
                &Total::each(split, table),
                None,
                Some(Noted::Trials(laps, &trying, &mut held)),
                (table, Limit::large()),
                &mut HashSet::new(),
                // As one that makes values, so it keeps no rows it reads.
                &mut Stages {
                    keeping: true,
                    makes: true,
                    ..Stages::default()
                },
                turn,
                env,
                descent,
            )
            .await;
            match fired {
                Ok(_) => {}
                // What the numbers far on are too much for is for the limits.
                Err(error) if is_outgrown(&error) => return Ok(false),
                Err(error) => return Err(error),
            }
            for ((lap, _), held) in trials.iter().zip(held) {
                goes_on[*lap] &= held;
            }
        }
    }
    Ok(goes_on.contains(&true))
}

/// A rule's occurrence that reads what a round changed: the member the rule is
/// of, its place among the member's, and the occurrence's among the rule's.
type Occurrence = (Entity, usize, usize);

/// The rules of a recursion that makes no values, each round of which reads
/// side by side those of them that may ([`beside`]).
#[derive(Default)]
struct Together {
    /// Whether each rule asked about so far reads stored facts alone.
    stored: HashMap<(Entity, usize), bool>,
    /// Whether a round went over what its rules may hold together. The rounds
    /// after it are read one rule after another.
    over: bool,
}

impl Together {
    /// Fires side by side the rules of `members` for what the last round of
    /// `table` changed, stages what they derive, and answers which it fired.
    /// Those that went over what they may hold together are not among them,
    /// and nothing of theirs is staged.
    async fn read<'a, Env>(
        &mut self,
        members: &BTreeMap<Entity, Member>,
        table: &mut InMemoryAnswerTable,
        limit: Limit,
        (stages, room): (&mut HashMap<Occurrence, Stages>, &Room),
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<HashSet<Occurrence>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let mut fired: Vec<(&Member, &SplitRule, Occurrence)> = Vec::new();
        let mut changed = 0;
        for member in members.values() {
            for (at, split) in member.rules.iter().enumerate() {
                for (index, read) in split.reads.iter().enumerate() {
                    let rows = table.delta_found(read, &split.layers[index]).len();
                    if rows > 0 {
                        changed += rows;
                        let node = ProgramAnalysis::node(&member.descriptor);
                        fired.push((member, split, (node, at, index)));
                    }
                }
            }
        }
        // Nothing to read beside, or so much that the trips are the least of
        // it.
        if fired.len() < 2 || changed > ROWS {
            return Ok(HashSet::new());
        }
        let mut beside = Vec::new();
        let mut apart = Vec::new();
        for (member, split, occurrence) in fired {
            let rule = (occurrence.0.clone(), occurrence.1);
            let stored = match self.stored.get(&rule) {
                Some(stored) => *stored,
                None => {
                    let stored = reads_stored(&split.base, env).await?;
                    self.stored.insert(rule, stored);
                    stored
                }
            };
            match stored {
                true => beside.push((member, split, occurrence)),
                false => apart.push((member, split, occurrence)),
            }
        }
        if beside.is_empty() || beside.len() + apart.len() < 2 {
            return Ok(HashSet::new());
        }
        for (_, split, _) in beside.iter().chain(&apart) {
            if split.occurrences.len() > 1 {
                for read in &split.occurrences {
                    table.index(&ProgramAnalysis::node(&read.predicate));
                }
            }
        }
        let held = &*table;
        let mut fire = |(member, split, occurrence): (_, _, Occurrence), descent: Descent<'a>| {
            let settled = stages.remove(&occurrence).unwrap_or_else(|| Stages {
                room: room.clone(),
                ..Stages::default()
            });
            let table = (held, limit);
            let fired: Firing<'_> = Box::pin(fire_beside(
                member, split, occurrence, settled, table, env, descent,
            ));
            fired
        };
        let allowance = &Arc::new(Allowance::default());
        let turns = &Turns::default();
        let beside: Vec<_> = beside
            .into_iter()
            .map(|it| fire(it, descent.clone().allowed(allowance.clone())))
            .map(|fire| allowance.one_of(turns.one_of(fire)))
            .collect();
        let apart: Vec<_> = apart
            .into_iter()
            .map(|it| fire(it, descent.clone()))
            .collect();
        // Those that hold what nothing counts, one after another: beside the
        // others no more of them are held than one after all.
        let apart = async {
            let mut done = Vec::new();
            let mut derived = Derived::default();
            for fire in apart {
                // In a set by itself, which polls it when it is woken. One
                // that waits would take the turn of the others.
                let mut fire = FuturesUnordered::from_iter([turns.one_of(fire)]);
                let Some(fired) = fire.try_next().await? else {
                    break;
                };
                derived.add(&fired.derived);
                done.push(fired);
                // Staged, what several derive is held once.
                if derived.is_much() {
                    break;
                }
            }
            Ok(done)
        };
        let beside = async {
            // In the order they are staged one after another.
            let beside = stream::iter(beside).buffered(AT_ONCE);
            let done = allowance.within(beside.try_collect::<Vec<_>>());
            done.await.transpose()
        };
        let (apart, beside) = Box::pin(turns.all(try_join(apart, beside))).await?;
        self.over = beside.is_none();
        let mut read = HashSet::new();
        for fired in beside.into_iter().flatten().chain(apart) {
            for answer in fired.derived {
                table.insert(&fired.occurrence.0, answer);
            }
            stages.insert(fired.occurrence.clone(), fired.stages);
            read.insert(fired.occurrence);
        }
        Ok(read)
    }
}

/// An occurrence of a rule being fired. Its type is erased: a rule nests what
/// it reads, and so would the type of all that hold it.
#[cfg(not(target_arch = "wasm32"))]
type Firing<'a> = BoxFuture<'a, Result<Fired, EvaluationError>>;
#[cfg(target_arch = "wasm32")]
type Firing<'a> = LocalBoxFuture<'a, Result<Fired, EvaluationError>>;

/// What an occurrence of a rule derived beside others.
struct Fired {
    occurrence: Occurrence,
    stages: Stages,
    derived: Vec<Answer>,
}

/// [`fire_occurrence`] of a rule that makes no values, for what the last round
/// of `table` changed.
async fn fire_beside<'a, Env>(
    member: &Member,
    split: &SplitRule,
    occurrence: Occurrence,
    mut stages: Stages,
    (table, limit): (&InMemoryAnswerTable, Limit),
    env: &'a Env,
    descent: Descent<'a>,
) -> Result<Fired, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let index = occurrence.2;
    let totals = Total::each(split, table);
    let delta = table.delta_found(&split.reads[index], &split.layers[index]);
    let derived = fire_occurrence(
        member,
        split,
        index,
        &delta,
        &totals,
        None,
        None,
        (table, limit),
        &mut HashSet::new(),
        &mut stages,
        &mut Turn::default(),
        env,
        &descent,
    )
    .await?;
    Ok(Fired {
        occurrence,
        stages,
        derived,
    })
}

/// `error`, with what [`outgrown`] leaves for the recursion to say.
fn named(error: EvaluationError, root: &Entity, rounds: usize) -> EvaluationError {
    match error {
        EvaluationError::FixpointDivergence { concept, .. } if concept.is_empty() => {
            EvaluationError::FixpointDivergence {
                concept: root.to_string(),
                rounds,
            }
        }
        error => error,
    }
}

/// The steps by which the rules of `members` lead from the rows `table` holds
/// to others: of one row of each place, or of `all`.
async fn find_links<'a, Env>(
    members: &BTreeMap<Entity, Member>,
    making: &BTreeSet<Option<Entity>>,
    table: &InMemoryAnswerTable,
    all: bool,
    turn: &mut Turn,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<HashSet<Step>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut steps = HashSet::new();
    let Some(made) = &table.made else {
        return Ok(steps);
    };
    for member in members.values() {
        for split in &member.rules {
            if split.occurrences.is_empty() {
                continue;
            }
            let mut totals: Vec<Total<'_>> = Vec::with_capacity(split.occurrences.len());
            for (read, layers) in split.occurrences.iter().zip(&split.layers) {
                let concept = ProgramAnalysis::node(&read.predicate);
                let mut rows = table.total_found(&concept, layers);
                if !all {
                    let mut places = HashSet::new();
                    let mut firsts = Vec::new();
                    for answer in rows {
                        turn.took(1).await;
                        if places.insert(made.place(&concept, &answer.row)) {
                            firsts.push(answer);
                        }
                    }
                    rows = firsts;
                }
                totals.push(Total::Rows(rows));
            }
            let makes = making.contains(&split.rule.compiled_identity());
            let linked = Some((made, makes));
            fire_occurrence(
                member,
                split,
                0,
                totals[0].rows(),
                &totals,
                linked,
                None,
                (table, Limit::large()),
                &mut steps,
                &mut Stages {
                    settled: Vec::new(),
                    keeping: !making.is_empty(),
                    makes,
                    room: Room::default(),
                    ahead: Ahead::default(),
                },
                turn,
                env,
                descent,
            )
            .await?;
        }
    }
    Ok(steps)
}

/// Fire `split` once per row of `delta` standing in its `delta_index`th
/// recursive occurrence, returning the rows it derives. The row is bound
/// first; the rest of the body joins through [`join_rest`].
#[allow(clippy::too_many_arguments)]
async fn fire_occurrence<'a, Env>(
    member: &Member,
    split: &SplitRule,
    delta_index: usize,
    delta: &[&Answer],
    totals: &[Total<'_>],
    linked: Option<(&Made, bool)>,
    mut noted: Option<Noted<'_>>,
    (table, limit): (&InMemoryAnswerTable, Limit),
    steps: &mut HashSet<Step>,
    stages: &mut Stages,
    turn: &mut Turn,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let leading = &split.occurrences[delta_index];
    // A row of the delta mostly derives one: room for that, so that the
    // answers are not moved each time the list doubles.
    let mut derived = Vec::with_capacity(delta.len());
    // The order of stages is the same for every delta row, so the first
    // row settles them and the rest replay; only it reads the premises.
    let mut held = Siblings::new(totals);
    let node = ProgramAnalysis::node(&member.descriptor);
    // What was derived weighs, and what it may until the rows held already
    // are taken out of it.
    let mut weighs = 0;
    for (at, row) in delta.iter().enumerate() {
        stages.ahead = Ahead {
            started: stages.ahead.started + 1,
            left: delta.len() - at - 1,
        };
        let mut matched = match stages.makes {
            true => Match::bounded(),
            false => Match::eager(),
        };
        if !split.bind(&mut matched, delta_index, row) {
            continue;
        }
        let mut scope = Environment::new();
        add_terms(&mut scope, leading);
        let siblings: Vec<usize> = (0..split.occurrences.len())
            .filter(|index| *index != delta_index)
            .collect();
        let complete = join_rest(
            member,
            split,
            unsettled(split, stages),
            siblings,
            &mut held,
            vec![matched],
            scope,
            stages,
            env,
            descent,
        )
        .await?;
        turn.took(complete.len() + 1).await;
        for complete in &complete {
            let Some(answer) = answer_complete(member, split, complete) else {
                continue;
            };
            if let Some(weight) = &table.weight {
                weighs += weight.of(&node, &answer.row);
            }
            if let Some((made, makes)) = linked {
                let reads = split.occurrences.iter();
                let reads = reads.map(|read| read_at(read, complete, made)).collect();
                let place = made.place(&node, &answer.row);
                steps.insert((reads, (node.clone(), place), makes));
            }
            if let Some(noted) = &mut noted {
                noted.leads(&split.reads[delta_index], (at, row), &answer.row);
            }
            derived.push(answer);
        }
        if weighs > limit.weight {
            let held = table.weight.as_ref().map_or(0, |weight| weight.bytes);
            weighs = table.thin(&node, &mut derived);
            if held + weighs > limit.weight {
                return Err(outgrown());
            }
        }
    }
    Ok(derived)
}

/// The cycle a read of `root` whole is yielded by: the first, of a keyed
/// collection whose entries are on several.
fn cycle_of(root: &ConceptDescriptor, analysis: &ProgramAnalysis) -> usize {
    match analysis.yielded(root, None) {
        Yielded::By(on) => on,
        Yielded::InPart(on) => on.first().copied().unwrap_or(usize::MAX),
        Yielded::TopDown => usize::MAX,
    }
}

/// Compute the full fixpoint of the queried concept's strongly
/// connected component into `table` and return the rows derived for
/// the queried concept itself.
pub async fn evaluate_table<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let on = cycle_of(root, analysis);
    evaluate_table_within(root, analysis, on, env, table, &Descent::default()).await
}

/// [`evaluate_table`], the reads of the rules' bodies polled on
/// `descent`: that of the read the component is evaluated for (see
/// [`nesting`](super::nesting)).
pub(crate) async fn evaluate_table_within<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    on: usize,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    #[cfg(test)]
    evaluations::note_settled();
    let root_entity = ProgramAnalysis::node(root);
    let mut members = discover(root, analysis, on, env).await?;
    if winners::elects(&members) {
        table.given.get_or_insert_default();
        table.cells.get_or_insert_with(|| Cells::of(&members));
    }

    // Seed round: rules with no recursive occurrence evaluate fully
    // top-down. A reducing seed rule folds its body first — the stratification check
    // guarantees its concept premises all sit below the component, so
    // the folded inputs are complete before the fixpoint begins. (A
    // reducing rule *with* an in-component occurrence never reaches
    // evaluation: that occurrence is an aggregating edge inside its
    // own component, rejected by [`ProgramAnalysis::check`].)
    for member in members.values() {
        for split in &member.rules {
            if !split.occurrences.is_empty() {
                continue;
            }
            let plan = split
                .reading(split.rule.plan(&Environment::new()))
                .as_planned();
            let body = plan.evaluate_within(Match::eager().seed(), env, descent.clone());
            let mut met = LimitsMet::new();
            let results: Vec<Match> = match split.rule.reducer() {
                Some(reducer) if split.stored => {
                    reducer
                        .fold_held(body, declared(&member.descriptor), &mut met)
                        .await?
                }
                Some(reducer) => reducer.fold(body, &mut met).await?,
                None => body.try_collect().await?,
            };
            for limit in met {
                env.leave_out_of(&split.maker(), limit);
            }
            for matched in results {
                let Some(found) = split.found(&matched) else {
                    continue;
                };
                let answer = seed_answer(&member.descriptor, &member.operands, &matched);
                if let Some(mut answer) = answer {
                    answer.found = found;
                    answer.installed = split.source.clone();
                    table.give(&ProgramAnalysis::node(&member.descriptor), answer);
                }
            }
        }
    }

    let entries = analysis.entries_on(on);
    settle(&root_entity, &mut members, entries, table, env, descent).await?;
    table.settle(&members, env, descent).await?;
    Ok(table.answering().found(root))
}

/// Run the recursion through `members` from what `table` has staged, the
/// rows of the rules that read nothing of it, without the rules that keep it
/// from ending.
///
/// Whether a recursion ends is up to the facts, and a peer may write a rule
/// that makes values without end. Such a rule is left out, and what the
/// others derive is answered. Only a rule that makes a value out of one that
/// may come from it can be at fault ([`Growing::makers`]): without any of
/// them the recursion ends. They are taken in the order they came into force,
/// by the identity they are stored under where that is the same, and each with which the recursion
/// makes too many rows beside those kept before it is left out. So the rules
/// left out follow from the rules and the facts alone, and a rule that
/// answered is not switched off by one installed later.
///
/// All are run together first. Only where they go over [`Limit::together`] is
/// each worked into the rows of those kept before it, within
/// [`Limit::large`]. So a rule that may be kept is, however many before it
/// have no end, and the time this takes grows with the number of those. The
/// environment may keep what was found ([`Settled`]).
///
/// Facts added make more rows alone. So a rule found to make too many stays
/// left out as they are worked in, unless one of its premises can lose what it
/// matched by them ([`leave_out`]).
///
/// The environment is told which were left out ([`Unsettled`]). `entries` are
/// those of its keyed collections the recursion goes through.
async fn settle<'a, Env>(
    root: &Entity,
    members: &mut BTreeMap<Entity, Member>,
    entries: Vec<Entity>,
    table: &mut InMemoryAnswerTable,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<(), EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let (nodes, _, makers) = grown(members);
    if makers.is_empty() {
        return delta_rounds(root, members, table, Limit::large(), env, descent).await;
    }
    let component: Vec<Entity> = nodes.into_iter().cloned().chain(entries).collect();
    let asked = Settled {
        component: component.clone(),
    };
    let verdict = Provider::<Settled>::execute(env, asked).await?;
    let over = verdict.over;
    if let Some(rules) = verdict.rules {
        // Judged over the same rules and facts: evaluated without them.
        let left_out = LeftOut::of(&rules);
        for member in members.values_mut() {
            member.rules.retain(|split| {
                let rule = split.rule.compiled_identity();
                !rule.is_some_and(|rule| left_out.rules.contains(&rule))
            });
        }
        delta_rounds(root, members, table, Limit::large(), env, descent).await?;
        table.left_out = left_out;
        let told = Unsettled {
            component,
            rules,
            over,
            reads: None,
        };
        Provider::<Unsettled>::execute(env, told).await;
        return Ok(());
    }
    // Each rule once, though it may conclude several members.
    let mut suspects: BTreeMap<Entity, (Option<Installed>, Vec<Entity>, Entity)> = BTreeMap::new();
    let mut unnamed = false;
    for (node, split) in makers {
        match split.rule.compiled_identity() {
            Some(rule) => {
                let this = (split.installed.clone(), split.held.clone(), node.clone());
                let found = suspects.entry(rule).or_insert_with(|| this.clone());
                if this < *found {
                    *found = this;
                }
            }
            None => unnamed = true,
        }
    }
    let staged = table.clone();
    // Several are run together within the small limit only: each may derive
    // every row of the others again, and which is at fault is found one by one.
    let alone = suspects.len() == 1 || unnamed;
    let limit = match alone {
        true => Limit::large(),
        false => Limit::together(),
    };
    match delta_rounds(root, members, table, limit, env, descent).await {
        Err(EvaluationError::FixpointDivergence { .. }) if !unnamed => {}
        ended => {
            ended?;
            let rules = Vec::new();
            Provider::<Unsettled>::execute(
                env,
                Unsettled {
                    component,
                    rules,
                    over,
                    reads: None,
                },
            )
            .await;
            return Ok(());
        }
    }
    let mut suspects: Vec<(Option<Installed>, Vec<Entity>, Entity, Entity)> = suspects
        .into_iter()
        .map(|(rule, (installed, held, concept))| (installed, held, rule, concept))
        .collect();
    suspects.sort();

    // The rules that make values, each out of its member until it is kept.
    let mut waiting: Vec<Vec<(Entity, SplitRule)>> = suspects.iter().map(|_| Vec::new()).collect();
    for (node, member) in members.iter_mut() {
        for split in mem::take(&mut member.rules) {
            let rule = split.rule.compiled_identity();
            match suspects
                .iter()
                .position(|(.., suspect, _)| Some(suspect) == rule.as_ref())
            {
                Some(at) => waiting[at].push((node.clone(), split)),
                None => member.rules.push(split),
            }
        }
    }
    let tried = mem::replace(table, staged.clone());
    tried.let_go(&mut Turn::default()).await;
    delta_rounds(root, members, table, Limit::large(), env, descent).await?;

    // Each rule in turn beside those kept.
    let mut rules = Vec::new();
    for (rule, (_, held, suspect, concept)) in waiting.iter_mut().zip(suspects) {
        // One alone went over the limit already.
        if !alone
            && let Some(with) =
                attempt(root, members, rule, table, Limit::large(), env, descent).await?
        {
            *table = with;
            continue;
        }
        rules.push(Quarantine {
            rule: suspect,
            held,
            concept,
            reason: QuarantineReason::Unsettled {
                cycle: component.clone(),
            },
        });
    }
    table.left_out = LeftOut::of(&rules);
    let concepts = members.values().map(|member| member.descriptor.clone());
    let reads = relations_read(concepts.collect(), env).await?;
    Provider::<Unsettled>::execute(
        env,
        Unsettled {
            component,
            rules,
            over,
            reads,
        },
    )
    .await;
    Ok(())
}

/// Works `rule`, a rule for each member it concludes, into what `table` holds
/// of the recursion through `members`. The rule stays among them if that ends
/// within `limit`, and is put back if it does not.
async fn attempt<'a, Env>(
    root: &Entity,
    members: &mut BTreeMap<Entity, Member>,
    rule: &mut Vec<(Entity, SplitRule)>,
    table: &InMemoryAnswerTable,
    limit: Limit,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Option<InMemoryAnswerTable>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut with = table.clone();
    let mut nodes = Vec::with_capacity(rule.len());
    let mut turn = Turn::default();
    for (node, split) in mem::take(rule) {
        member_of(members, &node).rules.push(split);
        nodes.push(node);
    }
    with.weigh(members);
    let mut endless = false;
    for node in &nodes {
        let member = &members[node];
        let split = member.rules.last().expect("a rule put in last");
        let totals = Total::each(split, table);
        let none = &mut HashSet::new();
        let derived = fire_occurrence(
            member,
            split,
            0,
            totals[0].rows(),
            &totals,
            None,
            None,
            (&with, limit),
            none,
            &mut Stages {
                settled: Vec::new(),
                keeping: true,
                makes: true,
                room: Room::default(),
                ahead: Ahead::default(),
            },
            &mut turn,
            env,
            descent,
        )
        .await;
        match derived {
            Ok(derived) => {
                for answer in derived {
                    with.insert(node, answer);
                }
            }
            Err(EvaluationError::FixpointDivergence { .. }) => endless = true,
            Err(error) => return Err(error),
        }
        if endless || with.too_heavy(limit) {
            endless = true;
            break;
        }
    }
    // The links it adds among rows already held are not known.
    if let Some(made) = &mut with.made {
        made.relink();
    }
    let ended = match endless {
        true => Err(outgrown()),
        false => delta_rounds(root, members, &mut with, limit, env, descent).await,
    };
    match ended {
        Ok(()) => Ok(Some(with)),
        Err(EvaluationError::FixpointDivergence { .. }) => {
            for node in nodes.into_iter().rev() {
                let split = member_of(members, &node).rules.pop();
                rule.push((node, split.expect("a rule put in last")));
            }
            rule.reverse();
            with.let_go(&mut turn).await;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn member_of<'m>(members: &'m mut BTreeMap<Entity, Member>, node: &Entity) -> &'m mut Member {
    members.get_mut(node).expect("a member of the recursion")
}

/// Compute the full fixpoint of the queried concept's strongly
/// connected component and return the rows derived for the queried
/// concept itself.
pub async fn evaluate<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let on = cycle_of(root, analysis);
    evaluate_within(root, analysis, on, env, &Descent::default()).await
}

/// [`evaluate`], the reads of the rules' bodies polled on `descent`:
/// that of the read the component is evaluated for.
pub(crate) async fn evaluate_within<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    on: usize,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut table = InMemoryAnswerTable::default();
    let rows = evaluate_table_within(root, analysis, on, env, &mut table, descent).await?;
    elect_fields(root, analysis, on, table.answering(), None, rows)
}

/// The fields of `root` whose one value is elected among rows of its own
/// cycle, `on` ([`elect_fields`]), each with its relation and how it elects.
fn elected_fields(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    on: usize,
) -> Vec<(String, ConceptDescriptor, Election)> {
    if root.attribute_field().is_some() {
        return Vec::new();
    }
    let fields = root.with().iter().filter_map(|(name, field)| {
        let attribute = ConceptDescriptor::of_attribute(field);
        let election = Election::of(field);
        let on_cycle = match analysis.yielded(&attribute, None) {
            Yielded::By(cycle) => cycle == on,
            Yielded::InPart(cycles) => cycles.contains(&on),
            Yielded::TopDown => false,
        };
        let elects = election.elects() && on_cycle;
        elects.then(|| (name.to_string(), attribute, election))
    });
    fields.collect()
}

/// `rows`, those a component holds of `root`, an attribute concept, with the
/// stored claims a read of it through `kind` elects. `stored` is the concept's
/// own rule.
///
/// The component gives `root` the stored claims read through the type it
/// declares: with none, of a cell of one value the newest of any type, though
/// a reader of a type elects among the claims of that type. What is added is a
/// candidate for the reader alone, and concludes nothing on the cycle, whose
/// rules read their own ([`read_of`]). Where the read binds the layer of a
/// value, each is a candidate in the layer it is stored in.
pub(crate) async fn with_stored_of<'a, Env>(
    rows: Vec<Answer>,
    root: &ConceptDescriptor,
    stored: &DeductiveRule,
    kind: &Kind,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let plan = stored
        .plan(&Environment::new())
        .reading_stored()
        .narrowed(&[(
            ConceptDescriptor::VALUE.to_string(),
            kind.without_interval(),
        )]);
    let body = plan.evaluate_within(Match::eager().seed(), env, descent.clone());
    let mut met = LimitsMet::new();
    let found: Vec<Match> = match stored.reducer() {
        Some(reducer) => reducer.fold_held(body, declared(root), &mut met).await?,
        None => body.try_collect().await?,
    };
    for limit in met {
        env.leave_out_of(&stored.maker(), limit);
    }
    let node = ProgramAnalysis::node(root);
    let mut table = InMemoryAnswerTable::default();
    let operands = operand_names(root);
    let slot = layer_slot(root);
    let found = found
        .iter()
        .filter_map(|matched| read_answer(root, &operands, slot, matched));
    // A row of the component and a stored one of the same value are one, in
    // each layer where the read binds it, however the component found it.
    let rows = rows.into_iter().map(|answer| {
        let layer = slot.map_or(LayerId::primary(), |_| answer.layer());
        answer.in_layer(layer)
    });
    for answer in rows.chain(found) {
        table.insert(&node, answer);
    }
    table.advance();
    Ok(table.total_rows(&node).into_iter().cloned().collect())
}

/// The answer `matched`, a row of a read of `root`, is, in the layer it binds
/// under `slot` where the read binds one.
fn read_answer(
    root: &ConceptDescriptor,
    operands: &[Arc<str>],
    slot: Option<&str>,
    matched: &Match,
) -> Option<Answer> {
    let layer = match slot.map(|slot| matched.value_of(slot)) {
        None => LayerId::primary(),
        Some(Some(Value::Entity(layer))) => LayerId::of(layer),
        Some(_) => return None,
    };
    Some(seed_answer(root, operands, matched)?.in_layer(layer))
}

/// The answers `rows`, those of a read of `root` binding each operand under
/// its own name, are, as the types it declares read them ([`read_out`]).
pub(crate) fn answers_of(root: &ConceptDescriptor, rows: &[Match]) -> Vec<Answer> {
    let operands = operand_names(root);
    let slot = layer_slot(root);
    let answers = rows
        .iter()
        .filter_map(|matched| read_answer(root, &operands, slot, matched));
    read_out(answers.collect(), root)
}

/// The answer `matched`, a row of the body of a rule that reads no member of
/// its component, is of `descriptor`.
fn seed_answer(
    descriptor: &ConceptDescriptor,
    operands: &[Arc<str>],
    matched: &Match,
) -> Option<Answer> {
    let row = project(descriptor, operands, matched)?;
    let fields = fields_of(descriptor, &row, matched);
    let mut answer = Answer::new(row, standing_of(descriptor, matched));
    answer.fields = fields;
    Some(answer)
}

/// Of `rows`, those `table` holds of `root`, the ones holding in each field
/// of one value the one its relation elects. The rows are all the table
/// holds, or those of each of `things`: a value is elected among those of one
/// thing.
///
/// Inside a cycle a read of one value takes every candidate, and readers
/// outside it elect. A field on `root`'s own cycle was read so by the
/// concept's own rule, which joins each candidate with every one of the
/// other fields; a field read from outside the cycle came elected. The
/// field's relation is a member of the cycle, so its candidates and what
/// each stands as are in `table`. An attribute concept is its own field,
/// elected where it is read.
///
/// Of a field over a keyed collection the cycle derives some entries, and the
/// others were read elected.
fn elect_fields(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    on: usize,
    table: &InMemoryAnswerTable,
    things: Option<&BTreeSet<Entity>>,
    mut rows: Vec<Answer>,
) -> Result<Vec<Answer>, EvaluationError> {
    for (name, attribute, election) in elected_fields(root, analysis, on) {
        let relation = ProgramAnalysis::node(&attribute);
        let candidates = match things {
            Some(things) => table.rows_of(&relation, things, &Finding::of(&attribute)),
            None => table.found(&attribute),
        };
        let mut candidates = read_out(candidates, &attribute);
        let entry = |row: &Row, key: &str| {
            [row.get("this"), row.get(key)].map(|operand| operand.map(Value::identity_key))
        };
        let value = |row: &Row, name: &str| row.get(name).map(Value::identity_key);
        let derived: HashSet<_> = candidates
            .iter()
            .map(|answer| entry(&answer.row, &VALUE_KEY))
            .collect();
        keep_handed_on(&mut candidates, ConceptDescriptor::VALUE);
        let mut elected = election.elect_component(candidates, ConceptDescriptor::VALUE)?;
        hold(&mut elected);
        let elected: HashSet<_> = elected
            .iter()
            .map(|Answer { row, .. }| {
                (entry(row, &VALUE_KEY), value(row, ConceptDescriptor::VALUE))
            })
            .collect();
        let key = The::key_operand(&name);
        rows.retain(|Answer { row, .. }| {
            let at = entry(row, &key);
            row.get(&name).is_none()
                || !derived.contains(&at)
                || elected.contains(&(at, value(row, &name)))
        });
    }
    Ok(rows)
}

/// How a base premise participates in addition-seeding.
enum BaseSource {
    /// A positive attribute premise: a matching new fact binds its
    /// slots directly. Boxed to keep the variant sizes even.
    Attribute(Box<(Term<Relation>, Term<Entity>, Term<Any>)>),
    /// Never sourced by a fact: a constraint, a formula, or a concept,
    /// whose moved rows source it ([`Moves`]).
    Inert,
    /// A shape additive seeding cannot handle soundly: a negated or
    /// optional premise a new fact matches can *retract* derived
    /// rows.
    Unsupported,
}

/// Takes the rules of `left_out` out of `members`, and what `moves` says of
/// them. `false` where one of them may have to be judged again once
/// `additions` are in: where a derived row the recursion reads may be lost by
/// them, or a premise of the rule can lose what it matched.
fn leave_out(
    members: &mut BTreeMap<Entity, Member>,
    moves: &mut Moves,
    left_out: &LeftOut,
    additions: &[Fact],
) -> bool {
    if left_out.rules.is_empty() {
        return true;
    }
    if moves.lose() {
        return false;
    }
    let mut moved = HashMap::new();
    for (node, member) in members {
        let mut kept = Vec::with_capacity(member.rules.len());
        for (at, split) in mem::take(&mut member.rules).into_iter().enumerate() {
            let rule = split.rule.compiled_identity();
            if !rule.is_some_and(|rule| left_out.rules.contains(&rule)) {
                if let Some(read) = moves.0.remove(&(node.clone(), at)) {
                    moved.insert((node.clone(), kept.len()), read);
                }
                kept.push(split);
                continue;
            }
            let unsupported =
                |premise| matches!(classify_base(premise, additions), BaseSource::Unsupported);
            if split.base.iter().any(unsupported) {
                return false;
            }
        }
        member.rules = kept;
    }
    moves.0 = moved;
    true
}

/// Classify a base premise for addition-seeding, given the changed
/// facts. Negated and optional premises are only `Unsupported` when
/// an addition can actually match them.
fn classify_base(premise: &Premise, additions: &[Fact]) -> BaseSource {
    fn slots(query: &crate::AttributeQuery) -> (Term<Relation>, Term<Entity>, Term<Any>) {
        (query.the().clone(), query.of().clone(), query.bound_is())
    }
    fn any_match(the: &Term<Relation>, of: &Term<Entity>, is: &Term<Any>, facts: &[Fact]) -> bool {
        facts.iter().any(|fact| {
            constant_admits(
                the.as_constant(),
                &Value::from(Relation::from(fact.the.clone())),
            ) && constant_admits(of.as_constant(), &Value::Entity(fact.of.clone()))
                && constant_admits(is.as_constant(), &fact.is)
        })
    }

    match premise {
        Premise::Assert(Proposition::Attribute(query)) => {
            BaseSource::Attribute(Box::new(slots(query)))
        }
        Premise::Assert(Proposition::OptionalAttribute(query)) => {
            // A new fact turning an Absent slot Present replaces the
            // row rather than adding one: not additively seedable.
            let (the, of, is) = (
                query.query().the().clone(),
                query.of().clone(),
                query.is().clone(),
            );
            if any_match(&the, &of, &is, additions) {
                BaseSource::Unsupported
            } else {
                BaseSource::Inert
            }
        }
        Premise::Unless(Negation(Proposition::Attribute(query))) => {
            let (the, of, is) = slots(query);
            if any_match(&the, &of, &is, additions) {
                BaseSource::Unsupported
            } else {
                BaseSource::Inert
            }
        }
        _ => BaseSource::Inert,
    }
}

/// What the changes moved of the derived rows the base premises of the
/// component's rules read ([`moved_reads`]): a concept's rows, and those
/// of a relation that rules outside the component derive.
#[derive(Default)]
struct Moves(HashMap<(Entity, usize), Vec<MovedRead>>);

impl Moves {
    /// The moves the changes make, or `None` when they cannot be bounded
    /// and the table must be built anew.
    async fn of<'a, Env>(
        members: &BTreeMap<Entity, Member>,
        additions: &[Fact],
        deletions: &[Fact],
        env: &'a Env,
    ) -> Result<Option<Moves>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let mut places = Vec::new();
        let mut bodies = Vec::new();
        for (entity, member) in members {
            for (at, split) in member.rules.iter().enumerate() {
                places.push((entity.clone(), at));
                bodies.push(split.base.as_slice());
            }
        }
        let moved = moved_reads(&bodies, additions, deletions, env).await?;
        Ok(moved.map(|moved| Moves(places.into_iter().zip(moved).collect())))
    }

    /// The moves under the rule of `member` at `rule`.
    fn under(&self, member: &Entity, rule: usize) -> &[MovedRead] {
        self.0
            .get(&(member.clone(), rule))
            .map_or(&[], Vec::as_slice)
    }

    /// Whether a derivation may have been lost through one of the reads.
    fn lose(&self) -> bool {
        self.0.values().flatten().any(|read| !read.lost.is_empty())
    }

    /// Whether a derivation may have been gained through one of the reads.
    fn gain(&self) -> bool {
        self.0
            .values()
            .flatten()
            .any(|read| !read.gained.is_empty())
    }
}

/// Whether a reducing rule derives rows of the component. Its folded rows
/// are a function of its whole body relation: a changed fact *replaces*
/// the group's row rather than adding or removing one, which neither
/// phase models, so the table is built anew.
fn reduces(members: &BTreeMap<Entity, Member>) -> bool {
    members.values().any(|member| {
        member
            .rules
            .iter()
            .any(|split| !split.rule.reduce().is_empty())
    })
}

/// Whether a row lost builds the table anew: where a rule of the
/// component reads a concept under `unless`, or one whose rules read more
/// than the entity they are about. Taking a row away re-derives every row
/// that may rest on it, one read after another, each through such a
/// concept, which costs many times what building the table does.
async fn loss_rebuilds<'a, Env>(
    members: &BTreeMap<Entity, Member>,
    env: &'a Env,
) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut read = Vec::new();
    for premise in members
        .values()
        .flat_map(|member| &member.rules)
        .flat_map(|split| &split.base)
    {
        match premise {
            Premise::Unless(Negation(Proposition::Concept(_))) => return Ok(true),
            Premise::Assert(Proposition::Concept(query)) => read.push(query),
            _ => {}
        }
    }
    for query in read {
        let bundle = Provider::<SelectRules>::execute(env, query.predicate.clone()).await?;
        if bundle.recursion().is_some()
            || !bundle.rules().all(|rule| rule.analysis().is_entity_local())
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a constant slot admits the value (a variable or blank
/// slot admits anything).
fn constant_admits(constant: Option<&Value>, value: &Value) -> bool {
    constant.is_none_or(|expected| Asked::Written(expected).met_by(value))
}

/// Bind one slot of a source premise from a changed value: a constant
/// filters, a named variable binds what its type reads of the value, as the
/// premise does, and a blank matches. Returns `false` when the changed fact
/// cannot match the slot.
///
/// A number at a variable of no number type is left unbound: a rule may
/// give the variable a type that reads it as another number, and the
/// premise, evaluated with what is bound, reads it either way.
pub(super) fn bind_changed<T: Typed>(
    matched: &mut Match,
    scope: &mut Environment,
    term: &Term<T>,
    value: Value,
) -> bool
where
    Term<Any>: for<'t> From<&'t Term<T>>,
{
    if let Some(expected) = term.as_constant() {
        return Asked::Written(expected).met_by(&value);
    }
    let Some(name) = term.name() else {
        return true;
    };
    if value.data_type().is_number() && !term.kind().as_ref().is_some_and(matching::reads_several) {
        return true;
    }
    // A read of a collection's entries reads those of its domain alone, and
    // its attribute is bound to one below, where nothing checks it again.
    if matches!(value, Value::Symbol(_))
        && let Some(kind) = term.kind()
        && kind.refinement().is_some()
        && !kind.admits(&value)
    {
        return false;
    }
    if matched.bind(&Term::<Any>::from(term), value).is_err() {
        return false;
    }
    scope.add(name);
    true
}

/// What `matched`, a row nothing is bound in, holds once `fact` is bound in a
/// premise that reads `the`, `of` and `is`, or `None` where the fact cannot
/// match the premise ([`bind_changed`]).
fn bind_fact(
    mut matched: Match,
    the: &Term<Relation>,
    of: &Term<Entity>,
    is: &Term<Any>,
    fact: &Fact,
) -> Option<(Match, Environment)> {
    let mut scope = Environment::new();
    let relation = Value::from(Relation::from(fact.the.clone()));
    let subject = Value::Entity(fact.of.clone());
    (bind_changed(&mut matched, &mut scope, the, relation)
        && bind_changed(&mut matched, &mut scope, of, subject)
        && bind_changed(&mut matched, &mut scope, is, fact.is.clone()))
    .then_some((matched, scope))
}

/// The operands and values that a row `split` concluded holds, where what
/// `seed` binds held of its body: `pattern`, which the seed says already, and
/// the entities that the rows of `table` sharing a variable with it bind.
/// Several, one for each way through those rows, and none where no row
/// leads anywhere.
///
/// A row concluded so rested on a row of `table` for each occurrence, so
/// these name every one, and perhaps some that rest on nothing here.
fn led_to(
    split: &SplitRule,
    seed: (Match, Environment),
    pattern: Vec<(String, Value)>,
    operands: &BTreeSet<&str>,
    table: &InMemoryAnswerTable,
) -> Result<Vec<Vec<(String, Value)>>, EvaluationError> {
    let (matched, mut scope) = seed;
    let mut siblings: Vec<usize> = (0..split.occurrences.len()).collect();
    let totals = Total::each(split, table);
    let partials =
        Siblings::new(&totals).join_connected(vec![matched], split, &mut siblings, &mut scope)?;
    let mut seen = BTreeSet::new();
    let mut led = Vec::new();
    for partial in partials {
        let mut found = pattern.clone();
        for operand in operands {
            if found.iter().all(|(named, _)| named != operand)
                && let Some(Value::Entity(entity)) = partial.value_of(operand)
            {
                found.push((operand.to_string(), Value::Entity(entity.clone())));
            }
        }
        if seen.insert(key_of(found.iter().map(|(name, value)| (&**name, value)))) {
            led.push(found);
        }
    }
    Ok(led)
}

/// Fold one term slot of a deleted-fact source into a suspicion
/// pattern: a mismatching constant rejects the fact, a head-operand
/// variable contributes a `(operand, value)` constraint, anything
/// else constrains nothing. Returns `false` on rejection.
///
/// A number constrains only where the slot's own type says what is read of
/// it, as [`bind_changed`] binds one: the rule may give the variable a type
/// the slot does not name, under which the row holds another number than the
/// fact did, a `1` for the `1.5` that is gone.
fn pattern_slot<T: Typed>(
    term: &Term<T>,
    value: Value,
    operands: &BTreeSet<&str>,
    pattern: &mut Vec<(String, Value)>,
) -> bool {
    if let Some(expected) = term.as_constant() {
        return Asked::Written(expected).met_by(&value);
    }
    if let Some(name) = term.name()
        && operands.contains(name)
    {
        // The row holds what the premise read of the value: a concept's own
        // rule holds it as it is stored ([`holding_stored`]).
        let kind = term.kind();
        let number = value.data_type().is_number();
        let value = match &kind {
            Some(kind) => match kind.view(value) {
                Some(read) => read,
                None => return false,
            },
            None => value,
        };
        if !number || kind.as_ref().is_some_and(matching::reads_several) {
            pattern.push((name.to_string(), value));
        }
    }
    true
}

/// Extend a previously computed fixpoint with newly added base
/// facts: semi-naive continuation. For every rule, each new fact is
/// bound into the base premise it can match (or, for one that reads
/// the rows rules outside the component derive, each entity the facts
/// gain a row at binds the premise's entity slot); recursive occurrences
/// read the *retained totals*; the remaining base premises join
/// sideways top-down. Newly staged rows then drive the ordinary
/// delta rounds to convergence.
///
/// Returns `Ok(None)` when the rule set cannot be extended
/// additively — a negated or optional premise a new fact matches
/// (the addition could *retract* rows), or derived rows read whose
/// change cannot be bounded or takes some away — in which case the
/// caller rebuilds from scratch, which is always sound. Deletions must never reach this function; the
/// caller rebuilds for those.
pub async fn extend<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    additions: &[Fact],
) -> Result<Option<Vec<Answer>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let on = cycle_of(root, analysis);
    let mut members = discover(root, analysis, on, env).await?;
    match Moves::of(&members, additions, &[], env).await? {
        Some(mut moves) if !moves.lose() => {
            if !leave_out(&mut members, &mut moves, &table.left_out, additions) {
                return Ok(None);
            }
            let descent = Descent::default();
            let extended =
                extend_within(root, &members, &moves, env, table, additions, &descent).await?;
            if extended.is_none() {
                return Ok(None);
            }
            table.settle(&members, env, &descent).await?;
            Ok(Some(table.answering().found(root)))
        }
        _ => Ok(None),
    }
}

/// [`extend`] over the component's `members`, with what the changes moved
/// of the derived rows they read, the reads of the rules' bodies polled on
/// `descent`: that of the read the component is evaluated for.
async fn extend_within<'a, Env>(
    root: &ConceptDescriptor,
    members: &BTreeMap<Entity, Member>,
    moves: &Moves,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    additions: &[Fact],
    descent: &Descent<'a>,
) -> Result<Option<()>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let root_entity = ProgramAnalysis::node(root);
    if reduces(members) {
        return Ok(None);
    }
    table.carry(members);

    let makers = makers(members);
    table.weigh(members);
    for (entity, member) in members {
        for (at, split) in member.rules.iter().enumerate() {
            // Classify every base premise first: any unsupported
            // shape aborts the extension before rows are staged.
            let mut classified = Vec::with_capacity(split.base.len());
            for premise in &split.base {
                match classify_base(premise, additions) {
                    BaseSource::Unsupported => return Ok(None),
                    source => classified.push(source),
                }
            }

            // What each new fact binds of each premise that may match it.
            // Occurrences read the retained totals: the new fact is the
            // delta position.
            let mut seeds: Vec<(usize, (Match, Environment))> = Vec::new();
            for (position, source) in classified.iter().enumerate() {
                let BaseSource::Attribute(slots) = source else {
                    continue;
                };
                let (the, of, is) = slots.as_ref();
                let found = additions
                    .iter()
                    .filter_map(|fact| bind_fact(seeded(split, &makers), the, of, is, fact));
                seeds.extend(found.map(|seed| (position, seed)));
            }
            for read in moves.under(entity, at) {
                for gained in &read.gained {
                    let (mut matched, mut scope) = (seeded(split, &makers), Environment::new());
                    let gained = Value::Entity(gained.clone());
                    if bind_changed(&mut matched, &mut scope, &read.this, gained) {
                        seeds.push((read.premise, (matched, scope)));
                    }
                }
            }
            let mut settled = Sourced::default();
            for (source, seed) in seeds {
                if !split.takes(&seed.0) {
                    continue;
                }
                let rows = fire_source(
                    member,
                    split,
                    source,
                    seed,
                    table,
                    &mut settled,
                    env,
                    descent,
                )
                .await?;
                for answer in rows {
                    table.stage(entity, answer, split.occurrences.is_empty());
                }
                if table.too_heavy(Limit::large()) {
                    return Err(outgrown());
                }
            }
        }
    }

    delta_rounds(&root_entity, members, table, Limit::large(), env, descent).await?;
    Ok(Some(()))
}

/// Retract deleted base facts from a retained fixpoint: DRed.
///
/// 1. **Over-delete.** Every row forward-reachable from a deleted
///    fact is suspected: deleted facts bind into the base premises
///    they matched and join the *pre-deletion* rows, and suspicion
///    cascades through occurrence positions until closed. All suspects
///    are removed. Where a binding is unsure it is left open, which
///    suspects more: a row suspected for nothing comes back, and one
///    missed would stand on nothing.
/// 2. **Re-derive.** Each suspect is checked for surviving
///    derivations: its head operands bind the rule body, occurrences
///    read the *post-removal* table, base premises read the current
///    store. Survivors re-insert. No row is kept for having another
///    derivation while the suspects still stand: rows that rest on
///    each other alone would all stay.
/// 3. **Insert.** The ordinary delta rounds propagate the
///    re-insertions, which derives the suspects that rest on them.
///
/// Sound only when no single rule body could have consumed more
/// than one deleted thing at once — one body position is the delta,
/// the rest are read from surviving state. The gate is
/// conservative: if two or more of a rule's base premises match any
/// deletion, or a deletion matches a negated or optional premise (a
/// deletion there can make rows *appear*), or moves derived rows read
/// in a way that cannot be bounded or adds some, `Ok(None)` is
/// returned and the caller rebuilds.
pub async fn retract<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    deletions: &[Fact],
) -> Result<Option<()>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let on = cycle_of(root, analysis);
    let members = discover(root, analysis, on, env).await?;
    match Moves::of(&members, &[], deletions, env).await? {
        Some(moves) if !moves.gain() => {
            let descent = Descent::default();
            retract_within(root, &members, &moves, env, table, deletions, &descent).await
        }
        _ => Ok(None),
    }
}

/// [`retract`] over the component's `members`, with what the changes moved
/// of the derived rows they read, the reads of the rules' bodies polled on
/// `descent`: that of the read the component is evaluated for.
async fn retract_within<'a, Env>(
    root: &ConceptDescriptor,
    members: &BTreeMap<Entity, Member>,
    moves: &Moves,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    deletions: &[Fact],
    descent: &Descent<'a>,
) -> Result<Option<()>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let root_entity = ProgramAnalysis::node(root);
    if reduces(members) {
        return Ok(None);
    }
    table.carry(members);

    // Suspects per member, keyed like the table.
    let mut suspects: HashMap<Entity, BTreeMap<Vec<u8>, Row>> = HashMap::new();

    // Phase 1a: seed suspicion from the deleted facts. A deleted
    // fact cannot be re-joined (it is gone from the store), so the
    // rows it may have supported are found in the retained table: what
    // the fact binds through the premise it matched, and the rows of
    // the recursion that join it ([`led_to`]), say which head operands
    // select them. A source that binds none suspects the member's whole
    // table — conservative, settled by re-derivation.
    for (node, member) in members {
        let operands: BTreeSet<&str> = iter::once("this")
            .chain(member.descriptor.with().keys())
            .collect();
        for (at, split) in member.rules.iter().enumerate() {
            // The premises a deletion can match, by position.
            let mut matchable: BTreeSet<usize> = BTreeSet::new();
            // What the body holds of a number the head reads through its
            // type is not what the row holds.
            let types = &split.rule.analysis().types;
            let mut operands = operands.clone();
            operands.retain(|operand| types.concluded_as(operand).is_none());
            let mut patterns: Vec<Vec<(String, Value)>> = Vec::new();
            for (position, premise) in split.base.iter().enumerate() {
                match classify_base(premise, deletions) {
                    BaseSource::Unsupported => return Ok(None),
                    BaseSource::Inert => {}
                    BaseSource::Attribute(slots) => {
                        let (the, of, is) = slots.as_ref();
                        for fact in deletions {
                            let mut pattern = Vec::new();
                            let matches =
                                pattern_slot(
                                    the,
                                    Value::from(Relation::from(fact.the.clone())),
                                    &operands,
                                    &mut pattern,
                                ) && pattern_slot(
                                    of,
                                    Value::Entity(fact.of.clone()),
                                    &operands,
                                    &mut pattern,
                                ) && pattern_slot(is, fact.is.clone(), &operands, &mut pattern);
                            if matches {
                                matchable.insert(position);
                                match bind_fact(Match::eager(), the, of, is, fact) {
                                    Some(seed) => patterns
                                        .extend(led_to(split, seed, pattern, &operands, table)?),
                                    None => patterns.push(pattern),
                                }
                            }
                        }
                    }
                }
            }
            for read in moves.under(node, at) {
                for lost in &read.lost {
                    let mut pattern = Vec::new();
                    let value = Value::Entity(lost.clone());
                    if pattern_slot(&read.this, value.clone(), &operands, &mut pattern) {
                        matchable.insert(read.premise);
                        let (mut matched, mut scope) = (Match::eager(), Environment::new());
                        match bind_changed(&mut matched, &mut scope, &read.this, value) {
                            true => patterns.extend(led_to(
                                split,
                                (matched, scope),
                                pattern,
                                &operands,
                                table,
                            )?),
                            false => patterns.push(pattern),
                        }
                    }
                }
            }
            // Two matchable premises in one body: a derivation could
            // have consumed two deleted things at once, and the
            // one-position-at-a-time walk would miss it.
            if matchable.len() >= 2 {
                return Ok(None);
            }

            for pattern in patterns {
                let bound: Vec<(&str, Entity)> = pattern
                    .iter()
                    .filter_map(|(operand, value)| match value {
                        Value::Entity(entity) => Some((operand.as_str(), entity.clone())),
                        _ => None,
                    })
                    .collect();
                let rows = table.meeting(node, &bound);
                for Answer { row, .. } in rows.unwrap_or_else(|| table.total_rows(node)) {
                    let suspect = pattern.iter().all(|(operand, value)| {
                        row.get(operand).is_some_and(|held| held.same_number(value))
                    });
                    if suspect {
                        suspects
                            .entry(node.clone())
                            .or_default()
                            .insert(row_key(row), row.clone());
                    }
                }
            }
        }
    }

    // Phase 1b: cascade suspicion through occurrence positions,
    // reading pre-removal totals.
    let mut turn = Turn::default();
    let mut stages: HashMap<(&Entity, usize, usize), Stages> = HashMap::new();
    let room = Room::default();
    let makers = makers(members);
    let mut frontier = suspects.clone();
    while !frontier.values().all(BTreeMap::is_empty) {
        let mut next: HashMap<Entity, BTreeMap<Vec<u8>, Row>> = HashMap::new();
        for (node, member) in members {
            for (at, split) in member.rules.iter().enumerate() {
                for delta_index in 0..split.occurrences.len() {
                    // Each as the table holds it, in every layer it is in: a
                    // read may bind the layer.
                    let target = &split.reads[delta_index];
                    let total = table.total.get(target);
                    let rows = frontier.get(target).into_iter().flat_map(BTreeMap::keys);
                    let rows: Vec<&Answer> = rows
                        .filter_map(|key| total?.get(&key[..]))
                        .flat_map(Held::iter)
                        .collect();
                    if rows.is_empty() {
                        continue;
                    }
                    let derived = fire_occurrence(
                        member,
                        split,
                        delta_index,
                        &rows,
                        &Total::each(split, table),
                        None,
                        None,
                        (table, Limit::large()),
                        &mut HashSet::new(),
                        stages
                            .entry((node, at, delta_index))
                            .or_insert_with(|| Stages {
                                makes: makers.contains(&split.rule.compiled_identity()),
                                room: room.clone(),
                                ..Stages::default()
                            }),
                        &mut turn,
                        env,
                        descent,
                    )
                    .await?;
                    for Answer { row, .. } in derived {
                        let key = row_key(&row);
                        let known = suspects
                            .get(node)
                            .is_some_and(|rows| rows.contains_key(&key));
                        // A row the table does not hold, which the facts
                        // as they are now derive, loses no support. There
                        // may be no end of those.
                        if !known && table.holds(node, &key) {
                            suspects
                                .entry(node.clone())
                                .or_default()
                                .insert(key.clone(), row.clone());
                            next.entry(node.clone()).or_default().insert(key, row);
                        }
                    }
                }
            }
        }
        frontier = next;
    }

    // Over-delete.
    for (entity, rows) in &suspects {
        for row in rows.values() {
            table.remove(entity, row);
        }
    }

    // Phase 2: re-derive each suspect from the rows that are none. One
    // that rests on another suspect is derived from it in phase 3.
    for (entity, rows) in &suspects {
        let Some(member) = members.get(entity) else {
            continue;
        };
        let mut asked = HashMap::new();
        for row in rows.values() {
            let derived = derivable(member, row, table, &mut asked, env, descent).await?;
            turn.took(1).await;
            for (answer, given) in derived {
                table.stage(entity, answer, given);
            }
        }
    }

    // Phase 3: propagate anything the re-insertions enable.
    delta_rounds(&root_entity, members, table, Limit::large(), env, descent).await?;
    Ok(Some(()))
}

/// How a rule's body is asked for a row: the rule, the operands of the row it
/// is asked with, and the occurrence joined first, if one is.
type Asking = (usize, Vec<String>, Option<usize>);

/// The occurrence of `split` to join with `seed`, a row's own values, before
/// any base premise: the one with the fewest rows, where those are few.
///
/// A folder may hold thousands of others, and lie in three. Asked whether the
/// folder is above one of them, the facts under it name each thing it holds,
/// and the rows of that one name three. How many rows the table finds is
/// known at no cost. How many facts a premise finds is not, so where one
/// starts from an entity that is bound, which nearly always finds a few, the
/// rows go first only if they are as few.
fn leads(
    split: &SplitRule,
    seed: &Match,
    scope: &Environment,
    table: &InMemoryAnswerTable,
) -> Option<usize> {
    const FEW: usize = 16;
    const MANY: usize = 1024;
    let carried = table.carried.as_ref()?;
    let counts = split.occurrences.iter().enumerate();
    let counts = counts.filter_map(|(index, read)| {
        let bound = entities_bound(seed, &read.terms);
        Some((carried.count(&split.reads[index], &bound)?, index))
    });
    let (rows, index) = counts.min()?;
    let from_entity = split.base.iter().any(|premise| match premise {
        Premise::Assert(Proposition::Attribute(read)) => {
            let of = read.of();
            of.as_constant().is_some() || of.name().is_some_and(|name| scope.contains(name))
        }
        _ => false,
    });
    let enough = match from_entity {
        true => FEW,
        false => MANY,
    };
    (rows <= enough).then_some(index)
}

/// The derivations a suspect row still has: bind its head operands into
/// each rule body (occurrences read the current table, base premises the
/// current store) and keep every result that projects back to the row.
/// Every one is read, not the first: the one the row stood by may be the
/// one deleted. With each is whether its rule reads nothing of the
/// recursion.
///
/// `asked` keeps the order each body was joined in, for the suspects after
/// the first.
async fn derivable<'a, Env>(
    member: &Member,
    row: &Row,
    table: &InMemoryAnswerTable,
    asked: &mut HashMap<Asking, Stages>,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<(Answer, bool)>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    // The table holds a row under its key, which holds a number and not the
    // type it came in: the integer 4 taken from another entity and the
    // natural 4 of its own fact are one row, whichever it was held as.
    let key = row_key(row);
    let mut derived = Vec::new();
    for (at, split) in member.rules.iter().enumerate() {
        let mut seed = Match::eager();
        let mut seed_scope = Environment::new();
        let mut bound = Vec::new();
        let mut consistent = true;
        for (operand, value) in row.iter() {
            // A number this read as it is stored is found by its cell: the
            // row it gives is compared whole. So is one the head reads
            // through its type, which the body holds as another number.
            if value.data_type().is_number()
                && (split.stored || split.rule.analysis().types.concluded_as(operand).is_some())
            {
                continue;
            }
            if seed
                .bind(&Term::<Any>::var(operand), value.clone())
                .is_err()
            {
                consistent = false;
                break;
            }
            seed_scope.add(operand);
            bound.push(operand.to_string());
        }
        if !consistent || !split.takes(&seed) {
            continue;
        }

        // The body is joined from the head outwards, so a row of the table
        // is read where the premises before it lead to it, or first, where
        // the head tells few of them.
        let totals = Total::each(split, table);
        let mut held = Siblings::new(&totals);
        let mut siblings: Vec<usize> = (0..split.occurrences.len()).collect();
        let mut partials = vec![seed];
        let first = leads(split, &partials[0], &seed_scope, table);
        if let Some(index) = first {
            siblings.retain(|sibling| *sibling != index);
            partials = held.join(partials, split, index);
            add_terms(&mut seed_scope, &split.occurrences[index]);
        }
        if partials.is_empty() {
            continue;
        }
        let room = room_of(asked.values());
        let stages = asked.entry((at, bound, first)).or_insert_with(|| Stages {
            room,
            ..Stages::default()
        });
        let complete = join_rest(
            member,
            split,
            unsettled(split, stages),
            siblings,
            &mut held,
            partials,
            seed_scope,
            stages,
            env,
            descent,
        )
        .await?;
        derived.extend(
            complete
                .iter()
                .filter_map(|complete| answer_complete(member, split, complete))
                .filter(|candidate| row_key(&candidate.row) == key)
                .map(|answer| (answer, split.occurrences.is_empty())),
        );
    }
    Ok(derived)
}

/// The fixpoints a standing subscription retains between its polls: the
/// answer table of each cycle that yields rows of the concept it queries.
#[derive(Default)]
pub struct Retained(HashMap<usize, InMemoryAnswerTable>);

/// The retained fixpoints carried across evaluations by a standing
/// subscription: the tables the last poll left plus, when the poll's
/// changes were additions only, the new facts to seed a semi-naive
/// continuation from. Attached to a concept's
/// [`ConceptRules`](crate::ConceptRules) by the query environment;
/// consumed by `ConceptQuery::evaluate`'s fixpoint branch.
///
/// A table carried over the changes answers for the things whose rows they
/// moved ([`moved`](Self::moved)), and what holds the rows of the others
/// keeps them. Only the subscription holds any, so only the cycle that yields
/// the rows of its own query answers so ([`answering`](Self::answering)). The
/// table of another, which a rule of the query reads, answers every row.
#[derive(Clone, Default)]
pub struct Continuation {
    tables: Arc<Mutex<Retained>>,
    additions: Arc<Vec<Fact>>,
    deletions: Arc<Vec<Fact>>,
    /// The cycle that yields the rows of the subscription's query.
    answers: Option<usize>,
    /// Whether every row is asked for, whatever moved.
    whole: bool,
    /// What it answered from, by the cycle.
    evaluated: Arc<Mutex<HashMap<usize, Evaluated>>>,
}

/// A table an evaluation carried or built, until its answer is taken in, with
/// the things that were answered for: `None` for all.
struct Evaluated {
    table: InMemoryAnswerTable,
    moved: Option<BTreeSet<Entity>>,
}

impl Evaluated {
    /// `table` as the changes it was carried over left it. A row of `root`
    /// can come to be answered, or stop, by what is said of its field alone,
    /// so the things whose fields moved are among those that did.
    fn carried(
        table: InMemoryAnswerTable,
        root: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        on: usize,
    ) -> Self {
        let moved = table.carried.as_ref().map(|carried| {
            let total = &table.total;
            let node = ProgramAnalysis::node(root);
            let mut moved = carried.moved(total, &node, &Finding::of(root));
            for (_, attribute, _) in elected_fields(root, analysis, on) {
                let relation = ProgramAnalysis::node(&attribute);
                moved.extend(carried.moved(total, &relation, &Finding::of(&attribute)));
            }
            moved
        });
        Evaluated { table, moved }
    }

    /// The rows of `root` it answers with.
    fn rows(
        &self,
        root: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        on: usize,
    ) -> Result<Vec<Answer>, EvaluationError> {
        let moved = self.moved.as_ref();
        let table = self.table.answering();
        let rows = match moved {
            Some(moved) => {
                let concept = ProgramAnalysis::node(root);
                table.rows_of(&concept, moved, &Finding::of(root))
            }
            None => table.found(root),
        };
        elect_fields(root, analysis, on, table, moved, rows)
    }
}

impl fmt::Debug for Continuation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Continuation")
            .field("additions", &self.additions.len())
            .field("deletions", &self.deletions.len())
            .finish_non_exhaustive()
    }
}

impl Continuation {
    /// A continuation over the subscription-held `tables`. Without
    /// changes attached, evaluation rebuilds into the handle (the
    /// first evaluation, or a recompute).
    pub fn new(tables: Arc<Mutex<Retained>>) -> Self {
        Continuation {
            tables,
            ..Continuation::default()
        }
    }

    /// Attach the poll's changed facts: deletions retract via DRed,
    /// additions extend semi-naively, in that order. Either phase
    /// declining (non-additive shapes) falls back to a rebuild.
    pub fn with_changes(mut self, additions: Arc<Vec<Fact>>, deletions: Arc<Vec<Fact>>) -> Self {
        self.additions = additions;
        self.deletions = deletions;
        self
    }

    /// Name the cycle that yields the rows of `query`, the subscription's, by
    /// `rules`. No cycle does where it reads an entry of a keyed collection
    /// that is on none, or several cycles' entries at once.
    pub fn answering(mut self, query: &ConceptQuery, rules: &crate::ConceptRules) -> Self {
        let yielded = rules.recursion().map(|analysis| analysis.yielding(query));
        self.answers = match yielded {
            Some(Yielded::By(on)) => Some(on),
            _ => None,
        };
        self
    }

    /// Answer every row, and not only those of the things that moved: for a
    /// reader whose answer rests on more than these rows, as one that adds the
    /// stored claims of a type to them ([`with_stored_of`]).
    pub fn whole(mut self) -> Self {
        self.whole = true;
        self
    }

    /// The things the evaluation answered for: those whose rows the changes
    /// left other than they were. Every row of each was answered, and of no
    /// other. `None` where all rows were.
    pub fn moved(&self) -> Option<BTreeSet<Entity>> {
        let evaluated = self.evaluated.lock().expect("fixpoint table lock");
        evaluated.get(&self.answers?)?.moved.clone()
    }

    /// Whoever evaluated took the answer in: hold the tables for the changes
    /// after these.
    ///
    /// Until then they are not held. An evaluation can fail once a table is
    /// carried, and what was changed may be changed back before the next: a
    /// table held ahead of the answer would never be told. One the evaluation
    /// did not ask for lacks these changes, and is let go.
    pub fn settle(&self) {
        let evaluated = mem::take(&mut *self.evaluated.lock().expect("fixpoint table lock"));
        let tables = evaluated
            .into_iter()
            .map(|(on, Evaluated { mut table, .. })| {
                if let Some(carried) = &mut table.carried {
                    carried.settle();
                }
                (on, table)
            });
        let tables = Retained(tables.collect());
        *self.tables.lock().expect("fixpoint table lock") = tables;
    }

    /// The rows of the queried concept the cycle `on` yields, reusing the
    /// retained table when possible: those of the things the changes moved
    /// ([`moved`](Self::moved)), or all. The table is taken out of the
    /// handle, and put back once the answer is taken in
    /// ([`settle`](Self::settle)): an evaluation that fails leaves the handle
    /// empty, so the next evaluation rebuilds.
    pub(crate) async fn rows<'a, Env>(
        &self,
        root: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        on: usize,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        if let Some(evaluated) = (self.evaluated.lock().expect("fixpoint table lock")).get(&on) {
            return evaluated.rows(root, analysis, on);
        }
        let prior = (self.tables.lock().expect("fixpoint table lock").0)
            .remove(&on)
            .filter(|table| table.left_out.rules.is_empty() || self.deletions.is_empty());
        let mut settled = prior.as_ref().is_some_and(|table| table.settled.is_some());
        let has_changes = !self.additions.is_empty() || !self.deletions.is_empty();
        let maintained = match prior {
            Some(mut table) if has_changes => {
                match self
                    .maintain(root, analysis, on, env, &mut table, descent)
                    .await
                {
                    // One that no longer ends is judged over all the facts.
                    Err(EvaluationError::FixpointDivergence { .. }) => None,
                    maintained => maintained?.map(|()| table),
                }
            }
            _ => None,
        };
        settled |= maintained
            .as_ref()
            .is_some_and(|table| table.settled.is_some());
        let evaluated = match maintained {
            // What rests on a winner may differ anywhere below what changed.
            Some(table) if !self.whole && self.answers == Some(on) && !settled => {
                Evaluated::carried(table, root, analysis, on)
            }
            Some(table) => Evaluated { table, moved: None },
            None => {
                let mut table = InMemoryAnswerTable::default();
                evaluate_table_within(root, analysis, on, env, &mut table, descent).await?;
                // It is held to be carried on. What finds its rows is made
                // here, and not by the first change.
                table.carry(&discover(root, analysis, on, env).await?);
                Evaluated { table, moved: None }
            }
        };
        let rows = evaluated.rows(root, analysis, on)?;
        (self.evaluated.lock().expect("fixpoint table lock")).insert(on, evaluated);
        Ok(rows)
    }

    /// Carry `table` over the poll's changes, or `None` when they are ones
    /// neither phase models and it must be built anew.
    async fn maintain<'a, Env>(
        &self,
        root: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        on: usize,
        env: &'a Env,
        table: &mut InMemoryAnswerTable,
        descent: &Descent<'a>,
    ) -> Result<Option<()>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let (added, deleted) = (&self.additions, &self.deletions);
        let mut members = discover(root, analysis, on, env).await?;
        if !deleted.is_empty() && loss_rebuilds(&members, env).await? {
            return Ok(None);
        }
        let Some(mut moves) = Moves::of(&members, added, deleted, env).await? else {
            return Ok(None);
        };
        if !leave_out(&mut members, &mut moves, &table.left_out, added) {
            return Ok(None);
        }
        // A fact that is added may take a derived row away, and one that
        // is deleted may leave one to be derived.
        if deleted.is_empty() && moves.lose() && loss_rebuilds(&members, env).await? {
            return Ok(None);
        }
        if (!deleted.is_empty() || moves.lose())
            && retract_within(root, &members, &moves, env, table, deleted, descent)
                .await?
                .is_none()
        {
            return Ok(None);
        }
        if (!added.is_empty() || moves.gain())
            && extend_within(root, &members, &moves, env, table, added, descent)
                .await?
                .is_none()
        {
            return Ok(None);
        }
        table.settle(&members, env, descent).await?;
        Ok(Some(()))
    }
}

#[cfg(test)]
mod tests {
    use crate::premise::reading;
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::query::AttributeQuery;
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::planner::counted;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::TryStreamExt;
    use std::sync::atomic::Ordering;

    /// A row three rules give counts as from the newest single derivation,
    /// in whatever order they are found, though raised together the first
    /// two already stand as the third does: by one read's derivations
    /// (`take`), by one that says no more than is known (`take_source`), and
    /// by several reads' rows (`stands_by`). Joining them off a cycle
    /// (`join_derivations`) comes to the same source.
    #[dialog_common::test]
    fn it_counts_a_row_as_from_its_newest_derivation_in_every_order() -> anyhow::Result<()> {
        use dialog_corpus::history::Edition;
        let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
        let rule = |nth: u64| -> anyhow::Result<_> {
            let entity = format!("rule:{nth}").parse()?;
            Ok(Some(RuleSource::new(Installed::Registered(nth), entity)))
        };
        let row = || {
            [("this", Value::String("x".into()))]
                .into_iter()
                .collect::<Row>()
        };
        let derived = |standing: Standing, source: Option<RuleSource>| {
            let mut answer = Answer::new(row(), Some(standing));
            answer.installed = source;
            answer
        };
        // Drawn from the third commit and as new as the fifth, by the rule
        // that ranks first; of the fourth; and drawn from the fourth and as
        // new as the fifth, by the rule that ranks last: the newest.
        let derivations = [
            derived(at(3).beside(&at(5)), rule(3)?),
            derived(at(4), rule(2)?),
            derived(at(4).beside(&at(5)), rule(1)?),
        ];
        let newest = rule(1)?;
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let mut stood = Vec::new();
        for order in orders {
            let [first, rest @ ..] = order.map(|at| derivations[at].clone());
            let mut taken = first.clone();
            let mut noted = first;
            for derivation in rest {
                taken.take(derivation.clone());
                let sourced = derivation.sourced().cloned();
                noted.take_source(sourced.as_ref(), derivation.installed.clone());
            }
            assert_eq!(taken.installed, newest, "taken in {order:?}");
            assert_eq!(noted.installed, newest, "noted in {order:?}");
            let apart = order.map(|at| derivations[at].clone());
            let together = stands_by(apart.iter()).expect("three rows");
            assert_eq!(together.installed, newest, "together in {order:?}");
            assert_eq!(together.standing, taken.standing, "{order:?}");
            stood.push(taken.standing);
        }
        assert!(stood.windows(2).all(|pair| pair[0] == pair[1]), "{stood:?}");
        Ok(())
    }

    /// The `ancestor` concept: `this` plus one entity-valued
    /// `ancestor` field.
    fn ancestor_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "ancestor",
            AttributeDescriptor::new(
                the!("family/ancestor"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])
        .unwrap()
    }

    /// The classic pair of rules:
    ///
    /// ```text
    /// ancestor(this, a) :- parent(this, a).
    /// ancestor(this, a) :- parent(this, p), ancestor(p, a).
    /// ```
    fn ancestor_rules(concept: &ConceptDescriptor) -> Vec<DeductiveRule> {
        let base = DeductiveRule::new(
            concept.clone(),
            vec![reading(
                the!("family/parent"),
                Term::<Entity>::var("this"),
                Term::var("ancestor"),
                Some(Cardinality::Many),
            )],
        )
        .expect("base rule compiles");

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("p"));
        terms.insert("ancestor".to_string(), Term::<Any>::var("ancestor"));
        let step = DeductiveRule::new(
            concept.clone(),
            vec![
                reading(
                    the!("family/parent"),
                    Term::<Entity>::var("this"),
                    Term::var("p"),
                    Some(Cardinality::Many),
                ),
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms,
                    predicate: concept.clone(),
                })),
            ],
        )
        .expect("recursive rule compiles");

        vec![base, step]
    }

    /// A read of every row of `concept`.
    fn whole(concept: &ConceptDescriptor) -> ConceptQuery {
        ConceptQuery {
            predicate: concept.clone(),
            terms: Parameters::new(),
        }
    }

    /// Evaluate the ancestor concept against the source and return
    /// the derived `(this, ancestor)` pairs.
    async fn ancestor_pairs(
        source: &TestEnv<'_>,
        terms: Parameters,
    ) -> anyhow::Result<Vec<(Value, Value)>> {
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: ancestor_concept(),
        }));
        let plan = Planner::from(vec![premise])
            .plan(&Environment::new())
            .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), source)
            .try_collect()
            .await?;
        let mut pairs = Vec::new();
        for matched in results {
            let who = matched.lookup(&Term::<Any>::var("who"))?.content()?;
            let ancestor = matched.lookup(&Term::<Any>::var("relative"))?.content()?;
            pairs.push((who, ancestor));
        }
        // Deliberately no dedup: the fixpoint must emit exactly one
        // row per distinct pair, so a duplicate is a test failure.
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        Ok(pairs)
    }

    fn query_terms() -> Parameters {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("ancestor".to_string(), Term::<Any>::var("relative"));
        terms
    }

    /// A rule that joins two pairs by the link between them:
    ///
    /// ```text
    /// ancestor(this, a) :- ancestor(this, p), parent(p, q), ancestor(q, a).
    /// ```
    fn joins_two(concept: &ConceptDescriptor) -> DeductiveRule {
        let pair = |of: &str, is: &str| {
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Any>::var(of));
            terms.insert("ancestor".to_string(), Term::<Any>::var(is));
            Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: concept.clone(),
            }))
        };
        let link = reading(
            the!("family/parent"),
            Term::<Entity>::var("p"),
            Term::var("q"),
            Some(Cardinality::Many),
        );
        let premises = vec![pair("this", "p"), link, pair("q", "ancestor")];
        DeductiveRule::new(concept.clone(), premises).expect("the rule compiles")
    }

    /// What a recursion reads grows with the things there are and not with
    /// their square, where its rule names a value that many of them have: that
    /// value says nothing of the row a round is at, so each row went through
    /// all that have it (#2630). So it is with the link before the recursion
    /// and after it, with the value on either end of the link, and as a fact
    /// and as a concept.
    #[dialog_common::test]
    async fn it_reads_no_relation_whole_for_each_row_of_a_round() -> anyhow::Result<()> {
        let mut slower = Vec::new();
        for (link, again) in [
            (["this", "p"], ["p", "ancestor"]),
            (["p", "ancestor"], ["this", "p"]),
        ] {
            for known in link {
                for as_fact in [true, false] {
                    let few = read_of_the_known(48, link, again, known, as_fact).await?;
                    let twice = read_of_the_known(96, link, again, known, as_fact).await?;
                    if twice.0 > 2 * few.0 || twice.1 > 2 * few.1 {
                        slower.push((link, known, as_fact, few, twice));
                    }
                }
            }
        }
        assert!(slower.is_empty(), "selects and facts: {slower:?}");
        Ok(())
    }

    /// The selects and the facts it takes to derive the ancestors over
    /// `families` chains of three, all of one kind, by a step that reads a
    /// `link`, that `known` is of the kind, and the ancestors `again`.
    async fn read_of_the_known(
        families: usize,
        link: [&str; 2],
        again: [&str; 2],
        known: &str,
        as_fact: bool,
    ) -> anyhow::Result<(usize, usize)> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let person = |family: usize, at: usize| -> Entity {
            format!("id:{family}-{at}").parse().expect("an entity")
        };
        let mut seed = branch.transaction();
        for family in 0..families {
            for at in 0..3 {
                let kind = "known".to_string();
                seed = seed.assert(the!("family/kind").of(person(family, at)).is(kind));
            }
            for at in 1..3 {
                let parent = person(family, at - 1);
                seed = seed.assert(the!("family/parent").of(person(family, at)).is(parent));
            }
        }
        seed.commit().publish().perform(&operator).await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        let mut rules = ancestor_rules(&concept);
        rules.pop().expect("the step, written here with the kind");
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var(again[0]));
        terms.insert("ancestor".to_string(), Term::<Any>::var(again[1]));
        let read = |the, of: &str, is: Term<Any>| {
            let of = Term::<Entity>::var(of);
            match as_fact {
                true => Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                    Term::from(the),
                    of,
                    is,
                    Term::blank(),
                    Some(Cardinality::Many),
                )))),
                false => reading(the, of, is, Some(Cardinality::Many)),
            }
        };
        let kind = Term::constant("known".to_string());
        let premises = vec![
            read(the!("family/parent"), link[0], Term::var(link[1])),
            read(the!("family/kind"), known, kind),
            Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: concept.clone(),
            })),
        ];
        rules.push(DeductiveRule::new(concept.clone(), premises)?);
        for rule in rules {
            registry.register(rule)?;
        }
        let source = TestEnv::new(&branch, &operator, registry);
        let pairs = ancestor_pairs(&source, query_terms()).await?;
        assert_eq!(pairs.len(), families * 3, "each pair of a chain of three");
        Ok((source.selects(), source.streamed()))
    }

    /// To join the things of a kind with all that each links to pays for many
    /// rows alone. A few read what each asks for, as a rule did before anything
    /// was kept, and not beside it what is then given up. Many take less than a
    /// quarter of that. Where the links are far more than the rows ask for, the
    /// try costs little of what the rows do.
    #[dialog_common::test]
    async fn it_joins_all_links_for_many_rows_and_not_for_few() -> anyhow::Result<()> {
        // For one row, with nothing tried.
        let (of, links) = (100, 12);
        let one = read_by_links(of, links, 1).await?;
        for rows in [2, 3, 5, 10, 15] {
            let read = read_by_links(of, links, rows).await?;
            assert!(read <= rows * one, "{rows} rows: {read}, and one {one}");
        }
        let read = read_by_links(of, links, 300).await?;
        assert!(read < 300 * one / 4, "300 rows: {read}, and one {one}");

        let (of, links) = (20, 600);
        let one = read_by_links(of, links, 1).await?;
        let read = read_by_links(of, links, 100).await?;
        assert!(
            read <= 100 * one * 3 / 2,
            "too many links: {read}, and one {one}"
        );
        Ok(())
    }

    /// The facts it takes to go on from `rows` things to those of the kind that
    /// link to each: `of` are of it, and each links to `links`.
    async fn read_by_links(of: usize, links: usize, rows: usize) -> anyhow::Result<usize> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let named = |name: &str, at: usize| -> Entity {
            format!("id:{name}-{at}").parse().expect("an entity")
        };
        let mut seed = branch.transaction();
        for hub in 0..of {
            let kind = "known".to_string();
            seed = seed.assert(the!("family/kind").of(named("hub", hub)).is(kind));
            for at in 0..links {
                let thing = named("thing", hub * links + at);
                seed = seed.assert(the!("family/link").of(named("hub", hub)).is(thing));
            }
        }
        for at in 0..rows {
            let thing = named("thing", at * 7 % (of * links));
            seed = seed.assert(the!("family/parent").of(named("row", at)).is(thing));
        }
        seed.commit().publish().perform(&operator).await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        let mut rules = ancestor_rules(&concept);
        rules.pop().expect("the step, written here with the kind");
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("ancestor".to_string(), Term::<Any>::var("p"));
        let read = |the, is: Term<Any>| {
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the),
                Term::<Entity>::var("ancestor"),
                is,
                Term::blank(),
                Some(Cardinality::Many),
            ))))
        };
        let premises = vec![
            read(the!("family/link"), Term::var("p")),
            read(the!("family/kind"), Term::constant("known".to_string())),
            Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: concept.clone(),
            })),
        ];
        rules.push(DeductiveRule::new(concept.clone(), premises)?);
        for rule in rules {
            registry.register(rule)?;
        }
        let source = TestEnv::new(&branch, &operator, registry);
        let pairs = ancestor_pairs(&source, query_terms()).await?;
        assert_eq!(pairs.len(), rows * 2, "each row, and what it leads to");
        Ok(source.streamed())
    }

    /// How many held rows one link more and one link fewer read, and how many
    /// things they move, where `families` chains of eight are held; of
    /// [`ancestor_rules`], and [`joins_two`] beside them if `twice`.
    async fn read_by_a_change(families: usize, twice: bool) -> anyhow::Result<[(usize, usize); 2]> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let person = |family: usize, at: usize| -> Entity {
            format!("id:{family}-{at}").parse().expect("an entity")
        };
        let mut seed = branch.transaction();
        for family in 0..families {
            for at in 1..8 {
                let parent = person(family, at - 1);
                seed = seed.assert(the!("family/parent").of(person(family, at)).is(parent));
            }
        }
        seed.commit().publish().perform(&operator).await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        let both = twice.then(|| joins_two(&concept));
        for rule in ancestor_rules(&concept).into_iter().chain(both) {
            registry.register(rule)?;
        }
        let analysis = registry.analysis()?;
        let concept = canonical(&concept);
        let on = cycle_of(&concept, &analysis);
        let table = Arc::default();
        let held = Continuation::new(Arc::clone(&table));
        let source = TestEnv::new(&branch, &operator, registry.clone());
        let rows = held
            .rows(&concept, &analysis, on, &source, &Descent::default())
            .await?;
        assert_eq!(rows.len(), families * 28, "every pair of a chain of eight");
        held.settle();

        let (child, parent) = (person(0, 8), person(0, 7));
        let link = Fact {
            the: "family/parent".parse()?,
            of: child.clone(),
            is: Value::Entity(parent.clone()),
        };
        let mut reads = Vec::new();
        for added in [true, false] {
            let written = the!("family/parent").of(child.clone()).is(parent.clone());
            let transaction = match added {
                true => branch.transaction().assert(written),
                false => branch.transaction().retract(written),
            };
            transaction.commit().publish().perform(&operator).await?;
            let found = || -> usize {
                let table = table.lock().expect("the table");
                let table: &InMemoryAnswerTable = table.0.get(&on).expect("a held table");
                let carried = table.carried.as_ref().expect("a carried table");
                carried.found.load(Ordering::Relaxed)
            };
            let before = found();
            let (adds, takes) = match added {
                true => (vec![link.clone()], Vec::new()),
                false => (Vec::new(), vec![link.clone()]),
            };
            let carried = Continuation::new(Arc::clone(&table))
                .answering(&whole(&concept), &registry.acquire(&concept)?)
                .with_changes(Arc::new(adds), Arc::new(takes));
            let source = TestEnv::new(&branch, &operator, registry.clone());
            let rows = carried
                .rows(&concept, &analysis, on, &source, &Descent::default())
                .await?;
            assert_eq!(
                rows.len(),
                if added { 8 } else { 0 },
                "of the one that moved"
            );
            let moved = carried.moved().expect("a table carried on");
            assert_eq!(moved, BTreeSet::from([child.clone()]));
            carried.settle();
            reads.push((found() - before, moved.len()));
        }
        Ok([reads[0], reads[1]])
    }

    /// `concept` as the table names it.
    fn canonical(concept: &ConceptDescriptor) -> ConceptDescriptor {
        let query = ConceptQuery {
            terms: query_terms(),
            predicate: concept.clone(),
        };
        query.canonical().predicate
    }

    /// A change reads the held rows it meets, however many are held, where a
    /// rule reads the recursion once and where one reads it twice. A walk over
    /// what is held counts as a read of each row (#1337).
    #[dialog_common::test]
    async fn it_reads_as_many_held_rows_for_a_change_however_many_there_are() -> anyhow::Result<()>
    {
        for twice in [false, true] {
            let few = read_by_a_change(4, twice).await?;
            assert!(
                few.iter().all(|(found, _)| (1..=256).contains(found)),
                "twice {twice}: {few:?}"
            );
            for families in [40, 200] {
                let more = read_by_a_change(families, twice).await?;
                assert_eq!(more, few, "twice {twice}: {families} chains");
            }
        }
        Ok(())
    }

    /// An evaluation whose answer was not taken in leaves no table ahead of
    /// what is held: the next builds it anew.
    #[dialog_common::test]
    async fn it_holds_no_table_ahead_of_an_answer_not_taken_in() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&concept) {
            registry.register(rule)?;
        }
        let analysis = registry.analysis()?;
        let concept = canonical(&concept);
        let rules = registry.acquire(&concept)?;
        let source = TestEnv::new(&branch, &operator, registry.clone());
        let on = cycle_of(&concept, &analysis);
        let table = Arc::default();
        let held = Continuation::new(Arc::clone(&table));
        held.rows(&concept, &analysis, on, &source, &Descent::default())
            .await?;
        assert!(table.lock().expect("the table").0.is_empty());
        held.settle();
        assert!(!table.lock().expect("the table").0.is_empty());

        let (child, parent) = (Entity::new()?, Entity::new()?);
        branch
            .transaction()
            .assert(the!("family/parent").of(child.clone()).is(parent.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, registry);
        let link = Fact {
            the: "family/parent".parse()?,
            of: child,
            is: Value::Entity(parent),
        };
        let carried = Continuation::new(Arc::clone(&table))
            .answering(&whole(&concept), &rules)
            .with_changes(Arc::new(vec![link.clone()]), Arc::default());
        let rows = carried
            .rows(&concept, &analysis, on, &source, &Descent::default())
            .await?;
        assert_eq!(
            (rows.len(), carried.moved()),
            (1, Some(BTreeSet::from([link.of])))
        );
        drop(carried);
        assert!(table.lock().expect("the table").0.is_empty());
        Ok(())
    }

    /// Transitive closure over a linear chain: carol -> bob -> alice
    /// derives all three ancestor pairs.
    #[dialog_common::test]
    async fn it_derives_transitive_closure_over_a_chain() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let carol = Entity::new()?;
        branch
            .transaction()
            .assert(the!("family/parent").of(carol.clone()).is(bob.clone()))
            .assert(the!("family/parent").of(bob.clone()).is(alice.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&concept) {
            registry.register(rule)?;
        }
        assert!(registry.is_recursive(&concept.this())?);

        let source = TestEnv::new(&branch, &operator, registry);
        let pairs = ancestor_pairs(&source, query_terms()).await?;
        let mut expected = vec![
            (Value::Entity(carol.clone()), Value::Entity(bob.clone())),
            (Value::Entity(bob.clone()), Value::Entity(alice.clone())),
            (Value::Entity(carol.clone()), Value::Entity(alice.clone())),
        ];
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(pairs, expected, "the closure includes the transitive pair");
        Ok(())
    }

    /// What a new or a deleted fact costs to plan does not grow with the
    /// rows that are held: a rule's body is planned once for the names bound
    /// where it is joined from, and once in each round of what the fact
    /// derives, and not for each row.
    #[dialog_common::test]
    async fn it_plans_a_body_once_for_all_the_rows_a_change_reaches() -> anyhow::Result<()> {
        let keyed = |rows: Vec<Answer>| {
            let mut keys: Vec<Vec<u8>> = rows.iter().map(|answer| row_key(&answer.row)).collect();
            keys.sort();
            keys
        };
        let mut costs = Vec::new();
        for depth in [3, 12] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let mut chain = Vec::new();
            for _ in 0..=depth {
                chain.push(Entity::new()?);
            }
            let parent = |at: usize| {
                let (child, parent): (Entity, Entity) = (chain[at].clone(), chain[at + 1].clone());
                the!("family/parent").of(child).is(parent)
            };
            let mut links = branch.transaction();
            for at in 0..depth - 1 {
                links = links.assert(parent(at));
            }
            links.commit().publish().perform(&operator).await?;

            let concept = ancestor_concept();
            let mut registry = RuleRegistry::new();
            for rule in ancestor_rules(&concept) {
                registry.register(rule)?;
            }
            let analysis = registry.analysis()?;
            // As a read of the concept asks for it.
            let concept = ConceptQuery {
                terms: query_terms(),
                predicate: concept,
            };
            let concept = concept.canonical().predicate.clone();
            let on = cycle_of(&concept, &analysis);
            let retained = Continuation::default();
            let source = TestEnv::new(&branch, &operator, registry.clone());
            let descent = Descent::default();
            (retained.rows(&concept, &analysis, on, &source, &descent)).await?;
            retained.settle();

            // The chain's last link, which gives each of the chain an
            // ancestor more, comes and goes.
            let last = Arc::new(vec![Fact {
                the: the!("family/parent").into(),
                of: chain[depth - 1].clone(),
                is: Value::Entity(chain[depth].clone()),
            }]);
            let none = Arc::new(Vec::new());
            for (added, deleted) in [(&last, &none), (&none, &last)] {
                let change = branch.transaction();
                let change = match added.is_empty() {
                    false => change.assert(parent(depth - 1)),
                    true => change.retract(parent(depth - 1)),
                };
                change.commit().publish().perform(&operator).await?;
                let source = TestEnv::new(&branch, &operator, registry.clone());
                let descent = Descent::default();
                let changed = retained
                    .clone()
                    .with_changes(added.clone(), deleted.clone())
                    .whole();
                let before = counted::plans();
                let rows = changed
                    .rows(&concept, &analysis, on, &source, &descent)
                    .await?;
                changed.settle();
                costs.push((added.is_empty(), depth, counted::plans() - before));
                let links = depth - usize::from(added.is_empty());
                assert_eq!(rows.len(), links * (links + 1) / 2);
                let anew = evaluate(&concept, &analysis, &source).await?;
                assert_eq!(keyed(rows), keyed(anew), "{depth} links");
            }
        }
        let [added, gone, added_deep, gone_deep] = costs[..] else {
            anyhow::bail!("two changes at two depths: {costs:?}");
        };
        // Nine links more are nine rounds more, each of which plans once.
        assert!(added_deep.2 <= added.2 + 9, "{costs:?}");
        assert_eq!(gone_deep.2, gone.2, "{costs:?}");
        Ok(())
    }

    /// A diamond family tree: d's ancestors are b, c, and a, with
    /// the two derivations of (d, a) deduplicated to one row.
    #[dialog_common::test]
    async fn it_deduplicates_diamond_derivations() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let a = Entity::new()?;
        let b = Entity::new()?;
        let c = Entity::new()?;
        let d = Entity::new()?;
        branch
            .transaction()
            .assert(the!("family/parent").of(d.clone()).is(b.clone()))
            .assert(the!("family/parent").of(d.clone()).is(c.clone()))
            .assert(the!("family/parent").of(b.clone()).is(a.clone()))
            .assert(the!("family/parent").of(c.clone()).is(a.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&concept) {
            registry.register(rule)?;
        }

        let source = TestEnv::new(&branch, &operator, registry);
        let pairs = ancestor_pairs(&source, query_terms()).await?;
        let mut expected = vec![
            (Value::Entity(d.clone()), Value::Entity(b.clone())),
            (Value::Entity(d.clone()), Value::Entity(c.clone())),
            (Value::Entity(b.clone()), Value::Entity(a.clone())),
            (Value::Entity(c.clone()), Value::Entity(a.clone())),
            (Value::Entity(d.clone()), Value::Entity(a.clone())),
        ];
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(
            pairs, expected,
            "one row per distinct pair; the diamond's two paths to (d, a) collapse"
        );
        Ok(())
    }

    /// The rows a concept derives, as `(this, field)` pairs sorted for
    /// comparison, read through a query that leaves both unbound.
    async fn pairs_of(
        source: &TestEnv<'_>,
        concept: &ConceptDescriptor,
        field: &str,
    ) -> anyhow::Result<Vec<(Value, Value)>> {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert(field.to_string(), Term::<Any>::var("what"));
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept.clone(),
        }));
        let plan = Planner::from(vec![premise])
            .plan(&Environment::new())
            .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), source)
            .try_collect()
            .await?;
        let mut pairs = Vec::new();
        for matched in results {
            let who = matched.lookup(&Term::<Any>::var("who"))?.content()?;
            let what = matched.lookup(&Term::<Any>::var("what"))?.content()?;
            pairs.push((who, what));
        }
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        Ok(pairs)
    }

    /// A negation inside a cycle has no stratified reading, so the
    /// analysis quarantines the rule feeding it back. `graph/odd(x) :=
    /// n :- graph/node(x) = n, unless graph/even(x)` and `graph/even(x)
    /// := n :- graph/odd(x) = n`: the rule set aside derives what the
    /// negation reads, `even`, which then holds nothing, so every node
    /// is odd, as it was before the cycle formed.
    #[dialog_common::test]
    async fn it_quarantines_the_rule_feeding_a_negation_back_into_its_cycle() -> anyhow::Result<()>
    {
        use crate::session::Closure;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let a = Entity::new()?;
        let b = Entity::new()?;
        branch
            .transaction()
            .assert(the!("graph/node").of(a.clone()).is("a".to_string()))
            .assert(the!("graph/node").of(b.clone()).is("b".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let relation = |the: &str| -> ConceptDescriptor {
            ConceptDescriptor::try_from(vec![(
                "name",
                AttributeDescriptor::new(
                    the.parse().expect("a selector"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            )])
            .expect("a concept")
        };
        let odd = relation("graph/odd");
        let even = relation("graph/even");

        let mut negated = Parameters::new();
        negated.insert("this".to_string(), Term::<Any>::var("this"));
        let odd_rule = DeductiveRule::new(
            odd.clone(),
            vec![
                reading(
                    the!("graph/node"),
                    Term::<Entity>::var("this"),
                    Term::var("name"),
                    Some(Cardinality::One),
                ),
                Premise::Unless(Negation(Proposition::Concept(ConceptQuery {
                    terms: negated,
                    predicate: even.clone(),
                }))),
            ],
        )?;
        let mut read = Parameters::new();
        read.insert("this".to_string(), Term::<Any>::var("this"));
        read.insert("name".to_string(), Term::<Any>::var("name"));
        let even_rule = DeductiveRule::new(
            even.clone(),
            vec![Premise::Assert(Proposition::Concept(ConceptQuery {
                terms: read,
                predicate: odd.clone(),
            }))],
        )?;

        let mut registry = RuleRegistry::new();
        registry.register(odd_rule)?;
        registry.register(even_rule.clone())?;
        let analysis = registry.analysis()?;
        assert_eq!(analysis.check(&odd)?, Closure::Acyclic);
        assert_eq!(
            analysis
                .quarantined()
                .iter()
                .map(|set_aside| set_aside.rule.clone())
                .collect::<Vec<_>>(),
            vec![even_rule.this()],
            "the rule deriving what the negation reads is set aside"
        );

        let source = TestEnv::new(&branch, &operator, registry);
        let mut expected = vec![
            (Value::Entity(a.clone()), Value::String("a".into())),
            (Value::Entity(b.clone()), Value::String("b".into())),
        ];
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(
            pairs_of(&source, &odd, "name").await?,
            expected,
            "nothing is even, so every node is odd"
        );
        assert!(pairs_of(&source, &even, "name").await?.is_empty());
        Ok(())
    }

    /// "Every installed rule is written in the formal notation." A rule
    /// whose body reads an attribute directly is spelled in it too, so it
    /// has a content address, and the registry installs it.
    #[dialog_common::test]
    fn it_installs_a_rule_reading_an_attribute_directly() -> anyhow::Result<()> {
        let label = ConceptDescriptor::try_from(vec![(
            "label",
            AttributeDescriptor::new(
                the!("tree/label"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        )])?;
        let rule = DeductiveRule::new(
            label.clone(),
            vec![
                AttributeQuery::new(
                    Term::from(the!("tree/tag")),
                    Term::<Entity>::var("this"),
                    Term::var("label"),
                    Term::blank(),
                    Some(Cardinality::One),
                )
                .into(),
            ],
        )?;
        assert!(
            rule.compiled_identity().is_some(),
            "a direct attribute read has a content address"
        );
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        assert_eq!(
            registry.acquire(&label)?.installed().len(),
            1,
            "the rule is installed"
        );
        Ok(())
    }

    /// A concept's own rule is spelled canonically only when something
    /// asks for its identity or its body. A read of the concept asks for
    /// neither, so it leaves the spelling untaken.
    #[dialog_common::test]
    async fn it_reads_a_concept_without_spelling_its_own_rule() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let node = Entity::new()?;
        branch
            .transaction()
            .assert(the!("tree/label").of(node.clone()).is("root".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let label = ConceptDescriptor::try_from(vec![(
            "label",
            AttributeDescriptor::new(
                the!("tree/label"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        )])?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        assert_eq!(
            pairs_of(&source, &label, "label").await?,
            vec![(Value::Entity(node), Value::String("root".into()))],
            "the read answers from the concept's own rule"
        );
        let implicit = label.implicit_rule();
        assert!(
            implicit.analysis().canonical.is_none(),
            "the concept's own rule compiled without its spelling"
        );
        assert!(!implicit.spelled(), "and the read did not take it");
        implicit.this();
        assert!(implicit.spelled(), "asking for its identity does");
        Ok(())
    }

    /// A ranked read of a recursive relation elects at the component's
    /// exit, over the completed closure: the ancestor domain ranks the
    /// root first, so every descendant's top ancestor is the root,
    /// which only the transitive closure reaches for `d`.
    #[dialog_common::test]
    async fn it_elects_over_the_completed_fixpoint() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // The diamond: d -> {b, c} -> a, so d's transitive closure
        // is {b, c, a} while b and c each have only a.
        let a = Entity::new()?;
        let b = Entity::new()?;
        let c = Entity::new()?;
        let d = Entity::new()?;
        branch
            .transaction()
            .assert(the!("family/parent").of(d.clone()).is(b.clone()))
            .assert(the!("family/parent").of(d.clone()).is(c.clone()))
            .assert(the!("family/parent").of(b.clone()).is(a.clone()))
            .assert(the!("family/parent").of(c.clone()).is(a.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let ancestor = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&ancestor) {
            registry.register(rule)?;
        }
        assert!(registry.is_recursive(&ancestor.this())?);

        // The closure's relation read as a ranked choice: the root
        // outranks everyone, then its children.
        let ranked: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "top": {
                "the": "family/ancestor",
                "as": [a.to_string(), b.to_string(), c.to_string(), d.to_string()],
                "pick": "top"
            }
        }}))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("top".to_string(), Term::<Any>::var("top"));
        let source = TestEnv::new(&branch, &operator, registry);
        let plan = Planner::from(vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: ranked,
        }))])
        .plan(&Environment::new())
        .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        let mut tops = Vec::new();
        for matched in &results {
            tops.push((
                matched.lookup(&Term::<Any>::var("who"))?.content()?,
                matched.lookup(&Term::<Any>::var("top"))?.content()?,
            ));
        }
        tops.sort_by_key(|pair| format!("{pair:?}"));
        let mut expected = vec![
            (Value::Entity(d.clone()), Value::Entity(a.clone())),
            (Value::Entity(b.clone()), Value::Entity(a.clone())),
            (Value::Entity(c.clone()), Value::Entity(a.clone())),
        ];
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(
            tops, expected,
            "each top ancestor is elected over the completed closure"
        );
        Ok(())
    }

    /// A caller binding `this` joins against the fixpoint rows: only
    /// the bound entity's ancestors come back.
    #[dialog_common::test]
    async fn it_joins_caller_bindings_against_the_fixpoint() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let carol = Entity::new()?;
        branch
            .transaction()
            .assert(the!("family/parent").of(carol.clone()).is(bob.clone()))
            .assert(the!("family/parent").of(bob.clone()).is(alice.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&concept) {
            registry.register(rule)?;
        }

        let mut terms = Parameters::new();
        terms.insert(
            "this".to_string(),
            Term::Constant(Value::Entity(bob.clone())),
        );
        terms.insert("ancestor".to_string(), Term::<Any>::var("relative"));
        let source = TestEnv::new(&branch, &operator, registry);
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }));
        let plan = Planner::from(vec![premise])
            .plan(&Environment::new())
            .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(results.len(), 1, "bob has exactly one ancestor");
        assert_eq!(
            results[0]
                .lookup(&Term::<Any>::var("relative"))?
                .content()?,
            Value::Entity(alice),
            "the caller's binding filtered the fixpoint rows"
        );
        Ok(())
    }

    /// Ported from `query/test/loop.spec.js` "test ancestor": a
    /// six-person linear chain (Eve is the root ancestor) derives
    /// all fifteen ancestor pairs.
    #[dialog_common::test]
    async fn it_derives_all_pairs_over_a_deep_chain() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // alice -> bob -> mallory -> jack -> adam -> eve
        let chain: Vec<Entity> = (0..6).map(|_| Entity::new()).collect::<Result<_, _>>()?;
        let mut transaction = branch.transaction();
        for pair in chain.windows(2) {
            transaction = transaction.assert(
                the!("family/parent")
                    .of(pair[0].clone())
                    .is(pair[1].clone()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&concept) {
            registry.register(rule)?;
        }

        let source = TestEnv::new(&branch, &operator, registry);
        let pairs = ancestor_pairs(&source, query_terms()).await?;

        // Every strictly-later chain member is an ancestor of every
        // earlier one: 5 + 4 + 3 + 2 + 1 = 15 pairs.
        let mut expected = Vec::new();
        for (child_index, child) in chain.iter().enumerate() {
            for ancestor in chain.iter().skip(child_index + 1) {
                expected.push((
                    Value::Entity(child.clone()),
                    Value::Entity(ancestor.clone()),
                ));
            }
        }
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(pairs.len(), 15, "fifteen distinct pairs, no duplicates");
        assert_eq!(pairs, expected);
        Ok(())
    }

    /// Ported from `query/test/loop.spec.js` "complex ancestor
    /// test": a family tree with multiple paths to the same nodes
    /// derives exactly 29 unique ancestor relationships (10 direct,
    /// 19 transitive), with every multi-path derivation collapsed
    /// to one row.
    #[dialog_common::test]
    async fn it_derives_the_multi_path_family_tree() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let charlie = Entity::new()?;
        let david = Entity::new()?;
        let mallory = Entity::new()?;
        let jack = Entity::new()?;
        let adam = Entity::new()?;
        let eve = Entity::new()?;
        let dave = Entity::new()?;

        // Three branches from alice converging on jack, then a
        // common tail jack -> adam -> eve. Both bob and david have
        // mallory as parent; both mallory and dave have jack.
        let edges = [
            (&alice, &bob),
            (&bob, &mallory),
            (&mallory, &jack),
            (&alice, &charlie),
            (&charlie, &dave),
            (&dave, &jack),
            (&alice, &david),
            (&david, &mallory),
            (&jack, &adam),
            (&adam, &eve),
        ];
        let mut transaction = branch.transaction();
        for (child, parent) in edges {
            transaction = transaction.assert(
                the!("family/parent")
                    .of((*child).clone())
                    .is((*parent).clone()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;

        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        for rule in ancestor_rules(&concept) {
            registry.register(rule)?;
        }

        let source = TestEnv::new(&branch, &operator, registry);
        let pairs = ancestor_pairs(&source, query_terms()).await?;

        assert_eq!(
            pairs.len(),
            29,
            "10 direct + 19 transitive unique relationships, multi-path \
             derivations deduplicated"
        );
        let expect = |child: &Entity, ancestor: &Entity| {
            let pair = (
                Value::Entity(child.clone()),
                Value::Entity(ancestor.clone()),
            );
            assert!(pairs.contains(&pair), "missing pair {pair:?}");
        };
        // The multi-path derivations called out in the original test.
        expect(&alice, &mallory); // via bob or via david
        expect(&alice, &jack); // via bob/mallory, david/mallory, or charlie/dave
        expect(&alice, &adam); // via any path to jack
        expect(&alice, &eve); // via any path to adam
        expect(&bob, &eve); // via mallory/jack/adam
        expect(&charlie, &eve); // via dave/jack/adam
        Ok(())
    }

    /// Ported from `query/test/loop.spec.js` "test recursion": a
    /// non-recursive concept consumes a recursive one. `List` is the
    /// transitive closure of `list/next`; `Connection` joins each
    /// derived link with the target's `meta/name`. The outer concept
    /// evaluates top-down and enters the fixpoint at the `List`
    /// boundary.
    #[dialog_common::test]
    async fn it_consumes_a_recursive_concept_from_a_plain_rule() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let n0 = Entity::new()?;
        let n1 = Entity::new()?;
        let n2 = Entity::new()?;
        let n3 = Entity::new()?;
        branch
            .transaction()
            .assert(the!("list/next").of(n0.clone()).is(n1.clone()))
            .assert(the!("list/next").of(n1.clone()).is(n2.clone()))
            .assert(the!("list/next").of(n2.clone()).is(n3.clone()))
            .assert(the!("meta/name").of(n1.clone()).is("a".to_string()))
            .assert(the!("meta/name").of(n2.clone()).is("b".to_string()))
            .assert(the!("meta/name").of(n3.clone()).is("c".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // List { this, next }: transitive closure of list/next.
        let list = ConceptDescriptor::try_from(vec![(
            "next",
            AttributeDescriptor::new(the!("list/link"), "", Cardinality::Many, Some(Type::Entity)),
        )])?;
        let direct = DeductiveRule::new(
            list.clone(),
            vec![reading(
                the!("list/next"),
                Term::<Entity>::var("this"),
                Term::var("next"),
                Some(Cardinality::Many),
            )],
        )?;
        let mut step_terms = Parameters::new();
        step_terms.insert("this".to_string(), Term::<Any>::var("hop"));
        step_terms.insert("next".to_string(), Term::<Any>::var("next"));
        let transitive = DeductiveRule::new(
            list.clone(),
            vec![
                reading(
                    the!("list/next"),
                    Term::<Entity>::var("this"),
                    Term::var("hop"),
                    Some(Cardinality::Many),
                ),
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms: step_terms,
                    predicate: list.clone(),
                })),
            ],
        )?;

        // Connection { this, name }: the name of every reachable node.
        // Not itself recursive. A single attribute, since a rule
        // derives one relation per head attribute and a concept
        // joining `to` with `name` would pair every reachable node
        // with every reachable name.
        let connection = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(the!("conn/name"), "", Cardinality::Many, Some(Type::String)),
        )])?;
        let mut link_terms = Parameters::new();
        link_terms.insert("this".to_string(), Term::<Any>::var("this"));
        link_terms.insert("next".to_string(), Term::<Any>::var("to"));
        let connection_rule = DeductiveRule::new(
            connection.clone(),
            vec![
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms: link_terms,
                    predicate: list.clone(),
                })),
                reading(
                    the!("meta/name"),
                    Term::<Entity>::var("to"),
                    Term::var("name"),
                    Some(Cardinality::One),
                ),
            ],
        )?;

        let mut registry = RuleRegistry::new();
        registry.register(direct)?;
        registry.register(transitive)?;
        registry.register(connection_rule)?;
        assert!(registry.is_recursive(&list.this())?);
        assert!(
            !registry.is_recursive(&connection.this())?,
            "the consuming concept is outside the cycle"
        );

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("from"));
        terms.insert("name".to_string(), Term::<Any>::var("name"));
        let source = TestEnv::new(&branch, &operator, registry);
        let plan = Planner::from(vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: connection,
        }))])
        .plan(&Environment::new())
        .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        let mut connections = Vec::new();
        for matched in results {
            connections.push((
                matched.lookup(&Term::<Any>::var("from"))?.content()?,
                matched.lookup(&Term::<Any>::var("name"))?.content()?,
            ));
        }
        connections.sort_by_key(|row| format!("{row:?}"));
        let mut expected = vec![
            (Value::Entity(n0.clone()), Value::String("a".into())),
            (Value::Entity(n0.clone()), Value::String("b".into())),
            (Value::Entity(n0.clone()), Value::String("c".into())),
            (Value::Entity(n1.clone()), Value::String("b".into())),
            (Value::Entity(n1.clone()), Value::String("c".into())),
            (Value::Entity(n2.clone()), Value::String("c".into())),
        ];
        expected.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(connections, expected, "every reachable node, named");
        Ok(())
    }

    /// Ported from `query/test/loop.spec.js` "test not really
    /// recursive": a concept with a base rule plus a rule that
    /// re-derives the concept from itself. The recursive rule adds
    /// nothing new, so the fixpoint converges to exactly the base
    /// rows.
    #[dialog_common::test]
    async fn it_converges_when_the_recursive_rule_adds_nothing() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let x = Entity::new()?;
        let y = Entity::new()?;
        let z = Entity::new()?;
        branch
            .transaction()
            .assert(the!("meta/name").of(x.clone()).is("a".to_string()))
            .assert(the!("meta/name").of(y.clone()).is("b".to_string()))
            .assert(the!("meta/name").of(z.clone()).is("c".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let person = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(the!("query/name"), "", Cardinality::One, Some(Type::String)),
        )])?;
        let base = DeductiveRule::new(
            person.clone(),
            vec![reading(
                the!("meta/name"),
                Term::<Entity>::var("this"),
                Term::var("name"),
                Some(Cardinality::One),
            )],
        )?;
        let mut self_terms = Parameters::new();
        self_terms.insert("this".to_string(), Term::<Any>::var("this"));
        self_terms.insert("name".to_string(), Term::<Any>::var("name"));
        let recur = DeductiveRule::new(
            person.clone(),
            vec![Premise::Assert(Proposition::Concept(ConceptQuery {
                terms: self_terms,
                predicate: person.clone(),
            }))],
        )?;

        let mut registry = RuleRegistry::new();
        registry.register(base)?;
        registry.register(recur)?;

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("name".to_string(), Term::<Any>::var("name"));
        let source = TestEnv::new(&branch, &operator, registry);
        let plan = Planner::from(vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: person,
        }))])
        .plan(&Environment::new())
        .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        let mut names = Vec::new();
        for matched in &results {
            names.push(matched.lookup(&Term::<Any>::var("name"))?.content()?);
        }
        names.sort_by_key(|name| format!("{name:?}"));
        assert_eq!(
            names,
            vec![
                Value::String("a".into()),
                Value::String("b".into()),
                Value::String("c".into()),
            ],
            "exactly the base rows, once each"
        );
        Ok(())
    }

    /// Ported from `query/test/loop.spec.js` "test tautology", with
    /// least-fixpoint semantics: a single rule that conjoins the
    /// base scan with the concept itself has no non-recursive rule
    /// to seed the table, so nothing is ever derivable and the
    /// fixpoint converges to the empty set. (The legacy JS engine
    /// returned the base rows here; classical Datalog says empty,
    /// and that is what this engine implements.) The implicit rule
    /// scans the conclusion attribute's own facts, of which there
    /// are none.
    #[dialog_common::test]
    async fn it_derives_nothing_for_a_tautology() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let x = Entity::new()?;
        branch
            .transaction()
            .assert(the!("meta/name").of(x.clone()).is("a".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let tautology = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("tautology/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])?;
        let mut self_terms = Parameters::new();
        self_terms.insert("this".to_string(), Term::<Any>::var("this"));
        self_terms.insert("name".to_string(), Term::<Any>::var("name"));
        let rule = DeductiveRule::new(
            tautology.clone(),
            vec![
                reading(
                    the!("meta/name"),
                    Term::<Entity>::var("this"),
                    Term::var("name"),
                    Some(Cardinality::One),
                ),
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms: self_terms,
                    predicate: tautology.clone(),
                })),
            ],
        )?;

        let mut registry = RuleRegistry::new();
        registry.register(rule)?;

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("name".to_string(), Term::<Any>::var("name"));
        let source = TestEnv::new(&branch, &operator, registry);
        let plan = Planner::from(vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: tautology,
        }))])
        .plan(&Environment::new())
        .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert!(
            results.is_empty(),
            "no base case, no derivations; and the query terminates"
        );
        Ok(())
    }

    /// The nl-datalog demo program (alexwarth.github.io/projects/
    /// nl-datalog): Simpsons facts with derived `parent` and
    /// `grandfather` rules, extended with the recursive `ancestor`.
    /// "Homer is Bart's father. Homer is Lisa's father. Abe is
    /// Homer's father." Abe is the grandfather of Bart and Lisa,
    /// and the ancestor closure has exactly five pairs.
    #[dialog_common::test]
    async fn it_derives_the_simpsons_program() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let homer = Entity::new()?;
        let bart = Entity::new()?;
        let lisa = Entity::new()?;
        let abe = Entity::new()?;
        branch
            .transaction()
            .assert(the!("family/father").of(bart.clone()).is(homer.clone()))
            .assert(the!("family/father").of(lisa.clone()).is(homer.clone()))
            .assert(the!("family/father").of(homer.clone()).is(abe.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // parent(this, parent) :- father(this, parent).
        let parent = ConceptDescriptor::try_from(vec![(
            "parent",
            AttributeDescriptor::new(
                the!("family/derived-parent"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])?;
        let parent_rule = DeductiveRule::new(
            parent.clone(),
            vec![reading(
                the!("family/father"),
                Term::<Entity>::var("this"),
                Term::var("parent"),
                Some(Cardinality::One),
            )],
        )?;

        // grandfather(this, g) :- father(z, g), parent(this, z).
        let grandfather = ConceptDescriptor::try_from(vec![(
            "grandfather",
            AttributeDescriptor::new(
                the!("family/grandfather"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])?;
        let mut parent_terms = Parameters::new();
        parent_terms.insert("this".to_string(), Term::<Any>::var("this"));
        parent_terms.insert("parent".to_string(), Term::<Any>::var("z"));
        let grandfather_rule = DeductiveRule::new(
            grandfather.clone(),
            vec![
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms: parent_terms,
                    predicate: parent.clone(),
                })),
                reading(
                    the!("family/father"),
                    Term::<Entity>::var("z"),
                    Term::var("grandfather"),
                    Some(Cardinality::One),
                ),
            ],
        )?;

        // ancestor: the recursive extension over the same facts.
        let ancestor = ConceptDescriptor::try_from(vec![(
            "ancestor",
            AttributeDescriptor::new(
                the!("family/forebear"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])?;
        let ancestor_base = DeductiveRule::new(
            ancestor.clone(),
            vec![reading(
                the!("family/father"),
                Term::<Entity>::var("this"),
                Term::var("ancestor"),
                Some(Cardinality::One),
            )],
        )?;
        let mut step_terms = Parameters::new();
        step_terms.insert("this".to_string(), Term::<Any>::var("f"));
        step_terms.insert("ancestor".to_string(), Term::<Any>::var("ancestor"));
        let ancestor_step = DeductiveRule::new(
            ancestor.clone(),
            vec![
                reading(
                    the!("family/father"),
                    Term::<Entity>::var("this"),
                    Term::var("f"),
                    Some(Cardinality::One),
                ),
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms: step_terms,
                    predicate: ancestor.clone(),
                })),
            ],
        )?;

        let mut registry = RuleRegistry::new();
        registry.register(parent_rule)?;
        registry.register(grandfather_rule)?;
        registry.register(ancestor_base)?;
        registry.register(ancestor_step)?;

        let source = TestEnv::new(&branch, &operator, registry);

        // Who is whose grandfather?
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("grandchild"));
        terms.insert("grandfather".to_string(), Term::<Any>::var("grandfather"));
        let plan = Planner::from(vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: grandfather,
        }))])
        .plan(&Environment::new())
        .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        let mut grandchildren = Vec::new();
        for matched in &results {
            let grandchild = matched.lookup(&Term::<Any>::var("grandchild"))?.content()?;
            assert_eq!(
                matched
                    .lookup(&Term::<Any>::var("grandfather"))?
                    .content()?,
                Value::Entity(abe.clone()),
                "Abe is the only grandfather"
            );
            grandchildren.push(grandchild);
        }
        grandchildren.sort_by_key(|value| format!("{value:?}"));
        let mut expected = vec![Value::Entity(bart.clone()), Value::Entity(lisa.clone())];
        expected.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(grandchildren, expected, "Abe has two grandchildren");

        // The full ancestor closure: five pairs.
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("ancestor".to_string(), Term::<Any>::var("relative"));
        let plan = Planner::from(vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: ancestor,
        }))])
        .plan(&Environment::new())
        .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        let mut pairs = Vec::new();
        for matched in &results {
            pairs.push((
                matched.lookup(&Term::<Any>::var("who"))?.content()?,
                matched.lookup(&Term::<Any>::var("relative"))?.content()?,
            ));
        }
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        let mut expected = vec![
            (Value::Entity(bart.clone()), Value::Entity(homer.clone())),
            (Value::Entity(lisa.clone()), Value::Entity(homer.clone())),
            (Value::Entity(homer.clone()), Value::Entity(abe.clone())),
            (Value::Entity(bart.clone()), Value::Entity(abe.clone())),
            (Value::Entity(lisa.clone()), Value::Entity(abe.clone())),
        ];
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(pairs, expected);
        Ok(())
    }
}

/// Recursion whose base facts come from another *derived* concept
/// rather than raw attributes: the seed round and the sideways joins
/// of the delta rounds both evaluate the edge concept through its own
/// rule.
#[cfg(test)]
mod derived_edge_tests {
    use crate::premise::reading;
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::TryStreamExt;

    /// A derived edge concept: concluded by a rule over the raw
    /// `family/parent` attribute rather than stored directly.
    fn edge_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "parent",
            AttributeDescriptor::new(
                the!("family.derived/parent"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])
        .unwrap()
    }

    fn edge_rule(concept: &ConceptDescriptor) -> DeductiveRule {
        DeductiveRule::new(
            concept.clone(),
            vec![reading(
                the!("family/parent"),
                Term::<Entity>::var("this"),
                Term::var("parent"),
                Some(Cardinality::Many),
            )],
        )
        .expect("edge rule compiles")
    }

    fn ancestor_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "ancestor",
            AttributeDescriptor::new(
                the!("family.derived/ancestor"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])
        .unwrap()
    }

    fn edge_premise(edge: &ConceptDescriptor, this: &str, parent: &str) -> Premise {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var(this));
        terms.insert("parent".to_string(), Term::<Any>::var(parent));
        Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: edge.clone(),
        }))
    }

    fn ancestor_rules(concept: &ConceptDescriptor, edge: &ConceptDescriptor) -> Vec<DeductiveRule> {
        let base = DeductiveRule::new(
            concept.clone(),
            vec![edge_premise(edge, "this", "ancestor")],
        )
        .expect("base rule compiles");

        let mut step_terms = Parameters::new();
        step_terms.insert("this".to_string(), Term::<Any>::var("p"));
        step_terms.insert("ancestor".to_string(), Term::<Any>::var("ancestor"));
        let step = DeductiveRule::new(
            concept.clone(),
            vec![
                edge_premise(edge, "this", "p"),
                Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms: step_terms,
                    predicate: concept.clone(),
                })),
            ],
        )
        .expect("step rule compiles");
        vec![base, step]
    }

    /// The rules of a recursion begin with the read they were planned with,
    /// and nothing is compared to begin with another. The same join outside of
    /// one is compared.
    #[dialog_common::test]
    async fn it_compares_no_reads_to_begin_a_recursions_rule() -> anyhow::Result<()> {
        use crate::query::Application as _;
        use crate::rule::DeductiveRuleDescriptor;
        use serde_json::json;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        let link = |at: usize| format!("id:{at}").parse::<Entity>();
        for at in 0..4 {
            transaction = transaction
                .assert(the!("link/to").of(link(at)?).is(link(at + 1)?))
                .assert(the!("link/kind").of(link(at)?).is("open".to_string()))
                .assert(the!("link/state").of(link(at)?).is("kept".to_string()));
        }
        transaction.commit().publish().perform(&operator).await?;

        let variable = |name: &str| json!({ "?": { "name": name } });
        let read = |the: &str, of: &str, is: serde_json::Value| {
            json!({
                "assert": { "with": { "is": { "the": the, "pick": "all" } } },
                "where": { "this": variable(of), "is": is }
            })
        };
        let body = |of: &str| {
            vec![
                read("link/to", of, variable("to")),
                read("link/kind", of, json!("open")),
                read("link/state", of, json!("kept")),
            ]
        };
        let rule = |the: &str, when: Vec<serde_json::Value>| {
            let rule = json!({
                "deduce": { "with": { "to": { "the": the, "pick": "all" } } },
                "when": when
            });
            anyhow::Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
        };
        let mut onward = body("on");
        onward.push(read("link/reaches", "this", variable("on")));
        for (the, rules, found) in [
            ("link/open", vec![rule("link/open", body("this"))?], 4),
            (
                "link/reaches",
                vec![
                    rule("link/reaches", body("this"))?,
                    rule("link/reaches", onward)?,
                ],
                10,
            ),
        ] {
            let recursive = rules.len() > 1;
            let mut registry = RuleRegistry::new();
            for rule in rules {
                registry.register(rule)?;
            }
            let predicate: ConceptDescriptor = serde_json::from_value(json!({
                "with": { "to": { "the": the, "pick": "all" } }
            }))?;
            assert_eq!(
                registry.is_recursive(&predicate.this())?,
                recursive,
                "{the}"
            );
            let mut terms = Parameters::new();
            for name in ["this", "to"] {
                terms.insert(name.to_string(), Term::<Any>::var(name));
            }
            let env = TestEnv::new(&branch, &operator, registry);
            let rows: Vec<Match> = ConceptQuery { terms, predicate }
                .evaluate(Match::new().seed(), &env)
                .try_collect()
                .await?;
            assert_eq!(rows.len(), found, "{the}");
            let compared = env.compared();
            assert_eq!(compared == 0, recursive, "{the} compared {compared} times");
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_derives_transitive_closure_over_a_derived_edge_concept() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let carol = Entity::new()?;
        branch
            .transaction()
            .assert(the!("family/parent").of(carol.clone()).is(bob.clone()))
            .assert(the!("family/parent").of(bob.clone()).is(alice.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let edge = edge_concept();
        let concept = ancestor_concept();
        let mut registry = RuleRegistry::new();
        registry.register(edge_rule(&edge))?;
        for rule in ancestor_rules(&concept, &edge) {
            registry.register(rule)?;
        }
        assert!(registry.is_recursive(&concept.this())?);

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("ancestor".to_string(), Term::<Any>::var("relative"));
        let source = TestEnv::new(&branch, &operator, registry);
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }));
        let plan = Planner::from(vec![premise])
            .plan(&Environment::new())
            .expect("plans");
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        let mut pairs = Vec::new();
        for matched in results {
            let who = matched.lookup(&Term::<Any>::var("who"))?.content()?;
            let relative = matched.lookup(&Term::<Any>::var("relative"))?.content()?;
            pairs.push((who, relative));
        }
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        let mut expected = vec![
            (Value::Entity(carol.clone()), Value::Entity(bob.clone())),
            (Value::Entity(bob.clone()), Value::Entity(alice.clone())),
            (Value::Entity(carol.clone()), Value::Entity(alice.clone())),
        ];
        expected.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(pairs, expected, "closure includes the transitive pair");
        Ok(())
    }
}
