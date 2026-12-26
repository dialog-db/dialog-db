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

use super::affected::{MovedRead, moved_reads};
use super::growth::{Body, Derivations, ROUNDS_UNFOLLOWED, RowKey, growing};
use super::nesting::Descent;
use super::{ConceptQuery, Election};
use crate::attribute::{Relation, The};
use crate::concept::descriptor::ConceptDescriptor;
use crate::corpus::Fact;
use crate::error::EvaluationError;
use crate::matching::{self, Asked};
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::planner::fit::{self, Check, Given};
use crate::planner::{Conjunction, Planner};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::deductive::DeductiveRule;
use crate::rule::types::TypeEnv;
use crate::selection::{Binding, Layers, Match, Standing};
use crate::session::ProgramAnalysis;
use crate::source::SelectRules;
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::types::{Any, Typed};
use crate::{Entity, Environment, Value};
use core::fmt;
use core::{iter, mem};
use dialog_capability::Provider;
use futures_util::TryStreamExt;
use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};

/// One derived conclusion: operand name to value. Operands resolved
/// to `Absent` (optional fields) are omitted.
///
/// A number is held as it was stored or concluded: each read of the row
/// reads it through its own type, inside the component
/// ([`reading_declared`]) and at the exit ([`read_out`]), so a number
/// written out is met by what was stored and not by what some type reads.
pub type Row = BTreeMap<String, Value>;

/// A derived row and the standing it holds: the newest fact any of its
/// derivations consumed, as a row a rule derives outside a cycle stands
/// as the facts it was bound from. `None` for a row no derivation bound
/// from a fact, as for a value a formula computed.
#[derive(Debug, Clone)]
pub struct Answer {
    /// The derived conclusion.
    pub row: Row,
    /// The newest standing among the row's derivations.
    pub standing: Option<Standing>,
    /// The newest standing of each operand's own fact among the row's
    /// derivations, in the order of `row`, for a row of a concept of several
    /// fields: a field stands as its own fact does, not as a newer one
    /// beside it, so what it is passed on to elects it by that. Empty for a
    /// row of an attribute concept, which `standing` speaks for.
    pub fields: Vec<Option<Standing>>,
    /// The layers but the primary the row was read from, by the
    /// derivations that lie where it does ([`InMemoryAnswerTable`]).
    pub layers: Layers,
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
}

impl Answer {
    /// A row standing as `standing`, displacing nothing.
    pub fn new(row: Row, standing: Option<Standing>) -> Self {
        Answer {
            row,
            standing,
            fields: Vec::new(),
            layers: Layers::default(),
            displaced: BTreeSet::new(),
            held: None,
            repeats: false,
        }
    }

    /// Whether this derivation of a row is the one it stands by over
    /// `held`: the newer, then by the layers they were read from
    /// ([`Layers::preference`]).
    fn supersedes(&self, held: &Answer) -> bool {
        self.standing
            .cmp(&held.standing)
            .then_with(|| self.layers.preference(&held.layers))
            .is_gt()
    }

    /// Whether `other` lies where this does: in the same one layer, in the
    /// primary alone, or, each read from several, in no one layer.
    fn lies_with(&self, other: &Answer) -> bool {
        self.layers.lie_with(&other.layers)
    }

    /// Whether a row derived from this one could differ for `derived`,
    /// another derivation of it that [`lies_with`](Self::lies_with) this:
    /// one newer, itself or in a field, or read from a layer this was not.
    fn gains(&self, derived: &Answer) -> bool {
        derived.standing > self.standing
            || !self.layers.cover(&derived.layers)
            || derived
                .fields
                .iter()
                .zip(&self.fields)
                .any(|(derived, held)| derived > held)
    }

    /// Stand each field as the newer of its fact and that of `others`, the
    /// fields of another derivation of this row.
    fn raise_fields(&mut self, others: &[Option<Standing>]) {
        for (held, other) in self.fields.iter_mut().zip(others) {
            if other > held {
                held.clone_from(other);
            }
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

    /// Add `derived`, another derivation of this row that
    /// [`lies_with`](Self::lies_with) this one: the row stands as the newer,
    /// and was read from the layers of, and displaces what is displaced by,
    /// either.
    fn take(&mut self, derived: Answer) {
        self.layers.adopt(&derived.layers);
        self.raise_fields(&derived.fields);
        if derived.standing > self.standing {
            self.standing = derived.standing;
        }
        self.displaced.extend(derived.displaced);
    }
}

/// Storage for the answers accumulated during a fixpoint run. The
/// trait is the swap point for bounded-memory (disk-backed)
/// implementations; the evaluator only ever appends, advances, and
/// scans.
pub trait AnswerTable {
    /// Stage a freshly derived row. Returns `true` when the row is new,
    /// or known but now stands newer than any earlier derivation of it
    /// lying where this one does, or lies where none did (which must
    /// reach the rows derived from it, so the row re-enters the delta);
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
/// A row is held once for each place a derivation of it lies: the primary
/// alone, one layer, or no one layer, for all read from several. Each is
/// joined with, so what a row derived from it could be is never lost to
/// the derivation the row itself stands by, and what a table holds does
/// not depend on the order its rows were derived in: one maintained from
/// changes holds the rows of the one built from the facts as they are. The
/// places are at most the layers read and two, however many derivations
/// there are.
///
/// Keeping the newest derivation of each place loses nothing. A derived row
/// stands as the newest of the facts bound to its value, or of all it cites
/// ([`standing_of`]), a maximum either way, so a newer premise never gives
/// an older row; and its place follows from its premises' places alone,
/// save that two unlike layers give no one layer, which stays so whatever
/// joins it. This needs a variable several premises bind to stand as the
/// newest of them whichever is joined last (`Match::cite_variable_standing`).
///
/// A kept table can hold a place that one built anew does not, in one case
/// no change names: a fact asserted again in a second layer is read as its
/// newest copy only, and the place of the older copy stays. It gives no row
/// another standing, since a row stands as the newest over its places and
/// the copy read is the newest, so an election of the rows is not moved by
/// it. A read of the recursion answers rows and not where they lie, and a
/// definition that reads the recursion builds its own table.
#[derive(Debug, Default)]
pub struct InMemoryAnswerTable {
    total: Rows,
    delta: Rows,
    staged: Rows,
}

/// The rows of each concept, by [`row_key`], each once for each place it
/// lies. A component is a few concepts, so finding one by order costs a
/// comparison or two where a hash reads its whole name.
type Rows = BTreeMap<Entity, BTreeMap<Vec<u8>, Places>>;

/// A row, once for each place it lies: nearly always one, held in place.
#[derive(Debug, Clone)]
struct Places {
    first: Answer,
    others: Vec<Answer>,
}

impl Places {
    fn of(first: Answer) -> Self {
        Places {
            first,
            others: Vec::new(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &Answer> {
        iter::once(&self.first).chain(&self.others)
    }

    /// The derivation held that lies where `answer` does.
    fn beside(&mut self, answer: &Answer) -> Option<&mut Answer> {
        iter::once(&mut self.first)
            .chain(&mut self.others)
            .find(|held| held.lies_with(answer))
    }
}

/// Every answer `rows` hold, once for each place.
fn answers(rows: Option<&BTreeMap<Vec<u8>, Places>>) -> Vec<&Answer> {
    let mut answers = Vec::with_capacity(rows.map_or(0, BTreeMap::len));
    for places in rows.into_iter().flat_map(BTreeMap::values) {
        answers.push(&places.first);
        answers.extend(&places.others);
    }
    answers
}

/// The derivation a row held in `places` stands by
/// ([`Answer::supersedes`]), displacing what any of them does, each field
/// as new as in any of them.
fn stands_by(places: &Places) -> Answer {
    let mut chosen = &places.first;
    let mut rest = Vec::new();
    for place in &places.others {
        let other = match place.supersedes(chosen) {
            true => mem::replace(&mut chosen, place),
            false => place,
        };
        rest.push(other);
    }
    let mut answer = chosen.clone();
    for other in rest {
        answer.displaced.extend(other.displaced.iter().cloned());
        answer.raise_fields(&other.fields);
    }
    answer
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
    /// Every row derived for the concept so far, once for each place it
    /// lies: what a rule reading the concept joins with.
    fn total_rows(&self, concept: &Entity) -> Vec<&Answer> {
        answers(self.total.get(concept))
    }

    /// [`total_rows`](Self::total_rows) of the previous round.
    fn delta_rows(&self, concept: &Entity) -> Vec<&Answer> {
        answers(self.delta.get(concept))
    }

    /// Whether the total holds the row of `key` ([`row_key`]).
    fn holds(&self, concept: &Entity, key: &[u8]) -> bool {
        self.total
            .get(concept)
            .is_some_and(|rows| rows.contains_key(key))
    }

    /// Remove a row from the total (DRed's over-delete step), wherever it
    /// lies. Between evaluations the delta and staging areas are drained,
    /// so the total is the only place a retained row lives.
    fn remove(&mut self, concept: &Entity, row: &Row) {
        if let Some(rows) = self.total.get_mut(concept) {
            rows.remove(&row_key(row));
        }
    }
}

impl AnswerTable for InMemoryAnswerTable {
    fn insert(&mut self, concept: &Entity, mut answer: Answer) -> bool {
        let key = row_key(&answer.row);
        let known = self
            .total
            .get_mut(concept)
            .and_then(|rows| rows.get_mut(&key))
            .and_then(|places| places.beside(&answer));
        if let Some(known) = known {
            if !known.gains(&answer) {
                known.displaced.extend(answer.displaced);
                return false;
            }
            let mut raised = known.clone();
            raised.take(answer);
            answer = raised;
        }
        match self.staged.entry(concept.clone()).or_default().entry(key) {
            Entry::Vacant(row) => {
                row.insert(Places::of(answer));
            }
            Entry::Occupied(mut row) => match row.get_mut().beside(&answer) {
                Some(staged) => {
                    staged.take(answer);
                    return false;
                }
                None => row.get_mut().others.push(answer),
            },
        }
        true
    }

    fn advance(&mut self) -> bool {
        self.delta = mem::take(&mut self.staged);
        for (concept, rows) in &self.delta {
            let total = self.total.entry(concept.clone()).or_default();
            for (key, raised) in rows {
                match total.entry(key.clone()) {
                    Entry::Vacant(row) => {
                        row.insert(raised.clone());
                    }
                    Entry::Occupied(mut row) => {
                        for answer in raised.iter() {
                            match row.get_mut().beside(answer) {
                                Some(known) => *known = answer.clone(),
                                None => row.get_mut().others.push(answer.clone()),
                            }
                        }
                    }
                }
            }
        }
        self.delta.values().any(|rows| !rows.is_empty())
    }

    fn total(&self, concept: &Entity) -> Vec<Answer> {
        self.total
            .get(concept)
            .map(|rows| rows.values().map(stands_by).collect())
            .unwrap_or_default()
    }

    fn delta(&self, concept: &Entity) -> Vec<Answer> {
        self.delta
            .get(concept)
            .map(|rows| rows.values().map(stands_by).collect())
            .unwrap_or_default()
    }
}

/// The standing a row projected from `matched` holds: that of the fact
/// which bound the concept's attribute field, when it is an attribute
/// concept and a fact did, else the newest fact the match cites. This
/// is how a rule's row stands outside a cycle, so a value stands the
/// same whether or not its relation is recursive. What the row
/// displaces of its own cell is kept apart ([`Answer::displaced`]) and
/// ranked at the exit.
fn standing_of(descriptor: &ConceptDescriptor, matched: &Match) -> Option<Standing> {
    descriptor
        .attribute_field()
        .and_then(|(name, _)| matched.standing_of(name))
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
    let mut merged = input.clone();
    for (param, term) in terms.iter() {
        match (row.get(param), term) {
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

/// `occurrence` with each number field read through the type its concept
/// declares: the table holds a number as it was stored or concluded, and
/// a premise reads it as the stored scan of the field would.
fn reading_declared(mut occurrence: ConceptQuery) -> ConceptQuery {
    for (name, declared) in number_fields(&occurrence.predicate) {
        let Some(term) = occurrence.terms.get(&name) else {
            continue;
        };
        let Some(variable) = term.name() else {
            continue;
        };
        let kind = match term.kind() {
            Some(own) => own.intersect(&declared).unwrap_or(declared),
            None => declared,
        };
        let typed = Term::typed_var(variable.to_string(), kind);
        occurrence.terms.insert(name, typed);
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
                answer.row.insert(name.clone(), read);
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
/// they do not meet ([`meet`]).
pub(crate) fn met(
    answer: &Answer,
    input: &Match,
    terms: &Parameters,
    written: &[(String, Value)],
) -> Result<Option<Match>, EvaluationError> {
    let Some(mut merged) = meet(answer, input, terms, written)? else {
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
            row.insert(operand.clone(), number.clone());
        }
        Cow::Owned(row)
    };
    join(input, terms, &row)
}

/// `input` joined with each row of `folded` it meets ([`meet`]), two rows
/// that read as one being one answer.
pub(crate) fn meeting(
    folded: &[Answer],
    input: &Match,
    terms: &Parameters,
) -> Result<Vec<Match>, EvaluationError> {
    let written = written_in(input, terms);
    // Rows that read as one may each meet a number written out.
    let mut answered =
        (!written.is_empty() && folded.iter().any(|answer| answer.repeats)).then(HashSet::new);
    let mut merged = Vec::new();
    for answer in folded {
        if let Some(mut row) = meet(answer, input, terms, &written)?
            && answered
                .as_mut()
                .is_none_or(|answered| answered.insert(row_key(&answer.row)))
        {
            row.read_from_each(&answer.layers);
            merged.push(row);
        }
    }
    Ok(merged)
}

/// The numbers written out that `input` asks `terms` for, by operand.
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
            value
                .data_type()
                .is_number()
                .then(|| (operand.clone(), value.clone()))
        })
        .collect()
}

/// A component member's rule split into its in-component concept
/// premises (the *recursive occurrences*, evaluated from the answer
/// table) and everything else (the *base premises*, evaluated
/// top-down).
struct SplitRule {
    rule: DeductiveRule,
    occurrences: Vec<ConceptQuery>,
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
}

impl SplitRule {
    /// Bind the occurrence at `index` from a table row, as
    /// [`bind_occurrence`] does. `false` too where the row holds a value
    /// that a premise of the body reads by and cannot take.
    fn bind(&self, matched: &mut Match, index: usize, answer: &Answer) -> bool {
        bind_occurrence(matched, &self.occurrences[index], answer)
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
struct Member {
    descriptor: ConceptDescriptor,
    rules: Vec<SplitRule>,
    key_operand: String,
}

/// The premise's in-component occurrence, when it reads a concept in
/// the same cycle as `root`: an ordinary premise, joined from the
/// answer table. A negation or an optional read of such a concept
/// tests for absence in a set the cycle is still deriving, which the
/// program analysis quarantines a rule over; one left is an error.
///
/// An attribute premise reads its relation as the relation's attribute
/// concept does ([`AttributeQuery::relation_read`]), and is an
/// occurrence of that concept when the concept is in the cycle. One that
/// asks for a fact's layer, cause, pick or whether it was deduced has no
/// row of the table to read them from, and is refused.
///
/// [`AttributeQuery::relation_read`]: crate::AttributeQuery::relation_read
fn in_component(
    premise: &Premise,
    analysis: &ProgramAnalysis,
    root: &Entity,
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
    if let Some((collection, _, _)) = read.and_then(|read| read.unrewritten_collection_read()) {
        let target = ProgramAnalysis::node(&collection.predicate);
        if analysis.in_same_cycle(root, &target) {
            return Err(EvaluationError::AbsenceThroughRecursion {
                concept: root.to_string(),
                target: target.to_string(),
            });
        }
    }
    let (query, absence, plain) = match premise {
        Premise::Assert(Proposition::Concept(query)) => (query.clone(), query.widens(), true),
        Premise::Unless(Negation(Proposition::Concept(query))) => (query.clone(), true, true),
        Premise::Assert(Proposition::Attribute(read)) => match read.relation_read() {
            Some((query, _)) => (query, false, read.occurrence().is_some()),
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
    let target = ProgramAnalysis::node(&query.predicate);
    if !analysis.in_same_cycle(root, &target) {
        return Ok(None);
    }
    if absence {
        return Err(EvaluationError::AbsenceThroughRecursion {
            concept: root.to_string(),
            target: target.to_string(),
        });
    }
    if !plain {
        return Err(EvaluationError::Store(format!(
            "an attribute read of `{target}` inside its own cycle of rules asks for a fact's \
             layer, cause, pick or whether it was deduced, which the cycle's rows do not keep"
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
fn bind_occurrence(matched: &mut Match, occurrence: &ConceptQuery, answer: &Answer) -> bool {
    match join(matched, &occurrence.terms, &answer.row) {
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
/// cites. `matched` stands at least as new as the row, and the layers the
/// answer was read from were read either way.
pub(crate) fn cite(matched: &mut Match, terms: &Parameters, answer: &Answer) {
    matched.read_from_each(&answer.layers);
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
    if !answer.fields.is_empty() {
        matched.stand_as_new(standing);
    }
}

/// Add every named term of a read to `scope`.
fn add_terms(scope: &mut Environment, reading: &ConceptQuery) {
    for (_, term) in reading.terms.iter() {
        if let Some(name) = term.name() {
            scope.add(name);
        }
    }
}

/// Project a rule's result match into a conclusion [`Row`]: one
/// entry per conclusion operand bound to a present value; operands
/// resolved to `Absent` (or never bound) are omitted. `None` for a match
/// no fact can be concluded from: one about what is no entity, or into a
/// keyed collection under a key that is no text.
pub(crate) fn project(descriptor: &ConceptDescriptor, matched: &Match) -> Option<Row> {
    let mut row = Row::new();
    let mut about = false;
    for operand in descriptor.operands() {
        if let Ok(Binding::Present(value)) = matched.lookup(&Term::<Any>::var(&operand)) {
            about = about || (operand == "this" && matches!(value, Value::Entity(_)));
            row.insert(operand, value);
        }
    }
    if !about {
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

/// Enumerate the cartesian product of per-occurrence row choices as
/// index vectors. An empty choice list for any occurrence yields no
/// combinations.
struct Combinations {
    sizes: Vec<usize>,
    cursor: Vec<usize>,
    done: bool,
}

impl Combinations {
    fn new(sizes: Vec<usize>) -> Self {
        let done = sizes.contains(&0);
        let cursor = vec![0; sizes.len()];
        Combinations {
            sizes,
            cursor,
            done,
        }
    }
}

impl Iterator for Combinations {
    type Item = Vec<usize>;

    fn next(&mut self) -> Option<Vec<usize>> {
        if self.done {
            return None;
        }
        let current = self.cursor.clone();
        // Odometer increment; overflow past the last position ends
        // the iteration.
        self.done = true;
        for position in (0..self.cursor.len()).rev() {
            self.cursor[position] += 1;
            if self.cursor[position] < self.sizes[position] {
                self.done = false;
                break;
            }
            self.cursor[position] = 0;
        }
        // A zero-occurrence rule has exactly one (empty) combination.
        if self.cursor.is_empty() {
            self.done = true;
        }
        Some(current)
    }
}

/// Discover the queried concept's strongly connected component:
/// starting from the root, follow in-component premises (each embeds
/// its target's full descriptor) and collect every member's rules,
/// split into recursive occurrences and base premises.
async fn discover<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
) -> Result<HashMap<Entity, Member>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let root_entity = ProgramAnalysis::node(root);
    let mut members: HashMap<Entity, Member> = HashMap::new();
    // The spelling of each concept its rows are held under: the first met.
    let mut named: HashMap<Entity, ConceptDescriptor> =
        HashMap::from([(root_entity.clone(), root.clone())]);
    let mut queue = vec![root.clone()];
    while let Some(descriptor) = queue.pop() {
        let entity = ProgramAnalysis::node(&descriptor);
        if members.contains_key(&entity) || !analysis.in_same_cycle(&root_entity, &entity) {
            continue;
        }
        let bundle = Provider::<SelectRules>::execute(env, descriptor.clone()).await?;
        let mut rules = Vec::new();
        for (at, rule) in bundle.rules().enumerate() {
            // The concept's own rule comes first.
            let stored = at == 0;
            let mut occurrences = Vec::new();
            let mut own = Vec::new();
            let mut base = Vec::new();
            for premise in rule.analysis().premises() {
                match in_component(premise, analysis, &root_entity)? {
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
                        let query = query.respelled(held);
                        let query = match stored {
                            true => reading_held(query),
                            false => reading_declared(query),
                        };
                        own.push(
                            target == entity
                                && query.predicate.attribute_field().is_some()
                                && descriptor.attribute_field().is_some(),
                        );
                        queue.push(query.predicate.clone());
                        occurrences.push(query);
                    }
                    None if stored => base.push(holding_stored(premise)),
                    None => base.push(premise.clone()),
                }
            }
            let typed = rule.analysis().types.typed_slots();
            rules.push(SplitRule {
                unsure: occurrences
                    .iter()
                    .map(|occurrence| fit::unsure(typed, occurrence))
                    .collect(),
                rule: rule.clone(),
                occurrences,
                own,
                base,
                stored,
            });
        }
        let key_operand = descriptor
            .attribute_field()
            .map(|(name, _)| The::key_operand(name))
            .unwrap_or_default();
        members.insert(
            entity,
            Member {
                descriptor,
                rules,
                key_operand,
            },
        );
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

/// Evaluate one rule with the given occurrence-and-source bindings: join
/// its base premises sideways, by the stages `settled` holds for `scope`,
/// and return every projected conclusion row.
async fn collect_rule_rows<'a, Env>(
    member: &Member,
    split: &SplitRule,
    matched: Match,
    scope: &Environment,
    settled: &mut Settled,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let stages = settled.from(scope);
    let results = join_rest(
        member,
        split,
        unsettled(split, stages),
        Vec::new(),
        &[],
        vec![matched],
        scope.clone(),
        stages,
        env,
        descent,
    )
    .await?;
    Ok(results
        .iter()
        .filter_map(|result| answer_complete(member, split, result))
        .collect())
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
#[allow(clippy::too_many_arguments)]
async fn join_rest<'a, Env>(
    member: &Member,
    split: &SplitRule,
    mut base: Vec<Premise>,
    mut siblings: Vec<usize>,
    totals: &[Vec<&Answer>],
    mut partials: Vec<Match>,
    mut scope: Environment,
    stages: &mut Vec<Stage>,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    // Settled by an earlier row: replay. Every stage was settled then,
    // whatever that row derived, so nothing is left to decide here.
    if !stages.is_empty() {
        for stage in stages.iter() {
            partials = match stage {
                Stage::Plan(plan) => evaluate_stage(plan, partials, env, descent).await?,
                Stage::Sibling(index) => join_sibling(partials, split, *index, &totals[*index]),
            };
            if partials.is_empty() {
                break;
            }
        }
        return Ok(partials);
    }
    // The first row from this scope settles every stage, even once it
    // has nothing left to join (a stage over no rows costs its plan and
    // nothing else), so the rows after it only replay. What a table or a
    // new fact binds is checked as it is bound ([`SplitRule`]), once, and
    // not by each plan.
    // The concept's own rule reads each value as it is stored.
    let untyped = Arc::new(TypeEnv::default());
    let types = match split.stored {
        true => &untyped,
        false => &split.rule.analysis().types,
    };
    while !base.is_empty() || !siblings.is_empty() {
        let (ready, later): (Vec<Premise>, Vec<Premise>) = base
            .into_iter()
            .partition(|premise| premise.feasible(&scope).is_ok());
        base = later;
        if !ready.is_empty() {
            let plan = Planner::with_types(ready, types.clone())
                .plan_about(&scope, Given::Fitting, false)
                .map_err(|error| EvaluationError::Planning {
                    message: error.to_string(),
                })?;
            let plan = match split.stored {
                true => plan.reading_stored(),
                false => plan,
            };
            partials = evaluate_stage(&plan, partials, env, descent).await?;
            scope.absorb(&plan.binds);
            stages.push(Stage::Plan(plan));
        } else if !siblings.is_empty() {
            let connected = siblings.iter().position(|index| {
                split.occurrences[*index]
                    .terms
                    .iter()
                    .any(|(_, term)| term.name().is_some_and(|name| scope.contains(name)))
            });
            let index = siblings.remove(connected.unwrap_or(0));
            let occurrence = &split.occurrences[index];
            partials = join_sibling(partials, split, index, &totals[index]);
            add_terms(&mut scope, occurrence);
            stages.push(Stage::Sibling(index));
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
    Plan(Conjunction),
    Sibling(usize),
}

/// The premises of `split` left to order once `stages` are settled: none,
/// or each of them where no row has settled any.
fn unsettled(split: &SplitRule, stages: &[Stage]) -> Vec<Premise> {
    match stages.is_empty() {
        true => split.base.clone(),
        false => Vec::new(),
    }
}

/// The stages of one rule's body ([`Stage`]), by what is bound where the
/// body is joined from: the same for every row that binds the same names,
/// so the first of them settles the stages and the others replay them.
#[derive(Default)]
struct Settled(Vec<(Environment, Vec<Stage>)>);

impl Settled {
    /// The stages where `scope` is bound, empty until a row settles them.
    fn from(&mut self, scope: &Environment) -> &mut Vec<Stage> {
        let known = self.0.iter().position(|(bound, _)| bound == scope);
        let at = known.unwrap_or_else(|| {
            self.0.push((scope.clone(), Vec::new()));
            self.0.len() - 1
        });
        &mut self.0[at].1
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
    let mut next = Vec::new();
    for partial in partials {
        let rows: Vec<Match> = plan
            .clone()
            .evaluate_within(partial.seed(), env, descent.clone())
            .try_collect()
            .await?;
        next.extend(rows);
    }
    Ok(next)
}

/// Each of `partials` joined with each of `rows` that binds against it
/// as the occurrence of `split` at `index` reads them.
fn join_sibling(
    partials: Vec<Match>,
    split: &SplitRule,
    index: usize,
    rows: &[&Answer],
) -> Vec<Match> {
    let mut next = Vec::new();
    for partial in &partials {
        for row in rows {
            let mut joined = partial.clone();
            if split.bind(&mut joined, index, row) {
                next.push(joined);
            }
        }
    }
    next
}

/// [`project`], yielding nothing when a required operand is missing:
/// a fold that bound a required head field `Absent` derived no row.
pub(crate) fn project_complete(descriptor: &ConceptDescriptor, matched: &Match) -> Option<Row> {
    let row = project(descriptor, matched)?;
    descriptor
        .required_operands()
        .all(|operand| row.contains_key(&operand))
        .then_some(row)
}

/// [`project_complete`] with the standing the projected row holds and
/// the values of its cell it displaces, for a row `split` derived.
fn answer_complete(member: &Member, split: &SplitRule, matched: &Match) -> Option<Answer> {
    project_complete(&member.descriptor, matched).map(|row| Answer {
        fields: fields_of(&member.descriptor, &row, matched),
        row,
        standing: standing_of(&member.descriptor, matched),
        layers: matched.layers(),
        displaced: displaced_by(member, split, matched),
        held: None,
        repeats: false,
    })
}

/// The operands of each member of a cycle that may hold ever new values,
/// and how the rows holding them were derived. A cycle that ends by itself
/// has none, and is not followed.
struct Growth<'m> {
    /// Each member's index, in one order whichever way they were found, and
    /// its growing operands.
    members: HashMap<&'m Entity, (usize, BTreeSet<Arc<str>>)>,
    derivations: Derivations,
}

impl<'m> Growth<'m> {
    /// Follows the recursion of `members` from the rows `table` holds, where
    /// it may not end by itself.
    fn of(members: &'m HashMap<Entity, Member>, table: &InMemoryAnswerTable) -> Option<Self> {
        let mut nodes: Vec<&Entity> = members.keys().collect();
        nodes.sort();
        let index: HashMap<&Entity, usize> = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (*node, index))
            .collect();
        let bodies: Vec<Body<'_>> = members
            .iter()
            .flat_map(|(node, member)| member.rules.iter().map(move |split| (node, member, split)))
            .filter(|(_, _, split)| !split.occurrences.is_empty())
            .map(|(node, member, split)| Body {
                concludes: index[node],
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
        if growing.iter().all(BTreeSet::is_empty) {
            return None;
        }
        let mut growth = Growth {
            members: nodes
                .into_iter()
                .zip(growing.into_iter().enumerate())
                .collect(),
            derivations: Derivations::default(),
        };
        let held = growth.places(|node| table.total_rows(node));
        growth.derivations = Derivations::from_rows(held);
        Some(growth)
    }

    /// The key of `row`, a row of `node`.
    fn key(&self, node: &Entity, row: &Row) -> RowKey {
        (self.members[node].0, row_key(row))
    }

    /// Starts a round over the rows of `table`'s delta. Returns whether the
    /// recursion is to be stopped.
    fn advance(&mut self, table: &InMemoryAnswerTable) -> bool {
        let rows = self.places(|node| table.delta_rows(node));
        self.derivations.advance(rows)
    }

    /// The key and the place of each row `rows` gives of a member.
    fn places<'t>(&self, rows: impl Fn(&Entity) -> Vec<&'t Answer>) -> BTreeMap<RowKey, RowKey> {
        let mut places = BTreeMap::new();
        for (node, (member, growing)) in &self.members {
            for answer in rows(node) {
                let place: Row = answer
                    .row
                    .iter()
                    .filter(|(operand, _)| !growing.contains(operand.as_str()))
                    .map(|(operand, value)| (operand.clone(), value.clone()))
                    .collect();
                places.insert((*member, row_key(&answer.row)), (*member, row_key(&place)));
            }
        }
        places
    }
}

/// Run semi-naive delta rounds to convergence: per rule and per
/// recursive occurrence, that occurrence reads the previous round's
/// delta while its siblings read the running total.
///
/// A recursion over facts alone takes as many rounds as the longest way
/// through them, and ends. One that makes values is stopped where it goes
/// on making them about the same things ([`growth`](super::growth)).
async fn delta_rounds<'a, Env>(
    root: &Entity,
    members: &HashMap<Entity, Member>,
    table: &mut InMemoryAnswerTable,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<(), EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut growth: Option<Growth<'_>> = None;
    let mut rounds = 0;
    while table.advance() {
        rounds += 1;
        if rounds == ROUNDS_UNFOLLOWED {
            growth = Growth::of(members, table);
        } else if growth.as_mut().is_some_and(|growth| growth.advance(table)) {
            return Err(EvaluationError::FixpointDivergence {
                concept: root.to_string(),
                rounds,
            });
        }

        for member in members.values() {
            for split in &member.rules {
                if split.occurrences.is_empty() {
                    continue;
                }
                // What a rule derives is staged once it has fired for
                // every occurrence: a round reads the tables the previous
                // round left either way, and they are borrowed while it
                // fires.
                let mut derived = Vec::with_capacity(split.occurrences.len());
                // One occurrence alone reads the delta, and no total. The
                // totals grow with the rounds, so a long recursion would
                // gather every row it holds once for each of its rounds.
                let totals: Vec<Vec<&Answer>> = match split.occurrences.len() {
                    1 => vec![Vec::new()],
                    _ => split
                        .occurrences
                        .iter()
                        .map(|occurrence| {
                            table.total_rows(&ProgramAnalysis::node(&occurrence.predicate))
                        })
                        .collect(),
                };
                for delta_index in 0..split.occurrences.len() {
                    let read = ProgramAnalysis::node(&split.occurrences[delta_index].predicate);
                    let delta = table.delta_rows(&read);
                    if delta.is_empty() {
                        continue;
                    }
                    let rows =
                        fire_occurrence(member, split, delta_index, &delta, &totals, env, descent)
                            .await?;
                    // A row of the delta may derive many, so its key is made
                    // once.
                    let from: Option<Vec<_>> = growth.as_ref().map(|growth| {
                        delta
                            .iter()
                            .map(|answer| growth.key(&read, &answer.row))
                            .collect()
                    });
                    derived.push((from, rows));
                }
                let node = ProgramAnalysis::node(&member.descriptor);
                for (from, rows) in derived {
                    for (index, answer) in rows {
                        let row = growth.as_ref().map(|growth| growth.key(&node, &answer.row));
                        let staged = table.insert(&node, answer);
                        if let (Some(growth), Some(row), Some(from)) = (&mut growth, row, &from) {
                            growth.derivations.derived(row, &from[index], staged);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Fire `split` once per row of `delta` standing in its `delta_index`th
/// recursive occurrence, returning the rows it derives, each with the
/// index of the row it was derived from. The row is bound first; the rest
/// of the body joins through [`join_rest`].
async fn fire_occurrence<'a, Env>(
    member: &Member,
    split: &SplitRule,
    delta_index: usize,
    delta: &[&Answer],
    totals: &[Vec<&Answer>],
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<(usize, Answer)>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let leading = &split.occurrences[delta_index];
    // A row of the delta mostly derives one: room for that, so that the
    // answers are not moved each time the list doubles.
    let mut derived = Vec::with_capacity(delta.len());
    // The order of stages is the same for every delta row, so the first
    // row settles them and the rest replay; only it reads the premises.
    let mut stages: Vec<Stage> = Vec::new();
    for (index, row) in delta.iter().enumerate() {
        let mut matched = Match::eager();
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
            unsettled(split, &stages),
            siblings,
            totals,
            vec![matched],
            scope,
            &mut stages,
            env,
            descent,
        )
        .await?;
        derived.extend(
            complete
                .iter()
                .filter_map(|complete| answer_complete(member, split, complete))
                .map(|answer| (index, answer)),
        );
    }
    Ok(derived)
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
    evaluate_table_within(root, analysis, env, table, &Descent::default()).await
}

/// [`evaluate_table`], the reads of the rules' bodies polled on
/// `descent`: that of the read the component is evaluated for (see
/// [`nesting`](super::nesting)).
pub(crate) async fn evaluate_table_within<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let root_entity = ProgramAnalysis::node(root);
    let members = discover(root, analysis, env).await?;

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
            let mut plan = split.rule.plan(&Environment::new());
            if split.stored {
                plan = plan.reading_stored();
            }
            let body = plan.evaluate_within(Match::eager().seed(), env, descent.clone());
            let results: Vec<Match> = match split.rule.reducer() {
                Some(reducer) if split.stored => {
                    reducer
                        .fold_held(body, declared(&member.descriptor))
                        .await?
                }
                Some(reducer) => reducer.fold(body).await?,
                None => body.try_collect().await?,
            };
            for matched in results {
                let Some(row) = project(&member.descriptor, &matched) else {
                    continue;
                };
                let fields = fields_of(&member.descriptor, &row, &matched);
                let mut answer = Answer::new(row, standing_of(&member.descriptor, &matched));
                answer.fields = fields;
                answer.layers = matched.layers();
                table.insert(&ProgramAnalysis::node(&member.descriptor), answer);
            }
        }
    }

    delta_rounds(&root_entity, &members, table, env, descent).await?;
    Ok(table.total(&root_entity))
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
    evaluate_within(root, analysis, env, &Descent::default()).await
}

/// [`evaluate`], the reads of the rules' bodies polled on `descent`:
/// that of the read the component is evaluated for.
pub(crate) async fn evaluate_within<'a, Env>(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut table = InMemoryAnswerTable::default();
    let rows = evaluate_table_within(root, analysis, env, &mut table, descent).await?;
    elect_fields(root, analysis, &table, rows)
}

/// Of `rows`, those `table` holds of `root`, the ones holding in each field
/// of one value the one its relation elects.
///
/// Inside a cycle a read of one value takes every candidate, and readers
/// outside it elect. A field on `root`'s own cycle was read so by the
/// concept's own rule, which joins each candidate with every one of the
/// other fields; a field read from outside the cycle came elected. The
/// field's relation is a member of the cycle, so its candidates and what
/// each stands as are in `table`. An attribute concept is its own field,
/// elected where it is read.
fn elect_fields(
    root: &ConceptDescriptor,
    analysis: &ProgramAnalysis,
    table: &InMemoryAnswerTable,
    mut rows: Vec<Answer>,
) -> Result<Vec<Answer>, EvaluationError> {
    if root.attribute_field().is_some() {
        return Ok(rows);
    }
    let node = ProgramAnalysis::node(root);
    for (name, field) in root.with().iter() {
        let attribute = ConceptDescriptor::of_attribute(field);
        let relation = ProgramAnalysis::node(&attribute);
        let election = Election::of(field);
        if !election.elects() || !analysis.in_same_cycle(&node, &relation) {
            continue;
        }
        let candidates = read_out(table.total(&relation), &attribute);
        let mut elected = election.elect_component(candidates, ConceptDescriptor::VALUE)?;
        hold(&mut elected);
        let cell = |row: &Row, value: &str, key: &str| {
            [row.get("this"), row.get(key), row.get(value)]
                .map(|operand| operand.map(Value::identity_key))
        };
        let elected: HashSet<_> = elected
            .iter()
            .map(|answer| cell(&answer.row, ConceptDescriptor::VALUE, &VALUE_KEY))
            .collect();
        let key = The::key_operand(name);
        rows.retain(|answer| {
            !answer.row.contains_key(name) || elected.contains(&cell(&answer.row, name, &key))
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
        members: &HashMap<Entity, Member>,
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
fn reduces(members: &HashMap<Entity, Member>) -> bool {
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
    members: &HashMap<Entity, Member>,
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

/// Fold one term slot of a deleted-fact source into a suspicion
/// pattern: a mismatching constant rejects the fact, a head-operand
/// variable contributes a `(operand, value)` constraint, anything
/// else constrains nothing. Returns `false` on rejection.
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
        let value = match term.kind() {
            Some(kind) => match kind.view(value) {
                Some(read) => read,
                None => return false,
            },
            None => value,
        };
        pattern.push((name.to_string(), value));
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
    let members = discover(root, analysis, env).await?;
    match Moves::of(&members, additions, &[], env).await? {
        Some(moves) if !moves.lose() => {
            let descent = Descent::default();
            extend_within(root, &members, &moves, env, table, additions, &descent).await
        }
        _ => Ok(None),
    }
}

/// [`extend`] over the component's `members`, with what the changes moved
/// of the derived rows they read, the reads of the rules' bodies polled on
/// `descent`: that of the read the component is evaluated for.
async fn extend_within<'a, Env>(
    root: &ConceptDescriptor,
    members: &HashMap<Entity, Member>,
    moves: &Moves,
    env: &'a Env,
    table: &mut InMemoryAnswerTable,
    additions: &[Fact],
    descent: &Descent<'a>,
) -> Result<Option<Vec<Answer>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let root_entity = ProgramAnalysis::node(root);
    if reduces(members) {
        return Ok(None);
    }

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

            // The bindings each new fact contributes through each source
            // premise.
            let mut sources: Vec<Vec<(Match, Environment)>> = Vec::new();
            for source in classified.iter() {
                let mut seeds = Vec::new();
                match source {
                    BaseSource::Attribute(slots) => {
                        let (the, of, is) = slots.as_ref();
                        for fact in additions {
                            let mut matched = Match::eager();
                            let mut scope = Environment::new();
                            if bind_changed(
                                &mut matched,
                                &mut scope,
                                the,
                                Value::from(Relation::from(fact.the.clone())),
                            ) && bind_changed(
                                &mut matched,
                                &mut scope,
                                of,
                                Value::Entity(fact.of.clone()),
                            ) && bind_changed(&mut matched, &mut scope, is, fact.is.clone())
                                && split.takes(&matched)
                            {
                                seeds.push((matched, scope));
                            }
                        }
                    }
                    BaseSource::Inert | BaseSource::Unsupported => continue,
                }
                sources.push(seeds);
            }
            for read in moves.under(entity, at) {
                let mut seeds = Vec::new();
                for gained in &read.gained {
                    let mut matched = Match::eager();
                    let mut scope = Environment::new();
                    if bind_changed(
                        &mut matched,
                        &mut scope,
                        &read.this,
                        Value::Entity(gained.clone()),
                    ) && split.takes(&matched)
                    {
                        seeds.push((matched, scope));
                    }
                }
                sources.push(seeds);
            }

            // The source premise stays in the sideways join: with its
            // slots bound it re-verifies as a point lookup (preserving
            // cardinality-one winner semantics), and what else a read of
            // derived rows binds is bound from its goal-directed
            // evaluation. So each source joins the whole body.
            let mut settled = Settled::default();
            for seeds in sources {
                for (seed_match, seed_scope) in seeds {
                    // Occurrences read the retained totals: the new
                    // fact is the delta position.
                    let choices: Vec<Vec<Answer>> = split
                        .occurrences
                        .iter()
                        .map(|occurrence| {
                            let node = ProgramAnalysis::node(&occurrence.predicate);
                            table.total_rows(&node).into_iter().cloned().collect()
                        })
                        .collect();
                    for combination in Combinations::new(choices.iter().map(Vec::len).collect()) {
                        let mut matched = seed_match.clone();
                        let mut scope = seed_scope.clone();
                        let mut compatible = true;
                        for (index, (occurrence, row_index)) in
                            split.occurrences.iter().zip(&combination).enumerate()
                        {
                            let row = &choices[index][*row_index];
                            if !split.bind(&mut matched, index, row) {
                                compatible = false;
                                break;
                            }
                            for (_, term) in occurrence.terms.iter() {
                                if let Some(name) = term.name() {
                                    scope.add(name);
                                }
                            }
                        }
                        if !compatible {
                            continue;
                        }
                        let rows = collect_rule_rows(
                            member,
                            split,
                            matched,
                            &scope,
                            &mut settled,
                            env,
                            descent,
                        )
                        .await?;
                        for answer in rows {
                            table.insert(&ProgramAnalysis::node(&member.descriptor), answer);
                        }
                    }
                }
            }
        }
    }

    delta_rounds(&root_entity, members, table, env, descent).await?;
    Ok(Some(table.total(&root_entity)))
}

/// Retract deleted base facts from a retained fixpoint: DRed.
///
/// 1. **Over-delete.** Every row forward-reachable from a deleted
///    fact is suspected: deleted facts bind into the base premises
///    they matched (occurrences reading the *pre-deletion* totals),
///    and suspicion cascades through occurrence positions until
///    closed. All suspects are removed.
/// 2. **Re-derive.** Each suspect is checked for surviving
///    derivations: its head operands bind the rule body, occurrences
///    read the *post-removal* table, base premises read the current
///    store. Survivors re-insert.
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
    let members = discover(root, analysis, env).await?;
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
    members: &HashMap<Entity, Member>,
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

    // Suspects per member, keyed like the table.
    let mut suspects: HashMap<Entity, BTreeMap<Vec<u8>, Row>> = HashMap::new();

    // Phase 1a: seed suspicion from the deleted facts. A deleted
    // fact cannot be re-joined (it is gone from the store), so the
    // rows it may have supported are found by *pattern-matching the
    // retained table*: the head-operand bindings the fact imposes
    // through the premise it matched select every consistent row.
    // A source that binds no head operand suspects the member's
    // whole table — conservative, settled by re-derivation.
    for (node, member) in members {
        let operands: BTreeSet<&str> = iter::once("this")
            .chain(member.descriptor.with().keys())
            .collect();
        for (at, split) in member.rules.iter().enumerate() {
            // The premises a deletion can match, by position.
            let mut matchable: BTreeSet<usize> = BTreeSet::new();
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
                                patterns.push(pattern);
                            }
                        }
                    }
                }
            }
            for read in moves.under(node, at) {
                for lost in &read.lost {
                    let mut pattern = Vec::new();
                    let value = Value::Entity(lost.clone());
                    if pattern_slot(&read.this, value, &operands, &mut pattern) {
                        matchable.insert(read.premise);
                        patterns.push(pattern);
                    }
                }
            }
            // Two matchable premises in one body: a derivation could
            // have consumed two deleted things at once, and the
            // one-position-at-a-time walk would miss it.
            if matchable.len() >= 2 {
                return Ok(None);
            }

            if patterns.is_empty() {
                continue;
            }
            let entity = ProgramAnalysis::node(&member.descriptor);
            for Answer { row, .. } in table.total(&entity) {
                let suspect = patterns.iter().any(|pattern| {
                    pattern.iter().all(|(operand, value)| {
                        row.get(operand).is_some_and(|held| held.same_number(value))
                    })
                });
                if suspect {
                    suspects
                        .entry(entity.clone())
                        .or_default()
                        .insert(row_key(&row), row);
                }
            }
        }
    }

    // Phase 1b: cascade suspicion through occurrence positions,
    // reading pre-removal totals.
    let mut frontier = suspects.clone();
    let mut settled: HashMap<(&Entity, usize), Settled> = HashMap::new();
    while !frontier.values().all(BTreeMap::is_empty) {
        let mut next: HashMap<Entity, BTreeMap<Vec<u8>, Row>> = HashMap::new();
        for (entity, member) in members {
            for (at, split) in member.rules.iter().enumerate() {
                if split.occurrences.is_empty() {
                    continue;
                }
                let settled = settled.entry((entity, at)).or_default();
                for delta_index in 0..split.occurrences.len() {
                    let choices: Vec<Vec<Answer>> = split
                        .occurrences
                        .iter()
                        .enumerate()
                        .map(|(index, occurrence)| {
                            let target = ProgramAnalysis::node(&occurrence.predicate);
                            if index == delta_index {
                                // Suspicion follows rows, not standings.
                                frontier
                                    .get(&target)
                                    .map(|rows| {
                                        rows.values()
                                            .map(|row| Answer::new(row.clone(), None))
                                            .collect()
                                    })
                                    .unwrap_or_default()
                            } else {
                                table.total(&target)
                            }
                        })
                        .collect();
                    for combination in Combinations::new(choices.iter().map(Vec::len).collect()) {
                        let mut matched = Match::eager();
                        let mut scope = Environment::new();
                        let mut compatible = true;
                        for (index, (occurrence, row_index)) in
                            split.occurrences.iter().zip(&combination).enumerate()
                        {
                            let row = &choices[index][*row_index];
                            if !split.bind(&mut matched, index, row) {
                                compatible = false;
                                break;
                            }
                            for (_, term) in occurrence.terms.iter() {
                                if let Some(name) = term.name() {
                                    scope.add(name);
                                }
                            }
                        }
                        if !compatible {
                            continue;
                        }
                        let rows = collect_rule_rows(
                            member, split, matched, &scope, settled, env, descent,
                        )
                        .await?;
                        let entity = ProgramAnalysis::node(&member.descriptor);
                        for Answer { row, .. } in rows {
                            let key = row_key(&row);
                            let known = suspects
                                .get(&entity)
                                .is_some_and(|rows| rows.contains_key(&key));
                            // A row the table does not hold, which the facts
                            // as they are now derive, loses no support. There
                            // may be no end of those.
                            if !known && table.holds(&entity, &key) {
                                suspects
                                    .entry(entity.clone())
                                    .or_default()
                                    .insert(key.clone(), row.clone());
                                next.entry(entity.clone()).or_default().insert(key, row);
                            }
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
        let mut settled: Vec<Settled> = member.rules.iter().map(|_| Settled::default()).collect();
        for row in rows.values() {
            for answer in derivable(member, &mut settled, row, table, env, descent).await? {
                table.insert(entity, answer);
            }
        }
    }

    // Phase 3: propagate anything the re-insertions enable.
    delta_rounds(&root_entity, members, table, env, descent).await?;
    Ok(Some(()))
}

/// The derivations a suspect row still has: bind its head operands into
/// each rule body (occurrences read the current table, base premises the
/// current store) and keep every result that projects back to the row.
/// Every one is read, not the first: the one the row stood by may be the
/// one deleted. `settled` holds the stages of each rule of the member, for
/// the suspects after this one.
async fn derivable<'a, Env>(
    member: &Member,
    settled: &mut [Settled],
    row: &Row,
    table: &InMemoryAnswerTable,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Vec<Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    // The table holds a row under its key, which holds a number and not the
    // type it came in: the integer 4 taken from another entity and the
    // natural 4 of its own fact are one row, whichever it was held as.
    let key = row_key(row);
    let mut derived = Vec::new();
    for (split, settled) in member.rules.iter().zip(settled) {
        let mut seed = Match::eager();
        let mut seed_scope = Environment::new();
        let mut consistent = true;
        for (operand, value) in row {
            // A number this read as it is stored is found by its cell: the
            // row it gives is compared whole.
            if split.stored && value.data_type().is_number() {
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
        }
        if !consistent || !split.takes(&seed) {
            continue;
        }

        // The body is joined from the head outwards, so a row of the table
        // is read where the premises before it lead to it.
        let totals: Vec<Vec<&Answer>> = split
            .occurrences
            .iter()
            .map(|occurrence| table.total_rows(&ProgramAnalysis::node(&occurrence.predicate)))
            .collect();
        let stages = settled.from(&seed_scope);
        let complete = join_rest(
            member,
            split,
            unsettled(split, stages),
            (0..split.occurrences.len()).collect(),
            &totals,
            vec![seed],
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
                .filter(|candidate| row_key(&candidate.row) == key),
        );
    }
    Ok(derived)
}

/// A retained fixpoint carried across evaluations by a standing
/// subscription: the answer table handle plus, when the poll's
/// changes were additions only, the new facts to seed a semi-naive
/// continuation from. Attached to a concept's
/// [`ConceptRules`](crate::ConceptRules) by the query environment;
/// consumed by `ConceptQuery::evaluate`'s fixpoint branch.
#[derive(Clone, Default)]
pub struct Continuation {
    table: Arc<Mutex<Option<InMemoryAnswerTable>>>,
    additions: Arc<Vec<Fact>>,
    deletions: Arc<Vec<Fact>>,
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
    /// A continuation over the subscription-held `table`. Without
    /// changes attached, evaluation rebuilds into the handle (the
    /// first evaluation, or a recompute).
    pub fn new(table: Arc<Mutex<Option<InMemoryAnswerTable>>>) -> Self {
        Continuation {
            table,
            additions: Arc::new(Vec::new()),
            deletions: Arc::new(Vec::new()),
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

    /// The queried concept's fixpoint rows, reusing the retained
    /// table when possible. The table is taken out of the handle
    /// for the duration (an error mid-evaluation leaves the handle
    /// empty, so the next evaluation rebuilds).
    pub(crate) async fn rows<'a, Env>(
        &self,
        root: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let prior = self.table.lock().expect("fixpoint table lock").take();
        let has_changes = !self.additions.is_empty() || !self.deletions.is_empty();
        let maintained = match prior {
            Some(mut table) if has_changes => self
                .maintain(root, analysis, env, &mut table, descent)
                .await?
                .map(|rows| (table, rows)),
            _ => None,
        };
        let (table, rows) = match maintained {
            Some(outcome) => outcome,
            None => {
                let mut table = InMemoryAnswerTable::default();
                let rows = evaluate_table_within(root, analysis, env, &mut table, descent).await?;
                (table, rows)
            }
        };
        let rows = elect_fields(root, analysis, &table, rows)?;
        *self.table.lock().expect("fixpoint table lock") = Some(table);
        Ok(rows)
    }

    /// Carry `table` over the poll's changes, or `None` when they are ones
    /// neither phase models and it must be built anew.
    async fn maintain<'a, Env>(
        &self,
        root: &ConceptDescriptor,
        analysis: &ProgramAnalysis,
        env: &'a Env,
        table: &mut InMemoryAnswerTable,
        descent: &Descent<'a>,
    ) -> Result<Option<Vec<Answer>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let (added, deleted) = (&self.additions, &self.deletions);
        let members = discover(root, analysis, env).await?;
        if !deleted.is_empty() && loss_rebuilds(&members, env).await? {
            return Ok(None);
        }
        let Some(moves) = Moves::of(&members, added, deleted, env).await? else {
            return Ok(None);
        };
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
        if added.is_empty() && !moves.gain() {
            return Ok(Some(table.total(&ProgramAnalysis::node(root))));
        }
        extend_within(root, &members, &moves, env, table, added, descent).await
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
            let retained = Continuation::default();
            let source = TestEnv::new(&branch, &operator, registry.clone());
            let descent = Descent::default();
            (retained.rows(&concept, &analysis, &source, &descent)).await?;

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
                    .with_changes(added.clone(), deleted.clone());
                let before = counted::plans();
                let rows = changed.rows(&concept, &analysis, &source, &descent).await?;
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
