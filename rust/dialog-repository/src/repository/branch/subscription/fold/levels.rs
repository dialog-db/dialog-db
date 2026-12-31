//! A standing nested fold that reports each change at the level it
//! happened: a [`LevelSubscription`].
//!
//! A [`FoldSubscription`] of a nested fold reports a change below an
//! outer row as that row retracted and asserted again, whole: one tag of
//! one card in a notebook of five hundred cards is the notebook's record
//! again. A level subscription reports it as what it is, one card's
//! `tags` changed, and a receiver that holds the rows applies it.
//!
//! # Rows, keys and holes
//!
//! Each level of the nested fold is a level of rows. A row's key is its
//! grouping fields' values, less the ones its parent level groups by: a
//! card grouped by `(t, notebook)` under notebooks grouped by `notebook`
//! is keyed by `t`, so one card under two notebooks has one key under
//! each. A row's holes are its aggregates, but for the ones that collect
//! the level below (a `distinct` of the projection of the level below):
//! those are its children, rows of their own.
//!
//! # One child level per level
//!
//! A [`Fold`] has one inputs query, so each level of a nested fold has
//! at most one level below it, and a level subscription is one chain of
//! levels. A parent path is therefore keys only: the level a key is at
//! is its place in the path. Two repeats side by side under one parent
//! over different rows (a card's tags and its bylines, each a level of
//! rows) are two nested folds and two level subscriptions, one per chain,
//! each named by its own [`QueryHash`]. A level whose aggregates collect
//! the projection of the level below more than once collects one child
//! level, and its rows' children are that level's rows, once.
//!
//! # Frames
//!
//! A view is often several level subscriptions over one branch, one per
//! chain, made the same way (all over the branch, or all over one
//! stack), so they read through one stamp. Each poll reads what stands at its start, and nothing pins
//! several subscriptions to one state, so a commit that lands while a
//! caller polls them one after another is seen by some and not others.
//! To hand back everything a commit changed across them as one frame,
//! the caller takes [`LevelSubscription::stamp`] of one of them, polls
//! every one, and takes the stamp again: unmoved, every poll read the
//! one state it names, and the broadcasts of that round are a frame.
//! Moved, it keeps those broadcasts and polls every subscription again,
//! adding what each broadcasts, until a round begins and ends at one
//! stamp; each chain's broadcasts in the frame apply in order. A
//! level subscription's own levels read one state the same way, each
//! poll polling them again while a level's stamp moves.
//!
//! # Changes
//!
//! A broadcast is a [`LevelSnapshot`] of every row, or a [`LevelBatch`] of
//! [`LevelChange`]s, each addressed by the keys of its parents, outermost
//! first:
//!
//! - [`LevelChange::Asserted`]: a row that started to hold, with its holes and
//!   the rows below it;
//! - [`LevelChange::Retracted`]: a row that stopped holding, and every row
//!   below it;
//! - [`LevelChange::Changed`]: a row that holds before and after, with the
//!   holes whose values changed.
//!
//! A row that leaves one parent and enters another in one commit is a
//! retract under the one and an assert under the other in one batch,
//! with one key. A change below a row that started or stopped holding in
//! the same batch is not reported apart: the row's assert carries it,
//! and its retract takes it away.
//!
//! # What is folded again
//!
//! A level whose every aggregate either collects the level below or
//! reads only what its groups query binds (a scalar of the group, such as
//! `min(?title)` over a title the groups query binds) does not fold a
//! group again when only the rows below it changed: its holes cannot have
//! changed, and what changed is reported at the level below. So a tag
//! changed in a notebook of five hundred cards folds the one card again,
//! not the notebook. Such a level folds a group again when the group's
//! own rows move. A level that reads the level below otherwise (a
//! `count` of its rows) folds as a [`FoldSubscription`] does.
//!
//! A level whose rows are so left unfolded holds records whose
//! collections are out of date, and the level above it reads them only
//! through a collecting `distinct` (or the level folds as usual): the
//! rows a receiver holds are made from each level's own rows, never from
//! a collection, so nothing out of date reaches it.
//!
//! # Generations, lineages and identity
//!
//! A level subscription is named by the [`QueryHash`] of the nested fold
//! it stands for: two subscriptions of one fold share the name. Its
//! broadcasts are counted from 0, one per broadcast: the first poll's
//! snapshot is generation 0, and a batch takes the receiver from the
//! generation it names in `from` to `to`, one more.
//!
//! Beside the generation each broadcast carries a [`Lineage`], a value
//! that names one history of the rows. A snapshot the subscription
//! broadcasts begins a lineage: [`Lineage::begin`] of its name and its
//! rows. A batch names the lineage it continues, `from_lineage`, and the
//! one it makes, `to_lineage`, [`Lineage::after`] the one it continues
//! and its changes. The changes of one batch commute (each is of a row
//! of its own), so a lineage hashes them in an order of their bytes, not
//! the order they came in.
//!
//! [`state`] gives the rows the subscription holds at its current
//! generation and lineage, for a receiver that joins or joins again: it
//! continues the producer's lineage, it does not begin one, so the next
//! batch applies to it.
//!
//! A [`LevelReplica`] is what a receiver holds. It applies a batch only
//! where the batch continues the generation and the lineage it holds and
//! the batch's changes make the lineage the batch names, and refuses it
//! otherwise ([`LevelRefused`]), changing nothing. A lineage names a
//! history of the rows, not a producer: two producers that begin with
//! equal rows and broadcast equal batches are at one lineage, and a
//! replica may take a batch from either; two that begin with equal rows
//! and broadcast different batches are at two lineages from then on,
//! though their generations are one.
//!
//! A poll that fails broadcasts nothing; the next poll that succeeds
//! broadcasts a snapshot of what the subscription holds, at the next
//! generation and beginning a lineage of its rows, in place of a batch,
//! and a receiver replaces what it held with it.
//!
//! The counter and the lineage are the subscription's, in memory: a
//! producer that starts again starts again from 0, under the same name,
//! beginning a lineage of the rows it then holds.
//!
//! [`state`]: LevelSubscription::state

use dialog_common::{Arrange as _, Gather as _};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::mem;
use std::sync::atomic::{self, AtomicUsize};

use dialog_common::{Blake3Hash, ConditionalSync};
use dialog_corpus::{Changes, Statement};
use dialog_query::corpus::Value;
use dialog_query::error::EvaluationError;
use dialog_query::query::Application;
use dialog_query::reduce::Aggregator;
use dialog_query::selection::{Binding, Match};
use dialog_query::types::Any;
use dialog_query::{Conclusion, Fold, FoldConclusion, QueryHash, Term};
use serde::Serialize;

use super::super::{ReadStamp, laid_writes};
use super::{FoldInput, FoldSubscription, NestedFoldSubscription, Standing};
use crate::{Branch, Entry, OpenStackEnv, Stack};

/// The key of a row among the rows of its parent: its grouping fields'
/// values, less the ones its parent level groups by. Two keys are one
/// when they are one key under [`Fold::key`]'s encoding.
#[derive(Clone, Debug)]
pub struct RowKey {
    bytes: Vec<u8>,
    values: Vec<(String, Option<Value>)>,
}

impl RowKey {
    /// Each grouping field of the key and its value, absent where the
    /// row binds it to no value, in the order the level groups by them.
    pub fn values(&self) -> &[(String, Option<Value>)] {
        &self.values
    }

    /// The key's encoding: what two keys are compared, ordered and
    /// hashed by.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl PartialEq for RowKey {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for RowKey {}

impl PartialOrd for RowKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RowKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bytes.cmp(&other.bytes)
    }
}

impl Hash for RowKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
    }
}

/// A row of one level, with the rows below it: what a receiver holds.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelRow {
    /// The row's key among the rows of its parent.
    pub key: RowKey,
    /// Each hole of the row, by field, absent where it has no value.
    pub holes: BTreeMap<String, Option<Value>>,
    /// The rows of the level below whose parent this row is, in the
    /// order of their keys: the one child level of this level (see the
    /// [module docs](self)).
    pub children: Vec<LevelRow>,
}

/// One change of a [`LevelBatch`], addressed by the keys of the rows above it,
/// outermost first.
#[derive(Clone, Debug, PartialEq)]
pub enum LevelChange {
    /// A row started to hold under `parents`.
    Asserted {
        /// The keys of the rows above it, outermost first: one per level
        /// above, since each level has one child level.
        parents: Vec<RowKey>,
        /// The row, with its holes and the rows below it.
        row: LevelRow,
    },
    /// The row `key` stopped holding under `parents`, and every row
    /// below it with it.
    Retracted {
        /// The keys of the rows above it, outermost first: one per level
        /// above, since each level has one child level.
        parents: Vec<RowKey>,
        /// The row's key.
        key: RowKey,
    },
    /// The row `key` holds under `parents` before and after, and the
    /// values of `holes` changed: each changed hole with its new value.
    Changed {
        /// The keys of the rows above it, outermost first: one per level
        /// above, since each level has one child level.
        parents: Vec<RowKey>,
        /// The row's key.
        key: RowKey,
        /// Each hole that changed, with its value now.
        holes: BTreeMap<String, Option<Value>>,
    },
}

impl LevelChange {
    fn parents_mut(&mut self) -> &mut Vec<RowKey> {
        match self {
            LevelChange::Asserted { parents, .. }
            | LevelChange::Retracted { parents, .. }
            | LevelChange::Changed { parents, .. } => parents,
        }
    }
}

/// The changes of one broadcast: what takes a receiver holding
/// generation `from` of lineage `from_lineage` to generation `to` of
/// lineage `to_lineage`.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelBatch {
    /// The name of the subscription: the hash of its nested fold, or
    /// `None` when the fold has no encoding to hash.
    pub query: Option<QueryHash>,
    /// The generation the changes apply to.
    pub from: u64,
    /// The generation they make, one more than `from`.
    pub to: u64,
    /// The lineage of the rows the changes apply to.
    pub from_lineage: Lineage,
    /// The lineage they make: [`Lineage::after`] `from_lineage` and the
    /// changes.
    pub to_lineage: Lineage,
    /// The changes, each addressed by the keys of its parents.
    pub changes: Vec<LevelChange>,
}

/// Every row the subscription holds, at a generation.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelSnapshot {
    /// The name of the subscription (see [`LevelBatch::query`]).
    pub query: Option<QueryHash>,
    /// The generation the rows are at.
    pub generation: u64,
    /// The lineage the rows are at: the value the next batch names as
    /// its `from_lineage`.
    pub lineage: Lineage,
    /// The outermost level's rows, each with the rows below it, in the
    /// order of their keys.
    pub rows: Vec<LevelRow>,
}

/// What one poll of a [`LevelSubscription`] broadcasts.
#[derive(Clone, Debug, PartialEq)]
pub enum LevelBroadcast {
    /// Every row: the first broadcast, and the one after a poll that
    /// failed.
    Full(LevelSnapshot),
    /// The changes since the generation before.
    Changes(LevelBatch),
}

/// The value that names one history of a level subscription's rows:
/// the rows a lineage began with and every batch applied since, in
/// order (see the [module docs](self)).
///
/// It names a history of the rows, not a producer: two subscriptions of
/// one fold that begin with equal rows and broadcast equal batches are at
/// one lineage, and a receiver may take a batch from either.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Lineage([u8; 32]);

/// Set before the bytes of the rows a lineage begins with.
const SNAPSHOT: &[u8] = b"dialog/levels/snapshot\0";
/// Set before the lineage a batch continues and the batch's bytes.
const BATCH: &[u8] = b"dialog/levels/batch\0";

impl Lineage {
    /// The lineage that begins with `rows` of the subscription `query`.
    pub fn begin(query: Option<&QueryHash>, rows: &[LevelRow]) -> Self {
        let mut bytes = Vec::new();
        match query {
            Some(query) => {
                bytes.push(1);
                bytes.extend_from_slice(query.hash().as_bytes());
            }
            None => bytes.push(0),
        }
        put_rows(&mut bytes, rows);
        Self(*Blake3Hash::hash_iter([SNAPSHOT, bytes.as_slice()].into_iter()).as_bytes())
    }

    /// The lineage `changes` make after this one. The changes of one
    /// batch commute, so they are hashed in an order of their own bytes,
    /// never the order they came in.
    pub fn after(&self, changes: &[LevelChange]) -> Self {
        let mut encoded: Vec<Vec<u8>> = changes.iter().map(change_bytes).collect();
        encoded.arrange();
        let count = (encoded.len() as u64).to_be_bytes();
        Self(
            *Blake3Hash::hash_iter(
                [BATCH, &self.0[..], &count[..]]
                    .into_iter()
                    .chain(encoded.iter().map(Vec::as_slice)),
            )
            .as_bytes(),
        )
    }

    /// The value's bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl Display for Lineage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for byte in &self.0[..8] {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// A value as its type and its bytes: two values of two types are two,
/// even where they are one number, and a float is its bits.
fn put_value(out: &mut Vec<u8>, value: &Option<Value>) {
    match value {
        Some(value) => {
            out.push(1);
            out.push(value.data_type().byte());
            put_bytes(out, &value.to_bytes());
        }
        None => out.push(0),
    }
}

fn put_holes(out: &mut Vec<u8>, holes: &BTreeMap<String, Option<Value>>) {
    out.extend_from_slice(&(holes.len() as u64).to_be_bytes());
    for (hole, value) in holes {
        put_bytes(out, hole.as_bytes());
        put_value(out, value);
    }
}

fn put_rows(out: &mut Vec<u8>, rows: &[LevelRow]) {
    out.extend_from_slice(&(rows.len() as u64).to_be_bytes());
    for row in rows {
        put_bytes(out, &row.key.bytes);
        put_holes(out, &row.holes);
        put_rows(out, &row.children);
    }
}

/// The bytes of one change: where it is (its parents and key), what it
/// is, and what it carries.
fn change_bytes(change: &LevelChange) -> Vec<u8> {
    let mut out = Vec::new();
    let (parents, key, kind) = match change {
        LevelChange::Retracted { parents, key } => (parents, key, 0),
        LevelChange::Changed { parents, key, .. } => (parents, key, 1),
        LevelChange::Asserted { parents, row } => (parents, &row.key, 2),
    };
    out.extend_from_slice(&(parents.len() as u64).to_be_bytes());
    for parent in parents {
        put_bytes(&mut out, &parent.bytes);
    }
    put_bytes(&mut out, &key.bytes);
    out.push(kind);
    match change {
        LevelChange::Retracted { .. } => {}
        LevelChange::Changed { holes, .. } => put_holes(&mut out, holes),
        LevelChange::Asserted { row, .. } => {
            put_holes(&mut out, &row.holes);
            put_rows(&mut out, &row.children);
        }
    }
    out
}

/// Why a [`LevelReplica`] refused a batch. A refused batch changes
/// nothing the replica holds; a receiver joins again (takes
/// [`LevelSubscription::state`]) instead.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum LevelRefused {
    /// The batch continues a generation or a lineage the replica does
    /// not hold.
    #[error(
        "a batch from generation {from} of lineage {from_lineage}, \
         on generation {generation} of lineage {lineage}"
    )]
    OtherHistory {
        /// The generation the replica holds.
        generation: u64,
        /// The lineage the replica holds.
        lineage: Lineage,
        /// The generation the batch applies to.
        from: u64,
        /// The lineage the batch applies to.
        from_lineage: Lineage,
    },
    /// The batch names a lineage, or a generation, its changes do not
    /// make.
    #[error("a batch naming lineage {named}, whose changes make {made}")]
    Unverified {
        /// The lineage the batch names.
        named: Lineage,
        /// The lineage its changes make.
        made: Lineage,
    },
    /// A change does not place among the rows held: under a parent not
    /// held, of a row not held, asserting a row held, or a second change
    /// of one row.
    #[error("a change that does not place: {reason}")]
    Misplaced {
        /// What did not place.
        reason: String,
    },
}

/// A row a [`LevelReplica`] holds: its holes, and the rows below it by
/// key.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LevelNode {
    /// Each hole of the row, by field.
    pub holes: BTreeMap<String, Option<Value>>,
    /// The rows below it, by key.
    pub children: BTreeMap<RowKey, LevelNode>,
}

fn level_nodes(rows: &[LevelRow]) -> BTreeMap<RowKey, LevelNode> {
    rows.iter()
        .map(|row| {
            (
                row.key.clone(),
                LevelNode {
                    holes: row.holes.clone(),
                    children: level_nodes(&row.children),
                },
            )
        })
        .collect()
}

/// What a receiver of a [`LevelSubscription`] holds: the rows of a
/// snapshot, with every batch applied since, at a generation and a
/// lineage. It applies a batch only where the batch continues what it
/// holds, and refuses it otherwise, changing nothing.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelReplica {
    generation: u64,
    lineage: Lineage,
    rows: BTreeMap<RowKey, LevelNode>,
}

impl LevelReplica {
    /// A replica of what `snapshot` holds, at its generation and lineage.
    pub fn new(snapshot: &LevelSnapshot) -> Self {
        Self {
            generation: snapshot.generation,
            lineage: snapshot.lineage,
            rows: level_nodes(&snapshot.rows),
        }
    }

    /// The generation held.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The lineage held.
    pub fn lineage(&self) -> Lineage {
        self.lineage
    }

    /// The outermost rows held, by key.
    pub fn rows(&self) -> &BTreeMap<RowKey, LevelNode> {
        &self.rows
    }

    /// Apply `broadcast`: a snapshot replaces what is held, and a batch
    /// applies only where it continues the generation and the lineage
    /// held, its changes make the lineage it names, and each of them
    /// places. A batch refused changes nothing.
    pub fn apply(&mut self, broadcast: LevelBroadcast) -> Result<(), LevelRefused> {
        let batch = match broadcast {
            LevelBroadcast::Full(snapshot) => {
                *self = Self::new(&snapshot);
                return Ok(());
            }
            LevelBroadcast::Changes(batch) => batch,
        };
        if batch.from != self.generation || batch.from_lineage != self.lineage {
            return Err(LevelRefused::OtherHistory {
                generation: self.generation,
                lineage: self.lineage,
                from: batch.from,
                from_lineage: batch.from_lineage,
            });
        }
        let made = batch.from_lineage.after(&batch.changes);
        if made != batch.to_lineage || batch.from.checked_add(1) != Some(batch.to) {
            return Err(LevelRefused::Unverified {
                named: batch.to_lineage,
                made,
            });
        }
        self.check(&batch.changes)?;
        for change in batch.changes {
            self.place(change);
        }
        self.generation = batch.to;
        self.lineage = batch.to_lineage;
        Ok(())
    }

    fn under(&self, parents: &[RowKey]) -> Option<&BTreeMap<RowKey, LevelNode>> {
        let mut rows = &self.rows;
        for parent in parents {
            rows = &rows.get(parent)?.children;
        }
        Some(rows)
    }

    fn under_mut(&mut self, parents: &[RowKey]) -> Option<&mut BTreeMap<RowKey, LevelNode>> {
        let mut rows = &mut self.rows;
        for parent in parents {
            rows = &mut rows.get_mut(parent)?.children;
        }
        Some(rows)
    }

    /// Whether every change places among the rows held, each of one row
    /// of its own. The changes of one batch commute (see the [module
    /// docs](self)), so each is checked against the rows before the
    /// batch, and none is applied until all are.
    fn check(&self, changes: &[LevelChange]) -> Result<(), LevelRefused> {
        let mut seen: HashSet<(&[RowKey], &RowKey)> = HashSet::new();
        for change in changes {
            let (parents, key) = match change {
                LevelChange::Asserted { parents, row } => (parents, &row.key),
                LevelChange::Retracted { parents, key }
                | LevelChange::Changed { parents, key, .. } => (parents, key),
            };
            let misplaced = |reason: &str| LevelRefused::Misplaced {
                reason: format!("{reason}: {key:?} under {parents:?}"),
            };
            if !seen.insert((parents.as_slice(), key)) {
                return Err(misplaced("a second change of one row"));
            }
            let held = self
                .under(parents)
                .ok_or_else(|| misplaced("under a parent not held"))?;
            match change {
                LevelChange::Asserted { .. } if held.contains_key(key) => {
                    return Err(misplaced("an assert of a row held"));
                }
                LevelChange::Retracted { .. } | LevelChange::Changed { .. }
                    if !held.contains_key(key) =>
                {
                    return Err(misplaced("a change of a row not held"));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Apply one change that [`check`](Self::check) placed.
    fn place(&mut self, change: LevelChange) {
        match change {
            LevelChange::Asserted { parents, row } => {
                if let Some(held) = self.under_mut(&parents) {
                    held.insert(
                        row.key,
                        LevelNode {
                            holes: row.holes,
                            children: level_nodes(&row.children),
                        },
                    );
                }
            }
            LevelChange::Retracted { parents, key } => {
                if let Some(held) = self.under_mut(&parents) {
                    held.remove(&key);
                }
            }
            LevelChange::Changed {
                parents,
                key,
                holes,
            } => {
                if let Some(node) = self.under_mut(&parents).and_then(|held| held.get_mut(&key)) {
                    node.holes.extend(holes);
                }
            }
        }
    }
}

/// What one level of a [`LevelSubscription`] has done so far
/// ([`LevelSubscription::counts`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LevelCounts {
    /// Groups this level has folded so far: every group on the first
    /// poll, and on each later one the groups it folded again.
    pub refolds: usize,
    /// Whole evaluations of this level's queries and of every level
    /// below it, as [`FoldSubscription::recomputes`] counts them.
    pub recomputes: usize,
}

/// A change of one level, with the bindings of the row of that level it
/// is of or below, for the level above to place it.
#[doc(hidden)]
#[derive(Debug)]
pub struct Lifted {
    change: LevelChange,
    anchor: Match,
}

/// What a level of a level subscription keeps beside its fold.
#[derive(Debug, Default)]
pub(super) struct Levelling {
    /// The grouping fields of the level above, left out of this level's
    /// row keys.
    outer: Vec<String>,
    /// Whether a group whose own rows did not move is left unfolded (see
    /// the [module docs](self)).
    pub(super) skips: bool,
    /// The aggregates that collect the level below: children, not holes.
    collected: Vec<String>,
    /// The keys whose group rows moved since the last poll that
    /// succeeded.
    pub(super) regrouped: BTreeSet<Vec<u8>>,
    /// The changes of the last poll, not yet taken by the level above.
    lifted: Vec<Lifted>,
    /// Rows this level has built so far, for a snapshot or an assert: the
    /// measure of a first render's work.
    built: AtomicUsize,
}

fn unbound() -> EvaluationError {
    EvaluationError::Planning {
        message: "a folded row gives its bindings".to_string(),
    }
}

fn lookup(row: &Match, field: &str) -> Option<Binding> {
    row.lookup(&Term::<Any>::var(field)).ok()
}

impl<G, Q, I> FoldSubscription<G, Q, I>
where
    G: Application + ConditionalSync,
    G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    Q: Application + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    I: FoldInput<Q::Conclusion> + ConditionalSync,
{
    /// Keep this level and every level below it as levels: `outer` is the
    /// level above's grouping fields, and `read_whole` whether it reads
    /// this level's projection otherwise than through a collecting
    /// `distinct`, which keeps this level folding every group a change
    /// reaches.
    pub(super) fn enter(&mut self, outer: &[String], read_whole: bool) {
        let below = self.inputs.projection().map(str::to_string);
        let grouped: Option<Vec<String>> = self
            .groups
            .query
            .binds()
            .map(|names| names.into_iter().map(str::to_string).collect());
        let entries = &self.fold.reduce().entries;
        let collects = |input: Option<&str>| below.is_some() && input == below.as_deref();
        let collected: Vec<String> = entries
            .iter()
            .filter(|entry| {
                entry.aggregator == Aggregator::Distinct && collects(entry.input.name())
            })
            .map(|entry| entry.field.clone())
            .collect();
        let quiet = entries.iter().all(|entry| {
            collected.contains(&entry.field)
                || match (&grouped, entry.input.name()) {
                    (Some(grouped), Some(input)) => grouped.iter().any(|name| name == input),
                    _ => false,
                }
        });
        let reads_below_whole = entries
            .iter()
            .any(|entry| !collected.contains(&entry.field) && collects(entry.input.name()));
        self.levels = Some(Box::new(Levelling {
            outer: outer.to_vec(),
            skips: below.is_some() && quiet && !read_whole && !self.afresh,
            collected,
            ..Levelling::default()
        }));
        let groups = self.fold.reduce().groups.clone();
        self.inputs.enter_levels(&groups, reads_below_whole);
    }

    /// The changes of the last poll, relative to this level.
    pub(super) fn take_levelled(&mut self) -> Vec<Lifted> {
        self.levels
            .as_mut()
            .map(|levels| mem::take(&mut levels.lifted))
            .unwrap_or_default()
    }

    fn count_built(&self) {
        if let Some(levels) = self.levels.as_deref() {
            levels.built.fetch_add(1, atomic::Ordering::Relaxed);
        }
    }

    /// Rows this level and the levels below it have built so far.
    pub(super) fn built(&self) -> usize {
        self.levels
            .as_deref()
            .map_or(0, |levels| levels.built.load(atomic::Ordering::Relaxed))
            + self.inputs.rows_built()
    }

    fn outer(&self) -> &[String] {
        self.levels.as_deref().map_or(&[], |levels| &levels.outer)
    }

    fn row_key(&self, bindings: &Match) -> Result<RowKey, EvaluationError> {
        let (bytes, values) = self.fold.row_key(bindings, self.outer())?;
        Ok(RowKey { bytes, values })
    }

    /// The holes of `record`: its aggregates but the collecting ones.
    fn holes(&self, record: &FoldConclusion) -> BTreeMap<String, Option<Value>> {
        let collected = self
            .levels
            .as_deref()
            .map_or(&[][..], |levels| &levels.collected[..]);
        self.fold
            .reduce()
            .entries
            .iter()
            .filter(|entry| !collected.contains(&entry.field))
            .map(|entry| {
                (
                    entry.field.clone(),
                    record.values().get(&entry.field).cloned().flatten(),
                )
            })
            .collect()
    }

    /// The rows of the level below, by the key of their group here.
    fn children(&self) -> Result<HashMap<Vec<u8>, Vec<LevelRow>>, EvaluationError> {
        let mut children: HashMap<Vec<u8>, Vec<LevelRow>> = HashMap::new();
        for (bindings, row) in self.inputs.level_rows()? {
            children
                .entry(self.fold.key(&bindings)?)
                .or_default()
                .push(row);
        }
        for rows in children.values_mut() {
            rows.sort_by(|a, b| a.key.cmp(&b.key));
        }
        Ok(children)
    }

    /// Every row of this level, with the rows below it and its bindings,
    /// in the order of their keys.
    pub(super) fn level(&self) -> Result<Vec<(Match, LevelRow)>, EvaluationError> {
        let mut children = self.children()?;
        let mut rows = Vec::with_capacity(self.folded.len());
        for (key, record) in &self.folded {
            let bindings = self.fold.bindings(record).ok_or_else(unbound)?;
            self.count_built();
            let row = LevelRow {
                key: self.row_key(&bindings)?,
                holes: self.holes(record),
                children: children.remove(key).unwrap_or_default(),
            };
            rows.push((bindings, row));
        }
        rows.sort_by(|a, b| a.1.key.cmp(&b.1.key));
        Ok(rows)
    }

    /// Note what one poll changed at this level, from each group it
    /// folded again (its key, its record before and after), and place
    /// the changes the level below reported under the rows here. On this
    /// level's `first` poll there is nothing to note.
    pub(super) fn record_levels(
        &mut self,
        moved: Vec<(Vec<u8>, Option<FoldConclusion>, Option<FoldConclusion>)>,
        below: Vec<Lifted>,
        first: bool,
    ) -> Result<(), EvaluationError> {
        if self.levels.is_none() {
            return Ok(());
        }
        // A first poll is answered by the snapshot, which the level
        // subscription builds from every level's rows: a change of this
        // level, or of a level below, built here would be built only to
        // be dropped.
        if first {
            if let Some(levels) = self.levels.as_mut() {
                levels.regrouped.clear();
            }
            return Ok(());
        }
        let mut changes = Vec::new();
        // The groups that started or stopped holding, whose rows below
        // are carried by their assert or taken away by their retract.
        let mut whole: HashSet<Vec<u8>> = HashSet::new();
        let mut children: Option<HashMap<Vec<u8>, Vec<LevelRow>>> = None;
        let mut asserted = |this: &Self,
                            key: &Vec<u8>,
                            record: &FoldConclusion,
                            bindings: Match|
         -> Result<Lifted, EvaluationError> {
            if children.is_none() {
                children = Some(this.children()?);
            }
            let rows = children
                .as_mut()
                .and_then(|children| children.remove(key))
                .unwrap_or_default();
            this.count_built();
            Ok(Lifted {
                change: LevelChange::Asserted {
                    parents: Vec::new(),
                    row: LevelRow {
                        key: this.row_key(&bindings)?,
                        holes: this.holes(record),
                        children: rows,
                    },
                },
                anchor: bindings,
            })
        };
        for (key, before, after) in moved {
            match (before, after) {
                (Some(before), Some(after)) => {
                    let was = self.fold.bindings(&before).ok_or_else(unbound)?;
                    let is = self.fold.bindings(&after).ok_or_else(unbound)?;
                    let reparented = self
                        .outer()
                        .iter()
                        .any(|field| lookup(&was, field) != lookup(&is, field));
                    if reparented {
                        whole.insert(key.clone());
                        changes.push(Lifted {
                            change: LevelChange::Retracted {
                                parents: Vec::new(),
                                key: self.row_key(&was)?,
                            },
                            anchor: was,
                        });
                        changes.push(asserted(self, &key, &after, is)?);
                        continue;
                    }
                    let old = self.holes(&before);
                    let holes: BTreeMap<String, Option<Value>> = self
                        .holes(&after)
                        .into_iter()
                        .filter(|(field, value)| old.get(field) != Some(value))
                        .gather();
                    if !holes.is_empty() {
                        changes.push(Lifted {
                            change: LevelChange::Changed {
                                parents: Vec::new(),
                                key: self.row_key(&is)?,
                                holes,
                            },
                            anchor: is,
                        });
                    }
                }
                (None, Some(after)) => {
                    whole.insert(key.clone());
                    let is = self.fold.bindings(&after).ok_or_else(unbound)?;
                    changes.push(asserted(self, &key, &after, is)?);
                }
                (Some(before), None) => {
                    whole.insert(key);
                    let was = self.fold.bindings(&before).ok_or_else(unbound)?;
                    changes.push(Lifted {
                        change: LevelChange::Retracted {
                            parents: Vec::new(),
                            key: self.row_key(&was)?,
                        },
                        anchor: was,
                    });
                }
                (None, None) => {}
            }
        }
        for Lifted { mut change, anchor } in below {
            let key = self.fold.key(&anchor)?;
            if whole.contains(&key) {
                continue;
            }
            // A row below a group that does not hold is no row a
            // receiver holds.
            let Some(record) = self.folded.get(&key) else {
                continue;
            };
            let bindings = self.fold.bindings(record).ok_or_else(unbound)?;
            change.parents_mut().insert(0, self.row_key(&bindings)?);
            changes.push(Lifted {
                change,
                anchor: bindings,
            });
        }
        if let Some(levels) = self.levels.as_mut() {
            levels.lifted.extend(changes);
            levels.regrouped.clear();
        }
        Ok(())
    }
}

/// A standing nested fold of any depth that reports each change at the
/// level it happened (see the [module docs](self)). Made by
/// [`Branch::subscribe_levels`] or [`Stack::levels_subscription`];
/// driven by [`poll`](Self::poll).
pub struct LevelSubscription<G: Application, Q: Standing> {
    standing: NestedFoldSubscription<G, Q>,
    /// The hash of the nested fold alone.
    fold: Option<QueryHash>,
    /// What [`with`](Self::with) laid over every level.
    laid: Changes,
    /// The fold's hash with what is laid: the subscription's name.
    query: Option<QueryHash>,
    generation: u64,
    lineage: Option<Lineage>,
    started: bool,
    reseed: bool,
    /// Whether a poll began that has not given its broadcast: one that
    /// failed, or was dropped where it waited.
    unsettled: bool,
}

impl<G, Q> LevelSubscription<G, Q>
where
    G: Application + Clone + ConditionalSync,
    G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    Q: Standing + Clone + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    fn new(query: Option<QueryHash>, mut standing: NestedFoldSubscription<G, Q>) -> Self {
        standing.enter(&[], false);
        Self {
            standing,
            fold: query.clone(),
            laid: Changes::new(),
            query,
            generation: 0,
            lineage: None,
            started: false,
            reseed: false,
            unsettled: false,
        }
    }

    /// This subscription with `statement` laid over every evaluation of
    /// every level, as [`FoldSubscription::with`] lays one. What is laid
    /// is part of the subscription's name, [`QueryHash::laid`] of the
    /// fold's hash, so two level subscriptions of one fold with
    /// different statements laid are named apart and begin different
    /// lineages. Laid after the first poll, the next poll broadcasts a
    /// snapshot that begins a lineage under the new name, in place of a
    /// batch.
    pub fn with<S: Statement>(mut self, statement: S) -> Self {
        let mut laid = Changes::new();
        statement.assert(&mut laid);
        laid.clone().assert(&mut self.laid);
        self.standing = self.standing.with(laid);
        self.query = match (&self.fold, laid_writes(&self.laid)) {
            (Some(fold), Some(writes)) => Some(fold.laid(writes.iter().map(Vec::as_slice))),
            _ => None,
        };
        if self.started {
            self.reseed = true;
        }
        self
    }

    /// Where everything this subscription reads stands now: what a
    /// caller holding several level subscriptions of one view compares
    /// around polling them all, to hand back their batches as one frame
    /// (see the [module docs](self)).
    pub fn stamp(&self) -> ReadStamp {
        self.standing.groups.stamp()
    }

    /// The name of the subscription: the [`QueryHash`] of its nested
    /// fold, with what is laid over it (see [`with`](Self::with)), or
    /// `None` when the fold, or what is laid, has no encoding to hash.
    pub fn query(&self) -> Option<&QueryHash> {
        self.query.as_ref()
    }

    /// The generation of the last broadcast.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// How many rows every level has built so far, for snapshots and for
    /// asserts: a first render builds each row once, and a change of a
    /// hole builds none.
    pub fn rows_built(&self) -> usize {
        self.standing.built()
    }

    /// What each level of the standing fold has done so far, outermost
    /// first. Only counts: a level that leaves a group unfolded holds a
    /// record whose collections are out of date (see the [module
    /// docs](self)), so the standing fold's own rows are not handed out.
    pub fn counts(&self) -> Vec<LevelCounts> {
        let mut counts = Vec::new();
        self.standing.level_counts(&mut counts);
        counts
    }

    /// What the rows every level holds left out, each once: what the
    /// evaluations that gave them reported, read with nothing evaluated
    /// again. A rule that did not compile here, which a level's
    /// derivation reaches, is one ([`Entry::RuleSkipped`]); once it is
    /// gone and a level evaluated afresh, it is no longer said.
    pub fn left_out(&self) -> Vec<Entry> {
        let mut left_out = Vec::new();
        self.standing.left_out(&mut left_out);
        left_out
    }

    /// Every row the subscription holds, at its current generation and
    /// lineage: what a receiver that joins, or joins again, takes before
    /// it applies a batch, so the next batch continues it. Nothing is
    /// evaluated.
    pub fn state(&self) -> Result<LevelSnapshot, EvaluationError> {
        let rows: Vec<LevelRow> = self
            .standing
            .level()?
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        let lineage = match self.lineage {
            Some(lineage) => lineage,
            None => Lineage::begin(self.query.as_ref(), &rows),
        };
        Ok(LevelSnapshot {
            query: self.query.clone(),
            generation: self.generation,
            lineage,
            rows,
        })
    }

    /// The lineage of the last broadcast, or `None` before the first.
    pub fn lineage(&self) -> Option<Lineage> {
        self.lineage
    }

    /// Bring every level up to date and broadcast what changed: the
    /// first poll and the first after one that failed, or was dropped before
    /// it ended, broadcast a [`LevelSnapshot`], every other a [`LevelBatch`]
    /// of the changes, or nothing when nothing changed.
    pub async fn poll<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> Result<Option<LevelBroadcast>, EvaluationError> {
        if mem::replace(&mut self.unsettled, true) {
            // What the levels noted before the last poll failed or was
            // dropped may be a part of what changed: the next poll that
            // succeeds broadcasts the whole state.
            self.standing.take_levelled();
            self.reseed = self.started;
        }
        self.standing.poll(env).await?;
        let changes: Vec<LevelChange> = self
            .standing
            .take_levelled()
            .into_iter()
            .map(|lifted| lifted.change)
            .collect();
        if !self.started || self.reseed {
            if self.started {
                self.generation += 1;
            }
            self.started = true;
            self.reseed = false;
            // A snapshot broadcast begins a lineage of its own rows.
            self.lineage = None;
            let snapshot = self.state()?;
            self.lineage = Some(snapshot.lineage);
            self.unsettled = false;
            return Ok(Some(LevelBroadcast::Full(snapshot)));
        }
        if changes.is_empty() {
            self.unsettled = false;
            return Ok(None);
        }
        let Some(from_lineage) = self.lineage else {
            return Err(EvaluationError::Planning {
                message: "a level subscription broadcasts a batch after a snapshot".to_string(),
            });
        };
        let to_lineage = from_lineage.after(&changes);
        let from = self.generation;
        self.generation += 1;
        self.lineage = Some(to_lineage);
        self.unsettled = false;
        Ok(Some(LevelBroadcast::Changes(LevelBatch {
            query: self.query.clone(),
            from,
            to: self.generation,
            from_lineage,
            to_lineage,
            changes,
        })))
    }
}

impl Branch {
    /// Register a standing nested fold of any depth over this branch
    /// that reports each change at the level it happened (see
    /// [`LevelSubscription`]). Its levels read the branch as
    /// [`Branch::subscribe_nested_fold`]'s do.
    pub fn subscribe_levels<G, Q>(&self, fold: Fold<G, Q>) -> LevelSubscription<G, Q>
    where
        G: Application + Clone + ConditionalSync + Serialize,
        G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
        Q: Standing + Clone + ConditionalSync + Serialize,
        Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
        Fold<G, Q>: Standing<Standing = NestedFoldSubscription<G, Q>>,
    {
        let query = QueryHash::of(&fold);
        LevelSubscription::new(query, fold.stand_over_branch(self))
    }
}

impl Stack {
    /// Register a standing nested fold of any depth over this stack, the
    /// stack's alone, that reports each change at the level it happened
    /// (see [`LevelSubscription`]).
    pub fn levels_subscription<G, Q>(&self, fold: Fold<G, Q>) -> LevelSubscription<G, Q>
    where
        G: Application + Clone + ConditionalSync + Serialize,
        G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
        Q: Standing + Clone + ConditionalSync + Serialize,
        Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
        Fold<G, Q>: Standing<Standing = NestedFoldSubscription<G, Q>>,
    {
        let query = QueryHash::of(&fold);
        LevelSubscription::new(query, fold.stand_over_stack(self))
    }
}

#[cfg(test)]
mod tests;
