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
//! # Generations and identity
//!
//! A level subscription is named by the [`QueryHash`] of the nested fold
//! it stands for: two subscriptions of one fold share the name. Its
//! broadcasts are counted from 0, one per broadcast: the first poll's
//! snapshot is generation 0, and a batch takes the receiver from the
//! generation it names in `from` to `to`, one more. [`state`] gives the
//! snapshot the subscription holds, at its current generation, for a
//! receiver that joins or joins again: the next batch continues from it.
//!
//! A poll that fails broadcasts nothing; the next poll that succeeds
//! broadcasts a snapshot of what the subscription holds, at the next
//! generation, in place of a batch, and a receiver replaces what it held
//! with it.
//!
//! The counter is the subscription's, in memory: a producer that starts
//! again starts again from 0, under the same name. So a receiver
//! applies a batch only to a state it took from the same connection to
//! the producer: whenever its connection reconnects, it joins again (takes
//! [`state`]) before it applies a batch, and it never applies a batch
//! received on one connection to a state received on another. A batch
//! whose `from` is not the generation it holds it does not apply either:
//! it joins again.
//!
//! [`state`]: LevelSubscription::state

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::mem;
use std::sync::atomic::{AtomicUsize, Ordering};

use dialog_common::ConditionalSync;
use dialog_query::corpus::Value;
use dialog_query::error::EvaluationError;
use dialog_query::query::Application;
use dialog_query::reduce::Aggregator;
use dialog_query::selection::{Binding, Match};
use dialog_query::types::Any;
use dialog_query::{Conclusion, Fold, FoldConclusion, QueryHash, Term};
use serde::Serialize;

use super::{FoldInput, FoldSubscription, NestedFoldSubscription, Standing};
use crate::{Branch, OpenStackEnv, Stack};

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
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RowKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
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
    /// order of their keys.
    pub children: Vec<LevelRow>,
}

/// One change of a [`LevelBatch`], addressed by the keys of the rows above it,
/// outermost first.
#[derive(Clone, Debug, PartialEq)]
pub enum LevelChange {
    /// A row started to hold under `parents`.
    Asserted {
        /// The keys of the rows above it, outermost first.
        parents: Vec<RowKey>,
        /// The row, with its holes and the rows below it.
        row: LevelRow,
    },
    /// The row `key` stopped holding under `parents`, and every row
    /// below it with it.
    Retracted {
        /// The keys of the rows above it, outermost first.
        parents: Vec<RowKey>,
        /// The row's key.
        key: RowKey,
    },
    /// The row `key` holds under `parents` before and after, and the
    /// values of `holes` changed: each changed hole with its new value.
    Changed {
        /// The keys of the rows above it, outermost first.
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
/// generation `from` to generation `to`.
#[derive(Clone, Debug, PartialEq)]
pub struct LevelBatch {
    /// The name of the subscription: the hash of its nested fold, or
    /// `None` when the fold has no encoding to hash.
    pub query: Option<QueryHash>,
    /// The generation the changes apply to.
    pub from: u64,
    /// The generation they make, one more than `from`.
    pub to: u64,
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
            levels.built.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Rows this level and the levels below it have built so far.
    pub(super) fn built(&self) -> usize {
        self.levels
            .as_deref()
            .map_or(0, |levels| levels.built.load(Ordering::Relaxed))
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
                        .collect();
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
    query: Option<QueryHash>,
    generation: u64,
    started: bool,
    reseed: bool,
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
            query,
            generation: 0,
            started: false,
            reseed: false,
        }
    }

    /// The name of the subscription: the [`QueryHash`] of its nested
    /// fold, or `None` when the fold has no encoding to hash.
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

    /// The standing fold the subscription keeps, for its counts.
    pub fn standing(&self) -> &NestedFoldSubscription<G, Q> {
        &self.standing
    }

    /// Every row the subscription holds, at its current generation: what
    /// a receiver that joins, or joins again, takes before it applies a
    /// batch. Nothing is evaluated.
    pub fn state(&self) -> Result<LevelSnapshot, EvaluationError> {
        Ok(LevelSnapshot {
            query: self.query.clone(),
            generation: self.generation,
            rows: self
                .standing
                .level()?
                .into_iter()
                .map(|(_, row)| row)
                .collect(),
        })
    }

    /// Bring every level up to date and broadcast what changed: the
    /// first poll and the first after one that failed broadcast a
    /// [`LevelSnapshot`], every other a [`LevelBatch`] of the changes, or nothing
    /// when nothing changed.
    pub async fn poll<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> Result<Option<LevelBroadcast>, EvaluationError> {
        if let Err(error) = self.standing.poll(env).await {
            // What the levels noted before the failure is dropped: the
            // next poll that succeeds broadcasts the whole state.
            self.standing.take_levelled();
            if self.started {
                self.reseed = true;
            }
            return Err(error);
        }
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
            return self
                .state()
                .map(|snapshot| Some(LevelBroadcast::Full(snapshot)));
        }
        if changes.is_empty() {
            return Ok(None);
        }
        let from = self.generation;
        self.generation += 1;
        Ok(Some(LevelBroadcast::Changes(LevelBatch {
            query: self.query.clone(),
            from,
            to: self.generation,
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
