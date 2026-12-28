//! What was done after a fact that arrived, which an effect the fact runs
//! does not undo.
//!
//! An effect on a stored fact runs on every replica the fact reaches, and
//! where it ran first somebody may have changed what it wrote since. What it
//! does here is as old as the fact it fires on, so in the fact's layer it:
//!
//! - does not write a value that was replaced or taken back in its cell by a
//!   later revision than the one that wrote the fact;
//! - does not take back a value written by a later one.
//!
//! The commit it runs in is later than all that arrived. So what the commit
//! writes itself stands as if the effect had run before it: a value it
//! asserts plainly is not replaced, one it takes back is not written again,
//! and one it asserts is not taken back.
//!
//! What the revision that wrote the fact did itself does not count: there an
//! effect runs after the commit's own writes, and here it does too.
//!
//! Any other value it writes as it would for a fact written here: a count
//! over what both replicas hold is a value nobody has written, and a value
//! replaced before the fact is one the fact calls for again.
//!
//! The history of what arrived says what was replaced ([`records`]), so it
//! goes no further back: an edit made here before the pull is not in it.
//! Revisions of two layers have no order, so what happened in one layer says
//! nothing of a fact of another.
//!
//! It lies in other blocks than the facts, so reading it can take a round
//! trip of its own, and mostly nothing asks for it. Nothing is later than a
//! fact of the newest revision that arrived, which the facts that arrived tell
//! ([`Unread::newest`]). So it is read:
//!
//! - beside the facts, or beside what the effects read, where one of the facts
//!   that arrived is older than that ([`Later::asks`]);
//! - otherwise where an effect turns out to do something for an older fact,
//!   such as one that was held already and answers since another left
//!   ([`Order::learn`]).

use std::collections::{BTreeMap, BTreeSet};
use std::iter::once;
use std::mem::take;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Origin, Version, context_in};
use dialog_corpus::merge::history_scope;
use dialog_corpus::{
    Changes, Datum, DialogCorpusError, Entity, Fact, Instruction, Key, Relation, State, Value,
    record_claim,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::Match;
use dialog_query::rule::write::Polarity;
use dialog_query::selection::Standing;
use dialog_search_tree::{Change as TreeChange, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};

use super::WrittenHead;
use super::newer::Before;
use super::trigger::{Rows, Stimulus, Trigger};
use crate::placement::{channel_layer, memory_layer};
use crate::repository::branch::session::{Composite, QueryEnv};
use crate::stack::durable::standing;
use crate::stack::durable::{Local, judge};
use crate::{CommitError, Index, Revision, TreeEnv, TreeReference};

/// When a value of each cell was last replaced or taken back.
type Replaced = BTreeMap<Cell, BTreeMap<Hash, Standing>>;

type Cell = (Entity, Relation);

/// The hash of a value.
type Hash = [u8; 32];

/// What was done to the cells of one layer, and when.
#[derive(Default)]
pub(super) struct Later {
    /// When each fact that arrived was last written.
    written: BTreeMap<Cell, Vec<(Value, Standing)>>,
    /// The facts that left, by the versions they were written at.
    left: BTreeMap<Version, Vec<(Cell, Hash)>>,
    /// The newest revision that arrived and may have written something.
    newest: Option<Standing>,
    /// What the history that was read says.
    replaced: Replaced,
    /// The history that was not.
    unread: Vec<Unread>,
    /// What the commit itself does to each cell.
    own: BTreeMap<Cell, Vec<(Hash, Own)>>,
}

/// The history of one tree since another, not read as no fact that arrived
/// asks for it.
pub(super) struct Unread {
    then: Option<TreeReference>,
    now: TreeReference,
    left: BTreeMap<Version, Vec<(Cell, Hash)>>,
    /// What [`Later::newest`] says of the two trees: the history says nothing
    /// that is later. Where it is not known, any of it may be.
    newest: Option<Standing>,
}

impl Unread {
    /// Whether the history may say something later than `at`.
    fn is_after(&self, at: &Standing) -> bool {
        self.newest.as_ref().is_none_or(|newest| *newest > *at)
    }
}

/// What a commit does with a value of a cell.
#[derive(Clone, Copy, PartialEq)]
enum Own {
    /// It takes the place of the value there.
    Set,
    /// It is added beside the others.
    Added,
    TakenBack,
}

impl Later {
    /// Note what the commit itself writes, `rows` with the layer of each,
    /// where something arrived in that layer.
    pub(super) fn own<'s>(
        later: &mut BTreeMap<Entity, Later>,
        rows: impl Iterator<Item = (&'s Entity, &'s Instruction)>,
    ) {
        if later.is_empty() {
            return;
        }
        for (layer, row) in rows {
            let Some(later) = later.get_mut(layer) else {
                continue;
            };
            let did = match row {
                Instruction::Assert(_, policy) if !policy.elects() => Own::Added,
                Instruction::Assert(..) | Instruction::AssertThrough(..) => Own::Set,
                Instruction::Retract(_) => Own::TakenBack,
            };
            let fact = row.fact();
            let cell = (fact.of.clone(), fact.the.clone());
            let held = later.own.entry(cell).or_default();
            held.push((fact.is.to_reference(), did));
        }
    }

    /// What the commit itself does to the cell.
    fn done(&self, of: &Entity, the: &Relation) -> &[(Hash, Own)] {
        let done = self.own.get(&(of.clone(), the.clone()));
        done.map_or(&[], Vec::as_slice)
    }

    /// Note that `fact`, held as `datum`, entered or left.
    pub(super) fn fact(&mut self, fact: &Fact, datum: &Datum, arriving: bool) {
        let cell = (fact.of.clone(), fact.the.clone());
        if arriving {
            let versions: Vec<_> = datum.versions().copied().collect();
            let at = Standing::new(standing(&versions));
            let held = self.written.entry(cell).or_default();
            held.push((fact.is.clone(), at));
            return;
        }
        let value = fact.is.to_reference();
        for version in datum.versions() {
            let left = self.left.entry(*version).or_default();
            left.push((cell.clone(), value));
        }
    }

    /// Note that a revision of `version` arrived, with whether it is a merge:
    /// one brings together what its parents wrote and replaces nothing.
    /// A peer's record can claim to be one and hide an edit: an effect then
    /// writes over it, which that peer could do itself.
    pub(super) fn revision(&mut self, version: Version, merges: bool) {
        if !merges {
            let at = Some(Standing::new(standing(&[version])));
            self.newest = self.newest.take().max(at);
        }
    }

    /// Whether something may have been done after a fact that arrived, so that
    /// its history is to be read.
    pub(super) fn asks(&self) -> bool {
        let mut written = self.written.values().flatten();
        written.any(|(_, at)| self.newest.as_ref().is_none_or(|newest| *newest > *at))
    }

    /// Leave the history of `now` since `then` for where it is asked for.
    pub(super) fn leaving(&mut self, then: Option<&TreeReference>, now: &TreeReference) {
        self.unread.push(Unread {
            then: then.cloned(),
            now: now.clone(),
            left: take(&mut self.left),
            newest: self.newest.clone(),
        });
    }

    /// Add what `other` says of the same layer.
    pub(super) fn absorb(&mut self, other: Later) {
        self.unread.extend(other.unread);
        for (cell, values) in other.replaced {
            for (value, at) in values {
                note(&mut self.replaced, &cell, value, &at);
            }
        }
        for (cell, values) in other.written {
            self.written.entry(cell).or_default().extend(values);
        }
    }

    /// Add what `said` says of each layer something arrived in.
    pub(super) fn merge(later: &mut BTreeMap<Entity, Later>, said: Vec<(Entity, Later)>) {
        for (layer, said) in said {
            if !said.written.is_empty() {
                later.entry(layer).or_default().absorb(said);
            }
        }
    }

    /// When the fact `is` of the cell that arrived was last written.
    fn at(&self, of: &Entity, the: &Relation, is: &Value) -> Option<&Standing> {
        let values = self.written.get(&(of.clone(), the.clone()))?.iter();
        let same = values.filter(|(value, _)| value.reads_as(is));
        same.map(|(_, at)| at).max()
    }

    /// Whether the commit itself replaces or takes back the value `is` of the
    /// cell.
    fn replaces(&self, of: &Entity, the: &Relation, is: &Value) -> bool {
        let value = is.to_reference();
        let here = |(held, did): &(Hash, Own)| match did {
            Own::Set => *held != value,
            Own::Added => false,
            Own::TakenBack => *held == value,
        };
        self.done(of, the).iter().any(here)
    }

    /// Whether the value `is` of the cell was replaced or taken back by a
    /// later revision than the one that wrote `cause`. `learned` is what the
    /// history left unread says, where it was asked.
    fn replaced(
        &self,
        learned: Option<&Replaced>,
        cause: &Cause,
        of: &Entity,
        the: &Relation,
        is: &Value,
    ) -> bool {
        let value = is.to_reference();
        let cell = (of.clone(), the.clone());
        let mut said = [Some(&self.replaced), learned].into_iter().flatten();
        said.any(|said| {
            let at = said.get(&cell).and_then(|cell| cell.get(&value));
            at.is_some_and(|at| *at > cause.at)
        })
    }

    /// Whether the value `is` of the cell was written by a later revision
    /// than the one that wrote `cause`, or is by the commit.
    fn rewritten(&self, cause: &Cause, of: &Entity, the: &Relation, is: &Value) -> bool {
        let value = is.to_reference();
        let here = |(held, did): &(Hash, Own)| *did != Own::TakenBack && *held == value;
        self.done(of, the).iter().any(here) || self.at(of, the, is).is_some_and(|at| *at > cause.at)
    }

    /// Note what `records`, of the same two trees, say was replaced or
    /// taken back, once every fact is noted.
    ///
    /// A record that replaces a value names the claims it does that to by
    /// their versions alone. What each held is in its own record, or in the
    /// fact that left, where the claim was here before. A record whose key
    /// does not parse says nothing.
    pub(super) fn replacing(&mut self, records: Records) {
        let left = take(&mut self.left);
        records.replaced(&left, &mut self.replaced);
    }
}

/// Note that `value` of `cell` was replaced or taken back `at`.
fn note(replaced: &mut Replaced, cell: &Cell, value: Hash, at: &Standing) {
    let held = replaced.entry(cell.clone()).or_default();
    let held = held.entry(value).or_insert_with(|| at.clone());
    if *held < *at {
        *held = at.clone();
    }
}

impl Records {
    /// Note in `said` what these say was replaced or taken back, where `left`
    /// are the facts that left.
    fn replaced(self, left: &BTreeMap<Version, Vec<(Cell, Hash)>>, said: &mut Replaced) {
        let records = self;
        let replacing = records.covering.iter().filter(|(.., taken)| !taken);
        let covered: BTreeSet<_> = replacing.flat_map(|(_, covered, _)| covered).collect();
        let mut written: BTreeMap<Version, Vec<(Cell, Hash)>> = BTreeMap::new();
        if !covered.is_empty() {
            for (version, of, the, value) in records.asserted.iter().filter_map(record_claim) {
                if covered.contains(&version) {
                    let written = written.entry(version).or_default();
                    written.push(((of, the), value));
                }
            }
        }
        for (key, covered, taken) in &records.covering {
            let Some((version, of, the, value)) = record_claim(key) else {
                continue;
            };
            let cell = (of, the);
            let at = Standing::new(standing(&[version]));
            if *taken {
                note(said, &cell, value, &at);
                continue;
            }
            let claims = covered
                .iter()
                .flat_map(|version| [written.get(version), left.get(version)])
                .flatten()
                .flatten();
            // A value written again over itself stands.
            for (_, was) in claims.filter(|(of, was)| *of == cell && *was != value) {
                note(said, &cell, *was, &at);
            }
        }
    }
}

/// The records one tree holds and another does not.
#[derive(Default)]
pub(super) struct Records {
    /// Those of what was written.
    asserted: Vec<Key>,
    /// Those of what replaced or took back a value, with the versions each
    /// did that to and whether it only took it back.
    covering: Vec<(Key, Vec<Version>, bool)>,
}

impl Records {
    fn take(&mut self, key: Key, state: State<Datum>) {
        let State::Added(datum) = state else {
            return;
        };
        let (taken, covered) = (datum.retraction, datum.supersedes);
        if !covered.is_empty() {
            self.covering.push((key.clone(), covered, taken));
        }
        if !taken {
            self.asserted.push(key);
        }
    }
}

/// The records `now` holds and `then`, or no tree, does not, the nodes of
/// `then` read through `earlier`.
pub(super) async fn records(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    earlier: &dyn TreeEnv,
    store: &dyn TreeEnv,
) -> Result<Records, CommitError> {
    let subject = Subject::from(archive.subject().clone());
    let previous = then.map_or([0; 32], |tree| *tree.hash());
    let previous = Index::at(subject.clone(), NodeHash::from(previous));
    let next = Index::at(subject, NodeHash::from(*now.hash()));
    let [scope, _] = history_scope();
    let scope = [scope];
    let mut records = Records::default();
    let [range] = &scope;
    if let Some(asserted) = next
        .asserted_since(&previous, range, &earlier, &store)
        .await?
    {
        for (key, state) in asserted {
            records.take(Key::from(key), state);
        }
        return Ok(records);
    }
    let diff = previous.differentiate_within_with(&next, &scope, &earlier, &store, Prefetch::Eager);
    let mut diff = Box::pin(diff);
    while let Some(change) = diff.try_next().await? {
        if let TreeChange::Add(entry) = change {
            records.take(entry.key, entry.value);
        }
    }
    Ok(records)
}

/// The fact an effect does something for.
#[derive(Clone)]
pub(super) struct Cause {
    layer: Entity,
    /// Since when it stands.
    at: Standing,
}

impl Cause {
    /// Whether something that stands since `at` was written after it.
    pub(super) fn is_before(&self, at: &Standing) -> bool {
        *at > self.at
    }

    /// Whether a write naming `layer`, or none for the primary, lands beside
    /// the fact.
    pub(super) fn is_of(&self, layer: Option<&Entity>) -> bool {
        match layer {
            Some(layer) => *layer == self.layer,
            None => self.layer == memory_layer(),
        }
    }
}

/// The cause of what both `one` and `other` call for: the newer, and none
/// where one is of this commit or the two have no order.
fn both(one: Option<Cause>, other: Option<Cause>) -> Option<Cause> {
    let (one, other) = (one?, other?);
    (one.layer == other.layer).then(|| match one.at < other.at {
        true => other,
        false => one,
    })
}

/// A value stored, and the fact it was for.
type Stored = (Value, Option<Cause>);

/// The facts a round's effects wrote for, by what they wrote: `None` for
/// what one wrote for the commit's own writes too.
#[derive(Default)]
pub(super) struct Carried {
    /// Whether anything arrived, so that a write can be for it.
    kept: bool,
    /// By the entity of a command sent.
    commands: BTreeMap<Entity, Option<Cause>>,
    /// By the layer and the cell of a fact stored.
    facts: BTreeMap<(Entity, Cell), Vec<Stored>>,
}

impl Carried {
    /// Nothing yet, of a run that something arrived in as `later` says.
    pub(super) fn beside(later: &BTreeMap<Entity, Later>) -> Self {
        Carried {
            kept: !later.is_empty(),
            ..Carried::default()
        }
    }

    /// Note that `commands` were sent for `cause`.
    pub(super) fn sent(&mut self, commands: &Changes, cause: Option<&Cause>) {
        if !self.kept {
            return;
        }
        let own = commands.iter().map(|(of, ..)| of);
        let layered = commands.iter_in().map(|(_, of, ..)| of);
        for of in own.chain(layered) {
            match self.commands.get_mut(of) {
                Some(held) => *held = both(held.take(), cause.cloned()),
                None => {
                    self.commands.insert(of.clone(), cause.cloned());
                }
            }
        }
    }

    /// Note that `is` was written into `layer`, or none for the primary, for
    /// `cause`.
    pub(super) fn stored(
        &mut self,
        layer: Option<&Entity>,
        (of, the, is): (&Entity, &Relation, &Value),
        cause: Option<&Cause>,
    ) {
        if !self.kept {
            return;
        }
        let layer = layer.cloned().unwrap_or_else(memory_layer);
        let cell = (of.clone(), the.clone());
        let held = self.facts.entry((layer, cell)).or_default();
        match held.iter_mut().find(|(value, _)| value == is) {
            Some((_, held)) => *held = both(held.take(), cause.cloned()),
            None => held.push((is.clone(), cause.cloned())),
        }
    }

    /// What `fact`, which the last round wrote into `layer`, was for.
    fn of(&self, layer: &Entity, fact: &Fact) -> Option<Cause> {
        if *layer == channel_layer() {
            return self.commands.get(&fact.of)?.clone();
        }
        let cell = (fact.of.clone(), fact.the.clone());
        let mut held = self.facts.get(&(layer.clone(), cell))?.iter();
        held.find(|(value, _)| *value == fact.is)?.1.clone()
    }
}

/// Which rows of a derived trigger the commit's own writes did not bring:
/// those an effect fires on for what arrived.
pub(super) enum Brought<'o> {
    /// None, or it is not known: the commit installs the effect itself, or
    /// what it runs for is what the last round wrote.
    Unknown,
    /// Every one: the commit's own writes do not reach the trigger.
    All,
    /// Those the state without the commit's own writes holds, which are read
    /// where a firing asks.
    Of(Box<QueryEnv<'o>>, OnceLock<Rows>),
}

/// What the history [`Unread`] says of each layer an effect asked it for, for
/// the effects after it.
pub(super) struct History<'o> {
    archive: ArchiveScope,
    store: &'o dyn TreeEnv,
    learned: Mutex<BTreeMap<Entity, Replaced>>,
    /// Who wrote into each layer an old fact was looked for in.
    origins: Mutex<BTreeMap<Entity, Arc<Vec<Origin>>>>,
}

impl<'o> History<'o> {
    pub(super) fn new(archive: ArchiveScope, store: &'o dyn TreeEnv) -> Self {
        History {
            archive,
            store,
            learned: Mutex::default(),
            origins: Mutex::default(),
        }
    }
}

/// What an effect is held to: what was done after the facts it fires on.
pub(super) struct Order<'o> {
    /// What was done in each layer something arrived in.
    pub(super) later: &'o BTreeMap<Entity, Later>,
    pub(super) history: &'o History<'o>,
    /// What the writes of the last round were for.
    pub(super) carried: &'o Carried,
    pub(super) trigger: &'o Trigger,
    pub(super) stimulus: &'o Stimulus,
    /// The rows of `stimulus` that arrived.
    pub(super) arrived: Range<usize>,
    pub(super) brought: Brought<'o>,
    /// The state without what arrived.
    pub(super) before: Before<'o>,
    /// The layer of each revision something arrived by, where the branch has
    /// more than one: see [`layers`].
    pub(super) layers: Option<&'o OnceLock<Layers>>,
}

/// The layer of each revision something arrived by; `None` for one that is
/// of several.
pub(super) type Layers = BTreeMap<Standing, Option<Entity>>;

/// The [`Layers`] of what `later` says arrived.
fn layers(later: &BTreeMap<Entity, Later>) -> Layers {
    let mut layers = Layers::new();
    for (layer, later) in later {
        for (_, at) in later.written.values().flatten() {
            let held = layers.entry(at.clone());
            let held = held.or_insert_with(|| Some(layer.clone()));
            if held.as_ref() != Some(layer) {
                *held = None;
            }
        }
    }
    layers
}

/// What a match fires for.
enum Fired {
    For(Cause),
    /// A fact from before what arrived, that has stood so since, of a layer
    /// that is not known.
    Old(Standing),
    /// A write of the commit, or it is not known.
    Unknown,
}

/// What `locally` reads where `error` met a tree of `layer`. A durable layer
/// that does not read is named, so an effect waits for it.
async fn unread<T>(
    layer: &Entity,
    tree: &TreeReference,
    error: CommitError,
    locally: impl Future<Output = Result<T, CommitError>>,
) -> Result<T, CommitError> {
    if *layer == memory_layer() {
        return Err(error);
    }
    judge(error, locally).await?.map_err(|why| {
        CommitError::Fact(DialogCorpusError::UnreadLayer {
            layer: layer.clone(),
            tree: tree.to_string(),
            reason: why.reason,
        })
    })
}

/// The head of `layer` as `composite` holds it.
fn head_of<'c>(composite: &'c Composite, layer: &Entity) -> Option<&'c Revision> {
    let mut lines = composite.sources.iter().zip(&composite.names);
    let line = lines.find(|(_, name)| match name {
        Some(name) => name == layer,
        None => *layer == memory_layer(),
    });
    line.and_then(|(line, _)| line.revision())
}

/// Who wrote into `layer` as `composite` holds it, by what its tree says.
pub(super) async fn writers(
    archive: &ArchiveScope,
    composite: &Composite,
    layer: &Entity,
    store: &dyn TreeEnv,
) -> Result<Vec<Origin>, CommitError> {
    let Some(head) = head_of(composite, layer) else {
        return Ok(Vec::new());
    };
    let read = async |store: &dyn TreeEnv| {
        let subject = Subject::from(archive.subject().clone());
        let tree = Index::at(subject, NodeHash::from(*head.tree.hash()));
        Ok::<_, CommitError>(context_in(&tree, &store).await?)
    };
    let context = match read(store).await {
        Ok(context) => context,
        Err(error) => unread(layer, &head.tree, error, read(&Local(store))).await?,
    };
    let origins = context.iter().map(|(origin, _)| *origin);
    Ok(origins.chain(once(head.origin())).collect())
}

impl Order<'_> {
    /// Whether a row of `stimulus` is one `matched` fires on.
    pub(super) fn is_told(&self, matched: &Match) -> bool {
        self.trigger
            .read_by(matched, self.stimulus)
            .next()
            .is_some()
    }

    /// The fact each of `matches` fires for, by what it writes into `heads`;
    /// `None` where the commit wrote one it can fire for, or where it is not
    /// known. The history of what was done after each has been asked.
    pub(super) async fn causes(
        &self,
        matches: &[Match],
        heads: &[Result<WrittenHead, CommitError>],
    ) -> Result<Vec<Option<Cause>>, CommitError> {
        let mut causes = Vec::with_capacity(matches.len());
        let mut asked = Vec::new();
        // The facts from before what arrived, and each layer a match of one
        // writes into, where an edit may be newer.
        let mut sought: Vec<(usize, Cause)> = Vec::new();
        for (at, (matched, head)) in matches.iter().zip(heads).enumerate() {
            let cause = self.cause(matched);
            let asserts = head.iter().flatten().filter_map(|(polarity, .., layer)| {
                (*polarity == Polarity::Assert).then_some(layer.as_ref())
            });
            // The head of a layer says who wrote it, and mostly the fact too.
            let cause = match cause {
                Fired::Old(at) => match self.later.keys().find(|layer| self.is_by_head(layer, &at))
                {
                    Some(layer) => Fired::For(Cause {
                        layer: layer.clone(),
                        at,
                    }),
                    None => Fired::Old(at),
                },
                cause => cause,
            };
            match &cause {
                Fired::For(cause) => {
                    let mut asserts = asserts;
                    if asserts.any(|layer| cause.is_of(layer)) {
                        asked.push(cause.clone());
                    }
                }
                Fired::Old(stands) => {
                    let layers: BTreeSet<Entity> = asserts
                        .map(|layer| layer.cloned().unwrap_or_else(memory_layer))
                        .filter(|layer| self.later.contains_key(layer))
                        .collect();
                    sought.extend(layers.into_iter().map(|layer| {
                        let stands = stands.clone();
                        (at, Cause { layer, at: stands })
                    }));
                }
                Fired::Unknown => {}
            }
            causes.push(match cause {
                Fired::For(cause) => Some(cause),
                _ => None,
            });
        }
        // What asks reads both together, so neither waits for the other.
        asked.extend(sought.iter().map(|(_, cause)| cause.clone()));
        if !asked.is_empty() {
            let places = sought.iter().map(|(_, cause)| &cause.layer).collect();
            // Boxed, so a firing nothing asks for does not carry the reads.
            let read = Box::pin(try_join(self.learn(&asked), self.search(places)));
            let ((), ()) = read.await?;
        }
        let origins = self.history.origins.lock().expect("history lock");
        let mut found: BTreeMap<usize, Vec<Cause>> = BTreeMap::new();
        for (at, cause) in sought {
            let mut origins = origins
                .get(&cause.layer)
                .into_iter()
                .flat_map(|it| it.iter());
            if origins.any(|origin| cause.at.is_by(origin)) {
                found.entry(at).or_default().push(cause);
            }
        }
        for (at, mut found) in found {
            // One found in two layers is of neither for certain.
            if found.len() == 1 {
                causes[at] = found.pop();
            }
        }
        Ok(causes)
    }

    /// Whether who wrote the head of `layer` wrote what stands since `at`.
    fn is_by_head(&self, layer: &Entity, at: &Standing) -> bool {
        let head = head_of(self.before.composite, layer);
        head.is_some_and(|head| at.is_by(&head.origin()))
    }

    /// Read who wrote into each of `layers`, as it stands.
    async fn search(&self, mut layers: BTreeSet<&Entity>) -> Result<(), CommitError> {
        {
            let known = self.history.origins.lock().expect("history lock");
            layers.retain(|layer| !known.contains_key(*layer));
        }
        let History { archive, store, .. } = self.history;
        let read = layers.into_iter().map(async |layer| {
            let origins = writers(archive, self.before.composite, layer, *store).await?;
            let mut known = self.history.origins.lock().expect("history lock");
            known.insert(layer.clone(), Arc::new(origins));
            Ok::<_, CommitError>(())
        });
        try_join_all(read).await?;
        Ok(())
    }

    fn cause(&self, matched: &Match) -> Fired {
        let rows = self.trigger.read_by(matched, self.stimulus);
        let causes = rows.map(|(at, layer, fact)| {
            if self.arrived.contains(&at) {
                let at = self.later.get(layer)?.at(&fact.of, &fact.the, &fact.is)?;
                let (layer, at) = (layer.clone(), at.clone());
                return Some(Cause { layer, at });
            }
            self.carried.of(layer, fact)
        });
        if let Some(cause) = causes.reduce(both) {
            return match cause {
                Some(cause) => Fired::For(self.completed(cause, matched)),
                None => Fired::Unknown,
            };
        }
        let brought = match &self.brought {
            Brought::Unknown => false,
            Brought::All => true,
            Brought::Of(_, rows) => rows
                .get()
                .is_some_and(|rows| self.trigger.is_among(matched, rows)),
        };
        // It is as old as the newest fact it is concluded from.
        let stands = self.trigger.stands(matched);
        let Some(at) = stands.filter(|at| brought && at.is_versioned()) else {
            return Fired::Unknown;
        };
        let layer = match self.layers {
            None => memory_layer(),
            Some(held) => match held.get_or_init(|| layers(self.later)).get(&at) {
                Some(Some(layer)) => layer.clone(),
                Some(None) => return Fired::Unknown,
                None => return Fired::Old(at),
            },
        };
        Fired::For(Cause { layer, at })
    }

    /// `cause`, a fact that arrived and `matched` reads, or the fact here
    /// beside it that is newer: a match is as old as the newest of the facts
    /// it fires on. Where the branch has several layers the two may have no
    /// order, and it is the one that arrived.
    fn completed(&self, cause: Cause, matched: &Match) -> Cause {
        let newer = self
            .trigger
            .is_several()
            .then(|| self.trigger.stands(matched))
            .flatten()
            .filter(|at| self.layers.is_none() && at.is_versioned() && *at > cause.at);
        match newer {
            Some(at) => Cause { at, ..cause },
            None => cause,
        }
    }

    /// Read the history that was left unread where it may say that something
    /// was done after one of `causes`: of each layer together.
    ///
    /// Where that of a durable layer does not read, it fails as any read of
    /// the layer does, and the effect waits for it. Where it is damaged here,
    /// or the store fails, it fails with that.
    async fn learn(&self, causes: &[Cause]) -> Result<(), CommitError> {
        let asked = causes.iter().filter(|cause| self.asks(cause));
        let layers: BTreeSet<&Entity> = asked.map(|cause| &cause.layer).collect();
        let read = layers.into_iter().map(|layer| self.learn_of(layer));
        try_join_all(read).await?;
        Ok(())
    }

    /// Whether history that was left unread may say that something was done
    /// after `cause`.
    fn asks(&self, cause: &Cause) -> bool {
        let later = self.later.get(&cause.layer);
        let unread = later.into_iter().flat_map(|later| &later.unread);
        let mut newer = unread.filter(|unread| unread.is_after(&cause.at));
        let learned = &self.history.learned;
        newer.next().is_some()
            && !learned
                .lock()
                .expect("history lock")
                .contains_key(&cause.layer)
    }

    async fn learn_of(&self, layer: &Entity) -> Result<(), CommitError> {
        let History {
            archive,
            store,
            learned,
            ..
        } = self.history;
        let Some(later) = self.later.get(layer) else {
            return Ok(());
        };
        let read = later.unread.iter().map(async |left| {
            let (then, now) = (left.then.as_ref(), &left.now);
            match Box::pin(records(archive, then, now, store, store)).await {
                Ok(read) => Ok(read),
                Err(error) => {
                    let local = Local(*store);
                    let locally = Box::pin(records(archive, then, now, &local, &local));
                    unread(layer, now, error, locally).await
                }
            }
        });
        let read = try_join_all(read).await?;
        let mut said = Replaced::new();
        for (read, unread) in read.into_iter().zip(&later.unread) {
            read.replaced(&unread.left, &mut said);
        }
        let mut learned = learned.lock().expect("history lock");
        learned.insert(layer.clone(), said);
        Ok(())
    }

    /// Whether the commit itself replaces or takes back the value `is` of the
    /// cell, in the layer of `cause`.
    pub(super) fn replaced_here(
        &self,
        cause: &Cause,
        of: &Entity,
        the: &Relation,
        is: &Value,
    ) -> bool {
        let later = self.later.get(&cause.layer);
        later.is_some_and(|later| later.replaces(of, the, is))
    }

    /// Whether the value `is` of the cell was replaced or taken back after
    /// `cause`, before the commit. The history of it has been asked
    /// ([`learn`](Self::learn)).
    pub(super) fn replaced_after(
        &self,
        cause: &Cause,
        of: &Entity,
        the: &Relation,
        is: &Value,
    ) -> bool {
        let later = self.later.get(&cause.layer);
        let learned = self.history.learned.lock().expect("history lock");
        let learned = learned.get(&cause.layer);
        later.is_some_and(|later| later.replaced(learned, cause, of, the, is))
    }

    /// Whether the value `is` of the cell was written after `cause`.
    pub(super) fn written_after(
        &self,
        cause: &Cause,
        of: &Entity,
        the: &Relation,
        is: &Value,
    ) -> bool {
        let later = self.later.get(&cause.layer);
        later.is_some_and(|later| later.rewritten(cause, of, the, is))
    }
}
