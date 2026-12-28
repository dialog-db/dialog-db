//! What was done after a fact that arrived, which an effect the fact runs
//! does not undo.
//!
//! An effect on a stored fact runs on every replica the fact reaches, and
//! where it ran first somebody may have changed what it wrote since. What it
//! does here is as old as the fact it fires on, so in the fact's layer it:
//!
//! - does not write a value that was replaced or taken back in its cell by
//!   the revision that wrote the fact, or a later one;
//! - does not take back a value written after that revision.
//!
//! Any other value it writes as it would for a fact written here: a count
//! over what both replicas hold is a value nobody has written, and a value
//! replaced before the fact is one the fact calls for again.
//!
//! The history of what arrived says what was replaced ([`records`]), so it
//! goes no further back: an edit made here before the pull is not in it. It is
//! read beside the facts that arrived, where any effect is stored at all, and
//! of a small pull it still waits in the root of the tree, which that read
//! loads anyway. Revisions of two layers have no order, so what happened
//! in one layer says nothing of a fact of another.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use std::ops::Range;

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::Version;
use dialog_corpus::merge::history_scope;
use dialog_corpus::{Changes, Datum, Entity, Fact, Key, Relation, State, Value, record_claim};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::Match;
use dialog_query::selection::Standing;
use dialog_search_tree::{Change as TreeChange, Prefetch};
use futures_util::TryStreamExt as _;

use super::trigger::{Stimulus, Trigger};
use crate::placement::{channel_layer, memory_layer};
use crate::stack::durable::standing;
use crate::{CommitError, Index, TreeEnv, TreeReference};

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
    /// When a value of each cell was last replaced or taken back.
    replaced: BTreeMap<Cell, BTreeMap<Hash, Standing>>,
}

impl Later {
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

    /// Add what `other` says of the same layer.
    pub(super) fn absorb(&mut self, other: Later) {
        for (cell, values) in other.replaced {
            for (value, at) in values {
                self.note(&cell, value, &at);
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

    /// Whether the value `is` of the cell was replaced or taken back by the
    /// revision that wrote `cause`, or a later one.
    fn replaced(&self, cause: &Cause, of: &Entity, the: &Relation, is: &Value) -> bool {
        let cell = self.replaced.get(&(of.clone(), the.clone()));
        let at = cell.and_then(|cell| cell.get(&is.to_reference()));
        at.is_some_and(|at| *at >= cause.at)
    }

    /// Note that `value` of `cell` was replaced or taken back `at`.
    fn note(&mut self, cell: &Cell, value: Hash, at: &Standing) {
        let held = self.replaced.entry(cell.clone()).or_default();
        let held = held.entry(value).or_insert_with(|| at.clone());
        if *held < *at {
            *held = at.clone();
        }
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
                self.note(&cell, value, &at);
                continue;
            }
            let claims = covered
                .iter()
                .flat_map(|version| [written.get(version), left.get(version)])
                .flatten()
                .flatten();
            // A value written again over itself stands.
            for (_, was) in claims.filter(|(of, was)| *of == cell && *was != value) {
                self.note(&cell, *was, &at);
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

/// The facts the commands of a round were sent for, by the entity of the
/// command: `None` for one that was sent for what the commit wrote too.
#[derive(Default)]
pub(super) struct Carried(BTreeMap<Entity, Option<Cause>>);

impl Carried {
    /// Note that `commands` were sent for `cause`.
    pub(super) fn note(&mut self, commands: &Changes, cause: Option<&Cause>) {
        let own = commands.iter().map(|(of, ..)| of);
        let layered = commands.iter_in().map(|(_, of, ..)| of);
        for of in own.chain(layered) {
            match self.0.get_mut(of) {
                Some(held) => *held = both(held.take(), cause.cloned()),
                None => {
                    self.0.insert(of.clone(), cause.cloned());
                }
            }
        }
    }
}

/// What an effect is held to: what was done after the facts it fires on.
pub(super) struct Order<'o> {
    /// What was done in each layer something arrived in.
    pub(super) later: &'o BTreeMap<Entity, Later>,
    /// What the commands of the round were sent for.
    pub(super) carried: &'o Carried,
    pub(super) trigger: &'o Trigger,
    pub(super) stimulus: &'o Stimulus,
    /// The rows of `stimulus` that arrived.
    pub(super) arrived: Range<usize>,
    /// Whether a match that no row of `stimulus` is read by fires for what
    /// was in the primary before the commit: its trigger is derived, or the
    /// effect arrived and runs over what holds.
    pub(super) held: bool,
}

impl Order<'_> {
    /// The fact `matched` fires for; `None` where the commit wrote one it
    /// can fire for, or where it is not known.
    pub(super) fn cause(&self, matched: &Match) -> Option<Cause> {
        let rows = self.trigger.read_by(matched, self.stimulus);
        let causes = rows.map(|(at, layer, fact)| {
            if self.arrived.contains(&at) {
                let at = self.later.get(layer)?.at(&fact.of, &fact.the, &fact.is)?;
                let (layer, at) = (layer.clone(), at.clone());
                return Some(Cause { layer, at });
            }
            if *layer == channel_layer() {
                return self.carried.0.get(&fact.of)?.clone();
            }
            None
        });
        if let Some(cause) = causes.reduce(both) {
            return cause;
        }
        let at = self.trigger.stands(matched).filter(|_| self.held)?;
        let layer = memory_layer();
        at.is_versioned().then_some(Cause { layer, at })
    }

    /// Whether the value `is` of the cell was replaced or taken back after
    /// `cause`.
    pub(super) fn replaced_after(
        &self,
        cause: &Cause,
        of: &Entity,
        the: &Relation,
        is: &Value,
    ) -> bool {
        let later = self.later.get(&cause.layer);
        later.is_some_and(|later| later.replaced(cause, of, the, is))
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
        later
            .and_then(|later| later.at(of, the, is))
            .is_some_and(|at| *at > cause.at)
    }
}
