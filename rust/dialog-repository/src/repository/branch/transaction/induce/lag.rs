//! What entered the branch since its rules last ran.
//!
//! A pull or a raw commit moves the head past the induction watermark, and
//! the next inducing instant catches its rules up over the difference. A
//! durable layer has no head and so no watermark of its own: the primary
//! points at its tree. So the primary at the watermark says which trees each
//! layer was at, and those are compared with the ones it is at now. A layer
//! the primary points where it did is not read.

use std::collections::BTreeSet;

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::tree::fetch_spilled;
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, EntityKey, Fact, Instruction, Key,
    KeyViewConstruct, State,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::Change as TreeChange;
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};

use super::{Dispatch, DurableLayer, OverlayTriggers, Reads, RuleEnv, induction_ignores};
use crate::placement::{branch_tree_attr, memory_layer};
use crate::repository::archive::erased;
use crate::repository::source::{Source, View};
use crate::stack::durable::{
    Local, Pointed, Unread, cell, judge, read_claim, read_failure, tree_named,
};
use crate::{CommitError, Index, TreeEnv, TreeReference};

/// What entered the branch since the last inducing instant.
#[derive(Default)]
pub(super) struct Arrivals<'a> {
    /// The facts that entered (`Assert`) or left (`Retract`) each layer,
    /// the primary first.
    pub(super) rows: Vec<(Entity, Vec<Instruction>)>,
    /// The other trees a layer that moved is pointed at, beside the one it
    /// is read at: two replicas moved it, and no merge has made one tree of
    /// theirs.
    pub(super) beside: Vec<(Entity, Source)>,
    /// The rules of every layer, where this resolved them.
    pub(super) rules: Option<Dispatch<'a>>,
}

/// What entered or left one durable layer, and the lines at the other trees
/// it is pointed at.
type Received = (Vec<Instruction>, Vec<Source>);

/// A durable layer the primary points at another tree than it did.
struct Moved<'d> {
    durable: &'d DurableLayer,
    /// The trees it was pointed at.
    before: Vec<TreeReference>,
}

/// The watermark lag: every fact that entered or left the primary, and
/// each durable layer of `reads`, between the induction watermark and the
/// current head. Empty when the watermark is at the head (the steady
/// state: the previous inducing instant advanced it), and always empty for
/// a snapshot: a snapshot's head moves only through its own transactions,
/// every one of which induces, so nothing can slip past.
///
/// A `None` watermark (this replica has never induced) adopts the
/// current head *without* catch-up: induction is fire-forward: a
/// newly installed rule does not fire retroactively over existing
/// state, and neither does a newly adopted engine over an existing
/// branch. Reserved-namespace facts (`dialog.*` version-control
/// records, which every commit writes) are excluded from the lag, so
/// catching up over N commits stimulates rules with the *data* those
/// commits changed, not their bookkeeping.
///
/// The primary and the layers are read together, so a layer that moved
/// puts none of its reads behind the primary's.
pub(super) async fn arrivals<'a, Env: RuleEnv>(
    view: &View<'a>,
    reads: Reads<'a>,
    changes: &Changes,
    env: &Env,
) -> Result<Arrivals<'a>, CommitError> {
    let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
        return Ok(Arrivals::default());
    };
    let cell = branch.induction_cell();
    cell.resolve().perform(env).await?;
    let Some(watermark) = cell.content() else {
        // Never induced: adopt the head, fire-forward only.
        return Ok(Arrivals::default());
    };
    if watermark.tree == head.tree {
        return Ok(Arrivals::default());
    }
    let archive = ArchiveScope::new(branch.subject());
    let store = erased(env);
    let primary = async {
        difference(&archive, Some(&watermark.tree), &head.tree, store)
            .await
            .map_err(|error| {
                CommitError::Induction(format!("watermark diff: {}", read_failure(&error)))
            })
    };
    let layers = layers(view, reads, changes, &watermark.tree, &archive, env);
    // Boxed, so a commit nothing arrived before does not carry it.
    let (rows, mut arrivals) = Box::pin(try_join(primary, layers)).await?;
    arrivals.rows.insert(0, (memory_layer(), rows));
    Ok(arrivals)
}

/// What entered or left each durable layer of `reads` since the primary
/// was at `watermark`.
///
/// A layer the primary points where it did is not read, and none is where
/// no rule is stored to react: a layer with rival claims may be receiving
/// one, and counts as holding one.
///
/// A layer's trees may be a peer's, and hold blocks this replica cannot
/// fetch, for good or while it is offline. A layer whose trees do not read
/// is passed over and logged, and the commit goes on: what it received
/// fires nothing. A read this replica's own storage failed fails the
/// commit ([`judge`]).
async fn layers<'a, Env: RuleEnv>(
    view: &View<'a>,
    Reads {
        composite,
        durables,
    }: Reads<'a>,
    changes: &Changes,
    watermark: &TreeReference,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Arrivals<'a>, CommitError> {
    let mut arrivals = Arrivals::default();
    if durables.is_empty() {
        return Ok(arrivals);
    }
    let store = erased(env);
    let local = Local(store);
    let moved = try_join_all(durables.iter().map(async |durable| {
        let read = match moved(durable, watermark, archive, store).await {
            Ok(moved) => Ok(moved),
            Err(error) => judge(error, moved(durable, watermark, archive, &local)).await?,
        };
        Ok::<_, CommitError>(read.unwrap_or_else(|why| {
            pass_over(durable, &why);
            None
        }))
    }));
    let (moved, rules) = try_join(moved, Dispatch::over(view.clone(), composite, env)).await?;
    let moved: Vec<Moved<'_>> = moved.into_iter().flatten().collect();
    let react = rules.watches()
        || !OverlayTriggers::scan(changes).on.is_empty()
        || moved
            .iter()
            .any(|moved| !moved.durable.contested.is_empty());
    if react {
        let received = try_join_all(moved.iter().map(async |moved| {
            let read = match received(moved, archive, store).await {
                Ok(received) => Ok(received),
                Err(error) => judge(error, received(moved, archive, &local)).await?,
            };
            Ok::<_, CommitError>(read.unwrap_or_else(|why| {
                pass_over(moved.durable, &why);
                Default::default()
            }))
        }))
        .await?;
        for (moved, (rows, beside)) in moved.iter().zip(received) {
            let layer = &moved.durable.layer;
            arrivals.rows.push((layer.clone(), rows));
            let named = beside.into_iter().map(|source| (layer.clone(), source));
            arrivals.beside.extend(named);
        }
    }
    arrivals.rules = arrivals.beside.is_empty().then_some(rules);
    Ok(arrivals)
}

fn pass_over(durable: &DurableLayer, why: &Unread) {
    tracing::warn!(
        layer = %durable.layer,
        reason = %why.reason,
        "what a durable layer received does not read, and fires no rule"
    );
}

/// The claims of the pointer of `durable` this replica reads.
fn claims(durable: &DurableLayer) -> Vec<Pointed> {
    // A layer standing at a claim this replica cannot read fails what
    // reads it.
    let Some(stands) = &durable.revision else {
        return Vec::new();
    };
    match durable.contested.is_empty() {
        true => Pointed::naming(&durable.layer, stands)
            .into_iter()
            .collect(),
        false => durable.contested.clone(),
    }
}

/// `durable` with the trees `watermark` pointed it at, where a claim of
/// its pointer names another.
async fn moved<'d>(
    durable: &'d DurableLayer,
    watermark: &TreeReference,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Option<Moved<'d>>, CommitError> {
    let claims = claims(durable);
    if claims.is_empty() {
        return Ok(None);
    }
    let pointer = branch_tree_attr();
    let before = cell(archive, watermark, &pointer, &durable.layer, store).await?;
    let before: Vec<TreeReference> = before
        .iter()
        .filter_map(|(value, _)| tree_named(value))
        .collect();
    let moved = claims.iter().any(|claim| !before.contains(&claim.tree));
    Ok(moved.then_some(Moved { durable, before }))
}

/// What entered or left the layer `moved`, and the lines at the other trees
/// it is pointed at, whether they arrived or this replica wrote them.
///
/// A fact has entered when a tree that arrived holds it and no tree the
/// layer was pointed at before does: the merge of two trees brings only
/// what neither held. It has left when a tree the layer was pointed at
/// held it and none it is pointed at now does.
async fn received(
    Moved { durable, before }: &Moved<'_>,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Received, CommitError> {
    let stands = durable.revision.as_ref().map(|revision| &revision.tree);
    let mut beside = Vec::new();
    let mut after = Vec::new();
    let mut kept = false;
    for claim in claims(durable) {
        let known = before.contains(&claim.tree);
        kept |= known;
        if Some(&claim.tree) != stands {
            // A claim that does not read is left as it is, as a merge
            // leaves it.
            let Ok(revision) = read_claim(archive, &claim, store).await? else {
                continue;
            };
            beside.push(durable.view_at(Some(&revision)).to_source());
        }
        if !known {
            after.push(claim.tree);
        }
    }

    let mut entered = Vec::new();
    let mut left: Option<Vec<Fact>> = None;
    for now in &after {
        // A layer pointed nowhere before held nothing.
        let earlier: Vec<Option<&TreeReference>> = match before.is_empty() {
            true => vec![None],
            false => before.iter().map(Some).collect(),
        };
        let differences = earlier
            .into_iter()
            .map(|then| difference(archive, then, now, store));
        let mut every: Option<Vec<Fact>> = None;
        let mut any: Vec<Fact> = Vec::new();
        for rows in try_join_all(differences).await? {
            let mut added = Vec::new();
            for row in rows {
                match row {
                    Instruction::Assert(fact, _) => added.push(fact),
                    Instruction::Retract(fact) => any.push(fact),
                }
            }
            every = Some(match every {
                Some(every) => common(every, &added),
                None => added,
            });
        }
        entered.extend(every.into_iter().flatten());
        left = Some(match left {
            Some(left) => common(left, &any),
            None => any,
        });
    }
    let mut seen = BTreeSet::new();
    entered.retain(|fact| seen.insert(identity(fact)));
    let mut gone = BTreeSet::new();
    let left = left
        .filter(|_| !kept)
        .into_iter()
        .flatten()
        .filter(|fact| gone.insert(identity(fact)));
    let rows = left
        .map(Instruction::Retract)
        .chain(
            entered
                .into_iter()
                .map(|fact| Instruction::Assert(fact, Cardinality::Many)),
        )
        .collect();
    Ok((rows, beside))
}

/// The facts of `facts` that `others` holds.
fn common(facts: Vec<Fact>, others: &[Fact]) -> Vec<Fact> {
    let held: BTreeSet<_> = others.iter().map(identity).collect();
    let mut facts = facts;
    facts.retain(|fact| held.contains(&identity(fact)));
    facts
}

/// What two facts are one by.
fn identity(fact: &Fact) -> (String, String, u8, Vec<u8>) {
    (
        fact.of.to_string(),
        fact.the.to_string(),
        fact.is.data_type().into(),
        fact.is.to_bytes(),
    )
}

/// What differs between the trees `then`, or none, and `now`.
async fn difference(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    store: &dyn TreeEnv,
) -> Result<Vec<Instruction>, CommitError> {
    // Walk the tree diff over the EAV region only: each changed fact
    // surfaces once. Reads load through the env exactly as a select's do:
    // a pulled head's changed paths may reference remote-only blocks.
    let subject = Subject::from(archive.subject().clone());
    // The all-zero hash is read as the empty tree.
    let previous = then.map_or([0; 32], |tree| *tree.hash());
    let previous = Index::at(subject.clone(), NodeHash::from(previous));
    let next = Index::at(subject, NodeHash::from(*now.hash()));

    let scope = vec![
        <EntityKey<Key> as KeyViewConstruct>::min().into_key()
            ..=<EntityKey<Key> as KeyViewConstruct>::max().into_key(),
    ];
    let diff = previous.differentiate_within(&next, &scope, &store, &store);
    let mut diff = Box::pin(diff);

    let mut rows = Vec::new();
    let mut seen = BTreeSet::new();
    while let Some(change) = diff.try_next().await? {
        let (entry, arriving) = match &change {
            TreeChange::Add(entry) => (entry, true),
            TreeChange::Remove(entry) => (entry, false),
        };
        let State::Added(datum) = &entry.value else {
            continue;
        };
        let spilled = match fetch_spilled(&store, archive, &entry.key).await {
            Ok(spilled) => spilled,
            // A claim whose key does not parse, such as one of a value type
            // this release does not know, induces nothing.
            Err(DialogCorpusError::CorruptEntry(reason)) => {
                dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                continue;
            }
            Err(error) => {
                return Err(CommitError::Fact(error));
            }
        };
        let fact = match Fact::from_key_datum_with_value(&entry.key, datum, spilled) {
            Ok(fact) => fact,
            // A claim this replica cannot read yet induces nothing.
            Err(DialogCorpusError::CorruptEntry(reason)) => {
                dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                continue;
            }
            Err(error) => {
                return Err(CommitError::Fact(error));
            }
        };
        if induction_ignores(&fact.the.to_string()) {
            continue;
        }
        if !seen.insert((arriving, identity(&fact))) {
            continue;
        }
        rows.push(if arriving {
            Instruction::Assert(fact, Cardinality::Many)
        } else {
            Instruction::Retract(fact)
        });
    }
    Ok(rows)
}
