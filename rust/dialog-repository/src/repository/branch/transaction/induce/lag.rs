//! What entered the branch since its rules last ran.
//!
//! A pull or a raw commit moves the head past the induction watermark, and
//! the next inducing instant catches its rules up over the difference. A
//! durable layer has no head and so no watermark of its own: the primary
//! points at its tree. So the primary's difference says which layers moved
//! and from which trees, and each of those is compared with the tree the
//! layer is at now. A layer the primary points where it did is not read.

use std::collections::BTreeSet;
use std::mem::take;

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::tree::fetch_spilled;
use dialog_corpus::{
    Cardinality, DialogCorpusError, Entity, EntityKey, Fact, Instruction, Key, KeyViewConstruct,
    State, Value,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::Change as TreeChange;
use futures_util::TryStreamExt as _;
use futures_util::future::try_join_all;

use super::{DurableLayer, RuleEnv, induction_ignores};
use crate::placement::{branch_tree_attr, tree_value};
use crate::repository::archive::erased;
use crate::repository::source::{Source, View};
use crate::stack::durable::{Local, Pointed, judge, read_claim, read_failure, tree_named};
use crate::{CommitError, Index, TreeEnv, TreeReference};

/// What entered the durable layers since the last inducing instant.
#[derive(Default)]
pub(super) struct Arrivals {
    /// The facts that entered (`Assert`) or left (`Retract`) each layer.
    pub(super) rows: Vec<(Entity, Vec<Instruction>)>,
    /// The trees that arrived for a layer beside the one it is read at:
    /// two replicas moved it, and no merge has made one tree of theirs.
    pub(super) beside: Vec<(Entity, Source)>,
}

/// The watermark lag: what differs between the primary at the induction
/// watermark and at the head: facts, and the trees it pointed each layer
/// at.
#[derive(Default)]
pub(super) struct Lag {
    rows: Vec<Instruction>,
    pointed: Vec<Fact>,
    unpointed: Vec<Fact>,
}

impl Lag {
    /// The lag of the primary: every fact that entered or left it between
    /// the induction watermark and the current head. Empty when the
    /// watermark is at the head (the steady state: the previous inducing
    /// instant advanced it), and always empty for a snapshot: a snapshot's
    /// head moves only through its own transactions, every one of which
    /// induces, so nothing can slip past.
    ///
    /// A `None` watermark (this replica has never induced) adopts the
    /// current head *without* catch-up: induction is fire-forward: a
    /// newly installed rule does not fire retroactively over existing
    /// state, and neither does a newly adopted engine over an existing
    /// branch. Reserved-namespace facts (`dialog.*` version-control
    /// records, which every commit writes) are excluded from the lag, so
    /// catching up over N commits stimulates rules with the *data* those
    /// commits changed, not their bookkeeping.
    pub(super) async fn of<Env: RuleEnv>(view: &View<'_>, env: &Env) -> Result<Lag, CommitError> {
        let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
            return Ok(Lag::default());
        };
        let cell = branch.induction_cell();
        cell.resolve().perform(env).await?;
        match cell.content() {
            Some(watermark) if watermark.tree != head.tree => {
                let archive = ArchiveScope::new(branch.subject());
                difference(&archive, Some(&watermark.tree), &head.tree, erased(env))
                    .await
                    .map_err(|error| {
                        CommitError::Induction(format!("watermark diff: {}", read_failure(&error)))
                    })
            }
            // Never induced: adopt the head, fire-forward only.
            _ => Ok(Lag::default()),
        }
    }

    /// The primary's facts that entered (`Assert`) or left (`Retract`) it.
    pub(super) fn take_rows(&mut self) -> Vec<Instruction> {
        take(&mut self.rows)
    }

    /// Whether the primary points one of `durables` at another tree.
    pub(super) fn moves(&self, durables: &[DurableLayer]) -> bool {
        self.pointed
            .iter()
            .any(|fact| durables.iter().any(|durable| durable.layer == fact.of))
    }

    /// What entered or left each of `durables` as the primary moved.
    ///
    /// A layer's trees may be a peer's, and hold blocks this replica
    /// cannot fetch, for good or while it is offline. A layer whose trees
    /// do not read is passed over and logged, and the commit goes on: what
    /// it received fires nothing. A read this replica's own storage failed
    /// fails the commit ([`judge`]).
    pub(super) async fn layers<Env: RuleEnv>(
        &self,
        view: &View<'_>,
        durables: &[DurableLayer],
        env: &Env,
    ) -> Result<Arrivals, CommitError> {
        let archive = ArchiveScope::new(view.subject());
        let store = erased(env);
        let layers = durables.iter().map(async |durable| {
            let error = match layer_arrivals(durable, self, &archive, store).await {
                Ok(arrived) => return Ok(arrived),
                Err(error) => error,
            };
            let local = Local(store);
            let locally = layer_arrivals(durable, self, &archive, &local);
            judge(error, locally).await.map(|read| {
                read.unwrap_or_else(|why| {
                    tracing::warn!(
                        layer = %durable.layer,
                        reason = %why.reason,
                        "what a durable layer received does not read, and fires no rule"
                    );
                    Default::default()
                })
            })
        });
        let layers = try_join_all(layers).await?;
        let mut arrivals = Arrivals::default();
        for (durable, (rows, beside)) in durables.iter().zip(layers) {
            arrivals.rows.push((durable.layer.clone(), rows));
            let named = beside
                .into_iter()
                .map(|source| (durable.layer.clone(), source));
            arrivals.beside.extend(named);
        }
        Ok(arrivals)
    }
}

/// What entered or left `durable` as the primary moved by `moved`, and the
/// lines at the trees that arrived beside the one it is read at.
///
/// A fact has entered when a tree that arrived holds it and no tree the
/// layer was pointed at before does: the merge of two trees brings only
/// what neither held. It has left when a tree the layer was pointed at
/// held it and none it is pointed at now does.
async fn layer_arrivals(
    durable: &DurableLayer,
    moved: &Lag,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<(Vec<Instruction>, Vec<Source>), CommitError> {
    let mut beside = Vec::new();
    let of = |facts: &[Fact]| -> Vec<Value> {
        let facts = facts.iter().filter(|fact| fact.of == durable.layer);
        facts.map(|fact| fact.is.clone()).collect()
    };
    let arrived = of(&moved.pointed);
    // A layer standing at a claim this replica cannot read fails what
    // reads it.
    let Some(stands) = &durable.revision else {
        return Ok((Vec::new(), beside));
    };
    if arrived.is_empty() {
        return Ok((Vec::new(), beside));
    }
    let mut before: Vec<TreeReference> =
        of(&moved.unpointed).iter().filter_map(tree_named).collect();
    let mut after = Vec::new();
    let mut kept = false;
    let standing = Pointed::naming(&durable.layer, stands);
    let claims = match durable.contested.is_empty() {
        true => standing.iter().collect::<Vec<_>>(),
        false => durable.contested.iter().collect(),
    };
    for claim in claims {
        if !arrived.contains(&tree_value(&claim.tree)) {
            before.push(claim.tree.clone());
            kept = true;
            continue;
        }
        if claim.tree != stands.tree {
            // A claim that does not read is left as it is, as a merge
            // leaves it.
            let Ok(revision) = read_claim(archive, claim, store).await? else {
                continue;
            };
            beside.push(durable.view_at(Some(&revision)).to_source());
        }
        after.push(claim.tree.clone());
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
        for difference in try_join_all(differences).await? {
            let mut added = Vec::new();
            for row in difference.rows {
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
) -> Result<Lag, CommitError> {
    // Walk the tree diff over the EAV region only: each changed fact
    // surfaces once. Reads load through the env exactly as a select's do:
    // a pulled head's changed paths may reference remote-only blocks.
    let subject = Subject::from(archive.subject().clone());
    // The all-zero hash is read as the empty tree.
    let previous = then.map_or([0; 32], |tree| *tree.hash());
    let previous = Index::at(subject.clone(), NodeHash::from(previous));
    let next = Index::at(subject, NodeHash::from(*now.hash()));
    let pointer = branch_tree_attr();

    let scope = vec![
        <EntityKey<Key> as KeyViewConstruct>::min().into_key()
            ..=<EntityKey<Key> as KeyViewConstruct>::max().into_key(),
    ];
    let diff = previous.differentiate_within(&next, &scope, &store, &store);
    let mut diff = Box::pin(diff);

    let mut moved = Lag::default();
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
        if fact.the == pointer {
            match arriving {
                true => moved.pointed.push(fact),
                false => moved.unpointed.push(fact),
            }
            continue;
        }
        if induction_ignores(&fact.the.to_string()) {
            continue;
        }
        if !seen.insert((arriving, identity(&fact))) {
            continue;
        }
        moved.rows.push(if arriving {
            Instruction::Assert(fact, Cardinality::Many)
        } else {
            Instruction::Retract(fact)
        });
    }
    Ok(moved)
}
