//! What a commit reads of its line whatever it finds, read beside it.
//!
//! A commit reads one thing after another: whether a rule derives what it
//! writes, which rules read what it writes, the cells it writes, the
//! record of the revision it builds on, and how many revisions that one
//! holds of the commit's origin. None of these depends on another, and all
//! are known before the commit starts. On a replica that holds part of the
//! tree each is a round trip, so [`Ahead`] asks for them at once and the
//! commit finds them held, or joins the request under way.
//!
//! It reads nothing the commit does not read itself, with two exceptions. A
//! commit that writes what is there already ends before it reads the record,
//! and one refused may end before any of it. And an effect the commit saves
//! runs over what stands only where the line did not hold it, which the
//! commit learns on the way: where what it reads begins, and which rules
//! derive it, is asked for either way, for [`PREMISES`] relations at most.
//!
//! It starts when the commit first asks a remote for a block, and not
//! before. A replica that holds what the commit reads, however slowly its
//! own store answers, reads nothing twice, and one with no remote reads
//! nothing here: every block it lacks it lacks for good.

use dialog_capability::history::Origin;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{History as _, region_entry};
use dialog_corpus::{Change, Changes, Entity, Instruction, Selector, Value};
use dialog_query::rule::statement::{Reach, on_entity};
use futures_util::{StreamExt as _, join, stream};
use std::collections::{BTreeMap, BTreeSet};

use super::batch::{elected_keys, written_keys};
use super::induce::lag::arrivals;
use super::induce::{
    Dispatch, Halted, LOOKUPS, Named, OverlayTriggers, Reads, RuleEnv, committed, derives, premises,
};
use crate::placement::{branch_revision_attr, is_channel, is_session};
use crate::repository::archive::erased;
use crate::repository::archive::routes::once_asked;
use crate::repository::branch::session::Composite;
use crate::repository::source::View;
use crate::rules::error::Hydrated;
use crate::rules::{Watch, reads_attr, source_attr};
use crate::{Index, Routes, Select, Staged};

/// An environment that holds anything under this key has its commits read
/// nothing ahead.
#[cfg(test)]
pub(crate) const ALONE: &str = "dialog.test.commit-alone";

/// Of how many relations that the effects a commit saves read, the first
/// facts, and the rules that derive them, are looked up beside it.
const PREMISES: usize = LOOKUPS;

/// The reads of one commit on the line at `view`.
pub(super) struct Ahead<'a> {
    /// The line at the head the commit builds on.
    pub view: View<'a>,
    /// What the commit writes, and what it dispatches.
    pub changes: Staged,
    pub transients: Changes,
    /// The origin the commit's revision is minted under.
    pub origin: Origin,
}

impl Ahead<'_> {
    /// Drive `commit` to its end, with these reads beside it.
    ///
    /// The reads start with the first block the replica asks a remote for
    /// after this is called ([`once_asked`]), and the commit's end ends
    /// them: they are never waited for, and what one fails with is dropped,
    /// since the commit's own read of the same thing answers for it.
    pub(super) async fn beside<Env: RuleEnv, Commit: Future>(
        self,
        commit: Commit,
        env: &Env,
    ) -> Commit::Output {
        // A test compares what a commit reads with this and without.
        #[cfg(test)]
        if env.held(ALONE).is_some() {
            return commit.await;
        }
        // Boxed as it is first polled, which most commits never do.
        let reads = async { Box::pin(self.read(env)).await };
        once_asked(&Routes::of(env), commit, reads).await
    }

    /// Read where the facts begin that the effects the commit saves read, and
    /// which rules derive them: one that is new runs over both. No more than
    /// the first fact of each, however many there are.
    async fn stands<Env: RuleEnv>(&self, env: &Env) {
        let source = source_attr();
        let cache = self.view.rule_cache();
        let logged = self.changes.log().iter();
        let saved = logged.filter_map(|(the, rule, change)| match change {
            Change::Assert(Value::Bytes(body), _) if *the == source => {
                cache.stored(rule, body).ok()
            }
            _ => None,
        });
        let mut read = BTreeSet::new();
        for rule in saved {
            if let Hydrated::Inductive(rule) = rule {
                read.extend(premises(&rule));
            }
            if read.len() >= PREMISES {
                break;
            }
        }
        let read: Vec<_> = read.into_iter().take(PREMISES).collect();
        let keys: Vec<Entity> = read.iter().filter_map(on_entity).collect();
        let mut begins = stream::iter(read)
            .map(async |relation| {
                let facts = Selector::new().the(relation);
                let facts = Select::from_view(self.view.clone(), facts);
                if let Ok(facts) = facts.perform(env).await {
                    let _ = Box::pin(facts).next().await;
                }
            })
            .buffer_unordered(LOOKUPS);
        let begins = async { while begins.next().await.is_some() {} };
        join!(begins, derives(&self.view, &keys, env));
    }

    async fn read<Env: RuleEnv>(&self, env: &Env) {
        let Some(head) = self.view.revision() else {
            return;
        };
        let keys = written_keys(&self.changes, &self.transients);
        let elected = elected_keys(&self.changes);
        let dispatch = Dispatch::resolve(self.view.clone());
        let rules = async {
            join!(
                dispatch.look_up(Watch::Reads, &keys, env),
                dispatch.look_up(Watch::On, &keys, env),
                derives(&self.view, &elected, env),
            )
        };
        // A commit that writes into the session or a channel alone lands
        // nothing here, and mints no revision.
        let durable = |layer| !is_session(layer) && !is_channel(layer);
        let mints = !self.changes.log().is_empty()
            || self
                .changes
                .shares()
                .iter()
                .any(|(layer, _)| durable(layer));
        let record = async {
            if !mints {
                return;
            }
            let _ = self
                .view
                .history(env)
                .revision_record(&head.version())
                .await;
        };
        let count = async {
            if mints && head.region && head.origin() != self.origin {
                let tree = Index::at(self.view.subject(), NodeHash::from(*head.tree.hash()));
                let _ = region_entry(&tree, &self.origin, &erased(env)).await;
            }
        };
        // Named up front: a stream borrowing from the log is not `Send`
        // for every lifetime, as the commit it runs beside has to be.
        let cells: Vec<_> = self
            .changes
            .log()
            .iter()
            .map(|(the, of, change)| {
                let cell = Selector::new().the(the.clone()).of(of.clone());
                match change.elects() {
                    true => cell,
                    false => cell.is(change.value().clone()),
                }
            })
            .collect();
        let cells = async {
            let mut cells = stream::iter(cells)
                .map(|cell| committed(&self.view, cell, env))
                .buffer_unordered(LOOKUPS);
            while cells.next().await.is_some() {}
        };
        let _ = join!(rules, record, count, cells, self.stands(env));
    }
}

/// What the dispatch that closes a sync reads before it evaluates a rule:
/// what entered the primary at `view` and the layers of `reads` since the
/// rules last ran, the rules that arrived with it, and the rules that watch
/// it or the pointer of a layer. The sync knows where all of it lies once
/// it has pulled, and the dispatch reads it after the layers are merged.
///
/// For the blocks alone, so what fails is dropped: the dispatch reads it
/// again and answers for it.
pub(crate) async fn foretell_dispatch<Env: RuleEnv>(view: View<'_>, reads: Reads<'_>, env: &Env) {
    let dispatch = Dispatch::over(view.clone(), reads.composite);
    let written = Changes::new();
    let overlay = OverlayTriggers::default();
    let moved = Reach::Relation(branch_revision_attr());
    // Whatever is stored, since the commit that writes the pointer looks it
    // up to find a layer that does not read.
    let pointer = async {
        let _ = watching(&dispatch, BTreeSet::from([moved.clone()]), &overlay, env).await;
    };
    let entered = async {
        let Ok(arrivals) = arrivals(&view, reads, &written, env).await else {
            return;
        };
        let rows = arrivals.rows.iter().flat_map(|(_, rows)| rows);
        let mut touched = BTreeSet::from([moved.clone()]);
        let mut arrived = BTreeSet::new();
        for row in rows {
            let (Instruction::Assert(fact, _) | Instruction::Retract(fact)) = row;
            touched.insert(Reach::Relation(fact.the.clone()));
            if fact.the == reads_attr() {
                arrived.insert(&fact.of);
            }
        }
        let looking = async {
            for rule in arrived {
                if let Ok(Some(body)) = dispatch.deductive(rule, &Named::new(), &overlay, env).await
                {
                    let concluded = body.conclusion().with().iter();
                    touched.extend(concluded.map(|(_, field)| Reach::of(field.descriptor().the())));
                }
            }
            watching(&dispatch, touched, &overlay, env).await
        };
        let _ = dispatch.where_watched(looking, env).await;
    };
    join!(pointer, entered);
}

/// What every dispatch that closes a sync looks up, whatever the sync
/// brings: whether any rule watches anything, and those that watch the
/// pointer of a layer, at `view` and in the layers of `composite` as they
/// stood before the pull. A leaf the pull does
/// not change is the same block in both trees, so a sync asks for these
/// while the pull waits, and the dispatch finds them held.
///
/// For the blocks alone, as [`foretell_dispatch`] is.
pub(crate) async fn foretell_pointer<Env: RuleEnv>(
    view: View<'_>,
    composite: &Composite,
    env: &Env,
) {
    let dispatch = Dispatch::over(view, composite);
    let moved = BTreeSet::from([Reach::Relation(branch_revision_attr())]);
    let overlay = OverlayTriggers::default();
    // Both to their ends: the dispatch may wait for either.
    let _ = join!(
        dispatch.watches(env),
        watching(&dispatch, moved, &overlay, env),
    );
}

/// Look up the rules that watch `touched`, or what a rule derives of it.
async fn watching<Env: RuleEnv>(
    dispatch: &Dispatch<'_>,
    mut touched: BTreeSet<Reach>,
    overlay: &OverlayTriggers,
    env: &Env,
) -> Result<BTreeMap<Entity, Named>, Halted> {
    let mut derived = BTreeSet::new();
    let keys = dispatch
        .expand_through_deduction(&mut touched, &mut derived, overlay, env)
        .await?;
    dispatch.filed(Watch::On, &keys, overlay, env).await
}
