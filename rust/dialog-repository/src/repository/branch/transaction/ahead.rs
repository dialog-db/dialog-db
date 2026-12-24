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
//! It reads nothing the commit does not read itself, with one exception: a
//! commit that writes what is there already ends before it reads the record,
//! and one refused may end before any of it.
//!
//! It starts when the commit first asks a remote for a block, and not
//! before. A replica that holds what the commit reads, however slowly its
//! own store answers, reads nothing twice, and one with no remote reads
//! nothing here: every block it lacks it lacks for good.

use dialog_capability::history::Origin;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{History as _, region_entry};
use dialog_corpus::{Changes, Selector};
use dialog_query::rule::statement::Reach;
use futures_util::future::join_all;
use futures_util::{StreamExt as _, join, stream};
use std::iter::once;

use super::batch::{elected_keys, written_keys};
use super::induce::{Dispatch, LOOKUPS, RuleEnv, committed, derives};
use crate::placement::{branch_revision_attr, is_channel, is_session};
use crate::repository::archive::erased;
use crate::repository::archive::routes::once_asked;
use crate::repository::source::View;
use crate::rules::Watch;
use crate::stack::durable::DurableLayer;
use crate::{Index, Routes, Staged};

/// An environment that holds anything under this key has its commits read
/// nothing ahead.
#[cfg(test)]
pub(crate) const ALONE: &str = "dialog.test.commit-alone";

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
        let _ = join!(rules, record, count, cells);
    }
}

/// Look up the rules that concern the pointer of a stack's layer in the
/// tree of the primary at `primary` and of each of `lines`: what the
/// dispatch that closes a sync starts with, once the sync has merged the
/// layers. For the blocks alone, where the replica may have to fetch them,
/// so what fails is dropped: the dispatch reads them again and answers for
/// it.
pub(crate) async fn foretell_pointing<Env: RuleEnv>(
    primary: View<'_>,
    lines: &[DurableLayer],
    env: &Env,
) {
    if !Routes::of(env).fetches(primary.subject().did()) {
        return;
    }
    let keys = Reach::Relation(branch_revision_attr()).probes();
    let layers = lines
        .iter()
        .map(|line| line.view_at(line.revision.as_ref()));
    let looks = once(primary).chain(layers).map(|view| {
        let keys = &keys;
        async move {
            let dispatch = Dispatch::resolve(view);
            let _ = join!(
                dispatch.look_up(Watch::Reads, keys, env),
                dispatch.look_up(Watch::On, keys, env),
            );
        }
    });
    join_all(looks.collect::<Vec<_>>()).await;
}
