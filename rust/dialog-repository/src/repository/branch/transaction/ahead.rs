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
//! commit that changes nothing ends before it reads the record, and one
//! refused may end before any of it.
//!
//! A replica with no remote reads nothing here: every block it lacks it
//! lacks for good.

use std::pin::pin;

use dialog_capability::history::Origin;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{History as _, region_entry};
use dialog_corpus::{Changes, Selector};
use futures_util::future::{Either, select};
use futures_util::{StreamExt as _, join, stream};

use super::batch::{elected_keys, written_keys};
use super::induce::{Dispatch, LOOKUPS, RuleEnv, committed, derives};
use crate::repository::archive::erased;
use crate::repository::source::View;
use crate::rules::Trigger;
use crate::{Index, Routes, Staged};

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
    /// The commit is polled first, so one that waits for nothing reads
    /// nothing here, and its end ends the reads: they are never waited
    /// for, and what one fails with is dropped, since the commit's own
    /// read of the same thing answers for it.
    pub(super) async fn beside<Env: RuleEnv, Commit: Future>(
        self,
        commit: Commit,
        env: &Env,
    ) -> Commit::Output {
        let commit = pin!(commit);
        // Boxed as it is first polled, which most commits never do.
        let reads = pin!(async { Box::pin(self.read(env)).await });
        match select(commit, reads).await {
            Either::Left((landed, _)) => landed,
            Either::Right((_, commit)) => commit.await,
        }
    }

    async fn read<Env: RuleEnv>(&self, env: &Env) {
        let Some(head) = self.view.revision() else {
            return;
        };
        // With no remote to fetch from, nothing here is a round trip.
        if !Routes::of(env).fetches(self.view.subject().did()) {
            return;
        }
        let keys = written_keys(&self.changes, &self.transients);
        let elected = elected_keys(&self.changes);
        let dispatch = Dispatch::resolve(self.view.clone());
        let rules = async {
            join!(
                dispatch.look_up(Trigger::Reads, &keys, env),
                dispatch.look_up(Trigger::On, &keys, env),
                derives(&self.view, &elected, env),
            )
        };
        let record = async {
            self.view
                .history(env)
                .revision_record(&head.version())
                .await
        };
        let count = async {
            if head.region && head.origin() != self.origin {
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
