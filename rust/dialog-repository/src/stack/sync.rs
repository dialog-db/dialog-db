//! Syncing a stack: the primary pulled and pushed, and the trees it
//! points its durable layers at carried with it.

use std::collections::HashMap;

use dialog_capability::{Fork, Provider};
use dialog_corpus::{Changes, Entity};
use dialog_effects::archive::{Get, Put};
use dialog_effects::blob::{Import as BlobImport, Read as BlobRead};
use dialog_effects::memory::Publish;
use dialog_network::Served;
use futures_util::future::{join, join_all};
use futures_util::{StreamExt as _, stream};
use std::sync::Arc;
use thiserror::Error;

use crate::hydrate::fetch_from;
use crate::repository::branch::resolve::resolve;
use crate::repository::branch::transaction::probe_lines;
use crate::routes::route_of;
use crate::stack::durable::{Durables, Pinned, merge};
use crate::stack::invoke::MAX_RERUNS;

use crate::{
    Branch, CommitError, Download, PublishError, PullEnv, PullError, PushError, RemoteSite,
    ResolveUpstreamsError, Revision, Stack, StackEnv, Upstream,
};

/// How many layers a sync merges at once. A peer may declare any number of
/// them, and each merge holds what it reads until it ends.
const MERGED_TOGETHER: usize = 32;

/// Ask the remotes `primary` pulls from, and no other, for what its effects wait
/// for, all of it at once, so that it is held here. What does not come is left:
/// the effects go on waiting for it.
async fn ask_lacking<Env: SyncEnv>(
    primary: &Branch,
    durables: &Durables,
    from: &[Upstream],
    env: &Env,
) {
    let head = primary.revision();
    let owed = primary.owed();
    let owed = owed.beside(primary.induction_cell(), head.as_ref(), env);
    let Ok(Some((_, owes))) = owed.await else {
        return;
    };
    let marks = owes.behind.iter().flat_map(|behind| &behind.marks);
    let lacks = marks.filter_map(|mark| mark.lacks.as_deref());
    let blocks = lacks.flat_map(|lack| &lack.blocks);
    // Once each, however many effects wait for it.
    let blocks: HashMap<_, _> = blocks.map(|it| (&it.block, it.value)).collect();
    let archive = durables.archive();
    let routes = from.iter().filter_map(|it| route_of(&it.fallback()));
    let routes: Vec<_> = routes.collect();
    let blocks = blocks.into_iter();
    let blocks = blocks.map(|(block, value)| fetch_from(env, &routes, &archive, block, value));
    join_all(blocks).await;
}

/// What [`Stack::sync`] needs of its environment: what a stack's
/// dispatch needs, and what a pull and a push need.
pub trait SyncEnv:
    StackEnv
    + PullEnv
    + Provider<Fork<RemoteSite, Get>>
    + Provider<Fork<RemoteSite, Put>>
    + Provider<Fork<RemoteSite, Publish>>
    + Provider<Fork<RemoteSite, BlobImport>>
    + Provider<Fork<RemoteSite, BlobRead>>
{
}

impl<T> SyncEnv for T where
    T: StackEnv
        + PullEnv
        + Provider<Fork<RemoteSite, Get>>
        + Provider<Fork<RemoteSite, Put>>
        + Provider<Fork<RemoteSite, Publish>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + Provider<Fork<RemoteSite, BlobRead>>
{
}

/// Why a [`Stack::sync`] stopped.
#[derive(Error, Debug)]
pub enum SyncError {
    /// The primary's upstreams could not be resolved.
    #[error(transparent)]
    Upstreams(#[from] ResolveUpstreamsError),
    /// Pulling the primary, or the trees it points the durable layers at,
    /// failed. The primary stays where it was.
    #[error(transparent)]
    Pull(#[from] PullError),
    /// Merging a durable layer two replicas moved, or recording in the
    /// primary where it stands, failed.
    #[error(transparent)]
    Commit(#[from] CommitError),
    /// Pushing the primary, or the trees it points the durable layers at,
    /// failed. What was pushed before it stays pushed.
    #[error(transparent)]
    Push(#[from] PushError),
}

/// Command syncing a [`Stack`]. Built by [`Stack::sync`]; run with
/// [`perform`](Self::perform).
pub struct SyncStack<'a> {
    stack: &'a Stack,
    download: Download,
}

impl Stack {
    /// Pull and push the primary, with the trees it points the durable
    /// layers at, bringing local what `download` names of the head a pull
    /// adopts and of every tree that head points a durable layer at (see
    /// [`Branch::pull`](crate::Branch::pull)). A durable layer has no
    /// head and no upstreams of its own: the primary's carry it. A memory
    /// layer is not synced.
    ///
    /// The pull downloads the pointed trees before the primary's head
    /// moves, so a replica that goes offline after it reads every layer.
    /// When the pull merged two primaries that each moved a durable
    /// layer, the primary's pointer cells hold a claim of each, and
    /// `last` would pick one: instead the revisions they name are merged
    /// as a branch pull merges two heads (see `durable::merge`), so every
    /// replica, whatever order it syncs in, ends with the layer at one
    /// revision electing in each cell what the cardinality-one election
    /// picks of the claims written, and the primary is pointed at the
    /// merged revision alone, as a dispatch through the stack. Claims a
    /// plain pull left standing are merged the same way, whether or not
    /// this sync's pull brings anything. An older claim this replica
    /// cannot read is left as it is, and the merged pointer written
    /// beside it. A commit that lands while the layers are merged is
    /// kept: they are merged again at the head it left. A layer whose
    /// newest claim it cannot read stands at that claim: nothing is
    /// merged or pointed at for it, no older revision of it included, and
    /// a read or a write that takes it fails until the claim reads. Every
    /// claim is read again as the
    /// sync begins, one whose tree was found not to read through
    /// included.
    ///
    /// The pull follows `download` for the head and for every tree it
    /// points a layer at: a tree it cannot bring fails the sync with
    /// [`PullError::Unbrought`] before anything moves. A sync whose pull
    /// landed and whose push is refused fails with the push's error
    /// ([`SyncError::Push`]): what the pull brought stays local, and
    /// nothing of the refused push is published.
    /// The push uploads the pointed trees before the primary's
    /// head, so a replica that pulls the head finds every tree it points
    /// at upstream.
    ///
    /// A pull that lands some upstreams and not others fails the sync
    /// with [`PullError::Partial`], once the stack has read the layers
    /// where the head it left points them: the next dispatch builds on
    /// that head.
    ///
    /// After the pull, and again after the push, the stack records
    /// where every layer stands that stands somewhere other than it last
    /// recorded (the primary, whose `dialog.branch/revision` the branch
    /// metadata reads in `session:`, a memory layer's
    /// `dialog.layer/revision` row there), as a dispatch does once it
    /// publishes, and only those: the dispatch that writes a merged
    /// pointer records them, and with none to write but a layer the pull
    /// moved, an empty dispatch does. Each such dispatch takes the moved
    /// rows as its stimulus, so a rule premised on the primary's
    /// `dialog.branch/revision` fires when a pull moved the primary, as it
    /// fires when a commit did. A sync after which no layer stands
    /// anywhere new dispatches nothing and writes nothing into
    /// `session:`.
    pub fn sync(&self, download: Download) -> SyncStack<'_> {
        SyncStack {
            stack: self,
            download,
        }
    }
}

impl SyncStack<'_> {
    /// Pull the primary with the trees it points at; merge every durable
    /// layer the pull left with more than one pointer; record what moved
    /// in the stack's own layer; push the primary with the trees it points
    /// at; and record in the stack's own layer what the push moved.
    pub async fn perform<Env: SyncEnv>(self, env: &Env) -> Result<(), SyncError> {
        let mut pass = Pass::begin(self.stack, env).await?;
        pass.pull(self.download, None, true, env).await?;
        pass.merge(env).await?;
        let served = pass.served();
        // The pull asked where each upstream it pulls from stands, so the
        // push does not ask those again. One that moved meanwhile refuses the
        // head, as it does whenever one moves after it was asked.
        let primary = self.stack.primary();
        let pulls = primary.pulls();
        let known = |upstream: &Upstream| {
            let pulled = pulls.iter().any(|from| from.target() == upstream.target());
            served.is_some() && pulled
        };
        let confirm = !primary.pushes().iter().all(known);
        push(self.stack, served.as_ref(), confirm, env).await?;
        record(self.stack, env).await?;
        Ok(())
    }
}

/// What [`Pass::merge`] did.
pub(crate) struct LayersMerged {
    /// The head no layer waits to be merged at: the one the merged pointers
    /// left, or the one whose layers had nothing to merge. Another handle may
    /// have moved the primary on since, to one whose layers wait.
    pub(crate) head: Option<Revision>,
    /// Whether there were merged pointers to write, which moved the primary.
    pub(crate) pointed: bool,
}

/// One pass of a stack over its upstreams, a part at a time: what
/// [`Stack::sync`] does once, and [`Stack::replicate`] each time there is
/// something to take or to give.
pub(crate) struct Pass<'a> {
    stack: &'a Stack,
    durables: Arc<Durables>,
    layers: Vec<Entity>,
    /// Whether a tree was held as not reading through as the pass began.
    doubted: bool,
    /// Where the primary stood as the pass began, and where it pointed the
    /// layers there: a merge integrates onto the tree this replica held.
    head: Option<Revision>,
    before: Pinned,
    /// What each remote served since the pull began.
    served: Option<Served>,
}

impl<'a> Pass<'a> {
    /// Read where the primary and its durable layers stand.
    pub(crate) async fn begin<Env: SyncEnv>(
        stack: &'a Stack,
        env: &Env,
    ) -> Result<Self, SyncError> {
        let primary = stack.primary();
        let durables = stack.durables();
        let layers = durables.layers().to_vec();
        resolve(primary, env).await?;
        // A tree found not to read through is read again from here: a
        // peer may have uploaded its blocks since.
        let doubted = durables.forget();
        let head = primary.revision();
        let before = durables.resolve(head.as_ref(), env).await?;
        Ok(Self {
            stack,
            durables,
            layers,
            doubted,
            head,
            before,
            served: None,
        })
    }

    /// Pull the primary with the trees it points the layers at, `from` one
    /// upstream or from each. Unless
    /// `confirm`, no remote is asked where it stands
    /// ([`Pull::assuming_upstream`](crate::Pull::assuming_upstream)).
    /// Answers the head the pull left, where it moved it.
    pub(crate) async fn pull<Env: SyncEnv>(
        &mut self,
        download: Download,
        from: Option<Upstream>,
        confirm: bool,
        env: &Env,
    ) -> Result<Option<Revision>, PullError> {
        let (stack, primary) = (self.stack, self.stack.primary());
        if primary.pulls().is_empty() {
            return Ok(None);
        }
        // What each remote serves from here to the push: the push does not
        // ask a remote for a tree whose root it served meanwhile. A sync
        // that pulls nothing notes nothing, and its push asks.
        self.served = Some(primary.routes().note());
        let mut pull = primary.pull(download).pointing(self.layers.clone());
        let asks = match &from {
            Some(upstream) => vec![upstream.clone()],
            None => primary.pulls().iter().cloned().collect(),
        };
        if let Some(upstream) = from {
            pull = pull.taking_from(upstream);
        }
        if !confirm {
            pull = pull.assuming_upstream();
        }
        let pull = Box::pin(pull.perform(env));
        // What effects wait for is asked for beside it, all at once: one
        // round trip, as a pull that confirms takes at least. What does not
        // come fails nothing, and the next such pull asks for it again.
        let pulled = match confirm {
            true => {
                let asked = Box::pin(ask_lacking(primary, &self.durables, &asks, env));
                join(pull, asked).await.0
            }
            false => pull.await,
        };
        if let Err(error) = &pulled
            && primary.revision() != self.head
        {
            // A pull that landed some upstreams and failed others
            // moved the primary: the stack reads the layers where the
            // head it left points them before the failure is
            // reported, so the next dispatch does not build on layers
            // read at a head that is gone. The pull's failure is the
            // one reported: a repoint that fails as well is logged
            // and leaves the stack reading the layers where it read
            // them, marked to read them again, which the next
            // dispatch does before it reads them, failing then with
            // that error if it stands. A commit through a
            // transaction checks the layers it pinned against its
            // head before it writes, so none builds on them.
            stack.schedule_poll();
            if let Err(repointing) = stack.repoint(env).await {
                tracing::warn!(
                    error = %repointing,
                    pulled = %error,
                    "a sync whose pull failed in part could not read the layers where the pull left the primary"
                );
            }
        }
        pulled
    }

    /// Merge every durable layer whose claims contest it, and record what
    /// moved in the stack's own layer.
    pub(crate) async fn merge<Env: SyncEnv>(&self, env: &Env) -> Result<LayersMerged, CommitError> {
        let (stack, durables, before) = (self.stack, &self.durables, &self.before);
        let primary = stack.primary();
        // Where the primary points the layers now. A layer its claims
        // contest is merged whether or not this pull moved the primary:
        // a plain pull, or a sync that failed after its pull, leaves the
        // claims standing with nothing new to pull.
        let mut at = primary.revision();
        let moved = at != self.head;
        let mut after = if moved {
            // The pull moved the primary under the stack's subscriptions.
            stack.schedule_poll();
            durables.resolve(at.as_ref(), env).await?
        } else {
            // The claims were read again as the sync began, with the
            // routes it resolved: a claim the stack could not fetch when
            // it last read them, at this same head, may read now. The
            // stack holds what this read found.
            if durables.adopt(before) {
                stack.schedule_poll();
            }
            before.clone()
        };
        // The rule triggers of every tree a layer now stands at are read
        // here, where the dispatch below would read them: a tree that
        // does not read there is found before the layers are merged, so
        // the merge leaves the claim naming it out, and a layer whose
        // newest claim names it stands there, unread.
        // Only where the pull moved the primary, whose dispatch reads
        // them anyway, or a tree was held as not reading through when
        // the sync began: a sync that pulls nothing, of a stack that
        // doubted no tree, reads nothing for this.
        if (moved || self.doubted)
            && Box::pin(probe_lines(durables, &durables.lines(&after), env)).await?
        {
            after = durables.resolve(at.as_ref(), env).await?;
            if durables.adopt(&after) {
                stack.schedule_poll();
            }
        }
        let mut reruns = 0;
        loop {
            let mut merging = Vec::new();
            for (index, layer) in self.layers.iter().enumerate() {
                let claims = after
                    .contested
                    .get(index)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let unread = after
                    .unread
                    .get(index)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                // Where this replica read the layer before the pull, unless
                // that tree is one found not to read through.
                let ours = before
                    .revisions
                    .get(index)
                    .cloned()
                    .flatten()
                    .filter(|ours| durables.faulted(&ours.tree).is_none());
                // A layer with one claim, which reads, has nothing to merge.
                // One whose newest claim does not read stands at that claim,
                // and nothing is pointed beside it: a merge of the older
                // claims, or this replica's own earlier revision pointed at
                // again, would stand above it, a fallback to an older claim.
                let blocked = after.blocked.get(index).is_some_and(Option::is_some);
                if claims.is_empty() || blocked {
                    continue;
                }
                merging.push(Box::pin(async move {
                    merge(durables, layer, claims, unread, ours.as_ref(), env).await
                }));
            }
            // Each layer is merged beside the others: none reads what
            // another writes, and one that waits for a block would keep the
            // rest waiting. All are waited for, and the first of the layers
            // that fails is the failure, whichever answers first.
            let mut merged = Changes::new();
            let merging = stream::iter(merging).buffered(MERGED_TOGETHER);
            for pointers in merging.collect::<Vec<_>>().await {
                merged.merge(pointers?);
            }
            stack.repoint(env).await?;
            // One dispatch writes the merged pointers and records, in
            // `session:`, the revisions the pull moved; with no pointer to
            // write, it runs only when a revision moved, to record it. The
            // stack then holds the layers where the merged pointers name
            // them: a dispatch reads back the pointers it writes itself.
            if merged.is_empty() {
                catch_up(stack, env).await?;
                record(stack, env).await?;
                return Ok(LayersMerged {
                    head: at,
                    pointed: false,
                });
            }
            match Box::pin(stack.pointing(merged, at).perform(env)).await {
                Ok(report) => {
                    return Ok(LayersMerged {
                        head: Some(report.revision().clone()),
                        pointed: true,
                    });
                }
                // Somebody committed while the layers were merged, into one
                // of them perhaps: they are merged again where the head
                // points them now.
                Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
                    if reruns < MAX_RERUNS =>
                {
                    reruns += 1;
                    stack.refresh(env).await?;
                    at = primary.revision();
                    after = durables.resolve(at.as_ref(), env).await?;
                    if Box::pin(probe_lines(durables, &durables.lines(&after), env)).await? {
                        after = durables.resolve(at.as_ref(), env).await?;
                        if durables.adopt(&after) {
                            stack.schedule_poll();
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// What the remotes served since the pull began, for the push after it.
    pub(crate) fn served(self) -> Option<Served> {
        self.served
    }
}

/// Push the primary of `stack`, with the trees it points the layers at.
/// Unless `confirm`, no remote is asked where it stands
/// ([`Push::assuming_upstream`](crate::Push::assuming_upstream)). `served` is
/// what the remotes served since a pull just before.
pub(crate) async fn push<Env: SyncEnv>(
    stack: &Stack,
    served: Option<&Served>,
    confirm: bool,
    env: &Env,
) -> Result<Option<Revision>, PushError> {
    let primary = stack.primary();
    if primary.pushes().is_empty() {
        return Ok(None);
    }
    let mut push = primary.push().having_served(served);
    if !confirm {
        push = push.assuming_upstream();
    }
    Box::pin(push.perform(env)).await
}

/// Record in the stack's own layer what moved, where anything did.
pub(crate) async fn record<Env: SyncEnv>(stack: &Stack, env: &Env) -> Result<(), CommitError> {
    if stack.unrecorded() {
        Box::pin(stack.syncing().perform(env)).await?;
    }
    Ok(())
}

/// Run the rules over what a pull before this sync brought, where a commit
/// since recorded that pull and did not find it here, and no layer moved. What
/// the sync fetched of it is held now, and no remote is asked for the rest.
async fn catch_up<Env: SyncEnv>(stack: &Stack, env: &Env) -> Result<(), CommitError> {
    if stack.unrecorded() {
        return Ok(());
    }
    let primary = stack.primary();
    let head = primary.revision();
    let owed = primary.owed();
    let owed = owed.beside(primary.induction_cell(), head.as_ref(), env);
    let owed = owed.await?;
    if owed.is_some_and(|(_, owes)| owes.layers.iter().any(|it| it.stretches().is_some())) {
        Box::pin(stack.invocation().perform(env)).await?;
    }
    Ok(())
}
