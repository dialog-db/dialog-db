use dialog_corpus::history::{
    Record as HistoryRecord, RecordCache, RevisionRecord, TreeHistory, Version, Walked, novelty,
    recovered,
};
use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use std::pin::Pin;
use std::slice;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use dialog_capability::Did;
use dialog_capability::{Fork, Provider, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSync;
use dialog_corpus::ArchiveDelta;
use dialog_corpus::history::{Context, ContextCache, Edition, Held, History as _, region_writes};
use dialog_corpus::merge;
use dialog_corpus::tree::{CorpusExt as _, CorpusNode};
use dialog_corpus::{
    Datum, DialogCorpusError, Entity, Key, State, context_key, history_key_version,
};
use dialog_effects::archive::Get;
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::authority::{Attest, AuthorityError, Identify, OperatorExt};
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::{Publish, Resolve};
use dialog_search_tree::{
    Change, ConditionalSendFuture, DialogSearchTreeError, Entry, Prefetch, TransientTree, Wanted,
    nodes,
};
use futures_util::future::{
    Either, MaybeDone, join, join_all, maybe_done, poll_fn, ready, select, try_join, try_join_all,
};
use futures_util::{TryStreamExt as _, poll, stream};
use tracing::warn;

use super::context::{
    Known, Whose, full_context, head_observes, held, own_count, published_context, recalled, rival,
};
use super::fetch::examine_one;
use super::held_nowhere::{Answers, Found, HeldNowhere};
use super::migrate::aligned;
use super::repair::repaired;
use super::resolve::resolve;
use super::transaction::stored_before;
use super::twin::{self, Doubted, Doubts, Side, Twins, Verdict};
use super::unlooked::settling::{Settling, moved, settle};
use super::upstream::{Damage, HeadSetAside, Target};
use crate::repository::archive::persist;
use crate::repository::archive::routes;
use crate::repository::archive::{TreeEnv, erased};
use crate::repository::memory::RepositoryMemoryExt as _;
use crate::repository::remote::Examined;
use crate::{
    Branch, Checkpoint, Download, DownloadBranch, Index, PublishError, PullError, Revision,
    TreeReference, Upstream, UpstreamBranch,
};
use crate::{RemoteFallback, RemoteSite, ResolveEnv};

/// Below this divergence mass (summed edition excess, roughly commits),
/// a merge routes to the direct replay or screen instead of the graft:
/// tiny deltas fragment into per-key spans, and the stitch's seam work
/// then exceeds simply walking the few entries.
pub(crate) const SMALL_DIVERGENCE: u64 = 8;

/// How many of our changes are looked up ahead of a merge.
const LANDINGS: usize = 1024;

/// How many times a pull that lost its publish is made again. See
/// [`Pull::retry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Limit {
    /// At most this many more times. `Times(0)`, the default, is not at
    /// all: the pull fails with the head where the commit put it.
    Times(usize),
    /// Until it lands.
    Unlimited,
}

impl Default for Limit {
    fn default() -> Self {
        Self::Times(0)
    }
}

impl Limit {
    /// Whether one more attempt is allowed, taking it if so.
    pub(crate) fn take(&mut self) -> bool {
        match self {
            Self::Unlimited => true,
            Self::Times(0) => false,
            Self::Times(left) => {
                *left -= 1;
                true
            }
        }
    }
}

/// Whether `error` is a pull losing its publish: the head moved, by a
/// commit or another pull of this writer, between the head the merge was
/// prepared on and the publish.
pub(crate) fn lost_publish(error: &PullError) -> bool {
    matches!(
        error,
        PullError::Publish(PublishError::VersionMismatch { .. })
    )
}

/// The environment a pull runs against: what resolving its upstreams and
/// merging them needs ([`ResolveEnv`]), and reading a blob from the
/// upstream's site, which a [`Download`] that brings blobs along does, and a
/// block, which asking again for a value held nowhere does.
pub trait PullEnv:
    ResolveEnv + Provider<Fork<RemoteSite, BlobRead>> + Provider<Fork<RemoteSite, Get>>
{
}

impl<T> PullEnv for T where
    T: ResolveEnv + Provider<Fork<RemoteSite, BlobRead>> + Provider<Fork<RemoteSite, Get>>
{
}

/// Command struct for pulling from upstream (auto-dispatches local/remote).
#[derive(Clone)]
pub struct Pull<'a> {
    branch: &'a Branch,
    from: Option<Upstream>,
    confirm_upstream: bool,
    retry: Limit,
    download: Download,
    /// The durable layers whose trees the branch points at: what the
    /// download brings local of the head the pull would adopt includes
    /// every tree that head points them at.
    pointing: Vec<Entity>,
}

impl<'a> Pull<'a> {
    fn new(branch: &'a Branch, download: Download) -> Self {
        Self {
            branch,
            from: None,
            confirm_upstream: true,
            retry: Limit::default(),
            download,
            pointing: Vec::new(),
        }
    }

    /// Bring local, before the head moves, the trees the head the pull
    /// would adopt points `layers` at, to the same [`Download`] as its
    /// own: the durable layers of a stack on this branch, which have no
    /// head of their own, so a replica that goes offline after the pull
    /// reads them as it reads the branch.
    pub(crate) fn pointing(mut self, layers: Vec<Entity>) -> Self {
        self.pointing = layers;
        self
    }

    /// Pull from the given branch alone, instead of every upstream.
    ///
    /// Accepts either a `&Branch` or a `&ConnectedBranch` — the same inputs as
    /// [`Branch::set_upstream`]. The merge runs from the tree last synced
    /// with that branch, or from the empty base if it never was (correct,
    /// just unable to skip anything). A successful pull records how far it
    /// got, so the next pull from it is incremental, but does not make the
    /// target an upstream: that is [`Branch::pull_from`]'s to record.
    pub fn from(self, source: impl Into<UpstreamBranch>) -> Self {
        self.taking_from(Upstream::from(source.into()))
    }

    /// Pull from `upstream` alone, as [`from`](Self::from) does.
    pub(crate) fn taking_from(mut self, upstream: Upstream) -> Self {
        self.from = Some(upstream);
        self
    }

    /// Pull without first asking a remote upstream where it stands:
    /// merge the head last known for it instead.
    ///
    /// A pull reads each remote upstream's head, a round trip. A caller
    /// that learns of heads as they move (a subscription delivering them,
    /// recorded through [`ConnectedBranch::observe`](crate::ConnectedBranch::observe))
    /// already holds the answer, and the head it recorded is never older
    /// than one it recorded before. A local upstream is read as always,
    /// since reading it costs no round trip.
    ///
    /// Nothing is risked but staleness: the head merged is one the remote
    /// had, and a newer one is merged by a later pull.
    pub fn assuming_upstream(mut self) -> Self {
        self.confirm_upstream = false;
        self
    }

    /// Make the pull again, up to `limit` times, when it loses its
    /// publish.
    ///
    /// A pull merges onto the head it read, and publishes only if the
    /// head is still that one. A commit that lands in between, on a
    /// replica that goes on writing while it syncs, makes the publish
    /// fail with [`PublishError::VersionMismatch`], the head where the
    /// commit put it. Without a retry that is the pull's answer, and the
    /// caller pulls again. With one, the pull does: it merges onto the
    /// head the commit left and publishes that, as many times as `limit`
    /// allows. Every attempt starts from the upstream's head as it then
    /// is, and finds held whatever an earlier attempt fetched.
    ///
    /// Only a lost publish is retried. Any other failure is the pull's
    /// answer at once.
    pub fn retry(mut self, limit: Limit) -> Self {
        self.retry = limit;
        self
    }
}

/// What a pull that says so answers. See [`Pull::report`].
#[derive(Debug, Clone, PartialEq)]
pub struct Pulled {
    /// The merged head, or `None` when no upstream brought anything new.
    pub revision: Option<Revision>,
    /// What the head the branch stands on names and none of its remotes
    /// holds: each is passed over by reads, and asked for again by the next
    /// pull. See [`Branch::held_nowhere`].
    pub held_nowhere: Vec<HeldNowhere>,
}

impl Branch {
    /// Pull from every branch this one pulls from, bringing local what
    /// `download` names of each head it would adopt before the head
    /// moves there.
    ///
    /// How much a pull fetches is asked every time, since no answer
    /// suits every branch: [`Download::MinimalRanges`] adopts by
    /// reference and fetches nothing, [`Download::QueriedRanges`] keeps
    /// what the replica read and wrote readable and writable from its
    /// own blocks, [`Download::Operational`] and [`Download::Everything`]
    /// bring whole regions. A download that fails, offline included,
    /// fails the pull and leaves the head where it was: the branch never
    /// points at blocks the download was asked for and the store lacks.
    /// But a spilled value or a blob that every remote was asked for and
    /// none holds fails nothing: it is set aside, and
    /// [`held_nowhere`](Self::held_nowhere) says of which facts.
    ///
    /// Over a branch 0.5 wrote, a pull leaves the branch readable by 0.5
    /// where nothing is merged and the head it takes was written by 0.5 too.
    /// It takes a head of this release as it is, and it merges in a head of
    /// this release where the branch and the upstream each hold a commit the
    /// other lacks, also when this device made none itself. 0.5 opens the
    /// branch on this device no longer after either.
    ///
    /// A branch with durable layers syncs with [`Stack::sync`]: a pull merges
    /// no layer, so one that both sides moved is read on its newer side alone
    /// until a sync, or a write into the layer, merges it, and
    /// [`Stack::set_aside`] says which layer waits for that.
    ///
    /// [`Stack::sync`]: crate::Stack::sync
    /// [`Stack::set_aside`]: crate::Stack::set_aside
    ///
    /// What was written here with the remote away, where this device could not
    /// see what stood there, is settled first, in a commit of its own on top of
    /// the head. A pull from another branch of this device does the same on that
    /// branch, so it can move the head it takes from. While the remote is still
    /// away such a pull is refused with [`PullError::Unsettled`] and moves
    /// nothing, unless it only steps forward.
    ///
    /// Chain [`Pull::from`] to pull from one branch alone instead.
    pub fn pull(&self, download: Download) -> Pull<'_> {
        Pull::new(self, download)
    }
}

impl<'a> Pull<'a> {
    /// Execute the pull operation: [`prepare`](Self::prepare) the merge, then
    /// [`commit`](PreparedPull::commit) it.
    ///
    /// The one-shot form: the merge is prepared, what the pull's
    /// [`Download`] names of the head it would adopt is fetched, and only
    /// then do the cells advance. To interpose work of the caller's own
    /// before the advance, drive the two phases separately:
    ///
    /// ```no_run
    /// # use dialog_repository::{Branch, Download, PullError};
    /// # async fn example<Env>(branch: &Branch, env: &Env) -> Result<(), PullError>
    /// # where
    /// #     Env: dialog_repository::PullEnv,
    /// # {
    /// // fetch, rebase and download: no cell is written
    /// let prepared = branch.pull(Download::QueriedRanges).prepare(env).await?;
    /// // advance the cells
    /// let revision = prepared.commit(env).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn perform<Env>(self, env: &Env) -> Result<Option<Revision>, PullError>
    where
        Env: PullEnv,
    {
        let mut retries = self.retry;
        loop {
            match Box::pin(self.attempt(env)).await {
                Err(error) if lost_publish(&error) && retries.take() => continue,
                result => return result,
            }
        }
    }

    /// Execute the pull as [`perform`](Self::perform) does, and answer with
    /// the head what of it is held nowhere: what this pull set aside, and
    /// what an earlier one did that this one asked for again and did not get.
    pub async fn report<Env>(self, env: &Env) -> Result<Pulled, PullError>
    where
        Env: PullEnv,
    {
        let branch = self.branch;
        Ok(Pulled {
            revision: self.perform(env).await?,
            held_nowhere: branch.held_nowhere().perform(env).await?,
        })
    }

    /// Make the pull `pulling`, of `upstreams`, and ask those again for what is
    /// held nowhere, beside the pull's first request: where the pull asks a
    /// remote for its head at once, at once, and else once it asks one for a
    /// block. A pull that asks nothing asks for this neither. What came is off
    /// the list then; what the pull itself prepared is to heed the answers too.
    async fn asking<Env, T>(
        &self,
        upstreams: &[Upstream],
        pulling: impl Future<Output = T>,
        env: &Env,
    ) -> Result<(T, Answers), PullError>
    where
        Env: PullEnv,
    {
        let branch = self.branch;
        let asked = crate::Routes::of(env).asked();
        let mut pulling = Box::pin(pulling);
        if branch.writer().held_nowhere().is_empty() {
            return Ok((pulling.await, Answers::default()));
        }
        let remote = |upstream: &Upstream| matches!(upstream.fallback(), RemoteFallback::Remote(_));
        if !self.confirm_upstream || !upstreams.iter().any(remote) {
            pulling = match select(pulling, Box::pin(asked)).await {
                Either::Left((pulled, _)) => return Ok((pulled, Answers::default())),
                Either::Right(((), pulling)) => pulling,
            };
        }
        let asking = Box::pin(branch.ask_again(upstreams, env));
        let (pulled, answers) = join(pulling, asking).await;
        branch
            .settle_held_nowhere::<_, PullError>(None, &answers, env)
            .await?;
        Ok((pulled, answers))
    }

    /// One attempt of [`perform`](Self::perform): prepare and land every
    /// upstream once.
    async fn attempt<Env>(&self, env: &Env) -> Result<Option<Revision>, PullError>
    where
        Env: PullEnv,
    {
        if self.from.is_some() {
            let upstream = self.upstream(env).await?;
            let confirm = self.confirm_upstream;
            let preparing = prepare_downloaded(
                self.branch,
                upstream.clone(),
                confirm,
                &self.download,
                &self.pointing,
                env,
            );
            let asking = self.asking(slice::from_ref(&upstream), preparing, env);
            let (prepared, answers) = Box::pin(asking).await?;
            let mut prepared = prepared?;
            prepared.heed(&answers);
            return land(self.branch, upstream, prepared, false, confirm, env).await;
        }

        let branch = self.branch;
        let confirm = self.confirm_upstream;
        resolve(branch, env).await?;
        let upstreams: Vec<Upstream> = branch.pulls().iter().cloned().collect();
        if upstreams.is_empty() {
            return Err(PullError::BranchHasNoUpstream {
                branch: branch.name().to_string(),
            });
        }

        // The network half runs for every upstream at once: each fetches
        // its head and hydrates what its merge reads. The merges then land
        // one at a time, since each advances the same head. A merge
        // prepared before an earlier one of this pull landed finds the head
        // moved by it, and prepares again (see `land`).
        //
        // An upstream that cannot be prepared -- unreachable, say -- or
        // whose merge cannot land does not keep the others from landing,
        // nor hide what landed before it: the pull lands what it can and
        // reports the rest, with the head the landed ones left.
        let preparing = join_all(upstreams.iter().map(|upstream| {
            Box::pin(prepare_downloaded(
                branch,
                upstream.clone(),
                confirm,
                &self.download,
                &self.pointing,
                env,
            ))
        }));
        let (mut prepared, answers) = Box::pin(self.asking(&upstreams, preparing, env)).await?;
        for prepared in prepared.iter_mut().flatten() {
            prepared.heed(&answers);
        }
        let total = upstreams.len();
        let mut unreached = Vec::new();
        // Like a single pull, answer the merged head, or `None` when no
        // upstream brought anything new.
        let mut landed = None;
        for (upstream, prepared) in upstreams.into_iter().zip(prepared) {
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    unreached.push((upstream.target(), error));
                    continue;
                }
            };
            let target = upstream.target();
            match land(branch, upstream, prepared, landed.is_some(), confirm, env).await {
                Ok(Some(revision)) => landed = Some(revision),
                Ok(None) => {}
                Err(error) => unreached.push((target, error)),
            }
        }
        match unreached.len() {
            0 => Ok(landed),
            failed if failed == total => Err(unreached.remove(0).1),
            _ => Err(PullError::Partial {
                landed: landed.map(Box::new),
                unreached,
            }),
        }
    }

    /// Phase one: fetch the upstream, rebase local changes onto it, and persist
    /// the merged tree's blocks — **without** moving the branch's head. What
    /// it lists is held nowhere (see [`Branch::held_nowhere`]) is asked for
    /// again, and leaves that list if it came.
    ///
    /// All the network and CPU work lives here (resolve/fetch upstream,
    /// differentiate, integrate, import), and it runs concurrently with
    /// everything else: no lock is held. The returned [`PreparedPull`]
    /// carries the merged revision and a checkpoint of the head it rebased on;
    /// [`PreparedPull::commit`] does the instant cell advance under the
    /// branch's write lock.
    pub async fn prepare<Env>(self, env: &Env) -> Result<PreparedPull<'a>, PullError>
    where
        Env: PullEnv,
    {
        let branch = self.branch;
        let upstream = self.upstream(env).await?;
        let preparing = prepare_downloaded(
            branch,
            upstream.clone(),
            self.confirm_upstream,
            &self.download,
            &self.pointing,
            env,
        );
        let asking = self.asking(slice::from_ref(&upstream), preparing, env);
        let (prepared, answers) = Box::pin(asking).await?;
        let mut prepared = prepared?;
        prepared.heed(&answers);
        Ok(prepared)
    }

    /// The upstream this pull takes from: the one given, or else the
    /// first the branch pulls from.
    async fn upstream<Env>(&self, env: &Env) -> Result<Upstream, PullError>
    where
        Env: ResolveEnv,
    {
        let branch = self.branch;

        // Pull from the given target -- the tracked entry for it, or, for
        // one not tracked yet, a fresh entry whose empty sync base makes
        // the merge run from scratch -- or else the first branch this
        // one pulls from. A bare `perform` pulls from every one.
        resolve(branch, env).await?;
        let upstream = match &self.from {
            None => branch.pulls().iter().next().cloned().ok_or_else(|| {
                PullError::BranchHasNoUpstream {
                    branch: branch.name().to_string(),
                }
            })?,
            Some(target) => {
                if let Upstream::Local { branch: name, .. } = target
                    && name == branch.name()
                {
                    return Err(PullError::UpstreamIsItself {
                        branch: branch.name().to_string(),
                    });
                }
                branch.upstreams().find(target).cloned().unwrap_or_else(|| {
                    let tree = branch.tracked().tree(&target.target());
                    target.clone().with_tree(tree)
                })
            }
        };
        Ok(upstream)
    }
}

/// Phase one of a pull for one upstream, with what the pull was asked to
/// download: the merge is prepared ([`prepare_upstream`]), then what
/// `download` names of the head it would adopt is fetched, and of every
/// tree that head points the durable layers `pointing` at, all before any
/// cell is written. A download that fails fails the pull, the head where
/// it was, a pointed tree's as the head's: a tree the pull cannot bring
/// as `download` asks, because no store it reaches holds it or for any
/// other reason, is refused as [`PullError::Unbrought`], naming the layer
/// and the tree, and nothing moves. [`Download::MinimalRanges`] brings
/// nothing of any tree, the head's or a pointed one's, and adopts them by
/// reference.
async fn prepare_downloaded<'a, Env: PullEnv>(
    branch: &'a Branch,
    upstream: Upstream,
    confirm_upstream: bool,
    download: &Download,
    pointing: &[Entity],
    env: &Env,
) -> Result<PreparedPull<'a>, PullError> {
    let mut prepared = Box::pin(prepare_upstream(
        branch,
        upstream.clone(),
        confirm_upstream,
        Settling::Mints,
        env,
    ))
    .await?;
    let mut found = None;
    if let Some(revision) = prepared.revision() {
        found =
            DownloadBranch::prepared(branch, upstream.clone(), revision.clone(), download.clone())
                .fetch(env)
                .await?;
        if *download != Download::MinimalRanges && !pointing.is_empty() {
            for (layer, tree, held) in
                pointed_trees(branch, &upstream, revision, pointing, env).await?
            {
                let beside = DownloadBranch::prepared(
                    branch,
                    upstream.clone(),
                    revision.clone(),
                    download.clone(),
                )
                .tree(layer.clone(), tree.clone(), held)
                .fetch(env)
                .await
                .map_err(|error| PullError::Unbrought {
                    layer: layer.clone(),
                    tree,
                    reason: Box::new(error),
                })?;
                if let (Some(found), Some(beside)) = (&mut found, beside) {
                    found.beside(layer, beside);
                }
            }
        }
    }
    if let PreparedPull::Merged(merged) = &mut prepared {
        merged.found = found;
    }
    Ok(prepared)
}

/// The trees `revision`, a head a pull of `branch` would adopt from
/// `upstream`, points the durable layers `layers` at, each with the tree
/// the branch's head points the layer at, the one the replica holds, and
/// the first layer `revision` points at it: what the pull downloads beside
/// the head. A tree the head already points at is left out.
async fn pointed_trees<Env: PullEnv>(
    branch: &Branch,
    upstream: &Upstream,
    revision: &Revision,
    layers: &[Entity],
    env: &Env,
) -> Result<Vec<(Entity, TreeReference, Option<TreeReference>)>, PullError> {
    use crate::stack::durable::{elected, pointed};
    // The head's blocks may be held by reference, from the upstream.
    let _loan = routes::lend(branch.routes(), branch.of(), &upstream.fallback());
    let archive = branch.archive();
    let store = erased(env);
    let head = branch.revision();
    let mut trees: Vec<(Entity, TreeReference, Option<TreeReference>)> = Vec::new();
    for layer in layers {
        let held = match &head {
            Some(head) => elected(&pointed(&archive, &head.tree, layer, store).await?)
                .map(|claim| claim.tree.clone()),
            None => None,
        };
        for claim in pointed(&archive, &revision.tree, layer, store).await? {
            if Some(&claim.tree) != held.as_ref()
                && trees.iter().all(|(_, tree, _)| *tree != claim.tree)
            {
                trees.push((layer.clone(), claim.tree, held.clone()));
            }
        }
    }
    Ok(trees)
}

/// Land `prepared`, the pull of `upstream`, holding the branch's write
/// lock: a commit or another pull of this writer moves the head only
/// before or after, never between the head read and the publish.
///
/// When `moved` -- an earlier pull of the same call landed since this
/// one was prepared -- the head it finds moved is its own doing, so it is
/// prepared again from it: local work, its blocks already fetched, under
/// the same hold of the lock. A head moved by anything else fails the
/// pull, as a pull racing a commit always has: the caller refreshes and
/// pulls again.
async fn land<'a, Env: ResolveEnv>(
    branch: &'a Branch,
    upstream: Upstream,
    prepared: PreparedPull<'a>,
    moved: bool,
    confirm_upstream: bool,
    env: &Env,
) -> Result<Option<Revision>, PullError> {
    let writer = branch.writer();
    let _landing = writer.lock().await;
    let found = match &prepared {
        PreparedPull::Merged(merged) if moved => merged.found.clone(),
        _ => None,
    };
    match prepared.advance(env).await {
        Err(PullError::Publish(PublishError::VersionMismatch { .. })) if moved => {
            let tree = branch.tracked().tree(&upstream.target());
            let mut prepared = Box::pin(prepare_upstream(
                branch,
                upstream.with_tree(tree),
                confirm_upstream,
                Settling::Refuses,
                env,
            ))
            .await?;
            if let PreparedPull::Merged(merged) = &mut prepared {
                merged.found = found.map(Found::in_part);
            }
            prepared.advance(env).await
        }
        result => result,
    }
}

/// Phase one for one upstream: fetch it, rebase local changes onto it,
/// and persist the merged tree's blocks, without writing any cell.
///
/// Unless `confirm_upstream`, a remote upstream is not asked for its head:
/// the one last known for it is merged (see [`Pull::assuming_upstream`]).
pub(crate) async fn prepare_upstream<'a, Env: ResolveEnv>(
    branch: &'a Branch,
    upstream: Upstream,
    confirm_upstream: bool,
    settling: Settling,
    env: &Env,
) -> Result<PreparedPull<'a>, PullError> {
    {
        // What was written here without a look is settled before another line
        // comes in, and in that line too where it is another branch of this
        // device. Where the pull only steps forward, or brings nothing, there
        // is nothing merged, and it is left to the sync that will.
        let beside = matches!(upstream, Upstream::Local { .. });
        // The upstream may be one the branch does not track (a one-off
        // pull): lend its route for the prepare, so a block the settling or
        // the walk of its tree misses locally hydrates from the peer that
        // holds it.
        let _loan = routes::lend(branch.routes(), branch.of(), &upstream.fallback());
        let unsettled = beside && !branch.unlooked().none(env).await?;
        if unsettled && let Some(step) = stepping(branch, &upstream, env).await? {
            return Ok(step);
        }
        let theirs = match &upstream {
            Upstream::Local { branch: name, .. } if unsettled => {
                let source = branch.subject().branch(name.clone()).load();
                let source = source.perform(env).await.map_err(crate::FetchError::from)?;
                // Its own handle, and a stale one once another moves the head.
                loop {
                    match settle(&source, settling, env).await {
                        Err(error) if settling == Settling::Mints && lost_publish(&error) => {
                            source.refresh(env).await?;
                        }
                        settled => break settled?.revision,
                    }
                }
            }
            _ => None,
        };
        // Beside asking the upstream for its head, which it needs nothing of.
        // What was set aside is asked for again here, where no trip waits for it.
        let first = match settling {
            Settling::Refuses => Settling::Refuses,
            Settling::Mints | Settling::Retries => Settling::Retries,
        };
        let examining = async {
            Ok::<_, PullError>(examine_one(branch, &upstream, confirm_upstream, env).await?)
        };
        let (_, examined) = try_join(settle(branch, first, env), examining).await?;
        // Once more, for a save that landed while the upstream was asked.
        let settled = settle(branch, settling, env).await?;
        // No release can use the head. Anyone who may write to the remote can
        // put such a head there, so it must not stop this branch: the
        // pull goes on as if the upstream had not moved, and says so. One that
        // has never held a head of the upstream has nothing to go on from.
        let unheld = upstream.tree().is_none();
        let set_aside = |upstream: Target, version, damage, reason: String| {
            warn!(
                ?upstream,
                ?version,
                reason,
                "a pull sets a damaged head aside"
            );
            PreparedPull::Aside(Box::new(Aside {
                branch,
                upstream: upstream.clone(),
                aside: Some(HeadSetAside {
                    upstream,
                    version,
                    damage,
                    reason,
                }),
                mended: None,
                unheld,
            }))
        };
        let (upstream_revision, version) = match examined {
            Examined::Sound { revision, version } => {
                // Somebody wrote to the other branch once it was settled, or
                // the first note of the space was made since it was looked for.
                let first = beside && !unsettled && !branch.unlooked().none(env).await?;
                if first || theirs.is_some_and(|theirs| theirs != revision) {
                    if settling == Settling::Refuses {
                        return Err(moved());
                    }
                    let again = prepare_upstream(branch, upstream, confirm_upstream, settling, env);
                    return Box::pin(again).await;
                }
                (revision, version)
            }
            // Upstream has never received a revision yet, nothing to
            // merge in, so the pull is a no-op.
            Examined::Empty => return Ok(PreparedPull::NoOp),
            // Surfaced as a fact error, the shape callers (and the
            // forged-head test) match on.
            Examined::Refused(error) => return Err(DialogCorpusError::from(error).into()),
            Examined::Damaged { version, error, .. } => {
                let reason = error.to_string();
                return Ok(set_aside(upstream.target(), version, Damage::Head, reason));
            }
        };

        let target = upstream.target();
        // What was set aside is a write over a part of the tree that no remote
        // has. To write it into the upstream's tree takes that part; to write
        // what the upstream changed into this one does not.
        let again = (!branch.unlooked().aside().is_empty())
            .then(|| (upstream.clone(), upstream_revision.clone()));
        let merging = reconcile(branch, upstream, upstream_revision, Onto::Either, None, env);
        let mut prepared = Box::pin(merging).await;
        if let Err(PullError::Tree(_) | PullError::Fact(DialogCorpusError::Tree(_))) = &prepared
            && let Some((upstream, theirs)) = again
        {
            let merging = reconcile(branch, upstream, theirs, Onto::Ours, None, env);
            prepared = Box::pin(merging).await;
        }
        // What the head says it has seen does not read, and its records do
        // not tell either (see `region_context`). Only an upstream's head is
        // refused for that, never this branch's.
        if let (Err(PullError::Fact(DialogCorpusError::MalformedContext(reason))), Some(version)) =
            (&prepared, version)
        {
            let mut aside = set_aside(target, version, Damage::Context, reason.clone());
            if let PreparedPull::Aside(aside) = &mut aside {
                aside.mended = Box::pin(mended(branch, env)).await?;
            }
            return Ok(aside);
        }
        let mut prepared = prepared?;
        // It lands on the head that was settled, and no other: a save that came
        // between may have written without a look, and the pull runs again.
        if let PreparedPull::Merged(merged) = &mut prepared {
            merged.head = settled.head;
            // Both lines are settled: this one here, and the other here or by
            // whoever pushed it.
            branch.unlooked().passed(&merged.new_revision.tree);
        }
        // A sound head stands where one was set aside, and brings nothing.
        // One that brings something is recorded as the sync base, which
        // clears what was set aside too.
        if matches!(prepared, PreparedPull::NoOp)
            && branch
                .based()
                .aside()
                .iter()
                .any(|aside| aside.upstream == target)
        {
            return Ok(PreparedPull::Aside(Box::new(Aside {
                branch,
                upstream: target,
                aside: None,
                mended: None,
                unheld,
            })));
        }
        Ok(prepared)
    }
}

/// The pull of `upstream`, another branch of this device, where it only steps
/// forward to the head there or brings nothing: `None` where it merges, or
/// cannot be told.
async fn stepping<'a, Env: ResolveEnv>(
    branch: &'a Branch,
    upstream: &Upstream,
    env: &Env,
) -> Result<Option<PreparedPull<'a>>, PullError> {
    let Examined::Sound { revision, .. } = examine_one(branch, upstream, true, env).await? else {
        return Ok(None);
    };
    let current = branch.revision().map(|current| current.tree);
    if upstream.tree() != current.as_ref() && upstream.tree() != Some(&revision.tree) {
        return Ok(None);
    }
    let theirs = revision.clone();
    let merging = reconcile(branch, upstream.clone(), revision, Onto::Either, None, env);
    let pull = Box::pin(merging).await;
    Ok(match pull {
        Ok(PreparedPull::Merged(merged)) if merged.steps_to(&theirs) => {
            Some(PreparedPull::Merged(merged))
        }
        Ok(PreparedPull::NoOp) => Some(PreparedPull::NoOp),
        _ => None,
    })
}

/// This branch's head with a sound context, minted on top of it, where the
/// one it has is malformed.
///
/// Two replicas may both have adopted the malformed head that one of them now
/// sets aside of the other. Each would go on under a head the other sets
/// aside, and replace it at the remote, and neither would ever read what the
/// other writes. The head this mints is one the other can merge.
async fn mended<Env: ResolveEnv>(branch: &Branch, env: &Env) -> Result<Option<Mended>, PullError> {
    let head = branch.revision.checkpoint();
    let Some(local) = branch.revision() else {
        return Ok(None);
    };
    let store = erased(env);
    let (subject, contexts) = (branch.subject(), branch.contexts());
    let history = branch.history(env);
    let known = full_context(&local, &contexts, &subject, &store, &history).await?;
    if known.sound {
        return Ok(None);
    }
    let known = recalled(known, &local, &subject, store).await?;
    let tree = Index::at(subject.clone(), NodeHash::from(*local.tree.hash()));
    let mut tree = repaired(&subject, tree, &local, &known.context, store, env).await?;
    let authority = Identify.perform(env).await?;
    let line = crate::branch_of(branch.of(), authority.profile(), branch.name());
    let root = TreeReference::from(*tree.root().as_bytes());
    let revision = local
        .advance(root, line, authority.did())
        .map_err(DialogCorpusError::from)?;
    let mut context = Context::clone(&known.context);
    let carried = branch.dropped().advance(&mut context, revision.version());
    let mut delta = ArchiveDelta::zero();
    let revision = record_merge::<_, PullError>(
        revision,
        (authority.profile(), vec![local.version()], &carried),
        &context,
        &[held(&local, &known.context)],
        (&mut tree, &mut delta),
        store,
        env,
    )
    .await?;
    persist(&subject, &mut delta, env).await?;
    Ok(Some(Mended {
        head,
        revision,
        context: Arc::new(context),
    }))
}

/// [`reconcile`] of two heads that `doubted` is not to be believed of. What
/// that is of the upstream's is kept with the sync base the head becomes: its
/// tree says the same for as long as it is the base.
async fn doubting<'a, Env: ResolveEnv>(
    branch: &'a Branch,
    upstream: Upstream,
    upstream_revision: Revision,
    doubted: Doubted,
    env: &Env,
) -> Result<PreparedPull<'a>, PullError> {
    let verdict = Verdict::doubting(doubted.clone());
    let onto = Onto::Ours;
    let pull = reconcile(
        branch,
        upstream,
        upstream_revision,
        onto,
        Some(doubted),
        env,
    );
    let mut pull = Box::pin(pull).await?;
    if let PreparedPull::Merged(merged) = &mut pull {
        merged.verdict = Verdict {
            checked: merged.verdict.checked.take(),
            ..verdict
        };
    }
    Ok(pull)
}

/// The tree a merge starts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Onto {
    /// Whichever takes less.
    Either,
    /// This branch's own: only what the upstream changed is looked up in it.
    Ours,
}

/// Phase one from the upstream's head on: rebase local changes onto
/// `upstream_revision` and persist the merged tree's blocks.
///
/// `doubts` is what the heads are not believed on: one claims commits of a key
/// that did not sign them (see [`Twins::refuse`]). What this branch holds of
/// that key is then kept, as news to that head, and what the head holds of
/// those commits is left out.
async fn reconcile<'a, Env: ResolveEnv>(
    branch: &'a Branch,
    upstream: Upstream,
    upstream_revision: Revision,
    onto: Onto,
    doubts: Option<Doubted>,
    env: &Env,
) -> Result<PreparedPull<'a>, PullError> {
    {
        // A rival head: the upstream's head is another revision under our
        // head's own version, minted by a replica writing with our key on
        // the same head we built on (#705). The gates below answer from
        // versions, and would take it as held or seen (keeping our head,
        // so its write is never merged and our next push replaces it) or
        // as holding ours (adopting it over our write). Neither revision
        // can be merged into the other, since each context claims the
        // other's write, so the pull is refused before anything is
        // written. Decided from the two heads in hand, at no read.
        if let Some(current) = branch.revision()
            && rival(&current, &upstream_revision)
        {
            return Err(raced(branch, &current, &upstream_revision));
        }

        // `base` is the upstream tree at our last sync point with this
        // particular upstream (the divergence marker), `None` before any
        // sync. If it equals the upstream's current tree, the upstream
        // hasn't moved and there's nothing to pull.
        let base = upstream.tree().cloned();

        // The revision whose tree the base is, as the sync that recorded
        // the base wrote it to the bases cell (see `upstream::Bases`), and
        // only while the tracking cell still names this base. A base an
        // older release or `upgrade` recorded has none, a crash between the
        // two writes leaves the bases cell naming another tree, and a
        // concurrent sync may have moved the tracking cell since the
        // upstream was resolved: in each case the revision is unknown.
        let base_version = {
            let target = upstream.target();
            match (branch.tracked().tree(&target), base.as_ref()) {
                (Some(recorded), Some(base)) if recorded == *base => {
                    branch.based().version(&target, base)
                }
                _ => None,
            }
        };
        // What the pull of the base did not believe of it (see `twin`).
        let base_doubts = base.as_ref().and_then(|base| {
            let bases = branch.based();
            bases.doubts(&upstream.target(), base).cloned()
        });

        // The upstream has not moved since the sync base, so there is
        // nothing to pull, as long as our head still holds what the base
        // holds. A reset can move the head behind it, and then the pull
        // goes on to bring back what the head lost. Our own head's tree,
        // our edition when the base is of our origin, or the memo answer
        // it at no read; otherwise one point read of our tree's region.
        if base.as_ref() == Some(&upstream_revision.tree) {
            let held = match (base_version, branch.revision()) {
                (_, Some(local)) if Some(&local.tree) == base.as_ref() => true,
                (Some(version), Some(local)) => head_observes(
                    &local,
                    &version,
                    &branch.contexts(),
                    &branch.records(),
                    &branch.subject(),
                    &erased(env),
                )
                .await?
                .unwrap_or(false),
                (_, None) | (None, Some(_)) => false,
            };
            if held {
                return Ok(PreparedPull::NoOp);
            }
        }

        // Checkpoint the head cell up front, capturing the version we read the
        // local revision at. The merge below is computed from this snapshot;
        // the commit phase publishes through this checkpoint, CAS'ing against
        // *this* version. So a commit that advances the head between now and
        // the cell write makes that publish fail rather than silently adopt the
        // new version and drop the commit (see `Cell::checkpoint`).
        let head = branch.revision.checkpoint();
        let local_revision = branch.revision();
        let local_tree = local_revision
            .as_ref()
            .map(|revision| revision.tree.clone());

        // The trees read through the env, which answers from the local
        // archive first and hydrates a block that hasn't been replicated
        // from the upstream's peer (lent above), or from whatever the
        // subject's branches track.
        let store = erased(env);
        let subject = branch.subject();
        let whose = Whose::of(&upstream);

        // The three trees: last-sync base, the upstream revision we're
        // merging in, and the local tree the merge integrates onto — an
        // absent base or local revision means that side is the empty
        // index. Hydration is lazy; blocks load on demand as the
        // differential walks them.
        let index_at = |tree: Option<&TreeReference>| match tree {
            Some(tree) => Index::at(subject.clone(), NodeHash::from(*tree.hash())),
            None => Index::empty_in(subject.clone()),
        };
        // The trees as the revisions name them. An arm that reads them
        // aligns them first (`migrate::aligned`): a tree a release before
        // the band laid out, an old client's head or the sync base it
        // left, is rewritten so the diffs compare like with like. The arms
        // that adopt or keep a head by root read nothing, and adopt a head
        // as it is: a head laid out the earlier way is migrated by the
        // next write or read that opens it.
        let base_tree = index_at(base.as_ref());
        let upstream_tree = index_at(Some(&upstream_revision.tree));
        let local_index = index_at(local_tree.as_ref());

        // The receiver's causal context: the per-origin watermark of the
        // local head's ancestry. This is the merge's memory of every
        // claim it has ever incorporated — the observed-remove screen
        // rejects incoming stale copies of claims the context has seen
        // but the cache no longer holds (deleted facts carry no
        // tombstone; see `notes/version-control.md`).
        //
        // Answered from the branch memo, or from the context region of the
        // local head's tree (local blocks, read once per head), or from the
        // head itself when it predates the region, or — only for lineages
        // minted before heads carried contexts — by the O(ancestry) walk,
        // once. Resolved only once a gate needs it: the two gates below
        // decide a follower's pull from the heads alone.
        let contexts = branch.contexts();
        let ours_doubted = doubts.as_ref().and_then(|doubts| doubts.ours.clone());
        let local_context = || async {
            match &local_revision {
                Some(revision) => {
                    let history = branch.history(env);
                    let known =
                        full_context(revision, &contexts, &subject, &store, &history).await?;
                    let mut known = recalled(known, revision, &subject, store).await?;
                    if let Some(doubts) = &ours_doubted {
                        known.context = Arc::new(doubts.believed(&known.context));
                    }
                    Ok::<_, DialogCorpusError>(known)
                }
                None => Ok(Known {
                    context: Arc::new(Context::new()),
                    sound: true,
                    told: true,
                }),
            }
        };

        // A replica with no head and no sync base adopts an upstream that
        // publishes a context by root: nothing it holds can contradict
        // anything, which is the fast-forward gate below with an empty
        // side. That needs nothing of the upstream's context, so none of
        // it is read here; it is remembered when the head carries it
        // inline. A commit on top needs only the head's own count and one
        // entry of its region, and the whole map is read by the first
        // gate that needs it.
        if local_revision.is_none()
            && base.is_none()
            && (upstream_revision.region || upstream_revision.context.is_some())
        {
            if let Some(context) = upstream_revision.inline_context() {
                let context = context.clone().believed_of(upstream_revision.edition);
                contexts.insert(upstream_revision.version(), Arc::new(context));
            }
            return Ok(PreparedPull::Merged(Box::new(Merged {
                branch,
                head,
                new_revision: upstream_revision.clone(),
                context: None,
                merges: upstream_revision.clone(),
                sync: upstream.with_tree(upstream_revision.tree.clone()),
                base,
                dropped: None,
                verdict: Verdict::met(&upstream_revision, local_revision.as_ref()),
                found: None,
            })));
        }

        // Nothing new: we have seen the upstream's head. A head's context
        // holds its own version and is closed under ancestry, so having
        // seen the head is having seen everything it has seen, and every
        // claim live there is live or covered here already: the merge
        // would change nothing. Keep the head and advance only the sync
        // base, so future diffs start from the upstream's current tree.
        // Decided from our own context and the head's version, at zero
        // reads, whatever shape the upstream's head is, and then held
        // against what its tree holds.
        // Two heads of one origin answer it from their editions alone, since
        // an origin's revisions form one chain; across origins it is one
        // entry of our own context (`head_observes`): the memo, or one point
        // read of our own tree's region.
        //
        // Where that takes a read, the opposite question is asked beside it,
        // of the upstream's tree: it is what the gate after this one asks
        // first, and the path it reads is the one that tells two writers
        // apart in this one. Its answer, and its failure, are left to them.
        //
        // The head's record in our tree, which has to be there where our head
        // has seen it, is asked for beside both, and waited for only then: its
        // path can be the longer one.
        let mut recorded = local_revision.as_ref().and_then(|current| {
            let version = upstream_revision.version();
            let known =
                version.origin == current.origin() || branch.based().checked().observes(&version);
            let tree = local_index.clone();
            let asked: Recorded<'_> =
                Box::pin(async move { twin::signed_in(&tree, &version, store).await });
            (!known).then(|| maybe_done(asked))
        });
        let seen = match &local_revision {
            None => false,
            Some(current) => match both_observe(
                (current, &upstream_revision),
                &mut recorded,
                &contexts,
                &branch.records(),
                &subject,
                store,
            )
            .await?
            {
                // What our head says of a line is not believed, so that it has
                // seen the head is asked of what is.
                _ if ours_doubted.is_some() => local_context()
                    .await?
                    .context
                    .observes(&upstream_revision.version()),
                Some(seen) => seen,
                None => local_context()
                    .await?
                    .context
                    .observes(&upstream_revision.version()),
            },
        };
        if let Some(current) = &local_revision
            && seen
        {
            // Its version is all that says it is held, and another replica
            // writing with the same key can have minted that too (see
            // `twin`). What tells is in its tree, and a head we took in from
            // another remote is one whose tree may never have been read here.
            // So this can take round trips, once for such a head, that a pull
            // answered by the version does not. Both roots are asked for
            // together.
            let mut doubted = None;
            if doubts.is_none()
                && current.tree != upstream_revision.tree
                && let (Some(theirs), _) = while_asking(
                    &mut recorded,
                    Box::pin(try_join(
                        twin::context_of(&upstream_revision, whose, &upstream_tree, store),
                        async { Ok(local_index.manifest(&store).await?) },
                    )),
                )
                .await?
            {
                let twins = Twins {
                    upstream: upstream.target(),
                    ours: Side::new(
                        current,
                        Whose::Ours,
                        local_context().await?.context,
                        &local_index,
                    ),
                    theirs: Side::new(&upstream_revision, whose, Arc::new(theirs), &upstream_tree),
                    base: (base.as_ref())
                        .map(|_| (base_tree.clone(), base_version, base_doubts.clone())),
                    checked: branch.based().checked(),
                };
                // Whether our tree holds that head, or our head only says so,
                // on the word of a peer it took the claim over from.
                let held = async {
                    match recorded.as_mut() {
                        Some(recorded) => {
                            Pin::new(&mut *recorded).await;
                            Pin::new(recorded).take_output().unwrap_or(Ok(false))
                        }
                        None => Ok(true),
                    }
                };
                let asked = join(Box::pin(twins.twins(branch, store, env)), held).await;
                let held = asked.1?;
                doubted = asked.0?;
                let given_up = doubted
                    .as_ref()
                    .is_some_and(|doubted| doubted.ours.is_some());
                if !held || given_up {
                    doubted = Box::pin(twins.refuse(branch, store, env)).await?;
                }
                // Our head does not hold it after all.
                if let Some(doubts) = doubted.take_if(|doubted| doubted.ours.is_some()) {
                    let merge = doubting(branch, upstream, upstream_revision, doubts, env);
                    return Box::pin(merge).await;
                }
            }
            return Ok(PreparedPull::Merged(Box::new(Merged {
                branch,
                head,
                new_revision: current.clone(),
                context: None,
                merges: upstream_revision.clone(),
                sync: upstream.with_tree(upstream_revision.tree.clone()),
                base,
                dropped: None,
                verdict: doubted.map_or_else(
                    || Verdict::met(&upstream_revision, local_revision.as_ref()),
                    Verdict::doubting,
                ),
                found: None,
            })));
        }

        // The upstream's full context, resolved at most once and only by the
        // paths that need it: the memo, the head's inline context, or its
        // tree's context region (its root and the region's few leaves, read
        // through the store that serves its blocks). `None` for a head
        // minted before heads carried a context, for which the paths that
        // compare contexts are skipped.
        let upstream_context = || async {
            let head = &upstream_revision;
            match published_context(head, whose, &contexts, &subject, &store).await? {
                Some(known) => recalled(known, head, &subject, store).await.map(Some),
                None => Ok(None),
            }
        };

        // Fast-forward adoption: we have no novelty of our own (our tree is
        // exactly the sync base) and the upstream has seen our head, so
        // everything we have. Nothing we know could contradict what
        // survived its screen, so its tree is adopted by root: no diff, no
        // import. Blocks hydrate lazily on demand like any partially
        // replicated region — this is what keeps pull cost independent of
        // upstream churn in regions we never touch, and what makes adopting
        // a deep history free.
        //
        // Whether the upstream has seen our head is one entry of its
        // context. When the two heads share an origin (a replica following
        // an upstream it fast-forwarded from before), that origin's
        // revisions form one chain, so an upstream head at or above ours
        // has seen ours: zero reads. Otherwise the entry is one point read of
        // the upstream's region, its root and the path to one leaf, however
        // many origins it holds (`head_observes`).
        if base.as_ref().map(|base| base.hash()) == local_tree.as_ref().map(|tree| tree.hash()) {
            let seen = match &local_revision {
                None => true,
                Some(local) => head_observes(
                    &upstream_revision,
                    &local.version(),
                    &contexts,
                    &branch.records(),
                    &subject,
                    &store,
                )
                .await?
                .unwrap_or(false),
            };
            if seen {
                return Ok(PreparedPull::Merged(Box::new(Merged {
                    branch,
                    head,
                    new_revision: upstream_revision.clone(),
                    context: None,
                    merges: upstream_revision.clone(),
                    sync: upstream.with_tree(upstream_revision.tree.clone()),
                    base,
                    dropped: None,
                    verdict: Verdict::met(&upstream_revision, local_revision.as_ref()),
                    found: None,
                })));
            }
        }

        // A merge looks up in the upstream's tree what our head changed since
        // the base, whichever of the two its changes are written into. Where
        // the context has to be read from that tree, those look-ups' nodes
        // are asked for beside it, and not after it. The merge doesn't wait
        // for them: what is still to come is read beside its own reads.
        let mut landing = None;
        let upstream_known = {
            let mut known = Box::pin(upstream_context());
            match poll!(known.as_mut()) {
                Poll::Ready(known) => known?,
                Poll::Pending => {
                    let ahead = Box::pin(open_landings(
                        base.as_ref().map(|_| base_tree.clone()),
                        local_revision.as_ref().map(|_| local_index.clone()),
                        upstream_tree.clone(),
                        store,
                    ));
                    match select(known, ahead).await {
                        Either::Left((known, ahead)) => {
                            landing = Some(ahead);
                            known?
                        }
                        Either::Right(((), known)) => known.await?,
                    }
                }
            }
        };
        let Known {
            context: local_context,
            sound,
            told,
        } = local_context().await?;

        // A side whose region does not hold its context gives the merges a
        // tree with the region it should have, so that the head they mint
        // carries nothing malformed on (see `repair`).
        let local_index = match &local_revision {
            Some(local) if !sound => {
                Box::pin(repaired(
                    &branch.subject(),
                    local_index,
                    local,
                    &local_context,
                    store,
                    env,
                ))
                .await?
            }
            _ => local_index,
        };
        let upstream_sound = upstream_known.as_ref().is_none_or(|known| known.sound);
        let both_told = told && upstream_known.as_ref().is_none_or(|known| known.told);
        let upstream_tree = match &upstream_known {
            Some(known) if !known.sound => {
                let (head, context) = (&upstream_revision, &known.context);
                Box::pin(repaired(
                    &branch.subject(),
                    upstream_tree,
                    head,
                    context,
                    store,
                    env,
                ))
                .await?
            }
            _ => upstream_tree,
        };
        let upstream_context = upstream_known.map(|known| known.context);
        let upstream_context = match doubts.as_ref().and_then(|doubts| doubts.theirs.as_ref()) {
            Some(doubts) => upstream_context.map(|claimed| Arc::new(doubts.believed(&claimed))),
            None => upstream_context,
        };

        // Two writers under one key: commits both heads claim under one
        // version that are not the same commits. The merges below would take
        // each side's as held by the other, so each is refused on them before
        // it moves or remembers anything (see `twin`). A merge asks while it
        // integrates: both start from the two contexts, so what tells is read
        // in the round trips the merge takes.
        let twins = local_revision
            .as_ref()
            .filter(|_| doubts.is_none())
            .zip(upstream_context.as_ref())
            .map(|(local, theirs)| {
                Box::new(Twins {
                    upstream: upstream.target(),
                    ours: Side::new(local, Whose::Ours, local_context.clone(), &local_index),
                    theirs: Side::new(&upstream_revision, whose, theirs.clone(), &upstream_tree),
                    base: (base.as_ref())
                        .map(|_| (base_tree.clone(), base_version, base_doubts.clone())),
                    checked: branch.based().checked(),
                })
            });

        // Whatever lands from here on was held against the trees: what is not
        // believed of the two contexts is out of them. Without a head of our
        // own, or a context of the upstream's, nothing is compared.
        let compared = upstream_context.as_ref();
        let compared = compared.filter(|_| local_revision.is_some());
        let checked = compared.map(|theirs| {
            let mut checked = Context::clone(&local_context);
            checked.merge(theirs);
            checked
        });
        let asked = async {
            match &twins {
                Some(twins) => Box::pin(twins.refuse(branch, store, env)).await,
                None => Ok(None),
            }
        };

        // The merges below run three ways from the sync base: they take
        // everything the base holds as already in our head, and anything
        // the base holds that the upstream lacks as removed upstream. Both
        // hold only while both heads hold the revision whose tree the base
        // is, and nothing else keeps that true. A reset can move either
        // head behind the base, and a head kept against a rival merge (see
        // below) records the rival's tree as the base without holding it.
        // Merging from such a base drops what only the base held, records
        // and facts alike, or removes from our head what the upstream never
        // removed. So a base either head does not hold is not merged from.
        // Decided from the two contexts, which are in hand, at no read. An
        // upstream head that publishes no context is trusted on our side
        // alone.
        //
        // When our tree is the base, the base's revision is our head, known
        // whatever the bases cell says, and the question is only whether
        // the upstream holds it. Otherwise a base whose revision is unknown
        // (see `base_version`) is not merged from: unknown is not trusted,
        // since trusting it is what lost facts. The gates above have
        // already adopted or kept a head wherever one side has seen the
        // other, so what reaches here is a real merge, and it runs from no
        // base once; the sync it records writes the revision.
        let base_version = base_version.or_else(|| {
            local_revision
                .as_ref()
                .filter(|local| base.as_ref() == Some(&local.tree))
                .map(Revision::version)
        });
        let base_held = match (&base, base_version) {
            (Some(base), Some(version)) => {
                (local_tree.as_ref() == Some(base) || local_context.observes(&version))
                    && upstream_context
                        .as_deref()
                        .is_none_or(|theirs| theirs.observes(&version))
            }
            (Some(_), None) => false,
            (None, _) => true,
        };
        if !base_held {
            // An upstream that has seen our head holds all of it, so its
            // tree is adopted by root, as the fast-forward gate above does
            // for a base that is our tree: the shape a reset to an older
            // head of the upstream's own line leaves.
            if let (Some(local), Some(theirs)) = (&local_revision, upstream_context.as_deref())
                && theirs.observes(&local.version())
                && upstream_sound
            {
                if let Some(doubts) = asked.await? {
                    let merge = doubting(branch, upstream, upstream_revision, doubts, env);
                    return Box::pin(merge).await;
                }
                return Ok(PreparedPull::Merged(Box::new(Merged {
                    branch,
                    head,
                    new_revision: upstream_revision.clone(),
                    context: None,
                    merges: upstream_revision.clone(),
                    sync: upstream.with_tree(upstream_revision.tree.clone()),
                    base,
                    dropped: None,
                    verdict: Verdict::sound(&checked),
                    found: None,
                })));
            }
        }
        // What the merges run from: the base when our head holds it, and
        // otherwise nothing, so every claim and record the upstream holds
        // is integrated, screened as on a first contact.
        let merge_base = if base_held { base.clone() } else { None };
        let base_tree = if base_held { base_tree } else { index_at(None) };

        // Replicas that have never observed one another (no origin in
        // common, see `merge::unacquainted`) integrate each other's
        // changes unscreened: every screen is provably a no-op, and the
        // history screen in particular would otherwise scan the other
        // tree once per covering record, the first of them a root-to-
        // leaf descent, before the integrate can begin. This is the
        // shape of a device joining a persona it was seeded apart
        // from. Decided from the two watermarks; an upstream that
        // published no watermark is screened as before, and so is a side
        // whose watermark may leave out an origin.
        let gave_up =
            local_context.gave_up() || (upstream_context.as_deref()).is_some_and(Context::gave_up);
        let unacquainted = both_told
            && doubts.is_none()
            && upstream_context
                .as_deref()
                .is_some_and(|theirs| merge::unacquainted(&local_context, theirs));

        // Rival merges: two replicas that pulled each other at the same
        // moment each minted a merge of the same history. The two hold
        // the same data and differ only by their own revision records, so
        // a merge of them matches neither tree, and minting it would hand
        // the other side a new rival, round after round. Settle on the
        // greater version instead, which both sides choose alike: the
        // greater side keeps its head and advances only the sync base; the
        // lesser adopts the greater head by its root, as a fast-forward
        // does. The lesser merge holds no claim of its own, so dropping it
        // loses nothing, and its version is never minted again: the next
        // revision of its origin sits above the adopted head's edition.
        // Neither rival has seen the other, so this cannot be one of the
        // two gates above.
        if let Some(local) = &local_revision
            && doubts.is_none()
            && let Some(theirs) = &upstream_context
            && let Some(ours) = rival_merges(
                &subject,
                store,
                (local, &local_context),
                (&upstream_revision, theirs),
            )
            .await?
        {
            if let Some(doubts) = asked.await? {
                let merge = doubting(branch, upstream, upstream_revision, doubts, env);
                return Box::pin(merge).await;
            }
            let (new_revision, dropped) = if upstream_revision.version() > local.version() {
                // Another replica may have taken our merge already. Our
                // next revision carries its record (see `dropped`).
                let sides = [&*local_context, &**theirs];
                branch.dropped().keep([ours], sides);
                (upstream_revision.clone(), Some(local.version()))
            } else {
                (local.clone(), None)
            };
            return Ok(PreparedPull::Merged(Box::new(Merged {
                branch,
                head,
                new_revision,
                context: None,
                merges: upstream_revision.clone(),
                sync: upstream.with_tree(upstream_revision.tree.clone()),
                base,
                dropped,
                verdict: Verdict::sound(&checked),
                found: None,
            })));
        }

        // The upstream published its watermark: the merge paths below that
        // pick a direction or a strategy compare the two contexts. Both may
        // start from its tree, which one that is doubted does not take part
        // in: its changes are screened onto ours below.
        if let Some(their_context) = &upstream_context
            && onto == Onto::Either
            && !gave_up
        {
            let theirs: &Context = their_context;
            // The graft merge, for tracked pulls where at least one
            // side's delta is substantial: partition the key space by
            // each side's node-level divergence from the sync base,
            // stitch the merged tree from whole subtrees of the
            // unilaterally-changed spans (adopted by hash, unread), and
            // do real merge work only where both sides changed. Cost is
            // the intersection of the two change sets plus coverage and
            // seams, independent of either side's bulk.
            //
            // Tiny deltas skip the graft: a couple of commits fragment
            // into as many divergence spans as they have keys, and the
            // stitch pays edge-spine lifts per piece that a direct
            // replay of so few entries never touches. Below the
            // threshold the direct paths (replay ours or screen theirs,
            // whichever side is smaller) are strictly cheaper; the
            // graft's economics need bulk on both sides.
            if let Some(local) = &local_revision
                && let Some(base_sync) = &merge_base
                && local_context
                    .divergence(theirs)
                    .min(theirs.divergence(&local_context))
                    > SMALL_DIVERGENCE
            {
                let tree_store = store;
                // The three trees, aligned: a side a release before the
                // band laid out meets the others rewritten.
                let _ = base_sync;
                let base_tree = aligned(branch, base_tree.clone(), &store, env).await?;
                let local_tree = aligned(branch, local_index.clone(), &store, env).await?;
                let upstream_tree = aligned(branch, upstream_tree.clone(), &store, env).await?;

                // Node-level divergence spans of each side against the
                // base: conservative supersets read from the pruned diff
                // frontiers, no entry enumeration.
                let full = merge::full_scope();
                let ours_spans = merge::spans_from_bounds(
                    dialog_search_tree::TreeDifference::compute_within(
                        &base_tree,
                        &local_tree,
                        &tree_store,
                        &tree_store,
                        &full,
                    )
                    .await?
                    .divergent_bounds(),
                );
                let theirs_spans = merge::spans_from_bounds(
                    beside(
                        dialog_search_tree::TreeDifference::compute_within(
                            &base_tree,
                            &upstream_tree,
                            &tree_store,
                            &tree_store,
                            &full,
                        ),
                        landing,
                    )
                    .await?
                    .divergent_bounds(),
                );
                let pieces = merge::partition_spans(&ours_spans, &theirs_spans);
                // The context region is never integrated entry by entry: the
                // merge revision minted below writes its full context there.
                let contested = merge::without_context(
                    pieces
                        .iter()
                        .filter(|(_, source)| *source == merge::SpanSource::Contested)
                        .map(|(span, _)| span.clone())
                        .collect(),
                );

                // Stitch: each unilaterally-changed span adopts the
                // changed side's subtree; unchanged space is identical
                // in all three trees. Contested spans start from the
                // BIGGER divergence's content and take the smaller
                // side's screened changes below, so the entry-level work
                // inside contested spans also tracks the smaller side.
                let ours_smaller =
                    local_context.divergence(theirs) <= theirs.divergence(&local_context);
                let contested_substrate = if ours_smaller {
                    &upstream_tree
                } else {
                    &local_tree
                };
                let stitch_pieces = pieces
                    .iter()
                    .map(|(span, source)| dialog_search_tree::Piece::Range {
                        source: match source {
                            merge::SpanSource::Ours => &local_tree,
                            merge::SpanSource::Contested => contested_substrate,
                            merge::SpanSource::Theirs => &upstream_tree,
                        },
                        range: span.clone(),
                    })
                    .collect();
                let mut stitched =
                    dialog_search_tree::TransientTree::stitch(&subject, stitch_pieces, &tree_store)
                        .await?;

                // Contested spans: apply the smaller side's screened
                // delta onto the substrate. Data adds screen by the
                // SUBSTRATE side's watermark (an add it observed is
                // either already present or was covered by its log);
                // removes stay byte-guarded; history and coverage
                // entries are append-only and observed copies are
                // already in the substrate, so the same screen passes
                // exactly the novel ones.
                if !contested.is_empty() {
                    let (changed_side, screen_context) = if ours_smaller {
                        (&local_tree, their_context.clone())
                    } else {
                        (&upstream_tree, local_context.clone())
                    };
                    // Every one of pull's differentials is streamed to
                    // completion, so the eager prefetch fetches each
                    // frontier level in one round trip instead of one
                    // per node; against a hydrating store that turns a
                    // per-block network chain into a per-level one.
                    let changes = base_tree.differentiate_within_with(
                        changed_side,
                        &contested,
                        &tree_store,
                        &tree_store,
                        dialog_search_tree::Prefetch::Eager,
                    );
                    let screened = if unacquainted {
                        Either::Left(changes)
                    } else {
                        Either::Right(merge::screen_data(changes, screen_context))
                    };
                    stitched = Box::pin(stitched.integrate(screened, &tree_store)).await?;
                }

                // Coverage repair: every covering record either side
                // minted since the base retires the covered claims still
                // live in the stitched tree. Both coverage deltas are
                // scoped diffs over the compact coverage region, so this
                // costs deletions-and-replacements, never churn. Repair
                // is version-exact, so its order relative to the
                // contested integrate is immaterial: a re-assert mints a
                // fresh version no coverage names.
                //
                // The records are taken a group at a time. Those of a group
                // are settled together, each against the tree as the group
                // before left it: what one reads does not wait for another's.
                let coverage_scope = merge::coverage_scope();
                let [of_ours, of_theirs] = [&local_tree, &upstream_tree].map(|to| {
                    base_tree.differentiate_within_with(
                        to,
                        &coverage_scope,
                        &tree_store,
                        &tree_store,
                        dialog_search_tree::Prefetch::Eager,
                    )
                });
                // Each record says by a flag whether it is ours: a reference
                // to its tree here would keep the pull from being spawned
                // (rust-lang/rust#100013).
                let records = stream::StreamExt::chain(
                    of_ours.map_ok(|change| (true, change)),
                    of_theirs.map_ok(|change| (false, change)),
                )
                .try_filter_map(|(ours, change)| {
                    ready(Ok(covering(change).map(|record| (ours, record))))
                })
                .try_chunks(merge::SCREEN_LOOKAHEAD);
                futures_util::pin_mut!(records);
                while let Some(records) = records.try_next().await.map_err(|error| error.1)? {
                    let mut settling = Vec::with_capacity(records.len());
                    for (ours, record) in &records {
                        let tree = if *ours { &local_tree } else { &upstream_tree };
                        settling.push(covered_by(record, &stitched, tree, &tree_store));
                    }
                    let covered = try_join_all(settling).await?;
                    let covered = covered.into_iter().flatten();
                    stitched = Box::pin(without(stitched, covered, store)).await?;
                }

                let mut delta = ArchiveDelta::zero();
                let mut merged = stitched.persist(delta.nodes())?;
                let merged_tree = TreeReference::from(*merged.root().as_bytes());

                if let Some(doubts) = asked.await? {
                    let merge = doubting(branch, upstream, upstream_revision, doubts, env);
                    return Box::pin(merge).await;
                }
                // Head selection mirrors the other merge paths, so
                // mutual pulls quiesce.
                if merged_tree == upstream_revision.tree {
                    contexts.insert(upstream_revision.version(), their_context.clone());
                    return Ok(PreparedPull::Merged(Box::new(Merged {
                        branch,
                        head,
                        new_revision: upstream_revision.clone(),
                        context: None,
                        merges: upstream_revision.clone(),
                        sync: upstream.with_tree(upstream_revision.tree.clone()),
                        base,
                        dropped: None,
                        verdict: Verdict::sound(&checked),
                        found: None,
                    })));
                }
                if merged_tree == local.tree {
                    return Ok(PreparedPull::Merged(Box::new(Merged {
                        branch,
                        head,
                        new_revision: local.clone(),
                        context: None,
                        merges: upstream_revision.clone(),
                        sync: upstream.with_tree(upstream_revision.tree.clone()),
                        base,
                        dropped: None,
                        verdict: Verdict::sound(&checked),
                        found: None,
                    })));
                }

                let authority = Identify.perform(env).await?;
                let branch_entity =
                    crate::branch_of(branch.of(), authority.profile(), branch.name());
                // Mint at the merged tree as it stands; the root is
                // finalized once the merge's own record is in the tree.
                let revision = local
                    .merge(
                        &upstream_revision,
                        merged_tree.clone(),
                        branch_entity.clone(),
                        authority.did(),
                    )
                    .map_err(DialogCorpusError::from)?;
                // The merged head's context is the union of both sides' plus
                // its own version. The stitched tree's
                // context region is pieced from both sides' regions, so the
                // entries either side may hold differently are written.
                let mut context = Context::clone(&local_context);
                context.merge(theirs);
                let carried = branch.dropped().advance(&mut context, revision.version());
                let revision = record_merge::<_, PullError>(
                    revision,
                    (
                        authority.profile(),
                        vec![local.version(), upstream_revision.version()],
                        &carried,
                    ),
                    &context,
                    &[
                        held(local, &local_context),
                        held(&upstream_revision, theirs),
                    ],
                    (&mut merged, &mut delta),
                    store,
                    env,
                )
                .await?;

                persist(&subject, &mut delta, env).await?;

                return Ok(PreparedPull::Merged(Box::new(Merged {
                    branch,
                    head,
                    new_revision: revision,
                    context: Some(Arc::new(context)),
                    merges: upstream_revision.clone(),
                    sync: upstream.with_tree(upstream_revision.tree.clone()),
                    base,
                    dropped: None,
                    verdict: Verdict::sound(&checked),
                    found: None,
                })));
            }
            // Reverse replay, for first contact when we are the smaller
            // side: no sync base exists, so the graft has no third tree
            // to partition against. Adopt their tree as the substrate
            // and replay our (whole, but smaller) delta onto it.
            //
            // This is the same screened merge with the roles swapped,
            // which is what makes it exact in every case. The screen
            // rules only ever consult the RECEIVER's state, and here the
            // receiver is the upstream: our data delta runs through R1
            // against THEIR published watermark (an add they have
            // observed is either already live there, a no-op, or was
            // covered by their log, where applying it would resurrect a
            // deletion; our fresh claims are above their watermark and
            // pass as news), our removes stay byte-guarded against their
            // tree (R2), and our history delta screens their tree
            // directly (R3: a fact we adopted after the sync base and
            // then covered nets to nothing in our data diff, so only our
            // covering record can retire their live copy). Their novelty
            // needs no screen at all: nothing they minted unseen by us
            // can have been covered by us.
            //
            // Direction is chosen by comparing the two watermarks'
            // divergence masses (summed per-origin edition excess over
            // the other side; editions count writes, so the excess is a
            // zero-read proxy for delta size): replay our delta onto
            // their tree when ours is the smaller side, screen their
            // delta onto our tree otherwise. Reads then track the
            // smaller divergence, never the larger side's churn — in
            // both directions of asymmetry. A replica that adopted a
            // bulky third upstream screens a small tracked upstream's
            // delta in rather than replaying the adopted bulk out; a
            // small replica facing a churning upstream replays only
            // what it holds. This applies on tracked and first-contact
            // pulls alike.
            else if let Some(local) = &local_revision
                && local_context.divergence(theirs) <= theirs.divergence(&local_context)
            {
                let tree_store = store;
                // The trees, aligned, their tree the substrate.
                let base_tree = aligned(branch, base_tree.clone(), &store, env).await?;
                let local_tree = aligned(branch, local_index.clone(), &store, env).await?;
                let upstream_tree = aligned(branch, upstream_tree.clone(), &store, env).await?;
                let mut merged = upstream_tree.clone();
                let upstream_snapshot = upstream_tree.clone();

                let history_scope = merge::history_scope();
                let data_scope = merge::data_scope();
                let history_changes = base_tree.differentiate_within_with(
                    &local_tree,
                    &history_scope,
                    &tree_store,
                    &tree_store,
                    dialog_search_tree::Prefetch::Eager,
                );
                let data_changes = base_tree.differentiate_within_with(
                    &local_tree,
                    &data_scope,
                    &tree_store,
                    &tree_store,
                    dialog_search_tree::Prefetch::Eager,
                );
                let screen_store = store;
                let screened_history = if unacquainted {
                    Either::Left(history_changes)
                } else {
                    Either::Right(merge::screen_history(
                        history_changes,
                        upstream_snapshot,
                        screen_store,
                    ))
                };
                let screened_data = if unacquainted {
                    Either::Left(data_changes)
                } else {
                    Either::Right(merge::screen_data(data_changes, their_context.clone()))
                };

                let mut delta = ArchiveDelta::zero();
                let integrated = Box::pin(merged.edit().integrate_in_turn(
                    screened_history,
                    screened_data,
                    &tree_store,
                ));
                let (integrated, doubts) = beside(join(integrated, asked), landing).await;
                if let Some(doubts) = doubts? {
                    let merge = doubting(branch, upstream, upstream_revision, doubts, env);
                    return Box::pin(merge).await;
                }
                merged = integrated?.persist(delta.nodes())?;
                let merged_tree = TreeReference::from(*merged.root().as_bytes());

                // The replay can degenerate, and the head selection must
                // mirror the screened path's arms or mutual pulls mint
                // merge revisions forever instead of quiescing. Nothing
                // effective replayed (their tree stands): adopt their
                // head. Nothing of theirs was new (our tree stands):
                // keep our head and advance only the sync base. In both
                // arms the integrate produced no new nodes, so there is
                // nothing to import.
                if merged_tree == upstream_revision.tree {
                    contexts.insert(upstream_revision.version(), their_context.clone());
                    return Ok(PreparedPull::Merged(Box::new(Merged {
                        branch,
                        head,
                        new_revision: upstream_revision.clone(),
                        context: None,
                        merges: upstream_revision.clone(),
                        sync: upstream.with_tree(upstream_revision.tree.clone()),
                        base,
                        dropped: None,
                        verdict: Verdict::sound(&checked),
                        found: None,
                    })));
                }
                if merged_tree == local.tree {
                    return Ok(PreparedPull::Merged(Box::new(Merged {
                        branch,
                        head,
                        new_revision: local.clone(),
                        context: None,
                        merges: upstream_revision.clone(),
                        sync: upstream.with_tree(upstream_revision.tree.clone()),
                        base,
                        dropped: None,
                        verdict: Verdict::sound(&checked),
                        found: None,
                    })));
                }

                // Mint the merge revision exactly as the screened path
                // does; its context needs no derivation at all: the
                // merged ancestry is both parents', and both watermarks
                // are in hand.
                let authority = Identify.perform(env).await?;
                let branch_entity =
                    crate::branch_of(branch.of(), authority.profile(), branch.name());
                // Mint at the merged tree as it stands; the root is
                // finalized once the merge's own record is in the tree.
                let revision = local
                    .merge(
                        &upstream_revision,
                        merged_tree.clone(),
                        branch_entity.clone(),
                        authority.did(),
                    )
                    .map_err(DialogCorpusError::from)?;
                // The merged head's context is the union of both sides' plus
                // its own version. The merged tree started as
                // theirs, so its context region is theirs, and the entries it
                // holds differently are written.
                let mut context = Context::clone(&local_context);
                context.merge(theirs);
                let carried = branch.dropped().advance(&mut context, revision.version());
                let revision = record_merge::<_, PullError>(
                    revision,
                    (
                        authority.profile(),
                        vec![local.version(), upstream_revision.version()],
                        &carried,
                    ),
                    &context,
                    &[held(&upstream_revision, theirs)],
                    (&mut merged, &mut delta),
                    store,
                    env,
                )
                .await?;

                persist(&subject, &mut delta, env).await?;

                return Ok(PreparedPull::Merged(Box::new(Merged {
                    branch,
                    head,
                    new_revision: revision,
                    context: Some(Arc::new(context)),
                    merges: upstream_revision.clone(),
                    sync: upstream.with_tree(upstream_revision.tree.clone()),
                    base,
                    dropped: None,
                    verdict: Verdict::sound(&checked),
                    found: None,
                })));
            }
        }

        // Integrate the *upstream's* changes since the sync base onto
        // the local tree (see [`integrate`]).
        // The trees, aligned. An upstream head laid out the earlier way is
        // not adopted here: the head minted below descends from it over
        // its rewrite, so this replica's head is one it writes into.
        let base_tree = aligned(branch, base_tree, &store, env).await?;
        let upstream_tree = aligned(branch, upstream_tree, &store, env).await?;
        let local_index = aligned(branch, local_index, &store, env).await?;
        let upstream_rewritten =
            upstream_tree.root() != &NodeHash::from(*upstream_revision.tree.hash());
        // The local context as it stood: the merged tree started as ours, so
        // its context region is what this held.
        // What was not believed of it, the head minted here states anew.
        let local_full = match &ours_doubted {
            Some(doubts) => Arc::new(doubts.stated(&local_context)),
            None => Arc::clone(&local_context),
        };
        let integrated = Box::pin(integrate::<PullError>(
            (Some(&base_tree), &upstream_tree, local_index),
            local_context,
            unacquainted,
            (doubts.unwrap_or_default()).after(upstream_context.as_ref()),
            branch.archive(),
            store,
        ));
        let (integrated, doubts) = beside(join(integrated, asked), landing).await;
        if let Some(doubts) = doubts? {
            let merge = doubting(branch, upstream, upstream_revision, doubts, env);
            return Box::pin(merge).await;
        }
        let Integrated {
            mut merged,
            mut delta,
            context: merged_context,
            unseen: _,
        } = integrated?;
        let merged_tree = TreeReference::from(*merged.root().as_bytes());
        let had_local_head = local_revision.is_some();
        let new_revision = match local_revision {
            // Merging produced the upstream tree verbatim (fast-forward):
            // adopt the upstream revision — there's nothing novel to
            // attribute. History lives in the same tree, so trees being
            // identical means histories are identical too: any novel local
            // record would have made the roots differ.
            _ if merged_tree == upstream_revision.tree => upstream_revision.clone(),
            // Branch has no prior revision; adopt the upstream
            // revision directly (its identity still applies). Not when
            // its tree was rewritten under the band: the head minted
            // below descends from it over the rewrite.
            None if !upstream_rewritten => upstream_revision.clone(),
            // The upstream had nothing we lack (its novelty was already
            // in our ancestry, or was screened out as covered): the
            // local head stands. No revision is minted — only the sync
            // base advances, so the next pull from this upstream is
            // incremental.
            Some(current) if merged_tree == current.tree => current.clone(),
            // Real three-way merge: mint a revision attributed to the
            // current authority combining both sides. The merged tree
            // already unions the two sides' recorded history (the local
            // side's records rode the differential like any other entries);
            // the merge's own DAG edge and attribute claims — cause listing
            // both parents — are recorded on top, so conflict detection
            // keeps working across the sync boundary. The placeholder tree
            // root is replaced once those records are in the tree.
            local => {
                let authority = Identify.perform(env).await?;
                let branch_entity =
                    crate::branch_of(branch.of(), authority.profile(), branch.name());
                // Mint at the merged tree as it stands; the root is
                // finalized once the merge's own record is in the tree.
                let (revision, parents) = match &local {
                    Some(local) => (
                        local
                            .merge(
                                &upstream_revision,
                                merged_tree.clone(),
                                branch_entity.clone(),
                                authority.did(),
                            )
                            .map_err(DialogCorpusError::from)?,
                        vec![local.version(), upstream_revision.version()],
                    ),
                    // No head of our own, and an upstream head laid out
                    // the earlier way: the head minted over its rewrite
                    // descends from it alone.
                    None => (
                        upstream_revision
                            .advance(merged_tree.clone(), branch_entity.clone(), authority.did())
                            .map_err(DialogCorpusError::from)?,
                        vec![upstream_revision.version()],
                    ),
                };
                // The minted head publishes its watermark: the merged
                // context plus its own version, its active set signed with
                // the rest of the head and the whole of it in the tree's
                // context region, so peers can adopt it without walking.
                // The merged tree started as ours (or as the empty tree,
                // with no head of our own), so its region is what ours held.
                let mut context = merged_context.clone();
                let carried = branch.dropped().advance(&mut context, revision.version());
                let started = local.as_ref().and_then(|local| held(local, &local_full));
                record_merge::<_, PullError>(
                    revision,
                    (authority.profile(), parents, &carried),
                    &context,
                    &[started],
                    (&mut merged, &mut delta),
                    store,
                    env,
                )
                .await?
            }
        };

        // Remember the new head's context: the merged context plus the
        // head itself. Exact for every arm — an adopted head's ancestry
        // is covered by the sync base (whose records entered the local
        // ancestry with the pulls that established it) plus the delta; a
        // minted merge adds its own version; an unchanged head folds
        // only versions it already had. The next pull answers from the
        // memo instead of paying the ancestry walk. The one shape where
        // base records may be in neither side is a branch with no head
        // but a stale nonempty sync base — an inconsistent state; skip
        // the memo and let the next pull derive by the walk.
        let context = (had_local_head || base.is_none()).then(|| {
            let mut context = merged_context;
            branch
                .dropped()
                .advance(&mut context, new_revision.version());
            Arc::new(context)
        });

        // Persist the merged tree's pending nodes to the local archive
        // before referencing its root in a revision. The whole flush
        // travels as one `Import` invocation: block buffers are
        // reference-counted (nothing is copied on the way in) and
        // providers with native batching persist it in a single round
        // trip.
        persist(&subject, &mut delta, env).await?;

        Ok(PreparedPull::Merged(Box::new(Merged {
            branch,
            head,
            new_revision,
            context,
            merges: upstream_revision.clone(),
            sync: upstream.with_tree(upstream_revision.tree),
            base,
            dropped: None,
            verdict: Verdict::sound(&checked),
            found: None,
        })))
    }
}

/// Runs `work` to its end, and `ahead` beside it for as long as that takes.
async fn beside<T>(
    work: impl Future<Output = T>,
    ahead: Option<impl Future<Output = ()> + Unpin>,
) -> T {
    let Some(ahead) = ahead else {
        return work.await;
    };
    futures_util::pin_mut!(work);
    match select(work, ahead).await {
        Either::Left((done, _)) => done,
        Either::Right(((), work)) => work.await,
    }
}

/// Reads the nodes of `theirs` that looking up what `ours` changed since `base`
/// needs, the first [`LANDINGS`] changes of it. Advisory: whatever fails here is
/// read again by the merge that needs it.
async fn open_landings(
    base: Option<Index>,
    ours: Option<Index>,
    theirs: Index,
    store: &dyn TreeEnv,
) {
    let (Some(base), Some(ours)) = (base, ours) else {
        return;
    };
    let mut scope: Vec<_> = merge::history_scope().into_iter().collect();
    scope.extend(merge::data_scope());
    let changes = base.differentiate_within_with(
        &ours,
        &scope,
        &store,
        &store,
        dialog_search_tree::Prefetch::Eager,
    );
    futures_util::pin_mut!(changes);
    let mut landings = Vec::new();
    while landings.len() < LANDINGS
        && let Some(Ok(change)) = stream::StreamExt::next(&mut changes).await
    {
        let (Change::Add(entry) | Change::Remove(entry)) = change;
        landings.push((entry.key.clone(), entry.key));
    }
    let theirs = dialog_search_tree::HitchhikerTree::open(&theirs);
    theirs.open_ahead(&landings, &store).await;
}

/// Whether `ours` has seen `theirs`, as [`head_observes`] answers it. When that
/// reads our tree, what tells whether `theirs` has seen `ours` is read from its
/// tree in the same round trips, and `recorded` is begun. Its answer is left to
/// the caller, and not waited for.
async fn both_observe(
    (ours, theirs): (&Revision, &Revision),
    recorded: &mut Option<MaybeDone<Recorded<'_>>>,
    contexts: &ContextCache,
    records: &RecordCache,
    subject: &Subject,
    store: &dyn TreeEnv,
) -> Result<Option<bool>, DialogCorpusError> {
    let (our, their) = (ours.version(), theirs.version());
    let mut asked = Box::pin(head_observes(
        ours, &their, contexts, records, subject, &store,
    ));
    // Answered from memory, or of one tree, there is nothing to read beside.
    if let Poll::Ready(seen) = poll!(asked.as_mut()) {
        return seen;
    }
    if ours.tree == theirs.tree {
        return asked.await;
    }
    let beside = Box::pin(head_observes(
        theirs, &our, contexts, records, subject, &store,
    ));
    let both = Box::pin(join(asked, beside));
    while_asking(recorded, both).await.0
}

/// What `work` answers, with `recorded` asked for beside it and not waited
/// for.
async fn while_asking<W: Future + Unpin>(
    recorded: &mut Option<MaybeDone<Recorded<'_>>>,
    mut work: W,
) -> W::Output {
    poll_fn(|task| {
        if let Some(recorded) = recorded.as_mut() {
            let _ = Pin::new(recorded).poll(task);
        }
        Pin::new(&mut work).poll(task)
    })
    .await
}

/// Whether our tree holds the record of a head, while it is asked for.
type Recorded<'a> =
    Pin<Box<dyn ConditionalSendFuture<Output = Result<bool, DialogCorpusError>> + 'a>>;

/// The coverage record `change` adds, with its key, when it names claims.
fn covering(change: Change<Key, State<Datum>>) -> Option<(Key, Datum)> {
    match change {
        Change::Add(Entry {
            key,
            value: State::Added(record),
            ..
        }) if !record.supersedes.is_empty() => Some((key, record)),
        _ => None,
    }
}

/// What the coverage record at `key` takes out of `stitched`: the entries of
/// its cell whose claims it names, as [`merge::taken`] settles them by the
/// history of `tree`, the side the record comes from. An entry may collapse
/// several same-value claims, so it can go in part.
///
/// Boxed, and its type erased, as many are held at once and what they read
/// should add nothing to the type of the pull.
fn covered_by<'a, Backend>(
    (key, record): &'a (Key, Datum),
    stitched: &'a TransientTree<Key, State<Datum>>,
    tree: &'a Index,
    storage: &'a Backend,
) -> CoveredBy<'a>
where
    Backend: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone,
{
    Box::pin(async move {
        // A record that names no cell this release can read is carried as it
        // is, and retires nothing.
        let Some(range) = merge::coverage_range(key) else {
            dialog_corpus::pass_over(
                Some(key.as_ref()),
                "a covering record's cell does not read".to_string(),
            );
            return Ok(Vec::new());
        };
        let candidates = stitched.stream_range(range, storage);
        futures_util::pin_mut!(candidates);
        let mut named = Vec::new();
        while let Some(candidate) = candidates.try_next().await? {
            if let State::Added(datum) = candidate.value
                && record.names(&datum)
            {
                named.push((candidate.key, datum));
            }
        }
        merge::taken((key, record), named, tree, storage).await
    })
}

/// `stitched` without what `covered` takes out of it.
async fn without(
    stitched: TransientTree<Key, State<Datum>>,
    covered: impl IntoIterator<Item = merge::Covered>,
    store: &dyn TreeEnv,
) -> Result<TransientTree<Key, State<Datum>>, DialogSearchTreeError> {
    let mut repairs = Vec::new();
    for (key, surviving) in merge::surviving(covered) {
        // A claim whose key does not parse is left as it is: its other
        // orderings cannot be read off it.
        let Some(keys) = merge::covered_keys(&key) else {
            continue;
        };
        let surviving = surviving.map(State::Added);
        repairs.extend(keys.into_iter().map(|key| (key, surviving.clone())));
    }
    stitched.buffer(repairs, &store).await
}

/// The coverage records of `tree` that name a commit `context` has not seen.
///
/// A head that no longer says it has seen a writer takes what that writer
/// wrote for news, and with it what was retracted. The record of a retraction
/// names the very claim, whoever is believed to have written it, so it holds
/// all the same. Between heads that gave nothing up there is no such record.
async fn covering_beyond(
    tree: &Index,
    context: &Context,
    store: &dyn TreeEnv,
) -> Result<Vec<(Key, Datum)>, DialogSearchTreeError> {
    let [scope] = merge::coverage_scope();
    let entries = tree.stream_range(scope, &store);
    futures_util::pin_mut!(entries);
    let mut records = Vec::new();
    while let Some(entry) = entries.try_next().await? {
        if let State::Added(record) = entry.value
            && record
                .supersedes
                .iter()
                .any(|version| !context.observes(version))
        {
            records.push((entry.key, record));
        }
    }
    Ok(records)
}

/// What `holder` says a writer wrote that did not, each as the retraction of
/// it.
///
/// A head that gave the claim to have seen a writer up holds what it was told
/// the writer wrote. What goes past the claim nobody ever said to have seen.
/// And once `other` has seen a commit itself, that tells: what it lacks of it
/// was made up. Left in the tree either would pass for a second writer under
/// the same key.
async fn made_up(
    (holder, holds): (&Index, &Context),
    (other, seen): (&Index, &Context),
    store: &dyn TreeEnv,
) -> Result<Vec<(Key, Datum)>, DialogSearchTreeError> {
    let given_up = seen
        .writers()
        .chain(holds.writers())
        .filter_map(|(origin, _)| {
            let claimed = holds.given_up_of(origin)?;
            Some((*origin, claimed))
        });
    let given_up: BTreeMap<_, _> = given_up.collect();
    let told = given_up.into_iter().flat_map(|(origin, claimed)| {
        let after = holds.get(&origin).map(|seen| seen.edition);
        let last = Edition::new(u64::MAX);
        merge::written_scopes(&origin, after, last).map(|scope| async move {
            let told: Vec<_> = holder.stream_range(scope, &store).try_collect().await?;
            let lacks = told.into_iter().map(|entry| async move {
                let Ok(version) = history_key_version(&entry.key) else {
                    return Ok(None);
                };
                let made_up = match seen.observes(&version) {
                    true => other.get(&entry.key, &store).await?.is_none(),
                    false => version.edition > claimed,
                };
                Ok::<_, DialogSearchTreeError>(made_up.then_some(entry.key))
            });
            try_join_all(lacks).await
        })
    });
    let told = try_join_all(told).await?;
    let made_up = told.into_iter().flatten().flatten().filter_map(|key| {
        let supersedes = vec![history_key_version(&key).ok()?];
        let mut retraction = Datum::default();
        retraction.retraction = true;
        retraction.supersedes = supersedes;
        Some((key, retraction))
    });
    Ok(made_up.collect())
}

/// The future of [`covered_by`].
type CoveredBy<'a> = Pin<
    Box<
        dyn ConditionalSendFuture<Output = Result<Vec<merge::Covered>, DialogSearchTreeError>> + 'a,
    >,
>;

/// What [`integrate`] leaves: the merged tree, its new nodes in `delta`
/// (persisted into it, not yet into the archive), and the merged head's
/// causal context, the local context absorbing every revision the
/// upstream brought.
pub(crate) struct Integrated {
    pub(crate) merged: Index,
    pub(crate) delta: ArchiveDelta,
    pub(crate) context: Context,
    /// Whether a claim was taken in of a revision `context` has not seen.
    /// Only integrating without a base looks. A claim comes with the record
    /// of its revision, or both trees hold that record and the local head
    /// has seen it, so between honest heads this is never so.
    pub(crate) unseen: bool,
}

/// Integrate the *upstream's* changes since the sync base onto the local
/// tree in two screened passes — history first, so incoming coverage
/// records retire the claims they supersede (R3) before any data change
/// can contest those slots; then the data regions under the context
/// screen (R1), with the tree's byte-guarded removes as R2 throughout.
/// Local novelty is preserved by construction — the merge starts from
/// the local tree — and each differential only reads blocks on paths
/// where base and upstream actually differ within its region. With the
/// empty tree as the base, every claim and record the upstream holds is
/// integrated, screened as on a first contact.
///
/// With no base, the upstream is compared with the local tree itself, and
/// what it adds to that is integrated. That is the empty base without the
/// entries both trees hold: an honest local head has observed every claim
/// and every record its own tree holds, so the screens drop them, and an
/// entry that stands already changes nothing. What the local tree alone
/// holds is its own, and stays. A head a peer signed may say it has seen
/// less than its tree holds; the caller tells that by the context answered
/// and [`Integrated::unseen`], and integrates from the empty tree then
/// (`stack::durable::integrate_difference`).
///
/// The trees come aligned (see [`aligned`]), and `local_context` is the
/// local head's full context. `unacquainted` integrates unscreened, for
/// sides that have never observed one another (`merge::unacquainted`).
/// What `doubts` names of the upstream's changes is left out. Where either
/// head gives a claim up, or did before ([`Context::gave_up`]), what a record
/// of ours covers stays so, whether our head still says it has seen it or not
/// (see [`covering_beyond`]).
/// A branch pull and the merge of a durable layer two replicas moved
/// (`stack::durable::merge`) both merge through this.
pub(crate) async fn integrate<E>(
    (base_tree, upstream_tree, local_index): (Option<&Index>, &Index, Index),
    local_context: Arc<Context>,
    unacquainted: bool,
    doubts: Doubted,
    archive: ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Integrated, E>
where
    E: From<dialog_corpus::DialogCorpusError> + From<dialog_search_tree::DialogSearchTreeError>,
{
    let tree_store = store;
    let screen_store = store;
    let local_snapshot = local_index.clone();

    // History changes are screened + emitted first, data changes
    // second. Integrating them in turn, in a single pass, keeps that
    // order (so R3's coverage removes precede the R1 data adds that
    // would otherwise contest the same slots) without an intermediate
    // persist. `integrate` applies changes
    // in stream order.
    let history_scope = merge::history_scope();
    let data_scope = merge::data_scope();
    // Streamed to completion over a hydrating store: eager prefetch
    // fetches each frontier level in one network round trip instead
    // of one per block (the serial chain a fresh clone otherwise
    // degenerates into).
    let (base_tree, wanted) = match base_tree {
        Some(base_tree) => (base_tree, Wanted::Difference),
        None => (&local_index, Wanted::Additions),
    };
    let changes = |scope| {
        base_tree.compare_within(
            upstream_tree,
            scope,
            &tree_store,
            &tree_store,
            Prefetch::Eager,
            wanted,
        )
    };
    let history_changes = changes(&history_scope);
    let data_changes = changes(&data_scope);
    // Whether either side may have seen more than its context says.
    let theirs_gave_up = doubts.seen.gave_up();
    let gave_up = theirs_gave_up || local_context.gave_up();
    let unacquainted = unacquainted && !gave_up;
    let given_up: Vec<_> = local_context.given_up().copied().collect();
    let (history_changes, data_changes) = match doubts.aside {
        None => (Either::Left(history_changes), Either::Left(data_changes)),
        Some(aside) => (
            Either::Right(aside.clone().screen(history_changes)),
            Either::Right(aside.screen(data_changes)),
        ),
    };
    let data_changes = match doubts.theirs {
        None => Either::Left(data_changes),
        Some(doubts) => Either::Right(doubts.screen_records(data_changes)),
    };
    let screened_history = if unacquainted {
        Either::Left(history_changes)
    } else {
        Either::Right(merge::screen_history(
            history_changes,
            local_snapshot,
            screen_store,
        ))
    };
    // Collect the version of every revision record riding the delta
    // into `observed` while the data differential streams anyway.
    // Those records are exactly the upstream-ancestry revisions we
    // may lack (records at or below the sync base arrived with the
    // pulls that established it), so the local context absorbing
    // `observed` is the context of a head that adopts or merges this
    // upstream — derived at zero extra reads, in place of the
    // ancestry walk.
    let observed = Arc::new(Mutex::new(BTreeSet::new()));
    let observed_data = merge::observe_revisions(data_changes, observed.clone(), store, archive);
    let screened_data = if unacquainted {
        Either::Left(observed_data)
    } else {
        Either::Right(merge::screen_data(observed_data, local_context.clone()))
    };

    let taken = Arc::new(Mutex::new(BTreeSet::new()));
    let screened_data = match wanted {
        Wanted::Difference => Either::Left(screened_data),
        Wanted::Additions => {
            let taken = taken.clone();
            Either::Right(screened_data.inspect_ok(move |change| {
                if let Change::Add(entry) = change
                    && let State::Added(datum) = &entry.value
                {
                    let mut taken = taken.lock().expect("the claims taken are never poisoned");
                    taken.extend(datum.versions().copied());
                }
            }))
        }
    };

    let mut delta = ArchiveDelta::zero();
    let merging =
        local_index
            .edit()
            .integrate_in_turn(screened_history, screened_data, &tree_store);
    let mut merging = Box::pin(merging);
    let (mut merged, beyond) = match gave_up {
        false => (merging.await?, Vec::new()),
        true => {
            let covering = Box::pin(async {
                let theirs = async {
                    match theirs_gave_up {
                        true => covering_beyond(upstream_tree, &local_context, store).await,
                        false => Ok(Vec::new()),
                    }
                };
                let ours = covering_beyond(&local_index, &local_context, store);
                let (local, upstream) = (
                    (&local_index, &*local_context),
                    (upstream_tree, &*doubts.seen),
                );
                let made_up = try_join(
                    made_up(local, upstream, store),
                    made_up(upstream, local, store),
                );
                let (covering, (ours, theirs)) = try_join(try_join(ours, theirs), made_up).await?;
                Ok((covering, [ours, theirs].concat()))
            });
            let (merged, ((ours, theirs), made_up)) = try_join(&mut merging, covering).await?;
            let taken = ours.iter().chain(&made_up);
            let covered = taken.map(|record| covered_by(record, &merged, &local_index, &store));
            let covered = try_join_all(covered).await?;
            let covered = covered.into_iter().flatten();
            let mut merged = Box::pin(without(merged, covered, store)).await?;
            for (key, _) in &made_up {
                merged = merged.delete(key, &tree_store).await?;
            }
            let records = ours.into_iter().chain(theirs);
            (merged, records.map(|(_, record)| record).collect())
        }
    };

    // The merged head's context, derived incrementally: the local
    // context absorbing every revision that rode the delta
    // (collected by `observe_revisions` while the differential
    // streamed; `absorb` screens them against the local watermark,
    // so both the editions and the revision counts land exactly).
    // The records in the delta are exactly the upstream-ancestry
    // revisions we may have lacked, so this equals the ancestry walk
    // without paying it.
    let mut context = {
        let mut context = Arc::unwrap_or_clone(local_context);
        let observed = mem::take(
            &mut *observed
                .lock()
                .expect("the revision observer mutex is never poisoned"),
        );
        context.absorb(observed);
        context
    };
    if gave_up {
        for version in beyond.iter().flat_map(|record| &record.supersedes) {
            context.give_up(*version);
        }
        context.settle_given_up(&doubts.seen);
        // The region is written by adding to it, so what the head minted no
        // longer says is taken out here.
        let unknown = doubts.ours.iter().flat_map(Doubts::unknown);
        let dropped = unknown.chain(&given_up);
        for origin in dropped.filter(|origin| !context.observes_origin(origin)) {
            merged = merged.delete(&context_key(origin), &tree_store).await?;
        }
    }
    let merged = merged.persist(delta.nodes())?;
    let unseen = taken
        .lock()
        .expect("the claims taken are never poisoned")
        .iter()
        .any(|version| !context.observes(version));
    Ok(Integrated {
        merged,
        delta,
        context,
        unseen,
    })
}

/// Record the merge `revision`, minted at the merged tree as it stood,
/// into `merged`, and finalize it: its record, naming `parents` and the
/// profile that authorized it, signed before it enters the tree; the
/// entries `context`, the head's full context with its own version,
/// needs in the tree's context region beyond what `held` already holds;
/// and the head signed once the merged root is final, the same order as
/// `Commit`. The records `carried`, of merges its line dropped before, enter
/// the tree with it. A merge records no skip table: a skip chain must never
/// cross a revision with more than one parent, or leaping it would lose
/// the ancestry entering through the other parent (see
/// `dialog_corpus::history::skip`).
pub(crate) async fn record_merge<Env, E>(
    mut revision: Revision,
    (profile, parents, carried): (&Did, Vec<Version>, &[RevisionRecord]),
    context: &Context,
    held: &[Option<Held<'_>>],
    (merged, delta): (&mut Index, &mut ArchiveDelta),
    store: &dyn TreeEnv,
    env: &Env,
) -> Result<Revision, E>
where
    Env: Provider<Attest> + ConditionalSync,
    E: From<dialog_corpus::DialogCorpusError>
        + From<dialog_search_tree::DialogSearchTreeError>
        + From<AuthorityError>,
{
    let mut record = RevisionRecord::create(&revision, profile, parents, Vec::new());
    record.signature = Attest::new(record.payload()?).perform(env).await?;
    // The record's key carries its value through the tree's own
    // inline-vs-spill threshold, so read it off the tree rather than
    // assuming the default.
    let manifest = merged.format_manifest(store, delta).await?;
    let mut entries = record.entries(&manifest)?;
    entries
        .entries
        .extend(region_writes(revision.version(), context, held));
    merged.record(&store, delta, entries).await?;
    for record in carried {
        merged
            .record(&store, delta, record.entries(&manifest)?)
            .await?;
    }
    revision.tree = TreeReference::from(*merged.root().as_bytes());
    revision.publish_region(own_count(&revision, context));
    revision.signature = Attest::new(revision.payload()).perform(env).await?;
    Ok(revision)
}

/// The refusal of a pull of `theirs` into `branch` at `ours`, which hold
/// different commits under one version.
pub(super) fn raced(branch: &Branch, ours: &Revision, theirs: &Revision) -> PullError {
    PullError::WriterRacedItself {
        branch: branch.name().to_string(),
        ours: Box::new(ours.clone()),
        theirs: Box::new(theirs.clone()),
    }
}

/// The local head's record, if the local head and the upstream head are
/// rival merges of one history: neither side has seen the other's head, both
/// heads are merges, and each side has seen all the other's was made of. The
/// two then hold the same data.
///
/// A record a head carries of a merge its writer dropped is no part of what
/// the head was made of, so a head that carries some is as much a rival as
/// one that carries none.
///
/// The contexts and editions decide most pulls at no reads: two merges of one
/// history have one edition, and are each ahead in their own line alone. Only
/// a pair that passes reads the two revision records, the local one first.
async fn rival_merges(
    subject: &Subject,
    store: &dyn TreeEnv,
    (local, ours): (&Revision, &Context),
    (upstream, theirs): (&Revision, &Context),
) -> Result<Option<RevisionRecord>, PullError> {
    let (local_version, upstream_version) = (local.version(), upstream.version());
    let ahead_alone = |head: &Version, own: &Context, other: &Context| {
        !other.observes(head)
            && own.iter().all(|(origin, watermark)| {
                *origin == head.origin
                    || other
                        .get(origin)
                        .is_some_and(|seen| seen.edition >= watermark.edition)
            })
    };
    if local.edition != upstream.edition
        || !ahead_alone(&local_version, ours, theirs)
        || !ahead_alone(&upstream_version, theirs, ours)
    {
        return Ok(None);
    }
    let sides = [
        (local, local_version, theirs),
        (upstream, upstream_version, ours),
    ];
    let mut records = Vec::with_capacity(2);
    for (revision, version, other) in sides {
        let record = TreeHistory::from_root(subject.clone(), revision.tree.hash(), store)
            .revision_record(&version)
            .await?;
        let of_seen =
            |record: &RevisionRecord| record.parents.iter().all(|parent| other.observes(parent));
        match record {
            Some(record) if record.parents.len() > 1 && of_seen(&record) => records.push(record),
            _ => return Ok(None),
        }
    }
    Ok(records.into_iter().next())
}

/// A rebased pull awaiting its cell advance — the output of
/// [`Pull::prepare`].
///
/// All the network + CPU work is already done and the merged tree's blocks are
/// persisted locally; [`commit`](Self::commit) does only the (instant) cell
/// publishes, under the branch's write lock. Splitting the two lets a caller
/// interpose work between them: materializing the merged head before the
/// branch points at it, say.
pub enum PreparedPull<'a> {
    /// Nothing to pull — upstream is empty or hasn't moved since the last sync.
    /// `commit` is a no-op returning `Ok(None)`.
    NoOp,
    /// A merge to land: advance the head to `new_revision` and the sync-base
    /// marker to `upstream_tree`. Boxed so the no-op variant stays small.
    Merged(Box<Merged<'a>>),
    /// The upstream's head is one this release cannot use, so nothing is
    /// pulled: `commit` notes it on the branch
    /// ([`Branch::heads_set_aside`]) and returns `Ok(None)`, or this branch's
    /// head where that had to be mended. Where this branch never held a sound
    /// head of the upstream, `commit` notes it too and fails with
    /// [`PullError::DamagedHead`]. Or a sound head
    /// that brings nothing stands where one was set aside, and `commit`
    /// clears the note.
    Aside(Box<Aside<'a>>),
}

/// The payload of a [`PreparedPull::Aside`]: the note to make of an
/// upstream's head.
pub struct Aside<'a> {
    branch: &'a Branch,
    upstream: Target,
    aside: Option<HeadSetAside>,
    /// The head this branch goes on under, where its own was no sounder than
    /// the one set aside.
    mended: Option<Mended>,
    /// Whether this branch never synced with a sound head of the upstream.
    unheld: bool,
}

/// A head minted on top of one whose context is malformed, with a sound one.
struct Mended {
    head: Checkpoint<Revision>,
    revision: Revision,
    context: Arc<Context>,
}

/// One revision a pull brings in, as [`PreparedPull::novelty`] lists it.
#[derive(Debug, Clone)]
pub struct NewRevision {
    /// The revision's version.
    pub version: Version,
    /// What the revision states about itself: its issuer, the authority it
    /// names, and its parents. Verified against its version and signature.
    pub record: RevisionRecord,
    /// The claims the revision made, each an assertion or a retraction.
    pub claims: Vec<HistoryRecord>,
}

/// The payload of a [`PreparedPull::Merged`] — a rebased merge ready to land.
pub struct Merged<'a> {
    /// The branch whose cells the commit advances.
    branch: &'a Branch,
    /// Checkpoint of the head captured at prepare time — the commit publishes
    /// through it, CAS'ing against the version the merge built on, so a write
    /// that landed in between fails rather than clobbers.
    head: Checkpoint<Revision>,
    /// The merged revision to publish as the new head.
    new_revision: Revision,
    /// The new head's full context, remembered only once the head lands.
    /// A merge that loses its publish is minted again under the same
    /// version with other parents (as the commit that beat it may already
    /// be), so a memo entry written at prepare time would speak for a
    /// revision that never landed, and later merges would screen out the
    /// upstream's claims as seen.
    context: Option<Arc<Context>>,
    /// The upstream revision this merge brings in: the head the prepare
    /// fetched and verified, and the only one the commit adopts, however
    /// far the upstream has moved since.
    merges: Revision,
    /// The upstream entry just pulled from, its sync base already advanced
    /// to the tree merged in — the tracking state to upsert.
    sync: Upstream,
    /// The sync base the merge actually ran from — what the pulled entry's
    /// tree looked like at prepare time (`None` for a first sync). Lets the
    /// commit phase detect whether a concurrent write advanced this same
    /// entry in the meantime.
    base: Option<TreeReference>,
    /// Our merge, where the new head is a rival of it and takes its place:
    /// the new head does not observe it, and holds all it held.
    dropped: Option<Version>,
    /// What was found of the claims of the two heads.
    verdict: Verdict,
    /// What of the new head its download found held nowhere: `None` where
    /// none looked.
    found: Option<Found>,
}

impl Merged<'_> {
    /// Whether this takes the head `theirs` as it is, over a branch with
    /// nothing of its own.
    fn steps_to(&self, theirs: &Revision) -> bool {
        self.new_revision == *theirs && self.context.is_none() && self.dropped.is_none()
    }

    /// The revisions `asked` for, or those the upstream head brings, as
    /// [`PreparedPull::recovered`] and [`PreparedPull::novelty`] answer.
    async fn revisions<Env>(
        &self,
        asked: Option<&[Version]>,
        env: &Env,
    ) -> Result<Walked<Vec<NewRevision>>, PullError>
    where
        Env: ResolveEnv,
    {
        let branch = self.branch;
        // The upstream's history may hold blocks only its peer has.
        let _loan = routes::lend(branch.routes(), branch.of(), &self.sync.fallback());
        let subject = branch.subject();
        let upstream = TreeHistory::from_root(subject.clone(), self.merges.tree.hash(), env)
            .with_record_cache(branch.records());
        // The branch's own history reads through the env too: on a full
        // replica every record it asks for is local, and on one that
        // adopted a head it never read, a record it lacks hydrates like
        // any other miss instead of failing the walk.
        let known = match branch.revision() {
            Some(head) => TreeHistory::from_root(subject.clone(), head.tree.hash(), env),
            None => TreeHistory::empty(subject, env),
        };
        let walked = match asked {
            Some(asked) => recovered(asked, &upstream, &known).await?,
            None => novelty(&self.merges.version(), &upstream, &known).await?,
        };
        let (novel, missing) = walked.into_parts();
        let mut revisions = Vec::with_capacity(novel.len());
        for (version, record) in novel {
            // What was asked for can be recorded by the branch alone.
            let held = asked.is_some() && upstream.revision_record(&version).await?.is_none();
            let source = if held { &known } else { &upstream };
            let claims = source
                .select(version)
                .map_ok(|(_, record)| record)
                .try_collect()
                .await?;
            revisions.push(NewRevision {
                version,
                record,
                claims,
            });
        }
        Ok(Walked::new(revisions, missing))
    }
}

impl PreparedPull<'_> {
    /// Take note of what the remotes said to what was asked for beside this
    /// (see [`Pull::asking`]): what came is not held nowhere.
    fn heed(&mut self, answers: &Answers) {
        if let PreparedPull::Merged(merged) = self
            && let Some(found) = &mut merged.found
        {
            found.heed(answers);
        }
    }

    /// The revision [`commit`](Self::commit) will publish, if any — the
    /// merged head a caller can materialize locally BEFORE advancing the
    /// cells, so the branch never points at blocks the store lacks.
    pub fn revision(&self) -> Option<&Revision> {
        match self {
            PreparedPull::NoOp => None,
            PreparedPull::Aside(aside) => aside.mended.as_ref().map(|mended| &mended.revision),
            PreparedPull::Merged(merged) => Some(&merged.new_revision),
        }
    }

    /// The upstream revision this pull merges, if any: the head the prepare
    /// fetched and verified.
    ///
    /// The commit adopts this revision and no other. An upstream that moved
    /// after the prepare is not followed: a caller that checks the
    /// revisions up to this head (see [`novelty`](Self::novelty)) commits
    /// exactly what it checked, and pulls again for the newer head.
    pub fn upstream(&self) -> Option<&Revision> {
        match self {
            PreparedPull::NoOp | PreparedPull::Aside(_) => None,
            PreparedPull::Merged(merged) => Some(&merged.merges),
        }
    }

    /// The revisions this pull brings into the branch, ancestors first, each
    /// with its record — its issuer, its authority, its parents — and the
    /// claims it made: the upstream revisions from [`upstream`](Self::upstream)
    /// back to what the branch already holds.
    ///
    /// For a caller that decides, before it [`commit`](Self::commit)s,
    /// whether each new revision may enter the branch — checking the
    /// authority each one names, say. The branch's own history decides what
    /// is new: a revision the branch records needs no second look. Each
    /// record is verified as it is read, so a forged one fails the walk.
    ///
    /// The upstream's history can name a revision and hold no record of it.
    /// Such a revision may state anything, a revocation among it, so the
    /// answer is a [`Walked`]: [`whole`](Walked::whole) refuses it, and a
    /// caller that goes on without it takes the answer apart, and asks for
    /// what was missing with [`recovered`](Self::recovered) of a later pull.
    ///
    /// Reads that miss locally fall back to the upstream's peer, as the
    /// prepare's own reads do. A no-op pull brings nothing, and neither
    /// does one whose commit keeps the branch's head and advances only the
    /// sync base: what the upstream holds then enters no history the
    /// branch reads.
    pub async fn novelty<Env>(&self, env: &Env) -> Result<Walked<Vec<NewRevision>>, PullError>
    where
        Env: ResolveEnv,
    {
        let merged = match self {
            PreparedPull::NoOp | PreparedPull::Aside(_) => {
                return Ok(Walked::new(Vec::new(), Vec::new()));
            }
            PreparedPull::Merged(merged) => merged,
        };
        let head = merged.branch.revision().map(|head| head.version());
        if head == Some(merged.new_revision.version()) {
            return Ok(Walked::new(Vec::new(), Vec::new()));
        }
        merged.revisions(None, env).await
    }

    /// The revisions `missing` from an earlier pull's
    /// [`novelty`](Self::novelty), as the history this pull brings in, or
    /// the branch's own, records them, with those of their ancestors that
    /// the branch does not hold. One that neither records is missing from
    /// this answer too, and all of them are from that of a no-op pull,
    /// which brings no history.
    ///
    /// For a caller that went on without them: the branch holds the
    /// revisions that name them, so no later novelty lists them.
    pub async fn recovered<Env>(
        &self,
        missing: &[Version],
        env: &Env,
    ) -> Result<Walked<Vec<NewRevision>>, PullError>
    where
        Env: ResolveEnv,
    {
        match self {
            PreparedPull::NoOp | PreparedPull::Aside(_) => {
                Ok(Walked::new(Vec::new(), missing.to_vec()))
            }
            PreparedPull::Merged(merged) => merged.revisions(Some(missing), env).await,
        }
    }

    /// Phase two: advance the branch cells — the head to the merged revision
    /// and the sync-base marker to the merged upstream tree.
    ///
    /// Instant (no network): just two cell CAS publishes, under the branch's
    /// write lock, so a commit or another pull of this writer moves the head
    /// before or after, never in between. On a head-version mismatch (a
    /// commit advanced the head since prepare) the publish fails so the
    /// caller can refresh and re-pull. A no-op prepare returns `Ok(None)`.
    pub async fn commit<Env>(self, env: &Env) -> Result<Option<Revision>, PullError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
    {
        let branch = match &self {
            PreparedPull::Merged(merged) => merged.branch,
            PreparedPull::Aside(aside) if aside.mended.is_some() => aside.branch,
            _ => return self.advance(env).await,
        };
        let writer = branch.writer();
        let _landing = writer.lock().await;
        self.advance(env).await
    }

    /// The cell advance of [`commit`](Self::commit), for a caller already
    /// holding the branch's write lock. The lock is not re-entrant, so a
    /// holder must call this and not `commit`.
    pub(crate) async fn advance<Env>(self, env: &Env) -> Result<Option<Revision>, PullError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
    {
        let Merged {
            branch,
            head,
            new_revision,
            context,
            merges,
            sync,
            base,
            dropped,
            verdict,
            found,
        } = match self {
            PreparedPull::NoOp => return Ok(None),
            PreparedPull::Aside(note) => {
                let Aside {
                    branch,
                    upstream,
                    aside,
                    mended,
                    unheld,
                } = *note;
                let refused = match &aside {
                    Some(aside) if unheld && mended.is_none() => Some(PullError::DamagedHead {
                        branch: branch.name().to_string(),
                        upstream: upstream.clone(),
                        reason: aside.reason.clone(),
                    }),
                    _ => None,
                };
                branch
                    .record_aside::<_, PullError>(&upstream, aside, env)
                    .await?;
                if let Some(refused) = refused {
                    return Err(refused);
                }
                let Some(Mended {
                    head,
                    revision,
                    context,
                }) = mended
                else {
                    return Ok(None);
                };
                move_head(branch, head, &revision, env).await?;
                branch.contexts().insert(revision.version(), context);
                return Ok(Some(revision));
            }
            PreparedPull::Merged(merged) => *merged,
        };

        // Publish the merged revision as the branch's new head, through the
        // checkpoint — so the CAS is against the version we merged from. If a
        // commit advanced the head while we were merging, this fails with
        // `VersionMismatch` instead of silently overwriting that commit (our
        // merge was computed from a now-stale snapshot, so it must not land).
        // On success the checkpoint updates the shared cache, so the branch
        // handle sees the new head. The caller refreshes and re-pulls to
        // reconcile a mismatch.
        //
        // The "head stands" arms (the scenario-2 skip and the keep-ours
        // merge outcomes) publish nothing: the merged revision IS the
        // current head, and rewriting the cell with identical bytes would
        // still bump its version — failing any commit racing through
        // another checkpoint for no reason. (An auto-sync loop hits the
        // skip arm once per upstream movement; in a mesh, once per peer.)
        // The verdict stays valid even if a commit advances the head
        // meanwhile: a newer local head's context only grows, so "nothing
        // new from this upstream" cannot be invalidated by it.
        //
        // What is not to be believed of the head merged is on record before
        // anything says that it was.
        if let (Some(doubts), Some(tree)) = (&verdict.doubts, sync.tree()) {
            let target = sync.target();
            let doubting = branch.doubt_base::<_, PullError>(&target, tree, doubts, env);
            Box::pin(doubting).await?;
        }
        if let Some(found) = &found {
            Box::pin(branch.list_held_nowhere::<_, PullError>(found, env)).await?;
        }
        if branch.revision().as_ref() != Some(&new_revision) {
            move_head(branch, head, &new_revision, env).await?;
        }
        if let Some(context) = context {
            branch.contexts().insert(new_revision.version(), context);
        }
        if let Some(found) = &found {
            let nothing = Answers::default();
            let settling = branch.settle_held_nowhere::<_, PullError>(Some(found), &nothing, env);
            Box::pin(settling).await?;
        }

        // Advance the pulled upstream's recorded sync base to the tree we
        // just merged in, so the next pull/push against it uses that as the
        // divergence marker. An upstream pulled explicitly for the first
        // time gets tracked here (appended, not made the default).
        // Checkpointed just before the write, so its CAS is against the
        // marker as it stands now.
        //
        // The head publish above and this write are not one atomic step,
        // and other syncs write this cell too — a concurrent pull, a push
        // to another upstream, a set_upstream. On a version mismatch we
        // re-read the cell: if our entry is untouched (the concurrent
        // write was about a different entry), fold our advance into the
        // current state and publish again, until it lands; if our own entry moved, a
        // concurrent sync of this same upstream already established a
        // consistent (head, base) pair — clobbering it back would regress
        // the base — so we yield and return the head as it now stands.
        let target = sync.target();
        let marker = branch.tracking().checkpoint();
        let mut tracking = branch.tracked();
        tracking.record(&sync);
        let mut publish = marker.publish(tracking, env).await;
        while let Err(PublishError::VersionMismatch { .. }) = publish {
            branch.tracking().resolve().perform(env).await?;
            let marker = branch.tracking().checkpoint();
            let mut tracking = branch.tracked();
            let ours_untouched = tracking
                .get(&target)
                .is_none_or(|tree| Some(tree) == base.as_ref());
            if !ours_untouched {
                return Ok(branch.revision());
            }
            tracking.record(&sync);
            publish = marker.publish(tracking, env).await;
        }
        publish?;

        // The revision whose tree the new base is, the upstream head merged,
        // and the head that holds it now.
        if let Some(tree) = sync.tree().cloned() {
            branch
                .record_base::<_, PullError>(
                    target,
                    tree,
                    (merges.version(), verdict),
                    new_revision.version(),
                    dropped.as_ref(),
                    env,
                )
                .await?;
        }

        Ok(Some(new_revision))
    }
}

/// Move `branch` from the head `head` was taken at to `revision`.
pub(super) async fn move_head<Env>(
    branch: &Branch,
    head: Checkpoint<Revision>,
    revision: &Revision,
    env: &Env,
) -> Result<(), PullError>
where
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
{
    let owed = branch.owed();
    let stood = branch.revision();
    try_join(branch.save_dropped::<_, PullError>(env), async {
        let settled = owed.settle(branch.induction_cell(), stood.as_ref(), env);
        settled.await.map_err(PullError::from)
    })
    .await?;
    let moved = |landed: &mut dyn FnMut()| branch.shown().moved(revision, landed);
    head.publish_as(revision.clone(), env, moved).await?;
    // A device that has yet to migrate can find its own migration here: one
    // an upstream took, and this device stopped before it knew. What it noted
    // for that head is found then (see `Ended::publish`).
    if branch.induction_cell().read(stored_before) != Some(true) {
        owed.pass(revision);
    }
    // Remembered for this writer's commits: a fast-forward adopts a head
    // another writer issued, and a merging commit through another handle must
    // still know it moved by this writer's own doing (see `Commit::merge`).
    branch.writer().adopt(revision.version());
    Ok(())
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::PreparedPull;
    use crate::helpers::test_repo;
    use crate::{PublishError, PullError};
    use anyhow::Result;
    use dialog_peer::helpers::test_session_with_peer;

    use dialog_corpus::{Fact, Instruction, Value};
    use futures_util::stream;

    #[dialog_common::test]
    async fn it_pulls_from_local_upstream_no_changes() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:seed".parse()?,
                is: Value::String("Seed".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert!(pulled.is_some());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_pulls_upstream_changes_without_local_changes() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
        let main_revision = main.revision().expect("main should have a revision");

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert!(pulled.is_some());
        let feature_rev = feature
            .revision()
            .expect("feature should have a revision after pull");
        assert_eq!(feature_rev.tree, main_revision.tree);
        Ok(())
    }

    /// A branch can pull from an upstream other than its default: the
    /// merge lands, the target starts being tracked with its own sync base
    /// (so re-pulling it is a no-op), and the default stays put.
    #[dialog_common::test]
    async fn it_pulls_from_a_non_default_upstream_and_tracks_it() -> Result<()> {
        use crate::Upstream;
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        let dev = repo.branch("dev").open().perform(&operator).await?;
        dev.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/email".parse()?,
                of: "user:dev".parse()?,
                is: Value::String("dev@test.com".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Explicit pull from a branch that is not the default upstream.
        let merged = feature
            .pull(crate::Download::MinimalRanges)
            .from(&dev)
            .perform(&operator)
            .await?;
        assert!(merged.is_some(), "pull from a second upstream merges");

        // Both data sets are visible on the feature branch.
        let emails = feature
            .claims()
            .select(Selector::new().the("user/email".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await;
        assert_eq!(emails.len(), 1, "dev's data arrived via the explicit pull");

        // A one-off pull records how far it synced with dev, so the next
        // pull from it is incremental, without making dev an upstream:
        // main is still the only branch a bare pull takes from.
        let upstreams = feature.pulls();
        assert_eq!(upstreams.iter().count(), 1);
        assert!(matches!(
            upstreams.iter().next(),
            Some(Upstream::Local { branch, .. }) if branch == "main"
        ));
        assert!(
            feature
                .tracked()
                .get(&crate::Target::Local("dev".into()))
                .is_some(),
            "the pull recorded its sync base with dev"
        );

        // Dev hasn't moved since, so re-pulling it is a no-op.
        let again = feature
            .pull(crate::Download::MinimalRanges)
            .from(&dev)
            .perform(&operator)
            .await?;
        assert!(
            again.is_none(),
            "tracked sync base makes the re-pull a no-op"
        );

        // Pulling from the branch itself is refused.
        let selfish = feature
            .pull(crate::Download::MinimalRanges)
            .from(&feature)
            .perform(&operator)
            .await;
        assert!(matches!(
            selfish,
            Err(crate::PullError::UpstreamIsItself { .. })
        ));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_pulls_and_merges_with_both_sides_changed() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
        let main_revision = main.revision().expect("main should have a revision");

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/email".parse()?,
                    of: "user:feature".parse()?,
                    is: Value::String("feature@test.com".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert!(pulled.is_some());
        let feature_rev = feature
            .revision()
            .expect("feature should have a revision after merge");
        assert_ne!(feature_rev.tree, main_revision.tree);
        Ok(())
    }

    /// A commit made through one branch handle, while a pull is being computed
    /// through *another handle to the same branch*, must not be silently lost —
    /// the pull fails loudly, and refreshing then re-pulling reconciles both
    /// changes.
    ///
    /// Each `open()` of a branch produces an independent handle whose revision
    /// cell caches the head it saw at open time. `pull` checkpoints its handle's
    /// head up front and, after merging, publishes the result CAS'd against the
    /// checkpointed version. If another handle commits in between, the storage
    /// head advances past the checkpoint, so the publish fails with a
    /// `VersionMismatch` rather than overwriting the commit with a tree built
    /// from the stale snapshot.
    ///
    /// This is the real shape in the service worker: the auto-sync pull and a
    /// local commit run against handles that don't share a revision-cache view.
    /// The recovery is exactly what a consumer does: `refresh` the handle to
    /// pick up the current head, then re-pull — the re-pull merges from the
    /// now-current snapshot and reuses the blocks the first attempt already
    /// fetched.
    #[dialog_common::test]
    async fn it_fails_a_pull_racing_a_commit_then_reconciles_on_refresh() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // Upstream `main` has a change to pull in.
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        // Two independent handles to the same `feature` branch — like the two
        // call sites in the worker that don't share a revision-cache view. Both
        // snapshot the same (empty) feature head at open time.
        let feature_pull = repo.branch("feature").open().perform(&operator).await?;
        feature_pull.set_upstream(&main).perform(&operator).await?;
        let feature_commit = repo.branch("feature").open().perform(&operator).await?;

        // A local commit lands through the *other* handle, advancing the
        // feature head in storage. `feature_pull`'s cache is now stale.
        feature_commit
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/email".parse()?,
                    of: "user:feature".parse()?,
                    is: Value::String("feature@test.com".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        // The pull handle, unaware of that commit, pulls from upstream. It must
        // fail loudly (version mismatch) rather than silently drop the commit.
        let raced = feature_pull
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await;
        assert!(
            matches!(
                raced,
                Err(crate::PullError::Publish(
                    crate::PublishError::VersionMismatch { .. }
                ))
            ),
            "a pull racing a commit must fail with a version mismatch, not drop the commit; got {raced:?}"
        );

        // Recovery: refresh the stale handle to pick up the current head, then
        // re-pull. This reconciles upstream with the raced commit.
        feature_pull.refresh(&operator).await?;
        feature_pull
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Both changes are now present on the branch.
        let feature = repo.branch("feature").open().perform(&operator).await?;
        let committed: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/email".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(committed.len(), 1, "the raced commit must survive recovery");
        assert_eq!(committed[0].is, Value::String("feature@test.com".into()));

        let pulled: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            pulled.len(),
            1,
            "the pulled upstream change must survive too"
        );

        Ok(())
    }

    /// A pull whose publish loses its CAS leaves nothing in the memo for
    /// the head it minted. A pull prepared on a stale view of the head
    /// mints the same version as the commit that already landed on it
    /// (both build on the same parent), and were its context remembered,
    /// it would speak for that commit: the commit would read as having
    /// seen the upstream, and the next merge would screen out the
    /// upstream's claims as removed.
    #[dialog_common::test]
    async fn it_forgets_the_context_of_a_merge_that_lost_its_publish() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let assert = |the: &str, of: &str| -> Result<Instruction> {
            Ok(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: of.parse()?,
                    is: Value::String(of.to_string()),
                },
                dialog_corpus::Cardinality::Many,
            ))
        };

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert("user/name", "user:main")?]))
            .perform(&operator)
            .await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .commit(stream::iter(vec![assert("user/email", "user:f1")?]))
            .perform(&operator)
            .await?;

        // Another handle commits on the head `feature` still holds, and
        // `feature` then prepares a merge on that stale head: both mint
        // one version.
        let other = repo.branch("feature").open().perform(&operator).await?;
        other
            .commit(stream::iter(vec![assert("user/email", "user:f2")?]))
            .perform(&operator)
            .await?;
        let prepared = feature
            .pull(crate::Download::MinimalRanges)
            .prepare(&operator)
            .await?;
        let minted = prepared.revision().map(|revision| revision.version());
        let landed = other.revision().map(|revision| revision.version());
        assert_eq!(
            minted, landed,
            "the merge mints the landed commit's version"
        );
        let lost = prepared.commit(&operator).await;
        assert!(
            matches!(
                lost,
                Err(PullError::Publish(PublishError::VersionMismatch { .. }))
            ),
            "the merge loses its publish to the landed commit: {lost:?}"
        );

        super::super::context::region_agrees(&other, &operator, "the landed commit").await?;
        Ok(())
    }

    /// Driving the two phases explicitly (`prepare` then `commit`) lands the
    /// same result as the one-shot `perform`. This is the split a consumer uses
    /// to interpose work between the network-bound prepare and the instant
    /// cell advance.
    #[dialog_common::test]
    async fn it_pulls_in_two_phases_prepare_then_commit() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
        let main_revision = main.revision().expect("main should have a revision");

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        // Phase one: fetch + rebase, no cell writes yet — the head is unchanged.
        let prepared = feature
            .pull(crate::Download::MinimalRanges)
            .prepare(&operator)
            .await?;
        assert!(
            feature.revision().is_none(),
            "prepare must not advance the head"
        );

        // Phase two: advance the cells.
        let pulled = prepared.commit(&operator).await?;
        assert!(pulled.is_some(), "commit should land the merged revision");
        assert_eq!(
            feature
                .revision()
                .expect("feature has a revision after commit")
                .tree,
            main_revision.tree
        );

        Ok(())
    }

    /// A prepared pull names the upstream head it merges, lists each
    /// revision that head brings in — what the branch lacks, ancestors
    /// first, with its issuer, its authority, and its claims — and its
    /// commit adopts that head and no newer one, however far the upstream
    /// moves meanwhile.
    #[dialog_common::test]
    async fn it_prepares_a_pull_of_one_named_head_and_lists_its_novelty() -> Result<()> {
        use dialog_effects::authority::{Identify, OperatorExt as _};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let assert = |entity: &str, name: &str| -> Result<Vec<Instruction>> {
            Ok(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: entity.parse()?,
                    is: Value::String(name.to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )])
        };

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(assert("user:seed", "Seed")?))
            .perform(&operator)
            .await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        main.commit(stream::iter(assert("user:two", "Two")?))
            .perform(&operator)
            .await?;
        main.commit(stream::iter(assert("user:three", "Three")?))
            .perform(&operator)
            .await?;
        let checked = main.revision().expect("main has a head");

        let prepared = feature
            .pull(crate::Download::MinimalRanges)
            .prepare(&operator)
            .await?;

        assert_eq!(prepared.upstream(), Some(&checked));
        let novelty = prepared.novelty(&operator).await?.whole()?;
        assert_eq!(novelty.len(), 2, "the two commits the feature lacks");
        assert_eq!(novelty[1].version, checked.version());
        let identity = Identify.perform(&operator).await?;
        for (revision, name) in novelty.iter().zip(["Two", "Three"]) {
            assert_eq!(revision.record.issuer, operator.did().to_string());
            assert_eq!(revision.record.authority, identity.profile().to_string());
            assert!(
                revision.claims.iter().any(|record| record.is_assertion()
                    && record.claim().is == Value::String(name.to_string())),
                "{name}: {:?}",
                revision.claims
            );
        }

        // The upstream moves on after the prepare: the commit still adopts
        // the head that was checked.
        main.commit(stream::iter(assert("user:four", "Four")?))
            .perform(&operator)
            .await?;
        prepared.commit(&operator).await?;
        assert_eq!(
            feature.revision().expect("the feature has a head").tree,
            checked.tree
        );
        assert_ne!(main.revision().expect("main has a head").tree, checked.tree);
        // A no-op pull names nothing and brings nothing.
        let noop = PreparedPull::NoOp;
        assert!(noop.upstream().is_none());
        assert!(noop.novelty(&operator).await?.whole()?.is_empty());

        Ok(())
    }

    /// A no-op pull (upstream hasn't moved) prepares to `NoOp` and commits to
    /// `Ok(None)` without touching the cells.
    #[dialog_common::test]
    async fn it_prepares_a_noop_when_upstream_has_not_moved() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        // First pull lands main's change.
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Upstream hasn't moved since, so a second pull is a no-op.
        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .prepare(&operator)
            .await?
            .commit(&operator)
            .await?;
        assert!(pulled.is_none(), "a no-op pull commits to None");

        Ok(())
    }

    /// A bare pull takes from every branch the branch pulls from: the
    /// merges land one after another, each onto what the last left, and
    /// the pull answers the head they built.
    /// A local upstream is named within its own repository, so a branch
    /// of another repository on this device cannot be tracked as one:
    /// it would silently track this repository's branch of that name.
    #[dialog_common::test]
    async fn it_refuses_to_track_a_branch_of_another_local_repository() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let ours = test_repo(&operator, &profile).await;
        let theirs = test_repo(&operator, &profile).await;

        let source = theirs.branch("dev").open().perform(&operator).await?;
        let main = ours.branch("main").open().perform(&operator).await?;
        let tracked = main.set_upstream(&source).perform(&operator).await;

        assert!(
            matches!(
                tracked,
                Err(crate::SetUpstreamError::ForeignLocalUpstream { .. })
            ),
            "{tracked:?}"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_pulls_from_every_upstream() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let mut sources = Vec::new();
        for (name, value) in [("main", "Main data"), ("dev", "Dev data")] {
            let source = repo.branch(name).open().perform(&operator).await?;
            source
                .commit(stream::iter(vec![Instruction::Assert(
                    Fact {
                        the: "user/name".parse()?,
                        of: format!("user:{name}").parse()?,
                        is: Value::String(value.to_string()),
                    },
                    dialog_corpus::Cardinality::Many,
                )]))
                .perform(&operator)
                .await?;
            sources.push(source);
        }

        let feature = repo.branch("feature").open().perform(&operator).await?;
        for source in &sources {
            feature.pull_from(source).perform(&operator).await?;
        }
        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(
            pulled,
            feature.revision(),
            "the pull answers the head it built"
        );

        let names: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(names.len(), 2, "both upstreams' data arrived: {names:?}");

        let again = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert!(again.is_none(), "nothing new from either upstream");
        Ok(())
    }

    /// An upstream that cannot be reached does not keep the others from
    /// being pulled: what the reachable ones bring lands, and the pull
    /// reports the one it could not reach.
    #[dialog_common::test]
    async fn it_pulls_what_it_can_reach_when_an_upstream_is_not() -> Result<()> {
        use crate::PullError;
        use crate::RepositoryMemoryExt as _;
        use crate::registry::{apply, pull};
        use crate::schema::Replica;
        use dialog_corpus::Changes;
        use dialog_query::Statement as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:main".parse()?,
                is: Value::String("Main data".to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.pull_from(&main).perform(&operator).await?;

        // Also pulls from a branch at a peer nothing says how to reach.
        let nowhere = Replica::new(
            "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK".parse()?,
            repo.did(),
        );
        let target = nowhere.branch("main");
        let this = Replica::new(profile.did(), repo.did()).branch("feature");
        let mut changes = Changes::new();
        nowhere.assert(&mut changes);
        target.clone().assert(&mut changes);
        pull(&this, &target).assert(&mut changes);
        let registry = repo.subject().registry().open().perform(&operator).await?;
        apply(&registry, changes, &operator).await?;

        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await;
        assert_eq!(
            feature.revision().map(|revision| revision.tree),
            main.revision().map(|revision| revision.tree),
            "the reachable upstream's commit landed: {pulled:?}"
        );
        assert!(
            matches!(pulled, Err(PullError::Partial { ref unreached, .. }) if unreached.len() == 1),
            "the unreachable upstream is reported: {pulled:?}"
        );
        Ok(())
    }

    /// An upstream whose merge cannot land after an earlier one of the
    /// pull did does not hide what landed: the pull reports the head the
    /// earlier ones left and which upstream failed, as it does for one
    /// it could not reach.
    #[dialog_common::test]
    async fn it_reports_what_landed_when_a_later_upstream_cannot() -> Result<()> {
        use crate::PullError;
        use crate::helpers::flaky_session_with_peer;

        let (operator, profile) = flaky_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        for name in ["main", "dev"] {
            let upstream = repo.branch(name).open().perform(&operator).await?;
            upstream
                .commit(stream::iter(vec![Instruction::Assert(
                    Fact {
                        the: "user/name".parse()?,
                        of: format!("user:{name}").parse()?,
                        is: Value::String(name.to_string()),
                    },
                    dialog_corpus::Cardinality::Many,
                )]))
                .perform(&operator)
                .await?;
            feature.pull_from(&upstream).perform(&operator).await?;
        }

        // The first upstream's merge lands. The second's was prepared
        // from the same head, so it is prepared again from the moved one
        // and lands on the third publish -- which the store refuses, as
        // a commit racing the pull would make it.
        let memory = profile
            .storage()
            .space(&repo.did())
            .expect("mounted")
            .memory;
        memory.lose_publishes("branch/feature", "revision", 2..3);

        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await;
        let Err(PullError::Partial { landed, unreached }) = pulled else {
            panic!("what landed is reported: {pulled:?}");
        };
        let landed = landed.expect("the first upstream landed");
        assert_eq!(unreached.len(), 1, "{unreached:?}");
        assert_eq!(
            feature.revision().map(|revision| revision.tree),
            Some(landed.tree),
            "the head is what the first upstream left"
        );
        Ok(())
    }
}

#[cfg(test)]
mod context_tests;

#[cfg(test)]
mod dropped_merge_tests;

#[cfg(test)]
mod hole_tests;

#[cfg(test)]
mod sync_base_tests;

#[cfg(test)]
mod history_tests {
    use super::super::context::{head_context, region_agrees};
    use super::{PreparedPull, SMALL_DIVERGENCE};
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::test_repo;
    use anyhow::Result;
    use dialog_peer::helpers::{test_session_with_peer, unique_name};

    use dialog_corpus::history::{
        Causality, History as _, HistorySelector, causality, common_ancestor,
    };
    use dialog_corpus::{Fact, Instruction, Value};
    use futures_util::{TryStreamExt as _, stream};

    /// A scenario-2 pull ("upstream moved, but with things we already
    /// know") keeps the head and advances only the sync base — and it must
    /// not TOUCH the head cell doing so: republishing an identical head
    /// still bumps the cell version, so a commit racing through another
    /// handle's checkpoint would fail `VersionMismatch` even though the
    /// head value never changed. An auto-sync loop hits this arm once per
    /// upstream movement.
    #[dialog_common::test]
    async fn it_keeps_the_head_cell_untouched_on_a_nothing_new_pull() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        feature
            .commit(stream::iter(vec![assert_one(
                "user/name",
                "user:1",
                "Alice",
            )]))
            .perform(&operator)
            .await?;

        // Main adopts feature's head, so feature's next pull of main is
        // the scenario-2 skip: main moved, but only with feature's own
        // work.
        main.pull(crate::Download::MinimalRanges)
            .from(&feature)
            .perform(&operator)
            .await?;

        // A second handle of feature, its head checkpoint taken BEFORE
        // the pull below.
        let racer = repo.branch("feature").open().perform(&operator).await?;

        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // The pull kept the head and must not have bumped the head cell:
        // the racer's commit still lands against its pre-pull checkpoint.
        racer
            .commit(stream::iter(vec![assert_one(
                "user/email",
                "user:1",
                "alice@example.com",
            )]))
            .perform(&operator)
            .await
            .expect("a nothing-new pull must not invalidate a racing commit's checkpoint");

        Ok(())
    }

    fn assert_one(the: &str, of: &str, value: &str) -> Instruction {
        Instruction::Assert(
            Fact {
                the: the.parse().unwrap(),
                of: of.parse().unwrap(),
                is: Value::String(value.to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )
    }

    /// Convergence: the same fact asserted concurrently on two branches
    /// (with different editions, so the stored datums differ in version
    /// metadata) must quiesce under mutual pulls — bounded rounds until
    /// both pulls are no-ops — and land both replicas on the same tree.
    /// `integrate` resolves the contended slot by a deterministic,
    /// antisymmetric rule (hash race for Added vs Added), so whichever
    /// side integrates first, both converge on the same bytes instead of
    /// re-imposing their own copy forever.
    #[dialog_common::test]
    async fn it_quiesces_after_concurrent_identical_asserts() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;

        // A filler commit on `a` skews the editions, so the two copies
        // of X carry different version metadata — a genuinely contended
        // slot, not byte-identical data.
        a.commit(stream::iter(vec![assert_one("filler/x", "f:1", "pad")]))
            .perform(&operator)
            .await?;
        a.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;
        b.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;

        let mut quiesced = false;
        for _ in 0..4 {
            let pulled_a = a
                .pull(crate::Download::MinimalRanges)
                .from(&b)
                .perform(&operator)
                .await?;
            let pulled_b = b
                .pull(crate::Download::MinimalRanges)
                .from(&a)
                .perform(&operator)
                .await?;
            if pulled_a.is_none() && pulled_b.is_none() {
                quiesced = true;
                break;
            }
        }
        assert!(quiesced, "mutual pulls must reach a fixed point");
        assert_eq!(
            a.revision().map(|r| r.tree),
            b.revision().map(|r| r.tree),
            "both replicas converge on the same tree"
        );
        Ok(())
    }

    /// A pull from an upstream that moved, but only to what the branch has
    /// seen already, keeps the branch's head and advances the sync base: it
    /// brings nothing into the branch, so it names nothing new.
    #[dialog_common::test]
    async fn it_names_nothing_new_from_a_pull_that_keeps_its_head() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;

        a.commit(stream::iter(vec![assert_one(
            "item/name",
            "item:sword",
            "Sword",
        )]))
        .perform(&operator)
        .await?;
        b.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        a.pull(crate::Download::MinimalRanges)
            .from(&b)
            .perform(&operator)
            .await?;
        a.commit(stream::iter(vec![assert_one(
            "item/name",
            "item:sword",
            "Mace",
        )]))
        .perform(&operator)
        .await?;
        b.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;

        let head = a.revision().map(|revision| revision.version());
        let seen = a
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .prepare(&operator)
            .await?;
        assert!(
            matches!(&seen, PreparedPull::Merged(merged) if Some(merged.new_revision.version()) == head),
            "the pull keeps the branch's head"
        );
        assert!(
            seen.novelty(&operator).await?.whole()?.is_empty(),
            "a pull that keeps its head brings nothing new"
        );
        Ok(())
    }

    /// Convergence when two replicas pull each other at the same moment:
    /// each prepares its pull before the other's lands, so each mints a
    /// merge of the same two heads. The two merges hold the same data but
    /// differ by their own revision records, so a merge of them matches
    /// neither tree. Unless the pull settles the two rivals on one head,
    /// every round of simultaneous pulls mints two new merges, forever.
    ///
    /// A prepared pull names only what its commit brings into the branch:
    /// the greater side of the settle keeps its head and brings nothing, and
    /// the lesser side brings exactly the rival merge it adopts.
    #[dialog_common::test]
    async fn it_quiesces_after_simultaneous_mutual_pulls() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;

        a.commit(stream::iter(vec![assert_one(
            "item/name",
            "item:sword",
            "Sword",
        )]))
        .perform(&operator)
        .await?;
        b.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        a.pull(crate::Download::MinimalRanges)
            .from(&b)
            .perform(&operator)
            .await?;

        a.commit(stream::iter(vec![assert_one(
            "item/name",
            "item:sword",
            "Mace",
        )]))
        .perform(&operator)
        .await?;

        b.commit(stream::iter(vec![assert_one(
            "item/name",
            "item:sword",
            "Spear",
        )]))
        .perform(&operator)
        .await?;

        // Both prepare before either commits, so each mints a merge of the
        // same two heads: two rival merges.
        let into_a = a
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .prepare(&operator)
            .await?;
        let into_b = b
            .pull(crate::Download::MinimalRanges)
            .from(&a)
            .prepare(&operator)
            .await?;
        into_a.commit(&operator).await?;
        into_b.commit(&operator).await?;

        // The settle round: the greater merge's side keeps its head and the
        // lesser side adopts the greater merge.
        let (a_head, b_head) = (
            a.revision().expect("a merged").version(),
            b.revision().expect("b merged").version(),
        );
        assert_ne!(a_head, b_head, "the two sides hold rival merges");
        let into_a = a
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .prepare(&operator)
            .await?;
        let into_b = b
            .pull(crate::Download::MinimalRanges)
            .from(&a)
            .prepare(&operator)
            .await?;
        let (greater, lesser, greater_head) = if a_head > b_head {
            (&into_a, &into_b, a_head)
        } else {
            (&into_b, &into_a, b_head)
        };
        assert!(
            greater.novelty(&operator).await?.whole()?.is_empty(),
            "the side that keeps its head brings nothing new"
        );
        let adopted = lesser.novelty(&operator).await?.whole()?;
        assert_eq!(
            adopted
                .iter()
                .map(|revision| revision.version)
                .collect::<Vec<_>>(),
            vec![greater_head],
            "the side that adopts the greater merge brings exactly that merge"
        );
        into_a.commit(&operator).await?;
        into_b.commit(&operator).await?;

        let mut quiesced = false;
        for _ in 0..4 {
            // Both prepare before either commits: the two pulls run at once.
            let into_a = a
                .pull(crate::Download::MinimalRanges)
                .from(&b)
                .prepare(&operator)
                .await?;
            let into_b = b
                .pull(crate::Download::MinimalRanges)
                .from(&a)
                .prepare(&operator)
                .await?;
            let pulled_a = into_a.commit(&operator).await?;
            let pulled_b = into_b.commit(&operator).await?;
            if pulled_a.is_none() && pulled_b.is_none() {
                quiesced = true;
                break;
            }
        }
        assert!(
            quiesced,
            "simultaneous mutual pulls must reach a fixed point"
        );
        // The settle adopts one side's head by root, and the region holds
        // that head's context.
        region_agrees(&a, &operator, "a after the rival settle").await?;
        region_agrees(&b, &operator, "b after the rival settle").await?;
        assert_eq!(
            a.revision().map(|r| r.tree),
            b.revision().map(|r| r.tree),
            "both replicas converge on the same tree"
        );
        Ok(())
    }

    /// The observable consequence of the contested-slot union
    /// (`Value::fuse` on `State<Datum>`): a retraction minted AFTER two
    /// branches merged their concurrent identical asserts covers BOTH
    /// claims, so peers that replicated either side's claim before the
    /// merge all converge to the deletion. If the contest overwrote
    /// instead of unioning, the retract record would cover only the
    /// surviving claim and the peer holding the other one would keep
    /// the fact alive — whichever side the hash race favored, one of
    /// the two peers below would resurrect it.
    ///
    /// Three merge routes can delete the peer's claim WITHOUT
    /// consulting the record's coverage, and the scenario steers off
    /// all of them so that coverage (R3) is the only carrier of the
    /// deletion: a tracked sync base that covered the fact ships a
    /// byte-guarded remove (R2) — so the final pulls are first-time
    /// pulls (empty base) from the writer each peer never synced; a
    /// peer with no local novelty adopts the upstream tree wholesale —
    /// so each peer commits unrelated local facts; and a merge that
    /// REPLAYS OURS onto the upstream tree re-screens the peer's claim
    /// against the writer's context and drops it by watermark — so
    /// each peer carries MORE local revisions than the writer has
    /// unseen ones, putting the merge in the screen-theirs direction
    /// where the peer's claim stays put unless a record retires it.
    #[dialog_common::test]
    async fn it_retracts_across_peers_holding_either_contended_claim() -> Result<()> {
        use dialog_query::attribute::Relation;
        use dialog_query::query::Output as _;
        use dialog_query::{AttributeQuery, Claim, Term, the};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;

        // Skew the editions so the two copies of the fact carry
        // different version metadata — a genuinely contended slot.
        a.commit(stream::iter(vec![assert_one("filler/x", "f:1", "pad")]))
            .perform(&operator)
            .await?;
        a.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;
        b.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;

        let titles = |branch: &crate::Branch| {
            let branch = branch.clone();
            let operator = &operator;
            async move {
                let rows: Vec<Claim> = branch
                    .query()
                    .select(AttributeQuery::from(
                        Term::<Relation>::from(the!("post/title"))
                            .of(Term::<dialog_corpus::Entity>::var("of"))
                            .is(Term::<String>::var("is")),
                    ))
                    .perform(operator)
                    .try_vec()
                    .await?;
                anyhow::Ok(rows.len())
            }
        };

        // Each peer replicates ONE side's claim before the merge, then
        // commits enough unrelated local novelty to hold the merge in
        // the screen-theirs direction (see the doc comment).
        let peer_a = repo.branch("peer-a").open().perform(&operator).await?;
        peer_a
            .pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        let peer_b = repo.branch("peer-b").open().perform(&operator).await?;
        peer_b
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .perform(&operator)
            .await?;
        for at in 0..8 {
            peer_a
                .commit(stream::iter(vec![assert_one(
                    "peer/note",
                    &format!("pa:{at}"),
                    "x",
                )]))
                .perform(&operator)
                .await?;
            peer_b
                .commit(stream::iter(vec![assert_one(
                    "peer/note",
                    &format!("pb:{at}"),
                    "y",
                )]))
                .perform(&operator)
                .await?;
        }
        assert_eq!(titles(&peer_a).await?, 1, "peer-a replicated the claim");
        assert_eq!(titles(&peer_b).await?, 1, "peer-b replicated the claim");

        // The two writers reconcile: the contested slot fuses both
        // claim versions into one canonical entry.
        let mut quiesced = false;
        for _ in 0..4 {
            let pulled_a = a
                .pull(crate::Download::MinimalRanges)
                .from(&b)
                .perform(&operator)
                .await?;
            let pulled_b = b
                .pull(crate::Download::MinimalRanges)
                .from(&a)
                .perform(&operator)
                .await?;
            if pulled_a.is_none() && pulled_b.is_none() {
                quiesced = true;
                break;
            }
        }
        assert!(quiesced, "mutual pulls must reach a fixed point");

        // Minted against the fused entry, the retraction's record
        // covers every claim version the entry collapsed. It reaches
        // `b` through the tracked pull.
        a.commit(stream::iter(vec![Instruction::Retract(Fact {
            the: "post/title".parse()?,
            of: "post:1".parse()?,
            is: Value::String("Hej".to_string()),
        })]))
        .perform(&operator)
        .await?;
        b.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        assert_eq!(titles(&b).await?, 0, "the retraction propagates to b");

        // The crossed, first-time pulls: each peer merges from the
        // writer it never synced with, over an empty base — coverage is
        // the only carrier of the deletion.
        peer_a
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(&peer_a).await?,
            0,
            "coverage retires the claim peer-a replicated"
        );
        peer_b
            .pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(&peer_b).await?,
            0,
            "coverage also retires the claim peer-b replicated from the \
             other writer — the fused entry remembered both"
        );
        Ok(())
    }

    /// A retraction must survive reconciliation with a replica that still
    /// holds the fact — including a replica we have NEVER synced with,
    /// where the merge runs from the empty base and the data differential
    /// carries no remove for the fact. There is no tombstone: the peer's
    /// stale copy is rejected by the causal-context screen (R1 — the
    /// claim is in our ancestry but no longer live, so re-applying it
    /// would resurrect a deletion), and our own retract record's coverage
    /// (R3) is what carries the deletion to the peer in the reverse
    /// direction.
    #[dialog_common::test]
    async fn it_does_not_resurrect_a_deleted_fact_on_pull() -> Result<()> {
        use dialog_query::attribute::Relation;
        use dialog_query::query::Output as _;
        use dialog_query::{AttributeQuery, Claim, Term, the};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // The fact everyone starts from.
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;

        // Two downstreams sync it: `feature` (the deleter) and `peer`
        // (a replica that keeps holding the fact and that `feature`
        // never tracks).
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let peer = repo.branch("peer").open().perform(&operator).await?;
        peer.set_upstream(&main).perform(&operator).await?;
        peer.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let titles = |branch: &crate::Branch| {
            let branch = branch.clone();
            let operator = &operator;
            async move {
                let rows: Vec<Claim> = branch
                    .query()
                    .select(AttributeQuery::from(
                        Term::<Relation>::from(the!("post/title"))
                            .of(Term::<dialog_corpus::Entity>::var("of"))
                            .is(Term::<String>::var("is")),
                    ))
                    .perform(operator)
                    .try_vec()
                    .await?;
                anyhow::Ok(rows.len())
            }
        };
        assert_eq!(titles(&feature).await?, 1, "the fact syncs to feature");

        // Feature deletes the fact.
        feature
            .commit(stream::iter(vec![Instruction::Retract(Fact {
                the: "post/title".parse()?,
                of: "post:1".parse()?,
                is: Value::String("Hej".to_string()),
            })]))
            .perform(&operator)
            .await?;
        assert_eq!(titles(&feature).await?, 0, "the retraction takes locally");

        // Leg 1 — tracked pull. Main moves (unrelated commit) so a real
        // merge runs; the sync base covers the deleted fact.
        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:1",
            "Alice",
        )]))
        .perform(&operator)
        .await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(&feature).await?,
            0,
            "a tracked merge must not resurrect the deleted fact"
        );

        // Leg 2 — untracked pull: `peer` still holds the fact and
        // `feature` has no sync base for it, so the local replay is the
        // only carrier of the deletion.
        assert_eq!(titles(&peer).await?, 1, "peer still holds the fact");
        feature
            .pull(crate::Download::MinimalRanges)
            .from(&peer)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(&feature).await?,
            0,
            "an empty-base merge with a stale peer must not resurrect the deleted fact"
        );

        // Leg 3 — confluence: the peer pulls the deleter and reaches the
        // same verdict. Deletion wins the concurrent contest in *both*
        // integration directions, so the replicas agree instead of each
        // re-imposing its own copy.
        peer.pull(crate::Download::MinimalRanges)
            .from(&feature)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(&peer).await?,
            0,
            "the deletion also propagates to the replica that held the fact"
        );

        Ok(())
    }

    /// Pulling merges recorded claim lineage across the sync boundary: the
    /// upstream's history records are adopted, the merge's DAG edge lists
    /// both parents, and supersession established on one branch against
    /// claims committed on the other is detectable afterwards.
    #[dialog_common::test]
    async fn it_merges_history_across_a_pull() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // Main commits a title; feature adopts it via fast-forward pull —
        // the recorded history root travels with the adopted revision.
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;
        let first = main.revision().expect("main has a revision");

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(
            feature.revision().map(|r| r.tree),
            Some(first.tree.clone()),
            "fast-forward adoption carries the upstream tree, history included"
        );

        // Feature replaces the title: its record's cause lists the version
        // of main's claim, because the pulled data is version-tagged.
        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "post/title".parse()?,
                    of: "post:1".parse()?,
                    is: Value::String("Hi".to_string()),
                },
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;
        let replacement = feature.revision().expect("feature has a revision");

        // Meanwhile main commits something else, so the next pull is a real
        // three-way merge rather than a fast-forward.
        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:1",
            "Alice",
        )]))
        .perform(&operator)
        .await?;
        let concurrent = main.revision().expect("main has a revision");

        let merged = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("pull merges");

        let history = feature.history(&operator);

        // Main's concurrent claim was adopted into feature's history.
        assert_eq!(
            history
                .claims_at(
                    &concurrent.version(),
                    &"user:1".parse()?,
                    &"user/name".parse()?
                )
                .await?
                .len(),
            1,
            "the upstream's records are adopted across the pull"
        );

        // The supersession feature established over main's claim is
        // detectable from the merged history.
        let title_claims: Vec<_> = history
            .select(HistorySelector::All)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .filter(|(_, record)| record.claim().the.to_string() == "post/title")
            .collect();
        assert_eq!(title_claims.len(), 2);
        // The region clusters by origin, not causal order; locate the two
        // claims by version.
        let (hej_version, hej) = title_claims
            .iter()
            .find(|(version, _)| *version == first.version())
            .expect("the original claim is in the merged history");
        let (hi_version, hi) = title_claims
            .iter()
            .find(|(version, _)| *version == replacement.version())
            .expect("the replacement claim is in the merged history");
        assert_eq!(
            causality(
                (hi.claim(), hi_version),
                (hej.claim(), hej_version),
                &history
            )
            .await?,
            Causality::Supersedes
        );

        // The merge's record lists both parents, and the two lineages
        // meet at main's first revision.
        let record = history
            .revision_record(&merged.version())
            .await?
            .expect("the merge's record is retrievable");
        assert!(record.parents.contains(&replacement.version()));
        assert!(record.parents.contains(&concurrent.version()));
        assert_eq!(
            common_ancestor(&replacement.version(), &concurrent.version(), &history).await?,
            Some(first.version())
        );

        // The supersession holds in the merged *data* region too: the
        // replaced value must not resurrect when the deletion crosses the
        // sync boundary through the differential.
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;
        let titles: Vec<_> = feature
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(titles.len(), 1, "the superseded value must not resurrect");
        assert_eq!(titles[0].is, Value::String("Hi".to_string()));

        // Skip tables regrow after the merge without ever crossing it: a
        // fresh chain may anchor AT the merge (when the merge's edition
        // reaches an anchor mark) but never carries anything from beyond
        // it — every recorded leap on the new run lands at or above the
        // merge.
        let after_merge = feature
            .commit(stream::iter(vec![assert_one("post/tag", "post:1", "a")]))
            .perform(&operator)
            .await?;
        feature.refresh(&operator).await?;
        let next = feature
            .commit(stream::iter(vec![assert_one("post/tag", "post:2", "b")]))
            .perform(&operator)
            .await?;
        feature.refresh(&operator).await?;
        let history = feature.history(&operator);
        for version in [after_merge.version(), next.version()] {
            let skips = history
                .revision_record(&version)
                .await?
                .expect("the record is retrievable")
                .skips;
            assert!(
                skips
                    .iter()
                    .all(|target| target.edition >= merged.version().edition),
                "no leap on the post-merge run reaches past the merge: {skips:?}"
            );
        }

        Ok(())
    }

    /// `Branch::log` walks the committed history newest-first across a
    /// merge: both lineages list, the merge leads with its two parents,
    /// the limit trims from the newest end, and every entry carries its
    /// signed attribution.
    #[dialog_common::test]
    async fn it_logs_history_across_a_merge() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // A fresh branch has nothing to log.
        let main = repo.branch("main").open().perform(&operator).await?;
        assert!(main.log(&operator, usize::MAX).await?.is_empty());

        // Shared base, then divergence: feature replaces the title while
        // main commits something unrelated, and feature pulls the merge.
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;
        let base = main.revision().expect("main has a revision");

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "post/title".parse()?,
                    of: "post:1".parse()?,
                    is: Value::String("Hi".to_string()),
                },
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;
        let ours = feature.revision().expect("feature has a revision");

        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:1",
            "Alice",
        )]))
        .perform(&operator)
        .await?;
        let theirs = main.revision().expect("main has a revision");

        let merged = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("pull merges");

        let entries = feature.log(&operator, usize::MAX).await?;
        let versions: Vec<_> = entries.iter().map(|(version, _)| *version).collect();
        // Newest first: the merge, then the two concurrent revisions
        // (deterministic tie-break by origin), then the shared base.
        let mut concurrent = [ours.version(), theirs.version()];
        concurrent.sort();
        assert_eq!(
            versions,
            vec![
                merged.version(),
                concurrent[1],
                concurrent[0],
                base.version(),
            ]
        );

        // The merge's record leads with both parents, and every entry
        // carries the signed attribution of the identity that minted it.
        assert_eq!(entries[0].1.parents.len(), 2);
        for (_, record) in &entries {
            assert_eq!(record.issuer, operator.did().to_string());
            assert_eq!(record.authority, profile.did().to_string());
        }

        // The limit trims from the newest end.
        let top = feature.log(&operator, 1).await?;
        assert_eq!(top.len(), 1);
        assert_eq!(top[0].0, merged.version());

        Ok(())
    }

    /// A merge revision's transitive ancestry unions both parents'
    /// histories: the derived RevisionAncestor concept reaches ours,
    /// theirs, and the shared base — the base exactly once, even
    /// though both paths converge on it.
    #[dialog_common::test]
    async fn it_derives_merge_ancestry_across_both_parents() -> Result<()> {
        use crate::schema;
        use dialog_query::query::Output as _;
        use dialog_query::{Query, Term};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // Same shape as the log test: shared base, divergence, merge.
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;
        let base = main.revision().expect("main has a revision");

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        feature
            .commit(stream::iter(vec![assert_one("post/body", "post:1", "...")]))
            .perform(&operator)
            .await?;
        let ours = feature.revision().expect("feature has a revision");

        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:1",
            "Alice",
        )]))
        .perform(&operator)
        .await?;
        let theirs = main.revision().expect("main has a revision");

        let merged = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("pull merges");

        let mut reachable: Vec<_> = feature
            .query()
            .select(Query::<schema::RevisionAncestor> {
                this: merged.entity().into(),
                ancestor: Term::var("ancestor"),
            })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|row| row.ancestor.0)
            .collect();
        reachable.sort();
        let mut expected = vec![base.entity(), ours.entity(), theirs.entity()];
        expected.sort();
        assert_eq!(
            reachable, expected,
            "the merge reaches both parents and the base once"
        );

        Ok(())
    }

    /// Pull is the trust boundary: an upstream head that does not carry a
    /// valid signature by its named issuer is rejected before any of its
    /// tree is adopted or merged. Here the "upstream" advertises a forged
    /// head — attributed to the operator's own DID, but without its key's
    /// signature — and the pull refuses it.
    #[dialog_common::test]
    async fn it_refuses_to_pull_a_forged_head() -> Result<()> {
        use dialog_capability::identity::Fields;

        use crate::{Revision, TreeReference};
        use dialog_corpus::DialogCorpusError;
        use dialog_corpus::history::Edition;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // A branch whose head is planted rather than committed: attributed
        // to a real issuer DID, pointing at an arbitrary tree, but not
        // signed by that issuer's key.
        let evil = repo.branch("evil").open().perform(&operator).await?;
        let forged = Revision {
            branch: "branch:evil".parse()?,
            issuer: operator.did(),
            tree: TreeReference::from([9u8; 32]),
            edition: Edition::GENESIS,
            context: None,
            region: false,
            count: None,
            format: Fields::default(),
            signature: Vec::new(),
        };
        evil.reset(forged).perform(&operator).await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&evil).perform(&operator).await?;
        let pulled = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await;

        assert!(
            matches!(
                pulled,
                Err(crate::PullError::Fact(DialogCorpusError::InvalidSignature(
                    _
                )))
            ),
            "pulling a forged head must fail verification; got {pulled:?}"
        );
        assert!(
            feature.revision().is_none(),
            "nothing of the forged head may be adopted"
        );

        Ok(())
    }

    /// Concurrent replacements of the same cardinality-one fact on two
    /// branches: the merge surfaces the conflict rather than silently
    /// dropping a side. Both values stand in the merged data region, both
    /// history records are present, and the tiered conflict detection
    /// reports them concurrent — resolution is deferred to whoever asks.
    #[dialog_common::test]
    async fn it_surfaces_concurrent_replacements_after_a_merge() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // A shared base: both branches see title = "Base".
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Base",
        )]))
        .perform(&operator)
        .await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Both sides replace it, without seeing each other.
        let replace = |value: &str| -> Result<Instruction> {
            Ok(Instruction::Assert(
                Fact {
                    the: "post/title".parse()?,
                    of: "post:1".parse()?,
                    is: Value::String(value.to_string()),
                },
                dialog_corpus::Cardinality::One,
            ))
        };
        main.commit(stream::iter(vec![replace("MainSide")?]))
            .perform(&operator)
            .await?;
        let theirs = main.revision().expect("main has a revision");
        feature
            .commit(stream::iter(vec![replace("FeatureSide")?]))
            .perform(&operator)
            .await?;
        let ours = feature.revision().expect("feature has a revision");

        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("pull merges");

        // Neither side is dropped: the merged tree carries both claims at
        // the cardinality-one (entity, attribute).
        let titles: Vec<_> = feature
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let mut values: Vec<_> = titles.iter().map(|fact| fact.is.clone()).collect();
        values.sort_by_key(|value| value.to_utf8());
        assert_eq!(
            values,
            vec![
                Value::String("FeatureSide".to_string()),
                Value::String("MainSide".to_string()),
            ],
            "a merge surfaces concurrent values instead of dropping one"
        );

        // ... and the recorded lineage proves they are concurrent.
        let history = feature.history(&operator);
        let ours_claims = history
            .claims_at(&ours.version(), &"post:1".parse()?, &"post/title".parse()?)
            .await?;
        let theirs_claims = history
            .claims_at(
                &theirs.version(),
                &"post:1".parse()?,
                &"post/title".parse()?,
            )
            .await?;
        assert_eq!((ours_claims.len(), theirs_claims.len()), (1, 1));
        assert_eq!(
            causality(
                (&ours_claims[0], &ours.version()),
                (&theirs_claims[0], &theirs.version()),
                &history
            )
            .await?,
            Causality::Concurrent
        );

        Ok(())
    }

    /// A retraction made strictly after the retracted assertion — no
    /// concurrency on the fact at all — must survive a three-way merge:
    /// the tombstone rides the differential like any other change, and the
    /// merged tree must not resurrect the retracted value.
    #[dialog_common::test]
    async fn it_propagates_a_retraction_across_a_merge() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // A shared base: both branches see the title.
        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Feature retracts the title — causally after the assertion.
        feature
            .commit(stream::iter(vec![Instruction::Retract(Fact {
                the: "post/title".parse()?,
                of: "post:1".parse()?,
                is: Value::String("Hej".to_string()),
            })]))
            .perform(&operator)
            .await?;

        // Main commits something unrelated, so the pull is a real merge.
        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:1",
            "Alice",
        )]))
        .perform(&operator)
        .await?;

        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("pull merges");

        let titles: Vec<_> = feature
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await;
        assert!(
            titles.is_empty(),
            "a causal retraction must not resurrect in a merge: {titles:?}"
        );

        Ok(())
    }

    /// Observed-remove semantics over a cardinality-many attribute, the
    /// full Alice / Bob / Mallory / Jordan scenario from
    /// `notes/version-control.md`. Bob's assertion is retracted by
    /// Alice; Mallory concurrently asserts the *same value*; because the
    /// retraction never observed Mallory's claim, the value stays visible
    /// after their merge. Only once Jordan — who has seen both — retracts
    /// is it gone everywhere.
    #[dialog_common::test]
    async fn it_keeps_a_concurrent_assertion_the_retraction_never_observed() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let count_labels = |branch: crate::Branch| {
            let operator = &operator;
            async move {
                let rows: Vec<_> = branch
                    .claims()
                    .select(Selector::new().the("task/label".parse().unwrap()))
                    .to_owned()
                    .perform(operator)
                    .await
                    .unwrap()
                    .collect::<Vec<_>>()
                    .await;
                rows.len()
            }
        };
        let label = |value: &str| {
            Instruction::Assert(
                Fact {
                    the: "task/label".parse().unwrap(),
                    of: "task:7".parse().unwrap(),
                    is: Value::String(value.to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )
        };

        // Bob labels the task; everyone syncs it.
        let bob = repo.branch("bob").open().perform(&operator).await?;
        bob.commit(stream::iter(vec![label("urgent")]))
            .perform(&operator)
            .await?;
        for name in ["alice", "mallory", "jordan"] {
            let b = repo.branch(name).open().perform(&operator).await?;
            b.set_upstream(&bob).perform(&operator).await?;
            b.pull(crate::Download::MinimalRanges)
                .perform(&operator)
                .await?;
        }
        let alice = repo.branch("alice").load().perform(&operator).await?;
        let mallory = repo.branch("mallory").load().perform(&operator).await?;
        let jordan = repo.branch("jordan").load().perform(&operator).await?;

        // Concurrently: Alice retracts (observing only Bob's claim);
        // Mallory re-asserts the same value under her own claim.
        alice
            .commit(stream::iter(vec![Instruction::Retract(Fact {
                the: "task/label".parse()?,
                of: "task:7".parse()?,
                is: Value::String("urgent".to_string()),
            })]))
            .perform(&operator)
            .await?;
        mallory
            .commit(stream::iter(vec![label("urgent")]))
            .perform(&operator)
            .await?;

        // Jordan pulls Alice's deletion, then Mallory's assertion.
        jordan
            .pull(crate::Download::MinimalRanges)
            .from(&alice)
            .perform(&operator)
            .await?;
        assert_eq!(
            count_labels(jordan.clone()).await,
            0,
            "Alice's retraction lands"
        );
        jordan
            .pull(crate::Download::MinimalRanges)
            .from(&mallory)
            .perform(&operator)
            .await?;
        assert_eq!(
            count_labels(jordan.clone()).await,
            1,
            "Mallory's claim was never observed by the retraction, so the label survives"
        );

        // Jordan, having now seen both, retracts — and it clears everywhere.
        jordan
            .commit(stream::iter(vec![Instruction::Retract(Fact {
                the: "task/label".parse()?,
                of: "task:7".parse()?,
                is: Value::String("urgent".to_string()),
            })]))
            .perform(&operator)
            .await?;
        mallory
            .pull(crate::Download::MinimalRanges)
            .from(&jordan)
            .perform(&operator)
            .await?;
        assert_eq!(
            count_labels(mallory.clone()).await,
            0,
            "Jordan observed Mallory's claim, so his retraction covers it"
        );

        Ok(())
    }

    /// The reordered four-writer scenario: Alice merges Mallory's
    /// IDENTICAL claim before retracting. The same-value contest
    /// collapses both claim versions into one index entry, so Alice's
    /// retraction covers Bob's AND Mallory's claims — and the deletion
    /// then holds against every stale holder, in both pull directions.
    /// Before the collapsed set, the contest kept only one version:
    /// the orphaned claim was covered by no record, and Bob's replica
    /// kept the label live while Alice's showed it dead — permanent
    /// divergence with all further pulls quiescing.
    #[dialog_common::test]
    async fn it_retracts_collapsed_same_value_claims_everywhere() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let count_labels = |branch: crate::Branch| {
            let operator = &operator;
            async move {
                let rows: Vec<_> = branch
                    .claims()
                    .select(Selector::new().the("task/label".parse().unwrap()))
                    .to_owned()
                    .perform(operator)
                    .await
                    .unwrap()
                    .collect::<Vec<_>>()
                    .await;
                rows.len()
            }
        };
        let urgent = || Fact {
            the: "task/label".parse().unwrap(),
            of: "task:7".parse().unwrap(),
            is: Value::String("urgent".to_string()),
        };

        // Bob labels the task; Alice and Mallory sync it.
        let bob = repo.branch("bob").open().perform(&operator).await?;
        bob.commit(stream::iter(vec![Instruction::Assert(
            urgent(),
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
        for name in ["alice", "mallory"] {
            let b = repo.branch(name).open().perform(&operator).await?;
            b.set_upstream(&bob).perform(&operator).await?;
            b.pull(crate::Download::MinimalRanges)
                .perform(&operator)
                .await?;
        }
        let alice = repo.branch("alice").load().perform(&operator).await?;
        let mallory = repo.branch("mallory").load().perform(&operator).await?;

        // Mallory asserts the identical value under her own claim;
        // Alice pulls it (the same-value contest collapses the two
        // versions into one entry), THEN retracts having observed both.
        mallory
            .commit(stream::iter(vec![Instruction::Assert(
                urgent(),
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        alice
            .pull(crate::Download::MinimalRanges)
            .from(&mallory)
            .perform(&operator)
            .await?;
        alice
            .commit(stream::iter(vec![Instruction::Retract(urgent())]))
            .perform(&operator)
            .await?;
        assert_eq!(count_labels(alice.clone()).await, 0, "dead at Alice");

        // Bob still holds the fact live. Both pull directions must
        // converge on the deletion: his stale copy is dropped by R1
        // (both its versions are in Alice's ancestry), and her covering
        // record retires his live copy by R3.
        bob.pull(crate::Download::MinimalRanges)
            .from(&alice)
            .perform(&operator)
            .await?;
        assert_eq!(
            count_labels(bob.clone()).await,
            0,
            "the retraction covers Bob's collapsed claim too — no resurrection"
        );
        alice
            .pull(crate::Download::MinimalRanges)
            .from(&bob)
            .perform(&operator)
            .await?;
        assert_eq!(count_labels(alice.clone()).await, 0, "and stays dead");

        // Mallory converges the same way.
        mallory
            .pull(crate::Download::MinimalRanges)
            .from(&alice)
            .perform(&operator)
            .await?;
        assert_eq!(
            count_labels(mallory.clone()).await,
            0,
            "Mallory's own claim was observed and covered"
        );

        Ok(())
    }

    /// Deletion is not forever: a re-assertion brings a fact back, and
    /// the resurrection survives an empty-base pull from a peer still
    /// holding the pre-deletion copy — the stale copy is rejected, the
    /// fresh claim stands. See the observed-remove semantics in
    /// `notes/version-control.md`.
    #[dialog_common::test]
    async fn it_resurrects_a_deleted_fact_and_the_resurrection_survives() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let titles = |branch: crate::Branch| {
            let operator = &operator;
            async move {
                let rows: Vec<_> = branch
                    .claims()
                    .select(Selector::new().the("post/title".parse().unwrap()))
                    .to_owned()
                    .perform(operator)
                    .await
                    .unwrap()
                    .collect::<Vec<_>>()
                    .await;
                rows.len()
            }
        };

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&operator)
        .await?;

        // Laptop and the (soon-stale) tablet both take the fact.
        let laptop = repo.branch("laptop").open().perform(&operator).await?;
        laptop.set_upstream(&main).perform(&operator).await?;
        laptop
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let tablet = repo.branch("tablet").open().perform(&operator).await?;
        tablet.set_upstream(&main).perform(&operator).await?;
        tablet
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Laptop deletes, then brings it back — the tablet never learns
        // of either.
        laptop
            .commit(stream::iter(vec![Instruction::Retract(Fact {
                the: "post/title".parse()?,
                of: "post:1".parse()?,
                is: Value::String("Hej".to_string()),
            })]))
            .perform(&operator)
            .await?;
        assert_eq!(titles(laptop.clone()).await, 0, "deleted");
        laptop
            .commit(stream::iter(vec![assert_one(
                "post/title",
                "post:1",
                "Hej",
            )]))
            .perform(&operator)
            .await?;
        assert_eq!(titles(laptop.clone()).await, 1, "resurrected");

        // Empty-base pull from the stale tablet, still holding the old
        // copy: the resurrection must stand.
        laptop
            .pull(crate::Download::MinimalRanges)
            .from(&tablet)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(laptop.clone()).await,
            1,
            "a stale peer's copy must not un-resurrect the fact"
        );

        // And the tablet converges onto the resurrected fact.
        tablet
            .pull(crate::Download::MinimalRanges)
            .from(&laptop)
            .perform(&operator)
            .await?;
        assert_eq!(
            titles(tablet.clone()).await,
            1,
            "the tablet converges on the resurrected fact"
        );

        Ok(())
    }

    /// A replaced value must not survive via a stale peer (R3 coverage in
    /// `notes/version-control.md`): the replace record's `supersedes`
    /// coverage (R3) retires the superseded claim on a replica that still
    /// holds it live — including across an empty-base pull, where the data
    /// differential carries no remove for the old value (the base never
    /// covered it). The superseded claim lives at *different* keys than the
    /// record's own value (keys embed the value hash), so coverage must scan
    /// the record's (entity, attribute) slot, not probe the record's keys.
    #[dialog_common::test]
    async fn it_retires_a_replaced_value_on_an_empty_base_pull() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // `feature` authors the original value.
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature
            .commit(stream::iter(vec![assert_one(
                "user/name",
                "user:1",
                "Alice",
            )]))
            .perform(&operator)
            .await?;

        // `main` adopts it, then replaces it. The replace record's
        // supersedes names the version of feature's claim.
        let main = repo.branch("main").open().perform(&operator).await?;
        main.pull(crate::Download::MinimalRanges)
            .from(&feature)
            .perform(&operator)
            .await?;
        main.commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:1".parse()?,
                is: Value::String("Bob".to_string()),
            },
            dialog_corpus::Cardinality::One,
        )]))
        .perform(&operator)
        .await?;

        // `feature` pulls main for the first time — an empty-base merge.
        // Its live copy of the old value can only be retired by the
        // incoming replace record's coverage.
        feature
            .pull(crate::Download::MinimalRanges)
            .from(&main)
            .perform(&operator)
            .await?;

        let names: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            names.len(),
            1,
            "the superseded value must not survive next to its replacement: {names:?}"
        );
        assert_eq!(names[0].is, Value::String("Bob".into()));

        // Confluence: the reverse pull agrees and both replicas quiesce
        // onto the same tree.
        main.pull(crate::Download::MinimalRanges)
            .from(&feature)
            .perform(&operator)
            .await?;
        assert_eq!(
            main.revision().map(|r| r.tree),
            feature.revision().map(|r| r.tree),
            "both replicas converge on the same tree"
        );

        Ok(())
    }

    /// The incrementally maintained context memo must agree exactly with
    /// the ancestry walk. Pull folds the delta's revision records into
    /// the local context instead of re-walking the DAG, and commit
    /// extends the memo by one version; if either drifted from
    /// `context_of`, the observed-remove screen would silently change
    /// behavior on later pulls (an under-watermark resurrects deletions,
    /// an over-watermark drops live claims).
    #[dialog_common::test]
    async fn it_maintains_the_context_memo_incrementally() -> Result<()> {
        use dialog_corpus::history::{Context, context_of};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        for i in 0..3 {
            main.commit(stream::iter(vec![assert_one(
                "post/title",
                &format!("post:{i}"),
                "seed",
            )]))
            .perform(&operator)
            .await?;
        }

        // Adopt (fast-forward): the memo entry comes from the fold of
        // the delta's revision records.
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let agree = |branch: crate::Branch| {
            let operator = &operator;
            async move {
                let head = branch.revision().expect("branch has a head");
                let memo = branch
                    .contexts()
                    .cached(&head.version())
                    .await
                    .expect("the memo is primed");
                let memo = Context::clone(&memo);
                let history = branch.history(operator);
                let walked = context_of(&head.version(), &history).await?.whole()?;
                anyhow::Ok((memo, walked))
            }
        };

        let (memo, walked) = agree(feature.clone()).await?;
        assert_eq!(memo, walked, "adopt: memo must equal the walk");

        // Commit extends the memo by one version.
        feature
            .commit(stream::iter(vec![assert_one(
                "post/title",
                "post:9",
                "ours",
            )]))
            .perform(&operator)
            .await?;
        let (memo, walked) = agree(feature.clone()).await?;
        assert_eq!(memo, walked, "commit: memo must equal the walk");

        // A real merge folds the upstream's novel revisions plus the
        // minted merge itself.
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:10",
            "theirs",
        )]))
        .perform(&operator)
        .await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let (memo, walked) = agree(feature.clone()).await?;
        assert_eq!(memo, walked, "merge: memo must equal the walk");

        Ok(())
    }

    /// Every published head keeps its causal context in its tree's region,
    /// covered by the head signature through the tree root: read from the
    /// region (not the memo), with the head's own entry derived from the
    /// head, it equals the ancestry walk exactly. The signed shape marker
    /// is covered like any other field: stripping it, or claiming an
    /// inline context beside it, fails verification.
    #[dialog_common::test]
    async fn it_publishes_the_watermark_with_the_head() -> Result<()> {
        use crate::Index;
        use dialog_common::Blake3Hash;
        use dialog_corpus::history::{
            Edition, HistoryError, Origin, Version, context_in, context_of,
        };

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        for i in 0..3 {
            main.commit(stream::iter(vec![assert_one(
                "post/title",
                &format!("post:{i}"),
                "seed",
            )]))
            .perform(&operator)
            .await?;
        }

        let head = main.revision().expect("main has a head");
        assert!(
            head.context.is_none() && head.region,
            "a freshly minted head keeps its context in its tree's region"
        );
        let store = &operator;
        let tree = Index::at(main.subject(), Blake3Hash::from(*head.tree.hash()));
        let published = head.context_from_region(context_in(&tree, &store).await?)?;
        let history = main.history(&operator);
        let walked = context_of(&head.version(), &history).await?.whole()?;
        assert_eq!(
            published, walked,
            "the region's watermark must equal the ancestry walk"
        );

        head.verify().expect("the untouched head verifies");

        // Claiming an inline context beside the region is refused.
        let mut inflated = head.clone();
        let mut context = published.clone();
        context.record(Version::new(Origin::from([9u8; 32]), Edition::new(9)));
        inflated.context = Some(context);
        assert!(
            matches!(
                inflated.verify(),
                Err(HistoryError::InvalidSignature(_) | HistoryError::InvalidReference(_))
            ),
            "an inline context beside the region must fail head verification"
        );

        // Stripping the marker breaks the signature.
        let mut stripped = head.clone();
        stripped.region = false;
        assert!(
            matches!(stripped.verify(), Err(HistoryError::InvalidSignature(_))),
            "a stripped region marker must fail head verification"
        );

        Ok(())
    }

    /// Adopting an upstream that has seen everything we have, when we
    /// have no local novelty, must not read the upstream's tree at all:
    /// the head (with its published watermark) is adopted by root and
    /// blocks hydrate lazily on demand. This is the guard against pull
    /// cost scaling with upstream churn in regions the replica never
    /// touches.
    #[dialog_common::test]
    async fn it_adopts_an_upstream_head_without_reading_its_novelty() -> Result<()> {
        use crate::RepositoryExt as _;
        use crate::helpers::Counting;
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("repo"))
            .open()
            .perform(&env)
            .await?;

        // The upstream accumulates plenty of novelty in a namespace the
        // replica never asks about.
        let main = repo.branch("main").open().perform(&env).await?;
        for i in 0..50 {
            main.commit(stream::iter(vec![assert_one(
                "user/name",
                &format!("user:{i}"),
                "resident",
            )]))
            .perform(&env)
            .await?;
        }

        // First pull: empty base, no local novelty, upstream knows
        // everything we know (we know nothing). Adopt by root.
        let feature = repo.branch("feature").open().perform(&env).await?;
        feature.set_upstream(&main).perform(&env).await?;
        env.reset();
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?
            .expect("head adopted");
        assert_eq!(
            env.block_reads(),
            0,
            "adoption must not read the upstream tree: {:?}",
            env.snapshot()
        );
        assert_eq!(
            feature.revision().map(|r| r.tree),
            main.revision().map(|r| r.tree),
            "the upstream head is adopted verbatim"
        );

        // Steady state: upstream moves, we still have no novelty of our
        // own. Every subsequent pull is another zero-read adoption.
        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:99",
            "new",
        )]))
        .perform(&env)
        .await?;
        env.reset();
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?
            .expect("head adopted");
        assert_eq!(
            env.block_reads(),
            0,
            "a fast-forward pull must not read the upstream tree: {:?}",
            env.snapshot()
        );

        // The adopted data is really there: reads hydrate lazily.
        let rows: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(rows.len(), 51, "adopted facts are readable on demand");

        Ok(())
    }

    /// Pulling from an upstream whose watermark is included in ours is
    /// a no-op detected from the two heads alone: no tree walk, no
    /// block reads, the local head stands, and only the sync base
    /// advances.
    #[dialog_common::test]
    async fn it_skips_a_pull_from_an_upstream_that_has_seen_everything() -> Result<()> {
        use crate::RepositoryExt as _;
        use crate::helpers::Counting;

        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("repo"))
            .open()
            .perform(&env)
            .await?;

        let main = repo.branch("main").open().perform(&env).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Hej",
        )]))
        .perform(&env)
        .await?;

        // `feature` adopts main's head, then commits novelty of its own,
        // so feature has seen everything main has (and more).
        let feature = repo.branch("feature").open().perform(&env).await?;
        feature.set_upstream(&main).perform(&env).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?;
        feature
            .commit(stream::iter(vec![assert_one(
                "post/title",
                "post:2",
                "Nej",
            )]))
            .perform(&env)
            .await?;
        let head = feature.revision().expect("feature has a head");

        // Feature pulls main again: main's watermark is included in
        // feature's, so there is nothing to gain. Zero reads, head
        // stands.
        env.reset();
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?;
        assert_eq!(
            env.block_reads(),
            0,
            "a known-subsumed upstream must be skipped without reads: {:?}",
            env.snapshot()
        );
        assert_eq!(
            feature.revision().as_ref(),
            Some(&head),
            "the local head stands"
        );

        Ok(())
    }

    /// Wholesale adoption must be refused when we have observed
    /// something the upstream has not, even with no local commits: our
    /// extra knowledge can include a deletion of a fact the upstream
    /// still holds live, and adopting its tree would resurrect it. The
    /// watermark-inclusion gate forces the screened merge, where R1
    /// rejects the stale fact.
    #[dialog_common::test]
    async fn it_refuses_adoption_when_local_knowledge_exceeds_the_upstreams() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // `author` asserts the fact; `moderator` adopts it and retracts
        // it. `author` then commits unrelated novelty the moderator has
        // never seen, so author and moderator genuinely diverge.
        let author = repo.branch("author").open().perform(&operator).await?;
        author
            .commit(stream::iter(vec![assert_one(
                "post/title",
                "post:1",
                "Spam",
            )]))
            .perform(&operator)
            .await?;

        let moderator = repo.branch("moderator").open().perform(&operator).await?;
        moderator.set_upstream(&author).perform(&operator).await?;
        moderator
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        moderator
            .commit(stream::iter(vec![Instruction::Retract(Fact {
                the: "post/title".parse()?,
                of: "post:1".parse()?,
                is: Value::String("Spam".to_string()),
            })]))
            .perform(&operator)
            .await?;
        // Extra moderator-side revisions push OUR divergence above the
        // author's, so the cascade provably takes the SCREENED direction
        // this test pins (the replay gate requires ours <= theirs). With
        // masses tied, the tie-break routes to the replay direction and
        // the deletion would hold through a different mechanism (R3 from
        // our replayed record) — green, but pinning nothing.
        for i in 0..2 {
            moderator
                .commit(stream::iter(vec![assert_one(
                    "mod/note",
                    &format!("note:{i}"),
                    "moderation",
                )]))
                .perform(&operator)
                .await?;
        }

        author
            .commit(stream::iter(vec![assert_one(
                "post/title",
                "post:2",
                "Legit",
            )]))
            .perform(&operator)
            .await?;

        // The replica learns of the deletion first (adopting the
        // moderator's head), then pulls the author, who still holds the
        // deleted fact live and has novelty of his own. The gate must
        // refuse adoption (we know the deletion, the author does not)
        // and the screened merge must keep the fact dead while taking
        // the novelty.
        let replica = repo.branch("replica").open().perform(&operator).await?;
        replica.set_upstream(&moderator).perform(&operator).await?;
        replica
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // Routing witness: neither side includes the other (adoption and
        // skip both refuse), and our divergence mass exceeds the
        // author's, so the screened direction fires — their delta onto
        // our tree, R1 rejecting the stale copy.
        let ours = (*head_context(&replica, &operator).await?).clone();
        let theirs = (*head_context(&author, &operator).await?).clone();
        assert!(
            !ours.includes(&theirs) && !theirs.includes(&ours),
            "fixture: both sides carry novelty"
        );
        assert!(
            ours.divergence(&theirs) > theirs.divergence(&ours),
            "fixture must route to the screened direction: ours-beyond {} theirs-beyond {}",
            ours.divergence(&theirs),
            theirs.divergence(&ours)
        );

        replica
            .pull(crate::Download::MinimalRanges)
            .from(&author)
            .perform(&operator)
            .await?;

        let titles: Vec<_> = replica
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let values: Vec<_> = titles.iter().map(|t| t.is.clone()).collect();
        assert!(
            values.contains(&Value::String("Legit".into())),
            "the author's genuine novelty lands: {values:?}"
        );
        assert!(
            !values.contains(&Value::String("Spam".into())),
            "the deleted fact must not be resurrected by adoption: {values:?}"
        );

        Ok(())
    }

    /// A replica with local novelty pulling an upstream that has seen
    /// everything else replays its own (small) delta onto the adopted
    /// upstream tree: reads scale with the replica's novelty, not with
    /// the upstream's churn.
    #[dialog_common::test]
    async fn it_replays_local_novelty_onto_an_upstream_without_reading_its_churn() -> Result<()> {
        use crate::RepositoryExt as _;
        use crate::helpers::Counting;
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("repo"))
            .open()
            .perform(&env)
            .await?;

        let main = repo.branch("main").open().perform(&env).await?;
        main.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:0",
            "seed",
        )]))
        .perform(&env)
        .await?;

        let feature = repo.branch("feature").open().perform(&env).await?;
        feature.set_upstream(&main).perform(&env).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?;

        // The replica commits one fact of its own; the upstream churns
        // through two hundred commits in a namespace the replica never
        // touches.
        feature
            .commit(stream::iter(vec![assert_one(
                "post/title",
                "post:1",
                "ours",
            )]))
            .perform(&env)
            .await?;
        for i in 0..200 {
            main.commit(stream::iter(vec![assert_one(
                "user/name",
                &format!("user:{i}"),
                "resident",
            )]))
            .perform(&env)
            .await?;
        }

        env.reset();
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?
            .expect("merged");
        let reads = env.block_reads();
        assert!(
            reads <= 30,
            "replaying one local commit must not read the upstream's churn \
             (got {reads} block reads): {:?}",
            env.snapshot()
        );

        // Both sides' content is present.
        let titles: Vec<_> = feature
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(titles.len(), 2, "seed and local novelty both present");
        let churn: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(churn.len(), 200, "the upstream churn is all adopted");

        Ok(())
    }

    /// A deletion of a fact that entered the replica after its sync
    /// base nets to nothing in the replica's data diff; only its
    /// covering record can retire the upstream's live copy during the
    /// replay. The record must ride the replayed history and screen the
    /// upstream tree.
    #[dialog_common::test]
    async fn it_carries_a_covering_record_when_replaying_onto_a_stale_holder() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // The shared base: replica `f` syncs upstream `m` before the
        // contested fact exists anywhere.
        let m = repo.branch("m").open().perform(&operator).await?;
        m.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:0",
            "seed",
        )]))
        .perform(&operator)
        .await?;
        let f = repo.branch("f").open().perform(&operator).await?;
        f.set_upstream(&m).perform(&operator).await?;
        f.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // `a` authors the fact; both `m` and `f` adopt it laterally, so
        // it postdates f's sync base with m.
        let a = repo.branch("a").open().perform(&operator).await?;
        a.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Spam",
        )]))
        .perform(&operator)
        .await?;
        m.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        f.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;

        // f retracts it: net zero in f's data diff against its base
        // with m (the fact was never in that base), so only f's retract
        // record carries the deletion into the replay.
        f.commit(stream::iter(vec![Instruction::Retract(Fact {
            the: "post/title".parse()?,
            of: "post:1".parse()?,
            is: Value::String("Spam".to_string()),
        })]))
        .perform(&operator)
        .await?;

        // Extra upstream churn pushes THEIR divergence above ours, so
        // the cascade provably takes the REPLAY direction this test pins
        // (our delta onto their tree; only our covering record can
        // retire their live copy). Without it the masses favored the
        // screened direction, where R1 keeps the fact dead through a
        // different mechanism — green, but pinning nothing.
        for i in 0..2 {
            m.commit(stream::iter(vec![assert_one(
                "mod/note",
                &format!("note:{i}"),
                "churn",
            )]))
            .perform(&operator)
            .await?;
        }

        // Routing witness: neither side includes the other, both sit
        // under the graft threshold, and our divergence mass is the
        // smaller, so the replay direction fires.
        let ours = (*head_context(&f, &operator).await?).clone();
        let theirs = (*head_context(&m, &operator).await?).clone();
        assert!(
            !ours.includes(&theirs) && !theirs.includes(&ours),
            "fixture: both sides carry novelty"
        );
        assert!(
            ours.divergence(&theirs).min(theirs.divergence(&ours)) <= SMALL_DIVERGENCE,
            "fixture stays under the graft threshold"
        );
        assert!(
            ours.divergence(&theirs) <= theirs.divergence(&ours),
            "fixture must route to the replay direction: ours-beyond {} theirs-beyond {}",
            ours.divergence(&theirs),
            theirs.divergence(&ours)
        );

        f.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("merged");

        let values: Vec<_> = f
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|t| t.is)
            .collect();
        assert!(
            values.contains(&Value::String("seed".into())),
            "the base fact survives: {values:?}"
        );
        assert!(
            !values.contains(&Value::String("Spam".into())),
            "the replayed covering record must retire the upstream's live copy: {values:?}"
        );

        Ok(())
    }

    /// When the replica's delta adds a claim the upstream has observed,
    /// the replay's swapped R1 drops it against the upstream's
    /// watermark: if the upstream still holds it the add was a no-op,
    /// and if the upstream's log covered it (as here), applying it
    /// would resurrect the deletion. The replica's own fresh claims are
    /// above the watermark and land as news.
    #[dialog_common::test]
    async fn it_drops_observed_adds_when_replaying_onto_a_covering_upstream() -> Result<()> {
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let m = repo.branch("m").open().perform(&operator).await?;
        m.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:0",
            "seed",
        )]))
        .perform(&operator)
        .await?;
        let f = repo.branch("f").open().perform(&operator).await?;
        f.set_upstream(&m).perform(&operator).await?;
        f.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        // `a` authors the fact. The upstream adopts it AND covers it;
        // the replica adopts it and keeps it live, plus commits novelty
        // of its own.
        let a = repo.branch("a").open().perform(&operator).await?;
        a.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "Spam",
        )]))
        .perform(&operator)
        .await?;
        m.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        m.commit(stream::iter(vec![Instruction::Retract(Fact {
            the: "post/title".parse()?,
            of: "post:1".parse()?,
            is: Value::String("Spam".to_string()),
        })]))
        .perform(&operator)
        .await?;
        f.pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        f.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:2",
            "ours",
        )]))
        .perform(&operator)
        .await?;

        // f's delta adds the authored fact; m has observed it and
        // covered it, so the replay's swapped R1 must drop the add
        // rather than resurrect m's deletion.
        f.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?
            .expect("merged");

        let values: Vec<_> = f
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|t| t.is)
            .collect();
        assert!(
            !values.contains(&Value::String("Spam".into())),
            "the upstream's deletion must not be resurrected: {values:?}"
        );
        assert!(
            values.contains(&Value::String("ours".into())),
            "the replica's own novelty survives the fallback: {values:?}"
        );

        Ok(())
    }

    /// A first-contact pull (no sync base) picks the merge direction by
    /// comparing the two watermarks' divergence masses: a small replica
    /// contacting a churning upstream replays its own few entries onto
    /// the adopted upstream tree instead of walking the upstream's
    /// churn. Reads track the smaller side.
    #[dialog_common::test]
    async fn it_first_contacts_a_churning_upstream_from_the_small_side() -> Result<()> {
        use crate::RepositoryExt as _;
        use crate::helpers::Counting;
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("repo"))
            .open()
            .perform(&env)
            .await?;

        // A churning upstream the replica has never synced with.
        let main = repo.branch("main").open().perform(&env).await?;
        for i in 0..200 {
            main.commit(stream::iter(vec![assert_one(
                "user/name",
                &format!("user:{i}"),
                "resident",
            )]))
            .perform(&env)
            .await?;
        }

        // The replica holds two facts of its own, nothing shared.
        let feature = repo.branch("feature").open().perform(&env).await?;
        for i in 0..2 {
            feature
                .commit(stream::iter(vec![assert_one(
                    "post/title",
                    &format!("post:{i}"),
                    "ours",
                )]))
                .perform(&env)
                .await?;
        }

        env.reset();
        feature
            .pull(crate::Download::MinimalRanges)
            .from(&main)
            .perform(&env)
            .await?
            .expect("merged");
        let reads = env.block_reads();
        assert!(
            reads <= 30,
            "a first-contact pull from the small side must not read the upstream's churn (got {reads}): {:?}",
            env.snapshot()
        );

        // Both sides' content is present in the merged state.
        let ours: Vec<_> = feature
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(ours.len(), 2, "our facts survive");
        let theirs: Vec<_> = feature
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(theirs.len(), 200, "the upstream churn is all adopted");

        Ok(())
    }

    /// Randomized three-replica convergence: three branches make
    /// deterministic pseudo-random writes (assert, replace, retract over
    /// small entity and value pools) interleaved with pseudo-random
    /// pairwise pulls, across every merge path the gates can pick
    /// (adopt, skip, replay, screened). Afterwards, bounded rounds of
    /// all-pairs pulls must land all three replicas on byte-identical
    /// trees. This is the convergence invariant stated in
    /// `notes/version-control.md`: same log, same cache, any exchange
    /// order.
    #[dialog_common::test]
    async fn it_converges_under_randomized_triangle_sync() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let a = repo.branch("a").open().perform(&operator).await?;
        let b = repo.branch("b").open().perform(&operator).await?;
        let c = repo.branch("c").open().perform(&operator).await?;
        let branches = [&a, &b, &c];

        // A small deterministic generator (an LCG): reproducible runs,
        // no wall-clock or OS randomness.
        let mut state: u64 = 0x5DEECE66D;
        let mut next = move |bound: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % bound
        };

        let entity = |i: u64| format!("thing:{i}");
        let value = |i: u64| Value::String(format!("value {i}"));

        for _round in 0..12 {
            // Every branch performs one pseudo-random write.
            for branch in branches {
                let of: dialog_corpus::Entity = entity(next(4)).parse()?;
                let the: dialog_corpus::Relation = "bench/field".parse()?;
                let is = value(next(3));
                let fact = Fact { the, of, is };
                let instruction = match next(3) {
                    0 => Instruction::Assert(fact, dialog_corpus::Cardinality::Many),
                    1 => Instruction::Assert(fact, dialog_corpus::Cardinality::One),
                    _ => Instruction::Retract(fact),
                };
                // A retract of an absent fact is a no-op commit; both
                // outcomes are fine for the property.
                let _ = branch
                    .commit(stream::iter(vec![instruction]))
                    .perform(&operator)
                    .await;
            }
            // One pseudo-random pairwise pull.
            let from = next(3) as usize;
            let into = (from + 1 + next(2) as usize) % 3;
            branches[into]
                .pull(crate::Download::MinimalRanges)
                .from(branches[from])
                .perform(&operator)
                .await?;
        }

        // Bounded all-pairs rounds must reach a fixed point where all
        // three roots agree.
        let mut converged = false;
        for _ in 0..6 {
            for into in 0..3 {
                for from in 0..3 {
                    if into != from {
                        branches[into]
                            .pull(crate::Download::MinimalRanges)
                            .from(branches[from])
                            .perform(&operator)
                            .await?;
                    }
                }
            }
            let roots: Vec<_> = branches
                .iter()
                .map(|branch| branch.revision().map(|r| r.tree))
                .collect();
            if roots[0] == roots[1] && roots[1] == roots[2] {
                converged = true;
                break;
            }
        }
        let roots: Vec<_> = branches
            .iter()
            .map(|branch| branch.revision().map(|r| r.tree))
            .collect();
        assert!(
            converged,
            "three replicas must converge within bounded all-pairs rounds: {roots:?}"
        );

        Ok(())
    }

    /// The graft merge: a replica that adopted a bulky upstream AND
    /// carries its own novelty pulls a small tracked upstream. Neither
    /// replay direction serves this (either walks the bulk); the graft
    /// partitions by divergence spans, adopts the bulk by subtree hash,
    /// and does entry work only where the change sets meet. Reads must
    /// track the small delta plus seams.
    #[dialog_common::test]
    async fn it_grafts_a_tracked_merge_without_walking_adopted_bulk() -> Result<()> {
        use crate::RepositoryExt as _;
        use crate::helpers::Counting;
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let env = Counting::new(operator);
        let repo = profile
            .space(unique_name("repo"))
            .open()
            .perform(&env)
            .await?;

        let seed = repo.branch("seed").open().perform(&env).await?;
        seed.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:0",
            "seed",
        )]))
        .perform(&env)
        .await?;

        // Bob diverges from the seed while small; we sync him (tracked).
        let bob = repo.branch("bob").open().perform(&env).await?;
        bob.set_upstream(&seed).perform(&env).await?;
        bob.pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?;

        let us = repo.branch("us").open().perform(&env).await?;
        us.set_upstream(&seed).perform(&env).await?;
        us.pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?;
        us.pull(crate::Download::MinimalRanges)
            .from(&bob)
            .perform(&env)
            .await?;

        // Alice's bulk lands on us (adopt-or-merge; either way we now
        // carry two hundred commits Bob has never seen), plus one commit
        // of our own so we are not a pure adoption.
        let alice = repo.branch("alice").open().perform(&env).await?;
        alice.set_upstream(&seed).perform(&env).await?;
        alice
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?;
        for i in 0..200 {
            alice
                .commit(stream::iter(vec![assert_one(
                    "user/name",
                    &format!("user:{i}"),
                    "resident",
                )]))
                .perform(&env)
                .await?;
        }
        us.pull(crate::Download::MinimalRanges)
            .from(&alice)
            .perform(&env)
            .await?;
        us.commit(stream::iter(vec![assert_one(
            "post/title",
            "post:1",
            "ours",
        )]))
        .perform(&env)
        .await?;

        // Bob moves by a dozen commits; we pull him. The old replay walked
        // our whole divergence (the adopted bulk); the graft must not.
        // TWELVE commits, not a couple: the graft gate requires BOTH
        // sides' divergence masses above `SMALL_DIVERGENCE` (8), and a
        // smaller fixture silently routes through scenario 5's screened
        // direction — which also stays under the read bound, so the graft
        // body would be exercised by no test at all.
        for i in 0..12 {
            bob.commit(stream::iter(vec![assert_one(
                "city/name",
                &format!("city:{i}"),
                "bobton",
            )]))
            .perform(&env)
            .await?;
        }

        // Pin the routing, not just the cost: the divergence-mass gate
        // must actually select the graft for this fixture.
        let ours = (*head_context(&us, &env).await?).clone();
        let theirs = (*head_context(&bob, &env).await?).clone();
        assert!(
            ours.divergence(&theirs).min(theirs.divergence(&ours)) > SMALL_DIVERGENCE,
            "fixture must route to the graft: ours-beyond {} theirs-beyond {}",
            ours.divergence(&theirs),
            theirs.divergence(&ours)
        );

        env.reset();
        us.pull(crate::Download::MinimalRanges)
            .from(&bob)
            .perform(&env)
            .await?
            .expect("merged");
        let reads = env.block_reads();
        assert!(
            reads <= 120,
            "a graft merge must not walk the adopted bulk (got {reads} reads): {:?}",
            env.snapshot()
        );

        // Everything is present afterwards.
        let count = |the: &str| {
            let the: dialog_corpus::Relation = the.parse().unwrap();
            let us = us.clone();
            let env = &env;
            async move {
                anyhow::Ok(
                    us.claims()
                        .select(Selector::new().the(the))
                        .to_owned()
                        .perform(env)
                        .await?
                        .collect::<Vec<_>>()
                        .await
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()?
                        .len(),
                )
            }
        };
        assert_eq!(count("user/name").await?, 200, "the adopted bulk survives");
        assert_eq!(count("city/name").await?, 12, "bob's novelty lands");
        assert_eq!(count("post/title").await?, 2, "seed and our own fact stand");

        Ok(())
    }

    /// Deletions hold across the GRAFT merge specifically (spec D5,
    /// scenario 4): both sides carry graft-sized divergence, each side
    /// retracted a fact the other still holds live from the shared base,
    /// and the stitched-and-repaired tree keeps both facts dead. Every
    /// other deletion test routes through the small-delta paths, so the
    /// graft's stitch + contested integrate + coverage repair had no
    /// deletion pin at all.
    #[dialog_common::test]
    async fn it_propagates_deletions_across_a_graft_merge() -> Result<()> {
        use crate::RepositoryExt as _;
        use dialog_corpus::Selector;
        use futures_util::StreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = profile
            .space(unique_name("repo"))
            .open()
            .perform(&operator)
            .await?;

        // The shared base carries two victims, one for each side to kill.
        let seed = repo.branch("seed").open().perform(&operator).await?;
        seed.commit(stream::iter(vec![
            assert_one("task/label", "task:bobs-victim", "urgent"),
            assert_one("task/label", "task:ours-victim", "blocked"),
        ]))
        .perform(&operator)
        .await?;

        let bob = repo.branch("bob").open().perform(&operator).await?;
        bob.set_upstream(&seed).perform(&operator).await?;
        bob.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let us = repo.branch("us").open().perform(&operator).await?;
        us.set_upstream(&seed).perform(&operator).await?;
        us.pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        us.pull(crate::Download::MinimalRanges)
            .from(&bob)
            .perform(&operator)
            .await?;

        // Both sides now diverge past the graft threshold: a dozen churn
        // commits each, plus one retraction each of a base fact the
        // other side still holds live.
        for i in 0..12 {
            bob.commit(stream::iter(vec![assert_one(
                "city/name",
                &format!("city:{i}"),
                "bobton",
            )]))
            .perform(&operator)
            .await?;
            us.commit(stream::iter(vec![assert_one(
                "user/name",
                &format!("user:{i}"),
                "resident",
            )]))
            .perform(&operator)
            .await?;
        }
        bob.commit(stream::iter(vec![Instruction::Retract(Fact {
            the: "task/label".parse()?,
            of: "task:bobs-victim".parse()?,
            is: Value::String("urgent".to_string()),
        })]))
        .perform(&operator)
        .await?;
        us.commit(stream::iter(vec![Instruction::Retract(Fact {
            the: "task/label".parse()?,
            of: "task:ours-victim".parse()?,
            is: Value::String("blocked".to_string()),
        })]))
        .perform(&operator)
        .await?;

        // The fixture must route to the graft, not a small-delta path.
        let ours = (*head_context(&us, &operator).await?).clone();
        let theirs = (*head_context(&bob, &operator).await?).clone();
        assert!(
            ours.divergence(&theirs).min(theirs.divergence(&ours)) > SMALL_DIVERGENCE,
            "fixture must route to the graft: ours-beyond {} theirs-beyond {}",
            ours.divergence(&theirs),
            theirs.divergence(&ours)
        );

        us.pull(crate::Download::MinimalRanges)
            .from(&bob)
            .perform(&operator)
            .await?
            .expect("merged");

        let labels: Vec<_> = us
            .claims()
            .select(Selector::new().the("task/label".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert!(
            labels.is_empty(),
            "both retractions hold across the graft: {labels:?}"
        );

        // Both sides' churn crossed the merge intact.
        let count = |the: &str| {
            let the: dialog_corpus::Relation = the.parse().unwrap();
            let us = us.clone();
            let operator = &operator;
            async move {
                anyhow::Ok(
                    us.claims()
                        .select(Selector::new().the(the))
                        .to_owned()
                        .perform(operator)
                        .await?
                        .collect::<Vec<_>>()
                        .await
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()?
                        .len(),
                )
            }
        };
        assert_eq!(count("city/name").await?, 12, "bob's churn lands");
        assert_eq!(count("user/name").await?, 12, "our churn survives");

        // And the merge quiesces: pulling the same upstream again keeps
        // the head (only bookkeeping may advance).
        let settled = us.revision().expect("merged head");
        us.pull(crate::Download::MinimalRanges)
            .from(&bob)
            .perform(&operator)
            .await?;
        assert_eq!(
            us.revision().expect("head stands"),
            settled,
            "a repeated pull of the same upstream mints nothing new"
        );

        Ok(())
    }

    /// A pull landing while another handle advanced the upstream cell for a
    /// *different* target must not clobber that advance — the commit phase
    /// re-reads and folds its own entry in.
    #[dialog_common::test]
    async fn it_folds_tracking_updates_racing_from_another_handle() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        main.commit(stream::iter(vec![assert_one(
            "user/name",
            "user:1",
            "Alice",
        )]))
        .perform(&operator)
        .await?;
        let backup = repo.branch("backup").open().perform(&operator).await?;

        // Two handles to the same branch, each with its own cell caches.
        let puller = repo.branch("feature").open().perform(&operator).await?;
        puller.set_upstream(&main).perform(&operator).await?;
        puller
            .commit(stream::iter(vec![assert_one(
                "user/email",
                "user:1",
                "alice@test.com",
            )]))
            .perform(&operator)
            .await?;
        let pusher = repo.branch("feature").open().perform(&operator).await?;

        // The pull is prepared from one handle; before it commits, the
        // other handle pushes to a different target, advancing the shared
        // upstream cell underneath it.
        let prepared = puller
            .pull(crate::Download::MinimalRanges)
            .prepare(&operator)
            .await?;
        pusher.push().to(&backup).perform(&operator).await?;
        let merged = prepared.commit(&operator).await?;
        assert!(merged.is_some(), "the racing pull still lands");

        // Both tracking advances survive: the pull's sync base for main and
        // the push's for backup.
        let fresh = repo.branch("feature").open().perform(&operator).await?;
        let tracked = fresh.tracked();
        let main_head = repo
            .branch("main")
            .load()
            .perform(&operator)
            .await?
            .revision()
            .expect("main has a revision");
        assert_eq!(
            tracked.get(&crate::Target::Local("main".into())),
            Some(&main_head.tree),
            "the pull's sync-base advance survives the race"
        );
        assert!(
            tracked
                .get(&crate::Target::Local("backup".into()))
                .is_some(),
            "the racing push's sync base survives the pull"
        );

        Ok(())
    }
}
