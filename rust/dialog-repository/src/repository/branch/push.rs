use dialog_capability::{Fork, Provider, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{Buffer, ConditionalSync, Holds};
use dialog_corpus::history::Version;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Datum, Key as CorpusKey, ShipmentRef, State, shipment_ref, shipment_refs};
use dialog_corpus::{DialogCorpusError, Entity};
use dialog_effects::MethodExt as _;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::prelude::ArchiveExt as _;
use dialog_effects::archive::prelude::{CatalogExt as _, GetBlockExt as _};
use dialog_effects::archive::{Get, Put};
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::prelude::{ArchiveBlobExt as _, ReadBlobExt as _, WriteBlobExt as _};
use dialog_effects::blob::{BlobError, BlobReader, Import as BlobImport, Read as BlobRead};
use dialog_effects::memory::{Current, Publish, Resolve};
use dialog_search_tree::nodes;
use dialog_search_tree::{
    Change, MissingBlocks, MissingPolicy, NodeBody, NoveltyOp, PersistentNode, TreeDifference,
    into_owned,
};
use dialog_storage::provider::load::{load_spill, read_all};
use futures_util::future::ready;
use futures_util::{Stream, StreamExt as _, TryStreamExt as _, stream};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::fmt::Display;
use std::iter::once;
use std::ops::RangeInclusive;

use super::context::{full_context, head_observes, rival};
use super::resolve::resolve;
use super::twin::{Verdict, signed_in};
use super::unlooked::settling::{Settling, settle};
use super::upstream::{Damage, Target};
use crate::RemoteFallback;
use crate::ResolveEnv;
use crate::repository::archive::routes;
use crate::repository::archive::{Served, erased, fill_import};
use crate::repository::remote::{Examined, Step};
use crate::stack::durable::{pointer_claim, pointer_claims, unreadable_content};
use crate::{
    Branch, ConnectedReplica, Index, PublishError, PublishRemoteBranchError, PushError,
    RemoteEdition, RemoteSite, RepositoryMemoryExt, Revision, TreeReference, Unheld, Upstream,
    UpstreamBranch,
};
use futures_util::future::join_all;
use tracing::warn;

/// Command struct for pushing local changes to an upstream branch.
///
/// Borrows `&Branch` (non-consuming). Reads the branch's upstream to
/// dispatch to local or remote push logic.
pub struct Push<'a> {
    branch: &'a Branch,
    to: Option<Upstream>,
    confirm_upstream: bool,
    /// Whether to replace a damaged head whose content was never held here.
    replacing: bool,
    /// Whether the push carries the trees its head newly points durable
    /// layers at. Always, outside a test of a peer that does not.
    carrying: bool,
    /// What remotes served the operation this push is part of.
    served: Option<&'a Served>,
    /// The revision to push, where that is not the branch's head.
    ahead: Option<Revision>,
}

/// What became of a push to one upstream that was not refused.
enum Sent {
    /// There was nothing to push: the branch's head, or none.
    Nothing(Option<Revision>),
    /// The upstream is at `revision`, and what this branch keeps of the
    /// upstream does not say so yet.
    Taken {
        upstream: Box<Upstream>,
        revision: Box<Revision>,
    },
}

/// What became of a push, by upstream.
pub(crate) struct Pushed {
    sent: Vec<(Target, Sent)>,
    total: usize,
    unreached: Vec<(Target, PushError)>,
}

impl Pushed {
    /// Whether any upstream took it.
    pub(crate) fn landed(&self) -> bool {
        !self.sent.is_empty()
    }

    /// Record on `branch` how far each upstream that took the push got, and
    /// answer as [`Push::perform`] does.
    pub(crate) async fn record<Env: ResolveEnv>(
        mut self,
        branch: &Branch,
        env: &Env,
    ) -> Result<Option<Revision>, PushError> {
        let mut pushed = None;
        for (target, sent) in self.sent {
            match sent.record(branch, env).await {
                Ok(revision) => pushed = pushed.or(revision),
                Err(error) => self.unreached.push((target, error)),
            }
        }
        match self.unreached.len() {
            0 => Ok(pushed),
            failed if failed == self.total => Err(self.unreached.remove(0).1),
            _ => Err(PushError::Partial {
                pushed: pushed.map(Box::new),
                unreached: self.unreached,
            }),
        }
    }
}

impl<'a> Push<'a> {
    fn new(branch: &'a Branch) -> Self {
        Self {
            branch,
            to: None,
            confirm_upstream: true,
            replacing: false,
            carrying: true,
            served: None,
            ahead: None,
        }
    }

    /// Push `revision`, which the branch goes forward to once it is taken, in
    /// place of its head: see [`send`](Self::send).
    pub(crate) fn ahead(mut self, revision: Revision) -> Self {
        self.ahead = Some(revision);
        self
    }

    /// Push as the end of an operation that noted in `served` the blocks
    /// remotes served it. A remote that served the root of a tree holds the
    /// tree, by the closure property [`perform`](Self::perform) states, so
    /// it is not asked again whether it does.
    pub(crate) fn having_served(mut self, served: Option<&'a Served>) -> Self {
        self.served = served;
        self
    }

    /// Push the head without the trees it points durable layers at, as a
    /// peer of a release that did not carry them, or one that lost them:
    /// how a test leaves a claim upstream whose tree no remote holds.
    #[cfg(any(test, feature = "helpers"))]
    pub fn bare(mut self) -> Self {
        self.carrying = false;
        self
    }

    /// Push without first confirming where upstream stands.
    ///
    /// A push reads the upstream head before its fast-forward check, so
    /// that a push doomed by another writer is refused before the upload
    /// rather than after it. That read costs a round trip, and a caller
    /// that *just* read the same cell — a sync sweep that pulls and then
    /// pushes — is paying for an answer it already has.
    ///
    /// Only the caller can weigh that, which is why this is not decided
    /// here from a freshness rule of our own: how recently *we* observed
    /// upstream says nothing about whether *someone else* has written
    /// since, so the saving is real only when we are the likely sole
    /// writer. Read [`Cell::age`](crate::Age) and decide.
    ///
    /// Skipping is safe, never merely cheap: the head write is a
    /// conditional request carrying the version we hold, so a remote
    /// that moved rejects it regardless. What is given up is *early*
    /// detection. The costs of being wrong:
    ///
    /// - The novelty upload ships before the rejection. Those blocks are
    ///   content-addressed, so the target absorbs them idempotently and
    ///   nothing is corrupted, but the bandwidth is spent.
    /// - The refusal arrives from the head write, as
    ///   [`PushError::NonFastForward`] naming the remote's head, which is
    ///   recorded for the pull that rebases onto it. A remote that does
    ///   not say where it is (S3 reached directly) costs one read of its
    ///   head to learn it; when that head is the one this push published,
    ///   another push of it came first, and this push has landed.
    pub fn assuming_upstream(mut self) -> Self {
        self.confirm_upstream = false;
        self
    }

    /// Replace a damaged head of an upstream this branch never synced with.
    ///
    /// Such a push is refused with [`PushError::DamagedHead`] otherwise. What
    /// the damaged head led to stays at the upstream, but once it is replaced
    /// nothing there leads to it: unless some replica holds it and syncs, it is
    /// lost. So this is for a person to choose, who knows that nobody holds
    /// it, and not for a program to set by itself.
    ///
    /// A head this release cannot read because a later release wrote it is no
    /// damaged one, and is not replaced with this either.
    pub fn replacing_damaged_head(mut self) -> Self {
        self.replacing = true;
        self
    }

    /// Push to the given branch alone, instead of every upstream.
    ///
    /// Accepts either a `&Branch` or a `&ConnectedBranch` — the same inputs as
    /// [`Branch::set_upstream`]. The tree last synced with that branch
    /// drives the fast-forward check and the novelty upload, or the empty
    /// base if it never was (only a target with no revision of its own
    /// accepts such a push). A successful push records how far it got,
    /// but does not make the target an upstream: that is
    /// [`Branch::push_to`]'s to record.
    pub fn to(mut self, source: impl Into<UpstreamBranch>) -> Self {
        self.to = Some(Upstream::from(source.into()));
        self
    }
}

impl Branch {
    /// Create a command to push local changes to every branch this one
    /// pushes to.
    ///
    /// What was written here with the remote away, where this device could not
    /// see what stood there, is settled before it leaves the device, in a commit
    /// of its own on top of the head.
    ///
    /// Chain [`Push::to`] to push to one branch alone instead.
    pub fn push(&self) -> Push<'_> {
        Push::new(self)
    }
}

impl Push<'_> {
    /// Execute the push operation.
    ///
    /// Push is fast-forward only:
    ///
    /// - `Ok(Some(revision))` — pushed; upstream now at `revision`.
    /// - `Ok(None)` — nothing to push (branch has no local revision).
    /// - `Err(PushError::DamagedHead)`: the upstream's head is damaged, and
    ///   this branch never synced with a sound one of it.
    /// - `Err(PushError::NonFastForward)` — upstream has moved since
    ///   the last sync, or our head does not hold the upstream's (a reset
    ///   moved it behind); pull to integrate before pushing again.
    ///
    /// - `Err(PushError::NeedsMigration)`: the branch holds what an earlier
    ///   release wrote and has yet to be migrated, as a commit on it is refused
    ///   for. A head this release pushes holds no rule of an earlier one, which
    ///   is what a pull of it goes by. Nothing is sent, and no upstream asked.
    ///
    /// For remote upstream, bytes land on the remote in reference order
    /// — blob bytes and spilled values, then by-reference frontier
    /// subtrees, then held novelty children-before-parents, then the
    /// revision — so EVERY prefix of a push (an aborted one included)
    /// leaves the remote closure-complete: a block's presence implies
    /// the presence of everything it references. That closure property
    /// is what makes another pusher's existence probes trustworthy, and
    /// it is why a published head never references bytes the remote is
    /// missing.
    ///
    /// The novelty walk reads the local archive only and treats a block
    /// held by reference as the boundary of local knowledge (see
    /// [`MissingBlocks`]): a base adopted by root from the target — the
    /// everyday scenario-3 pull — diffs cleanly without hydration, and
    /// only blocks this replica minted are shipped. A head carrying
    /// subtrees adopted from *other* tracked remotes is adjudicated at
    /// that boundary, one existence probe per subtree root (and per blob
    /// or spilled value held by reference), whichever remotes are
    /// tracked: content the target has moves nothing; content it lacks is
    /// fetched from the remotes that hold it and streamed through to the
    /// target without being persisted here. Content reachable from no
    /// store at all, as a block this replica minted and then lost, fails
    /// the push before the head is published: with [`PushError::Unheld`]
    /// in the head's own tree, and with [`PushError::Uncarried`] in a tree
    /// a pointer claim of the head names, before any block of that tree
    /// above the content lands. A replica that holds what its head
    /// references, and one that adopted the target's head and wrote on
    /// it, find no such boundary, and the push asks the target nothing.
    pub async fn perform<Env>(self, env: &Env) -> Result<Option<Revision>, PushError>
    where
        Env: ResolveEnv
            + Provider<BlobRead>
            + Provider<Fork<RemoteSite, Get>>
            + Provider<Fork<RemoteSite, Put>>
            + Provider<Fork<RemoteSite, Publish>>
            + Provider<Fork<RemoteSite, BlobImport>>
            + Provider<Fork<RemoteSite, BlobRead>>,
    {
        let branch = self.branch;
        self.send(env).await?.record(branch, env).await
    }

    /// Push, and leave to [`Pushed::record`] what the branch notes of it. An
    /// error is one that no upstream was asked for.
    pub(crate) async fn send<Env>(self, env: &Env) -> Result<Pushed, PushError>
    where
        Env: ResolveEnv
            + Provider<BlobRead>
            + Provider<Fork<RemoteSite, Get>>
            + Provider<Fork<RemoteSite, Put>>
            + Provider<Fork<RemoteSite, Publish>>
            + Provider<Fork<RemoteSite, BlobImport>>
            + Provider<Fork<RemoteSite, BlobRead>>,
    {
        let branch = self.branch;
        let sending = Sending {
            confirm_upstream: self.confirm_upstream,
            replacing: self.replacing,
            carrying: self.carrying,
            served: self.served,
            ahead: self.ahead.as_ref(),
        };
        resolve(branch, env).await?;

        // Push to the given target -- the tracked entry for it, or, for
        // one not tracked yet, a fresh entry whose empty sync base only
        // fast-forwards onto an empty target -- or else to every branch
        // this one pushes to, at once: the pushes are independent.
        let upstreams = match self.to {
            None => {
                let upstreams: Vec<Upstream> = branch.pushes().iter().cloned().collect();
                if upstreams.is_empty() {
                    return Err(PushError::BranchHasNoUpstream {
                        branch: branch.name().to_string(),
                    });
                }
                upstreams
            }
            Some(target) => {
                if let Upstream::Local { branch: name, .. } = &target
                    && name == branch.name()
                {
                    return Err(PushError::UpstreamIsItself {
                        branch: branch.name().to_string(),
                    });
                }
                let tracked = branch.upstreams().find(&target).cloned();
                vec![tracked.unwrap_or_else(|| {
                    let tree = branch.tracked().tree(&target.target());
                    target.with_tree(tree)
                })]
            }
        };
        // One upstream that cannot be pushed to does not keep the push
        // from the others: it lands where it can and reports the rest.
        let total = upstreams.len();
        let results = join_all(upstreams.into_iter().map(|upstream| async move {
            let target = upstream.target();
            let sent = Box::pin(send_upstream(branch, upstream, sending, env)).await;
            (target, sent)
        }))
        .await;
        let (mut sent, mut unreached) = (Vec::new(), Vec::new());
        for (target, result) in results {
            match result {
                Ok(taken) => sent.push((target, taken)),
                Err(error) => unreached.push((target, error)),
            }
        }
        Ok(Pushed {
            sent,
            total,
            unreached,
        })
    }
}

/// How one upstream is pushed to: what [`Push`] says.
#[derive(Clone, Copy)]
struct Sending<'a> {
    confirm_upstream: bool,
    replacing: bool,
    carrying: bool,
    served: Option<&'a Served>,
    ahead: Option<&'a Revision>,
}

/// Refuse to push `head` over `theirs` when `theirs` is a rival of it: a
/// revision under our head's own version over another tree, minted by a
/// replica writing with our key on the head we built on (#705). Our head's
/// context claims the rival's version, so [`holds`] would take the push
/// for a fast-forward once a pull moved the sync base to the rival's tree,
/// and the rival's write would be replaced. No pull can settle it either
/// (see [`PullError::WriterRacedItself`](crate::PullError::WriterRacedItself)),
/// so the push says so rather than asking for one. Decided before anything
/// is sent, from the two heads in hand, at no read.
fn refuse_rival(
    branch: &Branch,
    head: &Revision,
    theirs: Option<&Revision>,
) -> Result<(), PushError> {
    match theirs {
        Some(theirs) if rival(head, theirs) => Err(PushError::WriterRacedItself {
            branch: branch.name().to_string(),
            ours: Box::new(head.clone()),
            theirs: Box::new(theirs.clone()),
        }),
        _ => Ok(()),
    }
}

/// Whether our `head` holds the upstream's head `theirs`, so that a push of
/// it moves the upstream forward. The upstream's tree matching the sync
/// base does not settle it: a reset can leave our head behind a base the
/// upstream has not moved from, and a push from there would rewind the
/// upstream to it, dropping what only the base held.
///
/// Our head holds `theirs` when its context observes `theirs`, or when
/// `theirs` is exactly the sync base recorded with `upstream` and our head
/// observes the head that held the base when the sync recorded it (see
/// `Bases::held`). Where its context alone says so, the signed record of
/// `theirs` has to be in our tree. The second is a head kept against a rival merge: it holds
/// the rival's data without its revision, and pushing it over the rival,
/// which nothing has built on, drops only the rival's own record. A head a
/// reset moved does not observe the recorded holder, so it stays refused.
/// The holder is for pushes only: a pull that took it as holding the base
/// would merge as if the rival's own record were already in our head, and
/// never import it.
///
/// Each answer is one entry of our context: our own tree, the memo, our
/// edition when the version is of our origin, or one point read of our
/// tree's region, through the store that serves our head's blocks (which
/// can be a remote's, when the head was adopted by root and its region not
/// read since). When that remote cannot be read, as offline, the push fails
/// with [`PushError::Unreachable`] saying it could not confirm our head
/// holds the upstream's, and writes nothing. Once the remote answers, the
/// same push reads the entry and lands; the read is kept locally, so a
/// later check of the same entry answers offline. When the read is
/// answered and the block is not there (not in this replica's store, not
/// on the remote that serves the head), the answer is
/// [`Unconfirmed::Absent`], so that the push can name content no store
/// holds ([`settle_head`]) before it calls the remote unreachable. A head
/// minted before heads carried a region is
/// answered by its full context. The edition answer assumes our origin's revisions form
/// one chain, which a reset to a head without our last mint followed by a
/// commit breaks (#682): such a head can pass for holding an upstream head
/// of our origin that it does not hold.
async fn holds<Env: ResolveEnv>(
    branch: &Branch,
    head: &Revision,
    theirs: &Revision,
    upstream: &Upstream,
    base: Option<&TreeReference>,
    env: &Env,
) -> Result<bool, Unconfirmed> {
    if head.tree == theirs.tree {
        return Ok(true);
    }
    let fallback = branch.fallback();
    // The remote that serves what our head holds by reference, if any:
    // when a read through it fails, the push could not tell whether our
    // head holds the upstream's, and says so rather than passing on the
    // read's error. A read served once is written back locally.
    let serving = match &fallback {
        RemoteFallback::Remote(remote) => Some(remote.name()),
        RemoteFallback::Unavailable { remote, .. } => Some(remote.clone()),
        RemoteFallback::None => None,
    };
    let store = erased(env);
    let subject = branch.subject();
    let target = match upstream.target() {
        Target::Local(name) => format!("branch {name}"),
        Target::Remote(entity) => format!("upstream {entity}"),
    };
    let unconfirmed = |error: DialogCorpusError| {
        let absent = unreadable_content(&error);
        let error = match &serving {
            Some(remote) => PushError::Unreachable {
                upstream: remote.clone(),
                reason: format!(
                    "could not confirm that branch {}'s head holds the head of {target}: \
                     reading what the head holds by reference from {remote} failed: \
                     {error}",
                    branch.name(),
                ),
            },
            None => error.into(),
        };
        if absent {
            Unconfirmed::Absent(error)
        } else {
            Unconfirmed::Failed(error)
        }
    };
    let observes = async |version: &Version| -> Result<bool, Unconfirmed> {
        let answer = async {
            if let Some(seen) = head_observes(
                head,
                version,
                &branch.contexts(),
                &branch.records(),
                &subject,
                &store,
            )
            .await?
            {
                return Ok(seen);
            }
            let history = branch.history(env);
            let known = full_context(head, &branch.contexts(), &subject, &store, &history).await?;
            Ok::<_, DialogCorpusError>(known.context.observes(version))
        };
        answer.await.map_err(unconfirmed)
    };
    if observes(&theirs.version()).await? {
        // That is our head's word, and it can have taken the claim over from a
        // peer that never held those commits. A push over them would take them
        // from the remote (#1890). It is our own line, what the last sync with
        // the upstream held, or what a pull checked, or its record is in our
        // tree.
        let version = theirs.version();
        if version.origin == head.origin()
            || base.is_some_and(|base| *base == theirs.tree)
            || branch.based().checked().observes(&version)
        {
            return Ok(true);
        }
        let tree = Index::at(subject.clone(), NodeHash::from(*head.tree.hash()));
        return signed_in(&tree, &version, store).await.map_err(unconfirmed);
    }
    let settled = base.filter(|base| **base == theirs.tree).and_then(|base| {
        branch
            .based()
            .held(&upstream.target(), base, &theirs.version())
    });
    match settled {
        Some(held) => observes(&held).await,
        None => Ok(false),
    }
}

/// Why [`holds`] could not say whether our head holds the upstream's.
enum Unconfirmed {
    /// A read of what our head holds was answered, and the content is not
    /// there: a block this replica does not hold and the store that serves
    /// the head does not either. It is content this replica minted and
    /// lost, or content another store holds; [`settle_head`] tells which.
    /// The error is the one the push fails with when no store is found
    /// short of the content.
    Absent(PushError),
    /// The read could not be made, or failed otherwise.
    Failed(PushError),
}

impl From<Unconfirmed> for PushError {
    fn from(unconfirmed: Unconfirmed) -> Self {
        match unconfirmed {
            Unconfirmed::Absent(error) | Unconfirmed::Failed(error) => error,
        }
    }
}

/// Push `branch` to one upstream, fast-forward only. What the branch keeps of
/// the upstream is left as it was: see [`Sent::record`].
async fn send_upstream<Env>(
    branch: &Branch,
    upstream_state: Upstream,
    sending: Sending<'_>,
    env: &Env,
) -> Result<Sent, PushError>
where
    Env: ResolveEnv
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<Fork<RemoteSite, Put>>
        + Provider<Fork<RemoteSite, Publish>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + Provider<Fork<RemoteSite, BlobRead>>,
{
    {
        let Sending {
            confirm_upstream,
            replacing,
            carrying,
            served,
            ahead,
        } = sending;
        // What was written here without a look is settled before it leaves the
        // device. Another branch of the device steps forward to this head, and
        // finds in it what is still to be settled. What is pushed ahead of the
        // branch has none: see `PushMigration::end`.
        let revision = match ahead {
            Some(ahead) => Some(ahead.clone()),
            None if matches!(upstream_state, Upstream::Local { .. }) => branch.revision(),
            None => {
                // It may be one the branch does not track, and hold what is needed.
                let _loan = routes::lend(branch.routes(), branch.of(), &upstream_state.fallback());
                let settling = settle(branch, Settling::Mints, env).await;
                let settled = settling.map_err(|error| PushError::Unsettled(Box::new(error)))?;
                settled.revision
            }
        };
        let Some(revision) = revision else {
            return Ok(Sent::Nothing(None));
        };
        let base = upstream_state.tree().cloned();

        // Nothing new to push: the local head already equals the recorded
        // upstream sync point. Without this guard every sync tick re-publishes
        // the revision pointer to the remote (an ongoing `branch/*/revision`
        // PUT) and re-fetches + diffs the upstream for an empty novelty set,
        // even when no commit has landed since the last push. Short-circuit so
        // an idle branch does no push I/O.
        //
        // Unless a pull found a damaged head there: what this branch was in
        // sync with is gone from the upstream, and no other replica can read
        // it until some push replaces that head.
        let target = upstream_state.target();
        let aside = (branch.based().aside().iter())
            .find(|aside| aside.upstream == target)
            .cloned();
        let idle = Some(&revision.tree) == base.as_ref();
        if idle && aside.is_none() {
            return Ok(Sent::Nothing(Some(revision)));
        }

        // Asked of this replica's own record, before any upstream is. What is
        // pushed ahead of the branch is the migration.
        if ahead.is_none() && branch.rules_await_migration(&revision, env).await? {
            return Err(PushError::NeedsMigration {
                branch: branch.name().to_string(),
            });
        }

        match &upstream_state {
            Upstream::Local {
                branch: upstream_name,
                ..
            } => {
                let target = branch
                    .subject()
                    .branch(upstream_name.clone())
                    .open()
                    .perform(env)
                    .await?;

                let theirs = target.revision();
                refuse_rival(branch, &revision, theirs.as_ref())?;
                let current = theirs.as_ref().map(|r| r.tree.clone());
                // The tree check first: a push it refuses reads nothing.
                let forward = current == base
                    && match &theirs {
                        Some(theirs) => {
                            holds(
                                branch,
                                &revision,
                                theirs,
                                &upstream_state,
                                base.as_ref(),
                                env,
                            )
                            .await?
                        }
                        None => true,
                    };
                if current != base || !forward {
                    return Err(PushError::NonFastForward {
                        branch: branch.name().to_string(),
                        expected: base,
                        actual: current,
                    });
                }

                target
                    .reset(revision.clone())
                    .perform_unchecked(env)
                    .await?;
            }
            Upstream::Unreachable { target, reason, .. } => {
                return Err(PushError::Unreachable {
                    upstream: target.to_string(),
                    reason: reason.clone(),
                });
            }
            Upstream::Remote {
                remote,
                branch: upstream_branch_name,
                ..
            } => {
                let upstream = remote
                    .branch(upstream_branch_name.clone())
                    .open()
                    .perform(env)
                    .await?;

                // Refresh the cache from the remote so our divergence
                // check sees the latest upstream tree, not whatever was
                // in our last snapshot. The caller may already hold a
                // fresh answer and say so; see [`Push::assuming_upstream`]
                // for what that gives up.
                //
                // The trust boundary, same as pull's: this head was minted
                // elsewhere, and every gate below (the fast-forward check,
                // the novelty diff, the upload) acts on it. A forged or
                // tampered head goes no further than here.
                //
                // A damaged one no release can use, so none can build on it,
                // and it would keep every push out for good: this push
                // replaces it, once two reads of the remote found the same
                // bytes. What is recorded of the remote is no read of it.
                let examined = match upstream.recorded() {
                    known if !confirm_upstream && !matches!(known, Examined::Damaged { .. }) => {
                        known
                    }
                    _ => upstream.fetch().examine_twice(env).await?,
                };
                // A damaged head of an upstream this branch never synced with is
                // not replaced: what it led to is not here, and may be nowhere
                // else, so only a person who knows that replaces it.
                let replaceable = |reason: &dyn Display| {
                    if base.is_some() || replacing {
                        return Ok(());
                    }
                    Err(PushError::DamagedHead {
                        branch: branch.name().to_string(),
                        upstream: upstream_state.target(),
                        reason: reason.to_string(),
                    })
                };
                let (theirs, damaged) = match examined {
                    Examined::Empty => (None, None),
                    // A pull found that what this very head says it has seen
                    // cannot be told, so none can build on it either. Its
                    // bytes are those its writer signed, and the pull read
                    // its tree by hash: there is nothing to read again. A
                    // head set aside for its own bytes is another matter:
                    // here they are sound.
                    Examined::Sound { version, .. }
                        if aside.as_ref().is_some_and(|aside| {
                            aside.damage == Damage::Context
                                && Some(&aside.version) == version.as_ref()
                        }) =>
                    {
                        if let Some(aside) = &aside {
                            replaceable(&aside.reason)?;
                        }
                        warn!(
                            upstream = ?upstream_state.target(),
                            ?version,
                            "a push replaces a head with a malformed context"
                        );
                        (None, version)
                    }
                    Examined::Sound { revision, .. } => (Some(revision), None),
                    Examined::Refused(error) => return Err(DialogCorpusError::from(error).into()),
                    Examined::Damaged { version, error, .. } => {
                        replaceable(&error)?;
                        warn!(
                            upstream = ?upstream_state.target(),
                            ?version,
                            %error,
                            "a push replaces a damaged head"
                        );
                        (None, Some(version))
                    }
                };
                // A sound head is there after all, or none, and this branch
                // has nothing to send.
                if idle && damaged.is_none() {
                    return Ok(Sent::Nothing(Some(revision)));
                }
                refuse_rival(branch, &revision, theirs.as_ref())?;

                let current = theirs.as_ref().map(|head| head.tree.clone());
                // The remote holds this very head already: a push of it
                // landed though its answer was lost on the way back, or
                // another replica pushed the same tree. Nothing is left to
                // send, and the sync point is recorded below, so the next
                // push fast-forwards from here rather than being refused
                // for a base the remote has moved past to our own head.
                let landed = current.as_ref() == Some(&revision.tree);
                // The tree check first: a push it refuses reads nothing.
                let forward = current == base
                    && match &theirs {
                        Some(theirs) if !landed => {
                            match holds(
                                branch,
                                &revision,
                                theirs,
                                &upstream_state,
                                base.as_ref(),
                                env,
                            )
                            .await
                            {
                                Ok(holds) => holds,
                                // The check met a block of our head that
                                // neither this replica nor the store that
                                // serves the head holds. Content this
                                // replica minted and lost is refused as
                                // the upload would refuse it, naming it,
                                // whichever step meets it first; only
                                // when some store holds every block the
                                // upload would need is the read's failure
                                // the push's answer.
                                Err(Unconfirmed::Absent(error)) => {
                                    Box::pin(settle_head(
                                        branch,
                                        remote,
                                        base.as_ref(),
                                        &revision.tree,
                                        env,
                                    ))
                                    .await?;
                                    return Err(error);
                                }
                                Err(Unconfirmed::Failed(error)) => return Err(error),
                            }
                        }
                        _ => true,
                    };
                if !landed && damaged.is_none() && (current != base || !forward) {
                    return Err(PushError::NonFastForward {
                        branch: branch.name().to_string(),
                        expected: base,
                        actual: current,
                    });
                }

                // Made again by a push that did not ask where the upstream
                // stands, when it learns that a damaged head is there.
                let retry = || {
                    let confirming = Sending {
                        confirm_upstream: true,
                        ..sending
                    };
                    Box::pin(send_upstream(
                        branch,
                        upstream_state.clone(),
                        confirming,
                        env,
                    ))
                };

                if !landed {
                    let known = Known {
                        any: theirs.is_some() || damaged.is_some(),
                        served,
                    };
                    // The head's tree lands with every tree it newly
                    // points a durable layer at, before the head: the
                    // head names them, so a replica that pulls it finds
                    // each upstream.
                    Box::pin(upload_tree(
                        branch,
                        remote,
                        base.as_ref(),
                        &revision.tree,
                        known,
                        carrying,
                        env,
                    ))
                    .await?;

                    match upstream
                        .publish(revision.clone())
                        .over(damaged)
                        .perform(env)
                        .await
                    {
                        Ok(_) => {}
                        // The remote refused the condition without saying
                        // what it holds: S3 answers a failed conditional
                        // write with 412 and nothing else, so a remote
                        // reached directly on S3 refuses this way, and so
                        // does an access service of a release that answers
                        // a conflict with no body. A current access
                        // service, and the volatile, filesystem and
                        // IndexedDB stores, say what they hold, and take
                        // the arm below. The head is read once. If it is exactly
                        // the revision this push published, signature and
                        // all, the push landed: another publish of this
                        // replica's own head (a second sync racing this
                        // one) won the condition with the same head.
                        // Anything else is a head that moved, as below.
                        //
                        // Taking an exact match as landed hides no lost
                        // write. Every publish is conditioned on the head
                        // it read, and is made only of a head that builds
                        // on it, so the remote reached this head through
                        // heads it builds on: whatever stood between this
                        // push's base and the head is in the head. Two
                        // cases fall outside that, and neither is hidden
                        // by this: a writer that resets the remote without
                        // a fast-forward (whatever it overwrote was lost
                        // to it, and this push failing would not bring it
                        // back), and a forged head (only the revision this
                        // push signed is equal to it).
                        Err(PublishRemoteBranchError::Publish(PublishError::VersionMismatch {
                            current: Current::Unknown,
                            ..
                        })) => {
                            let held = match upstream.fetch().examine(env).await? {
                                Examined::Empty => None,
                                Examined::Sound { revision, .. } => Some(revision),
                                Examined::Refused(error) => {
                                    return Err(DialogCorpusError::from(error).into());
                                }
                                Examined::Damaged { .. } if !confirm_upstream => {
                                    return retry().await;
                                }
                                Examined::Damaged { .. } => None,
                            };
                            if held.as_ref() != Some(&revision) {
                                return Err(PushError::NonFastForward {
                                    branch: branch.name().to_string(),
                                    expected: base,
                                    actual: held.map(|head| head.tree),
                                });
                            }
                        }
                        // The remote moved since it was read, and said
                        // where it is: that head is recorded, verified as
                        // a fetched one is, so the pull that rebases onto
                        // it asks the remote for nothing more.
                        Err(PublishRemoteBranchError::Publish(PublishError::VersionMismatch {
                            current: current @ (Current::Holds(_) | Current::Empty),
                            ..
                        })) => {
                            let actual = match current {
                                Current::Holds(edition) => {
                                    let head = match Revision::read(&edition.content) {
                                        Ok(head) => head,
                                        Err(error) if error.is_other_release() => {
                                            return Err(DialogCorpusError::from(error).into());
                                        }
                                        // The head this push assumed gave way
                                        // to a damaged one.
                                        Err(_) if !confirm_upstream => return retry().await,
                                        Err(_) => {
                                            return Err(PushError::NonFastForward {
                                                branch: branch.name().to_string(),
                                                expected: base,
                                                actual: None,
                                            });
                                        }
                                    };
                                    let tree = head.tree.clone();
                                    upstream
                                        .observe(RemoteEdition {
                                            content: head,
                                            version: edition.version,
                                        })
                                        .perform(env)
                                        .await?;
                                    Some(tree)
                                }
                                Current::Empty | Current::Unknown => None,
                            };
                            return Err(PushError::NonFastForward {
                                branch: branch.name().to_string(),
                                expected: base,
                                actual,
                            });
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        }

        Ok(Sent::Taken {
            upstream: Box::new(upstream_state),
            revision: Box::new(revision),
        })
    }
}

impl Sent {
    /// Record on `branch` that the upstream is at the revision it took, and
    /// answer that revision.
    async fn record<Env: ResolveEnv>(
        self,
        branch: &Branch,
        env: &Env,
    ) -> Result<Option<Revision>, PushError> {
        let (upstream_state, revision) = match self {
            Sent::Nothing(revision) => return Ok(revision),
            Sent::Taken { upstream, revision } => (*upstream, *revision),
        };
        let base = upstream_state.tree().cloned();
        // Advance this upstream's recorded sync point to the just-pushed
        // tree. A target pushed explicitly for the first time gets tracked
        // here (appended, not made the default).
        //
        // Same tracking-cell protocol as the pull commit: this write races
        // other syncs of the cell (a pull, a push to another upstream, a
        // set_upstream through another handle), and a plain publish from a
        // stale snapshot would either fail the whole push AFTER the target
        // already advanced — leaving the base behind so every retried push
        // reads as non-fast-forward until a pull — or silently drop a
        // concurrent writer's entry. On a version mismatch, re-read: if our
        // entry is untouched, fold our advance into the current state and
        // publish once more; if our own entry moved, a concurrent sync of
        // this same upstream already recorded a consistent pair, so yield
        // rather than regress it.
        let target = upstream_state.target();
        let marker = branch.tracking().checkpoint();
        let mut tracking = branch.tracked();
        let advanced = upstream_state.clone().with_tree(revision.tree.clone());
        tracking.record(&advanced);
        // The record is written until it lands. A mismatch means another
        // write to the cell came first: each is some sync recording its
        // own upstream, so there are only ever as many as syncs in flight,
        // and folding ours into the current state again eventually lands.
        // Giving up would leave this upstream's base behind its head, and
        // every later push there would be refused as not a fast-forward.
        // Only a concurrent sync of this same upstream ends the loop early:
        // it already recorded a consistent pair, which ours must not undo.
        let mut publish = marker.publish(tracking, env).await;
        while let Err(PublishError::VersionMismatch { .. }) = publish {
            branch.tracking().resolve().perform(env).await?;
            let marker = branch.tracking().checkpoint();
            let mut tracking = branch.tracked();
            let ours_untouched = tracking
                .get(&target)
                .is_none_or(|tree| Some(tree) == base.as_ref());
            if !ours_untouched {
                return Ok(Some(revision));
            }
            tracking.record(&advanced);
            publish = marker.publish(tracking, env).await;
        }
        publish?;

        // The revision whose tree the new base is, the head pushed, which
        // holds it.
        branch
            .record_base::<_, PushError>(
                target,
                revision.tree.clone(),
                (revision.version(), Verdict::default()),
                revision.version(),
                None,
                env,
            )
            .await?;

        Ok(Some(revision))
    }
}

/// [`shipment_refs`] of `difference`, with every entry of the one walk
/// that falls in `noting` kept in `noted`, each with whether the walk
/// removes it: how a push finds the pointer claims its head adds without
/// a read of its own.
fn shipments_noting<'a, Env>(
    difference: &'a TreeDifference<'a, CorpusKey, State<Datum>, Env>,
    noting: &'a RangeInclusive<CorpusKey>,
    noted: &'a Mutex<Vec<(CorpusKey, State<Datum>, bool)>>,
) -> impl Stream<Item = Result<ShipmentRef, dialog_corpus::DialogCorpusError>> + 'a
where
    Env: Provider<nodes::Read<CorpusNode>> + Provider<nodes::Preload<CorpusNode>> + ConditionalSync,
{
    let mut seen = HashSet::new();
    let mut blobs = HashSet::new();
    difference.changes().filter_map(move |change| {
        let shipment = (|| {
            let (entry, removed) = match change? {
                Change::Add(entry) => (entry, false),
                Change::Remove(entry) => (entry, true),
            };
            if noting.contains(&entry.key) {
                noted
                    .lock()
                    .push((entry.key.clone(), entry.value.clone(), removed));
            }
            let Some(reference) = shipment_ref(&entry.key, &entry.value, removed)? else {
                return Ok(None);
            };
            // A block shared by many facts surfaces once, and so does a
            // blob that both a blob-index entry and an asset's fact name.
            let first = match &reference {
                ShipmentRef::SpilledValue(spilled) => seen.insert(*spilled),
                ShipmentRef::BlobAdded { hash, .. } => blobs.insert(*hash),
                ShipmentRef::BlobRemoved(_) => true,
            };
            Ok(first.then_some(reference))
        })();
        ready(shipment.transpose())
    })
}

/// Upload to `remote` the blocks of `tree` that `base`, a tree the
/// remote holds whole, does not: blob bytes and spilled values first,
/// then the subtrees this replica holds by reference, then its own
/// novelty, children before parents, so every prefix of the upload
/// leaves the remote closure-complete. `known` is what is known
/// of what the remote holds, which it is not asked again.
///
/// `pointing` says the tree is a branch's own, whose pointer claims name
/// the trees of durable layers. Each tree a claim `tree` adds over `base`
/// names is uploaded too, before any node of `tree`, against a tree a
/// claim it replaces named that the remote holds, or whole when the
/// remote holds none of those: a head is never published upstream
/// without the blocks the trees it points at need, whether the push is
/// a stack's or a plain one of its primary. The claims are found in the walk of the difference the
/// upload makes anyway, so a push that adds none reads nothing and asks
/// the remote nothing for them. A remote that served the root of a
/// replaced claim's tree, as `known` says, holds the tree and is not
/// asked. A claim `base` holds already names a
/// tree the push that published `base` carried, or that a peer
/// published without its tree, and is left as it is.
///
/// A carried tree with content no store this push can ask holds fails
/// the upload with [`PushError::Uncarried`], before any node above that
/// content lands: the remote is left holding no block of the tree
/// without every block under it, and the head is not published.
async fn upload_tree<Env>(
    branch: &Branch,
    remote: &ConnectedReplica,
    base: Option<&TreeReference>,
    tree: &TreeReference,
    known: Known<'_>,
    pointing: bool,
    env: &Env,
) -> Result<(), PushError>
where
    Env: ResolveEnv
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<Fork<RemoteSite, Put>>
        + Provider<Fork<RemoteSite, Publish>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + Provider<Fork<RemoteSite, BlobRead>>,
{
    // Upload tree nodes present in our current tree but not
    // in the base, so the remote can hydrate the new tree
    // before we publish the revision pointing at it. A first
    // push has no base: everything is novel.
    //
    // The walk reads the local archive only, and a replica
    // legitimately holds whole subtrees by reference (a
    // fast-forward pull adopts the upstream head by root, zero
    // reads), so absence is information, not a fault
    // ([`MissingBlocks::Boundary`], both sides):
    //
    // - The BASE is the recorded sync point with this very
    //   upstream — a tree the target itself served or accepted —
    //   so an absent base-side block is definitionally present
    //   on the target. Losing its subtraction only over-uploads
    //   held nodes, which idempotent content-addressed puts
    //   absorb. Sound at any remote count.
    // - A block absent under OUR head is either held by
    //   reference or one this replica minted and lost. The one
    //   local sign that tells them apart is the base naming it
    //   (see the frontier below); for the rest, whether the
    //   TARGET has it is asked, one existence probe per
    //   unresolved subtree root, at any remote count; a
    //   fetch-forward transfer (streamed through, never
    //   persisted locally) follows only for content the target
    //   lacks and another remote holds.
    let missing = MissingPolicy {
        source: MissingBlocks::Boundary,
        target: MissingBlocks::Boundary,
    };

    // Both sides are boundaries, so the difference reads
    // the local archive's own word on every node (`Get`)
    // and never hydrates: absence is what it asks about.
    let subject = branch.subject();
    let base_tree = match base {
        Some(base) => Index::at(subject.clone(), NodeHash::from(*base.hash())),
        None => Index::empty_in(subject.clone()),
    };
    let current_tree = Index::at(subject.clone(), NodeHash::from(*tree.hash()));
    let tree_store = erased(env);
    let difference =
        TreeDifference::compute_with(&base_tree, &current_tree, &tree_store, &tree_store, missing)
            .await?;

    let remote_archive = remote.archive();
    let remote_index = remote_archive.index();

    // Everything below lands on the remote in REFERENCE ORDER —
    // a block's referents (blob bytes, spilled value blocks,
    // child nodes, forwarded subtrees) are durable before any
    // block that names them: blobs and spills first, then the
    // by-reference frontier subtrees, then the held novelty
    // children-before-parents, then the revision. The ordering
    // is a protocol invariant, not a nicety: the existence
    // probes prune a whole subtree on one positive answer, which
    // is sound only if a block's presence on a protocol-written
    // store implies the presence of everything it references —
    // and that holds only if every prefix of every push
    // (aborted ones included) leaves the store closure-complete.
    //
    // Where by-reference content can come from first, since its
    // shipment depends on it: every remote reachable from the
    // tracked upstream set but the target. One probe per item
    // asks whether the target holds it, and only content the
    // target lacks is transferred, fetched from the remotes that
    // have it and streamed through without being persisted.
    //
    // Attributing everything held by reference to the target
    // when it is the only such remote, at no request, would
    // publish a hole above a block this replica minted and lost
    // (see `lost_blocks` in the integration tests): absence from
    // the local store cannot say which of the two a block is.
    //
    // Reachable means TRANSITIVE: a local upstream shares this
    // archive, but its head can hold content by reference from
    // remotes only IT tracks — attribution that stopped at the
    // local entry would credit that content to this branch's own
    // remote and silently skip forwarding it.
    let tracked = tracked_remotes(branch, env).await?;
    let sole_remote = tracked.iter().all(|other| other.same(remote));
    let sources = if sole_remote {
        Vec::new()
    } else {
        source_remotes(&tracked, remote)
    };

    // The by-reference frontier the target is asked about: the
    // subtree roots the walk could not enter, less those the base
    // names. The base is a tree the target holds whole, so a root it
    // names (a child that a buffered write left unread under a node
    // the base shares) is on the target without asking. A block this
    // replica minted is not in the base, so a lost one is never
    // excused this way.
    let frontier: Vec<_> = difference
        .unresolved_target()
        .iter()
        .filter(|link| !difference.source_names(&link.node))
        .cloned()
        .collect();

    // With no other remote to forward from, the frontier is settled
    // by probes alone, all at once and before anything is written: a
    // root the target lacks is held nowhere, and the push is refused
    // having uploaded nothing of this tree. A carried layer tree is
    // uploaded by this same function, so its frontier is settled here
    // too, and the refusal reaches the caller as `Uncarried`.
    if sole_remote {
        settle_frontier(&frontier, branch, remote, env).await?;
    }

    // Ship the blocks the tree nodes reference but the node
    // upload does not carry: blob bytes and spilled value
    // blocks, surfaced by ONE entry-level drain of the SAME
    // differential the node upload walks (`shipment_refs`), so
    // the changed paths are read once per push instead of once
    // per concern. These land FIRST: a node must never be
    // durable on the remote before the bytes its entries name,
    // or an aborted push leaves probe-trustable residue that a
    // later pusher prunes against — publishing a head whose
    // blobs the remote does not hold.
    // Shipments are independent of one another, so they cross
    // together: SHIPMENT_CONCURRENCY at a time, the whole set
    // awaited before anything that references them lands. On
    // the sign-in path this loop awaited each shipment in turn
    // and measured as the single largest cost of the push (one
    // round trip per spilled value, one after another).
    let noting = pointer_claims();
    let noted = Mutex::new(Vec::new());
    if pointing {
        let shipments = shipments_noting(&difference, &noting, &noted)
            .map(|shipment| ship(shipment, branch, remote, &sources, env))
            .buffer_unordered(SHIPMENT_CONCURRENCY)
            .try_collect::<()>();
        // Boxed like the node upload below: the stream carries the
        // differential and produces a large future.
        Box::pin(shipments).await?;
    } else {
        let shipments = shipment_refs(&difference)
            .map(|shipment| ship(shipment, branch, remote, &sources, env))
            .buffer_unordered(SHIPMENT_CONCURRENCY)
            .try_collect::<()>();
        Box::pin(shipments).await?;
    }

    // The trees the pointer claims this tree adds name land before any
    // of its nodes, each against the tree a claim of the same layer that
    // the base held named and the remote holds whole.
    let noted = noted.into_inner();
    if !noted.is_empty() {
        let archive = branch.archive();
        let mut added: Vec<(Entity, TreeReference)> = Vec::new();
        let mut held: Vec<(Entity, TreeReference)> = Vec::new();
        for (key, value, removed) in &noted {
            let Some(claim) = pointer_claim(&archive, key, value, tree_store).await? else {
                continue;
            };
            let side = if *removed { &mut held } else { &mut added };
            if !side.contains(&claim) {
                side.push(claim);
            }
        }
        // Whether the remote holds each tree a replaced claim names, as
        // asked: one probe of its root, asked once a push.
        let mut upstream: Vec<(TreeReference, bool)> = Vec::new();
        for (layer, pointed) in &added {
            // A claim on both sides of the walk moved in the tree and
            // names what the base held.
            if held.contains(&(layer.clone(), pointed.clone())) {
                continue;
            }
            // The base of the delta is a tree the remote holds whole:
            // the blocks the carried tree shares with it are not sent.
            // That the base held a claim naming a tree does not say the
            // remote holds it: a replica of an earlier release published
            // a claim with a plain push and no tree, and one relayed a
            // claim to a second remote without the tree no store held.
            // A remote holds a block only with every block under it, so
            // one probe of the root settles it, and so does the root
            // having come from the remote since the sync this push ends
            // began.
            let mut against = None;
            for (_, candidate) in held.iter().filter(|(of, _)| of == layer) {
                let asked = upstream
                    .iter()
                    .find(|(tree, _)| tree == candidate)
                    .map(|(_, holds)| *holds);
                let holds = match asked {
                    Some(holds) => holds,
                    None => {
                        let root = NodeHash::from(*candidate.hash());
                        let holds = known.any
                            && (known.served(remote, &root)
                                || remote_has_block(&root, remote, env).await?);
                        upstream.push((candidate.clone(), holds));
                        holds
                    }
                };
                if holds {
                    against = Some(candidate);
                    break;
                }
            }
            let carried = Box::pin(upload_tree(
                branch, remote, against, pointed, known, false, env,
            ))
            .await;
            match carried {
                Ok(()) => {}
                // A claim of a tree with content no store this push can
                // ask holds: it cannot carry what it cannot reach, and a
                // head naming the tree must not be published where the
                // tree is not whole. The upload failed before any node
                // above the content landed, so the remote holds no block
                // of the tree without every block under it, and nothing
                // later takes the tree for one the remote holds.
                Err(error) if held_nowhere(&error) => {
                    return Err(PushError::Uncarried {
                        layer: layer.clone(),
                        tree: pointed.clone(),
                        reason: error.to_string(),
                    });
                }
                Err(error) => return Err(error),
            }
        }
    }

    // Adjudicate the by-reference frontier: subtree roots the
    // novelty walk could not enter. These land BEFORE the held
    // novelty — held nodes reference frontier roots as children,
    // and a parent durable before its subtree would be
    // probe-trustable residue on an aborted push.
    if !sole_remote {
        // A virgin target (no fetched revision) holds nothing:
        // every probe would miss, so skip them all and forward
        // outright. One shared visited set across roots — a
        // block reachable from two frontier links crosses once.
        let mut visited: HashSet<NodeHash> = HashSet::new();
        for link in &frontier {
            forward_subtree(
                link.node.clone(),
                branch,
                remote,
                &sources,
                known.any,
                &mut visited,
                env,
            )
            .await?;
        }
    }

    // Upload the held novelty children-before-parents: waves of
    // nodes whose in-set children are already durable, concurrent
    // within a wave, a barrier between waves. Children NOT in the
    // novelty set are either shared with the base (already on the
    // target) or by-reference frontier roots (settled above), so
    // by the time any node lands here its full closure is durable.
    let mut pending: Vec<_> = {
        let novelty = difference.novel_nodes();
        futures_util::pin_mut!(novelty);
        let mut nodes = Vec::new();
        while let Some(node) = novelty.next().await {
            nodes.push(node?);
        }
        nodes
    };
    let mut durable: HashSet<NodeHash> = HashSet::new();
    let in_set: HashSet<NodeHash> = pending.iter().map(|node| node.hash().clone()).collect();
    while !pending.is_empty() {
        let (wave, rest): (Vec<_>, Vec<_>) = pending.into_iter().partition(|node| {
            node_children(node).is_ok_and(|children| {
                children
                    .iter()
                    .all(|child| !in_set.contains(child) || durable.contains(child))
            })
        });
        if wave.is_empty() {
            // A cycle cannot exist in a hash tree, so an empty
            // wave means a node failed to decode (or the
            // invariant broke some other way). Either way,
            // continuing would publish a head the target cannot
            // serve — fail the push instead.
            for node in &rest {
                node_children(node)?;
            }
            return Err(dialog_search_tree::DialogSearchTreeError::Node(
                "novelty upload made no progress: children-before-parents \
                     ordering found no uploadable node"
                    .into(),
            )
            .into());
        }
        for node in &wave {
            durable.insert(node.hash().clone());
        }
        let upload = remote_index
            .upload(stream::iter(wave.into_iter().map(Ok)))
            .perform(env);
        // Boxed because the upload future carries the full
        // stream type and produces large futures.
        Box::pin(upload).await?;
        pending = rest;
    }
    Ok(())
}

/// Make sure the target holds every subtree root of `frontier`, the
/// links a push's novelty walk found absent from the local store, when
/// the target is the only remote the branch synced with: one probe per
/// root, `SHIPMENT_CONCURRENCY` at a time, and nothing written. A
/// present root implies its whole subtree (the closure invariant, see
/// [`Push::perform`]). An absent one is held by no store this push can
/// reach, since a link absent locally has no local copy to upload, and
/// the push is refused with [`PushError::Unheld`].
async fn settle_frontier<Env>(
    frontier: &[dialog_search_tree::Link],
    branch: &Branch,
    target: &ConnectedReplica,
    env: &Env,
) -> Result<(), PushError>
where
    Env: Provider<Fork<RemoteSite, Get>> + ConditionalSync + 'static,
{
    let roots: Vec<NodeHash> = frontier.iter().map(|link| link.node.clone()).collect();
    stream::iter(roots)
        .map(|root| async move {
            if remote_has_block(&root, target, env).await? {
                Ok(())
            } else {
                Err(PushError::Unheld {
                    branch: branch.name().to_string(),
                    missing: Unheld::Node(root),
                })
            }
        })
        .buffer_unordered(SHIPMENT_CONCURRENCY)
        .try_collect::<()>()
        .await
}

/// Make sure some store this push can reach holds every subtree root
/// that an upload of `tree` over `base` would need and this replica does
/// not hold: the frontier [`upload_tree`] settles, probed on `target` and
/// then on every other tracked remote, writing nothing. A root no store
/// holds refuses the push with [`PushError::Unheld`] naming it. For a
/// step before the upload that met a block of the head missing
/// ([`holds`]), so that content this replica minted and lost is refused
/// as the upload refuses it, whichever step meets it first.
async fn settle_head<Env>(
    branch: &Branch,
    target: &ConnectedReplica,
    base: Option<&TreeReference>,
    tree: &TreeReference,
    env: &Env,
) -> Result<(), PushError>
where
    Env: ResolveEnv + Provider<Fork<RemoteSite, Get>>,
{
    let missing = MissingPolicy {
        source: MissingBlocks::Boundary,
        target: MissingBlocks::Boundary,
    };
    let subject = branch.subject();
    let base_tree = match base {
        Some(base) => Index::at(subject.clone(), NodeHash::from(*base.hash())),
        None => Index::empty_in(subject.clone()),
    };
    let current_tree = Index::at(subject.clone(), NodeHash::from(*tree.hash()));
    let tree_store = erased(env);
    let difference =
        TreeDifference::compute_with(&base_tree, &current_tree, &tree_store, &tree_store, missing)
            .await?;
    let frontier: Vec<NodeHash> = difference
        .unresolved_target()
        .iter()
        .filter(|link| !difference.source_names(&link.node))
        .map(|link| link.node.clone())
        .collect();
    if frontier.is_empty() {
        return Ok(());
    }
    let tracked = tracked_remotes(branch, env).await?;
    let sources = source_remotes(&tracked, target);
    'roots: for root in frontier {
        for store in once(target).chain(sources.iter()) {
            if remote_has_block(&root, store, env).await? {
                continue 'roots;
            }
        }
        return Err(PushError::Unheld {
            branch: branch.name().to_string(),
            missing: Unheld::Node(root),
        });
    }
    Ok(())
}

/// The direct children of a tree node, by hash. A segment has none.
fn node_children(
    node: &PersistentNode<CorpusKey, State<Datum>>,
) -> Result<Vec<NodeHash>, PushError> {
    match node.body() {
        NodeBody::Index(index) => {
            let links = index.links()?;
            Ok(links.into_iter().map(|link| link.node).collect())
        }
        NodeBody::Segment(_) => Ok(Vec::new()),
    }
}

/// Every remote reachable from the branch's upstreams, resolved
/// transitively through its local upstreams.
///
/// A local upstream lives in the same archive, so its blocks are "held"
/// exactly as this branch's are -- but its head can carry content by
/// reference whose provenance is a remote only IT tracks. Provenance is
/// what push attribution reasons over, so the walk follows every local
/// upstream into that branch's own upstreams (cycle-safe via a visited
/// set) and returns the union. Attribution is sound only against this
/// transitive set; the branch's own entries alone under-count where
/// by-reference content can have come from.
async fn tracked_remotes<Env>(
    branch: &Branch,
    env: &Env,
) -> Result<Vec<ConnectedReplica>, PushError>
where
    Env: Provider<Resolve> + Holds + ConditionalSync + 'static,
{
    fn gather(
        upstreams: &crate::Upstreams,
        remotes: &mut Vec<ConnectedReplica>,
        visited: &mut HashSet<String>,
        locals: &mut Vec<String>,
    ) {
        for entry in upstreams.iter() {
            match entry {
                Upstream::Remote { remote, .. } => {
                    if !remotes.iter().any(|known| known.same(remote)) {
                        remotes.push(remote.clone());
                    }
                }
                Upstream::Local { branch: name, .. } => {
                    if visited.insert(name.clone()) {
                        locals.push(name.clone());
                    }
                }
                Upstream::Unreachable { .. } => {}
            }
        }
    }

    let mut remotes: Vec<ConnectedReplica> = Vec::new();
    let mut visited: HashSet<String> = HashSet::from([branch.name().to_string()]);
    let mut locals: Vec<String> = Vec::new();
    // Where content came from is every branch a branch synced with, not
    // only those it tracks: a one-off pull adopts content as surely as a
    // tracked one.
    let host = branch.subject();
    gather(&branch.upstreams(), &mut remotes, &mut visited, &mut locals);
    gather(
        &branch.sharing(branch.tracked().synced_with(&host)),
        &mut remotes,
        &mut visited,
        &mut locals,
    );
    while let Some(name) = locals.pop() {
        let local = branch.subject().branch(name).load().perform(env).await?;
        gather(&local.upstreams(), &mut remotes, &mut visited, &mut locals);
        gather(
            &branch.sharing(local.tracked().synced_with(&host)),
            &mut remotes,
            &mut visited,
            &mut locals,
        );
    }
    Ok(remotes)
}

/// Every reachable remote other than the push target: where content the
/// target lacks can be fetched from. The forwarder tries them in order
/// and fails loudly only when content is available nowhere.
fn source_remotes(
    tracked: &[ConnectedReplica],
    target: &ConnectedReplica,
) -> Vec<ConnectedReplica> {
    tracked
        .iter()
        .filter(|remote| !remote.same(target))
        .cloned()
        .collect()
}

/// How many shipments (blob bytes, spilled value blocks) a push has in
/// flight at once. The same width as the node upload that follows them
/// (`UPLOAD_CONCURRENCY` in `remote/archive.rs`): the two phases are the
/// same traffic, content-addressed puts to one remote.
const SHIPMENT_CONCURRENCY: usize = 16;

/// Ship one thing a node references, ahead of the node: a blob's bytes
/// through the remote import sink, or a spilled value block through a
/// block put. Content this replica does not hold is not its to ship:
/// `ensure_*` asks the target for it with one probe, forwards it from
/// another remote on a miss, and refuses the push when no store holds
/// it.
async fn ship<Env>(
    shipment: Result<ShipmentRef, dialog_corpus::DialogCorpusError>,
    branch: &Branch,
    remote: &ConnectedReplica,
    sources: &[ConnectedReplica],
    env: &Env,
) -> Result<(), PushError>
where
    Env: Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<Fork<RemoteSite, Put>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + Provider<Fork<RemoteSite, BlobRead>>
        + ConditionalSync
        + 'static,
{
    match shipment? {
        // Removals ship nothing; the remote keeps its bytes.
        ShipmentRef::BlobRemoved(_) => Ok(()),
        // The size rides on the ref (from the index record the
        // differential already read), so shipping needs no point read of
        // the current tree — such a read would descend by-reference
        // regions the novelty walk is careful never to require.
        ShipmentRef::BlobAdded { hash, size } => {
            let digest = dialog_common::Blake3Hash::from(hash);
            // Local bytes -> remote import sink. Mirrors the remote `Read`
            // fork in `branch/blob.rs` and `RemotePut`'s `Put` fork in
            // `remote/archive.rs`, substituting the blob `Import` effect
            // (single-part on the current providers).
            let source = branch
                .archive()
                .blob()
                .read(digest.clone())
                .perform(env)
                .await;
            let source = match source {
                Ok(source) => source,
                // Bytes this replica does not hold: the record rode into
                // the head by reference, or the bytes were lost. Probe the
                // target, forward from a source remote on a miss, refuse
                // when no store holds them.
                Err(BlobError::NotFound(_)) => {
                    ensure_blob_on_target(digest, size, branch, remote, sources, env).await?;
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            };
            // An attempt is the whole transfer, since an import can fail
            // at any point up to its finish. The source opened above
            // serves the first; one that follows a failed attempt reads
            // the bytes again.
            let mut opened = Some(source);
            remote
                .reach(|address| {
                    let digest = digest.clone();
                    let opened = opened.take();
                    async move {
                        let mut source = match opened {
                            Some(source) => source,
                            None => {
                                branch
                                    .archive()
                                    .blob()
                                    .read(digest.clone())
                                    .perform(env)
                                    .await?
                            }
                        };
                        let mut sink = address
                            .subject
                            .clone()
                            .writer()
                            .archive()
                            .blob()
                            .import(digest, size)
                            .fork(address.site())
                            .perform(env)
                            .await?;
                        while let Some(chunk) = source.next().await? {
                            sink.write_all(&chunk).await?;
                        }
                        sink.finish().await?;
                        Ok::<_, BlobError>(())
                    }
                })
                .await?;
            Ok(())
        }
        // A value larger than the inline threshold lives in the blob store
        // under its 32-byte value reference (or, spilled before values
        // moved to blobs, as a block beside the tree's nodes). Local bytes
        // -> remote blob import, verified against that reference.
        ShipmentRef::SpilledValue(reference) => {
            let digest = NodeHash::from(reference);
            // What this replica holds of it, locally only: a value held by
            // reference is not this replica's to ship, so it must not be
            // fetched to find out.
            let local = BlobLoad::new(branch.archive(), digest.clone());
            let bytes = match load_spill(env, &local).await? {
                Some(bytes) => bytes,
                // Held by reference, or lost: not this replica's to
                // ship. Probe the target, forward on a miss, refuse when
                // no store holds it.
                None => {
                    ensure_spill_on_target(
                        digest,
                        LocalCopy::Missing,
                        branch,
                        remote,
                        sources,
                        env,
                    )
                    .await?;
                    return Ok(());
                }
            };
            upload_spill(&digest, bytes.as_ref(), remote, env).await
        }
    }
}

/// Write a spilled value's bytes into `target`'s blob store, verified
/// against `digest`.
async fn upload_spill<Env>(
    digest: &NodeHash,
    bytes: &[u8],
    target: &ConnectedReplica,
    env: &Env,
) -> Result<(), PushError>
where
    Env: Provider<Fork<RemoteSite, BlobImport>> + ConditionalSync + 'static,
{
    // An attempt is the whole transfer, since an import can fail at any
    // point up to its finish.
    target
        .reach(|address| {
            let digest = digest.clone();
            async move {
                let sink = address
                    .subject
                    .clone()
                    .writer()
                    .archive()
                    .blob()
                    .import(digest.clone(), bytes.len() as u64)
                    .fork(address.site())
                    .perform(env)
                    .await?;
                fill_import(sink, &digest, bytes).await
            }
        })
        .await?;
    Ok(())
}

/// Whether `target` holds a spilled value: in its blob store, or as a block
/// beside its tree nodes when it was pushed before values moved to blobs.
async fn target_has_spill<Env>(
    digest: &NodeHash,
    target: &ConnectedReplica,
    env: &Env,
) -> Result<bool, PushError>
where
    Env: Provider<Fork<RemoteSite, BlobRead>>
        + Provider<Fork<RemoteSite, Get>>
        + ConditionalSync
        + 'static,
{
    let probe = Subject::from(target.did())
        .reader()
        .archive()
        .blob()
        .read(digest.clone())
        .perform(&target.connection(env))
        .await;
    match probe {
        // Present; the unconsumed reader is dropped.
        Ok(_) => Ok(true),
        Err(BlobError::NotFound(_)) => remote_has_block(digest, target, env).await,
        Err(error) => Err(error.into()),
    }
}

/// A spilled value's bytes from wherever this replica can reach them: the
/// local archive first (its blob store, then its block catalog), then each
/// source remote the same way.
async fn spill_from_anywhere<Env>(
    digest: &NodeHash,
    local: LocalCopy,
    branch: &Branch,
    sources: &[ConnectedReplica],
    env: &Env,
) -> Result<Option<Vec<u8>>, PushError>
where
    Env: Provider<Get>
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<Fork<RemoteSite, BlobRead>>
        + ConditionalSync
        + 'static,
{
    if let LocalCopy::Unprobed = local
        && let Some(bytes) = load_spill(env, &BlobLoad::new(branch.archive(), digest.clone()))
            .await
            .map_err(|error| dialog_search_tree::DialogSearchTreeError::Storage(error.into()))?
    {
        return Ok(Some(bytes.into_vec()));
    }
    for source in sources {
        let read = Subject::from(source.did())
            .reader()
            .archive()
            .blob()
            .read(digest.clone())
            .perform(&source.connection(env))
            .await;
        match read {
            Ok(reader) => return Ok(Some(read_all(reader).await?)),
            Err(BlobError::NotFound(_)) => {}
            Err(error) => return Err(error.into()),
        }
        if let Some(bytes) = remote_block(digest, source, env).await? {
            return Ok(Some(bytes));
        }
    }
    Ok(None)
}

/// Whether the local archive has yet to be asked for a spilled value, or
/// was asked and does not hold it, so a lookup asks it at most once.
#[derive(Clone, Copy)]
enum LocalCopy {
    /// Not looked for yet.
    Unprobed,
    /// Looked for and not held.
    Missing,
}

/// Make sure the target holds a spilled value: probe once, and forward the
/// bytes from wherever they are reachable only on a miss, into the
/// target's blob store. `local` says whether the caller already missed in
/// the local archive, which is then not asked again. Never persists the
/// bytes locally: the pusher is a bridge here, not a replica.
async fn ensure_spill_on_target<Env>(
    digest: NodeHash,
    local: LocalCopy,
    branch: &Branch,
    target: &ConnectedReplica,
    sources: &[ConnectedReplica],
    env: &Env,
) -> Result<(), PushError>
where
    Env: Provider<Get>
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<Fork<RemoteSite, BlobRead>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + ConditionalSync
        + 'static,
{
    if set_aside(&digest, branch, env).await || target_has_spill(&digest, target, env).await? {
        return Ok(());
    }
    let Some(bytes) = spill_from_anywhere(&digest, local, branch, sources, env).await? else {
        return Err(PushError::Unheld {
            branch: branch.name().to_string(),
            missing: Unheld::SpilledValue(digest),
        });
    };
    upload_spill(&digest, &bytes, target, env).await
}

/// Whether `branch` set the value or blob `digest` aside: a pull asked every
/// remote for it and none holds it, and it is not here since, as where a commit
/// of this replica wrote the same. A push that refused it would leave one
/// fact of a peer between this replica and every commit it makes beside that
/// fact. The remote it came from names it already, and whoever pulls it from
/// the target sets it aside as this replica did.
async fn set_aside<Env>(digest: &NodeHash, branch: &Branch, env: &Env) -> bool
where
    Env: Provider<BlobRead> + ConditionalSync,
{
    let aside = branch.writer().held_nowhere().lacks(digest) && !branch.holds(digest, env).await;
    if aside {
        tracing::warn!(%digest, "pushing a fact whose value is held nowhere");
    }
    aside
}

/// What a push knows of what its remote holds without asking it.
#[derive(Clone, Copy)]
struct Known<'a> {
    /// Whether it holds anything of the repository at all; with nothing,
    /// every probe would miss, and none is made.
    any: bool,
    /// What remotes served the operation the push is part of.
    served: Option<&'a Served>,
}

impl Known<'_> {
    /// Whether `remote` served `block`, at any of the addresses the peer
    /// holding it is reached at.
    fn served(&self, remote: &ConnectedReplica, block: &NodeHash) -> bool {
        self.served.is_some_and(|served| {
            remote
                .addresses()
                .iter()
                .any(|address| served.by(address, &remote.did(), block))
        })
    }
}

/// One request answering "does `remote` hold this block": a forked
/// catalog get. The bytes of a hit are discarded — the answer is the
/// point — and a dumb store offers nothing cheaper than a get.
async fn remote_has_block<Env>(
    hash: &NodeHash,
    remote: &ConnectedReplica,
    env: &Env,
) -> Result<bool, PushError>
where
    Env: Provider<Fork<RemoteSite, Get>> + ConditionalSync + 'static,
{
    let found: Option<Vec<u8>> = Subject::from(remote.did())
        .reader()
        .archive()
        .catalog("index")
        .get(hash.clone())
        .perform(&remote.connection(env))
        .await
        .map_err(dialog_storage::DialogStorageError::from)
        .map_err(dialog_search_tree::DialogSearchTreeError::from)?;
    Ok(found.is_some())
}

/// A block's bytes from `remote`, if it holds them.
async fn remote_block<Env>(
    hash: &NodeHash,
    remote: &ConnectedReplica,
    env: &Env,
) -> Result<Option<Vec<u8>>, PushError>
where
    Env: Provider<Fork<RemoteSite, Get>> + ConditionalSync + 'static,
{
    Subject::from(remote.did())
        .reader()
        .archive()
        .catalog("index")
        .get(hash.clone())
        .perform(&remote.connection(env))
        .await
        .map_err(dialog_storage::DialogStorageError::from)
        .map_err(dialog_search_tree::DialogSearchTreeError::from)
        .map_err(PushError::from)
}

/// A tree node from wherever this replica can reach it: the local archive
/// first, read through the branch's node cache (free when the cache holds
/// it), then each source remote in order.
///
/// A node a remote serves is parsed and handed back, never kept: it is
/// streamed through to the target, so the local archive does not hold it,
/// and the branch's cache keeps only what its archive holds.
async fn node_from_anywhere<Env>(
    hash: &NodeHash,
    branch: &Branch,
    sources: &[ConnectedReplica],
    env: &Env,
) -> Result<Option<PersistentNode<CorpusKey, State<Datum>>>, PushError>
where
    Env: Provider<Get>
        + Provider<Put>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<Fork<RemoteSite, Get>>
        + Holds
        + ConditionalSync
        + 'static,
{
    // The local read is local only: the node cache, then the archive's
    // own `Get` (a local load). A node this replica holds by reference
    // must not be hydrated to answer, since what is forwarded is streamed
    // through and the local archive keeps none of it.
    let local = nodes::Read::<CorpusNode>::new(branch.subject(), hash.clone()).locally();
    if let Some(node) = local.perform(env).await? {
        return Ok(Some(node));
    }
    for source in sources {
        if let Some(bytes) = remote_block(hash, source, env).await? {
            return Ok(Some(PersistentNode::try_from(Buffer::from(bytes))?));
        }
    }
    Ok(None)
}

/// Make sure the target holds a blob's bytes: probe once (a forked read,
/// dropped unconsumed on a hit), and stream them from wherever they are
/// reachable only on a miss.
async fn ensure_blob_on_target<Env>(
    digest: dialog_common::Blake3Hash,
    size: u64,
    branch: &Branch,
    target: &ConnectedReplica,
    sources: &[ConnectedReplica],
    env: &Env,
) -> Result<(), PushError>
where
    Env: Provider<BlobRead>
        + Provider<Fork<RemoteSite, BlobRead>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + Provider<Resolve>
        + ConditionalSync
        + 'static,
{
    if set_aside(&digest, branch, env).await {
        return Ok(());
    }
    let probe = Subject::from(target.did())
        .reader()
        .archive()
        .blob()
        .read(digest.clone())
        .perform(&target.connection(env))
        .await;
    match probe {
        // Present; the unconsumed reader is dropped. (A ranged 1-byte
        // read would bound the probe's bandwidth too — refinement noted
        // in the version-control notes.)
        Ok(_) => return Ok(()),
        Err(BlobError::NotFound(_)) => {}
        Err(error) => return Err(error.into()),
    }

    // An attempt is the whole transfer, since an import can fail at any
    // point up to its finish. The source found here serves the first;
    // one that follows a failed attempt is found again.
    let source = match blob_source(&digest, branch, sources, env).await {
        Err(BlobError::NotFound(_)) => {
            return Err(PushError::Unheld {
                branch: branch.name().to_string(),
                missing: Unheld::Blob(digest),
            });
        }
        source => source?,
    };
    let mut opened = Some(source);
    target
        .reach(|address| {
            let digest = digest.clone();
            let opened = opened.take();
            // Only the target's side fails over: reading the source here
            // would fail the same for every address.
            async move {
                let mut source = match opened {
                    Some(source) => source,
                    None => blob_source(&digest, branch, sources, env)
                        .await
                        .map_err(Step::Local)?,
                };
                let mut sink = address
                    .subject
                    .clone()
                    .writer()
                    .archive()
                    .blob()
                    .import(digest, size)
                    .fork(address.site())
                    .perform(env)
                    .await
                    .map_err(Step::Remote)?;
                while let Some(chunk) = source.next().await.map_err(Step::Local)? {
                    sink.write_all(&chunk).await.map_err(Step::Remote)?;
                }
                sink.finish().await.map_err(Step::Remote)?;
                Ok::<_, Step<BlobError>>(())
            }
        })
        .await
        .map_err(Step::into_inner)?;
    Ok(())
}

/// A reader of blob `digest` from wherever this replica can reach it:
/// the local archive first (free), then each source remote.
async fn blob_source<Env>(
    digest: &dialog_common::Blake3Hash,
    branch: &Branch,
    sources: &[ConnectedReplica],
    env: &Env,
) -> Result<BlobReader, BlobError>
where
    Env: Provider<BlobRead> + Provider<Fork<RemoteSite, BlobRead>> + ConditionalSync,
{
    match branch
        .archive()
        .blob()
        .read(digest.clone())
        .perform(env)
        .await
    {
        Err(BlobError::NotFound(_)) => {}
        found => return found,
    }
    for origin in sources {
        let found = Subject::from(origin.did())
            .reader()
            .archive()
            .blob()
            .read(digest.clone())
            .perform(&origin.connection(env))
            .await;
        match found {
            Err(BlobError::NotFound(_)) => continue,
            found => return found,
        }
    }
    Err(BlobError::NotFound(format!(
        "blob {digest:?} is referenced by the head but {NOWHERE}: not local, not on the \
         push target, not on any tracked remote"
    )))
}

/// How a push says a blob it was to transfer is held by no store it can
/// ask, when a retried transfer finds its source gone.
const NOWHERE: &str = "reachable from no store";

/// Whether `error` is a push's word that a node, a blob or a spilled
/// value it was to transfer is held by no store it can ask
/// ([`PushError::Unheld`], or a blob's [`NOWHERE`] on a retried
/// transfer), rather than a store that failed to answer.
fn held_nowhere(error: &PushError) -> bool {
    match error {
        PushError::Unheld { .. } => true,
        PushError::Blob(BlobError::NotFound(reason)) => reason.contains(NOWHERE),
        _ => false,
    }
}

/// Transfer a by-reference subtree to the target, minimally: probe each
/// node once (a positive prunes its whole subtree — sound because
/// uploads are children-before-parents, so presence implies subtree
/// presence), fetch a missing node from wherever it is reachable, ship
/// the blobs and spilled values its entries name, and upload the node
/// itself only after its children — all streamed through without ever
/// persisting a byte locally.
async fn forward_subtree<Env>(
    root: NodeHash,
    branch: &Branch,
    target: &ConnectedReplica,
    sources: &[ConnectedReplica],
    target_may_have: bool,
    visited: &mut HashSet<NodeHash>,
    env: &Env,
) -> Result<(), PushError>
where
    Env: Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<Fork<RemoteSite, Put>>
        + Provider<Fork<RemoteSite, BlobRead>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    enum Frame {
        Enter(NodeHash),
        Emit(Vec<u8>),
    }
    let mut stack = vec![Frame::Enter(root)];
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Enter(hash) => {
                if !visited.insert(hash.clone()) {
                    continue;
                }
                if target_may_have && remote_has_block(&hash, target, env).await? {
                    continue;
                }
                let Some(node) = node_from_anywhere(&hash, branch, sources, env).await? else {
                    return Err(PushError::Unheld {
                        branch: branch.name().to_string(),
                        missing: Unheld::Node(hash),
                    });
                };
                let bytes = node.buffer()?.as_ref().to_vec();

                // The entries this node carries (stored in a segment,
                // buffered in an index) may name blob bytes and spilled
                // value blocks the target also lacks; ship those before
                // the node lands, mirroring the top-level shipment loop.
                let mut entries: Vec<(CorpusKey, State<Datum>)> = Vec::new();
                match node.body() {
                    NodeBody::Segment(segment) => {
                        segment.for_each_entry::<CorpusKey, _>(|key, value| {
                            entries.push((CorpusKey::from(key.to_vec()), into_owned(value)?));
                            Ok(())
                        })?;
                    }
                    NodeBody::Index(index) => {
                        for entry in index.all_novelty::<CorpusKey>()? {
                            if let NoveltyOp::Assert(value) = entry.op {
                                entries.push((CorpusKey::from(entry.key), value));
                            }
                        }
                    }
                }
                let mut references = Vec::new();
                for (key, value) in entries {
                    if let Some(reference) = shipment_ref(&key, &value, false)? {
                        references.push(reference);
                    }
                }
                stream::iter(references)
                    .map(|reference| async move {
                        match reference {
                            ShipmentRef::BlobAdded { hash, size } => {
                                let digest = dialog_common::Blake3Hash::from(hash);
                                ensure_blob_on_target(digest, size, branch, target, sources, env)
                                    .await
                            }
                            ShipmentRef::SpilledValue(reference) => {
                                ensure_spill_on_target(
                                    NodeHash::from(reference),
                                    LocalCopy::Unprobed,
                                    branch,
                                    target,
                                    sources,
                                    env,
                                )
                                .await
                            }
                            ShipmentRef::BlobRemoved(_) => Ok(()),
                        }
                    })
                    .buffer_unordered(SHIPMENT_CONCURRENCY)
                    .try_collect::<()>()
                    .await?;

                // The node's own upload waits for its children: Emit sits
                // beneath the child frames on the stack, so it pops only
                // after every child subtree is settled — the invariant the
                // probes rely on.
                stack.push(Frame::Emit(bytes));
                for child in node_children(&node)? {
                    stack.push(Frame::Enter(child));
                }
            }
            Frame::Emit(bytes) => {
                target
                    .archive()
                    .index()
                    .put(Buffer::from(bytes))
                    .perform(env)
                    .await?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::PushError;
    use crate::helpers::test_repo;
    use anyhow::Result;
    use dialog_peer::helpers::test_session_with_peer;

    use dialog_corpus::{Fact, Instruction, Value};
    use futures_util::{StreamExt as _, stream};

    #[dialog_common::test]
    async fn it_pushes_to_local_upstream() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        let fact = Fact {
            the: "user/name".parse()?,
            of: "user:123".parse()?,
            is: Value::String("Alice".to_string()),
        };
        let _hash = feature
            .commit(stream::iter(vec![Instruction::Assert(
                fact,
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let feature_revision = feature.revision().expect("feature should have a revision");

        let result = feature.push().perform(&operator).await?;
        assert!(result.is_some());

        let main_reloaded = repo.branch("main").load().perform(&operator).await?;
        let main_rev = main_reloaded
            .revision()
            .expect("main should have a revision after push");
        assert_eq!(main_rev.tree, feature_revision.tree);

        Ok(())
    }

    /// Pushing a spilling value ships its block to the local upstream, a
    /// spilled value shared by many facts ships once, and a re-push with
    /// nothing new is a no-op (no re-upload).
    #[dialog_common::test]
    async fn it_pushes_spilled_value_blocks_once() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
        let big = "z".repeat(inline_n + 1);
        let value = Value::String(big);

        // Two facts share the same large value -> one spilled block.
        feature
            .commit(stream::iter(vec![
                Instruction::Assert(
                    Fact {
                        the: "doc/body".parse()?,
                        of: "doc:a".parse()?,
                        is: value.clone(),
                    },
                    dialog_corpus::Cardinality::Many,
                ),
                Instruction::Assert(
                    Fact {
                        the: "doc/body".parse()?,
                        of: "doc:b".parse()?,
                        is: value.clone(),
                    },
                    dialog_corpus::Cardinality::Many,
                ),
            ]))
            .perform(&operator)
            .await?;

        let first = feature.push().perform(&operator).await?;
        assert!(first.is_some(), "the first push lands the commit");

        // The main branch (the upstream) can now read both facts back,
        // reconstructing the shared spilled value from the shipped block.
        let main_reloaded = repo.branch("main").load().perform(&operator).await?;
        let results: Vec<_> = main_reloaded
            .claims()
            .select(dialog_corpus::Selector::new().the("doc/body".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .filter_map(|r| async { r.ok() })
            .collect()
            .await;
        assert_eq!(
            results.len(),
            2,
            "both facts hydrate from the shipped block"
        );
        assert!(
            results.iter().all(|r| r.is == value),
            "the shared spilled value reconstructs for both facts"
        );

        // A re-push with nothing new is a no-op.
        let second = feature.push().perform(&operator).await?;
        assert_eq!(
            second.map(|r| r.tree),
            first.map(|r| r.tree),
            "a re-push with nothing new returns the same revision"
        );

        Ok(())
    }

    /// A second push with no intervening commit is a no-op: the local head
    /// already equals the recorded upstream sync point, so it returns the
    /// current revision without re-publishing. Guards the ongoing-`revision`-PUT
    /// regression where an idle sync tick re-pushed on every drain.
    #[dialog_common::test]
    async fn it_is_a_noop_when_nothing_new_to_push() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:123".parse()?,
                    is: Value::String("Alice".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let revision = feature.revision().expect("feature should have a revision");

        // First push lands the commit.
        let first = feature.push().perform(&operator).await?;
        assert_eq!(
            first.map(|r| r.tree),
            Some(revision.tree.clone()),
            "first push lands the local head"
        );

        // Second push, with no new commit, is a no-op that still reports the
        // current revision.
        let second = feature.push().perform(&operator).await?;
        assert_eq!(
            second.map(|r| r.tree),
            Some(revision.tree),
            "second push with nothing new returns the current revision as a no-op"
        );

        Ok(())
    }

    /// A push whose tracking-cell snapshot went stale — another handle of
    /// the same branch reconfigured upstreams after this handle opened —
    /// must still succeed and fold its advance into the current cell
    /// state rather than failing after the target already advanced (which
    /// left the recorded base behind, so every retried push read as
    /// non-fast-forward until a pull) or clobbering the other handle's
    /// entry. The push-side analogue of
    /// `it_folds_tracking_updates_racing_from_another_handle`.
    #[dialog_common::test]
    async fn it_folds_tracking_updates_when_pushing_from_a_stale_handle() -> Result<()> {
        use crate::Upstream;
        use crate::helpers::test_repo;
        use dialog_peer::helpers::test_session_with_peer;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let backup = repo.branch("backup").open().perform(&operator).await?;

        // Handle A of "feature" opens (snapshotting the upstream cell),
        // then handle B reconfigures tracking, advancing the cell version
        // past A's snapshot.
        let feature_a = repo.branch("feature").open().perform(&operator).await?;
        feature_a.set_upstream(&main).perform(&operator).await?;
        feature_a
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:1".parse()?,
                    is: Value::String("Alice".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let feature_b = repo.branch("feature").open().perform(&operator).await?;
        feature_b.set_upstream(&backup).perform(&operator).await?;
        feature_b.push().to(&backup).perform(&operator).await?;

        // A's push to main runs against its stale tracking snapshot: it
        // must land, and the cell must end up carrying BOTH entries —
        // A's advanced base for main and B's entry for backup.
        let pushed = feature_a.push().to(&main).perform(&operator).await?;
        assert!(pushed.is_some(), "the stale-handle push lands");

        let fresh = repo.branch("feature").open().perform(&operator).await?;
        let upstreams = fresh.upstreams();
        let revision = feature_a.revision().expect("feature has a head");
        assert!(
            upstreams.iter().any(|entry| matches!(
                entry,
                Upstream::Local { branch, tree } if branch == "main" && tree.as_ref() == Some(&revision.tree)
            )),
            "A's tracking advance for main lands despite the stale snapshot"
        );
        assert!(
            upstreams
                .iter()
                .any(|entry| matches!(entry, Upstream::Local { branch, .. } if branch == "backup")),
            "B's entry for backup survives A's fold"
        );

        // And the retried bare push is a clean no-op, not NonFastForward.
        let again = feature_a.push().to(&main).perform(&operator).await?;
        assert_eq!(
            again.map(|r| r.tree),
            Some(revision.tree),
            "a re-push after the fold is a no-op"
        );

        Ok(())
    }

    /// A branch can push to an upstream other than its default: the target
    /// advances, starts being tracked with its own sync base, and the
    /// default stays put.
    #[dialog_common::test]
    async fn it_pushes_to_a_non_default_upstream_and_tracks_it() -> Result<()> {
        use crate::Upstream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let backup = repo.branch("backup").open().perform(&operator).await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:123".parse()?,
                    is: Value::String("Alice".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let revision = feature.revision().expect("feature has a revision");

        // Bare push targets the default upstream (main)...
        feature.push().perform(&operator).await?;
        let main = repo.branch("main").load().perform(&operator).await?;
        assert_eq!(main.revision().map(|r| r.tree), Some(revision.tree.clone()));

        // ... and an explicit push targets another branch entirely.
        let pushed = feature.push().to(&backup).perform(&operator).await?;
        assert!(pushed.is_some());
        let backup = repo.branch("backup").load().perform(&operator).await?;
        assert_eq!(
            backup.revision().map(|r| r.tree),
            Some(revision.tree.clone())
        );

        // A one-off push records how far it synced with backup without
        // making backup an upstream: main is still the only branch a bare
        // push goes to.
        let upstreams = feature.pushes();
        assert_eq!(upstreams.iter().count(), 1);
        assert!(matches!(
            upstreams.iter().next(),
            Some(Upstream::Local { branch, .. }) if branch == "main"
        ));
        assert!(feature.tracked().synced.iter().any(|entry| matches!(
            entry,
            crate::Synced { target: crate::Target::Local(branch), tree, .. }
                if branch == "backup" && *tree == revision.tree
        )));

        // Pushing to the branch itself is refused.
        let selfish = feature.push().to(&feature).perform(&operator).await;
        assert!(matches!(selfish, Err(PushError::UpstreamIsItself { .. })));

        Ok(())
    }

    /// Pushing to an untracked target that already has its own history is
    /// refused as non-fast-forward: with no recorded sync base, only an
    /// empty target can be fast-forwarded onto. Pull it first.
    #[dialog_common::test]
    async fn it_refuses_pushing_to_an_untracked_nonempty_target() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let occupied = repo.branch("occupied").open().perform(&operator).await?;
        occupied
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:theirs".parse()?,
                    is: Value::String("Existing".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:ours".parse()?,
                    is: Value::String("New".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let result = feature.push().to(&occupied).perform(&operator).await;
        assert!(
            matches!(result, Err(PushError::NonFastForward { .. })),
            "an untracked, nonempty target must not be overwritten: {result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_errors_non_fast_forward_on_local_upstream_diverged() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let _hash = main
            .commit(stream::iter(vec![Instruction::Assert(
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

        let _hash = feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/email".parse()?,
                    of: "user:feature".parse()?,
                    is: Value::String("feature@example.com".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        let result = feature.push().perform(&operator).await;
        assert!(
            matches!(result, Err(PushError::NonFastForward { .. })),
            "Push should fail with NonFastForward when diverged, got: {result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_has_no_upstream_by_default() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("feature").open().perform(&operator).await?;

        assert!(branch.upstreams().is_empty());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_errors_pushing_branch_without_upstream() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("feature").open().perform(&operator).await?;

        let result = branch.push().perform(&operator).await;
        assert!(
            matches!(result, Err(PushError::BranchHasNoUpstream { .. })),
            "Push should fail with BranchHasNoUpstream, got: {result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_none_when_pushing_empty_branch() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        let result = feature.push().perform(&operator).await?;
        assert!(result.is_none(), "Push with no revision should return None");

        Ok(())
    }

    /// A bare push goes to every branch the branch pushes to, and each
    /// records how far it got.
    #[dialog_common::test]
    async fn it_pushes_to_every_upstream() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        let mut targets = Vec::new();
        for name in ["main", "backup"] {
            let target = repo.branch(name).open().perform(&operator).await?;
            feature.push_to(&target).perform(&operator).await?;
            targets.push(name);
        }
        feature
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:1".parse()?,
                    is: Value::String("Alice".into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        let head = feature.revision().expect("committed");

        feature.push().perform(&operator).await?;

        for name in targets {
            let target = repo.branch(name).load().perform(&operator).await?;
            assert_eq!(
                target.revision(),
                Some(head.clone()),
                "{name} received the push"
            );
            assert_eq!(
                feature.tracked().get(&crate::Target::Local(name.into())),
                Some(&head.tree),
                "the push to {name} recorded how far it got"
            );
        }
        Ok(())
    }

    /// Pushing to many upstreams at once, every push records how far it
    /// got, however contended the record is: a push whose record was
    /// dropped would find its target moved past the recorded base next
    /// time, and be refused as not a fast-forward for good.
    #[dialog_common::test]
    async fn it_records_every_push_of_a_concurrent_push() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let feature = repo.branch("feature").open().perform(&operator).await?;
        let names = ["one", "two", "three", "four", "five"];
        for name in names {
            let target = repo.branch(name).open().perform(&operator).await?;
            feature.push_to(&target).perform(&operator).await?;
        }
        for value in ["Alice", "Bob"] {
            feature
                .commit(stream::iter(vec![Instruction::Assert(
                    Fact {
                        the: "user/name".parse()?,
                        of: format!("user:{value}").parse()?,
                        is: Value::String(value.into()),
                    },
                    dialog_corpus::Cardinality::Many,
                )]))
                .perform(&operator)
                .await?;
            feature.push().perform(&operator).await?;
            let head = feature.revision().expect("committed");
            for name in names {
                assert_eq!(
                    feature.tracked().get(&crate::Target::Local(name.into())),
                    Some(&head.tree),
                    "the push of {value} to {name} recorded how far it got"
                );
            }
        }
        Ok(())
    }

    fn post(of: &str) -> Instruction {
        Instruction::Assert(
            Fact {
                the: "post/title".parse().expect("attribute parses"),
                of: of.parse().expect("entity parses"),
                is: Value::String(of.to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )
    }

    /// A head of the upstream that is another revision under the version
    /// of our own head (#705) is neither pushed over nor pulled in: a push
    /// would replace it, and a pull would take it as seen, so either way
    /// its write would be dropped. Both are refused as a writer racing
    /// itself, and neither moves a head or a sync base.
    ///
    /// Two replicas writing with one key mint such a pair (the integration
    /// test `it_refuses_a_write_racing_a_replica_sharing_its_key` runs that
    /// against a remote); here one writer mints it by rewinding, as a
    /// release before #682 still can (`perform_unchecked`), which is the
    /// shape a local upstream can be given in one process.
    #[dialog_common::test]
    async fn it_refuses_to_push_over_a_rival_head_of_its_own_version() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;

        feature
            .commit(stream::iter(vec![post("post:base")]))
            .perform(&operator)
            .await?;
        let base = feature.revision().expect("a head");
        feature.push().perform(&operator).await?;
        feature
            .commit(stream::iter(vec![post("post:pushed")]))
            .perform(&operator)
            .await?;
        let pushed = feature.revision().expect("a head");
        feature.push().perform(&operator).await?;

        // Back to the base, and a commit there mints the pushed head's
        // version again, over another tree.
        feature.reset(base).perform_unchecked(&operator).await?;
        feature
            .commit(stream::iter(vec![post("post:rival")]))
            .perform(&operator)
            .await?;
        let rival = feature.revision().expect("a head");
        assert_eq!(rival.version(), pushed.version());
        assert_ne!(rival.tree, pushed.tree);
        let tracked = feature.tracked();

        let refused = feature.push().perform(&operator).await;
        assert!(
            matches!(
                &refused,
                Err(PushError::WriterRacedItself { ours, theirs, .. })
                    if **ours == rival && **theirs == pushed
            ),
            "the push over the rival head is refused: {refused:?}"
        );
        let refused = feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await;
        assert!(
            matches!(
                &refused,
                Err(crate::PullError::WriterRacedItself { ours, theirs, .. })
                    if **ours == rival && **theirs == pushed
            ),
            "the pull of the rival head is refused: {refused:?}"
        );

        let upstream = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(upstream.revision(), Some(pushed), "the upstream stays");
        let stored = repo.branch("feature").open().perform(&operator).await?;
        assert_eq!(stored.revision().as_ref(), Some(&rival), "our head stays");
        assert_eq!(feature.revision(), Some(rival));
        assert_eq!(stored.tracked(), tracked, "our sync base stays");
        assert_eq!(feature.tracked(), tracked);
        Ok(())
    }
}
