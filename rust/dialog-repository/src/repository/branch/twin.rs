//! Telling two writers under one key apart (#1832).
//!
//! A version is an origin and an edition, and the origin is made of the
//! branch and the writer's key. So two replicas that write with one key on
//! one branch, a backup restored on a second machine and its original, say,
//! mint the same versions for commits of their own. Every answer to "has
//! seen" is made of versions, so once the two are at unequal editions each
//! takes the other's commits as its own: a pull would keep its head over
//! them, or adopt them over its own, and either way commits are gone
//! without an error.
//!
//! What a version does not say, the trees do. The history region holds what
//! each commit wrote, ordered by origin and then edition, so the commits of
//! one origin that both heads claim beyond the sync base are one range of
//! each tree. One writer's are the same in both. A merge writes no claim, so
//! two merges under one version are told apart by the contexts: a head that
//! holds another has seen everything the other has.

use std::collections::BTreeSet;
use std::ops::RangeInclusive;
use std::sync::Arc;

use dialog_corpus::history::{Context, Edition, Origin, Version, context_in, region_entry};
use dialog_corpus::{DialogCorpusError, Key, merge};
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_search_tree::{Change, Prefetch};
use futures_util::TryStreamExt as _;

use super::migrate::aligned;
use super::pull::raced;
use crate::repository::archive::TreeEnv;
use crate::{Branch, Index, PullError, ResolveEnv, Revision, branch_of, origin_of};

/// One side of a pull: its head, what the head has seen, and its tree.
pub(super) struct Side {
    head: Revision,
    context: Arc<Context>,
    tree: Index,
}

impl Side {
    pub(super) fn new(head: &Revision, context: Arc<Context>, tree: &Index) -> Self {
        Self {
            head: head.clone(),
            context,
            tree: tree.clone(),
        }
    }

    /// Whether this side has seen `other`'s head and not everything that head
    /// has: a head of the same version is what it has seen.
    fn mistakes(&self, other: &Self) -> bool {
        self.context.observes(&other.head.version())
            && !other.context.iter().all(|(origin, watermark)| {
                self.context
                    .get(origin)
                    .is_some_and(|seen| seen.edition >= watermark.edition)
            })
    }
}

/// The two sides of a pull, which may have been written by two writers under
/// one key.
pub(super) struct Twins {
    pub(super) ours: Side,
    pub(super) theirs: Side,
    /// The sync base: its tree, and the version of the head that held it when
    /// that is known.
    pub(super) base: Option<(Index, Option<Version>)>,
}

/// The context `head` publishes, read from the head itself.
///
/// The branch's memo is keyed by version, so for a head of our own origin it
/// may hold the context of ours. This neither asks it nor adds to it.
/// `None` for a head minted before heads carried a context.
pub(super) async fn context_of(
    head: &Revision,
    tree: &Index,
    store: &dyn TreeEnv,
) -> Result<Option<Context>, DialogCorpusError> {
    if let Some(context) = head.inline_context() {
        return Ok(Some(context.clone()));
    }
    if !head.region {
        return Ok(None);
    }
    let context = head.context_from_region(context_in(tree, &store).await?)?;
    Ok(Some(context))
}

/// Whether `head` was written on this branch with this replica's key.
pub(super) async fn is_own<Env: ResolveEnv>(
    branch: &Branch,
    head: &Revision,
    env: &Env,
) -> Result<bool, PullError> {
    let authority = Identify.perform(env).await?;
    let line = branch_of(branch.of(), authority.profile(), branch.name());
    Ok(head.origin() == origin_of(&line, &authority.did()))
}

impl Twins {
    /// Refuse the pull when the two sides hold different commits under one
    /// version, of this replica's writer or of either head's.
    ///
    /// Answered from the two contexts, reading neither head's tree, unless
    /// both have seen revisions of a writer past the ones the base holds.
    /// While a key has one writer that takes a second way for its commits to
    /// reach the upstream, or a sync whose base was not recorded.
    pub(super) async fn refuse<Env: ResolveEnv>(
        &self,
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<(), PullError> {
        let (ours, theirs) = (&self.ours, &self.theirs);
        if ours.mistakes(theirs) || theirs.mistakes(ours) {
            return Err(raced(branch, &ours.head, &theirs.head));
        }

        let authority = Identify.perform(env).await?;
        let line = branch_of(branch.of(), authority.profile(), branch.name());
        let origins = BTreeSet::from([
            origin_of(&line, &authority.did()),
            ours.head.origin(),
            theirs.head.origin(),
        ]);
        let mut scope = Vec::new();
        for origin in origins {
            let (Some(our), Some(their)) = (ours.context.get(&origin), theirs.context.get(&origin))
            else {
                continue;
            };
            let last = our.edition.min(their.edition);
            let settled = self.settled(branch, &origin, store).await?;
            if settled.is_none_or(|settled| settled < last) {
                scope.push(merge::written_scope(&origin, settled, last));
            }
        }
        if !scope.is_empty() && Box::pin(self.differ(&scope, branch, store, env)).await? {
            return Err(raced(branch, &ours.head, &theirs.head));
        }
        Ok(())
    }

    /// Whether one side holds a history record within `scope` that the other
    /// lacks.
    async fn differ<Env: ResolveEnv>(
        &self,
        scope: &[RangeInclusive<Key>],
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<bool, DialogCorpusError> {
        let ours = aligned(branch, self.ours.tree.clone(), store, env).await?;
        let theirs = aligned(branch, self.theirs.tree.clone(), store, env).await?;
        let changes =
            ours.differentiate_within_with(&theirs, scope, &store, &store, Prefetch::Eager);
        futures_util::pin_mut!(changes);
        // The key of a record names its version and its claim. What else it
        // holds, the claims it succeeds, two writers may differ in and lose
        // nothing, so a record both hold under one key is one record.
        let mut alone = BTreeSet::new();
        while let Some(change) = changes.try_next().await? {
            let (Change::Add(entry) | Change::Remove(entry)) = change;
            if !alone.remove(&entry.key) {
                alone.insert(entry.key);
            }
        }
        Ok(!alone.is_empty())
    }

    /// The last edition of `origin` the base holds, if it holds any.
    async fn settled(
        &self,
        branch: &Branch,
        origin: &Origin,
        store: &dyn TreeEnv,
    ) -> Result<Option<Edition>, DialogCorpusError> {
        let Some((tree, version)) = &self.base else {
            return Ok(None);
        };
        if let Some(version) = version {
            if version.origin == *origin {
                return Ok(Some(version.edition));
            }
            if let Some(context) = branch.contexts().cached(version).await {
                return Ok(context.get(origin).map(|watermark| watermark.edition));
            }
        }
        let entry = region_entry(tree, origin, &store).await?;
        Ok(entry.map(|watermark| watermark.edition))
    }
}
