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
//!
//! A replica's own head is signed over its tree. What another writer's head
//! holds of a key is that writer's word, and only the records of the commits
//! are signed by the key itself. So a head that claims commits of a key and
//! has no such record of them is not taken at its word, and is no reason to
//! refuse: a peer must not be able to stop a replica, nor to make it drop
//! what it has yet to publish.

use std::collections::BTreeSet;
use std::sync::Arc;

use dialog_corpus::history::{
    Context, Edition, History as _, Origin, TreeHistory, Version, Watermark, context_in,
    region_entry,
};
use dialog_corpus::{DialogCorpusError, history_key_version, merge};
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_search_tree::{Change, Prefetch};
use futures_util::TryStreamExt as _;
use tracing::warn;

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

/// A key the two sides do not agree on: `origin` is its line, `last` the last
/// edition both claim, and `settled` the last the base holds.
struct Contested {
    origin: Origin,
    settled: Option<Watermark>,
    last: Edition,
}

impl Twins {
    /// Refuse the pull when the two sides hold different commits under one
    /// version, of this replica's writer or of either head's.
    ///
    /// Answered from the two contexts, reading neither head's tree, unless
    /// both have seen revisions of a writer past the ones the base holds.
    /// While a key has one writer that takes a second way for its commits to
    /// reach the upstream, or a sync whose base was not recorded.
    ///
    /// Another writer's head can claim commits of a key that did not sign
    /// them, and that must not stop the pull. When it does, this is what to
    /// take the head as having seen: of that key, what the base holds.
    /// `None` when the two sides agree.
    pub(super) async fn refuse<Env: ResolveEnv>(
        &self,
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<Option<Arc<Context>>, PullError> {
        let (ours, theirs) = (&self.ours, &self.theirs);
        let authority = Identify.perform(env).await?;
        let line = branch_of(branch.of(), authority.profile(), branch.name());
        let origins = BTreeSet::from([
            origin_of(&line, &authority.did()),
            ours.head.origin(),
            theirs.head.origin(),
        ]);
        let mut contested = Vec::new();
        for origin in origins {
            let (Some(our), Some(their)) = (ours.context.get(&origin), theirs.context.get(&origin))
            else {
                continue;
            };
            let last = our.edition.min(their.edition);
            let settled = self.settled(branch, &origin, store).await?;
            if settled.is_none_or(|settled| settled.edition < last) {
                contested.push(Contested {
                    origin,
                    settled,
                    last,
                });
            }
        }
        let differing = match contested.is_empty() {
            true => BTreeSet::new(),
            false => Box::pin(self.differing(&contested, branch, store, env)).await?,
        };

        let mut doubted = Vec::new();
        for Contested {
            origin,
            settled,
            last,
        } in contested
        {
            let mistaken = (theirs.head.origin() == origin && ours.mistakes(theirs))
                || (ours.head.origin() == origin && theirs.mistakes(ours));
            let first = differing.iter().find(|version| version.origin == origin);
            if first.is_none() && !mistaken {
                continue;
            }
            let last = Version::new(origin, last);
            let signed = theirs.head.origin() == origin
                || self.signed(&last, store).await?
                || match first {
                    Some(first) => self.signed(first, store).await?,
                    None => false,
                };
            if signed {
                return Err(raced(branch, &ours.head, &theirs.head));
            }
            doubted.push((origin, settled));
        }
        if doubted.is_empty() {
            return Ok(None);
        }

        warn!(
            branch = branch.name(),
            head = %theirs.head.version(),
            issuer = %theirs.head.issuer,
            "the upstream's head claims commits of a key that did not sign them; \
             they are set aside, and what this branch holds of that key is kept"
        );
        let mut believed: Context = theirs
            .context
            .iter()
            .filter(|(origin, _)| doubted.iter().all(|(doubted, _)| doubted != *origin))
            .map(|(origin, watermark)| (*origin, *watermark))
            .collect();
        for (origin, settled) in doubted {
            if let Some(settled) = settled {
                believed.set(origin, settled);
            }
        }
        Ok(Some(Arc::new(believed)))
    }

    /// Whether the upstream's tree holds the record of `version`, signed by
    /// the key it names. A writer without the key cannot make one, though it
    /// can copy one that was published.
    async fn signed(
        &self,
        version: &Version,
        store: &dyn TreeEnv,
    ) -> Result<bool, DialogCorpusError> {
        let history = TreeHistory::new(self.theirs.tree.clone(), store);
        match history.revision_record(version).await {
            Ok(record) => Ok(record.is_some()),
            Err(DialogCorpusError::InvalidSignature(_) | DialogCorpusError::InvalidValue(_)) => {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// The versions within `contested` that wrote a claim one side holds and
    /// the other lacks.
    async fn differing<Env: ResolveEnv>(
        &self,
        contested: &[Contested],
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<BTreeSet<Version>, DialogCorpusError> {
        let scope: Vec<_> = contested
            .iter()
            .map(|contested| {
                let settled = contested.settled.map(|settled| settled.edition);
                merge::written_scope(&contested.origin, settled, contested.last)
            })
            .collect();
        let ours = aligned(branch, self.ours.tree.clone(), store, env).await?;
        let theirs = aligned(branch, self.theirs.tree.clone(), store, env).await?;
        let changes =
            ours.differentiate_within_with(&theirs, &scope, &store, &store, Prefetch::Eager);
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
        alone.iter().map(history_key_version).collect()
    }

    /// What the base holds of `origin`, if it holds any.
    async fn settled(
        &self,
        branch: &Branch,
        origin: &Origin,
        store: &dyn TreeEnv,
    ) -> Result<Option<Watermark>, DialogCorpusError> {
        let Some((tree, version)) = &self.base else {
            return Ok(None);
        };
        if let Some(version) = version {
            if let Some(context) = branch.contexts().cached(version).await {
                return Ok(context.get(origin).copied());
            }
            if version.origin == *origin {
                // The count only weighs which side of a merge is smaller, and
                // it is at most this.
                return Ok(Some(Watermark {
                    edition: version.edition,
                    count: version.edition.successor().value(),
                }));
            }
        }
        region_entry(tree, origin, &store).await
    }
}
