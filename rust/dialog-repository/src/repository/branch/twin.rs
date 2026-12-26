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
use std::future::ready;
use std::sync::Arc;

use dialog_corpus::history::{
    Context, Edition, History as _, Origin, TreeHistory, Version, Watermark, context_in,
};
use dialog_corpus::{
    COVERAGE_KEY_TAG, Datum, DialogCorpusError, HISTORY_KEY_TAG, Key, State, history_key_version,
    merge,
};
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_search_tree::{Change, Differential, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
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
    /// The sync base: its tree, the version of the head that held it when
    /// that is known, and what was not believed of that head.
    pub(super) base: Option<(Index, Option<Version>, Option<Doubts>)>,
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

/// What another writer's head claims of keys that did not sign it: for each
/// line, the last edition the base holds, past which the claim is doubted.
///
/// They hold for as long as that head is a sync base (see `Bases`): its tree
/// goes on claiming what it claims, and a later pull that took its word would
/// drop what this one kept.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Doubts {
    lines: Vec<(Origin, Option<Watermark>)>,
}

impl Doubts {
    /// What a head that says `claimed` is taken to have seen.
    pub(super) fn believed(&self, claimed: &Context) -> Context {
        let mut believed: Context = claimed
            .iter()
            .filter(|(origin, _)| self.lines.iter().all(|(doubted, _)| doubted != *origin))
            .map(|(origin, watermark)| (*origin, *watermark))
            .collect();
        for (origin, settled) in &self.lines {
            if let Some(settled) = settled {
                believed.set(*origin, *settled);
            }
        }
        believed
    }

    /// Whether `version` is one the head has only its own word for.
    fn doubts(&self, version: &Version) -> bool {
        self.lines.iter().any(|(origin, settled)| {
            *origin == version.origin
                && settled.is_none_or(|settled| settled.edition < version.edition)
        })
    }

    /// `changes`, which the head brings, without what it says under a doubted
    /// version: else this replica's own head would carry it to the others.
    pub(super) fn screen(
        self,
        changes: impl Differential<Key, State<Datum>>,
    ) -> impl Differential<Key, State<Datum>> {
        changes.try_filter_map(move |change| ready(Ok(self.keep(change))))
    }

    fn keep(&self, change: Change<Key, State<Datum>>) -> Option<Change<Key, State<Datum>>> {
        let Change::Add(mut entry) = change else {
            return Some(change);
        };
        if matches!(
            entry.key.as_ref().first(),
            Some(&HISTORY_KEY_TAG | &COVERAGE_KEY_TAG)
        ) {
            let recorded = history_key_version(&entry.key);
            let doubted = recorded.is_ok_and(|version| self.doubts(&version));
            return (!doubted).then_some(Change::Add(entry));
        }
        if let State::Added(datum) = &entry.value {
            let doubted: Vec<Version> = datum
                .versions()
                .filter(|version| self.doubts(version))
                .copied()
                .collect();
            if !doubted.is_empty() {
                entry.value = State::Added(datum.retire_covered(&doubted)?);
            }
        }
        Some(Change::Add(entry))
    }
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
    /// version, of any writer both have seen.
    ///
    /// Answered from the contexts of the two and of the base, reading neither
    /// head's tree, unless both have seen revisions of a writer past the ones
    /// the base holds. While a key has one writer that takes a second way for
    /// its commits to reach the upstream, or a sync whose base was not
    /// recorded.
    ///
    /// Another writer's head can claim commits of a key that did not sign
    /// them, and that must not stop the pull. When it does, this is what not
    /// to believe of it. `None` when the two sides agree.
    pub(super) async fn refuse<Env: ResolveEnv>(
        &self,
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<Option<Doubts>, PullError> {
        let (ours, theirs) = (&self.ours, &self.theirs);
        let shared: Vec<_> = ours
            .context
            .iter()
            .filter_map(|(origin, our)| {
                let their = theirs.context.get(origin)?;
                Some((*origin, our.edition.min(their.edition)))
            })
            .collect();
        // Of our own line nobody has seen more than we have, unless we were
        // set back to an older state. Taken at its word, such a claim would
        // count what we write next as seen.
        let authority = Identify.perform(env).await?;
        let line = branch_of(branch.of(), authority.profile(), branch.name());
        let own = origin_of(&line, &authority.did());
        let beyond = theirs.context.get(&own).filter(|claimed| {
            let ours = ours.context.get(&own);
            ours.is_none_or(|ours| ours.edition < claimed.edition)
        });
        let invented = match beyond {
            Some(claimed) if theirs.head.origin() != own => {
                let last = Version::new(own, claimed.edition);
                !self.signed(&last, store).await?
            }
            _ => false,
        };
        if shared.is_empty() && !invented {
            return Ok(None);
        }
        let settled = self.settled(branch, &shared, store).await?;
        let contested: Vec<_> = shared
            .into_iter()
            .map(|(origin, last)| Contested {
                origin,
                settled: settled.get(&origin).copied(),
                last,
            })
            .filter(|Contested { settled, last, .. }| {
                settled.is_none_or(|settled| settled.edition < *last)
            })
            .collect();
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
            // The last commit it claims is one it holds, where it tells the
            // truth. That one can stand past every commit both claim: a twin
            // that took a longer history over writes on from there.
            let claimed = theirs.context.get(&origin).map(|claimed| claimed.edition);
            let last = Version::new(origin, last);
            let claimed = claimed.map(|edition| Version::new(origin, edition));
            let records = [claimed.as_ref(), Some(&last), first];
            let records = records.into_iter().flatten();
            let signed = theirs.head.origin() == origin
                || try_join_all(records.map(|version| self.signed(version, store)))
                    .await?
                    .contains(&true);
            if signed {
                return Err(raced(branch, &ours.head, &theirs.head));
            }
            doubted.push((origin, settled));
        }
        if invented && doubted.iter().all(|(origin, _)| *origin != own) {
            doubted.push((own, ours.context.get(&own).copied()));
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
        Ok(Some(Doubts { lines: doubted }))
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

    /// What the base holds of the writers `shared` names, and maybe of
    /// others.
    async fn settled(
        &self,
        branch: &Branch,
        shared: &[(Origin, Edition)],
        store: &dyn TreeEnv,
    ) -> Result<Context, DialogCorpusError> {
        let Some((tree, version, doubts)) = &self.base else {
            return Ok(Context::new());
        };
        let believed = |context: Context| match doubts {
            Some(doubts) => doubts.believed(&context),
            None => context,
        };
        let Some(version) = version else {
            return Ok(believed(context_in(tree, &store).await?));
        };
        if let Some(context) = branch.contexts().cached(version).await {
            return Ok(believed(Context::clone(&context)));
        }
        let mut context = match shared {
            [(origin, _)] if *origin == version.origin => Context::new(),
            _ => context_in(tree, &store).await?,
        };
        // The region holds where the head's own chain began. The count only
        // weighs which side of a merge is smaller, and it is at most this.
        context.set(
            version.origin,
            Watermark {
                edition: version.edition,
                count: version.edition.successor().value(),
            },
        );
        Ok(believed(context))
    }
}
