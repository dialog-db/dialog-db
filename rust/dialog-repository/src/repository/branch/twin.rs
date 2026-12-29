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
    Context, Edition, History as _, Origin, TreeHistory, Version, Watermark, context_of as walk,
    region_in,
};
use dialog_corpus::{
    COVERAGE_KEY_TAG, Datum, DialogCorpusError, HISTORY_KEY_TAG, Key, State, history_key_version,
    merge,
};
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_search_tree::{Change, Differential, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::context::{Whose, region_context};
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

    /// What `other`'s head claims to have seen and this side has not, though
    /// this side has seen that head: each writer, as far as this side has seen
    /// it, and as far as `other` claims. A head of the same version is what it
    /// has seen.
    fn mistakes(&self, other: &Self) -> Vec<Unseen> {
        if !self.context.observes(&other.head.version()) {
            return Vec::new();
        }
        (other.context.iter())
            .map(|(origin, claimed)| Unseen {
                origin: *origin,
                seen: self.context.get(origin).map(|seen| seen.edition),
                claimed: claimed.edition,
            })
            .filter(|Unseen { seen, claimed, .. }| seen.is_none_or(|seen| seen < *claimed))
            .collect()
    }

    /// Whether this side's tree holds a signed commit within `unseen`, or has
    /// only its own word for all of it.
    ///
    /// The commit a line ends in is asked for first. A claim that goes past
    /// the writer's last commit has none there, so then every commit that
    /// wrote something within the line is.
    async fn holds(
        &self,
        unseen: &[Unseen],
        store: &dyn TreeEnv,
    ) -> Result<bool, DialogCorpusError> {
        let last = unseen.iter().map(|line| async move {
            let last = Version::new(line.origin, line.claimed);
            self.signed(&last, store).await
        });
        if try_join_all(last).await?.contains(&true) {
            return Ok(true);
        }
        let written = unseen.iter().map(|line| async move {
            let scope = merge::written_scope(&line.origin, line.seen, line.claimed);
            let entries = self.tree.stream_range(scope, &store);
            futures_util::pin_mut!(entries);
            let mut written = BTreeSet::new();
            while let Some(entry) = entries.try_next().await? {
                written.insert(history_key_version(&entry.key)?);
            }
            let signed = written.iter().map(|version| self.signed(version, store));
            Ok::<_, DialogCorpusError>(try_join_all(signed).await?.contains(&true))
        });
        Ok(try_join_all(written).await?.contains(&true))
    }

    /// Whether this side holds commits of the key that mints `last`, the last
    /// commit both sides claim of it, or has only its own word for them.
    /// `differing` is the first one the two do not agree on.
    async fn vouches(
        &self,
        last: &Version,
        differing: Option<&Version>,
        store: &dyn TreeEnv,
    ) -> Result<bool, DialogCorpusError> {
        if self.head.origin() == last.origin {
            return Ok(true);
        }
        // The last commit it claims is one it holds, where it tells the
        // truth. That one can stand past every commit both claim: a twin that
        // took a longer history over writes on from there.
        let claimed = self.context.get(&last.origin);
        let claimed = claimed.map(|claimed| Version::new(last.origin, claimed.edition));
        let records = [claimed.as_ref(), Some(last), differing];
        let records = records.into_iter().flatten();
        let signed = try_join_all(records.map(|version| self.signed(version, store))).await?;
        Ok(signed.contains(&true))
    }

    /// Those of `versions` this side's tree holds no signed record of.
    async fn unsigned(
        &self,
        versions: Vec<Version>,
        store: &dyn TreeEnv,
    ) -> Result<Vec<Version>, DialogCorpusError> {
        #[cfg(test)]
        ASKED.fetch_add(versions.len(), std::sync::atomic::Ordering::SeqCst);
        let signed = versions.iter().map(|version| self.signed(version, store));
        let signed = try_join_all(signed).await?;
        let found = versions.into_iter().zip(signed);
        Ok(found
            .filter(|(_, signed)| !signed)
            .map(|(version, _)| version)
            .collect())
    }

    /// What to believe of this side's own claims of the keys in `lines`, which
    /// it cannot vouch for: what the signed records its head descends from
    /// say, or, where one of a key is missing, what the base held of it.
    ///
    /// The walk is as long as the ancestry. It is taken once for a claim: the
    /// pull that asks goes on to a head that states what it finds.
    pub(super) async fn recorded(
        &self,
        lines: Vec<(Origin, Option<Watermark>)>,
        store: &dyn TreeEnv,
    ) -> Result<Doubts, DialogCorpusError> {
        let history = TreeHistory::new(self.tree.clone(), store);
        let (walked, missing) = match walk(&self.head.version(), &history).await {
            Ok(walked) => walked.into_parts(),
            Err(
                DialogCorpusError::InvalidSignature(_)
                | DialogCorpusError::InvalidValue(_)
                | DialogCorpusError::OtherRelease(_),
            ) => {
                return Ok(Doubts { lines });
            }
            Err(error) => return Err(error),
        };
        let lines = lines.into_iter().map(|(origin, settled)| {
            match missing.iter().any(|version| version.origin == origin) {
                true => (origin, settled),
                false => (origin, walked.get(&origin).copied()),
            }
        });
        Ok(Doubts {
            lines: lines.collect(),
        })
    }

    /// Whether this side's tree holds the record of `version`, signed by the
    /// key it names. A writer without the key cannot make one, though it can
    /// copy one that was published.
    async fn signed(
        &self,
        version: &Version,
        store: &dyn TreeEnv,
    ) -> Result<bool, DialogCorpusError> {
        signed_in(&self.tree, version, store).await
    }
}

/// Commits of one writer that a head claims to have seen and another, which
/// has seen that head, has not.
struct Unseen {
    origin: Origin,
    /// How far the other has seen the writer.
    seen: Option<Edition>,
    claimed: Edition,
}

/// The two sides of a pull, which may have been written by two writers under
/// one key.
pub(super) struct Twins {
    pub(super) ours: Side,
    pub(super) theirs: Side,
    /// The sync base: its tree, the version of the head that held it when
    /// that is known, and what was not believed of that head.
    pub(super) base: Option<(Index, Option<Version>, Option<Doubts>)>,
    /// How far each writer's commits were found signed in our tree by an
    /// earlier pull. A claim that goes no further is not asked about again.
    pub(super) checked: Context,
}

/// Turns the check of claims off, to measure what it costs.
#[cfg(test)]
pub(super) static UNCHECKED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// How many records the check asked for.
#[cfg(test)]
pub(super) static ASKED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Whether the check of claims is made.
pub(super) fn checks() -> bool {
    #[cfg(test)]
    if UNCHECKED.load(std::sync::atomic::Ordering::SeqCst) {
        return false;
    }
    true
}

/// Whether the tree of a head that claims `version` holds its record, signed
/// by the key it names (#1890).
pub(super) async fn signed_in(
    tree: &Index,
    version: &Version,
    store: &dyn TreeEnv,
) -> Result<bool, DialogCorpusError> {
    let history = TreeHistory::new(tree.clone(), store);
    match history.revision_record(version).await {
        Ok(record) => Ok(record.is_some()),
        Err(
            DialogCorpusError::InvalidSignature(_)
            | DialogCorpusError::InvalidValue(_)
            | DialogCorpusError::OtherRelease(_),
        ) => Ok(false),
        Err(error) => Err(error),
    }
}

/// The context `head` publishes, read from the head itself.
///
/// The branch's memo is keyed by version, so for a head of our own origin it
/// may hold the context of ours. This neither asks it nor adds to it.
/// `None` for a head minted before heads carried a context.
pub(super) async fn context_of(
    head: &Revision,
    whose: Whose,
    tree: &Index,
    store: &dyn TreeEnv,
) -> Result<Option<Context>, DialogCorpusError> {
    if let Some(context) = head.inline_context() {
        return Ok(Some(context.clone().believed_of(head.edition)));
    }
    if !head.region {
        return Ok(None);
    }
    let known = region_context(head, whose, tree, &store).await?;
    Ok(Some(Arc::unwrap_or_clone(known.context)))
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

/// What a pull does not believe of either side.
#[derive(Clone, Default)]
pub(super) struct Doubted {
    /// Of this replica's own head: it took a claim over with the head of a
    /// peer it built on.
    pub(super) ours: Option<Doubts>,
    /// Of the upstream's.
    pub(super) theirs: Option<Doubts>,
}

impl Doubts {
    /// `first`, and what `second` says of keys that `first` does not name.
    fn either(first: Option<Self>, second: Option<Self>) -> Option<Self> {
        let (Some(mut first), Some(second)) = (first.clone(), second.clone()) else {
            return first.or(second);
        };
        for (origin, settled) in second.lines {
            if first.lines.iter().all(|(named, _)| *named != origin) {
                first.lines.push((origin, settled));
            }
        }
        Some(first)
    }

    /// `believed`, without the lines doubted: what this replica's tree can be
    /// relied on to state as it is.
    pub(super) fn stated(&self, believed: &Context) -> Context {
        believed
            .iter()
            .filter(|(origin, _)| self.lines.iter().all(|(doubted, _)| doubted != *origin))
            .map(|(origin, watermark)| (*origin, *watermark))
            .collect()
    }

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
    /// to believe of it. Our own head can have taken such a claim over, and
    /// then the key's own commits are what tells: the claim gives way to
    /// them. `None` when the two sides agree.
    ///
    /// Beside that, each claim that goes past what was `checked` is held
    /// against the tree of the head that makes it (see [`unfounded`]).
    ///
    /// [`unfounded`]: Self::unfounded
    pub(super) async fn refuse<Env: ResolveEnv>(
        &self,
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<Option<Doubted>, PullError> {
        let (twins, claims) = try_join(
            Box::pin(self.twins(branch, store, env)),
            Box::pin(async { Ok(self.unfounded(store).await?) }),
        )
        .await?;
        Ok(match (twins, claims) {
            (None, claims) => claims,
            (twins, None) => twins,
            (Some(twins), Some(claims)) => Some(Doubted {
                ours: Doubts::either(claims.ours, twins.ours),
                theirs: Doubts::either(claims.theirs, twins.theirs),
            }),
        })
    }

    /// What either head claims of a writer past the last commit of theirs its
    /// tree holds a signed record of (#1890).
    ///
    /// The head that mints a revision vouches for it, and so does the record
    /// of the last revision claimed: one read of a point for each writer whose
    /// claim moved, all asked for together. Only for a claim without one is the
    /// head's ancestry walked, which says how far it goes.
    async fn unfounded(&self, store: &dyn TreeEnv) -> Result<Option<Doubted>, DialogCorpusError> {
        if !checks() {
            return Ok(None);
        }
        let open = |side: &Side| -> Vec<Version> {
            (side.context.iter())
                .filter(|(origin, _)| **origin != side.head.origin())
                .map(|(origin, claimed)| Version::new(*origin, claimed.edition))
                .filter(|version| !self.checked.observes(version))
                .collect()
        };
        let ours = open(&self.ours);
        // What both claim is asked of ours first: one record tells for both.
        let (shared, theirs): (Vec<_>, Vec<_>) =
            (open(&self.theirs).into_iter()).partition(|version| ours.contains(version));
        let (mut ours, theirs) = try_join(
            self.ours.unsigned(ours, store),
            self.theirs.unsigned(theirs, store),
        )
        .await?;
        let shared = shared.into_iter().filter(|version| ours.contains(version));
        let mut theirs = theirs;
        theirs.extend(self.theirs.unsigned(shared.collect(), store).await?);
        if ours.is_empty() && theirs.is_empty() {
            return Ok(None);
        }
        warn!(
            ?ours,
            ?theirs,
            "a head claims commits it holds no signed record of"
        );
        let lines = |versions: &mut Vec<Version>| -> Vec<_> {
            (versions.drain(..))
                .map(|version| (version.origin, self.checked.get(&version.origin).copied()))
                .collect()
        };
        let (ours, theirs) = (lines(&mut ours), lines(&mut theirs));
        let recorded = async |side: &Side, lines: Vec<_>| match lines.is_empty() {
            true => Ok(None),
            false => side.recorded(lines, store).await.map(Some),
        };
        let (ours, theirs) = try_join(
            Box::pin(recorded(&self.ours, ours)),
            Box::pin(recorded(&self.theirs, theirs)),
        )
        .await?;
        Ok(Some(Doubted { ours, theirs }))
    }

    /// The commits of one writer the two sides disagree on (see
    /// [`refuse`](Self::refuse)).
    pub(super) async fn twins<Env: ResolveEnv>(
        &self,
        branch: &Branch,
        store: &dyn TreeEnv,
        env: &Env,
    ) -> Result<Option<Doubted>, PullError> {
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
                !theirs.signed(&last, store).await?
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
        let mut ours_doubted = Vec::new();
        for Contested {
            origin,
            settled,
            last,
        } in contested
        {
            let unseen = |side: &Side, other: &Side| match side.head.origin() == origin {
                true => other.mistakes(side),
                false => Vec::new(),
            };
            let (ours_unseen, theirs_unseen) = (unseen(ours, theirs), unseen(theirs, ours));
            let first = differing.iter().find(|version| version.origin == origin);
            if first.is_none() && ours_unseen.is_empty() && theirs_unseen.is_empty() {
                continue;
            }
            let last = Version::new(origin, last);
            let (ours_signed, theirs_signed) = try_join(
                ours.vouches(&last, first, store),
                theirs.vouches(&last, first, store),
            )
            .await?;
            if ours_signed && theirs_signed {
                // One history can have seen a head and lack what that head
                // claims and holds no commit of (#1968): a merge takes no such
                // claim over, and a head that carried one gives it up once
                // the writer's own commits show it to be false.
                if first.is_none() {
                    let held = try_join(
                        ours.holds(&ours_unseen, store),
                        theirs.holds(&theirs_unseen, store),
                    );
                    if held.await? == (false, false) {
                        continue;
                    }
                }
                return Err(raced(branch, &ours.head, &theirs.head));
            }
            if !ours_signed {
                ours_doubted.push((origin, settled));
            }
            if !theirs_signed {
                doubted.push((origin, settled));
            }
        }
        if invented && doubted.iter().all(|(origin, _)| *origin != own) {
            doubted.push((own, ours.context.get(&own).copied()));
        }
        let ours = match ours_doubted.is_empty() {
            true => None,
            false => Some(Box::pin(ours.recorded(ours_doubted, store)).await?),
        };
        if doubted.is_empty() {
            return Ok(ours.map(|doubts| Doubted {
                ours: Some(doubts),
                theirs: None,
            }));
        }

        warn!(
            branch = branch.name(),
            head = %theirs.head.version(),
            issuer = %theirs.head.issuer,
            "the upstream's head claims commits of a key that did not sign them; \
             they are set aside, and what this branch holds of that key is kept"
        );
        Ok(Some(Doubted {
            ours,
            theirs: Some(Doubts { lines: doubted }),
        }))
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
    /// others. An entry that does not read is left out: more is then compared
    /// than has to be.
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
            return Ok(believed(region_in(tree, &store).await?.context));
        };
        if let Some(context) = branch.contexts().cached(version).await {
            return Ok(believed(Context::clone(&context)));
        }
        let mut context = match shared {
            [(origin, _)] if *origin == version.origin => Context::new(),
            _ => {
                let region = region_in(tree, &store).await?;
                region.context.believed_of(version.edition)
            }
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
