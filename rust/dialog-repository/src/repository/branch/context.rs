//! The full causal context of a head, wherever it is written down.
//!
//! A head minted since the context region existed carries no context: its
//! tree's region holds it, exact for every origin except the head's own,
//! which the head derives from its edition. A head minted before carried
//! its whole context inline, and one minted before that carried nothing.
//! Every gate a commit or a merge runs on a head's context needs the whole
//! map, so this resolves it once per head, from the branch's memo when it
//! can, and remembers it there.

use dialog_corpus::tree::CorpusNode;
use dialog_search_tree::nodes;
use std::sync::Arc;

use dialog_capability::{Provider, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{ConditionalSend, ConditionalSync, Holds};
use dialog_corpus::history::{
    Context, ContextCache, Held, History, Origin, RevisionRecord, TreeHistory, Version, Watermark,
    context_of, region_entry, region_in, region_writes,
};
use dialog_corpus::merge::history_scope;
use dialog_corpus::{Datum, DialogCorpusError, Key, State, context_entry, context_key};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_search_tree::{Cache, Change, Prefetch, Wanted};
use futures_util::future::join;
use futures_util::{StreamExt as _, pin_mut};
use tracing::warn;

use crate::repository::archive::TreeEnv;
use crate::repository::branch::dropped::Dropped;
use crate::{Index, Revision, Upstream};

#[cfg(test)]
use crate::repository::source::Live;
#[cfg(test)]
use dialog_corpus::history::context_in;

/// The full context of a head, and where it was read.
#[derive(Clone)]
pub(crate) struct Known {
    /// The context.
    pub(crate) context: Arc<Context>,
    /// Whether the head publishes it. Otherwise what the head keeps in its
    /// tree's region is not what any head writes, and the context is worked
    /// out from its records: a tree minted from that one starts from its
    /// repair (see [`repaired`](super::repair::repaired)).
    pub(crate) sound: bool,
    /// Whether it is all the head has seen. Otherwise the records did not lead
    /// to the end of the ancestry, and a writer may be left out that the head
    /// had seen (see [`recalled`]).
    pub(crate) told: bool,
}

/// Whose head a context is read of.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Whose {
    /// This replica's. It may be one another replica minted, adopted by its
    /// root with its context unread, and the branch must go on from it.
    Ours,
    /// A remote's, which can be set aside.
    Theirs,
}

impl Whose {
    /// Whose head `upstream` has. A branch of this replica is not set aside:
    /// it goes on from its head as this one does from its own, by the same
    /// records.
    pub(crate) fn of(upstream: &Upstream) -> Self {
        match upstream {
            Upstream::Local { .. } => Self::Ours,
            _ => Self::Theirs,
        }
    }
}

/// The full context `head` publishes, or `None` for a head minted before
/// heads carried one.
///
/// Answered from `contexts` when remembered. A head carrying its whole
/// context inline (one minted before the region) is taken as it is, at no
/// read. Otherwise the head's tree (a root in `catalog`) has its context
/// region read through `store` (see [`region_context`]). A context the head
/// publishes is remembered under the head's version. One worked out from its
/// records is not, so that whoever builds on the head learns that its region
/// does not hold it.
pub(crate) async fn published_context<S>(
    head: &Revision,
    whose: Whose,
    contexts: &ContextCache,
    subject: &Subject,
    store: &S,
) -> Result<Option<Known>, DialogCorpusError>
where
    S: Provider<ArchiveLoad>
        + ConditionalSend
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync
        + Clone,
{
    let version = head.version();
    if let Some(context) = contexts.cached(&version).await {
        return Ok(Some(Known {
            context,
            sound: true,
            told: true,
        }));
    }
    let known = match head.inline_context() {
        Some(context) => Known {
            context: Arc::new(context.clone().believed_of(head.edition)),
            sound: true,
            told: true,
        },
        None if !head.region => return Ok(None),
        None => {
            let tree = Index::at(subject.clone(), NodeHash::from(*head.tree.hash()));
            region_context(head, whose, &tree, store).await?
        }
    };
    if known.sound {
        contexts.insert(version, known.context.clone());
    }
    Ok(Some(known))
}

/// The full context of `head`, from the region of `tree`, its tree: its root
/// plus the few leaves the clustered region occupies, and the head's own
/// entry derived from its edition ([`Revision::context_from_region`]).
///
/// A region no head minted says nothing that can be relied on. The records
/// in the same tree do: each is signed by its writer and names its parents,
/// so the context is worked out from them, as for a head minted before heads
/// carried one. That reads one record for each revision of the ancestry.
///
/// Where the ancestry cannot be followed to its end, the records say less
/// than the head has seen, and a merge by them could bring back what was
/// retracted. `Whose::Theirs` is then refused as
/// [`DialogCorpusError::MalformedContext`], or as
/// [`DialogCorpusError::OtherRelease`] where one of the records is another
/// release's, which may tell. `Whose::Ours` cannot be refused,
/// or the branch would never merge again: it goes by the records there are,
/// and the entries of the region that read.
pub(crate) async fn region_context<S>(
    head: &Revision,
    whose: Whose,
    tree: &Index,
    store: &S,
) -> Result<Known, DialogCorpusError>
where
    S: Provider<ArchiveLoad>
        + ConditionalSend
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync
        + Clone,
{
    let region = region_in(tree, store).await?;
    let entries = region.context;
    let malformed = match region.malformed.into_iter().next() {
        Some((_, error)) => error,
        None => match head.context_from_region(entries.clone()) {
            Ok(context) => {
                return Ok(Known {
                    context: Arc::new(context),
                    sound: true,
                    told: true,
                });
            }
            Err(error) => error.to_string(),
        },
    };
    warn!(
        head = %head.version(),
        issuer = %head.issuer,
        error = %malformed,
        "a head's context is malformed; it is worked out from the revision records"
    );
    let history = TreeHistory::new(tree.clone(), store.clone());
    let (mut context, unknown) = match context_of(&head.version(), &history).await {
        Ok(walked) => {
            let (context, missing) = walked.into_parts();
            let hostile = context
                .iter()
                .any(|(_, watermark)| watermark.check().is_err());
            match hostile {
                true => (Context::new(), true),
                false => (context, !missing.is_empty()),
            }
        }
        // The release that wrote the record may tell what the head has seen.
        // It is refused until this one can, not set aside as damaged.
        Err(error @ DialogCorpusError::OtherRelease(_)) if whose == Whose::Theirs => {
            return Err(error);
        }
        Err(
            DialogCorpusError::InvalidSignature(_)
            | DialogCorpusError::InvalidValue(_)
            | DialogCorpusError::InvalidKey(_)
            | DialogCorpusError::OtherRelease(_),
        ) => (Context::new(), true),
        Err(error) => return Err(error),
    };
    if unknown {
        if whose == Whose::Theirs {
            return Err(DialogCorpusError::MalformedContext(format!(
                "{malformed}, and its records do not say what it has seen"
            )));
        }
        context.merge(&entries.believed_of(head.edition));
        if !context.observes(&head.version()) {
            context.record(head.version());
        }
    }
    Ok(Known {
        context: Arc::new(context),
        sound: false,
        told: !unknown,
    })
}

/// Whether `theirs` is a rival of `head`: another revision minted under
/// `head`'s own version, over a different tree.
///
/// A version names one revision only while its origin acts as one
/// sequential writer. Two replicas writing with one key on one branch
/// share an origin, and when both build on the same head each mints the
/// next edition of it over its own tree (#705). Nothing keyed by version
/// can tell those two apart: every context that holds one claims the
/// other, so the gates that answer "has seen" from versions would take
/// either head as holding the other's write, and a pull would keep it
/// unmerged and a push replace it. Two revisions of one version over one
/// tree are one revision (the head signature is deterministic over the
/// same fields), so the tree tells them apart.
///
/// Compared from the heads in hand, the edition first: no read, no hash.
/// Two such replicas at unequal editions are told apart by what their heads
/// hold (see [`twin`](super::twin)).
pub(crate) fn rival(head: &Revision, theirs: &Revision) -> bool {
    head.edition == theirs.edition
        && head.tree != theirs.tree
        && head.issuer == theirs.issuer
        && head.branch == theirs.branch
}

/// Whether `head` has seen `version`, answered as cheaply as the head's
/// shape allows, or `None` where only its full context answers: for a head
/// minted before heads carried a context, and one whose entry is malformed.
///
/// A version does not tell two revisions minted under it apart, so a
/// caller holding the other head checks it is not a [`rival`] first, and
/// one that keeps or adopts a head by the answer that the two are not of two
/// writers under one key (see [`twin`](super::twin)).
///
/// A head's context holds its own version and is closed under ancestry,
/// so this is also whether the head has seen everything `version`'s head
/// had. The memo answers when it holds the head's context, and so does an
/// inline context. Otherwise, for a version of the head's own origin the
/// editions answer, since an origin's revisions form one chain. For any
/// other origin, the head's record answers when `records` holds it and it
/// names `version` as a parent or a skip link: the head built on it, as a
/// commit on another origin's head does, and a pull of that same head
/// after it is then answered at no read. Otherwise the region holds the
/// origin's watermark exactly, and one point read of that entry answers
/// (the tree's root and the path to its leaf).
pub(crate) async fn head_observes<S>(
    head: &Revision,
    version: &Version,
    contexts: &ContextCache,
    records: &Cache<Version, RevisionRecord>,
    subject: &Subject,
    store: &S,
) -> Result<Option<bool>, DialogCorpusError>
where
    S: Provider<ArchiveLoad>
        + ConditionalSend
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync
        + Clone,
{
    if let Some(context) = contexts.cached(&head.version()).await {
        return Ok(Some(context.observes(version)));
    }
    if let Some(context) = head.inline_context() {
        return Ok(Some(
            version.edition <= head.edition && context.observes(version),
        ));
    }
    if !head.region {
        return Ok(None);
    }
    if version.origin == head.origin() {
        return Ok(Some(version.edition <= head.edition));
    }
    if records
        .get_cached(&head.version())
        .is_some_and(|record| record.parents.contains(version) || record.skips.contains(version))
    {
        return Ok(Some(true));
    }
    let tree = Index::at(subject.clone(), NodeHash::from(*head.tree.hash()));
    match region_entry(&tree, &version.origin, store).await {
        Ok(watermark) => Ok(Some(watermark.is_some_and(|seen| {
            seen.believed_of(head.edition).edition >= version.edition
        }))),
        Err(DialogCorpusError::MalformedContext(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The full context of `head`, this branch's: the one it publishes (see
/// [`published_context`]), or, for a head minted before heads carried
/// one, the one the O(ancestry) walk over `history` derives.
pub(crate) async fn full_context<S, H>(
    head: &Revision,
    contexts: &ContextCache,
    subject: &Subject,
    store: &S,
    history: &H,
) -> Result<Known, DialogCorpusError>
where
    S: Provider<ArchiveLoad>
        + ConditionalSend
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync
        + Clone,
    H: History,
{
    match published_context(head, Whose::Ours, contexts, subject, store).await? {
        Some(known) => Ok(known),
        None => Ok(Known {
            context: contexts.context_of(&head.version(), history).await?,
            sound: true,
            told: true,
        }),
    }
}

/// `known`, the context of `head`, with the writers that the records of its
/// tree tell of where its ancestry does not.
///
/// Whoever retracted or replaced a claim had seen its writer up to there. A
/// head that leaves that writer out takes the claim for new where another side
/// still holds it, and what was retracted comes back. Only a head whose
/// context is not all [`told`](Known::told) is read for that: the records of
/// its history, once, and the head a merge mints says it all again.
pub(crate) async fn recalled(
    mut known: Known,
    head: &Revision,
    subject: &Subject,
    store: &dyn TreeEnv,
) -> Result<Known, DialogCorpusError> {
    if known.told {
        return Ok(known);
    }
    let tree = Index::at(subject.clone(), NodeHash::from(*head.tree.hash()));
    let records = Box::pin(covering_records(subject, &tree, &known, store)).await?;
    record_covered(Arc::make_mut(&mut known.context), &records, head);
    Ok(known)
}

/// The history records of `tree` that cover a claim, a retraction's or a
/// replacement's, where the head it is of may have seen more than `known`
/// says. None where it says all: nothing is read.
pub(crate) async fn covering_records(
    subject: &Subject,
    tree: &Index,
    known: &Known,
    store: &dyn TreeEnv,
) -> Result<Vec<Change<Key, State<Datum>>>, DialogCorpusError> {
    let mut found = Vec::new();
    if known.sound {
        return Ok(found);
    }
    let empty = Index::empty_in(subject.clone());
    let scope = history_scope();
    let (prefetch, wanted) = (Prefetch::Eager, Wanted::Difference);
    let records = empty.compare_within(tree, &scope, &store, &store, prefetch, wanted);
    pin_mut!(records);
    while let Some(change) = records.next().await {
        let change = change?;
        if !covered_by(&change).is_empty() {
            found.push(change);
        }
    }
    Ok(found)
}

/// Record in `context` what `records`, those of `head`'s tree, cover.
pub(crate) fn record_covered(
    context: &mut Context,
    records: &[Change<Key, State<Datum>>],
    head: &Revision,
) {
    for version in records.iter().flat_map(covered_by) {
        // A head has seen nothing of an edition above its own.
        if version.edition <= head.edition {
            context.record(*version);
        }
    }
}

/// The versions of the claims that the record `change` adds covers.
fn covered_by(change: &Change<Key, State<Datum>>) -> &[Version] {
    match change {
        Change::Add(entry) => match &entry.value {
            State::Added(datum) => &datum.supersedes,
            _ => &[],
        },
        _ => &[],
    }
}

/// What a commit needs to know about the head it mints, `version`, built
/// on `parent`: the count it signs, the region entries it writes, and its
/// full context when that came at no read.
pub(crate) struct Successor {
    /// How many of its own origin's revisions the new head's ancestry
    /// holds, itself included.
    pub(crate) count: u64,
    /// The records the new head has to carry, of merges its line dropped:
    /// `count` counts them, and `region` and `context` hold them.
    pub(crate) carried: Vec<RevisionRecord>,
    /// The context region entries the new head's tree must gain.
    pub(crate) region: Vec<(Key, State<Datum>)>,
    /// The new head's full context, for the memo, when the parent's was
    /// in it (or the parent's shape made it free). `None` otherwise: the
    /// first reader that needs it reads the region then.
    pub(crate) context: Option<Arc<Context>>,
}

/// Whether the entry `tree`, the tree of `head`, holds for the head's own
/// origin derives the head ([`Revision::context_from_region`]). Where it does
/// not, the region is one no head writes, and that may be all that says so.
async fn derives_head<S>(
    tree: &Index,
    head: &Revision,
    store: &S,
) -> Result<bool, DialogCorpusError>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Clone
        + ConditionalSync,
{
    match region_entry(tree, &head.origin(), store).await {
        Ok(Some(began)) => {
            let mut region = Context::new();
            region.set(head.origin(), began);
            Ok(head.context_from_region(region).is_ok())
        }
        Ok(None) | Err(DialogCorpusError::MalformedContext(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// What a commit by `origin` on a head whose region is damaged leaves for its
/// own entry: a tombstone, which no head writes. An entry that reads would
/// make the region believed, with whatever writer it leaves out. Leaving the
/// entry out is not enough: the region may hold one for `origin` that derives
/// the new head, as one does that puts `origin` at the edition of the head the
/// commit is on. So the new head reads as damaged too, until a merge mends it
/// (see [`repaired`](super::repair::repaired)).
fn still_damaged(origin: &Origin) -> (Key, State<Datum>) {
    (context_key(origin), State::Removed)
}

/// Read ahead, together, the two entries [`successor`] reads of `parent`'s
/// region for a commit by `origin`, where it reads any: a takeover, of a head
/// whose context is not remembered. They are known before the commit is, and
/// what the commit writes does not turn on them, so nothing has to wait for
/// them. A failure is left for [`successor`] to say.
pub(crate) async fn begin_successor<S>(
    parent: &Revision,
    origin: &Origin,
    contexts: &ContextCache,
    subject: &Subject,
    store: &S,
) where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Clone
        + ConditionalSync,
{
    if parent.region
        && parent.origin() != *origin
        && parent.own_watermark().is_some()
        && contexts.cached(&parent.version()).await.is_none()
    {
        let tree = Index::at(subject.clone(), NodeHash::from(*parent.tree.hash()));
        let _ = join(
            derives_head(&tree, parent, store),
            region_entry(&tree, origin, store),
        )
        .await;
    }
}

/// Work out the [`Successor`] of `parent` minted as `version`, reading as
/// little as the parent's shape allows.
///
/// When the memo holds the parent's full context, or the parent is a head
/// minted before the region (whose tree holds no entries, so the whole map
/// is written once), the successor's context is the parent's plus
/// `version`, and [`region_writes`] decides the entries, as before.
///
/// Otherwise the parent is a region head, and the commit does not
/// materialize its context. If the parent carries its own count:
///
/// - on the parent's own origin the commit writes nothing (the stored
///   entry where the chain began still derives the new head's) and signs
///   the parent's count plus one, at no read;
/// - on another origin's head (a takeover) it writes the two entries whose
///   chains change hands: the parent origin's exact watermark, which the
///   parent carries, and its own, one past what the parent holds of the
///   commit's origin, which one point read of that entry of the parent's
///   region answers. A second, beside it, reads the parent origin's.
///
/// An entry that is replaced is read first, as it may be all that says the
/// region is damaged: the commit then leaves it so ([`still_damaged`]).
///
/// The first point read is the only source of that count. The line cannot know
/// it from its own history: a head it adopts can hold revisions of its
/// origin its own head does not, once the line has been reset to an
/// earlier head, so no record kept on the line is exact for every head it
/// later takes over. The read is one root-to-leaf path of the region,
/// a subset of what materializing the parent's context reads.
///
/// A region head minted before heads carried their count takes the first
/// path: its count is only in its region.
pub(crate) async fn successor<S, H>(
    parent: Option<&Revision>,
    version: Version,
    dropped: &Dropped,
    contexts: &ContextCache,
    subject: &Subject,
    store: &S,
    history: impl FnOnce() -> H,
) -> Result<Successor, DialogCorpusError>
where
    S: Provider<ArchiveLoad>
        + ConditionalSend
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync
        + Clone,
    H: History,
{
    let Some(parent) = parent else {
        let mut context = Context::new();
        let carried = dropped.advance(&mut context, version);
        return Ok(Successor {
            count: 1 + carried.len() as u64,
            carried,
            region: region_writes(version, &context, &[None]),
            context: Some(Arc::new(context)),
        });
    };
    let remembered = contexts.cached(&parent.version()).await;
    if remembered.is_none()
        && parent.region
        && let Some(theirs) = parent.own_watermark()
    {
        if parent.origin() == version.origin {
            let carried = dropped.since(Some(theirs.edition), &version);
            let ours = Watermark {
                edition: version.edition,
                count: theirs.count.saturating_add(1 + carried.len() as u64),
            };
            ours.check()?;
            // The stored entry derives one revision per edition, which the
            // records carried are not.
            let region = match carried.is_empty() {
                true => Vec::new(),
                false => vec![context_entry(&version.origin, &ours)],
            };
            return Ok(Successor {
                count: ours.count,
                carried,
                region,
                context: None,
            });
        }
        let tree = Index::at(subject.clone(), NodeHash::from(*parent.tree.hash()));
        let (sound, held) = join(
            derives_head(&tree, parent, store),
            region_entry(&tree, &version.origin, store),
        )
        .await;
        let sound = sound?;
        let held = match held {
            // The commit writes this entry anew, so what the others hold can
            // wait for the merge that needs them.
            Err(DialogCorpusError::MalformedContext(_)) => {
                full_context(parent, contexts, subject, store, &history())
                    .await?
                    .context
                    .get(&version.origin)
                    .copied()
            }
            held => held?.map(|held| held.believed_of(parent.edition)),
        };
        let carried = dropped.since(held.as_ref().map(|held| held.edition), &version);
        let ours = Watermark {
            edition: version.edition,
            count: held
                .map_or(0, |held| held.count)
                .saturating_add(1 + carried.len() as u64),
        };
        ours.check()?;
        return Ok(Successor {
            count: ours.count,
            carried,
            region: vec![
                context_entry(&parent.origin(), &theirs),
                match sound {
                    true => context_entry(&version.origin, &ours),
                    false => still_damaged(&version.origin),
                },
            ],
            context: None,
        });
    }
    let Known {
        context: before,
        sound,
        ..
    } = match remembered {
        Some(context) => Known {
            context,
            sound: true,
            told: true,
        },
        None => full_context(parent, contexts, subject, store, &history()).await?,
    };
    let mut context = Context::clone(&before);
    let carried = dropped.advance(&mut context, version);
    let mut region = region_writes(version, &context, &[held(parent, &before)]);
    if !sound {
        let own = context_key(&version.origin);
        region.retain(|(key, _)| *key != own);
        region.push(still_damaged(&version.origin));
    }
    Ok(Successor {
        carried,
        count: context.get(&version.origin).map_or(1, |own| own.count),
        region,
        // Not remembered over a region that does not hold it.
        context: sound.then(|| Arc::new(context)),
    })
}

/// The count `head` signs for its own origin, given `context`, its full
/// causal context, which holds the head's own version.
pub(crate) fn own_count(head: &Revision, context: &Context) -> u64 {
    context
        .get(&head.origin())
        .map_or(1, |watermark| watermark.count)
}

/// What `head`'s tree holds in its context region, for deciding the region
/// writes of a tree minted from it (`history::region_writes`), given
/// `context`, the head's full context: `None` for a head minted before the
/// region existed, whose tree holds no entries.
pub(crate) fn held<'a>(head: &Revision, context: &'a Context) -> Option<Held<'a>> {
    head.region.then_some(Held {
        head: head.version(),
        context,
    })
}

/// The full context of `source`'s head, resolved as a commit or a pull
/// resolves it: for tests that assert on a head's context, which the head
/// itself no longer carries.
#[cfg(test)]
pub(crate) async fn head_context<'a, Env>(
    line: impl Into<Live<'a>>,
    env: &Env,
) -> Result<Arc<Context>, DialogCorpusError>
where
    Env: Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync,
{
    let source = line.into().pin();
    let head = source
        .revision()
        .cloned()
        .ok_or_else(|| DialogCorpusError::InvalidKey("the line has no head".into()))?;
    let known = full_context(
        &head,
        &source.contexts(),
        &source.subject(),
        &env,
        &source.history(env),
    )
    .await?;
    Ok(known.context)
}

/// Check what `source`'s head keeps in its tree's context region, as a
/// reader that remembers nothing would: the head carries no context and
/// says its tree holds one, the region read raw and brought up to the head
/// equals the ancestry walk, and so does what the memo holds for the head
/// when it holds anything. Returns the region's raw entries and the walked
/// context, for tests that compare regions across heads.
#[cfg(test)]
pub(crate) async fn region_agrees<'a, Env>(
    line: impl Into<Live<'a>>,
    env: &Env,
    what: &str,
) -> Result<(Context, Context), DialogCorpusError>
where
    Env: Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Holds
        + ConditionalSync,
{
    let source = line.into().pin();
    let head = source
        .revision()
        .cloned()
        .ok_or_else(|| DialogCorpusError::InvalidKey("the line has no head".into()))?;
    assert!(
        head.region && head.context.is_none(),
        "{what}: the head keeps its context in its tree's region"
    );
    let raw = context_in(&source.tree(), &env).await?;
    let read = head.context_from_region(raw.clone())?;
    let walked = context_of(&head.version(), &source.history(env))
        .await?
        .whole()?;
    assert_eq!(
        read, walked,
        "{what}: the region reads as the ancestry walk"
    );
    assert_eq!(
        head.own_watermark().as_ref(),
        walked.get(&head.origin()),
        "{what}: the head carries its own watermark's count"
    );
    if let Some(memo) = source.contexts().cached(&head.version()).await {
        assert_eq!(*memo, walked, "{what}: the memo holds the ancestry walk");
    }
    Ok((raw, walked))
}
