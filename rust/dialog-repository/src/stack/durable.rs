//! Durable layers: trees the primary points at.
//!
//! A durable layer, `memory:<name>`, has no head of its own. The primary
//! holds two facts of the layer's entity, written together under `last`
//! (see [`Pointer`]): `dialog.branch/revision`, the entity of the
//! revision the layer stands at, and `dialog.branch/tree`, that
//! revision's tree. The layer is at that tree, read through a line that
//! names no head ([`Snapshot::detached`]), and a dispatch that writes
//! into it mints the next tree on that line and names it in the same
//! commit of the primary.
//!
//! A pointer names a revision by its entity, which no revision can be
//! read back from, so the tree fact is what finds the layer's tree. The
//! revision itself, which a commit on the layer builds on, is read out
//! of that tree: every revision a commit mints records itself in its own
//! tree, at its entity ([`RevisionRecord`]), and the record holds all a
//! head states but the tree root, the head's format fields and its
//! signature. The tree root is the pointer's; a layer's head is never
//! published, so it needs no signature; and the format level that gates
//! reading the layer is the primary's, whose head is checked before the
//! pointer is read (see [`revision_from`]).
//!
//! When two replicas each moved a layer, a pull leaves the primary's
//! pointer cells holding both claims. [`merge`] then merges the two
//! revisions as a branch pull merges two heads, through the same
//! integrate and the same merge record: every claim keeps the version
//! that wrote it, a contested single-valued cell elects by edition and
//! then the tie-break whoever merges, and the merged revision descends
//! from both, so a second round changes nothing.
//!
//! A replica never retracts or supersedes a claim whose tree it has not
//! read. The layer stands at its newest claim, the one `last` elects,
//! and at no older one. When this replica cannot read that claim
//! (content that does not read, or a tree it does not hold and cannot
//! fetch now, [`read_claim`]), the layer is reported and held as
//! blocked ([`Pinned::blocked`]): a read that takes it fails, naming the
//! layer and the block, as a read of a branch missing a block does, and
//! so does a write into it, until the claim reads. The stack opens, and
//! every other layer answers. An older claim it cannot read, under a
//! newest one it reads, is reported and left as it is: a write builds
//! on the newest claim merged with every other the replica reads, and
//! its pointer is written beside the unread claim ([`point`]), on a line
//! named for it ([`Durables::lineage`]). Whichever replica reads both
//! claims merges them, this one included once it can.
//!
//! A claim reads when every read the stack makes of its tree on its own
//! account reads: the revision's record, as the claims are resolved; the
//! declarations the tree holds, once a tree ([`Durables::read_held`]);
//! the rule triggers a dispatch looks up in it, once a head
//! (`probe_lines`, which a commit runs before it reads the layers and a
//! sync before it merges them); what a write into the layer settles
//! against and mints along; and what a merge reads of it
//! ([`merge_claims`]). A tree whose root reads and whose block further
//! down does not, at one of those reads, is held as a tree that does not
//! read through ([`Durables::fault`]): its claims are unread claims from
//! then until the next sync or the next open reads them again. No tree
//! is walked to find this out: each of those reads is one the stack
//! makes anyway.
//!
//! Where only a commit missed a block, one of the rule triggers or one an
//! effect's own read asks for, the commits go on without the layer and a
//! query still reads it ([`Durables::lacks`]). Such a tree, and one whose
//! declarations were missing, is asked for again in the local archive as the
//! stack is next used ([`Durables::mended`]), so blocks that arrive by any way
//! make the layer whole again with no sync.
//!
//! A range a rule's body reads, as a commit evaluates it, is not one of
//! those reads, and the commit that meets a block missing under it
//! fails, unless the rule can wait (`stack/waiting.rs`). The block is then
//! laid to the tree that names it ([`Durables::blame`]), and the error names
//! the layer and the block. A range only a query reads fails that query with
//! the range's error. After either, the claim stands.
//!
//! A write that cannot read through the tree it builds on, when it
//! asserts, takes that tree and every claim it was merged from as not
//! reading through, for itself alone ([`Finds`]), and is made again: the
//! layer's newest claim is then one of them, and the write is refused with
//! `CommitError::LayerUnread`, naming the layer and the block, and
//! writes nothing. It is never built on an older claim or beside the
//! newest. The stack does not hold the tree for it: a write reads blocks
//! that no read needs, so what the layer answered before the refused write
//! it answers after it, and a write made again asks for the block again.
//! When it retracts, it
//! fails with `CommitError::RetractionUnread`, naming the block, and
//! writes nothing: a tree built beside another holds no retraction of
//! what that one holds, so the retraction would take nothing out and the
//! fact would be back at the next merge. The tree is not held as one
//! that does not read through, so every run of the commit meets the same
//! read and fails alike until the block reads; it is not the signal to
//! run the commit again. A retraction of a fact the tree it builds on
//! does not hold, minted beside a claim it cannot read through that may
//! hold the fact, fails the same way.
//!
//! What is not a claim this replica cannot read is its own storage
//! failing: a read the local archive could not answer, or bytes it holds
//! that are not the block they are stored as. Both fail the read
//! ([`judge`]), whoever wrote the claim: the first may answer when asked
//! again, and the second is damage to what this replica holds, which
//! reading the layer as empty would hide.

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::mem::take;
use std::ops::{Deref, RangeInclusive};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use base58::{FromBase58 as _, ToBase58 as _};
use dialog_capability::access::AuthorizationFailure;
use dialog_capability::{Command, Did, Provider, Resume, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSync;
use dialog_corpus::history::{
    CausalityCache, Context, ContextCache, Edition, REVISION_ATTRIBUTE, RevisionRecord,
    TreeHistory, Version, novelty,
};
use dialog_corpus::merge::{screen_history, unacquainted};
use dialog_corpus::tree::{CorpusNode, WriteScope, fetch_spilled};
use dialog_corpus::{
    ArchiveDelta, AttributeKey, AttributeKeyPart, Cardinality, Changes, DialogCorpusError, Entity,
    EntityKey, EntityKeyPart, Fact, Index, Key, KeyViewConstruct, KeyViewMut as _, Relation,
    Selector, State, Statement as _, Update as _, Value, ValueKey, make_reference,
};
use dialog_corpus::{FetchBudget, Preload, PreloadQueue, PreloadRequest, Speculation};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, OperatorExt as _};
use dialog_effects::blob::{Import as BlobImport, Load as BlobLoad, Read as BlobRead};
use dialog_effects::memory::Resolve;
use dialog_query::rule::statement::{on_attr, reads_attr};
use dialog_search_tree::{DialogSearchTreeError, NodeBody, NoveltyOp, nodes};
use dialog_storage::DialogStorageError;
use futures_util::future::{join, join_all, try_join};
use futures_util::{StreamExt as _, TryFutureExt as _, stream};
use parking_lot::RwLock;

use dialog_capability::Fork;
use dialog_capability::identity::Fields;

use crate::placement::{
    Pointer, SetAsideLayer, branch_revision_attr, branch_rules_attr, branch_tree_attr,
    layer_type_attr, revision_entity, tree_value,
};
use crate::repository::branch::context::{
    Known, covering_records, full_context, held, record_covered,
};
use crate::repository::branch::induction::{Missed, Missing};
use crate::repository::branch::line::OwnLine;
use crate::repository::branch::repair::repaired;
use crate::repository::branch::session::Erased;
use crate::repository::branch::twin::Doubted;
use crate::repository::source::{Caches, Live, Source, Unreadable, View};
use crate::rules::{source_attr, transient_attr};
use crate::{Branch, CommitError, RemoteSite, Revision, Snapshot, TreeReference, origin_of};
use crate::{Integrated, aligned_in, integrate, persist, record_merge};
use crate::{Mint, Outcome};
use crate::{TreeEnv, erased};

/// A durable layer of a stack as [`Stack::layer`](crate::Stack::layer)
/// hands it out: its name and the revision it stands at, as the stack
/// last read it. The primary, [`MEMORY`](crate::MEMORY), is one too, at
/// its head; a declared `memory:<name>` stands where the primary points
/// it, and at no revision while the primary points it nowhere.
#[derive(Debug, Clone, PartialEq)]
pub struct Durable {
    name: Entity,
    revision: Option<Revision>,
}

impl Durable {
    /// A durable layer named `name`, at `revision`.
    pub(crate) fn new(name: Entity, revision: Option<Revision>) -> Self {
        Self { name, revision }
    }

    /// The layer's name: `memory:` or `memory:<name>`.
    pub fn name(&self) -> &Entity {
        &self.name
    }

    /// The revision the layer stands at, if any.
    pub fn revision(&self) -> Option<&Revision> {
        self.revision.as_ref()
    }
}

/// One claim of a durable layer's pointer, as a primary's tree holds it:
/// the revision entity its `dialog.branch/revision` names and the tree
/// its `dialog.branch/tree` names beside it, written by the same commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pointed {
    /// The entity of the revision the layer stands at.
    pub(crate) revision: Entity,
    /// That revision's tree.
    pub(crate) tree: TreeReference,
    /// The standing of the claim in the cardinality-one election: what
    /// `last` elects the greatest of.
    standing: Option<(Edition, [u8; 32])>,
}

/// The claims of `the` on `of` that `root` holds, each with the versions
/// of the commits that wrote it.
pub(crate) async fn cell(
    archive: &ArchiveScope,
    root: &TreeReference,
    the: &Relation,
    of: &Entity,
    store: &dyn TreeEnv,
) -> Result<Vec<(Value, Vec<Version>)>, DialogCorpusError> {
    Ok(claims(archive, root, the, Some(of), store)
        .await?
        .into_iter()
        .map(|(_, value, versions)| (value, versions))
        .collect())
}

/// The claims of `the` that `root` holds, of `of` alone or, with none,
/// of every entity, each with its entity and the versions of the commits
/// that wrote it: one range of the attribute index, read through `store`.
pub(crate) async fn claims(
    archive: &ArchiveScope,
    root: &TreeReference,
    the: &Relation,
    of: Option<&Entity>,
    store: &dyn TreeEnv,
) -> Result<Vec<(Entity, Value, Vec<Version>)>, DialogCorpusError> {
    let claims = within(archive, root, AttributeKey::claims(the, of), store).await?;
    let claims = claims.into_iter();
    Ok(claims
        .map(|(fact, versions)| (fact.of, fact.is, versions))
        .collect())
}

/// Every fact `root` holds of `of`: one range of the entity index.
pub(crate) async fn facts_of(
    archive: &ArchiveScope,
    root: &TreeReference,
    of: &Entity,
    store: &dyn TreeEnv,
) -> Result<Vec<Fact>, DialogCorpusError> {
    let bound = |key: EntityKey<Key>| key.set_entity(EntityKeyPart::from(of)).into_key();
    let range = bound(<EntityKey<Key> as dialog_corpus::KeyViewConstruct>::min())
        ..=bound(<EntityKey<Key> as dialog_corpus::KeyViewConstruct>::max());
    let held = within(archive, root, range, store).await?;
    Ok(held.into_iter().map(|(fact, _)| fact).collect())
}

/// What `root` holds of `the` on `of`, read in its entity index: where a
/// walk of what changed in that index has read what this asks for.
pub(crate) async fn on_entity(
    archive: &ArchiveScope,
    root: &TreeReference,
    the: &Relation,
    of: &Entity,
    store: &dyn TreeEnv,
) -> Result<Vec<Value>, DialogCorpusError> {
    let bound = |key: EntityKey<Key>| {
        key.set_entity(EntityKeyPart::from(of))
            .set_attribute(AttributeKeyPart::from(the))
            .into_key()
    };
    let range = bound(<EntityKey<Key> as dialog_corpus::KeyViewConstruct>::min())
        ..=bound(<EntityKey<Key> as dialog_corpus::KeyViewConstruct>::max());
    Ok(within(archive, root, range, store)
        .await?
        .into_iter()
        .map(|(fact, _)| fact.is)
        .collect())
}

/// The claims of `root` whose keys lie in `range`, each with the versions of
/// the commits that wrote it.
async fn within(
    archive: &ArchiveScope,
    root: &TreeReference,
    range: RangeInclusive<Key>,
    store: &dyn TreeEnv,
) -> Result<Vec<(Fact, Vec<Version>)>, DialogCorpusError> {
    let tree = Index::at(
        Subject::from(archive.subject().clone()),
        NodeHash::from(*root.hash()),
    );
    let storage = store;
    let entries = tree.stream_range(range, &storage);
    futures_util::pin_mut!(entries);
    let mut claims = Vec::new();
    while let Some(entry) = entries.next().await {
        let entry = entry?;
        if let State::Added(datum) = &entry.value {
            let fact = fetch_spilled(&storage, archive, &entry.key)
                .await
                .and_then(|spilled| Fact::from_key_datum_with_value(&entry.key, datum, spilled));
            let fact = match fact {
                Ok(fact) => fact,
                // A claim this replica cannot read yet points nowhere.
                Err(DialogCorpusError::CorruptEntry(reason)) => {
                    dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                    continue;
                }
                Err(error) => return Err(error),
            };
            claims.push((fact, datum.versions().copied().collect()));
        }
    }
    Ok(claims)
}

/// The standing `versions` bring to the cardinality-one election, as
/// [`FactView::standing`](dialog_corpus::FactView::standing) computes it.
pub(crate) fn standing(versions: &[Version]) -> Option<(Edition, [u8; 32])> {
    versions
        .iter()
        .map(|version| (version.edition, make_reference(version.key_bytes())))
        .max()
}

/// Since when a row of `versions` has held, as
/// [`FactView::first_standing`](dialog_corpus::FactView::first_standing)
/// computes it.
pub(crate) fn first_standing(versions: &[Version]) -> Option<(Edition, [u8; 32])> {
    versions
        .iter()
        .map(|version| (version.edition, make_reference(version.key_bytes())))
        .min()
}

/// Every pointer claim `root`, a primary's tree, holds of `layer`: each
/// `dialog.branch/revision` claim paired with the `dialog.branch/tree`
/// claim the same commit wrote. A claim of one cell with no partner in
/// the other is not a pointer this crate wrote, and is left out.
pub(crate) async fn pointed(
    archive: &ArchiveScope,
    root: &TreeReference,
    layer: &Entity,
    store: &dyn TreeEnv,
) -> Result<Vec<Pointed>, DialogCorpusError> {
    // Neither depends on the other, and what else the tree holds may put
    // them in different blocks, so they are asked for together.
    let (the_revision, the_tree) = (branch_revision_attr(), branch_tree_attr());
    let (revisions, trees) = try_join(
        cell(archive, root, &the_revision, layer, store),
        cell(archive, root, &the_tree, layer, store),
    )
    .await?;
    let mut pointed = Vec::new();
    for (value, versions) in revisions {
        let Value::Entity(revision) = value else {
            continue;
        };
        let partner = trees.iter().find_map(|(tree, written)| {
            let shared = written.iter().any(|version| versions.contains(version));
            match tree {
                Value::String(text) if shared => tree_reference(text),
                _ => None,
            }
        });
        if let Some(tree) = partner {
            pointed.push(Pointed {
                revision,
                tree,
                standing: standing(&versions),
            });
        }
    }
    Ok(pointed)
}

/// What a primary's tree says of one durable layer without the layer being
/// read: the revisions the claims of its pointer name, and those its notes
/// ([`branch_rules_attr`]) name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Noted {
    revisions: BTreeSet<Entity>,
    rules: BTreeSet<Entity>,
    /// Whether a note names something other than a revision, which no
    /// release writes.
    strange: bool,
}

impl Noted {
    /// Whether `now` says that the layer gained and lost no rule since this
    /// was read of it.
    ///
    /// The notes are compared as a set: two replicas that each wrote a rule
    /// leave two, so the merge of their primaries says it by itself. While
    /// the claims of the pointer name two revisions the layer is read at one
    /// of them, which may lack the rule the other wrote, so then the notes
    /// say nothing, before or now.
    pub(crate) fn vouches(&self, now: &Self) -> bool {
        self.rules == now.rules
            && !self.strange
            && !now.strange
            && self.revisions.len() <= 1
            && now.revisions.len() <= 1
            && self.revisions.len() <= now.revisions.len()
    }
}

/// What `root`, a primary's tree, says of each layer it points somewhere or
/// holds a note of ([`Noted`]). Two ranges of the primary's tree, which lie
/// beside each other, whatever the number of layers; no layer is read.
pub(crate) async fn noted(
    archive: &ArchiveScope,
    root: &TreeReference,
    store: &dyn TreeEnv,
) -> Result<HashMap<Entity, Noted>, DialogCorpusError> {
    let (revision, rules) = (branch_revision_attr(), branch_rules_attr());
    let (pointers, notes) = try_join(
        claims(archive, root, &revision, None, store),
        claims(archive, root, &rules, None, store),
    )
    .await?;
    let mut noted: HashMap<Entity, Noted> = HashMap::new();
    for (layer, value, _) in pointers {
        if let Value::Entity(revision) = value {
            noted.entry(layer).or_default().revisions.insert(revision);
        }
    }
    for (layer, value, _) in notes {
        let noted = noted.entry(layer).or_default();
        match value {
            Value::Entity(revision) => {
                noted.rules.insert(revision);
            }
            _ => noted.strange = true,
        }
    }
    Ok(noted)
}

/// Write into `changes` that `revision` wrote or took back a rule of
/// `layer`. It stands for every note this replica read; where the pointer is
/// written beside claims (`apart`, see [`point`]), it is written beside the
/// notes too.
pub(crate) fn note_rules(changes: &mut Changes, layer: &Entity, revision: &Revision, apart: bool) {
    let cardinality = match apart {
        true => Cardinality::Many,
        false => Cardinality::One,
    };
    let revision = revision_entity(revision);
    changes.associate(branch_rules_attr(), layer.clone(), revision, cardinality);
}

/// Read the first of the pointers `root` holds, of whatever layer, so that
/// the block they lie in is held when [`pointed`] asks for a layer's. For a
/// read that has to learn the layers from the same tree first: what else
/// the tree holds may put the two in different blocks, and one would then
/// wait for the other. A failure is left for [`pointed`] to say.
pub(crate) async fn begin_pointed(
    archive: &ArchiveScope,
    root: &TreeReference,
    store: &dyn TreeEnv,
) {
    let tree = Index::at(
        Subject::from(archive.subject().clone()),
        NodeHash::from(*root.hash()),
    );
    let (the_revision, the_tree) = (branch_revision_attr(), branch_tree_attr());
    let first = |the| {
        let (tree, store) = (&tree, &store);
        async move {
            let entries = tree.stream_range(AttributeKey::claims(the, None), store);
            futures_util::pin_mut!(entries);
            let _ = entries.next().await;
        }
    };
    join(first(&the_revision), first(&the_tree)).await;
}

/// The range of the attribute index every `dialog.branch/tree` claim of
/// a tree falls in, whatever layer it is of.
pub(crate) fn pointer_claims() -> RangeInclusive<Key> {
    let the = branch_tree_attr();
    let start = <AttributeKey<Key> as dialog_corpus::KeyViewConstruct>::min()
        .set_attribute(AttributeKeyPart::from(&the))
        .into_key();
    let end = <AttributeKey<Key> as dialog_corpus::KeyViewConstruct>::max()
        .set_attribute(AttributeKeyPart::from(&the))
        .into_key();
    start..=end
}

/// The layer and the tree `key` and `value`, an entry of the attribute
/// index within [`pointer_claims`], claim: `None` for an entry that
/// asserts nothing, or one that does not read as a pointer's tree, which
/// names no tree this crate wrote.
pub(crate) async fn pointer_claim(
    archive: &ArchiveScope,
    key: &Key,
    value: &State<dialog_corpus::Datum>,
    store: &dyn TreeEnv,
) -> Result<Option<(Entity, TreeReference)>, DialogCorpusError> {
    let State::Added(datum) = value else {
        return Ok(None);
    };
    let storage = store;
    let fact = fetch_spilled(&storage, archive, key)
        .await
        .and_then(|spilled| Fact::from_key_datum_with_value(key, datum, spilled));
    Ok(match fact {
        Ok(Fact {
            of,
            is: Value::String(text),
            ..
        }) => tree_reference(&text).map(|tree| (of, tree)),
        _ => None,
    })
}

/// A `dialog.branch/tree` value read back as a tree.
fn tree_reference(text: &str) -> Option<TreeReference> {
    let bytes: [u8; 32] = text.from_base58().ok()?.try_into().ok()?;
    Some(TreeReference::from(bytes))
}

/// The tree `value`, of a `dialog.branch/tree` fact, names.
pub(crate) fn tree_named(value: &Value) -> Option<TreeReference> {
    match value {
        Value::String(text) => tree_reference(text),
        _ => None,
    }
}

/// The claim among `claims` that `last` elects: the one a read of the
/// layer's pointer returns.
pub(crate) fn elected(claims: &[Pointed]) -> Option<&Pointed> {
    claims.iter().max_by_key(|claim| claim.standing)
}

/// What a replica reads of the claims of one layer's pointer.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Claims {
    /// The claims whose revision this replica reads, greatest standing
    /// first, each with the revision it names: the first is where the
    /// layer stands.
    pub(crate) readable: Vec<(Pointed, Revision)>,
    /// The claims it cannot read, greatest standing first, each with
    /// why.
    pub(crate) unread: Vec<(Pointed, Unread)>,
}

/// Why a replica cannot read what a claim names.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Unread {
    /// The reason, as a report states it.
    pub(crate) reason: String,
    /// Whether what the claim names is not held here and could not be
    /// fetched now, and so may read later, rather than content that
    /// does not read.
    pub(crate) later: bool,
    /// The revision the claim names, where only a commit is known to have
    /// missed a block of its tree ([`Durables::lacks`]): a read goes to
    /// the tree all the same, and fails only if it needs the block too.
    pub(crate) stands: Option<Box<Revision>>,
}

impl Unread {
    /// What the claim names is not held here and could not be fetched now.
    pub(crate) fn away(reason: String) -> Self {
        Self {
            reason,
            later: true,
            stands: None,
        }
    }
}

/// Every claim `root`, a primary's tree, holds of `layer`'s pointer,
/// read: the claims this replica can read the revision of, and those it
/// cannot ([`read_claim`]). Every claim is read: more than one is only
/// the state a pull leaves, which a merge settles.
pub(crate) async fn read_claims(
    archive: &ArchiveScope,
    root: &TreeReference,
    layer: &Entity,
    store: &dyn TreeEnv,
) -> Result<Claims, CommitError> {
    let mut ranked = pointed(archive, root, layer, store).await?;
    ranked.sort_by_key(|claim| Reverse(claim.standing));
    let mut claims = Claims::default();
    for claim in ranked {
        match read_claim(archive, &claim, store).await? {
            Ok(revision) => claims.readable.push((claim, revision)),
            Err(reason) => claims.unread.push((claim, reason)),
        }
    }
    Ok(claims)
}

/// The revision `claim` names, or why this replica cannot read it.
///
/// A claim is unreadable in one of two ways. Its content does not read:
/// a block no store this replica reaches holds, bytes that are not the
/// block named, a tree with no record of the revision
/// ([`unreadable_claim`]). Or the read could not be made, and the same
/// read asked of the local archive alone ([`Local`]) answers that the
/// archive does not hold a block of it: the tree is not held here and
/// could not be fetched now, from a remote that is offline or refuses.
/// Either way the claim is left as it is and reported: the layer stands
/// at its newest claim, and is blocked when that is the claim that does
/// not read ([`Pinned::place`]).
///
/// When the local archive itself fails to answer that second read, the
/// failure is the replica's own storage, and it fails the read: nothing
/// is set aside for a store that could not be read.
pub(crate) async fn read_claim(
    archive: &ArchiveScope,
    claim: &Pointed,
    store: &dyn TreeEnv,
) -> Result<Result<Revision, Unread>, CommitError> {
    let error = match revision_of(archive, claim, store).await {
        Ok(revision) => return Ok(Ok(revision)),
        Err(error) => error,
    };
    let local = Local(store);
    judge(error, revision_of(archive, claim, &local)).await
}

/// What `error`, met reading what a claim names, says of it: `Ok(Err)`
/// of the reason the claim is unreadable, when its content does not read
/// ([`unreadable_claim`]) or when `locally`, the same read asked of the
/// local archive alone, says the archive does not hold it; `Ok(Ok)` of
/// what `locally` read, when it read after all; and `error` itself when
/// the local archive failed to answer, which is a failure of this
/// replica's storage and not of what the claim names.
///
/// Bytes that are not the block named are judged by where they are held.
/// Read from the local archive, they are damage to what this replica
/// stores, and fail the read with the archive's own error, whoever wrote
/// the claim: a layer read as empty in their place would hide the loss
/// of what the replica holds. Fetched and not held, they are a remote
/// that did not serve the block, and the claim is one that could not be
/// fetched now.
pub(crate) async fn judge<T>(
    error: CommitError,
    locally: impl Future<Output = Result<T, CommitError>>,
) -> Result<Result<T, Unread>, CommitError> {
    let damaged = corrupt(&error);
    if unreadable_claim(&error) && !damaged {
        return Ok(Err(Unread {
            reason: read_failure(&error),
            later: false,
            stands: None,
        }));
    }
    match locally.await {
        Ok(read) => Ok(Ok(read)),
        Err(held) if corrupt(&held) => Err(held),
        Err(held) if unreadable_claim(&held) => Ok(Err(Unread {
            reason: format!(
                "it is not held in the local archive and could not be fetched now: {}",
                read_failure(&error)
            ),
            later: true,
            stands: None,
        })),
        Err(_) => Err(error),
    }
}

/// What `error`, met reading a tree, says of the read: the failure of the
/// tree or of the content it holds, without the wording of the commit or
/// the dispatch the read was made for. It is the reason a claim is held
/// as unread ([`Unread`]), which a read of the layer reports as well as a
/// write into it.
pub(crate) fn read_failure(error: &CommitError) -> String {
    match error {
        CommitError::Fact(error) => error.to_string(),
        CommitError::Tree(error) => error.to_string(),
        CommitError::Induction(reason) => reason.clone(),
        error => error.to_string(),
    }
}

/// Whether `error` says bytes read for a block of a tree are not the
/// block named: they do not hash to the name they were read by.
pub(crate) fn corrupt(error: &CommitError) -> bool {
    match error {
        CommitError::Tree(error) => matches!(
            error,
            DialogSearchTreeError::Storage(DialogStorageError::Verification(_))
        ),
        // A tree's error read through the corpus keeps its text alone.
        CommitError::Fact(DialogCorpusError::Tree(reason)) => {
            let verification = DialogStorageError::Verification(String::new()).to_string();
            reason.starts_with(verification.as_str())
        }
        _ => false,
    }
}

/// The blocks a node of a tree names.
#[derive(Default)]
struct Names {
    /// The nodes it links to.
    links: Vec<NodeHash>,
    /// The values too large for their rows that it holds a key of.
    values: Vec<NodeHash>,
}

/// The nodes `node` links to. What does not decode names nothing.
fn links(node: &CorpusNode) -> Names {
    let NodeBody::Index(index) = node.body() else {
        return Names::default();
    };
    let links = index.links().unwrap_or_default();
    Names {
        links: links.into_iter().map(|link| link.node).collect(),
        values: Vec::new(),
    }
}

/// What `node` links to, and the large values it holds a key of.
fn links_and_values(node: &CorpusNode) -> Names {
    let mut names = links(node);
    let mut found = |key: Vec<u8>| {
        let key = Key::from(key);
        let hash = key.value_spill_hash();
        let hash = hash.and_then(|hash| <[u8; 32]>::try_from(hash).ok());
        names.values.extend(hash.map(NodeHash::from));
    };
    match node.body() {
        NodeBody::Segment(segment) => {
            let _ = segment.for_each_entry::<Key, _>(|key, _| {
                found(key.to_vec());
                Ok(())
            });
        }
        NodeBody::Index(index) => {
            let buffered = index.all_novelty::<Key>().unwrap_or_default();
            buffered.into_iter().for_each(|entry| found(entry.key));
        }
    }
    names
}

/// The block of `tree`, a tree of `subject`, that `text`, the text of a failed
/// read, says could not be read ([`Durables::missing_block`]).
pub(crate) async fn missing_block(
    subject: &Subject,
    tree: &TreeReference,
    text: &str,
    store: &dyn TreeEnv,
) -> Option<NodeHash> {
    finds(subject, tree, text, store, links).await
}

/// The name `text` holds that is the root of `tree`, or one `named_in` answers
/// for a node of it this replica holds.
async fn finds(
    subject: &Subject,
    tree: &TreeReference,
    text: &str,
    store: &dyn TreeEnv,
    named_in: fn(&CorpusNode) -> Names,
) -> Option<NodeHash> {
    let missing: Vec<&str> = text
        .split("blake3#")
        .skip(1)
        .map(|rest| {
            let end = rest
                .find(|character: char| !character.is_ascii_alphanumeric())
                .unwrap_or(rest.len());
            &rest[..end]
        })
        .filter(|name| !name.is_empty())
        .collect();
    if missing.is_empty() {
        return None;
    }
    let named = |hash: &NodeHash| {
        let name = hash.to_string();
        missing.iter().any(|missing| name.ends_with(missing))
    };
    let local = Local(store);
    let root = NodeHash::from(*tree.hash());
    if named(&root) {
        return Some(root);
    }
    let mut seen = HashSet::new();
    let mut frontier = vec![root];
    while let Some(hash) = frontier.pop() {
        if !seen.insert(hash.clone()) {
            continue;
        }
        let read = nodes::Read::new(subject.clone(), hash);
        let Ok(Some(node)) = Provider::<nodes::Read<CorpusNode>>::execute(&local, read).await
        else {
            continue;
        };
        let Names { links, values } = named_in(&node);
        if let Some(found) = links.iter().chain(&values).find(|hash| named(hash)) {
            return Some(found.clone());
        }
        frontier.extend(links);
    }
    None
}

/// A store answering from the local archive alone: every node read, block
/// load and blob load it performs is local, so a block this replica does
/// not hold reads as absent instead of being fetched, and nothing is
/// read ahead. How a read that failed is asked again to tell a block
/// that is not here from a storage that failed ([`judge`]).
pub(crate) struct Local<'a>(pub(crate) &'a dyn TreeEnv);

/// A store that notes a tree node no store holds, the local archive and
/// what the replica tracks both having answered: one that could not be
/// asked now is not noted.
///
/// A whole [`TreeEnv`], though a difference reads nodes alone through it: the
/// tree code is then compiled for that one object. A second copy, for an
/// object of its own, costs every read of a tree the calls that a sole caller
/// has inlined.
pub(crate) struct Noting<'a> {
    pub(crate) store: &'a dyn TreeEnv,
    pub(crate) gone: &'a AtomicBool,
}

impl Provider<nodes::Read<CorpusNode>> for Noting<'_> {
    fn execute(
        &self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'_, <nodes::Read<CorpusNode> as Command>::Output> {
        let local = read.local;
        Provider::<nodes::Read<CorpusNode>>::execute(self.store, read).map(move |answer| {
            if !local && matches!(answer, Ok(None)) {
                self.gone.store(true, Ordering::Relaxed);
            }
            answer
        })
    }
}

impl Provider<nodes::Preload<CorpusNode>> for Noting<'_> {
    fn execute(&self, preload: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
        Provider::<nodes::Preload<CorpusNode>>::execute(self.store, preload)
    }
}

impl Provider<nodes::Write<CorpusNode>> for Noting<'_> {
    fn execute(
        &self,
        write: <nodes::Write<CorpusNode> as Command>::Input,
    ) -> Resume<'_, <nodes::Write<CorpusNode> as Command>::Output> {
        Provider::<nodes::Write<CorpusNode>>::execute(self.store, write)
    }
}

impl Provider<Get> for Noting<'_> {
    fn execute(&self, get: <Get as Command>::Input) -> Resume<'_, <Get as Command>::Output> {
        Provider::<Get>::execute(self.store, get)
    }
}

impl Provider<ArchiveLoad> for Noting<'_> {
    fn execute(&self, load: ArchiveLoad) -> Resume<'_, <ArchiveLoad as Command>::Output> {
        Provider::<ArchiveLoad>::execute(self.store, load)
    }
}

impl Provider<BlobLoad> for Noting<'_> {
    fn execute(&self, load: BlobLoad) -> Resume<'_, <BlobLoad as Command>::Output> {
        Provider::<BlobLoad>::execute(self.store, load)
    }
}

impl dialog_common::Holds for Noting<'_> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.store.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.store.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.store.held_or(key, make)
    }
}

impl Provider<nodes::Read<CorpusNode>> for Local<'_> {
    fn execute(
        &self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'_, <nodes::Read<CorpusNode> as Command>::Output> {
        Provider::<nodes::Read<CorpusNode>>::execute(self.0, read.locally())
    }
}

impl Provider<nodes::Preload<CorpusNode>> for Local<'_> {
    fn execute(&self, _: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
        Resume::now(())
    }
}

impl Provider<nodes::Write<CorpusNode>> for Local<'_> {
    fn execute(
        &self,
        write: <nodes::Write<CorpusNode> as Command>::Input,
    ) -> Resume<'_, <nodes::Write<CorpusNode> as Command>::Output> {
        Provider::<nodes::Write<CorpusNode>>::execute(self.0, write)
    }
}

impl Provider<Get> for Local<'_> {
    fn execute(&self, get: <Get as Command>::Input) -> Resume<'_, <Get as Command>::Output> {
        Provider::<Get>::execute(self.0, get)
    }
}

impl Provider<ArchiveLoad> for Local<'_> {
    fn execute(&self, load: ArchiveLoad) -> Resume<'_, <ArchiveLoad as Command>::Output> {
        Provider::<ArchiveLoad>::execute(self.0, load.locally())
    }
}

impl Provider<BlobLoad> for Local<'_> {
    fn execute(&self, load: BlobLoad) -> Resume<'_, <BlobLoad as Command>::Output> {
        Provider::<BlobLoad>::execute(self.0, load.locally())
    }
}

impl dialog_common::Holds for Local<'_> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.0.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.0.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.0.held_or(key, make)
    }
}

/// Everything a read performs, answered from the local store alone, as
/// [`Local`] answers a tree's reads: how a rule that waits for a block no store
/// answered is tried without asking a remote for it.
pub(crate) struct Here<'a>(pub(crate) &'a Erased<'a>);

impl Provider<nodes::Read<CorpusNode>> for Here<'_> {
    fn execute(
        &self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'_, <nodes::Read<CorpusNode> as Command>::Output> {
        Provider::<nodes::Read<CorpusNode>>::execute(self.0, read.locally())
    }
}

impl Provider<ArchiveLoad> for Here<'_> {
    fn execute(&self, load: ArchiveLoad) -> Resume<'_, <ArchiveLoad as Command>::Output> {
        Provider::<ArchiveLoad>::execute(self.0, load.locally())
    }
}

impl Provider<BlobLoad> for Here<'_> {
    fn execute(&self, load: BlobLoad) -> Resume<'_, <BlobLoad as Command>::Output> {
        Provider::<BlobLoad>::execute(self.0, load.locally())
    }
}

impl Provider<nodes::Preload<CorpusNode>> for Here<'_> {
    fn execute(&self, _: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
        Resume::now(())
    }
}

impl Provider<Preload> for Here<'_> {
    fn execute(&self, _: PreloadRequest) -> Resume<'_, bool> {
        Resume::now(false)
    }
}

impl Provider<Speculation> for Here<'_> {
    fn execute(&self, _: ()) -> Resume<'_, Arc<PreloadQueue>> {
        Resume::now(Arc::new(PreloadQueue::new(FetchBudget::ZERO)))
    }
}

impl Provider<Fork<RemoteSite, Resolve>> for Here<'_> {
    fn execute(
        &self,
        _: <Fork<RemoteSite, Resolve> as Command>::Input,
    ) -> Resume<'_, <Fork<RemoteSite, Resolve> as Command>::Output> {
        Resume::now(Ok(None))
    }
}

/// Answer each command as the store beneath does, which asks no remote for it.
macro_rules! as_beneath {
    ($($command:ty),* $(,)?) => {$(
        impl Provider<$command> for Here<'_> {
            fn execute(
                &self,
                input: <$command as Command>::Input,
            ) -> Resume<'_, <$command as Command>::Output> {
                Provider::<$command>::execute(self.0, input)
            }
        }
    )*};
}

as_beneath!(Get, Put, Resolve, BlobRead, nodes::Write<CorpusNode>);

impl dialog_common::Holds for Here<'_> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.0.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.0.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.0.held_or(key, make)
    }
}

/// The revision `pointed` names, read out of its tree: the record the
/// revision wrote there, at its entity, gives all the head states but the
/// tree, which the pointer gives, and the signature, which a head never
/// published does without. The head's own count is left to the tree's
/// context region, as for a head minted before heads carried it.
pub(crate) async fn revision_of(
    archive: &ArchiveScope,
    pointed: &Pointed,
    store: &dyn TreeEnv,
) -> Result<Revision, CommitError> {
    let the: Relation = REVISION_ATTRIBUTE
        .parse()
        .map_err(|error| CommitError::Induction(format!("revision attribute: {error}")))?;
    // A pointer names its revision by the name the release that wrote it
    // used, and the tree may hold the record under either: `revision:`,
    // or the `did:key:z6Mk` name an older release wrote. Read the
    // pointer's own name first, then the other.
    let current = Version::current_of(&pointed.revision);
    if let Some(current) = &current
        && let Some(record) = buffered_record(archive, pointed, &the, current, store).await?
    {
        return revision_from(record, pointed);
    }
    let mut records = cell(archive, &pointed.tree, &the, &pointed.revision, store).await?;
    if records.is_empty() {
        let other = match &current {
            Some(current) if *current == pointed.revision => Version::legacy_of(current),
            other => other.clone(),
        };
        if let Some(other) = other {
            records = cell(archive, &pointed.tree, &the, &other, store).await?;
        }
    }
    for (value, _) in records {
        let Value::Record(bytes) = value else {
            continue;
        };
        let Ok(record) = RevisionRecord::try_from_bytes(&bytes) else {
            continue;
        };
        let version = record.version();
        let named = current.as_ref() == Some(&version.entity());
        if !named || record.verify(&version).is_err() {
            continue;
        }
        return revision_from(record, pointed);
    }
    Err(CommitError::Induction(format!(
        "the tree {:?} holds no record of the revision {} the primary points at",
        pointed.tree, pointed.revision
    )))
}

/// The revision `pointed` names, from `record`, its verified record.
///
/// The record does not carry the head's format fields, so the head read
/// back carries none: a head's level lives in the branch's revision cell
/// alone. That is enough because a layer head is only ever found through
/// a pointer in a primary's tree, and the primary's head is checked
/// before its tree is read and never taken into a handle when refused
/// (`resolve_readable`): the commit that points a primary at a layer's
/// tree is minted by the release that wrote the layer, so the primary is
/// at that release's level at least. A commit on the layer mints over
/// this head at this release's level.
fn revision_from(record: RevisionRecord, pointed: &Pointed) -> Result<Revision, CommitError> {
    let version = record.version();
    let issuer: Did = record.issuer.parse().map_err(|_| {
        CommitError::Induction(format!("revision {version} names an issuer that is no DID"))
    })?;
    Ok(Revision {
        edition: record.edition(),
        branch: record.branch,
        issuer,
        tree: pointed.tree.clone(),
        context: None,
        region: true,
        count: None,
        format: Fields::default(),
        signature: Vec::new(),
    })
}

/// The record of the revision named `entity`, among the ops still
/// buffered on the route to it in `pointed`'s tree, when one there
/// verifies: read from what this replica holds, never from a leaf
/// ([`first_buffered`](dialog_search_tree::PersistentTree::first_buffered)).
///
/// A write into a layer records its revision into a buffer of the layer's
/// tree, above a leaf the replica may never have read, so reading back
/// the revision it wrote would otherwise wait on that leaf. One there that
/// verifies, under the name the pointer gives, is that revision's record,
/// since two valid records cannot share a version. Anything else (a
/// record a newer op retracted, one that does not verify, one whose value
/// spilled out of its key) is left to the walk.
async fn buffered_record(
    archive: &ArchiveScope,
    pointed: &Pointed,
    the: &Relation,
    entity: &Entity,
    store: &dyn TreeEnv,
) -> Result<Option<RevisionRecord>, DialogCorpusError> {
    let tree = Index::at(
        Subject::from(archive.subject().clone()),
        NodeHash::from(*pointed.tree.hash()),
    );
    let start = <AttributeKey<Key> as dialog_corpus::KeyViewConstruct>::min()
        .set_attribute(AttributeKeyPart::from(the))
        .set_entity(EntityKeyPart::from(entity))
        .into_key();
    let end = <AttributeKey<Key> as dialog_corpus::KeyViewConstruct>::max()
        .set_attribute(AttributeKeyPart::from(the))
        .set_entity(EntityKeyPart::from(entity))
        .into_key();
    let storage = store;
    Ok(tree
        .first_buffered(&start, &end, &storage, |key, op| {
            let NoveltyOp::Assert(State::Added(datum)) = op else {
                return None;
            };
            let fact =
                Fact::from_key_datum_with_value(&Key::from(key.to_vec()), &datum, None).ok()?;
            let Value::Record(bytes) = fact.is else {
                return None;
            };
            let record = RevisionRecord::try_from_bytes(&bytes).ok()?;
            let version = record.version();
            (version.entity() == *entity && record.verify(&version).is_ok()).then_some(record)
        })
        .await?)
}

/// Where a stack's durable layers stand, as last read from the primary:
/// the tree of the primary they were read at, and each layer's revision,
/// in the order of the stack's layers. A layer the primary points
/// nowhere is `None`, and reads empty.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Pinned {
    /// The tree of the primary the pointers were read at.
    pub(crate) at: Option<TreeReference>,
    /// Each layer's revision, by the layer's index.
    pub(crate) revisions: Vec<Option<Revision>>,
    /// The claims of a layer's pointer this replica cannot read, each
    /// reported ([`Durables::set_aside`]) and left as it is: the newest
    /// claim, at which the layer stands and which a read or a write of
    /// the layer then fails on ([`Pinned::blocked`]), or an older one,
    /// which the newest stands above.
    pub(crate) reported: Vec<SetAsideLayer>,
    /// The layers whose readable claims name more than one revision,
    /// each reported ([`Durables::set_aside`]): the layer reads the
    /// greatest of them and waits on a merge.
    pub(crate) waiting: Vec<SetAsideLayer>,
    /// Each layer's readable claims, by the layer's index, when they name
    /// more than one revision (a pull merged two primaries that each
    /// moved the layer) or stand beside a claim this replica cannot
    /// read: what a write into the layer merges and retracts
    /// ([`merge_claims`]). Empty for a layer whose every claim reads and
    /// names one revision.
    pub(crate) contested: Vec<Vec<Pointed>>,
    /// Each layer's claims this replica cannot read, by the layer's
    /// index: never retracted and never superseded by this replica, and
    /// what the line it mints the layer's trees on while they stand is
    /// named for ([`Durables::lineage`]).
    pub(crate) unread: Vec<Vec<Pointed>>,
    /// Each layer's newest claim, by the layer's index, when this replica
    /// cannot read it, with why: the layer stands at it and at no older
    /// claim, so a read that takes the layer fails, naming the layer and
    /// the block ([`DialogCorpusError::UnreadLayer`]), and so does a write
    /// into it ([`CommitError::LayerUnread`]). `None` for a layer whose
    /// newest claim reads, or that the primary points nowhere.
    pub(crate) blocked: Vec<Option<(Pointed, Unread)>>,
}

impl Pinned {
    /// `count` layers read at `at`, each pointed nowhere.
    pub(crate) fn of(at: Option<TreeReference>, count: usize) -> Self {
        Self {
            at,
            revisions: vec![None; count],
            reported: Vec::new(),
            waiting: Vec::new(),
            contested: vec![Vec::new(); count],
            unread: vec![Vec::new(); count],
            blocked: vec![None; count],
        }
    }

    /// Whether every layer stands here where it stands in `other`: at a
    /// revision of the same version, over the same tree.
    ///
    /// Not a comparison of the revisions as a whole. The one a write
    /// through this stack left is the head it minted, and the same one
    /// read back through its pointer lacks what a head alone carries: its
    /// count, its format and its signature ([`revision_of`]).
    ///
    /// The version alone would not do. Two writers of one key can mint two
    /// revisions of one version (dialog-db/dialog-db#705), and the tree
    /// tells them apart: it is named by its content, which holds the
    /// revision's own signed record and what it wrote.
    pub(crate) fn stands_as(&self, other: &Self) -> bool {
        self.revisions.len() == other.revisions.len()
            && self
                .revisions
                .iter()
                .zip(&other.revisions)
                .all(|pair| match pair {
                    (Some(here), Some(there)) => {
                        here.tree == there.tree && here.version() == there.version()
                    }
                    (None, None) => true,
                    _ => false,
                })
    }

    /// Hold the layer at `index`, named `layer`, as `claims` read it: at
    /// its newest claim, the one `last` elects; every claim that does not
    /// read reported; and the layer reported as waiting on a merge when
    /// its readable claims name more than one revision.
    ///
    /// When the newest claim does not read, whether what it names is
    /// content that does not read or only out of reach now, the layer
    /// stands at it all the same, and at no older claim: it is held as
    /// [`blocked`](Self::blocked), reported, and a read or a write that
    /// takes it fails, naming the layer and the block, until the claim
    /// reads. The other layers answer.
    pub(crate) fn place(&mut self, index: usize, layer: &Entity, claims: Claims) {
        self.reported.retain(|reported| reported.layer != *layer);
        self.waiting.retain(|waiting| waiting.layer != *layer);
        let Claims { readable, unread } = claims;
        let blocked = match (readable.first(), unread.first()) {
            (_, None) => None,
            (None, Some(newest)) => Some(newest.clone()),
            (Some((stands, _)), Some(newest)) => {
                (newest.0.standing > stands.standing).then(|| newest.clone())
            }
        };
        if let Some((claim, why)) = &blocked {
            self.reported
                .push(stands_unread(layer, claim, why.reason.clone()));
            for (claim, unread) in unread.iter().skip(1) {
                self.reported
                    .push(left_unread(layer, claim, unread.reason.clone(), false));
            }
            self.revisions[index] = None;
            self.contested[index] = readable.into_iter().map(|(claim, _)| claim).collect();
            self.unread[index] = unread.into_iter().map(|(claim, _)| claim).collect();
            self.blocked[index] = blocked;
            return;
        }
        for (claim, unread) in &unread {
            self.reported
                .push(left_unread(layer, claim, unread.reason.clone(), true));
        }
        let mut named: Vec<Entity> = Vec::new();
        for (_, revision) in &readable {
            if !named.contains(&revision.entity()) {
                named.push(revision.entity());
            }
        }
        if named.len() > 1 {
            self.waiting.push(contending(layer, &named));
        }
        self.revisions[index] = readable.first().map(|(_, revision)| revision.clone());
        self.contested[index] = if named.len() > 1 || (!unread.is_empty() && !readable.is_empty()) {
            readable.into_iter().map(|(claim, _)| claim).collect()
        } else {
            Vec::new()
        };
        self.unread[index] = unread.into_iter().map(|(claim, _)| claim).collect();
        self.blocked[index] = None;
    }

    /// Hold the layer at `index` where `stood`, a dispatch whose commit
    /// of the primary published, left it.
    pub(crate) fn settle(&mut self, index: usize, stood: Stood) {
        let Stood {
            layer,
            revision,
            left,
            ..
        } = stood;
        match left {
            Left::Read(claims) => self.place(index, &layer, claims),
            Left::Written { beside, unread } => {
                // The pointer the commit wrote, and every readable claim
                // it left beside it.
                let own = revision
                    .as_ref()
                    .and_then(|revision| Pointed::naming(&layer, revision));
                // The claims the link could not read are the ones reported
                // from now: one it read and merged is reported no more,
                // and one it found not to read through is. The link's
                // own pointer is the newest claim, and it reads.
                self.reported.retain(|reported| reported.layer != layer);
                for (claim, why) in &unread {
                    self.reported.push(left_unread(
                        &layer,
                        claim,
                        why.reason.clone(),
                        revision.is_some(),
                    ));
                }
                self.blocked[index] = None;
                self.unread[index] = unread.into_iter().map(|(claim, _)| claim).collect();
                self.waiting.retain(|waiting| waiting.layer != layer);
                if !beside.is_empty() {
                    let named: Vec<Entity> = own
                        .iter()
                        .chain(beside.iter())
                        .map(|claim| claim.revision.clone())
                        .collect();
                    self.waiting.push(contending(&layer, &named));
                }
                self.contested[index] = if beside.is_empty() && self.unread[index].is_empty() {
                    Vec::new()
                } else {
                    own.into_iter().chain(beside).collect()
                };
                self.revisions[index] = revision;
            }
        }
    }
}

impl Pinned {
    /// Hold the layer at `index`, named `layer`, which stands at a tree a
    /// write left, as [`place`](Self::place) holds one whose newest claim an
    /// effect's read missed a block of, for `why`: the write built on such a
    /// tree, and what it left lacks the block too.
    fn lack(&mut self, index: usize, layer: &Entity, mut why: Unread) {
        let Some(revision) = self.revisions[index].take() else {
            return;
        };
        let Some(claim) = Pointed::naming(layer, &revision) else {
            self.revisions[index] = Some(revision);
            return;
        };
        self.reported
            .push(stands_unread(layer, &claim, why.reason.clone()));
        why.stands = Some(Box::new(revision));
        self.contested[index].retain(|held| *held != claim);
        self.unread[index].insert(0, claim.clone());
        self.blocked[index] = Some((claim, why));
    }
}

impl Pointed {
    /// The claim a pointer of `layer` at `revision` writes, with no
    /// standing: one this replica wrote and has not read back.
    pub(crate) fn naming(layer: &Entity, revision: &Revision) -> Option<Self> {
        Pointer { layer, revision }.named().map(|named| Self {
            revision: named,
            tree: revision.tree.clone(),
            standing: None,
        })
    }
}

/// Where one link of a dispatch leaves a durable layer it wrote into or
/// repointed.
#[derive(Debug, Clone)]
pub(crate) struct Stood {
    /// The layer.
    pub(crate) layer: Entity,
    /// The revision it stands at.
    pub(crate) revision: Option<Revision>,
    /// The line a later link of the chain mints the layer's next tree
    /// on, when a claim of the layer's pointer stands that this replica
    /// did not merge ([`Durables::lineage`]): a pointer is then written
    /// beside the claims, and retracts only those its revision descends
    /// from.
    pub(crate) apart: Option<Entity>,
    /// What the link's commit leaves of the layer's pointer.
    pub(crate) left: Left,
}

impl Stood {
    /// The layer named `layer`, as `claims`, read back from the tree a
    /// link minted, leave it for a write of the next link: at a tree an
    /// effect's read missed a block of too ([`Durables::missed`]).
    pub(crate) fn read(durables: &Durables, layer: Entity, claims: Claims) -> Self {
        let mut claims = durables.sift(claims);
        for (claim, why) in take(&mut claims.unread) {
            match why.stands.clone() {
                Some(stands) if durables.missed(&claim.tree).is_some() => {
                    claims.readable.push((claim, *stands));
                }
                _ => claims.unread.push((claim, why)),
            }
        }
        claims
            .readable
            .sort_by_key(|(claim, _)| Reverse(claim.standing));
        let beside: Vec<Pointed> = claims
            .unread
            .iter()
            .map(|(claim, _)| claim)
            .chain(claims.readable.iter().skip(1).map(|(claim, _)| claim))
            .cloned()
            .collect();
        let apart = durables
            .layers
            .iter()
            .position(|held| *held == layer)
            .filter(|_| !beside.is_empty())
            .map(|index| durables.lineage(index, &beside));
        Self {
            revision: claims
                .readable
                .first()
                .map(|(_, revision)| revision.clone()),
            layer,
            apart,
            left: Left::Read(claims),
        }
    }
}

/// What a link's commit leaves of a durable layer's pointer.
#[derive(Debug, Clone)]
pub(crate) enum Left {
    /// The link wrote the layer's pointer, retracting every claim its
    /// revision descends from.
    Written {
        /// The readable claims that stand beside it: sides a merge could
        /// not read through.
        beside: Vec<Pointed>,
        /// The claims the link could not read, each with why: left as
        /// they are.
        unread: Vec<(Pointed, Unread)>,
    },
    /// The claims as read back from the tree the link minted: a pointer
    /// a sync's merge named.
    Read(Claims),
}

/// Whether `error`, met reading what a pointer claims, says the claim
/// names content this replica cannot read (a tree it does not hold, bytes
/// that do not decode, no record of the revision) rather than that the
/// read could not be made now (a storage that failed to answer, an access
/// refused). Only the first sets a claim or a layer aside; the second
/// fails the read, which may succeed when made again.
pub(crate) fn unreadable_content(error: &DialogCorpusError) -> bool {
    !matches!(
        error,
        DialogCorpusError::Storage(_)
            | DialogCorpusError::Authorization(_)
            | DialogCorpusError::Rejected(_)
    )
}

/// [`unreadable_content`], for a claim's revision as [`revision_of`]
/// reads it.
pub(crate) fn unreadable_claim(error: &CommitError) -> bool {
    match error {
        CommitError::Fact(error) => unreadable_content(error),
        CommitError::Tree(error) => {
            !error.unavailable()
                && error.rejection().is_none()
                && AuthorizationFailure::authorization_failure(error).is_none()
        }
        CommitError::Induction(_) => true,
        _ => false,
    }
}

/// The report of `claim`, a claim of `layer`'s pointer this replica
/// cannot read, older than the claim the layer stands at, which reads,
/// when the layer `stands`; or, when it does not, older than an unread
/// claim the layer stands at.
fn left_unread(layer: &Entity, claim: &Pointed, reason: String, stands: bool) -> SetAsideLayer {
    let reads = if stands {
        "reads and takes writes at its newest claim, which this replica reads"
    } else {
        "stands at a newer claim this replica cannot read either"
    };
    SetAsideLayer {
        layer: layer.clone(),
        declared: Value::Entity(crate::LayerType::Branch.entity()),
        reason: format!(
            "the primary points {layer} at the revision {} in the tree {:?}, which this \
             replica cannot read ({reason}): the claim is left as it is, and the layer {reads}, \
             until a replica that reads every claim merges them",
            claim.revision, claim.tree
        ),
    }
}

/// The report of `claim`, the newest claim of `layer`'s pointer, which
/// this replica cannot read: the layer stands at it, and a read or a
/// write that takes the layer fails until it reads.
fn stands_unread(layer: &Entity, claim: &Pointed, reason: String) -> SetAsideLayer {
    SetAsideLayer {
        layer: layer.clone(),
        declared: Value::Entity(crate::LayerType::Branch.entity()),
        reason: format!(
            "the primary points {layer} at the revision {} in the tree {:?}, its newest claim, \
             which this replica cannot read ({reason}): the layer stands at it and at no older \
             claim, and a read or a write that takes the layer fails until the claim reads",
            claim.revision, claim.tree
        ),
    }
}

/// The report of `layer`, whose readable claims name the revisions
/// `named`, the first of them the one it reads.
fn contending(layer: &Entity, named: &[Entity]) -> SetAsideLayer {
    let others: Vec<String> = named.iter().skip(1).map(Entity::to_string).collect();
    SetAsideLayer {
        layer: layer.clone(),
        declared: Value::Entity(crate::LayerType::Branch.entity()),
        reason: format!(
            "the primary points {layer} at {} revisions no replica has merged yet: the layer \
             reads {} alone, and what {} holds is waiting on a merge, which the next sync or \
             the next write into the layer makes",
            named.len(),
            named.first().map(Entity::to_string).unwrap_or_default(),
            others.join(", ")
        ),
    }
}

/// The durable layers of a stack: their names, the line each mints on,
/// and where the primary was last read to point them.
pub(crate) struct Durables {
    /// The layers, in the schema's order.
    layers: Vec<Entity>,
    /// The line each layer's commits mint on, by index: derived from the
    /// primary's branch and the layer, so two writers of one layer never
    /// mint the same version, and one writer's commits follow one
    /// another.
    lineages: Vec<Entity>,
    /// The repository, the profile and the primary's name the lines are
    /// derived from.
    line_of: (Did, Did, String),
    /// What the primary mints under in place of its name, which the lines
    /// are then derived from: a branch made again under its name has layers
    /// of the same names too.
    made_again: OwnLine,
    /// The repository the layers' trees live in.
    subject: Subject,
    /// The primary's caches, whose content-addressed parts the layers'
    /// lines share.
    caches: Caches,
    pinned: RwLock<Pinned>,
    /// The `dialog.layer/type` declarations each layer's tree holds, by
    /// layer, with the tree they were read in: read by nothing, since a
    /// stack declares its layers in the primary alone, and so set aside
    /// and reported ([`set_aside`](Self::set_aside)).
    held: RwLock<HashMap<Entity, (TreeReference, Vec<SetAsideLayer>)>>,
    /// The trees found not to read through, each with why
    /// ([`fault`](Self::fault)): a claim naming one is an unread claim
    /// until the next sync forgets them or the stack is opened again.
    faults: RwLock<HashMap<TreeReference, Unread>>,
    /// Of those, the trees whose declarations were not held here when they
    /// were asked for. Their blocks may be on their way, so they are asked
    /// for again ([`mended`](Self::mended)) before the next sync.
    early: RwLock<HashSet<TreeReference>>,
    /// Of those, the trees only a commit missed something of
    /// ([`lacks`](Self::lacks)), each with what. They are asked for again as
    /// the ones above are.
    lacking: RwLock<HashMap<TreeReference, Lacked>>,
    /// The trees held so before, whose block arrived since: each with whether
    /// an effect's read missed it ([`Lacked::Read`]). A commit looks whether
    /// it can dispatch over one before it does
    /// ([`comes_back`](Self::comes_back)).
    returned: RwLock<HashMap<TreeReference, bool>>,
}

/// What a commit read of a layer's tree and found neither here nor on a remote.
#[derive(Debug, Clone)]
pub(crate) enum Lacked {
    /// The rows the layer's rules are found by, which every commit reads,
    /// and the first block of them that was missed, where it is known. Only
    /// that one is looked for until it is here: the rows can be many, and
    /// every read and poll of the stack asks.
    Triggers(Option<NodeHash>),
    /// What an effect's own read asked for.
    Read(Missing),
}

/// The trees one write into a layer finds not to read through, kept beside
/// what the stack knows for as long as the write is made.
///
/// The write is refused for them, and the stack learns nothing of it: the
/// block the write missed may be one no read needs, and one this replica
/// holds a moment later, so the layer goes on being read as it was.
pub(crate) struct Finds<'a> {
    durables: &'a Durables,
    found: RwLock<Vec<(TreeReference, Unread)>>,
}

impl<'a> Finds<'a> {
    /// Nothing found yet, over what `durables` know.
    pub(crate) fn over(durables: &'a Durables) -> Self {
        Self {
            durables,
            found: RwLock::new(Vec::new()),
        }
    }

    /// Hold `tree` as one that does not read through, for `why`, for this
    /// write alone.
    pub(crate) fn fault(&self, tree: &TreeReference, why: Unread) {
        self.found.write().push((tree.clone(), why));
    }

    /// Why `tree` is held as one that does not read through, by this write
    /// or by the stack.
    ///
    /// A tree the stack holds so only for a block an effect's read missed is
    /// none of them: a write that does not need the block builds on it
    /// ([`Durables::missed`]).
    pub(crate) fn faulted(&self, tree: &TreeReference) -> Option<Unread> {
        let found = self.found.read();
        let own = found.iter().rev().find(|(held, _)| held == tree);
        own.map(|(_, why)| why.clone()).or_else(|| {
            let held = self.durables.faulted(tree);
            held.filter(|_| self.durables.missed(tree).is_none())
        })
    }

    /// Whether `tree` is held as one that does not read through, without
    /// copying why.
    pub(crate) fn is_faulted(&self, tree: &TreeReference) -> bool {
        self.found.read().iter().any(|(held, _)| held == tree)
            || self.durables.is_faulted(tree) && self.durables.missed(tree).is_none()
    }
}

impl Deref for Finds<'_> {
    type Target = Durables;

    fn deref(&self) -> &Durables {
        self.durables
    }
}

impl Durables {
    /// The durable `layers` of a stack on `primary`, by `profile`.
    pub(crate) fn new(primary: &Branch, layers: Vec<Entity>, profile: &Did) -> Self {
        let lineages = layers
            .iter()
            .map(|layer| {
                crate::branch_of(
                    primary.of(),
                    profile,
                    &format!("{}\u{1f}{layer}", primary.name()),
                )
            })
            .collect();
        Self {
            layers,
            lineages,
            line_of: (
                primary.of().clone(),
                profile.clone(),
                primary.name().to_string(),
            ),
            made_again: primary.own_line().clone(),
            subject: primary.subject(),
            caches: primary.caches(),
            pinned: RwLock::new(Pinned::default()),
            held: RwLock::new(HashMap::new()),
            faults: RwLock::new(HashMap::new()),
            early: RwLock::new(HashSet::new()),
            lacking: RwLock::new(HashMap::new()),
            returned: RwLock::new(HashMap::new()),
        }
    }

    /// These layers, carrying what `earlier`, the durables they replace,
    /// read of the declarations a layer's tree holds and of the trees
    /// that do not read through.
    pub(crate) fn carrying(self, earlier: &Durables) -> Self {
        *self.held.write() = earlier.held.read().clone();
        *self.faults.write() = earlier.faults.read().clone();
        *self.early.write() = earlier.early.read().clone();
        *self.lacking.write() = earlier.lacking.read().clone();
        *self.returned.write() = earlier.returned.read().clone();
        self
    }

    /// Hold `tree` as one that does not read through, for `why`: its
    /// root reads, so a claim naming it resolves, and a read the stack
    /// made further down it did not. Every claim naming it is an unread
    /// claim from now ([`sift`](Self::sift)): reported, left as it is,
    /// and never built on; the layer is blocked when it is its newest.
    pub(crate) fn fault(&self, tree: &TreeReference, why: Unread) {
        self.faults.write().insert(tree.clone(), why);
        self.early.write().remove(tree);
        self.lacking.write().remove(tree);
    }

    /// Hold `tree` as one a commit missed `lacked` of, for `why`: the commits
    /// after it go on without the layer, and ask no remote for it again until
    /// the next sync. All the stack reads of the tree itself reads, so what a
    /// query asks of it is still answered from it. Once this replica holds what
    /// was missed, by whatever way it came, the layer is whole again
    /// ([`mended`](Self::mended)).
    pub(crate) fn lacks(&self, tree: &TreeReference, lacked: Lacked, why: Unread) {
        self.fault(tree, why);
        self.lacking.write().insert(tree.clone(), lacked);
    }

    /// What an effect's read missed of `tree`, where the tree is held as one
    /// that does not read through for nothing else. A write that needs none of
    /// it can build on the tree. One that lacks the rows its rules are found by
    /// is not among them: which rules a write fires is not known there.
    pub(crate) fn missed(&self, tree: &TreeReference) -> Option<Missing> {
        match self.lacking.read().get(tree) {
            Some(Lacked::Read(missing)) => Some(missing.clone()),
            _ => None,
        }
    }

    /// Hold `minted`, a tree built on the first of `bases` an effect's read
    /// missed a block of, as one that lacks the same: a commit that goes on
    /// from it asks no remote for the block either.
    pub(crate) fn inherit<'t>(
        &self,
        minted: &TreeReference,
        bases: impl Iterator<Item = &'t TreeReference>,
    ) {
        let bases: Vec<_> = bases.collect();
        let mut returned = self.returned.write();
        let read = bases.iter().find_map(|base| returned.get(*base).copied());
        if let Some(read) = read {
            returned.insert(minted.clone(), read);
        }
        drop(returned);
        let missed = |base| Some((base, self.missed(base)?));
        let found = bases.into_iter().find_map(missed);
        if let Some((base, missing)) = found
            && base != minted
            && let Some(why) = self.faulted(base)
        {
            self.lacks(minted, Lacked::Read(missing), why);
        }
    }

    /// Hold what a commit's effects `missed`, now that its writes left the
    /// layers at `stood`: of the tree a write left, which lacks the block as
    /// the one it was built on does, or else of that one.
    pub(crate) fn keep_missed(&self, missed: Vec<Missed>, stood: &[Stood]) {
        for Missed { tree, missing, why } in missed {
            let written = stood.iter().find(|it| it.layer == missing.layer);
            let written = written.and_then(|it| it.revision.as_ref());
            let tree = written.map_or(&tree, |revision| &revision.tree);
            if !self.is_faulted(tree) {
                self.lacks(tree, Lacked::Read(missing), why);
            }
        }
    }

    /// Forget what the trees no layer is held at lack: those that writes built
    /// on since. One of a chain another caller has yet to publish is asked for
    /// once more.
    pub(crate) fn forget_superseded(&self) {
        if self.lacking.read().is_empty() && self.returned.read().is_empty() {
            return;
        }
        let pinned = self.pinned.read();
        let stands = pinned.revisions.iter().flatten().map(|it| &it.tree);
        let claims = pinned.contested.iter().chain(&pinned.unread).flatten();
        let held: HashSet<_> = stands.chain(claims.map(|claim| &claim.tree)).collect();
        self.returned.write().retain(|tree, _| held.contains(tree));
        let mut faults = self.faults.write();
        self.lacking.write().retain(|tree, _| {
            let keep = held.contains(tree);
            if !keep {
                faults.remove(tree);
            }
            keep
        });
    }

    /// Whether `tree` lacked a block an effect's read missed, and has it since,
    /// or does lack one: a tree built on it is held the same
    /// ([`inherit`](Self::inherit)).
    pub(crate) fn hands_on(&self, tree: &TreeReference) -> bool {
        self.missed(tree).is_some() || self.returned.read().contains_key(tree)
    }

    /// Why `tree` is held as one that does not read through, when it is.
    pub(crate) fn faulted(&self, tree: &TreeReference) -> Option<Unread> {
        self.faults.read().get(tree).cloned()
    }

    /// Whether `tree` is held as one that does not read through, without
    /// copying why.
    pub(crate) fn is_faulted(&self, tree: &TreeReference) -> bool {
        self.faults.read().contains_key(tree)
    }

    /// Forget every tree held as one that does not read through: what a
    /// sync does as it begins, so a claim whose blocks a peer has
    /// uploaded since, or a remote serves again, is read again. Answers
    /// whether one was held.
    pub(crate) fn forget(&self) -> bool {
        let mut faults = self.faults.write();
        let held = !faults.is_empty();
        faults.clear();
        self.early.write().clear();
        self.lacking.write().clear();
        self.returned.write().clear();
        held
    }

    /// The layer, with its tree, of those the layers stand at in `pinned`, that
    /// names the block `error` says could not be read: how a read the stack does
    /// not make on its own account, a rule's body evaluated by a commit,
    /// is laid to the claim whose tree did not read through.
    ///
    /// An error of a read names the block it missed, and nothing names
    /// the tree the block is of, so each tree is walked from its root
    /// through the nodes this replica holds, asking the local archive
    /// alone, until a node links to the block. This runs only once a
    /// commit has failed, and reads nothing from a remote. `None` when
    /// the error names no block, when the block is one this replica
    /// holds that does not verify ([`corrupt`]), or when no layer's tree
    /// names it: the failure is then not a claim's.
    pub(crate) async fn blame(
        &self,
        pinned: &Pinned,
        error: &CommitError,
        store: &dyn TreeEnv,
    ) -> Option<(Entity, TreeReference)> {
        if corrupt(error) {
            return None;
        }
        let text = error.to_string();
        for (layer, revision) in self.layers.iter().zip(&pinned.revisions) {
            let Some(revision) = revision.as_ref().filter(|it| !self.is_faulted(&it.tree)) else {
                continue;
            };
            if self.names(&revision.tree, &text, store).await {
                return Some((layer.clone(), revision.tree.clone()));
            }
        }
        None
    }

    /// Whether `tree` names a block `text`, the text of a failed read,
    /// says could not be read: its root, or a block a node of it this
    /// replica holds links to. Asks the local archive alone.
    pub(crate) async fn names(
        &self,
        tree: &TreeReference,
        text: &str,
        store: &dyn TreeEnv,
    ) -> bool {
        self.finds(tree, text, store, links).await.is_some()
    }

    /// The block of `tree` that `text`, the text of a failed read, says could
    /// not be read, as [`names`](Self::names) finds it.
    pub(crate) async fn missing_block(
        &self,
        tree: &TreeReference,
        text: &str,
        store: &dyn TreeEnv,
    ) -> Option<NodeHash> {
        self.finds(tree, text, store, links).await
    }

    /// The value too large for its row that `text`, the text of a failed read,
    /// says could not be read, where a node of `tree` this replica holds has a
    /// key of it. The tree itself reads. Asks the local archive alone.
    pub(crate) async fn missing_value(
        &self,
        tree: &TreeReference,
        text: &str,
        store: &dyn TreeEnv,
    ) -> Option<NodeHash> {
        self.finds(tree, text, store, links_and_values).await
    }

    /// The name `text` holds that is the root of `tree`, or one `named_in`
    /// answers for a node of it this replica holds.
    async fn finds(
        &self,
        tree: &TreeReference,
        text: &str,
        store: &dyn TreeEnv,
        named_in: fn(&CorpusNode) -> Names,
    ) -> Option<NodeHash> {
        finds(&self.subject, tree, text, store, named_in).await
    }

    /// Whether the local store holds what `missing` names. A read that fails
    /// finds nothing.
    pub(crate) async fn holds(&self, missing: &Missing, store: &dyn TreeEnv) -> bool {
        if missing.value {
            let load = BlobLoad::new(self.archive(), missing.block.clone());
            return matches!(load.locally().perform(store).await, Ok(Some(_)));
        }
        self.holds_block(&missing.block, store).await
    }

    /// Whether the local store holds the tree block `block`.
    async fn holds_block(&self, block: &NodeHash, store: &dyn TreeEnv) -> bool {
        let read = nodes::Read::new(self.subject.clone(), block.clone());
        let read = Provider::<nodes::Read<CorpusNode>>::execute(store, read.locally());
        matches!(read.await, Ok(Some(_)))
    }

    /// `claims` as read, with every readable claim naming a tree that
    /// does not read through ([`fault`](Self::fault)) among the unread.
    pub(crate) fn sift(&self, claims: Claims) -> Claims {
        let faults = self.faults.read();
        if faults.is_empty() {
            return claims;
        }
        let Claims {
            readable,
            mut unread,
        } = claims;
        let mut kept = Vec::with_capacity(readable.len());
        for (claim, revision) in readable {
            match faults.get(&claim.tree) {
                Some(why) => {
                    let mut why = why.clone();
                    if self.lacking.read().contains_key(&claim.tree) {
                        why.stands = Some(Box::new(revision));
                    }
                    unread.push((claim, why));
                }
                None => kept.push((claim, revision)),
            }
        }
        unread.sort_by_key(|(claim, _)| Reverse(claim.standing));
        Claims {
            readable: kept,
            unread,
        }
    }

    /// The `dialog.layer/type` declarations the layers' trees hold, as
    /// last read, each layer's in the layers' order: data a peer's
    /// pointer brought (this release refuses writing one into a layer),
    /// read by nothing and reported.
    pub(crate) fn set_aside(&self) -> Vec<SetAsideLayer> {
        let held = self.held.read();
        let unreadable = {
            let pinned = self.pinned.read();
            pinned
                .reported
                .iter()
                .chain(pinned.waiting.iter())
                .cloned()
                .collect::<Vec<_>>()
        };
        unreadable
            .into_iter()
            .chain(
                self.layers
                    .iter()
                    .filter_map(|layer| held.get(layer))
                    .flat_map(|(_, aside)| aside.iter().cloned()),
            )
            .collect()
    }

    /// Read the declarations each layer's tree at `pinned` holds, for a
    /// layer whose tree moved since they were last read: one range of
    /// the attribute index a moved layer.
    ///
    /// A layer whose tree does not read there (a block under its root
    /// that no store this replica reaches holds, or one it does not hold
    /// and cannot fetch now) is held as a tree that does not read through
    /// ([`fault`](Self::fault)), and the layer is placed again in
    /// `pinned` with the claims naming it unread: blocked at its newest
    /// claim when that is one of them ([`Pinned::place`]). A read this
    /// replica's own storage failed to answer, or answered with bytes that
    /// are not the block, fails ([`judge`]).
    ///
    /// The trees are read together, a pass at a time, and what each read
    /// found is applied in the layers' order. A layer placed again is read
    /// again in the next pass: each pass either reads the tree a layer
    /// stands at or takes its claims out of the layer, so a layer takes at
    /// most one pass a claim.
    async fn read_held(&self, pinned: &mut Pinned, store: &dyn TreeEnv) -> Result<(), CommitError> {
        let archive = self.archive();
        let declares = layer_type_attr();
        let local = Local(store);
        let mut pending: Vec<usize> = (0..self.layers.len()).collect();
        while !pending.is_empty() {
            let mut moved = Vec::new();
            for index in pending {
                let layer = &self.layers[index];
                let tree = pinned
                    .revisions
                    .get(index)
                    .and_then(|revision| revision.as_ref())
                    .map(|revision| revision.tree.clone());
                let Some(tree) = tree else {
                    self.held.write().remove(layer);
                    continue;
                };
                let read = self.held.read().get(layer).map(|(read, _)| read.clone());
                if read.as_ref() != Some(&tree) {
                    moved.push((index, tree));
                }
            }
            let (archive, declares, local) = (&archive, &declares, &local);
            let read = join_all(moved.iter().map(|(_, tree)| async move {
                match claims(archive, tree, declares, None, store).await {
                    Ok(held) => Ok(Ok(held)),
                    Err(error) => {
                        let locally =
                            async { Ok(claims(archive, tree, declares, None, local).await?) };
                        judge(error.into(), locally).await
                    }
                }
            }))
            .await;
            pending = Vec::new();
            for ((index, tree), held) in moved.into_iter().zip(read) {
                let layer = &self.layers[index];
                let held = match held? {
                    Ok(held) => held,
                    Err(why) => {
                        self.fault(&tree, why);
                        self.early.write().insert(tree);
                        self.held.write().remove(layer);
                        let claims = match &pinned.at {
                            Some(primary) => {
                                self.sift(read_claims(archive, primary, layer, store).await?)
                            }
                            None => Claims::default(),
                        };
                        pinned.place(index, layer, claims);
                        pending.push(index);
                        continue;
                    }
                };
                let aside = held
                    .into_iter()
                    .map(|(of, declared, _)| SetAsideLayer {
                        reason: format!(
                            "dialog.layer/type of {of} is held in {layer}, where no stack reads it: \
                             a layer is declared in the primary"
                        ),
                        layer: of,
                        declared,
                    })
                    .collect();
                self.held.write().insert(layer.clone(), (tree, aside));
            }
        }
        Ok(())
    }

    /// The layers, in the schema's order.
    pub(crate) fn layers(&self) -> &[Entity] {
        &self.layers
    }

    /// Where the layers stand, as last read.
    pub(crate) fn pinned(&self) -> Pinned {
        self.pinned.read().clone()
    }

    /// Move `pinned` to where the links of a chain left the layers,
    /// `stood`.
    pub(crate) fn settle(&self, pinned: &mut Pinned, stood: Vec<Stood>) {
        for mut stood in stood {
            let Some(index) = self.layers.iter().position(|held| *held == stood.layer) else {
                continue;
            };
            stood.left = match stood.left {
                Left::Read(claims) => Left::Read(self.sift(claims)),
                written => written,
            };
            pinned.settle(index, stood);
            let tree = pinned.revisions[index].as_ref().map(|it| &it.tree);
            if let Some(why) = tree
                .filter(|tree| self.missed(tree).is_some())
                .and_then(|tree| self.faulted(tree))
            {
                pinned.lack(index, &self.layers[index], why);
            }
        }
    }

    /// Hold `pinned` as where the layers stand.
    pub(crate) fn set(&self, pinned: Pinned) {
        *self.pinned.write() = pinned;
    }

    /// Hold `read`, the layers as read again at the primary they are
    /// held at, when it reads a claim otherwise than the stack holds it:
    /// a claim that could not be fetched and reads now, or one that read
    /// and cannot be fetched now. Answers whether it was held. Layers
    /// held at another primary are left to [`at`](Self::at).
    pub(crate) fn adopt(&self, read: &Pinned) -> bool {
        let mut held = self.pinned.write();
        if held.at != read.at || (held.revisions == read.revisions && held.unread == read.unread) {
            return false;
        }
        *held = read.clone();
        true
    }

    /// Whether the layers were read at a primary other than `primary`.
    pub(crate) fn stale(&self, primary: Option<&Revision>) -> bool {
        !self.layers.is_empty() && self.pinned.read().at != primary.map(|head| head.tree.clone())
    }

    /// Whether a layer is held as one that does not read.
    pub(crate) fn is_blocked(&self) -> bool {
        self.pinned.read().blocked.iter().any(Option::is_some)
    }

    /// The archive the layers' trees live in.
    pub(crate) fn archive(&self) -> ArchiveScope {
        ArchiveScope::new(self.subject.clone())
    }

    /// A line of the layer at `index`, with caches of its own for what
    /// is keyed by version: a commit on the layer that loses the
    /// primary's compare-and-swap is minted again under the same version,
    /// so nothing keyed by it may reach the primary's memos.
    fn line(&self, index: usize) -> Snapshot {
        let entries = self.caches.limits.entry_capacity();
        let caches = Caches {
            causality: CausalityCache::deferred(entries),
            contexts: ContextCache::deferred(entries),
            records: dialog_search_tree::Cache::deferred(entries),
            ..self.caches.clone()
        };
        Snapshot::detached(self.subject.clone(), caches, self.own(index))
    }

    /// The line the layer at `index` mints on where every claim of it reads.
    fn own(&self, index: usize) -> Entity {
        let Some(line) = self.made_again.entity() else {
            return self.lineages[index].clone();
        };
        let (of, profile, _) = &self.line_of;
        let layer = &self.layers[index];
        crate::branch_of(of, profile, &format!("{line}\u{1f}{layer}"))
    }

    /// The line the layer at `index` mints on while `beside`, claims of
    /// its pointer this replica has not merged, stand: the layer's own
    /// line when there are none, and otherwise a line named for them.
    ///
    /// A revision minted on a line claims every revision of the line up
    /// to its edition. A claim this replica cannot read may hold its own
    /// latest revisions of the layer's line (a peer merged them and
    /// retracted the claim that named them), so a revision minted on
    /// that line over the claims it can read could take a version one of
    /// those already has. On a line named for the claims left beside, it
    /// cannot: the line is new whenever the claims are.
    pub(crate) fn lineage(&self, index: usize, beside: &[Pointed]) -> Entity {
        if beside.is_empty() {
            return self.own(index);
        }
        let mut names: Vec<String> = beside
            .iter()
            .map(|claim| format!("{}\u{1f}{}", claim.revision, claim.tree.hash().to_base58()))
            .collect();
        names.sort();
        names.dedup();
        let (of, profile, name) = &self.line_of;
        let line = self.made_again.entity();
        let name = line.as_ref().map_or(name.as_str(), Entity::as_str);
        crate::branch_of(
            of,
            profile,
            &format!(
                "{name}\u{1f}{}\u{1f}{}",
                self.layers[index],
                make_reference(names.join("\u{1e}").as_bytes()).to_base58()
            ),
        )
    }

    /// Each layer as a dispatch reads and writes it, at `pinned`.
    pub(crate) fn lines(&self, pinned: &Pinned) -> Vec<DurableLayer> {
        self.layers
            .iter()
            .enumerate()
            .map(|(index, layer)| {
                let unread = pinned.unread.get(index).cloned().unwrap_or_default();
                DurableLayer {
                    layer: layer.clone(),
                    lineage: self.own(index),
                    apart: (!unread.is_empty()).then(|| self.lineage(index, &unread)),
                    revision: pinned.revisions.get(index).cloned().flatten(),
                    contested: pinned.contested.get(index).cloned().unwrap_or_default(),
                    unread,
                    blocked: pinned.blocked.get(index).cloned().flatten(),
                    line: self.line(index),
                }
            })
            .collect()
    }

    /// Read where `primary` points the layers.
    pub(crate) async fn resolve<Env: TreeEnv>(
        &self,
        primary: Option<&Revision>,
        env: &Env,
    ) -> Result<Pinned, CommitError> {
        self.resolve_in(primary.map(|head| &head.tree), erased(env))
            .await
    }

    /// [`resolve`](Self::resolve) at `primary`, a tree of the primary,
    /// reading through `store`. A claim of a layer's pointer naming a
    /// revision this replica cannot read (a tree it does not hold and
    /// cannot fetch now, one holding no record of the revision, which a
    /// peer may sync as plain data, or one held as not reading through,
    /// [`fault`](Self::fault)) is reported ([`Pinned::reported`]); a
    /// layer whose newest claim is one stands at it all the same, and is
    /// blocked ([`Pinned::blocked`]): never placed at an older claim. The
    /// other layers answer. The declarations each layer's tree holds are
    /// read with it ([`read_held`](Self::read_held)), for a tree that
    /// moved. A read this replica's own storage failed to answer fails
    /// the resolve ([`read_claim`]).
    ///
    /// No layer's claims depend on another's, so they are asked for
    /// together, and placed in the layers' order.
    async fn resolve_in(
        &self,
        primary: Option<&TreeReference>,
        store: &dyn TreeEnv,
    ) -> Result<Pinned, CommitError> {
        let archive = self.archive();
        let mut pinned = Pinned::of(primary.cloned(), self.layers.len());
        if let Some(primary) = primary {
            let (archive, layers) = (&archive, self.layers.iter());
            let read = join_all(layers.map(|layer| read_claims(archive, primary, layer, store)));
            for (index, (layer, claims)) in self.layers.iter().zip(read.await).enumerate() {
                pinned.place(index, layer, self.sift(claims?));
            }
        }
        self.read_held(&mut pinned, store).await?;
        Ok(pinned)
    }

    /// Read again where `primary`, a tree of the primary, points the
    /// layers, after a tree was found not to read through
    /// ([`fault`](Self::fault)), and hold it when the layers are held at
    /// that primary.
    pub(crate) async fn repin(
        &self,
        primary: Option<&TreeReference>,
        store: &dyn TreeEnv,
    ) -> Result<Pinned, CommitError> {
        let pinned = self.resolve_in(primary, store).await?;
        let mut held = self.pinned.write();
        if held.at == pinned.at {
            *held = pinned.clone();
        }
        Ok(pinned)
    }

    /// Read where `primary` points the layers, and hold it. Answers
    /// whether a layer now stands somewhere other than it was held at.
    pub(crate) async fn refresh<Env: TreeEnv>(
        &self,
        primary: Option<&Revision>,
        env: &Env,
    ) -> Result<bool, CommitError> {
        let pinned = self.resolve(primary, env).await?;
        let mut held = self.pinned.write();
        let moved = held.revisions != pinned.revisions;
        *held = pinned;
        Ok(moved)
    }

    /// Whether what a layer of `pinned` held as blocked stands at is in the
    /// local archive by now, which is all that is asked: its revision, and
    /// the declarations [`read_held`](Self::read_held) goes on to read. A
    /// layer's blocks arrive one at a time, and one read before they are all
    /// there is not to be held as one that does not read. A tree held as not
    /// reading through ([`fault`](Self::fault)) is [`mended`](Self::mended), or
    /// waits for the next sync.
    async fn arrived(&self, pinned: &Pinned, store: &dyn TreeEnv) -> bool {
        let archive = &self.archive();
        let local = &Local(store);
        let blocked = pinned.blocked.iter().flatten();
        let asked = blocked.filter(|(claim, _)| !self.is_faulted(&claim.tree));
        let read = join_all(asked.map(async |(claim, _)| {
            revision_of(archive, claim, local).await.is_ok()
                && self.declares_here(&claim.tree, local).await
        }));
        read.await.contains(&true)
    }

    /// Whether the declarations the tree of a layer holds read from `local`.
    async fn declares_here(&self, tree: &TreeReference, local: &Local<'_>) -> bool {
        let declares = layer_type_attr();
        let archive = self.archive();
        let read = claims(&archive, tree, &declares, None, local).await;
        read.is_ok()
    }

    /// Whether what a commit missed of `tree` is in the local archive by now.
    async fn holds_lacked(&self, tree: &TreeReference, lacked: &Lacked, local: &Local<'_>) -> bool {
        let block = match lacked {
            Lacked::Triggers(block) => block,
            Lacked::Read(missing) => return self.holds(missing, local).await,
        };
        if let Some(block) = block
            && !self.holds_block(block, local).await
        {
            return false;
        }
        let Err(error) = self.triggers(tree, local).await else {
            return true;
        };
        // The one missed before is here, and another is not.
        let next = self.missing_block(tree, &read_failure(&error), local).await;
        if let Some(Lacked::Triggers(block)) = self.lacking.write().get_mut(tree) {
            *block = next;
        }
        false
    }

    /// Read from the local archive what a dispatch looks up in `tree`: the rules
    /// filed under each key, their bodies, and which concepts are transient.
    /// Answers the texts of the reads that failed, each once.
    pub(crate) async fn unheld_lookups(
        &self,
        tree: &TreeReference,
        local: &Local<'_>,
    ) -> Result<Vec<String>, CommitError> {
        let archive = self.archive();
        let index = Index::at(self.subject.clone(), NodeHash::from(*tree.hash()));
        let manifest = index.manifest(local).await?;
        let mut failed: Vec<String> = Vec::new();
        let mut note = |error: DialogCorpusError| {
            let text = error.to_string();
            if !failed.contains(&text) {
                failed.push(text);
            }
        };
        let mut rules = HashSet::new();
        for the in [on_attr(), reads_attr()] {
            let mut keys = HashSet::new();
            match claims(&archive, tree, &the, None, local).await {
                Ok(rows) => {
                    for (rule, key, _) in rows {
                        rules.insert(rule);
                        if let Value::Entity(key) = key {
                            keys.insert(key);
                        }
                    }
                }
                Err(error) => note(error),
            }
            for key in keys {
                let selector = Selector::new().the(the.clone()).is(Value::Entity(key));
                let bound = |key: ValueKey<Key>| key.apply_selector(&selector, &manifest);
                let min = bound(<ValueKey<Key> as KeyViewConstruct>::min());
                let max = bound(<ValueKey<Key> as KeyViewConstruct>::max());
                let range = min.into_key()..=max.into_key();
                if let Err(error) = within(&archive, tree, range, local).await {
                    note(error);
                }
            }
        }
        for the in [transient_attr(), source_attr()] {
            if let Err(error) = claims(&archive, tree, &the, None, local).await {
                note(error);
            }
        }
        for rule in &rules {
            for the in [source_attr(), on_attr()] {
                if let Err(error) = on_entity(&archive, tree, &the, rule, local).await {
                    note(error);
                }
            }
        }
        Ok(failed)
    }

    /// Whether a commit may dispatch over `tree`, of `layer`, which came back
    /// as the block it lacked arrived ([`mended`](Self::mended)): it could be
    /// refused for the next block the tree lacks, where one that goes on
    /// without the layer lands. The first such block is asked for, and where no
    /// store answers the tree is held as lacking it.
    pub(crate) async fn comes_back(
        &self,
        layer: &Entity,
        tree: &TreeReference,
        store: &dyn TreeEnv,
    ) -> bool {
        let Some(read) = self.returned.read().get(tree).copied() else {
            return true;
        };
        let local = Local(store);
        // Where not even the root says how it is read, the commit finds that.
        let Ok(failed) = self.unheld_lookups(tree, &local).await else {
            return true;
        };
        let Some(text) = failed.first() else {
            self.returned.write().remove(tree);
            return true;
        };
        let Some(block) = self.missing_block(tree, text, &local).await else {
            return true;
        };
        let ask = nodes::Read::new(self.subject.clone(), block.clone());
        let asked = Provider::<nodes::Read<CorpusNode>>::execute(store, ask).await;
        self.returned.write().remove(tree);
        // A store answers again: the dispatch asks it for what else it reads,
        // and the commits after this one ask for nothing here.
        if matches!(asked, Ok(Some(_))) {
            return true;
        }
        let lacked = match read {
            true => Lacked::Read(Missing {
                layer: layer.clone(),
                block,
                value: false,
            }),
            false => Lacked::Triggers(Some(block)),
        };
        self.lacks(tree, lacked, Unread::away(text.clone()));
        false
    }

    /// Read the rows the rules `tree` holds are found by.
    pub(crate) async fn triggers(
        &self,
        tree: &TreeReference,
        store: &dyn TreeEnv,
    ) -> Result<(), CommitError> {
        let archive = self.archive();
        for the in [on_attr(), reads_attr()] {
            claims(&archive, tree, &the, None, store).await?;
        }
        Ok(())
    }

    /// Forget the trees held as ones whose declarations were not here, or that
    /// a commit missed something of, where that is in the local archive by now.
    /// Answers whether one was.
    async fn mended(&self, store: &dyn TreeEnv) -> bool {
        let early: Vec<_> = self.early.read().iter().cloned().collect();
        let local = &Local(store);
        let read = early.iter().map(|tree| self.declares_here(tree, local));
        let read = join_all(read).await;
        let mut mended = false;
        for (tree, _) in early.iter().zip(read).filter(|(_, read)| *read) {
            // Another reader may have found meanwhile that it does not read
            // further down, which stays held.
            if self.early.write().remove(tree) {
                self.faults.write().remove(tree);
                mended = true;
            }
        }
        let lacking = self.lacking.read().clone();
        let read = lacking
            .iter()
            .map(|(tree, lacked)| self.holds_lacked(tree, lacked, local));
        let read = join_all(read).await;
        for ((tree, _), _) in lacking.iter().zip(read).filter(|(_, read)| *read) {
            let lacked = self.lacking.write().remove(tree);
            if let Some(lacked) = lacked {
                let read = matches!(lacked, Lacked::Read(_));
                self.returned.write().insert(tree.clone(), read);
                self.faults.write().remove(tree);
                mended = true;
            }
        }
        mended
    }

    /// Where `primary` points the layers: as held, when they were read
    /// at `primary`; read again otherwise, and held unless another
    /// reader or a dispatch held them somewhere else meanwhile. Answers
    /// it with whether holding it moved a layer. A read of the layers
    /// at the head they were read at costs a comparison of two trees and
    /// a copy of the revisions; only a head that moved under the stack,
    /// through another stack or another handle, reads a pointer. A layer
    /// held as blocked is asked for again in the local archive alone, and
    /// read again once what it stands at is held there, by whatever way it
    /// came: no remote is asked while it is not.
    pub(crate) async fn at(
        &self,
        primary: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<(Pinned, bool), CommitError> {
        let at = primary.map(|head| head.tree.clone());
        let mended = self.mended(store).await;
        let current = {
            let held = self.pinned.read();
            (self.layers.is_empty() || held.at == at).then(|| held.clone())
        };
        let current = match current {
            Some(held) if mended || self.arrived(&held, store).await => None,
            current => current,
        };
        if let Some(mut held) = current {
            // A dispatch of this stack's own may have moved a layer since
            // its tree was last read for declarations.
            let before = held.revisions.clone();
            self.read_held(&mut held, store).await?;
            if held.revisions != before {
                *self.pinned.write() = held.clone();
                return Ok((held, true));
            }
            return Ok((held, false));
        }
        let seen = self.pinned.read().at.clone();
        let pinned = self.resolve_in(at.as_ref(), store).await?;
        let mut held = self.pinned.write();
        if held.at != seen {
            return Ok((pinned, false));
        }
        let moved = held.revisions != pinned.revisions;
        *held = pinned.clone();
        Ok((pinned, moved))
    }
}

/// A durable layer of a stack as one dispatch reads and writes it: the
/// layer's name, the line its commits mint on, and the revision the
/// primary pointed it at when the dispatch began, which its reads see
/// and its commit builds on.
#[derive(Clone)]
pub(crate) struct DurableLayer {
    pub(crate) layer: Entity,
    pub(crate) lineage: Entity,
    pub(crate) revision: Option<Revision>,
    /// The readable claims of the layer's pointer, when they name more
    /// than one revision or stand beside one this replica cannot read
    /// ([`Pinned::contested`]): a write into the layer merges them and
    /// builds on the merge.
    pub(crate) contested: Vec<Pointed>,
    /// The claims of the layer's pointer this replica cannot read
    /// ([`Pinned::unread`]): a write into the layer leaves them as they
    /// are.
    pub(crate) unread: Vec<Pointed>,
    /// The line a write mints on while those claims stand
    /// ([`Durables::lineage`]); `None` when every claim reads.
    pub(crate) apart: Option<Entity>,
    /// The newest claim of the layer's pointer, with why, when this
    /// replica cannot read it ([`Pinned::blocked`]): the layer stands at
    /// it, and a read or a write that takes the layer fails.
    pub(crate) blocked: Option<(Pointed, Unread)>,
    line: Snapshot,
}

/// What [`DurableLayer::mint`] needs of its environment: what a commit's
/// mint needs.
pub(crate) trait MintEnv:
    Provider<BlobImport>
    + Provider<BlobRead>
    + Provider<Get>
    + Provider<Put>
    + Provider<Import>
    + Provider<nodes::Write<CorpusNode>>
    + Provider<Resolve>
    + Provider<Identify>
    + Provider<Attest>
    + Provider<ArchiveLoad>
    + Provider<nodes::Read<CorpusNode>>
    + Provider<nodes::Preload<CorpusNode>>
    + Provider<BlobLoad>
    + Provider<Fork<RemoteSite, Resolve>>
    + dialog_common::Holds
    + ConditionalSync
    + 'static
{
}

impl<T> MintEnv for T where
    T: Provider<BlobImport>
        + Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Import>
        + Provider<nodes::Write<CorpusNode>>
        + Provider<Resolve>
        + Provider<Identify>
        + Provider<Attest>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<BlobLoad>
        + Provider<Fork<RemoteSite, Resolve>>
        + dialog_common::Holds
        + ConditionalSync
        + 'static
{
}

impl DurableLayer {
    /// The layer at the pinned revision, as a line a read sees: one that
    /// fails every read that takes it, naming the layer and the block,
    /// when the layer stands at a claim this replica cannot read
    /// ([`blocked`](Self::blocked)).
    pub(crate) fn source(&self) -> Source {
        match &self.blocked {
            Some((claim, why)) => Source::unreadable(
                self.line.clone(),
                Unreadable {
                    layer: self.layer.clone(),
                    tree: claim.tree.to_string(),
                    reason: why.reason.clone(),
                },
            ),
            None => Source::detached(self.line.clone(), self.revision.clone()),
        }
    }

    /// The layer as a query reads it: [`source`](Self::source), but where
    /// only a commit is known to miss a block of the tree the layer stands
    /// at, the tree ([`Unread::stands`]).
    pub(crate) fn read(&self) -> Source {
        let stands = self
            .blocked
            .as_ref()
            .and_then(|(_, why)| why.stands.as_ref());
        match stands {
            Some(revision) => Source::detached(self.line.clone(), Some((**revision).clone())),
            None => self.source(),
        }
    }

    /// The claims `primary`, the tree of a commit of the primary, holds
    /// of the layer's pointer, read ([`read_claims`]).
    pub(crate) async fn claims_in<Env: TreeEnv>(
        &self,
        primary: &TreeReference,
        env: &Env,
    ) -> Result<Claims, CommitError> {
        let archive = ArchiveScope::new(self.line.subject());
        read_claims(&archive, primary, &self.layer, erased(env)).await
    }

    /// The layer at `base`, as a commit on it builds on.
    pub(crate) fn view_at<'a>(&'a self, base: Option<&'a Revision>) -> View<'a> {
        View::at(Live::Snapshot(&self.line), base)
    }

    /// Mint `changes`, settled, on the layer at `base`, on the line
    /// `lineage`: the layer's next
    /// tree, persisted, with the revision that records it in it. Nothing
    /// is published: the layer has no head, and the revision is named by
    /// the primary's commit that carries its pointer. `None` when the
    /// changes leave the tree as it was. `told` is [`Mint::told`].
    pub(crate) async fn mint<Env: MintEnv>(
        &self,
        base: Option<&Revision>,
        changes: Changes,
        lineage: &Entity,
        told: Option<&mut Vec<(Fact, bool)>>,
        env: &Env,
    ) -> Result<Option<Revision>, CommitError> {
        let lineage = lineage.clone();
        // What the engine alone wrote into the layer is machinery
        // (`Update::record`); the rest is the application's. A batch
        // holding any is checked here and written whole as machinery, in
        // one pass.
        let scope = if changes.has_recorded() {
            if let Some(the) = changes.reserved_application_write() {
                return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                    the.to_string(),
                )));
            }
            WriteScope::Machinery
        } else {
            WriteScope::Application
        };
        let outcome = Mint {
            view: self.view_at(base),
            changes: changes.into_stream(),
            entries: Vec::new(),
            machinery: Vec::new(),
            scope,
            allow_empty: false,
            canonicalize: false,
            amend: None,
            told,
            deferred: None,
            rebuild: None,
            keeps_level: false,
            entry: None,
        }
        .perform(env, |_, issuer| {
            let origin = origin_of(&lineage, issuer);
            (lineage.clone(), origin)
        })
        .await?;
        Ok(match outcome {
            Outcome::Unchanged(_) => None,
            Outcome::Minted(minted) => Some(minted.revision),
        })
    }
}

/// One side of a durable layer's merge: a revision and its full causal
/// context.
type Side = (Revision, Known);

/// Whether `sides` are rival merges of one history: every revision one
/// of them holds that another has not seen is a merge. A merge makes no
/// claim of its own, so every side holds the claims of the same commits,
/// merged under the same screens: the same data, told apart only by the
/// merges' own records. This is the branch pull's rival merges (two
/// replicas that pulled each other at the same moment), for any number
/// of sides and any number of merges apart: three replicas that each
/// merge the other two at once mint two merges each. Answers the merges
/// that some of them hold and others do not, or `None` when the sides are
/// not rivals.
async fn rivals(
    sides: &[Side],
    subject: &Subject,
    store: &dyn TreeEnv,
) -> Result<Option<Vec<RevisionRecord>>, CommitError> {
    let mut merges = Vec::new();
    for (index, (ours, ours_context)) in sides.iter().enumerate() {
        for (other, (theirs, theirs_context)) in sides.iter().enumerate() {
            if other == index || ours_context.context.divergence(&theirs_context.context) == 0 {
                continue;
            }
            let mine = TreeHistory::from_root(subject.clone(), ours.tree.hash(), store);
            let held = TreeHistory::from_root(subject.clone(), theirs.tree.hash(), store);
            let (novel, missing) = novelty(&ours.version(), &mine, &held).await?.into_parts();
            // What a revision with no record claims is not known, so it is
            // not taken for a merge.
            if !missing.is_empty() {
                return Ok(None);
            }
            for (_, record) in novel {
                if record.parents.len() <= 1 {
                    return Ok(None);
                }
                merges.push(record);
            }
        }
    }
    Ok(Some(merges))
}

/// Whether `context` has seen every revision `other` has.
fn covers(context: &Context, other: &Context) -> bool {
    other.iter().all(|(origin, watermark)| {
        context.observes(&Version {
            origin: *origin,
            edition: watermark.edition,
        })
    })
}

/// Integrate `theirs` into `ours`, two trees whose heads have seen something
/// of one another, reading what the two do not share.
///
/// Comparing the trees rests on our head having seen every revision our
/// tree holds, and a peer may sign a head that leaves one out. What both
/// trees hold is then no change, and the merged head would not have seen a
/// revision it descends from: a fact of it retracted there would come back
/// with every merge of a side that still holds it. Two things tell, neither
/// of which happens between honest heads: the merged head has not seen all
/// that theirs has, or it takes in a claim of a revision it has not seen,
/// where both heads left that out. The sides are then integrated again from
/// every record their tree holds, once, as on a first contact. The merged
/// head has seen the revision from there on, unless their tree holds the
/// claim and no record of it: nothing here finds that.
pub(crate) async fn integrate_difference(
    subject: &Subject,
    (ours, ours_context): (Index, &Arc<Context>),
    (theirs, theirs_context): (&Index, &Context),
    archive: ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Integrated, CommitError> {
    let from = |base, local| {
        integrate::<CommitError>(
            (base, theirs, local),
            ours_context.clone(),
            false,
            Doubted::default(),
            archive.clone(),
            store,
        )
    };
    let integrated = from(None, ours.clone()).await?;
    if !integrated.unseen && covers(&integrated.context, theirs_context) {
        return Ok(integrated);
    }
    drop(integrated);
    let empty = Index::empty_in(subject.clone());
    from(Some(&empty), ours).await
}

/// Merge `theirs` into `ours`, two revisions of one durable layer, as a
/// branch pull merges an upstream head into its own: the side that has
/// seen the other stands; otherwise every claim and record `theirs`
/// holds that `ours`'s tree does not is integrated onto that tree, screened
/// by what `ours` has seen ([`integrate`]), and a merge revision is minted
/// on `line` naming both as parents ([`record_merge`]). A merge that leaves
/// either tree as it was takes that side instead, so mutual merges quiesce.
/// Of `ours` nothing is fetched to compare the two: a block of it this
/// replica does not hold is passed over, and what `theirs` holds there is
/// read whole. Where the head of either side does not publish its context
/// ([`Known::sound`]), all that `theirs` holds is read, once: the merge minted
/// publishes one again.
async fn merge_two<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    lineage: &Entity,
    (ours, ours_context): Side,
    (theirs, theirs_context): Side,
    contexts: &ContextCache,
    store: &dyn TreeEnv,
    env: &Env,
) -> Result<Side, CommitError> {
    if ours_context.context.observes(&theirs.version()) {
        return Ok((ours, ours_context));
    }
    if theirs_context.context.observes(&ours.version()) {
        return Ok((theirs, theirs_context));
    }
    let subject = durables.subject.clone();
    let rewrites = &durables.caches.rewrites;
    let at =
        |revision: &Revision| Index::at(subject.clone(), NodeHash::from(*revision.tree.hash()));
    let mut local = at(&ours);
    if !ours_context.sound {
        let context = &ours_context.context;
        local = Box::pin(repaired(&subject, local, &ours, context, store, env)).await?;
    }
    let upstream = aligned_in(rewrites, at(&theirs), store, env).await?;
    let local = aligned_in(rewrites, local, store, env).await?;
    // A context worked out from the records may leave out what the tree
    // holds: comparing the trees rests on its leaving nothing out, and so
    // does telling that the two sides never met.
    let both_sound = ours_context.sound && theirs_context.sound;
    let strangers = both_sound && unacquainted(&ours_context.context, &theirs_context.context);
    let empty = Index::empty_in(subject.clone());
    let own = local.clone();
    let merging = async {
        if strangers || !both_sound {
            integrate::<CommitError>(
                (Some(&empty), &upstream, local),
                ours_context.context.clone(),
                strangers,
                Doubted::default(),
                durables.archive(),
                store,
            )
            .await
        } else {
            integrate_difference(
                &subject,
                (local, &ours_context.context),
                (&upstream, &theirs_context.context),
                durables.archive(),
                store,
            )
            .await
        }
    };
    let covering = try_join(
        Box::pin(covering_records(&subject, &own, &ours_context, store)),
        Box::pin(covering_records(
            &subject,
            &upstream,
            &theirs_context,
            store,
        )),
    )
    .map_err(CommitError::from);
    let (integrated, (covering, named)) = Box::pin(try_join(merging, covering)).await?;
    let Integrated {
        mut merged,
        mut delta,
        mut context,
        unseen: _,
    } = integrated;
    if !both_sound {
        // The head minted says it leaves nothing out, so it has seen what
        // either side had, though the record of it is gone, and every claim
        // a record of either covers, whose writer the side had seen.
        context.merge(&theirs_context.context);
        for (records, head) in [(&covering, &ours), (&named, &theirs)] {
            record_covered(&mut context, records, head);
        }
    }
    if !covering.is_empty() {
        // What our side retracted of a writer its context leaves out was
        // new to it, and came back: our own records take it again.
        persist(&subject, &mut delta, env).await?;
        let records = stream::iter(covering.into_iter().map(Ok));
        let screened = screen_history(records, merged.clone(), store);
        let mending = merged
            .edit()
            .integrate_in_turn(screened, stream::empty(), &store);
        delta = ArchiveDelta::zero();
        merged = Box::pin(mending).await?.persist(delta.nodes())?;
    }
    let tree = TreeReference::from(*merged.root().as_bytes());
    if tree == theirs.tree {
        return Ok((theirs, theirs_context));
    }
    if tree == ours.tree {
        return Ok((ours, ours_context));
    }
    let authority = Identify.perform(env).await?;
    let revision = ours
        .merge(&theirs, tree, lineage.clone(), authority.did())
        .map_err(DialogCorpusError::from)?;
    let carried = durables
        .caches
        .dropped
        .advance(&mut context, revision.version());
    let revision = record_merge::<_, CommitError>(
        revision,
        (
            authority.profile(),
            vec![ours.version(), theirs.version()],
            &carried,
        ),
        &context,
        &[held(&ours, &ours_context.context)],
        (&mut merged, &mut delta),
        store,
        env,
    )
    .await?;
    persist(&subject, &mut delta, env).await?;
    let context = Arc::new(context);
    contexts.insert(revision.version(), context.clone());
    let known = Known {
        context,
        sound: true,
        told: true,
    };
    Ok((revision, known))
}

/// Settle where `layer` stands: `claims` are the readable pointer claims
/// the primary holds of it, `unread` those this replica cannot read, and
/// `ours` the revision the primary pointed it at before a pull. When the
/// claims name more than one revision, a pull merged two primaries that
/// each moved the layer, and `last` would pick one of them; instead the
/// revisions are merged as a branch pull merges two heads
/// ([`merge_claims`]).
///
/// Answers the pointer facts that leave the primary naming the merged
/// revision: the retraction of every claim it descends from and the
/// pointer to it, written beside the claims it does not descend from
/// when there are any ([`point`]). Empty when the claims this replica
/// can merge name one revision, under one name or both, or when it can
/// read none of them: the layer then stands at its newest claim, and no
/// older revision, `ours` included, is pointed at again beside it.
pub(crate) async fn merge<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    layer: &Entity,
    claims: &[Pointed],
    unread: &[Pointed],
    ours: Option<&Revision>,
    env: &Env,
) -> Result<Changes, CommitError> {
    let mut changes = Changes::new();
    let merged = Box::pin(merge_claims(
        &Finds::over(durables),
        layer,
        claims,
        unread,
        ours,
        env,
    ))
    .await?;
    match (&merged.revision, ours) {
        (Some(revision), _) if merged.moved => point(
            &mut changes,
            layer,
            revision,
            &merged.retract,
            merged.apart.is_some(),
        ),
        _ => {}
    }
    Ok(changes)
}

/// Write into `changes` the pointer of `layer` at `revision`, a revision
/// descending from every claim of `retract`, each of which is retracted.
///
/// With no claim left unmerged the pointer is written under `last`, which
/// supersedes whatever else the cells hold. `apart`, when a claim stands
/// that the revision does not descend from (one this replica cannot
/// read, or a side its merge could not read through), it is written
/// beside the claims instead, so the only claims it retires are those it
/// retracts by name: a replica never retracts or supersedes a claim
/// whose tree it has not read.
pub(crate) fn point(
    changes: &mut Changes,
    layer: &Entity,
    revision: &Revision,
    retract: &[Pointed],
    apart: bool,
) {
    let pointer = Pointer { layer, revision };
    let named = pointer.named();
    let mut stands = false;
    let mut retracted: Vec<(&Entity, &TreeReference)> = Vec::new();
    for claim in retract {
        if retracted.contains(&(&claim.revision, &claim.tree)) {
            continue;
        }
        retracted.push((&claim.revision, &claim.tree));
        // The claim that already names the revision stands as it is.
        if apart && Some(&claim.revision) == named.as_ref() && claim.tree == revision.tree {
            stands = true;
            continue;
        }
        changes.dissociate(
            branch_revision_attr(),
            layer.clone(),
            Value::Entity(claim.revision.clone()),
        );
        changes.dissociate(branch_tree_attr(), layer.clone(), tree_value(&claim.tree));
    }
    if !apart {
        pointer.assert(changes);
    } else if !stands {
        pointer.assert_beside(changes);
    }
}

/// What [`merge_claims`] makes of the claims of one layer's pointer.
pub(crate) struct Merged {
    /// The revision the layer stands at, which a write builds on: the
    /// merge of every claim this replica could read through. `None` when
    /// it could read none: a write then builds on nothing.
    pub(crate) revision: Option<Revision>,
    /// The claims the revision descends from: what a pointer to it, or
    /// to a revision built on it, retracts.
    pub(crate) retract: Vec<Pointed>,
    /// The readable claims it does not descend from: sides whose tree
    /// this replica holds too little of to merge, left as they are.
    pub(crate) beside: Vec<Pointed>,
    /// The claims found here not to read, each with why: one whose
    /// revision does not read, or whose tree is held as not reading
    /// through. The claims the caller named as unread already are not
    /// among them.
    pub(crate) unread: Vec<(Pointed, Unread)>,
    /// The line to mint the layer's next tree on, when a claim stands
    /// that the revision does not descend from ([`Durables::lineage`]):
    /// its pointer is then written beside the claims ([`point`]).
    pub(crate) apart: Option<Entity>,
    /// Whether the revision merges more than one named revision, so the
    /// pointer has to be written even by a caller that mints nothing.
    pub(crate) moved: bool,
}

/// The full causal context of `revision`, read through `store`.
pub(crate) async fn context_of(
    revision: &Revision,
    contexts: &ContextCache,
    subject: &Subject,
    store: &dyn TreeEnv,
) -> Result<Known, CommitError> {
    let history = TreeHistory::from_root(subject.clone(), revision.tree.hash(), store);
    Ok(full_context(revision, contexts, subject, &store, &history).await?)
}

/// Merge the claims of `layer`'s pointer this replica can read, and
/// answer the revision a write into the layer builds on, with what a
/// pointer to it retracts and what it leaves beside ([`Merged`]): no
/// revision when no claim reads.
///
/// Every revision another named one has seen is dropped. When the rest
/// are rival merges of one history ([`rivals`]), the greatest version
/// stands, which every replica chooses alike. Otherwise they are merged
/// one into the next ([`merge_two`]), starting from the one that holds
/// this replica's own latest revision of the line the merges mint on
/// (`ours` joins them when no claim holds it any more), so no merge
/// minted on that line claims a revision of it its tree does not hold:
/// each claim keeps the version that wrote it, so a contested
/// single-valued cell elects what the cardinality-one election picks of
/// the claims, by edition and then the tie-break, whichever replica
/// merges, in whatever order.
///
/// A claim is merged only when this replica reads all the merge reads
/// of it. One whose revision does not read ([`read_claim`]), whose tree
/// is held as not reading through ([`Durables::fault`]), whose
/// context does not, or whose tree the merge cannot read through (a root
/// held with the blocks under it missing) is no side of the merge: it is
/// not retracted, the pointer to the merged revision is written beside
/// it, and it waits for a replica that reads it, which may be this one
/// later. What tells a claim this replica cannot read from a read its own
/// storage failed is the same as for a claim's revision ([`judge`]).
///
/// `ours` is read by the same test: when the merge cannot read through
/// it (its tree may be a peer's, or built on one), it is no side of the
/// merge either, and is among the claims answered as unread. A sync
/// never fails for a block missing from a tree a peer wrote.
pub(crate) async fn merge_claims<Env: MintEnv + TreeEnv>(
    durables: &Finds<'_>,
    layer: &Entity,
    claims: &[Pointed],
    unread: &[Pointed],
    mut ours: Option<&Revision>,
    env: &Env,
) -> Result<Merged, CommitError> {
    let archive = durables.archive();
    let store = erased(env);
    let local = Local(store);
    let mut unread: Vec<Pointed> = unread.to_vec();
    // The claims found unread here, each with why.
    let mut found: Vec<(Pointed, Unread)> = Vec::new();
    let mut named: Vec<Revision> = Vec::new();
    // Each readable claim, with the revision among `named` it names.
    let mut readable: Vec<(&Pointed, usize)> = Vec::new();
    for claim in claims {
        if let Some(why) = durables.faulted(&claim.tree) {
            if !unread.contains(claim) {
                unread.push(claim.clone());
                found.push((claim.clone(), why));
            }
            continue;
        }
        // Claims an older release wrote name a revision by its older
        // name; one revision under both names is still one revision.
        let claimed = Version::current_of(&claim.revision);
        if let Some(at) = named
            .iter()
            .position(|held| claimed.as_ref() == Some(&held.entity()))
        {
            readable.push((claim, at));
            continue;
        }
        match read_claim(&archive, claim, store).await? {
            Ok(revision) => {
                readable.push((claim, named.len()));
                named.push(revision);
            }
            Err(why) => {
                if !unread.contains(claim) {
                    unread.push(claim.clone());
                    found.push((claim.clone(), why));
                }
            }
        }
    }
    let index = durables
        .layers
        .iter()
        .position(|held| held == layer)
        .ok_or_else(|| CommitError::UnboundLayer {
            attribute: "dialog.branch/revision".into(),
            layer: layer.to_string(),
        })?;
    if named.is_empty() {
        return Ok(Merged {
            revision: None,
            retract: Vec::new(),
            beside: Vec::new(),
            apart: (!unread.is_empty()).then(|| durables.lineage(index, &unread)),
            unread: found,
            moved: false,
        });
    }
    let claimed = |sides: &dyn Fn(usize) -> bool| -> Vec<Pointed> {
        readable
            .iter()
            .filter(|(_, at)| sides(*at))
            .map(|(claim, _)| (*claim).clone())
            .collect()
    };
    if named.len() == 1 {
        return Ok(Merged {
            revision: Some(named.remove(0)),
            retract: claimed(&|_| true),
            beside: Vec::new(),
            apart: (!unread.is_empty()).then(|| durables.lineage(index, &unread)),
            unread: found,
            moved: false,
        });
    }
    // A memo of this merge's own: a revision minted here and not pointed
    // at is never read again, so nothing keyed by its version may reach
    // the layer's or the primary's memos.
    let contexts = ContextCache::with_capacity(durables.caches.limits.entry_capacity());
    let subject = Subject::from(archive.subject().clone());
    let mut sides: Vec<(usize, Side)> = Vec::new();
    // The named revisions this replica cannot merge.
    let mut skipped: Vec<usize> = Vec::new();
    for (at, revision) in named.iter().enumerate() {
        let context = match context_of(revision, &contexts, &subject, store).await {
            Ok(context) => Ok(context),
            Err(error) => judge(error, context_of(revision, &contexts, &subject, &local)).await?,
        };
        match context {
            Ok(context) => sides.push((at, (revision.clone(), context))),
            Err(_) => skipped.push(at),
        }
    }
    // A side the merge cannot read through is left out and the merge
    // made again without it, on the line named for what is then left
    // beside: at most once a side.
    let (merged, lineage) = loop {
        let beside: Vec<Pointed> = unread
            .iter()
            .cloned()
            .chain(claimed(&|at| skipped.contains(&at)))
            .collect();
        let lineage = durables.lineage(index, &beside);
        let taking: Vec<(usize, Side)> = sides
            .iter()
            .filter(|(at, _)| !skipped.contains(at))
            .cloned()
            .collect();
        if taking.is_empty() {
            // No side reads through: the layer stands where it stood.
            let at = readable.first().map_or(0, |(_, at)| *at);
            return Ok(Merged {
                revision: Some(named[at].clone()),
                retract: claimed(&|side| side == at),
                beside: claimed(&|side| side != at),
                apart: Some(
                    durables.lineage(
                        index,
                        &unread
                            .iter()
                            .cloned()
                            .chain(claimed(&|side| side != at))
                            .collect::<Vec<_>>(),
                    ),
                ),
                unread: found,
                moved: false,
            });
        }
        let merging = merge_sides(durables, &lineage, taking, ours, &contexts, env);
        match Box::pin(merging).await? {
            Ok(merged) => break (merged, lineage),
            // The revision the layer stood at before the pull does not
            // read through: it is set aside as an unread claim is, and
            // the merge is made again without it, on a line named for
            // it too. What it holds is not dropped: no claim the merge
            // reads holds it any more, so a claim this replica cannot
            // read retired it, and that claim, which descends from it,
            // stands beside the merge.
            Err((usize::MAX, why)) => {
                if let Some(claim) = ours.take().and_then(|ours| Pointed::naming(layer, ours))
                    && !unread.contains(&claim)
                {
                    unread.push(claim.clone());
                    found.push((claim, why));
                }
            }
            Err((at, _)) => skipped.push(at),
        }
    };
    let beside = claimed(&|at| skipped.contains(&at));
    let entity = merged.entity();
    Ok(Merged {
        revision: Some(merged),
        retract: claimed(&|at| !skipped.contains(&at)),
        apart: (!unread.is_empty() || !beside.is_empty()).then_some(lineage),
        moved: named.len() - skipped.len() > 1 || named.iter().all(|held| held.entity() != entity),
        beside,
        unread: found,
    })
}

/// Merge `sides`, revisions of one durable layer each with the index its
/// caller knows it by, into one revision, minting on `lineage`. `Err` of
/// a side's index, and why, when the merge cannot read through that
/// side's tree: the side whose tree names the block that did not read,
/// whether it is the side being merged in or one merged in before it
/// (`usize::MAX` for `ours`). Nothing the merge minted is named by
/// anything, and the caller merges again without it.
async fn merge_sides<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    lineage: &Entity,
    sides: Vec<(usize, Side)>,
    ours: Option<&Revision>,
    contexts: &ContextCache,
    env: &Env,
) -> Result<Result<Revision, (usize, Unread)>, CommitError> {
    let store = erased(env);
    let local = Local(store);
    let subject = durables.subject.clone();
    // A side that another has seen adds nothing. Two can each say to have seen
    // the other, where a peer lies or signed two trees under one version, so a
    // side left out leaves none out itself: one is kept at least, the same
    // whatever order the sides came in.
    let mut kept: Vec<(usize, Side)> = sides;
    kept.sort_by_key(|(_, (revision, _))| revision.entity().to_string());
    let mut at = 0;
    while at < kept.len() {
        let version = kept[at].1.0.version();
        let seen = (kept.iter().enumerate())
            .any(|(other, (_, (_, known)))| other != at && known.context.observes(&version));
        match seen {
            true => drop(kept.remove(at)),
            false => at += 1,
        }
    }
    // The revision the primary pointed the layer at before the pull joins
    // as a side of its own when no claim holds it any more: what it holds
    // is merged rather than dropped.
    if let Some(ours) = ours
        && !kept
            .iter()
            .any(|(_, (_, known))| known.context.observes(&ours.version()))
    {
        let context = match context_of(ours, contexts, &subject, store).await {
            Ok(context) => Ok(context),
            Err(error) => judge(error, context_of(ours, contexts, &subject, &local)).await?,
        };
        match context {
            Ok(context) => kept.push((usize::MAX, (ours.clone(), context))),
            Err(why) => return Ok(Err((usize::MAX, why))),
        }
    }
    // The side the merges build on: the one holding this replica's own
    // latest revision of the layer, the side whose context holds the
    // highest watermark of this replica's origin on the line the merges
    // mint on. A merge is minted on that line, and its context then
    // claims every revision of the line up to its edition, since one
    // origin's revisions form a chain. Built on a side that does not
    // hold the line's latest revision, it would claim a history its tree
    // does not hold, and the next merge would screen that revision's
    // claims out as seen and removed. The pointer the primary elected
    // before the pull does not say which side that is: a plain pull, or
    // a sync that failed after its pull, leaves the primary holding
    // another replica's claim elected over this replica's own.
    let own = origin_of(lineage, &Identify.perform(env).await?.did());
    let first = kept
        .iter()
        .enumerate()
        .filter_map(|(at, (_, (_, known)))| known.context.get(&own).map(|mark| (mark.edition, at)))
        .max_by_key(|(edition, at)| (*edition, Reverse(*at)))
        .map_or(0, |(_, at)| at);
    if kept.len() > 1 {
        let plain: Vec<Side> = kept.iter().map(|(_, side)| side.clone()).collect();
        let rival = match rivals(&plain, &subject, store).await {
            Ok(rival) => rival,
            // Sides whose histories do not read here are merged, and the
            // merge finds which of them it cannot read through.
            Err(error) => judge(error, rivals(&plain, &subject, &local))
                .await?
                .unwrap_or(None),
        };
        if let Some(merges) = rival {
            // Another replica may have taken one of those dropped already.
            // The next revision of its line carries its record (see
            // `dropped`).
            let contexts = plain.iter().map(|(_, known)| &*known.context);
            durables.caches.dropped.keep(merges, contexts);
            return Ok(Ok(plain
                .into_iter()
                .map(|(revision, _)| revision)
                .max_by_key(Revision::version)
                .expect("more than one side")));
        }
    }
    let (base, mut acc) = kept.remove(first);
    // The sides merged into `acc` so far, each with its tree.
    let mut taken: Vec<(usize, TreeReference)> = vec![(base, acc.0.tree.clone())];
    for (at, next) in kept {
        let stood = next.0.tree.clone();
        let merging = merge_two(
            durables,
            lineage,
            acc.clone(),
            next.clone(),
            contexts,
            store,
            env,
        );
        acc = match Box::pin(merging).await {
            Ok(side) => side,
            Err(error) => {
                let locally = merge_two(durables, lineage, acc, next, contexts, &local, env);
                match judge(error, Box::pin(locally)).await? {
                    Ok(side) => side,
                    // The side that does not read through is the one
                    // whose tree names the block that did not read: the
                    // side merged in now, or one merged in before it.
                    // When no tree names it, the side merged in now.
                    Err(unread) => {
                        let mut blamed = at;
                        if !durables.names(&stood, &unread.reason, store).await {
                            for (side, tree) in &taken {
                                if durables.names(tree, &unread.reason, store).await {
                                    blamed = *side;
                                    break;
                                }
                            }
                        }
                        return Ok(Err((blamed, unread)));
                    }
                }
            }
        };
        taken.push((at, stood));
    }
    Ok(Ok(acc.0))
}

#[cfg(test)]
mod tests {
    use dialog_search_tree::DialogSearchTreeError;
    use dialog_storage::DialogStorageError;

    use super::{CommitError, DialogCorpusError, unreadable_claim};

    fn missing() -> DialogSearchTreeError {
        DialogSearchTreeError::Node("Block not found in storage: a block".into())
    }

    fn failed() -> DialogSearchTreeError {
        DialogSearchTreeError::Storage(DialogStorageError::Storage("the disk failed".into()))
    }

    fn corrupt() -> DialogSearchTreeError {
        DialogSearchTreeError::Storage(DialogStorageError::Verification(
            "Retrieved bytes did not match the provided hash".into(),
        ))
    }

    /// A claim naming content this replica cannot read (a block it does
    /// not hold, bytes that are not the block named, no record of the
    /// revision) is set aside; a read the storage could not answer now
    /// is not set aside, whether it arrives through the tree or through a
    /// read of the corpus, and fails instead, so a retry may read it.
    #[dialog_common::test]
    fn it_tells_unreadable_content_from_a_read_that_failed_now() {
        assert!(unreadable_claim(&CommitError::Tree(missing())));
        assert!(unreadable_claim(&CommitError::Fact(missing().into())));
        assert!(unreadable_claim(&CommitError::Fact(corrupt().into())));
        assert!(unreadable_claim(&CommitError::Induction(
            "the tree holds no record of the revision".into()
        )));

        let through_corpus = DialogCorpusError::from(failed());
        assert!(
            matches!(&through_corpus, DialogCorpusError::Storage(_)),
            "{through_corpus:?}"
        );
        assert!(!unreadable_claim(&CommitError::Fact(through_corpus)));
        assert!(!unreadable_claim(&CommitError::Tree(failed())));
    }
}

#[cfg(test)]
mod format_tests;
