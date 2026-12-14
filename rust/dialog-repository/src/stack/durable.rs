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
//! head states but the tree root and the head's signature. The tree
//! root is the pointer's, and a layer's head is never published, so it
//! needs no signature.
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
//! read. A claim it cannot read (content that does not read, or a tree
//! it does not hold and cannot fetch now, [`read_claim`]) is passed over
//! and reported: the layer stands at the greatest claim that reads, a
//! write builds on that claim merged with every other the replica reads,
//! and its pointer is written beside the unread claim ([`point`]), on a
//! line named for it ([`Durables::lineage`]). Whichever replica reads
//! both claims merges them, this one included once it can.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Arc;

use base58::{FromBase58 as _, ToBase58 as _};
use dialog_capability::access::AuthorizationFailure;
use dialog_capability::{Command, Did, Provider, Resume, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSync;
use dialog_corpus::history::{
    CausalityCache, Context, ContextCache, Edition, History as _, REVISION_ATTRIBUTE,
    RevisionRecord, TreeHistory, Version, novelty,
};
use dialog_corpus::merge::unacquainted;
use dialog_corpus::tree::{CorpusNode, WriteScope, fetch_spilled};
use dialog_corpus::{
    AttributeKey, AttributeKeyPart, Changes, DialogCorpusError, Entity, EntityKeyPart, Fact, Index,
    Key, KeyViewMut as _, Relation, State, Statement as _, Update as _, Value, make_reference,
};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, OperatorExt as _};
use dialog_effects::blob::{Import as BlobImport, Load as BlobLoad, Read as BlobRead};
use dialog_effects::memory::Resolve;
use dialog_search_tree::{NoveltyOp, nodes};
use futures_util::StreamExt as _;
use parking_lot::RwLock;

use dialog_capability::Fork;

use crate::placement::{
    Pointer, SetAsideLayer, branch_revision_attr, branch_tree_attr, layer_type_attr, tree_value,
};
use crate::repository::branch::context::{full_context, held};
use crate::repository::source::{Caches, Live, Source, View};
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
async fn cell(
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
    let tree = Index::at(
        Subject::from(archive.subject().clone()),
        NodeHash::from(*root.hash()),
    );
    let mut start = <AttributeKey<Key> as dialog_corpus::KeyViewConstruct>::min()
        .set_attribute(AttributeKeyPart::from(the));
    let mut end = <AttributeKey<Key> as dialog_corpus::KeyViewConstruct>::max()
        .set_attribute(AttributeKeyPart::from(the));
    if let Some(of) = of {
        start = start.set_entity(EntityKeyPart::from(of));
        end = end.set_entity(EntityKeyPart::from(of));
    }
    let (start, end) = (start.into_key(), end.into_key());
    let storage = store;
    let entries = tree.stream_range(start..=end, &storage);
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
            claims.push((fact.of, fact.is, datum.versions().copied().collect()));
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
    let revisions = cell(archive, root, &branch_revision_attr(), layer, store).await?;
    let trees = cell(archive, root, &branch_tree_attr(), layer, store).await?;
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

/// A `dialog.branch/tree` value read back as a tree.
fn tree_reference(text: &str) -> Option<TreeReference> {
    let bytes: [u8; 32] = text.from_base58().ok()?.try_into().ok()?;
    Some(TreeReference::from(bytes))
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
/// Either way the claim is left as it is and reported, and the layer
/// stands at the greatest claim that does read.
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
async fn judge<T>(
    error: CommitError,
    locally: impl Future<Output = Result<T, CommitError>>,
) -> Result<Result<T, Unread>, CommitError> {
    if unreadable_claim(&error) {
        return Ok(Err(Unread {
            reason: error.to_string(),
            later: false,
        }));
    }
    match locally.await {
        Ok(read) => Ok(Ok(read)),
        Err(held) if unreadable_claim(&held) => Ok(Err(Unread {
            reason: format!(
                "it is not held in the local archive and could not be fetched now: {error}"
            ),
            later: true,
        })),
        Err(_) => Err(error),
    }
}

/// A store answering from the local archive alone: every node read, block
/// load and blob load it performs is local, so a block this replica does
/// not hold reads as absent instead of being fetched, and nothing is
/// read ahead. How a read that failed is asked again to tell a block
/// that is not here from a storage that failed ([`judge`]).
pub(crate) struct Local<'a>(pub(crate) &'a dyn TreeEnv);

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

/// The report of `layer`, a durable layer whose pointer names a revision
/// in `tree` this replica cannot read, for `reason`.
fn unreadable(layer: &Entity, tree: &TreeReference, reason: String) -> SetAsideLayer {
    SetAsideLayer {
        layer: layer.clone(),
        declared: Value::Entity(crate::LayerType::Branch.entity()),
        reason: format!(
            "the primary points {layer} at a revision in the tree {tree:?}, which this replica \
             cannot read ({reason}): the layer reads as empty and takes no write"
        ),
    }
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
    /// The layers whose pointer names a revision this replica cannot
    /// read, a tree it does not hold or one holding no record of the
    /// revision: each set aside, read as empty, refused a write, and
    /// reported ([`Durables::set_aside`]).
    pub(crate) aside: Vec<SetAsideLayer>,
    /// The claims of a layer's pointer this replica cannot read, passed
    /// over for a claim of the same layer it can: the layer reads and
    /// takes writes at that one, the claim is left as it is, and each
    /// claim passed over is reported ([`Durables::set_aside`]).
    pub(crate) passed: Vec<SetAsideLayer>,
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
}

impl Pinned {
    /// `count` layers read at `at`, each pointed nowhere.
    pub(crate) fn of(at: Option<TreeReference>, count: usize) -> Self {
        Self {
            at,
            revisions: vec![None; count],
            aside: Vec::new(),
            passed: Vec::new(),
            waiting: Vec::new(),
            contested: vec![Vec::new(); count],
            unread: vec![Vec::new(); count],
        }
    }

    /// Whether the layer named `layer` is set aside: its pointer names
    /// a revision this replica cannot read.
    pub(crate) fn is_aside(&self, layer: &Entity) -> bool {
        self.aside.iter().any(|aside| aside.layer == *layer)
    }

    /// Hold the layer at `index`, named `layer`, as `claims` read it: at
    /// the greatest claim that reads; every claim that does not passed
    /// over and reported, or the layer set aside when none reads; and
    /// the layer reported as waiting on a merge when its readable claims
    /// name more than one revision.
    pub(crate) fn place(&mut self, index: usize, layer: &Entity, claims: Claims) {
        self.aside.retain(|aside| aside.layer != *layer);
        self.passed.retain(|passed| passed.layer != *layer);
        self.waiting.retain(|waiting| waiting.layer != *layer);
        let Claims { readable, unread } = claims;
        // A layer no claim of which reads is set aside when what its
        // claims name is content that does not read. When one of them is
        // only out of reach now, the layer stands nowhere yet: it reads
        // as empty and takes writes, beside the claims.
        let stands = !readable.is_empty();
        if !stands && unread.iter().all(|(_, unread)| !unread.later) {
            if let Some((claim, unread)) = unread.first() {
                self.aside
                    .push(unreadable(layer, &claim.tree, unread.reason.clone()));
            }
        } else {
            for (claim, unread) in &unread {
                self.passed
                    .push(passed_over(layer, claim, unread.reason.clone(), stands));
            }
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
            Left::Written(beside) => {
                // The pointer the commit wrote, and every readable claim
                // it left beside it.
                let own = revision
                    .as_ref()
                    .and_then(|revision| Pointed::naming(&layer, revision));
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
    /// link minted, leave it.
    pub(crate) fn read(durables: &Durables, layer: Entity, claims: Claims) -> Self {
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
    /// revision descends from; these readable claims stand beside it,
    /// sides a merge could not read through.
    Written(Vec<Pointed>),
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
/// cannot read, passed over: for one it can read when the layer
/// `stands` at one, and for none otherwise.
fn passed_over(layer: &Entity, claim: &Pointed, reason: String, stands: bool) -> SetAsideLayer {
    let reads = if stands {
        "reads and takes writes at the greatest claim this replica can read"
    } else {
        "reads as empty and takes writes, no claim of it reading here yet"
    };
    SetAsideLayer {
        layer: layer.clone(),
        declared: Value::Entity(crate::LayerType::Branch.entity()),
        reason: format!(
            "the primary points {layer} at the revision {} in the tree {:?}, which this \
             replica cannot read ({reason}): the claim is passed over and left as it is, and the \
             layer {reads}, until a replica that reads every claim merges them",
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
            subject: primary.subject(),
            caches: primary.caches(),
            pinned: RwLock::new(Pinned::default()),
            held: RwLock::new(HashMap::new()),
        }
    }

    /// These layers, carrying what `earlier`, the durables they replace,
    /// read of the declarations a layer's tree holds.
    pub(crate) fn carrying(self, earlier: &Durables) -> Self {
        *self.held.write() = earlier.held.read().clone();
        self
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
                .aside
                .iter()
                .chain(pinned.passed.iter())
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
    /// the attribute index a moved layer. A layer whose tree does not
    /// read is set aside in `pinned` ([`Pinned::aside`]); a read that
    /// could not be made now fails ([`unreadable_content`]).
    async fn read_held(&self, pinned: &mut Pinned, store: &dyn TreeEnv) -> Result<(), CommitError> {
        let archive = self.archive();
        let declares = layer_type_attr();
        for (index, layer) in self.layers.iter().enumerate() {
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
            if read.as_ref() == Some(&tree) {
                continue;
            }
            let held = match claims(&archive, &tree, &declares, None, store).await {
                Ok(held) => held,
                Err(error) if !unreadable_content(&error) => return Err(error.into()),
                Err(error) => {
                    pinned.revisions[index] = None;
                    pinned
                        .aside
                        .push(unreadable(layer, &tree, error.to_string()));
                    self.held.write().remove(layer);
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
            causality: CausalityCache::with_capacity(entries),
            contexts: ContextCache::with_capacity(entries),
            records: dialog_search_tree::Cache::with_capacity(entries),
            ..self.caches.clone()
        };
        Snapshot::detached(self.subject.clone(), caches, self.lineages[index].clone())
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
            return self.lineages[index].clone();
        }
        let mut names: Vec<String> = beside
            .iter()
            .map(|claim| format!("{}\u{1f}{}", claim.revision, claim.tree.hash().to_base58()))
            .collect();
        names.sort();
        names.dedup();
        let (of, profile, name) = &self.line_of;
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
                    lineage: self.lineages[index].clone(),
                    apart: (!unread.is_empty()).then(|| self.lineage(index, &unread)),
                    revision: pinned.revisions.get(index).cloned().flatten(),
                    aside: pinned.is_aside(layer),
                    contested: pinned.contested.get(index).cloned().unwrap_or_default(),
                    unread,
                    line: self.line(index),
                }
            })
            .collect()
    }

    /// Each layer as a read sees it now, with its name.
    pub(crate) fn sources(&self) -> Vec<(Entity, Source)> {
        self.lines(&self.pinned())
            .into_iter()
            .map(|line| (line.layer.clone(), line.source()))
            .collect()
    }

    /// Read where `primary` points the layers.
    pub(crate) async fn resolve<Env: TreeEnv>(
        &self,
        primary: Option<&Revision>,
        env: &Env,
    ) -> Result<Pinned, CommitError> {
        self.resolve_in(primary, erased(env)).await
    }

    /// [`resolve`](Self::resolve), reading through `store`. A claim of a
    /// layer's pointer naming a revision this replica cannot read (a tree
    /// it does not hold and cannot fetch now, or one holding no record of
    /// the revision, which a peer may sync as plain data) is passed over
    /// for the greatest claim it can read ([`Pinned::passed`]); a layer
    /// none of whose claims reads is set aside ([`Pinned::aside`]): it
    /// reads as empty and the other layers answer. A read this replica's
    /// own storage failed to answer fails the resolve ([`read_claim`]).
    async fn resolve_in(
        &self,
        primary: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<Pinned, CommitError> {
        let archive = self.archive();
        let mut pinned = Pinned::of(primary.map(|head| head.tree.clone()), self.layers.len());
        for (index, layer) in self.layers.iter().enumerate() {
            let claims = match primary {
                Some(primary) => read_claims(&archive, &primary.tree, layer, store).await?,
                None => Claims::default(),
            };
            pinned.place(index, layer, claims);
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
        let mut pinned = self.resolve(primary, env).await?;
        self.read_held(&mut pinned, erased(env)).await?;
        let mut held = self.pinned.write();
        let moved = held.revisions != pinned.revisions;
        *held = pinned;
        Ok(moved)
    }

    /// Where `primary` points the layers: as held, when they were read
    /// at `primary`; read again otherwise, and held unless another
    /// reader or a dispatch held them somewhere else meanwhile. Answers
    /// it with whether holding it moved a layer. A read of the layers
    /// at the head they were read at costs a comparison of two trees and
    /// a copy of the revisions; only a head that moved under the stack,
    /// through another stack or another handle, reads a pointer.
    pub(crate) async fn at(
        &self,
        primary: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<(Pinned, bool), CommitError> {
        let at = primary.map(|head| head.tree.clone());
        let current = {
            let held = self.pinned.read();
            (self.layers.is_empty() || held.at == at).then(|| held.clone())
        };
        if let Some(mut held) = current {
            // A dispatch of this stack's own may have moved a layer since
            // its tree was last read for declarations.
            let aside = held.aside.len();
            self.read_held(&mut held, store).await?;
            if held.aside.len() != aside {
                *self.pinned.write() = held.clone();
                return Ok((held, true));
            }
            return Ok((held, false));
        }
        let seen = self.pinned.read().at.clone();
        let mut pinned = self.resolve_in(primary, store).await?;
        self.read_held(&mut pinned, store).await?;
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
    /// Whether the layer is set aside: its pointer names a revision this
    /// replica cannot read, so it reads as empty and a write into it is
    /// refused with [`CommitError::UnboundLayer`].
    pub(crate) aside: bool,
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
    /// The layer at the pinned revision, as a line a read sees.
    pub(crate) fn source(&self) -> Source {
        Source::detached(self.line.clone(), self.revision.clone())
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
    /// changes leave the tree as it was.
    pub(crate) async fn mint<Env: MintEnv>(
        &self,
        base: Option<&Revision>,
        changes: Changes,
        lineage: &Entity,
        env: &Env,
    ) -> Result<Option<Revision>, CommitError> {
        let lineage = lineage.clone();
        let outcome = Mint {
            view: self.view_at(base),
            changes: changes.into_stream(),
            entries: Vec::new(),
            machinery: Vec::new(),
            scope: WriteScope::Application,
            allow_empty: false,
            canonicalize: false,
            amend: None,
            rebuild: None,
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
type Side = (Revision, Arc<Context>);

/// Whether `sides` are rival merges of one history: every revision one
/// of them holds that another has not seen is a merge. A merge makes no
/// claim of its own, so every side holds the claims of the same commits,
/// merged under the same screens: the same data, told apart only by the
/// merges' own records. This is the branch pull's rival merges (two
/// replicas that pulled each other at the same moment), for any number
/// of sides and any number of merges apart: three replicas that each
/// merge the other two at once mint two merges each.
async fn rivals(
    sides: &[Side],
    subject: &Subject,
    store: &dyn TreeEnv,
) -> Result<bool, CommitError> {
    for (index, (ours, ours_context)) in sides.iter().enumerate() {
        for (other, (theirs, theirs_context)) in sides.iter().enumerate() {
            if other == index || ours_context.divergence(theirs_context) == 0 {
                continue;
            }
            let mine = TreeHistory::from_root(subject.clone(), ours.tree.hash(), store);
            let held = TreeHistory::from_root(subject.clone(), theirs.tree.hash(), store);
            for (version, _) in novelty(&ours.version(), &mine, &held).await? {
                let record = mine.revision_record(&version).await?;
                if record.is_none_or(|record| record.parents.len() <= 1) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/// Merge `theirs` into `ours`, two revisions of one durable layer, as a
/// branch pull merges an upstream head into its own: the side that has
/// seen the other stands; otherwise every claim and record `theirs`
/// holds is integrated onto `ours`'s tree, screened by what `ours` has
/// seen, from the empty tree, since a layer keeps no sync base
/// ([`integrate`]), and a merge revision is minted on `line` naming both
/// as parents ([`record_merge`]). A merge that leaves either tree as it
/// was takes that side instead, so mutual merges quiesce.
async fn merge_two<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    lineage: &Entity,
    (ours, ours_context): Side,
    (theirs, theirs_context): Side,
    contexts: &ContextCache,
    store: &dyn TreeEnv,
    env: &Env,
) -> Result<Side, CommitError> {
    if ours_context.observes(&theirs.version()) {
        return Ok((ours, ours_context));
    }
    if theirs_context.observes(&ours.version()) {
        return Ok((theirs, theirs_context));
    }
    let subject = durables.subject.clone();
    let rewrites = &durables.caches.rewrites;
    let at =
        |revision: &Revision| Index::at(subject.clone(), NodeHash::from(*revision.tree.hash()));
    let base = Index::empty_in(subject.clone());
    let upstream = aligned_in(rewrites, at(&theirs), store, env).await?;
    let local = aligned_in(rewrites, at(&ours), store, env).await?;
    let strangers = unacquainted(&ours_context, &theirs_context);
    let Integrated {
        mut merged,
        mut delta,
        context,
    } = integrate::<CommitError>(
        (&base, &upstream, local),
        ours_context.clone(),
        strangers,
        durables.archive(),
        store,
    )
    .await?;
    let tree = TreeReference::from(*merged.root().as_bytes());
    if tree == theirs.tree {
        return Ok((theirs, theirs_context));
    }
    if tree == ours.tree {
        return Ok((ours, ours_context));
    }
    let authority = Identify.perform(env).await?;
    let revision = ours.merge(&theirs, tree, lineage.clone(), authority.did());
    let mut context = context;
    context.record(revision.version());
    let revision = record_merge::<_, CommitError>(
        revision,
        (authority.profile(), vec![ours.version(), theirs.version()]),
        &context,
        &[held(&ours, &ours_context)],
        (&mut merged, &mut delta),
        store,
        env,
    )
    .await?;
    persist(&subject, &mut delta, env).await?;
    let context = Arc::new(context);
    contexts.insert(revision.version(), context.clone());
    Ok((revision, context))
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
/// can merge name one revision, under one name or both.
pub(crate) async fn merge<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    layer: &Entity,
    claims: &[Pointed],
    unread: &[Pointed],
    ours: Option<&Revision>,
    env: &Env,
) -> Result<Changes, CommitError> {
    let mut changes = Changes::new();
    if let Some(merged) = Box::pin(merge_claims(durables, layer, claims, unread, ours, env)).await?
        && merged.moved
    {
        point(
            &mut changes,
            layer,
            &merged.revision,
            &merged.retract,
            merged.apart.is_some(),
        );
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
    /// merge of every claim this replica could read through.
    pub(crate) revision: Revision,
    /// The claims the revision descends from: what a pointer to it, or
    /// to a revision built on it, retracts.
    pub(crate) retract: Vec<Pointed>,
    /// The readable claims it does not descend from: sides whose tree
    /// this replica holds too little of to merge, left as they are.
    pub(crate) beside: Vec<Pointed>,
    /// The line to mint the layer's next tree on, when a claim stands
    /// that the revision does not descend from ([`Durables::lineage`]):
    /// its pointer is then written beside the claims ([`point`]).
    pub(crate) apart: Option<Entity>,
    /// Whether the revision merges more than one named revision, so the
    /// pointer has to be written even by a caller that mints nothing.
    pub(crate) moved: bool,
}

/// The full causal context of `revision`, read through `store`.
async fn context_of(
    revision: &Revision,
    contexts: &ContextCache,
    subject: &Subject,
    store: &dyn TreeEnv,
) -> Result<Arc<Context>, CommitError> {
    let history = TreeHistory::from_root(subject.clone(), revision.tree.hash(), store);
    Ok(full_context(revision, contexts, subject, &store, &history).await?)
}

/// Merge the claims of `layer`'s pointer this replica can read, and
/// answer the revision a write into the layer builds on, with what a
/// pointer to it retracts and what it leaves beside ([`Merged`]). `None`
/// when no claim reads.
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
/// of it. One whose revision does not read ([`read_claim`]), whose
/// context does not, or whose tree the merge cannot read through (a root
/// held with the blocks under it missing) is no side of the merge: it is
/// not retracted, the pointer to the merged revision is written beside
/// it, and it waits for a replica that reads it, which may be this one
/// later. What tells a claim this replica cannot read from a read its own
/// storage failed is the same as for a claim's revision ([`judge`]).
pub(crate) async fn merge_claims<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    layer: &Entity,
    claims: &[Pointed],
    unread: &[Pointed],
    ours: Option<&Revision>,
    env: &Env,
) -> Result<Option<Merged>, CommitError> {
    let archive = durables.archive();
    let store = erased(env);
    let local = Local(store);
    let mut unread: Vec<Pointed> = unread.to_vec();
    let mut named: Vec<Revision> = Vec::new();
    // Each readable claim, with the revision among `named` it names.
    let mut readable: Vec<(&Pointed, usize)> = Vec::new();
    for claim in claims {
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
            Err(_) => {
                if !unread.contains(claim) {
                    unread.push(claim.clone());
                }
            }
        }
    }
    if named.is_empty() {
        return Ok(None);
    }
    let index = durables
        .layers
        .iter()
        .position(|held| held == layer)
        .ok_or_else(|| CommitError::UnboundLayer {
            attribute: "dialog.branch/revision".into(),
            layer: layer.to_string(),
        })?;
    let claimed = |sides: &dyn Fn(usize) -> bool| -> Vec<Pointed> {
        readable
            .iter()
            .filter(|(_, at)| sides(*at))
            .map(|(claim, _)| (*claim).clone())
            .collect()
    };
    if named.len() == 1 {
        return Ok(Some(Merged {
            revision: named.remove(0),
            retract: claimed(&|_| true),
            beside: Vec::new(),
            apart: (!unread.is_empty()).then(|| durables.lineage(index, &unread)),
            moved: false,
        }));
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
            return Ok(Some(Merged {
                revision: named[at].clone(),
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
                moved: false,
            }));
        }
        let merging = merge_sides(durables, &lineage, taking, ours, &contexts, env);
        match Box::pin(merging).await? {
            Ok(merged) => break (merged, lineage),
            Err(at) => skipped.push(at),
        }
    };
    let beside = claimed(&|at| skipped.contains(&at));
    let entity = merged.entity();
    Ok(Some(Merged {
        revision: merged,
        retract: claimed(&|at| !skipped.contains(&at)),
        apart: (!unread.is_empty() || !beside.is_empty()).then_some(lineage),
        moved: named.len() - skipped.len() > 1 || named.iter().all(|held| held.entity() != entity),
        beside,
    }))
}

/// Merge `sides`, revisions of one durable layer each with the index its
/// caller knows it by, into one revision, minting on `lineage`. `Err` of
/// a side's index when the merge cannot read through that side's tree:
/// nothing the merge minted is named by anything, and the caller merges
/// again without it.
async fn merge_sides<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    lineage: &Entity,
    sides: Vec<(usize, Side)>,
    ours: Option<&Revision>,
    contexts: &ContextCache,
    env: &Env,
) -> Result<Result<Revision, usize>, CommitError> {
    let store = erased(env);
    let local = Local(store);
    let subject = durables.subject.clone();
    let mut kept: Vec<(usize, Side)> = Vec::new();
    for (index, (at, (revision, _))) in sides.iter().enumerate() {
        let seen = sides.iter().enumerate().any(|(other, (_, (_, context)))| {
            other != index && context.observes(&revision.version())
        });
        if !seen {
            kept.push((*at, sides[index].1.clone()));
        }
    }
    kept.sort_by_key(|(_, (revision, _))| revision.entity().to_string());
    // The revision the primary pointed the layer at before the pull joins
    // as a side of its own when no claim holds it any more: what it holds
    // is merged rather than dropped.
    if let Some(ours) = ours
        && !kept
            .iter()
            .any(|(_, (_, context))| context.observes(&ours.version()))
    {
        let context = context_of(ours, contexts, &subject, store).await?;
        kept.push((usize::MAX, (ours.clone(), context)));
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
        .filter_map(|(at, (_, (_, context)))| context.get(&own).map(|mark| (mark.edition, at)))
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
                .unwrap_or(false),
        };
        if rival {
            return Ok(Ok(plain
                .into_iter()
                .map(|(revision, _)| revision)
                .max_by_key(Revision::version)
                .expect("more than one side")));
        }
    }
    let (_, mut acc) = kept.remove(first);
    for (at, next) in kept {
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
                    // The revision the layer stood at before the pull is
                    // this replica's own: a merge that cannot read through
                    // it fails rather than drop what it holds.
                    Err(unread) if at == usize::MAX => {
                        return Err(CommitError::Induction(format!(
                            "the revision the layer stood at does not read: {}",
                            unread.reason
                        )));
                    }
                    Err(_) => return Ok(Err(at)),
                }
            }
        };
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
