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

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Arc;

use base58::FromBase58 as _;
use dialog_capability::access::AuthorizationFailure;
use dialog_capability::{Did, Provider, Subject};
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

/// The revision `root`, a primary's tree, points `layer` at: the claim
/// of its pointer `last` elects, read out of the tree it names. `None`
/// when the tree points the layer nowhere.
pub(crate) async fn pointer_at(
    archive: &ArchiveScope,
    root: &TreeReference,
    layer: &Entity,
    store: &dyn TreeEnv,
) -> Result<Option<Revision>, CommitError> {
    let claims = pointed(archive, root, layer, store).await?;
    match elected(&claims) {
        Some(claim) => Ok(Some(revision_of(archive, claim, store).await?)),
        None => Ok(None),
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
    /// takes writes at that one, and each claim passed over is reported
    /// ([`Durables::set_aside`]).
    pub(crate) passed: Vec<SetAsideLayer>,
    /// Each layer's readable claims, by the layer's index, when they name
    /// more than one revision: a pull merged two primaries that each
    /// moved the layer, and a write into it merges them first
    /// ([`merge_claims`]). Empty for a layer with one claim or none.
    pub(crate) contested: Vec<Vec<Pointed>>,
}

impl Pinned {
    /// Whether the layer named `layer` is set aside: its pointer names
    /// a revision this replica cannot read.
    pub(crate) fn is_aside(&self, layer: &Entity) -> bool {
        self.aside.iter().any(|aside| aside.layer == *layer)
    }

    /// The layer at `index` stands at `revision`, named by a commit that
    /// retracted every claim of its pointer the layer read: no claim
    /// contests it.
    pub(crate) fn settle(&mut self, index: usize, revision: Option<Revision>) {
        self.revisions[index] = revision;
        if let Some(contested) = self.contested.get_mut(index) {
            contested.clear();
        }
    }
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
/// cannot read, passed over for `elected`, one it can.
fn passed_over(
    layer: &Entity,
    claim: &Pointed,
    elected: &Pointed,
    reason: String,
) -> SetAsideLayer {
    SetAsideLayer {
        layer: layer.clone(),
        declared: Value::Entity(crate::LayerType::Branch.entity()),
        reason: format!(
            "the primary also points {layer} at the revision {} in the tree {:?}, which this \
             replica cannot read ({reason}): the claim is passed over, and the layer reads and \
             takes writes at the revision {}",
            claim.revision, claim.tree, elected.revision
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

    /// Each layer as a dispatch reads and writes it, at `pinned`.
    pub(crate) fn lines(&self, pinned: &Pinned) -> Vec<DurableLayer> {
        self.layers
            .iter()
            .enumerate()
            .map(|(index, layer)| DurableLayer {
                layer: layer.clone(),
                lineage: self.lineages[index].clone(),
                revision: pinned.revisions.get(index).cloned().flatten(),
                aside: pinned.is_aside(layer),
                contested: pinned.contested.get(index).cloned().unwrap_or_default(),
                line: self.line(index),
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
    /// it does not hold, or one holding no record of the revision, which
    /// a peer may sync as plain data) is passed over for the greatest
    /// claim it can read ([`Pinned::passed`]); a layer none of whose
    /// claims reads is set aside ([`Pinned::aside`]): it reads as empty
    /// and the other layers answer. A read that could not be made now
    /// fails the resolve ([`unreadable_claim`]).
    async fn resolve_in(
        &self,
        primary: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<Pinned, CommitError> {
        let archive = self.archive();
        let mut revisions = Vec::with_capacity(self.layers.len());
        let mut aside = Vec::new();
        let mut passed = Vec::new();
        let mut contested = Vec::with_capacity(self.layers.len());
        for layer in &self.layers {
            let claims = match primary {
                Some(primary) => pointed(&archive, &primary.tree, layer, store).await?,
                None => Vec::new(),
            };
            // The claims, greatest standing first: what `last` elects is
            // the first of them, and a claim that does not read passes the
            // election to the next. Every claim is read: more than one is
            // only the state a pull leaves, which a merge settles.
            let mut ranked: Vec<&Pointed> = claims.iter().collect();
            ranked.sort_by_key(|claim| Reverse(claim.standing));
            let mut readable: Vec<(Pointed, Revision)> = Vec::new();
            let mut unread: Vec<(&Pointed, String)> = Vec::new();
            for claim in ranked {
                match revision_of(&archive, claim, store).await {
                    Ok(revision) => readable.push((claim.clone(), revision)),
                    Err(error) if unreadable_claim(&error) => {
                        unread.push((claim, error.to_string()));
                    }
                    Err(error) => return Err(error),
                }
            }
            let revision = match readable.first() {
                Some((elected, revision)) => {
                    for (claim, reason) in &unread {
                        passed.push(passed_over(layer, claim, elected, reason.clone()));
                    }
                    Some(revision.clone())
                }
                None => {
                    if let Some((claim, reason)) = unread.first() {
                        aside.push(unreadable(layer, &claim.tree, reason.clone()));
                    }
                    None
                }
            };
            let mut named: Vec<Entity> = Vec::new();
            for (_, revision) in &readable {
                if !named.contains(&revision.entity()) {
                    named.push(revision.entity());
                }
            }
            contested.push(if named.len() > 1 {
                readable.into_iter().map(|(claim, _)| claim).collect()
            } else {
                Vec::new()
            });
            revisions.push(revision);
        }
        Ok(Pinned {
            at: primary.map(|head| head.tree.clone()),
            revisions,
            aside,
            passed,
            contested,
        })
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
    lineage: Entity,
    pub(crate) revision: Option<Revision>,
    /// Whether the layer is set aside: its pointer names a revision this
    /// replica cannot read, so it reads as empty and a write into it is
    /// refused with [`CommitError::UnboundLayer`].
    pub(crate) aside: bool,
    /// The readable claims of the layer's pointer, when they name more
    /// than one revision ([`Pinned::contested`]): a write into the layer
    /// merges them and builds on the merge.
    pub(crate) contested: Vec<Pointed>,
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

    /// Where `primary`, the tree of a commit of the primary, points the
    /// layer (see [`pointer_at`]).
    pub(crate) async fn pointed_by<Env: TreeEnv>(
        &self,
        primary: &TreeReference,
        env: &Env,
    ) -> Result<Option<Revision>, CommitError> {
        let archive = ArchiveScope::new(self.line.subject());
        pointer_at(&archive, primary, &self.layer, erased(env)).await
    }

    /// The layer at `base`, as a commit on it builds on.
    pub(crate) fn view_at<'a>(&'a self, base: Option<&'a Revision>) -> View<'a> {
        View::at(Live::Snapshot(&self.line), base)
    }

    /// Mint `changes`, settled, on the layer at `base`: the layer's next
    /// tree, persisted, with the revision that records it in it. Nothing
    /// is published: the layer has no head, and the revision is named by
    /// the primary's commit that carries its pointer. `None` when the
    /// changes leave the tree as it was.
    pub(crate) async fn mint<Env: MintEnv>(
        &self,
        base: Option<&Revision>,
        changes: Changes,
        env: &Env,
    ) -> Result<Option<Revision>, CommitError> {
        let lineage = self.lineage.clone();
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
    env: &Env,
) -> Result<Side, CommitError> {
    if ours_context.observes(&theirs.version()) {
        return Ok((ours, ours_context));
    }
    if theirs_context.observes(&ours.version()) {
        return Ok((theirs, theirs_context));
    }
    let store = erased(env);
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

/// Settle where `layer` stands after a pull: `claims` are the pointer
/// claims the pulled primary holds of it, and `ours` the revision the
/// primary pointed it at before the pull. When the claims name more than
/// one revision, the pull merged two primaries that each moved the
/// layer, and `last` would pick one of them; instead the revisions are
/// merged as a branch pull merges two heads. Every revision another
/// named one has seen is dropped. When the rest are rival merges of one
/// history ([`rivals`]), the greatest version stands, which every
/// replica chooses alike. Otherwise they are merged one into the next
/// ([`merge_two`]), starting from the one that holds this replica's own
/// latest revision of the layer's line (`ours` joins them when no claim
/// holds it any more), so no merge minted on that line claims a revision
/// of it its tree does not hold: each claim keeps the version that wrote
/// it, so a contested single-valued cell elects what the
/// cardinality-one election picks of the claims, by edition and then
/// the tie-break, whichever replica merges, in whatever order.
///
/// Answers the pointer facts that leave the primary naming the one
/// revision: the retraction of every claim and the pointer to it. Empty
/// when the claims name one revision, under one name or both.
pub(crate) async fn merge<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    layer: &Entity,
    claims: &[Pointed],
    ours: Option<&Revision>,
    env: &Env,
) -> Result<Changes, CommitError> {
    Ok(
        match Box::pin(merge_claims(durables, layer, claims, ours, env)).await? {
            Some((mut changes, merged)) => {
                Pointer {
                    layer,
                    revision: &merged,
                }
                .assert(&mut changes);
                changes
            }
            None => Changes::new(),
        },
    )
}

/// [`merge`], answering the merged revision beside the retraction of
/// every readable claim, so a caller names the revision it builds on the
/// merge instead: a write into a layer whose pointer the primary holds
/// more than one claim of. `None` when the claims name one revision.
/// A claim that does not read is left as it is; a read that could not
/// be made now fails the merge ([`unreadable_claim`]).
pub(crate) async fn merge_claims<Env: MintEnv + TreeEnv>(
    durables: &Durables,
    layer: &Entity,
    claims: &[Pointed],
    ours: Option<&Revision>,
    env: &Env,
) -> Result<Option<(Changes, Revision)>, CommitError> {
    let archive = durables.archive();
    let store = erased(env);
    let mut named: Vec<Revision> = Vec::new();
    // A claim naming a revision this replica cannot read, a peer's
    // pointer at a tree it does not hold, is left as it is: no side of
    // the merge, and not retracted. The layer reads the merged revision,
    // which the merge's pointer, standing greater, elects over it.
    let mut readable: Vec<&Pointed> = Vec::new();
    for claim in claims {
        // Claims an older release wrote name a revision by its older
        // name; one revision under both names is still one revision.
        let claimed = Version::current_of(&claim.revision);
        if named
            .iter()
            .any(|held| claimed.as_ref() == Some(&held.entity()))
        {
            readable.push(claim);
            continue;
        }
        match revision_of(&archive, claim, store).await {
            Ok(revision) => {
                named.push(revision);
                readable.push(claim);
            }
            Err(error) if unreadable_claim(&error) => {}
            Err(error) => return Err(error),
        }
    }
    if named.len() <= 1 {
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
    let lineage = &durables.lineages[index];
    // A memo of this merge's own: a revision minted here and not pointed
    // at is never read again, so nothing keyed by its version may reach
    // the layer's or the primary's memos.
    let contexts = ContextCache::with_capacity(durables.caches.limits.entry_capacity());
    let subject = Subject::from(archive.subject().clone());
    let mut sides: Vec<Side> = Vec::new();
    for revision in named {
        let history = TreeHistory::from_root(subject.clone(), revision.tree.hash(), store);
        let context = full_context(&revision, &contexts, &subject, &store, &history).await?;
        sides.push((revision, context));
    }
    let mut kept: Vec<Side> = Vec::new();
    for (index, (revision, _)) in sides.iter().enumerate() {
        let seen = sides
            .iter()
            .enumerate()
            .any(|(other, (_, context))| other != index && context.observes(&revision.version()));
        if !seen {
            kept.push(sides[index].clone());
        }
    }
    kept.sort_by_key(|(revision, _)| revision.entity().to_string());
    // The revision the primary pointed the layer at before the pull joins
    // as a side of its own when no claim holds it any more: what it holds
    // is merged rather than dropped.
    if let Some(ours) = ours
        && !kept
            .iter()
            .any(|(_, context)| context.observes(&ours.version()))
    {
        let history = TreeHistory::from_root(subject.clone(), ours.tree.hash(), store);
        let context = full_context(ours, &contexts, &subject, &store, &history).await?;
        kept.push((ours.clone(), context));
    }
    // The side the merges build on: the one holding this replica's own
    // latest revision of the layer, the side whose context holds the
    // highest watermark of this replica's origin on the layer's line. A
    // merge is minted on that line, and its context then claims every
    // revision of the line up to its edition, since one origin's
    // revisions form a chain. Built on a side that does not hold the
    // line's latest revision, it would claim a history its tree does not
    // hold, and the next merge would screen that revision's claims out as
    // seen and removed. The pointer the primary elected before the pull
    // does not say which side that is: a plain pull, or a sync that failed
    // after its pull, leaves the primary holding another replica's claim
    // elected over this replica's own.
    let own = origin_of(lineage, &Identify.perform(env).await?.did());
    let first = kept
        .iter()
        .enumerate()
        .filter_map(|(at, (_, context))| context.get(&own).map(|mark| (mark.edition, at)))
        .max_by_key(|(edition, at)| (*edition, Reverse(*at)))
        .map_or(0, |(_, at)| at);
    let merged = if kept.len() > 1 && rivals(&kept, &subject, store).await? {
        kept.into_iter()
            .map(|(revision, _)| revision)
            .max_by_key(Revision::version)
            .expect("more than one side")
    } else {
        let mut acc = kept.remove(first);
        for next in kept {
            acc = Box::pin(merge_two(durables, lineage, acc, next, &contexts, env)).await?;
        }
        acc.0
    };
    let mut changes = Changes::new();
    let mut retracted: Vec<(&Entity, &TreeReference)> = Vec::new();
    for claim in readable {
        if retracted.contains(&(&claim.revision, &claim.tree)) {
            continue;
        }
        retracted.push((&claim.revision, &claim.tree));
        changes.dissociate(
            branch_revision_attr(),
            layer.clone(),
            Value::Entity(claim.revision.clone()),
        );
        changes.dissociate(branch_tree_attr(), layer.clone(), tree_value(&claim.tree));
    }
    Ok(Some((changes, merged)))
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
