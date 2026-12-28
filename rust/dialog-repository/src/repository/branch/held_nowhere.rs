//! What a head names and no remote of the branch holds: a spilled value, or
//! the bytes of a blob.
//!
//! A peer can publish a head with a fact whose value is at no remote. A pull
//! that promises its content is here ([`Download::Operational`],
//! [`Download::Everything`], [`Download::Ranges`]) sets such a value aside
//! and adopts the head, so one fact does not keep a replica from everything
//! else the head brings. Only a value or a blob is set aside, after every
//! remote of the branch was asked for it and answered that it does not hold
//! it. A tree node is not: nobody knows what it hides.
//!
//! What was set aside is on a list the branch keeps for itself, beside its
//! sync bases. It is not synced: what this replica cannot get, another may
//! hold. While a value is on the list
//!
//! - a read passes over its fact, as over one whose value does not decode
//!   ([`pass_over`](dialog_corpus::pass_over)), and asks no remote. In a cell
//!   of one value an older one then answers. One that is not on the list
//!   stays an error, since nobody has asked every remote for it.
//! - each pull asks for it again, beside its own first request.
//!
//! [`Download::Operational`]: crate::Download::Operational
//! [`Download::Everything`]: crate::Download::Everything
//! [`Download::Ranges`]: crate::Download::Ranges

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::ops::RangeInclusive;

use dialog_capability::Provider;
use dialog_common::{Blake3Hash, ConditionalSync, Holds};
use dialog_corpus::history::{REVISION_ATTRIBUTE, Version};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{
    ATTRIBUTE_KEY_TAG, Asset, DialogCorpusError, ENTITY_KEY_TAG, Entity, Key, Relation,
    ShipmentRef, State, VALUE_KEY_TAG, named_cell, shipment_ref,
};
use dialog_effects::MethodExt as _;
use dialog_effects::archive::prelude::{ArchiveExt as _, CatalogExt as _, GetBlockExt as _};
use dialog_effects::archive::{Get, Load as ArchiveLoad};
use dialog_effects::blob::prelude::{ArchiveBlobExt as _, ReadBlobExt as _};
use dialog_effects::blob::{BlobError, Load as BlobLoad};
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::the;
use dialog_search_tree::{Traversable as _, Visit, nodes};
use dialog_storage::provider::load::read_all;
use futures_util::{StreamExt as _, pin_mut, stream};
use serde::{Deserialize, Serialize};

use super::replicate::nanoseconds;
use crate::repository::archive::routes::HydrationRoute;
use crate::repository::archive::{TreeEnv, erased, routes, write_blob};
use crate::repository::snapshot::{entries_of, fetch_blob};
use crate::stack::durable::{elected, pointed};
use crate::{
    Branch, DownloadError, Index, PublishError, PullEnv, ResolveError, Revision, Routes,
    SnapshotError, TreeReference, Upstream,
};

/// What of a head is held nowhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum MissingContent {
    /// A value too large to stand in its fact.
    Value,
    /// The bytes of a blob.
    Blob {
        /// Its size, as the head records it.
        size: u64,
    },
}

/// The cell of a fact, and the revisions that wrote it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedBy {
    /// The entity the fact is about.
    pub of: Entity,
    /// Its attribute.
    pub the: Relation,
    /// The revisions that asserted it.
    pub cause: Vec<Version>,
}

/// A value or a blob that a head names and no remote of the branch holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldNowhere {
    /// The address of what is missing.
    pub block: Blake3Hash,
    /// What it is.
    pub content: MissingContent,
    /// The fact that names it, where its entity and its attribute can be
    /// read, and where it is a fact: an entry of the blob index is none.
    pub fact: Option<NamedBy>,
    /// The durable layer whose tree names it, `None` for the head's own.
    pub layer: Option<Entity>,
}

/// An entry of the list as the branch keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SetAside {
    missing: HeldNowhere,
    /// The entries of the tree that name it: the list is of what the present
    /// head names, and says so by asking for these.
    keys: BTreeSet<Key>,
}

impl SetAside {
    fn names(&self, other: &Self) -> bool {
        self.missing.names(&other.missing)
    }
}

impl HeldNowhere {
    /// The entity that a report of this is about: that of the fact that names
    /// it, or the blob where no fact does.
    pub(crate) fn of(&self) -> Result<Entity, DialogCorpusError> {
        match (&self.fact, self.content) {
            (Some(fact), _) => Ok(fact.of.clone()),
            (None, MissingContent::Blob { size }) => {
                Asset::stored(*self.block.as_bytes(), size).entity()
            }
            (None, MissingContent::Value) => Asset::stored(*self.block.as_bytes(), 0).entity(),
        }
    }

    fn names(&self, other: &Self) -> bool {
        self.block == other.block
            && self.layer == other.layer
            && match (&self.fact, &other.fact) {
                (Some(one), Some(other)) => one.of == other.of && one.the == other.the,
                (None, None) => true,
                _ => false,
            }
    }
}

impl fmt::Display for HeldNowhere {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.content {
            MissingContent::Value => write!(f, "the value {}", self.block)?,
            MissingContent::Blob { size } => write!(f, "the blob {} of {size} bytes", self.block)?,
        }
        if let Some(fact) = &self.fact {
            write!(f, " of {}", fact.the)?;
        }
        if let Some(layer) = &self.layer {
            write!(f, " in the layer {layer}")?;
        }
        write!(f, " is held by no remote of this branch")
    }
}

/// The list as every handle of a branch reads it.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Listed {
    entries: Vec<SetAside>,
    blocks: HashSet<Blake3Hash>,
}

impl From<&[SetAside]> for Listed {
    fn from(entries: &[SetAside]) -> Self {
        Self {
            entries: entries.to_vec(),
            blocks: entries
                .iter()
                .map(|entry| entry.missing.block.clone())
                .collect(),
        }
    }
}

impl Listed {
    /// Whether nothing is held nowhere.
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether `block` was set aside.
    pub(crate) fn lacks(&self, block: &Blake3Hash) -> bool {
        self.blocks.contains(block)
    }

    /// Whether all that `earlier` lists is on this list still.
    pub(crate) fn covers(&self, earlier: &Self) -> bool {
        earlier.blocks.is_subset(&self.blocks)
    }
}

/// What a download could not find anywhere, by address.
pub(crate) type Missed = BTreeMap<[u8; 32], MissingContent>;

/// What a pull found held nowhere in the head it adopts, and in the trees
/// of the layers it brought beside.
#[derive(Debug, Default, Clone)]
pub(crate) struct Found {
    entries: Vec<SetAside>,
    /// The parts of the head that were looked through, `None` for the whole.
    scope: Option<Vec<RangeInclusive<Vec<u8>>>>,
    /// The layers whose trees were looked through.
    layers: Vec<Entity>,
    /// Whether the head adopted holds more than was looked through: an
    /// earlier upstream of the same pull landed since.
    in_part: bool,
}

impl Found {
    /// What a download of the parts of the head in `scope` found.
    pub(crate) fn new(entries: Vec<SetAside>, scope: Option<Vec<RangeInclusive<Vec<u8>>>>) -> Self {
        Self {
            entries,
            scope,
            layers: Vec::new(),
            in_part: false,
        }
    }

    /// Add what the download of a tree of `layer` found.
    pub(crate) fn beside(&mut self, layer: Entity, found: Self) {
        self.entries.extend(found.entries);
        self.layers.push(layer);
    }

    /// This, as found in a part of the head that is adopted.
    pub(crate) fn in_part(mut self) -> Self {
        self.in_part = true;
        self
    }

    /// The list once the head this was found in is adopted: what was found,
    /// and of `listed` what stands where nobody looked.
    fn over(&self, listed: &[SetAside]) -> Vec<SetAside> {
        let mut list = self.entries.clone();
        for entry in listed {
            let mut entry = entry.clone();
            match (&entry.missing.layer, &self.scope) {
                _ if self.in_part => {}
                (Some(layer), _) if self.layers.contains(layer) => continue,
                (Some(_), _) => {}
                (None, None) => continue,
                (None, Some(scope)) => entry.keys.retain(|key| {
                    let key: &[u8] = key.as_ref();
                    !scope.iter().any(|range| {
                        range.start().as_slice() <= key && key <= range.end().as_slice()
                    })
                }),
            }
            if entry.keys.is_empty() {
                continue;
            }
            match list.iter_mut().find(|known| known.names(&entry)) {
                Some(known) => known.keys.extend(entry.keys),
                None => list.push(entry),
            }
        }
        list
    }
}

/// The entries of `tree`, or of the parts of it in `scope`, that name what
/// is `missed`. The walk is local: what it reads, the download that missed
/// them has just brought.
///
/// The record of a revision is not set aside, as a tree node is not: what a
/// merge takes as seen is read off it.
pub(crate) async fn naming(
    tree: &Index,
    scope: Option<&[RangeInclusive<Vec<u8>>]>,
    layer: Option<&Entity>,
    missed: &Missed,
    store: &dyn TreeEnv,
) -> Result<Vec<SetAside>, DownloadError> {
    let mut found: Vec<SetAside> = Vec::new();
    if missed.is_empty() {
        return Ok(found);
    }
    let whole = [Vec::new()..=vec![u8::MAX; 64]];
    let visits = tree.traverse_available_within(&store, scope.unwrap_or(&whole));
    pin_mut!(visits);
    while let Some(visit) = visits.next().await {
        let Visit::Present(node) = visit.map_err(DownloadError::Tree)? else {
            continue;
        };
        for (key, value) in entries_of(&node).map_err(DownloadError::Tree)? {
            let block = match shipment_ref(&key, &value, false) {
                Ok(Some(ShipmentRef::SpilledValue(hash) | ShipmentRef::BlobAdded { hash, .. })) => {
                    hash
                }
                _ => continue,
            };
            let Some(content) = missed.get(&block) else {
                continue;
            };
            // The walk passes entries that a newer one higher in the tree
            // supersedes: they name nothing any more.
            let Some(State::Added(datum)) =
                tree.get(&key, &store).await.map_err(DownloadError::Tree)?
            else {
                continue;
            };
            let fact = named_cell(&key).map(|(of, the)| NamedBy {
                of,
                the,
                cause: datum.versions().copied().collect(),
            });
            let record = |fact: &NamedBy| fact.the.to_string() == REVISION_ATTRIBUTE;
            if fact.as_ref().is_some_and(record) {
                let digest = Blake3Hash::from(block);
                return Err(SnapshotError::MissingBlock { digest }.into());
            }
            let entry = SetAside {
                missing: HeldNowhere {
                    block: Blake3Hash::from(block),
                    content: *content,
                    fact,
                    layer: layer.cloned(),
                },
                keys: BTreeSet::from([key]),
            };
            match found.iter_mut().find(|known| known.names(&entry)) {
                Some(known) => {
                    let more = entry
                        .missing
                        .fact
                        .map(|fact| fact.cause)
                        .unwrap_or_default();
                    if let Some(fact) = &mut known.missing.fact {
                        for version in more {
                            if !fact.cause.contains(&version) {
                                fact.cause.push(version);
                            }
                        }
                    }
                    known.keys.extend(entry.keys);
                }
                None => found.push(entry),
            }
        }
    }
    // One fact stands in three orders, and each of its entries goes with the
    // others: one of them is enough.
    for entry in &mut found {
        if entry.keys.iter().any(|key| key.tag() == ENTITY_KEY_TAG) {
            entry
                .keys
                .retain(|key| ![ATTRIBUTE_KEY_TAG, VALUE_KEY_TAG].contains(&key.tag()));
        }
    }
    Ok(found)
}

/// How many blocks of the list a pull asks for again. Each is asked of every
/// remote beside the pull's first request, so a long list, which a peer can
/// write, is asked for over several pulls and makes none of them longer.
const ASKED_AGAIN: usize = 16;

impl Branch {
    /// What this branch's head names and none of its remotes holds: what its
    /// pulls set aside (see [`held_nowhere`](self)).
    pub fn held_nowhere(&self) -> ListHeldNowhere<'_> {
        ListHeldNowhere { branch: self }
    }

    /// Ask every remote of this branch, and that of `from`, for what the
    /// list names, all at once. Answers what came, which is here now.
    /// A remote that does not answer leaves the list as it is.
    pub(super) async fn ask_again<Env: PullEnv>(
        &self,
        from: Option<&Upstream>,
        env: &Env,
    ) -> HashSet<Blake3Hash> {
        let listed = self.writer().held_nowhere();
        let listed = listed.entries.iter();
        let mut blocks: Vec<(Blake3Hash, MissingContent)> = listed
            .map(|entry| (entry.missing.block.clone(), entry.missing.content))
            .collect();
        if blocks.is_empty() {
            return HashSet::new();
        }
        blocks.sort();
        blocks.dedup();
        if blocks.len() > ASKED_AGAIN {
            let first = nanoseconds() as usize % blocks.len();
            blocks.rotate_left(first);
            blocks.truncate(ASKED_AGAIN);
        }
        let _loan = from.map(|from| routes::lend(self.routes(), self.of(), &from.fallback()));
        let routes = Routes::of(env).to(self.of());
        let mut asks = Vec::new();
        for (block, content) in &blocks {
            for route in &routes {
                let HydrationRoute::Remote { address, subject } = route else {
                    continue;
                };
                asks.push(async move {
                    let blob = subject
                        .clone()
                        .reader()
                        .archive()
                        .blob()
                        .read(block.clone());
                    let blob = blob.fork(address);
                    let came = match content {
                        MissingContent::Blob { size } => {
                            let reader = blob.perform(env).await;
                            match reader {
                                Ok(reader) => {
                                    fetch_blob(reader, self.subject(), block, *size, env).await
                                }
                                Err(error) => Err(error),
                            }
                        }
                        MissingContent::Value => {
                            let blob = async { read_all(blob.perform(env).await?).await };
                            // Where values spilled to before they were blobs.
                            let index = subject.clone().reader().archive().catalog("index");
                            let index = index.get(block.clone()).fork(address);
                            let (blob, index) = futures_util::join!(blob, index.perform(env));
                            let index = index.ok().flatten();
                            let mut held = blob.ok().into_iter().chain(index);
                            match held.find(|bytes| block.matches(bytes)) {
                                Some(bytes) => {
                                    write_blob(env, &self.archive(), block, &bytes).await
                                }
                                None => Err(BlobError::NotFound(block.to_string())),
                            }
                        }
                    };
                    came.is_ok().then(|| block.clone())
                });
            }
        }
        let width = asks.len().max(1);
        let came = stream::iter(asks).buffer_unordered(width);
        came.filter_map(async |came| came).collect().await
    }

    /// Keep `found` on the list, before the head it was found in is adopted:
    /// a crash between the two then leaves a list that says too much, which
    /// the next one corrects, and not a head whose reads fail.
    pub(super) async fn list_held_nowhere<Env, E>(&self, found: &Found, env: &Env) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        self.relist(env, |listed| {
            let mut list = found.over(listed);
            for entry in listed {
                if !list.iter().any(|known| known.names(entry)) {
                    list.push(entry.clone());
                }
            }
            list
        })
        .await
    }

    /// Bring the list to what the head just adopted names, as `found` in it,
    /// without what `came` since.
    pub(super) async fn settle_held_nowhere<Env, E>(
        &self,
        found: Option<&Found>,
        came: &HashSet<Blake3Hash>,
        env: &Env,
    ) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        self.relist(env, |listed| {
            let mut list = match found {
                Some(found) => found.over(listed),
                None => listed.to_vec(),
            };
            list.retain(|entry| !came.contains(&entry.missing.block));
            list
        })
        .await
    }

    /// Write the list `next` makes of the one there is, if it is another.
    async fn relist<Env, E>(
        &self,
        env: &Env,
        next: impl Fn(&[SetAside]) -> Vec<SetAside>,
    ) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        loop {
            let listed = self.writer().held_nowhere();
            let list = next(&listed.entries);
            if list == listed.entries {
                return Ok(());
            }
            let marker = self.bases().checkpoint();
            let mut bases = self.based();
            bases.keep_held_nowhere(list);
            match marker.publish(bases, env).await {
                Ok(_) => {
                    self.load_held_nowhere();
                    // What was found over the facts that read holds no more
                    // where another does.
                    if !self.writer().held_nowhere().covers(&listed) {
                        self.rule_cache().forget();
                    }
                    return Ok(());
                }
                Err(PublishError::VersionMismatch { .. }) => {
                    self.bases().resolve().perform(env).await?;
                    self.load_held_nowhere();
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Take what the bases cell, as last read or written, holds of what is
    /// held nowhere.
    pub(crate) fn load_held_nowhere(&self) {
        self.bases()
            .inspect(|bases| self.writer().list_held_nowhere(bases.held_nowhere()));
    }
}

/// Command that lists what a branch's head names and no remote of it holds.
/// Created by [`Branch::held_nowhere`].
pub struct ListHeldNowhere<'a> {
    branch: &'a Branch,
}

impl ListHeldNowhere<'_> {
    /// The list, of what the head as it stands names. One that a pull left
    /// empty reads nothing.
    pub async fn perform<Env>(self, env: &Env) -> Result<Vec<HeldNowhere>, DownloadError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<BlobLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Holds
            + ConditionalSync,
    {
        let branch = self.branch;
        listed(branch, branch.revision().as_ref(), erased(env)).await
    }
}

/// What `branch`'s list names that `head`, a head of it, does.
pub(crate) async fn listed(
    branch: &Branch,
    head: Option<&Revision>,
    store: &dyn TreeEnv,
) -> Result<Vec<HeldNowhere>, DownloadError> {
    let list = branch.writer().held_nowhere();
    let Some(head) = head.filter(|_| !list.is_empty()) else {
        return Ok(Vec::new());
    };
    let at = |tree: &TreeReference| Index::at(branch.subject(), Blake3Hash::from(*tree.hash()));
    let mut named = Vec::with_capacity(list.entries.len());
    for entry in &list.entries {
        let tree = match &entry.missing.layer {
            None => Some(at(&head.tree)),
            Some(layer) => {
                let claims = pointed(&branch.archive(), &head.tree, layer, store)
                    .await
                    .map_err(|error| DownloadError::Snapshot(error.into()))?;
                elected(&claims).map(|claim| at(&claim.tree))
            }
        };
        let Some(tree) = tree else {
            continue;
        };
        for key in &entry.keys {
            let held = tree.get(key, &store).await.map_err(DownloadError::Tree)?;
            if matches!(held, Some(State::Added(_))) {
                named.push(entry.missing.clone());
                break;
            }
        }
    }
    Ok(named)
}

/// The `dialog.fact/held-nowhere` attribute: what a fact of the head names
/// and no remote of the branch holds, said in words. Never stored: a branch
/// answers it from its list, as it answers `dialog.rule/invalid` from the
/// rule bodies it holds.
pub(crate) fn held_nowhere_attr() -> Relation {
    the!("dialog.fact/held-nowhere").into()
}
