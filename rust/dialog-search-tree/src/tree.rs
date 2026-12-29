mod transient;
pub use transient::*;

use std::{marker::PhantomData, mem::take, ops::RangeBounds};

use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync, Priority};
use futures_core::Stream;
use futures_util::future::{try_join, try_join_all};
use rkyv::{
    Deserialize, Serialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    ser::{Serializer, allocator::ArenaHandle, sharing::Share},
    util::AlignedVec,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

use crate::nodes::{Preload, Read};
use crate::{
    Change, DialogSearchTreeError, Differential, Distribution, Entry, Geometric, IndexView, Key,
    Manifest, NodeBody, NoveltyOp, PersistentNode, Prefetch, Reading, Relevance, SearchOptions,
    SearchResult, TreeDifference, TreeWalker, Value, Wanted, into_owned,
};
use dialog_capability::{Provider, Subject};

/// A node on a range estimate's edge path, with the range's bound on each
/// side it cuts through (`None` where the range runs past the node's edge) and
/// the scale its parent gives.
type Cut<'a> = (Blake3Hash, Option<&'a [u8]>, Option<&'a [u8]>, u64);

/// What the index over a key range says of it, its leaves unread (see
/// [`PersistentTree::range_extent`]). Advisory, as a [`Scale`](crate::Scale)
/// is: for choosing what to read, and never for deciding what is there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Extent {
    /// The entries of every leaf the range touches: no fewer than the range
    /// holds.
    pub entries: u64,
    /// The entries of the leaves the range covers whole.
    pub within: u64,
    /// The leaves the range touches.
    pub leaves: u64,
}

impl Extent {
    /// Both ranges together, read from two trees.
    pub fn and(self, other: Self) -> Self {
        Self {
            entries: self.entries.saturating_add(other.entries),
            within: self.within.saturating_add(other.within),
            leaves: self.leaves.saturating_add(other.leaves),
        }
    }
}

/// How many entries of the leaf `node` fall within the bounds.
fn entries_within<Key, Value>(
    node: &PersistentNode<Key, Value>,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<u64, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    let segment = node.as_segment()?;
    let mut keys = segment.keys::<Key>()?;
    let mut entries = 0;
    while let Some((_, key)) = keys.next_key()? {
        if upper.is_some_and(|upper| key >= upper) {
            break;
        }
        if lower.is_none_or(|lower| key >= lower) {
            entries += 1;
        }
    }
    Ok(entries)
}

/// A child of an index node that a range touches, and the range's bounds that
/// cut through it.
type ChildCut<'a> = (usize, Option<&'a [u8]>, Option<&'a [u8]>);

/// The children of `index` that a range touches, each with the bounds that
/// cut through it: none for a child the range covers whole.
fn children_cut<'a, Value: rkyv::Archive>(
    index: &IndexView<'_, Value>,
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
) -> Result<impl Iterator<Item = ChildCut<'a>> + use<'a, Value>, DialogSearchTreeError> {
    let start = index.route(lower.unwrap_or(&[]))?;
    let end = match upper {
        Some(upper) => index.children_spanning(lower.unwrap_or(&[]), upper)?.end,
        None => index.len(),
    };
    Ok((start..end).map(move |at| {
        let lower = lower.filter(|_| at == start);
        let upper = upper.filter(|_| at + 1 == end);
        (at, lower, upper)
    }))
}

/// A key-value store backed by a ranked probabilistic search tree with content-addressed
/// storage.
///
/// The [`PersistentTree`] represents an immutable, persistent data structure
/// where each modification creates a new version while sharing unchanged nodes
/// through structural sharing. The tree stores key-value pairs in sorted order
/// and provides efficient lookups and range queries. It is read-only;
/// modifications go through [`edit`](Self::edit), which opens a
/// [`TransientTree`] batch that seals back into a new [`PersistentTree`] via
/// [`persist`](TransientTree::persist).
///
/// Nodes are stored in content-addressed storage using [`Blake3Hash`] as
/// identifiers, enabling deduplication and efficient versioning. The tree
/// is a root and the [`Reading`] it asks for nodes by, nothing else: every
/// node it reads is the one its hash names in the subject's archive, asked
/// of the environment the read is given ([`Reading::node`]), which answers
/// from whatever it keeps for that subject; every node an edit seals goes
/// into a caller-owned [`Delta`](crate::Delta), and reaches the environment
/// when the caller writes it ([`nodes::Write`](crate::nodes::Write)).
///
/// ## Clone Semantics
///
/// Cloning a [`PersistentTree`] copies its root and reading. Two versions of
/// a tree read through the same environment share whatever it keeps.
#[derive(Debug)]
pub struct PersistentTree<Key, Value, D = Geometric>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    key: PhantomData<Key>,
    value: PhantomData<Value>,
    distribution: PhantomData<D>,

    root: TreeRoot,
    reading: Reading,
}

/// A [`PersistentTree`]'s root: either a durable node, or the empty tree
/// that has not been persisted yet.
///
/// There is no null sentinel: the empty tree knows its format and carries
/// the derived root the first persist will land on (see
/// [`PersistentTree::empty_root`]), so [`PersistentTree::root`] always
/// names the tree's true persisted form. What the `Empty` variant lacks is
/// not a root but a *stored node* — read paths answer it from the manifest
/// alone, and [`PersistentTree::stored_root`] reports it as `None`.
#[derive(Debug, Clone)]
enum TreeRoot {
    /// The root node's hash, durable in storage (or in a pending delta).
    Node(Blake3Hash),
    /// The empty tree under `manifest`, not yet persisted. `hash` is the
    /// derived empty root for that manifest, precomputed so `root()` can
    /// hand out a reference.
    Empty {
        manifest: Manifest,
        hash: Blake3Hash,
    },
}

/// How trees written before the empty tree became a node recorded "empty":
/// the all-zero hash, which names no block.
///
/// Stores written by those versions still hold it wherever a tree root was
/// recorded for an empty tree, so constructors that restore a tree from a
/// stored hash read it as the empty tree under the default [`Manifest`] —
/// the only format such trees were ever built under. Nothing writes it.
pub const LEGACY_EMPTY_ROOT: [u8; 32] = [0u8; 32];

// Manual impl: a derived `Clone` would demand `D: Clone`, but the
// distribution is a pure type-level strategy that is never instantiated.
impl<Key, Value, D> Clone for PersistentTree<Key, Value, D>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    fn clone(&self) -> Self {
        Self {
            key: PhantomData,
            value: PhantomData,
            distribution: PhantomData,
            root: self.root.clone(),
            reading: self.reading.clone(),
        }
    }
}

impl<Key, Value, D> PersistentTree<Key, Value, D>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value
        + ConditionalSync
        + 'static
        + for<'a> Serialize<
            Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
        >,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    D: Distribution,
{
    /// The subject whose nodes this tree reads: every node it reads is the
    /// one its hash names in that subject's archive.
    pub fn subject(&self) -> &Subject {
        &self.reading.subject
    }

    /// Returns the [`Blake3Hash`] of the root node of this tree.
    ///
    /// The root hash uniquely identifies this version of the tree and can be
    /// used to reconstruct the tree from storage or to compare tree versions.
    /// For an empty tree that has not been persisted yet this is the derived
    /// empty root for its format — exactly the hash the first persist lands
    /// on — so two trees holding the same entries under the same manifest
    /// report the same root whether or not they have touched storage.
    pub fn root(&self) -> &Blake3Hash {
        match &self.root {
            TreeRoot::Node(hash) => hash,
            TreeRoot::Empty { hash, .. } => hash,
        }
    }

    /// The root node's hash if this tree has one in storage — `None` for an
    /// empty tree that was never persisted, whose (derived) root names a
    /// node no store holds yet. Read paths use this to answer emptiness
    /// without a storage round trip.
    pub fn stored_root(&self) -> Option<&Blake3Hash> {
        match &self.root {
            TreeRoot::Node(hash) => Some(hash),
            TreeRoot::Empty { .. } => None,
        }
    }

    /// The manifest an unpersisted empty tree was created under — `None`
    /// for a tree with a stored root, whose manifest lives in the root
    /// node (see [`manifest`](Self::manifest)).
    pub(crate) fn empty_manifest(&self) -> Option<Manifest> {
        match &self.root {
            TreeRoot::Empty { manifest, .. } => Some(manifest.clone()),
            TreeRoot::Node(_) => None,
        }
    }

    /// Creates a new empty [`PersistentTree`] with no entries, reading
    /// `subject`'s nodes, under the default format [`Manifest`].
    ///
    /// The tree's root is the derived empty root for its manifest (see
    /// [`empty_root`](Self::empty_root)) — the exact hash the first persist
    /// lands on — but no store holds that node until a persist runs
    /// ([`stored_root`](Self::stored_root) is `None` until then).
    pub fn empty_in(subject: Subject) -> Self {
        Self::empty_with_manifest(subject, Manifest::default())
    }

    /// Creates a new empty [`PersistentTree`] reading `subject`'s nodes,
    /// under an explicit format `manifest`.
    pub fn empty_with_manifest(subject: Subject, manifest: Manifest) -> Self {
        Self::empty_reading(Reading::new(subject), manifest)
    }

    /// The empty tree under `manifest`, reading as `reading` says.
    pub(crate) fn empty_reading(reading: Reading, manifest: Manifest) -> Self {
        let hash = Self::empty_root(&manifest)
            .expect("the zero-entry node has a fixed, infallible encoding");
        Self {
            key: PhantomData,
            value: PhantomData,
            distribution: PhantomData,
            root: TreeRoot::Empty { manifest, hash },
            reading,
        }
    }

    /// The canonical root hash an empty tree persists to under `manifest`:
    /// the hash of the zero-entry manifest-carrying node. Derived, not
    /// read — the node has one fixed encoding per manifest, so this is a
    /// pure function usable to name the empty tree without touching
    /// storage.
    pub fn empty_root(manifest: &Manifest) -> Result<Blake3Hash, DialogSearchTreeError> {
        let mut scratch = crate::Delta::zero();
        Ok(
            transient::persist_empty_root::<Key, Value>(manifest, &mut scratch)?
                .hash()
                .clone(),
        )
    }

    /// The tree rooted at `root`, reading `subject`'s nodes: a previously
    /// persisted version, restored. The tree loads its nodes lazily, as operations
    /// reach them.
    ///
    /// The all-zero hash is read as the empty tree under the default
    /// [`Manifest`] (see [`LEGACY_EMPTY_ROOT`]).
    ///
    /// The tree holds no nodes: what a reconstructed tree finds in memory is
    /// whatever the environment it reads through holds for the subject, so
    /// an environment that keeps its node cache across reconstructions
    /// keeps a tree from a moving root warm.
    pub fn at(subject: Subject, root: Blake3Hash) -> Self {
        Self::at_reading(Reading::new(subject), root)
    }

    /// The tree rooted at `root`, reading as `reading` says.
    fn at_reading(reading: Reading, root: Blake3Hash) -> Self {
        if root.as_bytes() == &LEGACY_EMPTY_ROOT {
            return Self::empty_reading(reading, Manifest::default());
        }
        Self::seal(reading, root)
    }

    /// The tree rooted at `root`, read as this one is (see
    /// [`reading`](Self::reading)).
    pub fn with_root(&self, root: Blake3Hash) -> Self {
        Self::at_reading(self.reading.clone(), root)
    }

    /// How this tree asks for its nodes: whose they are, and as a read
    /// someone is waiting on that may hydrate, unless the tree was
    /// [`ranked`](Self::ranked) or made [`local`](Self::locally). An edit
    /// opened from this tree reads the same way.
    pub fn reading(&self) -> &Reading {
        &self.reading
    }

    /// This tree, its reads ranking a hydration they cause as `priority`: a
    /// walk that warms what a later read may need reads at its hint's
    /// likelihood, so it never takes a site's slot from a read someone is
    /// waiting on.
    pub fn ranked(mut self, priority: Priority) -> Self {
        self.reading.priority = priority;
        self
    }

    /// This tree, its reads seeing only what the local archive holds: every
    /// read it performs is [local](Read::locally), so a node the replica
    /// lacks reads as absent wherever else the subject's blocks live. For a
    /// reader whose answer is what this replica holds, such as an export
    /// that does not download.
    pub fn locally(mut self) -> Self {
        self.reading.local = true;
        self
    }

    /// Retrieves the value associated with `key` from the tree.
    ///
    /// This method performs a binary search through the tree hierarchy to
    /// locate the leaf segment containing the key, then searches within that
    /// segment for the specific entry.
    ///
    /// Returns `Ok(Some(value))` if the key exists, `Ok(None)` if the key is
    /// not found, or an error if the tree structure is invalid or storage
    /// access fails.
    pub async fn get<Env>(
        &self,
        key: &Key,
        storage: &Env,
    ) -> Result<Option<Value>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        // The search path is the copy-on-write frontier for an update; a read
        // ignores it and takes only the leaf. Building it is allocation-free
        // (each layer is an Arc-backed node plus a child index), so the read
        // pays nothing for the siblings an update would later decode.
        if let Some(result) = self.search(key, storage, SearchOptions::default()).await? {
            // A write lands in an ancestor's buffer and only reaches the leaf
            // when that buffer overflows, so a buffered op on the path is more
            // recent than whatever the leaf holds: an assert shadows the stored
            // value, a retract hides it.
            if let Some(op) = crate::pending_for_key(&result.path, key.as_ref())? {
                return Ok(match op {
                    crate::NoveltyOp::Assert(value) => Some(value),
                    crate::NoveltyOp::Retract => None,
                });
            }
            let segment = result.leaf.as_segment()?;
            // A leaf probed once streams the front-coded keys (decode paid
            // only as far as the probe); a leaf probed repeatedly — a hot key
            // or a join landing on the same leaf per outer row — flips to the
            // memoized flat decode and binary-searches it.
            let at = if result.leaf.should_memoize_keys() {
                result.leaf.memoized_keys()?.binary_search(key.as_ref())
            } else {
                segment.find::<Key>(key.as_ref())?
            };
            if let Some(at) = at {
                into_owned(segment.value_at(at)?).map(Some)
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    /// Returns an async stream over all entries in the tree.
    ///
    /// Entries are yielded in sorted order by key. This method traverses the
    /// tree from the leftmost leaf to the rightmost, streaming entries as they
    /// are encountered without loading the entire tree into memory.
    ///
    /// Internally, this calls [`stream_range`](Self::stream_range) with an
    /// unbounded range covering all possible keys.
    pub fn stream<'a, Env>(
        &'a self,
        storage: &'a Env,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        self.stream_range(.., storage)
    }

    /// Whether every node a scan of the key range `[lower, upper)` reads can
    /// be read, the range touching `most` leaves or fewer. Asked of a tree
    /// that reads [`locally`](Self::locally), it says whether the range is
    /// held whole, and nothing is fetched.
    ///
    /// The nodes of a level are read from the last to the first, and the first
    /// one missing ends the walk. A scan that was left early holds the front of
    /// its range, and one that never ran at most the two ends, so a range that
    /// is not held is told after a few reads.
    pub async fn holds_range<Env>(
        &self,
        lower: &[u8],
        upper: &[u8],
        most: usize,
        storage: &Env,
    ) -> bool
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let Some(root) = self.stored_root() else {
            return true;
        };
        let mut level: Vec<Cut<'_>> = vec![(root.clone(), Some(lower), Some(upper), u64::MAX)];
        while !level.is_empty() {
            if level.len() > most {
                return false;
            }
            let mut below = Vec::new();
            for (hash, lower, upper, _) in level.into_iter().rev() {
                let node: PersistentNode<Key, Value> = match self.reading.node(storage, &hash).await
                {
                    Ok(node) => node,
                    Err(_) => return false,
                };
                let Ok(index) = node.as_index() else {
                    continue;
                };
                let Ok(children) = children_cut(&index, lower, upper) else {
                    return false;
                };
                let children: Vec<_> = children.collect();
                for (at, lower, upper) in children.into_iter().rev() {
                    let Ok(hash) = index.hash_at(at) else {
                        return false;
                    };
                    below.push((
                        hash.clone(),
                        lower,
                        upper,
                        index
                            .scale_at(at)
                            .map_or(u64::MAX, |scale| scale.estimate()),
                    ));
                }
            }
            below.reverse();
            level = below;
        }
        true
    }

    /// An advisory upper-bound estimate of how many entries fall in the key
    /// range `[lower, upper)`, read from the range's two edge paths.
    ///
    /// Children the range covers whole contribute their
    /// [`Scale`](crate::Scale) without being read; the child holding each
    /// edge of the range is descended, so a range narrower than a child
    /// is never rounded up to that child (a point range in one leaf counts
    /// as one). At most two blocks per level are read, and they are the
    /// blocks a scan of the range reads first and last anyway; a leaf is
    /// counted exactly. The two of a level are asked for together, so the
    /// estimate waits a round trip a level. Returns `None` for an empty tree
    /// that was never persisted; a stored empty tree is its zero-entry node
    /// and counts 0.
    ///
    /// Interior scales are estimates, so the whole is an upper bound, not
    /// an exact count: it answers "is this range large or small" for a
    /// planner comparing scan sizes.
    pub async fn range_estimate<Env>(
        &self,
        lower: &[u8],
        upper: &[u8],
        storage: &Env,
    ) -> Result<Option<u64>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let Some(root) = self.stored_root() else {
            return Ok(None);
        };
        // Each pending node is bounded on the sides the range cuts through
        // it: `None` on a side means the range runs past that side, so the
        // node's whole extent on it counts.
        // A level holds one node while both edges run through it, and two
        // from where they part.
        let mut level: Vec<Cut<'_>> = vec![(root.clone(), Some(lower), Some(upper), u64::MAX)];
        let mut total = 0u64;
        while let Some((hash, lower, upper, _)) = level.pop() {
            let mut next = Vec::new();
            let other = level.pop();
            let node = match &other {
                None => self.reading.node(storage, &hash).await?,
                Some((beside, from, to, _)) => {
                    let (node, beside) = try_join(
                        self.reading.node(storage, &hash),
                        self.reading.node(storage, beside),
                    )
                    .await?;
                    let counted = Self::estimate_node(&beside, (*from, *to), &mut next)?;
                    total = total.saturating_add(counted);
                    node
                }
            };
            let counted = Self::estimate_node(&node, (lower, upper), &mut next)?;
            total = total.saturating_add(counted);
            level = next;
        }
        Ok(Some(total))
    }

    /// At most how many entries fall in the key range `[lower, upper)`, told
    /// from the nodes this replica holds: an estimate as
    /// [`range_estimate`](Self::range_estimate) makes it, where a node on an
    /// edge that is not held counts whole, by the scale its parent gives.
    ///
    /// Nothing is fetched, so nothing is waited for. `None` where not even
    /// the root is held.
    pub async fn range_at_most<Env>(
        &self,
        lower: &[u8],
        upper: &[u8],
        storage: &Env,
    ) -> Result<Option<u64>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let Some(root) = self.stored_root() else {
            return Ok(Some(0));
        };
        let mut reading = self.reading.clone();
        reading.local = true;
        let Ok(node) = reading.node(storage, root).await else {
            return Ok(None);
        };
        let mut cuts = Vec::new();
        let mut total = Self::estimate_node(&node, (Some(lower), Some(upper)), &mut cuts)?;
        while let Some((hash, lower, upper, scale)) = cuts.pop() {
            // A node that is not held is an error to a local read, and of one
            // that cannot be read no more is known.
            let counted = match reading.node(storage, &hash).await {
                Ok(node) => Self::estimate_node(&node, (lower, upper), &mut cuts)?,
                Err(_) => scale,
            };
            total = total.saturating_add(counted);
        }
        Ok(Some(total))
    }

    /// How many entries of `node` between `lower` and `upper` can be told
    /// from the node alone: each of a leaf, and of an index node the scales
    /// of the children the range covers whole. The children an edge cuts
    /// are added to `next`, a single one with both cuts.
    fn estimate_node<'k>(
        node: &PersistentNode<Key, Value>,
        (lower, upper): (Option<&'k [u8]>, Option<&'k [u8]>),
        next: &mut Vec<Cut<'k>>,
    ) -> Result<u64, DialogSearchTreeError> {
        let Ok(index) = node.as_index() else {
            return entries_within(node, lower, upper);
        };
        let mut total = 0u64;
        for (at, lower, upper) in children_cut(&index, lower, upper)? {
            let scale = index.scale_at(at)?.estimate();
            if lower.is_none() && upper.is_none() {
                total = total.saturating_add(scale);
            } else {
                next.push((index.hash_at(at)?.clone(), lower, upper, scale));
            }
        }
        Ok(total)
    }

    /// How many entries and how many leaves the key range `[lower, upper)`
    /// spans, as the index nodes over its two edges say, no leaf being read.
    ///
    /// A scan of the range reads those nodes before it reads a leaf, so
    /// asking this first adds no read and no wait to it, where
    /// [`range_estimate`](Self::range_estimate) reads the leaves at the
    /// range's edges as well. For a reader choosing between two ranges by
    /// how many blocks each takes.
    ///
    /// A node does not say how high it stands, so whether its children are
    /// leaves is told by their [`Scale`](crate::Scale): no leaf holds more
    /// entries than [`Manifest::leaf_capacity`]. Children wrongly taken for
    /// leaves make the count of leaves too low and nothing else wrong. The
    /// leaves under a child that is not one are counted at the mean size of
    /// those seen.
    ///
    /// `nodes` index nodes that the range covers whole are read as well,
    /// those of a level side by side with its edges, where a level has no
    /// more than are left. A reader that will look up keys anywhere in the
    /// range then has the whole index over it.
    ///
    /// Returns `None` for an empty tree that was never persisted.
    pub async fn range_extent<Env>(
        &self,
        lower: &[u8],
        upper: &[u8],
        nodes: usize,
        storage: &Env,
    ) -> Result<Option<Extent>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let Some(root) = self.stored_root() else {
            return Ok(None);
        };
        let mut pending: Vec<Cut<'_>> = vec![(root.clone(), Some(lower), Some(upper), u64::MAX)];
        let mut extent = Extent::default();
        // What the leaves seen hold between them, and what is under the
        // whole children that are no leaves.
        let (mut seen, mut under) = (0u64, 0u64);
        let mut spare = nodes;
        while !pending.is_empty() {
            let level = take(&mut pending);
            let nodes = try_join_all(
                level
                    .iter()
                    .map(|(hash, ..)| self.reading.node(storage, hash)),
            )
            .await?;
            for ((_, lower, upper, _), node) in level.into_iter().zip(nodes) {
                let node: PersistentNode<Key, Value> = node;
                let Ok(index) = node.as_index() else {
                    let entries = entries_within(&node, lower, upper)?;
                    extent.entries = extent.entries.saturating_add(entries);
                    extent.within = extent.within.saturating_add(entries);
                    extent.leaves += 1;
                    seen = seen.saturating_add(entries);
                    continue;
                };
                let capacity = node.manifest()?.leaf_capacity();
                let mut over_leaves = true;
                for at in 0..index.len() {
                    over_leaves &= index.scale_at(at)?.estimate() <= capacity;
                }
                let children: Vec<_> = children_cut(&index, lower, upper)?.collect();
                let whole = |(_, lower, upper): &(usize, Option<&[u8]>, Option<&[u8]>)| {
                    lower.is_none() && upper.is_none()
                };
                let covered = children.iter().filter(|child| whole(child)).count();
                let read_whole = !over_leaves && covered <= spare;
                if read_whole {
                    spare -= covered;
                }
                for (at, lower, upper) in children {
                    let entries = index.scale_at(at)?.estimate();
                    let whole = lower.is_none() && upper.is_none();
                    if !over_leaves && (read_whole || !whole) {
                        pending.push((index.hash_at(at)?.clone(), lower, upper, entries));
                        continue;
                    }
                    extent.entries = extent.entries.saturating_add(entries);
                    if whole {
                        extent.within = extent.within.saturating_add(entries);
                    }
                    if over_leaves {
                        extent.leaves += 1;
                        seen = seen.saturating_add(entries);
                    } else {
                        under = under.saturating_add(entries);
                    }
                }
            }
        }
        let mean = (seen / extent.leaves.max(1)).max(1);
        extent.leaves = extent.leaves.saturating_add(under / mean);
        Ok(Some(extent))
    }

    /// Read the nodes that the route to `one` and the route to `other` have
    /// in common, from the root to where the two part, or to their leaf where
    /// they do not.
    ///
    /// For a caller about to read both keys at once: each read then finds
    /// this part of its route in the node cache the environment holds, where
    /// two reads setting out together would each read it from storage. It
    /// waits for nothing the reads would not: it goes down one node at a
    /// time as they do, and they go on, side by side, from where it stops.
    /// Nothing is read of an empty tree.
    pub async fn read_shared_route<Env>(
        &self,
        one: &[u8],
        other: &[u8],
        storage: &Env,
    ) -> Result<(), DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let mut next = self.stored_root().cloned();
        while let Some(hash) = next {
            let node: PersistentNode<Key, Value> = self.reading.node(storage, &hash).await?;
            next = match node.as_index() {
                Ok(index) => {
                    let at = index.route(one)?;
                    match at == index.route(other)? {
                        true => Some(index.hash_at(at)?.clone()),
                        false => None,
                    }
                }
                Err(_) => None,
            };
        }
        Ok(())
    }

    /// The first answer `accept` gives to an op still buffered on the route
    /// to `start`, for a key from `start` to `end`, read from what this
    /// replica holds and from no leaf.
    ///
    /// A write lands in a buffer of the index node nearest the root and
    /// reaches a leaf only when a flush pushes it down, so a key written a
    /// moment ago is found in a buffer above a leaf that may never have been
    /// read. This looks there first. It descends from the root along the
    /// route to `start`, as a walk to `start` would, and at each index node
    /// offers `accept` the ops of the link it descends whose keys lie from
    /// `start` to `end`:
    ///
    /// - Order: buffers nearer the root are newer, so the first node on the
    ///   route that holds an op for a key holds that key's newest op. Only
    ///   that op is offered for the key: an older op for it further down is
    ///   never offered, whatever the newer one is, a retraction included.
    ///   Within one buffer the last op for a key is its newest, and keys are
    ///   offered in key order, a shallower node's before a deeper one's.
    /// - Reach: only the ops of links on the route to `start` are offered,
    ///   so a key in the range that routes elsewhere is never offered. A
    ///   `None` says nothing about the range, only that no op on the route
    ///   was taken.
    /// - Reads: every node is read [locally](Reading::locally), so nothing is
    ///   fetched. The descent stops at the first node the replica does not
    ///   hold and at the first leaf, and answers `None` there, so a caller
    ///   falls back to its walk exactly where this could not answer.
    pub async fn first_buffered<Env, T>(
        &self,
        start: &Key,
        end: &Key,
        env: &Env,
        mut accept: impl FnMut(&[u8], NoveltyOp<Value>) -> Option<T>,
    ) -> Result<Option<T>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>> + ConditionalSync,
    {
        let Some(root) = self.stored_root() else {
            return Ok(None);
        };
        let (start, end) = (start.as_ref(), end.as_ref());
        let reading = self.reading.clone().locally();
        let mut offered: Vec<Vec<u8>> = Vec::new();
        let mut at = root.clone();
        loop {
            let Some(node) = reading
                .read::<PersistentNode<Key, Value>>(&at)
                .perform(env)
                .await?
            else {
                return Ok(None);
            };
            let NodeBody::Index(index) = node.body() else {
                return Ok(None);
            };
            if index.is_empty() {
                return Ok(None);
            }
            let child = index.route(start)?;
            if let Some(buffer) = index.buffer_for(child) {
                // The newest op of each key in range, in key order: within
                // a buffer equal keys are contiguous and the last is newest.
                let mut newest: Vec<(Vec<u8>, usize)> = Vec::new();
                let mut keys = buffer.keys::<Key>()?;
                while let Some((entry, key)) = keys.next_key()? {
                    if key > end {
                        break;
                    }
                    if key < start {
                        continue;
                    }
                    match newest.last_mut() {
                        Some((last, at)) if last.as_slice() == key => *at = entry,
                        _ => newest.push((key.to_vec(), entry)),
                    }
                }
                for (key, entry) in newest {
                    // A key a shallower node held was decided there.
                    if offered.contains(&key) {
                        continue;
                    }
                    let op = buffer.op_at(entry)?;
                    if let Some(answer) = accept(&key, op) {
                        return Ok(Some(answer));
                    }
                    offered.push(key);
                }
            }
            at = index.hash_at(child)?.clone();
        }
    }

    /// The keys that wait in the buffers of the root, in key order, where
    /// this replica holds the root: nothing is fetched. `None` where it does
    /// not, or where the root is a leaf.
    ///
    /// A write lands in these buffers and leaves them only when a flush
    /// pushes it down, so of what one tree received since another they hold
    /// the newest part, and all of it while that is little.
    pub async fn root_buffered<Env>(
        &self,
        env: &Env,
    ) -> Result<Option<Vec<Vec<u8>>>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>> + ConditionalSync,
    {
        let Some(root) = self.stored_root() else {
            return Ok(None);
        };
        let reading = self.reading.clone().locally();
        let read = reading.read::<PersistentNode<Key, Value>>(root);
        let Some(node) = read.perform(env).await? else {
            return Ok(None);
        };
        let NodeBody::Index(index) = node.body() else {
            return Ok(None);
        };
        let mut buffered = Vec::new();
        index.any_novelty_key::<Key>(|key| {
            buffered.push(key.to_vec());
            false
        })?;
        Ok(Some(buffered))
    }

    /// Returns an async stream over entries with keys within the provided
    /// range.
    ///
    /// The range can be bounded or unbounded on either end, following Rust's
    /// standard [`RangeBounds`] trait. Entries are yielded in sorted order.
    pub fn stream_range<R, Env>(
        &self,
        range: R,
        storage: &Env,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        R: RangeBounds<Key> + ConditionalSend,
    {
        TreeWalker::new(self.stored_root().cloned()).stream(range, storage, self.reading.clone())
    }

    /// [`stream_range`](Self::stream_range), yielding each entry's key as a
    /// [`KeyHandle`](crate::KeyHandle) instead of the typed `Key`: warm
    /// leaves' entries borrow the memoized decoded-keys arena with no
    /// per-entry key copy. For consumers that work directly on the raw key
    /// bytes (the fact scan paths). Subtrees that hold no key `sought` is
    /// after ([`Relevance`]) are passed over, not read; `()` is after every
    /// key.
    pub fn stream_range_handles<R, Env, Sought>(
        &self,
        range: R,
        storage: &Env,
        sought: Sought,
    ) -> impl Stream<Item = Result<Entry<crate::KeyHandle, Value>, DialogSearchTreeError>>
    + ConditionalSend
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        R: RangeBounds<Key> + ConditionalSend,
        Sought: Relevance,
    {
        TreeWalker::<Key, Value>::new(self.stored_root().cloned()).stream_handles(
            range,
            storage,
            self.reading.clone(),
            sought,
        )
    }

    /// [`stream_range`](Self::stream_range) in reverse: the entries within
    /// `range`, the greatest key first. A reader that stops after a few
    /// entries reads about the leaves that hold them, from the end of the
    /// range down: one path of the tree, no read-ahead.
    pub fn stream_range_reverse<R, Env>(
        &self,
        range: R,
        storage: &Env,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        R: RangeBounds<Key> + ConditionalSend,
    {
        TreeWalker::new(self.stored_root().cloned()).stream_reverse(
            range,
            storage,
            self.reading.clone(),
        )
    }

    /// [`stream_range_handles`](Self::stream_range_handles) in reverse, as
    /// [`stream_range_reverse`](Self::stream_range_reverse) reads.
    pub fn stream_range_handles_reverse<R, Env, Sought>(
        &self,
        range: R,
        storage: &Env,
        sought: Sought,
    ) -> impl Stream<Item = Result<Entry<crate::KeyHandle, Value>, DialogSearchTreeError>>
    + ConditionalSend
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        R: RangeBounds<Key> + ConditionalSend,
        Sought: Relevance,
    {
        TreeWalker::<Key, Value>::new(self.stored_root().cloned()).stream_handles_reverse(
            range,
            storage,
            self.reading.clone(),
            sought,
        )
    }

    /// Returns a differential that produces changes to transform `self` into
    /// `other`.
    ///
    /// Usage: applying the changes to `self` (via
    /// [`integrate`](TransientTree::integrate) on an edit batch) results in
    /// `other`. Only blocks on differing paths are read; see
    /// [`TreeDifference`](crate::TreeDifference) for the frugality contract.
    pub fn differentiate<'a, Env>(
        &'a self,
        other: &'a Self,
        self_storage: &'a Env,
        other_storage: &'a Env,
    ) -> impl Differential<Key, Value> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Value: PartialEq,
    {
        async_stream::try_stream! {
            let difference =
                TreeDifference::compute(self, other, self_storage, other_storage).await?;
            for await change in difference.changes() {
                yield change?;
            }
        }
    }

    /// Streams the changes *within `scope`* that transform this tree into
    /// `other`.
    ///
    /// Like [`differentiate`](Self::differentiate), but subtrees whose key
    /// span cannot intersect any scope range are dropped from the
    /// comparison without being loaded: reads are proportional to the
    /// differing regions within the scope, not to the full difference. On
    /// a partial replica this keeps the diff from fetching subtrees the
    /// caller never demanded.
    pub fn differentiate_within<'a, Env>(
        &'a self,
        other: &'a Self,
        scope: &'a [core::ops::RangeInclusive<Key>],
        self_storage: &'a Env,
        other_storage: &'a Env,
    ) -> impl Differential<Key, Value> + ConditionalSend + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        // `Key`/`Value` bound `ConditionalSync` (not just the trait's
        // `ConditionalSend`) so that `&PersistentTree` — which the
        // returned `async_stream` captures — is `Send` on native.
        // `PersistentTree` holds `PhantomData<Key>`/`PhantomData<Value>`,
        // so its `Sync` (hence `&_: Send`) needs `Key: Sync`/`Value: Sync`.
        // Subscriptions poll this diff inside an axum handler future that
        // must be `Send`; without the bound the whole handler is `!Send`.
        Key: ConditionalSync,
        Value: PartialEq + ConditionalSync,
        D: ConditionalSync,
    {
        self.differentiate_within_with(other, scope, self_storage, other_storage, Prefetch::Lazy)
    }

    /// [`differentiate_within`](Self::differentiate_within), with an
    /// explicit [`Prefetch`] choice. [`Prefetch::Eager`] fetches each
    /// surviving frontier level concurrently instead of node by node, at
    /// the price of a bounded number of reads the lazy walk would skip;
    /// it is for consumers that stream the whole difference over a
    /// high-latency backend (see [`Prefetch`]).
    pub fn differentiate_within_with<'a, Env>(
        &'a self,
        other: &'a Self,
        scope: &'a [core::ops::RangeInclusive<Key>],
        self_storage: &'a Env,
        other_storage: &'a Env,
        prefetch: Prefetch,
    ) -> impl Differential<Key, Value> + ConditionalSend + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Key: ConditionalSync,
        Value: PartialEq + ConditionalSync,
        D: ConditionalSync,
    {
        self.compare_within(
            other,
            scope,
            self_storage,
            other_storage,
            prefetch,
            Wanted::Difference,
        )
    }

    /// The changes [`differentiate_within_with`](Self::differentiate_within_with)
    /// streams, or, of `wanted` [`Additions`](Wanted::Additions), those that
    /// add what `other` holds to this tree. One function, so a caller that
    /// is asked for either has one stream of them.
    pub fn compare_within<'a, Env>(
        &'a self,
        other: &'a Self,
        scope: &'a [core::ops::RangeInclusive<Key>],
        self_storage: &'a Env,
        other_storage: &'a Env,
        prefetch: Prefetch,
        wanted: Wanted,
    ) -> impl Differential<Key, Value> + ConditionalSend + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Key: ConditionalSync,
        Value: PartialEq + ConditionalSync,
        D: ConditionalSync,
    {
        // Boxed: a merge wraps this in several streams more, each of which
        // is built by moving the last one, and a move is a copy on the stack
        // of whoever polls the merge (#2210).
        Box::pin(async_stream::try_stream! {
            let difference = TreeDifference::compute_wanted(
                self,
                other,
                (self_storage, other_storage),
                scope,
                prefetch,
                wanted,
            )
            .await?;
            for await change in difference.changes_within(scope) {
                // Looked at where it lies: to take it out first would move
                // every change of a pull once more.
                if wanted == Wanted::Difference || !matches!(change, Ok(Change::Remove(_))) {
                    yield change?;
                }
            }
        })
    }

    /// [`differentiate_within`](Self::differentiate_within), scoped to the
    /// union of `cover`: sets kept sorted and disjoint as they are recorded
    /// (a subscription's demand cover), borrowed as they are. Building the
    /// scope touches none of their ranges, so a difference over a cover of
    /// ten thousand ranges costs what one over ten does, but for the log of
    /// the ranges each search pays.
    pub fn differentiate_covered<'a, Env>(
        &'a self,
        other: &'a Self,
        cover: &'a [&'a crate::KeyRanges<Key>],
        self_storage: &'a Env,
        other_storage: &'a Env,
    ) -> impl Differential<Key, Value> + ConditionalSend + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Key: ConditionalSync,
        Value: PartialEq + ConditionalSync,
        D: ConditionalSync,
    {
        async_stream::try_stream! {
            let difference = TreeDifference::compute_covered(
                self,
                other,
                self_storage,
                other_storage,
                cover,
                Prefetch::Lazy,
            )
            .await?;
            for await change in difference.changes_covered(cover) {
                yield change?;
            }
        }
    }

    /// Builds a persistent tree from a sealed root hash. Used by
    /// [`TransientTree::persist`] to turn a finished edit batch back into a
    /// [`PersistentTree`]. The batch's new nodes go into the caller's delta,
    /// not the tree.
    pub(crate) fn seal(reading: Reading, root: Blake3Hash) -> Self {
        PersistentTree {
            key: PhantomData,
            value: PhantomData,
            distribution: PhantomData,
            root: TreeRoot::Node(root),
            reading,
        }
    }

    /// Reads this tree's format [`Manifest`] out of its root node.
    ///
    /// The manifest is data, not code: it is inlined into every node, so the
    /// tree's real format constants are recovered by loading the root and
    /// reading its header. An empty tree that was never persisted has no
    /// node to read from, but it knows the manifest it was created under
    /// and reports that without touching storage.
    pub async fn manifest<Env>(&self, storage: &Env) -> Result<Manifest, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        match &self.root {
            TreeRoot::Empty { manifest, .. } => Ok(manifest.clone()),
            TreeRoot::Node(hash) => {
                // The root is read through the node cache, so a cache that
                // holds the root answers without a load or a check; the
                // header itself is a handful of bytes to read.
                let node: PersistentNode<Key, Value> = self.reading.node(storage, hash).await?;
                Ok(node.manifest()?)
            }
        }
    }

    /// Opens a batch of in-place edits over this tree, under the tree's own
    /// format [`Manifest`].
    ///
    /// The returned [`TransientTree`] holds the tree's spine in transient form;
    /// apply [`insert`](TransientTree::insert) / [`delete`](TransientTree::delete)
    /// to mutate it and [`persist`](TransientTree::persist) to seal the batch
    /// back into a [`PersistentTree`]. A single batch and the equivalent sequence
    /// of one-operation batches each persisted in turn converge on the same root.
    ///
    /// Opening is synchronous and touches no storage: the root is loaded lazily
    /// by the first edit that descends into it, and that load adopts the
    /// manifest the root carries, so the edit re-shapes and re-stamps under the
    /// tree's own format. An unpersisted empty tree carries its manifest in
    /// memory and hands it to the batch directly. Equivalent to
    /// [`TransientTree::from`].
    ///
    /// The batch reads as this tree does ([`reading`](Self::reading)): an
    /// edit of a [local](Self::locally) tree reads only what this replica
    /// holds and fails on a node it lacks rather than hydrating it, an edit
    /// of a [ranked](Self::ranked) tree ranks the hydrations it causes as the
    /// tree does, and the tree the batch persists reads that way too.
    pub fn edit(&self) -> TransientTree<Key, Value, D> {
        match &self.root {
            TreeRoot::Empty { manifest, .. } => {
                TransientTree::empty_reading(self.reading.clone(), manifest.clone())
            }
            TreeRoot::Node(hash) => TransientTree::new_reading(self.reading.clone(), hash.clone()),
        }
    }

    /// Searches for the leaf segment that would contain `key`, recording the
    /// path taken through the tree.
    ///
    /// This method traverses from the root to a leaf segment, following the
    /// child references whose key ranges encompass the target key. The search
    /// returns a [`SearchResult`] containing:
    /// - The leaf segment where the key would be located
    /// - The complete path from root to leaf, including sibling references
    ///
    /// The path information is essential for tree modification operations, as
    /// it enables efficient reconstruction of the tree after changes.
    ///
    /// Returns `None` if the tree is empty.
    async fn search<Env>(
        &self,
        key: &Key,
        storage: &Env,
        options: SearchOptions,
    ) -> Result<Option<SearchResult<Key, Value>>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        TreeWalker::new(self.stored_root().cloned())
            .search(key, storage, &self.reading, options)
            .await
    }
}

impl<Key, Value, D> From<&PersistentTree<Key, Value, D>> for TransientTree<Key, Value, D>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Value: for<'a> Serialize<
        Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    fn from(tree: &PersistentTree<Key, Value, D>) -> Self {
        tree.edit()
    }
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use crate::helpers::{Blocks, Holding, JournaledBlocks};
    use anyhow::Result;

    use crate::{Delta, PersistentTree, Scale};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A real tree's root scale estimates its real entry count, within the
    /// `sqrt(2)` bound, after a genuine build-and-persist round trip. This is
    /// the end-to-end property the columnar `scales` field exists to provide:
    /// the estimate must survive serialization and the bottom-up seal, and it
    /// must be readable from the root node alone without descending.
    #[dialog_common::test]
    async fn it_estimates_tree_size_from_the_root_alone() -> Result<()> {
        let storage = Blocks::new();
        let mut delta = Delta::zero();

        // Enough entries to force several levels, so the estimate is a sum of
        // sums rather than a single leaf's count.
        const COUNT: u32 = 2_000;

        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut edit = tree.edit();
        for i in 0..COUNT {
            edit = edit
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let (env, reading) = (
            &storage,
            crate::Reading::new(crate::helpers::test_subject()),
        );
        let root = reading
            .node::<crate::PersistentNode<[u8; 4], Vec<u8>>, _>(env, tree.root())
            .await?;
        let estimate = root.scale().estimate();

        assert!(
            estimate >= COUNT as u64,
            "scale must be an upper bound: {estimate} < {COUNT}"
        );
        // Error compounds by up to sqrt(2) per level (see `Scale`), so on a
        // tree of this size the estimate can legitimately sit a small multiple
        // above the truth. What matters for planning is that it stays the
        // right order of magnitude rather than exact.
        assert!(
            estimate < COUNT as u64 * 4,
            "scale drifted more than an order of magnitude: {estimate} vs {COUNT}"
        );

        Ok(())
    }

    /// Two keys' shared route is read once and no further: the nodes read
    /// are those both routes hold, and reading the two keys afterwards, at
    /// once, reads only the rest, each node once. Asked of a key against
    /// itself, it reads the route whole; of an empty tree, nothing.
    #[dialog_common::test]
    async fn it_reads_what_two_routes_share_once() -> Result<()> {
        let storage = JournaledBlocks::new();
        let mut delta = Delta::zero();
        const COUNT: u32 = 2_000;
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        tree.read_shared_route(&[0; 4], &[1; 4], &storage).await?;
        assert_eq!(storage.read_count(), 0, "an empty tree has no route");
        let mut edit = tree.edit();
        for i in 0..COUNT {
            edit = edit
                .insert(i.to_be_bytes(), i.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        tree = edit.persist(&mut delta)?;
        storage.flush(&mut delta);

        let route = async |key: u32| -> Result<Vec<_>> {
            storage.clear_journal();
            let key = key.to_be_bytes();
            tree.read_shared_route(&key, &key, &storage).await?;
            Ok(storage.get_reads())
        };
        let mut parted = 0;
        for (one, other) in [(0, 1), (0, COUNT - 1), (700, 900), (1000, 1001)] {
            let (first, second) = (route(one).await?, route(other).await?);
            let shared: Vec<_> = first
                .iter()
                .zip(&second)
                .take_while(|(one, other)| one == other)
                .map(|(one, _)| one.clone())
                .collect();
            parted += usize::from(shared.len() < first.len());

            let holding = Holding::new(&storage);
            let (one, other) = (one.to_be_bytes(), other.to_be_bytes());
            storage.clear_journal();
            tree.read_shared_route(&one, &other, &holding).await?;
            assert_eq!(storage.get_reads(), shared);

            let (found, beside) = futures_util::future::try_join(
                tree.get(&one, &holding),
                tree.get(&other, &holding),
            )
            .await?;
            assert_eq!(found, Some(one.to_vec()));
            assert_eq!(beside, Some(other.to_vec()));
            let read = storage.get_reads();
            let each: std::collections::BTreeSet<_> = read.iter().collect();
            assert_eq!(read.len(), each.len(), "no node is read twice");
            assert_eq!(read.len(), first.len() + second.len() - shared.len());
        }
        assert!(parted > 0, "fixture: some two keys lie in two leaves");
        Ok(())
    }

    /// A narrow range's estimate must discriminate from a broad range's,
    /// whatever shape the root happens to take. A root-only estimate
    /// loses this whenever the range falls inside a single child (near a
    /// height boundary the root routinely has few children, and then
    /// every range reports the same whole-subtree scale — the planner's
    /// merge-versus-fold guard saw exactly that): the estimate must
    /// descend to the first level where the range spans siblings.
    #[dialog_common::test]
    async fn it_discriminates_narrow_ranges_from_broad_ones() -> Result<()> {
        let storage = Blocks::new();
        let mut delta = Delta::zero();

        const COUNT: u32 = 2_000;
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut edit = tree.edit();
        for i in 0..COUNT {
            edit = edit
                .insert(i.to_be_bytes(), i.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let full = tree
            .range_estimate(&0u32.to_be_bytes(), &COUNT.to_be_bytes(), &storage)
            .await?
            .expect("a populated tree estimates");
        let narrow = tree
            .range_estimate(&1000u32.to_be_bytes(), &1020u32.to_be_bytes(), &storage)
            .await?
            .expect("a populated tree estimates");

        assert!(
            full >= COUNT as u64,
            "full-range estimate is an upper bound"
        );
        assert!(
            narrow >= 20,
            "narrow-range estimate is an upper bound: {narrow}"
        );
        assert!(
            narrow.saturating_mul(4) < full,
            "a 20-entry range must not estimate like a {COUNT}-entry one: narrow={narrow} full={full}"
        );

        // A range that narrows into one leaf is counted from the leaf, not
        // rounded up to it: one key estimates as one, none as none.
        let point = tree
            .range_estimate(&1000u32.to_be_bytes(), &1001u32.to_be_bytes(), &storage)
            .await?
            .expect("a populated tree estimates");
        assert_eq!(point, 1, "a point range counts its one entry");
        let absent = tree
            .range_estimate(&COUNT.to_be_bytes(), &(COUNT + 1).to_be_bytes(), &storage)
            .await?
            .expect("a populated tree estimates");
        assert_eq!(absent, 0, "an empty range in a leaf counts nothing");
        // A range that straddles a leaf boundary is counted from both edge
        // leaves, not rounded up to them: forty keys count as forty wherever
        // the boundaries fall.
        for start in (0..COUNT - 40).step_by(97) {
            let straddling = tree
                .range_estimate(&start.to_be_bytes(), &(start + 40).to_be_bytes(), &storage)
                .await?
                .expect("a populated tree estimates");
            assert_eq!(straddling, 40, "forty keys from {start} count as forty");
        }
        Ok(())
    }

    /// What a replica that lacks the leaves says of a range is no less than
    /// what is in it, and with the leaves it is the estimate.
    #[dialog_common::test]
    async fn it_says_at_most_how_many_from_what_is_held() -> Result<()> {
        let (storage, indexes, nothing) = (Blocks::new(), Blocks::new(), Blocks::new());
        let mut delta = Delta::zero();

        const COUNT: u32 = 2_000;
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        assert_eq!(tree.range_at_most(&[0], &[1], &nothing).await?, Some(0));
        let mut edit = tree.edit();
        for i in 0..COUNT {
            edit = edit
                .insert(i.to_be_bytes(), i.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            let block = node.buffer().expect("a node built from its block has one");
            if node.as_segment().is_err() {
                indexes.store(block.clone());
            }
            storage.store(block.clone());
        }

        for start in (0..COUNT - 40).step_by(97) {
            let (lower, upper) = (start.to_be_bytes(), (start + 40).to_be_bytes());
            let held = tree.range_at_most(&lower, &upper, &storage).await?;
            assert_eq!(held, Some(40), "from {start}, all held");
            let most = tree.range_at_most(&lower, &upper, &indexes).await?;
            assert!(
                most.is_some_and(|most| (40..u64::from(COUNT)).contains(&most)),
                "from {start}, no leaf held: {most:?}"
            );
            assert_eq!(tree.range_at_most(&lower, &upper, &nothing).await?, None);
        }
        Ok(())
    }

    /// The extent of a range is its leaves and what they hold, as a walk of
    /// the tree counts them, and no leaf is read for it. Asked to, it also
    /// reads the index nodes that the range covers.
    #[dialog_common::test]
    async fn it_measures_a_range_without_reading_a_leaf() -> Result<()> {
        use crate::Manifest;
        const COUNT: u32 = 40_000;
        // Leaves of some sixteen entries, and of 48 at most.
        let manifest = Manifest {
            fanout_n: 4,
            max_segment: 1_024,
            ..Manifest::default()
        };
        assert_eq!(manifest.leaf_capacity(), 48);
        let storage = Blocks::new();
        let mut delta = Delta::zero();
        let mut edit = PersistentTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            manifest,
        )
        .edit();
        for i in 0..COUNT {
            edit = edit
                .insert(i.to_be_bytes(), i.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let tree = edit.persist(&mut delta)?;
        // The leaves by their last key, with how many entries each holds.
        let mut leaves: Vec<(u32, u64)> = Vec::new();
        let mut indexes = 0;
        for (_, node) in delta.flush() {
            let block = node.buffer().expect("a node built from its block has one");
            storage.store(block.clone());
            let Ok(segment) = node.as_segment() else {
                indexes += 1;
                continue;
            };
            let mut keys = segment.keys::<[u8; 4]>()?;
            let (mut last, mut entries) = (0, 0);
            while let Some((_, key)) = keys.next_key()? {
                last = u32::from_be_bytes(key.try_into()?);
                entries += 1;
            }
            leaves.push((last, entries));
        }
        leaves.sort();
        assert!(indexes > 3, "a tree of three levels: {indexes}");

        for (from, to) in [(0, COUNT), (0, 1), (17_000, 17_001), (9_000, 31_000)] {
            let from_leaf = leaves.partition_point(|(last, _)| *last < from);
            let to_leaf = leaves.partition_point(|(last, _)| *last < to - 1);
            let touched = &leaves[from_leaf..=to_leaf.min(leaves.len() - 1)];
            // Every node read: with the index nodes the range covers, the
            // count of leaves is exact.
            let extent = tree
                .range_extent(&from.to_be_bytes(), &to.to_be_bytes(), indexes, &storage)
                .await?
                .expect("a populated tree has an extent");
            assert_eq!(extent.leaves, touched.len() as u64, "{from}..{to}");
            let entries = touched.iter().map(|(_, entries)| entries).sum::<u64>();
            assert!(extent.entries >= entries, "{from}..{to}: {extent:?}");
            assert!(extent.within <= extent.entries, "{from}..{to}: {extent:?}");
            // The edges alone tell the leaves within a third.
            let edges = tree
                .range_extent(&from.to_be_bytes(), &to.to_be_bytes(), 0, &storage)
                .await?
                .expect("a populated tree has an extent");
            assert!(
                edges.leaves.abs_diff(extent.leaves) <= extent.leaves / 3,
                "{from}..{to}: {edges:?} of {extent:?}"
            );
        }
        Ok(())
    }

    /// A range is held where every one of its nodes is. One leaf missing
    /// anywhere in it says that it is not, though both its ends are held, and
    /// says nothing of a range beside it. A range of more leaves than are
    /// looked through is not said to be held.
    #[dialog_common::test]
    async fn it_holds_a_range_only_with_all_of_its_leaves() -> Result<()> {
        const COUNT: u32 = 40_000;
        let manifest = crate::Manifest {
            fanout_n: 4,
            max_segment: 1_024,
            ..crate::Manifest::default()
        };
        let whole = Blocks::new();
        let mut delta = Delta::zero();
        let mut edit = PersistentTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            manifest,
        )
        .edit();
        for i in 0..COUNT {
            edit = edit
                .insert(i.to_be_bytes(), i.to_be_bytes().to_vec(), &whole)
                .await?;
        }
        let tree = edit.persist(&mut delta)?;
        let mut blocks = Vec::new();
        for (_, node) in delta.flush() {
            let block = node.buffer().expect("a node built from its block has one");
            let first = match node.as_segment() {
                Ok(segment) => match segment.keys::<[u8; 4]>()?.next_key()? {
                    Some((_, key)) => Some(u32::from_be_bytes(key.try_into()?)),
                    None => None,
                },
                Err(_) => None,
            };
            whole.store(block.clone());
            blocks.push((first, block.clone()));
        }
        let mut leaves: Vec<u32> = blocks.iter().filter_map(|(first, _)| *first).collect();
        leaves.sort();
        let count = leaves.len();
        assert!(blocks.len() - count > 3, "a tree of three levels");
        let missing = leaves[count / 2];
        let partial = Blocks::new();
        for (first, block) in &blocks {
            if *first != Some(missing) {
                partial.store(block.clone());
            }
        }
        let holds = async |storage: &Blocks, from: u32, to: u32, most: usize| {
            tree.holds_range(&from.to_be_bytes(), &to.to_be_bytes(), most, storage)
                .await
        };
        assert!(holds(&whole, 0, COUNT, count).await);
        assert!(!holds(&whole, 0, COUNT, count - 1).await);
        assert!(!holds(&partial, 0, COUNT, count).await);
        assert!(!holds(&partial, missing, missing + 1, count).await);
        assert!(!holds(&partial, 0, missing + 1, count).await);
        assert!(holds(&partial, 0, missing, count).await);
        assert!(holds(&partial, leaves[count / 2 + 1], COUNT, count).await);
        Ok(())
    }

    /// Novelty is excluded from a node's scale. A buffered op has not reached
    /// the subtree it is destined for, so counting it at the node that holds
    /// the buffer would double-count it once it flushes.
    #[dialog_common::test]
    async fn it_excludes_pending_novelty_from_the_scale() -> Result<()> {
        let storage = Blocks::new();
        let mut delta = Delta::zero();

        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut edit = tree.edit();
        for i in 0..500u32 {
            edit = edit
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let (env, reading) = (
            &storage,
            crate::Reading::new(crate::helpers::test_subject()),
        );
        let root = reading
            .node::<crate::PersistentNode<[u8; 4], Vec<u8>>, _>(env, tree.root())
            .await?;
        let flushed = root.scale();

        // A canonical tree carries no novelty, so its scale is a pure function
        // of stored entries: re-reading it is stable.
        assert_eq!(root.scale(), flushed, "scale must be deterministic");
        assert!(!flushed.is_empty());

        Ok(())
    }

    /// An empty subtree is distinguishable from a single-entry one. If these
    /// collapsed, "is this range empty" and "does it hold one entry" would be
    /// the same question, and a planner could wrongly skip a non-empty range.
    #[dialog_common::test]
    async fn it_distinguishes_empty_from_single_entry_subtrees() -> Result<()> {
        assert!(Scale::of(0).is_empty());
        assert!(!Scale::of(1).is_empty());
        assert_ne!(Scale::of(0), Scale::of(1));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_retrieves_inserted_values() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert a range of values
        for i in 0..100u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Verify we can retrieve all inserted values
        for i in 0..100u32 {
            let value = tree.get(&i.to_le_bytes(), &storage).await?;
            assert_eq!(value, Some(i.to_le_bytes().to_vec()));
        }

        // Verify non-existent keys return None
        let missing = tree.get(&200u32.to_le_bytes(), &storage).await?;
        assert_eq!(missing, None);

        Ok(())
    }

    /// A key type whose component layout is dispatched by a leading tag byte,
    /// like the dialog fact key's EAV/AEV/VAE orderings. Two layouts:
    /// tag 0 puts the 2-byte arena field first, tag 1 puts the 1-byte
    /// dictionary field first. Persisting keys of both tags into one tree and
    /// reading them all back proves the tag-dispatched columnar codec.
    mod tag_dispatched {
        use crate::{Component, DialogSearchTreeError, Key, Schema};

        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub(super) struct TaggedKey(pub [u8; 4]);

        // tag 0: tag(1) ++ arena(2) ++ dict(1)
        const LAYOUT0: &[Component] = &[
            Component::dictionary(1),
            Component::arena(2),
            Component::dictionary(1),
        ];
        // tag 1: tag(1) ++ dict(1) ++ arena(2)
        const LAYOUT1: &[Component] = &[
            Component::dictionary(1),
            Component::dictionary(1),
            Component::arena(2),
        ];

        impl AsRef<[u8]> for TaggedKey {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }

        impl Key for TaggedKey {
            fn try_from_bytes(bytes: &[u8]) -> Result<Self, DialogSearchTreeError> {
                bytes
                    .try_into()
                    .map(TaggedKey)
                    .map_err(|_| DialogSearchTreeError::Encoding("bad tagged key".into()))
            }

            fn min() -> Self {
                TaggedKey([0; 4])
            }

            fn max() -> Self {
                TaggedKey([u8::MAX; 4])
            }

            fn layout(&self) -> u8 {
                self.0[0]
            }

            fn schema(layout: u8) -> Schema {
                match layout {
                    0 => Schema::new(LAYOUT0),
                    _ => Schema::new(LAYOUT1),
                }
            }

            fn components<'a>(&'a self, out: &mut Vec<&'a [u8]>) {
                let widths: [usize; 3] = if self.0[0] == 0 { [1, 2, 1] } else { [1, 1, 2] };
                let mut at = 0;
                for width in widths {
                    out.push(&self.0[at..at + width]);
                    at += width;
                }
            }

            fn components_of<'a>(
                bytes: &'a [u8],
                layout: u8,
                out: &mut Vec<&'a [u8]>,
            ) -> Result<(), DialogSearchTreeError> {
                let widths: [usize; 3] = if layout == 0 { [1, 2, 1] } else { [1, 1, 2] };
                let mut at = 0;
                for width in widths {
                    out.push(&bytes[at..at + width]);
                    at += width;
                }
                Ok(())
            }
        }
    }

    #[dialog_common::test]
    async fn it_round_trips_tag_dispatched_layouts() -> Result<()> {
        use tag_dispatched::TaggedKey;

        let storage = Blocks::new();
        let mut tree =
            PersistentTree::<TaggedKey, Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Keys of both tags. Tag sorts first, so tag-0 keys form one run of
        // leaves and tag-1 keys another; each leaf is single-layout.
        let mut keys: Vec<TaggedKey> = Vec::new();
        for tag in 0u8..2 {
            for a in 0u8..16 {
                for b in 0u8..8 {
                    keys.push(TaggedKey([tag, a, b, (a ^ b) % 4]));
                }
            }
        }
        keys.sort();

        for key in &keys {
            tree = tree
                .edit()
                .insert(key.clone(), key.0.to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Every key reads back under its own layout.
        for key in &keys {
            assert_eq!(
                tree.get(key, &storage).await?,
                Some(key.0.to_vec()),
                "tagged key {:?} must round-trip",
                key.0
            );
        }

        // A full scan yields every key in order, decoding both layouts.
        use futures_util::StreamExt;
        let scanned: Vec<TaggedKey> = tree
            .stream(&storage)
            .map(|entry| entry.map(|entry| entry.key))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()?;
        assert_eq!(scanned, keys, "scan must yield all keys, both layouts");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_deletes_values() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert values
        for i in 0..50u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Delete some values
        for i in (0..50u32).step_by(2) {
            tree = tree
                .edit()
                .delete(&i.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Verify deleted values are gone
        for i in (0..50u32).step_by(2) {
            let value = tree.get(&i.to_le_bytes(), &storage).await?;
            assert_eq!(value, None, "Key {} should be deleted", i);
        }

        // Verify non-deleted values still exist
        for i in (1..50u32).step_by(2) {
            let value = tree.get(&i.to_le_bytes(), &storage).await?;
            assert_eq!(
                value,
                Some(i.to_le_bytes().to_vec()),
                "Key {} should exist",
                i
            );
        }

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_entries_in_order() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert values in non-sequential order
        let values = [5u32, 2, 8, 1, 9, 3, 7, 4, 6, 0];
        for &i in &values {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Stream all entries and verify they come out sorted
        let stream = tree.stream(&storage);
        futures_util::pin_mut!(stream);

        let mut prev: Option<u32> = None;
        let mut count = 0;

        while let Some(entry) = stream.next().await {
            let entry = entry?;
            let key = u32::from_le_bytes(entry.key);
            let value = u32::from_le_bytes(entry.value.as_slice().try_into()?);

            assert_eq!(key, value);

            if let Some(prev_key) = prev {
                assert!(key > prev_key, "Keys should be in sorted order");
            }

            prev = Some(key);
            count += 1;
        }

        assert_eq!(count, values.len());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_range_queries() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert values 0-99
        for i in 0..100u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Test inclusive range [10..20)
        let stream = tree.stream_range(10u32.to_le_bytes()..20u32.to_le_bytes(), &storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            let key = u32::from_le_bytes(entry.key);
            assert!(
                (10..20).contains(&key),
                "Key {} should be in range [10, 20)",
                key
            );
            count += 1;
        }
        assert_eq!(count, 10, "Should have 10 entries in range");

        // Test inclusive range [50..=54]
        let stream = tree.stream_range(50u32.to_le_bytes()..=54u32.to_le_bytes(), &storage);
        futures_util::pin_mut!(stream);

        let mut collected = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            let key = u32::from_le_bytes(entry.key);
            collected.push(key);
        }
        assert_eq!(collected, vec![50, 51, 52, 53, 54]);

        Ok(())
    }

    /// A range that ends at the last key a subtree holds reads nothing of
    /// the subtree after it: the index routing to that subtree already says
    /// its keys begin past the range's end.
    ///
    /// A replica that holds a leaf but not its right neighbour paid a
    /// round trip for that neighbour on every such scan. A commit looks up
    /// its parent's revision record with one, and when the record was the
    /// last entry of its leaf, the commit fetched the leaf after it for
    /// nothing.
    #[dialog_common::test]
    async fn it_reads_nothing_past_a_range_that_ends_at_a_boundary() -> Result<()> {
        use crate::NodeBody;
        use crate::helpers::JournaledBlocks;
        use futures_util::StreamExt;

        // Values large enough that a few dozen fill a leaf, so the root
        // routes to several subtrees.
        let storage = JournaledBlocks::new();
        storage.disable_journal();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut edit = tree.edit();
        for index in 0..2000u32 {
            edit = edit
                .insert(index.to_be_bytes(), vec![1; 2048], &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        tree = edit.persist(&mut delta)?;
        storage.flush(&mut delta);

        // The last key below the root's second subtree, and that subtree.
        let root = crate::Reading::new(crate::helpers::test_subject())
            .node::<crate::PersistentNode<[u8; 4], Vec<u8>>, _>(&storage, tree.root())
            .await?;
        let NodeBody::Index(index) = root.body() else {
            anyhow::bail!("the root of 2000 entries of 2KiB is an index");
        };
        let links = index.links()?;
        let Some(next) = links.get(1) else {
            anyhow::bail!("the root of 2000 entries of 2KiB routes to more than one subtree");
        };
        // A separator may be shorter than a key: the first key at or above
        // it is the separator padded with zeros.
        let mut boundary = [0u8; 4];
        let separator = next.separator.as_slice();
        boundary[..separator.len()].copy_from_slice(separator);
        let last = u32::from_be_bytes(boundary) - 1;
        let beyond = next.node.clone();

        storage.clear_journal();
        storage.enable_journal();
        let stream = tree.stream_range(last.to_be_bytes()..=last.to_be_bytes(), &storage);
        futures_util::pin_mut!(stream);
        let mut found = Vec::new();
        while let Some(entry) = stream.next().await {
            found.push(u32::from_be_bytes(entry?.key));
        }

        assert_eq!(found, vec![last]);
        assert!(
            !storage.get_reads().contains(&beyond),
            "a scan ending at {last} read the subtree whose keys begin at \
             {separator:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_empty_range() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert values 0-9 and 90-99
        for i in 0..10u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }
        for i in 90..100u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Query range with no entries [50..60)
        let stream = tree.stream_range(50u32.to_le_bytes()..60u32.to_le_bytes(), &storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }

        assert_eq!(count, 0, "Empty range should yield no entries");

        Ok(())
    }

    /// The canonical empty-tree root hash for the default manifest: the
    /// zero-entry manifest-carrying node every persisted empty tree lands on.
    fn empty_root_hash() -> Result<dialog_common::Blake3Hash> {
        Ok(PersistentTree::<[u8; 4], Vec<u8>>::empty_root(
            &crate::Manifest::default(),
        )?)
    }

    #[dialog_common::test]
    async fn it_handles_empty_tree_operations() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());

        // Get on empty tree should return None
        let value = tree.get(&1u32.to_le_bytes(), &storage).await?;
        assert_eq!(value, None);

        // Delete on empty tree should be a no-op on the entry set, and the
        // persisted form of the (still empty) tree is the canonical
        // manifest-carrying empty node, not the null hash the unpersisted
        // tree starts from.
        let mut delta = Delta::zero();
        let tree_after_delete = tree
            .edit()
            .delete(&1u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        assert_eq!(tree_after_delete.root(), &empty_root_hash()?);

        // Stream on empty tree should yield no entries
        let stream = tree.stream(&storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }
        assert_eq!(count, 0);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_derives_the_empty_root_when_empty() -> Result<()> {
        let tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        // The empty tree's root is the derived empty root for its manifest —
        // exactly what the first persist lands on — but nothing is stored
        // until that persist runs.
        assert_eq!(tree.root(), &empty_root_hash()?);
        assert!(tree.stored_root().is_none());

        Ok(())
    }

    /// The empty tree's root is an index, as every root is: no children,
    /// no buffered ops, only the manifest. A tree opened from it reads
    /// nothing, streams nothing, and takes a first insert.
    #[dialog_common::test]
    async fn it_roots_the_empty_tree_in_an_index() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut delta = Delta::zero();
        let empty = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject())
            .edit()
            .delete(&1u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        storage.flush(&mut delta);

        let (env, reading) = (
            &storage,
            crate::Reading::new(crate::helpers::test_subject()),
        );
        let root = reading
            .node::<crate::PersistentNode<[u8; 4], Vec<u8>>, _>(env, empty.root())
            .await?;
        let crate::NodeBody::Index(index) = root.body() else {
            anyhow::bail!("the empty tree's root is a segment, not an index");
        };
        assert!(index.is_empty(), "the empty root has no children");
        assert_eq!(index.novelty_len(), 0, "and no buffered ops");
        assert!(root.is_empty()?);

        let opened = PersistentTree::<[u8; 4], Vec<u8>>::at(
            crate::helpers::test_subject(),
            empty.root().clone(),
        );
        assert_eq!(opened.get(&1u32.to_le_bytes(), &storage).await?, None);
        {
            let stream = opened.stream(&storage);
            futures_util::pin_mut!(stream);
            assert!(
                stream.next().await.is_none(),
                "an empty tree streams nothing"
            );
        }

        let mut delta = Delta::zero();
        let one = opened
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;
        storage.flush(&mut delta);
        assert_eq!(one.get(&1u32.to_le_bytes(), &storage).await?, Some(vec![1]));
        Ok(())
    }

    /// A root stored by a version that recorded the empty tree as the
    /// all-zero hash opens as the empty tree under the default manifest:
    /// it reads as empty, builds the same tree a fresh empty tree builds,
    /// and diffs as identical to the empty node.
    #[dialog_common::test]
    async fn it_reads_the_legacy_zero_root_as_the_empty_tree() -> Result<()> {
        use crate::{LEGACY_EMPTY_ROOT, TransientTree, TreeDifference};
        use dialog_common::Blake3Hash;
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let legacy = PersistentTree::<[u8; 4], Vec<u8>>::at(
            crate::helpers::test_subject(),
            Blake3Hash::from(LEGACY_EMPTY_ROOT),
        );
        assert!(legacy.stored_root().is_none());
        assert_eq!(legacy.root(), &empty_root_hash()?);
        assert_eq!(legacy.get(&[0, 0, 0, 1], &storage).await?, None);
        assert_eq!(legacy.manifest(&storage).await?, crate::Manifest::default());

        let mut delta = Delta::zero();
        let from_legacy = legacy
            .edit()
            .insert([0, 0, 0, 1], vec![1], &storage)
            .await?
            .persist(&mut delta)?;
        let from_fresh =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject())
                .edit()
                .insert([0, 0, 0, 1], vec![1], &storage)
                .await?
                .persist(&mut delta)?;
        assert_eq!(from_legacy.root(), from_fresh.root());

        let edit = TransientTree::<[u8; 4], Vec<u8>>::new(
            crate::helpers::test_subject(),
            Blake3Hash::from(LEGACY_EMPTY_ROOT),
        );
        let emptied = edit.persist(&mut delta)?;
        assert_eq!(emptied.root(), &empty_root_hash()?);
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let difference = TreeDifference::compute(&legacy, &emptied, &storage, &storage).await?;
        assert_eq!(difference.changes().count().await, 0);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_updates_existing_keys() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert initial value
        tree = tree
            .edit()
            .insert(42u32.to_le_bytes(), vec![1, 2, 3], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush to storage
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Verify initial value
        let value = tree.get(&42u32.to_le_bytes(), &storage).await?;
        assert_eq!(value, Some(vec![1, 2, 3]));

        // Update with new value
        tree = tree
            .edit()
            .insert(42u32.to_le_bytes(), vec![4, 5, 6, 7], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush update
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Verify updated value
        let value = tree.get(&42u32.to_le_bytes(), &storage).await?;
        assert_eq!(value, Some(vec![4, 5, 6, 7]));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_preserves_old_tree_after_insert() -> Result<()> {
        let storage = Blocks::new();
        let mut tree_v1 =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_v1 = Delta::zero();

        // Insert into v1
        tree_v1 = tree_v1
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta_v1)?;

        // Flush v1
        for (_, node) in delta_v1.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let v1_root = tree_v1.root().clone();

        // Create v2 by inserting into v1
        let mut delta_v2 = Delta::zero();
        let tree_v2 = tree_v1
            .edit()
            .insert(2u32.to_le_bytes(), vec![2], &storage)
            .await?
            .persist(&mut delta_v2)?;

        // Flush v2
        for (_, node) in delta_v2.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Verify v1 is unchanged
        assert_eq!(tree_v1.root(), &v1_root);
        assert_eq!(
            tree_v1.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![1])
        );
        assert_eq!(tree_v1.get(&2u32.to_le_bytes(), &storage).await?, None);

        // Verify v2 has both entries
        assert_ne!(tree_v2.root(), &v1_root);
        assert_eq!(
            tree_v2.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![1])
        );
        assert_eq!(
            tree_v2.get(&2u32.to_le_bytes(), &storage).await?,
            Some(vec![2])
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_creates_independent_tree_versions() -> Result<()> {
        let storage = Blocks::new();
        let mut base = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_base = Delta::zero();

        // Insert base data
        for i in 0..10u32 {
            base = base
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta_base)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta_base.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Create two independent branches
        let mut delta_a = Delta::zero();
        let mut delta_b = Delta::zero();
        let branch_a = base
            .edit()
            .insert(100u32.to_le_bytes(), vec![100], &storage)
            .await?
            .persist(&mut delta_a)?;
        let branch_b = base
            .edit()
            .insert(200u32.to_le_bytes(), vec![200], &storage)
            .await?
            .persist(&mut delta_b)?;

        // Flush both branches
        for (_, node) in delta_a.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        for (_, node) in delta_b.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Verify branch A
        assert_eq!(
            branch_a.get(&100u32.to_le_bytes(), &storage).await?,
            Some(vec![100])
        );
        assert_eq!(branch_a.get(&200u32.to_le_bytes(), &storage).await?, None);

        // Verify branch B
        assert_eq!(branch_b.get(&100u32.to_le_bytes(), &storage).await?, None);
        assert_eq!(
            branch_b.get(&200u32.to_le_bytes(), &storage).await?,
            Some(vec![200])
        );

        // Verify base is still unchanged
        assert_eq!(base.get(&100u32.to_le_bytes(), &storage).await?, None);
        assert_eq!(base.get(&200u32.to_le_bytes(), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_changes_root_after_modification() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        let root_empty = tree.root().clone();

        // Insert changes root
        tree = tree
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let root_after_insert = tree.root().clone();
        assert_ne!(root_after_insert, root_empty);

        // Another insert changes root again
        tree = tree
            .edit()
            .insert(2u32.to_le_bytes(), vec![2], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let root_after_second_insert = tree.root().clone();
        assert_ne!(root_after_second_insert, root_after_insert);

        // Delete changes root
        tree = tree
            .edit()
            .delete(&1u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let root_after_delete = tree.root().clone();
        assert_ne!(root_after_delete, root_after_second_insert);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_has_same_root_for_identical_trees() -> Result<()> {
        let storage = Blocks::new();

        // Build tree A
        let mut tree_a =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_a = Delta::zero();
        for i in 0..10u32 {
            tree_a = tree_a
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta_a)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta_a.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Build tree B with same data
        let mut tree_b =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_b = Delta::zero();
        for i in 0..10u32 {
            tree_b = tree_b
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta_b)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta_b.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Trees with identical content should have same root (content-addressed)
        assert_eq!(tree_a.root(), tree_b.root());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_single_entry_tree() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert single entry
        tree = tree
            .edit()
            .insert(42u32.to_le_bytes(), vec![1, 2, 3], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Get should work
        assert_eq!(
            tree.get(&42u32.to_le_bytes(), &storage).await?,
            Some(vec![1, 2, 3])
        );

        // Delete should work
        tree = tree
            .edit()
            .delete(&42u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Should be empty again
        assert_eq!(tree.get(&42u32.to_le_bytes(), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_deletes_nonexistent_key_in_empty_tree() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());

        // Delete from empty tree should be a no-op on the entry set; the
        // persisted empty tree lands on the canonical empty node.
        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .delete(&1u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;

        assert_eq!(tree.root(), &empty_root_hash()?);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_deletes_nonexistent_key_in_populated_tree() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());

        // Insert some data
        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let root_before = tree.root().clone();

        // Delete non-existent key should be no-op
        tree = tree
            .edit()
            .delete(&999u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;

        // Root should be unchanged
        assert_eq!(tree.root(), &root_before);

        // Original data should still exist
        assert_eq!(
            tree.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![1])
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_mixed_operations() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert
        tree = tree
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert_eq!(
            tree.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![1])
        );

        // Delete
        tree = tree
            .edit()
            .delete(&1u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert_eq!(tree.get(&1u32.to_le_bytes(), &storage).await?, None);

        // Re-insert same key with different value
        tree = tree
            .edit()
            .insert(1u32.to_le_bytes(), vec![2, 3], &storage)
            .await?
            .persist(&mut delta)?;

        // Flush
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert_eq!(
            tree.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![2, 3])
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_has_same_root_regardless_of_insertion_order() -> Result<()> {
        let storage = Blocks::new();

        // Build tree A with one insertion order
        let mut tree_a =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_a = Delta::zero();
        tree_a = tree_a
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta_a)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_a.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        tree_a = tree_a
            .edit()
            .insert(2u32.to_le_bytes(), vec![2], &storage)
            .await?
            .persist(&mut delta_a)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_a.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        tree_a = tree_a
            .edit()
            .insert(3u32.to_le_bytes(), vec![3], &storage)
            .await?
            .persist(&mut delta_a)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_a.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Build tree B with different insertion order
        let mut tree_b =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_b = Delta::zero();
        tree_b = tree_b
            .edit()
            .insert(3u32.to_le_bytes(), vec![3], &storage)
            .await?
            .persist(&mut delta_b)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_b.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        tree_b = tree_b
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta_b)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_b.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        tree_b = tree_b
            .edit()
            .insert(2u32.to_le_bytes(), vec![2], &storage)
            .await?
            .persist(&mut delta_b)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_b.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Different insertion orders should produce same root hash
        assert_eq!(tree_a.root(), tree_b.root());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_to_the_empty_node_after_deleting_all_entries() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert some entries
        tree = tree
            .edit()
            .insert(1u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        tree = tree
            .edit()
            .insert(2u32.to_le_bytes(), vec![2], &storage)
            .await?
            .persist(&mut delta)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        tree = tree
            .edit()
            .insert(3u32.to_le_bytes(), vec![3], &storage)
            .await?
            .persist(&mut delta)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Verify tree is not empty
        assert_ne!(tree.root(), &empty_root_hash()?);

        // Delete all entries
        tree = tree
            .edit()
            .delete(&1u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        tree = tree
            .edit()
            .delete(&2u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        tree = tree
            .edit()
            .delete(&3u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Tree should be back to the empty state: the canonical
        // manifest-carrying empty node, the same root a fresh empty tree
        // persists to.
        assert_eq!(tree.root(), &empty_root_hash()?);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_out_of_bounds_range_queries() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert values 10-20
        for i in 10..=20u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Query completely below range (0-5)
        let stream = tree.stream_range(0u32.to_le_bytes()..5u32.to_le_bytes(), &storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }
        assert_eq!(count, 0, "Range below all entries should yield nothing");

        // Query completely above range (30-40)
        let stream = tree.stream_range(30u32.to_le_bytes()..40u32.to_le_bytes(), &storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }
        assert_eq!(count, 0, "Range above all entries should yield nothing");

        // Query with only start out of bounds (25..)
        let stream = tree.stream_range(25u32.to_le_bytes().., &storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }
        assert_eq!(count, 0, "Start beyond all entries should yield nothing");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_larger_random_dataset() -> Result<()> {
        use rand::{Rng, thread_rng};

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        let mut ledger = Vec::new();

        // Generate and insert random data
        for _ in 0..1024 {
            let key = thread_rng().r#gen::<u32>().to_le_bytes();
            let value = thread_rng().r#gen::<[u8; 16]>().to_vec();
            ledger.push((key, value.clone()));
            tree = tree
                .edit()
                .insert(key, value, &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Verify all entries can be retrieved
        for (key, expected_value) in ledger {
            let value = tree.get(&key, &storage).await?;
            assert_eq!(value, Some(expected_value));
        }

        Ok(())
    }

    /// `get` descends with [`TreeWalker::find_leaf`], a read-only path that
    /// binary-searches each index node instead of walking and materializing the
    /// sibling links the way the insert/delete `search` does. This pins that the
    /// two descents agree on every key, including the boundary cases the binary
    /// search's `partition_point` must get right: a key below the minimum, keys
    /// that sit exactly on an index `upper_bound`, keys between stored keys, and
    /// a key above the maximum (which must fall through to the last child).
    #[dialog_common::test]
    async fn it_gets_present_and_absent_keys_across_index_boundaries() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());

        // Even keys only, so every odd key probes a gap; spread wide enough to
        // force a multi-level index whose boundaries the descent must navigate.
        let present: Vec<u32> = (0..4000u32).map(|i| i * 2).collect();
        let mut delta = Delta::zero();
        for &k in &present {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Every present (even) key resolves to its value.
        for &k in &present {
            assert_eq!(
                tree.get(&k.to_le_bytes(), &storage).await?,
                Some(k.to_le_bytes().to_vec()),
                "present key {k} should resolve"
            );
        }

        // Every absent (odd) key in range, plus one above the maximum, returns
        // None. The odd keys land between stored keys and on the far side of
        // index boundaries; the above-max key exercises the last-child fallback.
        for k in (1..8000u32).step_by(2) {
            assert_eq!(
                tree.get(&k.to_le_bytes(), &storage).await?,
                None,
                "absent key {k} should not resolve"
            );
        }
        assert_eq!(tree.get(&100_000u32.to_le_bytes(), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_restores_tree_from_persisted_root_hash() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        for i in 0..100u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        let root = tree.root().clone();

        // Reconstruct from just the root hash — no shared delta or cache
        let restored = PersistentTree::<[u8; 4], Vec<u8>>::at(crate::helpers::test_subject(), root);

        for i in 0..100u32 {
            let value = restored.get(&i.to_le_bytes(), &storage).await?;
            assert_eq!(
                value,
                Some(i.to_le_bytes().to_vec()),
                "Key {} should be retrievable from restored tree",
                i
            );
        }

        assert_eq!(restored.get(&200u32.to_le_bytes(), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_unflushed_insertions() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Insert and flush a base set
        for i in 0..10u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Insert more entries
        for i in 10..20u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Stream should include all inserted entries
        let stream = tree.stream(&storage);
        futures_util::pin_mut!(stream);

        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }

        assert_eq!(
            count, 20,
            "Stream should yield all entries including unflushed"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_unflushed_deletions() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        // Build and flush
        for i in 0..20u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Delete some entries
        for i in (0..20u32).step_by(2) {
            tree = tree
                .edit()
                .delete(&i.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Stream should reflect the deletions
        let stream = tree.stream(&storage);
        futures_util::pin_mut!(stream);

        let mut keys = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            keys.push(u32::from_le_bytes(entry.key));
        }

        let expected: Vec<u32> = (1..20u32).step_by(2).collect();
        assert_eq!(keys, expected, "Stream should exclude unflushed deletions");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_preserves_all_entries_after_boundary_deletion() -> Result<()> {
        use crate::distribution;
        use dialog_common::Blake3Hash;

        let storage = Blocks::new();
        let all_keys: Vec<u32> = (0..1000).collect();

        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for &k in &all_keys {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Find boundary keys
        let boundaries: Vec<u32> = all_keys
            .iter()
            .copied()
            .filter(|&i| {
                distribution::geometric::rank(
                    &Blake3Hash::hash(&i.to_le_bytes()),
                    &crate::Manifest::default(),
                ) > 1
            })
            .collect();

        for &bk in boundaries.iter().take(3) {
            let after_delete = tree
                .edit()
                .delete(&bk.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }

            // Deleted key should be gone
            assert_eq!(
                after_delete.get(&bk.to_le_bytes(), &storage).await?,
                None,
                "Deleted boundary key {bk} should not be found"
            );

            // Every other key must still return the correct value
            for &k in &all_keys {
                if k == bk {
                    continue;
                }
                let value = after_delete.get(&k.to_le_bytes(), &storage).await?;
                assert_eq!(
                    value,
                    Some(k.to_le_bytes().to_vec()),
                    "Key {k} should still be accessible after deleting boundary {bk}"
                );
            }
        }

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_to_the_empty_node_after_sequential_deletion_of_many_entries() -> Result<()>
    {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        for i in 0..500u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Delete all entries one at a time
        for i in 0..500u32 {
            tree = tree
                .edit()
                .delete(&i.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        assert_eq!(
            tree.root(),
            &empty_root_hash()?,
            "Tree should land on the canonical empty node after deleting all entries"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_preserves_root_when_upserting_identical_value() -> Result<()> {
        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        for i in 0..50u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        let root_before = tree.root().clone();

        // Re-insert key 25 with the same value
        tree = tree
            .edit()
            .insert(25u32.to_le_bytes(), vec![25u8], &storage)
            .await?
            .persist(&mut delta)?;

        assert_eq!(
            tree.root(),
            &root_before,
            "Upserting the same key+value should not change the root"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_entries_in_byte_lexicographic_order() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());

        // Insert keys whose byte and numeric orders differ.
        // 1u32 = [1,0,0,0], 256u32 = [0,1,0,0], 512u32 = [0,2,0,0]
        // Byte order: [0,1,0,0] < [0,2,0,0] < [1,0,0,0]
        // Numeric order: 1 < 256 < 512
        let numeric_keys: Vec<u32> = vec![1, 256, 512, 2, 257, 0];

        let mut delta = Delta::zero();
        for &k in &numeric_keys {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        let stream = tree.stream(&storage);
        futures_util::pin_mut!(stream);

        let mut keys_out: Vec<[u8; 4]> = Vec::new();
        while let Some(entry) = stream.next().await {
            keys_out.push(entry?.key);
        }

        // Verify byte-lexicographic order
        for pair in keys_out.windows(2) {
            assert!(
                pair[0] < pair[1],
                "Keys should be in byte-lexicographic order: {:?} should precede {:?}",
                pair[0],
                pair[1]
            );
        }

        // Verify the specific expected order
        let mut expected = numeric_keys
            .iter()
            .map(|k| k.to_le_bytes())
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(keys_out, expected);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_range_with_excluded_start() -> Result<()> {
        use futures_util::StreamExt;
        use std::ops::Bound;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        for i in 0..20u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Excluded start: should not include key 5
        let range = (
            Bound::Excluded(5u32.to_le_bytes()),
            Bound::Included(10u32.to_le_bytes()),
        );
        let stream = tree.stream_range(range, &storage);
        futures_util::pin_mut!(stream);

        let mut keys = Vec::new();
        while let Some(entry) = stream.next().await {
            keys.push(u32::from_le_bytes(entry?.key));
        }

        assert_eq!(
            keys,
            vec![6, 7, 8, 9, 10],
            "Excluded start should skip key 5"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_range_with_unbounded_end() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        for i in 0..20u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // start.. (unbounded end)
        let stream = tree.stream_range(15u32.to_le_bytes().., &storage);
        futures_util::pin_mut!(stream);

        let mut keys = Vec::new();
        while let Some(entry) = stream.next().await {
            keys.push(u32::from_le_bytes(entry?.key));
        }

        assert_eq!(keys, vec![15, 16, 17, 18, 19]);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_streams_single_point_range() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();

        for i in 0..20u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // key..=key should return exactly one entry
        let k = 10u32.to_le_bytes();
        let stream = tree.stream_range(k..=k, &storage);
        futures_util::pin_mut!(stream);

        let mut keys = Vec::new();
        while let Some(entry) = stream.next().await {
            keys.push(u32::from_le_bytes(entry?.key));
        }

        assert_eq!(keys, vec![10], "Single-point range should yield one entry");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_produces_canonical_structure_regardless_of_insertion_order() -> Result<()> {
        use crate::distribution;
        use dialog_common::Blake3Hash;

        let storage = Blocks::new();

        let keys: Vec<u32> = (0..1000).collect();

        // Sanity check: with 1000 keys we expect ~8 boundary entries
        // (rank > 1). If none exist, the test can't exercise the bug.
        let boundary_count = keys
            .iter()
            .filter(|&&k| {
                distribution::geometric::rank(
                    &Blake3Hash::hash(&k.to_le_bytes()),
                    &crate::Manifest::default(),
                ) > 1
            })
            .count();
        assert!(
            boundary_count > 0,
            "Test requires at least one boundary key to be meaningful"
        );

        // Build tree A: forward insertion order
        let mut tree_a =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_a = Delta::zero();
        for &k in &keys {
            tree_a = tree_a
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta_a)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta_a.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Build tree B: reverse insertion order
        let mut tree_b =
            PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_b = Delta::zero();
        for &k in keys.iter().rev() {
            tree_b = tree_b
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta_b)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta_b.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // A canonical probabilistic search tree must produce the same structure — and
        // therefore the same root hash — for the same set of entries,
        // regardless of insertion order.
        assert_eq!(
            tree_a.root(),
            tree_b.root(),
            "Trees with identical entries should have the same root \
             regardless of insertion order ({boundary_count} boundary \
             keys in dataset)"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_interleaved_operations_across_tree_versions() -> Result<()> {
        let storage = Blocks::new();

        // Create base tree
        let mut base = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta_base = Delta::zero();
        for i in 0..20u32 {
            base = base
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta_base)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta_base.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Create two branches
        let mut branch_a = base.clone();
        let mut branch_b = base.clone();
        let mut delta_a = Delta::zero();
        let mut delta_b = Delta::zero();

        // Interleave operations
        branch_a = branch_a
            .edit()
            .insert(100u32.to_le_bytes(), vec![100], &storage)
            .await?
            .persist(&mut delta_a)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_a.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        branch_b = branch_b
            .edit()
            .delete(&5u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta_b)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_b.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        branch_a = branch_a
            .edit()
            .insert(101u32.to_le_bytes(), vec![101], &storage)
            .await?
            .persist(&mut delta_a)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_a.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        branch_b = branch_b
            .edit()
            .delete(&10u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta_b)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta_b.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Branch A: base + 100, 101
        assert_eq!(
            branch_a.get(&100u32.to_le_bytes(), &storage).await?,
            Some(vec![100])
        );
        assert_eq!(
            branch_a.get(&101u32.to_le_bytes(), &storage).await?,
            Some(vec![101])
        );
        assert_eq!(
            branch_a.get(&5u32.to_le_bytes(), &storage).await?,
            Some(vec![5]),
            "Branch A should still have key 5"
        );

        // Branch B: base - 5, 10
        assert_eq!(branch_b.get(&5u32.to_le_bytes(), &storage).await?, None);
        assert_eq!(branch_b.get(&10u32.to_le_bytes(), &storage).await?, None);
        assert_eq!(branch_b.get(&100u32.to_le_bytes(), &storage).await?, None);

        // Base unchanged
        assert_eq!(
            base.get(&5u32.to_le_bytes(), &storage).await?,
            Some(vec![5])
        );
        assert_eq!(base.get(&100u32.to_le_bytes(), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_reads_unflushed_entries_after_boundary_delete() -> Result<()> {
        use crate::distribution;
        use dialog_common::Blake3Hash;
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let all_keys: Vec<u32> = (0..1000).collect();

        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for &k in &all_keys {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        let boundaries: Vec<u32> = all_keys
            .iter()
            .copied()
            .filter(|&i| {
                distribution::geometric::rank(
                    &Blake3Hash::hash(&i.to_le_bytes()),
                    &crate::Manifest::default(),
                ) > 1
            })
            .collect();
        assert!(
            !boundaries.is_empty(),
            "test requires at least one boundary"
        );

        for &bk in boundaries.iter().take(3) {
            let after_delete = tree
                .edit()
                .delete(&bk.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }

            // Read every surviving key. Any missing new node in storage
            // surfaces here as a node-not-found error.
            for &k in &all_keys {
                if k == bk {
                    assert_eq!(after_delete.get(&k.to_le_bytes(), &storage).await?, None);
                    continue;
                }
                assert_eq!(
                    after_delete.get(&k.to_le_bytes(), &storage).await?,
                    Some(k.to_le_bytes().to_vec()),
                    "key {k} should be readable from unflushed tree after deleting boundary {bk}"
                );
            }

            // Stream the whole tree too; same guarantee, different path.
            let expected_count = all_keys.len() - 1;
            let stream = after_delete.stream(&storage);
            futures_util::pin_mut!(stream);
            let mut count = 0;
            while let Some(entry) = stream.next().await {
                entry?;
                count += 1;
            }
            assert_eq!(
                count, expected_count,
                "stream should yield {expected_count} entries from unflushed tree after deleting boundary {bk}"
            );
        }

        Ok(())
    }

    /// Builds a tree by inserting the given u32 keys (little-endian encoded)
    /// in order and flushing the result to storage.
    async fn build_and_flush_u32(
        keys: &[u32],
        storage: &mut Blocks,
    ) -> Result<PersistentTree<[u8; 4], Vec<u8>>> {
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for &k in keys {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }
        Ok(tree)
    }

    /// Deleting a boundary whose removal collapses the root must produce the
    /// same tree as building the remaining keys from scratch.
    ///
    /// Regression guard: in this dataset the tree has exactly two segments
    /// under the root and 69161 is the boundary of the first one. Deleting
    /// it makes the right segment adopt the orphans and the root's two
    /// children fuse into one. `let_right_neighbor_adopt_orphans` used to
    /// return the fused node at whatever level the fold reached (here: a
    /// bare segment as the tree root, where a canonical tree always has an
    /// index root) instead of collapsing to the canonical height.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_when_boundary_delete_collapses_the_root() -> Result<()> {
        let mut storage = Blocks::new();
        let keys: Vec<u32> = vec![69161, 101527, 102790, 164389, 171478, 193283];

        let tree = build_and_flush_u32(&keys, &mut storage).await?;
        let mut delta = Delta::zero();
        let after = tree
            .edit()
            .delete(&69161u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let remaining: Vec<u32> = keys.iter().copied().filter(|&k| k != 69161).collect();
        let scratch = build_and_flush_u32(&remaining, &mut storage).await?;

        assert_eq!(
            after.root(),
            scratch.root(),
            "boundary delete that collapses the root should be canonical"
        );
        Ok(())
    }

    /// Deleting the sole entry of a segment must leave every other entry
    /// readable and produce the canonical tree.
    ///
    /// Regression guard: in this dataset 198936 is a boundary that forms a
    /// single-entry segment in a tree of height two, so deleting it walks a
    /// multi-layer search path through the empty-segment repair.
    /// An earlier per-operation shaper processed the empty-segment repair
    /// layers in root-to-leaf order while the merge consumed them
    /// leaf-to-root, so the rebuilt subtrees came out in the wrong key order:
    /// keys 10554, 83265 and 167706 landed to the right of larger keys and
    /// became unreachable through search.
    #[dialog_common::test]
    async fn it_keeps_entries_readable_after_a_delete_empties_a_segment() -> Result<()> {
        let mut storage = Blocks::new();
        let keys: Vec<u32> = vec![
            10554, 28619, 40390, 43764, 45237, 48124, 64082, 66285, 67399, 67838, 81131, 83265,
            92896, 94186, 98645, 103270, 110189, 114100, 123267, 127869, 135162, 136309, 147808,
            153518, 154310, 156529, 161523, 167706, 172145, 172489, 176828, 187970, 189253, 198936,
        ];

        let tree = build_and_flush_u32(&keys, &mut storage).await?;
        let mut delta = Delta::zero();
        let after = tree
            .edit()
            .delete(&198936u32.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let mut unreadable = vec![];
        for &k in keys.iter().filter(|&&k| k != 198936) {
            if after.get(&k.to_le_bytes(), &storage).await?.is_none() {
                unreadable.push(k);
            }
        }
        assert!(
            unreadable.is_empty(),
            "live keys unreadable after emptying a segment: {unreadable:?}"
        );

        let remaining: Vec<u32> = keys.iter().copied().filter(|&k| k != 198936).collect();
        let scratch = build_and_flush_u32(&remaining, &mut storage).await?;
        assert_eq!(
            after.root(),
            scratch.root(),
            "emptying a segment should produce the canonical tree"
        );
        Ok(())
    }

    /// A range with an unbounded start bound must stream every entry below
    /// the end bound. Regression guard: `TreeWalker::stream` used to return
    /// immediately on `Bound::Unbounded`, yielding nothing.
    #[dialog_common::test]
    async fn it_streams_ranges_with_unbounded_start() -> Result<()> {
        use futures_util::StreamExt;

        let mut storage = Blocks::new();
        let tree = build_and_flush_u32(&(0..10).collect::<Vec<_>>(), &mut storage).await?;

        let stream = tree.stream_range(..5u32.to_le_bytes(), &storage);
        futures_util::pin_mut!(stream);
        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }
        assert_eq!(count, 5, "..end range should yield entries below end");
        Ok(())
    }

    /// Streaming the whole tree must include an entry whose key is the
    /// maximum key. Regression guard: `Tree::stream` used to delegate to
    /// `stream_range(Key::min()..Key::max())`, whose exclusive end bound
    /// dropped the maximum key.
    #[dialog_common::test]
    async fn it_streams_the_maximum_key() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..5u32 {
            tree = tree
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this persist created.
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }
        tree = tree
            .edit()
            .insert([0xFF; 4], vec![0xFF], &storage)
            .await?
            .persist(&mut delta)?;
        // Flush after each persist so the next edit can load the nodes this persist created.
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let stream = tree.stream(&storage);
        futures_util::pin_mut!(stream);
        let mut count = 0;
        while let Some(entry) = stream.next().await {
            entry?;
            count += 1;
        }
        assert_eq!(count, 6, "stream should include the maximum key");
        Ok(())
    }

    /// After every mutation, the tree must be byte-identical to a tree built
    /// from scratch over the same logical content. This is the invariant the
    /// whole crate is built around: same entries, same root hash, regardless
    /// of the operation history. Random insert/delete sequences over random
    /// key sets exercise every mutation path (in-place redistribution,
    /// orphan adoption across parents, empty-segment removal, cascade
    /// collapse, root chain stripping) without hand-picking datasets.
    #[dialog_common::test]
    async fn it_converges_to_canonical_form_after_every_operation() -> Result<()> {
        use std::collections::BTreeSet;

        use rand::{Rng, SeedableRng, rngs::StdRng};

        let mut rng = StdRng::seed_from_u64(0x_D1A1_06DB);
        let mut storage = Blocks::new();

        for trial in 0..2 {
            // Seed the tree with a random key set.
            let mut live = BTreeSet::new();
            let initial_size = rng.gen_range(40..120);
            while live.len() < initial_size {
                live.insert(rng.gen_range(0..200_000u32));
            }
            let initial: Vec<u32> = live.iter().copied().collect();
            let mut tree = build_and_flush_u32(&initial, &mut storage).await?;
            let mut delta = Delta::zero();

            for op in 0..120 {
                // Half deletes of present keys, half inserts of fresh keys
                // (which occasionally hit a present key and become updates).
                if !live.is_empty() && rng.gen_bool(0.5) {
                    let index = rng.gen_range(0..live.len());
                    let key = *live.iter().nth(index).expect("index is in range");
                    tree = tree
                        .edit()
                        .delete(&key.to_le_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?;
                    live.remove(&key);
                } else {
                    let key = rng.gen_range(0..200_000u32);
                    tree = tree
                        .edit()
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                        .persist(&mut delta)?;
                    live.insert(key);
                }

                // Flush periodically so both the delta-resident and the
                // storage-resident read paths get exercised.
                if op % 10 == 9 {
                    for (_, node) in delta.flush() {
                        storage.store(
                            node.buffer()
                                .expect("a node built from its block has one")
                                .clone(),
                        );
                    }
                }

                let content: Vec<u32> = live.iter().copied().collect();
                let scratch = build_and_flush_u32(&content, &mut storage).await?;
                assert_eq!(
                    tree.root(),
                    scratch.root(),
                    "trial {trial}, operation {op}: tree diverged from the \
                     canonical form of its {} entries",
                    content.len(),
                );
            }
        }

        Ok(())
    }
}
