//! In-place batched tree edits.
//!
//! [`TransientTree`] opens a [`PersistentTree`]'s spine and applies a sequence
//! of inserts and deletes by mutating that live structure with a copy-on-write
//! descent. Each operation descends from the root to the target leaf, lifting
//! only the nodes on the path from [`Node::Persistent`] references to editable
//! [`Node::Transient`] form, applies the change to the leaf, then re-shapes the
//! touched path so the tree is canonical again. Untouched siblings stay shared
//! by reference. The shape rules are history-independent, so a batch of edits
//! and the equivalent sequence of single edits each persisted in turn converge
//! on the same root, byte for byte, after every operation.
//!
//! [`persist`](TransientTree::persist) is a pure bottom-up serializer: it makes
//! no shape decisions, because the shape was already established at edit time.

use crate::nodes::{Preload, Read};
use crate::tree::Place;
use crate::{
    BOTTOM_RANK, Change, Delta, DialogSearchTreeError, Differential, Distribution, Entry,
    Geometric, Hashed, HitchhikerTree, IndexPieceOrigin, Key, Link, Manifest, Node, Novelty,
    NoveltyEntry, NoveltyOp, PersistentIndex, PersistentNode, PersistentNodeBody, PersistentTree,
    PieceOrigin, Rank, Reading, SegmentEntry, Separator, Settle, TransientIndex, TransientNode,
    TransientSegment, TreeWalker, Value, link_bounds, regroup_children, regroup_children_reusing,
    regroup_entries, regroup_entries_reusing,
};
use async_stream::try_stream;
use dialog_capability::{Provider, Subject};
use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync};
use futures_core::Stream;
use futures_util::future::{Either, join, join_all, select};
use futures_util::stream::FuturesUnordered;
use futures_util::{StreamExt, poll};
use rkyv::{
    Deserialize, Serialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    ser::{Serializer, allocator::ArenaHandle, sharing::Share},
    util::AlignedVec,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    marker::PhantomData,
    mem,
    ops::{Bound, RangeBounds, RangeInclusive},
    pin::{Pin, pin},
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
};

/// How many of [`TransientTree::integrate`]'s changes are held in memory so
/// the paths still ahead of the applier can be opened together. Changes are
/// small (a key and a value), so this is well under a megabyte. The window
/// grows past this, up to [`OPEN_LOOKAHEAD_MAX`], while the pending changes
/// name fewer than [`OPEN_WIDTH`] stored nodes to open.
const OPEN_LOOKAHEAD: usize = 512;

/// The most changes [`TransientTree::integrate`] holds in memory while it
/// looks for nodes to open together: a few megabytes at most.
const OPEN_LOOKAHEAD_MAX: usize = 32_768;

/// How many distinct stored nodes the opening pass looks ahead for before
/// it goes out. Changes stream in key order, so a window of a fixed number
/// of them can land in one leaf when leaves hold hundreds of entries, and a
/// pass that names one node reads the tree leaf by leaf, one round trip
/// each: the serial chain a seeded device's first sync showed between its
/// head reads and its download. Looking ahead until the window spans this
/// many nodes makes the chain the tree's depth again, whatever the leaf
/// size. The nodes are counted where the transient spine hands a path to
/// the environment, whether or not the environment holds them: which it
/// holds is its business, and a node it holds answers at once when the
/// window opens.
const OPEN_WIDTH: usize = 32;

/// How many levels one opening pass walks before handing back to the
/// descent. Each level is one concurrent batch, so a deeper descent unlocks
/// more overlap; the bound keeps a pass from running away on a tall tree.
const OPEN_LEVELS: usize = 4;

/// What the changes of a batch come to, by key. A key the tree still answers
/// for is not in it.
type Resolved<Key, Value> = BTreeMap<Key, Slot<Value>>;

/// The entry of one key while a batch is resolved.
struct Slot<Value> {
    /// What the tree holds there.
    stored: Option<Value>,
    /// What the changes so far leave there.
    now: Option<Value>,
}

/// The key of `change`, and what is there once it is applied to `now`.
fn resulting<Key, Value>(
    now: Option<Value>,
    change: Change<Key, Value>,
) -> Result<(Key, Option<Value>), DialogSearchTreeError>
where
    Value: self::Value + PartialEq,
    Value: for<'a> Serialize<
        Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
    >,
{
    let entry = match change {
        Change::Add(entry) => entry,
        // Only the very entry is removed.
        Change::Remove(entry) => {
            let left = now.filter(|now| *now != entry.value);
            return Ok((entry.key, left));
        }
    };
    let Some(existing) = now else {
        return Ok((entry.key, Some(entry.value)));
    };
    if existing == entry.value {
        return Ok((entry.key, Some(existing)));
    }
    // Two different values contending for one key: ask the value type first (it
    // can encode semantics the bytes cannot: a tombstone beating any
    // concurrent assertion), and fall back to the deterministic
    // last-write-wins hash race. Both paths are antisymmetric, so replicas
    // integrating in opposite directions pick the same winner and converge.
    // The loser is FUSED into the winner rather than dropped, so value types
    // that aggregate (collapsed claim versions) survive the contest on both
    // sides identically.
    let replaces = match entry.value.prevails_over(&existing) {
        Some(verdict) => verdict,
        None => {
            let existing_hash = value_identity(&existing)?;
            let new_hash = value_identity(&entry.value)?;
            new_hash.as_bytes() > existing_hash.as_bytes()
        }
    };
    let winner = if replaces {
        Value::fuse(entry.value, &existing)
    } else {
        Value::fuse(existing, &entry.value)
    };
    Ok((entry.key, Some(winner)))
}

/// The root of a [`TransientTree`].
///
/// An unedited root is just its hash, loaded into a live [`TransientNode`]
/// only by the first edit that descends into it; the empty tree is its own
/// explicit state — there is no node to load and nothing durable yet.
enum TransientRoot<Key, Value> {
    /// The batch's tree is empty: no root node exists in memory or in
    /// storage. Persisting this state writes the canonical
    /// manifest-carrying empty node (see [`persist_empty_root`]).
    Empty,
    /// The durable root hash, not yet loaded. Persisting an unloaded root
    /// returns this hash verbatim, touching no storage.
    Unloaded(Blake3Hash),
    /// The root loaded and being edited this batch.
    Loaded(TransientNode<Key, Value>),
}

/// The unwrapped root of a [`TransientTree`], exposed to the crate so the
/// hitchhiker tree can take ownership of a finished batch's live spine without
/// serializing it.
pub(crate) enum TransientRootParts<Key, Value> {
    /// The batch left the tree empty (or never touched an empty tree).
    Empty,
    /// The durable root hash of an unedited batch.
    Unloaded(Blake3Hash),
    /// The live transient node the batch edited.
    Loaded(TransientNode<Key, Value>),
}

/// A batch of in-place edits over a tree's [`Node`] spine.
///
/// The edit holds no storage handle: like [`PersistentTree`], it is a root
/// and the [`Reading`] it asks for nodes by, and every method that may read
/// from storage takes the environment it reads through as a parameter.
/// It retains only the in-memory transient spine: nodes it reads are the
/// subject's, asked of the environment each method is given
/// ([`nodes::Read`](crate::nodes::Read)) as the reading says, and the new
/// nodes a batch
/// produces are sealed into a caller-owned [`Delta`] at
/// [`persist`](Self::persist) time, not held here.
pub struct TransientTree<Key, Value, D = Geometric>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    /// The root, mirroring [`PersistentTree`]'s `root: Blake3Hash`: it starts as
    /// the same (possibly null) hash and is loaded lazily into a transient node
    /// only by the first edit that descends into it, so opening neither awaits
    /// nor touches storage.
    root: TransientRoot<Key, Value>,
    /// How the batch asks for the nodes it reads: inherited from the tree
    /// it was opened from ([`PersistentTree::edit`]), and handed to the tree
    /// it persists.
    reading: Reading,
    /// The tree's format header, stamped into every node this batch persists
    /// and read by the boundary coin during reshaping. Every node in a tree
    /// carries the same manifest.
    ///
    /// Known from the start for an empty or already-loaded root. A batch
    /// opened over a stored root by hash ([`new`](Self::new)) leaves it
    /// `None` until the first edit loads that root and adopts the manifest
    /// the root carries, so an edit always runs under the tree's own format
    /// and never under an assumed one.
    manifest: Option<Manifest>,
    distribution: PhantomData<D>,
}

impl<Key, Value, D> TransientTree<Key, Value, D>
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
    /// Creates an edit batch over the tree rooted at `root`, deferring the root
    /// load.
    ///
    /// The root is held as its hash and loaded lazily by the first edit
    /// that descends into it, so this is synchronous and touches no
    /// storage. That load adopts the format [`Manifest`] the root carries,
    /// so the batch edits under the tree's own format with no manifest
    /// supplied here.
    ///
    /// A root stored by a version that recorded the empty tree as the
    /// all-zero hash (see [`LEGACY_EMPTY_ROOT`](crate::LEGACY_EMPTY_ROOT))
    /// names no node to read a format from, and opens as a new empty tree
    /// under [`Manifest::default`].
    ///
    /// The batch reads `subject`'s nodes as demand reads that may hydrate;
    /// one opened from a tree ([`PersistentTree::edit`]) reads as that tree
    /// does.
    pub fn new(subject: Subject, root: Blake3Hash) -> Self {
        Self::new_reading(Reading::new(subject), root)
    }

    /// [`new`](Self::new), asking for nodes as `reading` says.
    pub(crate) fn new_reading(reading: Reading, root: Blake3Hash) -> Self {
        if root.as_bytes() == &crate::LEGACY_EMPTY_ROOT {
            return Self::empty_reading(reading, Manifest::default());
        }
        Self {
            root: TransientRoot::Unloaded(root),
            reading,
            manifest: None,
            distribution: PhantomData,
        }
    }

    /// Creates an edit batch over the EMPTY tree under an explicit format
    /// `manifest` — no root exists to load, in memory or in storage, and
    /// persisting the batch unedited writes the canonical manifest-carrying
    /// empty node (see [`persist_empty_root`]).
    pub fn empty_with_manifest(subject: Subject, manifest: Manifest) -> Self {
        Self::empty_reading(Reading::new(subject), manifest)
    }

    /// [`empty_with_manifest`](Self::empty_with_manifest), asking for nodes
    /// as `reading` says.
    pub(crate) fn empty_reading(reading: Reading, manifest: Manifest) -> Self {
        Self {
            root: TransientRoot::Empty,
            reading,
            manifest: Some(manifest),
            distribution: PhantomData,
        }
    }

    /// Creates an edit batch over the tree rooted at `root` that expects the
    /// tree to be written under `manifest`, deferring the root load.
    ///
    /// Unlike [`new`](Self::new), which adopts whatever format the root
    /// carries, the first edit here checks the root's manifest against the
    /// expected one and fails on a mismatch. For a caller that already knows
    /// the format and wants a tree written under another one refused rather
    /// than edited.
    pub fn with_manifest(subject: Subject, root: Blake3Hash, manifest: Manifest) -> Self {
        // A root stored by a version that recorded the empty tree as the
        // all-zero hash (see `LEGACY_EMPTY_ROOT`) opens as the empty tree.
        if root.as_bytes() == &crate::LEGACY_EMPTY_ROOT {
            return Self::empty_with_manifest(subject, manifest);
        }
        Self {
            root: TransientRoot::Unloaded(root),
            reading: Reading::new(subject),
            manifest: Some(manifest),
            distribution: PhantomData,
        }
    }

    /// Creates an edit batch over an already-loaded transient `node`. Used by the hitchhiker tree to replay leaf-bound ops directly on
    /// its live spine, with no serialization round-trip.
    ///
    /// The caller hands over a live transient node, not a hash, so there is no
    /// persisted root to read a format header back from here: `manifest` must
    /// be the one the spine's nodes carry, which the hitchhiker captures when
    /// it first loads the tree's root, or was opened with when the tree was
    /// empty (see [`HitchhikerTree::persist`](crate::HitchhikerTree::persist)).
    pub(crate) fn from_loaded(
        reading: Reading,
        node: TransientNode<Key, Value>,
        manifest: Manifest,
    ) -> Self {
        Self {
            root: TransientRoot::Loaded(node),
            reading,
            manifest: Some(manifest),
            distribution: PhantomData,
        }
    }

    /// The subject whose nodes this batch reads.
    pub fn subject(&self) -> &Subject {
        &self.reading.subject
    }

    /// How this batch asks for the nodes it reads: as the tree it was
    /// opened from does.
    pub fn reading(&self) -> &Reading {
        &self.reading
    }

    /// [`into_root`](Self::into_root), with the format when it is known.
    pub(crate) fn into_parts(mut self) -> (TransientRootParts<Key, Value>, Option<Manifest>) {
        let manifest = self.manifest.take();
        (self.into_root(), manifest)
    }

    /// Writes `ops` through the buffers of the tree's index nodes, as a
    /// commit's writes are: the entry a key is to hold, or `None` to delete
    /// it, one op per key. They stay in the root's buffer while it has room.
    ///
    /// A buffer that is over its capacity is flushed into the children these
    /// keys route to first, and into another one only while it is still over.
    /// A caller that resolved `ops` against this tree has read the nodes on
    /// those paths, so the flush waits for none.
    ///
    /// An op is not compared with what the tree holds: one that changes
    /// nothing still gives another root.
    pub async fn buffer<Env>(
        self,
        ops: impl IntoIterator<Item = (Key, Option<Value>)>,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let mut ops: Vec<_> = ops
            .into_iter()
            .map(|(key, value)| NoveltyEntry {
                key: key.as_ref().to_vec(),
                op: value.map_or(NoveltyOp::Retract, NoveltyOp::Assert),
            })
            .collect();
        if ops.is_empty() {
            return Ok(self);
        }
        ops.sort_by(|a, b| a.key.cmp(&b.key));
        let along = ops.iter().map(|op| op.key.clone()).collect();
        HitchhikerTree::from_edit(self)
            .write_with(ops, storage, Settle::Along(along))
            .await?
            .into_edit()
    }

    /// Unwraps the batch into its root: the live transient node when one was
    /// loaded (the common case after edits), or the durable root hash when the
    /// batch was never edited or left the tree empty.
    pub(crate) fn into_root(self) -> TransientRootParts<Key, Value> {
        match self.root {
            TransientRoot::Empty => TransientRootParts::Empty,
            TransientRoot::Loaded(node) => TransientRootParts::Loaded(node),
            TransientRoot::Unloaded(hash) => TransientRootParts::Unloaded(hash),
        }
    }

    /// The format this batch edits under. Known from construction for an
    /// empty or loaded root, and from the first [`load`](Self::load) for a
    /// root opened by hash; asking before then is a bug in this module.
    fn format(manifest: &Option<Manifest>) -> Result<Manifest, DialogSearchTreeError> {
        manifest.clone().ok_or_else(|| {
            DialogSearchTreeError::Node(
                "The edit's manifest is read before its root was loaded".into(),
            )
        })
    }

    /// Loads the root into a transient node for editing, returning `None` for an
    /// empty tree (there is no node to load), together with the manifest the
    /// edit runs under.
    ///
    /// A root loaded by hash supplies the manifest: the edit adopts the header
    /// the root carries, so it re-shapes and re-stamps the touched spine under
    /// the tree's own format. Every node of a well-formed tree carries the
    /// root's manifest, so the root's header speaks for the tree. When the
    /// batch was opened expecting a format ([`with_manifest`](Self::with_manifest)),
    /// a root written under another fails loudly instead.
    async fn load<Env>(
        root: TransientRoot<Key, Value>,
        env: &Env,
        reading: &Reading,
        expected: Option<Manifest>,
    ) -> Result<(Option<TransientNode<Key, Value>>, Manifest), DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let known = || {
            expected.clone().ok_or_else(|| {
                DialogSearchTreeError::Node("An edit over no stored root has no manifest".into())
            })
        };
        match root {
            TransientRoot::Empty => Ok((None, known()?)),
            TransientRoot::Loaded(node) => Ok((Some(node), known()?)),
            TransientRoot::Unloaded(hash) => {
                let node: PersistentNode<Key, Value> = reading.node(env, &hash).await?;
                let header = node.manifest()?;
                if let Some(expected) = &expected
                    && &header != expected
                {
                    return Err(DialogSearchTreeError::Node(format!(
                        "Tree manifest mismatch: the root was written under \
                         {header:?} but the edit expects {expected:?}"
                    )));
                }
                // The empty tree's node (see `persist_empty_root`) is a pure
                // format marker: it carries the manifest and nothing else,
                // and it is never edited in place. Loading it yields the same
                // "no root" a null hash yields, so every edit path keeps its
                // structural invariants (a live root is always an index) and
                // the first insert builds the same canonical spine it builds
                // over a fresh tree.
                if node.is_empty()? {
                    return Ok((None, header));
                }
                // The root's left edge is the tree's global leftmost seam,
                // whose separator is the empty string (negative infinity).
                Ok((Some(TransientNode::open(&node, Vec::new())?), header))
            }
        }
    }

    /// Inserts a key/value pair, mutating the transient tree in place.
    pub async fn insert<Env>(
        mut self,
        key: Key,
        value: Value,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let entry = SegmentEntry::from(Entry::new(key, value));
        let (env, reading) = (storage, &self.reading);
        let (loaded, manifest) = Self::load(self.root, env, reading, self.manifest.take()).await?;
        self.manifest = Some(manifest.clone());

        let node = match loaded {
            // The first entry of an empty tree becomes a lone segment wrapped in
            // a single-child index, matching the canonical root invariant that
            // the root is always an index.
            None => Self::seed(entry),
            Some(root) => Edit::Upsert(entry)
                .apply::<Env, D>(root, env, reading, &manifest, &mut Upcoming::none())
                .await?
                .expect("an insert never empties the tree"),
        };
        self.root = TransientRoot::Loaded(node);
        Ok(self)
    }

    /// Applies a batch of buffered ops in order, last write winning per key:
    /// what a run of [`insert`](Self::insert) and [`delete`](Self::delete)
    /// calls does, producing the same tree byte for byte.
    ///
    /// The difference is cost. An op is handed the ops after it, so when
    /// several of them land on the same force-split run the run is merged
    /// once, takes them all, and is re-shaped once, where a call per op
    /// re-checks, merges and re-shapes the whole run for each (see
    /// [`Edit::apply`]).
    pub(crate) async fn replay<Env>(
        mut self,
        ops: Vec<NoveltyEntry<Value>>,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let mut upcoming = Upcoming::new(ops);
        // How many of the next ops land in leaves found to be held.
        let mut held = 0usize;
        loop {
            // The leaves of the ops ahead are opened together. Applied one by
            // one, each op reads its own when its turn comes, and over a
            // remote each of those is a round trip.
            if held == 0 && upcoming.read.is_empty() && upcoming.rest.len() > 1 {
                let ahead = upcoming.unread(OPEN_LOOKAHEAD);
                if self.holds_ahead(ahead, storage) {
                    held = ahead.len();
                } else {
                    upcoming.read_ahead(OPEN_LOOKAHEAD)?;
                    self.open_pending(upcoming.converted(), storage).await;
                }
            }
            held = held.saturating_sub(1);
            let Some(edit) = upcoming.pop_front()? else {
                break;
            };
            self.apply_one(edit, &mut upcoming, storage).await?;
        }
        Ok(self)
    }

    /// Applies one edit of a batch, handing it the edits after it.
    ///
    /// Its own future, rather than inline in [`replay`](Self::replay)'s
    /// loop, so the loop's future holds the queue and this one, not every
    /// local of an edit's path. A write that replays nothing still sets up
    /// the future of a write that could, and a smaller one costs it less. It
    /// borrows the batch, which is large to move in and out for each edit;
    /// an error leaves it without its root, and ends it.
    async fn apply_one<Env>(
        &mut self,
        edit: Edit<Key, Value>,
        ahead: &mut Upcoming<Key, Value>,
        storage: &Env,
    ) -> Result<(), DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let (env, reading) = (storage, &self.reading);
        let root = mem::replace(&mut self.root, TransientRoot::Empty);
        let (loaded, manifest) = Self::load(root, env, reading, self.manifest.take()).await?;
        self.manifest = Some(manifest.clone());
        self.root = match (loaded, edit) {
            // The first entry of an empty tree: the lone segment
            // `insert` seeds.
            (None, Edit::Upsert(entry)) => TransientRoot::Loaded(Self::seed(entry)),
            // Deleting from an empty tree leaves it empty.
            (None, Edit::Delete(_)) => TransientRoot::Empty,
            (Some(root), edit) => match edit
                .apply::<Env, D>(root, env, reading, &manifest, ahead)
                .await?
            {
                Some(node) => TransientRoot::Loaded(node),
                None => TransientRoot::Empty,
            },
        };
        Ok(())
    }

    /// Deletes a key, mutating the transient tree in place. A missing key is a
    /// no-op.
    pub async fn delete<Env>(
        mut self,
        key: &Key,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let (env, reading) = (storage, &self.reading);
        let (loaded, manifest) = Self::load(self.root, env, reading, self.manifest.take()).await?;
        self.manifest = Some(manifest.clone());

        let Some(root) = loaded else {
            // Deleting from an empty tree is a no-op; leave it empty.
            self.root = TransientRoot::Empty;
            return Ok(self);
        };
        let edited = Edit::Delete(key.clone())
            .apply::<Env, D>(root, env, reading, &manifest, &mut Upcoming::none())
            .await?;
        self.root = match edited {
            Some(node) => TransientRoot::Loaded(node),
            // The delete emptied the tree.
            None => TransientRoot::Empty,
        };
        Ok(self)
    }

    /// The root a tree's first entry makes: a lone segment wrapped in a
    /// single-child index, matching the canonical root invariant that the
    /// root is always an index.
    fn seed(entry: SegmentEntry<Key, Value>) -> TransientNode<Key, Value> {
        // The first segment of a tree sits at the global leftmost
        // seam. Its separator is seeded through the distribution's
        // own rule (re-derived over the empty floor) rather than
        // hardcoded: later min-moves refresh it with `reseparate`,
        // and a seed the rule would not itself reproduce makes the
        // tree's bytes depend on edit history. Under the production
        // rule the empty floor is a fixed point, so this IS the
        // empty separator there.
        let separator = D::reseparate(entry.key.as_ref(), &[]);
        TransientNode::Index(TransientIndex {
            children: vec![Node::Transient(TransientNode::Segment(
                TransientSegment::new(vec![entry], separator),
            ))],
            novelty: Novelty::new(),
        })
    }

    /// Whether this tree is empty and unedited — the bulk-load
    /// precondition for [`plant`](Self::plant).
    pub(crate) fn is_unplanted(&self) -> bool {
        matches!(&self.root, TransientRoot::Empty)
    }

    /// Plants a whole batch into an EMPTY tree with one bottom-up build —
    /// the bulk-load fast path. The ops are resolved last-wins per key
    /// (the stable sort keeps a batch's temporal order within a key), the
    /// surviving asserts become the sorted entry list, and the canonical
    /// tree is built directly: [`regroup_entries`] for the leaf level,
    /// then the same per-level grouping loop `seal_root` runs — instead of
    /// one canonical edit per op, which is where a large batch into a
    /// fresh store spends essentially all of its time.
    ///
    /// History independence makes this exact: the canonical form is a
    /// pure function of the surviving fact set, so the bottom-up build
    /// and the per-op replay produce the same bytes (converge_check's
    /// single-commit arm pins exactly this equality against the per-txn
    /// arms). A batch whose surviving set is empty leaves the tree empty.
    pub(crate) async fn plant<Env>(
        mut self,
        mut ops: Vec<NoveltyEntry<Value>>,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        debug_assert!(self.is_unplanted(), "plant requires an empty tree");
        ops.sort_by(|a, b| a.key.cmp(&b.key));

        // Keep only each key's last op; a surviving retract on an empty
        // tree is a no-op and drops out.
        let mut entries: Vec<SegmentEntry<Key, Value>> = Vec::with_capacity(ops.len());
        let mut push = |op: NoveltyEntry<Value>| -> Result<(), DialogSearchTreeError> {
            if let NoveltyOp::Assert(value) = op.op {
                entries.push(Entry::new(Key::try_from_bytes(&op.key)?, value).into());
            }
            Ok(())
        };
        let mut pending: Option<NoveltyEntry<Value>> = None;
        for op in ops {
            match &mut pending {
                Some(previous) if previous.key == op.key => *previous = op,
                Some(previous) => push(std::mem::replace(previous, op))?,
                None => pending = Some(op),
            }
        }
        if let Some(last) = pending {
            push(last)?;
        }
        if entries.is_empty() {
            return Ok(self);
        }

        let manifest = Self::format(&self.manifest)?;
        let (env, reading) = (storage, &self.reading);
        let pieces = regroup_entries::<Key, Value, D>(entries, Vec::new(), &manifest);
        self.root = match seal_root::<Key, Value, D, _>(pieces, 0, &manifest, env, reading).await? {
            Some(node) => TransientRoot::Loaded(node),
            None => TransientRoot::Empty,
        };
        Ok(self)
    }

    /// The separator lists of every level below the root, top-down, for the
    /// canonical-form validator: level `d` holds, in order, the separator of
    /// every node at depth `d + 1`. A fully in-memory tree only (as
    /// [`plant`](Self::plant) leaves it); a [`Node::Persistent`] child errors
    /// rather than silently comparing an unloaded subtree.
    pub(crate) fn level_separators(&self) -> Result<Vec<Vec<Vec<u8>>>, DialogSearchTreeError> {
        let root = match &self.root {
            TransientRoot::Empty | TransientRoot::Unloaded(_) => return Ok(Vec::new()),
            TransientRoot::Loaded(node) => node,
        };
        let mut levels = Vec::new();
        let mut current: Vec<&TransientNode<Key, Value>> = vec![root];
        loop {
            let mut next: Vec<&TransientNode<Key, Value>> = Vec::new();
            let mut separators: Vec<Vec<u8>> = Vec::new();
            for node in &current {
                let TransientNode::Index(index) = node else {
                    continue;
                };
                for child in &index.children {
                    let Node::Transient(child) = child else {
                        return Err(DialogSearchTreeError::Node(
                            "level_separators requires a fully in-memory tree".into(),
                        ));
                    };
                    separators.push(child.separator()?.to_vec());
                    next.push(child);
                }
            }
            if separators.is_empty() {
                break;
            }
            levels.push(separators);
            current = next;
        }
        Ok(levels)
    }

    /// Retrieves the value associated with `key` from the in-flight transient
    /// tree, reading exactly what [`persist`](Self::persist) would produce.
    ///
    /// Untouched subtrees are still [`Node::Persistent`] references and are
    /// fully persistent: a point lookup into one delegates to the same read
    /// path [`PersistentTree::get`] uses. Only the edited
    /// [`Node::Transient`] spine is descended in memory.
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
        self.get_along(key, None, storage).await
    }

    /// [`get`](Self::get) for one of a run of keys in ascending order: those
    /// that end in one stored leaf walk down to it once, and `place` is where
    /// the last one ended.
    async fn get_along<Env>(
        &self,
        key: &Key,
        place: Option<&mut Option<Place<Key, Value>>>,
        storage: &Env,
    ) -> Result<Option<Value>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let mut node = match &self.root {
            TransientRoot::Empty => return Ok(None),
            TransientRoot::Unloaded(hash) => {
                return self.persistent_get(hash, key, place, storage).await;
            }
            TransientRoot::Loaded(node) => node,
        };

        loop {
            match node {
                TransientNode::Index(index) => {
                    // Ops buffered here are newer than anything below: a write
                    // lands in a node's buffer and only reaches a leaf when that
                    // buffer overflows. Resolving them on the way down is what
                    // makes a read of a lifted node agree with a read of the
                    // same node in its stored form. Ops ride the link that
                    // routes them, so the descended link's buffer is the only
                    // one that can cover the key.
                    let at = child_for::<Key, Value>(&index.children, key.as_ref())?;
                    if let Some(op) = index.novelty.resolve::<Key>(at, key.as_ref())? {
                        return Ok(match op {
                            NoveltyOp::Assert(value) => Some(value),
                            NoveltyOp::Retract => None,
                        });
                    }
                    match &index.children[at] {
                        Node::Persistent(link) => {
                            return self.persistent_get(&link.node, key, place, storage).await;
                        }
                        Node::Transient(child) => node = child,
                    }
                }
                TransientNode::Segment(segment) => {
                    return match segment
                        .entries()
                        .binary_search_by(|entry| entry.key.cmp(key))
                    {
                        Ok(at) => Ok(Some(segment.entries()[at].value.clone())),
                        Err(_) => Ok(None),
                    };
                }
            }
        }
    }

    /// Delegates a point lookup over a fully persistent subtree rooted at
    /// `hash` to [`PersistentTree::get`], so the transient read of an untouched
    /// subtree is byte-for-byte the persistent read.
    async fn persistent_get<Env>(
        &self,
        hash: &Blake3Hash,
        key: &Key,
        place: Option<&mut Option<Place<Key, Value>>>,
        storage: &Env,
    ) -> Result<Option<Value>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let subtree: PersistentTree<Key, Value, D> =
            PersistentTree::seal(self.reading.clone(), hash.clone());
        match place {
            Some(place) => subtree.get_along(key, place, storage).await,
            None => subtree.get(key, storage).await,
        }
    }

    /// Streams the entries of the in-flight transient tree whose keys fall in
    /// `range`, in ascending key order, reading exactly what
    /// [`persist`](Self::persist) would produce.
    ///
    /// Untouched subtrees are still [`Node::Persistent`] references and are
    /// fully persistent: each streams through the same [`TreeWalker`] path
    /// [`PersistentTree::stream_range`] uses. Only the edited
    /// [`Node::Transient`] spine is traversed in memory.
    ///
    /// The ops the spine's index nodes buffer are merged over what the
    /// leaves and subtrees below them hold, as [`get`](Self::get) resolves
    /// them for one key: a write lands in a node's buffer and reaches a leaf
    /// only when the buffer overflows, so a scan blind to the buffers would
    /// read an entry a buffered op has replaced or retracted, and miss one
    /// it has added. For any key the op nearest the root is the newest.
    pub fn stream_range<R, Env>(
        &self,
        range: R,
        storage: &Env,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        // The winning buffered op per key across the spine, in key order,
        // collected up front so the stream borrows nothing from `self`. A
        // malformed sealed buffer surfaces as the stream's first item.
        let mut pending: Vec<NoveltyEntry<Value>> = Vec::new();
        let collected: Result<(), DialogSearchTreeError> = match &self.root {
            TransientRoot::Loaded(node) => {
                crate::hitchhiker::collect_novelty_in_range::<Key, Value, _>(
                    node,
                    &bounds,
                    &mut pending,
                )
                .map(|_| {
                    // Pushed root-most first and sorted stably, so the first
                    // op for a key is the newest.
                    pending.sort_by(|left, right| left.key.cmp(&right.key));
                    pending.dedup_by(|later, earlier| later.key == earlier.key);
                })
            }
            TransientRoot::Empty | TransientRoot::Unloaded(_) => Ok(()),
        };
        let base = self.stored_range(bounds, storage);
        try_stream! {
            futures_util::pin_mut!(base);
            collected?;
            let mut buffered = pending.into_iter().peekable();
            let mut stored = base.next().await.transpose()?;
            loop {
                // Whichever side is next in key order; on a shared key the
                // buffered op wins and the stored entry is dropped.
                let take_buffered = match (buffered.peek(), &stored) {
                    (None, _) => false,
                    (Some(_), None) => true,
                    (Some(op), Some(entry)) => op.key.as_slice() <= entry.key.as_ref(),
                };
                if take_buffered {
                    let op = buffered.next().expect("peeked");
                    if stored
                        .as_ref()
                        .is_some_and(|entry| entry.key.as_ref() == op.key.as_slice())
                    {
                        stored = base.next().await.transpose()?;
                    }
                    if let NoveltyOp::Assert(value) = op.op {
                        yield Entry::new(Key::try_from_bytes(&op.key)?, value);
                    }
                } else {
                    match stored.take() {
                        Some(entry) => {
                            yield entry;
                            stored = base.next().await.transpose()?;
                        }
                        None => break,
                    }
                }
            }
        }
    }

    /// The entries the spine's leaves and untouched subtrees hold in
    /// `range`, blind to the ops its index nodes buffer: what
    /// [`stream_range`](Self::stream_range) merges those ops over.
    fn stored_range<R, Env>(
        &self,
        range: R,
        storage: &Env,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        // The transient spine borrows `self`, but the returned stream must own
        // everything it touches. Snapshot the spine into an owned plan of steps
        // (persistent subtree hashes to stream, transient leaf entries to
        // yield), in ascending key order, before building the stream.
        // Persistent subtrees stay as hashes, so the snapshot copies no
        // untouched node.

        // Snapshot the range bounds to owned, cloneable form: the walker
        // consumes a range per persistent subtree, and the transient leaves are
        // filtered with the same bounds, so a borrow of the caller's range
        // cannot outlive this method.
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());

        // One walk of the loaded spine builds the plan and gathers the writes
        // its indexes buffer, root-most first. A decode error (a malformed
        // sealed buffer) is carried into the stream as its first item.
        let mut pending = Vec::new();
        let mut collected = Ok(());
        let plan = match &self.root {
            TransientRoot::Empty => Vec::new(),
            TransientRoot::Unloaded(hash) => vec![StreamStep::Persistent(hash.clone())],
            TransientRoot::Loaded(node) => {
                let mut plan = Vec::new();
                collected = collect_stream_plan(node, &bounds, &mut plan, &mut pending);
                crate::hitchhiker::winning_novelty(&mut pending);
                plan
            }
        };

        let (env, reading) = (storage, &self.reading);
        let stored = try_stream! {
            for step in plan {
                match step {
                    StreamStep::Persistent(hash) => {
                        let inner = TreeWalker::<Key, Value>::new(Some(hash))
                            .stream(bounds.clone(), env, reading.clone());
                        futures_util::pin_mut!(inner);
                        while let Some(entry) = inner.next().await {
                            yield entry?;
                        }
                    }
                    StreamStep::Entry(entry) => {
                        if bounds.contains(&entry.key) {
                            yield entry;
                        }
                    }
                }
            }
        };

        // Writes a hitchhiker tree left buffered in the spine's indexes are
        // newer than anything beneath them: `get` and the persisted tree's
        // scan resolve them, so this does too.
        crate::hitchhiker::overlay_buffered(stored, collected.map(|()| pending))
    }

    /// Serializes the edited tree bottom-up into `delta`, as the nodes it
    /// seals, and returns it as a [`PersistentTree`]. The nodes are the
    /// environment's to store and keep ([`nodes::Write`](crate::nodes::Write));
    /// until then a reader reaches them through whatever stages the delta.
    ///
    /// A batch that leaves the tree EMPTY persists to the canonical
    /// zero-entry node (the manifest with no entries — see
    /// [`persist_empty_root`]), under every manifest alike: the format must
    /// survive emptiness, or the next session over the tree would silently
    /// continue under the defaults. The null hash is never a persisted
    /// form; it only ever names a tree that does not exist yet.
    ///
    /// The caller owns `delta`: it is the batch's output, an accumulator the
    /// caller may aggregate across many persists and flush on its own schedule.
    /// Only nodes this batch created are added; untouched subtrees stay in
    /// storage and are never re-serialized.
    pub fn persist(
        self,
        delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
    ) -> Result<PersistentTree<Key, Value, D>, DialogSearchTreeError> {
        let root = match self.root {
            // The empty tree's persisted form: the canonical
            // manifest-carrying zero-entry node.
            TransientRoot::Empty => {
                persist_empty_root::<Key, Value>(&Self::format(&self.manifest)?, delta)?
                    .hash()
                    .clone()
            }
            // An untouched root was never loaded; its hash is already
            // durable and is returned verbatim, touching no storage.
            TransientRoot::Unloaded(hash) => hash,
            TransientRoot::Loaded(transient) => transient
                .persist(delta, &Self::format(&self.manifest)?)?
                .hash()
                .clone(),
        };

        Ok(PersistentTree::seal(self.reading, root))
    }

    /// Integrates a differential into this edit batch with deterministic
    /// last-write-wins conflict resolution, returning the edited batch.
    ///
    /// Each change is resolved against the batch's own in-flight writes (read
    /// via [`get`](Self::get)), so changes later in the stream see the effect of
    /// earlier ones:
    ///
    /// - **Add**: if the key exists with a different value, the value whose
    ///   blake3 hash (over its serialized rkyv form) is higher wins.
    /// - **Remove**: only removes when the exact entry (key and value) is
    ///   present, so a concurrent update is not clobbered by a stale removal.
    ///
    /// What the changes come to is written through the buffers of the tree's
    /// index nodes, as a commit's writes are ([`HitchhikerTree`]), once the
    /// last of them is resolved: a few changes rewrite the root, and more of
    /// them the leaves a full buffer flushes into. A flush goes into the
    /// nodes the changes were resolved against, which are read by then, and
    /// into another one only where a buffer is still over its capacity.
    /// Changes that come to nothing leave the tree as it was, root included.
    ///
    /// Atomicity is the caller's: on error the batch is dropped and never
    /// persisted, leaving the original tree untouched. The caller seals a
    /// successful integration with [`persist`](Self::persist).
    pub async fn integrate<Env, Changes>(
        self,
        changes: Changes,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Changes: Differential<Key, Value>,
        Value: PartialEq,
    {
        futures_util::pin_mut!(changes);
        let (window, mut late) = (Window::default(), VecDeque::new());
        let mut resolved = Resolved::default();
        self.apply(window, &mut late, changes, &mut resolved, storage)
            .await?;
        self.write_resolved(resolved, storage).await
    }

    /// Integrates the changes of `first` and then those of `second`, as
    /// [`integrate`](Self::integrate) does those of the two chained.
    ///
    /// Where `first` has to be waited for, the first window of `second` is
    /// taken meanwhile, and the nodes its changes land in are opened: they
    /// depend on nothing `first` brings. They are the ones the changes read
    /// when their turn comes, so no other node is read for it, and what
    /// `first` waits for and what `second` lands in share their round trips.
    /// Where nothing is waited for, `second` is not touched before its turn.
    pub async fn integrate_in_turn<Env, First, Second>(
        self,
        first: First,
        second: Second,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        First: Differential<Key, Value>,
        Second: Differential<Key, Value>,
        Value: PartialEq,
    {
        // Either may end with the first window, and is asked again then.
        let (first, second) = (first.fuse(), second.fuse());
        futures_util::pin_mut!(first, second);
        let (mut window, mut late) = (Window::default(), VecDeque::new());
        let begun = AtomicBool::new(false);
        let ahead = {
            let opening = self.open_window(&mut window, &mut late, first.as_mut(), storage);
            let ahead = async {
                begun.store(true, Ordering::Relaxed);
                let (mut window, mut late) = (Window::default(), VecDeque::new());
                self.open_window(&mut window, &mut late, second.as_mut(), storage)
                    .await?;
                Ok::<_, DialogSearchTreeError>(window)
            };
            futures_util::pin_mut!(opening, ahead);
            // The first is polled first, so the other begins as that waits.
            match select(opening, ahead).await {
                Either::Left((opened, ahead)) => {
                    opened?;
                    match begun.load(Ordering::Relaxed) {
                        true => Some(ahead.await),
                        false => None,
                    }
                }
                Either::Right((ahead, opening)) => {
                    opening.await?;
                    Some(ahead)
                }
            }
        };
        let mut resolved = Resolved::default();
        let Some(ahead) = ahead else {
            // `first` ended within its window, so `second` joins it.
            if window.ended {
                self.extend_window(&mut window, &mut late, second.as_mut(), storage)
                    .await?;
            }
            window.ended = false;
            let changes = first.chain(second);
            self.apply(window, &mut late, pin!(changes), &mut resolved, storage)
                .await?;
            return self.write_resolved(resolved, storage).await;
        };
        self.apply(window, &mut late, first, &mut resolved, storage)
            .await?;
        self.apply(ahead?, &mut late, second, &mut resolved, storage)
            .await?;
        self.write_resolved(resolved, storage).await
    }

    /// Resolve the changes of `window`, whose nodes are open, and then those
    /// of `changes`, a window at a time, into `resolved`: each against what
    /// the ones before it came to, and against this tree where none of them
    /// was at its key. `late` is empty, and kept from one opening to the
    /// next for the room it holds, as the window is.
    async fn apply<Env, Changes>(
        &self,
        mut window: Window<Key, Value>,
        late: &mut VecDeque<Change<Key, Value>>,
        mut changes: Pin<&mut Changes>,
        resolved: &mut Resolved<Key, Value>,
        storage: &Env,
    ) -> Result<(), DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Changes: Stream<Item = Result<Change<Key, Value>, DialogSearchTreeError>>,
        Value: PartialEq,
    {
        // The changes come in key order, so many in a row land in one leaf.
        let mut place = None;
        loop {
            // The next window opens when every change of the last one has
            // been applied.
            if window.changes.is_empty() && !window.ended {
                self.open_window(&mut window, late, changes.as_mut(), storage)
                    .await?;
            }
            let Some(change) = window.changes.pop_front() else {
                break;
            };

            if let Some(slot) = resolved.get_mut(change.key()) {
                slot.now = resulting(slot.now.take(), change)?.1;
                continue;
            }
            // Most changes of a merge can be ones the tree has already. Those
            // are not kept: the tree goes on answering for their keys.
            let stored = self.get_along(change.key(), Some(&mut place), storage);
            let stored = stored.await?;
            let told = match &change {
                Change::Add(entry) => stored.as_ref() == Some(&entry.value),
                Change::Remove(entry) => stored.as_ref() != Some(&entry.value),
            };
            if told {
                continue;
            }
            let (key, now) = resulting(stored.clone(), change)?;
            if now != stored {
                resolved.insert(key, Slot { stored, now });
            }
        }
        Ok(())
    }

    /// Writes what the changes of a batch came to through the buffers.
    async fn write_resolved<Env>(
        self,
        resolved: Resolved<Key, Value>,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Value: PartialEq,
    {
        let ops = resolved
            .into_iter()
            .filter(|(_, slot)| slot.now != slot.stored)
            .map(|(key, slot)| (key, slot.now));
        self.buffer(ops, storage).await
    }

    /// Fill `window`, which is empty, from `changes`, and open it ahead of
    /// applying it: the nodes its descents are about to read go out together,
    /// rather than one round trip at a time as each change reaches its own.
    /// Which of them are already in memory is the environment's business, so
    /// every window is opened; a node the environment holds answers at once.
    ///
    /// The changes may have to be read for as well, as those of a comparison
    /// of two trees are. The nodes of the changes that are here when that
    /// first waits are asked for at once, beside the reads it waits for, and
    /// neither waits for the other. What comes later is gathered in `late`,
    /// empty before and after.
    async fn open_window<Env, Changes>(
        &self,
        window: &mut Window<Key, Value>,
        late: &mut VecDeque<Change<Key, Value>>,
        changes: Pin<&mut Changes>,
        storage: &Env,
    ) -> Result<(), DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Changes: Stream<Item = Result<Change<Key, Value>, DialogSearchTreeError>>,
    {
        window.reset();
        self.extend_window(window, late, changes, storage).await
    }

    /// Add to `window` from `changes` until it is full or they end, and open
    /// it for what is added, as [`open_window`](Self::open_window) does for
    /// the whole.
    async fn extend_window<Env, Changes>(
        &self,
        window: &mut Window<Key, Value>,
        late: &mut VecDeque<Change<Key, Value>>,
        mut changes: Pin<&mut Changes>,
        storage: &Env,
    ) -> Result<(), DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Changes: Stream<Item = Result<Change<Key, Value>, DialogSearchTreeError>>,
    {
        window.ended = false;
        let open = window.changes.len();
        let whole = loop {
            if window.is_full() {
                break true;
            }
            match poll!(changes.next()) {
                Poll::Ready(Some(change)) => self.admit(window, change?),
                Poll::Ready(None) => {
                    window.ended = true;
                    break true;
                }
                Poll::Pending => break false,
            }
        };
        if whole {
            self.open_pending(window.changes.range(open..), storage)
                .await;
            return Ok(());
        }

        let mut rest = window.continued(mem::take(late));
        let rest = async {
            self.fill(&mut rest, changes).await?;
            self.open_pending(rest.changes.iter(), storage).await;
            Ok::<_, DialogSearchTreeError>(rest)
        };
        let opening = self.open_pending(window.changes.range(open..), storage);
        let (rest, ()) = join(rest, opening).await;
        *late = window.join(rest?);
        Ok(())
    }

    /// Take `changes` into `window` until it is full or they end.
    async fn fill<Changes>(
        &self,
        window: &mut Window<Key, Value>,
        mut changes: Pin<&mut Changes>,
    ) -> Result<(), DialogSearchTreeError>
    where
        Changes: Stream<Item = Result<Change<Key, Value>, DialogSearchTreeError>>,
    {
        while !window.is_full() {
            match changes.next().await {
                Some(change) => self.admit(window, change?),
                None => {
                    window.ended = true;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Add `change` to `window`, with the stored node its path stops at.
    /// Nothing is applied while a window fills, so the stops stay valid.
    fn admit(&self, window: &mut Window<Key, Value>, change: Change<Key, Value>) {
        if let Some((stop, _)) = self.handed_over(change.key().as_ref()) {
            window.stop_at(stop);
        }
        window.changes.push_back(change);
    }

    /// Open the nodes the pending changes' descents are about to read,
    /// each as soon as the read that names it lands.
    ///
    /// An integration walks its tree in key order, and a change whose next
    /// node is still held by reference reads it right there -- so a merge
    /// reads what it needs strictly one at a time, one round trip each, with
    /// nothing else in flight. That is the serial block loading a first sync
    /// shows (#492).
    ///
    /// Routing through the transient spine is pure (`child_for` reads no
    /// storage), so every pending change's path is followed through the
    /// spine to the first stored node on it, and those nodes are read
    /// together. The reads form a continuation queue rather than levels: the
    /// node each path stops at is queued in change order, every queued node
    /// is in flight at once, and when one lands the paths that stopped at it
    /// are routed through it and their next nodes queued behind whatever is
    /// already waiting. A path drills down as fast as its own reads return;
    /// it never waits for a sibling's. A level-by-level walk paid a barrier
    /// per level -- the whole level's slowest read before any path could take
    /// its next step -- which over a capped transport is a round trip of idle
    /// slots per level.
    ///
    /// Which nodes are already in memory is the environment's business, not
    /// this pass's: a read of a node the environment holds answers at once,
    /// so a warm window costs reads that hit and nothing crosses the wire
    /// for it. It reads nothing a descent would not have read: a node no
    /// pending change routes to is never touched, and one named by many
    /// changes is read once. The set of blocks an integration reads is
    /// therefore unchanged -- only when they are read -- so partial
    /// replication is preserved exactly. Each path is followed at most
    /// `OPEN_LEVELS` nodes deep per opening. The caller decides how many
    /// changes it hands over: enough that they name `OPEN_WIDTH` stored
    /// nodes, or all of them when the stream is short.
    ///
    /// Under byte pacing a change that adds or removes a key in a piece of a
    /// force-split run reads every other piece of the run, to check where its
    /// cuts fall (see [`forced_run_quiet`]) or to merge it. So once the leaf
    /// a path ends in shows that its change does, the pieces beside it are
    /// queued too: the runs of changes that lie apart are read together and
    /// not one after another.
    ///
    /// Advisory: the reads are the environment's ordinary node reads, so an
    /// environment that keeps nodes has them when the `lift` that follows
    /// asks, and anything missing or failing is read again by the descent
    /// that needs it, which still owns the error and the missing-block
    /// policy. A path whose read did not land stops opening there.
    ///
    /// The pass meters nothing out: every queued node is one a descent is
    /// about to read, bounded by the lookahead and the fanout, and how
    /// many may cross the wire together, and which first, is the
    /// hydration scheduler's decision per remote site
    /// (`dialog_common::Scheduler`), where a demand read goes ahead of
    /// this pass and a node still queued is dropped for free if the pass
    /// is abandoned.
    async fn open_pending<'changes, Env, Change>(
        &self,
        changes: impl Iterator<Item = &'changes Change>,
        storage: &Env,
    ) where
        Change: Lands<Key> + 'changes,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let (env, reading) = (storage, &self.reading);
        let changes: Vec<&Change> = changes.collect();
        if changes.is_empty() {
            return;
        }

        // The paths (by position in `changes`) stopped at each node not yet
        // read, and the nodes waiting for a slot, in the order the paths
        // asked for them. A node is queued once however many paths stop
        // at it; the entry outlives the read so a path arriving while it
        // is in flight joins it instead of queueing it again.
        let mut stopped: HashMap<Blake3Hash, Stop<'_, Key, Value>> = HashMap::new();
        let mut queue: VecDeque<Blake3Hash> = VecDeque::new();
        let mut depth = vec![0usize; changes.len()];
        // The pieces of runs asked for, so that each is once, however many
        // changes land in its run.
        let mut pieces: HashSet<Blake3Hash> = HashSet::new();
        for (at, change) in changes.iter().enumerate() {
            let Some((hash, above)) = self.handed_over(change.lands_on().as_ref()) else {
                continue;
            };
            let stop = stopped.entry(hash.clone()).or_insert_with(|| {
                queue.push_back(hash.clone());
                Stop::below(above)
            });
            stop.paths.push(at);
        }

        // `FuturesUnordered` polls every read it holds when it is polled,
        // so on wasm -- where the request is issued BY the poll -- every
        // queued read is on the wire at once, never one at a time. A read
        // that fails or finds nothing is left to the descent that needs
        // the node, which owns the error and the missing-block policy.
        let mut reads = FuturesUnordered::new();
        loop {
            while let Some(hash) = queue.pop_front() {
                reads.push(async move {
                    let node = reading.read(&hash).perform(env).await.ok().flatten();
                    (hash, node)
                });
            }
            let Some((hash, node)) = reads.next().await else {
                break;
            };
            let Some(Stop { paths, above }) = stopped.remove(&hash) else {
                continue;
            };
            // Nothing landed (missing or failing block): the paths that
            // stopped here stop for good, and their descents will report
            // it. Re-following them would name this node again and spin.
            let Some(node) = node else {
                continue;
            };
            // A leaf ends every path that reached it: the descent reads
            // nothing more there but the rest of the run it is a piece of,
            // for a change that adds or removes a key.
            let index = match node.body() {
                crate::NodeBody::Index(index) => index,
                crate::NodeBody::Segment(_) => {
                    if pieces.contains(&hash) {
                        continue;
                    }
                    let beside = above.stored_pieces_beside(self.manifest.as_ref());
                    if beside.is_empty() {
                        continue;
                    }
                    // The decode that applying these changes looks their keys
                    // up in, so a leaf is decoded once however many end here.
                    let Ok(keys) = node.memoized_keys() else {
                        continue;
                    };
                    let reshapes = |at: &usize| {
                        let held = keys.binary_search(changes[*at].lands_on().as_ref());
                        held.is_some() != changes[*at].adds()
                    };
                    if paths.iter().any(reshapes) {
                        pieces.insert(hash);
                        for piece in beside {
                            // One a path stopped at is being read already.
                            if pieces.insert(piece.clone()) && !stopped.contains_key(&piece) {
                                queue.push_back(piece);
                            }
                        }
                    }
                    continue;
                }
            };
            for at in paths {
                depth[at] += 1;
                if depth[at] >= OPEN_LEVELS {
                    continue;
                }
                let Ok(child) = index.route(changes[at].lands_on().as_ref()) else {
                    continue;
                };
                let Ok(next) = index.hash_at(child) else {
                    continue;
                };
                if pieces.contains(next) {
                    continue;
                }
                let stop = stopped.entry(next.clone()).or_insert_with(|| {
                    queue.push_back(next.clone());
                    Stop::below(Above::Stored(node.clone(), child))
                });
                stop.paths.push(at);
            }
        }
    }

    /// Whether the environment has every node at hand that
    /// [`open_pending`](Self::open_pending) would read for `ops`, so that
    /// opening them together saves no wait. It walks the same paths, and stops
    /// at the first node that would be waited for. Most writes land in leaves
    /// that are held, and this is all that looking ahead costs them: no op is
    /// turned into an edit before its turn.
    fn holds_ahead<Env>(&self, ops: &[NoveltyEntry<Value>], storage: &Env) -> bool
    where
        Env: Provider<Read<PersistentNode<Key, Value>>> + ConditionalSync,
    {
        #[cfg(test)]
        looked_ahead::at(ops.len());
        let held = |hash: &Blake3Hash| match self.reading.read(hash).perform(storage).into_now() {
            Ok(Ok(node)) => node,
            _ => None,
        };
        // The nodes the last path went through: the next one mostly goes
        // through them too.
        let mut passed: [Option<PersistentNode<Key, Value>>; OPEN_LEVELS] = Default::default();
        // The leaf the last path ended in, and the pieces beside it that are
        // not known to be held.
        let mut run: Option<(Blake3Hash, Vec<Blake3Hash>)> = None;
        // Where the last path left the spine: the next one mostly does there
        // too. And whether that is a leaf with nothing more to ask about.
        let mut exit: Option<Exit<'_, Key, Value>> = None;
        let mut settled = false;
        for op in ops {
            let exit = match &mut exit {
                Some(exit) if exit.takes(&op.key) => exit,
                exit => {
                    settled = false;
                    exit.insert(self.exit(&op.key))
                }
            };
            if settled {
                continue;
            }
            let Some(first) = exit.stored() else {
                // In memory, or nowhere: there is nothing to read.
                settled = true;
                continue;
            };
            let spine = &exit.above;
            let mut stored = None;
            let mut next = Blake3Hash::clone(first);
            for passed in &mut passed {
                let node = match passed {
                    Some(node) if node.hash() == &next => node,
                    passed => match held(&next) {
                        Some(node) => passed.insert(node),
                        None => return false,
                    },
                };
                let index = match node.body() {
                    crate::NodeBody::Index(index) => index,
                    crate::NodeBody::Segment(_) => {
                        if run.as_ref().is_none_or(|(leaf, _)| leaf != &next) {
                            let above = stored.as_ref().unwrap_or(spine);
                            let beside = above.stored_pieces_beside(self.manifest.as_ref());
                            run = Some((next, beside));
                        }
                        settled = stored.is_none()
                            && run.as_ref().is_some_and(|(_, beside)| beside.is_empty());
                        // Read only for a change that reshapes the leaf.
                        let adds = matches!(op.op, NoveltyOp::Assert(_));
                        if let Some((_, beside)) = run.as_mut().filter(|run| !run.1.is_empty())
                            && let Ok(keys) = node.memoized_keys()
                            && keys.binary_search(&op.key).is_some() != adds
                            && beside.drain(..).any(|piece| held(&piece).is_none())
                        {
                            return false;
                        }
                        break;
                    }
                };
                let Ok(child) = index.route(&op.key) else {
                    break;
                };
                let Ok(hash) = index.hash_at(child) else {
                    break;
                };
                next = hash.clone();
                stored = Some(Above::Stored(node.clone(), child));
            }
        }
        true
    }

    /// The first stored node on `key`'s descent: where the transient spine
    /// hands the path to the environment. `None` when the spine reaches a
    /// leaf, so the descent reads nothing. With it, the index of the spine that
    /// hands the path over.
    ///
    /// Follows exactly the route an edit takes through the spine
    /// (`child_for`) and reads no storage, so it can never name a node the
    /// descent would not read.
    fn handed_over(&self, key: &[u8]) -> Option<(&Blake3Hash, Above<'_, Key, Value>)> {
        let exit = self.exit(key);
        Some((exit.stored()?, exit.above))
    }

    /// Where the descent of `key` leaves the indexes held in memory.
    fn exit(&self, key: &[u8]) -> Exit<'_, Key, Value> {
        let mut exit = Exit {
            root: None,
            above: Above::Nothing,
            from: None,
            to: None,
        };
        let mut node = match &self.root {
            // An empty tree has no node to descend into.
            TransientRoot::Empty => return exit,
            TransientRoot::Unloaded(hash) => {
                exit.root = Some(hash);
                return exit;
            }
            TransientRoot::Loaded(node) => node,
        };
        // An in-memory leaf: the edit descends no further.
        while let TransientNode::Index(index) = node {
            let children = index.children.as_slice();
            let Ok(at) = child_for::<Key, Value>(children, key) else {
                exit.above = Above::Nothing;
                break;
            };
            let edge = |at: usize| children.get(at).and_then(|child| child.separator().ok());
            if at > 0 {
                exit.from = edge(at);
            }
            exit.to = edge(at + 1).or(exit.to);
            exit.above = Above::Spine(children, at);
            match &children[at] {
                Node::Persistent(_) => break,
                Node::Transient(child) => node = child,
            }
        }
        exit
    }

    /// Builds a tree whose content is the concatenation of `pieces`, reusing
    /// the interior of every [`Piece::Range`] structurally.
    ///
    /// Pieces must be given in ascending, non-overlapping key order: every key
    /// a piece contributes must sort strictly after every key of the pieces
    /// before it. The result is canonical: [`persist`](Self::persist)ing it
    /// yields the same root, byte for byte, as building a tree from scratch
    /// over the union of the pieces' entries.
    ///
    /// Every range's source is a tree of `subject`'s, whose nodes the
    /// stitched tree reads.
    ///
    /// Reads are bounded by the piece seams. Carving a range loads the nodes
    /// on the two spines covering its bounds, and joining two adjacent
    /// pieces loads their facing edge spines. Under byte pacing
    /// (`max_segment` non-zero) a frame heavier than the frame ceiling, and
    /// a vetoed stretch heavier than `max_segment`, is split into pieces at
    /// cuts that depend on the whole frame or stretch, so a seam or a
    /// trimmed edge that cuts into one can move every one of its cuts: the
    /// stitch then also loads its other pieces, the siblings joined to a
    /// spine node by forced seams, and re-cuts it whole. Where the cut that
    /// closes a vetoed stretch dissolves because a seam or a trim changed
    /// the stretch, the leaf after it is loaded too. Without byte pacing,
    /// or where no split frame or stretch touches a spine, nothing else is
    /// loaded.
    /// Interior nodes of a range stay [`Node::Persistent`] links, are never
    /// fetched, and are re-emitted verbatim at persist time, so the persist
    /// delta scales with the seams (and the split frames on them), not the
    /// entry count.
    pub async fn stitch<Env>(
        subject: &Subject,
        pieces: Vec<Piece<'_, Key, Value, D>>,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let reading = Reading::new(subject.clone());
        let (env, reading) = (storage, &reading);

        // The stitched tree keeps its sources' format, read from the first
        // source's root (an unpersisted empty source knows the format it was
        // created under). Sources written under different formats are
        // stitched anyway, under the first one's: subtrees grafted from the
        // others keep their own headers and the seams are regrouped under the
        // first's parameters, which can leave the result shaped differently
        // from either side's canonical form — extra work when replicas
        // compare, never lost data — rather than failing the stitch. A
        // stitch of nothing but loose entries has no source to inherit from:
        // it builds a new tree, under the format a new tree takes
        // (`Manifest::default`).
        let mut manifest: Option<Manifest> = None;
        for piece in &pieces {
            if let Piece::Range { source, .. } = piece {
                manifest = Some(match source.stored_root() {
                    Some(root) => {
                        let node: PersistentNode<Key, Value> = reading.node(env, root).await?;
                        node.manifest()?
                    }
                    None => source.manifest(storage).await?,
                });
                break;
            }
        }
        let manifest = manifest.unwrap_or_default();

        // Carve every piece into a part: a subtree of known height whose
        // interior children are still persistent links. A part also remembers
        // its source root when carving left the source untouched, enabling the
        // single-piece fast path below.
        let mut parts: Vec<StitchPart<Key, Value>> = Vec::new();
        // Writes buffered for a range that holds no stored entry: the carve
        // has no node of that range to leave them on, so they wait here for
        // a part to hold them.
        let mut stray: Vec<NoveltyEntry<Value>> = Vec::new();
        for piece in pieces {
            match piece {
                Piece::Range { source, range } => {
                    // An unpersisted empty source has no node to carve and
                    // contributes nothing to the stitch.
                    let Some(root) = source.stored_root() else {
                        continue;
                    };
                    if let Some((node, height, trim, trimmed)) = carve::<Key, Value, D, Env>(
                        root.clone(),
                        &range,
                        &manifest,
                        &mut stray,
                        env,
                        reading,
                    )
                    .await?
                    {
                        let whole = match trim {
                            Trim::Unchanged => Some(root.clone()),
                            _ => None,
                        };
                        parts.push((node, height, whole, trimmed));
                    }
                }
                Piece::Entries(entries) => {
                    if !entries.is_empty() {
                        let entries = entries.into_iter().map(SegmentEntry::from).collect();
                        let run = regroup_entries::<Key, Value, D>(entries, Vec::new(), &manifest);
                        parts.push((
                            TransientNode::Index(TransientIndex {
                                children: run,
                                novelty: Novelty::new(),
                            }),
                            1,
                            None,
                            Trimmed::default(),
                        ));
                    }
                }
            }
            // Stray writes stay buffered, on the root of the nearest part
            // before their range, or of the first part when none precedes
            // it. A root's buffer covers every key routed through it, the
            // keys past its last entry and before its first included, and
            // each join routes it again over the joined run. The part is no
            // longer its whole source.
            if !stray.is_empty()
                && let Some((node, _, whole, _)) = parts.last_mut()
            {
                let index = node.as_index_mut()?;
                let bounds = link_bounds(&index.children)?;
                index
                    .novelty
                    .route::<Key>(&bounds, std::mem::take(&mut stray))?;
                *whole = None;
            }
        }
        // No part holds a stored entry, so nothing can carry a buffer: the
        // stray writes are the whole tree. The last op for each key decides
        // it, a retraction leaves nothing, and what is asserted is built as
        // loose entries are.
        if !stray.is_empty() {
            let mut latest: BTreeMap<Vec<u8>, NoveltyOp<Value>> = BTreeMap::new();
            for entry in stray {
                latest.insert(entry.key, entry.op);
            }
            let mut entries = Vec::new();
            for (key, op) in latest {
                if let NoveltyOp::Assert(value) = op {
                    entries.push(SegmentEntry::from(Entry {
                        key: Key::try_from_bytes(&key)?,
                        value,
                    }));
                }
            }
            if !entries.is_empty() {
                let run = regroup_entries::<Key, Value, D>(entries, Vec::new(), &manifest);
                parts.push((
                    TransientNode::Index(TransientIndex {
                        children: run,
                        novelty: Novelty::new(),
                    }),
                    1,
                    None,
                    Trimmed::default(),
                ));
            }
        }

        // A single piece covering its whole source IS that source: hand its
        // root back by hash so persisting writes nothing at all. The result
        // carries the source's manifest, not the default — a later edit of
        // the stitched tree must run under the format its nodes were
        // written with.
        if let [(_, _, Some(root), _)] = parts.as_slice() {
            return Ok(TransientTree::with_manifest(
                subject.clone(),
                root.clone(),
                manifest,
            ));
        }

        // A canonical tree opens its leftmost seam at the empty separator
        // (negative infinity), and every index level derives its left edge
        // from its leftmost segment. A start-trimmed carve leaves the
        // surviving leftmost segment carrying the separator its parent link
        // held in the SOURCE tree (derived from a left neighbor the trim
        // dropped), and nothing downstream recomputes it — joins re-cut only
        // right-hand seams — so the stale string would propagate into every
        // leftmost link of the persisted result and break the byte-for-byte
        // canonicality the stitch promises. Re-floor the first part's left
        // edge; untouched whole-source parts are already canonical.
        if let Some((node, _, whole, _)) = parts.first_mut()
            && whole.is_none()
        {
            refloor_leftmost(node, env, reading).await?;
        }

        // Under byte pacing an outer edge the carve cut into can leave forced
        // cuts placed for content the trim dropped: the ceiling's in a split
        // index or leaf frame (placed from a start the trim moved, or for a
        // weight it took away), the backstop's in a vetoed stretch. No join
        // re-cuts an outer edge, so re-cut it here: the first part's left
        // edge when its start was trimmed, the last part's right edge when
        // its end was. The left edge is re-cut after the re-floor, which
        // changes its first link's weight.
        if manifest.max_segment > 0 && !parts.is_empty() {
            if parts[0].2.is_none() && parts[0].3.start {
                let (node, height, _, trimmed) = &mut parts[0];
                lift_edge_frames::<Key, Value, D, Env>(node, true, &manifest, env, reading).await?;
                // A trimmed vetoed stretch banks less weight into the cut that
                // closes it, which can dissolve; the first leaf then joins the
                // rest as a part of its own (`split_dissolved_leaf`).
                if let Some(first) = split_dissolved_leaf::<Key, Value, D>(&[], node, &manifest)? {
                    let rest = (
                        std::mem::replace(node, first),
                        *height,
                        None,
                        Trimmed {
                            start: false,
                            end: trimmed.end,
                        },
                    );
                    *height = 1;
                    trimmed.end = false;
                    parts.insert(1, rest);
                }
            }
            let last = parts.len() - 1;
            let left = parts[0].2.is_none() && parts[0].3.start;
            let right = parts[last].2.is_none() && parts[last].3.end;
            let mut edges = Vec::new();
            if left || (right && last == 0) {
                edges.push((0, left, right && last == 0));
            }
            if right && last > 0 {
                edges.push((last, false, true));
            }
            for (at, left, right) in edges {
                let (node, height, _, _) = &mut parts[at];
                let part = std::mem::replace(
                    node,
                    TransientNode::Index(TransientIndex {
                        children: Vec::new(),
                        novelty: Novelty::new(),
                    }),
                );
                let (run, novelty) =
                    recut_edges::<Key, Value, D>(part, *height, left, right, &manifest)?;
                (*node, *height) = seat_run(run, novelty, *height)?;
            }
        }

        // Fold the parts left to right. Each join lifts the two facing edge
        // spines, with the other pieces of any split frame or leaf run on
        // them (`lift_edge_frames`), levels the shorter part with
        // single-child wrappers that the join dismantles again, and re-cuts
        // the seam level by level; everything off the seam frames is carried
        // over untouched. When the leaf cut closing the right part's first
        // leaf dissolves behind the left part's last run, that leaf is joined
        // on its own first (`split_dissolved_leaf`), so the second join
        // decides the dissolved seam.
        let mut queue: VecDeque<(TransientNode<Key, Value>, Rank)> = parts
            .into_iter()
            .map(|(node, height, _, _)| (node, height))
            .collect();
        let mut merged: Option<(TransientNode<Key, Value>, Rank)> = None;
        while let Some((node, height)) = queue.pop_front() {
            merged = Some(match merged {
                None => (node, height),
                Some((left, left_height)) => {
                    let target = left_height.max(height);
                    let mut left = raise(left, left_height, target);
                    let mut right = raise(node, height, target);
                    lift_edge_frames::<Key, Value, D, Env>(
                        &mut left, false, &manifest, env, reading,
                    )
                    .await?;
                    lift_edge_frames::<Key, Value, D, Env>(
                        &mut right, true, &manifest, env, reading,
                    )
                    .await?;
                    let before = edge_segment(&left, false)?.0.entries();
                    if let Some(first) =
                        split_dissolved_leaf::<Key, Value, D>(before, &mut right, &manifest)?
                    {
                        queue.push_front((right, target));
                        right = raise(first, 1, target);
                    }
                    let (run, seam_novelty) =
                        concat_levels::<Key, Value, D>(left, right, target, &manifest)?;
                    seat_run(run, seam_novelty, target)?
                }
            });
        }

        let root = match merged {
            None => {
                return Ok(TransientTree::empty_with_manifest(
                    subject.clone(),
                    manifest,
                ));
            }
            // A lone segment can only arise from degenerate single-leaf
            // sources; hand it to the leveling loop as a height-0 run so it
            // gains its canonical index root.
            Some((node @ TransientNode::Segment(_), _)) => {
                seal_root::<Key, Value, D, _>(vec![node.into()], 0, &manifest, env, reading).await?
            }
            Some((TransientNode::Index(mut index), height)) => {
                // `seal_root` reshapes the children into a canonical root and
                // strips single-child chains, so the node holding this buffer
                // may not survive. Carry the ops onto whatever root it returns:
                // they are pending against this whole subtree, and the root is
                // the one node guaranteed to cover it.
                let novelty = index.novelty.take_all::<Key>()?;
                let sealed = seal_root::<Key, Value, D, _>(
                    index.children,
                    height - 1,
                    &manifest,
                    env,
                    reading,
                )
                .await?;
                match sealed {
                    Some(TransientNode::Index(mut root)) if !novelty.is_empty() => {
                        let bounds = link_bounds(&root.children)?;
                        root.novelty.route::<Key>(&bounds, novelty)?;
                        Some(TransientNode::Index(root))
                    }
                    other => other,
                }
            }
        };

        Ok(TransientTree {
            root: match root {
                Some(node) => TransientRoot::Loaded(node),
                None => TransientRoot::Empty,
            },
            reading: reading.clone(),
            manifest: Some(manifest),
            distribution: PhantomData,
        })
    }
}

/// One contiguous piece of a [`stitch`](TransientTree::stitch): a key range
/// carved out of an existing tree, or a run of explicit entries.
///
/// Pieces are given to [`stitch`](TransientTree::stitch) in ascending,
/// non-overlapping key order: every key a piece contributes must sort strictly
/// after every key of the pieces before it.
pub enum Piece<'a, Key, Value, D = Geometric>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    /// The entries of `source` whose keys fall within `range`, both bounds
    /// inclusive. A range that contains none of the source's keys contributes
    /// nothing.
    Range {
        /// The tree the range is taken from. It must be flushed: its nodes are
        /// read from the storage handed to [`stitch`](TransientTree::stitch).
        source: &'a PersistentTree<Key, Value, D>,
        /// The inclusive key range to take.
        range: RangeInclusive<Key>,
    },
    /// Explicit entries, sorted ascending by key.
    Entries(Vec<Entry<Key, Value>>),
}

/// Computes the identity hash used for last-write-wins conflict resolution: the
/// blake3 hash of the value's serialized (rkyv) form, the same canonical bytes
/// the value has inside a node.
fn value_identity<Value>(value: &Value) -> Result<Blake3Hash, DialogSearchTreeError>
where
    Value: for<'a> Serialize<
        Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
    >,
{
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(value)
        .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
    Ok(Blake3Hash::hash(bytes.as_slice()))
}

/// A single keyed edit applied to a [`TransientTree`].
/// The edits of a batch still to apply, in order: the buffered ops, each
/// turned into an [`Edit`] when it is first read, so a look at the next few
/// does not convert (or copy) the whole batch.
pub(crate) struct Upcoming<Key, Value> {
    /// The ops read so far and not yet applied, front first.
    read: VecDeque<Edit<Key, Value>>,
    /// The ops not read yet.
    rest: std::vec::IntoIter<NoveltyEntry<Value>>,
}

impl<Key, Value> Upcoming<Key, Value>
where
    Key: self::Key,
{
    /// The edits `ops` spell, in their order.
    fn new(ops: Vec<NoveltyEntry<Value>>) -> Self {
        Self {
            read: VecDeque::new(),
            rest: ops.into_iter(),
        }
    }

    /// No edits: what a single edit has after it.
    fn none() -> Self {
        Self::new(Vec::new())
    }

    /// The edit `at` places from the front, read if it was not yet.
    fn get(&mut self, at: usize) -> Result<Option<&Edit<Key, Value>>, DialogSearchTreeError> {
        while self.read.len() <= at {
            match self.rest.next() {
                Some(op) => self.read.push_back(Edit::from_op(op)?),
                None => return Ok(None),
            }
        }
        Ok(self.read.get(at))
    }

    /// How many of the next edits, one after the other, have keys from
    /// `from` on and before `bound`.
    fn within(&self, from: &[u8], bound: Option<&[u8]>) -> usize {
        let read = self.read.iter().map(|edit| edit.key().as_ref());
        let rest = self.rest.as_slice().iter().map(|op| op.key.as_slice());
        read.chain(rest)
            .take_while(|key| *key >= from && bound.is_none_or(|bound| *key < bound))
            .count()
    }

    /// Up to `count` of the ops not read yet, as they are buffered.
    fn unread(&self, count: usize) -> &[NoveltyEntry<Value>] {
        let rest = self.rest.as_slice();
        &rest[..count.min(rest.len())]
    }

    /// Reads up to `count` more of the edits not read yet.
    fn read_ahead(&mut self, count: usize) -> Result<(), DialogSearchTreeError> {
        self.read.reserve(count.min(self.rest.len()));
        for op in self.rest.by_ref().take(count) {
            self.read.push_back(Edit::from_op(op)?);
        }
        Ok(())
    }

    /// Takes the front edit off.
    fn pop_front(&mut self) -> Result<Option<Edit<Key, Value>>, DialogSearchTreeError> {
        match self.read.pop_front() {
            Some(edit) => Ok(Some(edit)),
            None => self.rest.next().map(Edit::from_op).transpose(),
        }
    }

    /// The edits read so far, front first.
    fn converted(&self) -> impl Iterator<Item = &Edit<Key, Value>> {
        self.read.iter()
    }
}

/// What the opening of the nodes ahead has to know of a change: the leaf it
/// lands in, and whether it changes which keys the leaf holds.
trait Lands<Key>: ConditionalSync {
    /// The key the change applies to.
    fn lands_on(&self) -> &Key;

    /// Whether the change puts the key there, rather than taking it away.
    fn adds(&self) -> bool;
}

impl<Key, Value> Lands<Key> for Change<Key, Value>
where
    Key: ConditionalSync,
    Value: ConditionalSync,
{
    fn lands_on(&self) -> &Key {
        self.key()
    }

    fn adds(&self) -> bool {
        matches!(self, Change::Add(_))
    }
}

impl<Key, Value> Lands<Key> for Edit<Key, Value>
where
    Key: ConditionalSync,
    Value: ConditionalSync,
{
    fn lands_on(&self) -> &Key {
        self.key()
    }

    fn adds(&self) -> bool {
        matches!(self, Edit::Upsert(_))
    }
}

enum Edit<Key, Value> {
    /// Insert the entry, or update the value if the key already exists.
    Upsert(SegmentEntry<Key, Value>),
    /// Remove the key if present.
    Delete(Key),
}

impl<Key, Value> Edit<Key, Value> {
    /// The edit a buffered op spells. The op carries raw key bytes and the
    /// edit path takes a typed key, so it is reconstructed here (the same
    /// round trip a leaf read makes).
    fn from_op(op: NoveltyEntry<Value>) -> Result<Self, DialogSearchTreeError>
    where
        Key: self::Key,
    {
        let key = Key::try_from_bytes(&op.key)?;
        Ok(match op.op {
            NoveltyOp::Assert(value) => Edit::Upsert(SegmentEntry::from(Entry::new(key, value))),
            NoveltyOp::Retract => Edit::Delete(key),
        })
    }

    /// The key this edit targets, borrowed from the edit itself so the descent
    /// can route to its leaf without cloning a separate routing key.
    fn key(&self) -> &Key {
        match self {
            Edit::Upsert(entry) => &entry.key,
            Edit::Delete(key) => key,
        }
    }
}

impl<Key, Value> Edit<Key, Value>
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
{
    /// Applies this edit to the tree rooted at `root`, re-shaping it in place so
    /// the result is canonical. Returns `None` when a delete empties the tree.
    ///
    /// Done in two phases. First a copy-on-write descent (async) lifts every
    /// node on the path from the root to the target leaf to transient form,
    /// recording the child index taken at each level, and (for a boundary
    /// delete) lifts the left spine of the right-adjacent subtree so its
    /// leftmost leaf can fuse with the orphaned entries. Then a fully
    /// synchronous re-shape applies the edit to the leaf and re-groups the
    /// touched path bottom-up. Splitting the work this way keeps the synchronous
    /// re-shape free of borrows spanning awaits.
    ///
    /// `ahead` holds the edits of the same batch that come after this one,
    /// in order. When this edit widens its leaf to a force-split run, the
    /// edits at the front of `ahead` that land strictly inside the merged
    /// run are taken off it and applied to the run too, before the run is
    /// re-shaped once (see [`take_run_edits`]). Each of them would
    /// otherwise check the run, merge it and re-shape it again. The result
    /// is the tree the edits produce one at a time, byte for byte: the
    /// shape is a function of the entries alone, and an edit is taken only
    /// when, applied on its own to the merged run, it would reach the same
    /// plain re-shape of that run. An empty `ahead` is a single edit.
    async fn apply<Env, D>(
        self,
        mut root: TransientNode<Key, Value>,
        env: &Env,
        reading: &Reading,
        manifest: &Manifest,
        ahead: &mut Upcoming<Key, Value>,
    ) -> Result<Option<TransientNode<Key, Value>>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        D: Distribution,
    {
        // The manifest supplies the branching parameter and the length-guard
        // bound to the rank coin, threaded down the reshape chain so every rank
        // decision uses the tree's own format parameters. It is the same
        // manifest stamped into every node this batch persists.
        let manifest = manifest.clone();

        // Phase one: lift the path to the target leaf, recording the child index
        // chosen at each level. The routing key is borrowed from this edit, so
        // the descent clones no separate key.
        let key = self.key();
        let mut path = Vec::new();
        loop {
            let node = follow(&mut root, &path)?;
            match node {
                TransientNode::Index(index) => {
                    // This edit is newer than anything buffered for the same key
                    // on the way down, and it is about to write the key's value
                    // into the leaf. A stale op left in an ancestor's buffer
                    // would keep shadowing that leaf on every read (buffered ops
                    // win over stored entries), so the write would be invisible.
                    // Drop it: the edit supersedes it, and after this descent the
                    // leaf is the only place the key lives. Ops ride the link
                    // that routes them, so only the descended link's buffer can
                    // hold one.
                    let at = child_for::<Key, Value>(&index.children, key.as_ref())?;
                    index.novelty.remove_key::<Key>(at, key.as_ref())?;
                    lift(&mut index.children[at], env, reading).await?;
                    path.push(at);
                }
                TransientNode::Segment(_) => break,
            }
        }

        let height = path.len() as Rank;

        // The backstop widening: forced seams split an over-target vetoed
        // stretch — or an over-ceiling frame — into pieces whose anchors
        // are a function of the WHOLE run, so a membership-changing edit
        // into any piece must re-shape the complete run. Value-only updates
        // and no-op deletes cannot move an anchor (anchors are key-derived)
        // and skip it. Unlike the retired hard cap this widening reaches
        // only force-split runs — the scan joins nothing unless a
        // neighboring separator exceeds `max_separator`, which the weight
        // coin's natural cuts never store — so the common edit path pays two
        // separator length reads and nothing else.
        let changes_membership = if manifest.max_segment == 0 {
            false
        } else {
            match (&self, follow(&mut root, &path)?) {
                (Edit::Upsert(entry), TransientNode::Segment(segment)) => {
                    match segment
                        .entries()
                        .binary_search_by(|e| e.key.cmp(&entry.key))
                    {
                        // A value update with a changed payload weight moves
                        // pacing decisions just like a membership change.
                        Ok(at) => {
                            segment.entries()[at].value.payload_weight()
                                != entry.value.payload_weight()
                        }
                        Err(_) => true,
                    }
                }
                (Edit::Delete(key), TransientNode::Segment(segment)) => segment
                    .entries()
                    .binary_search_by(|e| e.key.cmp(key))
                    .is_ok(),
                _ => true,
            }
        };
        // A leaf that is no piece of a force-split run has nothing to check
        // or merge: the scan for the run's extent is the one the quiet check
        // and the merge would each make and find empty.
        let run = if changes_membership {
            forced_run_extent::<Key, Value>(&mut root, &path, &manifest)?
        } else {
            None
        };
        let mut piece_origins = if let Some((lo, hi)) = run {
            // Edits right behind this one that land on the same force-split
            // run will widen it too. The quiet check below would prove only
            // this edit leaves the run's partition alone, and a merge per
            // edit is what batching them avoids, so with followers the run
            // is widened at once.
            let followers = run_followers::<Key, Value>(&root, &path, (lo, hi), ahead)?;
            let verdict = if followers > 0 {
                RunVerdict::Widen
            } else {
                forced_run_quiet::<Key, Value, Env, D>(
                    &mut root, &path, &self, env, reading, &manifest,
                )
                .await?
            };
            if let RunVerdict::SurgicalMin { separator } = verdict {
                // A verified surgical min-insert: the run's post-edit plan
                // reproduces every stored boundary and the piece's forced
                // separator re-derives at the same length, so no election
                // input changes at any level. Apply in place, swap the
                // separator (the exact bytes a merged regroup's seal would
                // store), and re-home the parent's buffered ops across the
                // moved boundary — then the tree is byte-for-byte what the
                // full merge-and-regroup path would have produced.
                let TransientNode::Segment(leaf) = follow(&mut root, &path)? else {
                    return Err(DialogSearchTreeError::Node(
                        "Path did not reach a segment".into(),
                    ));
                };
                #[cfg(test)]
                let moved = leaf.separator.as_slice() != separator.as_slice();
                apply_to_segment(leaf, self);
                leaf.separator = separator.into();
                #[cfg(test)]
                seam_moves::record::<Key, Value>(&mut root, &path, moved)?;
                reroute_moved_seam::<Key, Value>(&mut root, &path)?;
                return Ok(Some(root));
            }
            if matches!(verdict, RunVerdict::Quiet) {
                None
            } else {
                // This edit and its followers land on the merged segment,
                // which is sized for the entries they add.
                merge_forced_run::<Key, Value, Env>(
                    &mut root,
                    &mut path,
                    &mut [],
                    env,
                    reading,
                    &manifest,
                    std::iter::once(&self).chain(ahead.converted().take(followers)),
                )
                .await?
            }
        } else {
            None
        };
        let widened = piece_origins.is_some();

        // A delete of a leaf's only entry takes the leaf out of the tree, and
        // with it every index above that holds nothing else. What those
        // buffer is moved off them first.
        if let Edit::Delete(key) = &self
            && let Some(stranded) = lift_stranded::<Key, Value>(&mut root, &path, key)?
        {
            return root_of_ops::<Key, Value, D, _>(stranded, &manifest, env, reading).await;
        }

        // The frame ceiling's fast-path gate: a membership-changing edit
        // that leaves its segment over the ceiling must reach the regroup,
        // which force-splits the frame — the in-place fast path would let
        // the segment grow past the hard bound. The gate reads the segment's
        // cached total weight (exact, maintained incrementally by the
        // in-place edit methods), so a batch of edits into one leaf pays the
        // O(entries) sum once instead of on every membership change.
        let over_ceiling = if !changes_membership || manifest.frame_ceiling() == 0 {
            false
        } else {
            match follow(&mut root, &path)? {
                TransientNode::Segment(segment) => {
                    let weight = segment.total_weight(&manifest);
                    let weight = match &self {
                        Edit::Upsert(entry) => weight + entry.weight(&manifest),
                        Edit::Delete(_) => weight,
                    };
                    weight > manifest.frame_ceiling()
                }
                _ => false,
            }
        };

        // A boundary delete removes the segment's terminating boundary, so the
        // orphaned entries must fuse with the leftmost leaf of the right-adjacent
        // subtree. Detect it before anything else: a boundary key is always the
        // segment's last entry (it may be absent, a no-op delete, so confirm by
        // matching the last key). This case is NOT eligible for the fast path,
        // because after removal the segment looks locally canonical (an open run)
        // yet must still fuse rightward, which the local check cannot see.
        let is_boundary_delete = match (&self, follow(&mut root, &path)?) {
            (Edit::Delete(_), TransientNode::Segment(segment)) => segment
                .entries()
                .last()
                .map(|e| &e.key == key)
                .unwrap_or(false),
            _ => false,
        };

        // Fast path (only when this is not a fusing boundary delete): if the edit
        // provably leaves the leaf canonical, apply it in place and return. A
        // canonical leaf is a run with no interior boundary (its boundary, if any,
        // is the last entry). The check is done WITHOUT mutating or cloning, so the
        // common case costs only a binary search plus the in-place Vec edit.
        //
        //   - Insert of a non-boundary key is canonical unless it lands after the
        //     leaf's terminating boundary (appended past a boundary last entry),
        //     which would leave that boundary interior. An inserted boundary key
        //     always splits, so it is never fast.
        //   - Delete of a non-boundary key never creates an interior boundary, so
        //     it is canonical unless it empties the leaf (which must remove the
        //     segment from its parent).
        //
        // An orphan append: a key that sorts after the segment's terminating
        // boundary but earns no cut of its own. Under lower-bound routing a
        // key in the gap between two segments routes LEFT (it is below the
        // right segment's separator), so it lands past the boundary that
        // closes the left segment; with no cut after it, the appended entry
        // belongs with the right neighbor's leftmost leaf — the same
        // rightward fusion a boundary delete needs for its orphaned tail.
        //
        // What "earns no cut" means depends on the coin. Under the
        // entry-counted coin (`max_segment == 0`) it is the two rank tests
        // of old. Under the banked weight coin the appended key becomes the
        // seam's new left partner and its decision is `leaf_cut` with the
        // bank the seam inherits: zero when the old boundary's seam to the
        // newcomer is accepted (the bank resets there), or the trailing
        // vetoed stretch's whole weight (old boundary included) when the
        // newcomer extends that stretch — in which case the old boundary's
        // own cut is vetoed away and the moved terminal decision may still
        // come up cut (no fusion; the in-window regroup realizes the moved
        // boundary) or not (fusion). Either way the fused window regroups
        // pair-aware and settles every case.
        let is_orphan_append = match (&self, follow(&mut root, &path)?) {
            (Edit::Upsert(entry), TransientNode::Segment(segment)) => {
                // Cheapest test first: only a key sorting past the segment's
                // last entry can be an orphan append, so the coin hashes are
                // paid only on true appends.
                match segment.entries().last() {
                    Some(last) if entry.key > last.key => {
                        if manifest.max_segment == 0 {
                            D::rank(last.hashed(), &manifest) > BOTTOM_RANK
                                && D::rank(entry.hashed(), &manifest) <= BOTTOM_RANK
                        } else if D::vetoes(last.key.as_ref(), entry.key.as_ref(), &manifest) {
                            let bank = trailing_stretch_weight::<Key, Value, D>(
                                segment.entries(),
                                &manifest,
                            );
                            !D::leaf_cut(entry.hashed(), bank + entry.weight(&manifest), &manifest)
                        } else {
                            !D::leaf_cut(entry.hashed(), entry.weight(&manifest), &manifest)
                        }
                    }
                    _ => false,
                }
            }
            _ => false,
        };

        // Under the banked coin a segment's terminating cut is funded by its
        // trailing vetoed stretch: deleting a stretch member (or splitting
        // the stretch so the bank resets closer to the end) can defund the
        // cut, dissolving the stored boundary even though the deleted key
        // is interior. Detect it by re-running the terminal decision over
        // the post-delete tail; a defunded boundary takes the rightward
        // fusion path, exactly like a boundary delete, with the deletion
        // applied up front instead of popped at the seam. The veto gate
        // keeps this off the common path: a delete with no vetoed seam
        // beside it cannot change any bank.
        let dissolves_terminal_cut = if manifest.max_segment == 0 || is_boundary_delete {
            false
        } else {
            match (&self, follow(&mut root, &path)?) {
                (Edit::Delete(key), TransientNode::Segment(segment)) => {
                    match segment.entries().binary_search_by(|e| e.key.cmp(key)) {
                        Ok(at) if at + 1 < segment.entries().len() => {
                            let entries = segment.entries();
                            let beside_stretch = (at > 0
                                && D::vetoes(
                                    entries[at - 1].key.as_ref(),
                                    entries[at].key.as_ref(),
                                    &manifest,
                                ))
                                || D::vetoes(
                                    entries[at].key.as_ref(),
                                    entries[at + 1].key.as_ref(),
                                    &manifest,
                                );
                            if beside_stretch {
                                let bank = trailing_stretch_weight_skipping::<Key, Value, D>(
                                    entries, at, &manifest,
                                );
                                let last = entries
                                    .last()
                                    .expect("segment with a found key is non-empty");
                                !D::leaf_cut(
                                    last.hashed(),
                                    bank + last.weight(&manifest),
                                    &manifest,
                                )
                            } else {
                                false
                            }
                        }
                        _ => false,
                    }
                }
                // A value UPDATE of the segment's terminal boundary entry can
                // defund its cut just like a stretch-member delete: the coin
                // charges the entry's payload weight, and payload weight
                // moves with content (collapsed claims, causes, versions).
                // Without this arm the stale boundary survives — the local
                // re-shape has no right neighbor to fuse into, which is
                // exactly the history-divergence converge_check caught (a
                // stored leaf whose terminal coin no longer funds its cut).
                (Edit::Upsert(entry), TransientNode::Segment(segment)) => {
                    let entries = segment.entries();
                    match entries.last() {
                        Some(last)
                            if last.key == entry.key
                                && last.value.payload_weight() != entry.value.payload_weight() =>
                        {
                            // The bank the terminal coin sees: the summed
                            // weight of the vetoed stretch immediately
                            // before the terminal entry (weights of every
                            // left partner of a vetoed seam), mirroring the
                            // regroup's walk.
                            let mut bank = 0usize;
                            let mut at = entries.len() - 1;
                            while at > 0
                                && D::vetoes(
                                    entries[at - 1].key.as_ref(),
                                    entries[at].key.as_ref(),
                                    &manifest,
                                )
                            {
                                at -= 1;
                                bank += entries[at].weight(&manifest);
                            }
                            !D::leaf_cut(entry.hashed(), bank + entry.weight(&manifest), &manifest)
                        }
                        _ => false,
                    }
                }
                _ => false,
            }
        };

        // A min-move edit replaces the segment's first key (an insert sorting
        // before it, or a delete of it), which rewrites the separator at the
        // segment's left edge. `min_move` captures the (old, new) separator
        // pair for such an edit; `None` when the edit leaves the minimum in
        // place. A single-entry segment empties outright; its joined seam is
        // evaluated below, once the right neighbor's minimum is reachable.
        let min_move = match (&self, follow(&mut root, &path)?) {
            (Edit::Upsert(entry), TransientNode::Segment(segment)) => {
                match segment
                    .entries()
                    .binary_search_by(|e| e.key.cmp(&entry.key))
                {
                    Err(0) => Some((
                        segment.separator.clone(),
                        Separator::from(D::reseparate(entry.key.as_ref(), &segment.separator)),
                    )),
                    _ => None,
                }
            }
            (Edit::Delete(key), TransientNode::Segment(segment)) => {
                match segment.entries().binary_search_by(|e| e.key.cmp(key)) {
                    Ok(0) if segment.entries().len() > 1 => Some((
                        segment.separator.clone(),
                        Separator::from(D::reseparate(
                            segment.entries()[1].key.as_ref(),
                            &segment.separator,
                        )),
                    )),
                    _ => None,
                }
            }
            _ => None,
        };

        // When the new separator's seam rank no longer sustains an index-level
        // cut the old one punched, that cut must dissolve, which merges the
        // edited subtree LEFTWARD across its parent seam: the local re-shape
        // cannot see the left sibling, so the left neighbor's spine must be
        // lifted and fused, mirroring the boundary-delete machinery on the
        // right edge. The global leftmost seam (the empty separator) is a
        // fixed point of the floor rule, so it can never trigger this.
        let dissolves_left_cut = min_move
            .as_ref()
            .map(|(old, new)| seam_cut_dissolves::<D>(old.hashed(), new.hashed(), &manifest))
            .unwrap_or(false);

        // The mirror image: a seam-rank RISE that starts punching cuts the old
        // separator did not. The new cut is a split realized by the local
        // regroup, so no neighbor is needed — but the fast path performs no
        // regroup at all, so it must be bypassed for the re-shape to see it.
        let raises_left_cut = min_move
            .as_ref()
            .map(|(old, new)| seam_cut_punches::<D>(old.hashed(), new.hashed(), &manifest))
            .unwrap_or(false);

        // Under a frame ceiling, index-level decisions read separator BYTES
        // (link weights, anchor elections), not just seam ranks: a min-move
        // that rewrites the separator can re-weigh its enclosing index
        // frames and move their anchors even when the seam RANK is
        // unchanged, which only a re-shape re-derives. Rank-only fast paths
        // stay valid when the ceiling is off.
        let moves_seam_under_ceiling = manifest.frame_ceiling() > 0
            && min_move
                .as_ref()
                .map(|(old, new)| old != new)
                .unwrap_or(false);

        // Anything not provably canonical falls through to the re-shaping
        // paths. A widened window always re-shapes: the merge left the
        // stretch as one oversized segment that only the regroup re-splits.
        //
        // The forced-INDEX widening is deliberately NOT part of this gate:
        // it is decided after the fast path, because a fast-path edit
        // cannot need it. Index-level plans — seam ranks, link weights,
        // frame elections — are pure functions of child SEPARATORS, and
        // every gate here together proves the edit changes no separator
        // and no membership anywhere (an in-place leaf edit with the
        // minimum either untouched or re-deriving to identical bytes).
        // Unchanged separators mean every level's stored partition is
        // already the one a merged re-election would re-derive, so merging
        // the frame's pieces would rebuild byte-identical nodes for
        // nothing — which the widen census measured at once per op.
        if !is_boundary_delete
            && !is_orphan_append
            && !dissolves_terminal_cut
            && !dissolves_left_cut
            && !raises_left_cut
            && !moves_seam_under_ceiling
            && !widened
            && !over_ceiling
        {
            let segment = segment_at(&mut root, &path)?;
            if fast_path_keeps_canonical::<Key, Value, D>(segment.entries(), &self, &manifest) {
                match self {
                    Edit::Upsert(entry) => {
                        let place = segment.place(&entry.key);
                        // Most writes find the room there, or a value to
                        // replace: what follows is counted for the others.
                        if place.is_err() && segment.is_full() {
                            let following = room_wanted(&root, &path, &entry.key, ahead)?;
                            if following > 0 {
                                segment_at(&mut root, &path)?.make_room(following);
                            }
                        }
                        segment_at(&mut root, &path)?.put(place, entry);
                    }
                    Edit::Delete(key) => segment.delete(&key),
                }
                let segment = segment_at(&mut root, &path)?;
                // The seam at the segment's left edge moves with its first
                // key: only a min-move re-derives the separator. Re-deriving
                // unconditionally was NOT the no-op its idempotence argument
                // assumed — a force-split piece stores the long forced form
                // (left neighbor's key plus 0x00 padding), which is not a
                // prefix of the minimum, so `reseparate` collapsed it to
                // the short natural prefix and silently stripped the
                // self-identifying mark. The orphaned piece then never
                // rejoined its run, and whether its boundary existed at all
                // depended on edit history (the converge_check divergence).
                // A min-move can never see a forced floor here: it changes
                // membership, and membership changes into a forced piece
                // are widened before the fast path is reachable.
                if min_move.is_some()
                    && let Some(first) = segment.entries().first()
                {
                    let separator = D::reseparate(first.key.as_ref(), &segment.separator);
                    segment.separator = separator.into();
                }
                // A moved separator moves a link boundary in the deepest
                // ancestor where this leaf is not on the leftmost edge, and
                // buffered ops are grouped BY those boundaries: re-home the
                // ops the move re-ranged, or the grouping goes stale and a
                // read or flush of the wrong link misses them. The re-shape
                // paths re-route buffers wholesale, so only this in-place
                // fast path needs it.
                if min_move.is_some() {
                    reroute_moved_seam::<Key, Value>(&mut root, &path)?;
                }
                return Ok(Some(root));
            }
        }

        // The same widening as the leaf backstop, per INDEX level: a
        // force-split index frame's pieces are separate stored nodes, and
        // this level's regroup window is one node's children — so an edit
        // descending through a piece must merge the frame's pieces first,
        // or elections would re-derive anchors over a fragment and orders
        // would diverge. A seam between siblings is a forced one exactly
        // when its separator's seam rank fails the level threshold that
        // grouped them (derived, no stored mark); ordinary paths see two
        // rank probes per level and merge nothing. Runs only when the edit
        // fell through the fast path above: an in-place edit changes no
        // separator, so no index-level plan can move and the merge would
        // be an identity rebuild.
        let (index_widened, mut index_origins) =
            if changes_membership && manifest.frame_ceiling() > 0 {
                merge_forced_index_runs::<Key, Value, D, Env>(
                    &mut root,
                    &mut path,
                    &mut [],
                    env,
                    reading,
                    &manifest,
                )
                .await?
            } else {
                (false, Vec::new())
            };

        let neighbor_path = if is_boundary_delete || is_orphan_append || dissolves_terminal_cut {
            lift_right_neighbor_spine(&mut root, &path, env, reading).await?
        } else {
            None
        };

        // A rightward fusion hands the neighbor's leftmost leaf new
        // predecessors, and if that leaf is the head of a force-split
        // vetoed stretch its anchors are a function of the whole stretch:
        // widen the neighbor across its forced seams too — leaf runs and
        // index frames alike — so the fusion regroups against complete
        // membership. For any non-cluster neighbor the scan reads one
        // separator length and joins nothing.
        let mut neighbor_path = match neighbor_path {
            Some(mut neighbor_path) if manifest.max_segment > 0 => {
                let merged_leaf = merge_forced_run::<Key, Value, Env>(
                    &mut root,
                    &mut neighbor_path,
                    &mut [&mut path],
                    env,
                    reading,
                    &manifest,
                    std::iter::empty(),
                )
                .await?
                .is_some();
                let mut merged_index = false;
                if manifest.frame_ceiling() > 0 {
                    merged_index = merge_forced_index_runs::<Key, Value, D, Env>(
                        &mut root,
                        &mut neighbor_path,
                        &mut [&mut path],
                        env,
                        reading,
                        &manifest,
                    )
                    .await?
                    .0;
                }
                if merged_leaf || merged_index {
                    piece_origins = None;
                    index_origins.clear();
                }
                Some(neighbor_path)
            }
            other => other,
        };

        // The right-LCA: the deepest level where the main and right-neighbor
        // paths diverge (for a boundary delete). `None` with a neighbor
        // present means a widening merged the two paths into the same nodes
        // all the way down (the run swallowed the edited leaf); the fusion
        // the neighbor existed for has then already happened structurally,
        // and the edit falls back to the plain re-shape below.
        let lca_of = |path: &[usize], neighbor: &Option<Vec<usize>>| {
            neighbor
                .as_ref()
                .and_then(|neighbor| path.iter().zip(neighbor.iter()).position(|(a, b)| a != b))
        };

        // A single-entry boundary delete removes the whole segment, joining
        // its left seam with the right neighbor's: the joined separator is
        // re-derived from the neighbor's minimum over the vanished segment's
        // floor, and its rank may likewise dissolve a punched cut.
        let dissolves_left_cut = dissolves_left_cut
            || match &neighbor_path {
                Some(neighbor_path) => {
                    let floor = match follow(&mut root, &path)? {
                        TransientNode::Segment(segment) if segment.entries().len() == 1 => {
                            Some(segment.separator.clone())
                        }
                        _ => None,
                    };
                    match floor {
                        Some(floor) => match follow(&mut root, neighbor_path)? {
                            TransientNode::Segment(neighbor) => match neighbor.entries().first() {
                                Some(first) => seam_cut_dissolves::<D>(
                                    floor.hashed(),
                                    Hashed::from(&D::reseparate(first.key.as_ref(), &floor)),
                                    &manifest,
                                ),
                                None => false,
                            },
                            _ => false,
                        },
                        None => false,
                    }
                }
                None => false,
            };

        // Lift the left neighbor's spine and locate the fusion depth: the
        // deepest ancestor where the edited subtree has a left sibling. For
        // a boundary delete, a divergence deeper than the right-LCA lies
        // INSIDE the fused window (the fusion regroups the main subtree's
        // own left siblings wholesale), so only a crossing at or above the
        // LCA needs the explicit left fusion.
        let left_fuse = if dissolves_left_cut {
            match lift_left_neighbor_spine(&mut root, &path, env, reading).await? {
                Some(mut left_path) => {
                    // The fusion folds the left spine's nodes level by
                    // level, so any of them that is a force-split piece
                    // must first rejoin its run — leaf runs and index
                    // frames alike — or the fold regroups against
                    // fragments. These merges splice ancestors the MAIN
                    // (and neighbor) paths share with the left spine —
                    // merging pieces left of them shifts their child
                    // indices, and a run can even absorb their own nodes —
                    // so both ride along as co-paths and are remapped
                    // through every splice.
                    if manifest.max_segment > 0 {
                        let mut co_paths: Vec<&mut Vec<usize>> = Vec::new();
                        co_paths.push(&mut path);
                        if let Some(neighbor) = neighbor_path.as_mut() {
                            co_paths.push(neighbor);
                        }
                        let merged_leaf = merge_forced_run::<Key, Value, Env>(
                            &mut root,
                            &mut left_path,
                            &mut co_paths,
                            env,
                            reading,
                            &manifest,
                            std::iter::empty(),
                        )
                        .await?
                        .is_some();
                        let mut merged_index = false;
                        if manifest.frame_ceiling() > 0 {
                            merged_index = merge_forced_index_runs::<Key, Value, D, Env>(
                                &mut root,
                                &mut left_path,
                                &mut co_paths,
                                env,
                                reading,
                                &manifest,
                            )
                            .await?
                            .0;
                        }
                        if merged_leaf || merged_index {
                            piece_origins = None;
                            index_origins.clear();
                        }
                    }
                    // `None` means the widenings merged the left spine and
                    // the main path into the same nodes all the way down:
                    // the leftward fusion has already happened structurally
                    // and the regroup below re-derives the joined region.
                    let depth = path.iter().zip(left_path.iter()).position(|(a, b)| a != b);
                    match (depth, lca_of(&path, &neighbor_path)) {
                        (Some(depth), Some(lca)) if depth > lca => None,
                        (depth, _) => depth,
                    }
                }
                None => None,
            }
        } else {
            None
        };
        // A left fusion joins the pieces of a split index frame that follow
        // the fused head (`join_frame_pieces`), so those pieces must be in
        // memory: a regroup that passed one through as its stored link would
        // leave nothing to join.
        if left_fuse.is_some() {
            index_origins.clear();
        }

        // The left widenings can remap both paths, so the LCA gating the
        // fused re-shape below must be re-derived from their final values.
        let lca_depth = lca_of(&path, &neighbor_path);

        // Phase two: synchronous re-shape. The whole touched region is transient, so
        // the re-shape needs no further loads and runs without any borrow spanning
        // an await.
        let (replacement, lifted) = match (&neighbor_path, lca_depth) {
            (Some(neighbor_path), Some(lca_depth)) => {
                // A rightward fusion: re-shape the shared prefix down to the
                // LCA, where the two child subtrees fuse. A boundary delete
                // pops its key at the facing leaves; an orphan append — and
                // an interior delete that defunded the terminal cut — is
                // applied to the leaf up front and nothing is popped (the
                // pop mechanism removes only a leaf's LAST entry, which an
                // interior delete is not).
                let pop = match self {
                    Edit::Delete(key) if is_boundary_delete => Some(key),
                    edit => {
                        let TransientNode::Segment(segment) = follow(&mut root, &path)? else {
                            return Err(DialogSearchTreeError::Node(
                                "Path did not reach a segment".into(),
                            ));
                        };
                        apply_to_segment(segment, edit);
                        None
                    }
                };
                reshape_fused::<Key, Value, D>(
                    &mut root,
                    &path,
                    neighbor_path,
                    lca_depth,
                    pop.as_ref(),
                    height,
                    left_fuse,
                    &manifest,
                )?
            }
            _ => {
                let mut origins = piece_origins.unwrap_or_default();
                let mut edit = Some(self);
                // The run this edit widened is one merged segment now. The
                // edits after it that land strictly inside it are applied to
                // it too, in order, and the run is re-shaped once for all.
                if widened
                    && neighbor_path.is_none()
                    && left_fuse.is_none()
                    && ahead.get(0)?.is_some()
                {
                    let TransientNode::Segment(segment) = follow(&mut root, &path)? else {
                        return Err(DialogSearchTreeError::Node(
                            "Path did not reach a segment".into(),
                        ));
                    };
                    if let Some(edit) = edit.take() {
                        land(segment, edit, &mut origins);
                    }
                    take_run_edits::<Key, Value, D>(
                        &mut root,
                        &path,
                        ahead,
                        &mut origins,
                        &manifest,
                    )?;
                }
                reshape_path::<Key, Value, D>(
                    &mut root,
                    &path,
                    edit,
                    height,
                    left_fuse,
                    &manifest,
                    &origins,
                    &index_origins,
                    widened || index_widened,
                )?
            }
        };
        // No node stands to the left of the root, so its first node also
        // covers what lies below its edge.
        let replacement = carry_novelty::<Key, Value>(replacement, lifted)?;
        seal_root::<Key, Value, D, _>(replacement, height, &manifest, env, reading).await
    }
}

/// Moves the ops buffered on the index nodes that a delete of `key` empties
/// up to the nearest index above them that keeps a child, whose links cover
/// their keys once the emptied nodes are gone. Does nothing unless `key` is
/// the only entry of the leaf at `path`.
///
/// The ops come back when no index on the path keeps a child, which is when
/// the delete takes the last stored entry of the tree: they are then all the
/// tree holds. They are oldest first for each key.
fn lift_stranded<Key, Value>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    key: &Key,
) -> Result<Option<Vec<NoveltyEntry<Value>>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    let TransientNode::Segment(leaf) = follow(root, path)? else {
        return Ok(None);
    };
    if !matches!(leaf.entries(), [only] if only.key == *key) {
        return Ok(None);
    }
    let mut stranded: Vec<NoveltyEntry<Value>> = Vec::new();
    for depth in (0..path.len()).rev() {
        let index = follow(root, &path[..depth])?.as_index_mut()?;
        let stays = index.children.len() > 1;
        if stays && stranded.is_empty() {
            return Ok(None);
        }
        // What was buffered deeper is older, so it goes before this node's.
        stranded.extend(index.novelty.take_all::<Key>()?);
        if stays {
            let bounds = link_bounds(&index.children)?;
            index.novelty.route::<Key>(&bounds, stranded)?;
            return Ok(None);
        }
    }
    Ok(Some(stranded))
}

/// The root of a tree that holds what `ops` leave when they are applied in
/// order to an empty tree, or `None` when that is nothing.
async fn root_of_ops<Key, Value, D, Env>(
    ops: Vec<NoveltyEntry<Value>>,
    manifest: &Manifest,
    env: &Env,
    reading: &Reading,
) -> Result<Option<TransientNode<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
    D: Distribution,
{
    let mut latest: BTreeMap<Vec<u8>, NoveltyOp<Value>> = BTreeMap::new();
    for op in ops {
        latest.insert(op.key, op.op);
    }
    let mut entries = Vec::with_capacity(latest.len());
    for (key, op) in latest {
        if let NoveltyOp::Assert(value) = op {
            entries.push(Entry::new(Key::try_from_bytes(&key)?, value).into());
        }
    }
    if entries.is_empty() {
        return Ok(None);
    }
    let leaves = regroup_entries::<Key, Value, D>(entries, Vec::new(), manifest);
    seal_root::<Key, Value, D, _>(leaves, 0, manifest, env, reading).await
}

/// Whether replacing a seam's separator dissolves an index-level cut the old
/// separator punched: true when the old seam rank cut at least level 1 and
/// the new rank is lower. (Punched levels form the range `1..=rank - 2`, so
/// a drop from any rank of 3 or more removes cuts; a rise only adds them,
/// which the local regroup realizes as a split without neighbor content.)
pub(crate) fn seam_cut_dissolves<D>(
    old_separator: Hashed<'_>,
    new_separator: Hashed<'_>,
    manifest: &Manifest,
) -> bool
where
    D: Distribution,
{
    let old_rank = D::seam_rank(old_separator, manifest);
    let new_rank = D::seam_rank(new_separator, manifest);
    old_rank > BOTTOM_RANK + 1 && new_rank < old_rank
}

/// Whether replacing a seam's separator punches an index-level cut the old
/// separator did not: true when the new seam rank cuts at least level 1 and
/// rose above the old rank. The cut is realized as a split by the local
/// regroup (no neighbor content is needed), but only a re-shape runs that
/// regroup — the fast path must not swallow such an edit.
fn seam_cut_punches<D>(
    old_separator: Hashed<'_>,
    new_separator: Hashed<'_>,
    manifest: &Manifest,
) -> bool
where
    D: Distribution,
{
    let old_rank = D::seam_rank(old_separator, manifest);
    let new_rank = D::seam_rank(new_separator, manifest);
    new_rank > BOTTOM_RANK + 1 && new_rank > old_rank
}

/// Counts, on this thread, the ops a replay looked ahead at to tell whether
/// what they read is held ([`holds_ahead`](TransientTree::holds_ahead)).
#[cfg(test)]
pub(crate) mod looked_ahead {
    use std::cell::Cell;

    thread_local! {
        static OPS: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn ops() -> usize {
        OPS.with(Cell::get)
    }

    pub(super) fn at(count: usize) {
        OPS.with(|ops| ops.set(ops.get() + count));
    }
}

/// How often this thread's surgical min-moves ran, moved a seam, and moved
/// one while a node below the ancestor [`reroute_moved_seam`] re-homes
/// held buffered ops: the corner whose buffers that re-homing does not
/// visit. For tests that must show they reached it.
/// Counts, on this thread, how often the edit path merges a force-split
/// run, re-cuts a leaf window, and takes an edit into a merged run with
/// the edit before it. For tests that pin how the cost of a batch on one
/// run grows with the batch.
#[cfg(test)]
pub(crate) mod run_work {
    use std::cell::Cell;

    thread_local! {
        static MERGES: Cell<usize> = const { Cell::new(0) };
        static RECUTS: Cell<usize> = const { Cell::new(0) };
        static TAKEN: Cell<usize> = const { Cell::new(0) };
        static REFUSED_MINIMUM: Cell<usize> = const { Cell::new(0) };
        static REFUSED_TERMINAL: Cell<usize> = const { Cell::new(0) };
    }

    /// How many edits a merged run refused so far on this thread because
    /// they would have moved its minimum, and because they would have
    /// changed the cut that closes it.
    pub(crate) fn refusals() -> (usize, usize) {
        (
            REFUSED_MINIMUM.with(Cell::get),
            REFUSED_TERMINAL.with(Cell::get),
        )
    }

    pub(super) fn refused_minimum() {
        REFUSED_MINIMUM.with(|count| count.set(count.get() + 1));
    }

    pub(super) fn refused_terminal() {
        REFUSED_TERMINAL.with(|count| count.set(count.get() + 1));
    }

    /// The run merges, leaf re-cuts and taken edits so far on this thread.
    pub(crate) fn counts() -> (usize, usize, usize) {
        (
            MERGES.with(Cell::get),
            RECUTS.with(Cell::get),
            TAKEN.with(Cell::get),
        )
    }

    pub(super) fn merged() {
        MERGES.with(|count| count.set(count.get() + 1));
    }

    pub(super) fn recut() {
        RECUTS.with(|count| count.set(count.get() + 1));
    }

    pub(super) fn taken() {
        TAKEN.with(|count| count.set(count.get() + 1));
    }
}

#[cfg(test)]
pub(crate) mod seam_moves {
    use std::cell::Cell;

    use super::{TransientNode, follow};
    use crate::{DialogSearchTreeError, Key, Value};

    thread_local! {
        static FIRED: Cell<usize> = const { Cell::new(0) };
        static MOVED: Cell<usize> = const { Cell::new(0) };
        static MOVED_AT_A_BOUNDARY: Cell<usize> = const { Cell::new(0) };
        static MOVED_OVER_BUFFERS: Cell<usize> = const { Cell::new(0) };
    }

    /// The min-moves so far on this thread: how many ran, how many moved
    /// the seam, and how many moved it over a buffer below the re-homed
    /// ancestor.
    pub(crate) fn counts() -> (usize, usize, usize, usize) {
        (
            FIRED.with(Cell::get),
            MOVED.with(Cell::get),
            MOVED_AT_A_BOUNDARY.with(Cell::get),
            MOVED_OVER_BUFFERS.with(Cell::get),
        )
    }

    /// Counts a min-move of the leaf at `path`, which `moved` its seam or
    /// not, against the buffers below the ancestor the seam re-homes at.
    pub(crate) fn record<K: Key, V: Value>(
        root: &mut TransientNode<K, V>,
        path: &[usize],
        moved: bool,
    ) -> Result<(), DialogSearchTreeError> {
        FIRED.with(|count| count.set(count.get() + 1));
        if !moved {
            return Ok(());
        }
        MOVED.with(|count| count.set(count.get() + 1));
        let mut depth = path.len();
        while depth > 0 && path[depth - 1] == 0 {
            depth -= 1;
        }
        if depth == 0 {
            return Ok(());
        }
        MOVED_AT_A_BOUNDARY.with(|count| count.set(count.get() + 1));
        for below in depth..path.len() {
            if let TransientNode::Index(index) = follow(root, &path[..below])?
                && !index.novelty.is_empty()
            {
                MOVED_OVER_BUFFERS.with(|count| count.set(count.get() + 1));
                break;
            }
        }
        Ok(())
    }
}

/// Re-homes buffered ops after a fast-path min-move edit changed the
/// separator of the leaf at `path`.
///
/// A leaf's separator is the separator of every ancestor it is the leftmost
/// leaf of, so the moved seam surfaces as a link boundary exactly once: in
/// the deepest ancestor where the remaining path leaves the leftmost edge.
/// Per-link buffers are grouped by those boundaries, so the ops around the
/// moved bound must be re-checked against it ([`Novelty`]'s reroute). A path
/// on the tree's global leftmost edge moved no interior boundary and needs
/// nothing.
///
/// The seam is the left edge of the nodes between that ancestor and the leaf
/// too. A write one of them holds below the edge is read on the other side of
/// the seam from then on, so it goes up to the ancestor, whose links cover
/// both sides.
fn reroute_moved_seam<Key, Value>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
{
    // The deepest depth whose position leaves the leftmost edge: below it the
    // path is all zeros, so the leaf's separator IS the boundary at this
    // ancestor's descended link.
    let mut depth = path.len();
    while depth > 0 && path[depth - 1] == 0 {
        depth -= 1;
    }
    if depth == 0 {
        return Ok(());
    }
    let at = path[depth - 1];
    // The descended child's separator is the leaf's new separator, threaded
    // up through leftmost-first-child derivation.
    let bound = follow(root, &path[..depth])?.separator()?.to_vec();
    // The deeper a node, the older the writes it holds.
    let mut lifted = Vec::new();
    for below in (depth..path.len()).rev() {
        let index = follow(root, &path[..below])?.as_index_mut()?;
        lifted.extend(index.novelty.take_below::<Key>(&bound)?);
    }
    let ancestor = follow(root, &path[..depth - 1])?.as_index_mut()?;
    if !lifted.is_empty() {
        let held = older_first(lifted, ancestor.novelty.take_all::<Key>()?);
        let bounds = link_bounds(&ancestor.children)?;
        return ancestor.novelty.route::<Key>(&bounds, held);
    }
    ancestor.novelty.reroute_boundary::<Key>(at, &bound)
}

/// The weight bank an entry appended after this segment's last entry
/// inherits when its seam to that entry is vetoed: the summed entry weight
/// of the maximal trailing vetoed stretch, the last entry included (under
/// the bank rule every stretch key, the old terminal included, is the left
/// partner of a vetoed seam once the newcomer extends the stretch, so each
/// banks its weight). The appended key's own weight is not counted here;
/// `Distribution::leaf_cut` adds it.
fn trailing_stretch_weight<Key, Value, D>(
    entries: &[SegmentEntry<Key, Value>],
    manifest: &Manifest,
) -> usize
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    let mut at = entries.len() - 1;
    let mut weight = entries[at].weight(manifest);
    while at > 0
        && D::vetoes(
            entries[at - 1].key.as_ref(),
            entries[at].key.as_ref(),
            manifest,
        )
    {
        at -= 1;
        weight += entries[at].weight(manifest);
    }
    weight
}

/// The weight bank this segment's terminal seam would see after removing
/// `entries[skip]`: the summed entry weight of the post-delete trailing
/// vetoed stretch, EXCLUDING the last entry (whose own weight
/// `Distribution::leaf_cut` adds). Adjacency is evaluated over the
/// post-delete sequence, so a delete that splits the stretch (the joined
/// seam around the gap turning accepted) resets the bank at the split, as
/// the regroup would.
fn trailing_stretch_weight_skipping<Key, Value, D>(
    entries: &[SegmentEntry<Key, Value>],
    skip: usize,
    manifest: &Manifest,
) -> usize
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    let mut bank = 0usize;
    let survivors: Vec<usize> = (0..entries.len()).filter(|at| *at != skip).collect();
    for pair in survivors.windows(2).rev() {
        let [prev, cur] = pair else { break };
        if D::vetoes(
            entries[*prev].key.as_ref(),
            entries[*cur].key.as_ref(),
            manifest,
        ) {
            bank += entries[*prev].weight(manifest);
        } else {
            break;
        }
    }
    bank
}

/// Widens an edit's window across force-split INDEX frames at every level
/// along `path`: wherever the descended node is a piece of a frame the
/// ceiling split (its seam to a sibling carries a separator whose seam rank
/// fails the threshold that grouped them — the derived mark of an index
/// forced cut), the run of pieces is merged into one index node so the
/// re-shape's regroup re-derives that level's cuts and elections over the
/// complete frame. Top-down, adjusting the deeper path indices as children
/// concatenate. Long (leaf-forced) separators never join at index levels:
/// elections exclude them, so a piece boundary can never sit on one.
async fn merge_forced_index_runs<Key, Value, D, Env>(
    root: &mut TransientNode<Key, Value>,
    path: &mut [usize],
    co_paths: &mut [&mut Vec<usize>],
    env: &Env,
    reading: &Reading,
    manifest: &Manifest,
) -> Result<(bool, Vec<(usize, Vec<IndexPieceOrigin>)>), DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    D: Distribution,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let mut origins_by_remaining: Vec<(usize, Vec<IndexPieceOrigin>)> = Vec::new();
    let mut merged_any = false;
    let depths = path.len();
    for d in 1..depths {
        // The node at depth `d` has height `depths - d`, and a boundary
        // between height-k siblings is minted when height-(k-1) children
        // are grouped at threshold `BOTTOM_RANK + k`: a sibling seam whose
        // rank fails that threshold is a forced (ceiling) cut, not a coin
        // cut.
        let threshold = BOTTOM_RANK + (depths - d) as Rank;
        let at = path[d - 1];
        let parent_path = path[..d - 1].to_vec();

        let (lo, hi) = {
            let children = &follow(root, &parent_path)?.as_index()?.children;
            let forced = |i: usize| -> Result<bool, DialogSearchTreeError> {
                let separator = children[i].edge()?;
                Ok(separator.len() as u32 <= manifest.max_separator
                    && D::seam_rank(separator.hashed(), manifest) <= threshold)
            };
            let mut lo = at;
            while lo > 0 && forced(lo)? {
                lo -= 1;
            }
            let mut hi = at;
            while hi + 1 < children.len() && forced(hi + 1)? {
                hi += 1;
            }
            (lo, hi)
        };
        if lo == hi {
            continue;
        }

        // Remember each unchanged piece's persistent link before lifting so
        // the frame's regroup can pass it through when it reproduces the
        // piece byte-for-byte (see [`IndexPieceOrigin`]). The edited piece is
        // excluded — its subtree changed, so its link is stale.
        let piece_links: Vec<Option<Link>> = {
            let children = &follow(root, &parent_path)?.as_index()?.children;
            (lo..=hi)
                .map(|member| match &children[member] {
                    Node::Persistent(link) if member != at => Some(link.clone()),
                    _ => None,
                })
                .collect()
        };

        let parent = follow(root, &parent_path)?.as_index_mut()?;
        lift_all(&mut parent.children[lo..=hi], env, reading).await?;

        let parent = follow(root, &parent_path)?.as_index_mut()?;
        let pending = parent.novelty.take_all::<Key>()?;
        let members: Vec<Node<Key, Value>> = parent
            .children
            .splice(lo..=hi, std::iter::empty())
            .collect();
        let mut merged_children: Vec<Node<Key, Value>> = Vec::new();
        let mut carried: Vec<NoveltyEntry<Value>> = Vec::new();
        let mut origins: Vec<IndexPieceOrigin> = Vec::new();
        let mut member_starts: Vec<usize> = Vec::new();
        let mut lead = 0usize;
        for (offset, member) in members.into_iter().enumerate() {
            let TransientNode::Index(mut piece) = member.into_transient()? else {
                return Err(DialogSearchTreeError::Node(
                    "Forced index run member was not an index node".into(),
                ));
            };
            let piece_novelty = piece.novelty.take_all::<Key>()?;
            let start = merged_children.len();
            member_starts.push(start);
            // A piece with a stored link and no buffered ops of its own can be
            // passed through if the regroup reproduces its exact child range:
            // draining a quiet piece takes nothing, so its stored bytes still
            // stand. A buffered piece is disqualified — its ops were just
            // re-routed onto the merged layout, so its old link no longer
            // describes it.
            if piece_novelty.is_empty()
                && let Some(link) = piece_links[offset].clone()
            {
                origins.push(IndexPieceOrigin {
                    start,
                    end: start + piece.children.len(),
                    link,
                });
            }
            carried.extend(piece_novelty);
            if offset < at - lo {
                lead += piece.children.len();
            }
            merged_children.append(&mut piece.children);
        }
        let mut merged = TransientIndex {
            children: merged_children,
            novelty: Novelty::new(),
        };
        if !carried.is_empty() {
            let bounds = link_bounds(&merged.children)?;
            merged.novelty.route::<Key>(&bounds, carried)?;
        }
        let parent = follow(root, &parent_path)?.as_index_mut()?;
        parent
            .children
            .insert(lo, Node::Transient(TransientNode::Index(merged)));
        if !pending.is_empty() {
            let bounds = link_bounds(&parent.children)?;
            parent.novelty.route::<Key>(&bounds, pending)?;
        }
        path[d - 1] = lo;
        path[d] += lead;
        // Any other live path routed through the same parent recorded its
        // index against the pre-splice child list; remap it through the
        // merge, including into the merged node when the run absorbed it.
        for co_path in co_paths.iter_mut() {
            remap_through_merge(co_path, &parent_path, lo, hi, &member_starts);
        }
        merged_any = true;
        // `reshape_path` regroups the merged node's children when it is the
        // recursion's current `node` — reached after consuming the `d` path
        // entries down to and including the descent into it (`path[d - 1] =
        // lo`), so `depths - d` entries remain. That is where its child-index
        // origins must be consumed.
        if !origins.is_empty() {
            origins_by_remaining.push((depths - d, origins));
        }
    }
    Ok((merged_any, origins_by_remaining))
}

/// The forced-run check's verdict.
enum RunVerdict {
    /// The run's post-edit plan is byte-identical to the stored partition:
    /// skip the widening, the ordinary edit machinery handles the piece.
    Quiet,
    /// Not provably quiet: widen as before.
    Widen,
    /// A verified surgical min-insert: the run's election reproduces every
    /// stored boundary with the new minimum applied, and the edited
    /// piece's forced separator re-derives to `separator` — the SAME
    /// LENGTH as the stored one. Forced-long separators are never index
    /// anchors (`index_frame_cut_positions` excludes over-bound seams) and
    /// a link's weight reads only its separator's length, so a
    /// length-preserving rewrite changes no index-level election input at
    /// any ancestor — the edit may apply in place with the separator
    /// swapped and the parent's buffered ops re-homed, and every level
    /// above stays exactly as a full merge-and-regroup would leave it.
    SurgicalMin {
        /// The re-derived forced separator for the edited piece.
        separator: Vec<u8>,
    },
}

/// Whether a membership edit into a forced-run piece provably leaves the
/// run's stored partition byte-identical, so the backstop widening can be
/// skipped and the ordinary edit machinery applied to the edited piece
/// alone.
///
/// The check re-evaluates the regroup's complete decision pipeline
/// ([`cut_plan`](crate::node::transient::cut_plan)) over the run's
/// post-edit key sequence — streamed read-only, without lifting any piece
/// into the tree — and demands the predicted cuts land exactly on the
/// current piece boundaries, each carrying the forced mark it carries
/// today. On top of that exact-outcome test the edit must be strictly
/// interior to its piece (no new minimum, no boundary or terminal-entry
/// change, so none of the seam-rewriting gates downstream can fire), and
/// a delete must not sit beside a vetoed seam (the terminal-cut fusion
/// gates key off those). Any doubt returns `false`, which widens as
/// before.
///
/// Buffered novelty on the parent does not block the skip: the widening
/// itself elects anchors over STORED keys only — `merge_forced_run`
/// re-routes buffered ops by link boundary without ever feeding them to
/// the election — so when the plan check proves the boundaries
/// unchanged, that re-route is an identity and the buffers may stay
/// exactly where they are.
///
/// The point is cost: a passing check trades the merge's full
/// rebuild-and-re-encode of every piece in the run — plus the new blocks
/// that rebuild ships to every replica — for piece decodes and key hashes
/// the pieces already keep, leaving the untouched pieces byte-identical in
/// the store.
async fn forced_run_quiet<Key, Value, Env, D>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    edit: &Edit<Key, Value>,
    env: &Env,
    reading: &Reading,
    manifest: &Manifest,
) -> Result<RunVerdict, DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
    D: Distribution,
{
    if path.is_empty() || manifest.max_segment == 0 {
        return Ok(RunVerdict::Widen);
    }
    let at = path[path.len() - 1];
    let parent_path = &path[..path.len() - 1];
    let bound = manifest.max_separator as usize;

    // Run detection mirroring `merge_forced_run`: the maximal stretch of
    // children joined by forced (over-bound) separators around the edited
    // child.
    let (lo, hi) = {
        let children = &follow(root, parent_path)?.as_index()?.children;
        let mut lo = at;
        while lo > 0 && children[lo].separator()?.len() > bound {
            lo -= 1;
        }
        let mut hi = at;
        while hi + 1 < children.len() && children[hi + 1].separator()?.len() > bound {
            hi += 1;
        }
        (lo, hi)
    };
    if lo == hi {
        return Ok(RunVerdict::Widen);
    }

    // The edit must be strictly interior to its piece: a new minimum, a
    // first/last-entry change, or an append would engage the boundary
    // machinery (min-move separator rewrites, boundary-delete fusion,
    // terminal-cut checks), which re-decides seams without the election.
    //
    // ONE boundary shape gets a verified escape hatch instead of an
    // instant reject: an insert of a new minimum into a non-first piece
    // (`Err(0)`, the dominant reject on the SE replay at 83%). Its plan is
    // evaluated by the same compressed election — the simulation handles
    // any position — and on a full boundary match the piece's forced
    // separator is re-derived; if the new form has the SAME LENGTH as the
    // stored one, the edit is a `SurgicalMin`: forced-long separators are
    // never index anchors and link weights read only separator length, so
    // nothing above the parent's link bytes changes, exactly as a full
    // merge-and-regroup would leave it (which rebuilds the piece with the
    // same entries and this same separator, reusing everything else).
    let mut min_insert = false;
    {
        let TransientNode::Segment(leaf) = follow(root, path)? else {
            return Ok(RunVerdict::Widen);
        };
        let entries = leaf.entries();
        // Whether this boundary case must reject: a new minimum, a
        // first/last-entry change, or an append engages the boundary
        // machinery, which re-decides seams without the election.
        let reject = match edit {
            Edit::Upsert(entry) => match entries.binary_search_by(|e| e.key.cmp(&entry.key)) {
                Ok(0) => true,
                Ok(i) if i + 1 >= entries.len() => true,
                Ok(_) => false,
                Err(0) => {
                    min_insert = true;
                    false
                }
                Err(i) if i >= entries.len() => true,
                Err(_) => false,
            },
            Edit::Delete(key) => match entries.binary_search_by(|e| e.key.cmp(key)) {
                Ok(0) => true,
                Ok(i) if i + 1 >= entries.len() => true,
                Ok(i)
                    if D::vetoes(
                        entries[i - 1].key.as_ref(),
                        entries[i].key.as_ref(),
                        manifest,
                    ) || D::vetoes(
                        entries[i].key.as_ref(),
                        entries[i + 1].key.as_ref(),
                        manifest,
                    ) =>
                {
                    true
                }
                Ok(_) => false,
                Err(_) => true,
            },
        };
        if reject {
            return Ok(RunVerdict::Widen);
        }
    }
    if min_insert && at == lo {
        // The run's first piece carries a NATURAL (short) separator whose
        // rewrite is rank-relevant: no surgical escape.
        return Ok(RunVerdict::Widen);
    }

    // The compressed evaluation: verify the post-edit plan at piece
    // granularity over memoized summaries, streaming no untouched piece.
    // `None` (regime not met) falls back to the full entry stream for
    // interior edits, and widens for the min-insert shape (the stream
    // cannot license a surgical apply). In debug builds every compressed
    // interior verdict is pinned against the full stream's.
    let summaries =
        piece_summaries::<Key, Value, Env, D>(root, path, lo, hi, edit, env, reading, manifest)
            .await?;
    let compressed = summaries
        .as_deref()
        .and_then(|summaries| compressed_verdict::<D>(summaries, manifest));

    if min_insert {
        #[cfg(debug_assertions)]
        if let Some(verdict) = compressed {
            let full = streamed_run_quiet::<Key, Value, Env, D>(
                root, path, lo, hi, edit, env, reading, manifest,
            )
            .await?;
            debug_assert_eq!(
                verdict, full,
                "the compressed min-insert verdict must match the full streamed plan check"
            );
        }
        // A new minimum often flips its boundary seam's veto status (it
        // shares a longer prefix with the left neighbor than the old first
        // key did), putting the run outside the compressed regimes — the
        // measured dominant case. The full stream handles any regime and
        // gives the identical plan-and-marks guarantee, so it licenses the
        // surgical apply whenever the compressed evaluation cannot.
        let verdict = match compressed {
            Some(verdict) => verdict,
            None => {
                streamed_run_quiet::<Key, Value, Env, D>(
                    root, path, lo, hi, edit, env, reading, manifest,
                )
                .await?
            }
        };
        if !verdict {
            return Ok(RunVerdict::Widen);
        }
        let Edit::Upsert(entry) = edit else {
            return Ok(RunVerdict::Widen);
        };
        // The boundary's re-derived forced separator: previous piece's
        // last key (its summary is in hand after the compressed pass)
        // against the new minimum, exactly as the regroup's seal would
        // derive it. Only a LENGTH-preserving rewrite is surgical.
        enum Previous {
            Known(Vec<u8>),
            Stored(Link),
        }
        let (previous, stored_len) = {
            let children = &follow(root, parent_path)?.as_index()?.children;
            let previous = match &children[at - 1] {
                Node::Transient(TransientNode::Segment(segment)) => segment
                    .entries()
                    .last()
                    .map(|entry| Previous::Known(entry.key.as_ref().to_vec())),
                Node::Persistent(link) => Some(
                    match summaries
                        .as_ref()
                        .and_then(|summaries| summaries.get(at - 1 - lo))
                    {
                        Some(summary) => Previous::Known(summary.last_key.clone()),
                        None => Previous::Stored(link.clone()),
                    },
                ),
                Node::Transient(_) => None,
            };
            (previous, children[at].separator()?.len())
        };
        let previous_last = match previous {
            Some(Previous::Known(key)) => key,
            // The compressed pass summarized nothing (a sibling kept it
            // out of both regimes): read the piece, as that pass would
            // have.
            Some(Previous::Stored(link)) => {
                let piece = reading.node(env, &link.node).await?;
                let TransientNode::Segment(segment) =
                    TransientNode::<Key, Value>::open(&piece, link.separator.clone())?
                else {
                    return Ok(RunVerdict::Widen);
                };
                match segment.entries().last() {
                    Some(entry) => entry.key.as_ref().to_vec(),
                    None => return Ok(RunVerdict::Widen),
                }
            }
            None => return Ok(RunVerdict::Widen),
        };
        let separator =
            crate::distribution::cap::frame_separator(&previous_last, entry.key.as_ref(), manifest);
        return Ok(match separator {
            Some(separator) if separator.len() == stored_len => {
                RunVerdict::SurgicalMin { separator }
            }
            _ => RunVerdict::Widen,
        });
    }

    if let Some(verdict) = compressed {
        #[cfg(debug_assertions)]
        {
            let full = streamed_run_quiet::<Key, Value, Env, D>(
                root, path, lo, hi, edit, env, reading, manifest,
            )
            .await?;
            debug_assert_eq!(
                verdict, full,
                "the compressed quiet verdict must match the full streamed plan check"
            );
        }
        return Ok(if verdict {
            RunVerdict::Quiet
        } else {
            RunVerdict::Widen
        });
    }

    Ok(
        if streamed_run_quiet::<Key, Value, Env, D>(
            root, path, lo, hi, edit, env, reading, manifest,
        )
        .await?
        {
            RunVerdict::Quiet
        } else {
            RunVerdict::Widen
        },
    )
}

/// The full entry-streamed forced-run plan check: streams every piece's
/// keys and weights, simulates the edit, re-runs `cut_plan` and demands
/// the exact stored partition. The authoritative fallback (and debug
/// oracle) for `compressed_run_quiet`.
#[allow(clippy::too_many_arguments)]
async fn streamed_run_quiet<Key, Value, Env, D>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    lo: usize,
    hi: usize,
    edit: &Edit<Key, Value>,
    env: &Env,
    reading: &Reading,
    manifest: &Manifest,
) -> Result<bool, DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
    D: Distribution,
{
    let at = path[path.len() - 1];
    let parent_path = &path[..path.len() - 1];
    let run_at = at - lo;

    // The stored pieces are fetched and opened first; a transient sibling
    // is read where it lives. Every key is then borrowed from its own
    // entry, so a hash the plan below asks for stays with that entry: a
    // live one keeps it for the next check, and an opened one leaves it
    // with its stored leaf.
    let links: Vec<Option<Link>> = {
        let children = &follow(root, parent_path)?.as_index()?.children;
        let mut links = Vec::with_capacity(hi - lo + 1);
        for child in children.iter().take(hi + 1).skip(lo) {
            links.push(match child {
                Node::Persistent(link) => Some(link.clone()),
                Node::Transient(TransientNode::Segment(_)) => None,
                Node::Transient(_) => return Ok(false),
            });
        }
        links
    };
    let mut opened: Vec<Option<TransientSegment<Key, Value>>> = Vec::with_capacity(links.len());
    for link in links {
        opened.push(match link {
            None => None,
            Some(link) => {
                let persistent = reading.node(env, &link.node).await?;
                let TransientNode::Segment(segment) =
                    TransientNode::<Key, Value>::open(&persistent, link.separator.clone())?
                else {
                    return Ok(false);
                };
                Some(segment)
            }
        });
    }

    // Stream the run's keys and weights in key order, remembering each
    // piece's length so the current partition can be compared against the
    // recomputed plan.
    let children = &follow(root, parent_path)?.as_index()?.children;
    let mut keys: Vec<Hashed<'_>> = Vec::new();
    let mut weights: Vec<usize> = Vec::new();
    let mut piece_lens: Vec<usize> = Vec::with_capacity(opened.len());
    for (child, opened) in children.iter().take(hi + 1).skip(lo).zip(&opened) {
        let entries = match (opened, child) {
            (Some(segment), _) => segment.entries(),
            (None, Node::Transient(TransientNode::Segment(segment))) => segment.entries(),
            _ => return Ok(false),
        };
        piece_lens.push(entries.len());
        keys.extend(entries.iter().map(SegmentEntry::hashed));
        weights.extend(entries.iter().map(|entry| entry.weight(manifest)));
    }

    // Simulate the edit on the streamed sequence. The edit always lands in
    // the descent piece (`run_at`) — routing put it there — so that
    // piece's length adjusts directly. A key orders as its bytes do, so the
    // search compares bytes.
    match edit {
        Edit::Upsert(entry) => {
            match keys.binary_search_by(|key| key.bytes().cmp(entry.key.as_ref())) {
                Ok(i) => weights[i] = entry.weight(manifest),
                Err(i) => {
                    piece_lens[run_at] += 1;
                    keys.insert(i, entry.hashed());
                    weights.insert(i, entry.weight(manifest));
                }
            }
        }
        Edit::Delete(key) => {
            let Ok(i) = keys.binary_search_by(|candidate| candidate.bytes().cmp(key.as_ref()))
            else {
                return Ok(false);
            };
            piece_lens[run_at] -= 1;
            keys.remove(i);
            weights.remove(i);
        }
    }

    // Re-run the regroup's decision pipeline and demand the exact current
    // partition: every predicted cut on a current boundary, every current
    // boundary predicted, and every boundary still carrying its forced
    // mark (a coin cut landing on a boundary would flip the stored
    // separator to its natural form — different bytes, so widen).
    let (cut_after, forced_start) =
        crate::node::transient::cut_plan::<D>(&keys, &weights, manifest);
    let count = keys.len();
    let mut boundary = vec![false; count];
    let mut acc = 0usize;
    for len in &piece_lens[..piece_lens.len() - 1] {
        acc += len;
        if acc == 0 || acc > count {
            return Ok(false);
        }
        boundary[acc - 1] = true;
    }
    for j in 0..count.saturating_sub(1) {
        if cut_after[j] != boundary[j] {
            return Ok(false);
        }
        if boundary[j] && !forced_start[j + 1] {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The compressed forced-run plan check: verifies the post-edit plan at
/// piece granularity over memoized `PieceSummary` data
/// (`distribution::summary`), streaming no untouched piece.
///
/// Exact within two regimes, selected by the boundary seams' veto status:
///
/// - **Stretch** (every boundary vetoed): with every piece fully vetoed
///   inside, the window is one maximal stretch — no coin verdicts, no
///   ceiling candidates — and the plan reduces to the stretch backstop's
///   election at `max_segment`.
/// - **Ceiling** (every boundary accepted): banks reset at every
///   boundary, so coin verdicts are piece-local and carried by the
///   summaries (`interior_coin_cut` must be clear, and each boundary's
///   own verdict — `leaf_cut(last key, trailing bank + last weight)` —
///   must be no-cut); interior vetoed stretches must stay under
///   `max_segment` (the summary bounds them), and the plan reduces to the
///   frame ceiling's election over the window's single frame.
///
/// Both elections are evaluated by `cap::election_matches_boundaries` at
/// piece granularity. The edited piece's post-edit summary is built live
/// from the open leaf with the edit applied (its edge keys are unchanged
/// by the strict-interior guard, so the boundary seams stand).
///
/// Returns `Some(verdict)` — an EXACT quiet/widen answer — or `None` when
/// the run falls outside both regimes (mixed boundaries, a non-candidate
/// boundary, an over-weight interior stretch, a transient index sibling),
/// in which case the full entry stream decides.
///
/// In two parts: [`piece_summaries`] gathers each piece's summary, reading
/// the stored pieces through the env, reading, and [`compressed_verdict`]
/// decides over them. The summaries are handed back so the caller can read
/// a neighbouring piece's edge key from them without asking anyone again.
///
/// Returns `None` when a piece cannot be summarized (a transient index
/// sibling, an edit whose key the leaf does not hold).
#[allow(clippy::too_many_arguments)]
async fn piece_summaries<Key, Value, Env, D>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    lo: usize,
    hi: usize,
    edit: &Edit<Key, Value>,
    env: &Env,
    reading: &Reading,
    manifest: &Manifest,
) -> Result<
    Option<Vec<std::sync::Arc<crate::distribution::summary::PieceSummary>>>,
    DialogSearchTreeError,
>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
    D: Distribution,
{
    use crate::distribution::summary::PieceSummary;
    use std::sync::Arc;

    let at = path[path.len() - 1];
    let parent_path = &path[..path.len() - 1];

    // Pass 1 (sync, under the tree borrow): per piece, either a ready
    // summary — transient segments and the edited piece, summarized in
    // place — or the stored link to read and summarize. The edited piece
    // gets its POST-EDIT summary, built from the open leaf with the edit
    // applied, mirroring the full check's simulation.
    enum Pending {
        Ready(Arc<PieceSummary>),
        Fetch(Link),
    }
    let mut pieces: Vec<Pending> = Vec::with_capacity(hi - lo + 1);
    {
        let children = &follow(root, parent_path)?.as_index()?.children;
        for (index, child) in children.iter().enumerate().take(hi + 1).skip(lo) {
            if index == at {
                let Node::Transient(TransientNode::Segment(leaf)) = child else {
                    return Ok(None);
                };
                let entries = leaf.entries();
                let mut keys: Vec<Hashed<'_>> = Vec::with_capacity(entries.len() + 1);
                let mut weights: Vec<usize> = Vec::with_capacity(entries.len() + 1);
                for entry in entries {
                    keys.push(entry.hashed());
                    weights.push(entry.weight(manifest));
                }
                match edit {
                    Edit::Upsert(entry) => {
                        match entries.binary_search_by(|e| e.key.cmp(&entry.key)) {
                            Ok(i) => weights[i] = entry.weight(manifest),
                            Err(i) => {
                                keys.insert(i, entry.hashed());
                                weights.insert(i, entry.weight(manifest));
                            }
                        }
                    }
                    Edit::Delete(key) => match entries.binary_search_by(|e| e.key.cmp(key)) {
                        Ok(i) => {
                            keys.remove(i);
                            weights.remove(i);
                        }
                        Err(_) => return Ok(None),
                    },
                }
                pieces.push(Pending::Ready(Arc::new(PieceSummary::build::<D>(
                    &keys, &weights, manifest,
                ))));
            } else {
                match child {
                    Node::Persistent(link) => pieces.push(Pending::Fetch(link.clone())),
                    Node::Transient(TransientNode::Segment(segment)) => {
                        let entries = segment.entries();
                        let keys: Vec<Hashed<'_>> =
                            entries.iter().map(SegmentEntry::hashed).collect();
                        let weights: Vec<usize> =
                            entries.iter().map(|entry| entry.weight(manifest)).collect();
                        pieces.push(Pending::Ready(Arc::new(PieceSummary::build::<D>(
                            &keys, &weights, manifest,
                        ))));
                    }
                    Node::Transient(_) => return Ok(None),
                }
            }
        }
    }

    // Pass 2 (async): read the stored pieces (a read the environment
    // answers from what it keeps, when it keeps nodes) and take the summary
    // each node holds, or summarize it and keep the summary with the node,
    // so a piece is streamed only on its first touch per content change
    // for as long as the environment holds the node. The verdict needs every
    // piece, so they are read together: a run costs one round trip and not
    // one a piece.
    let summaries = join_all(pieces.into_iter().map(|pending| async move {
        let link = match pending {
            Pending::Ready(summary) => return Ok(Some(summary)),
            Pending::Fetch(link) => link,
        };
        let persistent: PersistentNode<Key, Value> = reading.node(env, &link.node).await?;
        if let Some(summary) = persistent.summary(manifest) {
            return Ok(Some(summary));
        }
        let TransientNode::Segment(segment) =
            TransientNode::<Key, Value>::open(&persistent, link.separator)?
        else {
            return Ok(None);
        };
        let entries = segment.entries();
        let keys: Vec<Hashed<'_>> = entries.iter().map(SegmentEntry::hashed).collect();
        let weights: Vec<usize> = entries.iter().map(|entry| entry.weight(manifest)).collect();
        let summary = PieceSummary::build::<D>(&keys, &weights, manifest);
        Ok(Some(persistent.summarize(manifest, summary)))
    }))
    .await;
    summaries.into_iter().collect()
}

/// The compressed check's verdict over a run's piece summaries: `Some` of
/// an EXACT quiet/widen answer within one of the two regimes, `None` when
/// the run falls outside both (see [`piece_summaries`]).
fn compressed_verdict<D: Distribution>(
    summaries: &[std::sync::Arc<crate::distribution::summary::PieceSummary>],
    manifest: &Manifest,
) -> Option<bool> {
    use crate::distribution::cap;

    // Regime selection by the boundary seams' veto status: all vetoed is
    // the stretch regime, all accepted the ceiling regime, and a mix
    // falls back to the full stream.
    if summaries.iter().any(|summary| summary.count == 0) {
        return None;
    }
    let mut vetoed_boundaries = 0usize;
    for pair in summaries.windows(2) {
        if D::vetoes(
            pair[0].last_key.as_slice(),
            pair[1].first_key.as_slice(),
            manifest,
        ) {
            vetoed_boundaries += 1;
        }
    }

    let (threshold, boundaries) = if vetoed_boundaries == summaries.len() - 1 {
        // Stretch regime: every piece fully vetoed inside, every boundary
        // a forced candidate; the plan is the stretch election alone.
        if summaries.iter().any(|summary| !summary.all_vetoed) {
            return None;
        }
        let mut boundaries = Vec::with_capacity(summaries.len() - 1);
        for pair in summaries.windows(2) {
            let left = pair[0].last_key.as_slice();
            let right = pair[1].first_key.as_slice();
            if !cap::is_forced_candidate(left, right, manifest) {
                return None;
            }
            boundaries.push((
                cap::shortest_separator_len(left, right),
                pair[1].first_hash.clone(),
            ));
        }
        let compressed: Vec<cap::CompressedPiece> = summaries
            .iter()
            .map(|summary| cap::CompressedPiece {
                count: summary.count,
                weight: summary.weight,
                interior: summary.stretch_interior.clone(),
            })
            .collect();
        return Some(cap::election_matches_boundaries(
            &compressed,
            &boundaries,
            manifest.max_segment as usize,
            manifest,
        ));
    } else if vetoed_boundaries == 0 {
        // Ceiling regime: banks reset at every (accepted) boundary, so
        // the summaries' piece-local coin verdicts are exact. A stored
        // piece is whole, so any interior coin cut means the plan does
        // not reproduce the stored partition — but only for verdicts the
        // edit cannot have changed; the edited piece's summary is
        // post-edit, so the claim holds uniformly. Interior vetoed
        // stretches over `max_segment` could hide stretch-backstop cuts
        // the summary cannot decide: fall back.
        if manifest.frame_ceiling() == 0 {
            return None;
        }
        if summaries
            .iter()
            .any(|summary| summary.max_stretch_weight > manifest.max_segment as usize)
        {
            return None;
        }
        if summaries.iter().any(|summary| summary.interior_coin_cut) {
            return Some(false);
        }
        let mut boundaries = Vec::with_capacity(summaries.len() - 1);
        for pair in summaries.windows(2) {
            let left = pair[0].last_key.as_slice();
            let right = pair[1].first_key.as_slice();
            if !cap::is_frame_candidate(left, right, manifest) {
                return None;
            }
            // The boundary seam's own coin verdict must be no-cut: a
            // natural cut here would store the short separator, not the
            // long forced form the stored partition carries.
            if D::leaf_cut(
                Hashed::known(left, &pair[0].last_hash),
                pair[0].trailing_bank + pair[0].last_weight,
                manifest,
            ) {
                return Some(false);
            }
            boundaries.push((
                cap::shortest_separator_len(left, right),
                pair[1].first_hash.clone(),
            ));
        }
        (manifest.frame_ceiling(), boundaries)
    } else {
        return None;
    };

    let compressed: Vec<cap::CompressedPiece> = summaries
        .iter()
        .map(|summary| cap::CompressedPiece {
            count: summary.count,
            weight: summary.weight,
            interior: summary.frame_interior.clone(),
        })
        .collect();
    Some(cap::election_matches_boundaries(
        &compressed,
        &boundaries,
        threshold,
        manifest,
    ))
}

/// Widens an edit's window to the whole force-split run around the leaf at
/// `path` — a vetoed stretch's pieces, an over-ceiling frame's pieces, or
/// both — merging them into a single segment carrying the run's own left
/// separator, updating `path`'s leaf position, and returning whether any
/// merge happened.
///
/// Forced anchors (`cap::forced_cut_positions`, `cap::frame_cut_positions`)
/// are pure functions of a whole run's keys, so an edit that changes any
/// piece's membership must re-shape the complete run, or differently
/// ordered edits would anchor against different subsets and diverge. A
/// run's pieces are found from stored structure alone: a separator longer
/// than `max_separator` is the self-identifying mark of a forced seam (both
/// anchor kinds store one; see `cap::forced_seam_separator`) and joins a
/// piece to its left sibling — no natural cut ever stores such a
/// separator, so the mark is exact for canonically built trees. Forced
/// seams never punch index cuts (the seam coin's length guard ranks them
/// 0), so a run's pieces are always contiguous children of one parent
/// index node and the scan never crosses a node boundary. A stitch can
/// still leave an over-long natural separator at a piece seam; that only
/// widens the window, and a wider regroup reproduces the same canonical
/// shape.
///
/// This is the arm-1 window machinery rescoped to where it is cheap: the
/// hard cap ran it for every over-target run (the common case in the SE
/// workload — a 7x regression); this widening reaches only force-split
/// runs, which are rare (vetoed clusters, or the coin's `e^(-ceiling/S)`
/// tail) and bounded by their own extent.
///
/// `incoming` are the edits about to land on the merged segment, which is
/// allocated with room for the entries they add.
async fn merge_forced_run<'edits, Key, Value, Env>(
    root: &mut TransientNode<Key, Value>,
    path: &mut [usize],
    co_paths: &mut [&mut Vec<usize>],
    env: &Env,
    reading: &Reading,
    manifest: &Manifest,
    incoming: impl Iterator<Item = &'edits Edit<Key, Value>>,
) -> Result<Option<Vec<PieceOrigin>>, DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    if path.is_empty() {
        return Ok(None);
    }
    let at = path[path.len() - 1];
    let parent_path = path[..path.len() - 1].to_vec();
    let bound = manifest.max_separator as usize;

    let (lo, hi) = {
        let children = &follow(root, &parent_path)?.as_index()?.children;
        let mut lo = at;
        while lo > 0 && children[lo].separator()?.len() > bound {
            lo -= 1;
        }
        let mut hi = at;
        while hi + 1 < children.len() && children[hi + 1].separator()?.len() > bound {
            hi += 1;
        }
        (lo, hi)
    };
    if lo == hi {
        return Ok(None);
    }
    #[cfg(test)]
    run_work::merged();

    // Untouched pieces may still be persistent links: remember each one's
    // link before lifting, so the regroup can pass unchanged pieces
    // through without re-encoding them ([`PieceOrigin`]). The edited leaf
    // itself is already transient and gets no origin.
    let mut piece_links: Vec<Option<Link>> = Vec::with_capacity(hi - lo + 1);
    {
        let children = &follow(root, &parent_path)?.as_index()?.children;
        for child in children.iter().take(hi + 1).skip(lo) {
            piece_links.push(match child {
                Node::Persistent(link) => Some(link.clone()),
                Node::Transient(_) => None,
            });
        }
    }
    let parent = follow(root, &parent_path)?.as_index_mut()?;
    lift_all(&mut parent.children[lo..=hi], env, reading).await?;

    // Merge the pieces into one segment carrying the stretch's left
    // separator. The parent's buffered ops are grouped by link boundaries,
    // which the merge just changed, so they are re-routed onto the new
    // layout.
    let parent = follow(root, &parent_path)?.as_index_mut()?;
    let pending = parent.novelty.take_all::<Key>()?;
    let members: Vec<Node<Key, Value>> = parent
        .children
        .splice(lo..=hi, std::iter::empty())
        .collect();
    let mut pieces = Vec::with_capacity(members.len());
    for member in members {
        let TransientNode::Segment(segment) = member.into_transient()? else {
            return Err(DialogSearchTreeError::Node(
                "Vetoed-stretch window member was not a leaf segment".into(),
            ));
        };
        pieces.push(segment.into_parts());
    }
    // The merged segment is sized up front to the stretch and to the keys
    // the incoming edits add (an upsert of a key no piece holds): it is
    // allocated once instead of grown (and copied) piece by piece, or by
    // the first insert.
    let added = incoming
        .filter(|edit| match edit {
            Edit::Upsert(entry) => !pieces.iter().any(|(entries, _)| {
                entries
                    .binary_search_by(|stored| stored.key.cmp(&entry.key))
                    .is_ok()
            }),
            Edit::Delete(_) => false,
        })
        .count();
    let mut entries = Vec::with_capacity(
        pieces
            .iter()
            .map(|(entries, _)| entries.len())
            .sum::<usize>()
            + added,
    );
    let mut separator = Separator::default();
    let mut origins: Vec<PieceOrigin> = Vec::new();
    for (offset, (segment_entries, segment_separator)) in pieces.into_iter().enumerate() {
        if offset == 0 {
            separator = segment_separator;
        }
        if let Some(link) = piece_links[offset].take() {
            origins.push(PieceOrigin {
                start: entries.len(),
                end: entries.len() + segment_entries.len(),
                link,
            });
        }
        entries.extend(segment_entries);
    }
    parent.children.insert(
        lo,
        Node::Transient(TransientNode::Segment(TransientSegment::new(
            entries, separator,
        ))),
    );
    if !pending.is_empty() {
        let bounds = link_bounds(&parent.children)?;
        parent.novelty.route::<Key>(&bounds, pending)?;
    }
    let leaf = path.len() - 1;
    path[leaf] = lo;
    // Any other live path routed through the same parent recorded its leaf
    // index against the pre-splice child list; remap it through the merge
    // (no member starts: a path cannot descend below a leaf).
    for co_path in co_paths {
        remap_through_merge(co_path, &parent_path, lo, hi, &[]);
    }
    Ok(Some(origins))
}

/// Remaps a recorded descent path through a forced-run merge that just
/// spliced the children `lo..=hi` of the node at `parent_path` into ONE
/// merged node inserted back at `lo`.
///
/// The widenings splice ancestors that OTHER live paths (the main edit
/// path, the right-neighbor path) may share with the path being widened;
/// without this remap those paths keep indices recorded against the
/// pre-splice child list and the later re-shape descends into the wrong —
/// or a nonexistent — child ("Re-shape path child index out of range" /
/// "descended into a node that was not lifted").
///
/// A path that does not route through `parent_path` is untouched. One
/// whose child index at that level sits right of the merged range shifts
/// left by the removed count. One inside the range now descends through
/// the merged node: `member_starts[k]` gives the number of children the
/// merged node had accumulated before absorbing member `lo + k`, which is
/// the offset the path's next-deeper index moves by (empty for a leaf
/// merge, where there is no deeper index to shift).
fn remap_through_merge(
    path: &mut [usize],
    parent_path: &[usize],
    lo: usize,
    hi: usize,
    member_starts: &[usize],
) {
    let depth = parent_path.len();
    if path.len() <= depth || &path[..depth] != parent_path {
        return;
    }
    let at = path[depth];
    if at > hi {
        path[depth] = at - (hi - lo);
    } else if at >= lo {
        path[depth] = lo;
        if let Some(&start) = member_starts.get(at - lo)
            && depth + 1 < path.len()
        {
            path[depth + 1] += start;
        }
    }
}

/// Walks `root` down the recorded child indices in `path`, lifting the node at
/// the end of the path to transient form, and returns a mutable reference to it.
///
/// Each index in `path` was produced by a prior descent step, so every node
/// along the way is already transient. Re-walking from the root each step (the
/// path is at most the tree height) avoids holding a borrow across the lift's
/// await.
fn follow<'a, Key, Value>(
    root: &'a mut TransientNode<Key, Value>,
    path: &[usize],
) -> Result<&'a mut TransientNode<Key, Value>, DialogSearchTreeError> {
    let mut node = root;
    for &at in path {
        match node {
            TransientNode::Index(index) => match &mut index.children[at] {
                Node::Transient(child) => node = child,
                Node::Persistent(_) => {
                    return Err(DialogSearchTreeError::Node(
                        "Path descended into a node that was not lifted".into(),
                    ));
                }
            },
            TransientNode::Segment(_) => {
                return Err(DialogSearchTreeError::Node(
                    "Path descended through a segment".into(),
                ));
            }
        }
    }
    Ok(node)
}

/// The leaf at the end of `path`, as [`follow`] finds it.
fn segment_at<'a, Key, Value>(
    root: &'a mut TransientNode<Key, Value>,
    path: &[usize],
) -> Result<&'a mut TransientSegment<Key, Value>, DialogSearchTreeError> {
    match follow(root, path)? {
        TransientNode::Segment(segment) => Ok(segment),
        TransientNode::Index(_) => Err(DialogSearchTreeError::Node(
            "Path did not reach a segment".into(),
        )),
    }
}

/// How many of the edits `ahead` land in the leaf at `path`, right after one
/// of `key` does.
fn room_wanted<Key, Value>(
    root: &TransientNode<Key, Value>,
    path: &[usize],
    key: &Key,
    ahead: &Upcoming<Key, Value>,
) -> Result<usize, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
{
    if ahead.read.is_empty() && ahead.rest.len() == 0 {
        return Ok(0);
    }
    let mut node = root;
    let mut bound = None;
    for &at in path {
        let TransientNode::Index(index) = node else {
            return Ok(0);
        };
        if let Some(next) = index.children.get(at + 1) {
            bound = Some(next.separator()?);
        }
        let Node::Transient(child) = &index.children[at] else {
            return Ok(0);
        };
        node = child;
    }
    Ok(match node {
        TransientNode::Segment(_) => ahead.within(key.as_ref(), bound),
        TransientNode::Index(_) => 0,
    })
}

/// Ensures `node` is transient, loading and opening it from storage if it is
/// still a persistent reference.
async fn lift<Key, Value, Env>(
    node: &mut Node<Key, Value>,
    env: &Env,
    reading: &Reading,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    if let Node::Persistent(link) = node {
        let persistent = reading.node(env, &link.node).await?;
        // Measurement-only (uncommitted, env-gated) lift breadcrumb.
        dialog_storage::dup_audit::note_lift(link.node.as_bytes(), "edit_lift");
        // The link's separator is the seam at the opened subtree's left edge;
        // it moves onto the transient node (a segment stores it, an index
        // derives it from its first child's link).
        let separator = link.separator.clone();
        *node = TransientNode::open(&persistent, separator)?.into();
    }
    Ok(())
}

/// [`lift`]s every one of `nodes`, reading the stored ones together: each is
/// needed, so a run of them costs one round trip and not one a node. Where
/// several fail, the error is that of the first node, not of the first to
/// answer.
async fn lift_all<Key, Value, Env>(
    nodes: &mut [Node<Key, Value>],
    env: &Env,
    reading: &Reading,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    join_all(nodes.iter_mut().map(|node| lift(node, env, reading)))
        .await
        .into_iter()
        .collect()
}

/// Lifts the left spine of the subtree immediately to the right of `path`, so a
/// boundary delete at the end of the leaf reached by `path` can fuse the
/// orphaned entries with that neighbor's leftmost leaf during the re-shape.
///
/// The neighbor is found by climbing `path` to the deepest ancestor that still
/// has a child after the one `path` descended into (the lowest common ancestor
/// of the two leaves), then walking that next child's leftmost edge down to its
/// leaf, lifting each node on the way. Returns the path to the neighbor's
/// leftmost leaf, or `None` when `path` already reaches the rightmost leaf and
/// there is no neighbor to fuse with.
async fn lift_right_neighbor_spine<Key, Value, Env>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    env: &Env,
    reading: &Reading,
) -> Result<Option<Vec<usize>>, DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    // Find the deepest ancestor with a right sibling of the descended child, and
    // build the path to that sibling: the ancestor prefix, then the next index.
    let mut neighbor_path: Option<Vec<usize>> = None;
    for depth in (0..path.len()).rev() {
        let ancestor = follow(root, &path[..depth])?;
        if let TransientNode::Index(index) = ancestor
            && path[depth] + 1 < index.children.len()
        {
            let mut prefix = path[..depth].to_vec();
            prefix.push(path[depth] + 1);
            neighbor_path = Some(prefix);
            break;
        }
    }

    let Some(mut neighbor_path) = neighbor_path else {
        return Ok(None);
    };

    // Lift the right sibling itself (the last index in `neighbor_path`) so the
    // leftmost descent below can follow into it; the descent only lifts the
    // first child at each deeper level, never the sibling it starts from.
    let sibling = neighbor_path[neighbor_path.len() - 1];
    let parent = follow(root, &neighbor_path[..neighbor_path.len() - 1])?;
    lift(&mut parent.as_index_mut()?.children[sibling], env, reading).await?;

    // Walk the neighbor subtree's leftmost edge to its leaf, lifting each node so
    // the whole spine is transient.
    loop {
        let node = follow(root, &neighbor_path)?;
        match node {
            TransientNode::Index(index) => {
                lift(&mut index.children[0], env, reading).await?;
                neighbor_path.push(0);
            }
            TransientNode::Segment(_) => break,
        }
    }

    Ok(Some(neighbor_path))
}

/// Lifts the right spine of the subtree immediately to the left of `path`, so
/// a left fusion (a min-move whose seam rank drop dissolves an index cut) can
/// merge the edited subtree into that neighbor during the re-shape.
///
/// The mirror of [`lift_right_neighbor_spine`]: the neighbor is found by
/// climbing `path` to the deepest ancestor whose descended child has a left
/// sibling, then walking that sibling's rightmost edge down to its leaf,
/// lifting each node on the way. Returns the path to the neighbor's rightmost
/// leaf, or `None` when `path` runs along the tree's leftmost edge.
async fn lift_left_neighbor_spine<Key, Value, Env>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    env: &Env,
    reading: &Reading,
) -> Result<Option<Vec<usize>>, DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let mut neighbor_path: Option<Vec<usize>> = None;
    for depth in (0..path.len()).rev() {
        let ancestor = follow(root, &path[..depth])?;
        if let TransientNode::Index(_) = ancestor
            && path[depth] > 0
        {
            let mut prefix = path[..depth].to_vec();
            prefix.push(path[depth] - 1);
            neighbor_path = Some(prefix);
            break;
        }
    }

    let Some(mut neighbor_path) = neighbor_path else {
        return Ok(None);
    };

    // Lift the left sibling itself so the rightmost descent below can follow
    // into it.
    let sibling = neighbor_path[neighbor_path.len() - 1];
    let parent = follow(root, &neighbor_path[..neighbor_path.len() - 1])?;
    lift(&mut parent.as_index_mut()?.children[sibling], env, reading).await?;

    // Walk the neighbor subtree's rightmost edge to its leaf, lifting each
    // node so the whole spine is transient.
    loop {
        let node = follow(root, &neighbor_path)?;
        match node {
            TransientNode::Index(index) => {
                let last = index.children.len() - 1;
                lift(&mut index.children[last], env, reading).await?;
                neighbor_path.push(last);
            }
            TransientNode::Segment(_) => break,
        }
    }

    Ok(Some(neighbor_path))
}

/// Re-shapes the path from `node` down to the target leaf after applying `edit`,
/// returning the canonical run of nodes that should replace `node` in its
/// parent.
///
/// This recurses to the leaf, applies the edit to its entries, re-cuts the leaf
/// into segments by rank, then on the way back up splices each rebuilt run into
/// its parent's child list and re-cuts that list at the parent's level. An empty
/// run propagates a removal (an emptied segment, or an index left childless),
/// matching the sequential shaper's `remove_from_path`.
///
/// `height` is the height of `node` (0 for the leaf). A node at height `h`
/// groups its height-`h - 1` children with the level-`h` threshold.
///
/// `left_fuse` names the depth (relative to `node`) of the ancestor at which
/// the rebuilt run's head must fuse into its left sibling, when the edit
/// dissolved the cut at the edited subtree's left edge; see [`fuse_left_run`].
// The leaf-origin slice rides to the leaf arm and the index-origin map to the
// index arm; grouping the arguments would hide which levels consume which.
#[allow(clippy::too_many_arguments)]
fn reshape_path<Key, Value, D>(
    node: &mut TransientNode<Key, Value>,
    path: &[usize],
    edit: Option<Edit<Key, Value>>,
    height: Rank,
    left_fuse: Option<usize>,
    manifest: &Manifest,
    origins: &[PieceOrigin],
    index_origins: &[(usize, Vec<IndexPieceOrigin>)],
    widened: bool,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    match path.split_first() {
        None => {
            // The leaf: apply the edit and re-cut its entries into segments.
            let TransientNode::Segment(segment) = node else {
                return Err(DialogSearchTreeError::Node(
                    "Reshape reached an index where a leaf was expected".into(),
                ));
            };
            // An edit not yet applied (a batch applies its edits to the
            // merged run before the re-shape) lands here.
            let mut adjusted = origins.to_vec();
            if let Some(edit) = edit {
                land(segment, edit, &mut adjusted);
            }
            // The segment's separator becomes the floor for the regrouped
            // run: its first group re-derives against it, and an emptied
            // segment propagates its removal through the boundary-delete
            // paths, which have the neighbor's keys in memory.
            #[cfg(test)]
            run_work::recut();
            let floor = std::mem::take(&mut segment.separator).into_bytes();
            let run = regroup_entries_reusing::<Key, Value, D>(
                segment.take_entries(),
                floor,
                manifest,
                &adjusted,
            );
            Ok((run, Vec::new()))
        }
        Some((&at, rest)) => {
            let child = node.child_mut(at)?;
            let child_separator = child.separator()?.to_vec();
            let (replacement, lifted) = reshape_path::<Key, Value, D>(
                child,
                rest,
                edit,
                height - 1,
                left_fuse.and_then(|depth| depth.checked_sub(1)),
                manifest,
                origins,
                index_origins,
                widened,
            )?;
            // Identity fast path: the child re-cut to exactly one piece whose
            // left-edge separator is unchanged. This node's separator SET is
            // then identical, and every index-level decision — seam ranks,
            // link weights, frame ceilings, anchor elections — reads only
            // separators, so the splice-and-regroup below would reproduce
            // this node verbatim (regrouping is deterministic and this node
            // is itself the output of a prior regroup over the same
            // separators). Skip it: put the piece back and keep every
            // buffered link — and its sealed or cached encoding — exactly
            // where it is, instead of decoding, re-routing, and re-encoding
            // the whole buffer for a shape that cannot change. (Measured:
            // per-edit `take_all` of en-route buffers was the dominant term
            // of the at-scale commit cost under fat caps.)
            //
            // A widened edit is excluded outright: the forced-run merges
            // fused stored pieces into one deliberately oversized window
            // that ONLY the regroup re-splits, so on those paths the
            // regroup must run even when the child re-cut to itself.
            if !widened
                && left_fuse != Some(0)
                && lifted.is_empty()
                && replacement.len() == 1
                && replacement[0]
                    .separator()
                    .map(|separator| separator == child_separator.as_slice())
                    .unwrap_or(false)
            {
                let index = node.as_index_mut()?;
                index.children[at] = replacement
                    .into_iter()
                    .next()
                    .expect("the replacement has exactly one piece");
                let kept = std::mem::replace(
                    node,
                    TransientNode::Segment(TransientSegment::new(Vec::new(), Vec::new())),
                );
                return Ok((vec![Node::Transient(kept)], Vec::new()));
            }
            // Regrouping replaces `node` with a run of new nodes, so the ops
            // buffered here have nowhere to live unless they are carried over:
            // they are pending against this subtree, and the run covers exactly
            // that subtree.
            // The ops lifted off the child are deeper (older) than this
            // node's own buffer, so they precede it; `carry_novelty`'s
            // stable re-sort then keeps the newest op for a key last.
            let lifted = older_first(lifted, node.as_index_mut()?.novelty.take_all::<Key>()?);
            let children = &mut node.as_index_mut()?.children;
            let (run, fused) = if left_fuse == Some(0) {
                // The replacement's left-edge seam rank dropped: its head
                // must merge into the left sibling. The edited child is
                // consumed by its replacement either way.
                children.remove(at);
                fuse_left_run::<Key, Value, D>(children, at, replacement, height, manifest)?
            } else {
                // This node is a widened frame when the index widening left
                // origins keyed by the path length that reaches it. The
                // splice replaces the edited child (index `at`) with its
                // `replacement` run, shifting every unchanged piece after it;
                // the pass-through origins are adjusted to the post-splice
                // child indices so the regroup can reuse them verbatim.
                let reuse = index_origins
                    .iter()
                    .find(|(remaining, _)| *remaining == path.len())
                    .map(|(_, origins)| adjust_index_origins(origins, at, replacement.len()));
                (
                    match reuse {
                        Some(reuse) => splice_and_regroup_reusing::<Key, Value, D>(
                            children,
                            at..at + 1,
                            replacement,
                            height,
                            manifest,
                            reuse,
                            &lifted,
                        )?,
                        None => splice_and_regroup::<Key, Value, D>(
                            children,
                            at..at + 1,
                            replacement,
                            height,
                            manifest,
                        )?,
                    },
                    Vec::new(),
                )
            };
            // So are the ops a fusion lifts off the nodes it dismantles.
            carry_covered::<Key, Value>(run, older_first(fused, lifted))
        }
    }
}

/// Applies `edit` to `segment` and keeps `origins` in step with it.
///
/// The edit's landing position decides which origin pieces stay reusable:
/// the piece it lands inside is dirty and dropped, later pieces shift by the
/// entry-count delta, earlier ones stand.
fn land<Key, Value>(
    segment: &mut TransientSegment<Key, Value>,
    edit: Edit<Key, Value>,
    origins: &mut Vec<PieceOrigin>,
) where
    Key: self::Key,
    Value: self::Value,
{
    let (landed, shift) = match &edit {
        Edit::Upsert(entry) => match segment
            .entries()
            .binary_search_by(|e| e.key.cmp(&entry.key))
        {
            Ok(at) => (at, 0isize),
            Err(at) => (at, 1),
        },
        Edit::Delete(key) => match segment.entries().binary_search_by(|e| e.key.cmp(key)) {
            Ok(at) => (at, -1isize),
            Err(at) => (at, 0),
        },
    };
    apply_to_segment(segment, edit);
    origins.retain_mut(|origin| {
        // An insert AT a piece's start slips in front of it; only a strictly
        // interior landing (or a hit, for updates and deletes) dirties the
        // piece.
        let dirty = if shift == 1 {
            origin.start < landed && landed < origin.end
        } else {
            origin.start <= landed && landed < origin.end
        };
        if dirty {
            return false;
        }
        if landed <= origin.start {
            origin.start = (origin.start as isize + shift) as usize;
            origin.end = (origin.end as isize + shift) as usize;
        }
        true
    });
}

/// The changes an integration opens the nodes of together.
struct Window<Key, Value> {
    changes: VecDeque<Change<Key, Value>>,
    /// How many changes of the window were taken before these.
    before: usize,
    /// The stored nodes the paths of the window's changes stop at.
    stops: HashSet<Blake3Hash>,
    /// The one the last path stopped at.
    last: Option<Blake3Hash>,
    /// Whether the window holds the last of the changes.
    ended: bool,
}

impl<Key, Value> Default for Window<Key, Value> {
    fn default() -> Self {
        Self {
            changes: VecDeque::new(),
            before: 0,
            stops: HashSet::new(),
            last: None,
            ended: false,
        }
    }
}

impl<Key, Value> Window<Key, Value> {
    /// Whether the window names enough distinct stored nodes to be worth a
    /// round trip, or has reached its ceiling. It is widened by
    /// [`OPEN_LOOKAHEAD`] changes at a time until it does.
    fn is_full(&self) -> bool {
        let taken = self.before + self.changes.len();
        taken >= OPEN_LOOKAHEAD_MAX
            || taken > 0 && taken.is_multiple_of(OPEN_LOOKAHEAD) && self.stops.len() >= OPEN_WIDTH
    }

    /// Start over, with no change taken.
    fn reset(&mut self) {
        self.changes.clear();
        self.stops.clear();
        (self.before, self.last) = (0, None);
    }

    /// The window that takes what this one has not, into `changes`.
    fn continued(&mut self, changes: VecDeque<Change<Key, Value>>) -> Self {
        Self {
            changes,
            before: self.before + self.changes.len(),
            stops: mem::take(&mut self.stops),
            last: self.last.take(),
            ended: false,
        }
    }

    /// Put the changes of `rest`, which [`continued`](Self::continued) this
    /// one, behind its own, and answer the room they were held in.
    fn join(&mut self, mut rest: Self) -> VecDeque<Change<Key, Value>> {
        if self.changes.is_empty() {
            mem::swap(&mut self.changes, &mut rest.changes);
        }
        self.changes.append(&mut rest.changes);
        (self.stops, self.ended) = (rest.stops, rest.ended);
        rest.changes
    }

    /// Note that the path of a change stops at `stop`. Changes come in the
    /// order of their keys, so most stop where the one before them did.
    fn stop_at(&mut self, stop: &Blake3Hash) {
        if self.last.as_ref() != Some(stop) {
            self.stops.insert(stop.clone());
            self.last = Some(stop.clone());
        }
    }
}

/// A stored node that is being read, where the paths of changes stop.
struct Stop<'a, Key, Value> {
    /// The paths, by position among the changes.
    paths: Vec<usize>,
    /// What handed them to the node.
    above: Above<'a, Key, Value>,
}

impl<'a, Key, Value> Stop<'a, Key, Value> {
    fn below(above: Above<'a, Key, Value>) -> Self {
        Self {
            paths: Vec::new(),
            above,
        }
    }
}

/// Where a path leaves the indexes a batch holds in memory, and the keys
/// whose paths leave them there too.
struct Exit<'a, Key, Value> {
    /// The root, where it is not read yet.
    root: Option<&'a Blake3Hash>,
    /// The last index in memory, and the child of it the path takes.
    above: Above<'a, Key, Value>,
    /// The first of those keys, where a path that goes before it goes
    /// elsewhere.
    from: Option<&'a [u8]>,
    /// The first key after them.
    to: Option<&'a [u8]>,
}

impl<'a, Key, Value> Exit<'a, Key, Value> {
    /// Whether the path of `key` leaves here too.
    fn takes(&self, key: &[u8]) -> bool {
        self.to.is_none_or(|to| key < to) && self.from.is_none_or(|from| from <= key)
    }

    /// The node the path goes on with, where that one is stored.
    fn stored(&self) -> Option<&'a Blake3Hash> {
        match &self.above {
            Above::Spine(children, at) => match &children[*at] {
                Node::Persistent(link) => Some(&link.node),
                Node::Transient(_) => None,
            },
            _ => self.root,
        }
    }
}

/// The index a path went through last, and which of its children the path
/// took.
enum Above<'a, Key, Value> {
    /// None: the path is at the root.
    Nothing,
    /// One the batch holds in memory, by its children.
    Spine(&'a [Node<Key, Value>], usize),
    /// A stored one.
    Stored(PersistentNode<Key, Value>, usize),
}

impl<Key, Value> Above<'_, Key, Value>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// The stored pieces beside the child the path took, where that child
    /// is a piece of a force-split run. None where it is not, or where the
    /// index does not read, which the descent reports. `manifest` is the
    /// batch's, which a stored index carries itself.
    fn stored_pieces_beside(&self, manifest: Option<&Manifest>) -> Vec<Blake3Hash> {
        let bound = |manifest: &Manifest| match manifest.max_segment {
            0 => None,
            _ => Some(manifest.max_separator as usize),
        };
        match self {
            Above::Nothing => Vec::new(),
            Above::Spine(children, at) => {
                let Some(bound) = manifest.and_then(bound) else {
                    return Vec::new();
                };
                let forced = |at: usize| {
                    children[at]
                        .separator()
                        .is_ok_and(|separator| separator.len() > bound)
                };
                let (lo, hi) = forced_run_around(*at, children.len(), forced);
                let mut pieces = Vec::with_capacity(hi - lo);
                for piece in (lo..=hi).filter(|piece| piece != at) {
                    if let Node::Persistent(link) = &children[piece] {
                        pieces.push(link.node.clone());
                    }
                }
                pieces
            }
            Above::Stored(node, at) => {
                let (Ok(index), Ok(manifest)) = (node.as_index(), node.manifest()) else {
                    return Vec::new();
                };
                let Some(bound) = bound(&manifest) else {
                    return Vec::new();
                };
                let forced = |at: usize| index.separator_len(at).is_ok_and(|len| len > bound);
                let (lo, hi) = forced_run_around(*at, index.len(), forced);
                let mut pieces = Vec::with_capacity(hi - lo);
                for piece in (lo..=hi).filter(|piece| piece != at) {
                    pieces.extend(index.hash_at(piece).ok().cloned());
                }
                pieces
            }
        }
    }
}

/// The children of an index around the one at `at`, both ends included,
/// that a force-split run joins: neighbors joined where the later one's
/// separator is a `forced` one. Of `at` alone where it is no piece of a run.
fn forced_run_around(at: usize, len: usize, forced: impl Fn(usize) -> bool) -> (usize, usize) {
    let mut lo = at;
    while lo > 0 && forced(lo) {
        lo -= 1;
    }
    let mut hi = at;
    while hi + 1 < len && forced(hi + 1) {
        hi += 1;
    }
    (lo, hi)
}

/// The children `lo..=hi` of the leaf's parent that make up the
/// force-split run around the leaf at `path`, or `None` when the leaf is
/// no piece of one: the maximal stretch joined by forced (over-bound)
/// separators, as [`forced_run_quiet`] and [`merge_forced_run`] find it.
fn forced_run_extent<Key, Value>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    manifest: &Manifest,
) -> Result<Option<(usize, usize)>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
{
    let Some((&at, parent_path)) = path.split_last() else {
        return Ok(None);
    };
    if manifest.max_segment == 0 {
        return Ok(None);
    }
    let children = &follow(root, parent_path)?.as_index()?.children;
    let bound = manifest.max_separator as usize;
    let mut lo = at;
    while lo > 0 && children[lo].separator()?.len() > bound {
        lo -= 1;
    }
    let mut hi = at;
    while hi + 1 < children.len() && children[hi + 1].separator()?.len() > bound {
        hi += 1;
    }
    Ok((lo != hi).then_some((lo, hi)))
}

/// How many edits at the front of `ahead` route into the force-split run
/// `lo..=hi` among the children of the leaf's parent. Counted from
/// separators alone, before the run is merged: it decides whether the run
/// is widened at once, and which edits the merged segment is sized for.
/// Which of them are applied to the run is decided after the merge, by
/// [`take_run_edits`].
fn run_followers<Key, Value>(
    root: &TransientNode<Key, Value>,
    path: &[usize],
    (lo, hi): (usize, usize),
    ahead: &mut Upcoming<Key, Value>,
) -> Result<usize, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
{
    let Some((_, parent_path)) = path.split_last() else {
        return Ok(0);
    };
    let Some(TransientNode::Index(parent)) = reach(root, parent_path, None)? else {
        return Ok(0);
    };
    let children = &parent.children;
    let mut followers = 0;
    while let Some(edit) = ahead.get(followers)? {
        if reach(root, parent_path, Some(edit.key()))?.is_none()
            || !(lo..=hi).contains(&child_for::<Key, Value>(children, edit.key().as_ref())?)
        {
            break;
        }
        followers += 1;
    }
    Ok(followers)
}

/// The node at `path` below `root`, when every node on the way is
/// transient and, if a `key` is given, the key routes along `path` (the
/// child [`child_for`] picks at each level is the one `path` names).
fn reach<'a, Key, Value>(
    root: &'a TransientNode<Key, Value>,
    path: &[usize],
    key: Option<&Key>,
) -> Result<Option<&'a TransientNode<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
{
    let mut node = root;
    for &at in path {
        let TransientNode::Index(index) = node else {
            return Ok(None);
        };
        if let Some(key) = key
            && child_for::<Key, Value>(&index.children, key.as_ref())? != at
        {
            return Ok(None);
        }
        match index.children.get(at) {
            Some(Node::Transient(child)) => node = child,
            _ => return Ok(None),
        }
    }
    Ok(Some(node))
}

/// Takes the edits at the front of `ahead` that land strictly inside the
/// merged run at `path` and applies them to it, in order, keeping
/// `origins` in step. Stops at the first edit that does not; it is left on
/// `ahead` for the next pass.
///
/// An edit is taken only when, applied on its own to this merged run, it
/// would reach the same plain re-shape of the run the batch's first edit
/// reached, with no neighbor in it:
///
/// - it sorts strictly above the run's first key, so it routes to this
///   leaf (a key below it may route to the leaf on the left) and leaves the
///   run's minimum, and with it the run's left separator, where they are;
/// - it sorts strictly below the run's last key, so its last entry, which
///   a boundary delete or an orphan append would fuse rightward, stands;
/// - the run's terminal decision ([`terminal_cut`]) comes out the same
///   after it, so the cut that closes the run on the right neither
///   dissolves (the rightward fusion a single edit takes when a delete
///   defunds it) nor appears.
///
/// The regroup that follows then re-derives every interior cut of the run
/// from its entries, as it does after one edit. Like the descent of a
/// single edit, taking one drops any op its key has buffered on the path.
fn take_run_edits<Key, Value, D>(
    root: &mut TransientNode<Key, Value>,
    path: &[usize],
    ahead: &mut Upcoming<Key, Value>,
    origins: &mut Vec<PieceOrigin>,
    manifest: &Manifest,
) -> Result<usize, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    let terminal = match follow(root, path)? {
        TransientNode::Segment(segment) if !segment.entries().is_empty() => {
            terminal_cut::<Key, Value, D>(segment.entries(), None, manifest)
        }
        _ => return Ok(0),
    };
    let mut taken = 0;
    while let Some(edit) = ahead.get(0)? {
        let TransientNode::Segment(segment) = follow(root, path)? else {
            break;
        };
        let entries = segment.entries();
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            break;
        };
        // The run's minimum stands: the edit sorts above its first entry.
        if edit.key() <= &first.key {
            #[cfg(test)]
            run_work::refused_minimum();
            break;
        }
        // The run's last entry stands: the edit sorts below it.
        if edit.key() >= &last.key {
            break;
        }
        let landing = match edit {
            Edit::Upsert(entry) => match entries.binary_search_by(|e| e.key.cmp(&entry.key)) {
                Ok(at) => Landing::Update(at, entry),
                Err(at) => Landing::Insert(at, entry),
            },
            Edit::Delete(key) => match entries.binary_search_by(|e| e.key.cmp(key)) {
                Ok(at) => Landing::Remove(at),
                Err(_) => Landing::Absent,
            },
        };
        // The cut closing the run is decided as it was.
        if terminal_cut::<Key, Value, D>(entries, Some(landing), manifest) != terminal {
            #[cfg(test)]
            run_work::refused_terminal();
            break;
        }
        let edit = ahead
            .pop_front()?
            .ok_or_else(|| DialogSearchTreeError::Node("The edit just read is gone".into()))?;
        for depth in 0..path.len() {
            follow(root, &path[..depth])?
                .as_index_mut()?
                .novelty
                .remove_key::<Key>(path[depth], edit.key().as_ref())?;
        }
        let TransientNode::Segment(segment) = follow(root, path)? else {
            return Err(DialogSearchTreeError::Node(
                "Path did not reach a segment".into(),
            ));
        };
        land(segment, edit, origins);
        taken += 1;
        #[cfg(test)]
        run_work::taken();
    }
    Ok(taken)
}

/// Where an edit taken into a merged run lands among its entries.
enum Landing<'a, Key, Value> {
    /// A new entry, inserted at this index.
    Insert(usize, &'a SegmentEntry<Key, Value>),
    /// A new value for the entry at this index.
    Update(usize, &'a SegmentEntry<Key, Value>),
    /// The entry at this index removed.
    Remove(usize),
    /// A delete of a key the run does not hold: nothing changes.
    Absent,
}

/// The decision on the seam after the last of `entries`, as the regroup
/// takes it under the banked coin, after `landing` (or as they stand):
/// [`Distribution::leaf_cut`] of the last entry with the weight of the
/// vetoed stretch it ends ([`trailing_stretch_weight`] over the edited
/// sequence). `landing` never touches the last entry.
fn terminal_cut<Key, Value, D>(
    entries: &[SegmentEntry<Key, Value>],
    landing: Option<Landing<'_, Key, Value>>,
    manifest: &Manifest,
) -> bool
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    let count = entries.len();
    let last = &entries[count - 1];
    // The edited sequence, read by index without building it.
    let len = match landing {
        Some(Landing::Insert(..)) => count + 1,
        Some(Landing::Remove(_)) => count - 1,
        _ => count,
    };
    let at = |index: usize| -> (&[u8], usize) {
        let stored = |index: usize| {
            let entry = &entries[index];
            (entry.key.as_ref(), entry.weight(manifest))
        };
        match &landing {
            Some(Landing::Insert(position, entry)) => match index.cmp(position) {
                std::cmp::Ordering::Less => stored(index),
                std::cmp::Ordering::Equal => (entry.key.as_ref(), entry.weight(manifest)),
                std::cmp::Ordering::Greater => stored(index - 1),
            },
            Some(Landing::Update(position, entry)) if index == *position => {
                (entries[*position].key.as_ref(), entry.weight(manifest))
            }
            Some(Landing::Remove(position)) if index >= *position => stored(index + 1),
            _ => stored(index),
        }
    };
    let mut index = len - 1;
    let (mut key, mut bank) = at(index);
    while index > 0 {
        let (previous, weight) = at(index - 1);
        if !D::vetoes(previous, key, manifest) {
            break;
        }
        index -= 1;
        key = previous;
        bank += weight;
    }
    D::leaf_cut(last.hashed(), bank, manifest)
}

/// The ops of `older`, then those of `newer`. Mostly one of them is empty,
/// and the other is handed on as it is.
fn older_first<Value>(
    mut older: Vec<NoveltyEntry<Value>>,
    newer: Vec<NoveltyEntry<Value>>,
) -> Vec<NoveltyEntry<Value>> {
    if older.is_empty() {
        return newer;
    }
    older.extend(newer);
    older
}

/// Attaches to `run` the ops of `novelty` it covers, as [`carry_novelty`]
/// does, and returns the rest: the ops below the run's left edge.
///
/// An edit can move that edge to the right: a delete of the first key of the
/// run's first leaf, whose separator is then derived from the key after it. A
/// key between the two edges is read in the node on the left from then on,
/// so an op of it that stayed here would never be found there, and would
/// still hide what is written there later. The caller hands such ops to the
/// parent, whose links cover both nodes. They are older than the parent's own
/// ops.
fn carry_covered<Key, Value>(
    run: Vec<Node<Key, Value>>,
    novelty: Vec<NoveltyEntry<Value>>,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    let Some(first) = run.first() else {
        return Ok((run, novelty));
    };
    let edge = first.separator()?;
    // Few edits move the edge past an op, so the ops are split only then.
    if novelty.iter().all(|entry| entry.key.as_slice() >= edge) {
        return Ok((carry_novelty::<Key, Value>(run, novelty)?, Vec::new()));
    }
    let (below, covered): (Vec<_>, Vec<_>) = novelty
        .into_iter()
        .partition(|entry| entry.key.as_slice() < edge);
    Ok((carry_novelty::<Key, Value>(run, covered)?, below))
}

/// Re-attaches ops to a run of nodes that replaced the node holding them.
///
/// A node's `novelty` is pending against the subtree it roots, so when a
/// reshape dismantles that node the ops must land on nodes still covering their
/// keys. The run covers exactly the range the dismantled node did, so each op
/// goes to the node whose range contains it.
///
/// Separators are lower bounds, so the owning node is the last one whose
/// separator is at or below the key; a key below every separator belongs to the
/// leftmost node, matching how routing clamps. Within the chosen node the op is
/// then routed to its link, keeping the per-link grouping fresh.
///
/// Every node of a run replaces an index, so it is one, and one that is to
/// take ops is in memory (see [`splice_and_regroup_reusing`]). Any other node
/// is refused: wrapped in an index of its own it would stand one level higher
/// than its siblings, and the next edit to join them would fail (#1454).
fn carry_novelty<Key, Value>(
    mut run: Vec<Node<Key, Value>>,
    novelty: Vec<NoveltyEntry<Value>>,
) -> Result<Vec<Node<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    if novelty.is_empty() || run.is_empty() {
        return Ok(run);
    }

    // Partition the ops across the run first (preserving their order, which
    // carries the precedence: older ops arrive before newer ones and the
    // stable per-link sort keeps the newest op for a key last), then attach
    // each bucket with one routed merge.
    let mut buckets: Vec<Vec<NoveltyEntry<Value>>> = run.iter().map(|_| Vec::new()).collect();
    for entry in novelty {
        // The node covering this key, by the same lower-bound rule routing
        // uses: the last node whose separator is at or below the key.
        let mut at = 0usize;
        while at + 1 < run.len() {
            match run[at + 1].separator() {
                Ok(separator) if separator <= entry.key.as_slice() => at += 1,
                _ => break,
            }
        }
        buckets[at].push(entry);
    }

    for (at, bucket) in buckets.into_iter().enumerate() {
        if bucket.is_empty() {
            continue;
        }
        match &mut run[at] {
            Node::Transient(TransientNode::Index(index)) => {
                let bounds = link_bounds(&index.children)?;
                index.novelty.route::<Key>(&bounds, bucket)?;
            }
            _ => {
                return Err(DialogSearchTreeError::Node(
                    "Buffered ops fell to a node that holds no buffer".into(),
                ));
            }
        }
    }
    Ok(run)
}

/// Joins into `head` the nodes at the front of `rest` that the index frame
/// ceiling split from it, so a left fusion re-derives the whole frame.
///
/// `head` and the nodes of `rest` are siblings of height `level`, in memory
/// (a regroup built them or a widening lifted them), with `head` about to
/// fuse with the subtree on its left. A seam between two of them whose
/// separator ranks at or under the level's threshold is not a coin cut: the
/// ceiling placed it, greedily from the frame's first child
/// ([`cap::index_frame_cut_positions`]). Fusing a left sibling into `head`
/// moves where that frame starts, which moves every forced cut after it up
/// to the frame's closing coin cut. Fusing `head` alone would keep the
/// followers' forced cuts as they were placed from the old start, a shape
/// that depends on the edit that led to it. The followers joined are
/// exactly those up to the next coin cut; a coin cut starts a new frame,
/// whose cuts the fusion cannot move.
///
/// Only index levels under a frame ceiling have such seams; elsewhere this
/// joins nothing. The joined nodes' buffered ops are routed onto `head`.
///
/// This cannot load, so a follower still stored (a [`Node::Persistent`]
/// link) is an error, in debug and release builds alike: joining around it
/// would leave the frame half re-cut, a tree no insert order makes. Every
/// caller hands pieces a regroup built or a widening lifted. The stitch,
/// whose pieces can be stored, merges split frames with
/// [`merge_forced_index_runs`] instead, which loads them.
fn join_frame_pieces<Key, Value, D>(
    head: &mut TransientNode<Key, Value>,
    rest: &mut Vec<Node<Key, Value>>,
    level: Rank,
    manifest: &Manifest,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    if level == 0 || manifest.max_segment == 0 || manifest.frame_ceiling() == 0 {
        return Ok(());
    }
    let threshold = BOTTOM_RANK + level;
    let mut joined = 0;
    for node in rest.iter() {
        let separator = node.edge()?;
        if separator.len() as u32 > manifest.max_separator
            || D::seam_rank(separator.hashed(), manifest) > threshold
        {
            break;
        }
        // Every caller hands pieces a regroup built or a widening lifted; a
        // stored piece here would be a frame no widening reached.
        if matches!(node, Node::Persistent(_)) {
            return Err(DialogSearchTreeError::Node(
                "A piece of a split index frame was not lifted".into(),
            ));
        }
        joined += 1;
    }
    if joined == 0 {
        return Ok(());
    }
    let head = head.as_index_mut()?;
    let mut carried = head.novelty.take_all::<Key>()?;
    for node in rest.drain(..joined) {
        let TransientNode::Index(mut piece) = node.into_transient()? else {
            return Err(DialogSearchTreeError::Node(
                "Index frame piece was not an index node".into(),
            ));
        };
        carried.extend(piece.novelty.take_all::<Key>()?);
        head.children.append(&mut piece.children);
    }
    if !carried.is_empty() {
        let bounds = link_bounds(&head.children)?;
        head.novelty.route::<Key>(&bounds, carried)?;
    }
    Ok(())
}

/// Fuses the run's first node into the child immediately left of
/// `insert_at`, splices the run into `children` there, and re-cuts the
/// child list. Before the fusion, the first node takes in the nodes after
/// it that are pieces of the same split index frame
/// ([`join_frame_pieces`]), so the fusion re-cuts that whole frame.
///
/// This realizes a dissolved left-edge cut: the seam at the run's left edge
/// no longer sustains its index-level boundary, so the neighboring subtrees'
/// contents are combined level by level ([`fuse_subtrees`] with nothing to
/// pop) and the pointwise regroup decides every cut afresh; if the seam's
/// new rank still punches some levels, the regroup simply recreates those
/// cuts, so an over-wide window is safe. An empty run degenerates to a plain
/// re-cut.
///
/// Returns the spliced run together with the buffered ops the fusion lifted
/// off the dismantled nodes (see [`fuse_subtrees`]); the caller must
/// re-attach them to a node covering the run.
fn fuse_left_run<Key, Value, D>(
    children: &mut Vec<Node<Key, Value>>,
    insert_at: usize,
    mut run: Vec<Node<Key, Value>>,
    height: Rank,
    manifest: &Manifest,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    if insert_at == 0 {
        return Err(DialogSearchTreeError::Node(
            "Left fusion requires a left sibling".into(),
        ));
    }
    if run.is_empty() {
        return Ok((
            splice_and_regroup::<Key, Value, D>(
                children,
                insert_at..insert_at,
                run,
                height,
                manifest,
            )?,
            Vec::new(),
        ));
    }

    let left_sibling = take_transient(children, insert_at - 1)?;
    let mut first = run.remove(0).into_transient()?;
    join_frame_pieces::<Key, Value, D>(&mut first, &mut run, height - 1, manifest)?;
    let (mut fused, lifted) =
        fuse_subtrees::<Key, Value, D>(left_sibling, first, None, height - 1, manifest)?;
    fused.extend(run);
    Ok((
        splice_and_regroup::<Key, Value, D>(
            children,
            (insert_at - 1)..(insert_at - 1),
            fused,
            height,
            manifest,
        )?,
        lifted,
    ))
}

/// Re-shapes the shared prefix of a boundary delete down to the lowest common
/// ancestor (LCA) of the modified leaf and its right neighbour, fusing the two
/// child subtrees at the LCA.
///
/// Above the LCA the re-shape is identical to [`reshape_path`]: recurse, splice,
/// re-cut. At the LCA the children `path[lca_depth]` (the main subtree) and
/// `path[lca_depth] + 1` (the neighbour subtree) are fused by [`fuse_subtrees`]
/// into one canonical run that replaces both, then the LCA's child list is
/// re-cut. The returned run replaces `node` in its parent.
///
/// `left_fuse` names the depth (relative to `node`) at which the rebuilt
/// run's head must additionally fuse into its LEFT sibling (a dissolved
/// left-edge cut); it is never deeper than the LCA, since divergences below
/// it lie inside the fused window, whose wholesale regroup re-decides those
/// cuts anyway.
// The fused-reshape path genuinely needs each of these distinct inputs (both
// descent paths, the LCA depth, the pop key, the height, the left-fuse index,
// and now the manifest for the coin); grouping them into a struct would only
// move the argument list, not simplify it.
#[allow(clippy::too_many_arguments)]
fn reshape_fused<Key, Value, D>(
    node: &mut TransientNode<Key, Value>,
    path: &[usize],
    neighbor_path: &[usize],
    lca_depth: usize,
    key: Option<&Key>,
    height: Rank,
    left_fuse: Option<usize>,
    manifest: &Manifest,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    let at = path[0];
    if lca_depth == 0 {
        // We have reached the LCA: fuse the main child subtree (at `at`) with the
        // neighbour child subtree (at `at + 1`).
        // Regrouping below replaces this node, so its buffer is carried onto
        // the run that takes its place (see `carry_novelty`), together with
        // the buffers the fusion lifts off the two dismantled children.
        let carried = node.as_index_mut()?.novelty.take_all::<Key>()?;
        let children = &mut node.as_index_mut()?.children;
        let main = take_transient(children, at)?;
        // After removing the main child the neighbour shifted left into `at`.
        let neighbor = take_transient(children, at)?;
        let (fused, mut lifted) =
            fuse_subtrees::<Key, Value, D>(main, neighbor, key, height - 1, manifest)?;
        let run = if left_fuse == Some(0) {
            let (run, more) =
                fuse_left_run::<Key, Value, D>(children, at, fused, height, manifest)?;
            lifted.extend(more);
            run
        } else {
            splice_and_regroup::<Key, Value, D>(children, at..at, fused, height, manifest)?
        };
        // The lifted ops came from child level or below, so they are older
        // than this node's own buffer and precede it; `carry_novelty`'s
        // stable re-sort keeps the newest op for a key last.
        return carry_covered::<Key, Value>(run, older_first(lifted, carried));
    }

    // Above the LCA: recurse through the shared prefix, then splice and re-cut.
    let child = node.child_mut(at)?;
    let (replacement, lifted) = reshape_fused::<Key, Value, D>(
        child,
        &path[1..],
        &neighbor_path[1..],
        lca_depth - 1,
        key,
        height - 1,
        left_fuse.and_then(|depth| depth.checked_sub(1)),
        manifest,
    )?;
    let carried = node.as_index_mut()?.novelty.take_all::<Key>()?;
    let children = &mut node.as_index_mut()?.children;
    let (run, fused) = if left_fuse == Some(0) {
        children.remove(at);
        fuse_left_run::<Key, Value, D>(children, at, replacement, height, manifest)?
    } else {
        (
            splice_and_regroup::<Key, Value, D>(
                children,
                at..at + 1,
                replacement,
                height,
                manifest,
            )?,
            Vec::new(),
        )
    };
    // Lifted ops are deeper (older) than this node's own buffer; see the
    // ordering note in `reshape_path`.
    let lifted = older_first(older_first(lifted, fused), carried);
    carry_covered::<Key, Value>(run, lifted)
}

/// Fuses the main subtree (whose rightmost leaf lost its boundary) with the
/// neighbour subtree (the right-adjacent one), returning the canonical run of
/// nodes that replaces both at their shared parent.
///
/// Both subtrees are equal height. The main subtree is the rightmost descendant
/// below the LCA, so on its spine every node is the last child and there are no
/// right siblings; the neighbour is the leftmost descendant, so on its spine
/// every node is the first child and there are no left siblings. Recursing down
/// both spines in lock-step, the boundary that the delete dissolved is fused at
/// the leaf (the orphaned entries concatenated with the neighbour's leftmost
/// leaf), then each level above folds the main spine's left siblings, the fused
/// run, and the neighbour spine's right siblings into one run re-cut at that
/// level. Mirrors the level-by-level fold in the shaper's
/// `let_right_neighbor_adopt_orphans`.
///
/// Returns the fused run together with the buffered ops lifted off the index
/// nodes the fusion dismantled, the same contract as [`concat_levels`]: those
/// ops are pending writes with no home until the caller re-attaches them to a
/// node covering the run, and dropping them loses data. The lifted list is
/// ordered deepest first (a seam level's ops precede the two fused nodes'
/// own), so the append-then-stable-sort re-attachment in [`carry_novelty`]
/// keeps the newest op for a key last.
fn fuse_subtrees<Key, Value, D>(
    main: TransientNode<Key, Value>,
    neighbor: TransientNode<Key, Value>,
    key: Option<&Key>,
    height: Rank,
    manifest: &Manifest,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    match (main, neighbor) {
        (TransientNode::Segment(mut main), TransientNode::Segment(neighbor)) => {
            // The leaf level: drop the dissolved boundary key (the main leaf's
            // last entry), then concatenate the orphans with the neighbour's
            // entries and re-cut into segments. The main segment's separator
            // is the floor for the fused run: the run's left seam is the main
            // segment's left seam (the neighbour's own seam dissolves and is
            // re-derived fresh if regrouping recreates it). Leaves buffer
            // nothing, so there is nothing to lift here.
            let floor = std::mem::take(&mut main.separator).into_bytes();
            if let Some(key) = key
                && main
                    .entries()
                    .last()
                    .map(|e| &e.key == key)
                    .unwrap_or(false)
            {
                main.entries_mut().pop();
            }
            let mut entries = main.into_entries();
            entries.extend(neighbor.into_entries());
            Ok((
                regroup_entries::<Key, Value, D>(entries, floor, manifest),
                Vec::new(),
            ))
        }
        (TransientNode::Index(mut main), TransientNode::Index(mut neighbor)) => {
            // The main spine descends through the last child; the neighbour
            // spine through the first. Fuse those, then splice the fused run
            // between the main's left siblings and the neighbour's right
            // siblings and re-cut at this level.
            let main_last = main.children.pop().ok_or_else(|| {
                DialogSearchTreeError::Node("Fused main index had no children".into())
            })?;
            let main_last = main_last.into_transient()?;
            let neighbor_first = remove_first(&mut neighbor.children)?;
            let mut neighbor_first = neighbor_first.into_transient()?;
            // The fusion moves where the neighbour's first frame starts at
            // the level below, so the pieces of that frame after its first
            // node are re-cut with it.
            join_frame_pieces::<Key, Value, D>(
                &mut neighbor_first,
                &mut neighbor.children,
                height - 1,
                manifest,
            )?;

            let (fused, seam_novelty) = fuse_subtrees::<Key, Value, D>(
                main_last,
                neighbor_first,
                key,
                height - 1,
                manifest,
            )?;

            // Both destructured nodes' buffers are pending against the run
            // being built, and the regroup discards the nodes that held them.
            // Lift them out for the caller, deepest first: the seam ops come
            // from one level further down and are older than this level's own.
            // The two fused nodes cover disjoint ranges, so their relative
            // order carries no precedence.
            let mut novelty = seam_novelty;
            novelty.extend(main.novelty.take_all::<Key>()?);
            novelty.extend(neighbor.novelty.take_all::<Key>()?);

            let mut combined = main.children;
            combined.extend(fused);
            combined.extend(neighbor.children);

            Ok((
                regroup_children::<Key, Value, D>(combined, height, manifest)?,
                novelty,
            ))
        }
        _ => Err(DialogSearchTreeError::Node(
            "Fused subtrees had mismatched heights".into(),
        )),
    }
}

/// Replaces `children[range]` with `replacement` and re-cuts the resulting child
/// list into index nodes at `height`. Returns the run of index nodes (one or
/// more), or an empty run when the splice left no children (a removal that must
/// propagate one level up).
fn splice_and_regroup<Key, Value, D>(
    children: &mut Vec<Node<Key, Value>>,
    range: std::ops::Range<usize>,
    replacement: Vec<Node<Key, Value>>,
    height: Rank,
    manifest: &Manifest,
) -> Result<Vec<Node<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    children.splice(range, replacement);
    if children.is_empty() {
        return Ok(vec![]);
    }
    regroup_children::<Key, Value, D>(std::mem::take(children), height, manifest)
}

/// [`splice_and_regroup`] that also carries index-piece provenance, so a
/// re-cut group reproducing an untouched frame piece is passed through as its
/// original persistent link rather than rebuilt (see [`IndexPieceOrigin`]).
///
/// `pending` is the buffered ops the caller seats on the run afterwards
/// ([`carry_novelty`]). A link holds no buffer, so a piece one of them falls
/// to is rebuilt, untouched as it is. That is the piece before a leaf a
/// delete emptied: it takes over the leaf's range, and the ops with it.
fn splice_and_regroup_reusing<Key, Value, D>(
    children: &mut Vec<Node<Key, Value>>,
    range: std::ops::Range<usize>,
    replacement: Vec<Node<Key, Value>>,
    height: Rank,
    manifest: &Manifest,
    mut origins: Vec<IndexPieceOrigin>,
    pending: &[NoveltyEntry<Value>],
) -> Result<Vec<Node<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    children.splice(range, replacement);
    if children.is_empty() {
        return Ok(vec![]);
    }
    if !pending.is_empty() {
        // A piece covers the keys from its first child's separator to that of
        // the child after it, and the first piece those below it too: the
        // rule `carry_novelty` seats ops by.
        let mut at = 0;
        while let Some(origin) = origins.get(at) {
            let separator = |at: usize| children.get(at).map(Node::separator).transpose();
            let (start, end) = (separator(origin.start)?, separator(origin.end)?);
            // A piece past the last child matches nothing, so no op falls to
            // it.
            let takes_ops = start.is_some_and(|start| {
                pending.iter().any(|entry| {
                    let key = entry.key.as_slice();
                    (origin.start == 0 || start <= key) && end.is_none_or(|end| key < end)
                })
            });
            if takes_ops {
                origins.remove(at);
            } else {
                at += 1;
            }
        }
    }
    regroup_children_reusing::<Key, Value, D>(std::mem::take(children), height, manifest, &origins)
}

/// Adjusts index-piece origins to the child indices they occupy after the
/// edited child (at `at`) is replaced by a run of `replacement_len` nodes.
///
/// The frame widening excluded the edited piece, so no origin straddles `at`:
/// origins entirely before it stand, and origins entirely after it shift by
/// the splice's length delta. An origin whose start is at or past `at` (i.e.
/// after the edited child) moves; one that ends at or before `at` is
/// untouched.
fn adjust_index_origins(
    origins: &[IndexPieceOrigin],
    at: usize,
    replacement_len: usize,
) -> Vec<IndexPieceOrigin> {
    let shift = replacement_len as isize - 1;
    origins
        .iter()
        .filter_map(|origin| {
            // A pass-through piece never contains the edited child; drop any
            // that (defensively) does rather than reuse a stale link.
            if origin.start <= at && at < origin.end {
                return None;
            }
            let moved = origin.start > at;
            Some(IndexPieceOrigin {
                start: if moved {
                    (origin.start as isize + shift) as usize
                } else {
                    origin.start
                },
                end: if moved {
                    (origin.end as isize + shift) as usize
                } else {
                    origin.end
                },
                link: origin.link.clone(),
            })
        })
        .collect()
}

/// Persists the canonical EMPTY-TREE root for `manifest` into `delta`.
///
/// The empty tree's persisted form is an index node with no children and no
/// buffered ops, stamped with the manifest — the empty tree "whose node is
/// the manifest without children or novelty", and an index because every
/// root is one — under EVERY manifest, the default included: the
/// format survives emptiness and a reopened session recovers it from the
/// root instead of silently reverting to the defaults. The null hash is
/// never a persisted form; it only ever means a tree that does not exist
/// yet. Deterministic: one fixed encoding per manifest, so replicas that
/// empty the same tree agree on the root byte for byte, and the
/// convergence property stays a bijection from (entry set, manifest) to
/// persisted form.
pub(crate) fn persist_empty_root<Key, Value>(
    manifest: &Manifest,
    delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
) -> Result<PersistentNode<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value
        + for<'a> Serialize<
            Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
        >,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    // An index, as every root is: no children and no buffered ops, only
    // the manifest. Built directly, since an index built from links
    // refuses zero of them everywhere else.
    let body =
        PersistentNodeBody::from_index(PersistentIndex::from_links(Vec::new()), manifest.clone());
    let node = PersistentNode::try_from(&body)?;
    delta.add(node.hash().clone(), node.clone());
    Ok(node)
}

/// Turns the root's replacement run (the nodes that stand for the old root after
/// the re-shape) into a single canonical index root, or `None` when the tree was
/// emptied.
///
/// The canonical root is always an index, and never a single-child index whose
/// only child is another index (such chains arise when a delete dissolves the
/// boundary that demanded the upper levels). The run is wrapped into a parent
/// while it holds more than one node, then any single-child index-over-index
/// wrapper is stripped, leaving the multi-child index, or the lone index over a
/// single segment.
///
/// Stripping may need a load: when a delete empties the rightmost subtree, the
/// surviving sibling can still be a persistent link (its spine was never
/// lifted), and whether the wrapper above it is canonical depends on the
/// linked node's kind — an index child makes the wrapper a non-canonical
/// chain, a segment child makes it the canonical root. The child is lifted to
/// find out.
async fn seal_root<Key, Value, D, Env>(
    mut replacement: Vec<Node<Key, Value>>,
    height: Rank,
    manifest: &Manifest,
    env: &Env,
    reading: &Reading,
) -> Result<Option<TransientNode<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
    D: Distribution,
{
    if replacement.is_empty() {
        return Ok(None);
    }

    // Group the run into a parent level by rank until a single node remains,
    // raising the threshold one level each pass (the same loop the sequential
    // builder runs at the top). The canonical root is always an index, so a lone
    // surviving segment is wrapped once too.
    let mut level = height + 1;
    while replacement.len() > 1
        || matches!(
            replacement.first(),
            Some(Node::Transient(TransientNode::Segment(_)))
        )
    {
        replacement = regroup_children::<Key, Value, D>(replacement, level, manifest)?;
        level += 1;
    }

    let mut root = match replacement.pop() {
        Some(Node::Transient(transient)) => transient,
        // A lone persistent index already is the canonical root for this level;
        // re-open it so the root stays transient. This is unreachable in
        // practice because the touched root is always rebuilt into a transient
        // node, but it keeps the function total.
        Some(Node::Persistent(link)) => {
            return Ok(Some(TransientNode::Index(TransientIndex {
                children: vec![Node::Persistent(link)],
                novelty: Novelty::new(),
            })));
        }
        None => return Ok(None),
    };

    // Strip a non-canonical chain of single-child index nodes over indices. A
    // persistent single child is lifted first: its kind (index or segment)
    // decides whether the wrapper above it is canonical.
    while let TransientNode::Index(index) = &mut root {
        if index.children.len() != 1 {
            break;
        }
        if matches!(&index.children[0], Node::Persistent(_)) {
            lift(&mut index.children[0], env, reading).await?;
        }
        match &index.children[0] {
            Node::Transient(TransientNode::Index(_)) => {
                let novelty = index.novelty.take_all::<Key>()?;
                let child = index.children.pop().expect("single child present");
                let Node::Transient(mut child) = child else {
                    unreachable!("matched transient index above");
                };
                // The stripped wrapper's buffer is pending against exactly
                // the subtree the surviving child roots (they cover the same
                // range), so it moves onto the child, each op routed to its
                // link. The wrapper sat one level shallower, so its ops are
                // the newer: the routed merge appends them after the child's
                // own for equal keys, keeping the newest op for a key last,
                // the position last-op-wins resolution reads.
                if !novelty.is_empty() {
                    let child_index = child.as_index_mut()?;
                    let bounds = link_bounds(&child_index.children)?;
                    child_index.novelty.route::<Key>(&bounds, novelty)?;
                }
                root = child;
            }
            _ => break,
        }
    }

    Ok(Some(root))
}

/// Removes the child at `at` from `children` and unwraps it to its transient
/// form. The child is on the lifted path, so it is always transient.
fn take_transient<Key, Value>(
    children: &mut Vec<Node<Key, Value>>,
    at: usize,
) -> Result<TransientNode<Key, Value>, DialogSearchTreeError> {
    if at >= children.len() {
        return Err(DialogSearchTreeError::Node(
            "Re-shape child index out of range".into(),
        ));
    }
    children.remove(at).into_transient()
}

/// Removes and returns the first child of a list, erroring on an empty list.
fn remove_first<Key, Value>(
    children: &mut Vec<Node<Key, Value>>,
) -> Result<Node<Key, Value>, DialogSearchTreeError> {
    if children.is_empty() {
        return Err(DialogSearchTreeError::Node(
            "Fused neighbour index had no children".into(),
        ));
    }
    Ok(children.remove(0))
}

/// The outcome of trimming a carved subtree to its piece's range.
enum Trim {
    /// Nothing within the range remained; the subtree contributes no entries.
    Empty,
    /// Every entry already lay within the range; the subtree is byte-for-byte
    /// the original.
    Unchanged,
    /// Entries outside the range were removed from the boundary spines.
    Trimmed,
}

/// Which ends of a source a [`carve`] cut entries from.
#[derive(Clone, Copy, Default)]
struct Trimmed {
    /// Entries before the range's start were dropped.
    start: bool,
    /// Entries after the range's end were dropped.
    end: bool,
}

/// A carved part: its root, its height, the trim outcome and which ends the
/// trim cut.
type Carved<Key, Value> = (TransientNode<Key, Value>, Rank, Trim, Trimmed);

/// A part of a stitch: its root, its height, its source's root when it is
/// that whole source, and which ends its carve cut.
type StitchPart<Key, Value> = (TransientNode<Key, Value>, Rank, Option<Blake3Hash>, Trimmed);

/// Carves out of the persisted tree rooted at `root` the subtree holding the
/// entries within `range`, loading only the two boundary spines and, under
/// byte pacing, the pieces of a split frame or leaf run the end bound cuts
/// into.
///
/// The carved subtree keeps the source's height. Without byte pacing every
/// cut is a coin cut, decided by its seam alone, so removing a prefix or a
/// suffix keeps every surviving cut. Under byte pacing some are not. The
/// frame ceiling places forced cuts in an index frame greedily from its
/// first child, and only while the frame is heavier than the ceiling
/// ([`cap::index_frame_cut_positions`]); a leaf frame's forced cuts and a
/// vetoed stretch's are elected over the whole frame or stretch
/// ([`cap::frame_cut_positions`], [`cap::forced_cut_positions`]); and the
/// leaf cut that closes a vetoed stretch is decided with the stretch's
/// whole weight. Dropping the first entries of such a frame or stretch, or
/// its last ones, can move all of these, so a carved part's edges can keep
/// cuts its entries do not call for. The carve does not re-cut them itself:
/// a join re-cuts everything on its seam spines, and
/// [`TransientTree::stitch`] re-cuts the stitch's own outer edges.
///
/// What the carve does do, when it cuts the end under byte pacing, is merge
/// each node on the end spine with the pieces before it of its split frame
/// or leaf run ([`widen_end_frames`]) before trimming. Trimming can empty
/// the end spine's child and leave its left sibling as the last child, and
/// only before the trim does the seam between the two say whether they
/// shared a frame. Merged, a sibling that shared the frame is in memory for
/// the re-cut; one that did not ends at a coin cut, so nothing inside it
/// moves.
///
/// Children strictly inside the range otherwise remain [`Node::Persistent`]
/// links and are never loaded. Returns the carved root, its height, the trim
/// outcome and which ends were cut, or `None` when the tree is empty or no
/// stored entry falls within the range. Writes buffered for keys within a
/// range that holds no stored entry are added to `stray`, still buffered.
async fn carve<Key, Value, D, Env>(
    root: Blake3Hash,
    range: &RangeInclusive<Key>,
    manifest: &Manifest,
    stray: &mut Vec<NoveltyEntry<Value>>,
    env: &Env,
    reading: &Reading,
) -> Result<Option<Carved<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    D: Distribution,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let node: PersistentNode<Key, Value> = reading.node(env, &root).await?;
    // A zero-entry root is the empty tree's format marker: nothing to carve.
    if node.is_empty()? {
        return Ok(None);
    }
    // The carved root stands at the source tree's left edge for the purposes
    // of this carve, so it opens with the empty separator (negative infinity),
    // exactly as `load` opens a tree root.
    let mut root = TransientNode::open(&node, Vec::new())?;

    // Lift the spine covering each range bound so the trim below can edit the
    // boundary nodes in place. The two descents share a prefix until they
    // diverge; every child off these spines stays a persistent link.
    let mut paths: [Vec<usize>; 2] = [Vec::new(), Vec::new()];
    for (bound, path) in [range.start(), range.end()]
        .into_iter()
        .zip(paths.iter_mut())
    {
        loop {
            let node = follow(&mut root, path)?;
            match node {
                TransientNode::Index(index) => {
                    let at = child_for::<Key, Value>(&index.children, bound.as_ref())?;
                    lift(&mut index.children[at], env, reading).await?;
                    path.push(at);
                }
                TransientNode::Segment(_) => break,
            }
        }
    }
    let [start_path, mut end_path] = paths;
    let height = end_path.len() as Rank;

    // The trim cuts an end exactly when the bound's spine leaves a sibling
    // outside it at some level, or its segment holds an entry past the bound.
    let trimmed = Trimmed {
        start: start_path.iter().any(|&at| at > 0)
            || follow(&mut root, &start_path)?
                .as_segment()?
                .entries()
                .first()
                .is_some_and(|entry| &entry.key < range.start()),
        end: {
            let mut inner = false;
            for depth in 0..end_path.len() {
                let siblings = follow(&mut root, &end_path[..depth])?
                    .as_index()?
                    .children
                    .len();
                inner |= end_path[depth] + 1 < siblings;
            }
            inner
                || follow(&mut root, &end_path)?
                    .as_segment()?
                    .entries()
                    .last()
                    .is_some_and(|entry| &entry.key > range.end())
        },
    };

    if trimmed.end {
        widen_end_frames::<Key, Value, D, Env>(
            &mut root,
            &start_path,
            &mut end_path,
            manifest,
            env,
            reading,
        )
        .await?;
    }

    let mut orphans = Vec::new();
    match trim_to_range(&mut root, range, true, true, &mut orphans)? {
        Trim::Empty => {
            // The range holds no stored entry, but writes buffered for it
            // may remain. They stay buffered: the caller owns them and
            // seats them on a part next to this range.
            stray.extend(orphans);
            Ok(None)
        }
        trim => Ok(Some((root, height, trim, trimmed))),
    }
}

/// Whether the seam at a sibling's left edge `separator`, between two
/// siblings of height `level`, is a forced cut: one the frame ceiling
/// placed, where the coin at that level does not cut. The same mark
/// [`merge_forced_index_runs`] and [`join_frame_pieces`] read; a long
/// separator is a forced leaf seam and never an index anchor.
fn forced_index_seam<D: Distribution>(
    separator: &Separator,
    level: Rank,
    manifest: &Manifest,
) -> bool {
    separator.len() as u32 <= manifest.max_separator
        && D::seam_rank(separator.hashed(), manifest) <= BOTTOM_RANK + level
}

/// Merges the sibling pieces `lo..=hi` of the index at `parent_path` into
/// one node at `lo`, lifting the ones still stored: index pieces into one
/// index over their children, segments into one segment over their entries
/// at the first piece's separator (as [`merge_forced_run`] does). Each index
/// piece's buffered ops are routed onto the merged node and the parent's own
/// are routed again over its shortened child list. Returns where each
/// piece's children (or entries) start in the merged node.
async fn merge_pieces<Key, Value, Env>(
    root: &mut TransientNode<Key, Value>,
    parent_path: &[usize],
    lo: usize,
    hi: usize,
    env: &Env,
    reading: &Reading,
) -> Result<Vec<usize>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let parent = follow(root, parent_path)?.as_index_mut()?;
    lift_all(&mut parent.children[lo..=hi], env, reading).await?;
    let parent = follow(root, parent_path)?.as_index_mut()?;
    let pending = parent.novelty.take_all::<Key>()?;
    let members: Vec<Node<Key, Value>> = parent
        .children
        .splice(lo..=hi, std::iter::empty())
        .collect();
    let mut starts = Vec::with_capacity(members.len());
    let leaves = matches!(
        members.first(),
        Some(Node::Transient(TransientNode::Segment(_)))
    );
    let merged = if leaves {
        // The pieces of a leaf run: one segment holding their entries, at
        // the run's own left separator. Segments hold no buffer.
        let mut entries = Vec::new();
        let mut separator = None;
        for member in members {
            let TransientNode::Segment(segment) = member.into_transient()? else {
                return Err(DialogSearchTreeError::Node(
                    "Leaf run piece was not a segment".into(),
                ));
            };
            let (piece, piece_separator) = segment.into_parts();
            separator.get_or_insert(piece_separator);
            starts.push(entries.len());
            entries.extend(piece);
        }
        TransientNode::Segment(TransientSegment::new(
            entries,
            separator.unwrap_or_default(),
        ))
    } else {
        let mut children = Vec::new();
        let mut carried = Vec::new();
        for member in members {
            let TransientNode::Index(mut piece) = member.into_transient()? else {
                return Err(DialogSearchTreeError::Node(
                    "Index frame piece was not an index node".into(),
                ));
            };
            carried.extend(piece.novelty.take_all::<Key>()?);
            starts.push(children.len());
            children.append(&mut piece.children);
        }
        let mut merged = TransientIndex {
            children,
            novelty: Novelty::new(),
        };
        if !carried.is_empty() {
            let bounds = link_bounds(&merged.children)?;
            merged.novelty.route::<Key>(&bounds, carried)?;
        }
        TransientNode::Index(merged)
    };
    parent.children.insert(lo, Node::Transient(merged));
    if !pending.is_empty() {
        let bounds = link_bounds(&parent.children)?;
        parent.novelty.route::<Key>(&bounds, pending)?;
    }
    Ok(starts)
}

/// Merges, at every level of a carve's end spine, the spine's node with the
/// pieces before it of its split frame (or, at the leaf level, of its split
/// leaf run), so the trim and the re-cut after it see the whole frame (see
/// [`carve`]).
///
/// Top-down, like [`merge_forced_index_runs`], but leftwards only and never
/// past the start spine: a piece after the end spine, or before the start
/// spine where the two share a parent, is trimmed away, so loading it would
/// buy nothing. Does nothing without a frame ceiling, where no index seam is
/// forced. `end_path` is kept pointing at the end spine through the merges;
/// `start_path` is read only, since every merge lies at or after it.
async fn widen_end_frames<Key, Value, D, Env>(
    root: &mut TransientNode<Key, Value>,
    start_path: &[usize],
    end_path: &mut [usize],
    manifest: &Manifest,
    env: &Env,
    reading: &Reading,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    D: Distribution,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    if manifest.max_segment == 0 {
        return Ok(());
    }
    let ceiling = manifest.frame_ceiling() > 0;
    let depths = end_path.len();
    for d in 1..=depths {
        // The node at depth `d` has height `depths - d`; its seams to its
        // siblings were cut at that level. At the leaf level a forced seam
        // is one whose separator is longer than `max_separator`, the mark
        // both kinds of leaf anchor store.
        let level = (depths - d) as Rank;
        if level > 0 && !ceiling {
            continue;
        }
        let parent_path = end_path[..d - 1].to_vec();
        // Where the start spine runs through the same parent, the merge
        // stops at its node. A merge never moves an index at or before the
        // start spine's (it begins at that node at the earliest, whose
        // children stay first), so `start_path` stays valid throughout.
        let shared = start_path[..d - 1] == end_path[..d - 1];
        let at = end_path[d - 1];
        let floor = if shared { start_path[d - 1] } else { 0 };
        let lo = {
            let children = &follow(root, &parent_path)?.as_index()?.children;
            let mut lo = at;
            while lo > floor
                && if level == 0 {
                    children[lo].separator()?.len() > manifest.max_separator as usize
                } else {
                    forced_index_seam::<D>(children[lo].edge()?, level, manifest)
                }
            {
                lo -= 1;
            }
            lo
        };
        if lo == at {
            continue;
        }
        let starts = merge_pieces(root, &parent_path, lo, at, env, reading).await?;
        end_path[d - 1] = lo;
        if d < depths {
            end_path[d] += starts[at - lo];
        }
    }
    Ok(())
}

/// Trims `node` in place to the entries within `range`, descending only the
/// boundary spines that [`carve`] lifted.
///
/// `trim_start` and `trim_end` say which bounds can still cut into this
/// subtree; they follow the start and end boundary spines respectively, and
/// both hold only while the two spines coincide. Children wholly outside the
/// range are dropped, children wholly inside are kept untouched (persistent
/// links included), and the at most two straddling children are trimmed
/// recursively. An emptied node reports [`Trim::Empty`] so its parent removes
/// it in turn.
///
/// An index node can lose every child to the trim and still hold buffered
/// ops within the range: a write buffered for a key past its last stored
/// entry, say, when the range starts between the two. Those ops are pending
/// writes of the carved range, so an emptied node hands them up in `orphans`
/// (older ops first) and the nearest ancestor that keeps a child buffers
/// them again. When no ancestor does, they reach the caller, which owns
/// them.
fn trim_to_range<Key, Value>(
    node: &mut TransientNode<Key, Value>,
    range: &RangeInclusive<Key>,
    trim_start: bool,
    trim_end: bool,
    orphans: &mut Vec<NoveltyEntry<Value>>,
) -> Result<Trim, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    match node {
        TransientNode::Segment(segment) => {
            let before = segment.entries().len();
            segment.entries_mut().retain(|entry| {
                (!trim_start || &entry.key >= range.start())
                    && (!trim_end || &entry.key <= range.end())
            });
            Ok(if segment.entries().is_empty() {
                Trim::Empty
            } else if segment.entries().len() == before {
                Trim::Unchanged
            } else {
                Trim::Trimmed
            })
        }
        TransientNode::Index(index) => {
            // A node's buffer is part of its content, so a trim has to cut it to
            // the range the way it cuts a segment's entries. Ops outside the
            // range belong to the pieces being carved away; ops inside must
            // survive, or the carved piece silently loses every write still
            // pending against it. The per-link grouping is positional against
            // the child list this trim is about to shorten, so take the ops
            // flat first and route the survivors back over whatever children
            // remain at the end.
            let buffered = index.novelty.take_all::<Key>()?;
            let buffered_before = buffered.len();
            let buffered: Vec<NoveltyEntry<Value>> = buffered
                .into_iter()
                .filter(|entry| {
                    (!trim_start || entry.key.as_slice() >= range.start().as_ref())
                        && (!trim_end || entry.key.as_slice() <= range.end().as_ref())
                })
                .collect();
            let buffered_trimmed = buffered.len() != buffered_before;

            let children = &mut index.children;
            let mut changed = buffered_trimmed;

            // Index children carry separators, not full keys: under the
            // lower-bound convention `children[i].separator()` is the smallest
            // key reachable in child `i`, so child `i` spans
            // `[sep(i), sep(i+1))` and the last child runs to `+infinity`.
            // Both bounds are therefore tested against separators, never
            // against an upper bound (an index node has none to give).
            if trim_end {
                // Child `i` lies wholly beyond the range end iff its own
                // lower bound already exceeds it. Keep every child before the
                // first such one.
                let end = range.end().as_ref();
                let mut keep = children.len();
                for (at, child) in children.iter().enumerate() {
                    if child.separator()? > end {
                        keep = at;
                        break;
                    }
                }
                // The first child always stays: its separator is the node's
                // own left edge, which cannot exceed a range the node
                // straddles.
                let keep = keep.max(1);
                if keep < children.len() {
                    children.truncate(keep);
                    changed = true;
                }
            }
            if trim_start {
                // Child `i` lies wholly before the range start iff the NEXT
                // child's lower bound is still at or below it (so nothing in
                // child `i` can reach the start). The last child has no
                // successor and always stays.
                let start = range.start().as_ref();
                let mut below = 0;
                while below + 1 < children.len() && children[below + 1].separator()? <= start {
                    below += 1;
                }
                if below > 0 {
                    children.drain(..below);
                    changed = true;
                }
            }
            if children.is_empty() {
                orphans.extend(buffered);
                return Ok(Trim::Empty);
            }

            // Recurse into the children that may straddle a bound: the last
            // kept child for the end bound, the first for the start bound, or
            // one child for both when a single child remains. These are
            // exactly the children the carve descent lifted.
            let both = trim_start && trim_end && children.len() == 1;
            // Ops handed up by a child the trim emptied. They sat deeper
            // than this node's own, so they are older and go first.
            let mut below = Vec::new();
            if trim_end {
                let last = children.len() - 1;
                match trim_to_range(
                    lifted_child(&mut children[last])?,
                    range,
                    both,
                    true,
                    &mut below,
                )? {
                    Trim::Empty => {
                        children.remove(last);
                        changed = true;
                    }
                    Trim::Trimmed => changed = true,
                    Trim::Unchanged => {}
                }
            }
            if trim_start && !both && !children.is_empty() {
                match trim_to_range(
                    lifted_child(&mut children[0])?,
                    range,
                    true,
                    false,
                    &mut below,
                )? {
                    Trim::Empty => {
                        children.remove(0);
                        changed = true;
                    }
                    Trim::Trimmed => changed = true,
                    Trim::Unchanged => {}
                }
            }
            below.extend(buffered);
            let buffered = below;
            if children.is_empty() {
                // No child is left to route the surviving ops to: hand them
                // to the parent rather than drop them with this node.
                orphans.extend(buffered);
                return Ok(Trim::Empty);
            }

            // Route the surviving ops over the trimmed child list. Every
            // surviving key is within the range, and the surviving children
            // cover the whole range (below-all keys clamp into the new
            // leftmost child, the new last child runs open-ended), so no op
            // is stranded.
            let bounds = link_bounds(children)?;
            index.novelty.route::<Key>(&bounds, buffered)?;

            Ok(if changed {
                Trim::Trimmed
            } else {
                Trim::Unchanged
            })
        }
    }
}

/// Resets the leftmost seam of a stitch's FIRST part to the empty separator,
/// walking first children down to the leftmost segment (index levels derive
/// their left edge from it, so nothing else needs touching).
///
/// The carve lifts the whole start-bound spine, so on a start-trimmed part
/// the walk mostly stays on transient nodes. A persistent leftmost child
/// with the empty separator is its source's own left edge, already
/// canonical all the way down, so the walk stops there. One with any other
/// separator is a sibling the trim exposed when it emptied the start
/// spine's node (the range starts after that node's last key): every link
/// down its left edge stores that separator, so the walk lifts it and goes
/// on.
async fn refloor_leftmost<Key, Value, Env>(
    part: &mut TransientNode<Key, Value>,
    env: &Env,
    reading: &Reading,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let mut path = Vec::new();
    loop {
        match follow(part, &path)? {
            TransientNode::Segment(segment) => {
                segment.separator = Separator::default();
                return Ok(());
            }
            TransientNode::Index(index) => {
                let first = index.children.first_mut().ok_or_else(|| {
                    DialogSearchTreeError::Node("Index was unexpectedly empty".into())
                })?;
                if let Node::Persistent(link) = first {
                    if link.separator.as_slice().is_empty() {
                        return Ok(());
                    }
                    lift(first, env, reading).await?;
                }
                path.push(0);
            }
        }
    }
}

/// Lifts an edge spine of a stitched part, as [`lift_boundary_spine`] does,
/// and under byte pacing merges each node on it with the other pieces of
/// what was split around it, so a re-cut along the spine sees them whole:
/// at index levels, under a frame ceiling, the pieces of its split index
/// frame ([`merge_forced_index_runs`]); at the leaf level the segments of
/// its leaf run, the pieces a frame ceiling or the vetoed-stretch backstop
/// split apart ([`merge_forced_run`]).
///
/// On the leftmost spine the pieces merged are the node's followers, on the
/// rightmost its preceders: an edge node has no siblings on its outer side.
/// They are loaded when still stored. That is the one load beyond the spine
/// itself, and only a split frame or run touching the spine has such
/// pieces: without byte pacing, or where every seam beside the spine is a
/// coin cut, this lifts the spine and nothing else.
async fn lift_edge_frames<Key, Value, D, Env>(
    root: &mut TransientNode<Key, Value>,
    leftmost: bool,
    manifest: &Manifest,
    env: &Env,
    reading: &Reading,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    D: Distribution,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let mut path = lift_boundary_spine(root, leftmost, env, reading).await?;
    if manifest.max_segment == 0 {
        return Ok(());
    }
    if manifest.frame_ceiling() > 0 {
        merge_forced_index_runs::<Key, Value, D, Env>(
            root,
            &mut path,
            &mut [],
            env,
            reading,
            manifest,
        )
        .await?;
    }
    merge_forced_run(
        root,
        &mut path,
        &mut [],
        env,
        reading,
        manifest,
        std::iter::empty(),
    )
    .await?;
    Ok(())
}

/// Re-cuts a stitched part along its leftmost spine when `left` and its
/// rightmost when `right`, bottom-up, regrouping each transient edge node's
/// children at its level. Returns the run of nodes of height `height` that
/// stands for `node`, with the buffered ops lifted off the nodes the
/// regroups dismantled (as [`concat_levels`] does).
///
/// This is how a stitch re-cuts the frames its own outer edges cut into: a
/// first part whose start was trimmed and a last part whose end was. Each
/// edge node regrouped must hold the whole of every frame it has a piece of,
/// which [`lift_edge_frames`] arranges on the left edge and the carve's
/// [`widen_end_frames`] on the right. A persistent child on an edge is left
/// as it is: the trim exposed it, and the seam it lost was a coin cut at
/// its level (or the carve would have merged it), so no frame inside it
/// changed.
fn recut_edges<Key, Value, D>(
    node: TransientNode<Key, Value>,
    height: Rank,
    left: bool,
    right: bool,
    manifest: &Manifest,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    let mut index = match node {
        TransientNode::Index(index) => index,
        // An edge segment holds its whole leaf run (merged before the
        // trim or by `merge_forced_run`), whose forced cuts are re-derived
        // from its entries.
        TransientNode::Segment(segment) => {
            let (entries, floor) = segment.into_parts();
            return Ok((
                regroup_entries::<Key, Value, D>(entries, floor.into_bytes(), manifest),
                Vec::new(),
            ));
        }
    };
    let mut novelty = Vec::new();
    let only = index.children.len() == 1;
    if right && let Some(Node::Transient(_)) = index.children.last() {
        let last = index
            .children
            .pop()
            .expect("a last child was just seen")
            .into_transient()?;
        let (run, ops) =
            recut_edges::<Key, Value, D>(last, height - 1, left && only, true, manifest)?;
        novelty.extend(ops);
        index.children.extend(run);
    }
    if left
        && !(right && only)
        && let Some(Node::Transient(_)) = index.children.first()
    {
        let first = remove_first(&mut index.children)?.into_transient()?;
        let (run, ops) = recut_edges::<Key, Value, D>(first, height - 1, true, false, manifest)?;
        novelty.extend(ops);
        index.children.splice(0..0, run);
    }
    // Deepest first, as in `concat_levels`: the ops lifted from below are
    // older than this node's own, and the stable sort keeps the newest op
    // for a key last.
    novelty.extend(index.novelty.take_all::<Key>()?);
    novelty.sort_by(|a, b| a.key.cmp(&b.key));
    Ok((
        regroup_children::<Key, Value, D>(index.children, height, manifest)?,
        novelty,
    ))
}

/// The segment at the end of a part's leftmost spine, or its rightmost when
/// not `leftmost`, with whether the part holds a leaf beyond it. The spine
/// must be lifted.
fn edge_segment<Key, Value>(
    node: &TransientNode<Key, Value>,
    leftmost: bool,
) -> Result<(&TransientSegment<Key, Value>, bool), DialogSearchTreeError> {
    let mut node = node;
    let mut beyond = false;
    loop {
        match node {
            TransientNode::Segment(segment) => return Ok((segment, beyond)),
            TransientNode::Index(index) => {
                beyond |= index.children.len() > 1;
                let child = if leftmost {
                    index.children.first()
                } else {
                    index.children.last()
                };
                match child {
                    Some(Node::Transient(child)) => node = child,
                    Some(Node::Persistent(_)) => {
                        return Err(DialogSearchTreeError::Node(
                            "Stitched edge spine was not lifted".into(),
                        ));
                    }
                    None => {
                        return Err(DialogSearchTreeError::Node(
                            "Stitched index was unexpectedly empty".into(),
                        ));
                    }
                }
            }
        }
    }
}

/// Whether the leaf cut that closes `run`, a part's first segment, no
/// longer holds once `before` (the entries of the run just before it in
/// the stitched tree, empty at the stitch's left edge) precedes it.
///
/// Under byte pacing a leaf cut at an accepted seam is decided with the
/// weight of the vetoed stretch that ends there banked
/// ([`Distribution::leaf_cut`]), so it depends on where that stretch
/// starts. A trim that drops the stretch's first keys, or a join that
/// puts more of the stretch in front of it, re-decides it. A cut inside
/// the join's window is re-decided by the regroup; the one closing the
/// window is not (a regroup never cuts after its last entry), so it is
/// checked here. `run` must hold its whole leaf run (`merge_forced_run`),
/// so the seam after it is an accepted one, and `before` must start at an
/// accepted seam, so no stretch reaches past it.
fn closing_cut_dissolves<Key, Value, D>(
    before: &[SegmentEntry<Key, Value>],
    run: &[SegmentEntry<Key, Value>],
    manifest: &Manifest,
) -> bool
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    if manifest.max_segment == 0 {
        return false;
    }
    let Some(last) = run.last() else {
        return false;
    };
    let entry = |at: usize| {
        if at < before.len() {
            &before[at]
        } else {
            &run[at - before.len()]
        }
    };
    let mut at = before.len() + run.len() - 1;
    let mut weight = last.weight(manifest);
    while at > 0 && D::vetoes(entry(at - 1).key.as_ref(), entry(at).key.as_ref(), manifest) {
        at -= 1;
        weight += entry(at).weight(manifest);
    }
    !D::leaf_cut(last.hashed(), weight, manifest)
}

/// Takes a part's leftmost segment out of it, as a part of its own: an
/// index of height 1 over the segment. Index nodes the removal empties go
/// with it. The buffered ops of the nodes on the leftmost spine are taken
/// off: those below the rest's new left edge go onto the new part, the
/// others onto `part`'s root, deepest first as everywhere a buffer moves
/// up. The leftmost spine must be lifted and the part must hold another
/// leaf.
fn split_leftmost_segment<Key, Value>(
    part: &mut TransientNode<Key, Value>,
) -> Result<TransientNode<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    // Detaches the leftmost segment below `index`, collecting each spine
    // node's buffer by depth; reports whether `index` was emptied.
    fn detach<Key, Value>(
        index: &mut TransientIndex<Key, Value>,
        buffers: &mut Vec<Vec<NoveltyEntry<Value>>>,
    ) -> Result<(TransientSegment<Key, Value>, bool), DialogSearchTreeError>
    where
        Key: self::Key,
        Value: self::Value,
        Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        buffers.push(index.novelty.take_all::<Key>()?);
        let segment = match index.children.first_mut() {
            Some(Node::Transient(TransientNode::Index(child))) => {
                let (segment, emptied) = detach(child, buffers)?;
                if emptied {
                    index.children.remove(0);
                }
                segment
            }
            Some(Node::Transient(TransientNode::Segment(_))) => {
                match index.children.remove(0).into_transient()? {
                    TransientNode::Segment(segment) => segment,
                    TransientNode::Index(_) => unreachable!("matched a segment above"),
                }
            }
            _ => {
                return Err(DialogSearchTreeError::Node(
                    "Stitched edge spine was not lifted".into(),
                ));
            }
        };
        Ok((segment, index.children.is_empty()))
    }

    let mut buffers = Vec::new();
    let root = part.as_index_mut()?;
    let (segment, emptied) = detach(root, &mut buffers)?;
    if emptied {
        return Err(DialogSearchTreeError::Node(
            "Split a stitched part's only leaf".into(),
        ));
    }
    let boundary = root
        .children
        .first()
        .ok_or_else(|| DialogSearchTreeError::Node("Stitched index was unexpectedly empty".into()))?
        .separator()?
        .to_vec();
    let mut below = Vec::new();
    let mut above = Vec::new();
    for entry in buffers.into_iter().rev().flatten() {
        if entry.key.as_slice() < boundary.as_slice() {
            below.push(entry);
        } else {
            above.push(entry);
        }
    }
    below.sort_by(|a, b| a.key.cmp(&b.key));
    above.sort_by(|a, b| a.key.cmp(&b.key));
    if !above.is_empty() {
        let bounds = link_bounds(&root.children)?;
        root.novelty.route::<Key>(&bounds, above)?;
    }
    let mut novelty = Novelty::new();
    if !below.is_empty() {
        novelty.route::<Key>(&[], below)?;
    }
    Ok(TransientNode::Index(TransientIndex {
        children: vec![TransientNode::Segment(segment).into()],
        novelty,
    }))
}

/// Splits off `right`'s first segment when the leaf cut closing it
/// dissolves behind `before` ([`closing_cut_dissolves`]), returning it as a
/// part of height 1 to join first; `right` keeps the rest. Joining the two
/// in turn puts the dissolved seam inside the second join's leaf window,
/// whose regroup decides it. The seam after the rest's first run is not
/// moved: the dissolved seam is an accepted one, where the bank resets.
fn split_dissolved_leaf<Key, Value, D>(
    before: &[SegmentEntry<Key, Value>],
    right: &mut TransientNode<Key, Value>,
    manifest: &Manifest,
) -> Result<Option<TransientNode<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    if manifest.max_segment == 0 || matches!(right, TransientNode::Segment(_)) {
        return Ok(None);
    }
    let (first, beyond) = edge_segment(right, true)?;
    if !beyond || !closing_cut_dissolves::<Key, Value, D>(before, first.entries(), manifest) {
        return Ok(None);
    }
    split_leftmost_segment(right).map(Some)
}

/// Seats a run of nodes of height `height` and the buffered ops pending
/// against it as one stitched part: the single node itself, or an index
/// over the run one level up. A segment cannot hold a buffer, so a lone
/// segment with ops is wrapped too.
fn seat_run<Key, Value>(
    mut run: Vec<Node<Key, Value>>,
    novelty: Vec<NoveltyEntry<Value>>,
    height: Rank,
) -> Result<(TransientNode<Key, Value>, Rank), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    if run.len() == 1 {
        // Keep the part's nominal height tight so later joins pad as little
        // as possible.
        let mut node = run.pop().expect("run has one node").into_transient()?;
        // Ops lifted off the dismantled nodes are pending against this run;
        // re-attach them to the node that covers it, each op routed to its
        // link.
        if !novelty.is_empty() {
            match &mut node {
                TransientNode::Index(index) => {
                    let bounds = link_bounds(&index.children)?;
                    index.novelty.route::<Key>(&bounds, novelty)?;
                }
                // A segment cannot hold a buffer, so wrap it in an index that
                // can; a single link takes every op.
                TransientNode::Segment(_) => {
                    let mut buffer = Novelty::new();
                    buffer.route::<Key>(&[], novelty)?;
                    node = TransientNode::Index(TransientIndex {
                        children: vec![node.into()],
                        novelty: buffer,
                    });
                }
            }
        }
        Ok((node, height))
    } else {
        let mut index = TransientIndex {
            children: run,
            novelty: Novelty::new(),
        };
        let bounds = link_bounds(&index.children)?;
        index.novelty.route::<Key>(&bounds, novelty)?;
        Ok((TransientNode::Index(index), height + 1))
    }
}

/// Unwraps a child on a carve boundary spine to its lifted transient form.
/// The carve descent lifted every child it routed through, so a persistent
/// child here is an invariant violation, not a normal case.
fn lifted_child<Key, Value>(
    child: &mut Node<Key, Value>,
) -> Result<&mut TransientNode<Key, Value>, DialogSearchTreeError> {
    match child {
        Node::Transient(node) => Ok(node),
        Node::Persistent(_) => Err(DialogSearchTreeError::Node(
            "Range trim descended into a child that was not lifted".into(),
        )),
    }
}

/// Lifts an edge spine of a stitched part to transient form: the leftmost
/// spine when `leftmost`, otherwise the rightmost. A join re-cuts these
/// spines; nodes that are already transient cost nothing. Returns the path
/// of child indices down the spine.
async fn lift_boundary_spine<Key, Value, Env>(
    root: &mut TransientNode<Key, Value>,
    leftmost: bool,
    env: &Env,
    reading: &Reading,
) -> Result<Vec<usize>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let mut path = Vec::new();
    loop {
        let node = follow(root, &path)?;
        match node {
            TransientNode::Index(index) => {
                if index.children.is_empty() {
                    return Err(DialogSearchTreeError::Node(
                        "Stitched index was unexpectedly empty".into(),
                    ));
                }
                let at = if leftmost {
                    0
                } else {
                    index.children.len() - 1
                };
                lift(&mut index.children[at], env, reading).await?;
                path.push(at);
            }
            TransientNode::Segment(_) => break,
        }
    }
    Ok(path)
}

/// Levels a stitched part up to height `to` by wrapping it in single-child
/// index nodes. The wrappers exist purely to align two parts for a join: the
/// join pops each one apart again at its level, so no wrapper node survives
/// into the result.
fn raise<Key, Value>(
    node: TransientNode<Key, Value>,
    from: Rank,
    to: Rank,
) -> TransientNode<Key, Value> {
    (from..to).fold(node, |node, _| {
        TransientNode::Index(TransientIndex {
            children: vec![node.into()],
            novelty: Novelty::new(),
        })
    })
}

/// A joined run of nodes together with the buffered ops lifted off the nodes
/// the join dismantled. The ops are pending writes with no home until the
/// caller re-attaches them to a node covering the run.
type JoinedRun<Key, Value> = (Vec<Node<Key, Value>>, Vec<NoveltyEntry<Value>>);

/// Joins two adjacent, equal-height subtrees (every key of `left` sorts
/// before every key of `right`) into the canonical run of nodes covering
/// both, re-cutting only the seam.
///
/// Mirrors [`fuse_subtrees`]: recurse down `left`'s rightmost spine and
/// `right`'s leftmost spine in lock-step (both lifted by the caller), join the
/// facing leaves by concatenating their entries, then on the way up splice
/// each joined run between the remaining children and re-cut at that level.
///
/// A coin cut depends only on its seam's separator, so coin cuts away from
/// the seam cannot move. A forced cut can: the frame ceiling places forced
/// cuts greedily from a frame's first child
/// ([`cap::index_frame_cut_positions`]), and the join gives the right
/// part's first frame at each level a new start (the left part's last
/// frame, when the seam is not a coin cut there), and the left part's last
/// frame new children after its end. Each spine node must therefore hold
/// every piece of its frame, so the regroup at its level re-cuts the whole
/// frame; the caller arranges that with [`lift_edge_frames`], which merges a
/// spine node with the pieces its frame was split into. With that, children
/// off the seam frames pass through untouched, persistent links included.
///
/// Returns the joined run together with the buffered ops lifted off the nodes
/// the join dismantled. Regrouping discards the index nodes that held those
/// buffers, so the caller must re-attach them to a node covering the run; they
/// are pending writes, and dropping them loses data.
fn concat_levels<Key, Value, D>(
    left: TransientNode<Key, Value>,
    right: TransientNode<Key, Value>,
    height: Rank,
    manifest: &Manifest,
) -> Result<JoinedRun<Key, Value>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    match (left, right) {
        (TransientNode::Segment(left), TransientNode::Segment(right)) => {
            // Leaves buffer nothing.
            let (mut entries, floor) = left.into_parts();
            let floor = floor.into_bytes();
            entries.extend(right.into_entries());
            Ok((
                regroup_entries::<Key, Value, D>(entries, floor, manifest),
                Vec::new(),
            ))
        }
        (TransientNode::Index(mut left), TransientNode::Index(mut right)) => {
            let left_last = left
                .children
                .pop()
                .ok_or_else(|| {
                    DialogSearchTreeError::Node("Stitched left index had no children".into())
                })?
                .into_transient()?;
            let right_first = remove_first(&mut right.children)?.into_transient()?;

            let (seam, seam_novelty) =
                concat_levels::<Key, Value, D>(left_last, right_first, height - 1, manifest)?;

            // Both joined nodes' buffers are pending against the run being
            // built, and regrouping discards the nodes that held them. Hand
            // them back so the caller re-attaches them to a node that covers
            // the run; dropping them here loses every write still buffered at
            // a seam. Deepest first, as in `fuse_subtrees`: the seam ops come
            // from one level further down and are older than the two joined
            // nodes' own, so the stable sort here and at every re-attachment
            // keeps the newest op for a key last. The two joined nodes cover
            // disjoint ranges, so their relative order carries no precedence.
            let mut novelty = seam_novelty;
            novelty.extend(left.novelty.take_all::<Key>()?);
            novelty.extend(right.novelty.take_all::<Key>()?);
            novelty.sort_by(|a, b| a.key.cmp(&b.key));

            let mut combined = left.children;
            combined.extend(seam);
            combined.extend(right.children);

            Ok((
                regroup_children::<Key, Value, D>(combined, height, manifest)?,
                novelty,
            ))
        }
        _ => Err(DialogSearchTreeError::Node(
            "Stitched subtrees had mismatched heights".into(),
        )),
    }
}

/// Whether applying `edit` to this already-canonical segment would leave it
/// canonical, decided without mutating or cloning.
///
/// A canonical leaf has no interior cut: no interior entry both holds a
/// high coin AND has an un-vetoed seam to its successor (an interior
/// high-rank entry may exist when the seam to its neighbor is vetoed). The
/// input segment is canonical (an invariant maintained by every edit), so
/// only the local effect of `edit` needs checking:
///
///   - Upsert of a key that already exists only replaces a value: both the
///     coin and the veto read keys alone, so shape is untouched.
///   - Upsert of a high-rank key may split the segment: not fast. (Under the
///     veto it splits only when the successor seam survives; falling through
///     to the re-shape either way is correct, just unhurried, and keeps this
///     check successor-free at the window's right edge.)
///   - Upsert of a low-rank key cannot change a neighbor's cut either: the
///     inserted key re-partners the seam after its predecessor, but a key
///     between two keys shares at least their common prefix, so a seam the
///     veto rejected stays rejected against the newcomer (the downward
///     closure on [`Distribution::vetoes`]) — no re-check needed. Not fast
///     only when appended after a high-rank last entry (the boundary would
///     be left interior; the orphan-append machinery owns that case).
///   - Remove of a present key is fine unless it empties the segment (which
///     must remove the segment from its parent) or joins its two neighbors
///     into an un-vetoed seam: the predecessor may hold a high coin vetoed
///     against the removed key, and the successor it now faces may diverge
///     early, so a cut appears. Removing a boundary last entry is handled
///     earlier as a fusing boundary delete.
///   - Under the backstop (`max_segment` non-zero), any membership change
///     inside a vetoed stretch may move the stretch's forced anchors, so
///     inserts and deletes whose adjacent seam is vetoed always re-shape.
fn fast_path_keeps_canonical<Key, Value, D>(
    entries: &[SegmentEntry<Key, Value>],
    edit: &Edit<Key, Value>,
    manifest: &Manifest,
) -> bool
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    match edit {
        Edit::Upsert(entry) => {
            let found = entries.binary_search_by(|e| e.key.cmp(&entry.key));
            if let Ok(at) = found {
                // A value update moves no key, but under byte pacing the
                // value's payload weight funds boundary decisions: a
                // changed weight can move cuts, so only a weight-neutral
                // update is provably shape-free.
                return manifest.max_segment == 0
                    || entries[at].value.payload_weight() == entry.value.payload_weight();
            }
            // The full bank-zero coin: the seam the newcomer creates is
            // preceded by an accepted seam whenever this fast path can
            // apply (vetoed adjacency is rejected below), so its bank is
            // zero and the entry's own weight is the exact charge.
            if D::leaf_cut(entry.hashed(), entry.weight(manifest), manifest) {
                return false; // inserting a cutting coin splits the segment
            }
            let at = found.unwrap_err();
            // Appending after a boundary last entry would leave it interior.
            let appends_last = at == entries.len();
            let last_is_boundary = entries
                .last()
                .map(|e| D::rank(e.hashed(), manifest) > BOTTOM_RANK)
                .unwrap_or(false);
            if appends_last && last_is_boundary {
                return false;
            }
            // Under the backstop, joining a vetoed stretch changes the
            // stretch's weight, and its forced anchors are a function of
            // the whole stretch: re-shape so the regroup re-derives them.
            // The check fails cheaply (a length test) for every ordinary
            // key; by downward closure one adjacent seam suffices to
            // detect membership.
            if manifest.max_segment > 0 {
                let joins_stretch = (at > 0
                    && D::vetoes(entries[at - 1].key.as_ref(), entry.key.as_ref(), manifest))
                    || (at < entries.len()
                        && D::vetoes(entry.key.as_ref(), entries[at].key.as_ref(), manifest));
                if joins_stretch {
                    return false;
                }
            }
            true
        }
        Edit::Delete(key) => match entries.binary_search_by(|e| e.key.cmp(key)) {
            Ok(at) => {
                // Removing the only entry empties the segment: not fast.
                if entries.len() <= 1 {
                    return false;
                }
                // Removing an interior entry joins its neighbors' seams: a
                // high-rank predecessor whose cut the removed key's seam
                // vetoed may now face an early-diverging successor, so a
                // cut appears. (The joined seam can only be MORE
                // distinguishable than either removed seam, so an existing
                // cut never dissolves this way.) The old-seam veto test runs
                // first: it fails cheaply everywhere outside near-duplicate
                // stretches, so the predecessor's rank hash is paid only at
                // a genuine un-veto joint.
                if at > 0 && at + 1 < entries.len() {
                    let predecessor = entries[at - 1].key.as_ref();
                    if D::vetoes(predecessor, entries[at].key.as_ref(), manifest)
                        && !D::vetoes(predecessor, entries[at + 1].key.as_ref(), manifest)
                        && D::rank(entries[at - 1].hashed(), manifest) > BOTTOM_RANK
                    {
                        return false;
                    }
                }
                // Under the backstop, removing a vetoed stretch's member
                // changes the stretch's weight and may move its forced
                // anchors: re-shape so the regroup re-derives them.
                if manifest.max_segment > 0 {
                    let leaves_stretch = (at > 0
                        && D::vetoes(
                            entries[at - 1].key.as_ref(),
                            entries[at].key.as_ref(),
                            manifest,
                        ))
                        || (at + 1 < entries.len()
                            && D::vetoes(
                                entries[at].key.as_ref(),
                                entries[at + 1].key.as_ref(),
                                manifest,
                            ));
                    if leaves_stretch {
                        return false;
                    }
                }
                true
            }
            // Key absent: no-op, trivially canonical.
            Err(_) => true,
        },
    }
}

/// Applies one edit to a sorted segment in place, through the segment's own
/// edit methods so its cached total weight stays exact.
fn apply_to_segment<Key, Value>(segment: &mut TransientSegment<Key, Value>, edit: Edit<Key, Value>)
where
    Key: self::Key,
    Value: self::Value,
{
    match edit {
        Edit::Upsert(entry) => segment.upsert(entry),
        Edit::Delete(key) => segment.delete(&key),
    }
}

/// Index of the child whose subtree covers `key`: the last child whose
/// separator is at or below the key (a probe equal to a separator belongs to
/// the seam's right side), clamped to the leftmost child when the key sits
/// below every separator. A child whose separator cannot be read is a
/// corrupt node: the error surfaces instead of silently routing the edit
/// into the wrong subtree.
fn child_for<Key, Value>(
    children: &[Node<Key, Value>],
    key: &[u8],
) -> Result<usize, DialogSearchTreeError>
where
    Key: self::Key,
{
    let mut at = 0usize;
    while at + 1 < children.len() {
        if children[at + 1].separator()? <= key {
            at += 1;
        } else {
            break;
        }
    }
    Ok(at)
}

/// One step of an ascending traversal plan over a transient spine, captured so
/// the streamed read owns everything it touches.
///
/// A [`StreamStep::Persistent`] is an untouched, fully persistent subtree to
/// stream by hash; a [`StreamStep::Entry`] is an owned entry from an edited
/// (transient) leaf to yield directly. The plan lists these left to right, so
/// concatenating their outputs yields entries in ascending key order.
enum StreamStep<Key, Value> {
    /// A persistent subtree to stream by its root hash.
    Persistent(Blake3Hash),
    /// An owned entry from a transient leaf.
    Entry(Entry<Key, Value>),
}

/// Walks the transient `node` left to right, appending each persistent subtree
/// (as a hash) and each transient leaf entry (cloned) to `plan` in ascending
/// key order, and each index's buffered writes in `bounds` to `pending`,
/// root-most first (the order that picks a key's winner).
///
/// Children whose key span cannot intersect `bounds` are pruned: a child's
/// span is `[its separator, the next sibling's separator)` under lower-bound
/// routing, except that the first child is open-ended below (a key under every
/// separator routes to it, as the walker partitions), so a subtree entirely
/// below the range start or at/above the range end contributes nothing and
/// costs neither a clone (transient) nor a root fetch and descent
/// (persistent). A sibling whose separator cannot be read
/// is treated as unbounded: pruning degrades, correctness does not.
fn collect_stream_plan<Key, Value>(
    node: &TransientNode<Key, Value>,
    bounds: &(Bound<Key>, Bound<Key>),
    plan: &mut Vec<StreamStep<Key, Value>>,
    pending: &mut Vec<NoveltyEntry<Value>>,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value + Clone,
{
    // Whether a child spanning `[span_start, span_end)` (separator bytes;
    // `None` when unknown) could hold a key inside `bounds`.
    let intersects = |span_start: Option<&[u8]>, span_end: Option<&[u8]>| {
        let below = match (&bounds.0, span_end) {
            // Keys are < span_end <= start: every key sorts below the range.
            (Bound::Included(start) | Bound::Excluded(start), Some(end)) => end <= start.as_ref(),
            _ => false,
        };
        let above = match (&bounds.1, span_start) {
            // Keys are >= span_start > end (or >= end when exclusive).
            (Bound::Included(end), Some(start)) => start > end.as_ref(),
            (Bound::Excluded(end), Some(start)) => start >= end.as_ref(),
            _ => false,
        };
        !below && !above
    };

    match node {
        TransientNode::Index(index) => {
            crate::hitchhiker::collect_index_novelty::<Key, Value, _>(index, bounds, pending)?;
            for (at, child) in index.children.iter().enumerate() {
                // The first child is open-ended below, as the walker
                // partitions: a key under every separator routes to it.
                let span_start = if at == 0 {
                    None
                } else {
                    child.separator().ok()
                };
                let span_end = index
                    .children
                    .get(at + 1)
                    .and_then(|sibling| sibling.separator().ok());
                if !intersects(span_start, span_end) {
                    continue;
                }
                match child {
                    Node::Persistent(link) => {
                        plan.push(StreamStep::Persistent(link.node.clone()));
                    }
                    Node::Transient(child) => collect_stream_plan(child, bounds, plan, pending)?,
                }
            }
        }
        TransientNode::Segment(segment) => {
            for entry in segment.entries() {
                if bounds.contains(&entry.key) {
                    plan.push(StreamStep::Entry(Entry::clone(entry)));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use std::collections::HashSet;

    use super::{TransientNode, TransientRoot};
    use crate::helpers::Blocks;
    use crate::{Distribution, Geometric, Hashed, Manifest};
    use anyhow::Result;
    use dialog_common::Blake3Hash;

    use crate::{
        Buffer, Delta, Entry, PersistentNode, PersistentTree, Piece, Rank, TransientTree,
        distribution,
    };

    type TestTree = PersistentTree<[u8; 4], Vec<u8>>;
    type TestStorage = Blocks;

    /// The geometric rank of a `u32` key, hashed the same way the tree hashes it.
    fn rank_of(key: u32) -> Rank {
        distribution::geometric::rank(
            &Blake3Hash::hash(&key.to_le_bytes()),
            &crate::Manifest::default(),
        )
    }

    /// The keys in `range` that act as segment boundaries (rank above the
    /// leaf threshold).
    fn boundary_keys(range: std::ops::Range<u32>) -> Vec<u32> {
        range.filter(|&i| rank_of(i) > 1).collect()
    }

    /// The keys in `range` that are interior (not segment boundaries).
    fn interior_keys(range: std::ops::Range<u32>) -> Vec<u32> {
        range.filter(|&i| rank_of(i) <= 1).collect()
    }

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// Build a tree by inserting `keys` one at a time, each in its own
    /// single-operation edit batch, then flush it to storage. Persisting after
    /// every operation is the history-independence baseline a single combined
    /// batch must reproduce.
    async fn sequential(keys: &[u32], storage: &mut TestStorage) -> Result<TestTree> {
        let mut tree = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for &k in keys {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this
            // persist created: a persist writes new nodes only into the delta,
            // never into storage, so they must be stored before the following
            // edit descends into them.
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

    #[dialog_common::test]
    async fn it_matches_sequential_inserts() -> Result<()> {
        let mut storage = Blocks::new();

        let keys: Vec<u32> = (0..500).collect();
        let expected = sequential(&keys, &mut storage).await?;

        let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
        for &k in &keys {
            edit = edit
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;

        assert_eq!(
            tree.root(),
            expected.root(),
            "batched inserts must match sequential inserts"
        );
        Ok(())
    }

    /// Building and then editing a tree stamps the manifest into the root node
    /// both times: an edit re-persists with the same manifest, so the format
    /// is stable across edits and readable from any node.
    #[dialog_common::test]
    async fn it_stamps_the_manifest_into_the_root_across_edits() -> Result<()> {
        use crate::{Manifest, PersistentNode};

        let mut storage = Blocks::new();
        let built = sequential(&(0..200).collect::<Vec<u32>>(), &mut storage).await?;

        // A fresh cache reads the persisted nodes straight from storage,
        // through a handle of its own so the edit below can keep writing.
        let reader = storage.clone();
        let (env, reading) = (
            &reader,
            &crate::Reading::new(crate::helpers::test_subject()),
        );
        let root: PersistentNode<[u8; 4], Vec<u8>> = reading.node(env, built.root()).await?;
        assert_eq!(root.manifest()?, Manifest::default());

        // Edit the built tree and persist; the new root still carries the
        // manifest.
        let mut delta = Delta::zero();
        let edited = built
            .edit()
            .insert(9999u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        let edited_root: PersistentNode<[u8; 4], Vec<u8>> =
            reading.node(env, edited.root()).await?;
        assert_eq!(edited_root.manifest()?, Manifest::default());
        Ok(())
    }

    /// A tiny deterministic xorshift PRNG so the property tests are reproducible
    /// without pulling in seeded-`rand` plumbing.
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Rng(seed ^ 0x9E3779B97F4A7C15)
        }

        fn next_u32(&mut self) -> u32 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            (x >> 32) as u32
        }

        /// Fisher-Yates shuffle.
        fn shuffle<T>(&mut self, items: &mut [T]) {
            for i in (1..items.len()).rev() {
                let j = (self.next_u32() as usize) % (i + 1);
                items.swap(i, j);
            }
        }
    }

    /// Applies `keys` to a fresh [`Edit`] in order, then persists and returns the
    /// root hash.
    async fn batched(keys: &[u32], storage: &TestStorage) -> Result<Blake3Hash> {
        let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
        for &k in keys {
            edit = edit
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        Ok(tree.root().clone())
    }

    #[dialog_common::test]
    async fn it_matches_sequential_for_random_insert_order() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..200u64 {
            let mut keys: Vec<u32> = (0..300).collect();
            Rng::new(seed).shuffle(&mut keys);

            let expected = sequential(&keys, &mut storage).await?;
            let root = batched(&keys, &storage).await?;

            assert_eq!(
                &root,
                expected.root(),
                "seed {seed}: batched inserts in random order must match sequential"
            );
        }
        Ok(())
    }

    /// Build a tree from `keys`, then delete `to_delete`, each operation in its
    /// own single-operation edit batch, flush, and return the resulting tree.
    /// This is the per-operation-persist baseline for the delete oracles.
    async fn sequential_with_deletes(
        keys: &[u32],
        to_delete: &[u32],
        storage: &mut TestStorage,
    ) -> Result<TestTree> {
        let mut tree = sequential(keys, storage).await?;
        let mut delta = Delta::zero();
        for &k in to_delete {
            tree = tree
                .edit()
                .delete(&k.to_le_bytes(), storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this
            // persist created.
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

    /// Every single-key boundary delete from a 0..N tree must match the shaper.
    /// This covers boundary keys at all levels, the case that needed the
    /// right-neighbor entry fusion.
    #[dialog_common::test]
    async fn it_matches_sequential_for_every_single_delete() -> Result<()> {
        let mut storage = Blocks::new();
        let keys: Vec<u32> = (0..200).collect();

        for &victim in &keys {
            let expected = sequential_with_deletes(&keys, &[victim], &mut storage).await?;
            let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &k in &keys {
                edit = edit
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            edit = edit.delete(&victim.to_le_bytes(), &storage).await?;
            let mut delta = Delta::zero();
            let tree = edit.persist(&mut delta)?;
            assert_eq!(
                tree.root(),
                expected.root(),
                "deleting single key {victim} must match the shaper"
            );
        }
        Ok(())
    }

    /// Batched deletes (50 random of 300) must match the sequential shaper.
    #[dialog_common::test]
    async fn it_matches_sequential_with_deletes() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..200u64 {
            let keys: Vec<u32> = (0..300).collect();
            let mut to_delete: Vec<u32> = (0..300).collect();
            let mut rng = Rng::new(seed);
            rng.shuffle(&mut to_delete);
            to_delete.truncate(50);

            let expected = sequential_with_deletes(&keys, &to_delete, &mut storage).await?;

            let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &k in &keys {
                edit = edit
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            for &k in &to_delete {
                edit = edit.delete(&k.to_le_bytes(), &storage).await?;
            }
            let mut delta = Delta::zero();
            let tree = edit.persist(&mut delta)?;

            assert_eq!(
                tree.root(),
                expected.root(),
                "seed {seed}: batched delete must match sequential delete"
            );
        }
        Ok(())
    }

    /// A random interleaving of inserts and deletes in one batch must match the
    /// same operations applied one at a time, each persisted in its own batch.
    /// This is the strongest oracle: it exercises seams created and dissolved
    /// repeatedly within a single edit.
    #[dialog_common::test]
    async fn it_matches_sequential_for_random_interleaved_ops() -> Result<()> {
        let storage = Blocks::new();

        for seed in 0..200u64 {
            let mut rng = Rng::new(seed);

            // Build a randomized op stream over a small key domain so inserts
            // and deletes collide on the same keys, churning boundaries.
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..400 {
                let is_insert = !(rng.next_u32()).is_multiple_of(3); // ~2/3 inserts
                let key = rng.next_u32() % 150;
                ops.push((is_insert, key));
            }

            // Sequential reference through Tree.
            let mut sequential = TestTree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for &(is_insert, key) in &ops {
                sequential = if is_insert {
                    sequential
                        .edit()
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                        .persist(&mut delta)?
                } else {
                    sequential
                        .edit()
                        .delete(&key.to_le_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?
                };
                // Flush after each persist so the next edit can load the nodes
                // this persist created.
                for (_, node) in delta.flush() {
                    storage.store(
                        node.buffer()
                            .expect("a node built from its block has one")
                            .clone(),
                    );
                }
            }

            // Batched through Edit.
            let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &(is_insert, key) in &ops {
                edit = if is_insert {
                    edit.insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                } else {
                    edit.delete(&key.to_le_bytes(), &storage).await?
                };
            }
            let mut batched_delta = Delta::zero();
            let batched = edit.persist(&mut batched_delta)?;

            assert_eq!(
                batched.root(),
                sequential.root(),
                "seed {seed}: interleaved batched ops must match sequential"
            );
        }
        Ok(())
    }

    /// The transient read path (`get` / `stream_range`) must see exactly the
    /// An in-flight insert is readable from the same transient batch before any
    /// persist or flush: reads walk the live spine, not storage.
    #[dialog_common::test]
    async fn it_reads_unflushed_insertions() -> Result<()> {
        let storage = Blocks::new();

        let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();

        edit = edit
            .insert(1u32.to_le_bytes(), vec![1, 2, 3], &storage)
            .await?;
        assert_eq!(
            edit.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![1, 2, 3]),
            "an in-flight insert should be readable before persisting"
        );

        edit = edit
            .insert(2u32.to_le_bytes(), vec![4, 5, 6], &storage)
            .await?;
        assert_eq!(
            edit.get(&1u32.to_le_bytes(), &storage).await?,
            Some(vec![1, 2, 3])
        );
        assert_eq!(
            edit.get(&2u32.to_le_bytes(), &storage).await?,
            Some(vec![4, 5, 6])
        );

        Ok(())
    }

    /// A transient batch reads a mix of flushed-from-storage keys (an earlier,
    /// flushed tree the batch opened over) and its own in-flight keys.
    #[dialog_common::test]
    async fn it_reads_in_flight_and_stored_keys() -> Result<()> {
        let mut storage = Blocks::new();

        // Build and flush a baseline of 0..5 so those keys live in storage.
        let base = sequential(&(0..5).collect::<Vec<_>>(), &mut storage).await?;

        // Open a batch over it and add 5..10 in flight, without persisting.
        // `sequential` stores each value as the key's little-endian bytes, so
        // the in-flight inserts use the same value form for a uniform assertion.
        let mut edit = base.edit();
        for i in 5..10u32 {
            edit = edit
                .insert(i.to_le_bytes(), i.to_le_bytes().to_vec(), &storage)
                .await?;
        }

        // 0..5 resolve through storage (untouched persistent subtrees), 5..10
        // through the live transient spine.
        for i in 0..10u32 {
            assert_eq!(
                edit.get(&i.to_le_bytes(), &storage).await?,
                Some(i.to_le_bytes().to_vec()),
                "key {i} should be readable from the in-flight batch"
            );
        }

        Ok(())
    }

    /// tree `persist` would produce. For many random insert/delete batches,
    /// build a transient tree WITHOUT persisting, then persist a clone of the
    /// same batch to a [`PersistentTree`]; the transient `get` of every probed
    /// key and the full ordered `stream_range(..)` must match the persistent
    /// tree's `get` / `stream_range` exactly.
    #[dialog_common::test]
    async fn it_reads_in_flight_edits_like_persist() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();

        for seed in 0..200u64 {
            let mut rng = Rng::new(seed);

            // A randomized op stream over a small key domain so inserts and
            // deletes collide on the same keys, churning boundaries and leaving
            // a mix of transient and persistent subtrees in flight.
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..400 {
                let is_insert = !(rng.next_u32()).is_multiple_of(3); // ~2/3 inserts
                let key = rng.next_u32() % 150;
                ops.push((is_insert, key));
            }

            // Build the transient tree in flight, never persisting it here.
            let mut transient = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &(is_insert, key) in &ops {
                transient = if is_insert {
                    transient
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                } else {
                    transient.delete(&key.to_le_bytes(), &storage).await?
                };
            }

            // Build the same batch again and persist it, flushing to storage so
            // the persistent reference reads are fully resolvable.
            let mut reference = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &(is_insert, key) in &ops {
                reference = if is_insert {
                    reference
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                } else {
                    reference.delete(&key.to_le_bytes(), &storage).await?
                };
            }
            let mut delta = Delta::zero();
            let persistent = reference.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }

            // Every key in the domain (present or absent) must read identically.
            for key in 0..160u32 {
                let from_transient = transient.get(&key.to_le_bytes(), &storage).await?;
                let from_persistent = persistent.get(&key.to_le_bytes(), &storage).await?;
                assert_eq!(
                    from_transient, from_persistent,
                    "seed {seed}: transient get of key {key} must match persisted get"
                );
            }

            // The full ordered stream must match entry for entry.
            let mut transient_entries = Vec::new();
            {
                let stream = transient.stream_range(.., &storage);
                futures_util::pin_mut!(stream);
                while let Some(entry) = stream.next().await {
                    let entry = entry?;
                    transient_entries.push((entry.key, entry.value));
                }
            }

            let mut persistent_entries = Vec::new();
            {
                let stream = persistent.stream_range(.., &storage);
                futures_util::pin_mut!(stream);
                while let Some(entry) = stream.next().await {
                    let entry = entry?;
                    persistent_entries.push((entry.key, entry.value));
                }
            }

            assert_eq!(
                transient_entries, persistent_entries,
                "seed {seed}: transient stream must match persisted stream"
            );
        }

        Ok(())
    }

    /// A bounded `stream_range` over the in-flight transient tree must match the
    /// same bounded range over the persisted tree, exercising the bound-clamping
    /// in both the transient leaves and the delegated persistent subtrees.
    #[dialog_common::test]
    async fn it_streams_bounded_ranges_like_persist() -> Result<()> {
        use futures_util::StreamExt;

        let storage = Blocks::new();

        for seed in 0..50u64 {
            let mut keys: Vec<u32> = (0..300).collect();
            Rng::new(seed).shuffle(&mut keys);

            let mut transient = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &k in &keys {
                transient = transient
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }

            let mut reference = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &k in &keys {
                reference = reference
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            let persistent = reference.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }

            let range = 73u32.to_le_bytes()..210u32.to_le_bytes();

            let mut transient_entries = Vec::new();
            {
                let stream = transient.stream_range(range.clone(), &storage);
                futures_util::pin_mut!(stream);
                while let Some(entry) = stream.next().await {
                    transient_entries.push(entry?.key);
                }
            }

            let mut persistent_entries = Vec::new();
            {
                let stream = persistent.stream_range(range.clone(), &storage);
                futures_util::pin_mut!(stream);
                while let Some(entry) = stream.next().await {
                    persistent_entries.push(entry?.key);
                }
            }

            assert_eq!(
                transient_entries, persistent_entries,
                "seed {seed}: bounded transient stream must match persisted stream"
            );
        }

        Ok(())
    }

    /// A transient scan reads exactly what the persisted tree's scan and `get`
    /// read, for trees edited below the current minimum, above the maximum
    /// and between existing keys, over bounded and unbounded, inclusive and
    /// exclusive ranges, including ranges that end just below a separator.
    #[dialog_common::test]
    async fn it_scans_edited_trees_like_the_persisted_tree() -> Result<()> {
        use futures_util::StreamExt;
        use std::ops::Bound;

        type Bounds = (Bound<[u8; 4]>, Bound<[u8; 4]>);

        fn key(n: u32) -> [u8; 4] {
            n.to_be_bytes()
        }

        let mut storage = Blocks::new();

        for seed in 0..12u64 {
            let mut rng = Rng::new(seed + 1);

            // A base tree over a middle band, several levels deep.
            let mut base_keys: Vec<u32> = (0..1_500).map(|i| 100_000 + i * 7).collect();
            rng.shuffle(&mut base_keys);
            let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &k in &base_keys {
                edit = edit.insert(key(k), key(k).to_vec(), &storage).await?;
            }
            let mut delta = Delta::zero();
            let base = edit.persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            // Edits below the minimum, above the maximum and between.
            let mut added: Vec<u32> = Vec::new();
            for _ in 0..(1 + rng.next_u32() % 40) {
                added.push(rng.next_u32() % 100_000);
            }
            for _ in 0..(rng.next_u32() % 40) {
                added.push(120_000 + rng.next_u32() % 100_000);
            }
            for _ in 0..(rng.next_u32() % 40) {
                added.push(100_000 + rng.next_u32() % 10_500);
            }

            let mut sorted_base = base_keys.clone();
            sorted_base.sort_unstable();
            let mut removed: Vec<u32> = sorted_base
                .iter()
                .take((rng.next_u32() % 80) as usize)
                .copied()
                .collect();
            for _ in 0..(rng.next_u32() % 30) {
                removed.push(sorted_base[(rng.next_u32() as usize) % sorted_base.len()]);
            }
            removed.sort_unstable();
            removed.dedup();

            let mut transient = base.clone().edit();
            for &k in &removed {
                transient = transient.delete(&key(k), &storage).await?;
            }
            for &k in &added {
                transient = transient.insert(key(k), key(k).to_vec(), &storage).await?;
            }
            let mut reference = base.edit();
            for &k in &removed {
                reference = reference.delete(&key(k), &storage).await?;
            }
            for &k in &added {
                reference = reference.insert(key(k), key(k).to_vec(), &storage).await?;
            }
            let mut delta = Delta::zero();
            let persisted = reference.persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            let mut everything: Vec<u32> = base_keys
                .iter()
                .filter(|k| removed.binary_search(k).is_err())
                .chain(added.iter())
                .copied()
                .collect();
            everything.sort_unstable();
            everything.dedup();

            // Ranges ending just below, at and just above keys of the tree.
            let mut ends: Vec<u32> = vec![0, 1, 99_999, 100_000, 100_001, 300_000];
            for _ in 0..40 {
                let at = everything[(rng.next_u32() as usize) % everything.len()];
                ends.push(at);
                ends.push(at.saturating_sub(1));
                ends.push(at + 1);
            }
            ends.push(*everything.first().unwrap());
            let mut ranges: Vec<Bounds> = vec![(Bound::Unbounded, Bound::Unbounded)];
            for &end in &ends {
                ranges.push((Bound::Unbounded, Bound::Included(key(end))));
                ranges.push((Bound::Unbounded, Bound::Excluded(key(end))));
                ranges.push((Bound::Included(key(end)), Bound::Unbounded));
                ranges.push((Bound::Excluded(key(end)), Bound::Unbounded));
                let start = rng.next_u32() % (end + 1);
                ranges.push((Bound::Included(key(start)), Bound::Included(key(end))));
                ranges.push((Bound::Included(key(start)), Bound::Excluded(key(end))));
                ranges.push((Bound::Excluded(key(start)), Bound::Included(key(end))));
                ranges.push((Bound::Excluded(key(start)), Bound::Excluded(key(end))));
            }

            for range in ranges {
                let mut from_transient = Vec::new();
                {
                    let stream = transient.stream_range(range, &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        from_transient.push(entry?.key);
                    }
                }
                let mut from_persisted = Vec::new();
                {
                    let stream = persisted.stream_range(range, &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        from_persisted.push(entry?.key);
                    }
                }
                let expected: Vec<[u8; 4]> = everything
                    .iter()
                    .map(|&k| key(k))
                    .filter(|k| std::ops::RangeBounds::contains(&range, k))
                    .collect();
                assert_eq!(
                    from_persisted, expected,
                    "seed {seed}: persisted scan of {range:?} disagrees with the model"
                );
                assert_eq!(
                    from_transient, from_persisted,
                    "seed {seed}: transient scan of {range:?} disagrees with the persisted scan"
                );
            }

            for &k in everything.iter().step_by(7).chain(added.iter()) {
                let found = transient.get(&key(k), &storage).await?;
                assert_eq!(
                    found.map(|v| v.to_vec()),
                    Some(key(k).to_vec()),
                    "seed {seed}: get {k}"
                );
            }
        }

        Ok(())
    }

    /// A transient scan reads the writes a hitchhiker tree left buffered in
    /// the spine's indexes, as `get` and the persisted tree's scan do: the
    /// ops are newer than anything beneath them, so an asserted key shows,
    /// a retracted one does not, and an overwrite shows the new value.
    #[dialog_common::test]
    async fn it_scans_buffered_writes_of_an_edited_tree_like_the_persisted_tree() -> Result<()> {
        use crate::HitchhikerTree;
        use futures_util::StreamExt;
        use std::collections::BTreeMap;
        use std::ops::Bound;

        type Bounds = (Bound<[u8; 4]>, Bound<[u8; 4]>);

        fn key(n: u32) -> [u8; 4] {
            n.to_be_bytes()
        }

        let mut storage = Blocks::new();

        for seed in 0..8u64 {
            let mut rng = Rng::new(seed + 1);

            let mut base_keys: Vec<u32> = (0..1_500).map(|i| 100_000 + i * 7).collect();
            rng.shuffle(&mut base_keys);
            let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
            for &k in &base_keys {
                edit = edit.insert(key(k), key(k).to_vec(), &storage).await?;
            }
            let mut delta = Delta::zero();
            let base = edit.persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            let mut model: BTreeMap<[u8; 4], Vec<u8>> = base_keys
                .iter()
                .map(|&k| (key(k), key(k).to_vec()))
                .collect();

            // Buffered writes below the minimum, above the maximum, between,
            // overwriting and retracting, left unsettled in the root.
            let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(10_000);
            for _ in 0..(5 + rng.next_u32() % 25) {
                let k = match rng.next_u32() % 4 {
                    0 => rng.next_u32() % 100_000,
                    1 => 120_000 + rng.next_u32() % 100_000,
                    2 => 100_000 + rng.next_u32() % 10_500,
                    _ => base_keys[(rng.next_u32() as usize) % base_keys.len()],
                };
                if rng.next_u32().is_multiple_of(3) {
                    buffered = buffered.delete_deferred(key(k), &storage).await?;
                    model.remove(&key(k));
                } else {
                    let value = format!("buffered-{seed}-{k}").into_bytes();
                    buffered = buffered
                        .insert_deferred(key(k), value.clone(), &storage)
                        .await?;
                    model.insert(key(k), value);
                }
            }
            let mut delta = Delta::zero();
            let root = buffered.persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;
            let tree = TestTree::at(crate::helpers::test_subject(), root);

            // A canonical edit loads the spine and leaves the other links'
            // buffers where they are.
            let touched = 100_000 + 7 * (rng.next_u32() % 1_500) + 3;
            let transient = tree
                .edit()
                .insert(key(touched), key(touched).to_vec(), &storage)
                .await?;
            model.insert(key(touched), key(touched).to_vec());
            let mut delta = Delta::zero();
            let persisted = tree
                .edit()
                .insert(key(touched), key(touched).to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            let all: Vec<[u8; 4]> = model.keys().copied().collect();
            let mut ranges: Vec<Bounds> = vec![(Bound::Unbounded, Bound::Unbounded)];
            for _ in 0..60 {
                let a = all[(rng.next_u32() as usize) % all.len()];
                let b = all[(rng.next_u32() as usize) % all.len()];
                let (a, b) = if a <= b { (a, b) } else { (b, a) };
                ranges.push((Bound::Included(a), Bound::Included(b)));
                ranges.push((Bound::Excluded(a), Bound::Excluded(b)));
                ranges.push((Bound::Unbounded, Bound::Included(b)));
                ranges.push((Bound::Included(a), Bound::Unbounded));
            }

            for range in ranges {
                let mut from_transient = Vec::new();
                {
                    let stream = transient.stream_range(range, &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        let entry = entry?;
                        from_transient.push((entry.key, entry.value));
                    }
                }
                let mut from_persisted = Vec::new();
                {
                    let stream = persisted.stream_range(range, &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        let entry = entry?;
                        from_persisted.push((entry.key, entry.value));
                    }
                }
                let expected: Vec<([u8; 4], Vec<u8>)> = model
                    .iter()
                    .filter(|(k, _)| std::ops::RangeBounds::contains(&range, *k))
                    .map(|(k, v)| (*k, v.clone()))
                    .collect();
                assert!(
                    from_persisted == expected,
                    "seed {seed}: persisted scan of {range:?} disagrees with the model"
                );
                let missing: Vec<_> = expected
                    .iter()
                    .filter(|entry| !from_transient.contains(entry))
                    .map(|(k, _)| u32::from_be_bytes(*k))
                    .collect();
                let extra: Vec<_> = from_transient
                    .iter()
                    .filter(|entry| !expected.contains(entry))
                    .map(|(k, _)| u32::from_be_bytes(*k))
                    .collect();
                assert!(
                    missing.is_empty()
                        && extra.is_empty()
                        && from_transient.len() == expected.len(),
                    "seed {seed}: transient scan of {range:?} misses {missing:?} and adds {extra:?}"
                );
            }

            for (k, v) in &model {
                assert_eq!(
                    transient.get(k, &storage).await?.as_ref(),
                    Some(v),
                    "seed {seed}: get {k:?}"
                );
            }
        }

        Ok(())
    }

    /// Flushes a delta's pending nodes into `storage`, so the persisted tree's
    /// root becomes reachable from storage alone. Used by the canonical-form
    /// tests, which compare a flushed delete result against an independent
    /// from-scratch rebuild.
    async fn flush_into<K, V>(
        delta: &mut Delta<Blake3Hash, PersistentNode<K, V>>,
        storage: &mut TestStorage,
    ) -> Result<()> {
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(())
    }

    /// Deleting a boundary key must yield the same root as building a tree from
    /// the surviving keys directly. The from-scratch rebuild is an independent
    /// canonical oracle: it never touches the delete path, so a delete that
    /// reshapes incorrectly cannot also corrupt the reference.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_after_deleting_a_boundary_entry() -> Result<()> {
        let mut storage = Blocks::new();

        let all_keys: Vec<u32> = (0..1000).collect();
        let boundaries = boundary_keys(0..1000);
        assert!(
            boundaries.len() >= 2,
            "need at least 2 boundary keys for a meaningful test; got {}",
            boundaries.len()
        );

        let full_tree = sequential(&all_keys, &mut storage).await?;

        for &bk in boundaries.iter().take(5) {
            let mut delta = Delta::zero();
            let tree_via_delete = full_tree
                .edit()
                .delete(&bk.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            let remaining: Vec<u32> = all_keys.iter().copied().filter(|&k| k != bk).collect();
            let tree_from_scratch = sequential(&remaining, &mut storage).await?;

            assert_eq!(
                tree_via_delete.root(),
                tree_from_scratch.root(),
                "deleting boundary key {bk} should produce the same root \
                 as building from scratch without it"
            );
        }

        Ok(())
    }

    /// Deleting a non-boundary key must yield the same root as building from the
    /// surviving keys directly.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_after_deleting_a_non_boundary_entry() -> Result<()> {
        let mut storage = Blocks::new();

        let all_keys: Vec<u32> = (0..1000).collect();
        let non_boundaries = interior_keys(0..1000);
        assert!(!non_boundaries.is_empty());

        let full_tree = sequential(&all_keys, &mut storage).await?;

        for &key in non_boundaries.iter().take(5) {
            let mut delta = Delta::zero();
            let tree_via_delete = full_tree
                .edit()
                .delete(&key.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            let remaining: Vec<u32> = all_keys.iter().copied().filter(|&k| k != key).collect();
            let tree_from_scratch = sequential(&remaining, &mut storage).await?;

            assert_eq!(
                tree_via_delete.root(),
                tree_from_scratch.root(),
                "deleting non-boundary key {key} should produce the same root \
                 as building from scratch without it"
            );
        }

        Ok(())
    }

    /// Building a tree then pruning the extra keys must converge to the same
    /// root as a direct build of the final key set.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_after_bulk_deletion() -> Result<()> {
        let mut storage = Blocks::new();

        let final_keys: Vec<u32> = (0..200).collect();
        let extra_keys: Vec<u32> = (200..400).collect();

        let mut all_keys = final_keys.clone();
        all_keys.extend(&extra_keys);

        let tree_direct = sequential(&final_keys, &mut storage).await?;

        let mut tree_pruned = sequential(&all_keys, &mut storage).await?;
        let mut delta = Delta::zero();
        for &ek in &extra_keys {
            tree_pruned = tree_pruned
                .edit()
                .delete(&ek.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this
            // persist created.
            flush_into(&mut delta, &mut storage).await?;
        }

        assert_eq!(
            tree_direct.root(),
            tree_pruned.root(),
            "build-then-prune must converge to the same root as a direct build"
        );

        Ok(())
    }

    /// Deleting a key then re-inserting it must restore the original root,
    /// confirming an edit and its inverse cancel exactly.
    #[dialog_common::test]
    async fn it_restores_original_root_after_delete_then_reinsert() -> Result<()> {
        let mut storage = Blocks::new();

        let all_keys: Vec<u32> = (0..500).collect();
        let original = sequential(&all_keys, &mut storage).await?;

        // A mix of boundary and non-boundary keys.
        let test_keys: Vec<u32> = {
            let mut keys = boundary_keys(0..500);
            keys.extend(interior_keys(0..500).into_iter().take(3));
            keys.truncate(6);
            keys
        };

        for &key in &test_keys {
            let mut delete_delta = Delta::zero();
            let after_delete = original
                .edit()
                .delete(&key.to_le_bytes(), &storage)
                .await?
                .persist(&mut delete_delta)?;
            flush_into(&mut delete_delta, &mut storage).await?;

            let mut restore_delta = Delta::zero();
            let restored = after_delete
                .edit()
                .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut restore_delta)?;
            flush_into(&mut restore_delta, &mut storage).await?;

            assert_eq!(
                original.root(),
                restored.root(),
                "delete then re-insert of key {key} should restore the original root"
            );
        }

        Ok(())
    }

    /// An insert-only history and an insert-then-delete history that end with the
    /// same entry set must converge to the same root (history independence).
    #[dialog_common::test]
    async fn it_converges_to_same_root_regardless_of_operation_history() -> Result<()> {
        let mut storage = Blocks::new();

        // History A: insert 0..100 directly.
        let tree_a = sequential(&(0..100).collect::<Vec<_>>(), &mut storage).await?;

        // History B: insert 0..200, then delete 100..200.
        let mut tree_b = sequential(&(0..200).collect::<Vec<_>>(), &mut storage).await?;
        let mut delta = Delta::zero();
        for i in 100..200u32 {
            tree_b = tree_b
                .edit()
                .delete(&i.to_le_bytes(), &storage)
                .await?
                .persist(&mut delta)?;
            // Flush after each persist so the next edit can load the nodes this
            // persist created.
            flush_into(&mut delta, &mut storage).await?;
        }

        assert_eq!(
            tree_a.root(),
            tree_b.root(),
            "insert-only vs insert-then-delete must converge for the same entry set"
        );

        Ok(())
    }

    /// A bounded stream over a lightly-edited tree reads only blocks on the
    /// range's own path: persistent siblings whose separator spans cannot
    /// intersect the bounds are pruned from the stream plan. Regression
    /// guard — the plan once listed EVERY persistent subtree, so a small
    /// interior range over a tree edited at both ends paid a root fetch and
    /// descent per untouched subtree.
    #[dialog_common::test]
    async fn it_prunes_out_of_range_subtrees_from_bounded_streams() -> Result<()> {
        use crate::helpers::test_storage;
        use futures_util::StreamExt as _;

        fn make_key(i: u32) -> [u8; 8] {
            let mut key = [0u8; 8];
            key[..4].copy_from_slice(&i.to_be_bytes());
            key
        }

        let storage = test_storage();
        let mut tree = PersistentTree::<[u8; 8], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..5_000u32 {
            tree = tree
                .edit()
                .insert(make_key(i), i.to_le_bytes().to_vec(), &storage)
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

        // Reopen cold (fresh node cache) so every touched block is a real
        // read, then edit both ends WITHOUT persisting: the spine is
        // transient at the edges and the middle stays persistent.
        let tree = PersistentTree::<[u8; 8], Vec<u8>>::at(
            crate::helpers::test_subject(),
            tree.root().clone(),
        );
        let edit = tree
            .edit()
            .insert(make_key(0), vec![9], &storage)
            .await?
            .insert(make_key(4_999), vec![9], &storage)
            .await?;

        storage.clear_journal();
        let stream = edit.stream_range(make_key(2_400)..make_key(2_420), &storage);
        futures_util::pin_mut!(stream);
        let mut yielded = 0usize;
        while let Some(entry) = stream.next().await {
            entry?;
            yielded += 1;
        }
        assert_eq!(yielded, 20, "the bounded stream yields exactly the range");
        let reads = storage.get_reads().len();
        assert!(
            reads <= 2,
            "reads stay proportional to the range's path, got {reads}"
        );
        Ok(())
    }

    /// A band of near-duplicate keys — every adjacent pair agreeing past
    /// `max_separator`, so every seam between them is vetoed — can never cut
    /// a boundary among themselves, whatever the coin says: edits must still
    /// terminate, produce one open segment, read back completely, and
    /// converge with a from-scratch rebuild after deletes. This is the veto
    /// analogue of the retired demotion band (where LENGTH alone glued keys
    /// together); the keys here differ only in their trailing bytes, past
    /// the separator bound.
    #[dialog_common::test]
    async fn it_handles_a_band_of_fully_vetoed_seams() -> Result<()> {
        const OVERSIZED: usize = 600; // above the default max_separator of 512

        let storage = Blocks::new();
        type BandTree = PersistentTree<[u8; OVERSIZED], Vec<u8>>;

        // The counter sits at the TAIL: adjacent keys share the 596-byte
        // prefix, far beyond `max_separator = 512`, so their shortest
        // separator exceeds the bound and the veto rejects every seam.
        let make_key = |i: u32| {
            let mut key = [0xAAu8; OVERSIZED];
            key[OVERSIZED - 4..].copy_from_slice(&i.to_be_bytes());
            key
        };

        let mut delta = Delta::zero();
        let mut tree = BandTree::empty_in(crate::helpers::test_subject());
        for i in 0..60u32 {
            tree = tree
                .edit()
                .insert(make_key(i), i.to_le_bytes().to_vec(), &storage)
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

        for i in 0..60u32 {
            let found = tree.get(&make_key(i), &storage).await?;
            assert!(found.is_some(), "oversized key {i} reads back");
        }

        // Delete a third and compare against the from-scratch build.
        for i in (0..60u32).step_by(3) {
            tree = tree
                .edit()
                .delete(&make_key(i), &storage)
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
        let mut scratch = BandTree::empty_in(crate::helpers::test_subject());
        for i in 0..60u32 {
            if i % 3 == 0 {
                continue;
            }
            scratch = scratch
                .edit()
                .insert(make_key(i), i.to_le_bytes().to_vec(), &storage)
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
        assert_eq!(
            tree.root(),
            scratch.root(),
            "the fully vetoed band converges under deletes"
        );
        Ok(())
    }

    /// A manifest carrying a shape field this build does not know is read and
    /// edited, not refused: the header reads back as written, an edit goes
    /// through and writes the unknown field back into every node it creates,
    /// and a new tree under it persists. A newer peer's tree stays usable by
    /// an older program, and the older program does not strip the newer
    /// peer's settings when it edits.
    #[dialog_common::test]
    async fn it_reads_and_edits_a_manifest_with_an_unknown_field() -> Result<()> {
        use crate::{Manifest, PersistentNodeBody};

        let storage = Blocks::new();
        // Even code 0x40 is a shape field no build knows; value 7.
        let unknown = Manifest::decode(&[0x40, 0x01, 0x07])?;
        assert!(!unknown.extensions.is_empty());
        assert_eq!(
            unknown.entry_overhead(),
            Manifest::default().entry_overhead()
        );

        let entries = vec![crate::Entry::new(
            7u32.to_le_bytes(),
            7u32.to_le_bytes().to_vec(),
        )];
        let body = PersistentNodeBody::segment_from_entries(entries, unknown.clone())?;
        let buffer = Buffer::from(body.as_bytes()?);
        let root = buffer.blake3_hash().clone();
        storage.store(buffer);

        let tree = TestTree::at(crate::helpers::test_subject(), root);
        assert_eq!(
            tree.manifest(&storage).await?,
            unknown,
            "the header reads back"
        );

        let mut delta = Delta::zero();
        let edited = tree
            .edit()
            .insert(9u32.to_le_bytes(), 9u32.to_le_bytes().to_vec(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        assert_eq!(
            edited.manifest(&storage).await?,
            unknown,
            "the edit keeps the tree's own manifest"
        );
        for key in [7u32, 9] {
            assert_eq!(
                edited.get(&key.to_le_bytes(), &storage).await?,
                Some(key.to_le_bytes().to_vec())
            );
        }

        let mut delta = Delta::zero();
        TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            unknown,
        )
        .persist(&mut delta)?;
        Ok(())
    }

    /// Stitching sources written under different manifests goes through
    /// rather than failing: the result takes the first source's manifest and
    /// holds every entry of both ranges, though its shape near the seam may
    /// not be canonical for either format.
    #[dialog_common::test]
    async fn it_stitches_sources_written_under_different_manifests() -> Result<()> {
        use crate::{Manifest, Piece};

        let storage = Blocks::new();
        let narrow = Manifest {
            fanout_n: 4,
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let mut sources = Vec::new();
        for (manifest, keys) in [
            (narrow.clone(), 0..300u32),
            (Manifest::default(), 300..600u32),
        ] {
            let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
                crate::helpers::test_subject(),
                manifest,
            );
            for key in keys {
                edit = edit
                    .insert(key.to_be_bytes(), key.to_be_bytes().to_vec(), &storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            let tree = edit.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            sources.push(tree);
        }

        let stitched = TransientTree::stitch(
            &crate::helpers::test_subject(),
            vec![
                Piece::Range {
                    source: &sources[0],
                    range: 0u32.to_be_bytes()..=299u32.to_be_bytes(),
                },
                Piece::Range {
                    source: &sources[1],
                    range: 300u32.to_be_bytes()..=599u32.to_be_bytes(),
                },
            ],
            &storage,
        )
        .await?;
        let mut delta = Delta::zero();
        let stitched = stitched.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert_eq!(stitched.manifest(&storage).await?, narrow);
        for key in 0..600u32 {
            assert_eq!(
                stitched.get(&key.to_be_bytes(), &storage).await?,
                Some(key.to_be_bytes().to_vec()),
                "key {key} survives the stitch"
            );
        }
        Ok(())
    }

    /// Editing a tree whose root was written under a different manifest than
    /// the batch expects must fail loudly: re-coining the touched spine under
    /// other format parameters (and stamping mixed headers into one tree)
    /// would silently break shape convergence between replicas. A plain edit
    /// expects nothing and adopts the root's manifest instead.
    #[dialog_common::test]
    async fn it_rejects_editing_a_tree_with_a_mismatched_manifest() -> Result<()> {
        use crate::{Manifest, PersistentNodeBody};

        let storage = Blocks::new();

        let foreign = Manifest {
            fanout_n: 4,
            ..Manifest::default()
        };
        let entries = vec![crate::Entry::new(
            7u32.to_le_bytes(),
            7u32.to_le_bytes().to_vec(),
        )];
        let body = PersistentNodeBody::segment_from_entries(entries, foreign.clone())?;
        let buffer = Buffer::from(body.as_bytes()?);
        let root = buffer.blake3_hash().clone();
        storage.store(buffer);

        let tree = TestTree::at(crate::helpers::test_subject(), root.clone());
        let result = TransientTree::<[u8; 4], Vec<u8>>::with_manifest(
            crate::helpers::test_subject(),
            root.clone(),
            Manifest::default(),
        )
        .insert(9u32.to_le_bytes(), 9u32.to_le_bytes().to_vec(), &storage)
        .await;
        assert!(
            result.is_err(),
            "editing under a mismatched manifest must fail, not silently re-coin"
        );

        let mut delta = Delta::zero();
        let adopted = tree
            .edit()
            .insert(9u32.to_le_bytes(), 9u32.to_le_bytes().to_vec(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        assert_eq!(
            adopted.manifest(&storage).await?,
            foreign,
            "a plain edit adopts the root's manifest"
        );
        Ok(())
    }

    /// Deleting a random subset must converge to the from-scratch build of
    /// the survivors. The rebuild is an oracle independent of the delete
    /// path, so any delete that reshapes non-canonically fails here even if
    /// batched and sequential deletes agree with each other.
    #[dialog_common::test]
    async fn it_matches_scratch_rebuild_for_random_deletes() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..25u64 {
            let mut rng = Rng::new(seed);
            let keys: Vec<u32> = (0..300).collect();
            let mut tree = sequential(&keys, &mut storage).await?;

            let doomed: Vec<u32> = keys
                .iter()
                .copied()
                .filter(|_| rng.next_u32().is_multiple_of(3))
                .collect();

            let mut delta = Delta::zero();
            for key in &doomed {
                tree = tree
                    .edit()
                    .delete(&key.to_le_bytes(), &storage)
                    .await?
                    .persist(&mut delta)?;
                flush_into(&mut delta, &mut storage).await?;
            }

            let survivors: Vec<u32> = keys
                .iter()
                .copied()
                .filter(|k| !doomed.contains(k))
                .collect();
            let scratch = sequential(&survivors, &mut storage).await?;

            assert_eq!(
                tree.root(),
                scratch.root(),
                "seed {seed}: deleting {} keys must match the scratch rebuild",
                doomed.len()
            );
        }
        Ok(())
    }

    /// A fast-path delete of a segment's minimum rewrites the separator in
    /// place; when the re-derived separator's seam rank RISES enough to punch
    /// an index-level cut the old separator did not, the tree must regroup to
    /// create that cut, exactly as a from-scratch build of the surviving keys
    /// would. The simulator bakes the ranks into the key bytes: deleting `b`
    /// promotes `c` (seam rank 3) to segment minimum, so the seam must now
    /// punch a level-1 cut.
    #[dialog_common::test]
    async fn it_recreates_index_cuts_when_min_delete_raises_seam_rank() -> Result<()> {
        use crate::helpers::{DistributionSimulator, SpecKey, encode_key, test_storage};
        type SpecTree = PersistentTree<SpecKey, Vec<u8>, DistributionSimulator>;

        let storage = test_storage();
        let a = encode_key(b"a", 2, 1); // leaf boundary, quiet seam
        let b = encode_key(b"b", 1, 1); // interior, quiet seam
        let c = encode_key(b"c", 1, 3); // interior, seam punches level 1

        let mut delta = Delta::zero();
        let mut tree = SpecTree::empty_in(crate::helpers::test_subject());
        for key in [a, b, c] {
            tree = tree
                .edit()
                .insert(key, key.to_vec(), &storage)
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

        let deleted = tree
            .edit()
            .delete(&b, &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let mut scratch = SpecTree::empty_in(crate::helpers::test_subject());
        for key in [a, c] {
            scratch = scratch
                .edit()
                .insert(key, key.to_vec(), &storage)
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

        assert_eq!(
            deleted.root(),
            scratch.root(),
            "a min-delete that raises the seam rank must recreate the index cut"
        );
        Ok(())
    }

    /// Deleting the sole key of the rightmost subtree, when the surviving
    /// sibling subtree was persisted in an earlier batch, must not leave a
    /// single-child index-over-index root: the result must match the
    /// from-scratch build of the surviving keys.
    #[dialog_common::test]
    async fn it_strips_a_persistent_single_child_root_after_rightmost_delete() -> Result<()> {
        use crate::helpers::{DistributionSimulator, SpecKey, encode_key, test_storage};
        type SpecTree = PersistentTree<SpecKey, Vec<u8>, DistributionSimulator>;

        let storage = test_storage();
        let a = encode_key(b"a", 2, 1); // leaf boundary, quiet seam
        let b = encode_key(b"b", 1, 3); // interior, seam punches level 1

        let mut delta = Delta::zero();
        let mut tree = SpecTree::empty_in(crate::helpers::test_subject());
        for key in [a, b] {
            tree = tree
                .edit()
                .insert(key, key.to_vec(), &storage)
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

        let deleted = tree
            .edit()
            .delete(&b, &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let mut scratch = SpecTree::empty_in(crate::helpers::test_subject());
        for key in [a] {
            scratch = scratch
                .edit()
                .insert(key, key.to_vec(), &storage)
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

        assert_eq!(
            deleted.root(),
            scratch.root(),
            "emptying the rightmost subtree must strip the leftover root level"
        );
        Ok(())
    }

    /// Deleting the sole entry of a single-entry segment (a boundary whose
    /// segment holds only itself) must still produce a canonical tree.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_after_emptying_a_segment() -> Result<()> {
        let mut storage = Blocks::new();

        // Construct the single-entry segment deterministically: take the first
        // two boundaries in byte order and EXCLUDE every key strictly between
        // them from the fixture, so the second boundary's segment holds only
        // itself. This holds under any coin — no dependence on two boundaries
        // happening to be byte-adjacent in a dense range.
        let boundaries = boundary_keys(0..2000);
        let mut byte_boundaries: Vec<(u32, [u8; 4])> =
            boundaries.iter().map(|&k| (k, k.to_le_bytes())).collect();
        byte_boundaries.sort_by_key(|boundary| boundary.1);
        assert!(
            byte_boundaries.len() >= 2,
            "fixture must contain two boundaries"
        );
        let (_, first_bytes) = byte_boundaries[0];
        let (solo_key, solo_bytes) = byte_boundaries[1];

        let all_keys: Vec<u32> = (0..2000u32)
            .filter(|&k| {
                let kb = k.to_le_bytes();
                !(kb > first_bytes && kb < solo_bytes)
            })
            .collect();

        let full_tree = sequential(&all_keys, &mut storage).await?;

        let mut delta = Delta::zero();
        let tree_via_delete = full_tree
            .edit()
            .delete(&solo_key.to_le_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        flush_into(&mut delta, &mut storage).await?;

        let remaining: Vec<u32> = all_keys
            .iter()
            .copied()
            .filter(|&k| k != solo_key)
            .collect();
        let tree_from_scratch = sequential(&remaining, &mut storage).await?;

        assert_eq!(
            tree_via_delete.root(),
            tree_from_scratch.root(),
            "deleting sole entry in segment (key {solo_key}) should produce a canonical tree"
        );

        Ok(())
    }

    /// Deleting the first entry (smallest key in byte order) must produce a
    /// canonical tree.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_after_deleting_first_entry() -> Result<()> {
        let mut storage = Blocks::new();

        let all_keys: Vec<u32> = (0..1000).collect();

        let mut sorted: Vec<[u8; 4]> = all_keys.iter().map(|k| k.to_le_bytes()).collect();
        sorted.sort();
        let first_key = sorted[0];
        let first_u32 = u32::from_le_bytes(first_key);

        let full_tree = sequential(&all_keys, &mut storage).await?;

        let mut delta = Delta::zero();
        let tree_via_delete = full_tree
            .edit()
            .delete(&first_key, &storage)
            .await?
            .persist(&mut delta)?;
        flush_into(&mut delta, &mut storage).await?;

        let remaining: Vec<u32> = all_keys
            .iter()
            .copied()
            .filter(|&k| k != first_u32)
            .collect();
        let tree_from_scratch = sequential(&remaining, &mut storage).await?;

        assert_eq!(
            tree_via_delete.root(),
            tree_from_scratch.root(),
            "deleting first entry (key {first_u32}) should produce a canonical tree"
        );

        Ok(())
    }

    /// Deleting the last entry (largest key in byte order) must produce a
    /// canonical tree. The rightmost segment is always a tail, so this verifies
    /// tails at the end are left intact.
    #[dialog_common::test]
    async fn it_produces_canonical_tree_after_deleting_last_entry() -> Result<()> {
        let mut storage = Blocks::new();

        let all_keys: Vec<u32> = (0..1000).collect();

        let mut sorted: Vec<[u8; 4]> = all_keys.iter().map(|k| k.to_le_bytes()).collect();
        sorted.sort();
        let last_key = *sorted.last().unwrap();
        let last_u32 = u32::from_le_bytes(last_key);

        let full_tree = sequential(&all_keys, &mut storage).await?;

        let mut delta = Delta::zero();
        let tree_via_delete = full_tree
            .edit()
            .delete(&last_key, &storage)
            .await?
            .persist(&mut delta)?;
        flush_into(&mut delta, &mut storage).await?;

        let remaining: Vec<u32> = all_keys
            .iter()
            .copied()
            .filter(|&k| k != last_u32)
            .collect();
        let tree_from_scratch = sequential(&remaining, &mut storage).await?;

        assert_eq!(
            tree_via_delete.root(),
            tree_from_scratch.root(),
            "deleting last entry (key {last_u32}) should produce a canonical tree"
        );

        Ok(())
    }

    /// The future of a recursive invariant walk, resolving to the subtree's
    /// (min, max) leaf keys.
    type LeafBounds<'a> =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<([u8; 4], [u8; 4])>> + 'a>>;

    /// Walks a persisted subtree verifying the separator invariants, and
    /// returns the subtree's (min, max) leaf keys:
    ///
    /// - a link's separator equals the canonical shortest-distinguishing
    ///   string of its seam (the shortest prefix of its own subtree's minimum
    ///   leaf key that sorts strictly above the left-adjacent subtree's
    ///   maximum), and
    /// - a node's first link carries the separator the node itself carries in
    ///   its parent (propagation), with the tree's global leftmost chain
    ///   carrying the empty separator.
    fn assert_separator_invariants<'a>(
        hash: &'a Blake3Hash,
        expected_leftmost: &'a [u8],
        storage: &'a TestStorage,
    ) -> LeafBounds<'a> {
        Box::pin(async move {
            use crate::{NodeBody, PersistentNode, distribution};

            let bytes = storage
                .get(hash)
                .ok_or_else(|| anyhow::anyhow!("node {hash} missing from storage"))?;
            let node: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(bytes)?;

            match node.body() {
                NodeBody::Segment(segment) => {
                    let first: [u8; 4] = segment.first_key::<[u8; 4]>()?.as_slice().try_into()?;
                    let last: [u8; 4] = segment.last_key::<[u8; 4]>()?.as_slice().try_into()?;
                    Ok((first, last))
                }
                NodeBody::Index(index) => {
                    let mut previous_max: Option<[u8; 4]> = None;
                    let mut bounds: Option<([u8; 4], [u8; 4])> = None;
                    for (at, link) in index.links()?.into_iter().enumerate() {
                        let child: Blake3Hash = link.node;
                        let separator: Vec<u8> = link.separator.into_bytes();
                        let expected_child_leftmost = if at == 0 {
                            expected_leftmost.to_vec()
                        } else {
                            separator.clone()
                        };
                        let (child_min, child_max) =
                            assert_separator_invariants(&child, &expected_child_leftmost, storage)
                                .await?;

                        match previous_max {
                            None => assert_eq!(
                                separator, expected_leftmost,
                                "a node's first link must carry the node's own separator"
                            ),
                            Some(previous_max) => assert_eq!(
                                separator,
                                distribution::shortest_separator(&previous_max, &child_min),
                                "separator at seam {previous_max:02x?}|{child_min:02x?} \
                                 must be the canonical shortest-distinguishing string"
                            ),
                        }

                        previous_max = Some(child_max);
                        bounds = Some((bounds.map(|(min, _)| min).unwrap_or(child_min), child_max));
                    }
                    bounds.ok_or_else(|| anyhow::anyhow!("index node had no children"))
                }
            }
        })
    }

    /// Every link in a built tree stores the canonical shortest-distinguishing
    /// separator of its seam, first links propagate their node's own
    /// separator, and the global leftmost chain is empty. This pins the
    /// stored bytes, not just the root hash: two wrong separators that
    /// happen to agree across build orders would pass the canonical-form
    /// tests but fail here.
    #[dialog_common::test]
    async fn it_stores_canonical_shortest_separators() -> Result<()> {
        let mut storage = Blocks::new();
        let keys: Vec<u32> = (0..600).collect();
        let tree = sequential(&keys, &mut storage).await?;

        assert_separator_invariants(tree.root(), &[], &storage).await?;

        Ok(())
    }

    /// A variable-length opaque key for exercising the variable-length insert
    /// paths (the fixed `[u8; N]` keys never share a long common prefix, so
    /// they cannot reproduce a new-minimum split within one leaf).
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct VarKey(Vec<u8>);

    impl AsRef<[u8]> for VarKey {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    impl crate::Key for VarKey {
        fn try_from_bytes(bytes: &[u8]) -> Result<Self, crate::DialogSearchTreeError> {
            Ok(VarKey(bytes.to_vec()))
        }
        fn min() -> Self {
            VarKey(Vec::new())
        }
        fn max() -> Self {
            VarKey(vec![u8::MAX; 64])
        }
    }

    type VarTree = PersistentTree<VarKey, Vec<u8>>;

    /// The geometric rank of a variable-length key.
    fn var_rank(key: &[u8]) -> Rank {
        distribution::geometric::rank(&Blake3Hash::hash(key), &crate::Manifest::default())
    }

    /// Keys longer than `max_separator` are ranked by the coin like any
    /// other key — the retired length guard demoted them all to rank 0,
    /// which is exactly what glued long-key runs into unbounded segments.
    /// These keys diverge in their leading bytes, so every seam between
    /// them survives the veto and the run splits wherever the coin says;
    /// the tree must round-trip every entry.
    ///
    /// This is the case the fixed-width key tests cannot reach, and the one
    /// the history region is closest to: a history key carries a 40-byte
    /// version prefix on top of entity + attribute + value, so it crosses the
    /// separator bound sooner than the fact key for the same fact.
    #[dialog_common::test]
    async fn it_round_trips_keys_longer_than_the_separator_bound() -> Result<()> {
        let storage = Blocks::new();
        // Byte pacing off: the pure geometric coin ranks a key by its hash
        // alone, which is exactly what this test pins (the retired length
        // guard). The shipped `max_segment` default swaps in the weight-paced
        // rank, which is a different function and would not match `var_rank`.
        let manifest = Manifest {
            max_segment: 0,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };

        // Keys comfortably above `max_separator`; each is ranked by its
        // hash alone, pinning that the length guard is gone.
        let width = manifest.max_separator as usize + 64;
        let mut keys: Vec<VarKey> = Vec::new();
        for n in 0..64u32 {
            let mut bytes = format!("{n:08}").into_bytes();
            bytes.resize(width, b'x');
            assert_eq!(
                <Geometric as Distribution>::rank(Hashed::from(&bytes), &manifest),
                var_rank(&bytes),
                "an oversized key is ranked by the coin alone; the separator \
                 bound is enforced per seam by the veto, not by demotion"
            );
            keys.push(VarKey(bytes));
        }

        let mut tree = VarTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for key in &keys {
            let edit = match tree.stored_root() {
                Some(root) => TransientTree::with_manifest(
                    crate::helpers::test_subject(),
                    root.clone(),
                    manifest.clone(),
                ),
                None => TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                ),
            };
            tree = edit
                .insert(key.clone(), key.0.clone(), &storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();
        }

        for key in &keys {
            let found = tree.get(key, &storage).await?;
            assert_eq!(
                found.as_deref(),
                Some(key.0.as_slice()),
                "every oversized key must still be readable"
            );
        }
        Ok(())
    }

    /// The manifest the veto and weight-coin convergence tests run under: a
    /// separator bound small enough that every in-cluster seam below is
    /// vetoed, and a `max_segment` target small enough that the weight coin
    /// paces the short keys visibly (a few dozen cluster keys still exceed
    /// it, which is what the step-3 backstop is for).
    fn capped_manifest() -> Manifest {
        Manifest {
            fanout_n: 4,
            max_separator: 24,
            max_segment: 512,
            ..Manifest::default()
        }
    }

    /// A key set exercising the veto and the segment cap: three
    /// near-duplicate clusters (each key 34 bytes sharing a 30-byte cluster
    /// prefix, past the 24-byte separator bound, so every in-cluster seam is
    /// vetoed AND trips the forced-candidate rule) plus short keys under the
    /// natural coin.
    fn capped_keys() -> Vec<VarKey> {
        let mut keys = Vec::new();
        for cluster in 0..3u8 {
            for n in 0..60u32 {
                let mut bytes = vec![b'L', b'0' + cluster];
                bytes.extend(vec![b'p'; 28]);
                bytes.extend(format!("{n:04}").into_bytes());
                keys.push(VarKey(bytes));
            }
        }
        for n in 0..40u32 {
            keys.push(VarKey(format!("s{n:03}").into_bytes()));
        }
        keys
    }

    /// Builds a tree by inserting `keys` one at a time under `manifest`,
    /// persisting and flushing after every edit: the incremental path whose
    /// convergence the capped-run gates pin.
    async fn build_incremental(
        keys: &[VarKey],
        manifest: Manifest,
        storage: &mut TestStorage,
    ) -> Result<VarTree> {
        let mut tree: Option<VarTree> = None;
        let mut delta = Delta::zero();
        for key in keys {
            let transient = match &tree {
                None => TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                ),
                Some(tree) => tree.edit(),
            };
            let next = transient
                .insert(key.clone(), key.0.clone(), storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();
            tree = Some(next);
        }
        tree.ok_or_else(|| anyhow::anyhow!("build_incremental needs at least one key"))
    }

    /// Deletes `keys` one at a time from `tree`, persisting and flushing
    /// after every edit.
    async fn delete_incremental(
        mut tree: VarTree,
        keys: &[VarKey],
        storage: &mut TestStorage,
    ) -> Result<VarTree> {
        let mut delta = Delta::zero();
        for key in keys {
            tree = tree
                .edit()
                .delete(key, storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();
        }
        Ok(tree)
    }

    /// Gate 1 of the boundary-policy experiment under a non-zero
    /// `max_segment` (the weight-paced leaf coin): the coin is a pure
    /// per-key function, so builds that insert the same keys in different
    /// orders, persisting after every edit, must converge on byte-identical
    /// roots — with no window machinery at all, unlike the retired hard
    /// cap, whose run-scoped decisions needed the edit path to merge whole
    /// runs to stay convergent.
    #[dialog_common::test]
    async fn it_converges_on_weight_paced_trees_across_insertion_orders() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        let sorted = {
            let mut keys = capped_keys();
            keys.sort();
            keys
        };
        let reversed: Vec<VarKey> = sorted.iter().rev().cloned().collect();
        // A deterministic "shuffle": order by each key's blake3 hash, which
        // interleaves clusters and short keys thoroughly.
        let hashed = {
            let mut keys = sorted.clone();
            keys.sort_by_key(|key| *Blake3Hash::hash(&key.0).as_bytes());
            keys
        };

        let a = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let b = build_incremental(&reversed, manifest.clone(), &mut storage).await?;
        let c = build_incremental(&hashed, manifest.clone(), &mut storage).await?;

        assert_eq!(
            a.root(),
            b.root(),
            "sorted and reverse insertion orders must converge"
        );
        assert_eq!(
            a.root(),
            c.root(),
            "sorted and hash-shuffled insertion orders must converge"
        );

        for key in &sorted {
            assert_eq!(
                a.get(key, &storage).await?.as_deref(),
                Some(key.0.as_slice()),
                "every key must be readable from the capped tree"
            );
        }

        // The weight coin must actually govern the shape: the same keys
        // under `max_segment: 0` (the geometric coin) group differently.
        // Compared as BOUNDARY SETS, not roots — the manifest is stamped
        // into every node, so root hashes differ whenever the manifest
        // does, coin switched or not.
        let uncapped = Manifest {
            max_segment: 0,
            ..manifest.clone()
        };
        let plain = build_incremental(&sorted, uncapped, &mut storage).await?;
        assert_ne!(
            leaf_boundaries(a.root(), &storage).await?,
            leaf_boundaries(plain.root(), &storage).await?,
            "the weight-paced build must differ from the geometric one, or the coin never switched"
        );

        Ok(())
    }

    /// Gate 1's delete oracle under the weight coin: deleting keys one at a
    /// time (including a whole vetoed cluster, so runs shrink, merge and
    /// dissolve) must land on the same bytes as building the surviving key
    /// set from scratch.
    #[dialog_common::test]
    async fn it_matches_rebuild_after_deletes_under_the_weight_coin() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        let sorted = {
            let mut keys = capped_keys();
            keys.sort();
            keys
        };

        // Delete every 7th key plus the whole middle cluster.
        let doomed: Vec<VarKey> = sorted
            .iter()
            .enumerate()
            .filter(|(at, key)| at % 7 == 0 || key.0.starts_with(b"L1"))
            .map(|(_, key)| key.clone())
            .collect();
        let survivors: Vec<VarKey> = sorted
            .iter()
            .filter(|key| !doomed.contains(key))
            .cloned()
            .collect();
        assert!(!doomed.is_empty() && !survivors.is_empty());

        let full = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let pruned = delete_incremental(full, &doomed, &mut storage).await?;
        let rebuilt = build_incremental(&survivors, manifest, &mut storage).await?;

        assert_eq!(
            pruned.root(),
            rebuilt.root(),
            "incremental deletes must converge on the fresh build of the survivors"
        );

        for key in &survivors {
            assert_eq!(
                pruned.get(key, &storage).await?.as_deref(),
                Some(key.0.as_slice()),
                "survivor must remain readable"
            );
        }
        for key in doomed.iter().take(5) {
            assert_eq!(
                pruned.get(key, &storage).await?,
                None,
                "deleted key must be gone"
            );
        }

        Ok(())
    }

    /// The last key of every persisted leaf segment except the global last —
    /// the set of leaf seam boundaries — collected left to right by walking
    /// the stored nodes. The shape probe the veto tests read.
    async fn leaf_boundaries(root: &Blake3Hash, storage: &Blocks) -> Result<Vec<Vec<u8>>> {
        let mut boundaries: Vec<Vec<u8>> = Vec::new();
        let (env, reading) = (
            storage,
            &crate::Reading::new(crate::helpers::test_subject()),
        );
        let mut frontier = vec![root.clone()];
        while !frontier.is_empty() {
            let mut next = Vec::new();
            for hash in &frontier {
                let node: PersistentNode<VarKey, Vec<u8>> = reading.node(env, hash).await?;
                if let Ok(index) = node.as_index() {
                    for at in 0..index.len() {
                        next.push(index.hash_at(at)?.clone());
                    }
                } else {
                    boundaries.push(node.as_segment()?.last_key::<VarKey>()?);
                }
            }
            frontier = next;
        }
        // The global last key terminates the tree, not a seam.
        boundaries.pop();
        Ok(boundaries)
    }

    /// The veto's own convergence gate (no segment cap): every in-cluster
    /// seam of the near-duplicate clusters is vetoed, so a cluster rides in
    /// one segment whatever the coin says about its keys, and insertion
    /// order must not leak into the shape. Also pins that the veto is what
    /// governs it: the same keys under a bound wide enough to accept every
    /// seam shape differently.
    #[dialog_common::test]
    async fn it_converges_on_vetoed_clusters_across_insertion_orders() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = Manifest {
            max_segment: 0,
            ..capped_manifest()
        };

        let sorted = {
            let mut keys = capped_keys();
            keys.sort();
            keys
        };
        let reversed: Vec<VarKey> = sorted.iter().rev().cloned().collect();
        let hashed = {
            let mut keys = sorted.clone();
            keys.sort_by_key(|key| *Blake3Hash::hash(&key.0).as_bytes());
            keys
        };

        let a = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let b = build_incremental(&reversed, manifest.clone(), &mut storage).await?;
        let c = build_incremental(&hashed, manifest.clone(), &mut storage).await?;

        assert_eq!(
            a.root(),
            b.root(),
            "sorted and reverse insertion orders must converge under the veto"
        );
        assert_eq!(
            a.root(),
            c.root(),
            "sorted and hash-shuffled insertion orders must converge under the veto"
        );

        for key in &sorted {
            assert_eq!(
                a.get(key, &storage).await?.as_deref(),
                Some(key.0.as_slice()),
                "every key must be readable from the vetoed tree"
            );
        }

        // No seam inside a cluster survives: a boundary carrying a cluster
        // prefix may only be the cluster's own last key (its seam partner is
        // the next cluster or a short key, diverging in byte 1).
        let boundaries = leaf_boundaries(a.root(), &storage).await?;
        for boundary in &boundaries {
            if boundary.starts_with(b"L") {
                let cluster_max = sorted
                    .iter()
                    .filter(|key| key.0.starts_with(&boundary[..2]))
                    .max()
                    .expect("cluster keys exist");
                assert_eq!(
                    boundary, &cluster_max.0,
                    "an in-cluster seam escaped the veto"
                );
            }
        }

        // The veto must be what shaped the tree: with the bound widened past
        // every in-cluster separator, the coin's cuts inside the clusters
        // are accepted and the grouping differs. Compared as BOUNDARY SETS,
        // not roots — the manifest is stamped into every node, so root
        // hashes differ whenever the manifest does, veto fired or not.
        let unvetoed = Manifest {
            max_separator: 512,
            ..manifest.clone()
        };
        let wide = build_incremental(&sorted, unvetoed, &mut storage).await?;
        assert_ne!(
            leaf_boundaries(a.root(), &storage).await?,
            leaf_boundaries(wide.root(), &storage).await?,
            "the vetoed build must differ from the wide-bound one, or the veto never fired"
        );

        Ok(())
    }

    /// The veto's delete oracle (no segment cap): deleting keys one at a
    /// time — including a whole cluster, so vetoed stretches join across
    /// the vanished keys and formerly vetoed seams re-partner into accepted
    /// ones — must land on the same bytes as building the survivors from
    /// scratch.
    #[dialog_common::test]
    async fn it_matches_rebuild_after_deletes_in_vetoed_clusters() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = Manifest {
            max_segment: 0,
            ..capped_manifest()
        };

        let sorted = {
            let mut keys = capped_keys();
            keys.sort();
            keys
        };
        let doomed: Vec<VarKey> = sorted
            .iter()
            .enumerate()
            .filter(|(at, key)| at % 7 == 0 || key.0.starts_with(b"L1"))
            .map(|(_, key)| key.clone())
            .collect();
        let survivors: Vec<VarKey> = sorted
            .iter()
            .filter(|key| !doomed.contains(key))
            .cloned()
            .collect();
        assert!(!doomed.is_empty() && !survivors.is_empty());

        let full = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let pruned = delete_incremental(full, &doomed, &mut storage).await?;
        let rebuilt = build_incremental(&survivors, manifest, &mut storage).await?;

        assert_eq!(
            pruned.root(),
            rebuilt.root(),
            "incremental deletes must converge on the fresh build of the survivors"
        );

        Ok(())
    }

    /// The leaf pieces of a persisted tree, left to right: each segment's
    /// separator length (read from its parent link, where separators live
    /// in stored form) and first key. Piece heads whose separator exceeds
    /// `max_separator` are backstop anchors (forced seams are
    /// self-identifying by their long separators).
    async fn leaf_piece_heads(
        root: &Blake3Hash,
        storage: &Blocks,
    ) -> Result<Vec<(usize, Vec<u8>)>> {
        let mut pieces: Vec<(usize, Vec<u8>)> = Vec::new();
        let (env, reading) = (
            storage,
            &crate::Reading::new(crate::helpers::test_subject()),
        );
        let mut frontier: Vec<(Blake3Hash, usize)> = vec![(root.clone(), 0)];
        while !frontier.is_empty() {
            let mut next = Vec::new();
            for (hash, separator) in &frontier {
                let node: PersistentNode<VarKey, Vec<u8>> = reading.node(env, hash).await?;
                if let Ok(index) = node.as_index() {
                    for at in 0..index.len() {
                        next.push((index.hash_at(at)?.clone(), index.separator(at)?.len()));
                    }
                } else {
                    pieces.push((*separator, node.as_segment()?.first_key::<VarKey>()?));
                }
            }
            frontier = next;
        }
        Ok(pieces)
    }

    /// The backstop splits a fully vetoed over-target stretch at the cap
    /// scale: the cluster's pieces each weigh in under `max_segment`, every
    /// interior piece head carries the long-form forced separator (the
    /// self-identifying mark that keeps forced seams out of index levels
    /// and lets edits rejoin the stretch), and the split tree still reads
    /// back completely.
    #[dialog_common::test]
    async fn it_backstops_fully_vetoed_stretches_at_the_target() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        // One fully vetoed cluster several times the 512 target, plus two
        // short keys bracketing it.
        let cluster_key = |n: u32| {
            let mut bytes = vec![b'F'];
            bytes.extend(vec![b'r'; 29]);
            bytes.extend(format!("{n:04}").into_bytes());
            VarKey(bytes)
        };
        let mut keys: Vec<VarKey> = (0..48u32).map(cluster_key).collect();
        keys.push(VarKey(b"A000".to_vec()));
        keys.push(VarKey(b"z000".to_vec()));
        keys.sort();

        let tree = build_incremental(&keys, manifest.clone(), &mut storage).await?;
        let pieces = leaf_piece_heads(tree.root(), &storage).await?;
        let bound = manifest.max_separator as usize;
        let anchors: Vec<&(usize, Vec<u8>)> = pieces
            .iter()
            .filter(|(separator, _)| *separator > bound)
            .collect();
        assert!(
            anchors.len() >= 3,
            "an over-target vetoed stretch must be force-split, got {} anchors",
            anchors.len()
        );
        for (_, head) in &anchors {
            assert!(
                head.starts_with(b"F"),
                "forced anchors live inside the cluster"
            );
        }

        // Each cluster piece weighs in under the target: forced cuts land
        // where the recursion leaves every piece within `max_segment`.
        let cap = manifest.max_segment as usize;
        let cluster: Vec<&VarKey> = keys.iter().filter(|key| key.0.starts_with(b"F")).collect();
        let anchor_heads: Vec<&[u8]> = anchors.iter().map(|(_, head)| head.as_slice()).collect();
        let mut piece_weight = 0usize;
        for key in &cluster {
            if anchor_heads.contains(&key.0.as_slice()) {
                assert!(
                    piece_weight <= cap,
                    "a cluster piece weighed {piece_weight}, over the {cap} target"
                );
                piece_weight = 0;
            }
            piece_weight += distribution::cap::entry_weight(&key.0, &manifest);
        }
        assert!(piece_weight <= cap, "the final piece must fit the target");

        for key in &keys {
            assert_eq!(
                tree.get(key, &storage).await?.as_deref(),
                Some(key.0.as_slice()),
                "every key must read back from the split cluster"
            );
        }

        Ok(())
    }

    /// The anchor flap rate: rendezvous placement keeps forced boundaries
    /// still under churn. Inserts into and deletes from a force-split
    /// cluster relocate an anchor only when the edit adds a new local
    /// hash minimum, removes an anchor key itself, or moves enough weight
    /// to add or drop a cut — never gratuitously.
    #[dialog_common::test]
    async fn it_keeps_forced_anchors_stable_under_churn() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        let cluster_key = |n: u32| {
            let mut bytes = vec![b'F'];
            bytes.extend(vec![b'r'; 29]);
            bytes.extend(format!("{n:04}").into_bytes());
            VarKey(bytes)
        };
        // Even numbers seed the cluster; odd inserts land BETWEEN existing
        // members, the interior churn that would shift positional anchors.
        let seed: Vec<VarKey> = (0..80u32).map(|n| cluster_key(2 * n)).collect();
        let mut tree = build_incremental(&seed, manifest.clone(), &mut storage).await?;

        let bound = manifest.max_separator as usize;
        let anchors = |pieces: &[(usize, Vec<u8>)]| -> HashSet<Vec<u8>> {
            pieces
                .iter()
                .filter(|(separator, _)| *separator > bound)
                .map(|(_, head)| head.clone())
                .collect()
        };
        let mut before = anchors(&leaf_piece_heads(tree.root(), &storage).await?);
        assert!(!before.is_empty(), "the seeded cluster must be force-split");

        let mut edits: Vec<(bool, VarKey)> = Vec::new();
        for n in (1..40u32).step_by(3) {
            edits.push((true, cluster_key(n)));
        }
        for n in (0..80u32).step_by(7) {
            edits.push((false, cluster_key(2 * n)));
        }

        let mut delta = Delta::zero();
        let mut flaps = 0usize;
        let mut flapping_edits = 0usize;
        let total = edits.len();
        for (insert, key) in edits {
            let transient = tree.edit();
            let transient = if insert {
                transient
                    .insert(key.clone(), key.0.clone(), &storage)
                    .await?
            } else {
                transient.delete(&key, &storage).await?
            };
            tree = transient.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();

            let after = anchors(&leaf_piece_heads(tree.root(), &storage).await?);
            let moved = before
                .symmetric_difference(&after)
                .filter(|anchor| anchor.as_slice() != key.0.as_slice())
                .count();
            if moved > 0 {
                flapping_edits += 1;
            }
            flaps += moved;
            before = after;
        }

        eprintln!(
            "ANCHOR-FLAP: {flaps} anchor moves across {total} edits ({flapping_edits} edits moved any)"
        );
        // Near-zero: most edits leave every pre-existing anchor in place.
        assert!(
            flapping_edits * 4 <= total,
            "anchors flapped on {flapping_edits} of {total} edits"
        );

        Ok(())
    }

    /// The capped manifest with a frame ceiling armed at `factor` times the
    /// 512-byte target, and the anchor selector chosen explicitly.
    fn ceiling_manifest(factor: u32, selector: u32) -> Manifest {
        Manifest {
            frame_ceiling_factor: factor,
            anchor_selector: selector,
            ..capped_manifest()
        }
    }

    /// The first `want` keys of the form `{prefix}{n:04}` whose bank-zero
    /// weight coin comes up tails under `manifest` — a deterministic
    /// all-tails run: every seam accepted (short keys diverge in their
    /// digits), no coin cut anywhere, the natural exponential tail's shape
    /// seeded by key choice.
    fn tails_keys(prefix: &str, want: usize, manifest: &Manifest) -> Vec<VarKey> {
        let mut keys = Vec::new();
        let mut n = 0u32;
        while keys.len() < want {
            let key = VarKey(format!("{prefix}{n:04}").into_bytes());
            if <Geometric as Distribution>::rank(Hashed::from(&key.0), manifest) <= 1 {
                keys.push(key);
            }
            n += 1;
        }
        keys
    }

    /// The summed entry weight of each leaf, in tree order, derived by
    /// partitioning the sorted key set at the persisted leaf boundaries.
    async fn leaf_weights(
        sorted: &[VarKey],
        root: &Blake3Hash,
        storage: &Blocks,
    ) -> Result<Vec<usize>> {
        let boundaries: HashSet<Vec<u8>> =
            leaf_boundaries(root, storage).await?.into_iter().collect();
        let manifest = VarTree::at(crate::helpers::test_subject(), root.clone())
            .manifest(storage)
            .await?;
        let mut weights = Vec::new();
        let mut current = 0usize;
        for key in sorted {
            current += distribution::cap::entry_weight(&key.0, &manifest);
            if boundaries.contains(&key.0) {
                weights.push(current);
                current = 0;
            }
        }
        if current > 0 {
            weights.push(current);
        }
        Ok(weights)
    }

    /// Step-5 convergence gate: the frame ceiling's forced cuts are a pure
    /// function of the key set (frames are delimited by coin cuts only, and
    /// anchors are chosen by the selector over candidate accepted seams),
    /// so an all-tails run over the ceiling must build byte-identical trees
    /// across insertion orders, and incremental deletes must land on the
    /// survivors' fresh build.
    #[dialog_common::test]
    async fn it_converges_on_over_ceiling_frames_across_insertion_orders() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 0);

        let sorted = tails_keys("n", 60, &manifest);
        let reversed: Vec<VarKey> = sorted.iter().rev().cloned().collect();
        let hashed = {
            let mut keys = sorted.clone();
            keys.sort_by_key(|key| *Blake3Hash::hash(&key.0).as_bytes());
            keys
        };

        let a = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let b = build_incremental(&reversed, manifest.clone(), &mut storage).await?;
        let c = build_incremental(&hashed, manifest.clone(), &mut storage).await?;
        assert_eq!(a.root(), b.root(), "orders must converge over the ceiling");
        assert_eq!(a.root(), c.root(), "orders must converge over the ceiling");

        // The ceiling must be what shaped it: factor 0 groups differently.
        // Compared as BOUNDARY SETS, not roots — the manifest is stamped
        // into every node, so root hashes differ whenever the manifest
        // does, ceiling fired or not.
        let unbounded = build_incremental(&sorted, ceiling_manifest(0, 0), &mut storage).await?;
        assert_ne!(
            leaf_boundaries(a.root(), &storage).await?,
            leaf_boundaries(unbounded.root(), &storage).await?,
            "the ceiling never fired on an over-ceiling all-tails run"
        );

        // Delete oracle: every 5th key, one edit at a time.
        let doomed: Vec<VarKey> = sorted.iter().step_by(5).cloned().collect();
        let survivors: Vec<VarKey> = sorted
            .iter()
            .filter(|key| !doomed.contains(key))
            .cloned()
            .collect();
        let pruned = delete_incremental(a, &doomed, &mut storage).await?;
        let rebuilt = build_incremental(&survivors, manifest, &mut storage).await?;
        assert_eq!(
            pruned.root(),
            rebuilt.root(),
            "incremental deletes must converge on the rebuild under the ceiling"
        );

        Ok(())
    }

    /// The hard bound itself: on an all-tails run (the coin never cuts) the
    /// ceiling still holds — no persisted leaf weighs more than the ceiling
    /// plus one entry, at either candidate factor.
    #[dialog_common::test]
    async fn it_bounds_frames_at_the_ceiling() -> Result<()> {
        for factor in [2u32, 3] {
            for selector in [0u32, 1] {
                let mut storage = Blocks::new();
                let manifest = ceiling_manifest(factor, selector);
                let sorted = tails_keys("n", 90, &manifest);
                let tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;

                let ceiling = manifest.frame_ceiling();
                let slack = sorted
                    .iter()
                    .map(|key| distribution::cap::entry_weight(&key.0, &manifest))
                    .max()
                    .expect("keys exist");
                for weight in leaf_weights(&sorted, tree.root(), &storage).await? {
                    assert!(
                        weight <= ceiling + slack,
                        "leaf weighs {weight}, over the {ceiling} ceiling \
                         (factor {factor}, selector {selector})"
                    );
                }
            }
        }
        Ok(())
    }

    /// Step-5 edit locality: frames are delimited by coin cuts, so an edit
    /// inside one frame re-anchors only that frame; boundaries in other
    /// frames — including the coin cut between them — stay byte-identical.
    #[dialog_common::test]
    async fn it_keeps_ceiling_effects_inside_the_touched_frames() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 0);

        // Two over-ceiling all-tails frames separated by one heads key (a
        // coin cut), found deterministically.
        let frame_a = tails_keys("a", 40, &manifest);
        let heads = {
            let mut n = 0u32;
            loop {
                let key = VarKey(format!("m{n:04}").into_bytes());
                if <Geometric as Distribution>::rank(Hashed::from(&key.0), &manifest) > 1 {
                    break key;
                }
                n += 1;
            }
        };
        let frame_b = tails_keys("z", 40, &manifest);
        let mut sorted: Vec<VarKey> = frame_a.clone();
        sorted.push(heads.clone());
        sorted.extend(frame_b.clone());
        sorted.sort();

        let mut tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let mut before: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
            .await?
            .into_iter()
            .collect();
        assert!(
            before.contains(&heads.0),
            "the heads key must cut between the frames"
        );

        // One insert into frame B and one delete from it: every boundary
        // change stays inside frame B's key range.
        let insert = tails_keys("z", 41, &manifest)
            .pop()
            .expect("a 41st tails key exists");
        let edits: Vec<(bool, VarKey)> = vec![(true, insert), (false, frame_b[7].clone())];
        let mut delta = Delta::zero();
        for (is_insert, key) in edits {
            let transient = tree.edit();
            let transient = if is_insert {
                transient
                    .insert(key.clone(), key.0.clone(), &storage)
                    .await?
            } else {
                transient.delete(&key, &storage).await?
            };
            tree = transient.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();

            let after: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
                .await?
                .into_iter()
                .collect();
            for moved in before.symmetric_difference(&after) {
                assert!(
                    moved.starts_with(b"z"),
                    "an edit inside frame B moved the boundary {:?}",
                    String::from_utf8_lossy(moved)
                );
            }
            before = after;
        }

        Ok(())
    }

    /// Constraint 5: in a composite frame — accepted-seam runs around a
    /// vetoed cluster — the ceiling anchors only at accepted seams; the
    /// vetoed cluster's interior is never cut by the frame machinery,
    /// whatever the weight distribution.
    #[dialog_common::test]
    async fn it_anchors_frames_only_at_accepted_seams() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 0);

        // A small vetoed cluster (under the 512 stretch target — three
        // 34-byte keys at the calibrated per-entry weight, so the stretch
        // backstop stays out of the picture) whose terminal seam coin is
        // tails, found deterministically over cluster tags.
        let cluster = {
            let mut tag = b'a';
            loop {
                let make = |n: u32| {
                    let mut bytes = vec![b'm', tag];
                    bytes.extend(vec![b'q'; 28]);
                    bytes.extend(format!("{n:04}").into_bytes());
                    VarKey(bytes)
                };
                let keys: Vec<VarKey> = (0..3u32).map(make).collect();
                // The terminal coin's charge mirrors production: the vetoed
                // stretch's bank plus the terminal entry's own full weight,
                // both metered by `Entry::weight` (payload plus the
                // calibrated encoding overhead on top of the key bytes).
                let charge: usize = keys
                    .iter()
                    .map(|key| {
                        distribution::cap::entry_weight(&key.0, &manifest)
                            + manifest.entry_overhead()
                    })
                    .sum();
                let last = &keys[2];
                if !<Geometric as Distribution>::leaf_cut(Hashed::from(&last.0), charge, &manifest)
                {
                    break keys;
                }
                tag += 1;
            }
        };

        let mut sorted: Vec<VarKey> = tails_keys("e", 10, &manifest);
        sorted.extend(cluster.clone());
        sorted.extend(tails_keys("x", 10, &manifest));
        sorted.sort();

        let tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let pieces = leaf_piece_heads(tree.root(), &storage).await?;
        let bound = manifest.max_separator as usize;
        let anchors: Vec<&Vec<u8>> = pieces
            .iter()
            .filter(|(separator, _)| *separator > bound)
            .map(|(_, head)| head)
            .collect();
        assert!(
            !anchors.is_empty(),
            "the composite frame exceeds the ceiling and must be force-split"
        );
        let cluster_interior: HashSet<&[u8]> =
            cluster[1..].iter().map(|key| key.0.as_slice()).collect();
        for anchor in anchors {
            assert!(
                !cluster_interior.contains(anchor.as_slice()),
                "a frame anchor landed inside the vetoed cluster: {:?}",
                String::from_utf8_lossy(anchor)
            );
        }

        Ok(())
    }

    /// Every buffered op stays where every read of its key looks, through
    /// buffered writes, persists and canonical edits mixed at random on a
    /// tree whose forced seams let the surgical min-move fire.
    ///
    /// The readers of a buffered tree, [`PersistentTree::get`] through
    /// `pending_for_key` and [`PersistentTree::first_buffered`], consult
    /// only the link each node routes a key to, and take the shallowest op
    /// they meet as the newest. That is sound only while every buffered op
    /// sits in the link that routes its key at every node on its way down.
    /// Every regroup re-routes the ops of the nodes it reshapes; the
    /// surgical min-move alone changes a piece's separator without one,
    /// re-homing ops at the single ancestor where that separator is a link
    /// boundary ([`reroute_moved_seam`](super::reroute_moved_seam)), so an
    /// op below that ancestor on the moved edge is where one could be
    /// stranded.
    ///
    /// It never is, because the min-move never moves a seam that is a link
    /// boundary. Its separator is re-derived from the new minimum at the
    /// stored length, and a key routed into the piece sorts at or above
    /// the stored separator and below the piece's minimum, so its prefix at
    /// that length is the stored separator again; a padded separator is
    /// derived from the previous piece alone. Only a piece on the tree's
    /// leftmost edge can take a key below its separator, and that seam is a
    /// boundary at no ancestor. This pins both halves: the min-move fires
    /// (68 times across these seeds), no seam it fires on moves at a
    /// boundary, and after every step both readers agree, for every key,
    /// with the canonical tree the buffers flush into and with a model of
    /// what was written.
    ///
    /// Seeded, with a fixed set of seeds; a failure names its seed, step
    /// and key.
    #[dialog_common::test]
    async fn it_keeps_buffered_ops_where_reads_find_them_through_seam_moves() -> Result<()> {
        const SEEDS: [u64; 6] = [1, 2, 3, 5, 8, 13];
        let (fired, _, boundary, over) = super::seam_moves::counts();
        for seed in SEEDS {
            seam_property(seed).await?;
        }
        let after = super::seam_moves::counts();
        let (fired, boundary, over) = (after.0 - fired, after.2 - boundary, after.3 - over);
        assert!(
            fired > 0,
            "the generator never took the surgical min-move, so it pins nothing"
        );
        assert_eq!(
            (boundary, over),
            (0, 0),
            "of {fired} surgical min-moves, some moved a seam that is a link \
             boundary (and some of those over buffered ops below the ancestor \
             re-homed): the re-homing at one ancestor no longer covers the move"
        );
        Ok(())
    }

    /// Each leaf whose separator is forced (longer than the manifest's
    /// separator bound), with that separator and its first key.
    async fn forced_pieces(
        root: &Blake3Hash,
        storage: &Blocks,
        manifest: &Manifest,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let bound = manifest.max_separator as usize;
        let reading = crate::Reading::new(crate::helpers::test_subject());
        let mut pieces = Vec::new();
        let mut frontier: Vec<(Blake3Hash, Vec<u8>)> = vec![(root.clone(), Vec::new())];
        while let Some((hash, separator)) = frontier.pop() {
            let node: PersistentNode<VarKey, Vec<u8>> = reading.node(storage, &hash).await?;
            if let Ok(index) = node.as_index() {
                for at in 0..index.len() {
                    frontier.push((index.hash_at(at)?.clone(), index.separator(at)?));
                }
            } else if separator.len() > bound {
                pieces.push((separator, node.as_segment()?.first_key::<VarKey>()?));
            }
        }
        Ok(pieces)
    }

    /// One seeded run of
    /// [`it_keeps_buffered_ops_where_reads_find_them_through_seam_moves`].
    async fn seam_property(seed: u64) -> Result<()> {
        use crate::{FlushPolicy, HitchhikerTree, NoveltyOp};
        use std::collections::BTreeMap;

        // A tiny deterministic xorshift, as the hitchhiker tests use.
        let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let manifest = ceiling_manifest(2, 0);
        let mut storage = Blocks::new();
        // An all-tails run, forced to split at marked anchors, built from
        // every other key so the rest land inside its pieces later.
        // Keys past the separator bound, so forced seams take the
        // right-prefix form the min-move re-derives.
        let domain: Vec<VarKey> = tails_keys("abcdefghijklmnopqrstu-", 160, &manifest);
        let built: Vec<VarKey> = domain.iter().step_by(2).cloned().collect();
        let mut tree = build_incremental(&built, manifest.clone(), &mut storage).await?;
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = built
            .iter()
            .map(|key| (key.0.clone(), key.0.clone()))
            .collect();

        for step in 0..60u32 {
            // Half the steps insert below the first key of a forced piece,
            // at or above its separator: the min-insert the surgical path
            // takes. The rest write a random key.
            let mut key = domain[(next() % domain.len() as u64) as usize].clone();
            let mut insert = next() % 3 != 0;
            if next() % 2 == 0 {
                let pieces = forced_pieces(tree.root(), &storage, &manifest).await?;
                let below: Vec<&VarKey> = pieces
                    .iter()
                    .flat_map(|(separator, head)| {
                        domain.iter().filter(move |key| {
                            key.0.as_slice() >= separator.as_slice() && key.0 < *head
                        })
                    })
                    .filter(|key| !model.contains_key(&key.0))
                    .collect();
                if !below.is_empty() {
                    key = below[(next() % below.len() as u64) as usize].clone();
                    insert = true;
                }
            }
            let value = format!("{seed}-{step}").into_bytes();
            let mut delta = Delta::zero();
            tree = if next() % 2 == 0 {
                let buffered = HitchhikerTree::open(&tree)
                    .with_op_buf_size(4)
                    .with_flush_policy(FlushPolicy::Amortized);
                let buffered = if insert {
                    buffered
                        .insert(key.clone(), value.clone(), &storage)
                        .await?
                } else {
                    buffered.delete(key.clone(), &storage).await?
                };
                let root = buffered.persist(&mut delta)?;
                VarTree::at(crate::helpers::test_subject(), root)
            } else {
                let edit = tree.edit();
                let edit = if insert {
                    edit.insert(key.clone(), value.clone(), &storage).await?
                } else {
                    edit.delete(&key, &storage).await?
                };
                edit.persist(&mut delta)?
            };
            storage.flush(&mut delta);
            if insert {
                model.insert(key.0.clone(), value);
            } else {
                model.remove(&key.0);
            }

            let mut delta = Delta::zero();
            let canonical = HitchhikerTree::open(&tree)
                .canonicalize(&storage, &mut delta)
                .await?;
            storage.flush(&mut delta);
            for key in &domain {
                let expected = canonical.get(key, &storage).await?;
                let at = || {
                    format!(
                        "seed {seed}, step {step}, key {:?}",
                        String::from_utf8_lossy(&key.0)
                    )
                };
                assert_eq!(
                    expected.as_ref(),
                    model.get(&key.0),
                    "the canonical tree lost a write: {}",
                    at()
                );
                assert_eq!(
                    tree.get(key, &storage).await?,
                    expected,
                    "the buffered read disagrees with the canonical tree: {}",
                    at()
                );
                let newest = tree
                    .first_buffered(key, key, &storage, |_, op| Some(op))
                    .await?;
                match newest {
                    Some(NoveltyOp::Assert(value)) => assert_eq!(
                        Some(value),
                        expected,
                        "the newest buffered op is not the key's value: {}",
                        at()
                    ),
                    Some(NoveltyOp::Retract) => assert_eq!(
                        expected,
                        None,
                        "the newest buffered op retracts a key that holds a value: {}",
                        at()
                    ),
                    None => {}
                }
            }
        }
        Ok(())
    }

    /// A force-split frame's pieces are self-identified by their long
    /// forced separators, and every edit path must preserve that mark. A
    /// weight-neutral value update into a piece rides the in-place fast
    /// path, which used to re-derive the piece's separator
    /// unconditionally: the long forced form is not a prefix of the
    /// piece's minimum, so `reseparate` collapsed it to the short natural
    /// prefix and silently stripped the mark. The orphaned piece then
    /// never rejoined its run, and canonical shapes came to depend on
    /// edit history — the real-workload converge harness caught it as
    /// same-facts-different-roots. Pinned at both layers: the stored
    /// marks survive the update byte-for-byte, and the updated tree
    /// matches the sequential build that carried the final value from
    /// the start.
    #[dialog_common::test]
    async fn it_keeps_forced_marks_through_fast_path_updates() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 0);

        // An all-tails run over the ceiling: no natural cut anywhere, so
        // the frame machinery must force-split it at marked anchors.
        let sorted: Vec<VarKey> = tails_keys("e", 24, &manifest);
        let tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let bound = manifest.max_separator as usize;
        let marked: Vec<(usize, Vec<u8>)> = leaf_piece_heads(tree.root(), &storage)
            .await?
            .into_iter()
            .filter(|(separator, _)| *separator > bound)
            .collect();
        assert!(
            !marked.is_empty(),
            "the all-tails run exceeds the ceiling and must be force-split"
        );

        // Update a key inside a marked piece with a same-weight value:
        // eligible for the in-place fast path, which must leave every
        // stored mark in place.
        let head = &marked[0].1;
        let at = sorted
            .iter()
            .position(|key| &key.0 == head)
            .expect("the marked head is one of the built keys");
        let target = sorted.get(at + 1).unwrap_or(&sorted[at]).clone();
        let mut delta = Delta::zero();
        let updated = tree
            .edit()
            .insert(target.clone(), b"rewritten".to_vec(), &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let after: Vec<(usize, Vec<u8>)> = leaf_piece_heads(updated.root(), &storage)
            .await?
            .into_iter()
            .filter(|(separator, _)| *separator > bound)
            .collect();
        assert_eq!(
            marked, after,
            "a weight-neutral update stripped a forced mark"
        );

        // History-independence: a sequential build carrying the final
        // value from the start lands on the same root.
        let fresh_storage = Blocks::new();
        let mut fresh: Option<VarTree> = None;
        let mut delta = Delta::zero();
        for key in &sorted {
            let transient = match &fresh {
                None => TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                ),
                Some(tree) => tree.edit(),
            };
            let value = if key == &target {
                b"rewritten".to_vec()
            } else {
                key.0.clone()
            };
            let next = transient
                .insert(key.clone(), value, &fresh_storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                fresh_storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();
            fresh = Some(next);
        }
        let fresh = fresh.expect("the sequential build is non-empty");
        assert_eq!(
            updated.root(),
            fresh.root(),
            "the update's history leaked into the canonical shape"
        );

        Ok(())
    }

    /// Every persisted index node's stats, by BFS depth: its summed link
    /// weight and child count. The shape probe the index-pacing tests read.
    async fn index_nodes(
        root: &Blake3Hash,
        storage: &Blocks,
    ) -> Result<Vec<(usize, usize, usize)>> {
        let mut stats = Vec::new();
        let (env, reading) = (
            storage,
            &crate::Reading::new(crate::helpers::test_subject()),
        );
        let mut frontier = vec![root.clone()];
        let mut depth = 0usize;
        while !frontier.is_empty() {
            let mut next = Vec::new();
            for hash in &frontier {
                let node: PersistentNode<VarKey, Vec<u8>> = reading.node(env, hash).await?;
                if let Ok(index) = node.as_index() {
                    let manifest = node.manifest()?;
                    let mut weight = 0usize;
                    for at in 0..index.len() {
                        weight += distribution::cap::link_weight(&index.separator(at)?, &manifest);
                        next.push(index.hash_at(at)?.clone());
                    }
                    stats.push((depth, weight, index.len()));
                }
            }
            frontier = next;
            depth += 1;
        }
        Ok(stats)
    }

    /// Every node hash in the tree (index nodes and leaves alike), keyed by
    /// depth, walking the whole spine from the root. The pass-through test
    /// reads which index-node hashes an edit leaves untouched.
    async fn node_hashes_by_depth(
        root: &Blake3Hash,
        storage: &Blocks,
    ) -> Result<Vec<HashSet<Blake3Hash>>> {
        let mut levels: Vec<HashSet<Blake3Hash>> = Vec::new();
        let (env, reading) = (
            storage,
            &crate::Reading::new(crate::helpers::test_subject()),
        );
        let mut frontier = vec![root.clone()];
        while !frontier.is_empty() {
            let mut next = Vec::new();
            levels.push(frontier.iter().cloned().collect());
            for hash in &frontier {
                let node: PersistentNode<VarKey, Vec<u8>> = reading.node(env, hash).await?;
                if let Ok(index) = node.as_index() {
                    for at in 0..index.len() {
                        next.push(index.hash_at(at)?.clone());
                    }
                }
            }
            frontier = next;
        }
        Ok(levels)
    }

    /// An armed-ceiling regroup that force-splits a frame — re-cutting the
    /// whole widened frame — must pass every boundary-and-child-identical
    /// piece through as its original persistent link: those unchanged index
    /// nodes stay out of the flushed delta, exactly as untouched leaves do
    /// (2b(ii), the index twin of `regroup_entries_reusing`). Without the
    /// pass-through each unchanged piece re-encoded, re-hashed, and re-stored
    /// as a byte-identical block.
    #[dialog_common::test]
    async fn it_keeps_untouched_index_pieces_persistent_through_a_frame_split() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 1);

        // A tree deep enough to grow index levels the ceiling force-splits.
        let sorted: Vec<VarKey> = (0..600u32)
            .map(|n| VarKey(format!("k{n:04}").into_bytes()))
            .collect();
        let tree = build_incremental(&sorted, manifest, &mut storage).await?;

        let stats = index_nodes(tree.root(), &storage).await?;
        let depths: HashSet<usize> = stats.iter().map(|(depth, _, _)| *depth).collect();
        assert!(
            depths.len() >= 2,
            "the fixture must grow index levels for a frame to force-split, got {depths:?}"
        );

        let before = node_hashes_by_depth(tree.root(), &storage).await?;
        let interior_index_hashes: HashSet<Blake3Hash> = before
            .iter()
            .skip(1)
            .flatten()
            .filter(|hash| *hash != tree.root())
            .cloned()
            .collect();
        assert!(
            !interior_index_hashes.is_empty(),
            "the fixture must have interior index nodes to reuse"
        );

        // One interior insert re-shapes the frame it lands in; every other
        // frame's index pieces are untouched and must pass through.
        let mut delta = Delta::zero();
        let edited = tree
            .edit()
            .insert(VarKey(b"k0301x".to_vec()), b"k0301x".to_vec(), &storage)
            .await?
            .persist(&mut delta)?;
        let mut written: HashSet<Blake3Hash> = HashSet::new();
        for (hash, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
            written.insert(hash);
        }

        // The survivors: index nodes present both before and after the edit
        // are structurally shared, so their known hashes must never re-enter
        // the delta as byte-identical re-stores.
        let after = node_hashes_by_depth(edited.root(), &storage).await?;
        let survivors: HashSet<Blake3Hash> = after
            .iter()
            .flatten()
            .filter(|hash| interior_index_hashes.contains(*hash))
            .cloned()
            .collect();
        assert!(
            !survivors.is_empty(),
            "an interior edit must leave most index pieces untouched"
        );
        let restored: Vec<&Blake3Hash> = survivors.iter().filter(|h| written.contains(h)).collect();
        assert!(
            restored.is_empty(),
            "unchanged index pieces re-entered the delta as byte-identical re-stores: {restored:?}"
        );
        assert!(
            !written.is_empty(),
            "the touched frame's rewrite must still reach the delta"
        );

        Ok(())
    }

    /// The negative control: an edit that genuinely changes an index piece —
    /// its boundaries or children move — must REBUILD it, so its fresh hash
    /// reaches the delta. The pass-through never suppresses a real write.
    #[dialog_common::test]
    async fn it_rebuilds_a_changed_index_piece_into_the_delta() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 1);

        let sorted: Vec<VarKey> = (0..600u32)
            .map(|n| VarKey(format!("k{n:04}").into_bytes()))
            .collect();
        let tree = build_incremental(&sorted, manifest, &mut storage).await?;

        let before_leaves = node_hashes_by_depth(tree.root(), &storage)
            .await?
            .pop()
            .unwrap_or_default();

        let mut delta = Delta::zero();
        let edited = tree
            .edit()
            .insert(VarKey(b"k0300x".to_vec()), b"k0300x".to_vec(), &storage)
            .await?
            .persist(&mut delta)?;
        let mut written: HashSet<Blake3Hash> = HashSet::new();
        for (hash, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
            written.insert(hash);
        }

        // The edit landed inside one leaf, so that leaf's subtree changed:
        // at least one brand-new node (not a survivor of the pre-edit tree)
        // must be written. The reused pieces do not suppress the real write.
        let after = node_hashes_by_depth(edited.root(), &storage).await?;
        let fresh: HashSet<Blake3Hash> = after
            .iter()
            .flatten()
            .filter(|hash| !before_leaves.contains(*hash))
            .cloned()
            .collect();
        let reached: Vec<&Blake3Hash> = fresh.iter().filter(|h| written.contains(h)).collect();
        assert!(
            !reached.is_empty(),
            "the changed piece's fresh nodes must reach the delta"
        );
        assert_eq!(
            edited.get(&VarKey(b"k0300x".to_vec()), &storage).await?,
            Some(b"k0300x".to_vec()),
            "the inserted key must read back"
        );

        Ok(())
    }

    /// Convergence with the pass-through armed: an over-ceiling index frame
    /// built and edited in different insertion orders — and incrementally
    /// pruned versus rebuilt from the survivors — must still produce
    /// byte-identical roots. Reusing a piece's link changes what is
    /// re-stored, never what the tree IS.
    #[dialog_common::test]
    async fn it_converges_with_index_piece_reuse_over_the_ceiling() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(3, 1);

        let base: Vec<VarKey> = (0..700u32)
            .map(|n| VarKey(format!("k{n:04}").into_bytes()))
            .collect();
        let extra: Vec<VarKey> = (0..40u32)
            .map(|n| VarKey(format!("k{n:04}x").into_bytes()))
            .collect();

        // Build the base, then edit-insert the extras in three different
        // orders; each must converge, exercising the widened-frame regroup
        // (and its pass-through) on the incremental path.
        let build_then_edit = |order: Vec<VarKey>| {
            let base = base.clone();
            let manifest = manifest.clone();
            async move {
                let mut storage = Blocks::new();
                let mut tree = build_incremental(&base, manifest, &mut storage).await?;
                let mut delta = Delta::zero();
                for key in &order {
                    tree = tree
                        .edit()
                        .insert(key.clone(), key.0.clone(), &storage)
                        .await?
                        .persist(&mut delta)?;
                    for (_, node) in delta.flush() {
                        storage.store(
                            node.buffer()
                                .expect("a node built from its block has one")
                                .clone(),
                        );
                    }
                    delta = Delta::zero();
                }
                Ok::<Blake3Hash, anyhow::Error>(tree.root().clone())
            }
        };

        let sorted_root = build_then_edit(extra.clone()).await?;
        let reversed_root = build_then_edit(extra.iter().rev().cloned().collect()).await?;
        let hashed_root = build_then_edit({
            let mut keys = extra.clone();
            keys.sort_by_key(|key| *Blake3Hash::hash(&key.0).as_bytes());
            keys
        })
        .await?;
        assert_eq!(
            sorted_root, reversed_root,
            "edit orders must converge with the pass-through armed"
        );
        assert_eq!(
            sorted_root, hashed_root,
            "hash-shuffled edit order must converge too"
        );

        // Incremental-vs-rebuild oracle over the whole set.
        let mut all: Vec<VarKey> = base.clone();
        all.extend(extra.clone());
        all.sort();
        let rebuilt = build_incremental(&all, manifest, &mut storage).await?;
        assert_eq!(
            sorted_root,
            *rebuilt.root(),
            "the incrementally edited tree must equal the fresh rebuild"
        );

        Ok(())
    }

    /// Index-level pacing convergence: with the paced seam ladder, index
    /// frames, and the index ceiling all armed, trees deep enough to grow
    /// multiple index levels must still build byte-identical roots across
    /// insertion orders, and incremental deletes must land on the fresh
    /// build of the survivors — every per-level decision is a pure function
    /// of the separator set.
    #[dialog_common::test]
    async fn it_converges_across_orders_at_index_levels() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 1);

        let sorted: Vec<VarKey> = (0..600u32)
            .map(|n| VarKey(format!("k{n:04}").into_bytes()))
            .collect();
        let reversed: Vec<VarKey> = sorted.iter().rev().cloned().collect();
        let hashed = {
            let mut keys = sorted.clone();
            keys.sort_by_key(|key| *Blake3Hash::hash(&key.0).as_bytes());
            keys
        };

        let a = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let b = build_incremental(&reversed, manifest.clone(), &mut storage).await?;
        let c = build_incremental(&hashed, manifest.clone(), &mut storage).await?;
        assert_eq!(a.root(), b.root(), "index-paced orders must converge");
        assert_eq!(a.root(), c.root(), "index-paced orders must converge");

        let doomed: Vec<VarKey> = sorted.iter().step_by(7).cloned().collect();
        let survivors: Vec<VarKey> = sorted
            .iter()
            .filter(|key| !doomed.contains(key))
            .cloned()
            .collect();
        let pruned = delete_incremental(a, &doomed, &mut storage).await?;
        let rebuilt = build_incremental(&survivors, manifest, &mut storage).await?;
        assert_eq!(
            pruned.root(),
            rebuilt.root(),
            "incremental deletes must converge on the rebuild at index levels"
        );

        Ok(())
    }

    /// Byte-pacing reaches every level: the same fixture grows at least two
    /// index levels (the paced ladder subdivides once a level's links
    /// outweigh the target, where the geometric ladder at the default
    /// fanout would sit on one flat root), and no index node at any level
    /// outweighs the ceiling plus one link — the flatness fix's structural
    /// guarantee.
    #[dialog_common::test]
    async fn it_bounds_index_nodes_at_every_level() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(2, 1);

        let sorted: Vec<VarKey> = (0..600u32)
            .map(|n| VarKey(format!("k{n:04}").into_bytes()))
            .collect();
        let tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;

        let stats = index_nodes(tree.root(), &storage).await?;
        let depths: HashSet<usize> = stats.iter().map(|(depth, _, _)| *depth).collect();
        assert!(
            depths.len() >= 2,
            "the paced ladder must grow a second index level, got depths {depths:?}"
        );

        let ceiling = manifest.frame_ceiling();
        for (depth, weight, children) in stats {
            // One link of slack mirrors the leaf bound: the recursion stops
            // splitting once every piece is at or under the ceiling.
            assert!(
                weight <= ceiling + distribution::cap::link_weight(&[0u8; 32], &manifest) + 512,
                "index node at depth {depth} carries {weight} weighted link bytes \
                 across {children} children, over the {ceiling} ceiling"
            );
        }

        Ok(())
    }

    /// The step-5 churn and evenness measurement, one run per (ceiling
    /// factor, anchor selector) config over the same all-tails fixture:
    /// builds the tree, reports piece evenness (leaf weight min/mean/max),
    /// then applies the shared edit protocol (interior inserts, then
    /// deletes) counting boundary moves per edit — excluding the edited
    /// key itself — split into insert-driven and delete-driven. The
    /// numbers land in the experiment note; the assertion only pins that
    /// churn stays bounded (no edit moves more than a handful of
    /// boundaries).
    #[dialog_common::test]
    async fn it_reports_boundary_churn_across_configs() -> Result<()> {
        let probe = capped_manifest();
        let all = tails_keys("f", 200, &probe);
        let seed: Vec<VarKey> = all.iter().step_by(2).cloned().collect();
        let inserts: Vec<VarKey> = all.iter().skip(1).step_by(8).cloned().collect();
        let deletes: Vec<VarKey> = seed.iter().skip(3).step_by(9).cloned().collect();

        for (factor, selector) in [(0u32, 0u32), (2, 0), (2, 1), (3, 0), (3, 1)] {
            let mut storage = Blocks::new();
            let manifest = ceiling_manifest(factor, selector);
            let mut tree = build_incremental(&seed, manifest, &mut storage).await?;

            let weights = leaf_weights(&seed, tree.root(), &storage).await?;
            let total: usize = weights.iter().sum();
            eprintln!(
                "CHURN-EVENNESS factor={factor} selector={selector}: leaves={} weight min={} mean={} max={}",
                weights.len(),
                weights.iter().min().expect("leaves exist"),
                total / weights.len(),
                weights.iter().max().expect("leaves exist"),
            );

            let mut before: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
                .await?
                .into_iter()
                .collect();
            let mut delta = Delta::zero();
            let mut insert_moves = 0usize;
            let mut delete_moves = 0usize;
            let edits: Vec<(bool, VarKey)> = inserts
                .iter()
                .map(|key| (true, key.clone()))
                .chain(deletes.iter().map(|key| (false, key.clone())))
                .collect();
            for (is_insert, key) in edits {
                let transient = tree.edit();
                let transient = if is_insert {
                    transient
                        .insert(key.clone(), key.0.clone(), &storage)
                        .await?
                } else {
                    transient.delete(&key, &storage).await?
                };
                tree = transient.persist(&mut delta)?;
                for (_, node) in delta.flush() {
                    storage.store(
                        node.buffer()
                            .expect("a node built from its block has one")
                            .clone(),
                    );
                }
                delta = Delta::zero();

                let after: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
                    .await?
                    .into_iter()
                    .collect();
                let moved = before
                    .symmetric_difference(&after)
                    .filter(|boundary| boundary.as_slice() != key.0.as_slice())
                    .count();
                assert!(
                    moved <= 4,
                    "an edit moved {moved} boundaries (factor {factor}, selector {selector})"
                );
                if is_insert {
                    insert_moves += moved;
                } else {
                    delete_moves += moved;
                }
                before = after;
            }
            eprintln!(
                "CHURN factor={factor} selector={selector}: insert_moves={insert_moves}/{} delete_moves={delete_moves}/{}",
                inserts.len(),
                deletes.len(),
            );
        }

        Ok(())
    }

    /// A vetoed cluster with two sub-cluster boundaries whose shortest
    /// separators (25 bytes) are strictly shorter than every in-sub seam's
    /// (32+): the hybrid selector's semantic anchors. Three sub-clusters
    /// of 15 near-duplicate keys sharing a 24-byte cluster prefix.
    fn semantic_cluster() -> Vec<VarKey> {
        let mut keys = Vec::new();
        for sub in *b"ABC" {
            for n in 0..15u32 {
                let mut bytes = vec![b'W'];
                bytes.extend(vec![b'q'; 23]);
                bytes.push(sub);
                bytes.extend(vec![b'r'; 6]);
                bytes.extend(format!("{n:03}").into_bytes());
                keys.push(VarKey(bytes));
            }
        }
        keys
    }

    /// Sandwich property, insert half: for sorted `p < q < k`, `q` shares
    /// `p` and `k`'s common prefix, so an insert can never mint a strictly
    /// shorter separator — under the hybrid selector the semantic anchors
    /// (the sub-cluster boundaries) stay put through inserts elsewhere in
    /// the stretch.
    #[dialog_common::test]
    async fn it_keeps_semantic_anchors_still_under_inserts() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(0, 1);

        let sorted = semantic_cluster();
        let mut tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        // A semantic anchor's stored separator carries exactly lcp + 1 = 25
        // bytes (the sub-boundary divergence, one past the 24-byte cluster
        // prefix); in-sub anchors carry 32 or more.
        let bound = manifest.max_separator as usize;
        let semantic = |pieces: &[(usize, Vec<u8>)]| -> Vec<Vec<u8>> {
            pieces
                .iter()
                .filter(|(separator, _)| *separator == bound + 1)
                .map(|(_, head)| head.clone())
                .collect()
        };
        let anchors = semantic(&leaf_piece_heads(tree.root(), &storage).await?);
        let sub_b_first = &sorted[15];
        let sub_c_first = &sorted[30];
        assert!(
            anchors.contains(&sub_b_first.0) && anchors.contains(&sub_c_first.0),
            "the hybrid selector must anchor at the sub-cluster boundaries"
        );

        // Insert new members inside sub-cluster B (deep seams only): the
        // semantic anchors must not move.
        let mut delta = Delta::zero();
        for n in [500u32, 501, 502] {
            let mut bytes = vec![b'W'];
            bytes.extend(vec![b'q'; 23]);
            bytes.push(b'B');
            bytes.extend(vec![b'r'; 6]);
            bytes.extend(format!("{n:03}").into_bytes());
            let key = VarKey(bytes);
            tree = tree
                .edit()
                .insert(key.clone(), key.0.clone(), &storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();
        }
        let after = semantic(&leaf_piece_heads(tree.root(), &storage).await?);
        assert!(
            after.contains(&sub_b_first.0) && after.contains(&sub_c_first.0),
            "inserts inside a sub-cluster moved a semantic anchor"
        );

        Ok(())
    }

    /// Sandwich property, delete half: deleting the semantic anchor key
    /// merges its seam with the next, and the merged seam keeps the shallow
    /// divergence — the anchor legitimately re-anchors at the merged seam's
    /// right key (the sub-cluster's next member), not anywhere else.
    #[dialog_common::test]
    async fn it_reanchors_when_the_semantic_anchor_is_deleted() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = ceiling_manifest(0, 1);

        let sorted = semantic_cluster();
        let tree = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let sub_b_first = sorted[15].clone();
        let sub_b_second = sorted[16].clone();

        let mut delta = Delta::zero();
        let tree = tree
            .edit()
            .delete(&sub_b_first, &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let bound = manifest.max_separator as usize;
        let anchors: Vec<Vec<u8>> = leaf_piece_heads(tree.root(), &storage)
            .await?
            .into_iter()
            .filter(|(separator, _)| *separator > bound)
            .map(|(_, head)| head)
            .collect();
        assert!(
            !anchors.contains(&sub_b_first.0),
            "the deleted anchor key must be gone"
        );
        assert!(
            anchors.contains(&sub_b_second.0),
            "the merged seam must re-anchor at the sub-cluster's next member"
        );

        Ok(())
    }

    /// A composite stretch: `clusters` near-duplicate clusters (34-byte
    /// keys sharing a 30-byte in-cluster prefix, so every in-cluster seam
    /// is vetoed under the capped manifest's 24-byte bound) separated by
    /// one short "glue" key per cluster (sorting after its cluster, before
    /// the next, diverging at byte 3 — an accepted seam). This is the
    /// SE-shaped input the per-key weight coin could not pace: only glue
    /// seams can cut, and each used to flip a single key-sized coin.
    fn composite_keys(clusters: u32, per_cluster: u32) -> Vec<VarKey> {
        let mut keys = Vec::new();
        for cluster in 0..clusters {
            for n in 0..per_cluster {
                let mut bytes = format!("G{cluster:02}").into_bytes();
                bytes.extend(vec![b'w'; 27]);
                bytes.extend(format!("{n:04}").into_bytes());
                keys.push(VarKey(bytes));
            }
            keys.push(VarKey(format!("G{cluster:02}zz").into_bytes()));
        }
        keys
    }

    /// Step-4 convergence gate: the banked coin is a pure function of the
    /// key sequence (the bank is "weight since the last accepted seam", a
    /// structural property, never a cut outcome), so composite stretches
    /// must build byte-identical trees across insertion orders, and
    /// incremental deletes must land on the fresh build of the survivors.
    #[dialog_common::test]
    async fn it_converges_on_composite_stretches_across_insertion_orders() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        let sorted = {
            let mut keys = composite_keys(4, 20);
            keys.sort();
            keys
        };
        let reversed: Vec<VarKey> = sorted.iter().rev().cloned().collect();
        let hashed = {
            let mut keys = sorted.clone();
            keys.sort_by_key(|key| *Blake3Hash::hash(&key.0).as_bytes());
            keys
        };

        let a = build_incremental(&sorted, manifest.clone(), &mut storage).await?;
        let b = build_incremental(&reversed, manifest.clone(), &mut storage).await?;
        let c = build_incremental(&hashed, manifest.clone(), &mut storage).await?;
        assert_eq!(
            a.root(),
            b.root(),
            "sorted and reverse insertion orders must converge on composite stretches"
        );
        assert_eq!(
            a.root(),
            c.root(),
            "sorted and hash-shuffled insertion orders must converge on composite stretches"
        );

        // The delete oracle: drop a whole cluster plus every 7th key, one
        // edit at a time, and land on the survivors' fresh build.
        let doomed: Vec<VarKey> = sorted
            .iter()
            .enumerate()
            .filter(|(at, key)| at % 7 == 0 || key.0.starts_with(b"G01"))
            .map(|(_, key)| key.clone())
            .collect();
        let survivors: Vec<VarKey> = sorted
            .iter()
            .filter(|key| !doomed.contains(key))
            .cloned()
            .collect();
        let pruned = delete_incremental(a, &doomed, &mut storage).await?;
        let rebuilt = build_incremental(&survivors, manifest, &mut storage).await?;
        assert_eq!(
            pruned.root(),
            rebuilt.root(),
            "incremental deletes through composite stretches must converge on the rebuild"
        );

        for key in &survivors {
            assert_eq!(
                pruned.get(key, &storage).await?.as_deref(),
                Some(key.0.as_slice()),
                "survivor must remain readable"
            );
        }

        Ok(())
    }

    /// Step-4 edit locality: the bank resets at every accepted seam, so an
    /// edit inside one vetoed cluster can only change decisions within that
    /// cluster's stretch (its forced anchors and its terminating seam);
    /// every boundary outside the enclosing accepted-seam window stays
    /// byte-for-byte in place.
    #[dialog_common::test]
    async fn it_keeps_bank_effects_inside_the_enclosing_stretch() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        let sorted = {
            let mut keys = composite_keys(4, 20);
            keys.sort();
            keys
        };
        let mut tree = build_incremental(&sorted, manifest, &mut storage).await?;
        let mut before: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
            .await?
            .into_iter()
            .collect();

        // One insert extending cluster G02's stretch at its tail, then one
        // delete from its middle. A stretch member is 34 bytes and starts
        // with the cluster tag; the glue key is short — decisions outside
        // the G02 stretch may not move.
        let inside_stretch =
            |boundary: &Vec<u8>| boundary.len() == 34 && boundary.starts_with(b"G02");
        let mut edits: Vec<(bool, VarKey)> = Vec::new();
        {
            let mut bytes = b"G02".to_vec();
            bytes.extend(vec![b'w'; 27]);
            bytes.extend(b"0050".to_vec());
            edits.push((true, VarKey(bytes)));
        }
        {
            let mut bytes = b"G02".to_vec();
            bytes.extend(vec![b'w'; 27]);
            bytes.extend(b"0010".to_vec());
            edits.push((false, VarKey(bytes)));
        }

        let mut delta = Delta::zero();
        for (insert, key) in edits {
            let transient = tree.edit();
            let transient = if insert {
                transient
                    .insert(key.clone(), key.0.clone(), &storage)
                    .await?
            } else {
                transient.delete(&key, &storage).await?
            };
            tree = transient.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();

            let after: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
                .await?
                .into_iter()
                .collect();
            for moved in before.symmetric_difference(&after) {
                assert!(
                    inside_stretch(moved),
                    "an edit inside cluster G02 moved the boundary {:?}",
                    String::from_utf8_lossy(moved)
                );
            }
            before = after;
        }

        Ok(())
    }

    /// The composite-stretch shape itself, the step-4 payoff: every glue
    /// seam behind an over-target cluster cuts with certainty (the bank
    /// carries the whole cluster's weight, and probability saturates at
    /// one), so leaves break at the cluster boundaries instead of gluing
    /// into one giant run. Under the per-key coin the same input left each
    /// glue seam a ~13% key-sized flip and the clusters merged.
    #[dialog_common::test]
    async fn it_cuts_composite_stretches_at_their_glue_seams() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = capped_manifest();

        let sorted = {
            let mut keys = composite_keys(8, 20);
            keys.sort();
            keys
        };
        let tree = build_incremental(&sorted, manifest, &mut storage).await?;
        let boundaries: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
            .await?
            .into_iter()
            .collect();

        // Each cluster weighs 20 * 66 = 1320 >= the 512 target, so the seam
        // after each cluster's last key is a certain cut. The final
        // cluster's glue key ends the tree, so only the first seven glue
        // seams are interior.
        for cluster in 0..7u32 {
            let mut last = format!("G{cluster:02}").into_bytes();
            last.extend(vec![b'w'; 27]);
            last.extend(b"0019".to_vec());
            assert!(
                boundaries.contains(&last),
                "the glue seam after cluster {cluster} must cut: the bank funds it with the whole cluster"
            );
        }

        Ok(())
    }

    /// Deleting the last key of a vetoed stretch can un-veto the seam its
    /// high-coin predecessor was suppressed by: the predecessor re-partners
    /// with the removed key's successor, and an early divergence there frees
    /// the cut. This is the one veto transition the in-place fast path could
    /// swallow (the edit looks like a plain interior delete), so it pins the
    /// fast-path bypass: the delete must re-shape and split, landing on the
    /// same bytes as a fresh build of the survivors.
    #[dialog_common::test]
    async fn it_recreates_a_cut_when_a_delete_unvetoes_a_seam() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = Manifest {
            max_segment: 0,
            ..capped_manifest()
        };

        // 34-byte keys sharing a 30-byte prefix: past the 24-byte bound, so
        // every in-cluster seam is vetoed.
        let cluster_key = |n: u32| {
            let mut bytes = vec![b'C'];
            bytes.extend(vec![b'q'; 29]);
            bytes.extend(format!("{n:04}").into_bytes());
            VarKey(bytes)
        };
        // The tree's own coin (the capped manifest's branch factor, not the
        // default's): find a high-coin key immediately followed by a
        // low-coin key, deterministically.
        let coin =
            |key: &VarKey| <Geometric as Distribution>::rank(Hashed::from(&key.0), &manifest);
        let mut found = None;
        for n in 0..500u32 {
            if coin(&cluster_key(n)) > 1 && coin(&cluster_key(n + 1)) <= 1 {
                found = Some(n);
                break;
            }
        }
        let high = found.expect("a high/low coin pair exists among 500 cluster keys");

        // Cluster keys up to and including the low-coin follower, plus a
        // short tail: the follower's seam to the tail diverges in byte one
        // but its coin is low, so nothing cuts and everything rides in one
        // segment.
        let mut keys: Vec<VarKey> = (0..=high + 1).map(cluster_key).collect();
        keys.push(VarKey(b"z000".to_vec()));

        let full = build_incremental(&keys, manifest.clone(), &mut storage).await?;
        assert!(
            leaf_boundaries(full.root(), &storage).await?.is_empty(),
            "the vetoed stretch must ride in one segment"
        );

        // Deleting the low-coin follower re-partners the high coin's seam
        // with the short tail: the veto lifts and the cut must appear.
        let doomed = vec![cluster_key(high + 1)];
        let survivors: Vec<VarKey> = keys
            .iter()
            .filter(|key| !doomed.contains(key))
            .cloned()
            .collect();
        let pruned = delete_incremental(full, &doomed, &mut storage).await?;
        let rebuilt = build_incremental(&survivors, manifest, &mut storage).await?;
        assert_eq!(
            pruned.root(),
            rebuilt.root(),
            "the un-vetoing delete must converge on the fresh build"
        );
        assert_eq!(
            leaf_boundaries(pruned.root(), &storage).await?,
            vec![cluster_key(high).0],
            "the freed high coin must now cut after its key"
        );

        Ok(())
    }

    /// Seam-flip sensitivity under the veto (no segment cap): one edit may
    /// change the status of at most the two seams adjacent to the edited
    /// key, because a seam's separator — and with it the veto and the coin
    /// it guards — is a pure function of its two partner keys, and an edit
    /// re-partners only the seams it touches. Measured, not assumed: this
    /// is the edit-sensitivity fear that once killed a veto variant.
    #[dialog_common::test]
    async fn it_flips_at_most_adjacent_seams_per_edit() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = Manifest {
            max_segment: 0,
            ..capped_manifest()
        };

        let sorted = {
            let mut keys = capped_keys();
            keys.sort();
            keys
        };
        let mut tree = build_incremental(&sorted, manifest, &mut storage).await?;
        let mut before: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
            .await?
            .into_iter()
            .collect();

        // A deterministic mix of edits: near-duplicate inserts into cluster
        // L0 (both partners vetoed), deletes of cluster keys (seams join
        // across the gap), and short-key inserts and deletes (the natural
        // coin's territory).
        let mut edits: Vec<(bool, VarKey)> = Vec::new();
        for n in 0..12u32 {
            let mut bytes = vec![b'L', b'0'];
            bytes.extend(vec![b'p'; 28]);
            bytes.extend(format!("{:04}", 100 + n).into_bytes());
            edits.push((true, VarKey(bytes)));
        }
        for n in (0..60u32).step_by(9) {
            let mut bytes = vec![b'L', b'2'];
            bytes.extend(vec![b'p'; 28]);
            bytes.extend(format!("{n:04}").into_bytes());
            edits.push((false, VarKey(bytes)));
        }
        for n in 0..8u32 {
            edits.push((true, VarKey(format!("t{n:03}").into_bytes())));
        }
        for n in (0..40u32).step_by(11) {
            edits.push((false, VarKey(format!("s{n:03}").into_bytes())));
        }

        let mut delta = Delta::zero();
        for (insert, key) in edits {
            let transient = tree.edit();
            let transient = if insert {
                transient
                    .insert(key.clone(), key.0.clone(), &storage)
                    .await?
            } else {
                transient.delete(&key, &storage).await?
            };
            tree = transient.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            delta = Delta::zero();

            let after: HashSet<Vec<u8>> = leaf_boundaries(tree.root(), &storage)
                .await?
                .into_iter()
                .collect();
            let flips = before
                .symmetric_difference(&after)
                .filter(|boundary| boundary.as_slice() != key.0.as_slice())
                .count();
            assert!(
                flips <= 2,
                "an edit of {:?} flipped {flips} pre-existing seams",
                String::from_utf8_lossy(&key.0)
            );
            before = after;
        }

        Ok(())
    }

    /// A tree built under a NON-default manifest keeps that manifest across
    /// edits opened with [`PersistentTree::edit`], which adopts the format the
    /// root carries, and the format constants a reader recovers are the tree's
    /// own, not the defaults. A batch that expects another format is refused.
    #[dialog_common::test]
    async fn it_preserves_a_non_default_manifest_across_an_edit() -> Result<()> {
        let storage = Blocks::new();
        // Non-default in every field: a smaller branching parameter, a
        // separator bound low enough that the keys below straddle it, and a
        // spill threshold between the default and the sizes used here.
        let manifest = Manifest {
            fanout_n: 4,
            max_separator: 16,
            inline_n: 64,
            ..Manifest::default()
        };
        assert_ne!(manifest, Manifest::default());

        let key_at = |n: u32| {
            let mut bytes = format!("key-{n:03}").into_bytes();
            // Straddle the tree's 16-byte separator bound so shaping under it
            // differs from shaping under the default 512.
            bytes.resize(8 + (n as usize % 24), b'p');
            VarKey(bytes)
        };

        let mut delta = Delta::zero();
        let first = key_at(0);
        let mut tree: VarTree =
            TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest.clone())
                .insert(first.clone(), first.0.clone(), &storage)
                .await?
                .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert_eq!(
            tree.manifest(&storage).await?,
            manifest,
            "the first persist must stamp the tree's own manifest"
        );

        for n in 1..64u32 {
            let key = key_at(n);
            tree = tree
                .edit()
                .insert(key.clone(), key.0.clone(), &storage)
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

        let after = tree.manifest(&storage).await?;
        assert_eq!(
            after, manifest,
            "an edit opened with the tree's manifest must not reformat it"
        );
        // Spelled out per field: `inline_n` is the value-spill threshold the
        // fact key builders read off the tree, and it is the tree's 64,
        // not the default 4096.
        assert_eq!(after.inline_n, 64);
        assert_eq!(after.max_separator, 16);
        assert_eq!(after.fanout_n, 4);

        // Every entry still reads back, so preserving the format did not
        // corrupt the structure those constants shape.
        for n in 0..64u32 {
            let key = key_at(n);
            assert_eq!(tree.get(&key, &storage).await?, Some(key.0.clone()));
        }

        // A batch that expects a different format is REFUSED at load rather
        // than silently re-coining the touched path under the wrong format:
        // the failure is loud and the tree is left intact.
        let last = key_at(64);
        let reformatted = TransientTree::<VarKey, Vec<u8>>::with_manifest(
            crate::helpers::test_subject(),
            tree.root().clone(),
            Manifest::default(),
        )
        .insert(last.clone(), last.0.clone(), &storage)
        .await;
        assert!(
            reformatted.is_err(),
            "a batch expecting another format must refuse the tree"
        );
        assert_eq!(
            tree.manifest(&storage).await?,
            manifest,
            "the refused edit must leave the tree's format untouched"
        );

        Ok(())
    }

    /// Regression: inserting a NEW MINIMUM variable-length key into a
    /// single-entry tree must not drop the existing entry. Mirrors the
    /// fact two-commit bug where a second entity whose key sorts before
    /// the first wiped the first. Fixed-width `[u8;4]` tests never exercise a
    /// new-minimum split because equal-length keys share no long prefix.
    #[dialog_common::test]
    async fn it_keeps_prior_when_inserting_new_minimum_variable_key() -> Result<()> {
        let mut storage = Blocks::new();

        // Sweep suffixes so the new-minimum `low` lands on a boundary rank at
        // least once (a boundary new-minimum insert is the trigger).
        let prefix = b"prefix/shared/".to_vec();
        let mut high_bytes = prefix.clone();
        high_bytes.extend_from_slice(b"zzzzzzzzzzzzzzzzzzzz");
        let high = VarKey(high_bytes);

        for n in 0..300u32 {
            let mut low_bytes = prefix.clone();
            low_bytes.extend_from_slice(format!("aaaa-{n:04}").as_bytes());
            let low = VarKey(low_bytes);
            assert!(low < high, "low must sort before high");

            // Commit 1: insert `high` and persist.
            let mut delta = Delta::zero();
            let tree = VarTree::empty_in(crate::helpers::test_subject())
                .edit()
                .insert(high.clone(), high.0.clone(), &storage)
                .await?
                .persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            // Commit 2: insert `low` (the new minimum) over the persisted tree.
            let mut delta = Delta::zero();
            let tree = tree
                .edit()
                .insert(low.clone(), low.0.clone(), &storage)
                .await?
                .persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            let got_high = tree.get(&high, &storage).await?;
            let got_low = tree.get(&low, &storage).await?;
            if got_low.is_none() || got_high.is_none() {
                panic!(
                    "n={n} rank(low)={} rank(high)={}: low_present={} high_present={}",
                    var_rank(low.as_ref()),
                    var_rank(high.as_ref()),
                    got_low.is_some(),
                    got_high.is_some(),
                );
            }
        }
        Ok(())
    }

    /// Encodes a key big-endian so numeric order matches the byte-wise
    /// lexicographic order the tree sorts by, letting the stitch tests express
    /// range pieces as plain numeric bands.
    fn bkey(k: u32) -> [u8; 4] {
        k.to_be_bytes()
    }

    /// The geometric rank of a big-endian key, hashed the way the tree hashes
    /// it. The stitch tests encode keys big-endian, so their boundary/interior
    /// classification must too.
    fn rank_of_be(key: u32) -> Rank {
        distribution::geometric::rank(
            &Blake3Hash::hash(&key.to_be_bytes()),
            &crate::Manifest::default(),
        )
    }

    /// Builds a tree over big-endian `keys` in one batch and flushes it to
    /// storage, so a stitch can read its nodes back.
    async fn stitch_source(keys: &[u32], storage: &mut TestStorage) -> Result<TestTree> {
        let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
        for &k in keys {
            edit = edit.insert(bkey(k), bkey(k).to_vec(), storage).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(tree)
    }

    /// The from-scratch oracle for a stitch: the root of a tree built by
    /// inserting the union of the pieces' entries directly.
    async fn stitch_oracle(keys: &[u32], storage: &TestStorage) -> Result<Blake3Hash> {
        let mut edit = TestTree::empty_in(crate::helpers::test_subject()).edit();
        for &k in keys {
            edit = edit.insert(bkey(k), bkey(k).to_vec(), storage).await?;
        }
        let mut delta = Delta::zero();
        Ok(edit.persist(&mut delta)?.root().clone())
    }

    /// Stitches `pieces`, persists the result, and returns its root hash along
    /// with the number of nodes the persist wrote into the delta.
    async fn stitched(
        pieces: Vec<Piece<'_, [u8; 4], Vec<u8>>>,
        storage: &TestStorage,
    ) -> Result<(Blake3Hash, usize)> {
        let tree = TransientTree::stitch(&crate::helpers::test_subject(), pieces, storage).await?;
        let mut delta = Delta::zero();
        let tree = tree.persist(&mut delta)?;
        Ok((tree.root().clone(), delta.flush().count()))
    }

    /// Draws up to `count` distinct keys from the half-open `range`.
    fn random_band(rng: &mut Rng, range: std::ops::Range<u32>, count: usize) -> Vec<u32> {
        let width = range.end - range.start;
        let mut keys: Vec<u32> = (0..count * 2)
            .map(|_| range.start + rng.next_u32() % width)
            .collect();
        keys.sort_unstable();
        keys.dedup();
        keys.truncate(count);
        keys
    }

    /// Stitches whole-range pieces over the trees built from `a_keys` and
    /// `b_keys` (ascending, in disjoint bands) and asserts the result equals
    /// the from-scratch build over their union.
    async fn assert_disjoint_stitch(
        a_keys: &[u32],
        b_keys: &[u32],
        storage: &mut TestStorage,
        label: &str,
    ) -> Result<()> {
        let a = stitch_source(a_keys, storage).await?;
        let b = stitch_source(b_keys, storage).await?;
        let boundary = b_keys[0];
        let pieces = vec![
            Piece::Range {
                source: &a,
                range: bkey(0)..=bkey(boundary - 1),
            },
            Piece::Range {
                source: &b,
                range: bkey(boundary)..=bkey(u32::MAX),
            },
        ];
        let (root, _) = stitched(pieces, storage).await?;
        let union: Vec<u32> = a_keys.iter().chain(b_keys).copied().collect();
        let expected = stitch_oracle(&union, storage).await?;
        assert_eq!(
            root, expected,
            "{label}: stitching two disjoint trees must match the union build"
        );
        Ok(())
    }

    /// A stitch whose LEFTMOST piece start-trims its source must still be
    /// canonical. The surviving leftmost segment carries the separator its
    /// parent link held in the source (derived from a left neighbor the
    /// trim dropped), and nothing downstream recomputes the left edge —
    /// joins re-cut only right-hand seams — so without a re-floor the whole
    /// leftmost spine of the persisted result differs byte-for-byte from a
    /// from-scratch build over the same entries: replica divergence in the
    /// convergent-merge use case the stitch exists for.
    #[dialog_common::test]
    async fn it_stitches_a_start_trimmed_leftmost_piece_canonically() -> Result<()> {
        let mut storage = Blocks::new();
        let source = stitch_source(&(0..500).collect::<Vec<u32>>(), &mut storage).await?;

        // Single start-trimmed piece.
        let (root, _) = stitched(
            vec![Piece::Range {
                source: &source,
                range: bkey(300)..=bkey(u32::MAX),
            }],
            &storage,
        )
        .await?;
        let expected = stitch_oracle(&(300..500).collect::<Vec<u32>>(), &storage).await?;
        assert_eq!(
            root, expected,
            "a start-trimmed leftmost piece keeps the canonical left edge"
        );

        // The same left edge through the fold path (a second piece joins).
        let tail = stitch_source(&(1000..1100).collect::<Vec<u32>>(), &mut storage).await?;
        let (root, _) = stitched(
            vec![
                Piece::Range {
                    source: &source,
                    range: bkey(300)..=bkey(999),
                },
                Piece::Range {
                    source: &tail,
                    range: bkey(1000)..=bkey(u32::MAX),
                },
            ],
            &storage,
        )
        .await?;
        let union: Vec<u32> = (300..500).chain(1000..1100).collect();
        let expected = stitch_oracle(&union, &storage).await?;
        assert_eq!(
            root, expected,
            "the fold path keeps the canonical left edge too"
        );
        Ok(())
    }

    /// Stitching two disjoint trees, each taken whole, must produce exactly
    /// the tree a from-scratch build over the union of their entries produces.
    #[dialog_common::test]
    async fn it_stitches_two_disjoint_trees_canonically() -> Result<()> {
        let mut storage = Blocks::new();

        // A fixed case first: evens in 0..600 next to the band 1000..1300.
        let a_keys: Vec<u32> = (0..600).step_by(2).collect();
        let b_keys: Vec<u32> = (1000..1300).collect();
        assert_disjoint_stitch(&a_keys, &b_keys, &mut storage, "fixed").await?;

        // Then random key sets in disjoint bands.
        for seed in 0..50u64 {
            let mut rng = Rng::new(seed);
            let a_keys = random_band(&mut rng, 0..100_000, 150);
            let b_keys = random_band(&mut rng, 1_000_000..1_100_000, 150);
            assert_disjoint_stitch(&a_keys, &b_keys, &mut storage, &format!("seed {seed}")).await?;
        }
        Ok(())
    }

    /// A prefix range of a tree, a band of explicit entries, and a suffix
    /// range of the same tree stitch into the canonical tree over the union;
    /// the source's middle band is dropped and replaced by the entries.
    #[dialog_common::test]
    async fn it_stitches_ranges_of_one_tree_with_explicit_entries() -> Result<()> {
        let mut storage = Blocks::new();
        let source_keys: Vec<u32> = (0..500).collect();
        let source = stitch_source(&source_keys, &mut storage).await?;

        for seed in 0..30u64 {
            let mut rng = Rng::new(seed);
            let k = 50 + rng.next_u32() % 150;
            let m = 300 + rng.next_u32() % 150;
            let band = random_band(&mut rng, k + 1..m, 60);
            let entries: Vec<Entry<[u8; 4], Vec<u8>>> = band
                .iter()
                .map(|&x| Entry::new(bkey(x), bkey(x).to_vec()))
                .collect();
            let pieces = vec![
                Piece::Range {
                    source: &source,
                    range: bkey(0)..=bkey(k),
                },
                Piece::Entries(entries),
                Piece::Range {
                    source: &source,
                    range: bkey(m)..=bkey(u32::MAX),
                },
            ];
            let (root, _) = stitched(pieces, &storage).await?;

            let union: Vec<u32> = source_keys
                .iter()
                .copied()
                .filter(|&x| x <= k)
                .chain(band.iter().copied())
                .chain(source_keys.iter().copied().filter(|&x| x >= m))
                .collect();
            let expected = stitch_oracle(&union, &storage).await?;
            assert_eq!(
                root, expected,
                "seed {seed}: prefix + entries + suffix stitch must match the union build"
            );
        }
        Ok(())
    }

    /// Alternating range pieces from two trees over interleaved bands: every
    /// piece boundary falls strictly inside both sources, so each seam trims
    /// and re-joins mid-tree. This is the seam-churn case.
    #[dialog_common::test]
    async fn it_stitches_alternating_ranges_from_two_trees() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..20u64 {
            let mut rng = Rng::new(seed);
            let width = 16 + (seed as u32 % 4) * 40;
            let bands = 8u32;

            // A owns the even bands, B the odd ones, each holding a random
            // subset of its bands' keys.
            let mut a_keys = Vec::new();
            let mut b_keys = Vec::new();
            for band in 0..bands {
                let owner = if band % 2 == 0 {
                    &mut a_keys
                } else {
                    &mut b_keys
                };
                for key in band * width..(band + 1) * width {
                    if rng.next_u32() & 1 == 0 {
                        owner.push(key);
                    }
                }
            }
            let a = stitch_source(&a_keys, &mut storage).await?;
            let b = stitch_source(&b_keys, &mut storage).await?;

            let pieces: Vec<Piece<'_, [u8; 4], Vec<u8>>> = (0..bands)
                .map(|band| Piece::Range {
                    source: if band % 2 == 0 { &a } else { &b },
                    range: bkey(band * width)..=bkey((band + 1) * width - 1),
                })
                .collect();
            let (root, _) = stitched(pieces, &storage).await?;

            let mut union = a_keys.clone();
            union.extend(&b_keys);
            union.sort_unstable();
            let expected = stitch_oracle(&union, &storage).await?;
            assert_eq!(
                root, expected,
                "seed {seed} width {width}: alternating range stitch must match the union build"
            );
        }
        Ok(())
    }

    /// Stitching two large disjoint trees writes only seam nodes: the persist
    /// delta stays at spine scale, nowhere near the entry count, proving the
    /// interiors were reused as persistent links rather than rebuilt.
    #[dialog_common::test]
    async fn it_reuses_interior_nodes_when_stitching() -> Result<()> {
        let mut storage = Blocks::new();

        let a_keys: Vec<u32> = (0..1000).collect();
        let b_keys: Vec<u32> = (1_000_000..1_001_000).collect();
        let a = stitch_source(&a_keys, &mut storage).await?;
        let b = stitch_source(&b_keys, &mut storage).await?;

        let pieces = vec![
            Piece::Range {
                source: &a,
                range: bkey(0)..=bkey(999_999),
            },
            Piece::Range {
                source: &b,
                range: bkey(1_000_000)..=bkey(u32::MAX),
            },
        ];
        let (root, written) = stitched(pieces, &storage).await?;
        assert!(
            (1..=40).contains(&written),
            "persist wrote {written} nodes; a stitch of 2000 entries must write \
             only the seam, not the interior"
        );

        let union: Vec<u32> = a_keys.iter().chain(&b_keys).copied().collect();
        let expected = stitch_oracle(&union, &storage).await?;
        assert_eq!(root, expected, "the reused stitch must still be canonical");
        Ok(())
    }

    /// A single piece covering its source's whole key range IS that source:
    /// the stitch hands back the same root and persisting writes nothing.
    #[dialog_common::test]
    async fn it_stitches_a_single_full_range_piece_to_the_source_root() -> Result<()> {
        let mut storage = Blocks::new();
        let keys: Vec<u32> = (0..400).collect();
        let source = stitch_source(&keys, &mut storage).await?;

        let pieces = vec![Piece::Range {
            source: &source,
            range: bkey(0)..=bkey(u32::MAX),
        }];
        let (root, written) = stitched(pieces, &storage).await?;
        assert_eq!(&root, source.root(), "a whole-source stitch is the source");
        assert_eq!(written, 0, "a whole-source stitch must write no nodes");
        Ok(())
    }

    /// Degenerate stitches: no pieces, an empty entries piece, and a range
    /// that contains none of its source's keys all produce the empty tree —
    /// whose persisted form is the canonical manifest-carrying empty node.
    #[dialog_common::test]
    async fn it_stitches_empty_pieces_to_the_empty_tree() -> Result<()> {
        let mut storage = Blocks::new();
        let mut scratch = Delta::zero();
        let empty_root =
            super::persist_empty_root::<[u8; 4], Vec<u8>>(&Manifest::default(), &mut scratch)?
                .hash()
                .clone();

        let (root, written) = stitched(vec![], &storage).await?;
        assert_eq!(root, empty_root, "no pieces stitch to the empty tree");
        assert_eq!(written, 1, "the empty tree persists its one marker node");

        let (root, _) = stitched(vec![Piece::Entries(Vec::new())], &storage).await?;
        assert_eq!(
            root, empty_root,
            "an empty entries piece contributes nothing"
        );

        let source = stitch_source(&(0..100).collect::<Vec<u32>>(), &mut storage).await?;
        let (root, _) = stitched(
            vec![Piece::Range {
                source: &source,
                range: bkey(500)..=bkey(900),
            }],
            &storage,
        )
        .await?;
        assert_eq!(
            root, empty_root,
            "a range holding no keys contributes nothing"
        );
        Ok(())
    }

    /// Splitting one source into two adjacent range pieces must stitch back to
    /// the identical root, whether the split lands inside a leaf (an interior
    /// key) or exactly on a segment boundary.
    #[dialog_common::test]
    async fn it_reassembles_a_source_split_at_any_key() -> Result<()> {
        let mut storage = Blocks::new();
        let keys: Vec<u32> = (0..500).collect();
        let source = stitch_source(&keys, &mut storage).await?;

        let interior = (200..300)
            .find(|&k| rank_of_be(k) <= 1)
            .expect("an interior key in 200..300");
        let boundary = (100..400).find(|&k| rank_of_be(k) > 1);

        for split in std::iter::once(interior).chain(boundary) {
            let pieces = vec![
                Piece::Range {
                    source: &source,
                    range: bkey(0)..=bkey(split),
                },
                Piece::Range {
                    source: &source,
                    range: bkey(split + 1)..=bkey(u32::MAX),
                },
            ];
            let (root, _) = stitched(pieces, &storage).await?;
            assert_eq!(
                &root,
                source.root(),
                "splitting at {split} and stitching back must reproduce the source root"
            );
        }
        Ok(())
    }

    const SCAN_BASE_KEYS: u32 = 4_000;
    const SCAN_ABOVE: u32 = 500_000;

    type ScanKey = [u8; 4];
    type ScanEntries = Vec<(ScanKey, Vec<u8>)>;
    type ScanBounds = (std::ops::Bound<ScanKey>, std::ops::Bound<ScanKey>);

    fn scan_manifest() -> crate::Manifest {
        crate::Manifest {
            fanout_n: 2,
            max_segment: 256,
            frame_ceiling_factor: 0,
            ..crate::Manifest::default()
        }
    }

    fn scan_key(n: u32) -> ScanKey {
        n.to_be_bytes()
    }

    async fn scan_transient(
        tree: &TransientTree<ScanKey, Vec<u8>>,
        range: ScanBounds,
        storage: &Blocks,
    ) -> Result<ScanEntries> {
        use futures_util::StreamExt;
        let stream = tree.stream_range(range, storage);
        futures_util::pin_mut!(stream);
        let mut out = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            out.push((entry.key, entry.value));
        }
        Ok(out)
    }

    async fn scan_persisted(
        tree: &TestTree,
        range: ScanBounds,
        storage: &Blocks,
    ) -> Result<ScanEntries> {
        use futures_util::StreamExt;
        let stream = tree.stream_range(range, storage);
        futures_util::pin_mut!(stream);
        let mut out = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            out.push((entry.key, entry.value));
        }
        Ok(out)
    }

    async fn scan_hitchhiker(
        tree: &crate::HitchhikerTree<ScanKey, Vec<u8>>,
        range: ScanBounds,
        storage: &Blocks,
    ) -> Result<ScanEntries> {
        use futures_util::StreamExt;
        let stream = tree.stream_range(range, storage);
        futures_util::pin_mut!(stream);
        let mut out = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            out.push((entry.key, entry.value));
        }
        Ok(out)
    }

    /// Counts, over the loaded spine of a transient tree, the buffered keys that
    /// sit in more than one level, and the total number of buffered ops.
    fn spine_novelty(node: &TransientNode<ScanKey, Vec<u8>>) -> (usize, usize, usize) {
        use std::collections::BTreeMap;
        fn walk(
            node: &TransientNode<ScanKey, Vec<u8>>,
            depth: usize,
            seen: &mut BTreeMap<Vec<u8>, std::collections::BTreeSet<usize>>,
            total: &mut usize,
            deepest: &mut usize,
        ) {
            let TransientNode::Index(index) = node else {
                return;
            };
            *deepest = (*deepest).max(depth + 1);
            let mut out = Vec::new();
            index
                .novelty
                .collect_winners_in_range::<ScanKey>(
                    std::ops::Bound::Unbounded,
                    std::ops::Bound::Unbounded,
                    &mut out,
                )
                .expect("novelty decodes");
            *total += out.len();
            for op in out {
                seen.entry(op.key).or_default().insert(depth);
            }
            for child in &index.children {
                if let crate::Node::Transient(child) = child {
                    walk(child, depth + 1, seen, total, deepest);
                }
            }
        }
        let mut seen = BTreeMap::new();
        let mut total = 0;
        let mut deepest = 0;
        walk(node, 0, &mut seen, &mut total, &mut deepest);
        (
            seen.values().filter(|depths| depths.len() > 1).count(),
            total,
            deepest,
        )
    }

    #[derive(Clone, Copy, Debug)]
    enum ScanOp {
        Put(u32, u32),
        Del(u32),
    }

    async fn apply_scan_ops(
        tree: &TestTree,
        ops: &[ScanOp],
        storage: &Blocks,
    ) -> Result<TransientTree<ScanKey, Vec<u8>>> {
        let mut edit = tree.clone().edit();
        for op in ops {
            edit = match *op {
                ScanOp::Put(k, v) => {
                    edit.insert(scan_key(k), format!("t{v}").into_bytes(), storage)
                        .await?
                }
                ScanOp::Del(k) => edit.delete(&scan_key(k), storage).await?,
            };
        }
        Ok(edit)
    }

    /// Buffered writes spread over several levels (small op buffers
    /// with cascades, several persist/reopen rounds so sealed buffers sit in
    /// persistent subtrees too), then transient edits on top that hit buffered
    /// keys (insert over a buffered delete, delete over a buffered insert,
    /// overwrite of a buffered overwrite). The transient scan, the transient
    /// `get`, the persisted scan and the hitchhiker scan are each compared with a
    /// model over ranges whose ends fall on, between and around buffered and
    /// stored keys, including empty and point ranges.
    #[dialog_common::test]
    async fn it_scans_like_a_model_across_novelty_shapes() -> Result<()> {
        use std::collections::{BTreeMap, BTreeSet};
        use std::ops::Bound;

        let mut storage = Blocks::new();
        let mut multi_level_seen = 0usize;
        let mut spine_ops_seen = 0usize;
        let mut checked_ranges = 0usize;
        let mut max_depth = 0usize;

        let base_keys: Vec<u32> = (0..SCAN_BASE_KEYS).map(|i| 1_000 + i * 10).collect();
        let mut edit =
            TestTree::empty_with_manifest(crate::helpers::test_subject(), scan_manifest()).edit();
        for &k in &base_keys {
            edit = edit
                .insert(scan_key(k), format!("s{k}").into_bytes(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let base_tree = edit.persist(&mut delta)?;
        flush_into(&mut delta, &mut storage).await?;

        for seed in 0..24u64 {
            let mut rng = Rng::new(seed + 1000);
            let mut tree = base_tree.clone();

            let mut model: BTreeMap<ScanKey, Vec<u8>> = base_keys
                .iter()
                .map(|&k| (scan_key(k), format!("s{k}").into_bytes()))
                .collect();
            let mut touched: BTreeSet<u32> = BTreeSet::new();
            let mut version = 0u32;

            let hot = |rng: &mut Rng| -> u32 {
                match rng.next_u32() % 10 {
                    0..=4 => 3_000 + rng.next_u32() % 60,
                    5 | 6 => base_keys[(rng.next_u32() as usize) % base_keys.len()],
                    7 => rng.next_u32() % 1_000,
                    8 => SCAN_ABOVE + rng.next_u32() % 500,
                    _ => 3_000 + rng.next_u32() % 60,
                }
            };

            for round in 0..3 {
                let buf = [4usize, 8, 16, 1_000][(rng.next_u32() % 4) as usize];
                let deferred = rng.next_u32().is_multiple_of(2);
                let mut hh = crate::HitchhikerTree::open(&tree).with_op_buf_size(buf);
                for _ in 0..(20 + rng.next_u32() % 100) {
                    let k = hot(&mut rng);
                    touched.insert(k);
                    version += 1;
                    if rng.next_u32().is_multiple_of(3) {
                        hh = if deferred {
                            hh.delete_deferred(scan_key(k), &storage).await?
                        } else {
                            hh.delete(scan_key(k), &storage).await?
                        };
                        model.remove(&scan_key(k));
                    } else {
                        let value = format!("b{round}-{version}").into_bytes();
                        hh = if deferred {
                            hh.insert_deferred(scan_key(k), value.clone(), &storage)
                                .await?
                        } else {
                            hh.insert(scan_key(k), value.clone(), &storage).await?
                        };
                        model.insert(scan_key(k), value);
                    }
                }
                // The live hitchhiker's scan agrees with the model too.
                let all =
                    scan_hitchhiker(&hh, (Bound::Unbounded, Bound::Unbounded), &storage).await?;
                let expected: ScanEntries = model.iter().map(|(k, v)| (*k, v.clone())).collect();
                assert!(
                    all == expected,
                    "seed {seed} round {round}: hitchhiker scan"
                );
                let mut delta = Delta::zero();
                let root = hh.persist(&mut delta)?;
                flush_into(&mut delta, &mut storage).await?;
                tree = TestTree::at(crate::helpers::test_subject(), root);
            }

            // Transient edits on top, mostly on keys with buffered writes.
            let touched_list: Vec<u32> = touched.iter().copied().collect();
            let mut ops = Vec::new();
            for _ in 0..(1 + rng.next_u32() % 12) {
                let k = if rng.next_u32().is_multiple_of(4) {
                    hot(&mut rng)
                } else {
                    touched_list[(rng.next_u32() as usize) % touched_list.len()]
                };
                version += 1;
                if rng.next_u32().is_multiple_of(2) {
                    ops.push(ScanOp::Del(k));
                    model.remove(&scan_key(k));
                } else {
                    ops.push(ScanOp::Put(k, version));
                    model.insert(scan_key(k), format!("t{version}").into_bytes());
                }
                touched.insert(k);
            }
            let transient = apply_scan_ops(&tree, &ops, &storage).await?;
            if let TransientRoot::Loaded(node) = &transient.root {
                let (multi, total, deepest) = spine_novelty(node);
                max_depth = max_depth.max(deepest);
                multi_level_seen += multi;
                spine_ops_seen += total;
            }
            let mut delta = Delta::zero();
            let persisted = apply_scan_ops(&tree, &ops, &storage)
                .await?
                .persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;

            // Candidate range ends: every touched key, its neighbours, stored
            // keys around them, the extremes.
            let mut ends: Vec<u32> = vec![
                0,
                1,
                999,
                1_000,
                1_000 + (SCAN_BASE_KEYS - 1) * 10,
                1_001 + (SCAN_BASE_KEYS - 1) * 10,
                SCAN_ABOVE + 600,
                u32::MAX,
            ];
            for &k in &touched {
                ends.extend([k.saturating_sub(1), k, k.saturating_add(1)]);
            }
            ends.sort_unstable();
            ends.dedup();
            let mut ranges: Vec<ScanBounds> = vec![(Bound::Unbounded, Bound::Unbounded)];
            for &k in &touched {
                // A range wholly inside novelty (a point), and an empty one.
                ranges.push((Bound::Included(scan_key(k)), Bound::Included(scan_key(k))));
                ranges.push((Bound::Excluded(scan_key(k)), Bound::Excluded(scan_key(k))));
                ranges.push((Bound::Included(scan_key(k)), Bound::Excluded(scan_key(k))));
            }
            for _ in 0..150 {
                let a = ends[(rng.next_u32() as usize) % ends.len()];
                let b = ends[(rng.next_u32() as usize) % ends.len()];
                let (a, b) = if a <= b { (a, b) } else { (b, a) };
                let lo = match rng.next_u32() % 3 {
                    0 => Bound::Included(scan_key(a)),
                    1 => Bound::Excluded(scan_key(a)),
                    _ => Bound::Unbounded,
                };
                let hi = match rng.next_u32() % 3 {
                    0 => Bound::Included(scan_key(b)),
                    1 => Bound::Excluded(scan_key(b)),
                    _ => Bound::Unbounded,
                };
                if matches!((&lo, &hi), (Bound::Excluded(x), Bound::Excluded(y)) if x == y) {
                    continue;
                }
                ranges.push((lo, hi));
            }

            for range in ranges {
                checked_ranges += 1;
                let expected: ScanEntries = model
                    .iter()
                    .filter(|(k, _)| std::ops::RangeBounds::contains(&range, *k))
                    .map(|(k, v)| (*k, v.clone()))
                    .collect();
                let from_persisted = scan_persisted(&persisted, range, &storage).await?;
                assert!(
                    from_persisted == expected,
                    "seed {seed}: persisted scan of {range:?} disagrees with the model"
                );
                let from_transient = scan_transient(&transient, range, &storage).await?;
                assert!(
                    from_transient == expected,
                    "seed {seed}: transient scan of {range:?} disagrees with the model: got {:?} want {:?}",
                    from_transient
                        .iter()
                        .map(|(k, v)| (
                            u32::from_be_bytes(*k),
                            String::from_utf8_lossy(v).to_string()
                        ))
                        .collect::<Vec<_>>(),
                    expected
                        .iter()
                        .map(|(k, v)| (
                            u32::from_be_bytes(*k),
                            String::from_utf8_lossy(v).to_string()
                        ))
                        .collect::<Vec<_>>(),
                );
            }
            for &k in ends.iter() {
                assert_eq!(
                    transient.get(&scan_key(k), &storage).await?,
                    model.get(&scan_key(k)).cloned(),
                    "seed {seed}: transient get {k}"
                );
            }
        }

        eprintln!(
            "loaded index depth {max_depth}, {checked_ranges} ranges, {spine_ops_seen} buffered ops on loaded spines, {multi_level_seen} keys buffered at more than one loaded level"
        );
        assert!(spine_ops_seen > 0, "no buffered op reached a loaded spine");
        assert!(
            multi_level_seen > 0,
            "no key was buffered at two loaded levels"
        );
        Ok(())
    }

    /// A key buffered at the root with a newer value or a retraction over
    /// what the tree stores or flushed for it, with a transient edit that
    /// loads the path: the scan answers the buffered op, as `get` does.
    /// Precedence between ops buffered at two levels is pinned by
    /// `it_scans_like_a_model_across_novelty_shapes`.
    #[dialog_common::test]
    async fn it_scans_a_buffered_op_over_the_stored_value_of_its_key() -> Result<()> {
        use std::ops::Bound;

        let mut storage = Blocks::new();
        let base_keys: Vec<u32> = (0..SCAN_BASE_KEYS).map(|i| 1_000 + i * 10).collect();
        let mut edit =
            TestTree::empty_with_manifest(crate::helpers::test_subject(), scan_manifest()).edit();
        for &k in &base_keys {
            edit = edit
                .insert(scan_key(k), format!("s{k}").into_bytes(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let base = edit.persist(&mut delta)?;
        flush_into(&mut delta, &mut storage).await?;

        for newer_is_delete in [false, true] {
            let target = 3_005u32;
            // Old op, then enough neighbours to cascade it down, all small buffers.
            let mut hh = crate::HitchhikerTree::open(&base).with_op_buf_size(4);
            hh = hh
                .insert(scan_key(target), b"old".to_vec(), &storage)
                .await?;
            for k in 3_001..3_040u32 {
                if k != target {
                    hh = hh.insert(scan_key(k), b"n".to_vec(), &storage).await?;
                }
            }
            let mut delta = Delta::zero();
            let root = hh.persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;
            // Newer op on the same key, left at the root of a large buffer.
            let mut hh =
                crate::HitchhikerTree::open(&TestTree::at(crate::helpers::test_subject(), root))
                    .with_op_buf_size(10_000);
            hh = if newer_is_delete {
                hh.delete(scan_key(target), &storage).await?
            } else {
                hh.insert(scan_key(target), b"new".to_vec(), &storage)
                    .await?
            };
            let mut delta = Delta::zero();
            let root = hh.persist(&mut delta)?;
            flush_into(&mut delta, &mut storage).await?;
            let tree = TestTree::at(crate::helpers::test_subject(), root);

            // Load the path with an edit to a neighbour.
            let transient = tree
                .clone()
                .edit()
                .insert(scan_key(3_006), b"t".to_vec(), &storage)
                .await?;
            let (multi, total, deepest) = match &transient.root {
                TransientRoot::Loaded(node) => spine_novelty(node),
                _ => (0, 0, 0),
            };
            let want = if newer_is_delete {
                None
            } else {
                Some(b"new".to_vec())
            };
            assert_eq!(transient.get(&scan_key(target), &storage).await?, want);
            let point = (
                Bound::Included(scan_key(target)),
                Bound::Included(scan_key(target)),
            );
            let scanned = scan_transient(&transient, point, &storage).await?;
            let persisted_scan = scan_persisted(&tree, point, &storage).await?;
            let want_scan: ScanEntries =
                want.iter().map(|v| (scan_key(target), v.clone())).collect();
            eprintln!(
                "root-most (delete={newer_is_delete}): depth {deepest}, spine ops {total}, multi-level keys {multi}, scan {scanned:?}"
            );
            assert_eq!(persisted_scan, want_scan, "persisted scan");
            assert_eq!(scanned, want_scan, "transient scan");
        }
        Ok(())
    }

    /// A distribution that pins the tree's leftmost separator at key 100 while
    /// the tree holds keys below it: the shape a hand-built (peer) tree with a
    /// non-empty leftmost separator has. Every other seam is the production rule.
    #[derive(Clone, Debug, Default)]
    struct FixedLeftDistribution;

    impl crate::Distribution for FixedLeftDistribution {
        fn rank(key: crate::Hashed<'_>, manifest: &crate::Manifest) -> crate::Rank {
            <crate::Geometric as crate::Distribution>::rank(key, manifest)
        }
        fn seam_rank(separator: crate::Hashed<'_>, manifest: &crate::Manifest) -> crate::Rank {
            <crate::Geometric as crate::Distribution>::seam_rank(separator, manifest)
        }
        fn reseparate(min: &[u8], floor: &[u8]) -> Vec<u8> {
            if floor.is_empty() {
                scan_key(100).to_vec()
            } else if min < floor {
                floor.to_vec()
            } else {
                crate::distribution::raise_to_floor(min, floor)
            }
        }
    }

    /// Keys stored under a non-empty leftmost separator.
    /// `get` and the persisted scan find them (the walker treats the first child
    /// as open below); a transient scan over an edited tree must too.
    #[dialog_common::test]
    async fn it_scans_keys_under_a_nonempty_leftmost_separator() -> Result<()> {
        use futures_util::StreamExt;
        use std::ops::Bound;

        let mut storage = Blocks::new();
        let keys: Vec<u32> = (0..3_000).map(|i| 50 + i * 10).collect();
        let mut edit =
            PersistentTree::<ScanKey, Vec<u8>, FixedLeftDistribution>::empty_with_manifest(
                crate::helpers::test_subject(),
                scan_manifest(),
            )
            .edit();
        for &k in &keys {
            edit = edit
                .insert(scan_key(k), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        flush_into(&mut delta, &mut storage).await?;

        let transient = tree
            .clone()
            .edit()
            .insert(scan_key(55), b"t".to_vec(), &storage)
            .await?;
        let TransientRoot::Loaded(node) = &transient.root else {
            panic!("an edit loads the root")
        };
        eprintln!("leftmost separator {:?}", node.edge()?.as_slice());

        let range: ScanBounds = (Bound::Unbounded, Bound::Included(scan_key(70)));
        let mut got = Vec::new();
        {
            let stream = transient.stream_range(range, &storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = stream.next().await {
                got.push(u32::from_be_bytes(entry?.key));
            }
        }
        let mut persisted = Vec::new();
        {
            let stream = tree.stream_range(range, &storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = stream.next().await {
                persisted.push(u32::from_be_bytes(entry?.key));
            }
        }
        let gets = (
            transient.get(&scan_key(50), &storage).await?.is_some(),
            transient.get(&scan_key(55), &storage).await?.is_some(),
        );
        eprintln!(
            "transient scan {got:?}, persisted scan {persisted:?}, transient get(50, 55) {gets:?}"
        );
        // The hitchhiker's own scan over a loaded spine, with a buffered write
        // under the separator one level down.
        let mut hh = crate::HitchhikerTree::open(&tree).with_op_buf_size(1);
        hh = hh.insert(scan_key(57), b"h".to_vec(), &storage).await?;
        hh = hh.insert(scan_key(58), b"h".to_vec(), &storage).await?;
        hh = hh.insert(scan_key(59), b"h".to_vec(), &storage).await?;
        let mut from_hh = Vec::new();
        {
            let stream = hh.stream_range(range, &storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = stream.next().await {
                from_hh.push(u32::from_be_bytes(entry?.key));
            }
        }
        eprintln!("hitchhiker scan {from_hh:?}");
        assert_eq!(persisted, vec![50, 60, 70]);
        assert_eq!(gets, (true, true));
        assert_eq!(from_hh, vec![50, 57, 58, 59, 60, 70]);
        assert_eq!(got, vec![50, 55, 60, 70]);
        Ok(())
    }
}

#[cfg(test)]
mod buffer_edit_interaction_tests {
    #![allow(unexpected_cfgs)]

    use crate::helpers::Blocks;
    use anyhow::Result;
    use dialog_common::Blake3Hash;

    use crate::helpers::{
        DistributionSimulator, SpecKey, TestStorage as SpecStorage, encode_key, test_storage,
    };
    use crate::{
        Change, Delta, Entry, Hashed, HitchhikerTree, NodeBody, NoveltyEntry, NoveltyOp,
        PersistentNode, PersistentTree, Piece, TransientTree, tree_spec,
    };

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    type Store = Blocks;
    type Tree = PersistentTree<[u8; 4], Vec<u8>>;

    async fn settle<K, V>(
        delta: &mut Delta<Blake3Hash, PersistentNode<K, V>>,
        storage: &mut Store,
    ) -> Result<()> {
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(())
    }

    /// A segment target small enough that a few hundred tiny entries branch
    /// into several leaves under an index root. The buffer-fusion tests need a
    /// real boundary key between leaves; the shipped ~64 KiB default packs
    /// these key sets into a single leaf, leaving no boundary to fuse across.
    /// Pinned into the base so every `HitchhikerTree::open` and `edit` over
    /// it adopts it, keeping the tests
    /// default-agnostic (byte pacing off would recover the old geometric coin,
    /// but a small non-zero target keeps the leaves small without the coin's
    /// large-fanout variance).
    fn paced_manifest() -> crate::Manifest {
        crate::Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..crate::Manifest::default()
        }
    }

    /// Builds a branching base by inserting `keys` (big-endian, one-byte
    /// values) one at a time under [`paced_manifest`], flushing after each.
    async fn paced_base(keys: std::ops::Range<u32>, storage: &mut Store) -> Result<Tree> {
        let manifest = paced_manifest();
        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in keys {
            let edit = match base.stored_root() {
                Some(root) => TransientTree::with_manifest(
                    crate::helpers::test_subject(),
                    root.clone(),
                    manifest.clone(),
                ),
                None => TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                ),
            };
            base = edit
                .insert(i.to_be_bytes(), vec![i as u8], storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, storage).await?;
        }
        Ok(base)
    }

    /// Buffering a retract of a BOUNDARY key must produce the same tree as
    /// retracting it canonically.
    ///
    /// A boundary key terminates its leaf, so removing it forces that leaf to
    /// fuse with the right-adjacent one. The canonical delete path detects this
    /// and re-shapes; a buffered retract defers the delete, so the fuse has to
    /// happen when the op finally reaches the leaf. If it does not, the tree
    /// keeps a shape no canonical build would produce, and two replicas holding
    /// the same facts disagree on their roots.
    #[dialog_common::test]
    async fn it_fuses_leaves_when_a_buffered_retract_removes_a_boundary() -> Result<()> {
        let mut storage: Store = Blocks::new();

        // Build a branching tree and find a real boundary key: one that
        // terminates a leaf.
        let base = paced_base(0..600u32, &mut storage).await?;

        // Discover a boundary: walk the root's links; each link's upper_bound is
        // the last key of that child, i.e. a boundary key.
        let boundary = {
            use crate::{NodeBody, PersistentNode};
            let bytes = storage.get(base.root()).unwrap();
            let node: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(bytes)?;
            match node.body() {
                NodeBody::Index(index) => {
                    // Separators are lower bounds, so the second child's
                    // separator IS the boundary key that ends the first child.
                    let separator = index.separator(1)?;
                    <[u8; 4]>::try_from(separator.as_slice())
                        .expect("separator is a whole four-byte key")
                }
                NodeBody::Segment(_) => panic!("expected an index root"),
            }
        };

        // Canonical: delete the boundary through the edit path.
        let mut delta = Delta::zero();
        let canonical = base
            .edit()
            .delete(&boundary, &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;

        // Buffered: retract the same boundary, then canonicalize so the op
        // reaches the leaf and any fuse must happen.
        let buffered = HitchhikerTree::open(&base)
            .with_op_buf_size(1_000_000)
            .delete(boundary, &storage)
            .await?;
        let mut delta = Delta::zero();
        let flushed = buffered.canonicalize(&storage, &mut delta).await?;
        settle(&mut delta, &mut storage).await?;

        assert_eq!(
            flushed.root(),
            canonical.root(),
            "a buffered boundary retract must fuse leaves like the canonical delete"
        );
        Ok(())
    }

    /// The same boundary fuse, but reached by OVERFLOW rather than an explicit
    /// canonicalize: a small buffer makes the retract cascade to the leaf as a
    /// side effect of later writes. The resulting tree must still match a
    /// canonical build of the surviving fact set.
    #[dialog_common::test]
    async fn it_fuses_leaves_when_an_overflowing_retract_removes_a_boundary() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let base = paced_base(0..600u32, &mut storage).await?;

        let boundary = {
            use crate::{NodeBody, PersistentNode};
            let bytes = storage.get(base.root()).unwrap();
            let node: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(bytes)?;
            match node.body() {
                NodeBody::Index(index) => {
                    // Separators are lower bounds, so the second child's
                    // separator IS the boundary key that ends the first child.
                    let separator = index.separator(1)?;
                    <[u8; 4]>::try_from(separator.as_slice())
                        .expect("separator is a whole four-byte key")
                }
                NodeBody::Segment(_) => panic!("expected an index root"),
            }
        };

        // Reference: the same fact set built canonically (boundary deleted, plus
        // the extra keys the buffered run writes).
        let extras: Vec<u32> = (700..716).collect();
        let mut canonical = base.clone();
        let mut delta = Delta::zero();
        canonical = canonical
            .edit()
            .delete(&boundary, &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        for key in &extras {
            canonical = canonical
                .edit()
                .insert(key.to_be_bytes(), vec![9], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // Buffered: tiny buffer, so the retract cascades on overflow.
        let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(4);
        buffered = buffered.delete(boundary, &storage).await?;
        for key in &extras {
            buffered = buffered
                .insert(key.to_be_bytes(), vec![9], &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let flushed = buffered.canonicalize(&storage, &mut delta).await?;
        settle(&mut delta, &mut storage).await?;

        assert_eq!(
            flushed.root(),
            canonical.root(),
            "an overflow-cascaded boundary retract must fuse leaves like the canonical delete"
        );
        Ok(())
    }

    /// Buffered inserts that create new boundaries must split leaves exactly as
    /// canonical inserts do.
    ///
    /// A key's rank decides whether it terminates a leaf, so an insert can split
    /// a node. Deferring that insert through a buffer must not defer the split
    /// away: once the op reaches the leaf, the shape must match a canonical
    /// build, or two replicas with the same facts hold different roots.
    ///
    /// Sweeps seeds so the random keys actually hit boundary ranks.
    #[dialog_common::test]
    async fn it_splits_leaves_like_canonical_for_buffered_inserts() -> Result<()> {
        for seed in 0..25u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut storage: Store = Blocks::new();

            let base_keys: Vec<u32> = (0..400).map(|_| next() % 100_000).collect();
            let mut base = Tree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for key in &base_keys {
                base = base
                    .edit()
                    .insert(key.to_be_bytes(), vec![1], &storage)
                    .await?
                    .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
            }

            // A mix of inserts and retracts, including keys already present, so
            // both splits and fuses are exercised.
            let ops: Vec<(bool, u32)> = (0..40)
                .map(|_| {
                    let insert = !next().is_multiple_of(3);
                    let key = if next().is_multiple_of(2) {
                        base_keys[(next() as usize) % base_keys.len()]
                    } else {
                        next() % 100_000
                    };
                    (insert, key)
                })
                .collect();

            let mut canonical = base.clone();
            let mut delta = Delta::zero();
            for (insert, key) in &ops {
                canonical = if *insert {
                    canonical
                        .edit()
                        .insert(key.to_be_bytes(), vec![2], &storage)
                        .await?
                        .persist(&mut delta)?
                } else {
                    canonical
                        .edit()
                        .delete(&key.to_be_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?
                };
                settle(&mut delta, &mut storage).await?;
            }

            // Same ops through buffers, at two cascade depths.
            for op_buf in [4usize, 1_000_000] {
                let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(op_buf);
                for (insert, key) in &ops {
                    buffered = if *insert {
                        buffered
                            .insert(key.to_be_bytes(), vec![2], &storage)
                            .await?
                    } else {
                        buffered.delete(key.to_be_bytes(), &storage).await?
                    };
                }
                let mut delta = Delta::zero();
                let flushed = buffered.canonicalize(&storage, &mut delta).await?;
                settle(&mut delta, &mut storage).await?;

                assert_eq!(
                    flushed.root(),
                    canonical.root(),
                    "seed {seed}, op_buf {op_buf}: buffered writes must reshape like canonical ones"
                );
            }
        }
        Ok(())
    }

    /// Stitching pieces of buffered trees must preserve their buffered ops.
    ///
    /// `stitch` assembles a tree from whole subtree ranges, which is how the
    /// graft merge adopts a side's content without walking it. Those subtrees
    /// can carry buffered ops, and dropping them loses writes: the graft path
    /// reports the adopted bulk as missing.
    #[dialog_common::test]
    async fn it_preserves_buffered_ops_through_stitch() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..400u32 {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // A buffered write held at the root, plus one flushed for contrast.
        let buffered_key = 900u32.to_be_bytes();
        let buffered_tree = {
            let tree = HitchhikerTree::open(&base)
                .with_op_buf_size(1_000_000)
                .insert(buffered_key, vec![42], &storage)
                .await?;
            let mut delta = Delta::zero();
            let root = tree.persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
            Tree::at(crate::helpers::test_subject(), root)
        };
        assert_eq!(
            buffered_tree.get(&buffered_key, &storage).await?,
            Some(vec![42]),
            "precondition: the buffered write reads back before stitching"
        );

        // Stitch the whole tree as a single range piece: the result must hold
        // exactly what the source held.
        let mut delta = Delta::zero();
        let stitched = TransientTree::<[u8; 4], Vec<u8>>::stitch(
            &crate::helpers::test_subject(),
            vec![Piece::Range {
                source: &buffered_tree,
                range: [0u8; 4]..=[0xFFu8; 4],
            }],
            &storage,
        )
        .await?
        .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;

        assert_eq!(
            stitched.get(&buffered_key, &storage).await?,
            Some(vec![42]),
            "a stitched piece must keep the buffered ops its source held"
        );
        Ok(())
    }

    /// The case the graft merge actually exercises: stitching PARTIAL ranges,
    /// which go through `carve` and rebuild the trimmed spine. A whole-range
    /// piece short-circuits to the source root, so only partial ranges test
    /// whether carving preserves buffered ops.
    #[dialog_common::test]
    async fn it_preserves_buffered_ops_through_partial_stitch() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..400u32 {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // Buffered writes inside the range that will be carved.
        let low = 100u32;
        let high = 300u32;
        let buffered_keys = [150u32, 200, 250];
        let buffered_tree = {
            let mut tree = HitchhikerTree::open(&base).with_op_buf_size(1_000_000);
            for key in buffered_keys {
                tree = tree.insert(key.to_be_bytes(), vec![42], &storage).await?;
            }
            let mut delta = Delta::zero();
            let root = tree.persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
            Tree::at(crate::helpers::test_subject(), root)
        };

        // Carve the middle out: a partial range, so the spine is rebuilt.
        let mut delta = Delta::zero();
        let stitched = TransientTree::<[u8; 4], Vec<u8>>::stitch(
            &crate::helpers::test_subject(),
            vec![Piece::Range {
                source: &buffered_tree,
                range: low.to_be_bytes()..=high.to_be_bytes(),
            }],
            &storage,
        )
        .await?
        .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;

        for key in buffered_keys {
            assert_eq!(
                stitched.get(&key.to_be_bytes(), &storage).await?,
                Some(vec![42]),
                "a carved piece must keep the buffered op at {key}"
            );
        }
        Ok(())
    }

    /// A carve must keep buffered ops for keys ABOVE the stored upper bound of
    /// the subtree holding them.
    ///
    /// `upper_bound` describes stored content only, but `child_for` clamps: a
    /// buffered write for a key past the last child's bound lands in that
    /// child's buffer. If the trim decides which children to drop from stored
    /// bounds alone, it discards children whose buffers hold in-range keys, and
    /// the carved piece silently loses those writes.
    #[dialog_common::test]
    async fn it_preserves_buffered_ops_above_the_stored_bound_through_carve() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..400u32 {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // Buffered writes for keys past everything the tree stores.
        let buffered_keys = [10_000u32, 20_000, 30_000];
        let buffered_tree = {
            let mut tree = HitchhikerTree::open(&base).with_op_buf_size(1_000_000);
            for key in buffered_keys {
                tree = tree.insert(key.to_be_bytes(), vec![42], &storage).await?;
            }
            let mut delta = Delta::zero();
            let root = tree.persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
            Tree::at(crate::helpers::test_subject(), root)
        };
        for key in buffered_keys {
            assert_eq!(
                buffered_tree.get(&key.to_be_bytes(), &storage).await?,
                Some(vec![42]),
                "precondition: the buffered write at {key} reads back before carving"
            );
        }

        // Carve a partial range whose start is inside the stored content and
        // whose end reaches past it, so the buffered keys are in range.
        let mut delta = Delta::zero();
        let stitched = TransientTree::<[u8; 4], Vec<u8>>::stitch(
            &crate::helpers::test_subject(),
            vec![Piece::Range {
                source: &buffered_tree,
                range: 200u32.to_be_bytes()..=[0xFFu8; 4],
            }],
            &storage,
        )
        .await?
        .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;

        for key in buffered_keys {
            assert_eq!(
                stitched.get(&key.to_be_bytes(), &storage).await?,
                Some(vec![42]),
                "a carve must keep the buffered op at {key}, above the stored bound"
            );
        }
        Ok(())
    }

    /// Stitching pieces from buffered sources must preserve every op in range,
    /// across many key layouts and both cascade depths.
    ///
    /// The graft merge assembles a tree from several `Piece::Range`s taken from
    /// two buffered sides, so ops can sit at any level of any piece. Single
    /// hand-written cases miss layout-dependent losses; this sweeps seeds and
    /// compares the stitched result against the same content built canonically.
    #[dialog_common::test]
    async fn it_preserves_buffered_ops_across_stitched_pieces() -> Result<()> {
        for seed in 0..30u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut storage: Store = Blocks::new();

            let base_keys: Vec<u32> = (0..500).map(|_| next() % 50_000).collect();
            let mut base = Tree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for key in &base_keys {
                base = base
                    .edit()
                    .insert(key.to_be_bytes(), vec![1], &storage)
                    .await?
                    .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
            }

            for op_buf in [4usize, 1_000_000] {
                // Buffered writes scattered across the key space.
                let writes: Vec<u32> = (0..24).map(|_| next() % 50_000).collect();
                let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(op_buf);
                for key in &writes {
                    buffered = buffered
                        .insert(key.to_be_bytes(), vec![9], &storage)
                        .await?;
                }
                let mut delta = Delta::zero();
                let root = buffered.persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
                let source = Tree::at(crate::helpers::test_subject(), root);

                // Split the key space into three adjacent pieces and stitch them
                // back together: the result must equal the source exactly.
                let cut_a = (16_000u32).to_be_bytes();
                let cut_b = (33_000u32).to_be_bytes();
                let mut delta = Delta::zero();
                let stitched = TransientTree::<[u8; 4], Vec<u8>>::stitch(
                    &crate::helpers::test_subject(),
                    vec![
                        Piece::Range {
                            source: &source,
                            range: [0u8; 4]..=cut_a,
                        },
                        Piece::Range {
                            source: &source,
                            range: next_key(cut_a)..=cut_b,
                        },
                        Piece::Range {
                            source: &source,
                            range: next_key(cut_b)..=[0xFFu8; 4],
                        },
                    ],
                    &storage,
                )
                .await?
                .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;

                // Every buffered write must read back through the stitched tree.
                for key in &writes {
                    assert_eq!(
                        stitched.get(&key.to_be_bytes(), &storage).await?,
                        Some(vec![9]),
                        "seed {seed}, op_buf {op_buf}: stitched pieces lost the write at {key}"
                    );
                }
                // And every base key not overwritten must survive.
                for key in &base_keys {
                    if writes.contains(key) {
                        continue;
                    }
                    assert_eq!(
                        stitched.get(&key.to_be_bytes(), &storage).await?,
                        Some(vec![1]),
                        "seed {seed}, op_buf {op_buf}: stitched pieces lost base key {key}"
                    );
                }
            }
        }
        Ok(())
    }

    /// The immediate successor of a fixed-width key, for building adjacent
    /// half-open ranges out of inclusive ones.
    fn next_key(mut key: [u8; 4]) -> [u8; 4] {
        for byte in key.iter_mut().rev() {
            if *byte == 0xFF {
                *byte = 0;
            } else {
                *byte += 1;
                break;
            }
        }
        key
    }

    /// Integrating a differential into a buffered tree must land the same
    /// content as integrating into its canonical form.
    ///
    /// `integrate` is how a merge applies screened changes, and it resolves
    /// each change against the batch's own in-flight state (via `get`). With
    /// buffering that state includes ops at any level, so a mis-resolution
    /// silently drops or resurrects facts during a pull.
    #[dialog_common::test]
    async fn it_integrates_into_buffered_like_canonical() -> Result<()> {
        for seed in 0..30u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut storage: Store = Blocks::new();

            let base_keys: Vec<u32> = (0..400).map(|_| next() % 40_000).collect();
            let mut base = Tree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for key in &base_keys {
                base = base
                    .edit()
                    .insert(key.to_be_bytes(), vec![1], &storage)
                    .await?
                    .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
            }

            // Buffered writes, then a differential integrated on top.
            let writes: Vec<u32> = (0..20).map(|_| next() % 40_000).collect();
            let changes: Vec<u32> = (0..20).map(|_| next() % 40_000).collect();

            for op_buf in [4usize, 1_000_000] {
                let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(op_buf);
                for key in &writes {
                    buffered = buffered
                        .insert(key.to_be_bytes(), vec![9], &storage)
                        .await?;
                }
                let mut delta = Delta::zero();
                let root = buffered.persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
                let buffered_tree = Tree::at(crate::helpers::test_subject(), root);

                // The canonical counterpart of the same content.
                let mut flushed = HitchhikerTree::open(&base).with_op_buf_size(op_buf);
                for key in &writes {
                    flushed = flushed.insert(key.to_be_bytes(), vec![9], &storage).await?;
                }
                let mut delta = Delta::zero();
                let canonical_tree = flushed.canonicalize(&storage, &mut delta).await?;
                settle(&mut delta, &mut storage).await?;

                // Integrate the same change stream into both.
                let stream = || {
                    futures_util::stream::iter(
                        changes
                            .iter()
                            .map(|key| Ok(Change::Add(Entry::new(key.to_be_bytes(), vec![7])))),
                    )
                };

                let mut delta = Delta::zero();
                let into_buffered = buffered_tree
                    .edit()
                    .integrate(stream(), &storage)
                    .await?
                    .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;

                let mut delta = Delta::zero();
                let into_canonical = canonical_tree
                    .edit()
                    .integrate(stream(), &storage)
                    .await?
                    .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;

                // Compare content key by key over everything touched.
                let mut probes: Vec<u32> = base_keys.clone();
                probes.extend(writes.iter().copied());
                probes.extend(changes.iter().copied());
                probes.sort_unstable();
                probes.dedup();
                for key in probes {
                    let left = into_buffered.get(&key.to_be_bytes(), &storage).await?;
                    let right = into_canonical.get(&key.to_be_bytes(), &storage).await?;
                    assert_eq!(
                        left, right,
                        "seed {seed}, op_buf {op_buf}: integrate disagreed at key {key}"
                    );
                }
            }
        }
        Ok(())
    }

    /// Integrating must open the nodes its changes descend through
    /// concurrently, and must not read anything it would not have read.
    ///
    /// This is the shape behind the serial first sync (#492): a merge walks
    /// its tree in key order and reads each node it needs right where it
    /// needs it, so the reads go out one at a time with nothing else in
    /// flight. Routing is pure, so the nodes a run of pending changes will
    /// reach are known without reading anything, and can go in flight
    /// together.
    ///
    /// Run over the DEEP tree the paced manifest builds, which is the harder
    /// case: a flat wide tree offers a whole level of breadth at the root,
    /// while a narrow one has to gain its overlap by walking down. Both must
    /// work.
    ///
    /// The no-amplification half matters as much as the overlap: a
    /// read-ahead that guessed would look fast while pulling tree the merge
    /// never needed, quietly destroying partial replication.
    /// The opening pass is a continuation queue: a path takes its next
    /// step the moment its own read lands, so under a connection cap a
    /// path's next node is requested while other paths'
    /// reads on the level above are still in flight. A level-by-level
    /// pass drained a level before re-following any path, each drain a
    /// round trip of idle transport while the slowest read of the level
    /// held every other path back.
    #[dialog_common::test]
    async fn it_opens_pending_nodes_without_level_barriers() -> Result<()> {
        // Two slots, like a browser holding few connections to a host:
        // the cap is what makes the opening's shape visible in the order
        // reads start and complete (see `ObservingBlocks::with_capacity`).
        // The base is a deep paced tree with a level wider than the cap: a
        // path's next step is only seen to overlap another path's read on
        // a level where some read is still waiting for a slot when the
        // first child is queued. A level no wider than the cap has all its
        // reads admitted together, and a level of one node has nothing to
        // overlap at all.
        let observing = crate::helpers::ObservingBlocks::with_capacity(2);
        let observed = observing.clone();
        let manifest = paced_manifest();
        let mut base = Tree::empty_with_manifest(crate::helpers::test_subject(), manifest);
        let mut delta = Delta::zero();
        for i in (0..2400u32).step_by(2) {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], &observed)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                observed.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }
        let levels = observing
            .levels_of::<[u8; 4], Vec<u8>>(base.root().clone())
            .await?;
        assert!(
            levels.iter().any(|level| level.len() > 2),
            "the fixture must have a level wider than the cap (widths {:?})",
            levels.iter().map(Vec::len).collect::<Vec<_>>()
        );

        let changes: Vec<u32> = (1..2400u32).step_by(14).collect();
        let stream = futures_util::stream::iter(
            changes
                .iter()
                .map(|key| Ok(Change::Add(Entry::new(key.to_be_bytes(), vec![9])))),
        );

        observing.reset();
        let mut delta = Delta::zero();
        // A cold node cache, so the descents must really read.
        let cold = crate::helpers::Holding::new(&observed);
        let merged: Tree = TransientTree::with_manifest(
            crate::helpers::test_subject(),
            base.root().clone(),
            paced_manifest(),
        )
        .integrate(stream, &cold)
        .await?
        .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            observed.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let overlapped = levels
            .windows(2)
            .filter(|pair| pair[0].len() > 1)
            .any(|pair| observing.requested_before_level_completed(&pair[0], &pair[1]));
        if !overlapped {
            // Which level each read belongs to, in event order: R requests,
            // C completes, so a level walk reads as runs of one level.
            let level_of = |hash: &Blake3Hash| {
                levels
                    .iter()
                    .position(|level| level.contains(hash))
                    .map(|at| at.to_string())
                    .unwrap_or_else(|| "?".to_string())
            };
            let trace: Vec<String> = observing
                .events()
                .iter()
                .map(|(hash, event)| {
                    let kind = match event {
                        crate::helpers::ReadEvent::Requested => "R",
                        crate::helpers::ReadEvent::Completed => "C",
                    };
                    format!("{}{kind}", level_of(hash))
                })
                .collect();
            panic!(
                "no path's next node was requested while the level above was still in \
                 flight: the opening waits for the slowest read of each level \
                 before any path takes its next step. widths {:?}, events {}",
                levels.iter().map(Vec::len).collect::<Vec<_>>(),
                trace.join(" ")
            );
        }
        for key in &changes {
            assert_eq!(
                merged.get(&key.to_be_bytes(), &observed).await?,
                Some(vec![9]),
                "integrate must apply the change at key {key}"
            );
        }
        Ok(())
    }

    /// A seeded device replaying its seed onto a persona it has never
    /// synced: thousands of changes in key order, over a tree whose
    /// leaves hold hundreds of entries each. A window of a fixed number
    /// of changes then lands in one or two leaves, so every window's
    /// opening pass names one or two nodes and the integration reads
    /// leaf after leaf, one dependent round trip each: the serial chain a
    /// sign-in's HAR shows between the head reads and the download's
    /// fan-out. The pass must look far enough ahead to name many nodes,
    /// so the chain is the tree's depth, not its leaf count.
    #[dialog_common::test]
    async fn it_opens_ahead_across_contiguous_changes() -> Result<()> {
        let observing = crate::helpers::ObservingBlocks::new();
        let observed = observing.clone();
        // Leaves of a few hundred entries: wider than a window of changes.
        let manifest = crate::Manifest {
            max_segment: 8192,
            frame_ceiling_factor: 0,
            ..crate::Manifest::default()
        };
        let mut base =
            TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest.clone());
        for i in (0..24_000u32).step_by(2) {
            base = base
                .insert(i.to_be_bytes(), vec![i as u8], &observed)
                .await?;
        }
        let mut delta = Delta::zero();
        let base: Tree = base.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            observed.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        let levels = observing
            .levels_of::<[u8; 4], Vec<u8>>(base.root().clone())
            .await?;
        let leaves = levels.last().map(Vec::len).unwrap_or(0);
        assert!(
            leaves >= 8,
            "the fixture needs many leaves for the chain to show; got {leaves}"
        );

        // The seed: every odd key, in order, none held by the base.
        let changes: Vec<u32> = (1..24_000u32).step_by(2).collect();
        let stream = futures_util::stream::iter(
            changes
                .iter()
                .map(|key| Ok(Change::Add(Entry::new(key.to_be_bytes(), vec![9])))),
        );

        observing.reset();
        let mut delta = Delta::zero();
        // A cold node cache, so the descents must really read.
        let cold = crate::helpers::Holding::new(&observed);
        let merged: Tree = TransientTree::with_manifest(
            crate::helpers::test_subject(),
            base.root().clone(),
            manifest,
        )
        .integrate(stream, &cold)
        .await?
        .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            observed.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let solo = observing.longest_solo_run();
        let depth = levels.len();
        assert!(
            solo <= depth + 1,
            "the integration read {solo} blocks one at a time over a tree {depth} deep \
             with {leaves} leaves: each window of changes opened one leaf's path and \
             waited for it before naming the next"
        );

        for key in changes.iter().step_by(97) {
            assert_eq!(
                merged.get(&key.to_be_bytes(), &observed).await?,
                Some(vec![9]),
                "integrate must apply the change at key {key}"
            );
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_opens_pending_nodes_concurrently() -> Result<()> {
        // Build the base on the observing backend itself; the counter is
        // reset before the integration, so only its reads are measured.
        let observing = crate::helpers::ObservingBlocks::new();
        let observed = observing.clone();
        let manifest = paced_manifest();
        let mut base = Tree::empty_with_manifest(crate::helpers::test_subject(), manifest);
        let mut delta = Delta::zero();
        for i in (0..1200u32).step_by(2) {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], &observed)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                observed.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // Changes spread across the key space, so they descend into many
        // different subtrees rather than all into one. They are keys the
        // base does NOT hold (600..), so each is an unambiguous insert:
        // a contested key would be resolved by value-hash last-write-wins,
        // which is not what this test is about.
        let changes: Vec<u32> = (1..1200u32).step_by(14).collect();
        let stream = futures_util::stream::iter(
            changes
                .iter()
                .map(|key| Ok(Change::Add(Entry::new(key.to_be_bytes(), vec![9])))),
        );

        // A cold node cache, so the descents must really read.
        observing.reset();
        let mut delta = Delta::zero();
        // A cold node cache, so the descents must really read.
        let cold = crate::helpers::Holding::new(&observed);
        let merged: Tree = TransientTree::with_manifest(
            crate::helpers::test_subject(),
            base.root().clone(),
            paced_manifest(),
        )
        .integrate(stream, &cold)
        .await?
        .persist(&mut delta)?;
        let peak = observing.peak_reads_in_flight();
        let log = observing.read_log();
        for (_, node) in delta.flush() {
            observed.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert!(
            peak > 1,
            "integrate must open the nodes it descends through together, \
             but only {peak} read was ever in flight -- one round trip per \
             node is the serial shape this fixes"
        );

        // Every change applied, in order, against the tree the earlier ones
        // left: the concurrency is in the FETCHING only.
        for key in &changes {
            assert_eq!(
                merged.get(&key.to_be_bytes(), &observed).await?,
                Some(vec![9]),
                "integrate must apply the change at key {key}"
            );
        }
        for i in (0..1200u32).step_by(2) {
            assert_eq!(
                merged.get(&i.to_be_bytes(), &observed).await?,
                Some(vec![i as u8]),
                "integrate must leave the base key {i} alone"
            );
        }

        // No amplification: opening ahead names only nodes a pending change
        // routes to and skips whatever the cache already holds, so no node
        // is read twice ...
        let distinct: std::collections::HashSet<_> = log.iter().collect();
        assert_eq!(
            log.len(),
            distinct.len(),
            "opening ahead must not re-read a node it already holds: \
             {} reads for {} distinct nodes",
            log.len(),
            distinct.len()
        );
        // ... and every one of them is a node that writing the same changes
        // into the leaves one at a time reads: a resolving lookup, then the
        // insert, run by hand over a fresh cache. The opening pass may move
        // reads earlier, never add one. The merge may read fewer, as what it
        // buffers reshapes no leaf.
        let mut serial: std::collections::HashSet<Blake3Hash> = std::collections::HashSet::new();
        observing.reset();
        let cold = crate::helpers::Holding::new(&observed);
        let mut tree: TransientTree<[u8; 4], Vec<u8>, crate::Geometric> =
            TransientTree::with_manifest(
                crate::helpers::test_subject(),
                base.root().clone(),
                paced_manifest(),
            );
        for key in &changes {
            assert_eq!(tree.get(&key.to_be_bytes(), &cold).await?, None);
            tree = tree.insert(key.to_be_bytes(), vec![9], &cold).await?;
        }
        serial.extend(observing.read_log());
        let strays: Vec<_> = log.iter().filter(|hash| !serial.contains(hash)).collect();
        assert!(
            strays.is_empty(),
            "opening ahead must read only nodes the one-at-a-time integration \
             reads, but {} of {} reads were not among them: a read-ahead that \
             guesses replicates tree the merge never needed",
            strays.len(),
            log.len()
        );
        Ok(())
    }

    /// Editing one key must not disturb ops buffered for OTHER keys.
    ///
    /// An edit descends and reshapes (splitting or regrouping nodes), and the
    /// nodes it dismantles may hold buffered ops for unrelated keys. Those ops
    /// must survive: only the edited key's own pending op is superseded.
    #[dialog_common::test]
    async fn it_keeps_sibling_buffered_ops_across_an_edit() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..400u32 {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![1], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // Several buffered writes to keys absent from the base.
        let buffered_keys: Vec<u32> = vec![10_001, 10_002, 10_003, 10_004];
        let tree = {
            let mut t = HitchhikerTree::open(&base).with_op_buf_size(1_000_000);
            for key in &buffered_keys {
                t = t.insert(key.to_be_bytes(), vec![9], &storage).await?;
            }
            let mut delta = Delta::zero();
            let root = t.persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
            Tree::at(crate::helpers::test_subject(), root)
        };

        // Edit ONE unrelated key through the canonical path.
        let mut delta = Delta::zero();
        let edited = tree
            .edit()
            .insert(50_000u32.to_be_bytes(), vec![5], &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;

        for key in &buffered_keys {
            assert_eq!(
                edited.get(&key.to_be_bytes(), &storage).await?,
                Some(vec![9]),
                "an edit to another key must not drop the buffered op at {key}"
            );
        }
        Ok(())
    }

    /// An edit that RESHAPES THE ROOT must not discard the root's own buffer.
    ///
    /// A reshaping edit rebuilds the root from its regrouped children via
    /// `seal_root`. The children carry their own buffers along as nodes, but the
    /// old root node is replaced, so ops buffered AT the root are dropped unless
    /// they are carried across explicitly. The commit path buffers at the root,
    /// so a single reshaping commit silently wipes every write still pending
    /// there.
    #[dialog_common::test]
    async fn it_keeps_the_root_buffer_when_an_edit_reshapes_the_root() -> Result<()> {
        let mut storage: Store = Blocks::new();

        // A base big enough that inserts reshape the upper levels.
        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..600u32 {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![1], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // Buffer a batch of writes at the root (a large buffer keeps them there).
        let buffered_keys: Vec<u32> = (0..32).map(|i| 700_000 + i * 37).collect();
        let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(1_000_000);
        for &key in &buffered_keys {
            buffered = buffered
                .insert(key.to_be_bytes(), vec![7], &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        let tree = Tree::at(crate::helpers::test_subject(), root);

        for &key in &buffered_keys {
            assert_eq!(
                tree.get(&key.to_be_bytes(), &storage).await?,
                Some(vec![7]),
                "precondition: the root-buffered write at {key} reads back"
            );
        }

        // Now drive canonical edits until one reshapes the root. Every
        // root-buffered write must still be readable afterwards.
        let mut edited = tree;
        for i in 0..64u32 {
            let mut delta = Delta::zero();
            edited = edited
                .edit()
                .insert((900_000 + i).to_be_bytes(), vec![8], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;

            for &key in &buffered_keys {
                assert_eq!(
                    edited.get(&key.to_be_bytes(), &storage).await?,
                    Some(vec![7]),
                    "after edit {i}, the root-buffered write at {key} must survive"
                );
            }
        }
        Ok(())
    }

    /// Counts the leaf segments in a tree, so a test can assert that a
    /// structural split or join actually happened rather than trusting that
    /// equal roots imply it did.
    async fn segment_count(tree: &Tree, storage: &Store) -> Result<usize> {
        use crate::{NodeBody, PersistentNode};
        let mut frontier: Vec<dialog_common::Blake3Hash> =
            tree.stored_root().cloned().into_iter().collect();
        let mut segments = 0usize;
        while let Some(hash) = frontier.pop() {
            let bytes = storage.get(&hash).expect("node present");
            let node: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(bytes)?;
            match node.body() {
                NodeBody::Index(index) => {
                    for at in 0..index.len() {
                        frontier.push(index.hash_at(at)?.clone());
                    }
                }
                NodeBody::Segment(_) => segments += 1,
            }
        }
        Ok(segments)
    }

    /// A key whose rank makes it a segment boundary: inserting it splits the
    /// leaf that would hold it, and removing it forces that leaf to fuse with
    /// its right neighbour.
    fn boundary_key(from: u32, avoid: &[u32], manifest: &crate::Manifest) -> u32 {
        (from..from + 200_000)
            .find(|candidate| {
                !avoid.contains(candidate)
                    && <crate::Geometric as crate::Distribution>::rank(
                        Hashed::from(&candidate.to_be_bytes()),
                        manifest,
                    ) > crate::BOTTOM_RANK
            })
            .expect("a boundary-ranked key exists in range")
    }

    /// A fact that arrives via novelty and, when flushed all the way to the
    /// leaves, SPLITS the segment it lands in.
    ///
    /// The split is what makes this worth pinning separately from ordinary
    /// buffered inserts: the flush has to re-cut the leaf, and a buffer that
    /// merely delivered its op without reshaping would leave a tree no
    /// canonical build produces.
    #[dialog_common::test]
    async fn it_splits_a_segment_when_buffered_novelty_is_flushed() -> Result<()> {
        let mut storage: Store = Blocks::new();

        // A base of non-boundary keys, so the leaf the split lands in is a plain
        // open run. Paced small so it branches into several leaves under an
        // index root (the shipped default would pack it into one leaf).
        let manifest = paced_manifest();
        let base_keys: Vec<u32> = (0..400u32)
            .filter(|k| {
                <crate::Geometric as crate::Distribution>::rank(
                    Hashed::from(&k.to_be_bytes()),
                    &manifest,
                ) <= crate::BOTTOM_RANK
            })
            .collect();
        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for key in &base_keys {
            base = match base.stored_root() {
                Some(root) => TransientTree::with_manifest(
                    crate::helpers::test_subject(),
                    root.clone(),
                    manifest.clone(),
                ),
                None => TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                ),
            }
            .insert(key.to_be_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }
        let before = segment_count(&base, &storage).await?;

        // A boundary-ranked key inside the base range: inserting it must split.
        let splitter = boundary_key(1, &base_keys, &manifest);
        assert!(
            splitter < 400,
            "the splitter must land inside the base range, got {splitter}"
        );

        // Canonical reference.
        let mut delta = Delta::zero();
        let canonical = base
            .edit()
            .insert(splitter.to_be_bytes(), vec![9], &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        let after_canonical = segment_count(&canonical, &storage).await?;
        assert!(
            after_canonical > before,
            "precondition: the key must split a segment canonically ({before} -> {after_canonical})"
        );

        // Same write through the buffer, flushed all the way.
        let buffered = HitchhikerTree::open(&base)
            .with_op_buf_size(1_000_000)
            .insert(splitter.to_be_bytes(), vec![9], &storage)
            .await?;
        let mut delta = Delta::zero();
        let flushed = buffered.canonicalize(&storage, &mut delta).await?;
        settle(&mut delta, &mut storage).await?;

        assert_eq!(
            segment_count(&flushed, &storage).await?,
            after_canonical,
            "a flushed buffered insert must split the segment like the canonical one"
        );
        assert_eq!(
            flushed.root(),
            canonical.root(),
            "and land on the identical canonical tree"
        );
        Ok(())
    }

    /// A retraction that arrives via novelty and, when flushed all the way,
    /// JOINS two segments.
    ///
    /// Removing a boundary key leaves its leaf without a terminator, so the
    /// orphaned entries must fuse with the right-adjacent leaf. A buffered
    /// retract defers that, so the fuse has to happen when the op finally lands.
    #[dialog_common::test]
    async fn it_joins_segments_when_a_buffered_retraction_is_flushed() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let base_keys: Vec<u32> = (0..400u32).collect();
        let base = paced_base(0..400u32, &mut storage).await?;
        let before = segment_count(&base, &storage).await?;

        // A boundary key that is actually present, and not the last one (so it
        // has a right neighbour to fuse with).
        let boundary = base_keys
            .iter()
            .copied()
            .find(|k| {
                *k < 399
                    && <crate::Geometric as crate::Distribution>::rank(
                        Hashed::from(&k.to_be_bytes()),
                        &paced_manifest(),
                    ) > crate::BOTTOM_RANK
            })
            .expect("the base contains a non-final boundary key");

        // Canonical reference.
        let mut delta = Delta::zero();
        let canonical = base
            .edit()
            .delete(&boundary.to_be_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        let after_canonical = segment_count(&canonical, &storage).await?;
        assert!(
            after_canonical < before,
            "precondition: removing the boundary must join segments ({before} -> {after_canonical})"
        );

        // Same retraction through the buffer, flushed all the way.
        let buffered = HitchhikerTree::open(&base)
            .with_op_buf_size(1_000_000)
            .delete(boundary.to_be_bytes(), &storage)
            .await?;
        let mut delta = Delta::zero();
        let flushed = buffered.canonicalize(&storage, &mut delta).await?;
        settle(&mut delta, &mut storage).await?;

        assert_eq!(
            segment_count(&flushed, &storage).await?,
            after_canonical,
            "a flushed buffered retract must join the segments like the canonical delete"
        );
        assert_eq!(
            flushed.root(),
            canonical.root(),
            "and land on the identical canonical tree"
        );
        Ok(())
    }

    /// A canonical edit to a key that is currently shadowed by a buffered op
    /// must win: the edit is the newer write.
    ///
    /// An edit descends to the leaf a key belongs in and writes there, but the
    /// key's live value may sit in an ancestor's buffer. If the edit does not
    /// displace that op, the stale buffered value keeps shadowing the write on
    /// every read, and the edit is silently invisible.
    #[dialog_common::test]
    async fn it_lets_an_edit_override_a_buffered_op() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let mut base = Tree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for i in 0..500u32 {
            base = base
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], &storage)
                .await?
                .persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
        }

        // Buffer a write high in the tree (big buffer: it stays at the root).
        let key = 42u32.to_be_bytes();
        let buffered = HitchhikerTree::open(&base)
            .with_op_buf_size(1_000_000)
            .insert(key, vec![111], &storage)
            .await?;
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        let tree = Tree::at(crate::helpers::test_subject(), root);

        assert_eq!(
            tree.get(&key, &storage).await?,
            Some(vec![111]),
            "buffered write reads back"
        );

        // Now edit the SAME key through the canonical path, as a merge does.
        let mut delta = Delta::zero();
        let edited = tree
            .edit()
            .insert(key, vec![222], &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;

        assert_eq!(
            edited.get(&key, &storage).await?,
            Some(vec![222]),
            "a canonical edit must override the buffered op it shadows"
        );
        Ok(())
    }

    type SpecTree = PersistentTree<SpecKey, Vec<u8>, DistributionSimulator>;

    async fn flush_spec<K, V>(
        delta: &mut Delta<Blake3Hash, PersistentNode<K, V>>,
        storage: &mut SpecStorage,
    ) -> Result<()> {
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(())
    }

    async fn load_spec_node(
        storage: &SpecStorage,
        hash: &Blake3Hash,
    ) -> Result<PersistentNode<SpecKey, Vec<u8>>> {
        let bytes = storage
            .get(hash)
            .ok_or_else(|| anyhow::anyhow!("node {hash} missing from storage"))?;
        Ok(PersistentNode::try_from(bytes)?)
    }

    /// The buffered ops sealed into a stored node, owned.
    fn sealed_novelty(
        node: &PersistentNode<SpecKey, Vec<u8>>,
    ) -> Result<Vec<NoveltyEntry<Vec<u8>>>> {
        Ok(match node.body() {
            NodeBody::Index(index) => index.all_novelty::<SpecKey>()?,
            NodeBody::Segment(_) => Vec::new(),
        })
    }

    /// Buffered ops parked on the two index subtrees flanking a leaf boundary
    /// must survive the boundary delete that fuses those subtrees at their
    /// LCA: `fuse_subtrees` dismantles both index spines, and the buffers they
    /// carry are pending writes, not shape. (The existing fuse tests fuse
    /// SEGMENTS, which hold no buffers, so they cannot see this.)
    #[dialog_common::test]
    async fn it_keeps_buffered_ops_through_an_lca_fusion() -> Result<()> {
        let spec = tree_spec![
            [                   ..p]
            [        ..h,       ..p]
            [..d, ..h, ..l, ..p]
        ]
        .build(test_storage())
        .await
        .expect("the fixture spec is valid");
        let mut storage = spec.storage().clone();
        let base = SpecTree::at(crate::helpers::test_subject(), spec.tree().root().clone());

        let left_parked = encode_key(b"bb", 1, 1);
        let right_parked = encode_key(b"mm", 1, 1);
        let boundary = encode_key(b"h", 2, 1);

        // Park one op on each mid-level index flanking the `h` boundary: the
        // first write buffers at the root, the second overflows the one-op
        // buffer and cascades each op into the mid-level node covering it.
        let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(1);
        buffered = buffered.insert(left_parked, vec![1], &storage).await?;
        buffered = buffered.insert(right_parked, vec![2], &storage).await?;
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        flush_spec(&mut delta, &mut storage).await?;

        // The fixture must actually park both ops BELOW the root.
        let root_node = load_spec_node(&storage, &root).await?;
        assert!(
            sealed_novelty(&root_node)?.is_empty(),
            "fixture: the root buffer must be empty after the cascade"
        );
        let mut parked_count = 0;
        for link in root_node.as_index()?.links()? {
            let child = load_spec_node(&storage, &link.node).await?;
            parked_count += sealed_novelty(&child)?.len();
        }
        assert_eq!(
            parked_count, 2,
            "fixture: both ops must sit in mid-level index buffers"
        );

        let parked: SpecTree = PersistentTree::at(crate::helpers::test_subject(), root);
        assert_eq!(
            parked.get(&left_parked, &storage).await?,
            Some(vec![1]),
            "control: the parked op reads back before the fusion"
        );

        // Deleting the boundary key fuses the two mid-level subtrees at the
        // root, their LCA.
        let mut delta = Delta::zero();
        let fused = parked
            .edit()
            .delete(&boundary, &storage)
            .await?
            .persist(&mut delta)?;
        flush_spec(&mut delta, &mut storage).await?;

        assert_eq!(
            fused.get(&left_parked, &storage).await?,
            Some(vec![1]),
            "the left fused subtree's buffered op must survive the fusion"
        );
        assert_eq!(
            fused.get(&right_parked, &storage).await?,
            Some(vec![2]),
            "the right fused subtree's buffered op must survive the fusion"
        );
        assert_eq!(fused.get(&boundary, &storage).await?, None);

        // And survive the full flush.
        let mut delta = Delta::zero();
        let canonical = HitchhikerTree::open(&fused)
            .canonicalize(&storage, &mut delta)
            .await?;
        flush_spec(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical.get(&left_parked, &storage).await?,
            Some(vec![1]),
            "the left parked op must survive canonicalize"
        );
        assert_eq!(
            canonical.get(&right_parked, &storage).await?,
            Some(vec![2]),
            "the right parked op must survive canonicalize"
        );
        assert_eq!(canonical.get(&boundary, &storage).await?, None);
        Ok(())
    }

    /// A delete that strips a single-child root wrapper must carry the
    /// wrapper's buffer onto the surviving root instead of dropping it.
    /// Shaped like
    /// `it_strips_a_persistent_single_child_root_after_rightmost_delete`,
    /// but with an op parked in the root buffer before the delete.
    #[dialog_common::test]
    async fn it_keeps_the_root_buffer_when_a_delete_strips_the_root() -> Result<()> {
        let mut storage = test_storage();
        let a = encode_key(b"a", 2, 1); // leaf boundary, quiet seam
        let b = encode_key(b"b", 1, 3); // interior, seam punches level 1

        let mut delta = Delta::zero();
        let mut tree = SpecTree::empty_in(crate::helpers::test_subject());
        for key in [a, b] {
            tree = tree
                .edit()
                .insert(key, key.to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
            flush_spec(&mut delta, &mut storage).await?;
        }

        // Park an op in the ROOT buffer (the default buffer is big enough
        // that nothing cascades).
        let parked = encode_key(b"aa", 1, 1);
        let buffered = HitchhikerTree::open(&tree)
            .insert(parked, vec![7], &storage)
            .await?;
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        flush_spec(&mut delta, &mut storage).await?;

        let root_node = load_spec_node(&storage, &root).await?;
        assert_eq!(
            sealed_novelty(&root_node)?.len(),
            1,
            "fixture: the op must sit in the root buffer"
        );

        // Deleting `b` empties the rightmost subtree, leaving a single-child
        // index-over-index root that `seal_root` strips.
        let reopened: SpecTree = PersistentTree::at(crate::helpers::test_subject(), root);
        let mut delta = Delta::zero();
        let stripped = reopened
            .edit()
            .delete(&b, &storage)
            .await?
            .persist(&mut delta)?;
        flush_spec(&mut delta, &mut storage).await?;

        assert_eq!(
            stripped.get(&parked, &storage).await?,
            Some(vec![7]),
            "the stripped wrapper's buffered op must move onto the surviving root"
        );
        assert_eq!(stripped.get(&a, &storage).await?, Some(a.to_vec()));

        let mut delta = Delta::zero();
        let canonical = HitchhikerTree::open(&stripped)
            .canonicalize(&storage, &mut delta)
            .await?;
        flush_spec(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical.get(&parked, &storage).await?,
            Some(vec![7]),
            "the parked op must survive canonicalize"
        );
        assert_eq!(canonical.get(&a, &storage).await?, Some(a.to_vec()));
        Ok(())
    }

    /// For a key buffered at two depths of a stitch source the SHALLOWEST op
    /// is the newest: writes land in the root buffer and a flush only moves
    /// ops downward, so deeper always means older. `concat_levels` lifts the
    /// buffers off the nodes it dismantles at the seam, and the ops lifted by
    /// its recursion come from one level further down than the two joined
    /// nodes' own buffers. Re-attaching them after the joined nodes' own ops
    /// lets the stable re-sort leave the deeper, older op to win a same-key
    /// collision, resurrecting a superseded value in the stitched tree.
    #[dialog_common::test]
    async fn it_resolves_the_shallowest_op_across_a_stitch_seam() -> Result<()> {
        let spec = tree_spec![
            [                   ..p]
            [        ..h,       ..p]
            [..d, ..h, ..l, ..p]
        ]
        .build(test_storage())
        .await
        .expect("the fixture spec is valid");
        let mut storage = spec.storage().clone();
        let base = SpecTree::at(crate::helpers::test_subject(), spec.tree().root().clone());

        // The probe lives under the RIGHTMOST mid-level index, the spine the
        // stitch seam below dismantles. The far key lives under the other
        // mid-level index and exists only to overflow the one-op root buffer,
        // cascading the probe's first op down into the mid node covering it.
        let probe = encode_key(b"k", 1, 1);
        let far = encode_key(b"b", 1, 1);

        let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(1);
        buffered = buffered.insert(probe, vec![1], &storage).await?;
        buffered = buffered.insert(far, vec![9], &storage).await?;
        buffered = buffered.insert(probe, vec![2], &storage).await?;
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        flush_spec(&mut delta, &mut storage).await?;

        // The fixture must genuinely hold the probe's ops at two levels: the
        // newer op in the root buffer, the older one sealed into the rightmost
        // mid-level index. A fixture with both ops at one depth pins nothing.
        let root_node = load_spec_node(&storage, &root).await?;
        assert!(
            sealed_novelty(&root_node)?
                .iter()
                .any(|entry| entry.key == probe.to_vec() && entry.op == NoveltyOp::Assert(vec![2])),
            "fixture: the newer op must sit in the root buffer"
        );
        let links = root_node.as_index()?.links()?;
        let seam_child = links.last().expect("the fixture root has children");
        let seam_node = load_spec_node(&storage, &seam_child.node).await?;
        assert!(
            sealed_novelty(&seam_node)?
                .iter()
                .any(|entry| entry.key == probe.to_vec() && entry.op == NoveltyOp::Assert(vec![1])),
            "fixture: the older op must sit in the rightmost mid-level buffer"
        );

        // Stitch the whole buffered source next to a run of entries past its
        // last key: the join runs down the source's rightmost spine, lifting
        // both the root's buffer and the mid node's seam buffer.
        let source: SpecTree = PersistentTree::at(crate::helpers::test_subject(), root);
        let after = encode_key(b"t", 1, 1);
        let stitched = TransientTree::stitch(
            &crate::helpers::test_subject(),
            vec![
                Piece::Range {
                    source: &source,
                    range: [0u8; 8]..=[0xffu8; 8],
                },
                Piece::Entries(vec![Entry::new(after, vec![7])]),
            ],
            &storage,
        )
        .await?;
        let mut delta = Delta::zero();
        let stitched = stitched.persist(&mut delta)?;
        flush_spec(&mut delta, &mut storage).await?;

        assert_eq!(
            stitched.get(&probe, &storage).await?,
            Some(vec![2]),
            "the stitch must resolve the shallower (newer) op at the seam"
        );
        assert_eq!(stitched.get(&far, &storage).await?, Some(vec![9]));
        assert_eq!(stitched.get(&after, &storage).await?, Some(vec![7]));
        Ok(())
    }
}

/// A batch replayed through [`TransientTree::replay`] takes the edits that
/// land on one force-split run together; these pin that it produces the
/// tree the same edits produce one [`insert`](TransientTree::insert) or
/// [`delete`](TransientTree::delete) at a time (the per-edit path, kept as
/// the oracle), byte for byte, and that the work a run costs no longer
/// grows with the edits on it.
#[cfg(test)]
mod replay_tests {
    use std::collections::{BTreeMap, HashSet};
    use std::future::poll_fn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    use anyhow::{Context as _, Result};
    use dialog_common::Blake3Hash;
    use futures_util::{StreamExt as _, stream};

    use super::{looked_ahead, run_work};
    use crate::helpers::{Blocks, Holding, ObservingBlocks};
    use crate::hitchhiker::flush_work;
    use crate::{
        Change, Delta, DialogSearchTreeError, Entry, HitchhikerTree, Manifest, NoveltyEntry,
        NoveltyOp, PersistentNode, PersistentTree, Reading, TransientTree,
    };

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    type TreeKey = [u8; 40];
    type Tree = PersistentTree<TreeKey, Vec<u8>>;
    type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;

    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    /// A key whose `band` and `cluster` lead and whose `suffix` ends it,
    /// with 32 shared bytes between: keys of one cluster differ only past
    /// any small `max_separator`, so their seams are vetoed and a cluster
    /// of any weight is one stretch the backstop force-splits into a run.
    /// Keys of different clusters differ in their first four bytes.
    fn key(band: u8, cluster: u32, suffix: u32) -> TreeKey {
        let mut key = [0x61u8; 40];
        key[0] = band;
        key[1..4].copy_from_slice(&cluster.to_be_bytes()[1..]);
        key[36..40].copy_from_slice(&suffix.to_be_bytes());
        key
    }

    /// Long runs in large leaves, short runs in small ones, the frame
    /// ceiling off (runs from vetoed stretches alone), and a fanout of
    /// four over small leaves, so a run's seams punch index cuts, and a
    /// frame ceiling at the target, so natural keys make runs of frames
    /// the ceiling split, closed by cuts the coin decides, and a target
    /// near a cluster's weight, so deletes can leave a run under it and
    /// the cut closing it to the coin.
    fn manifests() -> Vec<Manifest> {
        vec![
            Manifest {
                max_separator: 8,
                max_segment: 2048,
                ..Manifest::default()
            },
            Manifest {
                fanout_n: 4,
                max_separator: 24,
                max_segment: 512,
                ..Manifest::default()
            },
            Manifest {
                max_separator: 8,
                max_segment: 1024,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
            Manifest {
                fanout_n: 2,
                max_separator: 8,
                max_segment: 256,
                ..Manifest::default()
            },
            Manifest {
                max_separator: 8,
                max_segment: 1024,
                frame_ceiling_factor: 1,
                ..Manifest::default()
            },
            Manifest {
                max_separator: 8,
                max_segment: 12288,
                ..Manifest::default()
            },
            Manifest {
                max_separator: 8,
                max_segment: 6144,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        ]
    }

    fn assert_op(key: TreeKey, length: usize) -> NoveltyEntry<Vec<u8>> {
        NoveltyEntry {
            key: key.to_vec(),
            op: NoveltyOp::Assert(vec![length as u8; length]),
        }
    }

    fn retract_op(key: TreeKey) -> NoveltyEntry<Vec<u8>> {
        NoveltyEntry {
            key: key.to_vec(),
            op: NoveltyOp::Retract,
        }
    }

    /// Stores the nodes a persist wrote into `delta`.
    fn store(delta: &mut Nodes, storage: &Blocks) {
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
    }

    /// How many natural keys (no shared prefix past a separator) a
    /// cluster comes with, at most.
    const NATURAL: u32 = 96;

    /// A tree of `clusters` runs of up to `width` entries each, and up to
    /// [`NATURAL`] natural keys after each, built from scratch, and the
    /// keys it holds, in order.
    async fn base(
        manifest: &Manifest,
        clusters: u32,
        width: u32,
        rng: &mut u64,
        storage: &Blocks,
    ) -> Result<(Tree, Vec<TreeKey>)> {
        let mut ops = Vec::new();
        for cluster in 0..clusters {
            for suffix in 0..width {
                if !xorshift(rng).is_multiple_of(4) {
                    ops.push(assert_op(
                        key(1, cluster, suffix * 4),
                        8 + (xorshift(rng) % 24) as usize,
                    ));
                }
            }
            for natural in 0..NATURAL {
                if !xorshift(rng).is_multiple_of(4) {
                    ops.push(assert_op(
                        key(2, cluster * NATURAL * 2 + natural * 2, 0),
                        8 + (xorshift(rng) % 24) as usize,
                    ));
                }
            }
        }
        let edit =
            TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest.clone());
        let mut delta = Delta::zero();
        let held: Vec<TreeKey> = ops
            .iter()
            .map(|op| op.key.as_slice().try_into().expect("a 40-byte key"))
            .collect();
        let tree = edit.replay(ops, storage).await?.persist(&mut delta)?;
        store(&mut delta, storage);
        Ok((tree, held))
    }

    /// A key between `key` and the next key [`base`] can hold: the cluster
    /// suffix or the natural key's number one up.
    fn successor(mut key: TreeKey) -> TreeKey {
        let field = if key[0] == 1 { 36..40 } else { 0..4 };
        let mut number = [0u8; 4];
        number.copy_from_slice(&key[field.clone()]);
        let next = u32::from_be_bytes(number) + 1;
        if key[0] == 1 {
            key[36..40].copy_from_slice(&next.to_be_bytes());
        } else {
            key[1..4].copy_from_slice(&next.to_be_bytes()[1..]);
        }
        key
    }

    /// Batches of the two shapes a merged run refuses edits of, so they
    /// come often rather than by luck:
    ///
    /// - a run's minimum moving under a follower: a held key deleted and a
    ///   key just above it inserted (and sometimes the next held key
    ///   deleted too), so after the first edit the follower sorts at or
    ///   below the run's first entry;
    /// - the cut closing a run left to the coin: one cluster's or natural
    ///   stretch's held keys mostly deleted around an insert, so a run just
    ///   over the target drops under it and a delete decides its last cut.
    fn edges(held: &[TreeKey], rng: &mut u64) -> Vec<NoveltyEntry<Vec<u8>>> {
        let mut ops = Vec::new();
        for _ in 0..1 + xorshift(rng) % 4 {
            let at = (xorshift(rng) % (held.len() as u64 - 1)) as usize;
            ops.push(retract_op(held[at]));
            ops.push(assert_op(
                successor(held[at]),
                1 + (xorshift(rng) % 40) as usize,
            ));
            if xorshift(rng).is_multiple_of(3) {
                ops.push(retract_op(held[at + 1]));
            }
        }
        let at = (xorshift(rng) % held.len() as u64) as usize;
        let prefix = if held[at][0] == 1 { 36 } else { 1 };
        let stretch: Vec<TreeKey> = held
            .iter()
            .filter(|key| key[..prefix] == held[at][..prefix])
            .copied()
            .collect();
        if stretch.len() > 2 {
            let keep = 2 + xorshift(rng) % 6;
            ops.push(assert_op(successor(stretch[1]), 12));
            for key in &stretch[1..stretch.len() - 1] {
                if !xorshift(rng).is_multiple_of(keep) {
                    ops.push(retract_op(*key));
                }
            }
        }
        ops.sort_by(|a, b| a.key.cmp(&b.key));
        ops
    }

    /// A batch of `count` ops on the clusters and the natural keys: new
    /// keys between stored ones, updates (some changing an entry's
    /// weight), deletes, repeats of a key, and keys at and past a cluster's
    /// edges.
    fn batch(clusters: u32, width: u32, count: usize, rng: &mut u64) -> Vec<NoveltyEntry<Vec<u8>>> {
        let mut ops = Vec::with_capacity(count);
        while ops.len() < count {
            let cluster = (xorshift(rng) % u64::from(clusters)) as u32;
            // A third of them at a run's edges.
            let suffix = match xorshift(rng) % 6 {
                0 => (xorshift(rng) % 8) as u32,
                1 => width * 4 - 8 + (xorshift(rng) % 10) as u32,
                _ => (xorshift(rng) % u64::from(width * 4 + 2)) as u32,
            };
            let length = 1 + (xorshift(rng) % 40) as usize;
            let natural = key(2, cluster * NATURAL * 2 + suffix % (NATURAL * 2), 0);
            let op = match xorshift(rng) % 10 {
                0..=2 => assert_op(key(1, cluster, suffix | 1), length),
                3 => assert_op(key(1, cluster, suffix & !3), length),
                4..=5 => retract_op(key(1, cluster, suffix & !3)),
                6 => assert_op(natural, length),
                7..=8 => retract_op(natural),
                _ => match ops.last() {
                    Some(NoveltyEntry { key, .. }) => {
                        let key: TreeKey = key.as_slice().try_into().expect("a 40-byte key");
                        if xorshift(rng).is_multiple_of(2) {
                            retract_op(key)
                        } else {
                            assert_op(key, length)
                        }
                    }
                    None => continue,
                },
            };
            ops.push(op);
        }
        ops
    }

    /// The root of the tree `ops` make of `tree` one edit at a time.
    async fn one_at_a_time(
        tree: &Tree,
        ops: &[NoveltyEntry<Vec<u8>>],
        storage: &Blocks,
    ) -> Result<Blake3Hash> {
        let mut edit = tree.edit();
        for op in ops {
            let key: TreeKey = op.key.as_slice().try_into()?;
            edit = match &op.op {
                NoveltyOp::Assert(value) => edit.insert(key, value.clone(), storage).await?,
                NoveltyOp::Retract => edit.delete(&key, storage).await?,
            };
        }
        let mut delta = Delta::zero();
        let root = edit.persist(&mut delta)?.root().clone();
        store(&mut delta, storage);
        Ok(root)
    }

    /// The root of the tree `ops` make of `tree` replayed as one batch.
    async fn replayed(
        tree: &Tree,
        ops: &[NoveltyEntry<Vec<u8>>],
        storage: &Blocks,
    ) -> Result<Blake3Hash> {
        let edit = tree.edit().replay(ops.to_vec(), storage).await?;
        let mut delta = Delta::zero();
        let root = edit.persist(&mut delta)?.root().clone();
        store(&mut delta, storage);
        Ok(root)
    }

    /// The tree seed `seed` builds under `manifest`, the keys it holds, and
    /// the four batches the property test replays on it: two random
    /// batches in key order (as a drain hands them over), one in arrival
    /// order, and one of the edge shapes ([`edges`]) in key order.
    async fn seeded(
        manifest: &Manifest,
        seed: u64,
        storage: &Blocks,
    ) -> Result<(Tree, Vec<TreeKey>, Vec<Vec<NoveltyEntry<Vec<u8>>>>)> {
        let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
        let clusters = 1 + (xorshift(&mut rng) % 3) as u32;
        let width = 40 + (xorshift(&mut rng) % 200) as u32;
        let (tree, held) = base(manifest, clusters, width, &mut rng, storage).await?;
        let mut batches = Vec::new();
        for round in 0..4 {
            let count = 1 + (xorshift(&mut rng) % 96) as usize;
            let mut ops = if round == 3 {
                edges(&held, &mut rng)
            } else {
                batch(clusters, width, count, &mut rng)
            };
            if round != 1 {
                // A key's ops stay in the order they were written.
                ops.sort_by(|a, b| a.key.cmp(&b.key));
            }
            batches.push(ops);
        }
        Ok((tree, held, batches))
    }

    /// For many random batches over trees full of force-split runs, under
    /// several manifests, in key order and in arrival order, and for
    /// batches of the shapes a merged run refuses edits of: the batch makes
    /// the same root as its edits one at a time. A root is the hash of its
    /// node's bytes, which hold the hash of every child, so the same root
    /// is the same tree, every node byte for byte. A batch of distinct keys
    /// makes the same tree in any order.
    ///
    /// Would fail if a taken edit changed what the run's re-shape decides
    /// (an edit at a run's edge, one that moves its minimum, or one that
    /// changes the cut closing it, taken into the batch), or if the origins
    /// of unchanged pieces drifted from the entries they name.
    #[dialog_common::test]
    async fn it_replays_a_batch_as_its_edits_one_at_a_time() -> Result<()> {
        let storage = Blocks::new();
        let seeds: u64 = if cfg!(target_arch = "wasm32") { 6 } else { 24 };
        let (merges, _, taken) = run_work::counts();
        let refused = run_work::refusals();
        let mut shuffle = 0x2545_F491_4F6C_DD1Du64;
        for manifest in manifests() {
            for seed in 0..seeds {
                let (tree, _, batches) = seeded(&manifest, seed, &storage).await?;
                for (round, ops) in batches.into_iter().enumerate() {
                    let expected = one_at_a_time(&tree, &ops, &storage).await?;
                    let actual = replayed(&tree, &ops, &storage).await?;
                    assert_eq!(
                        actual, expected,
                        "seed {seed} round {round} under {manifest:?}: the batch must \
                         make the tree its edits make one at a time"
                    );

                    // The same writes, one per key, in a shuffled order.
                    let mut distinct: Vec<NoveltyEntry<Vec<u8>>> = Vec::new();
                    for op in ops {
                        match distinct.iter_mut().find(|seen| seen.key == op.key) {
                            Some(seen) => *seen = op,
                            None => distinct.push(op),
                        }
                    }
                    let sorted = {
                        let mut sorted = distinct.clone();
                        sorted.sort_by(|a, b| a.key.cmp(&b.key));
                        sorted
                    };
                    for at in (1..distinct.len()).rev() {
                        let other = (xorshift(&mut shuffle) % (at as u64 + 1)) as usize;
                        distinct.swap(at, other);
                    }
                    assert_eq!(
                        replayed(&tree, &distinct, &storage).await?,
                        replayed(&tree, &sorted, &storage).await?,
                        "seed {seed} round {round} under {manifest:?}: the order of a \
                         batch's edits must not change the tree"
                    );
                }
            }
        }
        let (merged, _, took) = run_work::counts();
        let (minimum, terminal) = run_work::refusals();
        assert!(
            merged > merges && took > taken,
            "the batches must reach force-split runs and take edits into them \
             (merges {}, taken {})",
            merged - merges,
            took - taken
        );
        assert!(
            minimum > refused.0 && terminal > refused.1,
            "the batches must reach both refusals (minimum {}, terminal {})",
            minimum - refused.0,
            terminal - refused.1
        );
        Ok(())
    }

    /// A cluster key's suffix.
    fn suffix(key: &TreeKey) -> u32 {
        u32::from_be_bytes([key[36], key[37], key[38], key[39]])
    }

    /// A batch whose edits would move the cut that closes a run: seed 73's
    /// tree under the first manifest holds cluster 0 as one force-split
    /// run, and the batch deletes most of it in key order. After enough of
    /// the deletes the run weighs less than the target and the coin, given
    /// the smaller bank, no longer cuts after its last entry, so one edit
    /// at a time fuses the run with the leaf on its right. A merged run
    /// that kept taking the deletes would re-cut the run alone and keep
    /// that cut. The run refuses the edit that would change the decision
    /// ([`terminal_cut`]), and the tree is the one the edits make one at a
    /// time.
    ///
    /// Fails with the refusal removed (checked by mutation when written).
    #[dialog_common::test]
    async fn it_refuses_an_edit_that_would_move_the_cut_closing_a_run() -> Result<()> {
        let storage = Blocks::new();
        let manifest = manifests()[0].clone();
        let (tree, held, _) = seeded(&manifest, 73, &storage).await?;
        let ops: Vec<NoveltyEntry<Vec<u8>>> = held
            .iter()
            .filter(|key| key[..4] == [1, 0, 0, 0] && (28..=372).contains(&suffix(key)))
            .map(|key| retract_op(*key))
            .collect();
        assert!(ops.len() > 40, "the batch deletes most of the cluster");
        let (_, terminal) = run_work::refusals();
        let actual = replayed(&tree, &ops, &storage).await?;
        let refused = run_work::refusals().1 > terminal;
        assert_eq!(actual, one_at_a_time(&tree, &ops, &storage).await?);
        assert!(
            refused,
            "the run must refuse a delete that moves the cut closing it"
        );
        Ok(())
    }

    /// Batches whose follower sorts at or below the run's first entry, on
    /// seed 0's tree under the first manifest, where cluster 1 is a
    /// force-split run:
    ///
    /// - in key order, the run's first key deleted (the first edit, which
    ///   widens the run) and a key just above it inserted: the follower is
    ///   below the run's new first entry;
    /// - in arrival order, two deletes inside the run (the second makes the
    ///   first widen the run) followed by a delete, and then an insert, of
    ///   a key below the run (the last of cluster 0), which routes to the
    ///   leaf on the run's left.
    ///
    /// The run refuses every follower, and each batch makes the tree its
    /// edits make one at a time. Taken into the run, the delete of a key
    /// it does not hold would be lost and the insert would land in the
    /// wrong leaf: with the refusal removed the roots differ (checked by
    /// mutation when written). A new minimum that does route to the run
    /// (the first batch) is refused by the same test; no input here shows
    /// taking it to change the tree, and the refusal keeps the run's left
    /// separator out of the batch's reach.
    #[dialog_common::test]
    async fn it_refuses_an_edit_below_a_runs_minimum() -> Result<()> {
        let storage = Blocks::new();
        let manifest = manifests()[0].clone();
        let (tree, held, _) = seeded(&manifest, 0, &storage).await?;
        let run: Vec<TreeKey> = held
            .iter()
            .filter(|key| key[..4] == [1, 0, 0, 1])
            .copied()
            .collect();
        let before = *held
            .iter()
            .rfind(|key| key[..4] == [1, 0, 0, 0])
            .expect("cluster 0 holds keys");
        let (inside, next) = (run[run.len() / 2], run[run.len() / 2 + 1]);
        let batches = [
            vec![retract_op(run[0]), assert_op(successor(run[0]), 12)],
            vec![retract_op(inside), retract_op(next), retract_op(before)],
            vec![
                retract_op(inside),
                retract_op(next),
                assert_op(successor(before), 12),
            ],
        ];
        let mut refused = Vec::new();
        for (at, ops) in batches.iter().enumerate() {
            let (minimum, _) = run_work::refusals();
            let actual = replayed(&tree, ops, &storage).await?;
            refused.push(run_work::refusals().0 > minimum);
            assert_eq!(
                actual,
                one_at_a_time(&tree, ops, &storage).await?,
                "batch {at}"
            );
        }
        assert_eq!(
            refused, [true; 3],
            "the run must refuse an edit at or below its first entry"
        );
        Ok(())
    }

    /// Whether the leaves of a batch are held is asked once of each of its
    /// edits. Asked again for the edits ahead before every one, a save of
    /// 3,000 facts looked at half a million.
    #[dialog_common::test]
    async fn it_looks_ahead_at_each_edit_of_a_batch_once() -> Result<()> {
        let storage = Blocks::new();
        let adding = |band: u8, count: u32| -> Vec<NoveltyEntry<Vec<u8>>> {
            (0..count).map(|n| assert_op(key(band, n, 0), 24)).collect()
        };
        let mut delta = Delta::zero();
        let tree = TransientTree::empty_with_manifest(
            crate::helpers::test_subject(),
            manifests()[0].clone(),
        )
        .replay(adding(2, 3_000), &storage)
        .await?
        .persist(&mut delta)?;
        store(&mut delta, &storage);

        let mut looked = Vec::new();
        for band in [1, 2, 3] {
            let before = looked_ahead::ops();
            replayed(&tree, &adding(band, 3_000), &storage).await?;
            looked.push(looked_ahead::ops() - before);
        }
        // Among held leaves at every edit, and elsewhere until what comes
        // next is not held: that is read ahead, and looked at no more.
        assert_eq!(looked[1], 3_000);
        assert!(looked.iter().all(|edits| *edits <= 3_000), "{looked:?}");
        Ok(())
    }

    /// Whether the leaves of a batch are held is the same asked of the whole
    /// batch, which passes over the edits that land where the one before did,
    /// as asked of each edit by itself, which passes over nothing. For
    /// batches in key order and in arrival order, on trees part of which is
    /// in memory and of whose nodes some are held.
    #[dialog_common::test]
    async fn it_tells_held_leaves_of_a_batch_as_of_its_edits() -> Result<()> {
        let storage = Blocks::new();
        let seeds: u64 = if cfg!(target_arch = "wasm32") { 4 } else { 16 };
        let mut rng = 0x2545_F491_4F6C_DD1Du64;
        let mut answers = [0usize; 2];
        for manifest in manifests() {
            for seed in 0..seeds {
                let (tree, held, batches) = seeded(&manifest, seed, &storage).await?;
                for (round, ops) in batches.iter().enumerate() {
                    let holding = Holding::new(&storage);
                    let few = batches[(round + 1) % batches.len()].iter().take(3);
                    let edit = tree.edit().replay(few.cloned().collect(), &holding).await?;
                    // A share of the keys read before, from none to all.
                    let share = xorshift(&mut rng) % 5;
                    for key in &held {
                        if xorshift(&mut rng) % 4 < share {
                            tree.get(key, &holding).await?;
                        }
                    }
                    let each = |op: &NoveltyEntry<Vec<u8>>| {
                        edit.holds_ahead(std::slice::from_ref(op), &holding)
                    };
                    for ops in [&ops[..], &ops[..ops.len().div_ceil(8)]] {
                        let expected = ops.iter().all(each);
                        assert_eq!(
                            edit.holds_ahead(ops, &holding),
                            expected,
                            "seed {seed} round {round} under {manifest:?}"
                        );
                        answers[usize::from(expected)] += 1;
                    }
                }
            }
        }
        assert!(answers.iter().all(|count| *count > 50), "{answers:?}");
        Ok(())
    }

    /// One run of 600 entries, force-split into pieces, and a batch of `n`
    /// new keys strictly inside it, replayed as one batch and one edit at
    /// a time: the run's merges and leaf re-cuts for each, and whether the
    /// two trees agree.
    async fn work_on_one_run(n: u32) -> Result<((usize, usize), (usize, usize))> {
        let storage = Blocks::new();
        let manifest = Manifest {
            max_separator: 8,
            max_segment: 2048,
            ..Manifest::default()
        };
        let mut ops: Vec<NoveltyEntry<Vec<u8>>> = (0..600u32)
            .map(|n| assert_op(key(1, 7, n * 2), 24))
            .collect();
        ops.extend((0..600u32).map(|n| assert_op(key(3, n * 2, 0), 24)));
        let mut delta = Delta::zero();
        let tree = TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest)
            .replay(ops, &storage)
            .await?
            .persist(&mut delta)?;
        store(&mut delta, &storage);

        let edits: Vec<NoveltyEntry<Vec<u8>>> = (0..n)
            .map(|at| assert_op(key(1, 7, 2 * (1 + at * 598 / n) + 1), 24))
            .collect();
        let count = |before: (usize, usize, usize)| {
            let after = run_work::counts();
            (after.0 - before.0, after.1 - before.1)
        };
        let before = run_work::counts();
        let batched = replayed(&tree, &edits, &storage).await?;
        let batch_work = count(before);
        let before = run_work::counts();
        let single = one_at_a_time(&tree, &edits, &storage).await?;
        let single_work = count(before);
        assert_eq!(batched, single, "{n} edits on one run");
        Ok((batch_work, single_work))
    }

    /// A tree of two force-split runs of 600 entries, clusters 1 and 2 of
    /// band 1, with natural keys between and after them, and the pieces of
    /// each run in key order. A piece's first key says which run it is of.
    async fn two_runs(storage: &ObservingBlocks) -> Result<(Tree, [Vec<Blake3Hash>; 2])> {
        let manifest = Manifest {
            max_separator: 8,
            max_segment: 2048,
            ..Manifest::default()
        };
        let mut ops = Vec::new();
        for cluster in [1, 2] {
            ops.extend((0..600u32).map(|n| assert_op(key(1, cluster, n * 2), 24)));
        }
        ops.extend((0..600u32).map(|n| assert_op(key(3, n * 2, 0), 24)));
        let mut delta = Delta::zero();
        let tree = TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest)
            .replay(ops, storage)
            .await?
            .persist(&mut delta)?;
        storage.flush(&mut delta);

        let levels = storage
            .levels_of::<TreeKey, Vec<u8>>(tree.root().clone())
            .await?;
        let mut runs = [Vec::new(), Vec::new()];
        for leaf in levels.last().context("the tree has leaves")? {
            let block = storage.get(leaf).context("the leaf is stored")?;
            let node = PersistentNode::<TreeKey, Vec<u8>>::try_from(block)?;
            let first = node.as_segment()?.first_key::<TreeKey>()?;
            for (at, run) in runs.iter_mut().enumerate() {
                if first[..4] == [1, 0, 0, at as u8 + 1] {
                    run.push(leaf.clone());
                }
            }
        }
        assert!(
            runs.iter().all(|run| run.len() > 3),
            "each cluster is a run of several pieces: {runs:?}"
        );
        storage.reset();
        Ok((tree, runs))
    }

    /// A key inside cluster `cluster` of [`two_runs`] that it does not hold.
    fn unheld(cluster: u32) -> TreeKey {
        key(1, cluster, 601)
    }

    fn add(key: TreeKey) -> Change<TreeKey, Vec<u8>> {
        Change::Add(Entry::new(key, vec![7; 24]))
    }

    /// A key added to a run needs every piece of the run, and the pieces of
    /// all the runs that a batch adds to are asked for together: a merge of
    /// changes that lie apart costs the round trips of one, and not of each
    /// in turn. Nothing is read that the edits alone do not read.
    #[dialog_common::test]
    async fn it_reads_the_runs_a_batch_adds_to_together() -> Result<()> {
        let storage = ObservingBlocks::new();
        let (tree, [one, two]) = two_runs(&storage).await?;

        let mut serial = HashSet::new();
        for cluster in [1, 2] {
            let cold = Holding::new(&storage);
            tree.edit()
                .insert(unheld(cluster), vec![7; 24], &cold)
                .await?;
            serial.extend(storage.read_log());
            storage.reset();
        }

        // The pieces the two keys land in: writing a neighbor that is held
        // reads those and no other. They are read together in any case.
        let cold = Holding::new(&storage);
        let changes = stream::iter([1, 2].map(|cluster| Ok(add(key(1, cluster, 600)))));
        tree.edit().integrate(changes, &cold).await?;
        let landing = storage.read_log();
        storage.reset();

        let cold = Holding::new(&storage);
        let changes = stream::iter([1, 2].map(|cluster| Ok(add(unheld(cluster)))));
        let merged = tree.edit().integrate(changes, &cold).await?;

        let read: HashSet<_> = storage.read_log().into_iter().collect();
        assert_eq!(
            read.len(),
            storage.read_log().len(),
            "no node is read twice"
        );
        assert!(
            read.is_subset(&serial),
            "the batch reads no node its edits do not"
        );
        assert!(
            one.iter().chain(&two).all(|piece| read.contains(piece)),
            "the edits read every piece of both runs"
        );
        let beside = |run: Vec<Blake3Hash>| -> Vec<_> {
            run.into_iter()
                .filter(|piece| !landing.contains(piece))
                .collect()
        };
        let (one, two) = (beside(one), beside(two));
        assert!(
            storage.requested_before_level_completed(&one, &two)
                && storage.requested_before_level_completed(&two, &one),
            "the pieces beside those are in flight together, of both runs"
        );
        for cluster in [1, 2] {
            assert_eq!(
                merged.get(&unheld(cluster), &cold).await?,
                Some(vec![7; 24])
            );
        }
        Ok(())
    }

    /// Opening the nodes of a batch asks for a node once, however many of its
    /// changes land in one run: each of them needs every piece of the run.
    #[dialog_common::test]
    async fn it_asks_once_for_the_pieces_of_a_run_many_changes_land_in() -> Result<()> {
        let storage = ObservingBlocks::new();
        let (tree, [run, _]) = two_runs(&storage).await?;
        let changes: Vec<_> = (0..600)
            .step_by(7)
            .map(|at| add(key(1, 1, at * 2 + 1)))
            .collect();

        tree.edit().open_pending(changes.iter(), &storage).await;
        let read = storage.read_log();
        let distinct: HashSet<_> = read.iter().collect();
        assert_eq!(read.len(), distinct.len(), "a node was asked for again");
        assert!(run.iter().all(|piece| distinct.contains(piece)));
        Ok(())
    }

    /// A key that is there already changes no cut, so a batch that writes
    /// one of a run reads the piece it is in and no other.
    #[dialog_common::test]
    async fn it_reads_one_piece_of_a_run_for_a_key_it_holds() -> Result<()> {
        let storage = ObservingBlocks::new();
        let (tree, [one, two]) = two_runs(&storage).await?;
        let cold = Holding::new(&storage);
        let changes = stream::iter([Ok(add(key(1, 1, 600)))]);
        tree.edit().integrate(changes, &cold).await?;
        let read = storage.read_log();
        let pieces = |run: &[Blake3Hash]| run.iter().filter(|at| read.contains(at)).count();
        assert_eq!((pieces(&one), pieces(&two)), (1, 0));
        Ok(())
    }

    /// Where several pieces of a run are missing, the edit fails with the
    /// first of them, though they are read together.
    #[dialog_common::test]
    async fn it_fails_with_the_first_missing_piece_of_a_run() -> Result<()> {
        let storage = ObservingBlocks::new();
        let (tree, [run, _]) = two_runs(&storage).await?;
        let missing = [&run[0], &run[run.len() - 1]];
        let partial = Blocks::new();
        for level in storage
            .levels_of::<TreeKey, Vec<u8>>(tree.root().clone())
            .await?
        {
            for node in level.iter().filter(|node| !missing.contains(node)) {
                partial.store(storage.get(node).context("the node is stored")?);
            }
        }
        let Err(DialogSearchTreeError::Node(error)) =
            tree.edit().insert(unheld(1), vec![7; 24], &partial).await
        else {
            panic!("an edit of a run that is not all there fails");
        };
        assert_eq!(error, format!("Block not found in storage: {}", missing[0]));
        Ok(())
    }

    /// The changes to integrate may have to be read for, as those of a
    /// comparison are. The nodes of the ones that are here are read
    /// meanwhile, and not after the last has come.
    #[dialog_common::test]
    async fn it_opens_the_changes_that_are_here_while_it_waits_for_more() -> Result<()> {
        let storage = ObservingBlocks::new();
        let (tree, [one, _]) = two_runs(&storage).await?;
        let cold = Holding::new(&storage);

        // The second change comes once every piece the first one needs has
        // been asked for. The wait is bounded, so that a reader which waits
        // for the change first fails and does not hang.
        let mut waited = 0;
        let second = poll_fn(|context| {
            let read = storage.read_log();
            if one.iter().all(|piece| read.contains(piece)) {
                return Poll::Ready(Ok(add(unheld(2))));
            }
            waited += 1;
            if waited > 10_000 {
                return Poll::Ready(Err(DialogSearchTreeError::Operation(
                    "nothing was read while a change was awaited".into(),
                )));
            }
            context.waker().wake_by_ref();
            Poll::Pending
        });
        let changes = stream::iter([Ok(add(unheld(1)))]).chain(stream::once(second));
        let merged = tree.edit().integrate(changes, &cold).await?;
        for cluster in [1, 2] {
            assert_eq!(
                merged.get(&unheld(cluster), &cold).await?,
                Some(vec![7; 24])
            );
        }
        Ok(())
    }

    /// Of two streams integrated in turn, the nodes the second lands in are
    /// read while the first is waited for: the same ones, each once, as when
    /// the two are chained, and to the same tree.
    #[dialog_common::test]
    async fn it_opens_what_comes_second_while_it_waits_for_what_comes_first() -> Result<()> {
        let storage = ObservingBlocks::new();
        let (tree, [_, two]) = two_runs(&storage).await?;
        storage.reset();
        let both = [1, 2].map(|cluster| Ok(add(unheld(cluster))));
        let chained = tree
            .edit()
            .integrate(stream::iter(both), &Holding::new(&storage))
            .await?
            .persist(&mut Delta::zero())?;
        let serial: HashSet<_> = storage.read_log().into_iter().collect();
        storage.reset();

        let mut waited = 0;
        let first = poll_fn(|context| {
            let read = storage.read_log();
            if two.iter().all(|piece| read.contains(piece)) {
                return Poll::Ready(Ok(add(unheld(1))));
            }
            waited += 1;
            if waited > 10_000 {
                return Poll::Ready(Err(DialogSearchTreeError::Operation(
                    "nothing was read while the first change was awaited".into(),
                )));
            }
            context.waker().wake_by_ref();
            Poll::Pending
        });
        let second = stream::iter([Ok(add(unheld(2)))]);
        let merged = tree
            .edit()
            .integrate_in_turn(stream::once(first), second, &Holding::new(&storage))
            .await?
            .persist(&mut Delta::zero())?;
        assert_eq!(merged.root(), chained.root());
        let read = storage.read_log();
        assert_eq!(read.iter().cloned().collect::<HashSet<_>>(), serial);
        assert_eq!(read.len(), serial.len(), "no node is read twice");
        Ok(())
    }

    /// A stream that waits for nothing is applied before the one after it is
    /// asked for a change, and an error of either ends the integration.
    #[dialog_common::test]
    async fn it_leaves_what_comes_second_until_its_turn_where_nothing_waits() -> Result<()> {
        let storage = Blocks::new();
        let empty = || {
            let subject = crate::helpers::test_subject();
            TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(subject, Manifest::default())
        };
        let asked = AtomicUsize::new(0);
        let first = stream::iter((0..1_000).map(|at| {
            assert_eq!(asked.load(Ordering::Relaxed), 0, "asked too early");
            Ok(add(key(1, 1, at)))
        }));
        let second = stream::iter((0..1_000).map(|at| {
            asked.fetch_add(1, Ordering::Relaxed);
            Ok(add(key(2, 1, at)))
        }));
        let merged = empty().integrate_in_turn(first, second, &storage).await?;
        for at in [key(1, 1, 999), key(2, 1, 999)] {
            assert!(merged.get(&at, &storage).await?.is_some());
        }

        let failed = || Err(DialogSearchTreeError::Operation("it fails".into()));
        let one = || Ok(add(key(1, 1, 1)));
        for (first, second) in [(one(), failed()), (failed(), one())] {
            let (first, second) = (stream::iter([first]), stream::iter([second]));
            let refused = empty().integrate_in_turn(first, second, &storage).await;
            assert!(matches!(refused, Err(DialogSearchTreeError::Operation(_))));
        }
        Ok(())
    }

    /// How many ops wait in the buffers of `tree`'s index nodes.
    async fn waiting(tree: &Tree, storage: &Blocks) -> Result<usize> {
        let (mut count, mut nodes) = (0, vec![tree.root().clone()]);
        while let Some(hash) = nodes.pop() {
            let node: PersistentNode<TreeKey, Vec<u8>> =
                Reading::new(crate::helpers::test_subject())
                    .node(storage, &hash)
                    .await?;
            if let crate::NodeBody::Index(index) = node.body() {
                count += index.novelty_len();
                for at in 0..index.len() {
                    nodes.push(index.hash_at(at)?.clone());
                }
            }
        }
        Ok(count)
    }

    /// A commit's worth of edits: most go on past the end of the tree from
    /// `next`, the rest update, delete or add among what `held` has.
    fn commit(
        held: &[TreeKey],
        next: &mut u32,
        count: u64,
        rng: &mut u64,
    ) -> BTreeMap<TreeKey, Option<Vec<u8>>> {
        let mut ops = BTreeMap::new();
        for _ in 0..count {
            let value = |rng: &mut u64| {
                let length = 1 + (xorshift(rng) % 40) as usize;
                Some(vec![length as u8; length])
            };
            let at = held[(xorshift(rng) % held.len() as u64) as usize];
            match xorshift(rng) % 12 {
                0 => ops.insert(at, None),
                1 => ops.insert(at, value(rng)),
                2 => ops.insert(successor(at), value(rng)),
                _ => {
                    *next += 1 + (xorshift(rng) % 3) as u32;
                    // Stretches of 256 in turn share a long prefix and don't.
                    let key = match *next / 256 % 2 {
                        0 => key(3, *next / 256 * 256, *next),
                        _ => key(3, *next, 0),
                    };
                    ops.insert(key, value(rng))
                }
            };
        }
        ops
    }

    /// A batch that goes on past the end of a tree whose buffers hold what
    /// commits before it wrote makes the tree its edits make one at a time. A
    /// re-cut moves the ops waiting in a node up a level, so a batch that
    /// re-cuts other nodes on the way shows in the root.
    #[dialog_common::test]
    async fn it_writes_past_the_end_of_a_tree_that_has_changes_waiting() -> Result<()> {
        let storage = Blocks::new();
        let seeds: u64 = if cfg!(target_arch = "wasm32") { 4 } else { 16 };
        for manifest in manifests() {
            let mut waited = 0;
            for seed in 0..seeds {
                let mut rng = 0xE703_7ED1_A0B4_28DBu64 ^ (seed + 1);
                let (mut tree, held) = base(&manifest, 2, 60, &mut rng, &storage).await?;
                let mut next = 0;
                for round in 0..6 {
                    let count = 1 + xorshift(&mut rng) % 200;
                    let ops = commit(&held, &mut next, count, &mut rng);
                    // Some of the keys the batch writes are waiting already.
                    let mut edits: Vec<_> = ops
                        .iter()
                        .rev()
                        .take(20)
                        .filter(|_| xorshift(&mut rng).is_multiple_of(4))
                        .map(|(key, _)| assert_op(*key, 7))
                        .collect();
                    edits.reverse();
                    let mut delta = Delta::zero();
                    tree = tree
                        .edit()
                        .buffer(ops, &storage)
                        .await?
                        .persist(&mut delta)?;
                    store(&mut delta, &storage);
                    waited += usize::from(waiting(&tree, &storage).await? > 0);

                    for _ in 0..1 + xorshift(&mut rng) % 160 {
                        next += 1;
                        let key = match next / 256 % 2 {
                            0 => key(3, next / 256 * 256, next),
                            _ => key(3, next, 0),
                        };
                        edits.push(assert_op(key, 1 + (xorshift(&mut rng) % 40) as usize));
                    }
                    assert_eq!(
                        replayed(&tree, &edits, &storage).await?,
                        one_at_a_time(&tree, &edits, &storage).await?,
                        "seed {seed} round {round} under {manifest:?}"
                    );
                }
            }
            assert!(waited > 0, "nothing waited under {manifest:?}");
        }
        Ok(())
    }

    /// Commits of every size, one upon the other, that go on past the end of
    /// the tree give the roots they always gave, waiting ops and all. Two
    /// replicas that write the same commits come to one root only while that
    /// holds. Flushed whole, the tree is the one its facts make in one build.
    ///
    /// The last format is one whose buffers fill by number before they do by
    /// bytes, as the default's do with small facts.
    #[dialog_common::test]
    async fn it_commits_past_the_end_of_a_tree_to_the_roots_it_always_had() -> Result<()> {
        const ROOTS: [&str; 8] = [
            "blake3#9dj87msBfuWvzjpKc3N83HDNn61hEKiTw3BpzmueUFBT",
            "blake3#8Kb95sj1hBKrRpQmmBubiMgmWx7wqrgfNn8XP9PyzuqM",
            "blake3#Cvn22XiogzpmgE2wY1DfmCkCTQQBfLrAN7wG17b5EuqR",
            "blake3#9dfEVZfTuemGL53iQmGduxHodR6EvT6yCSR7ruFTfUqg",
            "blake3#AKPpvLVUEGusHrTnUNxaNn3B6SDRNLqypPaB7Z4FfgVr",
            "blake3#FFYh44Jv6cBKnmUjhcCsBmUM2S9QNPfJDKpZ1dpbFMaY",
            "blake3#Hf27NYJureZ9LcoDq5ffAqLpMgycpxd3AXfNMM1jSv5M",
            "blake3#GCKZQqznJHUTzBaE282oyXdKE2XmX7hURtBkUV7ExrMZ",
        ];
        let storage = Blocks::new();
        let mut found = Vec::new();
        let by_number = Manifest {
            fanout_n: 4,
            max_separator: 8,
            max_segment: 12288,
            ..Manifest::default()
        };
        let mut flushed_by_number = 0;
        for manifest in manifests().into_iter().chain([by_number]) {
            let flushes = flush_work::count();
            let mut roots = Vec::new();
            let (mut waited, mut flushed) = (0, 0);
            for seed in 0..4u64 {
                let mut rng = 0x8EBC_6AF0_9C88_C6E3u64 ^ (seed + 1);
                let mut delta = Delta::zero();
                let mut tree: Tree = TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                )
                .persist(&mut delta)?;
                store(&mut delta, &storage);
                let held: Vec<_> = (0..200).map(|at| key(1, at % 4, at)).collect();
                let mut facts = BTreeMap::new();
                let mut next = 0;
                for size in [300, 5, 900, 40, 2000, 1, 700, 120] {
                    let ops = commit(&held, &mut next, size, &mut rng);
                    for (key, value) in &ops {
                        match value {
                            Some(value) => facts.insert(*key, value.clone()),
                            None => facts.remove(key),
                        };
                    }
                    let before = waiting(&tree, &storage).await?;
                    let mut delta = Delta::zero();
                    tree = tree
                        .edit()
                        .buffer(ops, &storage)
                        .await?
                        .persist(&mut delta)?;
                    store(&mut delta, &storage);
                    let after = waiting(&tree, &storage).await?;
                    waited += usize::from(before > 0);
                    flushed += usize::from(after < before + size as usize / 2);
                    roots.extend_from_slice(tree.root().as_bytes());
                }
                let mut delta = Delta::zero();
                let whole = HitchhikerTree::from_edit(tree.edit())
                    .canonicalize(&storage, &mut delta)
                    .await?;
                store(&mut delta, &storage);
                let mut delta = Delta::zero();
                let mut built = TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                );
                for (key, value) in facts {
                    built = built.insert(key, value, &storage).await?;
                }
                let built: Tree = built.persist(&mut delta)?;
                assert_eq!(whole.root(), built.root(), "seed {seed} under {manifest:?}");
            }
            assert!(waited > 0 && flushed > 0, "{waited} {flushed}");
            found.push(Blake3Hash::hash(&roots).to_string());
            flushed_by_number = flush_work::count() - flushes;
        }
        assert!(flushed_by_number > 0, "every flush was over its bytes too");
        assert_eq!(found, ROOTS);
        Ok(())
    }

    /// Edits on one force-split run cost one merge and one re-cut of the
    /// run however many there are, where one edit at a time costs a re-cut
    /// per edit (and a merge for every edit the quiet check cannot clear).
    ///
    /// Would fail if a batch went back to re-shaping the run per edit.
    #[dialog_common::test]
    async fn it_reshapes_a_run_once_for_a_batch_of_edits_on_it() -> Result<()> {
        for n in [4u32, 16, 64] {
            let (batch, single) = work_on_one_run(n).await?;
            assert_eq!(
                batch,
                (1, 1),
                "{n} edits on one run: one merge and one re-cut, not {batch:?}"
            );
            assert!(
                single.1 >= n as usize,
                "{n} edits one at a time re-cut the run per edit ({single:?}); \
                 the layout no longer reaches the cost this pins"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod frame_fusion_tests;

#[cfg(test)]
mod stitch_frame_tests;

#[cfg(test)]
mod buffered_merge_tests;

#[cfg(test)]
mod emptied_node_tests;
#[cfg(test)]
mod lifted_index_tests;
#[cfg(test)]
mod stitch_buffer_tests;
