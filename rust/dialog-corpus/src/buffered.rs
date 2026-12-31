//! Write-buffered corpora.
//!
//! The commit path applies instructions through one of two write targets:
//!
//! - a [`TransientTree`] edit batch, which reshapes the tree as it writes, so
//!   every batch rebuilds and re-hashes the leaves it touches; or
//! - a [`HitchhikerTree`], which appends the writes to bounded per-node buffers
//!   and lets the reshape happen later, amortized across many batches.
//!
//! Both are driven by exactly the same instruction semantics, so they are
//! abstracted here as [`CorpusWriter`] and the instruction loop
//! ([`CorpusExt::apply_versioned`](crate::CorpusExt::apply_versioned))
//! is written once against it.
//!
//! # Buffered roots are publishable
//!
//! A node's hash covers its `novelty` as well as its links, so a buffered root
//! identifies the content beneath it exactly: reads merge the buffers over the
//! stored entries, the differential is novelty-aware, and a buffered node's
//! block carries its own ops for push. Publishing one is sound.
//!
//! What a buffered root is *not* is **canonical**: the same fact set hashes
//! differently depending on where its ops currently sit, so two replicas that
//! buffered and flushed at different points hold different roots for identical
//! content. Nothing breaks, but root equality stops implying content equality,
//! so a fast-forward check no longer recognizes such replicas as equal and they
//! do merge work that finds nothing.
//!
//! Canonicality is therefore a property to reach for deliberately, via
//! [`BufferedCorpus::canonicalize`] (surfaced on the commit path as
//! `commit(..).canonicalize()`), rather than a
//! precondition for publishing. The policy across the stack: ordinary commits
//! seal buffered; sync and publish do NOT canonicalize (buffered novelty sits
//! near the root, so replicas differ in a few top blocks rather than many
//! leaf paths, and the diff exchanges fewer blocks); bulk-load paths
//! canonicalize once, explicitly, at the end of the import.

use crate::reads::*;
use crate::{ArchiveDelta, DeltaOverlay};
use async_trait::async_trait;
use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSend;
use dialog_search_tree::{
    Buffer, DialogSearchTreeError, Entry, HitchhikerTree, Manifest, TransientTree,
};
use futures_util::Stream;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::mem::take;
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex, Weak};

use crate::history::{RecordEntries, Version};
use crate::tree::{Corpus, Replaced, Stamp, Told, WriteScope, write_instructions_telling};
use crate::{Datum, DialogCorpusError, Instruction, Key, State};

/// The buffered counterpart of [`Corpus`].
///
/// Holds the same content-addressed spine, but writes land in bounded per-node
/// buffers instead of reshaping the tree, so a commit does not rebuild and
/// re-hash the large leaves it touches. The reshape is deferred to
/// [`canonicalize`](Self::canonicalize).
pub type BufferedCorpus = HitchhikerTree<Key, State<Datum>>;

/// A target the instruction loop can write into.
///
/// Implemented by both the canonical edit batch and the buffered tree, so the
/// per-instruction semantics (supersession scans, coverage records, history
/// entries) are written once and run identically on both.
///
/// Every method consumes and returns `Self`: both implementations are persistent
/// data structures whose writes produce a new value rather than mutating in
/// place.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait CorpusWriter: Sized {
    /// The subject whose tree the target is.
    fn subject(&self) -> &Subject;

    /// Insert (or overwrite) `value` at `key`.
    async fn write<S>(
        self,
        key: Key,
        value: State<Datum>,
        storage: &S,
    ) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync;

    /// Insert (or overwrite) a batch of entries, one write at a time.
    ///
    /// A convenience over [`write`](Self::write) for the commit path's key
    /// fan-out (three index orderings per instruction, the folded history
    /// entries, the revision-record pair). Deliberately NOT specialized to a
    /// one-pass batched enqueue on the buffered tree: batching moves where
    /// the overflow cascade fires, and the resulting (still valid, still
    /// non-canonical) buffer shapes measured consistently slower on the
    /// commit-heavy workloads than the shapes sequential writes produce.
    async fn write_all<S>(
        mut self,
        entries: Vec<(Key, State<Datum>)>,
        storage: &S,
    ) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
        Self: ConditionalSend,
    {
        for (key, value) in entries {
            self = self.write(key, value, storage).await?;
        }
        Ok(self)
    }

    /// Reads the nodes that looking up `ranges` will need together, so that
    /// the look-ups that follow find them. Both ends of a range are in it.
    /// Advisory: a target that does nothing here answers the same.
    async fn open_ahead<S>(&self, ranges: &[(Key, Key)], storage: &S)
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
        Self: ConditionalSync,
    {
        let _ = (ranges, storage);
    }

    /// Remove `key`, if present.
    async fn erase<S>(self, key: &Key, storage: &S) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync;

    /// Read the value at `key`, seeing this batch's own pending writes.
    async fn read<S>(
        &self,
        key: &Key,
        storage: &S,
    ) -> Result<Option<State<Datum>>, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync;

    /// Scan `range` in key order, seeing this batch's own pending writes.
    ///
    /// Load-bearing for `Replace` and `Retract`, which must find every prior at
    /// a slot in order to supersede it and cite it. A scan that missed a pending
    /// write would leave a superseded value live at a cardinality-one slot and
    /// emit a claim whose lineage skips what it replaced.
    fn scan<'a, S>(
        &'a self,
        range: RangeInclusive<Key>,
        storage: &'a S,
    ) -> impl Stream<Item = Result<Entry<Key, State<Datum>>, DialogSearchTreeError>> + 'a
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync;
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl CorpusWriter for TransientTree<Key, State<Datum>> {
    fn subject(&self) -> &Subject {
        TransientTree::subject(self)
    }

    async fn write<S>(
        self,
        key: Key,
        value: State<Datum>,
        storage: &S,
    ) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.insert(key, value, storage).await
    }

    async fn erase<S>(self, key: &Key, storage: &S) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.delete(key, storage).await
    }

    async fn read<S>(
        &self,
        key: &Key,
        storage: &S,
    ) -> Result<Option<State<Datum>>, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.get(key, storage).await
    }

    fn scan<'a, S>(
        &'a self,
        range: RangeInclusive<Key>,
        storage: &'a S,
    ) -> impl Stream<Item = Result<Entry<Key, State<Datum>>, DialogSearchTreeError>> + 'a
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.stream_range(range, storage)
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl CorpusWriter for BufferedCorpus {
    fn subject(&self) -> &Subject {
        HitchhikerTree::subject(self)
    }

    // Writes route into the buffers with the flush policy DEFERRED: the
    // batch's single settle runs in `seal`, so one commit cascades into any
    // given child at most once, instead of re-flushing the same child on
    // every overflow a large batch crosses. Reads are novelty-aware
    // wherever the ops sit, so the batch's own supersession scans see
    // deferred writes exactly as settled ones.
    async fn write<S>(
        self,
        key: Key,
        value: State<Datum>,
        storage: &S,
    ) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.insert_deferred(key, value, storage).await
    }

    async fn open_ahead<S>(&self, ranges: &[(Key, Key)], storage: &S)
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        HitchhikerTree::open_ahead(self, ranges, storage).await
    }

    async fn erase<S>(self, key: &Key, storage: &S) -> Result<Self, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.delete_deferred(key.clone(), storage).await
    }

    async fn read<S>(
        &self,
        key: &Key,
        storage: &S,
    ) -> Result<Option<State<Datum>>, DialogSearchTreeError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.get(key, storage).await
    }

    fn scan<'a, S>(
        &'a self,
        range: RangeInclusive<Key>,
        storage: &'a S,
    ) -> impl Stream<Item = Result<Entry<Key, State<Datum>>, DialogSearchTreeError>> + 'a
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        self.stream_range(range, storage)
    }
}

/// An open buffered write batch over a [`Corpus`], not yet persisted.
///
/// The commit path's three-step surface:
///
/// 1. [`BufferedBatch::apply`] drains the instruction stream into the buffered
///    tree and reports whether it changed the indexes, persisting NOTHING;
/// 2. the caller decides: dropping the batch is a complete no-op (the delta is
///    untouched and the base tree root unchanged), which is how an unchanged
///    commit declines to mint a revision;
/// 3. otherwise the caller appends its revision-record entries with
///    [`record`](Self::record) and seals everything, data and records
///    together, with the ONE persist (or canonicalize) in
///    [`seal`](Self::seal).
///
/// This exists so the revision record rides the same buffered write as the
/// batch's data. Records need the batch's outcome (a no-op commit mints
/// nothing, and the record signs over its content), so they cannot be part of
/// the instruction stream; but routing them through the canonical edit path
/// after the batch persisted cost a second spine-to-leaf rewrite per commit,
/// whose leaf re-encode grew with the database. Appending them to the still
/// open buffered tree makes them ordinary buffered ops covered by the same
/// seal.
pub struct BufferedBatch {
    tree: BufferedCorpus,
    manifest: Manifest,
    changed: bool,
    slot: Option<SpineSlot>,
    /// The root the batch opened over: the key its spine goes back into
    /// the slot under when the batch is [released](Self::release).
    base: NodeHash,
    /// What the batch replaced, for a batch that amends it.
    replaced: Replaced,
    /// The values this batch spilled, staged until [`seal`](Self::seal)
    /// hands them to the caller's delta with the batch's nodes.
    staged: ArchiveDelta,
}

/// A slot holding one live buffered spine between commits, keyed by the root
/// hash it was persisted as.
///
/// Without it, every commit re-opens the root frame from bytes (decoding the
/// frame, bulk-copying every sealed buffer) and re-drops the spine after the
/// seal — the measured dominant cost of an in-memory commit. A caller that
/// owns a sequence of commits holds one slot; [`BufferedBatch::apply_reusing`]
/// takes the spine when its recorded root matches the tree being written
/// (anything else — an external reset, a canonicalize, a concurrent writer —
/// simply misses and falls back to a fresh open), and the non-canonicalizing
/// [`seal`](BufferedBatch::seal) puts it back keyed by the new root.
///
/// Purely an in-process accelerator: the persisted bytes are identical with
/// or without it (pinned by `it_persists_identically_when_the_spine_stays_live`
/// in `dialog-search-tree` and `it_commits_identically_when_the_spine_is_reused`
/// here), and dropping the slot at any point only costs the next commit a
/// fresh open.
///
/// Clones share one slot. The slot lives as long as a clone does; whoever
/// keeps a registry of slots without keeping them alive holds a
/// [`WeakSpineSlot`] instead, so a spine goes with the last handle that
/// could commit through it.
#[derive(Clone, Default)]
pub struct SpineSlot {
    #[allow(clippy::type_complexity)]
    slot: Arc<Mutex<Option<(NodeHash, BufferedCorpus)>>>,
}

/// A [`SpineSlot`] held without keeping it alive: upgrades to the slot
/// while some clone of it lives, and to nothing once the last clone went,
/// its spine with it.
#[derive(Clone, Default)]
pub struct WeakSpineSlot {
    #[allow(clippy::type_complexity)]
    slot: Weak<Mutex<Option<(NodeHash, BufferedCorpus)>>>,
}

impl Debug for WeakSpineSlot {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("WeakSpineSlot")
            .field("alive", &(self.slot.strong_count() > 0))
            .finish()
    }
}

impl WeakSpineSlot {
    /// A handle on no slot: upgrades to nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// The slot, while a clone of it lives.
    pub fn upgrade(&self) -> Option<SpineSlot> {
        self.slot.upgrade().map(|slot| SpineSlot { slot })
    }
}

impl Debug for SpineSlot {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("SpineSlot")
            .field("root", &self.root())
            .finish()
    }
}

impl SpineSlot {
    /// An empty slot.
    pub fn new() -> Self {
        Self::default()
    }

    /// A handle on this slot that does not keep it alive.
    pub fn downgrade(&self) -> WeakSpineSlot {
        WeakSpineSlot {
            slot: Arc::downgrade(&self.slot),
        }
    }

    /// Whether `other` is a clone of this slot: a commit through one is
    /// the next commit's spine through the other.
    pub fn shares(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.slot, &other.slot)
    }

    /// Whether a spine is held now.
    pub fn is_held(&self) -> bool {
        self.slot.lock().expect("spine slot lock").is_some()
    }

    /// Takes the held spine if it was persisted as `root`; a mismatch drops
    /// the stale spine.
    fn take(&self, root: &NodeHash) -> Option<BufferedCorpus> {
        let mut slot = self.slot.lock().expect("spine slot lock");
        match slot.take() {
            Some((held_root, tree)) if &held_root == root => Some(tree),
            _ => None,
        }
    }

    /// Stores `tree` as the live spine for `root`.
    fn put(&self, root: NodeHash, tree: BufferedCorpus) {
        *self.slot.lock().expect("spine slot lock") = Some((root, tree));
    }

    /// The root the held spine was persisted as, if the slot holds one.
    pub fn root(&self) -> Option<NodeHash> {
        self.slot
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|(root, _)| root.clone()))
    }
}

impl BufferedBatch {
    /// Applies `instructions` to a buffered tree opened over `tree`, without
    /// persisting anything.
    ///
    /// The buffered counterpart of
    /// [`CorpusExt::apply_versioned`](crate::CorpusExt::apply_versioned),
    /// running the very same instruction semantics (they share
    /// [`write_instructions`](crate::tree::write_instructions)). The
    /// difference is where the writes land: instead of reshaping the tree per
    /// batch, they accumulate in bounded per-node buffers, and the reshape
    /// happens only when a buffer overflows and cascades.
    ///
    /// `tree` itself is untouched; the batch lives in memory until
    /// [`seal`](Self::seal).
    #[tracing::instrument(skip_all, name = "apply_batch")]
    pub async fn apply<S, I>(
        tree: &Corpus,
        store: &S,
        version: Option<Version>,
        instructions: I,
        scope: WriteScope,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<blob::Load>
            + ConditionalSync
            + Clone,
        I: Stream<Item = Instruction> + ConditionalSend,
    {
        Self::open_batch(
            tree,
            store,
            version.into(),
            Replaced::default(),
            instructions,
            scope,
            None,
            Told::default(),
        )
        .await
    }

    /// [`apply`](Self::apply) with a live spine carried across commits.
    ///
    /// When `slot` holds the spine persisted as `tree`'s root, the batch
    /// writes into it directly — no root-frame decode, no sealed-buffer bulk
    /// copies — and the non-canonicalizing [`seal`](Self::seal) puts it back
    /// keyed by the root it produces, ready for the caller's next commit. A
    /// slot miss (first commit, external root change, canonicalize) falls
    /// back to exactly [`apply`](Self::apply)'s fresh open. The persisted
    /// bytes are identical either way; the slot only removes the per-commit
    /// round trip through them.
    #[tracing::instrument(skip_all, name = "apply_batch_reusing")]
    pub async fn apply_reusing<S, I>(
        slot: &SpineSlot,
        tree: &Corpus,
        store: &S,
        version: Option<Version>,
        instructions: I,
        scope: WriteScope,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<blob::Load>
            + ConditionalSync
            + Clone,
        I: Stream<Item = Instruction> + ConditionalSend,
    {
        Self::open_batch(
            tree,
            store,
            version.into(),
            Replaced::default(),
            instructions,
            scope,
            Some(slot.clone()),
            Told::default(),
        )
        .await
    }

    /// [`apply_reusing`](Self::apply_reusing), putting what the batch finds of
    /// the facts it writes in `told`. It reads each to write it, so nothing is
    /// read for this.
    ///
    /// Under [`Stamp::Amend`], `tree` already carries writes under the version
    /// (a commit being amended), and this batch writes more under it. Datums
    /// are tagged with the version as in any versioned batch; the history each
    /// instruction records folds into what `tree` already records under it at
    /// the same history key, exactly as two writes within one batch fold. So
    /// applying a stream in two amending passes records what applying it in
    /// one pass records. That takes `replaced`, what the batches that wrote
    /// the version so far [replaced](Self::take_replaced): without it a value
    /// that one of them replaced for a moment can come back in a merge. It is
    /// empty for a batch that amends nothing.
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(skip_all, name = "apply_batch_reusing")]
    pub async fn apply_telling<S, I>(
        slot: &SpineSlot,
        tree: &Corpus,
        store: &S,
        stamp: Stamp,
        replaced: Replaced,
        instructions: I,
        scope: WriteScope,
        told: Told<'_>,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<blob::Load>
            + ConditionalSync
            + Clone,
        I: Stream<Item = Instruction> + ConditionalSend,
    {
        Self::open_batch(
            tree,
            store,
            stamp,
            replaced,
            instructions,
            scope,
            Some(slot.clone()),
            told,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_batch<S, I>(
        tree: &Corpus,
        store: &S,
        stamp: Stamp,
        mut replaced: Replaced,
        instructions: I,
        scope: WriteScope,
        slot: Option<SpineSlot>,
        told: Told<'_>,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<blob::Load>
            + ConditionalSync
            + Clone,
        I: Stream<Item = Instruction> + ConditionalSend,
    {
        // The batch reads through what it stages, so a value it spills is
        // readable before the commit writes it.
        let mut staged = ArchiveDelta::zero();
        let storage = DeltaOverlay::new(&staged, store);
        // Keys are built under the target tree's own format, read from the
        // manifest its root node carries. Writes preserve that format, so the
        // manifest captured here also governs the record entries appended
        // later and the root `seal` produces.
        let manifest = tree.manifest(&storage).await?;
        let spine = slot
            .as_ref()
            .and_then(|slot| slot.take(tree.root()))
            .unwrap_or_else(|| HitchhikerTree::open(tree));
        // Boxed, once for the batch: the pass is a large future, and each of
        // those above it is otherwise as large and copied whole.
        let (buffered, changed) = Box::pin(write_instructions_telling(
            spine,
            &storage,
            &mut staged,
            stamp,
            &manifest,
            instructions,
            scope,
            told,
            &mut replaced,
        ))
        .await?;
        Ok(Self {
            tree: buffered,
            manifest,
            changed,
            slot,
            base: tree.root().clone(),
            replaced,
            staged,
        })
    }

    /// Applies a further instruction stream to this still open batch, under
    /// its own `scope`, with the same semantics and version as the first.
    ///
    /// A commit uses it to write the facts it derives itself, such as an
    /// asset's `dialog.asset/size`, under
    /// [`Machinery`](WriteScope::Machinery) scope in the same batch as the
    /// application's own instructions, which stay under
    /// [`Application`](WriteScope::Application) scope. The batch counts as
    /// changed when either stream changed the indexes.
    ///
    /// `stamp` is [`Stamp::Continue`] where the batch opened under a version of
    /// its own, and [`Stamp::Amend`] where it amends one.
    pub async fn then_apply<S, I>(
        self,
        store: &S,
        stamp: Stamp,
        instructions: I,
        scope: WriteScope,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<blob::Load>
            + ConditionalSync
            + Clone,
        I: Stream<Item = Instruction> + ConditionalSend,
    {
        self.then_apply_telling(store, stamp, instructions, scope, Told::default())
            .await
    }

    /// [`then_apply`](Self::then_apply), handed what the earlier pass
    /// [`recorded`](Told::recorded) where the two may write one cell.
    pub async fn then_apply_telling<S, I>(
        mut self,
        store: &S,
        stamp: Stamp,
        instructions: I,
        scope: WriteScope,
        told: Told<'_>,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<blob::Load>
            + ConditionalSync
            + Clone,
        I: Stream<Item = Instruction> + ConditionalSend,
    {
        // Read through what the batch staged so far, as its first pass did.
        let storage = DeltaOverlay::new(&self.staged, store);
        let (tree, changed) = write_instructions_telling(
            self.tree,
            &storage,
            &mut self.staged,
            stamp,
            &self.manifest,
            instructions,
            scope,
            told,
            &mut self.replaced,
        )
        .await?;
        Ok(Self {
            tree,
            changed: self.changed || changed,
            ..self
        })
    }

    /// Drops a batch that changed nothing without sealing it, handing its
    /// spine back to the slot it came from.
    ///
    /// A batch that changed nothing left the spine as it found it, so the
    /// spine still persists as the root the batch opened over, and the
    /// caller's next commit can append to it instead of opening the root
    /// frame from bytes again. A batch that did change something is simply
    /// dropped: its spine no longer persists as that root.
    pub fn release(self) {
        if !self.changed
            && let Some(slot) = self.slot
        {
            slot.put(self.base, self.tree);
        }
    }

    /// Takes what the batch replaced, with what the ones it amends did: for
    /// [`apply_telling`](Self::apply_telling), if its version is amended.
    pub fn take_replaced(&mut self) -> Replaced {
        take(&mut self.replaced)
    }

    /// Whether the applied instructions changed the indexes at all.
    ///
    /// A batch made entirely of no-ops (re-asserting values already in place,
    /// retracting absent facts) leaves the tree untouched and records no
    /// history; callers should mint no revision for it and drop the batch
    /// unsealed.
    pub fn changed(&self) -> bool {
        self.changed
    }

    /// The target tree's format [`Manifest`], captured at
    /// [`apply`](Self::apply) time.
    ///
    /// Record entries must be built under it (see
    /// [`RevisionRecord::entries`](crate::history::RevisionRecord::entries)):
    /// the record's value rides its key through the tree's own inline-vs-spill
    /// threshold, not the default.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Appends pre-built record entries (revision lineage records, which enter
    /// through this surface and never through instructions) to the open
    /// buffered tree.
    ///
    /// The entries become ordinary buffered ops: the single persist in
    /// [`seal`](Self::seal) covers them together with the batch's data, and
    /// readers see them through the same novelty-aware get and scan as any
    /// other buffered write.
    #[tracing::instrument(skip_all, name = "buffer_records")]
    pub async fn record<S>(
        mut self,
        store: &S,
        entries: impl Into<RecordEntries>,
    ) -> Result<Self, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Clone,
    {
        let RecordEntries { entries, spill } = entries.into();
        // A spilled record value is staged with the batch's other spills,
        // as the instruction path stages a spilling fact's.
        if let Some((_, bytes)) = spill {
            self.staged.stage_blob(Buffer::from(bytes));
        }
        let storage = DeltaOverlay::new(&self.staged, store);
        self.tree = self.tree.write_all(entries, &storage).await?;
        Ok(self)
    }

    /// Seals the whole batch, data and record entries alike, into `delta` with
    /// a single persist, returning the resulting tree.
    ///
    /// With `canonicalize` the buffers are flushed to the leaves first, so the
    /// result is the deterministic canonical form of its fact set. Without it
    /// the buffers are left in place and the result is the buffered form.
    ///
    /// **Both forms are publishable.** A node's hash covers its buffers as
    /// well as its links, so a buffered root identifies its content exactly:
    /// it reads (buffers merge over stored entries), diffs (the differential
    /// is novelty-aware), and pushes (its blocks carry the ops) like any other
    /// root. What the buffered form gives up is *canonicality*, meaning two
    /// replicas with the same facts hash differently if they flushed at
    /// different points. That costs convergence detection, not correctness: a
    /// fast-forward check compares roots, so such replicas fail to recognize
    /// each other as equal and do merge work that finds nothing.
    #[tracing::instrument(skip_all, name = "seal_batch")]
    pub async fn seal<S>(
        mut self,
        store: &S,
        delta: &mut ArchiveDelta,
        canonicalize: bool,
    ) -> Result<Corpus, DialogCorpusError>
    where
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Clone,
    {
        // The values the batch spilled go out with its nodes.
        for blob in self.staged.flush_blobs() {
            delta.stage_blob(blob);
        }
        // Every read goes through the delta: the nodes this batch sealed
        // and has not flushed are read back from it.
        let storage = DeltaOverlay::new(delta, store);
        let delta = delta.nodes();
        Ok(if canonicalize {
            // Canonicalizing consumes the spine (and drains every buffer, so
            // the batch's deferred flush decision is moot); a slot the batch
            // carried stays empty and the next commit opens fresh from the
            // canonical root.
            self.tree.canonicalize(&storage, delta).await?
        } else if let Some(slot) = self.slot {
            // The batch's writes deferred the flush policy; apply it once
            // over everything the batch accumulated, then serialize the
            // spine with its buffers intact and hand it back to the slot
            // keyed by the root it just produced, so the caller's next
            // commit appends to it instead of re-opening the frame from
            // bytes.
            let mut tree = self.tree.settle(&storage).await?;
            let root = tree.persist_mut(delta)?;
            let subject = tree.subject().clone();
            slot.put(root.clone(), tree);
            Corpus::at(subject, root)
        } else {
            // Settle the batch's deferred writes, then serialize the spine
            // with its buffers intact and seal the resulting root: the hash
            // covers the buffered ops, so this is a complete identity for
            // the tree's content.
            let subject = self.tree.subject().clone();
            let root = self.tree.settle(&storage).await?.persist(delta)?;
            Corpus::at(subject, root)
        })
    }
}

/// Applies `instructions` to `tree` through the write buffer, returning whether
/// the batch changed the indexes.
///
/// The one-shot composition of [`BufferedBatch::apply`] and
/// [`BufferedBatch::seal`], for callers with no record entries to interleave
/// (the commit path has, and uses the three-step [`BufferedBatch`] surface
/// directly). See those for the semantics, including why both the canonical
/// and the buffered form are publishable.
#[tracing::instrument(skip_all, name = "apply_buffered")]
pub async fn apply_buffered<S, I>(
    tree: &mut Corpus,
    store: &S,
    delta: &mut ArchiveDelta,
    version: Option<Version>,
    instructions: I,
    canonicalize: bool,
) -> Result<bool, DialogCorpusError>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<blob::Load>
        + ConditionalSync
        + Clone,
    I: Stream<Item = Instruction> + ConditionalSend,
{
    let batch =
        BufferedBatch::apply(tree, store, version, instructions, WriteScope::Application).await?;
    let changed = batch.changed();
    *tree = batch.seal(store, delta, canonicalize).await?;
    Ok(changed)
}

/// [`apply_buffered`] with a live spine carried across commits through
/// `slot`: see [`BufferedBatch::apply_reusing`] for the reuse contract.
#[tracing::instrument(skip_all, name = "apply_buffered_reusing")]
pub async fn apply_buffered_reusing<S, I>(
    slot: &SpineSlot,
    tree: &mut Corpus,
    store: &S,
    delta: &mut ArchiveDelta,
    version: Option<Version>,
    instructions: I,
    canonicalize: bool,
) -> Result<bool, DialogCorpusError>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<blob::Load>
        + ConditionalSync
        + Clone,
    I: Stream<Item = Instruction> + ConditionalSend,
{
    let batch = BufferedBatch::apply_reusing(
        slot,
        tree,
        store,
        version,
        instructions,
        WriteScope::Application,
    )
    .await?;
    let changed = batch.changed();
    *tree = batch.seal(store, delta, canonicalize).await?;
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use dialog_search_tree::helpers::{canonical, test_subject};
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;
    use dialog_capability::{Provider, Resume};
    use dialog_common::Buffer;
    use dialog_effects::archive::ArchiveError;
    use dialog_effects::blob;
    use dialog_search_tree::{DialogSearchTreeError, nodes};
    use std::collections::HashSet;
    use std::future::poll_fn;
    use std::mem;
    use std::sync::{Arc, Mutex};
    use std::task::Poll;

    use crate::ArchiveDelta;
    use dialog_search_tree::helpers::{Blocks, Holding, ObservingBlocks, ReadEvent};

    use futures_util::{StreamExt as _, stream};

    use super::{
        BufferedBatch, CorpusNode, HitchhikerTree, SpineSlot, Told, WriteScope, apply_buffered,
    };
    use crate::history::{Edition, Origin, Version};
    use crate::key::FromKey as _;
    use crate::tree::{Corpus, CorpusExt as _};
    use crate::tree::{Replaced, Stamp};
    use crate::{
        Asset, AttributeKey, BlobChange, BlobIndexExt as _, Datum, DialogCorpusError, EntityKey,
        Fact, Instruction, State, Value, blob_changes,
    };
    use futures_util::TryStreamExt as _;

    fn store() -> Blocks {
        Blocks::new()
    }

    fn assert_of(entity: &str, value: &str) -> Instruction {
        Instruction::Assert(
            Fact {
                the: "test/field".parse().unwrap(),
                of: entity.parse().unwrap(),
                is: Value::String(value.to_string()),
            },
            crate::Cardinality::Many,
        )
    }

    fn replace_of(entity: &str, value: &str) -> Instruction {
        Instruction::Assert(
            Fact {
                the: "test/field".parse().unwrap(),
                of: entity.parse().unwrap(),
                is: Value::String(value.to_string()),
            },
            crate::Cardinality::One,
        )
    }

    fn retract_of(entity: &str, value: &str) -> Instruction {
        Instruction::Retract(Fact {
            the: "test/field".parse().unwrap(),
            of: entity.parse().unwrap(),
            is: Value::String(value.to_string()),
        })
    }

    /// Writing and sealing a batch hold no room for what most batches do not
    /// run: rebuilding a tree from the ground, planting one, and replaying
    /// writes into the leaves. The size of a future is copied with every
    /// move of it and of each future above it, so a branch that takes much
    /// room is boxed where it starts, or it makes every commit dearer.
    ///
    /// The bound is on the shape and not a budget to use up. Where a change
    /// passes it, look for the branch that is held in place.
    #[dialog_common::test]
    async fn it_holds_no_room_for_what_most_batches_do_not_run() -> Result<()> {
        const ROOM: usize = 4096;

        let store = store();
        let tree = Corpus::empty_in(test_subject());
        let slot = SpineSlot::new();
        let writing = BufferedBatch::apply_telling(
            &slot,
            &tree,
            &store,
            Stamp::Fresh(Version::new(Origin::from([7u8; 32]), Edition::new(1))),
            Replaced::default(),
            stream::iter(vec![assert_of("user:1", "resident")]),
            WriteScope::Application,
            Told::default(),
        );
        let room = mem::size_of_val(&writing);
        assert!(room < ROOM, "writing a batch takes {room} bytes");
        let batch = writing.await?;

        let mut delta = ArchiveDelta::zero();
        let sealing = batch.seal(&store, &mut delta, false);
        let room = mem::size_of_val(&sealing);
        assert!(room < ROOM, "sealing a batch takes {room} bytes");
        sealing.await?;
        Ok(())
    }

    /// A batch asked to tell what it found of the facts it retracts tells
    /// each in order, reads no block more than one not asked, and seals the
    /// same tree.
    #[dialog_common::test]
    async fn it_tells_what_it_retracted_at_no_read() -> Result<()> {
        use super::{SpineSlot, Stamp};
        use crate::helpers::CountingBlocks;

        let store = CountingBlocks::new();
        let version = |edition| Version::new(Origin::from([7u8; 32]), Edition::new(edition));
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        let entities: Vec<String> = (0..600).map(|at| format!("user:{at}")).collect();
        apply_buffered(
            &mut tree,
            &store,
            &mut delta,
            Some(version(1)),
            stream::iter(entities.iter().map(|of| assert_of(of, "resident"))),
            true,
        )
        .await?;
        store.flush(&mut delta);

        for (at, of) in entities.iter().enumerate().step_by(37) {
            let writes = || {
                stream::iter(vec![
                    retract_of(of, "absent"),
                    retract_of(of, "resident"),
                    retract_of(of, "resident"),
                ])
            };
            let edition = version(2);
            store.reset();
            let silent = BufferedBatch::apply_reusing(
                &SpineSlot::new(),
                &tree,
                &store,
                Some(edition),
                writes(),
                WriteScope::Application,
            )
            .await?;
            let silent = silent
                .seal(&store, &mut ArchiveDelta::zero(), false)
                .await?;
            let reads = store.reads();
            assert!(reads > 0, "a cold batch reads");
            store.reset();
            let mut told = Vec::new();
            let telling = BufferedBatch::apply_telling(
                &SpineSlot::new(),
                &tree,
                &store,
                Stamp::Fresh(edition),
                Replaced::default(),
                writes(),
                WriteScope::Application,
                Told {
                    retracted: Some(&mut told),
                    ..Told::default()
                },
            )
            .await?;
            let telling = telling
                .seal(&store, &mut ArchiveDelta::zero(), false)
                .await?;
            assert_eq!(store.reads(), reads, "retraction {at}");
            assert_eq!(telling.root(), silent.root());
            let told: Vec<(Value, bool)> = told
                .into_iter()
                .map(|(fact, held)| (fact.is, held))
                .collect();
            assert_eq!(
                told,
                [
                    (Value::String("absent".into()), false),
                    (Value::String("resident".into()), true),
                    (Value::String("resident".into()), false),
                ]
            );
        }
        Ok(())
    }

    /// A batch lands afterwards what it was told it did nothing for, and
    /// seals the tree one pass over the same writes would: the versions its
    /// first pass withdrew of the value stay cited. Nothing is read for that,
    /// as the tree holds nothing under a version no commit has written yet.
    #[dialog_common::test]
    async fn it_lands_what_it_did_nothing_for_at_no_read() -> Result<()> {
        use super::{SpineSlot, Stamp};
        use crate::helpers::CountingBlocks;
        use crate::{Cardinality, ValueDataType};
        use dialog_search_tree::helpers::Holding;

        let store = CountingBlocks::new();
        let version = |edition| Version::new(Origin::from([7u8; 32]), Edition::new(edition));
        let count = |of: &str, is: Value| Fact {
            the: "test/field".parse().unwrap(),
            of: of.parse().unwrap(),
            is,
        };
        // Two numbers, one of which reads as the other to two places.
        let near = Value::Float(4.369);
        let written = near
            .clone()
            .viewed_as(ValueDataType::DecimalPlaces(2))
            .expect("a number is read to two places");
        let entities: Vec<String> = (0..600).map(|at| format!("user:{at}")).collect();
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        for (edition, is) in [(1, &written), (2, &near)] {
            let writes: Vec<_> = entities
                .iter()
                .map(|of| Instruction::Assert(count(of, is.clone()), Cardinality::Many))
                .collect();
            let writes = stream::iter(writes);
            apply_buffered(
                &mut tree,
                &store,
                &mut delta,
                Some(version(edition)),
                writes,
                true,
            )
            .await?;
            store.flush(&mut delta);
        }

        // Keeps the nodes read, as a replica does.
        let held = Holding::new(&store);
        let of = "user:300";
        let retract = |is: &Value| Instruction::Retract(count(of, is.clone()));
        let assert = |cardinality| Instruction::Assert(count(of, written.clone()), cardinality);
        let (mut unchanged, mut recorded) = (Vec::new(), Vec::new());
        // The newest claim, 4.369, reads as the `decimal:2` 4.36 written.
        let batch = BufferedBatch::apply_telling(
            &SpineSlot::new(),
            &tree,
            &held,
            Stamp::Fresh(version(3)),
            Replaced::default(),
            stream::iter(vec![retract(&written), assert(Cardinality::One)]),
            WriteScope::Application,
            Told {
                unchanged: Some(&mut unchanged),
                recorded: Some(&mut recorded),
                ..Told::default()
            },
        )
        .await?;
        assert_eq!(unchanged, [count(of, written.clone())]);
        store.reset();
        let batch = batch
            .then_apply_telling(
                &held,
                Stamp::Fresh(version(3)),
                stream::iter(vec![retract(&near), assert(Cardinality::Many)]),
                WriteScope::Application,
                Told {
                    recorded: Some(&mut recorded),
                    ..Told::default()
                },
            )
            .await?;
        assert_eq!(store.reads(), 0, "the cell is read already");
        let landed = batch.seal(&held, &mut ArchiveDelta::zero(), true).await?;

        let once = BufferedBatch::apply_reusing(
            &SpineSlot::new(),
            &tree,
            &held,
            Some(version(3)),
            stream::iter(vec![
                retract(&written),
                retract(&near),
                assert(Cardinality::Many),
            ]),
            WriteScope::Application,
        )
        .await?
        .seal(&held, &mut ArchiveDelta::zero(), true)
        .await?;
        assert_eq!(landed.root(), once.root());
        Ok(())
    }

    /// The passes of one commit, drawn at random, make the tree that one pass
    /// with all of their writes makes, whether they share a spine or each
    /// opens its own.
    #[dialog_common::test]
    async fn it_amends_to_the_tree_one_pass_makes() -> Result<()> {
        use super::SpineSlot;

        let version = |edition| Version::new(Origin::from([7u8; 32]), Edition::new(edition));
        for seed in 0..300 {
            let store = store();
            let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
            let mut draw = |below: usize| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % below as u64) as usize
            };
            let mut writes = |most: usize| -> Vec<Instruction> {
                (0..1 + draw(most))
                    .map(|_| {
                        let of = ["user:1", "user:2"][draw(2)];
                        let value = ["red", "blue", "green", "gold"][draw(4)];
                        match draw(4) {
                            0 | 1 => replace_of(of, value),
                            2 => assert_of(of, value),
                            _ => retract_of(of, value),
                        }
                    })
                    .collect()
            };
            let mut base = Corpus::empty_in(test_subject());
            for edition in 1..4 {
                let mut delta = ArchiveDelta::zero();
                let writes = stream::iter(writes(5));
                apply_buffered(
                    &mut base,
                    &store,
                    &mut delta,
                    Some(version(edition)),
                    writes,
                    true,
                )
                .await?;
                store.flush(delta.nodes());
            }
            let passes = [writes(4), writes(4), writes(4)];
            let mut roots = Vec::new();
            for (passes, held) in [
                (vec![passes.concat()], true),
                (passes.to_vec(), true),
                (passes.to_vec(), false),
            ] {
                let mut slot = SpineSlot::new();
                let mut replaced = Replaced::default();
                let mut tree = base.clone();
                for (at, pass) in passes.into_iter().enumerate() {
                    if !held {
                        slot = SpineSlot::new();
                    }
                    let mut batch = BufferedBatch::open_batch(
                        &tree,
                        &store,
                        match at {
                            0 => Stamp::Fresh(version(4)),
                            _ => Stamp::Amend(version(4)),
                        },
                        replaced,
                        stream::iter(pass),
                        WriteScope::Application,
                        Some(slot.clone()),
                        Told::default(),
                    )
                    .await?;
                    replaced = batch.take_replaced();
                    let mut delta = ArchiveDelta::zero();
                    tree = batch.seal(&store, &mut delta, false).await?;
                    store.flush(delta.nodes());
                }
                let canonical = HitchhikerTree::open(&tree)
                    .canonicalize(&store, &mut dialog_search_tree::Delta::zero())
                    .await?;
                roots.push(canonical.root().clone());
            }
            assert_eq!(roots[0], roots[1], "seed {seed}, over one spine");
            assert_eq!(roots[0], roots[2], "seed {seed}, over a spine each");

            let [first, rest @ ..] = passes;
            let scope = WriteScope::Application;
            let first = stream::iter(first);
            let mut batch =
                BufferedBatch::apply(&base, &store, Some(version(4)), first, scope).await?;
            for pass in rest {
                let stamp = Stamp::Continue(version(4));
                batch = batch
                    .then_apply(&store, stamp, stream::iter(pass), scope)
                    .await?;
            }
            let mut delta = ArchiveDelta::zero();
            let tree = batch.seal(&store, &mut delta, false).await?;
            store.flush(delta.nodes());
            let canonical = HitchhikerTree::open(&tree)
                .canonicalize(&store, &mut dialog_search_tree::Delta::zero())
                .await?;
            assert_eq!(&roots[0], canonical.root(), "seed {seed}, in one batch");
        }
        Ok(())
    }

    /// What a batch lands afterwards in the cells it did nothing in, drawn at
    /// random, makes the tree that one pass with all of the writes makes.
    #[dialog_common::test]
    async fn it_lands_afterwards_the_tree_one_pass_makes() -> Result<()> {
        use super::SpineSlot;

        let version = |edition| Version::new(Origin::from([7u8; 32]), Edition::new(edition));
        let mut landed = 0;
        for seed in 0..600 {
            let store = store();
            let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
            let mut draw = |below: usize| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % below as u64) as usize
            };
            let mut writes = |most: usize| -> Vec<Instruction> {
                (0..1 + draw(most))
                    .map(|_| {
                        let of = ["user:1", "user:2"][draw(2)];
                        let value = ["red", "blue", "green"][draw(3)];
                        match draw(4) {
                            0 | 1 => replace_of(of, value),
                            2 => assert_of(of, value),
                            _ => retract_of(of, value),
                        }
                    })
                    .collect()
            };
            let mut base = Corpus::empty_in(test_subject());
            for edition in 1..4 {
                let mut delta = ArchiveDelta::zero();
                let writes = stream::iter(writes(5));
                let version = Some(version(edition));
                apply_buffered(&mut base, &store, &mut delta, version, writes, true).await?;
                store.flush(delta.nodes());
            }
            let (first, mut later) = (writes(4), writes(4));
            let (mut unchanged, mut recorded) = (Vec::new(), Vec::new());
            let batch = BufferedBatch::apply_telling(
                &SpineSlot::new(),
                &base,
                &store,
                Stamp::Fresh(version(4)),
                Replaced::default(),
                stream::iter(first.clone()),
                WriteScope::Application,
                Told {
                    unchanged: Some(&mut unchanged),
                    recorded: Some(&mut recorded),
                    ..Told::default()
                },
            )
            .await?;
            later.retain(|write| match write {
                Instruction::Assert(fact, _) | Instruction::Retract(fact) => {
                    unchanged.iter().any(|held| held.of == fact.of)
                }
                _ => false,
            });
            if later.is_empty() {
                continue;
            }
            landed += 1;
            let batch = batch
                .then_apply_telling(
                    &store,
                    Stamp::Fresh(version(4)),
                    stream::iter(later.clone()),
                    WriteScope::Application,
                    Told {
                        recorded: Some(&mut recorded),
                        ..Told::default()
                    },
                )
                .await?;
            let twice = batch.seal(&store, &mut ArchiveDelta::zero(), true).await?;
            let once = BufferedBatch::apply_reusing(
                &SpineSlot::new(),
                &base,
                &store,
                Some(version(4)),
                stream::iter([first, later].concat()),
                WriteScope::Application,
            )
            .await?
            .seal(&store, &mut ArchiveDelta::zero(), true)
            .await?;
            assert_eq!(twice.root(), once.root(), "seed {seed}, in two passes");
        }
        assert!(landed > 100, "{landed} landed something afterwards");
        Ok(())
    }

    /// A batch that changed nothing hands its spine back when released, keyed
    /// by the root it opened over, and the next commit appends to it with
    /// the bytes a fresh open would write. A batch that changed something
    /// hands nothing back.
    #[dialog_common::test]
    async fn it_hands_the_spine_back_when_a_batch_changed_nothing() -> Result<()> {
        use super::{SpineSlot, apply_buffered_reusing};

        let store = store();
        let version = |edition| Version::new(Origin::from([7u8; 32]), Edition::new(edition));
        let slot = SpineSlot::new();
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        apply_buffered_reusing(
            &slot,
            &mut tree,
            &store,
            &mut delta,
            Some(version(1)),
            stream::iter(vec![assert_of("user:alice", "resident")]),
            false,
        )
        .await?;
        delta.flush_into(&store);
        assert_eq!(
            slot.root().as_ref(),
            Some(tree.root()),
            "the seal holds the spine"
        );

        let noop = BufferedBatch::apply_reusing(
            &slot,
            &tree,
            &store,
            Some(version(2)),
            stream::iter(vec![retract_of("user:bob", "absent")]),
            WriteScope::Application,
        )
        .await?;
        assert!(!noop.changed());
        assert_eq!(slot.root(), None, "the batch took the spine");
        noop.release();
        assert_eq!(
            slot.root().as_ref(),
            Some(tree.root()),
            "a batch that changed nothing hands the spine back"
        );

        let mut reused = tree.clone();
        let mut delta = ArchiveDelta::zero();
        apply_buffered_reusing(
            &slot,
            &mut reused,
            &store,
            &mut delta,
            Some(version(2)),
            stream::iter(vec![assert_of("user:carol", "resident")]),
            false,
        )
        .await?;
        let mut fresh = tree.clone();
        apply_buffered(
            &mut fresh,
            &store,
            &mut ArchiveDelta::zero(),
            Some(version(2)),
            stream::iter(vec![assert_of("user:carol", "resident")]),
            false,
        )
        .await?;
        assert_eq!(
            reused.root(),
            fresh.root(),
            "the handed-back spine writes what a fresh open writes"
        );
        delta.flush_into(&store);

        let changed = BufferedBatch::apply_reusing(
            &slot,
            &reused,
            &store,
            Some(version(3)),
            stream::iter(vec![assert_of("user:dave", "resident")]),
            WriteScope::Application,
        )
        .await?;
        assert!(changed.changed());
        changed.release();
        assert_eq!(
            slot.root(),
            None,
            "a batch that changed something hands nothing back"
        );
        Ok(())
    }

    /// Many sequential buffered commits must retain every fact.
    ///
    /// A branch commits repeatedly, each batch reopening the tree from the
    /// previously sealed root and persisting its spine. Every fact asserted
    /// this way must still be readable at the end: if a batch's buffered ops
    /// are dropped when the next one reopens and reseals the spine, the facts
    /// vanish silently and a replica reports a fraction of what it committed.
    #[dialog_common::test]
    async fn it_retains_every_fact_across_many_buffered_commits() -> Result<()> {
        use crate::tree::CorpusExt as _;

        const COMMITS: usize = 200;

        let store = store();
        let mut tree = Corpus::empty_in(test_subject());
        for i in 0..COMMITS {
            let mut delta = ArchiveDelta::zero();
            apply_buffered(
                &mut tree,
                &store,
                &mut delta,
                Some(Version::new(
                    Origin::from([7u8; 32]),
                    Edition::new(i as u64 + 1),
                )),
                stream::iter(vec![assert_of(&format!("user:{i}"), "resident")]),
                false,
            )
            .await?;
            delta.flush_into(&store);
        }

        let the = "test/field".parse().unwrap();
        let mut found = 0usize;
        for i in 0..COMMITS {
            let of = format!("user:{i}").parse().unwrap();
            if !tree.select_data(store.clone(), &of, &the).await?.is_empty() {
                found += 1;
            }
        }
        assert_eq!(
            found, COMMITS,
            "every buffered commit's fact must survive the following commits"
        );
        Ok(())
    }

    /// Writing the revision record after a buffered batch must not drop the
    /// batch's buffered ops.
    ///
    /// The commit path applies instructions through the buffer and then writes
    /// the revision record into the same tree via `record`, which goes through
    /// the canonical edit path. If that edit does not carry the buffered ops
    /// across, the commit publishes a root missing everything still buffered,
    /// and the branch loses those facts.
    #[dialog_common::test]
    async fn it_keeps_buffered_ops_when_the_revision_record_is_written() -> Result<()> {
        use crate::key::FromKey as _;
        use crate::tree::CorpusExt as _;

        let store = store();
        let mut tree = Corpus::empty_in(test_subject());

        // Enough commits that the spine grows and the buffers matter, each one
        // buffering its batch and then writing a record entry, as a commit does.
        const COMMITS: usize = 300;
        for i in 0..COMMITS {
            let mut delta = ArchiveDelta::zero();
            apply_buffered(
                &mut tree,
                &store,
                &mut delta,
                None,
                stream::iter(vec![assert_of(&format!("user:{i}"), "resident")]),
                false,
            )
            .await?;

            // The record write the commit path performs on the same tree.
            let fact = Fact {
                the: "test/record".parse().unwrap(),
                of: format!("rev:{i}").parse().unwrap(),
                is: Value::String(format!("{i}")),
            };
            let entity_key =
                crate::EntityKey::from_fact(&fact, &dialog_search_tree::Manifest::default());
            let attribute_key = crate::AttributeKey::from_key(&entity_key);
            let added = crate::State::Added(crate::Datum::for_fact(&fact));
            tree.record(
                &store,
                &mut delta,
                vec![
                    (entity_key.into_key(), added.clone()),
                    (attribute_key.into_key(), added),
                ]
                .into(),
            )
            .await?;

            delta.flush_into(&store);
        }

        let the = "test/field".parse().unwrap();
        let mut found = 0usize;
        for i in 0..COMMITS {
            let of = format!("user:{i}").parse().unwrap();
            if !tree.select_data(store.clone(), &of, &the).await?.is_empty() {
                found += 1;
            }
        }
        assert_eq!(
            found, COMMITS,
            "writing the revision record must not drop buffered facts"
        );
        Ok(())
    }

    /// The buffered write path must land on the *same canonical root* as the
    /// direct path for the same instructions.
    ///
    /// This is what makes buffering safe to put under the commit path: the root
    /// a peer sees, adopts by hash, and diffs is unchanged, so every frugal pull
    /// scenario keeps working. Deletes and replaces are included because they
    /// are the read-modify-write cases, where the buffered path has to consult
    /// its own buffers to find the priors it supersedes.
    #[dialog_common::test]
    async fn it_lands_on_the_same_root_as_the_direct_path() -> Result<()> {
        // Built per run: `Instruction` is not `Clone`, and both paths must see
        // the identical stream.
        fn batches() -> Vec<Vec<Instruction>> {
            vec![
                vec![assert_of("user:1", "a"), assert_of("user:2", "b")],
                vec![replace_of("user:1", "c")],
                vec![assert_of("user:3", "d"), retract_of("user:2", "b")],
                vec![replace_of("user:3", "e"), assert_of("user:4", "f")],
                vec![retract_of("user:4", "f")],
            ]
        }

        let direct_store = store();
        let mut direct = Corpus::empty_in(test_subject());
        for batch in batches() {
            let mut delta = ArchiveDelta::zero();
            direct
                .apply_versioned(&direct_store, &mut delta, None, stream::iter(batch))
                .await?;
            delta.flush_into(&direct_store);
        }

        let buffered_store = store();
        let mut buffered = Corpus::empty_in(test_subject());
        for batch in batches() {
            let mut delta = ArchiveDelta::zero();
            apply_buffered(
                &mut buffered,
                &buffered_store,
                &mut delta,
                None,
                stream::iter(batch),
                true,
            )
            .await?;
            delta.flush_into(&buffered_store);
        }

        assert_eq!(
            direct.root(),
            buffered.root(),
            "the buffered path must produce the byte-identical canonical root"
        );
        Ok(())
    }

    /// `batch`, each instruction ready only when asked for a second time, so
    /// a writer cannot take the next one while it has one in hand.
    fn one_at_a_time(batch: Vec<Instruction>) -> impl futures_util::Stream<Item = Instruction> {
        stream::iter(batch).then(|instruction| async {
            let mut asked = false;
            poll_fn(|context| {
                if mem::replace(&mut asked, true) {
                    return Poll::Ready(());
                }
                context.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
            instruction
        })
    }

    /// `blocks` as a replica that starts with none of them reads them: a
    /// node is held once it has been read, and until then a read that looks
    /// only at what is held finds nothing.
    #[derive(Clone)]
    struct Replica<'a> {
        blocks: Holding<'a, ObservingBlocks>,
        held: Arc<Mutex<HashSet<dialog_common::Blake3Hash>>>,
    }

    impl<'a> Replica<'a> {
        fn cold(blocks: &'a ObservingBlocks) -> Self {
            Self {
                blocks: Holding::new(blocks),
                held: Arc::default(),
            }
        }
    }

    impl Provider<nodes::Read<CorpusNode>> for Replica<'_> {
        fn execute<'a>(
            &'a self,
            mut read: nodes::Read<CorpusNode>,
        ) -> Resume<'a, Result<Option<CorpusNode>, DialogSearchTreeError>> {
            let mut held = self.held.lock().expect("not poisoned");
            if read.local && !held.contains(&read.name) {
                return Resume::now(Ok(None));
            }
            held.insert(read.name.clone());
            read.local = false;
            read.perform(&self.blocks)
        }
    }

    impl Provider<nodes::Preload<CorpusNode>> for Replica<'_> {
        fn execute<'a>(&'a self, _preload: nodes::Preload<CorpusNode>) -> Resume<'a, ()> {
            Resume::now(())
        }
    }

    #[dialog_capability::provider]
    impl Provider<blob::Load> for Replica<'_> {
        async fn execute(&self, load: blob::Load) -> Result<Option<Buffer>, ArchiveError> {
            load.perform(&self.blocks).await
        }
    }

    /// Writes `batch` over `tree` as a commit does, and leaves what it
    /// buffered in its buffers.
    async fn commit(
        tree: &mut Corpus,
        blocks: &ObservingBlocks,
        edition: u64,
        batch: impl futures_util::Stream<Item = Instruction> + dialog_common::ConditionalSend,
    ) -> Result<()> {
        let version = Version::new(Origin::from([7u8; 32]), Edition::new(edition));
        let storage = Replica::cold(blocks);
        let mut delta = ArchiveDelta::zero();
        apply_buffered(tree, &storage, &mut delta, Some(version), batch, false).await?;
        delta.flush_into(blocks.blocks());
        Ok(())
    }

    /// What an instruction finds of its cell comes from the writes before it
    /// in the batch and not from what was read ahead for it: two facts of one
    /// cell, in either order, leave what they leave written one at a time.
    #[dialog_common::test]
    async fn it_sees_an_earlier_write_of_the_batch_past_what_it_read_ahead() -> Result<()> {
        let pairs: Vec<fn() -> [Instruction; 2]> = vec![
            || [replace_of("user:1", "b"), replace_of("user:1", "c")],
            || [replace_of("user:1", "a"), replace_of("user:1", "b")],
            || [assert_of("user:1", "b"), replace_of("user:1", "c")],
            || [assert_of("user:1", "a"), retract_of("user:1", "a")],
            || [retract_of("user:1", "a"), replace_of("user:1", "b")],
            || [assert_of("user:1", "b"), retract_of("user:1", "b")],
        ];
        let standing = |tree: Corpus, blocks: ObservingBlocks| async move {
            let (of, the) = ("user:1".parse()?, "test/field".parse()?);
            let rows = tree.select_record(blocks, &of, &the).await?;
            Ok::<_, anyhow::Error>(rows.into_iter().map(|fact| fact.is).collect::<Vec<_>>())
        };
        for (at, pair) in pairs.into_iter().enumerate() {
            for reversed in [false, true] {
                let mut left = Vec::new();
                for together in [true, false] {
                    let blocks = ObservingBlocks::new();
                    let mut tree = Corpus::empty_in(test_subject());
                    let first = stream::iter([assert_of("user:1", "a")]);
                    commit(&mut tree, &blocks, 1, first).await?;
                    let mut batch: Vec<Instruction> = pair().into();
                    if reversed {
                        batch.reverse();
                    }
                    let last = batch[1].clone();
                    if together {
                        commit(&mut tree, &blocks, 2, stream::iter(batch)).await?;
                    } else {
                        commit(&mut tree, &blocks, 2, one_at_a_time(batch)).await?;
                    }
                    let values = standing(tree.clone(), blocks).await?;
                    match last {
                        Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _) => {
                            assert!(values.contains(&fact.is))
                        }
                        Instruction::Retract(fact) => assert!(!values.contains(&fact.is)),
                    }
                    left.push((tree.root().clone(), values));
                }
                assert_eq!(left[0], left[1], "pair {at}, reversed {reversed}");
            }
        }
        Ok(())
    }

    /// Further writes of a batch look for what the batch recorded under its
    /// version in the batch alone, also where that is more than the buffers
    /// hold. So a second write to a claim reads no node, of a tree of which
    /// the replica held nothing before the batch, and leaves the root that one
    /// pass with all of the writes leaves.
    #[dialog_common::test]
    async fn it_continues_a_batch_without_reading_the_history() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut tree = Corpus::empty_in(test_subject());
        for edition in 1..4 {
            let held = (0..2_000).map(|at| assert_of(&format!("user:{edition}/{at}"), "red"));
            commit(&mut tree, &blocks, edition, stream::iter(held)).await?;
        }
        let version = Version::new(Origin::from([7u8; 32]), Edition::new(4));
        let scope = WriteScope::Application;
        let last = || replace_of("user:1/0", "green");
        for many in [1, 1_000] {
            let first: Vec<_> = (0..many)
                .map(|at| replace_of(&format!("user:1/{at}"), "blue"))
                .collect();
            let mut made = Vec::new();
            for stamp in [None, Some(Stamp::Continue(version))] {
                let storage = Replica::cold(&blocks);
                let mut writes = first.clone();
                if stamp.is_none() {
                    writes.push(last());
                }
                let writes = stream::iter(writes);
                let mut batch =
                    BufferedBatch::apply(&tree, &storage, Some(version), writes, scope).await?;
                blocks.reset();
                if let Some(stamp) = stamp {
                    let last = stream::iter([last()]);
                    batch = batch.then_apply(&storage, stamp, last, scope).await?;
                }
                assert!(blocks.read_log().is_empty(), "after {many}");
                let sealed = batch
                    .seal(&storage, &mut ArchiveDelta::zero(), false)
                    .await?;
                made.push(sealed.root().clone());
            }
            assert_eq!(made[0], made[1], "after {many}");
        }
        Ok(())
    }

    /// The instructions may come from a stream that may not be asked again
    /// once it has ended.
    #[dialog_common::test]
    async fn it_does_not_ask_for_instructions_past_their_end() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut tree = Corpus::empty_in(test_subject());
        let held = (0..2).map(|at| assert_of(&format!("user:{at}"), "a"));
        commit(&mut tree, &blocks, 1, stream::iter(held)).await?;

        let batch = stream::unfold(0, |at| async move {
            (at < 2).then(|| (replace_of(&format!("user:{at}"), "b"), at + 1))
        });
        commit(&mut tree, &blocks, 2, batch).await?;
        for at in 0..2 {
            let (of, the) = (format!("user:{at}").parse()?, "test/field".parse()?);
            let rows = tree.select_record(blocks.clone(), &of, &the).await?;
            let values: Vec<Value> = rows.into_iter().map(|fact| fact.is).collect();
            assert_eq!(values, vec![Value::String("b".into())]);
        }
        Ok(())
    }

    /// Nothing is read for the facts that follow one the batch refuses.
    #[dialog_common::test]
    async fn it_reads_nothing_for_what_follows_a_refused_fact() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut tree = Corpus::empty_in(test_subject());
        let held = (0..4_000).map(|at| assert_of(&format!("user:{at}"), &format!("{at:0>120}")));
        commit(&mut tree, &blocks, 1, stream::iter(held)).await?;
        let root = tree.root().clone();

        let batch = || {
            let mut batch: Vec<Instruction> = (0..200)
                .map(|at| replace_of(&format!("user:{}", at * 20), "b"))
                .collect();
            let reserved = Fact {
                the: "dialog.branch/revision".parse().unwrap(),
                of: "user:1".parse().unwrap(),
                is: Value::String("b".into()),
            };
            batch.insert(1, Instruction::Assert(reserved, crate::Cardinality::One));
            batch
        };
        let mut reads = Vec::new();
        for together in [true, false] {
            blocks.reset();
            let refused = if together {
                commit(&mut tree, &blocks, 2, stream::iter(batch())).await
            } else {
                commit(&mut tree, &blocks, 2, one_at_a_time(batch())).await
            };
            let error = refused.unwrap_err().downcast::<DialogCorpusError>()?;
            assert!(matches!(error, DialogCorpusError::ReservedRelation(_)));
            assert_eq!(tree.root(), &root);
            reads.push(blocks.read_log());
        }
        assert_eq!(reads[0], reads[1]);
        Ok(())
    }

    /// A batch whose reads go out together stores the tree of one that reads
    /// for one instruction at a time, block for block, over batches longer
    /// than the instructions held at once, of facts that share cells within a
    /// batch and between them. It reads the same nodes, each once, and at most
    /// one more: an instruction read for ahead of its turn doesn't know yet
    /// that an earlier one of its batch writes the cell it asks for.
    #[dialog_common::test]
    async fn it_reads_for_many_instructions_together_and_stores_the_same_tree() -> Result<()> {
        let mut state = 0x9e37_79b9_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let mut trees = [
            (Corpus::empty_in(test_subject()), ObservingBlocks::new()),
            (Corpus::empty_in(test_subject()), ObservingBlocks::new()),
        ];
        // How often a commit waits for reads with none already under way: over
        // a remote, its round trips.
        let waits_of = |blocks: &ObservingBlocks| {
            let (mut waits, mut open) = (0, 0);
            for (_, event) in blocks.events() {
                match event {
                    ReadEvent::Requested => {
                        waits += usize::from(open == 0);
                        open += 1;
                    }
                    ReadEvent::Completed => open -= 1,
                }
            }
            waits
        };
        let mut waits = Vec::new();
        let mut alone_for = Vec::new();
        for (edition, (writes, entities)) in [
            (2_000, 1_500),
            (600, 1_500),
            (300, 40),
            (2, 1),
            (600, 1_500),
        ]
        .into_iter()
        .enumerate()
        {
            let batch: Vec<Instruction> = (0..writes)
                .map(|_| {
                    let entity = format!("user:{}", next(entities));
                    let value = format!("{:0>120}", next(3));
                    match next(5) {
                        0 => retract_of(&entity, &value),
                        1 | 2 => replace_of(&entity, &value),
                        _ => assert_of(&entity, &value),
                    }
                })
                .collect();
            let edition = edition as u64 + 1;
            let [(together, ahead), (alone, single)] = &mut trees;
            ahead.reset();
            single.reset();
            commit(together, ahead, edition, stream::iter(batch.clone())).await?;
            commit(alone, single, edition, one_at_a_time(batch)).await?;
            assert_eq!(together.root(), alone.root());

            let reads = |blocks: &ObservingBlocks| {
                let mut reads = blocks.read_log();
                reads.sort();
                reads
            };
            let (ahead_of_turn, in_turn) = (reads(ahead), reads(single));
            assert!(
                ahead_of_turn.windows(2).all(|pair| pair[0] != pair[1]),
                "each node is read once"
            );
            assert!(
                in_turn.iter().all(|node| ahead_of_turn.contains(node)),
                "every node that is needed is read ahead"
            );
            assert!(
                ahead_of_turn.len() <= in_turn.len() + 1,
                "{} nodes read ahead for {}",
                ahead_of_turn.len(),
                in_turn.len()
            );
            alone_for.push((ahead.longest_solo_run(), single.longest_solo_run()));
            waits.push((waits_of(ahead), waits_of(single)));
        }
        let ahead: Vec<_> = waits.iter().map(|(ahead, _)| *ahead).collect();
        let most = [0, 3, 3, 2, 4];
        assert!(
            ahead.iter().zip(most).all(|(waits, most)| *waits <= most),
            "a round trip more, reading ahead and one by one: {waits:?}"
        );
        let (ahead, single) = alone_for[1];
        assert!(ahead <= 3 && single >= 8, "waits one by one: {alone_for:?}");
        Ok(())
    }

    /// A single batch that asserts a fact and retracts it again must cancel
    /// through the buffer: the retract sees the same-batch assert on the
    /// write target, so reads find nothing afterward, and with
    /// canonicalization the root is identical to the canonical path's root
    /// for the same batch. Covers both the flushed and the still-buffered
    /// form; the deeper cross-level variant is not reachable through
    /// `apply_buffered` (it opens the hitchhiker with default buffer sizes,
    /// so a two-instruction batch never cascades) and is pinned at the
    /// hitchhiker level instead.
    #[dialog_common::test]
    async fn it_cancels_a_same_batch_assert_and_retract_through_the_buffer() -> Result<()> {
        let the = "test/field".parse().unwrap();
        let of = "user:1".parse().unwrap();

        for canonicalize in [true, false] {
            let buffered_store = store();
            let mut tree = Corpus::empty_in(test_subject());
            let mut delta = ArchiveDelta::zero();
            let changed = apply_buffered(
                &mut tree,
                &buffered_store,
                &mut delta,
                None,
                stream::iter(vec![
                    assert_of("user:1", "resident"),
                    retract_of("user:1", "resident"),
                ]),
                canonicalize,
            )
            .await?;
            delta.flush_into(&buffered_store);

            assert!(
                changed,
                "canonicalize {canonicalize}: the batch wrote and unwrote, which is a change"
            );
            assert!(
                tree.select_data(buffered_store.clone(), &of, &the)
                    .await?
                    .is_empty(),
                "canonicalize {canonicalize}: the retract must cancel the same-batch assert"
            );

            if canonicalize {
                // The same batch through the canonical path on a fresh tree
                // must land on the identical root.
                let direct_store = store();
                let mut direct = Corpus::empty_in(test_subject());
                let mut direct_delta = ArchiveDelta::zero();
                direct
                    .apply_versioned(
                        &direct_store,
                        &mut direct_delta,
                        None,
                        stream::iter(vec![
                            assert_of("user:1", "resident"),
                            retract_of("user:1", "resident"),
                        ]),
                    )
                    .await?;
                assert_eq!(
                    tree.root(),
                    direct.root(),
                    "the cancelling pair must land on the canonical root"
                );
            }
        }
        Ok(())
    }

    /// Record entries appended through [`BufferedBatch::record`] are ordinary
    /// buffered ops covered by the batch's single seal.
    ///
    /// Two pins: sealing with canonicalize lands on the identical root the
    /// canonical path (`apply_versioned` + `record`) produces for the same
    /// data and entries, so the record's placement is not path-dependent; and
    /// sealing the buffered form keeps the record readable through the
    /// novelty-aware read path. `apply` itself must leave the base tree
    /// untouched, which is what makes dropping an unsealed no-op batch free.
    #[dialog_common::test]
    async fn it_seals_record_entries_with_the_batch_onto_the_canonical_root() -> Result<()> {
        fn version() -> Version {
            Version::new(Origin::from([7u8; 32]), Edition::new(1))
        }
        fn data() -> Vec<Instruction> {
            vec![assert_of("user:1", "resident"), assert_of("user:2", "b")]
        }
        fn entries() -> Vec<(crate::Key, State<Datum>)> {
            let fact = Fact {
                the: "test/record".parse().unwrap(),
                of: "rev:1".parse().unwrap(),
                is: Value::String("record".to_string()),
            };
            let entity_key = EntityKey::from_fact(&fact, &dialog_search_tree::Manifest::default());
            let attribute_key = AttributeKey::from_key(&entity_key);
            let added = State::Added(Datum::for_fact(&fact));
            vec![
                (entity_key.into_key(), added.clone()),
                (attribute_key.into_key(), added),
            ]
        }

        // The reference: data through the canonical edit path, then the
        // record, which stays buffered until the comparison drains it.
        let direct_store = store();
        let mut direct = Corpus::empty_in(test_subject());
        let mut direct_delta = ArchiveDelta::zero();
        direct
            .apply_versioned(
                &direct_store,
                &mut direct_delta,
                Some(version()),
                stream::iter(data()),
            )
            .await?;
        direct
            .record(&direct_store, &mut direct_delta, entries().into())
            .await?;

        // The batch surface, sealed canonical: the same fact set must land on
        // the byte-identical root.
        let batch_store = store();
        let base = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        let batch = BufferedBatch::apply(
            &base,
            &batch_store,
            Some(version()),
            stream::iter(data()),
            WriteScope::Application,
        )
        .await?;
        assert!(batch.changed(), "the data writes change the indexes");
        let batch = batch.record(&batch_store, entries()).await?;
        let sealed = batch.seal(&batch_store, &mut delta, true).await?;
        direct_delta.flush_into(&direct_store);
        assert_eq!(
            *sealed.root(),
            canonical(&direct, &direct_store).await?,
            "the batch-carried record must land on the canonical root"
        );
        assert_eq!(
            base.root(),
            Corpus::empty_in(test_subject()).root(),
            "applying a batch must not touch the base tree"
        );

        // The batch surface, sealed buffered: the record must read back
        // through the novelty-aware read path.
        let buffered_store = store();
        let mut delta = ArchiveDelta::zero();
        let batch = BufferedBatch::apply(
            &Corpus::empty_in(test_subject()),
            &buffered_store,
            Some(version()),
            stream::iter(data()),
            WriteScope::Application,
        )
        .await?;
        let batch = batch.record(&buffered_store, entries()).await?;
        let sealed = batch.seal(&buffered_store, &mut delta, false).await?;
        delta.flush_into(&buffered_store);
        let records = sealed
            .select_record(
                buffered_store.clone(),
                &"rev:1".parse()?,
                &"test/record".parse()?,
            )
            .await?;
        assert_eq!(records.len(), 1, "the record reads back from the buffers");
        assert_eq!(records[0].is, Value::String("record".to_string()));
        assert!(
            !sealed
                .select_data(buffered_store, &"user:1".parse()?, &"test/field".parse()?)
                .await?
                .is_empty(),
            "the batch's data survives alongside the record"
        );
        Ok(())
    }

    fn asset_version() -> Version {
        Version::new(Origin::from([3u8; 32]), Edition::new(0))
    }

    /// A commit writes the facts it derives under machinery scope after the
    /// application's own instructions, in one batch. An asset's fact then
    /// vouches for its content: the tree answers its size, and the
    /// differential names its bytes for push to ship.
    #[dialog_common::test]
    async fn it_records_an_asset_fact_under_machinery_scope() -> Result<()> {
        let store = store();
        let mut delta = ArchiveDelta::zero();
        let asset = Asset::new(b"asset bytes".to_vec());

        let batch = BufferedBatch::apply(
            &Corpus::empty_in(test_subject()),
            &store,
            Some(asset_version()),
            stream::iter(vec![assert_of("user:alice", "Alice")]),
            WriteScope::Application,
        )
        .await?;
        let batch = batch
            .then_apply(
                &store,
                Stamp::Continue(asset_version()),
                stream::iter(vec![Instruction::Assert(
                    asset.fact()?,
                    crate::Cardinality::Many,
                )]),
                WriteScope::Machinery,
            )
            .await?;
        assert!(batch.changed());
        let tree = batch.seal(&store, &mut delta, false).await?;
        delta.flush_into(&store);

        assert_eq!(
            tree.content_size(&store, asset.hash()).await?,
            Some(asset.size())
        );
        assert_eq!(tree.content_size(&store, &[0u8; 32]).await?, None);

        let changes: Vec<_> = blob_changes(Corpus::empty_in(test_subject()), tree, store.clone())
            .try_collect()
            .await?;
        assert_eq!(changes, vec![BlobChange::Added(*asset.hash())]);
        Ok(())
    }

    /// Application instructions cannot write an asset's fact, so its size
    /// is always the one a commit derived from the bytes.
    #[dialog_common::test]
    async fn it_refuses_an_asset_fact_from_an_application() -> Result<()> {
        let store = store();
        let asset = Asset::new(b"asset bytes".to_vec());
        let refused = BufferedBatch::apply(
            &Corpus::empty_in(test_subject()),
            &store,
            Some(asset_version()),
            stream::iter(vec![Instruction::Assert(
                asset.fact()?,
                crate::Cardinality::Many,
            )]),
            WriteScope::Application,
        )
        .await;
        assert!(matches!(
            refused,
            Err(DialogCorpusError::ReservedRelation(_))
        ));
        Ok(())
    }

    /// Application instructions may write what a command ended as
    /// (`dialog.command/status`), until it moves to a command the engine
    /// answers, and no other row of a command or a provider: the stack
    /// writes those as machinery (R39). Machinery may write them.
    #[dialog_common::test]
    async fn it_admits_only_a_commands_status_among_command_and_provider_rows() -> Result<()> {
        let store = store();
        let fact = |the: &str| -> Result<crate::Fact> {
            Ok(crate::Fact {
                the: the.parse()?,
                of: "cmd:1".parse()?,
                is: crate::Value::Boolean(true),
            })
        };
        let apply = |the: &'static str, scope: WriteScope| {
            let store = store.clone();
            async move {
                BufferedBatch::apply(
                    &Corpus::empty_in(test_subject()),
                    &store,
                    Some(asset_version()),
                    stream::iter(vec![Instruction::Assert(
                        fact(the)?,
                        crate::Cardinality::Many,
                    )]),
                    scope,
                )
                .await
                .map_err(anyhow::Error::from)
            }
        };
        assert!(
            apply("dialog.command/status", WriteScope::Application)
                .await?
                .changed(),
            "dialog.command/status is admitted"
        );
        for the in [
            "dialog.command/invoked",
            "dialog.command/answered",
            "dialog.command/failed",
            "dialog.command/unhandled",
            "dialog.command/progress",
            "dialog.provider/command",
            "dialog.commands/unhandled",
        ] {
            let refused = apply(the, WriteScope::Application)
                .await
                .map_err(|error| error.downcast::<DialogCorpusError>());
            assert!(
                matches!(refused, Err(Ok(DialogCorpusError::ReservedRelation(_)))),
                "{the} is refused"
            );
            assert!(
                apply(the, WriteScope::Machinery).await?.changed(),
                "{the} is machinery's"
            );
        }
        Ok(())
    }

    /// Application instructions may write what a page's path captured
    /// (`dialog.site.param/*`), and still not the rest of `dialog.site`.
    #[dialog_common::test]
    async fn it_admits_a_page_param_from_an_application() -> Result<()> {
        let store = store();
        let fact = |the: &str| -> Result<crate::Fact> {
            Ok(crate::Fact {
                the: the.parse()?,
                of: "site:1".parse()?,
                is: crate::Value::Entity("todo:1".parse()?),
            })
        };
        let batch = BufferedBatch::apply(
            &Corpus::empty_in(test_subject()),
            &store,
            Some(asset_version()),
            stream::iter(vec![Instruction::Assert(
                fact("dialog.site.param/todo")?,
                crate::Cardinality::Many,
            )]),
            WriteScope::Application,
        )
        .await?;
        assert!(batch.changed(), "dialog.site.param/todo is admitted");
        for the in ["dialog.site/param", "dialog.site.params/todo"] {
            let refused = BufferedBatch::apply(
                &Corpus::empty_in(test_subject()),
                &store,
                Some(asset_version()),
                stream::iter(vec![Instruction::Assert(
                    fact(the)?,
                    crate::Cardinality::Many,
                )]),
                WriteScope::Application,
            )
            .await;
            assert!(
                matches!(refused, Err(DialogCorpusError::ReservedRelation(_))),
                "{the} is refused"
            );
        }
        Ok(())
    }

    /// Application instructions write nothing under `dialog.rule/`: not
    /// the attributes a rule is stored as, which the engine writes when
    /// a rule is installed through its API, as machinery; not a name of
    /// their own, `dialog.rule/x`; nor the reports a branch answers of
    /// the rules it holds (R39). Nothing of a refused batch is written.
    #[dialog_common::test]
    async fn it_admits_nothing_under_dialog_rule_from_an_application() -> Result<()> {
        use crate::tree::{RULE_STORAGE, is_reserved, is_rule_storage};
        let store = store();
        let fact = |the: &str| -> Result<crate::Fact> {
            Ok(crate::Fact {
                the: the.parse()?,
                of: "rule:1".parse()?,
                is: crate::Value::String("v".into()),
            })
        };
        let block_count = || {
            let mut count = 0;
            store.volatile().retain_blocks(
                store.catalog().subject(),
                store.catalog().catalog_name(),
                |_| {
                    count += 1;
                    true
                },
            );
            count
        };
        let apply = |the: &'static str| {
            let store = store.clone();
            async move {
                BufferedBatch::apply(
                    &Corpus::empty_in(test_subject()),
                    &store,
                    Some(asset_version()),
                    stream::iter(vec![
                        assert_of("user:alice", "Alice"),
                        Instruction::Assert(fact(the)?, crate::Cardinality::Many),
                    ]),
                    WriteScope::Application,
                )
                .await
                .map_err(anyhow::Error::from)
            }
        };
        for the in RULE_STORAGE {
            assert!(is_rule_storage(the), "{the}");
        }
        for the in [
            "dialog.rule/source",
            "dialog.rule/conclusion",
            "dialog.rule/derives",
            "dialog.rule/reads",
            "dialog.rule/induces",
            "dialog.rule/on",
            "dialog.rule/x",
            "dialog.rule/invalid",
            "dialog.rule/quarantined",
            "dialog.rule/error",
            "dialog.rule/dormant",
            "dialog.rule/warning",
            "dialog.rule/bypassed",
            "dialog.rule/set-aside",
            "dialog.attribute/revoked",
            "dialog.rulex/source",
        ] {
            assert!(is_reserved(the), "{the}");
            let before = block_count();
            let refused = apply(the)
                .await
                .map_err(|error| error.downcast::<DialogCorpusError>());
            assert!(
                matches!(refused, Err(Ok(DialogCorpusError::ReservedRelation(_)))),
                "{the} is refused"
            );
            assert_eq!(block_count(), before, "{the} wrote blocks before refusing");
        }
        Ok(())
    }
}
