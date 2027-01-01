//! Hitchhiker (fractal / Bε) tree write buffering over the search tree.
//!
//! A [`HitchhikerTree`] holds the same content-addressed spine a
//! [`PersistentTree`] does, but every index node may carry a bounded buffer of
//! pending ops (its `novelty`). A write appends an op to the root's buffer;
//! when a buffer overflows it cascades one level down toward the leaves. The
//! expensive canonical rebuild is amortized across many writes instead of paid
//! eagerly on every one.
//!
//! The algorithm mirrors the reference hitchhiker tree's `enqueue`, with the
//! buffer grouped per child link (see [`crate::Novelty`]):
//!
//! - A **leaf** does not buffer. Ops that reach a leaf are deferred and applied
//!   through the canonical [`TransientTree`] insert/delete path, which reshapes
//!   exactly as a sequential edit would.
//! - An **index** routes each arriving op to the child link covering it (one
//!   binary search over the separators, the same rule stored routing uses) and
//!   merges it into that link's buffer, newest op for a key last.
//! - An **index that overflows** cascades one level down: each child receives
//!   its own link's buffer verbatim (the grouping already happened at enqueue,
//!   so there is no partition step) and the node's buffers are left empty.
//!
//! [`canonicalize`](HitchhikerTree::canonicalize) forces a full flush: every
//! buffer is pushed all the way to the leaves, leaving all `novelty` empty. The
//! result is the deterministic, history-independent canonical tree, byte for
//! byte identical to a sequential build of the same fact set.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::mem;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync};
use futures_util::future::try_join_all;
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt};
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
use crate::tree::{seam_cut_dissolves, value_in};
use crate::{
    Delta, DialogSearchTreeError, Distribution, Entry, Geometric, Key, Link, Manifest, Node,
    NodeBody, NoveltyEntry, NoveltyOp, PersistentNode, PersistentTree, Reading, SegmentEntry,
    Separator, TransientIndex, TransientNode, TransientRootParts, TransientSegment, TransientTree,
    Value, link_bounds,
};
use dialog_capability::{Provider, Subject};

/// The per-node op-count cap a buffered tree flushes at: the tree's expected
/// fanout (`2^fanout_n`, 256 under the default manifest), so a buffer holds
/// about one node's worth of links in ops before it cascades.
///
/// Calibrated on the on-disk bug-tracker benchmark (300 bugs, six-field
/// concept join): 64 -> 66ms, 256 -> 57ms, 1024 -> 111ms on the all-bugs
/// query. Too small and writes cascade constantly; too large and every read
/// that crosses a buffered node pays to project a big buffer over the leaves
/// beneath it. The count is the per-commit-cost knob: a commit re-encodes and
/// re-hashes the root frame, whose size the buffer dominates, while a smaller
/// buffer flushes (and pushes novelty toward the leaves) proportionally more
/// often. Overridden per tree by [`HitchhikerTree::with_op_buf_size`], or per
/// process by `DIALOG_TREE_OP_BUF` (experiment plumbing, native only).
fn op_buf_size(manifest: &Manifest) -> usize {
    usize::try_from(manifest.branch_factor()).unwrap_or(usize::MAX)
}

/// The per-node op-WEIGHT cap a buffered tree flushes at: the tree's node
/// size target (`max_segment`, 64 KiB under the default manifest), so a
/// buffer never carries more than about one node's worth of bytes. Disabled
/// when the manifest disables byte pacing (`max_segment == 0`).
///
/// The count cap bounds how many ops a buffer holds; this bounds their
/// BYTES, which is what actually rides the root frame into every per-commit
/// rewrite and every pushed operational block — a byte-heavy workload can
/// pack ~200 KB into 256 ops. At 64 KiB it cost a measured +17% replay on the
/// byte-heavy real workload. Buffered ops are metered with the manifest's
/// per-entry overhead, so this cap also implies a hard op-count bound.
/// Overridden per tree by [`HitchhikerTree::with_op_buf_bytes`], or per
/// process by `DIALOG_TREE_OP_BUF_BYTES` (experiment plumbing, native only;
/// explicit 0 disables the byte trigger).
fn op_buf_bytes(manifest: &Manifest) -> usize {
    match manifest.max_segment {
        0 => usize::MAX,
        target => target as usize,
    }
}

/// The process-wide `DIALOG_TREE_OP_BUF_BYTES` override, read once.
fn env_op_buf_bytes() -> Option<usize> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        static BYTES: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
        *BYTES.get_or_init(|| {
            match std::env::var("DIALOG_TREE_OP_BUF_BYTES")
                .ok()
                .and_then(|raw| raw.parse().ok())
            {
                Some(0) => Some(usize::MAX),
                other => other,
            }
        })
    }
    #[cfg(target_arch = "wasm32")]
    None
}

/// The process-wide `DIALOG_TREE_OP_BUF` override, read once.
fn env_op_buf_size() -> Option<usize> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        static SIZE: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
        *SIZE.get_or_init(|| {
            std::env::var("DIALOG_TREE_OP_BUF")
                .ok()
                .and_then(|raw| raw.parse().ok())
                .filter(|&size| size > 0)
        })
    }
    #[cfg(target_arch = "wasm32")]
    None
}

/// A boxed future returning an edited [`TransientNode`], the shape `enqueue`
/// returns so its recursion can be expressed as a plain `async fn` body inside a
/// `Box::pin`.
/// A future carrying the platform's conditional send-ness.
///
/// [`ConditionalSend`] cannot appear in a `dyn` bound directly (it is not an
/// auto trait), so it is lifted into a supertrait that can: the blanket impl
/// below makes every qualifying future one of these, and on wasm
/// `ConditionalSend` is vacuous, so the bound disappears exactly as it should.
pub trait ConditionalSendFuture: std::future::Future + ConditionalSend {}

impl<F> ConditionalSendFuture for F where F: std::future::Future + ConditionalSend {}

type NodeFuture<'a, Key, Value> = std::pin::Pin<
    Box<
        dyn ConditionalSendFuture<Output = Result<TransientNode<Key, Value>, DialogSearchTreeError>>
            + 'a,
    >,
>;

/// A boxed unit future, the shape the recursive novelty drain returns.
type UnitFuture<'a> =
    std::pin::Pin<Box<dyn ConditionalSendFuture<Output = Result<(), DialogSearchTreeError>> + 'a>>;

/// A boxed boolean future, the shape the recursive novelty probe returns.
type BoolFuture<'a> = std::pin::Pin<
    Box<dyn ConditionalSendFuture<Output = Result<bool, DialogSearchTreeError>> + 'a>,
>;

/// How far an overflowing buffer cascades, selecting the tree's write behavior.
///
/// One core mechanism (route ops into novelty, flush on overflow) yields three
/// behaviors by choosing the cascade depth:
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlushPolicy {
    /// True hitchhiker buffering: an overflowing buffer flushes one level down,
    /// so work is amortized across levels. The write-optimal default.
    #[default]
    Amortized,
    /// An overflowing buffer flushes straight through to the leaves rather than
    /// one level at a time, keeping the tree close to canonical with shallower
    /// buffering. Equivalent to canonicalizing on each flush trigger.
    Recursive,
    /// Never buffer: every write goes straight to the canonical tree, i.e. the
    /// unbuffered behavior. A baseline and the trivial degenerate policy.
    Immediate,
}

/// What makes a node's buffer flush.
///
/// The trigger is independent of [`FlushPolicy`], which says how far a flush
/// cascades once it starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlushTrigger {
    /// Flush when the buffer's total occupancy would exceed its capacity.
    ///
    /// Simple, but blind to how the ops are distributed: a full buffer whose ops
    /// scatter across every child pays a rewrite per child to move a couple of
    /// ops each.
    #[default]
    Capacity,
    /// Flush when the ops bound for any single child reach `capacity / children`.
    ///
    /// Sizes the trigger to the node's own fan-out, which varies enormously by
    /// level (measured: ~4 at the root of a large tree, ~185 one level down).
    /// A node with few children tolerates far more buffering before flushing,
    /// since a flush there scatters into few targets and is cheap to defer; a
    /// wide node flushes as soon as one target has a batch worth writing.
    ///
    /// Under uniformly scattered keys this behaves much like [`Capacity`], since
    /// a child reaches its share about when the buffer fills. The two diverge
    /// under skew, which is exactly when flushing early is worth it: the ops are
    /// concentrated, so one edge carries a real batch.
    ///
    /// `floor` keeps the per-child threshold from collapsing on wide nodes,
    /// where `capacity / children` can fall to one or two ops and flush on
    /// nearly every write.
    PerChild {
        /// Smallest per-child batch that may trigger a flush.
        floor: usize,
    },
}

/// The root of a [`HitchhikerTree`], loaded lazily like a [`TransientTree`]'s.
enum HitchhikerRoot<Key, Value> {
    /// The tree is empty and nothing durable exists yet. Persisting this
    /// state writes the canonical manifest-carrying empty node.
    Empty,
    /// The durable root hash, not yet loaded.
    Unloaded(Blake3Hash),
    /// The root loaded into a live, buffered transient node.
    Loaded(TransientNode<Key, Value>),
}

impl<Key, Value> From<TransientRootParts<Key, Value>> for HitchhikerRoot<Key, Value> {
    fn from(root: TransientRootParts<Key, Value>) -> Self {
        match root {
            TransientRootParts::Empty => HitchhikerRoot::Empty,
            TransientRootParts::Loaded(node) => HitchhikerRoot::Loaded(node),
            TransientRootParts::Unloaded(hash) => HitchhikerRoot::Unloaded(hash),
        }
    }
}

/// A write-buffered search tree.
///
/// Like [`PersistentTree`] it is backed by content-addressed storage, read
/// as a root and the [`Reading`](crate::Reading) it asks for nodes by,
/// through the environment each method is given, but it keeps a live spine across writes so buffered ops accumulate
/// in node `novelty` and cascade lazily. Seal it back into a canonical
/// [`PersistentTree`] with [`canonicalize`](Self::canonicalize), or serialize
/// the buffered form as-is with [`persist`](Self::persist).
pub struct HitchhikerTree<Key, Value, D = Geometric>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    root: HitchhikerRoot<Key, Value>,
    /// How the tree asks for the nodes it reads: inherited from the tree it
    /// was opened over, and handed to the tree it canonicalizes into.
    reading: Reading,
    /// Explicit op-count cap; `None` derives it from the manifest (see
    /// [`op_buf_size`]).
    op_buf_size: Option<usize>,
    /// Explicit op-weight cap; `None` derives it from the manifest (see
    /// [`op_buf_bytes`]).
    op_buf_bytes: Option<usize>,
    policy: FlushPolicy,
    trigger: FlushTrigger,
    /// The tree's format header. Known from opening for an empty tree, which
    /// carries it in memory; captured from the root node the first time a
    /// write or canonicalize loads a stored root (opening is synchronous and
    /// cannot read it), and `None` only until then. Threaded into every
    /// replay and persist so the buffered path re-shapes and re-stamps under
    /// the tree's own format, as the canonical edit path does.
    manifest: Option<Manifest>,
    distribution: PhantomData<D>,
}

impl<Key, Value, D> HitchhikerTree<Key, Value, D>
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
    /// Opens a buffered tree over the root of `tree`.
    ///
    /// The root is held as its (possibly null) hash and loaded lazily by the
    /// first write that descends into it, so this is synchronous and touches no
    /// storage.
    pub fn open(tree: &PersistentTree<Key, Value, D>) -> Self {
        // An unpersisted empty tree has no stored root to load, but it
        // knows its manifest; carry it so the session's writes shape and
        // stamp under the tree's declared format.
        let (root, manifest) = match tree.stored_root() {
            Some(hash) => (HitchhikerRoot::Unloaded(hash.clone()), None),
            None => (
                HitchhikerRoot::Empty,
                Some(
                    tree.empty_manifest()
                        .expect("a tree with no stored root is the empty tree"),
                ),
            ),
        };
        Self {
            root,
            reading: tree.reading().clone(),
            op_buf_size: env_op_buf_size(),
            op_buf_bytes: env_op_buf_bytes(),
            policy: FlushPolicy::default(),
            trigger: FlushTrigger::default(),
            manifest,
            distribution: PhantomData,
        }
    }

    /// The buffered tree over what `edit` holds, its live spine and the ops
    /// buffered in it included.
    pub(crate) fn from_edit(edit: TransientTree<Key, Value, D>) -> Self {
        let reading = edit.reading().clone();
        let (root, manifest) = edit.into_parts();
        Self {
            root: root.into(),
            reading,
            op_buf_size: env_op_buf_size(),
            op_buf_bytes: env_op_buf_bytes(),
            policy: FlushPolicy::default(),
            trigger: FlushTrigger::default(),
            manifest,
            distribution: PhantomData,
        }
    }

    /// The edit batch over what this tree holds, the ops buffered in it left
    /// where they are.
    pub(crate) fn into_edit(self) -> Result<TransientTree<Key, Value, D>, DialogSearchTreeError> {
        Ok(match self.root {
            HitchhikerRoot::Empty => {
                TransientTree::empty_reading(self.reading, Self::format(&self.manifest)?)
            }
            HitchhikerRoot::Unloaded(hash) => TransientTree::new_reading(self.reading, hash),
            HitchhikerRoot::Loaded(node) => {
                TransientTree::from_loaded(self.reading, node, Self::format(&self.manifest)?)
            }
        })
    }

    /// Opens a new, empty buffered tree reading `subject`'s nodes, under
    /// `manifest`.
    pub fn empty(subject: Subject, manifest: Manifest) -> Self {
        Self {
            root: HitchhikerRoot::Empty,
            reading: Reading::new(subject),
            op_buf_size: env_op_buf_size(),
            op_buf_bytes: env_op_buf_bytes(),
            policy: FlushPolicy::default(),
            trigger: FlushTrigger::default(),
            manifest: Some(manifest),
            distribution: PhantomData,
        }
    }

    /// The subject whose nodes this tree reads.
    pub fn subject(&self) -> &Subject {
        &self.reading.subject
    }

    /// Replaces the format [`Manifest`] this session writes under while the
    /// tree is empty. A stored root's manifest takes precedence on first
    /// load: edits always run under the format the nodes already carry.
    ///
    /// The manifest travels IN the tree (every node carries it, and an
    /// emptied tree persists the manifest-carrying empty node), so reopening
    /// a tree keeps its format with no help from here. This only chooses the
    /// format of a tree that has no stored root yet.
    pub fn with_manifest(mut self, manifest: Manifest) -> Self {
        self.manifest = Some(manifest);
        self
    }

    /// The format this session writes under: known from opening for an empty
    /// tree, and from the first root load for a stored one. Every path that
    /// reaches a loaded or empty root has it; asking earlier is a bug here.
    fn format(manifest: &Option<Manifest>) -> Result<Manifest, DialogSearchTreeError> {
        manifest.clone().ok_or_else(|| {
            DialogSearchTreeError::Node(
                "The buffered tree's manifest is read before its root was loaded".into(),
            )
        })
    }

    /// Sets the per-node novelty capacity (the write-amplification knob),
    /// in place of the one derived from the tree's manifest.
    pub fn with_op_buf_size(mut self, op_buf_size: usize) -> Self {
        self.op_buf_size = Some(op_buf_size.max(1));
        self
    }

    /// Sets the per-node novelty WEIGHT cap, in place of the one derived
    /// from the tree's manifest: the buffer flushes when its buffered
    /// weight exceeds this, whatever the op count. `usize::MAX` disables
    /// the byte trigger.
    pub fn with_op_buf_bytes(mut self, op_buf_bytes: usize) -> Self {
        self.op_buf_bytes = Some(op_buf_bytes.max(1));
        self
    }

    /// Sets the [`FlushPolicy`] selecting how far an overflowing buffer cascades.
    pub fn with_flush_policy(mut self, policy: FlushPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Selects what makes a buffer flush (see [`FlushTrigger`]).
    pub fn with_flush_trigger(mut self, trigger: FlushTrigger) -> Self {
        self.trigger = trigger;
        self
    }

    /// Buffers an insert (or value update) of `key` into the tree.
    pub async fn insert<Env>(
        self,
        key: Key,
        value: Value,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        self.write(
            vec![NoveltyEntry {
                key: key.as_ref().to_vec(),
                op: NoveltyOp::Assert(value),
            }],
            storage,
        )
        .await
    }

    /// Buffers a delete (tombstone) of `key` into the tree.
    pub async fn delete<Env>(self, key: Key, storage: &Env) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        self.write(
            vec![NoveltyEntry {
                key: key.as_ref().to_vec(),
                op: NoveltyOp::Retract,
            }],
            storage,
        )
        .await
    }

    /// Buffers an insert WITHOUT evaluating the flush policy: the deferred
    /// half of batch writing. The op is routed into the root's novelty and
    /// left there however full the buffer gets; the caller runs
    /// [`settle`](Self::settle) once after the whole batch, so a batch
    /// cascades into any given child at most once instead of re-flushing it
    /// on every overflow the batch crosses. Reads are novelty-aware wherever
    /// ops sit, so a deferred tree reads exactly like a settled one.
    pub async fn insert_deferred<Env>(
        self,
        key: Key,
        value: Value,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        self.write_with(
            vec![NoveltyEntry {
                key: key.as_ref().to_vec(),
                op: NoveltyOp::Assert(value),
            }],
            storage,
            Settle::Later,
        )
        .await
    }

    /// Buffers a delete WITHOUT evaluating the flush policy; see
    /// [`insert_deferred`](Self::insert_deferred).
    pub async fn delete_deferred<Env>(
        self,
        key: Key,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        self.write_with(
            vec![NoveltyEntry {
                key: key.as_ref().to_vec(),
                op: NoveltyOp::Retract,
            }],
            storage,
            Settle::Later,
        )
        .await
    }

    /// Applies the flush policy once over everything the deferred writes
    /// accumulated: the settle half of batch writing. Buffers that ended the
    /// batch over their trigger cascade now, top-down, each child receiving
    /// its whole accumulated share in one flush.
    pub async fn settle<Env>(self, storage: &Env) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        match self.root {
            // Nothing buffered in memory: nothing to settle. (A persisted
            // root's stored buffers settle when a write next loads it.)
            HitchhikerRoot::Empty | HitchhikerRoot::Unloaded(_) => Ok(self),
            HitchhikerRoot::Loaded(_) => self.write_with(Vec::new(), storage, Settle::Now).await,
        }
    }

    /// Enqueues a batch of ops into the tree, cascading buffers one level on
    /// overflow.
    ///
    /// Mirrors the reference `enqueue`: the ops are routed into the root's
    /// novelty buffer (or cascaded down on overflow), and any ops that reach a
    /// leaf are collected and applied afterward through the canonical
    /// [`TransientTree`] insert/delete path so leaf landings reshape exactly as
    /// a sequential edit would.
    async fn write<Env>(
        self,
        msgs: Vec<NoveltyEntry<Value>>,
        storage: &Env,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        self.write_with(msgs, storage, Settle::Now).await
    }

    /// [`write`](Self::write) with the flush policy made optional:
    /// [`Settle::Later`] routes the ops and returns (deferred batch
    /// writing), [`Settle::Now`] is the classic behavior. Leaf-bound ops (an
    /// empty or segment-rooted tree, the `Immediate` policy) always go to the
    /// canonical edit path immediately — a leaf has no buffer to defer into.
    pub(crate) async fn write_with<Env>(
        mut self,
        msgs: Vec<NoveltyEntry<Value>>,
        storage: &Env,
        settle: Settle,
    ) -> Result<Self, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let (env, reading) = (storage, &self.reading);

        // An empty tree has no node to buffer into; every op goes straight to
        // the (initially empty) canonical tree.
        let loaded = match self.root {
            HitchhikerRoot::Loaded(node) => Some(node),
            HitchhikerRoot::Empty => None,
            HitchhikerRoot::Unloaded(ref hash) => {
                let node: PersistentNode<Key, Value> = reading.node(env, hash).await?;
                // Capture the tree's format header at the first root load,
                // where storage is in hand: the synchronous `open` cannot read
                // it, and every replay and persist below must run under the
                // tree's own format rather than the default.
                self.manifest = Some(node.manifest()?);
                if node.is_empty()? {
                    // The empty tree's node is a pure format marker (see
                    // `persist_empty_root`): its manifest was captured above,
                    // and the tree itself has no spine to buffer into.
                    None
                } else {
                    // Measurement-only (uncommitted, env-gated) lift breadcrumb.
                    dialog_storage::dup_audit::note_lift(hash.as_bytes(), "root_open");
                    // The root's left edge is the tree's global leftmost seam,
                    // whose separator is the empty string (negative infinity).
                    Some(TransientNode::open(&node, Vec::new())?)
                }
            }
        };

        // The buffer caps derive from, and buffered ops are metered under,
        // the tree's own format, known now that the root is loaded.
        let manifest = Self::format(&self.manifest)?;
        let mut deferred = Vec::new();
        let node = match loaded {
            // Immediate never buffers: every op goes straight to the canonical
            // edit path, the unbuffered baseline behavior.
            Some(node) if self.policy == FlushPolicy::Immediate => {
                deferred = msgs;
                Some(node)
            }
            Some(node) => {
                let node = enqueue::<Key, Value, D, Env>(
                    node,
                    msgs,
                    EnqueueConfig {
                        op_buf_size: self.op_buf_size.unwrap_or_else(|| op_buf_size(&manifest)),
                        op_buf_bytes: self.op_buf_bytes.unwrap_or_else(|| op_buf_bytes(&manifest)),
                        manifest,
                        policy: self.policy,
                        trigger: self.trigger,
                        settle,
                    },
                    &mut deferred,
                    env,
                    reading,
                )
                .await?;
                Some(node)
            }
            None => {
                // No spine to buffer into yet: defer everything to the leaf path.
                deferred = msgs;
                None
            }
        };

        // Bulk-dominance rebuild: when the leaf-bound batch dwarfs the whole
        // live tree — the bulk-load shape, where a batch's first instruction
        // seeded a tiny root and everything since buffered behind it — the
        // per-op canonical replay below is pure overhead. Resolve the tree's
        // full logical state through the novelty-aware stream (bounded by
        // the dominance ratio, so a genuinely large tree pays one aborted
        // scan of at most `deferred/8` entries) and rebuild bottom-up with
        // one plant. Exact: the stream yields the resolved pre-batch state,
        // the deferred ops are strictly newer (a key's ops cascade as a
        // whole link buffer, so no key straddles the two), and the plant's
        // stable last-wins fold reproduces sequential application. History
        // independence makes the bottom-up build byte-identical to the
        // per-op replay's canonical outcome, which converge_check pins.
        //
        // The leaves the ops land on are opened first, together: the replay
        // reads each of them, and the scan every leaf there is. Where they
        // hold more than the limit already, nothing is scanned.
        let held = match &node {
            Some(live) if deferred.len() > 1 => {
                let manifest = Self::format(&self.manifest)?;
                Box::pin(open_targets::<Key, Value, D, Env>(
                    live, &deferred, &manifest, env, reading,
                ))
                .await
            }
            _ => 0,
        };
        const PLANT_MIN: usize = 64;
        const PLANT_DOMINANCE: usize = 8;
        let limit = deferred.len() / PLANT_DOMINANCE;
        // The spine in memory mostly tells a tree that is not dwarfed, and
        // then nothing is read to find it out.
        let dwarfed = |node: &TransientNode<Key, Value>| entries_in_sight(node) <= limit;
        let node = if deferred.len() >= PLANT_MIN && node.as_ref().is_some_and(dwarfed) {
            let Some(live) = node else { unreachable!() };
            self.root = HitchhikerRoot::Loaded(live);
            let existing = if held > limit {
                None
            } else {
                // Boxed, as the plant and the replay below are: most writes
                // run none of them, and a future is as large as the largest
                // it may run. Held in place, their room is copied with every
                // write, and with every future above it.
                let mut stream = Box::pin(self.stream_range(.., storage));
                let mut entries: Vec<Entry<Key, Value>> = Vec::new();
                let mut small = true;
                while let Some(entry) = futures_util::StreamExt::next(&mut stream).await {
                    entries.push(entry?);
                    if entries.len() > limit {
                        small = false;
                        break;
                    }
                }
                small.then_some(entries)
            };
            match existing {
                Some(entries) => {
                    let mut oplist: Vec<NoveltyEntry<Value>> = entries
                        .into_iter()
                        .map(|entry| NoveltyEntry {
                            key: entry.key.as_ref().to_vec(),
                            op: NoveltyOp::Assert(entry.value),
                        })
                        .collect();
                    oplist.extend(deferred);
                    let edit = TransientTree::<Key, Value, D>::empty_reading(
                        self.reading.clone(),
                        Self::format(&self.manifest)?,
                    );
                    let edit = Box::pin(edit.plant(oplist, storage)).await?;
                    self.root = edit.into_root().into();
                    return Ok(self);
                }
                None => match std::mem::replace(&mut self.root, HitchhikerRoot::Empty) {
                    HitchhikerRoot::Loaded(node) => Some(node),
                    HitchhikerRoot::Empty | HitchhikerRoot::Unloaded(_) => {
                        return Err(DialogSearchTreeError::Node(
                            "The bulk-dominance check lost the live spine".into(),
                        ));
                    }
                },
            }
        } else {
            node
        };

        // Apply the deferred (leaf-bound) ops to the live spine in memory through
        // the canonical edit path, with no serialization round-trip. The buffered
        // upper nodes ride along untouched; only the leaves the ops reach are
        // reshaped, exactly as a sequential edit would reshape them.
        let edit = match node {
            Some(node) => TransientTree::<Key, Value, D>::from_loaded(
                self.reading.clone(),
                node,
                Self::format(&self.manifest)?,
            ),
            None => {
                // An empty tree replays under the SESSION's format, not the
                // default: a `with_manifest` session's first batch must shape
                // its nodes under the declared manifest. (With the default
                // `new` here, a large first batch would split under default
                // pacing while the stamped headers claimed the session's
                // format — silent shape divergence from a replica that built
                // the same entries canonically.)
                TransientTree::<Key, Value, D>::empty_reading(
                    self.reading.clone(),
                    Self::format(&self.manifest)?,
                )
            }
        };
        let edit = replay_ops(edit, deferred, storage).await?;
        self.root = edit.into_root().into();
        Ok(self)
    }

    /// Flushes every buffer to the leaves and seals the result into a canonical
    /// [`PersistentTree`], writing new nodes into `delta`.
    ///
    /// `canonicalize` is a forced full flush: it drains all `novelty` through
    /// the canonical edit path so the returned tree is deterministic and
    /// history-independent, the same root a sequential build of the surviving
    /// fact set produces. The buffered tree is consumed.
    pub async fn canonicalize<Env>(
        self,
        storage: &Env,
        delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
    ) -> Result<PersistentTree<Key, Value, D>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        // Collect every buffered op across the whole spine in key order, clearing
        // the buffers as we go, then replay them as canonical edits onto the
        // de-buffered base in memory. A canonical edit reshapes exactly as a
        // sequential insert/delete, so the result is the canonical tree.
        //
        // The drain is post-order (children before their parent's own buffer),
        // so for any key the deepest op comes first. Ops flow root to leaf and
        // deeper therefore means older, so after the stable sort by key the
        // SHALLOWEST (newest) op for a key sits last, and last-write-wins
        // replay lets exactly that op stand.
        let (env, reading) = (storage, &self.reading);
        let edit = match self.root {
            // The session's manifest rides along so the empty tree
            // canonicalizes to the manifest-carrying empty node.
            HitchhikerRoot::Empty => TransientTree::<Key, Value, D>::empty_reading(
                self.reading.clone(),
                Self::format(&self.manifest)?,
            ),
            HitchhikerRoot::Unloaded(hash) => {
                // A cold reopen of a persisted buffered tree arrives here with
                // its buffers sealed in the stored bytes, so the root must be
                // inspected rather than passed through verbatim. A tree with
                // no novelty anywhere is already canonical (an empty buffer is
                // byte-identical to a canonical node's) and keeps its hash
                // with no rewrite.
                if !subtree_has_novelty::<Key, Value, Env>(&hash, env, reading).await? {
                    TransientTree::<Key, Value, D>::new_reading(self.reading.clone(), hash)
                } else {
                    let root: PersistentNode<Key, Value> = reading.node(env, &hash).await?;
                    // The replay must re-shape and re-stamp under the tree's
                    // own format, read from the root it is inlined into.
                    let manifest = root.manifest()?;
                    let mut node = TransientNode::open(&root, Vec::new())?;
                    let mut ops = Vec::new();
                    drain_novelty(&mut node, &mut ops, env, reading).await?;
                    ops.sort_by(|a, b| a.key.cmp(&b.key));
                    let edit = TransientTree::<Key, Value, D>::from_loaded(
                        self.reading.clone(),
                        node,
                        manifest,
                    );
                    replay_ops(edit, ops, storage).await?
                }
            }
            HitchhikerRoot::Loaded(mut node) => {
                let mut ops = Vec::new();
                drain_novelty(&mut node, &mut ops, env, reading).await?;
                ops.sort_by(|a, b| a.key.cmp(&b.key));
                let edit = TransientTree::<Key, Value, D>::from_loaded(
                    self.reading.clone(),
                    node,
                    Self::format(&self.manifest)?,
                );
                replay_ops(edit, ops, storage).await?
            }
        };
        edit.persist(delta)
    }

    /// Retrieves the value associated with `key`, merging buffered ops over the
    /// stored leaves.
    ///
    /// The descent reads exactly what [`canonicalize`](Self::canonicalize) would
    /// produce. Ops flow root to leaf, so a buffered op closer to the root is
    /// more recent: at each index node on the path the node's `novelty` is
    /// consulted first, and the highest covering op wins. A buffered
    /// [`Retract`](NoveltyOp::Retract) hides the underlying value; a buffered
    /// [`Assert`](NoveltyOp::Assert) shadows it. With no covering buffered op the
    /// stored leaf value stands, read through the same path
    /// [`PersistentTree::get`] uses for untouched subtrees.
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
        let mut node = match &self.root {
            HitchhikerRoot::Empty => return Ok(None),
            HitchhikerRoot::Unloaded(hash) => {
                return self.persistent_get(hash, key, storage).await;
            }
            HitchhikerRoot::Loaded(node) => node,
        };

        loop {
            match node {
                TransientNode::Index(index) => {
                    // A higher buffer holds the most recent op, so a covering op
                    // here wins over anything deeper. Ops ride the link that
                    // routes them, so the descended link's buffer is the only
                    // one that can cover the key.
                    let at = child_index::<Key, Value>(&index.children, key.as_ref())?;
                    if let Some(op) = index.novelty.resolve::<Key>(at, key.as_ref())? {
                        return Ok(match op {
                            NoveltyOp::Assert(value) => Some(value),
                            NoveltyOp::Retract => None,
                        });
                    }
                    match &index.children[at] {
                        Node::Persistent(link) => {
                            return self.persistent_get(&link.node, key, storage).await;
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

    /// Streams the entries in `range` in key order, merging buffered ops over
    /// the stored leaves.
    ///
    /// The novelty-aware counterpart of [`PersistentTree::stream_range`], and
    /// the scan a read-modify-write caller must use: a slot scan blind to the
    /// buffers would miss a prior that a recent write has only buffered, and so
    /// would fail to supersede it.
    ///
    /// Ops flow root to leaf, so for any key the covering op nearest the root is
    /// the most recent. The spine's buffers are collected in one descent (they
    /// are bounded by `op_buf_size` per node and by the tree's height), reduced
    /// to one winning op per key, and merged over the persistent stream: an
    /// [`Assert`](NoveltyOp::Assert) replaces or inserts an entry, a
    /// [`Retract`](NoveltyOp::Retract) hides one. The result is exactly what the
    /// same range would yield after [`canonicalize`](Self::canonicalize).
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
        Key: Clone,
        Value: Clone,
    {
        // The winning buffered op per key across the whole spine, in key order.
        // Collected up front (not inside the stream) so the returned stream owns
        // everything it touches and borrows nothing from `self`. A decode
        // error (a malformed sealed buffer) is carried into the stream and
        // surfaced as its first item.
        let mut pending: Vec<NoveltyEntry<Value>> = Vec::new();
        let collected = match &self.root {
            HitchhikerRoot::Loaded(node) => {
                collect_winning_novelty::<Key, Value, R>(node, &range, &mut pending)
            }
            HitchhikerRoot::Empty | HitchhikerRoot::Unloaded(_) => Ok(()),
        };

        overlay_buffered(
            self.persistent_range(range, storage),
            collected.map(|()| pending),
        )
    }

    /// Reads the stored nodes that looking up `ranges` will need, together:
    /// one round trip for each level of the tree, however many ranges there
    /// are. Both ends of a range are in it; a range of one key is the look-up
    /// of that key.
    ///
    /// Each node is read once, however many ranges go through it, and no node
    /// is read that the look-ups would not read themselves. A range takes
    /// part in at most [`RANGE_NODES`] reads, so what this reads at once is
    /// bounded by the number of ranges and not by what they hold; the scan of
    /// a wider one reads the rest. This is advisory,
    /// as [`integrate`](TransientTree::integrate)'s opening of paths is: the
    /// reads are the environment's ordinary node reads, so an environment that
    /// keeps nodes has them when the look-ups follow, and a node that is
    /// missing or fails to load is left to the look-up that needs it.
    pub async fn open_ahead<Env>(&self, ranges: &[(Key, Key)], storage: &Env)
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let mut ahead = Ahead::of(ranges.len());
        for (at, range) in ranges.iter().enumerate() {
            match &self.root {
                HitchhikerRoot::Empty => return,
                HitchhikerRoot::Unloaded(hash) => ahead.stop(at, hash),
                HitchhikerRoot::Loaded(node) => ahead.follow(at, range, node),
            }
        }

        ahead
            .read::<_, Key, Value, _>(ranges, storage, &self.reading)
            .await;
    }

    /// Streams `range` over this tree's stored entries, ignoring every buffer.
    ///
    /// The spine is streamed as a half-loaded tree (persistent subtrees by
    /// hash, live leaves from memory, see [`collect_stored_plan`]), blind to
    /// `novelty`, so this yields exactly the pre-buffer state that
    /// [`stream_range`](Self::stream_range) merges buffered ops over.
    fn persistent_range<R, Env>(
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
        // Snapshot the spine into an owned plan (persistent subtrees as hashes,
        // live leaf entries cloned) so the stream borrows nothing from `self`.
        // Untouched subtrees stay hashes, so nothing below the spine is copied.
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());

        let plan = match &self.root {
            HitchhikerRoot::Empty => Vec::new(),
            HitchhikerRoot::Unloaded(hash) => vec![StoredStep::Subtree(hash.clone())],
            HitchhikerRoot::Loaded(node) => {
                let mut plan = Vec::new();
                collect_stored_plan(node, &bounds, &mut plan);
                plan
            }
        };

        let (env, reading) = (storage, &self.reading);
        async_stream::try_stream! {
            for step in plan {
                match step {
                    StoredStep::Subtree(hash) => {
                        let inner = crate::TreeWalker::<Key, Value>::new(Some(hash))
                            .stream(bounds.clone(), env, reading.clone());
                        futures_util::pin_mut!(inner);
                        while let Some(entry) = futures_util::StreamExt::next(&mut inner).await {
                            yield entry?;
                        }
                    }
                    StoredStep::Entry(entry) => {
                        if bounds.contains(&entry.key) {
                            yield entry;
                        }
                    }
                }
            }
        }
    }

    /// The value the stored subtree under `hash` holds at `key`, as
    /// [`PersistentTree::get`] finds it. It ends at the first buffer with a
    /// write of `key` and reads no leaf then, as a look-up through the nodes
    /// in memory does.
    async fn persistent_get<Env>(
        &self,
        hash: &Blake3Hash,
        key: &Key,
        storage: &Env,
    ) -> Result<Option<Value>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let mut hash = hash.clone();
        loop {
            let node: PersistentNode<Key, Value> = self.reading.node(storage, &hash).await?;
            let NodeBody::Index(index) = node.body() else {
                return value_in(&node, key);
            };
            if index.is_empty() {
                return Ok(None);
            }
            let at = index.route(key.as_ref())?;
            if let Some(buffer) = index.buffer_for(at)
                && let Some(op) = buffer.resolve::<Key>(key.as_ref())?
            {
                return Ok(match op {
                    NoveltyOp::Assert(value) => Some(value),
                    NoveltyOp::Retract => None,
                });
            }
            hash = index.hash_at(at)?.clone();
        }
    }

    /// Serializes the buffered tree as-is (buffers intact) into `delta`,
    /// returning its root hash. The result is not canonical until
    /// [`canonicalize`](Self::canonicalize) has flushed the buffers.
    ///
    /// The nodes sealed are the environment's to store and keep
    /// ([`nodes::Write`](crate::nodes::Write)); until then a reader reaches
    /// them through whatever stages the delta.
    pub fn persist(
        self,
        delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
    ) -> Result<Blake3Hash, DialogSearchTreeError> {
        match self.root {
            // The empty tree persists the manifest-carrying empty node —
            // the format must survive emptiness (see `persist_empty_root`).
            HitchhikerRoot::Empty => {
                let node =
                    crate::persist_empty_root::<Key, Value>(&Self::format(&self.manifest)?, delta)?;
                Ok(node.hash().clone())
            }
            HitchhikerRoot::Unloaded(hash) => Ok(hash),
            // Every node carries the tree's format header. A loaded root means
            // a write loaded it, and that load captured the tree's own
            // manifest; a tree born empty in this process carries the
            // manifest it was opened under.
            HitchhikerRoot::Loaded(node) => {
                let manifest = Self::format(&self.manifest)?;
                let node = node.persist(delta, &manifest)?;
                Ok(node.hash().clone())
            }
        }
    }

    /// Serializes the buffered tree as-is (buffers intact) into `delta`
    /// WITHOUT consuming it, returning its root hash.
    ///
    /// Byte- and hash-identical to [`persist`](Self::persist); the
    /// difference is retention: the live spine survives, so the caller can
    /// keep committing into it instead of re-opening the root frame from
    /// bytes on every batch (see [`TransientNode::persist_mut`] for what is
    /// kept live and what collapses back to links).
    pub fn persist_mut(
        &mut self,
        delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
    ) -> Result<Blake3Hash, DialogSearchTreeError> {
        match &mut self.root {
            // Same empty-tree rule as `persist`: the manifest-carrying
            // empty node.
            HitchhikerRoot::Empty => {
                let node =
                    crate::persist_empty_root::<Key, Value>(&Self::format(&self.manifest)?, delta)?;
                Ok(node.hash().clone())
            }
            HitchhikerRoot::Unloaded(hash) => Ok(hash.clone()),
            HitchhikerRoot::Loaded(node) => {
                let manifest = Self::format(&self.manifest)?;
                let node = node.persist_mut(delta, &manifest)?;
                Ok(node.hash().clone())
            }
        }
    }
}

/// The knobs one `enqueue` pass runs under: the buffer capacity, how far
/// an overflow cascades, what makes it fire, and whether it is evaluated
/// at all (`settle` false = deferred batch routing).
#[derive(Clone)]
struct EnqueueConfig {
    op_buf_size: usize,
    op_buf_bytes: usize,
    /// The tree's format: buffered ops are metered under it.
    manifest: Manifest,
    policy: FlushPolicy,
    trigger: FlushTrigger,
    settle: Settle,
}

/// Counts the flushes that a buffer's number of ops alone set off, its bytes
/// being within their cap. For tests that have to meet that case.
#[cfg(test)]
pub(crate) mod flush_work {
    use std::cell::Cell;

    thread_local! {
        static BY_NUMBER: Cell<usize> = const { Cell::new(0) };
    }

    /// How many there were so far on this thread.
    pub(crate) fn count() -> usize {
        BY_NUMBER.with(Cell::get)
    }

    pub(super) fn by_number() {
        BY_NUMBER.with(|count| count.set(count.get() + 1));
    }
}

/// How many entries the leaves below `node` hold at least, by what is in
/// memory: those of the leaves that are, and one for each node that is not.
/// What the buffers above them retract is not taken off.
fn entries_in_sight<Key: self::Key, Value: self::Value>(node: &TransientNode<Key, Value>) -> usize {
    match node {
        TransientNode::Segment(segment) => segment.entries().len(),
        TransientNode::Index(index) => index
            .children
            .iter()
            .map(|child| match child {
                Node::Persistent(_) => 1,
                Node::Transient(child) => entries_in_sight(child),
            })
            .sum(),
    }
}

/// When a write evaluates the flush policy, and which children a node that
/// flushes hands its ops to first.
#[derive(Clone, Debug)]
pub(crate) enum Settle {
    /// Not in this write: the ops stay where routing puts them.
    Later,
    /// In this write, the heaviest buffers first.
    Now,
    /// In this write, the buffers over these keys (sorted) first, and
    /// another one only while the node is still over its capacity.
    ///
    /// The writer has read the paths to these keys, so a flush into them
    /// waits for no node. One into another child reads it, which on a
    /// replica that holds part of the tree is a round trip.
    Along(Arc<[Vec<u8>]>),
}

impl Settle {
    /// Which of the children divided by `bounds` cover one of the keys to
    /// flush along; `None` when any child is as good as another.
    fn along(&self, bounds: &[&[u8]]) -> Option<Vec<bool>> {
        let Settle::Along(keys) = self else {
            return None;
        };
        let mut covers = vec![false; bounds.len() + 1];
        for key in keys.iter() {
            covers[bounds.partition_point(|bound| *bound <= key.as_slice())] = true;
        }
        Some(covers)
    }
}

/// Puts `ops` after those of `deferred`. Where it has none it takes the list
/// as it is: the writes of a flush pass through one list a level, and copying
/// each into the next would cost all of them again at every level. Where it
/// has some it makes room for the `following` ops its caller still has to
/// hand over too, so that it grows once.
fn hand_over<Value>(
    deferred: &mut Vec<NoveltyEntry<Value>>,
    ops: Vec<NoveltyEntry<Value>>,
    following: usize,
) {
    if deferred.is_empty() {
        *deferred = ops;
    } else {
        deferred.reserve_exact(ops.len() + following);
        deferred.extend(ops);
    }
}

/// Routes `msgs` into the subtree rooted at `node`, cascading one level on
/// overflow, collecting leaf-bound ops into `deferred`.
///
/// This is the faithful counterpart of the reference hitchhiker `enqueue`,
/// over the per-link grouped buffer:
///
/// - **Leaf**: a segment buffers nothing; its `msgs` are appended to `deferred`
///   for the caller to apply through the canonical edit path.
/// - **Index with room**: each op in `msgs` is routed to the child link
///   covering it (child `at` takes `[sep(at), sep(at + 1))`, the last child
///   runs open-ended, and a key below every separator clamps into the
///   leftmost child, matching how the read descent routes) and merged into
///   that link's buffer, kept sorted with the newest op for a key last.
/// - **Index overflow**: each child receives its own link's buffer verbatim
///   via a recursive one-level `enqueue`. The grouping already happened at
///   enqueue, so a flush partitions nothing.
fn enqueue<'a, Key, Value, D, Env>(
    node: TransientNode<Key, Value>,
    msgs: Vec<NoveltyEntry<Value>>,
    config: EnqueueConfig,
    deferred: &'a mut Vec<NoveltyEntry<Value>>,
    env: &'a Env,
    reading: &'a Reading,
) -> NodeFuture<'a, Key, Value>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    D: Distribution,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    Box::pin(async move {
        let mut node = node;
        let index = match &mut node {
            // A leaf buffers nothing: defer its ops to the canonical edit path.
            TransientNode::Segment(_) => {
                hand_over(deferred, msgs, 0);
                return Ok(node);
            }
            TransientNode::Index(index) => index,
        };

        // Route the arriving ops to their links up front: this is the one
        // grouping the design has, shared by reads, flushes, and the stored
        // form, so it happens exactly once per op.
        let along = {
            let bounds = link_bounds(&index.children)?;
            let along = config.settle.along(&bounds);
            index.novelty.route::<Key>(&bounds, msgs)?;
            along
        };

        // Deferred batch mode: the ops stay routed and the flush decision
        // waits for the caller's single `settle` pass over the whole batch.
        if matches!(config.settle, Settle::Later) {
            return Ok(node);
        }

        // Does this node flush? `Capacity` asks whether the buffer
        // overflowed; `PerChild` asks whether any one child now has a batch
        // worth writing, which scales the decision to this node's own
        // fan-out. Both read lengths the grouped buffer already tracks.
        // The byte cap fires regardless of the count trigger: op counts
        // bound how many ops ride the frame, the weight cap bounds how many
        // BYTES do (a value-heavy workload can pack ~200 KB into 256 ops,
        // and buffered weight rides every per-commit root rewrite and every
        // pushed operational block).
        let over_bytes = config.op_buf_bytes != usize::MAX
            && index.novelty.weight::<Key>(&config.manifest)? > config.op_buf_bytes;
        let per_child_threshold = match config.trigger {
            FlushTrigger::Capacity => None,
            FlushTrigger::PerChild { floor } => {
                let children = index.children.len().max(1);
                Some((config.op_buf_size / children).max(floor).max(1))
            }
        };
        let over_count = index.novelty.len() > config.op_buf_size
            || per_child_threshold.is_some_and(|threshold| index.novelty.peak() >= threshold);

        // Room: the ops stay where routing put them.
        if !over_bytes && !over_count {
            return Ok(node);
        }
        #[cfg(test)]
        if !over_bytes {
            flush_work::by_number();
        }

        // Overflow: shed the HEAVIEST link buffers first and stop once the
        // buffer is back under half of whichever bound fired, leaving the
        // light buffers in place. Draining every non-empty link paid a
        // child rewrite per couple of ops once the ops scattered across a
        // wide node (measured on the real workload: ~2.3 leaf rewrites of
        // ~90 KB per commit to move ~20 KB of ops); heaviest-first
        // shedding concentrates each child touch on the fattest batch
        // available, and the halfway low-water mark keeps the next few
        // enqueues from re-firing immediately. Under `PerChild`, any link
        // at or over its threshold holds a batch worth writing by that
        // trigger's own definition and is shed regardless.
        //
        // Each shed link cascades one level into its child — lifting ON
        // DEMAND, only where a buffer actually descends. A child with
        // nothing to take stays `Node::Persistent`: at persist, `into_link`
        // passes its link through with no decode, no re-encode, no re-hash,
        // and no delta entry, where lifting every child up front turned
        // each untouched sibling into a byte-identical re-store (the
        // measured 24-26% duplicate-block share of sealed bytes; see bead
        // dialog-db-59). Provenance is the cheap, exact signal here — store
        // identity is not observable at persist time.
        let mut measures = index.novelty.link_measures::<Key>(&config.manifest)?;
        let near = |at: usize| along.as_ref().is_none_or(|along| along[at]);
        measures.sort_by_key(|&(at, weight, ops)| std::cmp::Reverse((near(at), weight, ops)));
        let mut buffered_weight = index.novelty.weight::<Key>(&config.manifest)?;
        let mut buffered_ops = index.novelty.len();
        let weight_target = if over_bytes {
            config.op_buf_bytes / 2
        } else {
            usize::MAX
        };
        let count_target = if over_count {
            config.op_buf_size / 2
        } else {
            usize::MAX
        };
        let mut shed = Vec::new();
        for (at, link_weight, link_ops) in measures {
            let batch_worth = per_child_threshold.is_some_and(|threshold| link_ops >= threshold);
            // A child off the writer's paths is read to be flushed into, so
            // it takes a flush only to bring the node within its capacity.
            let within = !near(at)
                && buffered_weight <= config.op_buf_bytes
                && buffered_ops <= config.op_buf_size;
            let drained = buffered_weight <= weight_target && buffered_ops <= count_target;
            if !batch_worth && (drained || within) {
                continue;
            }
            buffered_weight -= link_weight;
            buffered_ops -= link_ops;
            shed.push(at);
        }

        // Which links are shed depends on no child, so the children are
        // loaded, and cascade in turn, side by side: a flush waits for one
        // read a level, not for one a child.
        let mut cascades = Vec::with_capacity(shed.len());
        for &at in &shed {
            let took = index.novelty.take_link::<Key>(at)?;
            let mut child = std::mem::replace(
                &mut index.children[at],
                Node::Transient(TransientNode::Segment(TransientSegment::new(
                    Vec::new(),
                    Vec::new(),
                ))),
            );
            let config = EnqueueConfig {
                // Amortized cascades one level: the child buffers normally.
                // Recursive flushes through to the leaves: the child gets a
                // zero-size buffer so it overflows immediately and keeps
                // pushing down until the ops land in leaves.
                op_buf_size: match config.policy {
                    FlushPolicy::Recursive => 0,
                    _ => config.op_buf_size,
                },
                // A cascade always settles the child it flushes into, along
                // the same keys where the write names some.
                settle: config.settle.clone(),
                ..config.clone()
            };
            cascades.push(async move {
                lift_child(&mut child, env, reading).await?;
                let mut landed = Vec::new();
                let updated = enqueue::<Key, Value, D, Env>(
                    child.into_transient()?,
                    took,
                    config,
                    &mut landed,
                    env,
                    reading,
                )
                .await?;
                Ok::<_, DialogSearchTreeError>((updated, landed))
            });
        }
        // In the order they were shed, whichever is read first.
        let cascaded = try_join_all(cascades).await?;
        let mut following = cascaded.iter().map(|(_, landed)| landed.len()).sum();
        for (at, (updated, landed)) in shed.into_iter().zip(cascaded) {
            index.children[at] = Node::Transient(updated);
            following -= landed.len();
            hand_over(deferred, landed, following);
        }

        Ok(node)
    })
}

/// Lifts `child` from a [`Node::Persistent`] reference into editable transient
/// form, loading it from storage; a transient child is left untouched.
async fn lift_child<Key, Value, Env>(
    child: &mut Node<Key, Value>,
    env: &Env,
    reading: &Reading,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    if let Node::Persistent(link) = child {
        let persistent = reading.node(env, &link.node).await?;
        // The link carries the seam at the child's left edge; a lifted segment
        // must keep it, since it is the ground truth every level above derives
        // its separators from.
        let separator = link.separator.clone();
        *child = TransientNode::open(&persistent, separator)?.into();
    }
    Ok(())
}

/// Appends the winning buffered op per key of one index's own buffer whose key
/// falls in `range` to `pending`, without descending into its children.
pub(crate) fn collect_index_novelty<Key, Value, R>(
    index: &TransientIndex<Key, Value>,
    range: &R,
    pending: &mut Vec<NoveltyEntry<Value>>,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value + Clone,
    R: RangeBounds<Key>,
{
    // A buffered key is raw bytes and a range bound is a typed key; `Key`'s
    // order agrees with its bytes, so the two compare through `as_ref`.
    let start = match range.start_bound() {
        Bound::Included(start) => Bound::Included(start.as_ref()),
        Bound::Excluded(start) => Bound::Excluded(start.as_ref()),
        Bound::Unbounded => Bound::Unbounded,
    };
    let end = match range.end_bound() {
        Bound::Included(end) => Bound::Included(end.as_ref()),
        Bound::Excluded(end) => Bound::Excluded(end.as_ref()),
        Bound::Unbounded => Bound::Unbounded,
    };
    index
        .novelty
        .collect_winners_in_range::<Key>(start, end, pending)
}

/// Reduces ops collected root-most first to one winner per key, in key order:
/// the stable sort keeps the collection order among equal keys, and the first
/// op for a key is the winner.
pub(crate) fn winning_novelty<Value>(pending: &mut Vec<NoveltyEntry<Value>>) {
    pending.sort_by(|left, right| left.key.cmp(&right.key));
    pending.dedup_by(|later, earlier| later.key == earlier.key);
}

/// [`overlay_novelty`] only when there is something to overlay: a scan over a
/// spine that buffers no writes in range returns `base` itself, with no
/// second generator and no per-entry merge.
pub(crate) fn overlay_buffered<Key, Value, Base>(
    base: Base,
    pending: Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>,
) -> futures_util::future::Either<
    Base,
    impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend,
>
where
    Key: self::Key,
    Value: self::Value + ConditionalSend,
    Base: Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend,
{
    match pending {
        Ok(pending) if pending.is_empty() => futures_util::future::Either::Left(base),
        pending => futures_util::future::Either::Right(overlay_novelty(base, pending)),
    }
}

/// Collects the winning buffered op per key of the live spine whose key falls
/// in `range`, in key order.
///
/// Ops flow root to leaf, so for any key the covering op nearest the root is
/// the most recent: [`collect_novelty_in_range`] pushes root-most first, the
/// stable sort keeps that order among equal keys, and the first op for a key
/// is the winner.
pub(crate) fn collect_winning_novelty<Key, Value, R>(
    node: &TransientNode<Key, Value>,
    range: &R,
    pending: &mut Vec<NoveltyEntry<Value>>,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value + Clone,
    R: RangeBounds<Key>,
{
    collect_novelty_in_range::<Key, Value, R>(node, range, pending)?;
    winning_novelty(pending);
    Ok(())
}

/// Merges buffered ops, one winner per key in key order, over the stored
/// entries of `base`: an [`Assert`](NoveltyOp::Assert) replaces or inserts an
/// entry, a [`Retract`](NoveltyOp::Retract) hides one. A decode error in the
/// collected ops is the stream's first item.
pub(crate) fn overlay_novelty<Key, Value, Base>(
    base: Base,
    pending: Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>,
) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
where
    Key: self::Key,
    Value: self::Value + ConditionalSend,
    Base: Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend,
{
    async_stream::try_stream! {
        futures_util::pin_mut!(base);

        let mut buffered = pending?.into_iter().peekable();
        let mut stored = futures_util::StreamExt::next(&mut base).await.transpose()?;

        loop {
            // Emit whichever side is next in key order; where both hold the
            // same key the buffered op wins and the stored entry is dropped.
            // A buffered op carries raw key bytes and a stored entry a typed
            // key; `Key`'s order agrees with its bytes, so they compare
            // through `as_ref`.
            let take_buffered = match (buffered.peek(), &stored) {
                (None, _) => false,
                (Some(_), None) => true,
                (Some(op), Some(entry)) => op.key.as_slice() <= entry.key.as_ref(),
            };

            if take_buffered {
                let op = buffered.next().expect("peeked");
                if stored.as_ref().is_some_and(|entry| entry.key.as_ref() == op.key.as_slice()) {
                    stored = futures_util::StreamExt::next(&mut base).await.transpose()?;
                }
                if let NoveltyOp::Assert(value) = op.op {
                    yield Entry::new(Key::try_from_bytes(&op.key)?, value);
                }
            } else {
                match stored.take() {
                    Some(entry) => {
                        yield entry;
                        stored = futures_util::StreamExt::next(&mut base).await.transpose()?;
                    }
                    None => break,
                }
            }
        }
    }
}

/// Appends every buffered op whose key falls in `range` to `pending`, walking
/// the live spine root to leaf.
///
/// Push order is root-most first, which is the precedence order: ops flow
/// downward, so a shallower buffer holds the more recent op for a key. Within a
/// single node's buffer the last entry wins; the per-link collection walks the
/// links in child order, which is key order, and a sealed link decodes only its
/// winners. Persistent children are skipped: their buffers, if any, were
/// sealed into the stored bytes and are read back by
/// [`persistent_range`](HitchhikerTree::persistent_range) as part of the base.
/// [`TransientTree::stream_range`](crate::TransientTree::stream_range) merges
/// the same ops over its own spine.
pub(crate) fn collect_novelty_in_range<Key, Value, R>(
    node: &TransientNode<Key, Value>,
    range: &R,
    pending: &mut Vec<NoveltyEntry<Value>>,
) -> Result<(), DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value + Clone,
    R: RangeBounds<Key>,
{
    let TransientNode::Index(index) = node else {
        return Ok(());
    };

    collect_index_novelty::<Key, Value, R>(index, range, pending)?;

    // Descend only into children whose span can intersect the range, so the
    // walk costs the span rather than the spine.
    //
    // Separators are lower bounds: child `at` spans `[sep(at), sep(at + 1))`
    // and the last child runs open-ended.
    for (at, child) in index.children.iter().enumerate() {
        // The first child is open-ended below, as the walker partitions: a
        // key under every separator routes to it.
        let lower = if at == 0 {
            None
        } else {
            child.separator().ok()
        };
        let upper = index
            .children
            .get(at + 1)
            .and_then(|next| next.separator().ok());

        // An open-ended right edge always reaches the range's start; otherwise
        // the range must begin strictly below the next child's separator.
        let above_start = match (upper, range.start_bound()) {
            (Some(upper), Bound::Included(start)) => start.as_ref() < upper,
            (Some(upper), Bound::Excluded(start)) => start.as_ref() < upper,
            _ => true,
        };
        // The child begins at its own separator. An unreadable separator is
        // kept rather than silently dropped.
        let below_end = match (lower, range.end_bound()) {
            (Some(lower), Bound::Included(end)) => lower <= end.as_ref(),
            (Some(lower), Bound::Excluded(end)) => lower < end.as_ref(),
            _ => true,
        };

        if above_start
            && below_end
            && let Node::Transient(child) = child
        {
            collect_novelty_in_range(child, range, pending)?;
        }
    }
    Ok(())
}

/// One step of a stored-entry stream over a live spine.
enum StoredStep<Key, Value> {
    /// A persistent subtree to stream by its root hash.
    Subtree(Blake3Hash),
    /// An owned entry cloned from a live leaf.
    Entry(Entry<Key, Value>),
}

/// Walks the live spine left to right, appending each persistent subtree (as a
/// hash) and each live leaf entry (cloned) to `plan` in ascending key order.
///
/// Buffers are deliberately skipped: this produces the tree's *stored* state,
/// which [`stream_range`](HitchhikerTree::stream_range) merges buffered ops over.
fn collect_stored_plan<Key, Value, R>(
    node: &TransientNode<Key, Value>,
    bounds: &R,
    plan: &mut Vec<StoredStep<Key, Value>>,
) where
    Key: self::Key + Clone,
    Value: self::Value + Clone,
    R: RangeBounds<Key>,
{
    match node {
        TransientNode::Index(index) => {
            // Skip whole subtrees that cannot intersect the range. Without this
            // a bounded scan still enumerates every node in the tree, so its
            // cost grows with the tree rather than with the range: a slot scan
            // over one (entity, attribute) pair ends up linear in history.
            //
            // Separators are lower bounds, so child `at` spans
            // `[sep(at), sep(at + 1))` and the last child runs open-ended.
            for (at, child) in index.children.iter().enumerate() {
                // The first child is open-ended below, as the walker
                // partitions: a key under every separator routes to it.
                let lower = if at == 0 {
                    None
                } else {
                    child.separator().ok()
                };
                let upper = index
                    .children
                    .get(at + 1)
                    .and_then(|next| next.separator().ok());

                let above_start = match (upper, bounds.start_bound()) {
                    (Some(upper), Bound::Included(start)) => start.as_ref() < upper,
                    (Some(upper), Bound::Excluded(start)) => start.as_ref() < upper,
                    _ => true,
                };
                // An unreadable separator is kept rather than silently dropped.
                let below_end = match (lower, bounds.end_bound()) {
                    (Some(lower), Bound::Included(end)) => lower <= end.as_ref(),
                    (Some(lower), Bound::Excluded(end)) => lower < end.as_ref(),
                    _ => true,
                };

                if above_start && below_end {
                    match child {
                        Node::Persistent(link) => plan.push(StoredStep::Subtree(link.node.clone())),
                        Node::Transient(child) => collect_stored_plan(child, bounds, plan),
                    }
                }
            }
        }
        TransientNode::Segment(segment) => {
            for entry in segment.entries() {
                if bounds.contains(&entry.key) {
                    plan.push(StoredStep::Entry(Entry::clone(entry)));
                }
            }
        }
    }
}

/// Reads together what applying `ops` to the tree under `root` will read, one
/// round trip for each level: the stored leaves the ops land on, and then what
/// those leaves and the live ones are joined with ([`Joins`]). Applied one by
/// one, each op would wait for its own.
///
/// Answers how many entries the leaves the ops land on hold. It is advisory as
/// [`HitchhikerTree::open_ahead`] is: a node that fails to load is left to the
/// op that needs it.
async fn open_targets<Key, Value, D, Env>(
    root: &TransientNode<Key, Value>,
    ops: &[NoveltyEntry<Value>],
    manifest: &Manifest,
    env: &Env,
    reading: &Reading,
) -> usize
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
    let mut ahead = Ahead::of(ops.len());
    // Ops are in the order of their keys only within the buffer each came from.
    // Sorted, those of one leaf are together, up to the separator to its right.
    let mut order: Vec<usize> = (0..ops.len()).collect();
    order.sort_by(|left, right| ops[*left].key.cmp(&ops[*right].key));
    let mut live = Vec::new();
    let mut rest = &order[..];
    while let Some(at) = rest.first() {
        let landing = Landing::of(root, &ops[*at].key);
        let end = match &landing {
            Ok(landing) => landing.end,
            Err(waits) => waits.and_then(|(_, end)| end),
        };
        let beyond = |at: &usize| end.is_some_and(|end| ops[*at].key[..] >= *end);
        let count = rest.iter().skip(1).position(beyond);
        let (landed, after) = rest.split_at(count.map_or(rest.len(), |count| count + 1));
        rest = after;
        match landing {
            Ok(landing) => live.push((landing, landed)),
            Err(Some((link, end))) => {
                for at in landed {
                    ahead.land(*at, link, end);
                }
            }
            Err(None) => {}
        }
    }

    let mut held = 0;
    let mut joins = Joins::default();
    for (landing, landed) in &live {
        held += landing.leaf.entries().len();
        joins.judge::<_, _, D>(
            landing.leaf,
            landing.end,
            &landing.run,
            ops,
            landed,
            manifest,
        );
    }
    let points: Vec<_> = ops.iter().map(|op| (&op.key[..], &op.key[..])).collect();
    for stored in ahead.read::<_, Key, Value, _>(&points, env, reading).await {
        if let Ok(TransientNode::Segment(leaf)) = TransientNode::open(&stored.leaf, stored.start) {
            held += leaf.entries().len();
            let end = stored.end.as_deref();
            joins.judge::<_, _, D>(&leaf, end, &(&[], 0), ops, &stored.ops, manifest);
        }
    }

    // Twice at most: what lies left of an emptied leaf is known to be needed
    // once the leaf to its right is read.
    while !joins.is_empty() {
        let Joins { beside, pieces } = mem::take(&mut joins);
        let mut ahead = Ahead::of(beside.len() + pieces.len());
        for (at, (beside, emptied)) in beside.iter().enumerate() {
            match Landing::of(root, beside) {
                Ok(landing) => joins.reveal::<_, _, D>(landing.leaf, emptied, manifest),
                Err(Some((link, end))) => ahead.land(at, link, end),
                Err(None) => {}
            }
        }
        for (at, piece) in pieces.iter().enumerate() {
            ahead.stop(beside.len() + at, piece);
        }
        let points = beside.iter().map(|(key, _)| (&key[..], &key[..]));
        let points: Vec<_> = points
            .chain(pieces.iter().map(|_| (&[][..], &[][..])))
            .collect();
        for stored in ahead.read::<_, Key, Value, _>(&points, env, reading).await {
            if let Ok(TransientNode::Segment(leaf)) =
                TransientNode::open(&stored.leaf, stored.start)
            {
                for (_, emptied) in stored.ops.iter().filter_map(|at| beside.get(*at)) {
                    joins.reveal::<_, _, D>(&leaf, emptied, manifest);
                }
            }
        }
    }
    held
}

/// A live leaf that an op lands on.
struct Landing<'a, Key, Value> {
    /// The leaf.
    leaf: &'a TransientSegment<Key, Value>,
    /// The separator to its right, if anything is there.
    end: Option<&'a [u8]>,
    /// Its parent's children, itself among them, and its place there.
    run: (&'a [Node<Key, Value>], usize),
}

/// The node an op waits for, and the separator to that node's right.
type Waits<'a> = (&'a Link, Option<&'a [u8]>);

impl<'a, Key, Value> Landing<'a, Key, Value>
where
    Key: self::Key,
    Value: self::Value,
{
    /// The live leaf under `root` that `key` lands on, whatever is buffered on
    /// the way, or the stored node it first comes to.
    fn of(root: &'a TransientNode<Key, Value>, key: &[u8]) -> Result<Self, Option<Waits<'a>>> {
        let (mut node, mut end) = (root, None);
        let mut run: (&[Node<Key, Value>], usize) = (&[], 0);
        loop {
            let index = match node {
                TransientNode::Index(index) => index,
                TransientNode::Segment(leaf) => return Ok(Self { leaf, end, run }),
            };
            let at = child_index::<Key, Value>(&index.children, key).map_err(|_| None)?;
            if let Some(Ok(next)) = index.children.get(at + 1).map(Node::separator) {
                end = Some(next);
            }
            run = (&index.children, at);
            match &index.children[at] {
                Node::Persistent(link) => return Err(Some((link, end))),
                Node::Transient(child) => node = child,
            }
        }
    }
}

/// What the leaves that ops land on are joined with as the ops are applied.
#[derive(Default)]
struct Joins {
    /// A key in the leaf beside each one that loses its first or last entry,
    /// and the left edge of one that loses all: it goes to the leaf after it.
    beside: Vec<(Vec<u8>, Option<Separator>)>,
    /// The stored pieces of the runs that a live leaf is a piece of.
    pieces: Vec<Blake3Hash>,
}

impl Joins {
    /// Whether there is nothing to read.
    fn is_empty(&self) -> bool {
        self.beside.is_empty() && self.pieces.is_empty()
    }

    /// Adds the leaf left of `edge` where the cut there goes as the leaf to its
    /// right comes to begin with `start`.
    fn move_edge<D: Distribution>(&mut self, edge: &Separator, start: &[u8], manifest: &Manifest) {
        let moved = Separator::from(D::reseparate(start, edge));
        if seam_cut_dissolves::<D>(edge.hashed(), moved.hashed(), manifest) {
            self.beside.extend(just_below(edge).map(|key| (key, None)));
        }
    }

    /// Adds what lies left of the leaf that `leaf` takes the place of, the
    /// emptied one that began at `emptied`.
    fn reveal<Key, Value, D>(
        &mut self,
        leaf: &TransientSegment<Key, Value>,
        emptied: &Option<Separator>,
        manifest: &Manifest,
    ) where
        Key: self::Key,
        Value: self::Value,
        D: Distribution,
    {
        if let (Some(edge), Some(first)) = (emptied, leaf.entries().first()) {
            self.move_edge::<D>(edge, first.key.as_ref(), manifest);
        }
    }

    /// Adds what `leaf` is joined with once the ops at `landed`, in the order of
    /// their keys, are applied.
    /// It looks at the ops as a whole, where the edits go one after the other:
    /// a join that only the state between two of them brings about is not
    /// seen, and is left to the edit.
    fn judge<Key, Value, D>(
        &mut self,
        leaf: &TransientSegment<Key, Value>,
        end: Option<&[u8]>,
        run: &(&[Node<Key, Value>], usize),
        ops: &[NoveltyEntry<Value>],
        landed: &[usize],
        manifest: &Manifest,
    ) where
        Key: self::Key,
        Value: self::Value + Clone,
        D: Distribution,
    {
        let entries = leaf.entries();
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            return;
        };
        let goes = |key: &Key| {
            let key = key.as_ref();
            let from = landed.partition_point(|at| ops[*at].key[..] < *key);
            let of_key = landed[from..].iter().map(|at| &ops[*at]);
            let mut of_key = of_key.take_while(|op| op.key[..] == *key);
            of_key.any(|op| matches!(op.op, NoveltyOp::Retract))
        };
        let landed = || landed.iter().map(|at| &ops[*at]);

        // The last entry goes, or one that earns no cut comes after it.
        if let Some(end) = end {
            let joined = goes(&last.key)
                || landed().any(|op| match &op.op {
                    NoveltyOp::Assert(value) if op.key[..] > *last.key.as_ref() => {
                        Key::try_from_bytes(&op.key).is_ok_and(|key| {
                            let entry = SegmentEntry::from(Entry::new(key, value.clone()));
                            !D::leaf_cut(entry.hashed(), entry.weight(manifest), manifest)
                        })
                    }
                    _ => false,
                });
            if joined {
                let emptied = entries.iter().all(|entry| goes(&entry.key));
                let emptied = emptied.then(|| leaf.separator.clone());
                self.beside.push((end.to_vec(), emptied));
            }
        }

        // The first entry goes, or another comes before it, and the cut to its
        // left with it.
        let before = landed()
            .filter(|op| matches!(op.op, NoveltyOp::Assert(_)) && op.key[..] < *first.key.as_ref())
            .map(|op| &op.key[..])
            .min();
        let start = before.or_else(|| {
            let mut left = entries.iter().filter(|entry| !goes(&entry.key));
            let start = goes(&first.key).then(|| left.next())??;
            Some(start.key.as_ref())
        });
        if let Some(start) = start {
            self.move_edge::<D>(&leaf.separator, start, manifest);
        }

        // A leaf cut by force is one piece of a run, and is cut anew with the
        // others where an entry comes or goes.
        let (children, at) = *run;
        let forced = |at: usize| {
            let separator = children[at].separator();
            separator.is_ok_and(|separator| separator.len() > manifest.max_separator as usize)
        };
        let (mut low, mut high) = (at, at);
        while low > 0 && forced(low) {
            low -= 1;
        }
        while high + 1 < children.len() && forced(high + 1) {
            high += 1;
        }
        if low < high
            && landed().any(|op| {
                let found = entries.binary_search_by(|entry| entry.key.as_ref().cmp(&op.key[..]));
                found.is_ok() == matches!(op.op, NoveltyOp::Retract)
            })
        {
            self.pieces
                .extend(children[low..=high].iter().filter_map(|piece| match piece {
                    Node::Persistent(link) => Some(link.node.clone()),
                    Node::Transient(_) => None,
                }));
        }
    }
}

/// A key that sorts below `separator` and above what a tree holds below it, or
/// none for the least separator there is.
fn just_below(separator: &[u8]) -> Option<Vec<u8>> {
    let mut key = separator.to_vec();
    let last = key.pop()?;
    if last > 0 {
        key.push(last - 1);
        key.extend([u8::MAX; 8]);
    }
    Some(key)
}

/// How many nodes [`HitchhikerTree::open_ahead`] reads for one range: the
/// path to its first key, and what a cell of a few values more than a leaf
/// holds spreads over.
const RANGE_NODES: usize = 16;

/// The stored nodes that some ranges still have to go through, as
/// [`HitchhikerTree::open_ahead`] and [`open_targets`] read them.
#[derive(Default)]
struct Ahead {
    /// The ranges, by position, that wait for each node.
    stopped: HashMap<Blake3Hash, Vec<usize>>,
    /// The nodes not yet asked for, in the order the ranges came to them.
    queue: Vec<Blake3Hash>,
    /// How many nodes each range has waited for, by position.
    asked: Vec<usize>,
    /// The separators to the left and to the right of each node that ops wait
    /// for, where anything is there. Look-ups keep none.
    spans: HashMap<Blake3Hash, Span>,
}

/// The separators to the left and to the right of a node.
type Span = (Vec<u8>, Option<Vec<u8>>);

/// A stored leaf that ops land on.
struct Stored<Key, Value> {
    /// The leaf.
    leaf: PersistentNode<Key, Value>,
    /// The separator to its left.
    start: Vec<u8>,
    /// The separator to its right, if anything is there.
    end: Option<Vec<u8>>,
    /// The ops that land on it, by position.
    ops: Vec<usize>,
}

impl Ahead {
    /// The reads of `count` look-ups or ops.
    fn of(count: usize) -> Self {
        Self {
            asked: vec![0; count],
            ..Self::default()
        }
    }

    /// Op `at` waits for the node `link` names, which ends at `end`.
    fn land(&mut self, at: usize, link: &Link, end: Option<&[u8]>) {
        if !self.spans.contains_key(&link.node) {
            let span = (link.separator.to_vec(), end.map(<[u8]>::to_vec));
            self.spans.insert(link.node.clone(), span);
        }
        self.stop(at, &link.node);
    }

    /// Reads the nodes the ranges wait for, and those below them, each level's
    /// together. Answers the leaves that ops land on.
    async fn read<Point, Key, Value, Env>(
        mut self,
        ranges: &[(Point, Point)],
        env: &Env,
        reading: &Reading,
    ) -> Vec<Stored<Key, Value>>
    where
        Point: AsRef<[u8]> + PartialEq + ConditionalSync,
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
        let mut leaves = Vec::new();
        let mut reads = FuturesUnordered::new();
        loop {
            reads.extend(self.queue.drain(..).map(|hash| async move {
                let node = reading.read(&hash).perform(env).await.ok().flatten();
                (hash, node)
            }));
            let Some((hash, node)) = reads.next().await else {
                break;
            };
            let waiting = self.stopped.remove(&hash).unwrap_or_default();
            let span = self.spans.remove(&hash);
            let node: Option<PersistentNode<Key, Value>> = node;
            let Some(node) = node else {
                continue;
            };
            let NodeBody::Index(index) = node.body() else {
                if let Some((start, end)) = span {
                    let (leaf, ops) = (node.clone(), waiting);
                    leaves.push(Stored {
                        leaf,
                        start,
                        end,
                        ops,
                    });
                }
                continue;
            };
            for at in waiting {
                let (start, end) = &ranges[at];
                let Ok(first) = index.route(start.as_ref()) else {
                    continue;
                };
                let point = start == end;
                // A look-up ends at a write buffered here, as `follow` has it.
                // An op goes on to its leaf whatever is buffered on the way.
                if point
                    && span.is_none()
                    && let Some(buffer) = index.buffer_for(first)
                    && !matches!(buffer.resolve::<Key>(start.as_ref()), Ok(None))
                {
                    continue;
                }
                let last = if point {
                    first
                } else {
                    index.route(end.as_ref()).unwrap_or(first)
                };
                for child in first..=last {
                    let Ok(hash) = index.hash_at(child) else {
                        continue;
                    };
                    if let Some((_, end)) = &span
                        && !self.spans.contains_key(hash)
                        && let Ok(start) = index.separator(child)
                    {
                        let end = index.separator(child + 1).ok().or_else(|| end.clone());
                        self.spans.insert(hash.clone(), (start, end));
                    }
                    self.stop(at, hash);
                }
            }
        }
        leaves
    }

    /// Range `at` waits for the node `hash` names, which is queued if nobody
    /// waits for it yet.
    fn stop(&mut self, at: usize, hash: &Blake3Hash) {
        if self.asked[at] == RANGE_NODES {
            return;
        }
        self.asked[at] += 1;
        let waiting = self.stopped.entry(hash.clone()).or_default();
        if waiting.is_empty() {
            self.queue.push(hash.clone());
        }
        waiting.push(at);
    }

    /// Follows range `at` through the nodes held in memory, down to the
    /// stored ones. A key with a buffered write on the way ends there, as its
    /// look-up does.
    fn follow<Key, Value>(
        &mut self,
        at: usize,
        range: &(Key, Key),
        node: &TransientNode<Key, Value>,
    ) where
        Key: self::Key,
        Value: self::Value + Clone,
        Value::Archived: for<'a> CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    {
        let TransientNode::Index(index) = node else {
            return;
        };
        let (start, end) = range;
        let point = start == end;
        let Ok(first) = child_index::<Key, Value>(&index.children, start.as_ref()) else {
            return;
        };
        if point
            && !matches!(
                index.novelty.resolve::<Key>(first, start.as_ref()),
                Ok(None)
            )
        {
            return;
        }
        let last = if point {
            first
        } else {
            child_index::<Key, Value>(&index.children, end.as_ref()).unwrap_or(first)
        };
        for child in &index.children[first..=last] {
            match child {
                Node::Persistent(link) => self.stop(at, &link.node),
                Node::Transient(child) => self.follow(at, range, child),
            }
        }
    }
}

/// Index of the child whose subtree covers `key`: separators are lower bounds,
/// so it is the LAST child whose separator is at or below the key, and a key
/// sorting below every separator clamps to the leftmost child.
///
/// Mirrors the transient tree's routing (and `carry_novelty`'s re-attachment
/// rule) so a buffered read descends the same way a canonical edit would.
fn child_index<Key, Value>(
    children: &[Node<Key, Value>],
    key: &[u8],
) -> Result<usize, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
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

/// Replays a list of buffered ops as canonical inserts/deletes on an edit batch.
async fn replay_ops<Key, Value, D, Env>(
    edit: TransientTree<Key, Value, D>,
    ops: Vec<NoveltyEntry<Value>>,
    storage: &Env,
) -> Result<TransientTree<Key, Value, D>, DialogSearchTreeError>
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
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    // Bulk-load fast path: a batch landing in an EMPTY tree builds the
    // canonical tree bottom-up in one pass instead of one canonical edit
    // per op — history independence guarantees the same bytes, and
    // converge_check's single-commit arm pins that equality.
    if edit.is_unplanted() && !ops.is_empty() {
        return Box::pin(edit.plant(ops, storage)).await;
    }
    // Most writes buffer every op and replay none: return before building
    // the replay, whose future is large enough that setting it up costs
    // a measurable share of a write that does nothing else here. It is boxed
    // for the same reason: its room is not part of a write that replays none.
    if ops.is_empty() {
        return Ok(edit);
    }
    // The ops in order through the canonical edit path, which takes the
    // ops that land on one force-split run together.
    Box::pin(edit.replay(ops, storage)).await
}

/// Whether any node in the stored subtree rooted at `hash` carries buffered
/// ops (sealed `novelty`).
///
/// Novelty lives only in index nodes, so the probe walks the subtree's index
/// spine and never touches a leaf. It is what lets the drain lift exactly the
/// subtrees that need rewriting, leaving every clean subtree's hash untouched.
fn subtree_has_novelty<'a, Key, Value, Env>(
    hash: &'a Blake3Hash,
    env: &'a Env,
    reading: &'a Reading,
) -> BoolFuture<'a>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    Box::pin(async move {
        let node: PersistentNode<Key, Value> = reading.node(env, hash).await?;
        let links = match node.body() {
            NodeBody::Segment(_) => return Ok(false),
            NodeBody::Index(index) => {
                if index.novelty_len() != 0 {
                    return Ok(true);
                }
                index.links()?
            }
        };
        for link in links {
            if subtree_has_novelty::<Key, Value, Env>(&link.node, env, reading).await? {
                return Ok(true);
            }
        }
        Ok(false)
    })
}

/// Drains every `novelty` buffer in the subtree rooted at `node` into `ops`,
/// leaving all buffers empty. Persistent index children whose subtree still
/// carries sealed novelty are lifted so their buffers drain too; subtrees with
/// no novelty anywhere below them are never lifted, so untouched regions keep
/// their hashes through structural sharing.
///
/// The walk is POST-order: a node's children are drained before its own
/// buffer is appended. Ops flow root to leaf, so along any path deeper means
/// older; post-order therefore appends the oldest ops first and the root's
/// newest last, and the caller's stable sort by key preserves that, leaving
/// the shallowest (newest) op for every key in the last position for
/// last-write-wins replay. Within one node the buffer is already sorted with
/// the newest op for a key last, so appending it whole keeps that order too.
fn drain_novelty<'a, Key, Value, Env>(
    node: &'a mut TransientNode<Key, Value>,
    ops: &'a mut Vec<NoveltyEntry<Value>>,
    env: &'a Env,
    reading: &'a Reading,
) -> UnitFuture<'a>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    Box::pin(async move {
        if let TransientNode::Index(index) = node {
            for child in &mut index.children {
                if let Node::Persistent(link) = child {
                    if !subtree_has_novelty::<Key, Value, Env>(&link.node, env, reading).await? {
                        continue;
                    }
                    // Measurement-only (uncommitted, env-gated) lift breadcrumb.
                    dialog_storage::dup_audit::note_lift(link.node.as_bytes(), "drain_novelty");
                    lift_child(child, env, reading).await?;
                }
                if let Node::Transient(child) = child {
                    drain_novelty(child, ops, env, reading).await?;
                }
            }
            ops.extend(index.novelty.take_all::<Key>()?);
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use crate::helpers::{Blocks, Holding, ObservingBlocks, ReadEvent};
    use anyhow::Result;
    use dialog_capability::{Provider, Resume};
    use dialog_common::Blake3Hash;
    use futures_util::TryStreamExt as _;
    use parking_lot::Mutex;
    use std::collections::HashSet;

    use super::{FlushPolicy, FlushTrigger, HitchhikerTree, RANGE_NODES, Settle};
    use crate::helpers::{
        DistributionSimulator, SpecKey, TestStorage as SpecStorage, encode_key, test_storage,
    };
    use crate::nodes::{Preload, Read};
    use crate::{
        Change, Delta, DialogSearchTreeError, Manifest, Node, NodeBody, NoveltyEntry, NoveltyOp,
        PersistentNode, PersistentTree, TransientNode, TransientTree, tree_spec,
    };

    /// The three flush policies, so an oracle can assert behavior is identical
    /// across all of them (the canonical form is policy-independent).
    const POLICIES: [FlushPolicy; 3] = [
        FlushPolicy::Amortized,
        FlushPolicy::Recursive,
        FlushPolicy::Immediate,
    ];

    type TestStorage = Blocks;
    type TestTree = PersistentTree<[u8; 4], Vec<u8>>;
    type TestHitchhiker = HitchhikerTree<[u8; 4], Vec<u8>>;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A tiny deterministic xorshift PRNG, matching the one the transient tree
    /// tests use, so the property tests are reproducible without seeded `rand`.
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

        fn shuffle<T>(&mut self, items: &mut [T]) {
            for i in (1..items.len()).rev() {
                let j = (self.next_u32() as usize) % (i + 1);
                items.swap(i, j);
            }
        }
    }

    /// Builds a canonical reference tree by inserting `keys` one at a time, each
    /// in its own edit batch, flushing after each. This is the history-independent
    /// canonical oracle a canonicalized hitchhiker tree must reproduce.
    async fn sequential(keys: &[u32], storage: &mut TestStorage) -> Result<TestTree> {
        let mut tree = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for &k in keys {
            tree = tree
                .edit()
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), storage)
                .await?
                .persist(&mut delta)?;
            flush(&mut delta, storage).await?;
        }
        Ok(tree)
    }

    async fn flush<K, V>(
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

    /// A full buffer sheds several links, and the children it hands them to
    /// are read together: over a remote each would be a round trip of its own.
    #[dialog_common::test]
    async fn it_reads_the_children_a_full_buffer_sheds_to_together() -> Result<()> {
        let storage = ObservingBlocks::new();
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest {
                max_segment: 200,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        );
        for key in 0..8000u32 {
            edit = edit.insert(key.to_be_bytes(), vec![1; 4], &storage).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            let block = node.buffer().expect("a node built from its block has one");
            storage.store(block.clone());
        }
        let reading = crate::Reading::new(crate::helpers::test_subject());
        let root: PersistentNode<[u8; 4], Vec<u8>> = reading.node(&storage, tree.root()).await?;
        let root = TransientNode::open(&root, Vec::new())?;
        let edges: Vec<u32> = super::link_bounds(&root.as_index()?.children)?
            .into_iter()
            .map(|bound| {
                let mut key = [0; 4];
                key[..bound.len()].copy_from_slice(bound);
                u32::from_be_bytes(key)
            })
            .collect();

        for children in [2, 4, 8] {
            // Two writes a child fill its buffer and overflow the root's.
            let writes: Vec<u32> = edges[..children]
                .iter()
                .flat_map(|edge| [*edge, edge + 1])
                .collect();
            let mut live = HitchhikerTree::open(&tree).with_op_buf_size(2);
            for key in &writes {
                live = live
                    .insert_deferred(key.to_be_bytes(), vec![2; 4], &storage)
                    .await?;
            }
            storage.reset();
            let live = live.settle(&storage).await?;
            assert_eq!(storage.read_log().len(), children);
            assert_eq!(storage.peak_reads_in_flight(), children);
            for key in &writes {
                let found = live.get(&key.to_be_bytes(), &storage).await?;
                assert_eq!(found, Some(vec![2; 4]));
            }
        }
        Ok(())
    }

    /// The writes a settle carries to the leaves read those leaves together:
    /// over a remote each would be a round trip of its own. The tree is the
    /// one the same writes make a leaf at a time.
    #[dialog_common::test]
    async fn it_reads_the_leaves_its_writes_land_in_together() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest {
                max_segment: 2_000,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        );
        for key in 0..8000u32 {
            edit = edit.insert(key.to_be_bytes(), vec![1; 4], &blocks).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        blocks.flush(&mut delta);

        // Far apart, so that each lands in a leaf of its own.
        let writes: Vec<[u8; 4]> = (0..8u32).map(|at| (at * 1000).to_be_bytes()).collect();
        let (mut roots, mut peaks) = (Vec::new(), Vec::new());
        for together in [false, true] {
            let storage = Holding::new(&blocks);
            let mut live = HitchhikerTree::open(&tree).with_flush_policy(FlushPolicy::Immediate);
            blocks.reset();
            if together {
                let ops = writes.iter().map(|key| NoveltyEntry {
                    key: key.to_vec(),
                    op: NoveltyOp::Assert(vec![2; 4]),
                });
                live = live.write(ops.collect(), &storage).await?;
            } else {
                for key in &writes {
                    live = live.insert(*key, vec![2; 4], &storage).await?;
                }
            }
            let mut log = blocks.read_log();
            log.sort();
            let mut delta = Delta::zero();
            let written = live.canonicalize(&storage, &mut delta).await?;
            roots.push((written.root().clone(), log));
            peaks.push(blocks.peak_reads_in_flight());
        }
        assert_eq!(roots[0], roots[1], "the same tree, from the same nodes");
        assert_eq!(peaks[0], 1, "one at a time, each waits for the one before");
        assert!(
            peaks[1] >= writes.len(),
            "the leaves go together: {peaks:?}"
        );
        Ok(())
    }

    /// Opening ranges ahead reads each node their look-ups need once, a whole
    /// level of them at a time, and leaves the look-ups nothing to read. It
    /// reads nothing else: not the path of a key whose write is buffered, in
    /// memory or in a stored node.
    #[dialog_common::test]
    async fn it_opens_ranges_ahead_a_level_at_a_time() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest {
                max_segment: 2_000,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        );
        for key in 0..8000u32 {
            edit = edit.insert(key.to_be_bytes(), vec![1; 4], &blocks).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        blocks.flush(&mut delta);

        let mut ranges: Vec<([u8; 4], [u8; 4])> = Vec::new();
        for at in 0..40u32 {
            let start = at * 200;
            // Points, and ranges of several leaves.
            let end = if at % 2 == 0 { start } else { start + 130 };
            ranges.push((start.to_be_bytes(), end.to_be_bytes()));
        }
        // The same path again, for which nothing more is read.
        ranges.push(ranges[0]);

        // The same tree with writes of two of the points in its stored root.
        let mut held = HitchhikerTree::open(&tree);
        held = held
            .insert_deferred(800u32.to_be_bytes(), vec![3; 4], &blocks)
            .await?;
        held = held.delete_deferred(1200u32.to_be_bytes(), &blocks).await?;
        // And of two keys inside wider ranges, which still read all their leaves.
        held = held
            .insert_deferred(650u32.to_be_bytes(), vec![3; 4], &blocks)
            .await?;
        held = held.delete_deferred(1050u32.to_be_bytes(), &blocks).await?;
        let root = held.persist(&mut delta)?;
        blocks.flush(&mut delta);
        let written = PersistentTree::seal(tree.reading().clone(), root);

        let mut plain = 0;
        // With how many of the leaves a buffered write spares.
        for (tree, loaded, spared) in [
            (&tree, false, 0),
            (&tree, true, 1),
            (&written, false, 2),
            (&written, true, 3),
        ] {
            let mut read = Vec::new();
            for ahead in [false, true] {
                let storage = Holding::new(&blocks);
                let mut live = HitchhikerTree::open(tree);
                if loaded {
                    live = live
                        .insert_deferred(400u32.to_be_bytes(), vec![2; 4], &storage)
                        .await?;
                }
                blocks.reset();
                if ahead {
                    live.open_ahead(&ranges, &storage).await;
                    let peak = blocks.peak_reads_in_flight();
                    assert!(peak >= 40 - spared, "leaves go together");
                }
                let opened = blocks.read_log().len();
                let mut found = Vec::new();
                for (start, end) in &ranges {
                    found.push(look_up(&live, *start, *end, &storage).await?);
                }
                let mut log = blocks.read_log();
                if ahead {
                    assert_eq!(log.len(), opened, "the look-ups read nothing more");
                }
                log.sort();
                read.push((log, found));
            }
            assert_eq!(read[0], read[1], "the same nodes, each once");
            let held = |at: usize| read[0].1[at].len();
            let gone = usize::from(spared >= 2);
            assert_eq!([held(3), held(5)], [131, 131 - gone], "a range is whole");
            let nodes = read[0].0.len();
            plain = plain.max(nodes);
            // The root is read already where a write went into it.
            let read = nodes + usize::from(loaded);
            assert_eq!(read, plain - spared, "no leaf of a buffered write");
        }
        Ok(())
    }

    /// A remote store, and which of its nodes this replica holds: those it has
    /// read. A read of only what is held finds no other.
    struct Remote<'a> {
        nodes: Holding<'a, ObservingBlocks>,
        held: Mutex<HashSet<Blake3Hash>>,
    }

    type TestNode = PersistentNode<[u8; 4], Vec<u8>>;

    impl Provider<Read<TestNode>> for Remote<'_> {
        fn execute(
            &self,
            read: Read<TestNode>,
        ) -> Resume<'_, Result<Option<TestNode>, DialogSearchTreeError>> {
            Resume::later(async move {
                if read.local && !self.held.lock().contains(&read.name) {
                    return Ok(None);
                }
                let name = read.name.clone();
                let node = read.perform(&self.nodes).await;
                self.held.lock().insert(name);
                node
            })
        }
    }

    impl Provider<Preload<TestNode>> for Remote<'_> {
        fn execute(&self, _: Preload<TestNode>) -> Resume<'_, ()> {
            Resume::now(())
        }
    }

    /// How often a read began with none under way.
    fn waited(blocks: &ObservingBlocks) -> usize {
        let (mut under_way, mut waited) = (0, 0);
        for (_, event) in blocks.events() {
            if event == ReadEvent::Requested {
                waited += usize::from(under_way == 0);
                under_way += 1;
            } else {
                under_way -= 1;
            }
        }
        waited
    }

    /// Writes of keys that a stored node on the way holds an earlier write of
    /// go on to their leaves, and wait for those together all the same.
    #[dialog_common::test]
    async fn it_reads_the_leaves_past_what_is_buffered_on_the_way() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest {
                max_segment: 200,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        );
        for key in 0..8000u32 {
            edit = edit.insert(key.to_be_bytes(), vec![1; 4], &blocks).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        blocks.flush(&mut delta);
        let key = |at: u32| (at * 200 + 7).to_be_bytes();
        let lookup = async |live: &HitchhikerTree<[u8; 4], Vec<u8>>, at: u32| {
            blocks.reset();
            live.get(&key(at), &blocks).await?;
            Ok::<_, DialogSearchTreeError>(blocks.read_log().len())
        };
        let levels = lookup(&HitchhikerTree::open(&tree), 0).await?;

        let mut held = HitchhikerTree::open(&tree).with_op_buf_size(8);
        for at in 0..40 {
            held = held.insert_deferred(key(at), vec![2; 4], &blocks).await?;
        }
        let held = held.settle(&blocks).await?;
        let root = held.persist(&mut delta)?;
        blocks.flush(&mut delta);
        let written = PersistentTree::seal(tree.reading().clone(), root);
        let mut below = 0;
        for at in 0..40 {
            let read = lookup(&HitchhikerTree::open(&written), at).await?;
            below += usize::from(read > 1 && read < levels);
        }
        assert!(below > 3, "{below} are held in a node below the root");

        let remote = Remote {
            nodes: Holding::new(&blocks),
            held: Mutex::default(),
        };
        let writes = (0..40).map(|at| NoveltyEntry {
            key: key(at).to_vec(),
            op: NoveltyOp::Assert(vec![3; 4]),
        });
        blocks.reset();
        let live = HitchhikerTree::open(&written).with_flush_policy(FlushPolicy::Immediate);
        let live = live
            .write_with(writes.collect(), &remote, Settle::Now)
            .await?;
        let waited = waited(&blocks);
        assert!(waited <= levels, "{waited} for {levels} levels");
        for at in 0..40 {
            let found = live.get(&key(at), &blocks).await?;
            assert_eq!(found, Some(vec![3; 4]));
        }
        Ok(())
    }

    /// Writes that go to leaves a replica does not hold wait for them once:
    /// they are read together, and no other is.
    #[dialog_common::test]
    async fn it_reads_the_leaves_a_batch_writes_to_together() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest {
                max_segment: 200,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        );
        for key in 0..8000u32 {
            edit = edit.insert(key.to_be_bytes(), vec![1; 4], &blocks).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        blocks.flush(&mut delta);

        let reading = crate::Reading::new(crate::helpers::test_subject());
        let root: TestNode = reading.node(&blocks, tree.root()).await?;
        let root = TransientNode::<_, Vec<u8>>::open(&root, Vec::new())?;
        // The first key of each root's child but the first, and the last key of
        // the one before it: a leaf begins with the one and ends with the other.
        let edges = super::link_bounds::<[u8; 4], _>(&root.as_index()?.children)?;
        let edges = edges.into_iter().skip(1).map(|bound| {
            let mut key = [0; 4];
            key[..bound.len()].copy_from_slice(bound);
            u32::from_be_bytes(key)
        });
        let first: Vec<u32> = edges.collect();
        assert!(first.len() > 3);
        let last = first.iter().map(|key| key - 1).collect();
        // New values of keys the tree holds, which move no leaf's edge.
        let within: Vec<u32> = (0..40).map(|at| at * 200 + 7).collect();
        // How many levels a look-up waits for: the ops wait for as many, and
        // once more for the leaves on either side of one that is emptied.
        blocks.reset();
        let live = HitchhikerTree::open(&tree);
        let found = live.get(&within[0].to_be_bytes(), &blocks).await?;
        assert!(found.is_some());
        let levels = blocks.read_log().len();
        for (keys, op, most) in [
            (within, NoveltyOp::Assert(vec![2; 4]), levels),
            (last, NoveltyOp::Retract, 3 * levels),
            (first, NoveltyOp::Retract, 3 * levels),
        ] {
            let mut written = Vec::new();
            for together in [true, false] {
                let remote = Remote {
                    nodes: Holding::new(&blocks),
                    held: Mutex::default(),
                };
                let mut live =
                    HitchhikerTree::open(&tree).with_flush_policy(FlushPolicy::Immediate);
                let mut writes = Vec::new();
                for key in &keys {
                    writes.push(NoveltyEntry {
                        key: key.to_be_bytes().to_vec(),
                        op: op.clone(),
                    });
                }
                blocks.reset();
                if together {
                    live = live.write_with(writes, &remote, Settle::Now).await?;
                    // At most once a level, and once more for what lies beside.
                    let waited = waited(&blocks);
                    assert!(waited <= most, "{waited}");
                } else {
                    for write in writes {
                        live = live.write_with(vec![write], &remote, Settle::Now).await?;
                    }
                    assert_eq!(blocks.peak_reads_in_flight(), 1);
                }
                let mut read = blocks.read_log();
                read.sort();
                let mut delta = Delta::zero();
                let tree = live.canonicalize(&remote, &mut delta).await?;
                written.push((tree.root().clone(), read));
            }
            assert_eq!(written[0], written[1], "one tree, of the same nodes");
        }
        Ok(())
    }

    /// A range over the whole tree does not read the whole tree ahead.
    #[dialog_common::test]
    async fn it_opens_a_bounded_part_of_a_wide_range() -> Result<()> {
        let blocks = ObservingBlocks::new();
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest {
                max_segment: 200,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            },
        );
        for key in 0..2000u32 {
            edit = edit.insert(key.to_be_bytes(), vec![1; 4], &blocks).await?;
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        blocks.flush(&mut delta);

        let storage = Holding::new(&blocks);
        let live = HitchhikerTree::open(&tree);
        let all = (0u32.to_be_bytes(), u32::MAX.to_be_bytes());
        blocks.reset();
        live.open_ahead(&[all], &storage).await;
        assert_eq!(blocks.read_log().len(), RANGE_NODES);
        let found = look_up(&live, all.0, all.1, &storage).await?;
        assert_eq!(found.len(), 2000);
        assert!(blocks.read_log().len() > 4 * RANGE_NODES);
        Ok(())
    }

    /// What `live` holds from `start` to `end`: read as a point where they
    /// are one key, and scanned where they are not.
    async fn look_up(
        live: &HitchhikerTree<[u8; 4], Vec<u8>>,
        start: [u8; 4],
        end: [u8; 4],
        storage: &Holding<'_, ObservingBlocks>,
    ) -> Result<Vec<Vec<u8>>> {
        if start == end {
            return Ok(live.get(&start, storage).await?.into_iter().collect());
        }
        let found: Vec<_> = live
            .stream_range(start..=end, storage)
            .try_collect()
            .await?;
        Ok(found.into_iter().map(|entry| entry.value).collect())
    }

    /// An overflow cascade that distributes buffered ops to a SUBSET of a
    /// node's children must leave the untouched children as persistent
    /// links: no decode, no re-encode, no re-hash, and — the observable
    /// contract — no delta entry for their (unchanged) blocks at persist.
    /// The retired lift-every-child loop turned each untouched sibling into
    /// a byte-identical re-store, the measured 24-26% duplicate-block share
    /// of sealed bytes (bead dialog-db-59).
    #[dialog_common::test]
    async fn it_keeps_untouched_children_persistent_through_a_cascade() -> Result<()> {
        let mut storage = Blocks::new();

        // A persisted canonical tree wide enough that one key's cascade
        // reaches a strict subset of the root's children.
        let keys: Vec<u32> = (0..2000).collect();
        let tree = sequential(&keys, &mut storage).await?;
        let root_hashes: Vec<Blake3Hash> = {
            let (env, reading) = (
                &storage,
                &crate::Reading::new(crate::helpers::test_subject()),
            );
            let node: crate::PersistentNode<[u8; 4], Vec<u8>> =
                reading.node(env, tree.root()).await?;
            let index = node.as_index()?;
            (0..index.len())
                .map(|at| index.hash_at(at).cloned())
                .collect::<Result<_, _>>()?
        };
        assert!(
            root_hashes.len() >= 2,
            "the fixture needs several children to distinguish touched from untouched"
        );

        // A zero-size buffer with the capacity trigger forces the recursive
        // cascade on the first write; the written key routes into exactly
        // one child's range.
        let buffered = TestHitchhiker::open(&tree)
            .with_op_buf_size(1)
            .with_flush_policy(FlushPolicy::Recursive)
            .with_flush_trigger(FlushTrigger::Capacity);
        let buffered = buffered
            .insert(7u32.to_le_bytes(), vec![0xAB], &storage)
            .await?
            .insert(8u32.to_le_bytes(), vec![0xCD], &storage)
            .await?;
        let mut delta = Delta::zero();
        buffered.persist(&mut delta)?;
        let written: std::collections::HashSet<Blake3Hash> =
            delta.flush().map(|(hash, _)| hash).collect();

        let touched: Vec<&Blake3Hash> = root_hashes
            .iter()
            .filter(|hash| written.contains(hash))
            .collect();
        assert!(
            touched.is_empty(),
            "unchanged children re-entered the delta as byte-identical re-stores: {touched:?}"
        );
        assert!(
            !written.is_empty(),
            "the touched child's rewrite must reach the delta"
        );

        Ok(())
    }

    /// A non-consuming persist must leave a spine that keeps producing
    /// exactly the roots the persist-and-reopen cycle produces: byte
    /// identity of the persisted frames is the whole contract behind
    /// reusing the live spine across commits.
    #[dialog_common::test]
    async fn it_persists_identically_when_the_spine_stays_live() -> Result<()> {
        let mut storage = Blocks::new();

        // A canonical base wide enough for an index root with several
        // children, so cascades touch subsets and re-sealed buffers mix
        // with freshly encoded ones.
        let keys: Vec<u32> = (0..1200).collect();
        let base = sequential(&keys, &mut storage).await?;

        // Live path: one spine held across every batch, serialized with
        // `persist_mut` between batches. Oracle path: reopened from the
        // persisted root before each batch, serialized with the consuming
        // `persist`. The small buffer forces overflow cascades within the
        // run, so both regimes (append and cascade) are covered.
        let mut live = TestHitchhiker::open(&base).with_op_buf_size(8);
        let mut oracle_root = base.root().clone();

        for batch in 0..40u32 {
            let batch_keys: Vec<u32> = (0..3).map(|i| (batch * 7 + i * 13) % 2000).collect();

            let mut delta = Delta::zero();
            for &k in &batch_keys {
                live = live
                    .insert(k.to_le_bytes(), vec![k as u8], &storage)
                    .await?;
            }
            let live_root = live.persist_mut(&mut delta)?;
            flush(&mut delta, &mut storage).await?;

            let oracle_tree: TestTree =
                PersistentTree::at(crate::helpers::test_subject(), oracle_root);
            let mut oracle = TestHitchhiker::open(&oracle_tree).with_op_buf_size(8);
            for &k in &batch_keys {
                oracle = oracle
                    .insert(k.to_le_bytes(), vec![k as u8], &storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            oracle_root = oracle.persist(&mut delta)?;
            flush(&mut delta, &mut storage).await?;

            assert_eq!(
                live_root, oracle_root,
                "live-spine persist diverged from persist-and-reopen at batch {batch}"
            );
        }

        // The two paths must also agree on the canonical form.
        let mut delta = Delta::zero();
        let live_canonical = live.canonicalize(&storage, &mut delta).await?;
        let oracle_tree: TestTree = PersistentTree::at(crate::helpers::test_subject(), oracle_root);
        let mut delta = Delta::zero();
        let oracle_canonical = TestHitchhiker::open(&oracle_tree)
            .canonicalize(&storage, &mut delta)
            .await?;
        assert_eq!(live_canonical.root(), oracle_canonical.root());
        Ok(())
    }

    /// A key written on every commit (an application's own bookkeeping
    /// entry, say) must not grow the root frame: each commit's op for the
    /// key replaces the one the root buffers, so the frame the commit
    /// rewrites carries one op for the key however many commits have
    /// written it. Before the collapse the root held every commit's op and
    /// grew by one per commit until a cascade.
    #[dialog_common::test]
    async fn it_keeps_the_root_frame_flat_under_a_hot_key() -> Result<()> {
        let mut storage = Blocks::new();

        // A canonical base wide enough for an index root, so the root
        // buffers the hot key instead of deferring it to a leaf edit.
        let keys: Vec<u32> = (0..1200).collect();
        let base = sequential(&keys, &mut storage).await?;
        let mut live = TestHitchhiker::open(&base);

        let hot = u32::MAX.to_le_bytes();
        let mut root_bytes = Vec::new();
        for commit in 0..100u32 {
            // Same-sized values, so a flat frame is the only flat outcome.
            live = live
                .insert(hot, commit.to_le_bytes().to_vec(), &storage)
                .await?;
            let mut delta = Delta::zero();
            let root = live.persist_mut(&mut delta)?;
            let frame = delta.get(&root).expect("the persist wrote the root");
            root_bytes.push(frame.buffer()?.as_ref().len());
            flush(&mut delta, &mut storage).await?;
        }
        for at in [0usize, 9, 49, 99] {
            println!(
                "hot-key commit {:>3}: root frame {} bytes",
                at + 1,
                root_bytes[at]
            );
        }

        assert!(
            root_bytes.iter().all(|&bytes| bytes == root_bytes[0]),
            "the root frame must not grow with commits to one key: {root_bytes:?}"
        );
        assert_eq!(
            live.get(&hot, &storage).await?,
            Some(99u32.to_le_bytes().to_vec()),
            "the last commit's value stands"
        );
        Ok(())
    }

    /// A variable-length opaque key for the small-frame reshape fixture:
    /// long shared prefixes past the separator bound are what veto seams
    /// and push frames into the forced-split regime, which fixed-width
    /// `[u8; 4]` keys can never reach.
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

    type VarHitchhiker = HitchhikerTree<VarKey, Vec<u8>>;
    type VarPersistent = PersistentTree<VarKey, Vec<u8>>;

    /// One deterministic pseudo-random op for the small-frame fixture: keys
    /// come from three long-prefix clusters (34 bytes sharing a 30-byte
    /// prefix, past the 24-byte separator bound, so in-cluster seams are
    /// vetoed and frames grow toward the forced-split ceiling) plus a short
    /// tail; a slice of the writes are deletes of previously written keys
    /// and the rest overwrite freely (the supersession shape).
    fn cluster_key(cluster: u32, n: u32) -> VarKey {
        // Forty distinct cluster labels: each head's left seam carries a
        // distinct short separator, so across the labels the seam ranks
        // vary — some punch index-level cuts, and those heads are where a
        // delete can dissolve one.
        let mut bytes = vec![b'L', b'A' + (cluster % 40) as u8];
        bytes.extend(vec![b'p'; 40]);
        bytes.extend(format!("{n:04}").into_bytes());
        VarKey(bytes)
    }

    fn small_frame_op(rng: &mut Rng) -> (VarKey, Option<Vec<u8>>) {
        let roll = rng.next_u32();
        // Cluster HEADS churn hardest: a head's separator is short (the
        // cluster's own long shared prefix starts at its successor), so the
        // head is where index-level cuts punch — and deleting it re-derives
        // the seam from the long vetoed successor, which is what DISSOLVES
        // a punched cut and forces the leftward fusion under test.
        if roll % 8 == 2 {
            return (cluster_key(roll / 8, 0), None);
        }
        if roll % 8 == 6 {
            let value = vec![b'v'; 8 + (rng.next_u32() % 64) as usize];
            return (cluster_key(roll / 8, 0), Some(value));
        }
        let key = if roll % 4 == 3 {
            VarKey(format!("s{:03}", roll % 96).into_bytes())
        } else {
            cluster_key(roll % 40, (roll / 8) % 24)
        };
        // A quarter of the remaining ops delete: supersession churn drives
        // boundary deletes into the vetoed clusters, where the forced-run
        // widenings cross the main path.
        if roll % 4 == 1 {
            (key, None)
        } else {
            let value = vec![b'v'; 8 + (rng.next_u32() % 64) as usize];
            (key, Some(value))
        }
    }

    /// Buffered commits over a small-frame manifest must keep every reshape
    /// path consistent. This is the scaled-down deterministic form of a
    /// field failure: replaying the real Stack Exchange log through the
    /// buffered commit path with `max_segment = 16384` fails during a
    /// commit with "Re-shape path child index out of range", and with
    /// `max_segment = 8192` during canonicalize with "Re-shape path
    /// descended into a node that was not lifted". Small frames make the
    /// forced-split regime routine, and the buffered flush replays ops
    /// through the canonical edit machinery against nodes carrying
    /// novelty — the interaction under test.
    #[dialog_common::test]
    async fn it_survives_buffered_commits_under_a_small_frame_ceiling() -> Result<()> {
        let mut storage = Blocks::new();
        let manifest = Manifest {
            fanout_n: 4,
            max_separator: 24,
            max_segment: 512,
            // A tight ceiling makes FORCE-SPLIT INDEX frames routine: the
            // field failure's stale path crossed an index-level forced-run
            // merge, which needs index frames that exceed the ceiling.
            frame_ceiling_factor: 1,
            ..Manifest::default()
        };

        // Seed a canonical base under the small manifest so every stored
        // node carries it and the buffered path below runs under it.
        let mut delta = Delta::zero();
        let mut seed = TransientTree::<VarKey, Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            manifest,
        );
        let mut rng = Rng::new(11);
        for _ in 0..96 {
            let (key, value) = small_frame_op(&mut rng);
            let value = value.unwrap_or_default();
            seed = seed.insert(key, value, &storage).await?;
        }
        let base = seed.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        // Buffered commits, exactly the store's commit lifecycle: open the
        // buffered tree over the persisted root, apply a few ops, persist
        // the buffered form, flush, reopen. The small op buffer makes the
        // cascade (the flush into reshaping children) routine rather than
        // rare.
        let mut root = base.root().clone();
        for _ in 0..1500 {
            let tree: VarPersistent =
                PersistentTree::at(crate::helpers::test_subject(), root.clone());
            let mut buffered = VarHitchhiker::open(&tree).with_op_buf_size(16);
            for _ in 0..8 {
                let (key, value) = small_frame_op(&mut rng);
                buffered = match value {
                    Some(value) => buffered.insert(key, value, &storage).await?,
                    None => buffered.delete(key, &storage).await?,
                };
            }
            let mut delta = Delta::zero();
            root = buffered.persist(&mut delta)?;
            flush(&mut delta, &mut storage).await?;
        }

        // The canonicalize half of the field failure: a full drain of every
        // buffer through the same reshape machinery.
        let tree: VarPersistent = PersistentTree::at(crate::helpers::test_subject(), root);
        let mut delta = Delta::zero();
        VarHitchhiker::open(&tree)
            .canonicalize(&storage, &mut delta)
            .await?;
        Ok(())
    }

    /// Canonicalizing an empty buffered tree yields the canonical empty
    /// node — the manifest-carrying marker, not the bare null hash.
    #[dialog_common::test]
    async fn it_canonicalizes_empty_to_the_empty_node() -> Result<()> {
        let storage = Blocks::new();
        let mut delta = Delta::zero();
        let canonical = TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
            .canonicalize(&storage, &mut delta)
            .await?;
        let mut scratch = Delta::zero();
        let empty_node =
            crate::persist_empty_root::<[u8; 4], Vec<u8>>(&Manifest::default(), &mut scratch)?;
        assert_eq!(canonical.root(), empty_node.hash());
        Ok(())
    }

    /// With a buffer large enough to never overflow, every write lands in the
    /// root buffer and canonicalize flushes them in one pass: the result must
    /// equal a sequential build.
    #[dialog_common::test]
    async fn it_canonicalizes_root_buffered_writes_to_sequential() -> Result<()> {
        let mut storage = Blocks::new();

        let keys: Vec<u32> = (0..200).collect();
        let expected = sequential(&keys, &mut storage).await?;

        // A large buffer keeps every op in the root: no cascade until canonicalize.
        let mut tree = TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
            .with_op_buf_size(100_000);
        for &k in &keys {
            tree = tree
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(&storage, &mut delta).await?;

        assert_eq!(
            canonical.root(),
            expected.root(),
            "root-buffered writes must canonicalize to the sequential root"
        );
        Ok(())
    }

    /// With a small buffer that forces repeated one-level cascades, canonicalize
    /// must still reproduce the sequential canonical root.
    #[dialog_common::test]
    async fn it_canonicalizes_cascaded_writes_to_sequential() -> Result<()> {
        let mut storage = Blocks::new();

        for &buf in &[1usize, 4, 16, 64] {
            let keys: Vec<u32> = (0..500).collect();
            let expected = sequential(&keys, &mut storage).await?;

            let mut tree =
                TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                    .with_op_buf_size(buf);
            for &k in &keys {
                tree = tree
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            let canonical = tree.canonicalize(&storage, &mut delta).await?;

            assert_eq!(
                canonical.root(),
                expected.root(),
                "op_buf_size {buf}: cascaded writes must canonicalize to the sequential root"
            );
        }
        Ok(())
    }

    /// Every write must survive when each batch PERSISTS and RE-OPENS the tree.
    ///
    /// This is what the commit path does: a commit opens a hitchhiker over the
    /// current root, writes its batch, seals the spine back to a root, and the
    /// next commit re-opens from that root. The long-lived-tree tests never
    /// exercise the reseal boundary, so a cascade that corrupts the spine as it
    /// is sealed shows up only here — as a tree that silently drops the writes
    /// committed before it.
    #[dialog_common::test]
    async fn it_retains_writes_across_persist_and_reopen_cycles() -> Result<()> {
        for &buf in &[1usize, 4, 16, 64] {
            let mut storage = Blocks::new();

            // Each batch writes several scattered keys, the way a commit
            // touches three key orderings plus a history record.
            let mut rng = Rng::new(buf as u64);
            let mut keys: Vec<u32> = Vec::new();
            let mut tree = TestTree::empty_in(crate::helpers::test_subject());
            for batch in 0..200u32 {
                let batch_keys: Vec<u32> = (0..4).map(|_| rng.next_u32() % 1_000_000).collect();
                let mut hitchhiker = HitchhikerTree::open(&tree).with_op_buf_size(buf);
                for &k in &batch_keys {
                    hitchhiker = hitchhiker
                        .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                        .await?;
                }
                let mut delta = Delta::zero();
                let root = hitchhiker.persist(&mut delta)?;
                flush(&mut delta, &mut storage).await?;
                tree = TestTree::at(crate::helpers::test_subject(), root);
                keys.extend(batch_keys);
                let _ = batch;
            }

            for &k in &keys {
                assert_eq!(
                    tree.get(&k.to_be_bytes(), &storage).await?,
                    Some(k.to_be_bytes().to_vec()),
                    "op_buf_size {buf}: the write at {k} must survive later persist/reopen cycles"
                );
            }
        }
        Ok(())
    }

    /// Buffered writes over a previously flushed persistent base, then
    /// canonicalize, must match a sequential build of the union of both key sets.
    #[dialog_common::test]
    async fn it_canonicalizes_writes_over_a_persistent_base() -> Result<()> {
        let mut storage = Blocks::new();

        let base_keys: Vec<u32> = (0..300).collect();
        let base = sequential(&base_keys, &mut storage).await?;

        let extra_keys: Vec<u32> = (300..600).collect();
        let mut all = base_keys.clone();
        all.extend(&extra_keys);
        let expected = sequential(&all, &mut storage).await?;

        let mut tree = TestHitchhiker::open(&base).with_op_buf_size(8);
        for &k in &extra_keys {
            tree = tree
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(&storage, &mut delta).await?;

        assert_eq!(
            canonical.root(),
            expected.root(),
            "buffered writes over a persistent base must canonicalize to the union build"
        );
        Ok(())
    }

    /// Random insert order through a cascading buffer must canonicalize to the
    /// same root as the sequential build, confirming history independence.
    #[dialog_common::test]
    async fn it_canonicalizes_random_order_to_sequential() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..50u64 {
            let mut keys: Vec<u32> = (0..300).collect();
            let sorted = keys.clone();
            Rng::new(seed).shuffle(&mut keys);

            let expected = sequential(&sorted, &mut storage).await?;

            let mut tree =
                TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                    .with_op_buf_size(8);
            for &k in &keys {
                tree = tree
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            let canonical = tree.canonicalize(&storage, &mut delta).await?;

            assert_eq!(
                canonical.root(),
                expected.root(),
                "seed {seed}: random-order buffered inserts must canonicalize to sequential"
            );
        }
        Ok(())
    }

    /// Buffered deletes (tombstones) must cancel buffered or based inserts:
    /// canonicalize of insert-all-then-delete-some equals a sequential build of
    /// the survivors.
    #[dialog_common::test]
    async fn it_canonicalizes_with_buffered_deletes() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..50u64 {
            let keys: Vec<u32> = (0..300).collect();
            let mut to_delete: Vec<u32> = (0..300).collect();
            let mut rng = Rng::new(seed);
            rng.shuffle(&mut to_delete);
            to_delete.truncate(80);

            let survivors: Vec<u32> = keys
                .iter()
                .copied()
                .filter(|k| !to_delete.contains(k))
                .collect();
            let expected = sequential(&survivors, &mut storage).await?;

            let mut tree =
                TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                    .with_op_buf_size(16);
            for &k in &keys {
                tree = tree
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            for &k in &to_delete {
                tree = tree.delete(k.to_le_bytes(), &storage).await?;
            }
            let mut delta = Delta::zero();
            let canonical = tree.canonicalize(&storage, &mut delta).await?;

            assert_eq!(
                canonical.root(),
                expected.root(),
                "seed {seed}: buffered deletes must canonicalize to the survivor build"
            );
        }
        Ok(())
    }

    /// A random interleaving of buffered inserts and deletes over a small key
    /// domain (so ops collide on keys) must canonicalize to the same root as the
    /// same op stream applied sequentially through the canonical edit path.
    #[dialog_common::test]
    async fn it_canonicalizes_interleaved_ops_to_sequential() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..50u64 {
            let mut rng = Rng::new(seed);
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..1500 {
                let is_insert = !(rng.next_u32()).is_multiple_of(3);
                let key = rng.next_u32() % 150;
                ops.push((is_insert, key));
            }

            // Sequential reference through the canonical edit path.
            let mut reference = TestTree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for &(is_insert, key) in &ops {
                reference = if is_insert {
                    reference
                        .edit()
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                        .persist(&mut delta)?
                } else {
                    reference
                        .edit()
                        .delete(&key.to_le_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?
                };
                flush(&mut delta, &mut storage).await?;
            }

            // Buffered through the hitchhiker tree, with a cascading buffer.
            let mut tree =
                TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                    .with_op_buf_size(8);
            for &(is_insert, key) in &ops {
                tree = if is_insert {
                    tree.insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                } else {
                    tree.delete(key.to_le_bytes(), &storage).await?
                };
            }
            let mut canon_delta = Delta::zero();
            let canonical = tree.canonicalize(&storage, &mut canon_delta).await?;

            assert_eq!(
                canonical.root(),
                reference.root(),
                "seed {seed}: interleaved buffered ops must canonicalize to sequential"
            );
        }
        Ok(())
    }

    /// A buffered `get` must read exactly what canonicalize would produce: the
    /// merge of buffered ops over the stored leaves. For a random insert/delete
    /// stream over a small domain (so ops collide), every key's buffered `get`
    /// must match the same key's `get` on the canonical reference tree, both for
    /// present and absent keys.
    #[dialog_common::test]
    async fn it_reads_buffered_ops_like_canonicalized() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..50u64 {
            let mut rng = Rng::new(seed);
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..1500 {
                let is_insert = !(rng.next_u32()).is_multiple_of(3);
                let key = rng.next_u32() % 150;
                ops.push((is_insert, key));
            }

            // Reference: replay the ops canonically and flush, so its reads are
            // fully resolvable from storage.
            let mut reference = TestTree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for &(is_insert, key) in &ops {
                reference = if is_insert {
                    reference
                        .edit()
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                        .persist(&mut delta)?
                } else {
                    reference
                        .edit()
                        .delete(&key.to_le_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?
                };
                flush(&mut delta, &mut storage).await?;
            }

            // Buffered: the same ops through a cascading hitchhiker tree, never
            // canonicalized; reads merge the live buffers over the leaves.
            let mut tree =
                TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                    .with_op_buf_size(8);
            for &(is_insert, key) in &ops {
                tree = if is_insert {
                    tree.insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                } else {
                    tree.delete(key.to_le_bytes(), &storage).await?
                };
            }

            for key in 0..160u32 {
                let buffered = tree.get(&key.to_le_bytes(), &storage).await?;
                let canonical = reference.get(&key.to_le_bytes(), &storage).await?;
                assert_eq!(
                    buffered, canonical,
                    "seed {seed}: buffered get of key {key} must match the canonical read"
                );
            }
        }
        Ok(())
    }

    /// A buffered range scan must yield exactly what the canonical tree yields.
    ///
    /// This is the property the fact layer's read-modify-write instructions
    /// depend on: `Replace` scans an (entity, attribute) slot to find the priors
    /// it must supersede, so a scan blind to the buffers would miss a prior that
    /// a recent write only buffered.
    #[dialog_common::test]
    async fn it_scans_ranges_like_canonicalized() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..25u64 {
            let mut rng = Rng::new(seed);
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..1500 {
                let is_insert = !(rng.next_u32()).is_multiple_of(3);
                ops.push((is_insert, rng.next_u32() % 150));
            }

            let mut reference = TestTree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for &(is_insert, key) in &ops {
                reference = if is_insert {
                    reference
                        .edit()
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                        .persist(&mut delta)?
                } else {
                    reference
                        .edit()
                        .delete(&key.to_le_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?
                };
                flush(&mut delta, &mut storage).await?;
            }

            // A small buffer forces cascades, so ops end up spread across several
            // levels of novelty and the scan has to merge all of them.
            let mut tree =
                TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                    .with_op_buf_size(8);
            for &(is_insert, key) in &ops {
                tree = if is_insert {
                    tree.insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                } else {
                    tree.delete(key.to_le_bytes(), &storage).await?
                };
            }

            // Full range, plus sub-ranges that start and end inside the domain.
            for (low, high) in [(0u32, 200u32), (10, 40), (75, 76), (140, 200)] {
                let range = low.to_le_bytes()..=high.to_le_bytes();

                let buffered: Vec<_> = {
                    let stream = tree.stream_range(range.clone(), &storage);
                    futures_util::pin_mut!(stream);
                    let mut collected = Vec::new();
                    while let Some(entry) = futures_util::StreamExt::next(&mut stream)
                        .await
                        .transpose()?
                    {
                        collected.push((entry.key, entry.value));
                    }
                    collected
                };

                let canonical: Vec<_> = {
                    let stream = reference.stream_range(range, &storage);
                    futures_util::pin_mut!(stream);
                    let mut collected = Vec::new();
                    while let Some(entry) = futures_util::StreamExt::next(&mut stream)
                        .await
                        .transpose()?
                    {
                        collected.push((entry.key, entry.value));
                    }
                    collected
                };

                assert_eq!(
                    buffered, canonical,
                    "seed {seed}: buffered scan of [{low}, {high}] must match the canonical scan"
                );
            }
        }
        Ok(())
    }

    /// The scan must see a buffered delete of a key that is still live in the
    /// persistent base. This is the case that makes a blind scan unsafe: a
    /// `Replace` that missed it would leave the superseded value live at a
    /// cardinality-one slot.
    #[dialog_common::test]
    async fn it_hides_a_buffered_delete_from_a_range_scan() -> Result<()> {
        let mut storage = Blocks::new();

        let base_keys: Vec<u32> = (0..300).collect();
        let base = sequential(&base_keys, &mut storage).await?;

        // A buffer large enough that neither op leaves the root's novelty.
        let mut tree = HitchhikerTree::open(&base).with_op_buf_size(100_000);
        tree = tree.delete(150u32.to_le_bytes(), &storage).await?;
        tree = tree
            .insert(151u32.to_le_bytes(), vec![9, 9], &storage)
            .await?;

        let scanned: Vec<_> = {
            let stream = tree.stream_range(148u32.to_le_bytes()..=153u32.to_le_bytes(), &storage);
            futures_util::pin_mut!(stream);
            let mut collected = Vec::new();
            while let Some(entry) = futures_util::StreamExt::next(&mut stream)
                .await
                .transpose()?
            {
                collected.push((u32::from_le_bytes(entry.key), entry.value));
            }
            collected
        };

        assert_eq!(
            scanned,
            vec![
                (148u32, 148u32.to_le_bytes().to_vec()),
                (149, 149u32.to_le_bytes().to_vec()),
                // 150 was deleted in the buffer and must not appear.
                (151, vec![9, 9]),
                (152, 152u32.to_le_bytes().to_vec()),
                (153, 153u32.to_le_bytes().to_vec()),
            ],
            "the scan must hide a buffered delete and surface a buffered update"
        );

        Ok(())
    }

    /// A later buffered write to a key must shadow an earlier one on read
    /// (last-op-wins), including a delete shadowing a prior insert and a
    /// re-insert shadowing a prior delete, all while the ops sit in buffers.
    #[dialog_common::test]
    async fn it_reads_last_op_wins_for_buffered_writes() -> Result<()> {
        let storage = Blocks::new();

        // A large buffer keeps every op in the root buffer, so all collisions on
        // a key resolve purely within one node's novelty.
        let mut tree = TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
            .with_op_buf_size(100_000);

        tree = tree.insert(7u32.to_le_bytes(), vec![1], &storage).await?;
        assert_eq!(
            tree.get(&7u32.to_le_bytes(), &storage).await?,
            Some(vec![1])
        );

        tree = tree.insert(7u32.to_le_bytes(), vec![2], &storage).await?;
        assert_eq!(
            tree.get(&7u32.to_le_bytes(), &storage).await?,
            Some(vec![2]),
            "a later assert must shadow an earlier one"
        );

        tree = tree.delete(7u32.to_le_bytes(), &storage).await?;
        assert_eq!(
            tree.get(&7u32.to_le_bytes(), &storage).await?,
            None,
            "a buffered retract must hide a prior assert"
        );

        tree = tree.insert(7u32.to_le_bytes(), vec![3], &storage).await?;
        assert_eq!(
            tree.get(&7u32.to_le_bytes(), &storage).await?,
            Some(vec![3]),
            "a re-insert must shadow a prior retract"
        );

        Ok(())
    }

    /// A buffered op must shadow a value stored in the persistent base: opening
    /// over a flushed tree and buffering an update or delete to a based key must
    /// be visible to `get` before any flush.
    #[dialog_common::test]
    async fn it_reads_buffered_ops_over_a_persistent_base() -> Result<()> {
        let mut storage = Blocks::new();

        let base_keys: Vec<u32> = (0..300).collect();
        let base = sequential(&base_keys, &mut storage).await?;

        let mut tree = TestHitchhiker::open(&base).with_op_buf_size(8);

        // Update a based key and delete another, both buffered.
        tree = tree
            .insert(42u32.to_le_bytes(), vec![0xFF], &storage)
            .await?;
        tree = tree.delete(100u32.to_le_bytes(), &storage).await?;

        assert_eq!(
            tree.get(&42u32.to_le_bytes(), &storage).await?,
            Some(vec![0xFF]),
            "a buffered update must shadow the based value"
        );
        assert_eq!(
            tree.get(&100u32.to_le_bytes(), &storage).await?,
            None,
            "a buffered delete must hide the based value"
        );
        // An untouched based key still reads from storage.
        assert_eq!(
            tree.get(&200u32.to_le_bytes(), &storage).await?,
            Some(200u32.to_le_bytes().to_vec()),
            "an untouched based key reads through to storage"
        );
        // An absent key is absent.
        assert_eq!(tree.get(&999u32.to_le_bytes(), &storage).await?, None);

        Ok(())
    }

    /// All three flush policies are correctness-equivalent: under each, a random
    /// insert/delete stream through a cascading buffer must canonicalize to the
    /// same sequential root, and reads before canonicalize must match the
    /// canonical reference. They differ only in how far overflow cascades, not in
    /// the fact set they represent.
    #[dialog_common::test]
    async fn it_is_correctness_equivalent_across_flush_policies() -> Result<()> {
        let mut storage = Blocks::new();

        for seed in 0..30u64 {
            let mut rng = Rng::new(seed);
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..300 {
                let is_insert = !(rng.next_u32()).is_multiple_of(3);
                let key = rng.next_u32() % 150;
                ops.push((is_insert, key));
            }

            // Canonical reference via the sequential edit path, flushed.
            let mut reference = TestTree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for &(is_insert, key) in &ops {
                reference = if is_insert {
                    reference
                        .edit()
                        .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                        .await?
                        .persist(&mut delta)?
                } else {
                    reference
                        .edit()
                        .delete(&key.to_le_bytes(), &storage)
                        .await?
                        .persist(&mut delta)?
                };
                flush(&mut delta, &mut storage).await?;
            }

            for policy in POLICIES {
                // A small buffer forces cascades for Amortized and Recursive; for
                // Immediate the buffer is never used.
                let mut tree =
                    TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                        .with_op_buf_size(8)
                        .with_flush_policy(policy);
                for &(is_insert, key) in &ops {
                    tree = if is_insert {
                        tree.insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), &storage)
                            .await?
                    } else {
                        tree.delete(key.to_le_bytes(), &storage).await?
                    };
                }

                // Reads before canonicalize must match the canonical reference.
                for key in 0..160u32 {
                    let buffered = tree.get(&key.to_le_bytes(), &storage).await?;
                    let canonical = reference.get(&key.to_le_bytes(), &storage).await?;
                    assert_eq!(
                        buffered, canonical,
                        "seed {seed}, policy {policy:?}: buffered get of key {key} \
                         must match the canonical read"
                    );
                }

                // Canonicalize must reproduce the sequential root under any policy.
                let mut canon_delta = Delta::zero();
                let canonical = tree.canonicalize(&storage, &mut canon_delta).await?;
                assert_eq!(
                    canonical.root(),
                    reference.root(),
                    "seed {seed}, policy {policy:?}: canonicalize must match the sequential root"
                );
            }
        }
        Ok(())
    }

    /// The Immediate policy keeps the tree canonical at all times: its persisted
    /// root after every write equals the sequential root, with no canonicalize
    /// step needed. This pins that Immediate is the unbuffered baseline.
    #[dialog_common::test]
    async fn it_keeps_immediate_policy_canonical_without_flush() -> Result<()> {
        let mut storage = Blocks::new();

        let keys: Vec<u32> = (0..200).collect();
        let expected = sequential(&keys, &mut storage).await?;

        let mut tree = TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
            .with_flush_policy(FlushPolicy::Immediate);
        for &k in &keys {
            tree = tree
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?;
        }

        // persist (buffers intact) already equals the canonical root, because
        // Immediate never buffers.
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        assert_eq!(
            &root,
            expected.root(),
            "Immediate persist must equal the sequential root without canonicalize"
        );
        Ok(())
    }

    // --- Reconcile scenarios (two diverged buffered replicas syncing) ---
    //
    // These probe whether two buffered hitchhiker trees can be reconciled. The
    // bar is the one the user named: after reconcile, canonicalizing both sides
    // yields byte-identical roots representing the same fact set, with no
    // resurrected deletes. They model the three regimes the user called out:
    // both replicas overflow, neither overflows alone but the merge does, and a
    // flushed delete on one replica colliding with the other's catch-up.

    /// Persists a hitchhiker tree (novelty intact) and flushes it to storage,
    /// returning the materialized root tree. Models a replica pushing its
    /// buffered state to the shared store without canonicalizing.
    async fn persist_buffered(tree: TestHitchhiker, storage: &mut TestStorage) -> Result<TestTree> {
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        flush(&mut delta, storage).await?;
        Ok(TestTree::at(crate::helpers::test_subject(), root))
    }

    /// Canonicalizes a hitchhiker tree and flushes it, returning the canonical
    /// root tree. Models a replica that flushes all novelty to leaves at the
    /// sync boundary.
    async fn canonicalize_flushed(
        tree: TestHitchhiker,
        storage: &mut TestStorage,
    ) -> Result<TestTree> {
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(storage, &mut delta).await?;
        flush(&mut delta, storage).await?;
        Ok(canonical)
    }

    /// Reconciles `local` toward `other` relative to their common `base`, the way
    /// the repository pull path does: differentiate base against other, integrate
    /// those changes into an edit over local. Returns the canonical form of the
    /// merged tree, which what the merge left buffered does not tell apart.
    async fn reconcile(
        base: &TestTree,
        local: &TestTree,
        other: &TestTree,
        storage: &mut TestStorage,
    ) -> Result<TestTree> {
        let differential = base.differentiate(other, storage, storage);
        let mut delta = Delta::zero();
        let merged = local
            .edit()
            .integrate(differential, storage)
            .await?
            .persist(&mut delta)?;
        flush(&mut delta, storage).await?;
        canonicalize_flushed(TestHitchhiker::open(&merged), storage).await
    }

    /// Builds a hitchhiker tree over `base` applying `ops` (true = insert key as
    /// its own value, false = delete), with the given buffer size.
    async fn buffered_replica(
        base: &TestTree,
        ops: &[(bool, u32)],
        op_buf_size: usize,
        storage: &TestStorage,
    ) -> Result<TestHitchhiker> {
        let mut tree = TestHitchhiker::open(base).with_op_buf_size(op_buf_size);
        for &(is_insert, key) in ops {
            tree = if is_insert {
                tree.insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), storage)
                    .await?
            } else {
                tree.delete(key.to_le_bytes(), storage).await?
            };
        }
        Ok(tree)
    }

    /// Both replicas overflow their root buffer (disjoint key ranges), then
    /// reconcile via canonicalize-at-sync. The merged canonical root must equal a
    /// sequential build of the union of both replicas' fact sets.
    #[dialog_common::test]
    async fn it_reconciles_when_both_replicas_overflow() -> Result<()> {
        let mut storage = Blocks::new();

        // Shared base of 0..200.
        let base = sequential(&(0..200u32).collect::<Vec<_>>(), &mut storage).await?;

        // Each replica adds enough disjoint keys to overflow a small buffer.
        let a_ops: Vec<(bool, u32)> = (1000..1100u32).map(|k| (true, k)).collect();
        let b_ops: Vec<(bool, u32)> = (2000..2100u32).map(|k| (true, k)).collect();

        let a = buffered_replica(&base, &a_ops, 8, &storage).await?;
        let b = buffered_replica(&base, &b_ops, 8, &storage).await?;

        // Canonicalize both at the sync boundary, then reconcile B toward A.
        let a_canon = canonicalize_flushed(a, &mut storage).await?;
        let b_canon = canonicalize_flushed(b, &mut storage).await?;
        let merged = reconcile(&base, &b_canon, &a_canon, &mut storage).await?;

        // Oracle: a sequential build of the union.
        let mut union: Vec<u32> = (0..200).collect();
        union.extend(1000..1100);
        union.extend(2000..2100);
        let expected = sequential(&union, &mut storage).await?;

        assert_eq!(
            merged.root(),
            expected.root(),
            "both-overflow reconcile must equal the union build"
        );
        Ok(())
    }

    /// Neither replica overflows alone, but their combined novelty would. After
    /// canonicalize-at-sync the merge must still equal the union build (the merge
    /// triggering a flush is the point of interest).
    #[dialog_common::test]
    async fn it_reconciles_when_only_the_merge_overflows() -> Result<()> {
        let mut storage = Blocks::new();

        let base = sequential(&(0..200u32).collect::<Vec<_>>(), &mut storage).await?;

        // Buffer of 64; each replica adds 40 (fits alone), union adds 80 (would
        // overflow a single root buffer).
        let a_ops: Vec<(bool, u32)> = (1000..1040u32).map(|k| (true, k)).collect();
        let b_ops: Vec<(bool, u32)> = (2000..2040u32).map(|k| (true, k)).collect();

        let a = buffered_replica(&base, &a_ops, 64, &storage).await?;
        let b = buffered_replica(&base, &b_ops, 64, &storage).await?;

        let a_canon = canonicalize_flushed(a, &mut storage).await?;
        let b_canon = canonicalize_flushed(b, &mut storage).await?;
        let merged = reconcile(&base, &b_canon, &a_canon, &mut storage).await?;

        let mut union: Vec<u32> = (0..200).collect();
        union.extend(1000..1040);
        union.extend(2000..2040);
        let expected = sequential(&union, &mut storage).await?;

        assert_eq!(
            merged.root(),
            expected.root(),
            "merge-overflow reconcile must equal the union build"
        );
        Ok(())
    }

    /// The delete-resurrection scenario. Replica A buffers and overflows a delete
    /// of a key K that exists in the base (so the delete flushes to a leaf), then
    /// pushes. Replica B made an unrelated buffered change. When B catches up to
    /// A via canonicalize-at-sync reconcile, K must STAY deleted: the canonical
    /// merged root must equal a sequential build of (base + B's change) minus K.
    #[dialog_common::test]
    async fn it_does_not_resurrect_a_flushed_delete_on_catch_up() -> Result<()> {
        let mut storage = Blocks::new();

        // Base contains K = 50 along with 0..200.
        let base = sequential(&(0..200u32).collect::<Vec<_>>(), &mut storage).await?;
        let victim = 50u32;

        // Replica A: delete K plus enough other ops to overflow the root buffer,
        // forcing the delete to flush down toward the leaf.
        let mut a_ops: Vec<(bool, u32)> = vec![(false, victim)];
        a_ops.extend((1000..1100u32).map(|k| (true, k)));
        let a = buffered_replica(&base, &a_ops, 8, &storage).await?;

        // Replica B: an unrelated buffered insert, no overflow.
        let b_ops: Vec<(bool, u32)> = vec![(true, 3000u32)];
        let b = buffered_replica(&base, &b_ops, 8, &storage).await?;

        let a_canon = canonicalize_flushed(a, &mut storage).await?;
        let b_canon = canonicalize_flushed(b, &mut storage).await?;
        let merged = reconcile(&base, &b_canon, &a_canon, &mut storage).await?;

        // K must not come back. Oracle: union of A's and B's effects.
        let mut union: Vec<u32> = (0..200).filter(|&k| k != victim).collect();
        union.extend(1000..1100);
        union.push(3000);
        let expected = sequential(&union, &mut storage).await?;

        assert_eq!(
            merged.root(),
            expected.root(),
            "a flushed delete of {victim} must not be resurrected on catch-up"
        );

        // And explicitly: K resolves to absent in the merged tree.
        assert_eq!(
            merged.get(&victim.to_le_bytes(), &storage).await?,
            None,
            "deleted key {victim} must remain absent after reconcile"
        );
        Ok(())
    }

    /// Reconciling buffered (non-canonicalized) trees directly is safe: the
    /// differential reads index novelty, so a key living only in a replica's
    /// root buffer is visible to it.
    ///
    /// This was previously the opposite: the differential saw only flushed leaf
    /// entries, so an unflushed insert was invisible and a reconcile silently
    /// dropped it. Canonicalizing before every sync was the workaround. Now the
    /// flush is an optimization rather than a correctness requirement, which is
    /// what lets a replica keep its writes buffered across syncs.
    #[dialog_common::test]
    async fn it_reconciles_a_buffered_replica_without_canonicalizing() -> Result<()> {
        let mut storage = Blocks::new();

        let base = sequential(&(0..200u32).collect::<Vec<_>>(), &mut storage).await?;

        // Replica A buffers a single insert that stays in the root novelty (large
        // buffer, no overflow), so it never reaches a leaf.
        let a = buffered_replica(&base, &[(true, 5000u32)], 100_000, &storage).await?;
        let a_buffered = persist_buffered(a, &mut storage).await?;

        // Reconcile the base toward A's buffered tree directly (no canonicalize).
        let merged = reconcile(&base, &base, &a_buffered, &mut storage).await?;

        assert_eq!(
            merged.get(&5000u32.to_le_bytes(), &storage).await?,
            Some(5000u32.to_le_bytes().to_vec()),
            "a reconcile must see an op that lives only in novelty"
        );

        // Canonicalizing first must reach the same result: whether the ops were
        // flushed before the differential ran cannot change what it reports.
        let a2 = buffered_replica(&base, &[(true, 5000u32)], 100_000, &storage).await?;
        let a_canon = canonicalize_flushed(a2, &mut storage).await?;
        let merged_safe = reconcile(&base, &base, &a_canon, &mut storage).await?;
        assert_eq!(
            merged_safe.get(&5000u32.to_le_bytes(), &storage).await?,
            Some(5000u32.to_le_bytes().to_vec()),
            "canonicalizing first must reach the same result"
        );
        Ok(())
    }

    /// Randomized reconcile convergence over DISJOINT key sets: replica A
    /// edits even keys, replica B odd keys (inserts, rewrites, and deletes
    /// of base keys), each with its own buffer size and possibly still
    /// buffered at the sync boundary. Reconciling in either direction and
    /// applying both op sets directly to the base must all canonicalize to
    /// the same root — and that root must pass canonical-form validation.
    /// (Overlapping key sets are deliberately out of scope here: the
    /// integrate direction then decides winners, so order-independence is
    /// not the property.)
    #[dialog_common::test]
    async fn it_reconciles_disjoint_replicas_order_independently() -> Result<()> {
        for seed in 0..12u64 {
            let mut rng = Rng::new(0x5851F42D4C957F2D ^ seed);
            let mut storage = Blocks::new();

            let base_keys: Vec<u32> = (0..200).map(|_| rng.next_u32() % 4000).collect();
            let base = sequential(&base_keys, &mut storage).await?;

            // Disjoint by parity: replica A touches even keys, B odd.
            let mut a_ops: Vec<(bool, u32)> = Vec::new();
            let mut b_ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..80 {
                let key = (rng.next_u32() % 4000) & !1;
                a_ops.push((!rng.next_u32().is_multiple_of(3), key));
                let key = (rng.next_u32() % 4000) | 1;
                b_ops.push((!rng.next_u32().is_multiple_of(3), key));
            }

            // Replica A stays buffered at the sync boundary (large buffer);
            // replica B cascades aggressively (tiny buffer).
            let a = buffered_replica(&base, &a_ops, 100_000, &storage).await?;
            let a_tree = persist_buffered(a, &mut storage).await?;
            let b = buffered_replica(&base, &b_ops, 4, &storage).await?;
            let b_tree = persist_buffered(b, &mut storage).await?;

            let merged_ab = reconcile(&base, &a_tree, &b_tree, &mut storage).await?;
            let merged_ba = reconcile(&base, &b_tree, &a_tree, &mut storage).await?;

            // The reference: both op sets applied straight to the base.
            let mut all_ops = a_ops.clone();
            all_ops.extend(b_ops.iter().copied());
            let direct = buffered_replica(&base, &all_ops, 64, &storage).await?;
            let direct_tree = canonicalize_flushed(direct, &mut storage).await?;

            let ab = canonicalize_flushed(TestHitchhiker::open(&merged_ab), &mut storage).await?;
            let ba = canonicalize_flushed(TestHitchhiker::open(&merged_ba), &mut storage).await?;

            assert_eq!(
                ab.root(),
                ba.root(),
                "seed {seed}: reconcile direction changed the canonical result"
            );
            assert_eq!(
                ab.root(),
                direct_tree.root(),
                "seed {seed}: reconcile disagrees with direct application"
            );

            let divergences = ab.canonical_divergences(&storage).await?;
            assert_eq!(
                divergences,
                Vec::<String>::new(),
                "seed {seed}: merged canonical tree failed canonical-form validation"
            );
        }
        Ok(())
    }

    /// The flush trigger must not change what the tree contains, only when work
    /// happens. Canonicalizing under either trigger must reach the identical
    /// canonical tree for the same op stream.
    #[dialog_common::test]
    async fn it_is_correctness_equivalent_across_flush_triggers() -> Result<()> {
        for seed in 0..20u64 {
            let mut rng = Rng::new(seed);
            let mut ops: Vec<(bool, u32)> = Vec::new();
            for _ in 0..600 {
                ops.push((!rng.next_u32().is_multiple_of(3), rng.next_u32() % 3_000));
            }

            let mut storage = Blocks::new();
            let mut roots = Vec::new();

            for trigger in [
                FlushTrigger::Capacity,
                FlushTrigger::PerChild { floor: 1 },
                FlushTrigger::PerChild { floor: 16 },
            ] {
                let mut tree =
                    TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
                        .with_op_buf_size(64)
                        .with_flush_trigger(trigger);
                for (insert, key) in &ops {
                    tree = if *insert {
                        tree.insert(key.to_be_bytes(), key.to_be_bytes().to_vec(), &storage)
                            .await?
                    } else {
                        tree.delete(key.to_be_bytes(), &storage).await?
                    };
                }
                let mut delta = Delta::zero();
                let canonical = tree.canonicalize(&storage, &mut delta).await?;
                flush(&mut delta, &mut storage).await?;
                roots.push(canonical.root().clone());
            }

            assert!(
                roots.windows(2).all(|pair| pair[0] == pair[1]),
                "seed {seed}: flush triggers must reach the same canonical tree"
            );
        }
        Ok(())
    }

    type SpecTree = PersistentTree<SpecKey, Vec<u8>, DistributionSimulator>;
    type SpecHitchhiker = HitchhikerTree<SpecKey, Vec<u8>, DistributionSimulator>;

    /// The probe key: an interior key of the spec fixture's base, which the
    /// precedence pins buffer at TWO depths of the spine.
    fn probe() -> SpecKey {
        encode_key(b"f", 1, 1)
    }

    /// A key covered by the OTHER top-level subtree; writing it overflows the
    /// one-op root buffer and cascades the probe's first op into the mid-level
    /// index that covers the probe.
    fn far_key() -> SpecKey {
        encode_key(b"mm", 1, 1)
    }

    async fn spec_flush<K, V>(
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

    /// Applies the three writes that leave the probe key pending at two
    /// depths: (probe, [1]) parked in a mid-level index buffer by the cascade,
    /// then `root_op` for the same key freshly buffered at the root.
    async fn apply_probe_writes(
        base: &SpecTree,
        root_op: &NoveltyOp<Vec<u8>>,
        storage: &SpecStorage,
    ) -> Result<SpecHitchhiker> {
        let mut tree = SpecHitchhiker::open(base).with_op_buf_size(1);
        tree = tree.insert(probe(), vec![1], storage).await?;
        tree = tree.insert(far_key(), vec![9], storage).await?;
        Ok(match root_op {
            NoveltyOp::Assert(value) => tree.insert(probe(), value.clone(), storage).await?,
            NoveltyOp::Retract => tree.delete(probe(), storage).await?,
        })
    }

    /// Verifies the two-level fixture actually pins what it claims: the older
    /// op for the probe sits in a NON-ROOT index buffer while the newer
    /// `root_op` sits at the root. A fixture that leaves the key at one depth
    /// would pin nothing.
    async fn assert_probe_spans_two_levels(
        root: &Blake3Hash,
        storage: &SpecStorage,
        root_op: &NoveltyOp<Vec<u8>>,
    ) -> Result<()> {
        let root_node = load_spec_node(storage, root).await?;
        assert!(
            sealed_novelty(&root_node)?
                .iter()
                .any(|entry| entry.key == probe().to_vec() && &entry.op == root_op),
            "fixture: the newer op must sit in the root buffer"
        );
        let mut parked = false;
        for link in root_node.as_index()?.links()? {
            let child = load_spec_node(storage, &link.node).await?;
            if sealed_novelty(&child)?.iter().any(|entry| {
                entry.key == probe().to_vec() && entry.op == NoveltyOp::Assert(vec![1])
            }) {
                parked = true;
            }
        }
        assert!(
            parked,
            "fixture: the older op must sit in a mid-level index buffer"
        );
        Ok(())
    }

    /// Builds a three-level base (root, two mid-level indexes, four leaves)
    /// and buffers the probe key at two depths of the spine: `[1]` in the
    /// mid-level index covering it, `root_op` (newer) at the root. A twin of
    /// the returned tree is persisted first purely to verify the placement.
    async fn buffered_at_two_levels(
        root_op: NoveltyOp<Vec<u8>>,
    ) -> Result<(SpecHitchhiker, SpecTree, SpecStorage)> {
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

        // The writes are deterministic, so a persisted twin proves where the
        // returned (still live) tree holds its ops.
        let twin = apply_probe_writes(&base, &root_op, &storage).await?;
        let mut delta = Delta::zero();
        let twin_root = twin.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_probe_spans_two_levels(&twin_root, &storage, &root_op).await?;

        let tree = apply_probe_writes(&base, &root_op, &storage).await?;
        Ok((tree, base, storage))
    }

    /// What [`PersistentTree::first_buffered`] offers for a key buffered at
    /// two depths of the route is the shallower op, the newer, alone: an
    /// assert one level down is never offered under a newer op at the root,
    /// a retraction included, and is offered when nothing newer covers it.
    #[dialog_common::test]
    async fn it_offers_only_the_newest_buffered_op_of_a_key() -> Result<()> {
        // What `first_buffered` offers for the probe in `tree`, persisted.
        async fn offered(
            tree: SpecHitchhiker,
            storage: &mut SpecStorage,
        ) -> Result<Vec<NoveltyOp<Vec<u8>>>> {
            let mut delta = Delta::zero();
            let root = tree.persist(&mut delta)?;
            spec_flush(&mut delta, storage).await?;
            let mut offered = Vec::new();
            let answer = SpecTree::at(crate::helpers::test_subject(), root)
                .first_buffered(&probe(), &probe(), &*storage, |_, op| {
                    offered.push(op);
                    None::<()>
                })
                .await?;
            assert!(answer.is_none(), "nothing was taken");
            Ok(offered)
        }

        for newer in [NoveltyOp::Retract, NoveltyOp::Assert(vec![2])] {
            let (tree, _, mut storage) = buffered_at_two_levels(newer.clone()).await?;
            assert_eq!(
                offered(tree, &mut storage).await?,
                vec![newer.clone()],
                "only the newest op of the key is offered, not the older assert below it"
            );
        }

        // The assert one level down, with nothing newer above it.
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
        let tree = SpecHitchhiker::open(&base)
            .with_op_buf_size(1)
            .insert(probe(), vec![1], &storage)
            .await?
            .insert(far_key(), vec![9], &storage)
            .await?;
        assert_eq!(
            offered(tree, &mut storage).await?,
            vec![NoveltyOp::Assert(vec![1])],
            "an assert below the root, with nothing newer above it, is offered"
        );
        Ok(())
    }

    /// [`PersistentTree::root_buffered`] names what waits at the root alone,
    /// and `None` where the root is not held.
    #[dialog_common::test]
    async fn it_names_what_waits_in_the_root() -> Result<()> {
        let (tree, base, mut storage) = buffered_at_two_levels(NoveltyOp::Retract).await?;
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        let tree = SpecTree::at(crate::helpers::test_subject(), root);
        let waits = tree.root_buffered(&storage).await?;
        assert_eq!(waits, Some(vec![probe().to_vec()]), "the root's alone");
        assert_eq!(tree.root_buffered(&test_storage()).await?, None, "not held");
        let waits = base.root_buffered(&storage).await?;
        assert_eq!(waits, Some(Vec::new()), "nothing waits");
        Ok(())
    }

    /// For a key buffered at two depths the SHALLOWEST op is the newest:
    /// writes land in the root buffer and a flush only moves ops downward, so
    /// deeper always means older. The live read resolves this correctly (the
    /// control); canonicalize must agree with it instead of letting the
    /// deeper, older op replay last.
    #[dialog_common::test]
    async fn it_resolves_the_shallowest_op_across_levels() -> Result<()> {
        let (tree, base, mut storage) = buffered_at_two_levels(NoveltyOp::Assert(vec![2])).await?;

        assert_eq!(
            tree.get(&probe(), &storage).await?,
            Some(vec![2]),
            "control: the live buffered read resolves the root-most op"
        );

        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(&storage, &mut delta).await?;
        spec_flush(&mut delta, &mut storage).await?;

        assert_eq!(
            canonical.get(&probe(), &storage).await?,
            Some(vec![2]),
            "canonicalize must let the shallowest (newest) op win"
        );

        let mut delta = Delta::zero();
        let expected = base
            .edit()
            .insert(far_key(), vec![9], &storage)
            .await?
            .insert(probe(), vec![2], &storage)
            .await?
            .persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical.root(),
            expected.root(),
            "canonicalize must converge on the canonical build of the surviving facts"
        );
        Ok(())
    }

    /// The retract flavor of the cross-level precedence pin: a root-buffered
    /// retract must hide the older assert parked one level down.
    #[dialog_common::test]
    async fn it_resolves_a_shallow_retract_over_a_deep_assert() -> Result<()> {
        let (tree, base, mut storage) = buffered_at_two_levels(NoveltyOp::Retract).await?;

        assert_eq!(
            tree.get(&probe(), &storage).await?,
            None,
            "control: the live buffered read resolves the root-most retract"
        );

        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(&storage, &mut delta).await?;
        spec_flush(&mut delta, &mut storage).await?;

        assert_eq!(
            canonical.get(&probe(), &storage).await?,
            None,
            "canonicalize must let the shallowest retract hide the deeper assert"
        );

        let mut delta = Delta::zero();
        let expected = base
            .edit()
            .insert(far_key(), vec![9], &storage)
            .await?
            .delete(&probe(), &storage)
            .await?
            .persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical.root(),
            expected.root(),
            "canonicalize must converge on the canonical build without the probe"
        );
        Ok(())
    }

    /// After a buffered persist and a cold reopen, the stored tree's readers
    /// (point read and range scan) must also resolve the shallowest op.
    #[dialog_common::test]
    async fn it_reads_the_shallowest_op_after_a_buffered_persist() -> Result<()> {
        let (tree, _base, mut storage) = buffered_at_two_levels(NoveltyOp::Assert(vec![2])).await?;

        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_probe_spans_two_levels(&root, &storage, &NoveltyOp::Assert(vec![2])).await?;

        let reopened = SpecTree::at(crate::helpers::test_subject(), root);
        assert_eq!(
            reopened.get(&probe(), &storage).await?,
            Some(vec![2]),
            "the point read must resolve the root-most op"
        );

        let mut scanned: Vec<(SpecKey, Vec<u8>)> = Vec::new();
        {
            let stream = reopened.stream_range(.., &storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = futures_util::StreamExt::next(&mut stream)
                .await
                .transpose()?
            {
                scanned.push((entry.key, entry.value));
            }
        }
        let probed = scanned
            .iter()
            .find(|(key, _)| key == &probe())
            .map(|(_, value)| value.clone());
        assert_eq!(
            probed,
            Some(vec![2]),
            "the range scan must resolve the root-most op"
        );
        Ok(())
    }

    /// The retract flavor of the reopened-reader pin: a sealed root-level
    /// retract must hide the older assert sealed one level down.
    #[dialog_common::test]
    async fn it_hides_a_shallow_retract_after_a_buffered_persist() -> Result<()> {
        let (tree, _base, mut storage) = buffered_at_two_levels(NoveltyOp::Retract).await?;

        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_probe_spans_two_levels(&root, &storage, &NoveltyOp::Retract).await?;

        let reopened = SpecTree::at(crate::helpers::test_subject(), root);
        assert_eq!(
            reopened.get(&probe(), &storage).await?,
            None,
            "the point read must let the root-most retract hide the deeper assert"
        );

        let mut scanned: Vec<SpecKey> = Vec::new();
        {
            let stream = reopened.stream_range(.., &storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = futures_util::StreamExt::next(&mut stream)
                .await
                .transpose()?
            {
                scanned.push(entry.key);
            }
        }
        assert!(
            !scanned.contains(&probe()),
            "the range scan must let the root-most retract hide the deeper assert"
        );
        Ok(())
    }

    /// The probe as a range scan over an edit of the reopened tree reads
    /// it: one write elsewhere lifts the root, whose sealed buffers then
    /// ride the edit's spine.
    async fn scanned_in_an_edit(op: NoveltyOp<Vec<u8>>) -> Result<Option<Vec<u8>>> {
        let (tree, _base, mut storage) = buffered_at_two_levels(op.clone()).await?;
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_probe_spans_two_levels(&root, &storage, &op).await?;

        let edit = SpecTree::at(crate::helpers::test_subject(), root)
            .edit()
            .insert(far_key(), vec![9], &storage)
            .await?;
        let expected = match &op {
            NoveltyOp::Assert(value) => Some(value.clone()),
            NoveltyOp::Retract => None,
        };
        assert_eq!(
            edit.get(&probe(), &storage).await?,
            expected,
            "the point read of the edit resolves the root-most op"
        );
        let mut scanned = None;
        let stream = edit.stream_range(.., &storage);
        futures_util::pin_mut!(stream);
        while let Some(entry) = futures_util::StreamExt::next(&mut stream)
            .await
            .transpose()?
        {
            if entry.key == probe() {
                scanned = Some(entry.value);
            }
        }
        Ok(scanned)
    }

    /// A range scan of an edit merges the buffers its spine carries, as a
    /// point read of it does: the root-most op stands, not the deeper,
    /// older one. A scan blind to them read the stale value, and a merge's
    /// coverage repair that read it retired the live claim standing at
    /// the same key.
    #[dialog_common::test]
    async fn it_scans_the_shallowest_op_in_an_edit_of_a_buffered_tree() -> Result<()> {
        assert_eq!(
            scanned_in_an_edit(NoveltyOp::Assert(vec![2])).await?,
            Some(vec![2])
        );
        Ok(())
    }

    /// The retract flavor: a root-most buffered retract hides the key from
    /// a range scan of an edit.
    #[dialog_common::test]
    async fn it_hides_a_shallow_retract_in_an_edit_of_a_buffered_tree() -> Result<()> {
        assert_eq!(scanned_in_an_edit(NoveltyOp::Retract).await?, None);
        Ok(())
    }

    /// The differential must surface the shallowest op's value for a key
    /// pending at two depths, not the deeper, older one.
    #[dialog_common::test]
    async fn it_differentiates_the_shallowest_op_across_levels() -> Result<()> {
        let (tree, base, mut storage) = buffered_at_two_levels(NoveltyOp::Assert(vec![2])).await?;

        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        let reopened = SpecTree::at(crate::helpers::test_subject(), root);

        let mut adds: Vec<(SpecKey, Vec<u8>)> = Vec::new();
        {
            let differential = base.differentiate(&reopened, &storage, &storage);
            futures_util::pin_mut!(differential);
            while let Some(change) = futures_util::StreamExt::next(&mut differential).await {
                if let Change::Add(entry) = change? {
                    adds.push((entry.key, entry.value));
                }
            }
        }

        let probe_adds: Vec<Vec<u8>> = adds
            .iter()
            .filter(|(key, _)| key == &probe())
            .map(|(_, value)| value.clone())
            .collect();
        assert_eq!(
            probe_adds,
            vec![vec![2]],
            "the difference must carry the newest (shallowest) op's value"
        );
        Ok(())
    }

    /// The retract flavor of the differential pin: with a root-level retract
    /// over a deeper assert, the difference must report a removal for the
    /// probe and no addition.
    #[dialog_common::test]
    async fn it_differentiates_a_shallow_retract_over_a_deep_assert() -> Result<()> {
        let (tree, base, mut storage) = buffered_at_two_levels(NoveltyOp::Retract).await?;

        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        let reopened = SpecTree::at(crate::helpers::test_subject(), root);

        let mut probe_adds: Vec<Vec<u8>> = Vec::new();
        let mut probe_removed = false;
        {
            let differential = base.differentiate(&reopened, &storage, &storage);
            futures_util::pin_mut!(differential);
            while let Some(change) = futures_util::StreamExt::next(&mut differential).await {
                match change? {
                    Change::Add(entry) if entry.key == probe() => {
                        probe_adds.push(entry.value);
                    }
                    Change::Remove(entry) if entry.key == probe() => {
                        probe_removed = true;
                    }
                    _ => {}
                }
            }
        }

        assert!(
            probe_adds.is_empty(),
            "the root-most retract must hide the deeper assert from the difference, \
             but it reported adds: {probe_adds:?}"
        );
        assert!(
            probe_removed,
            "the difference must report the probe's removal"
        );
        Ok(())
    }

    /// A persisted-but-never-canonicalized tree, reopened cold, must still
    /// canonicalize: its buffers travel in the stored bytes, so canonicalize
    /// has to load the root rather than pass the unloaded hash through
    /// verbatim.
    #[dialog_common::test]
    async fn it_canonicalizes_a_reopened_buffered_tree() -> Result<()> {
        let mut storage = Blocks::new();

        let keys: Vec<u32> = (0..300).collect();
        let expected = sequential(&keys, &mut storage).await?;

        // A giant buffer keeps every op (after the first) in the root buffer,
        // so the persisted tree is unambiguously non-canonical.
        let mut tree = TestHitchhiker::empty(crate::helpers::test_subject(), Manifest::default())
            .with_op_buf_size(100_000);
        for &k in &keys {
            tree = tree
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        let reopened = TestTree::at(crate::helpers::test_subject(), root);
        let mut delta = Delta::zero();
        let canonical = HitchhikerTree::open(&reopened)
            .canonicalize(&storage, &mut delta)
            .await?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical.root(),
            expected.root(),
            "a reopened buffered tree must canonicalize to the sequential root"
        );

        // Idempotence: canonicalizing the canonical result changes nothing.
        let mut delta = Delta::zero();
        let again = HitchhikerTree::open(&canonical)
            .canonicalize(&storage, &mut delta)
            .await?;
        assert_eq!(
            again.root(),
            canonical.root(),
            "canonicalize must be idempotent"
        );
        Ok(())
    }

    /// Sealed novelty BELOW a loaded root must be drained too: a later write
    /// loads the root, but the mid-level buffers persisted earlier still sit
    /// in `Node::Persistent` children, which the drain must lift.
    #[dialog_common::test]
    async fn it_canonicalizes_sealed_novelty_below_a_loaded_root() -> Result<()> {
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

        // Park one new key in each mid-level buffer via the one-op cascade,
        // then persist without canonicalizing.
        let left = encode_key(b"bb", 1, 1);
        let right = encode_key(b"mm", 1, 1);
        let mut tree = SpecHitchhiker::open(&base).with_op_buf_size(1);
        tree = tree.insert(left, vec![1], &storage).await?;
        tree = tree.insert(right, vec![9], &storage).await?;
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;

        // A later write loads the root; its children stay persistent links
        // carrying the sealed buffers.
        let late = encode_key(b"cc", 1, 1);
        let reopened = SpecTree::at(crate::helpers::test_subject(), root);
        let tree = SpecHitchhiker::open(&reopened)
            .insert(late, vec![7], &storage)
            .await?;
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(&storage, &mut delta).await?;
        spec_flush(&mut delta, &mut storage).await?;

        assert_eq!(
            canonical.get(&left, &storage).await?,
            Some(vec![1]),
            "a sealed mid-level op must survive canonicalize"
        );
        assert_eq!(
            canonical.get(&right, &storage).await?,
            Some(vec![9]),
            "a sealed mid-level op must survive canonicalize"
        );
        assert_eq!(
            canonical.get(&late, &storage).await?,
            Some(vec![7]),
            "the live root op must survive canonicalize"
        );

        let mut delta = Delta::zero();
        let expected = base
            .edit()
            .insert(left, vec![1], &storage)
            .await?
            .insert(right, vec![9], &storage)
            .await?
            .insert(late, vec![7], &storage)
            .await?
            .persist(&mut delta)?;
        spec_flush(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical.root(),
            expected.root(),
            "canonicalize must equal the canonical build of all surviving facts"
        );
        Ok(())
    }

    /// A buffered persist over a tree written under a NON-default format must
    /// stamp that tree's manifest into the nodes it writes, not the default.
    #[dialog_common::test]
    async fn it_stamps_the_trees_manifest_on_buffered_persist() -> Result<()> {
        let custom = Manifest {
            fanout_n: 2,
            ..Manifest::default()
        };
        let mut storage = Blocks::new();

        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom.clone(),
        );
        for k in 0..50u32 {
            edit = edit
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let base = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        let tree = HitchhikerTree::open(&base)
            .insert(999u32.to_be_bytes(), vec![2], &storage)
            .await?;
        let mut delta = Delta::zero();
        tree.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            let buffer = node
                .buffer()
                .expect("a node built from its block has one")
                .clone();
            let node = PersistentNode::<[u8; 4], Vec<u8>>::try_from(buffer)?;
            assert_eq!(
                node.manifest()?,
                custom,
                "a buffered persist must stamp the tree's manifest, not the default"
            );
        }
        Ok(())
    }

    /// Canonicalizing buffered writes over a non-default-format tree must
    /// replay and stamp under that tree's manifest: the result must equal a
    /// canonical build of the union under the same format.
    #[dialog_common::test]
    async fn it_canonicalizes_under_the_trees_manifest() -> Result<()> {
        let custom = Manifest {
            fanout_n: 2,
            ..Manifest::default()
        };
        let mut storage = Blocks::new();

        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom.clone(),
        );
        for k in 0..40u32 {
            edit = edit
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let base = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        let mut tree = HitchhikerTree::open(&base).with_op_buf_size(4);
        for k in 40..80u32 {
            tree = tree
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(&storage, &mut delta).await?;
        flush(&mut delta, &mut storage).await?;

        let mut oracle = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom,
        );
        for k in 0..80u32 {
            oracle = oracle
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let expected = oracle.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        assert_eq!(
            canonical.root(),
            expected.root(),
            "canonicalize must replay and stamp under the tree's own manifest"
        );
        Ok(())
    }

    /// A session pinned to a non-default manifest must shape writes under
    /// that manifest even when the tree is empty: the delete-to-empty and
    /// refill lifecycle must produce the same root as a canonical build of
    /// the surviving facts under the pinned format.
    #[dialog_common::test]
    async fn it_shapes_an_emptied_tree_under_the_pinned_manifest() -> Result<()> {
        let custom = Manifest {
            fanout_n: 2,
            ..Manifest::default()
        };
        let mut storage = Blocks::new();

        // Fill a pinned session from empty, drain it back to empty, then
        // refill: every write into the empty tree must shape under the pin.
        let mut tree = HitchhikerTree::<[u8; 4], Vec<u8>>::empty(
            crate::helpers::test_subject(),
            custom.clone(),
        );
        for k in 0..30u32 {
            tree = tree
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        for k in 0..30u32 {
            tree = tree.delete(k.to_be_bytes(), &storage).await?;
        }
        for k in 100..150u32 {
            tree = tree
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let refilled = tree.canonicalize(&storage, &mut delta).await?;
        flush(&mut delta, &mut storage).await?;

        let mut oracle = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom,
        );
        for k in 100..150u32 {
            oracle = oracle
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let expected = oracle.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        assert_eq!(
            refilled.root(),
            expected.root(),
            "an empty pinned session must shape its writes under the pinned manifest"
        );
        Ok(())
    }

    /// Emptying a tree persists the manifest-carrying empty node, not the
    /// null root: the same fixed node an empty tree persisted from scratch
    /// under that manifest produces (the canonical form of the empty set is
    /// a pure function of the manifest), readable as an empty tree,
    /// reporting its manifest. The rule is uniform — a DEFAULT-format tree
    /// emptied the same way persists the default manifest's empty node.
    #[dialog_common::test]
    async fn it_persists_the_manifest_carrying_empty_node_when_emptied() -> Result<()> {
        let custom = Manifest {
            fanout_n: 2,
            ..Manifest::default()
        };
        let mut storage = Blocks::new();

        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom.clone(),
        );
        for k in 0..30u32 {
            edit = edit
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let full = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        let mut edit = full.edit();
        for k in 0..30u32 {
            edit = edit.delete(&k.to_be_bytes(), &storage).await?;
        }
        let mut delta = Delta::zero();
        let emptied = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        assert!(
            emptied.stored_root().is_some(),
            "an emptied tree must keep a stored root node"
        );
        let node: PersistentNode<[u8; 4], Vec<u8>> =
            crate::Reading::new(crate::helpers::test_subject())
                .node(&storage, emptied.root())
                .await?;
        assert!(node.is_empty()?, "the empty root is a zero-entry node");
        assert_eq!(
            node.manifest()?,
            custom,
            "the empty node carries the tree's manifest"
        );
        assert_eq!(
            emptied.manifest(&storage).await?,
            custom,
            "the emptied tree reports its own format, not the default"
        );
        assert_eq!(
            emptied.get(&7u32.to_be_bytes(), &storage).await?,
            None,
            "the empty node reads as an empty tree"
        );

        // Pure function of (empty set, manifest): persisting an empty tree
        // from scratch under the same manifest yields the same root.
        let mut delta = Delta::zero();
        let scratch = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom,
        )
        .persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            emptied.root(),
            scratch.root(),
            "the empty node is a pure function of the manifest"
        );

        // A no-op batch over the empty node is a fixpoint.
        let mut delta = Delta::zero();
        let stable = emptied
            .edit()
            .delete(&99u32.to_be_bytes(), &storage)
            .await?
            .persist(&mut delta)?;
        assert_eq!(stable.root(), scratch.root(), "no-op batches keep the root");

        // The same rule under the default format: emptying lands on the
        // default manifest's empty node, the pure function of (empty set,
        // Manifest::default()).
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            Manifest::default(),
        );
        for k in 0..10u32 {
            edit = edit
                .insert(k.to_be_bytes(), vec![k as u8], &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let default_full = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;
        let mut edit = default_full.edit();
        for k in 0..10u32 {
            edit = edit.delete(&k.to_be_bytes(), &storage).await?;
        }
        let mut delta = Delta::zero();
        let default_emptied = edit.persist(&mut delta)?;
        let mut scratch = Delta::zero();
        let default_empty_node =
            crate::persist_empty_root::<[u8; 4], Vec<u8>>(&Manifest::default(), &mut scratch)?;
        assert_eq!(
            default_emptied.root(),
            default_empty_node.hash(),
            "the default format's empty tree lands on its manifest-carrying empty node"
        );
        assert_ne!(
            default_emptied.root(),
            emptied.root(),
            "different manifests have different empty nodes"
        );
        Ok(())
    }

    /// The manifest-continuity seam, closed structurally: a tree built under
    /// a non-default format, emptied, and REOPENED WITHOUT ANY PINNING (no
    /// `with_manifest`) recovers its format from the empty node and
    /// converges with a replica that wrote the same final entries under the
    /// same manifest without ever being emptied — through both the
    /// canonical-edit and the buffered write paths.
    #[dialog_common::test]
    async fn it_recovers_the_manifest_across_emptiness_without_pinning() -> Result<()> {
        let custom = Manifest {
            fanout_n: 2,
            ..Manifest::default()
        };
        let mut storage = Blocks::new();

        // Build under the custom format, then empty.
        let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom.clone(),
        );
        for k in 0..40u32 {
            edit = edit
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let full = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;
        let mut edit = full.edit();
        for k in 0..40u32 {
            edit = edit.delete(&k.to_be_bytes(), &storage).await?;
        }
        let mut delta = Delta::zero();
        let emptied = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        // The oracle: the second-life entries written directly under the
        // custom format by a replica that never emptied anything.
        let mut oracle = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom,
        );
        for k in 100..160u32 {
            oracle = oracle
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let expected = oracle.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        // Second life via canonical edits, reopened with no pinning: the
        // manifest comes off the empty node.
        let reopened = PersistentTree::<[u8; 4], Vec<u8>>::at(
            crate::helpers::test_subject(),
            emptied.root().clone(),
        );
        let mut edit = reopened.edit();
        for k in 100..160u32 {
            edit = edit
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let canonical_life = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            canonical_life.root(),
            expected.root(),
            "a reopened emptied tree must continue under its own format"
        );

        // Second life via the buffered path, also unpinned.
        let reopened = PersistentTree::<[u8; 4], Vec<u8>>::at(
            crate::helpers::test_subject(),
            emptied.root().clone(),
        );
        let mut buffered = HitchhikerTree::open(&reopened).with_op_buf_size(4);
        for k in 100..160u32 {
            buffered = buffered
                .insert(k.to_be_bytes(), k.to_be_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let buffered_life = buffered.canonicalize(&storage, &mut delta).await?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            buffered_life.root(),
            expected.root(),
            "an unpinned buffered session over the empty node must converge too"
        );

        // And a buffered session that EMPTIES the tree persists the empty
        // node itself, closing the loop without any pinning.
        let reopened = PersistentTree::<[u8; 4], Vec<u8>>::at(
            crate::helpers::test_subject(),
            expected.root().clone(),
        );
        let mut buffered = HitchhikerTree::open(&reopened).with_op_buf_size(4);
        for k in 100..160u32 {
            buffered = buffered.delete(k.to_be_bytes(), &storage).await?;
        }
        let mut delta = Delta::zero();
        let re_emptied = buffered.canonicalize(&storage, &mut delta).await?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            re_emptied.root(),
            emptied.root(),
            "a buffered empty-out lands on the same canonical empty node"
        );
        Ok(())
    }

    /// Lifts every sealed link buffer on the live spine, discarding all cached
    /// stored encodings, so the next persist re-encodes every buffer from its
    /// decoded ops.
    fn lift_all_buffers(node: &mut TransientNode<[u8; 4], Vec<u8>>) -> Result<()> {
        if let TransientNode::Index(index) = node {
            index.novelty.lift_all::<[u8; 4]>()?;
            for child in &mut index.children {
                if let Node::Transient(child) = child {
                    lift_all_buffers(child)?;
                }
            }
        }
        Ok(())
    }

    /// Counts the link buffers on the live spine still carrying their sealed
    /// stored encoding.
    fn count_sealed_buffers(node: &TransientNode<[u8; 4], Vec<u8>>) -> usize {
        match node {
            TransientNode::Segment(_) => 0,
            TransientNode::Index(index) => {
                index.novelty.sealed_links()
                    + index
                        .children
                        .iter()
                        .map(|child| match child {
                            Node::Transient(child) => count_sealed_buffers(child),
                            Node::Persistent(_) => 0,
                        })
                        .sum::<usize>()
            }
        }
    }

    /// The persist path that reuses sealed buffer encodings must produce a
    /// node byte-identical (same root hash) to the path that re-encodes every
    /// buffer from its decoded ops. This is THE cache-correctness pin: the
    /// stored bytes may never depend on whether a link's buffer was touched.
    #[dialog_common::test]
    async fn it_persists_sealed_buffers_byte_identical_to_fresh_encodes() -> Result<()> {
        let mut storage = Blocks::new();

        // A tree with buffered novelty across several links: build a broad
        // base, then buffer scattered writes at the root and seal them. Pin a
        // small segment target so the base branches into several links (the
        // shipped ~64 KiB default would pack these into one leaf, leaving no
        // sealed sibling buffers to exercise). `HitchhikerTree::open` reads
        // this manifest back from the base, so every path below stays
        // consistent. Both buffer caps are lifted so every write stays
        // buffered: the byte cap would otherwise derive from that small
        // segment target and flush the buffers this test needs sealed.
        let manifest = Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let keys: Vec<u32> = (0..500).collect();
        let mut base = TestTree::empty_in(crate::helpers::test_subject());
        {
            let mut delta = Delta::zero();
            for &k in &keys {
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
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?
                .persist(&mut delta)?;
                flush(&mut delta, &mut storage).await?;
            }
        }
        let mut buffered = HitchhikerTree::open(&base)
            .with_op_buf_size(100_000)
            .with_op_buf_bytes(usize::MAX);
        for k in (500..560u32).step_by(3) {
            buffered = buffered
                .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        // Both paths reopen the sealed tree and write the same small batch,
        // which touches at most a couple of links and leaves the rest sealed.
        let batch: Vec<u32> = vec![700, 701];
        let mut roots = Vec::new();
        for fresh in [false, true] {
            let sealed: TestTree = PersistentTree::at(crate::helpers::test_subject(), root.clone());
            let mut tree = HitchhikerTree::open(&sealed)
                .with_op_buf_size(100_000)
                .with_op_buf_bytes(usize::MAX);
            for &k in &batch {
                tree = tree
                    .insert(k.to_le_bytes(), k.to_le_bytes().to_vec(), &storage)
                    .await?;
            }
            let super::HitchhikerRoot::Loaded(node) = &mut tree.root else {
                panic!("a written tree must hold a loaded root");
            };
            if fresh {
                lift_all_buffers(node)?;
                assert_eq!(
                    count_sealed_buffers(node),
                    0,
                    "the fresh path must have no sealed buffer left"
                );
            } else {
                assert!(
                    count_sealed_buffers(node) > 0,
                    "the cached path must actually exercise sealed buffers"
                );
            }
            let mut delta = Delta::zero();
            roots.push(tree.persist(&mut delta)?);
        }

        assert_eq!(
            roots[0], roots[1],
            "reused sealed encodings must persist byte-identical to fresh encodes"
        );
        Ok(())
    }
}
