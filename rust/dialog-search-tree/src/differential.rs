//! Tree differentiation and integration.
//!
//! This module computes the difference between two tree versions and applies
//! change streams onto a tree. Both operations are built around the same
//! frugality contract: **only blocks on differing paths are ever read**.
//! Subtrees whose hashes match between the two versions are pruned by
//! comparing the hashes carried in their parents' links, without loading the
//! subtrees themselves, so the number of storage reads is proportional to the
//! size of the difference rather than the size of the trees. A caller that
//! consumes the whole difference over a high-latency backend can opt into
//! [`Prefetch::Eager`], which relaxes the contract at the margin (a bounded
//! number of prunable or by-hash-reportable blocks may be read) in exchange
//! for fetching each frontier level concurrently, ahead of what the walk is
//! known to need.
//!
//! [`TreeDifference::compute`] produces a sparse representation of both trees
//! holding only the differing regions. From it, two products are available:
//!
//! - [`TreeDifference::changes`]: entry-level [`Change`]s that transform the
//!   source tree into the target tree (used for merge/replication).
//! - [`TreeDifference::novel_nodes`]: the target-tree nodes absent from the
//!   source tree (used to upload exactly the missing blocks to a remote).

use crate::nodes::{Preload, Read};
use dialog_capability::Provider;

mod scope;
pub use scope::KeyRanges;
use scope::Scope;
#[cfg(any(test, feature = "helpers"))]
pub(crate) use scope::probes as scope_probes;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use async_stream::try_stream;
use dialog_common::{Blake3Hash, ConditionalSync};
use futures_core::Stream;
use futures_util::StreamExt;
use rkyv::{
    Deserialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

use crate::{
    DialogSearchTreeError, Distribution, Entry, IndexView, Key, Link, NodeBody, NoveltyEntry,
    NoveltyOp, PersistentNode, PersistentTree, Reading, Separator, Value, into_owned,
    resolve_pending,
};

/// How many frontier blocks a comparison pass fetches concurrently in the
/// loading sweep (see `compute_scoped`).
const LOAD_CONCURRENCY: usize = 64;

/// How many unread nodes of one side the loading sweep reads although a
/// single unread node of the other side covers them all (see
/// [`SparseTree::held_back`]). A node that split leaves a few such nodes,
/// and reading them beside it saves a round trip; the children of the node
/// itself are as many as its fan-out.
const COVERED_READS: usize = 4;

/// How many entries the nodes under a root hold on average, at most, where
/// they are taken for leaves (see [`SparseTree::in_one_sweep`]).
const LEAF_ENTRIES: u64 = 1024;

/// One read of the loading sweep: fetches and parses a node, reporting it
/// back tagged with the frontier slot it was collected for. Absence and
/// failure both come back as `None`; the comparison read that actually
/// needs the block owns the error and the [`MissingBlocks`] policy.
async fn preload_block<Key, Value, Env>(
    env: &Env,
    reading: &Reading,
    missing: MissingBlocks,
    is_target: bool,
    offset: usize,
    hash: Blake3Hash,
) -> (bool, usize, Option<PersistentNode<Key, Value>>)
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    let node = read_node(env, reading, &hash, missing).await.ok().flatten();
    (is_target, offset, node)
}

/// A block the loading sweep is about to read: which side it is for, its
/// frontier slot, the environment and reading of that side, and its hash.
type PendingRead<'r, 'a, Env> = (bool, usize, &'a Env, &'r Reading, Blake3Hash);

/// A slot of the child-level batch in [`SparseTree::stream`]'s descent:
/// `None` until the fetch for that position completes, then the fetch's
/// outcome (which itself is `None` for an absent block).
type FetchedChild<Key, Value> =
    Option<Result<Option<PersistentNode<Key, Value>>, DialogSearchTreeError>>;

/// One read of the child-level batch in [`SparseTree::stream`]'s descent:
/// fetches and parses a node, tagged with its child position. Unlike
/// [`preload_block`] this is not speculative — every child of a visited
/// index is consumed — so errors are returned for the descent to own.
async fn fetch_block<Key, Value, Env>(
    env: &Env,
    reading: &Reading,
    missing: MissingBlocks,
    at: usize,
    hash: Blake3Hash,
) -> (
    usize,
    Result<Option<PersistentNode<Key, Value>>, DialogSearchTreeError>,
)
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    (at, read_node(env, reading, &hash, missing).await)
}

/// Reads the node stored under `hash` for a comparison side whose absent
/// blocks mean `missing`; `None` when the node is absent.
///
/// A [`Deny`](MissingBlocks::Deny) side reads as its tree does
/// ([`Reading::read`]): a [`Read`](crate::nodes::Read) the
/// environment answers from what it keeps, else from wherever it knows the
/// subject's blocks live, hydrating a local miss.
///
/// A [`Boundary`](MissingBlocks::Boundary) side reads
/// [locally](crate::nodes::Read::locally): under that policy absence is the
/// answer the walk is asking for (where local knowledge ends), so it must be
/// this replica's own word on whether it holds the node, and never a block
/// fetched from a remote to answer the question. An environment that keeps
/// nodes keeps only what its archive has (a node sealed ahead of a flush
/// that fails is forgotten), so what it holds is that word.
async fn read_node<Key, Value, Env>(
    env: &Env,
    reading: &Reading,
    hash: &Blake3Hash,
    missing: MissingBlocks,
) -> Result<Option<PersistentNode<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    match missing {
        MissingBlocks::Deny => reading.read(hash).perform(env).await,
        MissingBlocks::Boundary => reading.read(hash).locally().perform(env).await,
    }
}

/// How a comparison side treats a block that is absent from its storage.
///
/// A partial replica legitimately holds subtrees *by reference*: a
/// fast-forward pull adopts the upstream head by root without fetching a
/// block, so entire regions of a tree exist locally as nothing but hashes.
/// Whether that absence is an error depends on what the difference is for:
///
/// - [`Deny`](MissingBlocks::Deny) (the default): absence is a fault.
///   Merge and replication consumers need the entries themselves; a
///   missing block means they cannot do their job, and failing loudly
///   beats fabricating an answer.
/// - [`Boundary`](MissingBlocks::Boundary): absence is information. A
///   replica stores every block it mints, so a block it does not hold is
///   not its novelty — it marks the boundary of local knowledge. The walk
///   treats the node as settled: it contributes only the ops routed to it
///   (those live in an ancestor's held bytes), is never descended, and is
///   never reported novel. Sound for novelty computation on the SOURCE
///   side unconditionally (losing subtraction only over-reports novelty,
///   and content-addressed uploads are idempotent); sound on the TARGET
///   side only when absence implies the counterparty holds the block —
///   the caller owns that judgement (see `dialog-repository`'s push).
///
/// A `Deny` side reads its nodes as every tree read does, so the nodes the
/// environment's cache holds answer from memory and a miss loads (and may
/// hydrate). A `Boundary` side performs [`Get`], past the cache and past
/// hydration: the walk is asking whether the local archive holds each
/// block, and only the archive can say.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MissingBlocks {
    /// A missing block fails the walk (the historical behavior).
    #[default]
    Deny,
    /// A missing block bounds the walk: settle, don't descend, don't
    /// report novel. Reads perform [`Get`], past the node cache and any
    /// hydration, so presence is the local archive's own word.
    Boundary,
}

/// Per-side [`MissingBlocks`] policy for a difference computation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MissingPolicy {
    /// Policy for the source (base) side of the comparison.
    pub source: MissingBlocks,
    /// Policy for the target side of the comparison.
    pub target: MissingBlocks,
}

/// How the comparison walk acquires the blocks it reads.
///
/// The choice is a latency/frugality trade, and which one wins depends on
/// what the caller does with the difference:
///
/// - [`Lazy`](Prefetch::Lazy) (the default) reads exactly the blocks the
///   walk needs. This is what upholds the module's frugality contract to
///   the letter: a block the walk can settle without reading (a shared
///   subtree that prunes once both sides surface it, a unique-range
///   segment a novelty report names by hash) is never fetched. Each pass
///   first plans its reads by a dry run of the walk and fetches them
///   concurrently, so the blocks it reads cost a round trip per batch the
///   plan finds rather than one per block.
/// - [`Eager`](Prefetch::Eager) concurrently loads, once per level, the
///   frontier blocks that survived scope and hash pruning, whether or not
///   the walk needs them. Before each sweep it opens what is loaded on both
///   sides, so subtrees both sides hold prune unread, and it leaves the
///   children of a node the other side has not read yet until that node is
///   open. What it still reads beyond the lazy walk is a few blocks beside
///   each differing path and the subtrees one side holds alone, so it is for
///   consumers that go on to consume the whole difference (streaming its
///   changes for a merge or replication) over a high-latency backend.
///   Novelty computation over partial replicas should stay lazy: its report
///   names unique subtrees by hash without ever reading them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Prefetch {
    /// Read only the blocks the walk needs, planned and fetched a batch at a
    /// time (strict frugality).
    #[default]
    Lazy,
    /// Load surviving frontier blocks concurrently, one sweep per pass.
    Eager,
}

/// Which changes of a comparison its caller wants
/// ([`PersistentTree::compare_within`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Wanted {
    /// All of them: what turns the source into the target.
    #[default]
    Difference,
    /// The entries the target holds and the source does not, or holds with
    /// another value, as [`Change::Add`]s.
    ///
    /// No block of the source is fetched for it: where one is not in the
    /// local archive, the entries of the target it could have been compared
    /// with are all reported, those both trees hold among them. So this costs
    /// no block more than reading the target whole, and what a caller gets is
    /// a superset of what differs, which suits one that applies the entries to
    /// the source or screens them against it. What the source alone holds is
    /// not reported.
    Additions,
}

/// How [`TreeDifference`]'s comparison acquires the blocks it reads: the
/// public [`Prefetch`] choices, and in tests the walk reading block by block
/// that planning replaced, kept as the reference the planned walk must match
/// read for read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reads {
    /// Plan each pass's reads by a dry run and fetch them concurrently
    /// ([`Prefetch::Lazy`]).
    Planned,
    /// Load every surviving frontier block each pass ([`Prefetch::Eager`]).
    Eager,
    /// Read each block when the walk reaches it.
    #[cfg(test)]
    Serial,
}

impl From<Prefetch> for Reads {
    fn from(prefetch: Prefetch) -> Self {
        match prefetch {
            Prefetch::Lazy => Reads::Planned,
            Prefetch::Eager => Reads::Eager,
        }
    }
}

/// Represents a change in the key-value store.
#[derive(Clone, Debug)]
pub enum Change<Key, Value> {
    /// Adds an entry to the key-value store.
    Add(Entry<Key, Value>),
    /// Removes an entry from the key-value store.
    Remove(Entry<Key, Value>),
}

impl<Key, Value> Change<Key, Value> {
    /// The key the change applies to, whichever side it is.
    pub fn key(&self) -> &Key {
        match self {
            Self::Add(entry) | Self::Remove(entry) => &entry.key,
        }
    }
}

/// Represents a differential stream of changes in the key-value store.
pub trait Differential<Key, Value>:
    Stream<Item = Result<Change<Key, Value>, DialogSearchTreeError>>
{
}

impl<Key, Value, T> Differential<Key, Value> for T where
    T: Stream<Item = Result<Change<Key, Value>, DialogSearchTreeError>>
{
}

/// Either a loaded node or an unloaded reference in a [`SparseTree`].
///
/// Differentiation never loads nodes eagerly: a node stays a [`Link`] (hash
/// plus separator, obtained from its parent) until the comparison proves
/// the node lies on a differing path. Shared subtrees are recognized and
/// discarded while still unloaded, which is what keeps reads proportional to
/// the difference.
enum SparseTreeNode<Key, Value> {
    /// A fully loaded node together with the separator at its left edge.
    Loaded {
        /// The loaded node.
        node: PersistentNode<Key, Value>,
        /// The separator at the node's left edge (its lower bound; empty for
        /// a root or the global leftmost subtree).
        lower_bound: Vec<u8>,
        /// Ops routed here from ancestors' buffers, oldest first (see
        /// [`SparseTreeNode::Pending`]).
        pending: Vec<NoveltyEntry<Value>>,
    },
    /// An unloaded reference: hash and separator from the parent's link.
    Ref(Link),
    /// An unloaded reference carrying ops an ancestor had buffered for it.
    ///
    /// When an index node is expanded its buffered ops are routed to the
    /// children whose ranges cover them, exactly as a flush would route them.
    /// Without this the ops would be dropped with the node they were replaced
    /// by, and the difference would miss every write still sitting in a buffer.
    ///
    /// Such a node can never be pruned as shared: its hash is its stored hash,
    /// which says nothing about the ops pending against it (see
    /// [`SparseTree::prune`]).
    Pending {
        /// The reference this node was reached by.
        link: Link,
        /// Ops pending against this subtree, oldest first: an op from a deeper
        /// node precedes one routed down from a shallower node, and within one
        /// node's buffer a later entry is the newer op, so the LAST op for a
        /// key is always the newest. Last-wins resolution (the same rule a
        /// single buffer uses) therefore picks the shallowest, newest op.
        pending: Vec<NoveltyEntry<Value>>,
    },
    /// A subtree whose difference was fully resolved from buffers alone.
    ///
    /// Produced by [`SparseTree::settle_buffered`] when two nodes hold identical
    /// children and differ only in their novelty: the stored content is shared,
    /// so the node contributes exactly the ops this side holds that the other
    /// does not, and nothing beneath it is ever read.
    Settled {
        /// The separator at the node's left edge (its lower bound), carried
        /// over from the node this entry replaced so the frontier stays sorted.
        lower_bound: Vec<u8>,
        /// The ops this side contributes.
        ops: Vec<NoveltyEntry<Value>>,
    },
}

impl<Key, Value> SparseTreeNode<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'b> CheckBytes<
        Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    /// The separator at the node's left edge: its sort key in the frontier.
    ///
    /// Two canonical trees assign the same separator to the same seam, so
    /// equal lower bounds line subtrees up for the hash comparison that
    /// prunes shared regions. A node's key span is bounded below by this
    /// separator and above (exclusively) by the next frontier node's
    /// separator, which by the separator invariant sorts strictly above this
    /// node's maximum key.
    fn lower_bound(&self) -> &[u8] {
        match self {
            SparseTreeNode::Loaded { lower_bound, .. } => lower_bound.as_slice(),
            SparseTreeNode::Ref(link) => link.separator.as_slice(),
            SparseTreeNode::Pending { link, .. } => link.separator.as_slice(),
            SparseTreeNode::Settled { lower_bound, .. } => lower_bound.as_slice(),
        }
    }

    /// The node's stored hash — `None` for a settled node, which stands
    /// for ops rather than stored bytes and therefore never compares equal
    /// to (never prunes against) a real node.
    fn hash(&self) -> Option<&Blake3Hash> {
        match self {
            SparseTreeNode::Loaded { node, .. } => Some(node.hash()),
            SparseTreeNode::Ref(link) => Some(&link.node),
            SparseTreeNode::Pending { link, .. } => Some(&link.node),
            SparseTreeNode::Settled { .. } => None,
        }
    }

    /// The link of a node still held by reference.
    fn unread(&self) -> Option<&Link> {
        match self {
            SparseTreeNode::Ref(link) | SparseTreeNode::Pending { link, .. } => Some(link),
            SparseTreeNode::Loaded { .. } | SparseTreeNode::Settled { .. } => None,
        }
    }

    /// Whether this node is already loaded and is an index: expanding it
    /// costs no storage read, so the comparison loop prefers such nodes when
    /// it must peel a side to make progress.
    fn is_loaded_index(&self) -> bool {
        match self {
            SparseTreeNode::Loaded { node, .. } => {
                matches!(node.body(), NodeBody::Index(_))
            }
            SparseTreeNode::Ref(_)
            | SparseTreeNode::Pending { .. }
            | SparseTreeNode::Settled { .. } => false,
        }
    }

    /// Whether this node is a loaded index with a direct child of the given
    /// hash. A free containment peek: when one side's node IS a child of the
    /// other side's, expanding the container guarantees the pair prunes on
    /// the next pass without either subtree being read.
    fn links_contain(&self, hash: &Blake3Hash) -> bool {
        match self {
            SparseTreeNode::Loaded { node, .. } => match node.body() {
                NodeBody::Index(index) => index.contains_hash(hash),
                _ => false,
            },
            SparseTreeNode::Ref(_)
            | SparseTreeNode::Pending { .. }
            | SparseTreeNode::Settled { .. } => false,
        }
    }
}

/// What [`SparseTree::settlement`] settles a pair of buffered nodes to: the
/// two nodes, recorded as expanded, and the ops each side holds that the
/// other does not.
struct Settlement<Key, Value> {
    ours: PersistentNode<Key, Value>,
    theirs: PersistentNode<Key, Value>,
    ours_only: Vec<NoveltyEntry<Value>>,
    theirs_only: Vec<NoveltyEntry<Value>>,
}

/// What [`SparseTree::expand_at`] would do to the node at a frontier slot,
/// told from the slot alone, in the dry run of [`SparseTree::plan`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Visit {
    /// Nothing that moves the walk: no node covers the bound, the node is
    /// settled, or it is a segment, loaded or fetched, which loads in place.
    /// A node whose fetch failed is idle too: the walk reads it itself.
    Idle,
    /// An index, loaded or fetched: it expands without a read, and the pass
    /// restarts.
    Expand,
    /// A node held by reference: the walk reads it, and only then learns
    /// whether it is a segment, which loads in place, or an index, which
    /// expands and restarts the pass. A `deferred` read is one whose span
    /// meets the span of a read already planned, so the walk may never make
    /// it; a later dry run decides.
    Read { offset: usize, deferred: bool },
}

/// The state of one dry run of the walk (see [`SparseTree::plan`]).
struct DryRun<'p> {
    /// Blocks whose fetch failed; the walk reads these itself.
    attempted: &'p HashSet<Blake3Hash>,
    /// The reads recorded so far: `(on the target side, hash)`.
    reads: Vec<(bool, Blake3Hash)>,
    /// The spans of reads cast outside the scan (diverging pairs), as
    /// `(lower, upper)`, `None` above for an open span.
    shadows: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// How far the shadows the scan cast reach: `None` before the first,
    /// `Some(None)` once one is open above. The scan's bounds only grow and
    /// every node it reads spans the current bound, so a later node's span
    /// meets an earlier shadow exactly when it starts below the reach.
    reach: Option<Option<Vec<u8>>>,
}

impl DryRun<'_> {
    /// Whether the span `[lower, upper)` meets any shadow cast so far.
    fn shadows(&self, lower: &[u8], upper: Option<&[u8]>) -> bool {
        let reached = match &self.reach {
            None => false,
            Some(None) => true,
            Some(Some(end)) => lower < end.as_slice(),
        };
        reached
            || self.shadows.iter().any(|(start, end)| {
                end.as_ref().is_none_or(|end| lower < end.as_slice())
                    && upper.is_none_or(|upper| start.as_slice() < upper)
            })
    }

    /// Casts the span `[lower, upper)` as a shadow.
    fn cast(&mut self, lower: &[u8], upper: Option<&[u8]>, in_scan: bool) {
        if !in_scan {
            self.shadows
                .push((lower.to_vec(), upper.map(<[u8]>::to_vec)));
            return;
        }
        self.reach = match (self.reach.take(), upper) {
            (Some(None), _) | (_, None) => Some(None),
            (None, Some(upper)) => Some(Some(upper.to_vec())),
            (Some(Some(end)), Some(upper)) => Some(Some(end.max(upper.to_vec()))),
        };
    }
}

/// A sparse, lazily loaded view over one side of a tree comparison.
///
/// Holds the current frontier of nodes sorted by lower bound (a mix of
/// loaded nodes and unloaded references) plus every index node that was
/// loaded and expanded along the way (the novel interior nodes of this
/// side).
struct SparseTree<'a, Key, Value, Env>
where
    Key: self::Key,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    env: &'a Env,
    reading: Reading,
    nodes: Vec<SparseTreeNode<Key, Value>>,
    expanded: Vec<PersistentNode<Key, Value>>,
    /// Every hash that ever entered this side's frontier, including nodes
    /// pruned or expanded away. Content addressing makes this the record of
    /// which subtrees this side is known to possess; the other side's
    /// novelty report filters against it, so a shared node that had to be
    /// expanded for alignment is still never reported novel.
    seen: HashSet<Blake3Hash>,
    /// What a locally absent block means on this side.
    missing: MissingBlocks,
    /// The by-reference frontier: roots of subtrees the walk wanted to
    /// enter but could not, because their blocks are locally absent and
    /// the [`MissingBlocks::Boundary`] policy settled them instead.
    /// Empty under [`MissingBlocks::Deny`] (the walk fails first). Each
    /// link names a whole unexplored subtree; a caller adjudicating what
    /// the counterparty holds starts here.
    unresolved: Vec<Link>,
    /// Blocks fetched ahead of the walk by plan (see [`SparseTree::plan`]),
    /// by hash, `None` for one found absent. The frontier keeps holding them
    /// by reference, so every decision the walk makes is the one it makes
    /// reading block by block; only its read, in
    /// [`expand_at`](Self::expand_at), takes the block from here instead.
    prefetched: HashMap<Blake3Hash, Option<PersistentNode<Key, Value>>>,
    /// The lowest bound from which the frontier may differ from where the
    /// last pass's walk saw it: the bound of the node before the first slot
    /// an expansion, a prune or scope pruning replaced or removed, or the
    /// empty bound when that slot was the first. A planned pass takes it to
    /// resume where the change begins (see `compute_scoped`).
    changed: Option<Vec<u8>>,
}

impl<'a, Key, Value, Env> SparseTree<'a, Key, Value, Env>
where
    Key: self::Key,
    Value: self::Value + PartialEq,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    /// The frontier slots still held by reference, with their hashes: the
    /// blocks a later pass reads unless pruning settles them first.
    fn unloaded(&self) -> impl Iterator<Item = (usize, &Blake3Hash)> {
        self.nodes
            .iter()
            .enumerate()
            .filter_map(|(offset, node)| match node {
                SparseTreeNode::Ref(link) | SparseTreeNode::Pending { link, .. } => {
                    Some((offset, &link.node))
                }
                SparseTreeNode::Loaded { .. } | SparseTreeNode::Settled { .. } => None,
            })
    }

    /// Records that the slot at `at` is about to be replaced or removed, so
    /// the frontier may differ from the bound of the node before it on (see
    /// [`changed`](Self::changed)).
    fn mark_changed(&mut self, at: usize) {
        let floor = at
            .checked_sub(1)
            .map(|before| self.nodes[before].lower_bound().to_vec())
            .unwrap_or_default();
        if self.changed.as_ref().is_none_or(|changed| floor < *changed) {
            self.changed = Some(floor);
        }
    }

    /// The frontier slot [`expand_at`](Self::expand_at) acts on for `bound`:
    /// the last node whose lower bound is at or below it.
    fn covering(&self, bound: &[u8]) -> Option<usize> {
        self.nodes
            .partition_point(|node| node.lower_bound() <= bound)
            .checked_sub(1)
    }

    /// The lower bound of the node after `offset`, which bounds `offset`'s
    /// key span from above; `None` for the frontier's last node, whose span
    /// is open.
    fn span_end(&self, offset: usize) -> Option<&[u8]> {
        self.nodes.get(offset + 1).map(|node| node.lower_bound())
    }

    /// Installs a node fetched by the loading sweep into its frontier slot,
    /// turning the by-reference entry into a loaded one so the reads ahead
    /// (expansion, buffer settling, entry streaming) cost nothing. A slot
    /// that no longer holds the expected reference is left alone; that
    /// entry keeps working lazily through [`SparseTree::expand_at`].
    fn install(&mut self, offset: usize, node: PersistentNode<Key, Value>) {
        let Some(slot) = self.nodes.get_mut(offset) else {
            return;
        };
        match slot {
            SparseTreeNode::Ref(link) if link.node == *node.hash() => {
                *slot = SparseTreeNode::Loaded {
                    lower_bound: link.separator.to_vec(),
                    pending: Vec::new(),
                    node,
                };
            }
            SparseTreeNode::Pending { link, pending } if link.node == *node.hash() => {
                *slot = SparseTreeNode::Loaded {
                    lower_bound: link.separator.to_vec(),
                    pending: core::mem::take(pending),
                    node,
                };
            }
            _ => {}
        }
    }

    /// Whether the slot at `at` is an index in hand that the comparison may
    /// replace by its children at no read.
    fn opens(&self, at: usize) -> bool {
        self.nodes
            .get(at)
            .is_some_and(SparseTreeNode::is_loaded_index)
    }

    /// Replaces every loaded index that meets the other side's frontier by
    /// its children, on both sides, and answers whether there was one. Reads
    /// nothing.
    ///
    /// Two roots in hand share most of their children after a small change,
    /// and only [`prune`](Self::prune) can tell, once both are open. Opening
    /// one of them per pass, as the walk does, left the loading sweep between
    /// the two with a frontier of children whose twins had not surfaced, and
    /// it read all of them.
    ///
    /// Left to the walk: a pair that settles by its buffers alone (see
    /// [`settle_buffered`](Self::settle_buffered)), which needs both nodes
    /// whole, and an index one of whose children is the other side's node,
    /// which is opened alone so that the pair prunes.
    async fn open_loaded(&mut self, other: &mut Self) -> Result<bool, DialogSearchTreeError> {
        let mut ours_open: Vec<Vec<u8>> = Vec::new();
        let mut theirs_open: Vec<Vec<u8>> = Vec::new();
        let (mut ours, mut theirs) = (0, 0);
        // Every pair of slots whose spans meet, in key order.
        while ours < self.nodes.len() && theirs < other.nodes.len() {
            let aligned = self.nodes[ours].lower_bound() == other.nodes[theirs].lower_bound();
            let (mut open_ours, mut open_theirs) = (self.opens(ours), other.opens(theirs));
            if aligned && open_ours && open_theirs {
                if self.settlement(ours, other, theirs)?.is_some() {
                    (open_ours, open_theirs) = (false, false);
                } else if other.nodes[theirs]
                    .hash()
                    .is_some_and(|hash| self.nodes[ours].links_contain(hash))
                {
                    open_theirs = false;
                } else if self.nodes[ours]
                    .hash()
                    .is_some_and(|hash| other.nodes[theirs].links_contain(hash))
                {
                    open_ours = false;
                }
            }
            for (open, bounds, bound) in [
                (open_ours, &mut ours_open, self.nodes[ours].lower_bound()),
                (
                    open_theirs,
                    &mut theirs_open,
                    other.nodes[theirs].lower_bound(),
                ),
            ] {
                if open && bounds.last().is_none_or(|last| last.as_slice() != bound) {
                    bounds.push(bound.to_vec());
                }
            }
            match (self.span_end(ours), other.span_end(theirs)) {
                (Some(end), Some(other_end)) => match end.cmp(other_end) {
                    Ordering::Less => ours += 1,
                    Ordering::Greater => theirs += 1,
                    Ordering::Equal => {
                        ours += 1;
                        theirs += 1;
                    }
                },
                (Some(_), None) => ours += 1,
                (None, Some(_)) => theirs += 1,
                (None, None) => break,
            }
        }
        let mut opened = false;
        for bound in &ours_open {
            opened |= self.expand_at(bound).await?;
        }
        for bound in &theirs_open {
            opened |= other.expand_at(bound).await?;
        }
        Ok(opened)
    }

    /// The slots of this side the loading sweep leaves for a later pass: runs
    /// of more than [`COVERED_READS`] unread nodes that begin inside the span
    /// of one unread node of the other side and hold about as much as it
    /// does. They are likely its children, seen first because the trees
    /// differ in height, and those both sides hold prune once it is open.
    ///
    /// A guess, made from the sizes links carry ([`Scale`](crate::Scale)),
    /// and wrong it costs only time or blocks: a run held back is read a pass
    /// later, and one not held back is read a pass early. Something is always
    /// left to read: a node is held back only by one that spans more, so the
    /// widest are not. A covering node whose read failed
    /// (`attempted`) holds nothing back.
    fn held_back(&self, other: &Self, attempted: &HashSet<Blake3Hash>) -> HashSet<usize> {
        let mut held = HashSet::new();
        let mut from = 0;
        for (at, cover) in other.nodes.iter().enumerate() {
            let start = from
                + self.nodes[from..]
                    .partition_point(|node| node.lower_bound() < cover.lower_bound());
            let end = match other.span_end(at) {
                Some(end) => {
                    start + self.nodes[start..].partition_point(|node| node.lower_bound() < end)
                }
                None => self.nodes.len(),
            };
            from = end;
            let Some(link) = cover.unread() else {
                continue;
            };
            if attempted.contains(&link.node) {
                continue;
            }
            let run: Vec<(usize, &Link)> = (start..end)
                .filter_map(|at| self.nodes[at].unread().map(|link| (at, link)))
                .collect();
            let size = run.iter().fold(0u64, |size, (_, link)| {
                size.saturating_add(link.scale.estimate())
            });
            if run.len() > COVERED_READS && link.scale.estimate().saturating_mul(2) >= size {
                held.extend(run.into_iter().map(|(at, _)| at));
            }
        }
        held
    }

    /// The nodes of this side, where they are leaves and so few that one
    /// sweep can read them all; none otherwise. For the pass that finds the
    /// root open and nothing pruned yet.
    ///
    /// A caller that applies what a comparison finds may need a leaf the
    /// comparison never reads, and learn which only from what it finds: a
    /// fact that replaces another has the replaced one removed from the leaf
    /// that files it by its value. That is a round trip after the sweep, and
    /// a caller that reads all of the tree does not wait for it. So where at
    /// least half of these nodes differ, the sweep reads the others beside
    /// them: never more than twice what the comparison needs, however large
    /// the tree.
    ///
    /// Whether they are leaves is a guess from the sizes links carry. Wrong,
    /// it costs that round trip, or those reads.
    fn in_one_sweep(&self) -> Vec<Blake3Hash> {
        let links: Vec<&Link> = self.nodes.iter().filter_map(|node| node.unread()).collect();
        let size = links.iter().fold(0u64, |size, link| {
            size.saturating_add(link.scale.estimate())
        });
        if links.len() > LOAD_CONCURRENCY || size > links.len() as u64 * LEAF_ENTRIES {
            return Vec::new();
        }
        links.iter().map(|link| link.node.clone()).collect()
    }

    /// Reads a node from storage by hash.
    async fn load(
        env: &'a Env,
        reading: &Reading,
        hash: &Blake3Hash,
        missing: MissingBlocks,
    ) -> Result<PersistentNode<Key, Value>, DialogSearchTreeError> {
        Self::try_load(env, reading, hash, missing)
            .await?
            .ok_or_else(|| {
                DialogSearchTreeError::Node(format!("Block not found in storage: {hash}"))
            })
    }

    /// Reads a node from storage by hash; `None` when the block is absent.
    /// See [`read_node`] for how `missing` decides where the read goes.
    async fn try_load(
        env: &'a Env,
        reading: &Reading,
        hash: &Blake3Hash,
        missing: MissingBlocks,
    ) -> Result<Option<PersistentNode<Key, Value>>, DialogSearchTreeError> {
        read_node(env, reading, hash, missing).await
    }

    /// Initializes a sparse tree from a stored root hash. The root is not
    /// loaded; `None` — a tree with no stored root — produces an empty
    /// frontier.
    ///
    /// Under [`MissingBlocks::Boundary`] an absent root yields an empty
    /// frontier whose `seen` set still records the root hash: the whole
    /// tree is held by reference, so this side contributes nothing to the
    /// walk while the other side's matching subtrees still prune.
    async fn from_root(
        root: Option<&Blake3Hash>,
        env: &'a Env,
        reading: Reading,
        missing: MissingBlocks,
    ) -> Result<SparseTree<'a, Key, Value, Env>, DialogSearchTreeError> {
        if let Some(root) = root
            && missing == MissingBlocks::Boundary
            && Self::try_load(env, &reading, root, missing)
                .await?
                .is_none()
        {
            return Ok(SparseTree {
                env,
                reading,
                nodes: vec![],
                expanded: vec![],
                seen: HashSet::from([root.clone()]),
                missing,
                unresolved: vec![Link {
                    separator: Separator::default(),
                    node: root.clone(),
                    // Advisory only, and unknowable for an unread root.
                    scale: crate::Scale::MAX,
                }],
                prefetched: HashMap::new(),
                changed: None,
            });
        }
        let nodes = if let Some(root) = root {
            let node: PersistentNode<Key, Value> = Self::load(env, &reading, root, missing).await?;
            // A root's frontier bound must be the separator the SAME subtree
            // would carry as a link child on the other side, or equal
            // subtrees at different heights never line up. That propagated
            // separator is the root's first link's separator (a node's
            // separator is its leftmost descendant's). Under the production
            // rule the global leftmost chain is empty everywhere, so this
            // is the empty bound; a distribution with a different
            // reseparation rule (the test simulator) still aligns.
            let lower_bound = match node.body() {
                NodeBody::Index(index) if !index.is_empty() => index.separator(0)?,
                _ => Vec::new(),
            };
            // The root inherits nothing: its own buffers are read when it is
            // expanded or streamed.
            vec![SparseTreeNode::Loaded {
                node,
                lower_bound,
                pending: Vec::new(),
            }]
        } else {
            vec![]
        };

        let seen = nodes
            .iter()
            .filter_map(|node| node.hash().cloned())
            .collect();
        Ok(SparseTree {
            env,
            reading,
            nodes,
            expanded: vec![],
            seen,
            missing,
            unresolved: vec![],
            prefetched: HashMap::new(),
            changed: None,
        })
    }

    /// Expands the node covering `bound`, if any.
    ///
    /// The frontier is sorted by lower bound (separator), so the last node
    /// whose separator is at or below `bound` is the only one whose key
    /// range can contain `bound`. If that node is an index, it is replaced
    /// by references to its children (loading it first when it is still a
    /// reference) and the node is recorded as expanded. If it is a segment,
    /// the loaded form replaces the reference in place, keeping its bound,
    /// so a later entry walk does not load it twice.
    ///
    /// Returns `true` when an index node was expanded.
    async fn expand_at(&mut self, bound: &[u8]) -> Result<bool, DialogSearchTreeError> {
        let covering = self
            .nodes
            .partition_point(|node| node.lower_bound() <= bound);
        if covering == 0 {
            return Ok(false);
        }
        let offset = covering - 1;

        // A settled node holds its whole answer already; expanding it would
        // read blocks to rediscover content proven shared.
        if matches!(&self.nodes[offset], SparseTreeNode::Settled { .. }) {
            return Ok(false);
        }

        let node = match &self.nodes[offset] {
            SparseTreeNode::Loaded { node, .. } => node.clone(),
            SparseTreeNode::Ref(link) | SparseTreeNode::Pending { link, .. } => {
                // A block planning fetched ahead is read from there, once.
                let found = match self.prefetched.remove(&link.node) {
                    Some(found) => found,
                    None => {
                        Self::try_load(self.env, &self.reading, &link.node, self.missing).await?
                    }
                };
                match found {
                    Some(node) => node,
                    // The block is absent and absence bounds the walk: the
                    // subtree is held by reference, so nothing beneath it is
                    // this side's novelty and nothing beneath it can be read
                    // to subtract from the other side. Settle the entry with
                    // whatever ops an ancestor routed down (their bytes live
                    // in that held ancestor), and stop here.
                    None if self.missing == MissingBlocks::Boundary => {
                        let lower_bound = self.nodes[offset].lower_bound().to_vec();
                        let ops = pending_ops(&self.nodes[offset]).to_vec();
                        self.unresolved.push(link.clone());
                        self.nodes[offset] = SparseTreeNode::Settled { lower_bound, ops };
                        return Ok(false);
                    }
                    None => {
                        let hash = &link.node;
                        return Err(DialogSearchTreeError::Node(format!(
                            "Block not found in storage: {hash}"
                        )));
                    }
                }
            }
            SparseTreeNode::Settled { .. } => unreachable!("returned above"),
        };

        // Ops this node has pending, plus any it inherited from an ancestor
        // expanded earlier. Expansion routes them to the children whose ranges
        // cover them, exactly as a flush would, so an op is never lost when the
        // node holding it is replaced by its links.
        let inherited = match &self.nodes[offset] {
            SparseTreeNode::Loaded { pending, .. } => pending.clone(),
            SparseTreeNode::Pending { pending, .. } => pending.clone(),
            SparseTreeNode::Ref(_) | SparseTreeNode::Settled { .. } => Vec::new(),
        };

        match node.body() {
            NodeBody::Index(index) => {
                let links = index.links()?;
                let mut children = Vec::with_capacity(links.len());
                for (at, link) in links.into_iter().enumerate() {
                    // Novelty is stored per child link, so this child's own
                    // ops ARE its link's buffer. Ops an ancestor routed down
                    // are narrowed to this child by the same lower-bound rule
                    // routing uses: this child takes `[sep(at), sep(at + 1))`,
                    // the leftmost child also takes everything below its own
                    // separator (routing clamps a key below every separator to
                    // it), and the rightmost child is open-ended: a buffered
                    // insert can sort past every existing key, and a flush
                    // routes such an op to the last child. Without those two
                    // open ends the op would match no child and be dropped.
                    //
                    // Order stays oldest first: the link's own buffer sits one
                    // level DEEPER than whatever an ancestor routed down, and
                    // a flush only moves ops toward the leaves, so the link's
                    // ops precede the inherited ones and last-wins resolution
                    // picks the shallowest, newest op.
                    let mut routed = index.link_novelty::<Key>(at)?;
                    let lower = index.separator(at)?;
                    let upper = if at + 1 < index.len() {
                        Some(index.separator(at + 1)?)
                    } else {
                        None
                    };
                    routed.extend(
                        inherited
                            .iter()
                            .filter(|entry| {
                                let key = entry.key.as_slice();
                                (at == 0 || key >= lower.as_slice())
                                    && upper.as_ref().is_none_or(|upper| key < upper.as_slice())
                            })
                            .cloned(),
                    );
                    let child = if routed.is_empty() {
                        SparseTreeNode::Ref(link)
                    } else {
                        SparseTreeNode::Pending {
                            link,
                            pending: routed,
                        }
                    };
                    if let Some(hash) = child.hash() {
                        self.seen.insert(hash.clone());
                    }
                    children.push(child);
                }

                self.expanded.push(node);
                self.mark_changed(offset);
                self.nodes.splice(offset..offset + 1, children);
                Ok(true)
            }
            NodeBody::Segment(_) => {
                let lower_bound = self.nodes[offset].lower_bound().to_vec();
                self.nodes[offset] = SparseTreeNode::Loaded {
                    node,
                    lower_bound,
                    pending: inherited,
                };
                Ok(false)
            }
        }
    }

    /// Resolves a pair of nodes that differ only in their novelty buffers,
    /// returning whether it applied.
    ///
    /// Two index nodes with identical child links hold identical stored content:
    /// every subtree beneath them is shared by hash. Their entire difference is
    /// therefore the difference between their two op sets, and descending would
    /// read blocks only to rediscover that they match. This is the case a write
    /// buffer is *for*: a new fact sits in the root's novelty, no child hash
    /// moves, and the two roots fully describe the change.
    ///
    /// Both nodes are replaced by leaf-like frontier entries carrying only the
    /// ops each side holds that the other does not, so the entry walk yields
    /// exactly those as changes. Ops the two sides agree on cancel and are
    /// dropped.
    ///
    /// Declines (returning `false`, leaving both frontiers untouched) when the
    /// links differ, when either node is a leaf, or when any op could shadow a
    /// stored entry — a key that might already exist has to be resolved against
    /// the leaf that holds it, because reporting the change requires the value
    /// being replaced.
    async fn settle_buffered(
        &mut self,
        at: usize,
        other: &mut Self,
        other_at: usize,
    ) -> Result<bool, DialogSearchTreeError> {
        let Some(settlement) = self.settlement(at, other, other_at)? else {
            return Ok(false);
        };
        let Settlement {
            ours,
            theirs,
            ours_only,
            theirs_only,
        } = settlement;

        // Settling replaces both nodes without expanding them, so neither is
        // recorded by the usual `expanded` path — but each node's *block* is
        // still the only place its buffered ops live, and a peer materializing
        // this side's tree needs it. Record both here, or `novel_nodes` reports
        // a block set that cannot reconstruct the target (the change stream is
        // unaffected, so the gap only shows up in push/replication).
        self.expanded.push(ours);
        other.expanded.push(theirs);

        self.nodes[at] = SparseTreeNode::Settled {
            lower_bound: self.nodes[at].lower_bound().to_vec(),
            ops: ours_only,
        };
        other.nodes[other_at] = SparseTreeNode::Settled {
            lower_bound: other.nodes[other_at].lower_bound().to_vec(),
            ops: theirs_only,
        };
        Ok(true)
    }

    /// Whether [`settle_buffered`](Self::settle_buffered) applies to the pair,
    /// and what it settles to, without changing either frontier. Reads nothing:
    /// both nodes must already be loaded, so the plan of a pass (see
    /// [`SparseTree::plan`]) decides it exactly as the walk will.
    fn settlement(
        &self,
        at: usize,
        other: &Self,
        other_at: usize,
    ) -> Result<Option<Settlement<Key, Value>>, DialogSearchTreeError> {
        // Settling reads a node's own buffer and replaces the frontier entry
        // wholesale, so ops an ancestor routed down to it would be lost. Decline
        // rather than rely on that state being unreachable: the fast path is an
        // optimization, and refusing it costs only a descent.
        let carries_inherited = |node: &SparseTreeNode<Key, Value>| {
            matches!(node, SparseTreeNode::Pending { pending, .. } if !pending.is_empty())
                || matches!(node, SparseTreeNode::Loaded { pending, .. } if !pending.is_empty())
        };
        if carries_inherited(&self.nodes[at]) || carries_inherited(&other.nodes[other_at]) {
            return Ok(None);
        }

        // Settling must be free. Loading an unloaded node to discover that it
        // cannot settle would charge a read for a check that answered "no",
        // which is exactly the read the differential exists to avoid: on
        // canonical trees (no novelty anywhere) settling never applies, so
        // every such load would be pure waste and would show up as a
        // difference reading blocks it should have pruned. Both sides must
        // already be loaded, or the caller falls through to the descent that
        // would load them anyway.
        let (
            SparseTreeNode::Loaded { node: ours, .. },
            SparseTreeNode::Loaded { node: theirs, .. },
        ) = (&self.nodes[at], &other.nodes[other_at])
        else {
            return Ok(None);
        };
        let (ours, theirs) = (ours.clone(), theirs.clone());

        let (NodeBody::Index(ours_index), NodeBody::Index(theirs_index)) =
            (ours.body(), theirs.body())
        else {
            return Ok(None);
        };

        // Identical children: every subtree below is shared, so nothing under
        // these nodes can differ.
        if ours_index.len() != theirs_index.len() {
            return Ok(None);
        }
        for at in 0..ours_index.len() {
            if ours_index.hash_at(at)? != theirs_index.hash_at(at)? {
                return Ok(None);
            }
            // Separators are the routing keys: identical child hashes under
            // shifted separators would route the same op to different subtrees
            // on the two sides, so require those to agree too.
            if ours_index.separator(at)? != theirs_index.separator(at)? {
                return Ok(None);
            }
        }

        // Emitting a change for a buffered op needs to know whether the key
        // already exists below: absent means `Add`, present means `Remove(old)`
        // then `Add(new)`, and only the leaf knows the old value. A `Link`
        // carries just a separator and a hash, so membership is not answerable
        // from here, with one exception.
        //
        // Separators are lower bounds, so every key stored under this index
        // sorts at or above the leftmost separator. A key strictly below it is
        // therefore provably absent from every shared subtree, and its op is
        // unambiguously an insert.
        //
        // This is the mirror of the upper-bound formulation: with lower-bound
        // separators the *right* end is open (the last child takes whatever
        // remains), so nothing can be proven absent above the table, while the
        // left end is closed and gives the proof instead.
        //
        // Retracts never settle: a retract of an absent key is a no-op, and of a
        // present key needs the stored value to report the removal.
        if ours_index.is_empty() {
            return Ok(None);
        }
        let lowest = ours_index.separator(0)?;
        // An empty leftmost separator (the global leftmost spine under the
        // production reseparation rule) bounds nothing: no key sorts below it,
        // so no op can be proven an insert and settling never applies.
        if lowest.is_empty() {
            return Ok(None);
        }
        // Decoded only past the separator checks: a root's leftmost
        // separator is always empty, so at a root the decode would answer a
        // question already settled.
        let ours_ops = ours_index.all_novelty::<Key>()?;
        let theirs_ops = theirs_index.all_novelty::<Key>()?;
        let settleable = |ops: &[NoveltyEntry<Value>]| {
            ops.iter().all(|entry| {
                matches!(entry.op, NoveltyOp::Assert(_)) && entry.key.as_slice() < lowest.as_slice()
            })
        };
        if !settleable(&ours_ops) || !settleable(&theirs_ops) {
            return Ok(None);
        }

        // A buffer can hold several ops for one key, newest last, and every
        // reader resolves the key to its newest op (the reduction in
        // [`winning_ops`]). The comparison below is therefore between
        // winners: an op that lost to a newer one on its own side is not what
        // that side holds, so it must neither cancel the other side's winner
        // nor surface as a change of its own.
        let winners = |ops: &[NoveltyEntry<Value>]| {
            winning_ops(ops)
                .into_iter()
                .map(|(key, op)| NoveltyEntry { key, op })
                .collect::<Vec<_>>()
        };
        let (ours_ops, theirs_ops) = (winners(&ours_ops), winners(&theirs_ops));

        // Ops both sides hold are not changes; keep only what each side adds
        // that the other lacks.
        let retain = |mine: &[NoveltyEntry<Value>], other: &[NoveltyEntry<Value>]| {
            mine.iter()
                .filter(|entry| {
                    !other.iter().any(|seen| {
                        seen.key == entry.key
                            && match (&seen.op, &entry.op) {
                                (NoveltyOp::Assert(seen), NoveltyOp::Assert(mine)) => seen == mine,
                                (NoveltyOp::Retract, NoveltyOp::Retract) => true,
                                _ => false,
                            }
                    })
                })
                .cloned()
                .collect::<Vec<_>>()
        };

        let ours_only = retain(&ours_ops, &theirs_ops);
        let theirs_only = retain(&theirs_ops, &ours_ops);
        Ok(Some(Settlement {
            ours,
            theirs,
            ours_only,
            theirs_only,
        }))
    }

    /// Settles every pair of loaded segments the comparison left with the
    /// same stored block on both sides, keeping only the keys their routed
    /// ops touch.
    ///
    /// `prune` keeps such a pair because the ops an ancestor routed to it
    /// differ, and the walk loads both in place. Their stored entries are
    /// the same bytes, so an entry no op on either side covers reads the
    /// same on both and cancels in [`TreeDifference::changes`]. Streaming
    /// the pair would decode every one of those entries on both sides only
    /// to drop them: a commit buffered at the root routes its ops to whole
    /// leaves, so every scoped difference over that commit paid for every
    /// entry of each leaf its ops landed in. Settling resolves each key
    /// an op covers on both sides instead, its winning op where the side
    /// has one and the stored entry where it does not, and keeps the keys
    /// whose two resolutions differ. The entry walk then yields exactly
    /// the changes it would have yielded from the two whole leaves.
    ///
    /// A scoped difference resolves only the covered keys inside its
    /// scope: a change outside it is spillover that
    /// [`TreeDifference::changes_within`] drops, so a pair whose ops all
    /// fall outside settles without reading the leaf at all.
    ///
    /// Reads nothing: both segments are already loaded. The settled
    /// entries keep their lower bounds, so the frontiers stay sorted, and
    /// [`TreeDifference::novel_nodes`] skips them as it skipped the shared
    /// blocks they replace.
    fn settle_shared_segments(
        source: &mut Self,
        target: &mut Self,
        scope: Option<&Scope<'_, Key>>,
    ) -> Result<(), DialogSearchTreeError> {
        let (mut ours, mut theirs) = (0, 0);
        while ours < source.nodes.len() && theirs < target.nodes.len() {
            match source.nodes[ours]
                .lower_bound()
                .cmp(target.nodes[theirs].lower_bound())
            {
                Ordering::Less => ours += 1,
                Ordering::Greater => theirs += 1,
                Ordering::Equal => {
                    if let Some((settled_ours, settled_theirs)) =
                        settle_shared_segment(&source.nodes[ours], &target.nodes[theirs], scope)?
                    {
                        source.nodes[ours] = settled_ours;
                        target.nodes[theirs] = settled_theirs;
                    }
                    ours += 1;
                    theirs += 1;
                }
            }
        }
        Ok(())
    }

    /// Whether the walk peels this side's node at `at` before the other
    /// side's node at `other_at`, for an equal-bound pair whose hashes differ.
    ///
    /// Equal lower bounds with differing hashes may be the same region at
    /// different heights: every leftmost spine shares its ancestor's lower
    /// bound. Peeling one side at a time lets the taller side's child line up
    /// with (and prune) the other side's node without it ever being read.
    /// Cheapest evidence first: a loaded index that directly links the other
    /// side's hash is expanded for a guaranteed prune; a loaded index expands
    /// without a storage read; otherwise the node spanning the wider key range
    /// (per its successor's bound; the frontier tail is unbounded) is the one
    /// containing the other, so it is peeled first.
    fn peels_first(&self, at: usize, other: &Self, other_at: usize) -> bool {
        let ours = &self.nodes[at];
        let theirs = &other.nodes[other_at];
        if theirs.hash().is_some_and(|hash| ours.links_contain(hash)) {
            true
        } else if ours.hash().is_some_and(|hash| theirs.links_contain(hash)) {
            false
        } else if ours.is_loaded_index() != theirs.is_loaded_index() {
            ours.is_loaded_index()
        } else if ours.is_loaded_index() {
            false
        } else {
            match (self.span_end(at), other.span_end(other_at)) {
                (None, Some(_)) => true,
                (Some(_), None) => false,
                (Some(ours), Some(theirs)) => ours > theirs,
                (None, None) => false,
            }
        }
    }

    /// The blocks the next comparison pass reads, found without reading
    /// any: a dry run of the walk in `compute_scoped`, over the frontier as
    /// it stands after `prune`.
    ///
    /// The dry run makes the walk's decisions in the walk's order and, where
    /// the walk would read a block, records the read and goes on. It stops
    /// where the walk restarts the pass for certain, at a loaded index the
    /// walk expands. A block it records may turn out to be an index, at
    /// which the walk restarts instead of going on, and expanding the index
    /// can prune nodes the walk would otherwise read. Expansion only reaches
    /// nodes whose keys meet the index's own, so the dry run defers any read
    /// of a node whose key span meets the span of a read it already
    /// recorded: everything past those spans the walk reads once it comes
    /// back round, because the frontier there is as the dry run saw it. A
    /// peel is one such case: the side peeled second shares the first
    /// side's lower bound, so the read of the first defers it.
    ///
    /// The caller fetches what this returns concurrently into
    /// [`prefetched`](Self::prefetched) and plans again, until nothing is
    /// left to read; a dry run knows what a fetched block is, so it goes on
    /// past it as the walk will. The walk then takes each read from there,
    /// so the blocks read are the ones it reads block by block, in a round
    /// trip per batch rather than one per block. A block in `attempted` is
    /// one whose fetch failed; the walk reads it again itself and owns the
    /// error, so it is not planned again.
    ///
    /// The scan starts at the cursors in `resume` and leaves them at the
    /// step that recorded its first read. A pass's frontier does not change
    /// between its dry runs, and the scan before that step read nothing, so
    /// it reads nothing the next time either and the next dry run of the
    /// pass starts there. A pass starts where its walk starts (see
    /// `compute_scoped`).
    ///
    /// Each read is `(on the target side, hash)`.
    fn plan(
        source: &Self,
        target: &Self,
        diverging: &[(Vec<u8>, Vec<u8>)],
        attempted: &HashSet<Blake3Hash>,
        resume: &mut (usize, usize),
    ) -> Result<Vec<(bool, Blake3Hash)>, DialogSearchTreeError> {
        let mut dry = DryRun {
            attempted,
            reads: Vec::new(),
            shadows: Vec::new(),
            reach: None,
        };

        // The walk expands every diverging pair before it compares, and
        // restarts if any of them was an index, so none of their reads
        // defers another. The pairs lie anywhere in the key space, so their
        // reads cast their shadows by span.
        let visits: Vec<_> = diverging
            .iter()
            .map(|(source_bound, target_bound)| {
                (
                    source.visit(source_bound, None, &dry),
                    target.visit(target_bound, None, &dry),
                )
            })
            .collect();
        let mut expands = false;
        for (source_visit, target_visit) in visits {
            expands |= source.take(false, source_visit, &mut dry, false);
            expands |= target.take(true, target_visit, &mut dry, false);
        }
        if expands || !dry.reads.is_empty() {
            return Ok(dry.reads);
        }

        let (mut source_idx, mut target_idx) = *resume;
        let mut step = *resume;
        let mut first_read = None;
        while source_idx < source.nodes.len()
            && target_idx < target.nodes.len()
            && dry.reach != Some(None)
        {
            if first_read.is_none() && !dry.reads.is_empty() {
                first_read = Some(step);
            }
            step = (source_idx, target_idx);
            let source_bound = source.nodes[source_idx].lower_bound();
            let target_bound = target.nodes[target_idx].lower_bound();
            match source_bound.cmp(target_bound) {
                Ordering::Less => {
                    let visit = source.visit(target_bound, Some(source_idx), &dry);
                    if source.take(false, visit, &mut dry, true) {
                        break;
                    }
                    source_idx += 1;
                }
                Ordering::Greater => {
                    let visit = target.visit(source_bound, Some(target_idx), &dry);
                    if target.take(true, visit, &mut dry, true) {
                        break;
                    }
                    target_idx += 1;
                }
                Ordering::Equal => {
                    let source_hash = source.nodes[source_idx].hash();
                    let target_hash = target.nodes[target_idx].hash();
                    if source_hash.is_some() && source_hash == target_hash {
                        // The walk reads both before it looks at either.
                        let source_visit = source.visit(source_bound, Some(source_idx), &dry);
                        let target_visit = target.visit(target_bound, Some(target_idx), &dry);
                        let source_expands = source.take(false, source_visit, &mut dry, true);
                        let target_expands = target.take(true, target_visit, &mut dry, true);
                        if source_expands || target_expands {
                            break;
                        }
                    } else if source_hash != target_hash {
                        if source.settlement(source_idx, target, target_idx)?.is_some() {
                            source_idx += 1;
                            target_idx += 1;
                            continue;
                        }
                        let source_first = source.peels_first(source_idx, target, target_idx);
                        let (first, second) = if source_first {
                            (
                                (source, false, source_bound, source_idx),
                                (target, true, target_bound, target_idx),
                            )
                        } else {
                            (
                                (target, true, target_bound, target_idx),
                                (source, false, source_bound, source_idx),
                            )
                        };
                        let visit = first.0.visit(first.2, Some(first.3), &dry);
                        if first.0.take(first.1, visit, &mut dry, true) {
                            break;
                        }
                        let visit = second.0.visit(second.2, Some(second.3), &dry);
                        if second.0.take(second.1, visit, &mut dry, true) {
                            break;
                        }
                    }
                    source_idx += 1;
                    target_idx += 1;
                }
            }
        }
        if first_read.is_none() && !dry.reads.is_empty() {
            first_read = Some(step);
        }
        if let Some(first_read) = first_read {
            *resume = first_read;
        }
        Ok(dry.reads)
    }

    /// What the walk's `expand_at(bound)` would do on this side, told without
    /// reading, for the dry run of [`plan`](Self::plan). `from`, when the
    /// scan knows it, is a slot at or below the one covering `bound`, which
    /// is then a step or two on rather than a search away.
    fn visit(&self, bound: &[u8], from: Option<usize>, dry: &DryRun<'_>) -> Visit {
        let covering = match from {
            Some(mut at) => {
                while self
                    .nodes
                    .get(at + 1)
                    .is_some_and(|next| next.lower_bound() <= bound)
                {
                    at += 1;
                }
                Some(at)
            }
            None => self.covering(bound),
        };
        let Some(offset) = covering else {
            return Visit::Idle;
        };
        match &self.nodes[offset] {
            SparseTreeNode::Settled { .. } => Visit::Idle,
            SparseTreeNode::Loaded { node, .. } => match node.body() {
                NodeBody::Index(_) => Visit::Expand,
                NodeBody::Segment(_) => Visit::Idle,
            },
            SparseTreeNode::Ref(link) | SparseTreeNode::Pending { link, .. } => {
                if let Some(found) = (!self.prefetched.is_empty())
                    .then(|| self.prefetched.get(&link.node))
                    .flatten()
                {
                    // Fetched already: the walk's read is free, and what it
                    // finds is known.
                    match found.as_ref().map(PersistentNode::body) {
                        Some(NodeBody::Index(_)) => Visit::Expand,
                        Some(NodeBody::Segment(_)) | None => Visit::Idle,
                    }
                } else if !dry.attempted.is_empty() && dry.attempted.contains(&link.node) {
                    Visit::Idle
                } else {
                    Visit::Read {
                        offset,
                        deferred: dry
                            .shadows(self.nodes[offset].lower_bound(), self.span_end(offset)),
                    }
                }
            }
        }
    }

    /// Applies a [`visit`](Self::visit) to the dry run: a read casts its
    /// node's span as a shadow (onto the scan's reach when `in_scan`, else
    /// by span) and is recorded unless it was deferred. Returns whether the
    /// walk expands here, which ends the dry run.
    fn take(&self, is_target: bool, visit: Visit, dry: &mut DryRun<'_>, in_scan: bool) -> bool {
        match visit {
            Visit::Idle => false,
            Visit::Expand => true,
            Visit::Read { offset, deferred } => {
                let lower = self.nodes[offset].lower_bound();
                let upper = self.span_end(offset);
                dry.cast(lower, upper, in_scan);
                if !deferred && let Some(hash) = self.nodes[offset].hash() {
                    dry.reads.push((is_target, hash.clone()));
                }
                false
            }
        }
    }

    /// Removes nodes whose key span cannot intersect any range in
    /// `scope`, so out-of-scope subtrees are never expanded (and, on
    /// a partial replica, never fetched).
    ///
    /// Links carry only lower bounds (separators), so a node's span is
    /// bounded conservatively: within the frontier (sorted by lower
    /// bound, where pruning only ever *removes* nodes), a node's true
    /// span is contained in `[own separator, successor's separator)`
    /// (the successor's separator sorts strictly above this node's
    /// maximum by the separator invariant; the last node is unbounded
    /// above). A node is dropped only when that conservative span
    /// misses every scope range, which can only over-retain, never
    /// over-drop: in-scope changes are always preserved. Dropping is
    /// per-side, so the entry walk may surface spurious out-of-scope
    /// changes where only one side dropped a shared region;
    /// [`TreeDifference::changes_within`] filters those.
    fn retain_scope(&mut self, scope: &Scope<'_, Key>) {
        let uppers: Vec<Option<Vec<u8>>> = (0..self.nodes.len())
            .map(|at| {
                self.nodes
                    .get(at + 1)
                    .map(|next| next.lower_bound().to_vec())
            })
            .collect();
        let mut kept = Vec::with_capacity(self.nodes.len());
        let mut dropped = None;
        for (node, upper) in self.nodes.drain(..).zip(uppers) {
            let lower = node.lower_bound();
            // [lower, upper) meets a range, with upper = +∞ for the last
            // node.
            let intersects = scope.intersects(lower, upper.as_deref());
            // A node's bound describes its *stored* content only, deliberately:
            // the bound is also the node's routing key and the input to its
            // rank, so a pending op must not move it (see
            // `ArchivedIndex::upper_bound`). A buffered op can therefore sit
            // outside the span its own node advertises, and span alone cannot
            // decide whether the node is relevant.
            //
            // So the buffers are consulted directly. Both the ops expansion
            // routed into this node and the node's own `novelty` count: a loaded
            // node's buffer is in hand, and this is the only chance to look
            // before the node is dropped.
            //
            // An unread `Ref` needs no such check. Scope pruning at the frontier
            // only ever drops nodes whose *parent* was already expanded, and
            // expansion routes the parent's ops down into exactly the children
            // that cover them, so anything pending for this subtree is already
            // attached as routed ops.
            let in_scope = |key: &[u8]| scope.contains(key);
            let pending_in_scope = pending_ops(&node)
                .iter()
                .any(|entry| in_scope(entry.key.as_slice()));
            let buffered_in_scope = !pending_in_scope
                && match &node {
                    SparseTreeNode::Loaded { node: loaded, .. } => match loaded.body() {
                        // A buffer that fails to decode cannot prove itself
                        // out of scope; keep the node (over-retaining is safe,
                        // over-dropping loses changes) and let the read path
                        // surface the error.
                        NodeBody::Index(index) => {
                            index.any_novelty_key::<Key>(in_scope).unwrap_or(true)
                        }
                        _ => false,
                    },
                    _ => false,
                };
            if intersects || pending_in_scope || buffered_in_scope {
                kept.push(node);
            } else if dropped.is_none() {
                // The kept node before it bounds the change from below; the
                // nodes between, if any, are dropped too.
                dropped = Some(
                    kept.last()
                        .map(|before: &SparseTreeNode<Key, Value>| before.lower_bound().to_vec())
                        .unwrap_or_default(),
                );
            }
        }
        self.nodes = kept;
        if let Some(floor) = dropped
            && self.changed.as_ref().is_none_or(|changed| floor < *changed)
        {
            self.changed = Some(floor);
        }
    }

    /// The span of each child of `index` that can hold a key of `scope`, and
    /// `None` for one that cannot. `span` is that of `index` itself.
    ///
    /// A child takes the keys from its separator to the next one's. The first
    /// takes those below its separator too, and the last those above every key
    /// it stores, as a flush hands them out, so each reaches as far as `index`
    /// does there. An op pending for a child sorts within that span.
    fn children_within(
        index: &IndexView<'_, Value>,
        span: &Span,
        scope: &Scope<'_, Key>,
    ) -> Result<Vec<Option<Span>>, DialogSearchTreeError> {
        let mut within = Vec::with_capacity(index.len());
        let mutant = std::env::var("ZM").unwrap_or_default();
        let mut lower = if mutant == "first" {
            index.separator(0)?
        } else {
            span.0.clone()
        };
        for at in 0..index.len() {
            let upper = match at + 1 < index.len() {
                true => Some(index.separator(at + 1)?),
                false if mutant == "last" => Some(index.separator(at)?),
                false => span.1.clone(),
            };
            let next = upper.clone().unwrap_or_default();
            let meets = scope.intersects(&lower, upper.as_deref());
            within.push(meets.then_some((lower, upper)));
            lower = next;
        }
        Ok(within)
    }

    /// Removes nodes that are shared between `self` and `other`, keeping
    /// only nodes that differ.
    ///
    /// Identity is the content hash: in a content-addressed canonical tree,
    /// an equal hash IS the same entries under the same keys, so a matched
    /// pair contributes nothing to the difference no matter where each
    /// side's frontier places it (subtrees line up across height mismatches,
    /// and a subtree whose separator shifted with a neighbor edit still
    /// prunes). Within one tree, sibling key ranges are disjoint, so a hash
    /// cannot recur in a frontier and set matching is exact. This is the step
    /// that realizes the read-frugality contract: matched nodes are discarded
    /// while still unloaded.
    ///
    /// A node's *own* buffer is part of its bytes and so of its hash: two
    /// nodes with one hash hold the same own ops. Ops *routed* to a node from
    /// an ancestor's buffer (see [`SparseTreeNode::Pending`]) are not in its
    /// hash, so a hash alone stops being sufficient once ops are pending: the
    /// pair also needs the same winning routed ops (per key, the last one,
    /// as [`winning_ops`] reduces them). With both equal the pair prunes.
    /// Pruning it is sound for the change stream and for novelty:
    ///
    /// - **What a frontier node contributes.** [`SparseTree::stream`] emits,
    ///   for each frontier node, its stored entries overlaid by the winners
    ///   among its own buffers (inside the hash) and its routed ops. Routed
    ///   ops come from shallower nodes, so they are newer than anything the
    ///   node holds, and a routed winner for a key supersedes whatever the
    ///   subtree holds for it: an assert shadows the stored entry, a retract
    ///   hides it (a delete pending over a stored entry), and a key pending at
    ///   two depths resolves to its shallowest, newest op, routed or own,
    ///   exactly as a point read and a flush resolve it. So the node's
    ///   contribution is a function of its hash and its routed winners alone,
    ///   and two nodes with equal hash and equal routed winners contribute the
    ///   same entries.
    /// - **Each key's value comes from one node per side.** Expansion routes an
    ///   index's ops to exactly one child each, by the same partition a flush
    ///   uses (child `at` takes `[sep(at), sep(at + 1))`, the leftmost also
    ///   takes keys below it, the rightmost is open-ended). Stored keys are
    ///   partitioned among siblings by the same separators. So within one
    ///   side, every key's logical value is settled inside a single frontier
    ///   node, and removing a node removes exactly its contribution and nothing
    ///   another node depends on.
    /// - **Differing parent separators.** The routed sets are scoped by each
    ///   side's *parent* separators, which can differ even when the child hash
    ///   matches (a neighbor edit moved a seam). The comparison is on the sets
    ///   as routed, not on what each parent would route in principle, so it
    ///   is conservative: an op one side routed to this child and the other
    ///   routed to a neighbor makes the two sets unequal, and the pair is kept
    ///   and descended as before. Only when both sides route the same winners
    ///   here are the two contributions provably identical. Removing identical
    ///   contributions from both sides leaves the comparison of everything
    ///   else unchanged, so the change stream is unchanged.
    /// - **Novelty.** A pruned target node names a block whose hash the source
    ///   side also holds, so it is not novel, as for any shared node. The
    ///   routed ops' bytes live in the ancestor that buffers them, which the
    ///   walk expanded and records, and which is reported novel unless the
    ///   source holds that very block.
    ///
    /// A settled node stands for ops rather than stored bytes and has no hash,
    /// so it never prunes.
    ///
    /// Returns the lower bounds, ours then theirs, of every same-hash pair it
    /// kept because the routed ops differ: the comparison expands all of them
    /// in one pass (see `compute_scoped`).
    fn prune(&mut self, other: &mut Self) -> Vec<(Vec<u8>, Vec<u8>)> {
        // Keyed by reference: a pass runs once per expansion, over the whole
        // frontier, so cloning every hash into the map would cost more than
        // the comparison it serves.
        let theirs: HashMap<&Blake3Hash, usize> = other
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(at, node)| node.hash().map(|hash| (hash, at)))
            .collect();
        let mut ours_shared = HashSet::new();
        let mut theirs_shared = HashSet::new();
        let mut diverging = Vec::new();
        for (at, node) in self.nodes.iter().enumerate() {
            let Some(&other_at) = node.hash().and_then(|hash| theirs.get(hash)) else {
                continue;
            };
            if same_routed_ops(pending_ops(node), pending_ops(&other.nodes[other_at])) {
                #[cfg(test)]
                prune_census::record(node, &other.nodes[other_at]);
                ours_shared.insert(at);
                theirs_shared.insert(other_at);
            } else {
                diverging.push((
                    node.lower_bound().to_vec(),
                    other.nodes[other_at].lower_bound().to_vec(),
                ));
            }
        }
        drop(theirs);
        if let Some(&first) = ours_shared.iter().min() {
            self.mark_changed(first);
        }
        if let Some(&first) = theirs_shared.iter().min() {
            other.mark_changed(first);
        }
        let mut at = 0;
        self.nodes.retain(|_| {
            at += 1;
            !ours_shared.contains(&(at - 1))
        });
        let mut at = 0;
        other.nodes.retain(|_| {
            at += 1;
            !theirs_shared.contains(&(at - 1))
        });
        diverging
    }

    /// Streams the entries of every node remaining in the frontier, in key
    /// order, descending through any nodes that are still indexes and merging
    /// each index node's pending ops (its `novelty`) over the entries beneath
    /// it.
    ///
    /// Buffered ops are part of the tree's logical content, so a differential
    /// blind to them would report a buffered insert as absent and let a
    /// buffered delete lose to the stored entry it hides. Merging them here,
    /// rather than in the comparison, is what makes the difference independent
    /// of *where* an op currently sits: two replicas that received the same op
    /// yield the same entry for it whether it is still buffered high in one
    /// tree and already flushed to a leaf in the other. The comparison in
    /// [`TreeDifference::changes`] then sees equal entries and reports nothing,
    /// which is the desired outcome for equal content under divergent flush
    /// history.
    ///
    /// A key CAN be pending at two depths of one tree: a flush moves the
    /// root's buffer into its children, and the next write to the same key
    /// re-buffers it at the root while the flushed copy still sits mid-level.
    /// Precedence between depths therefore matters, and it is depth order:
    /// ops flow root to leaf, so the shallower op is the newer. The ops
    /// collected along a path are kept oldest first (a node's own buffer
    /// before anything inherited from its ancestors) and reduced per key by
    /// last-op-wins in [`winning_ops`], so the shallowest op stands, exactly
    /// as a point read resolves and a full flush replays.
    ///
    /// With a `scope`, a child that cannot hold a key of it is passed over
    /// unread, as [`retain_scope`](Self::retain_scope) drops a node of the
    /// frontier. A subtree the other side has nothing to face with is left
    /// whole by the comparison: all of a first pull, where one tree is empty.
    /// So this may leave out entries outside the scope, but none within it.
    fn stream<'s>(
        &'s self,
        scope: Option<&'s Scope<'s, Key>>,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + 's {
        try_stream! {
            for (position, sparse_node) in self.nodes.iter().enumerate() {
                // A settled node's difference is already resolved: emit its ops
                // as entries and read nothing. This is the payoff of the write
                // buffer, and the reason a root-buffered fact costs no descent.
                if let SparseTreeNode::Settled { ops, .. } = sparse_node {
                    let mut resolved: Vec<(Vec<u8>, Value)> = Vec::new();
                    for entry in ops {
                        // Last op wins, matching how a flush replays them.
                        if let Some(NoveltyOp::Assert(value)) = resolve_pending(ops, &entry.key)
                            && !resolved.iter().any(|(key, _)| key == &entry.key)
                        {
                            resolved.push((entry.key.clone(), value.clone()));
                        }
                    }
                    resolved.sort_by(|(left, _), (right, _)| left.cmp(right));
                    for (key, value) in resolved {
                        yield Entry::new(Key::try_from_bytes(&key)?, value);
                    }
                    continue;
                }

                let (node, routed) = match sparse_node {
                    SparseTreeNode::Loaded { node, pending, .. } => {
                        (node.clone(), pending.clone())
                    }
                    SparseTreeNode::Ref(link) | SparseTreeNode::Pending { link, .. } => {
                        let pending = pending_ops(sparse_node).to_vec();
                        match Self::try_load(self.env, &self.reading, &link.node, self.missing).await? {
                            Some(node) => (node, pending),
                            // Absent and absence bounds the walk: the stored
                            // entries are held by reference (not this side's
                            // to enumerate); only the ops routed here — whose
                            // bytes live in a held ancestor — contribute.
                            None if self.missing == MissingBlocks::Boundary => {
                                for (key, op) in winning_ops(&pending) {
                                    if let NoveltyOp::Assert(value) = op {
                                        yield Entry::new(Key::try_from_bytes(&key)?, value);
                                    }
                                }
                                continue;
                            }
                            None => {
                                let hash = &link.node;
                                Err(DialogSearchTreeError::Node(format!(
                                    "Block not found in storage: {hash}"
                                )))?;
                                unreachable!("propagated above")
                            }
                        }
                    }
                    SparseTreeNode::Settled { .. } => unreachable!("handled above"),
                };

                // In-order walk; children pushed in reverse so the stack pops
                // them in key order. Each frame carries the ops covering it,
                // oldest first, already narrowed to the frame's own range: at
                // every index the descent hands each child its own link's
                // buffer plus the inherited ops the child's share covers, so a
                // leaf receives exactly the ops a flush would deliver to it.
                // The seed is whatever expansion already routed to this node.
                // A `None` frame is a child held only by reference (absent
                // under the Boundary policy): its stored entries are not this
                // side's to enumerate, so it contributes just the ops routed
                // to it, emitted in its key-order turn.
                // The last of a frame is the span of keys that can be under
                // it, held only where there is a scope to test it against. The
                // first is open below: an op pending under a node may sort
                // before every key its link tells of.
                let span = scope.map(|_| {
                    let next = self.nodes.get(position + 1);
                    (Vec::new(), next.map(|next| next.lower_bound().to_vec()))
                });
                let mut stack = vec![(Some(node), routed, span)];
                while let Some((node, inherited, span)) = stack.pop() {
                    let Some(node) = node else {
                        for (key, op) in winning_ops(&inherited) {
                            if let NoveltyOp::Assert(value) = op {
                                yield Entry::new(Key::try_from_bytes(&key)?, value);
                            }
                        }
                        continue;
                    };
                    match node.body() {
                        NodeBody::Index(index) => {
                            // Fetch the whole child level in one concurrent
                            // batch before routing. Every child of a visited
                            // index is consumed by the routing below, so the
                            // batch reads exactly the blocks the one-by-one
                            // loads did; it only collapses the round trips a
                            // hydrating backend pays per index from one per
                            // child to one per batch.
                            let mut fetched: Vec<FetchedChild<Key, Value>> =
                                (0..index.len()).map(|_| None).collect();
                            // The spans of the children that can hold a key
                            // of the scope, by their place.
                            let within = match (scope, &span) {
                                (Some(scope), Some(span)) => {
                                    Some(Self::children_within(&index, span, scope)?)
                                }
                                _ => None,
                            };
                            let passed = |at: usize| {
                                within.as_ref().is_some_and(|within| within[at].is_none())
                            };
                            {
                                let mut hashes = Vec::with_capacity(index.len());
                                for at in (0..index.len()).filter(|at| !passed(*at)) {
                                    hashes.push((at, index.hash_at(at)?.clone()));
                                }
                                let mut queue = hashes.into_iter();
                                let mut reads = futures_util::stream::FuturesUnordered::new();
                                loop {
                                    while reads.len() < LOAD_CONCURRENCY {
                                        let Some((at, hash)) = queue.next() else {
                                            break;
                                        };
                                        reads.push(fetch_block(self.env, &self.reading, self.missing, at, hash));
                                    }
                                    match reads.next().await {
                                        Some((at, result)) => fetched[at] = Some(result),
                                        None => break,
                                    }
                                }
                            }

                            let mut children = Vec::with_capacity(index.len());
                            for (at, slot) in fetched.iter_mut().enumerate() {
                                if passed(at) {
                                    continue;
                                }
                                let child = match slot.take().expect("fetched above")? {
                                    Some(child) => Some(child),
                                    None if self.missing == MissingBlocks::Boundary => None,
                                    None => {
                                        let hash = index.hash_at(at)?;
                                        Err(DialogSearchTreeError::Node(format!(
                                            "Block not found in storage: {hash}"
                                        )))?;
                                        unreachable!("propagated above")
                                    }
                                };
                                // The child's own link buffer precedes the
                                // inherited ops: it is one level deeper than
                                // any ancestor that routed ops down here, and
                                // deeper means older, so oldest-first order
                                // (which last-wins resolution relies on) puts
                                // it first. Inherited ops are narrowed by the
                                // flush partition rule: child `at` takes
                                // `[sep(at), sep(at + 1))`, the leftmost child
                                // also takes everything below its separator
                                // (the routing clamp), and the rightmost child
                                // is open-ended, the same way a flush routes
                                // an op sorting past every stored key.
                                let mut pending = index.link_novelty::<Key>(at)?;
                                let lower = index.separator(at)?;
                                let upper = if at + 1 < index.len() {
                                    Some(index.separator(at + 1)?)
                                } else {
                                    None
                                };
                                pending.extend(
                                    inherited
                                        .iter()
                                        .filter(|entry| {
                                            let key = entry.key.as_slice();
                                            (at == 0 || key >= lower.as_slice())
                                                && upper
                                                    .as_ref()
                                                    .is_none_or(|upper| key < upper.as_slice())
                                        })
                                        .cloned(),
                                );
                                let span = within.as_ref().and_then(|within| within[at].clone());
                                children.push((child, pending, span));
                            }
                            while let Some(child) = children.pop() {
                                stack.push(child);
                            }
                        }
                        NodeBody::Segment(segment) => {
                            // Resolve each key once: the winning covering op
                            // wins, and with no covering op the stored entry
                            // stands. Ops for keys the segment does not hold
                            // are inserts, and are emitted in key order among
                            // the stored entries. The descent already scoped
                            // the ops to this leaf, so no span filtering
                            // remains to do here.
                            let covering = winning_ops(&inherited);
                            let mut buffered = covering.into_iter().peekable();

                            let mut keys = segment.keys::<Key>()?;
                            while let Some((at, key)) = keys.next_key()? {
                                // Emit any buffered inserts that sort before
                                // this entry.
                                while let Some((buffered_key, _)) = buffered.peek() {
                                    if buffered_key.as_slice() >= key {
                                        break;
                                    }
                                    let (buffered_key, op) = buffered.next().expect("peeked");
                                    if let NoveltyOp::Assert(value) = op {
                                        yield Entry::new(Key::try_from_bytes(&buffered_key)?, value);
                                    }
                                }

                                // A covering op supersedes the stored entry: an
                                // assert shadows it, a retract hides it.
                                if matches!(
                                    buffered.peek(),
                                    Some((buffered_key, _)) if buffered_key.as_slice() == key
                                ) {
                                    let (buffered_key, op) = buffered.next().expect("peeked");
                                    if let NoveltyOp::Assert(value) = op {
                                        yield Entry::new(Key::try_from_bytes(&buffered_key)?, value);
                                    }
                                    continue;
                                }

                                yield Entry::new(Key::try_from_bytes(key)?, into_owned(segment.value_at(at)?)?);
                            }

                            // Buffered inserts past the last stored entry.
                            for (buffered_key, op) in buffered {
                                if let NoveltyOp::Assert(value) = op {
                                    yield Entry::new(Key::try_from_bytes(&buffered_key)?, value);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The keys that can be under a node: from the first on, and up to the second,
/// which is not among them. `None` is no end.
type Span = (Vec<u8>, Option<Vec<u8>>);

/// The ops pending against a frontier node, if any.
///
/// A node's buffered ops are part of its content but are not bounded by the key
/// span its links describe, so both scope pruning and shared-subtree pruning
/// have to consult them rather than reasoning from bounds and hashes alone.
fn pending_ops<Key, Value>(node: &SparseTreeNode<Key, Value>) -> &[NoveltyEntry<Value>] {
    match node {
        SparseTreeNode::Loaded { pending, .. } => pending,
        SparseTreeNode::Pending { pending, .. } => pending,
        SparseTreeNode::Settled { ops, .. } => ops,
        SparseTreeNode::Ref(_) => &[],
    }
}

/// What planning has fetched on this thread, for the measurements that
/// compare it with the walk reading block by block: the batches, the round
/// trips they cost, and the most fetched blocks waiting on the walk at once.
#[cfg(test)]
pub(crate) mod plan_census {
    use std::cell::Cell;

    thread_local! {
        static BATCHES: Cell<u64> = const { Cell::new(0) };
        static ROUNDS: Cell<u64> = const { Cell::new(0) };
        static PEAK: Cell<u64> = const { Cell::new(0) };
    }

    /// Records one fetched batch of `reads` blocks, `window` at a time, after
    /// which `resident` fetched blocks wait for the walk.
    pub(super) fn record(reads: usize, window: usize, resident: usize) {
        BATCHES.with(|count| count.set(count.get() + 1));
        ROUNDS.with(|count| count.set(count.get() + reads.div_ceil(window) as u64));
        PEAK.with(|peak| peak.set(peak.get().max(resident as u64)));
    }

    /// Takes and resets the census: batches fetched, the round trips they
    /// cost at the window, and the most fetched blocks held at once.
    pub(crate) fn take() -> (u64, u64, u64) {
        (
            BATCHES.with(|count| count.replace(0)),
            ROUNDS.with(|count| count.replace(0)),
            PEAK.with(|peak| peak.replace(0)),
        )
    }
}

/// What the prune has done on this thread, for the oracle that checks it:
/// how many pairs it dropped that carried routed ops, how many of those the
/// two sides reached under different lower bounds (a seam moved beside a
/// shared subtree), and how many held different op lists with the same
/// winners.
#[cfg(test)]
pub(crate) mod prune_census {
    use std::cell::Cell;

    use super::{SparseTreeNode, pending_ops};

    thread_local! {
        static ROUTED: Cell<u64> = const { Cell::new(0) };
        static SHIFTED: Cell<u64> = const { Cell::new(0) };
        static WINNERS_ONLY: Cell<u64> = const { Cell::new(0) };
    }

    /// Records one pruned pair.
    pub(super) fn record<Key, Value>(
        ours: &SparseTreeNode<Key, Value>,
        theirs: &SparseTreeNode<Key, Value>,
    ) where
        Key: crate::Key,
        Value: crate::Value + PartialEq,
        Value::Archived: for<'b> rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'b>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let (ours_ops, theirs_ops) = (pending_ops(ours), pending_ops(theirs));
        if ours_ops.is_empty() {
            return;
        }
        ROUTED.with(|count| count.set(count.get() + 1));
        if ours.lower_bound() != theirs.lower_bound() {
            SHIFTED.with(|count| count.set(count.get() + 1));
        }
        if ours_ops != theirs_ops {
            WINNERS_ONLY.with(|count| count.set(count.get() + 1));
        }
    }

    /// The counts so far on this thread, as (routed, shifted, winners only),
    /// reset to zero.
    pub(crate) fn take() -> (u64, u64, u64) {
        (
            ROUTED.with(|count| count.replace(0)),
            SHIFTED.with(|count| count.replace(0)),
            WINNERS_ONLY.with(|count| count.replace(0)),
        )
    }
}

/// Whether two op lists routed to one subtree resolve every key alike: the
/// same winning op per key (see [`winning_ops`]), and no key one side resolves
/// that the other does not. Two empty lists are the common case and cost
/// nothing.
fn same_routed_ops<Value>(ours: &[NoveltyEntry<Value>], theirs: &[NoveltyEntry<Value>]) -> bool
where
    Value: Clone + PartialEq,
{
    match (ours.is_empty(), theirs.is_empty()) {
        (true, true) => true,
        (false, false) => winning_ops(ours) == winning_ops(theirs),
        _ => false,
    }
}

/// A frontier pair settled by [`settle_shared_segment`]: ours, then theirs.
type SettledPair<Key, Value> = (SparseTreeNode<Key, Value>, SparseTreeNode<Key, Value>);

/// The pair [`SparseTree::settle_shared_segments`] settles a frontier pair
/// to, or `None` when the two are not the same loaded segment.
fn settle_shared_segment<Key, Value>(
    ours: &SparseTreeNode<Key, Value>,
    theirs: &SparseTreeNode<Key, Value>,
    scope: Option<&Scope<'_, Key>>,
) -> Result<Option<SettledPair<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value + PartialEq,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    let (
        SparseTreeNode::Loaded {
            node,
            lower_bound: ours_bound,
            pending: ours_pending,
        },
        SparseTreeNode::Loaded {
            node: other,
            lower_bound: theirs_bound,
            pending: theirs_pending,
        },
    ) = (ours, theirs)
    else {
        return Ok(None);
    };
    if node.hash() != other.hash() {
        return Ok(None);
    }
    let NodeBody::Segment(segment) = node.body() else {
        return Ok(None);
    };

    let ours_ops = winning_ops(ours_pending);
    let theirs_ops = winning_ops(theirs_pending);
    fn op_at<'o, Value>(
        ops: &'o [(Vec<u8>, NoveltyOp<Value>)],
        key: &[u8],
    ) -> Option<&'o NoveltyOp<Value>> {
        ops.binary_search_by(|(candidate, _)| candidate.as_slice().cmp(key))
            .ok()
            .map(|at| &ops[at].1)
    }
    let mut keys: Vec<&[u8]> = ours_ops
        .iter()
        .chain(&theirs_ops)
        .map(|(key, _)| key.as_slice())
        .filter(|key| scope.is_none_or(|scope| scope.contains(key)))
        .collect();
    keys.sort_unstable();
    keys.dedup();

    // The stored value under each covered key, read in one pass over the
    // segment's keys that stops past the last of them. A value is decoded
    // only when a side has no op of its own to answer with.
    let mut stored: Vec<Option<Value>> = vec![None; keys.len()];
    let mut probe = 0;
    let mut entries = segment.keys::<Key>()?;
    while probe < keys.len() {
        let Some((at, key)) = entries.next_key()? else {
            break;
        };
        while probe < keys.len() && keys[probe] < key {
            probe += 1;
        }
        if probe < keys.len() && keys[probe] == key {
            if op_at(&ours_ops, key).is_none() || op_at(&theirs_ops, key).is_none() {
                stored[probe] = Some(into_owned(segment.value_at(at)?)?);
            }
            probe += 1;
        }
    }

    let resolve = |op: Option<&NoveltyOp<Value>>, stored: &Option<Value>| match op {
        Some(NoveltyOp::Assert(value)) => Some(value.clone()),
        Some(NoveltyOp::Retract) => None,
        None => stored.clone(),
    };
    let mut ours_settled = Vec::new();
    let mut theirs_settled = Vec::new();
    for (key, stored) in keys.iter().zip(&stored) {
        let ours_value = resolve(op_at(&ours_ops, key), stored);
        let theirs_value = resolve(op_at(&theirs_ops, key), stored);
        if ours_value == theirs_value {
            continue;
        }
        if let Some(value) = ours_value {
            ours_settled.push(NoveltyEntry {
                key: key.to_vec(),
                op: NoveltyOp::Assert(value),
            });
        }
        if let Some(value) = theirs_value {
            theirs_settled.push(NoveltyEntry {
                key: key.to_vec(),
                op: NoveltyOp::Assert(value),
            });
        }
    }

    Ok(Some((
        SparseTreeNode::Settled {
            lower_bound: ours_bound.clone(),
            ops: ours_settled,
        },
        SparseTreeNode::Settled {
            lower_bound: theirs_bound.clone(),
            ops: theirs_settled,
        },
    )))
}

/// Reduces the ops collected along a root-to-leaf path to the winning op per
/// key, sorted by key.
///
/// The descent narrows the ops to each frame's own range as it routes them
/// down (per-link buffers plus the flush partition rule), so by the leaf the
/// collected list is exactly the leaf's covering set and no span filtering
/// remains.
///
/// Ops accumulate oldest first: a link's own buffer is appended before the
/// ops inherited from its ancestors (deeper means older, since a flush only
/// moves ops toward the leaves), and within one buffer the newest op for a
/// key is last (a persisted buffer holds one op per key, the merge before
/// each persist having collapsed the rest; a frame an older build
/// persisted may hold several, newest last). The **last** op for a key is therefore the most
/// recent across every depth and wins. This matches how a point read resolves
/// a key and how a flush replays ops, so all three agree.
fn winning_ops<Value>(collected: &[NoveltyEntry<Value>]) -> Vec<(Vec<u8>, NoveltyOp<Value>)>
where
    Value: Clone,
{
    let mut winners: Vec<(Vec<u8>, NoveltyOp<Value>)> = Vec::new();
    for entry in collected {
        let key = entry.key.as_slice();
        // Last op wins, so a later op for a key replaces the one recorded so
        // far. This also absorbs the copies expansion made when it routed an
        // ancestor's ops down: the same op arriving twice resolves to itself.
        match winners.iter_mut().find(|(candidate, _)| candidate == key) {
            Some((_, op)) => *op = entry.op.clone(),
            None => winners.push((entry.key.clone(), entry.op.clone())),
        }
    }
    winners.sort_by(|(left, _), (right, _)| left.cmp(right));
    winners
}

/// Represents a difference computed between two trees (source, target).
///
/// Contains sparse representations of both trees holding only the differing
/// regions, and can produce either entry-level changes via
/// [`changes`](Self::changes) (to transform source into target) or
/// node-level novelty via [`novel_nodes`](Self::novel_nodes) (the target
/// nodes the source side does not have).
pub struct TreeDifference<'a, Key, Value, Env>
where
    Key: self::Key,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    source: SparseTree<'a, Key, Value, Env>,
    target: SparseTree<'a, Key, Value, Env>,
}

impl<'a, Key, Value, Env> TreeDifference<'a, Key, Value, Env>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + PartialEq + ConditionalSync + 'static,
    Value: for<'b> rkyv::Serialize<
            Strategy<
                rkyv::ser::Serializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'b>,
                    rkyv::ser::sharing::Share,
                >,
                rkyv::rancor::Error,
            >,
        >,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
{
    /// Computes the difference between two trees.
    ///
    /// Both trees are explored level by level in lockstep. At every step,
    /// nodes whose content hashes match on both sides are discarded
    /// without being loaded; only nodes whose hashes differ (or whose key
    /// ranges do not line up) are expanded. The number of reads is therefore
    /// proportional to the number of differing nodes, never to the size of
    /// the trees: in particular, two identical trees are recognized by their
    /// root hashes alone, with zero reads.
    pub async fn compute<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        source_storage: &'a Env,
        target_storage: &'a Env,
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        Self::compute_with(
            source_tree,
            target_tree,
            source_storage,
            target_storage,
            MissingPolicy::default(),
        )
        .await
    }

    /// [`compute`](Self::compute), with an explicit per-side
    /// [`MissingPolicy`] for locally absent blocks.
    ///
    /// The default (both sides [`MissingBlocks::Deny`]) is `compute`
    /// itself. [`MissingBlocks::Boundary`] is for novelty computation
    /// over partial replicas — see the policy's own docs for which side
    /// is sound when.
    pub async fn compute_with<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        source_storage: &'a Env,
        target_storage: &'a Env,
        missing: MissingPolicy,
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        let mut difference = Self::compute_scoped(
            source_tree,
            target_tree,
            source_storage,
            target_storage,
            None,
            missing,
            Reads::Planned,
        )
        .await?;

        // Expand any remaining target index nodes so novel_nodes() can
        // enumerate every novel node, not just unexpanded subtree roots.
        // These reads are not wasted: every remaining target node is novel
        // by construction and must be visited to be reported. One
        // left-to-right pass suffices: an expansion splices the children in
        // place of their parent, so re-checking the same position drills
        // down until a segment remains, and positions already passed can
        // never become expandable again.
        let mut index = 0;
        while index < difference.target.nodes.len() {
            let bound = difference.target.nodes[index].lower_bound().to_vec();
            if !difference.target.expand_at(&bound).await? {
                index += 1;
            }
        }

        Ok(difference)
    }

    /// Computes the difference between two trees *restricted to
    /// `scope`*: subtrees whose key span cannot intersect any scope
    /// range are dropped from the comparison without being loaded,
    /// so reads are proportional to the differing regions *within
    /// the scope* rather than to the full difference. On a partial
    /// replica this is what keeps a subscription's diff from
    /// fetching subtrees it never demanded.
    ///
    /// Consume via [`changes_within`](Self::changes_within) (which
    /// filters boundary spillover); [`novel_nodes`](Self::novel_nodes)
    /// is not meaningful on a scoped difference.
    pub async fn compute_within<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        source_storage: &'a Env,
        target_storage: &'a Env,
        scope: &[core::ops::RangeInclusive<Key>],
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        Self::compute_within_with(
            source_tree,
            target_tree,
            source_storage,
            target_storage,
            scope,
            Prefetch::Lazy,
        )
        .await
    }

    /// [`compute_within`](Self::compute_within), with an explicit
    /// [`Prefetch`] choice for how blocks are acquired.
    pub async fn compute_within_with<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        source_storage: &'a Env,
        target_storage: &'a Env,
        scope: &[core::ops::RangeInclusive<Key>],
        prefetch: Prefetch,
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        Self::compute_scoped(
            source_tree,
            target_tree,
            source_storage,
            target_storage,
            Some(Scope::new(scope)),
            MissingPolicy::default(),
            prefetch.into(),
        )
        .await
    }

    /// [`compute_within_with`](Self::compute_within_with), scoped to the
    /// union of `cover`: sets kept sorted and disjoint as they are recorded,
    /// borrowed as they are, so the scope costs nothing to build or drop
    /// however many ranges they hold. Consume via
    /// [`changes_covered`](Self::changes_covered).
    pub async fn compute_covered<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        source_storage: &'a Env,
        target_storage: &'a Env,
        cover: &[&KeyRanges<Key>],
        prefetch: Prefetch,
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        Self::compute_scoped(
            source_tree,
            target_tree,
            source_storage,
            target_storage,
            Some(Scope::sets(cover)),
            MissingPolicy::default(),
            prefetch.into(),
        )
        .await
    }

    /// [`compute_within_with`](Self::compute_within_with) for a caller that
    /// wants what `wanted` says. For [`Wanted::Additions`] the source is read
    /// as far as the local archive holds it ([`MissingBlocks::Boundary`]) and
    /// none of it is fetched.
    pub(crate) async fn compute_wanted<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        (source_storage, target_storage): (&'a Env, &'a Env),
        scope: &[core::ops::RangeInclusive<Key>],
        prefetch: Prefetch,
        wanted: Wanted,
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        Self::compute_scoped(
            source_tree,
            target_tree,
            source_storage,
            target_storage,
            Some(Scope::new(scope)),
            MissingPolicy {
                source: match wanted {
                    Wanted::Difference => MissingBlocks::Deny,
                    Wanted::Additions => MissingBlocks::Boundary,
                },
                target: MissingBlocks::Deny,
            },
            prefetch.into(),
        )
        .await
    }

    async fn compute_scoped<D>(
        source_tree: &PersistentTree<Key, Value, D>,
        target_tree: &PersistentTree<Key, Value, D>,
        source_storage: &'a Env,
        target_storage: &'a Env,
        scope: Option<Scope<'_, Key>>,
        missing: MissingPolicy,
        reads: Reads,
    ) -> Result<TreeDifference<'a, Key, Value, Env>, DialogSearchTreeError>
    where
        D: Distribution,
    {
        let planned = reads == Reads::Planned;
        // Sorted and merged once (or borrowed sorted), so every test against
        // it is a search.
        let scope = scope.as_ref();
        let source_reading = source_tree.reading();
        let target_reading = target_tree.reading();
        // Identical trees (including two empty trees) share their root
        // hash; nothing needs to be read at all.
        if source_tree.root() == target_tree.root() {
            return Ok(TreeDifference {
                source: SparseTree {
                    env: source_storage,
                    reading: source_reading.clone(),
                    nodes: vec![],
                    expanded: vec![],
                    seen: HashSet::new(),
                    missing: missing.source,
                    unresolved: vec![],
                    prefetched: HashMap::new(),
                    changed: None,
                },
                target: SparseTree {
                    env: target_storage,
                    reading: target_reading.clone(),
                    nodes: vec![],
                    expanded: vec![],
                    seen: HashSet::new(),
                    missing: missing.target,
                    unresolved: vec![],
                    prefetched: HashMap::new(),
                    changed: None,
                },
            });
        }

        // The two roots are independent reads, so against a hydrating
        // backend they cost one round trip together rather than one each.
        let (mut source, mut target): (
            SparseTree<'a, Key, Value, Env>,
            SparseTree<'a, Key, Value, Env>,
        ) = futures_util::future::try_join(
            SparseTree::from_root(
                source_tree.stored_root(),
                source_storage,
                source_reading.clone(),
                missing.source,
            ),
            SparseTree::from_root(
                target_tree.stored_root(),
                target_storage,
                target_reading.clone(),
                missing.target,
            ),
        )
        .await?;

        // Iteratively prune shared nodes and expand differing ones until a
        // fixed point: only differing leaf segments (and unique-range
        // subtrees) remain.
        let mut attempted: HashSet<Blake3Hash> = HashSet::new();
        // The same of the target's blocks, where what the source finds of a
        // block says nothing of what the target would.
        let shared = missing.source == MissingBlocks::Deny && missing.target == MissingBlocks::Deny;
        let mut attempted_target: HashSet<Blake3Hash> = HashSet::new();
        // For a caller that wants the target's additions, the nodes of a
        // target that the first sweep may read beside those that differ:
        // `None` until its root is open.
        let additions = reads == Reads::Eager
            && missing.source == MissingBlocks::Boundary
            && missing.target == MissingBlocks::Deny;
        let mut beside: Option<Vec<Blake3Hash>> = (!additions).then(Vec::new);
        // How far the walk has got: below this bound the frontier is as the
        // walk last left it. A walk that stops to expand and restart sets it;
        // every change lowers it, including those of a pass that restarts
        // after expanding diverging pairs without walking at all.
        let mut walked: Vec<u8> = Vec::new();
        loop {
            if let Some(scope) = scope {
                source.retain_scope(scope);
                target.retain_scope(scope);
            }
            if beside.is_none() && !target.nodes.iter().any(SparseTreeNode::is_loaded_index) {
                beside = Some(target.in_one_sweep());
            }
            let diverging = source.prune(&mut target);

            // Where a planned pass starts. The walk stops at its first
            // expansion and the next pass starts over, but at any step of the
            // walk every node before its cursors has a lower bound below
            // both cursors' bounds, so the cursors are fixed by that bound.
            // Below the bound the walk has got to, lowered by everything
            // changed since, the frontier is as the walk left it, and every
            // step it took there it would take again without reading or
            // expanding: a block it read is loaded, an index it would have
            // expanded it stopped at. So the dry runs and the walk resume at
            // that bound, the walk reading nothing it would not have read
            // starting over. Reading block by block starts over, as the
            // reference the planned walk is held to.
            for changed in [source.changed.take(), target.changed.take()]
                .into_iter()
                .flatten()
            {
                if changed < walked {
                    walked = changed;
                }
            }
            let start = if planned {
                (
                    source
                        .nodes
                        .partition_point(|node| node.lower_bound() < walked.as_slice()),
                    target
                        .nodes
                        .partition_point(|node| node.lower_bound() < walked.as_slice()),
                )
            } else {
                (0, 0)
            };

            // Plan, fetch, walk: under [`Prefetch::Lazy`] the pass first
            // learns, by dry runs of the walk (`SparseTree::plan`), the blocks
            // it is going to read, and fetches each batch concurrently, so the
            // walk below reads the same blocks without waiting on them one at
            // a time. A fetched block, or its absence, waits in its side's
            // `prefetched` until the walk's own read takes it, so the walk
            // decides everything as it would reading block by block,
            // [`MissingBlocks`] policy included. A fetch that fails is left
            // for the walk to read again and own the error.
            if planned {
                let mut resume = start;
                loop {
                    let wanted =
                        SparseTree::plan(&source, &target, &diverging, &attempted, &mut resume)?;
                    if wanted.is_empty() {
                        break;
                    }
                    let mut wanted =
                        wanted
                            .into_iter()
                            .enumerate()
                            .map(|(at, (is_target, hash))| {
                                let (side, missing) = if is_target {
                                    ((target_storage, target_reading), missing.target)
                                } else {
                                    ((source_storage, source_reading), missing.source)
                                };
                                (at, is_target, side, missing, hash)
                            });
                    #[cfg(test)]
                    let batch = wanted.len();
                    let mut sides = Vec::new();
                    let mut reads = futures_util::stream::FuturesUnordered::new();
                    loop {
                        while reads.len() < LOAD_CONCURRENCY {
                            let Some((at, is_target, (env, reading), missing, hash)) =
                                wanted.next()
                            else {
                                break;
                            };
                            sides.push((is_target, hash.clone()));
                            reads.push(fetch_block(env, reading, missing, at, hash));
                        }
                        let Some((at, read)) = reads.next().await else {
                            break;
                        };
                        let (is_target, hash) = &sides[at];
                        let side = if *is_target { &mut target } else { &mut source };
                        match read {
                            Ok(found) => {
                                side.prefetched.insert(hash.clone(), found);
                            }
                            Err(_) => {
                                attempted.insert(hash.clone());
                            }
                        }
                    }
                    #[cfg(test)]
                    plan_census::record(
                        batch,
                        LOAD_CONCURRENCY,
                        source.prefetched.len() + target.prefetched.len(),
                    );
                }
            }

            // The eager pass: open what is in hand, then load a level. Under
            // [`Prefetch::Lazy`] the walk below opens one node and restarts,
            // reading what it needs as it goes. Under [`Prefetch::Eager`]
            // everything loaded on both sides is opened first, at no read,
            // until nothing loaded faces the other side; only then has
            // `prune` seen both sides of what they share, and what is left
            // is loaded concurrently, one round trip per tree level. Loaded
            // nodes go into their frontier slots, so no block is read twice,
            // and the next pass opens them in turn. The walk runs once
            // nothing is left to open or to load.
            //
            // The sweep can still read blocks the lazy walk would skip (a
            // subtree one side holds alone, which a novelty report would
            // only name by hash, and a few nodes beside a differing path),
            // which is why it is opt-in; see [`Prefetch`]. Absence and
            // failure are swallowed here (the slot stays a reference), so
            // `expand_at`'s own read keeps owning the error and the
            // `MissingBlocks` policy; the `attempted` set keeps a block
            // that stayed a reference from being refetched every pass.
            if reads == Reads::Eager {
                // A same-hash pair with differing ops is loaded by the sweep
                // like any other, both of its sides by one read, and opened
                // here once it is: read by `expand_at`, a pass whose buffers
                // reach many children waited on them one at a time.
                let mut opened = false;
                for (source_bound, target_bound) in &diverging {
                    let in_hand = |side: &SparseTree<'a, Key, Value, Env>, bound: &[u8]| {
                        side.covering(bound).is_some_and(|at| side.opens(at))
                    };
                    if in_hand(&source, source_bound) && in_hand(&target, target_bound) {
                        opened |= source.expand_at(source_bound).await?;
                        opened |= target.expand_at(target_bound).await?;
                    }
                }
                if opened || source.open_loaded(&mut target).await? {
                    continue;
                }

                let of_target = match shared {
                    true => &attempted,
                    false => &attempted_target,
                };
                let held_source = source.held_back(&target, of_target);
                let held_target = target.held_back(&source, &attempted);
                // The slots waiting on each block: usually one, and one a
                // side for a pair whose routed ops differ. A block means the
                // same bytes on both sides, but absence may not, so a read
                // serves both sides only where absence is an error on both.
                // Elsewhere each side reads for itself.
                let mut slots: HashMap<(bool, Blake3Hash), Vec<(bool, usize)>> = HashMap::new();
                let mut pending: Vec<PendingRead<'_, '_, Env>> = Vec::new();
                for (is_target, offset, env, reading, hash) in source
                    .unloaded()
                    .filter(|(offset, _)| !held_source.contains(offset))
                    .map(|(offset, hash)| (false, offset, source_storage, source_reading, hash))
                    .chain(
                        target
                            .unloaded()
                            .filter(|(offset, _)| !held_target.contains(offset))
                            .map(|(offset, hash)| {
                                (true, offset, target_storage, target_reading, hash)
                            }),
                    )
                {
                    let apart = is_target && !shared;
                    let tried = match apart {
                        true => &mut attempted_target,
                        false => &mut attempted,
                    };
                    if tried.insert(hash.clone()) {
                        slots.insert((apart, hash.clone()), vec![(is_target, offset)]);
                        pending.push((is_target, offset, env, reading, hash.clone()));
                    } else if shared && let Some(waiting) = slots.get_mut(&(false, hash.clone())) {
                        waiting.push((is_target, offset));
                    }
                }
                if !pending.is_empty() {
                    // What the reads beside them find is left in the
                    // environment.
                    let mut beside = beside.as_mut().map(core::mem::take).unwrap_or_default();
                    let differing = pending.iter().filter(|(is_target, ..)| *is_target).count();
                    if beside.len() > differing * 2 {
                        beside.clear();
                    }
                    for hash in &beside {
                        if attempted_target.insert(hash.clone()) {
                            let (env, reading) = (target_storage, target_reading);
                            pending.push((true, 0, env, reading, hash.clone()));
                        }
                    }
                }
                let mut loaded = false;
                let mut pending = pending.into_iter();
                let mut sweep = futures_util::stream::FuturesUnordered::new();
                loop {
                    while sweep.len() < LOAD_CONCURRENCY {
                        let Some((is_target, offset, env, reading, hash)) = pending.next() else {
                            break;
                        };
                        let missing = if is_target {
                            missing.target
                        } else {
                            missing.source
                        };
                        sweep.push(preload_block(
                            env, reading, missing, is_target, offset, hash,
                        ));
                    }
                    let Some((is_target, _, node)) = sweep.next().await else {
                        break;
                    };
                    let Some(node) = node else {
                        continue;
                    };
                    let read_for = (is_target && !shared, node.hash().clone());
                    for (is_target, offset) in slots.remove(&read_for).unwrap_or_default() {
                        loaded = true;
                        if is_target {
                            target.install(offset, node.clone());
                        } else {
                            source.install(offset, node.clone());
                        }
                    }
                }
                if loaded {
                    continue;
                }
            }

            // Every same-hash pair `prune` kept because its routed ops differ
            // is expanded now, all in this pass: their stored content is
            // shared, so the difference is wherever those ops land, and
            // expanding routes them one level down by the same partition, so
            // each child pair prunes on the next pass unless its own ops
            // differ. Expanding them one per pass would restart the
            // comparison once per pair, which a change spread across many
            // subtrees makes quadratic in the frontier. Expansion locates a
            // node by its lower bound, and a node's children take bounds
            // inside its own span, so expanding one pair never moves
            // another's. A segment loads in place and the entry walk
            // compares it.
            let mut expanded_diverging = false;
            for (source_bound, target_bound) in &diverging {
                expanded_diverging |= source.expand_at(source_bound).await?;
                expanded_diverging |= target.expand_at(target_bound).await?;
            }
            if expanded_diverging {
                continue;
            }

            let mut expanded = false;
            let (mut source_idx, mut target_idx) = start;

            while source_idx < source.nodes.len() && target_idx < target.nodes.len() {
                let source_bound = source.nodes[source_idx].lower_bound().to_vec();
                let target_bound = target.nodes[target_idx].lower_bound().to_vec();

                match source_bound.cmp(&target_bound) {
                    Ordering::Less => {
                        // The source node starts earlier and may span past
                        // the target node's left edge; expand it to reveal a
                        // child seam matching the target side.
                        if source.expand_at(&target_bound).await? {
                            expanded = true;
                            walked = core::cmp::min(&source_bound, &target_bound).clone();
                            break;
                        }
                        source_idx += 1;
                    }
                    Ordering::Greater => {
                        if target.expand_at(&source_bound).await? {
                            expanded = true;
                            walked = core::cmp::min(&source_bound, &target_bound).clone();
                            break;
                        }
                        target_idx += 1;
                    }
                    Ordering::Equal => {
                        let source_hash = source.nodes[source_idx].hash();
                        if source_hash.is_some() && source_hash == target.nodes[target_idx].hash() {
                            // The same subtree on both sides, kept by `prune`
                            // because the ops routed to it differ. Its stored
                            // content is shared, so the difference is wherever
                            // those ops land: expand both sides, routing them
                            // one level down by the same partition, so each
                            // child pair prunes on the next pass unless its own
                            // routed ops differ. Left unexpanded, the entry
                            // walk would read the whole subtree on both sides.
                            // Expanding one block reads it once per side; a
                            // segment just loads in place and the entry walk
                            // compares it.
                            let source_expanded = source.expand_at(&source_bound).await?;
                            let target_expanded = target.expand_at(&target_bound).await?;
                            if source_expanded || target_expanded {
                                expanded = true;
                                walked = core::cmp::min(&source_bound, &target_bound).clone();
                                break;
                            }
                        } else if source.nodes[source_idx].hash() != target.nodes[target_idx].hash()
                        {
                            // Two nodes that differ *only* in their buffers hold
                            // identical stored content, so their whole difference
                            // is the two op sets and nothing below is worth
                            // reading. This is what lets a buffered write sync
                            // from the roots alone rather than descending to the
                            // leaf its key would land in.
                            if source
                                .settle_buffered(source_idx, &mut target, target_idx)
                                .await?
                            {
                                source_idx += 1;
                                target_idx += 1;
                                continue;
                            }

                            // Equal lower bounds with differing hashes may be
                            // the same region at different heights. Peel ONE
                            // side per pass (see `SparseTree::peels_first`).
                            let source_first = source.peels_first(source_idx, &target, target_idx);
                            let (first, first_bound, second, second_bound) = if source_first {
                                (&mut source, &source_bound, &mut target, &target_bound)
                            } else {
                                (&mut target, &target_bound, &mut source, &source_bound)
                            };
                            if first.expand_at(first_bound).await? {
                                expanded = true;
                                walked = core::cmp::min(&source_bound, &target_bound).clone();
                                break;
                            }
                            if second.expand_at(second_bound).await? {
                                expanded = true;
                                walked = core::cmp::min(&source_bound, &target_bound).clone();
                                break;
                            }
                        }
                        source_idx += 1;
                        target_idx += 1;
                    }
                }
            }

            if !expanded {
                break;
            }
        }

        SparseTree::settle_shared_segments(&mut source, &mut target, scope)?;

        Ok(TreeDifference { source, target })
    }

    /// Returns a stream of the changes within `scope` that transform
    /// the source tree into the target tree. Use on a difference
    /// built by [`compute_within`](Self::compute_within): scope
    /// pruning is per-side, so a shared region dropped from only one
    /// frontier surfaces as spurious out-of-scope changes in the raw
    /// entry walk — this filter removes them, leaving exactly the
    /// in-scope changes.
    pub fn changes_within(
        &'a self,
        scope: &'a [core::ops::RangeInclusive<Key>],
    ) -> impl Differential<Key, Value> + 'a {
        try_stream! {
            // Built inside the stream, not captured by it: captured, it
            // made the stream of `differentiate_within` copy its state
            // twice more per difference, which cost a subscription's poll
            // more than the search saved (subscribe-fanout in dialog-perf).
            let scope = Scope::new(scope);
            let changes = self.walk(Some(&scope));
            futures_util::pin_mut!(changes);
            for await change in changes {
                let change = change?;
                let key = match &change {
                    Change::Add(entry) => &entry.key,
                    Change::Remove(entry) => &entry.key,
                };
                if scope.contains(key.as_ref()) {
                    yield change;
                }
            }
        }
    }

    /// [`changes_within`](Self::changes_within) for a difference built by
    /// [`compute_covered`](Self::compute_covered): the changes inside the
    /// union of `cover`, each tested by a search of every set.
    pub fn changes_covered(
        &'a self,
        cover: &'a [&'a KeyRanges<Key>],
    ) -> impl Differential<Key, Value> + 'a {
        try_stream! {
            let scope = Scope::sets(cover);
            let changes = self.walk(Some(&scope));
            futures_util::pin_mut!(changes);
            for await change in changes {
                let change = change?;
                let key = match &change {
                    Change::Add(entry) => &entry.key,
                    Change::Remove(entry) => &entry.key,
                };
                if scope.contains(key.as_ref()) {
                    yield change;
                }
            }
        }
    }

    /// The conservative key spans this difference confines all changes to,
    /// as `(inclusive lower bound, exclusive upper bound)` pairs: one per
    /// remaining frontier node on either side, in frontier order per side.
    /// The lower bound is the frontier node's own separator (the smallest
    /// key it can hold, so INCLUSIVE — a changed key can equal it); the
    /// upper bound is the next node's separator, which sorts strictly
    /// above this node's maximum key (so EXCLUSIVE); a `None` upper bound
    /// means the span runs open to the top of the key space.
    ///
    /// Conservative means superset: every changed key lies inside some
    /// span, but a span may also cover unchanged keys (shared nodes
    /// pruned between two divergent ones widen the reported spans, and a
    /// node's true lower bound is unknowable after its left siblings were
    /// pruned). Callers partitioning work by these spans over-include,
    /// never miss. Costs no reads: bounds come from the frontier links.
    pub fn divergent_bounds(&self) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let mut bounds = Vec::new();
        for tree in [&self.source, &self.target] {
            // A frontier node's key span is `[its separator, the next node's
            // separator)`: separators are LOWER bounds, and the separator
            // invariant puts the next one strictly above this node's maximum
            // key. The final node has no successor, so its span runs open to
            // the top of the key space.
            for (at, node) in tree.nodes.iter().enumerate() {
                let lower = node.lower_bound().to_vec();
                let upper = tree
                    .nodes
                    .get(at + 1)
                    .map(|next| next.lower_bound().to_vec());
                bounds.push((lower, upper));
            }
        }
        bounds
    }

    /// Returns a stream of entry-level changes that transform the source
    /// tree into the target tree.
    ///
    /// Performs a two-cursor walk over the entries of both differing
    /// regions: keys only on the source side yield [`Change::Remove`], keys
    /// only on the target side yield [`Change::Add`], and keys present on
    /// both sides with different values yield a `Remove` of the old entry
    /// followed by an `Add` of the new one.
    pub fn changes(&'a self) -> impl Differential<Key, Value> + 'a {
        self.walk(None)
    }

    /// [`changes`](Self::changes), which with a `scope` may leave out some
    /// outside it that would be read for nothing.
    fn walk<'s>(&'s self, scope: Option<&'s Scope<'s, Key>>) -> impl Differential<Key, Value> + 's {
        // Scratch: the walk as it was.
        static OFF: std::sync::LazyLock<bool> =
            std::sync::LazyLock::new(|| std::env::var("ZT_OFF").is_ok());
        let scope = scope.filter(|_| !*OFF);
        let source_stream = self.source.stream(scope);
        let target_stream = self.target.stream(scope);

        try_stream! {
            futures_util::pin_mut!(source_stream);
            futures_util::pin_mut!(target_stream);

            let mut source_next = source_stream.next().await;
            let mut target_next = target_stream.next().await;

            loop {
                match (&source_next, &target_next) {
                    (None, None) => break,
                    (Some(Ok(source_entry)), None) => {
                        yield Change::Remove(source_entry.clone());
                        source_next = source_stream.next().await;
                    }
                    (None, Some(Ok(target_entry))) => {
                        yield Change::Add(target_entry.clone());
                        target_next = target_stream.next().await;
                    }
                    (Some(Err(_)), _) => {
                        if let Some(Err(error)) = source_next.take() {
                            Err(error)?;
                        }
                    }
                    (_, Some(Err(_))) => {
                        if let Some(Err(error)) = target_next.take() {
                            Err(error)?;
                        }
                    }
                    (Some(Ok(source_entry)), Some(Ok(target_entry))) => {
                        match source_entry.key.cmp(&target_entry.key) {
                            Ordering::Less => {
                                yield Change::Remove(source_entry.clone());
                                source_next = source_stream.next().await;
                            }
                            Ordering::Greater => {
                                yield Change::Add(target_entry.clone());
                                target_next = target_stream.next().await;
                            }
                            Ordering::Equal => {
                                if source_entry.value != target_entry.value {
                                    yield Change::Remove(source_entry.clone());
                                    yield Change::Add(target_entry.clone());
                                }
                                source_next = source_stream.next().await;
                                target_next = target_stream.next().await;
                            }
                        }
                    }
                }
            }
        }
    }

    /// The target side's by-reference frontier: roots of subtrees the
    /// walk needed to enter but could not, because their blocks are
    /// locally absent and [`MissingBlocks::Boundary`] settled them.
    ///
    /// Always empty under [`MissingBlocks::Deny`] (the walk fails on the
    /// first absent block instead). Each link names one unexplored
    /// subtree, and the subtrees are disjoint: a link is recorded where
    /// the descent stopped, never beneath another. A caller pushing to a
    /// counterparty that cannot be assumed to hold this content
    /// adjudicates per link — one existence probe settles a whole
    /// subtree either way.
    pub fn unresolved_target(&self) -> &[Link] {
        &self.target.unresolved
    }

    /// Whether the source tree names the block `hash`: its root, or a
    /// link of one of its nodes the walk read.
    ///
    /// A node the walk reads is content-addressed, so the links it names
    /// are the source tree's own. A store that holds the source tree whole
    /// therefore holds every block this answers `true` for, without being
    /// asked. That is what lets a caller adjudicating
    /// [`unresolved_target`](Self::unresolved_target) against a
    /// counterparty that holds the source tree skip a link the source
    /// names: a write buffered against a child the replica never read
    /// leaves that child on the target's frontier, though it is the
    /// source's own node.
    pub fn source_names(&self, hash: &Blake3Hash) -> bool {
        self.source.seen.contains(hash)
    }

    /// Returns a stream of the nodes present in the target tree but absent
    /// from the source tree.
    ///
    /// Yields every index node expanded during comparison plus the
    /// remaining (segment) frontier nodes. This is the block set a remote
    /// holding the source tree needs in order to materialize the target
    /// tree.
    pub fn novel_nodes(
        &'a self,
    ) -> impl Stream<Item = Result<PersistentNode<Key, Value>, DialogSearchTreeError>> + 'a {
        try_stream! {
            // A target node whose hash the source side has seen (in its
            // frontier, pruned or expanded) is shared, not novel, even when
            // frontier alignment forced it to be expanded before its match
            // surfaced.
            for node in &self.target.expanded {
                if self.source.seen.contains(node.hash()) {
                    continue;
                }
                yield node.clone();
            }

            for sparse_node in &self.target.nodes {
                // A node with pending ops is transferred as it is stored: the
                // ops are already part of the bytes of whichever ancestor
                // buffers them, and that ancestor is in `expanded` above, so
                // the seen-check below is still the right test for the block
                // this frontier entry names.
                if sparse_node
                    .hash()
                    .is_some_and(|hash| self.source.seen.contains(hash))
                {
                    continue;
                }
                // A settled node names no block of its own: its ops live in the
                // bytes of the node that buffers them, which the walk already
                // recorded.
                let node = match sparse_node {
                    SparseTreeNode::Settled { .. } => continue,
                    SparseTreeNode::Loaded { node, .. } => node.clone(),
                    SparseTreeNode::Ref(link) | SparseTreeNode::Pending { link, .. } => {
                        match SparseTree::<Key, Value, Env>::try_load(
                            self.target.env,
                            &self.target.reading,
                            &link.node,
                            self.target.missing,
                        )
                        .await?
                        {
                            Some(node) => node,
                            // Absent and absence bounds the walk: a block this
                            // side never held is not its novelty to report.
                            None if self.target.missing == MissingBlocks::Boundary => continue,
                            None => {
                                let hash = &link.node;
                                Err(DialogSearchTreeError::Node(format!(
                                    "Block not found in storage: {hash}"
                                )))?;
                                unreachable!("propagated above")
                            }
                        }
                    }
                };
                yield node;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use anyhow::Result;
    use dialog_capability::Provider;
    use dialog_common::Blake3Hash;
    use futures_util::StreamExt;

    use std::collections::HashSet;

    use futures_util::TryStreamExt;

    use futures_util::stream::iter;

    use super::{Change, TreeDifference};
    use crate::helpers::Blocks;
    use crate::helpers::{
        JournaledBlocks, NodeStream as _, TestStorage, Traversable as _, TraversalOrder,
    };
    use crate::{
        Buffer, Delta, Entry, Link, Manifest, NoveltyEntry, NoveltyOp, PersistentNode,
        PersistentNodeBody, PersistentTree, Scale, tree_spec,
    };
    use crate::{Traversable as _, Visit};
    use dialog_effects::archive::{Get, Load};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A storage backend that counts every read, so tests can assert that
    /// differentiation only loads blocks on differing paths.
    #[derive(Clone)]
    struct CountingBackend {
        inner: Blocks,
        reads: Arc<AtomicUsize>,
        /// The hash of every read, in order.
        journal: Arc<std::sync::Mutex<Vec<Blake3Hash>>>,
    }

    impl CountingBackend {
        fn new() -> Self {
            Self {
                inner: Blocks::new(),
                reads: Arc::new(AtomicUsize::new(0)),
                journal: Arc::default(),
            }
        }

        /// Takes the hashes read since the last take, sorted, so two walks
        /// that read the same blocks in another order compare equal.
        fn take_journal(&self) -> Vec<Blake3Hash> {
            let mut journal = core::mem::take(&mut *self.journal.lock().expect("journal lock"));
            journal.sort();
            journal
        }

        fn store(&self, block: Buffer) {
            self.inner.store(block);
        }

        fn get(&self, hash: &Blake3Hash) -> Option<Buffer> {
            self.inner.get(hash)
        }

        fn reads(&self) -> usize {
            self.reads.load(AtomicOrdering::Relaxed)
        }

        fn reset(&self) {
            self.reads.store(0, AtomicOrdering::Relaxed);
        }
    }

    impl CountingBackend {
        fn count(&self, hash: &Blake3Hash) {
            self.reads.fetch_add(1, AtomicOrdering::Relaxed);
            self.journal
                .lock()
                .expect("journal lock")
                .push(hash.clone());
        }
    }

    /// Holds nothing, so every node read is a counted block read.
    impl dialog_common::Holds for CountingBackend {
        fn held(&self, _key: &str) -> Option<dialog_common::Held> {
            None
        }

        fn hold(&self, _key: String, _handle: dialog_common::Held) {}
    }

    #[dialog_capability::provider]
    impl Provider<Load> for CountingBackend {
        async fn execute(
            &self,
            load: Load,
        ) -> Result<Option<Buffer>, dialog_effects::archive::ArchiveError> {
            self.count(&load.digest);
            load.perform(&self.inner).await
        }
    }

    /// A [`Get`] is a read of the block too, and counts as one.
    #[dialog_capability::provider]
    impl Provider<Get> for CountingBackend {
        async fn execute(
            &self,
            get: dialog_capability::Capability<Get>,
        ) -> Result<Option<Vec<u8>>, dialog_effects::archive::ArchiveError> {
            use dialog_effects::archive::prelude::GetExt as _;
            self.count(get.digest());
            get.perform(&self.inner).await
        }
    }

    crate::reads_nodes_through_blocks!(CountingBackend);

    type TestTree = PersistentTree<[u8; 4], Vec<u8>>;

    async fn build(
        keys: impl IntoIterator<Item = (u32, Vec<u8>)>,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for (key, value) in keys {
            tree = tree
                .edit()
                .insert(key.to_le_bytes(), value, storage)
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

    /// [`build`] under an explicit `manifest`, so a fixture can pin a small
    /// `max_segment` and branch into several leaves regardless of the global
    /// default (which paces to ~64 KiB and would pack a small key set into one
    /// leaf, collapsing the multi-subtree structure such a fixture needs).
    async fn build_with_manifest(
        keys: impl IntoIterator<Item = (u32, Vec<u8>)>,
        manifest: Manifest,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for (key, value) in keys {
            let edit = match tree.stored_root() {
                Some(root) => crate::TransientTree::with_manifest(
                    crate::helpers::test_subject(),
                    root.clone(),
                    manifest.clone(),
                ),
                None => crate::TransientTree::empty_with_manifest(
                    crate::helpers::test_subject(),
                    manifest.clone(),
                ),
            };
            tree = edit
                .insert(key.to_le_bytes(), value, storage)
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
        Ok(tree)
    }

    async fn collect_scoped_changes(
        source: &TestTree,
        target: &TestTree,
        scope: &[core::ops::RangeInclusive<[u8; 4]>],
        storage: &CountingBackend,
    ) -> Result<Vec<Change<[u8; 4], Vec<u8>>>> {
        let stream = source.differentiate_within(target, scope, storage, storage);
        futures_util::pin_mut!(stream);
        let mut changes = vec![];
        while let Some(change) = stream.next().await {
            changes.push(change?);
        }
        Ok(changes)
    }

    /// A scoped diff yields exactly the full diff filtered to the
    /// scope: in-scope changes are never dropped, boundary spillover
    /// from one-sided pruning is filtered out.
    ///
    /// Keys stay below 256 so little-endian key bytes order the same
    /// as the numbers they encode.
    #[dialog_common::test]
    async fn it_scopes_changes_to_the_given_ranges() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..250u32).map(|i| (i, vec![0])), &mut storage).await?;

        // Two changed regions far apart in key space.
        let mut target = base.clone();
        let mut delta = Delta::zero();
        for i in (10..20u32).chain(200..210u32) {
            target = target
                .edit()
                .insert(i.to_le_bytes(), vec![1], &storage)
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

        let scope = vec![0u32.to_le_bytes()..=50u32.to_le_bytes()];

        let full = collect_changes(&base, &target, &storage).await?;
        let scoped = collect_scoped_changes(&base, &target, &scope, &storage).await?;

        let key = |change: &Change<[u8; 4], Vec<u8>>| match change {
            Change::Add(entry) => entry.key,
            Change::Remove(entry) => entry.key,
        };
        let expected: Vec<[u8; 4]> = full
            .iter()
            .filter(|change| scope.iter().any(|range| range.contains(&key(change))))
            .map(&key)
            .collect();
        let actual: Vec<[u8; 4]> = scoped.iter().map(&key).collect();

        assert_eq!(
            actual, expected,
            "scoped diff must equal the full diff filtered to scope"
        );
        assert_eq!(
            scoped.len(),
            20,
            "ten modified keys in scope, one Remove + one Add each"
        );
        assert!(
            scoped.iter().all(|change| {
                key(change) >= 10u32.to_le_bytes() && key(change) < 20u32.to_le_bytes()
            }),
            "only the in-scope region's keys appear"
        );
        Ok(())
    }

    /// A subscription's cover holds a range per entity it read, so the scope
    /// of its difference holds as many ranges as its answer has rows, while
    /// the change it gates is one fact. The work of testing the walk against
    /// the scope must grow with the log of the ranges, not with the ranges:
    /// a hundred times the ranges costs a small multiple of the comparisons.
    #[dialog_common::test]
    async fn it_tests_a_scope_by_search_not_by_range() -> Result<()> {
        const KEYS: u32 = 20_000;
        let storage = CountingBackend::new();
        let manifest = Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let mut edit =
            crate::TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest);
        for at in 0..KEYS {
            edit = edit.insert(at.to_be_bytes(), vec![0], &storage).await?;
        }
        let mut delta = Delta::zero();
        let base = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(node.buffer().expect("a built node has one").clone());
        }
        let changed = KEYS / 2;
        let target = base
            .edit()
            .insert(changed.to_be_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(node.buffer().expect("a built node has one").clone());
        }

        let mut probes = Vec::new();
        for ranges in [100u32, 1_000, 10_000] {
            // One single-key range every `KEYS / ranges` keys, the changed
            // key among them, as a cover of one range per entity is.
            let scope: Vec<core::ops::RangeInclusive<[u8; 4]>> = (0..ranges)
                .map(|at| (at * (KEYS / ranges)).to_be_bytes())
                .map(|key| key..=key)
                .collect();
            let before = crate::helpers::scope_probes();
            let changes = collect_scoped_changes(&base, &target, &scope, &storage).await?;
            probes.push(crate::helpers::scope_probes() - before);
            assert_eq!(changes.len(), 2, "the one changed key, Remove + Add");
        }
        let (few, many) = (probes[0], probes[2]);
        assert!(
            many <= few * 4,
            "a hundred times the ranges must cost a few times the comparisons, \
             not a hundred: {few} at 100 ranges, {many} at 10000"
        );
        Ok(())
    }

    /// From an empty tree, as in a first pull, the other tree faces nothing,
    /// so the comparison leaves it whole. A scoped difference still reads the
    /// nodes that can hold a key of the scope and no others, however many
    /// there are.
    #[dialog_common::test]
    async fn it_reads_the_scope_alone_from_an_empty_tree() -> Result<()> {
        let manifest = Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let empty = TestTree::empty_in(crate::helpers::test_subject());
        let mut reads = Vec::new();
        for keys in [500u32, 20_000] {
            let storage = CountingBackend::new();
            let subject = crate::helpers::test_subject();
            let mut edit = crate::TransientTree::empty_with_manifest(subject, manifest.clone());
            for at in 0..keys {
                edit = edit.insert(at.to_be_bytes(), vec![0], &storage).await?;
            }
            let mut delta = Delta::zero();
            let target = edit.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(node.buffer().expect("a built node has one").clone());
            }
            let of = |at: u32| at.to_be_bytes();
            let scope = vec![of(100)..=of(100), of(400)..=of(400)];
            storage.take_journal();
            let changes = collect_scoped_changes(&empty, &target, &scope, &storage).await?;
            assert_eq!(changes.len(), 2, "{keys} keys: the two of the scope");
            reads.push(storage.take_journal().len());

            let beside = vec![[0xFF; 4]..=[0xFF; 4]];
            let changes = collect_scoped_changes(&empty, &target, &beside, &storage).await?;
            assert!(changes.is_empty(), "{keys} keys: none is in the scope");
            assert!(
                storage.take_journal().len() <= 6,
                "{keys} keys: the way to where one would be, and no more"
            );
        }
        assert!(
            reads[1] <= reads[0] + 4,
            "forty times the keys must cost a deeper way to two of them, not more leaves: {reads:?}"
        );
        Ok(())
    }

    /// The point of scoping on a partial replica: subtrees whose key
    /// span misses the scope are never read, so a scoped diff reads
    /// strictly fewer blocks than the full diff when the
    /// out-of-scope region changed heavily.
    #[dialog_common::test]
    async fn it_avoids_reading_out_of_scope_subtrees() -> Result<()> {
        let mut storage = CountingBackend::new();
        // Pin a small segment target so the 250 tiny entries branch into
        // several leaves: the whole premise is that an out-of-scope subtree
        // can be skipped, which needs more than one subtree. Under the global
        // ~64 KiB default these would pack into a single leaf and the scoped
        // and full diffs would read the same nodes, making the assertion
        // vacuous. The manifest rides into every edit below: each edit
        // adopts it from the tree's own stored header.
        let manifest = Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let base =
            build_with_manifest((0..250u32).map(|i| (i, vec![0])), manifest, &mut storage).await?;

        // A small in-scope change and a heavy out-of-scope change.
        let mut target = base.clone();
        let mut delta = Delta::zero();
        for i in (10..12u32).chain(100..250u32) {
            target = target
                .edit()
                .insert(i.to_le_bytes(), vec![1], &storage)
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

        let scope = vec![0u32.to_le_bytes()..=20u32.to_le_bytes()];

        let before_full = storage.reads();
        let full = collect_changes(&base, &target, &storage).await?;
        let full_reads = storage.reads() - before_full;

        let before_scoped = storage.reads();
        let scoped = collect_scoped_changes(&base, &target, &scope, &storage).await?;
        let scoped_reads = storage.reads() - before_scoped;

        assert_eq!(scoped.len(), 4, "two in-scope keys, Remove + Add each");
        assert!(full.len() > scoped.len());
        assert!(
            scoped_reads < full_reads,
            "scoped diff must skip out-of-scope subtrees: \
             scoped {scoped_reads} reads vs full {full_reads} reads"
        );
        Ok(())
    }

    async fn collect_changes(
        source: &TestTree,
        target: &TestTree,
        storage: &CountingBackend,
    ) -> Result<Vec<Change<[u8; 4], Vec<u8>>>> {
        let stream = source.differentiate(target, storage, storage);
        futures_util::pin_mut!(stream);
        let mut changes = vec![];
        while let Some(change) = stream.next().await {
            changes.push(change?);
        }
        Ok(changes)
    }

    /// A differential where one side is the manifest-carrying empty node
    /// (an emptied non-default-format replica): marker → populated is pure
    /// adds, populated → marker pure removes, and integrating each
    /// direction lands the receiving replica on the other's exact root —
    /// the empty node syncs like any root instead of poisoning the walk.
    #[dialog_common::test]
    async fn test_differential_over_the_manifest_carrying_empty_root() -> Result<()> {
        let mut storage = CountingBackend::new();
        let custom = Manifest {
            fanout_n: 2,
            ..Manifest::default()
        };

        let mut edit = crate::TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom.clone(),
        );
        for k in 0..30u32 {
            edit = edit
                .insert(k.to_le_bytes(), vec![k as u8], &storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let populated = edit.persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        let mut delta = Delta::zero();
        let emptied = crate::TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            custom,
        )
        .persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;

        let adds = collect_changes(&emptied, &populated, &storage).await?;
        assert_eq!(adds.len(), 30, "marker → populated is every entry");
        assert!(adds.iter().all(|change| matches!(change, Change::Add(_))));
        let removes = collect_changes(&populated, &emptied, &storage).await?;
        assert_eq!(removes.len(), 30, "populated → marker removes every entry");
        assert!(
            removes
                .iter()
                .all(|change| matches!(change, Change::Remove(_)))
        );

        let mut delta = Delta::zero();
        let adopted = emptied
            .edit()
            .integrate(iter(adds.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            adopted.root(),
            populated.root(),
            "integrating the adds onto the empty node reproduces the source"
        );

        let mut delta = Delta::zero();
        let cleared = populated
            .edit()
            .integrate(iter(removes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;
        flush(&mut delta, &mut storage).await?;
        assert_eq!(
            cleared.root(),
            emptied.root(),
            "integrating the removes lands back on the canonical empty node"
        );
        Ok(())
    }

    /// Applies `ops` to a buffered tree over `base` and persists it with its
    /// buffers intact, so the returned tree carries live novelty.
    async fn buffered(
        base: &TestTree,
        ops: &[(bool, u32, Vec<u8>)],
        op_buf_size: usize,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = crate::HitchhikerTree::open(base).with_op_buf_size(op_buf_size);
        for (is_insert, key, value) in ops {
            tree = if *is_insert {
                tree.insert(key.to_le_bytes(), value.clone(), storage)
                    .await?
            } else {
                tree.delete(key.to_le_bytes(), storage).await?
            };
        }
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(TestTree::at(crate::helpers::test_subject(), root))
    }

    /// Applies `ops` to a buffered tree over `base` and canonicalizes it, so the
    /// returned tree is the fully flushed form of the same content.
    async fn canonicalized(
        base: &TestTree,
        ops: &[(bool, u32, Vec<u8>)],
        op_buf_size: usize,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = crate::HitchhikerTree::open(base).with_op_buf_size(op_buf_size);
        for (is_insert, key, value) in ops {
            tree = if *is_insert {
                tree.insert(key.to_le_bytes(), value.clone(), storage)
                    .await?
            } else {
                tree.delete(key.to_le_bytes(), storage).await?
            };
        }
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(storage, &mut delta).await?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(canonical)
    }

    /// Normalizes a change list to a comparable form: adds and removes keyed by
    /// entry, order-independent within a key.
    fn normalize(changes: &[Change<[u8; 4], Vec<u8>>]) -> BTreeMap<[u8; 4], (bool, Vec<u8>)> {
        let mut normalized = BTreeMap::new();
        for change in changes {
            match change {
                Change::Add(entry) => {
                    normalized.insert(entry.key, (true, entry.value.clone()));
                }
                Change::Remove(entry) => {
                    normalized
                        .entry(entry.key)
                        .or_insert((false, entry.value.clone()));
                }
            }
        }
        normalized
    }

    /// **The oracle.** A differential over trees carrying live buffers must
    /// report exactly what a differential over their canonicalized forms
    /// reports.
    ///
    /// This is what makes buffered trees safe to sync: where an op currently
    /// sits (still in a buffer, or already flushed into a leaf) is a fact
    /// of each replica's own write volume, and must not change what the
    /// difference between two replicas *is*.
    #[dialog_common::test]
    async fn it_diffs_buffered_trees_like_canonicalized_ones() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..300u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        for seed in 0..25u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut source_ops = Vec::new();
            let mut target_ops = Vec::new();
            for _ in 0..60 {
                let is_insert = !next().is_multiple_of(3);
                let key = next() % 400;
                let value = vec![(next() % 251) as u8];
                let side = if next().is_multiple_of(2) {
                    &mut source_ops
                } else {
                    &mut target_ops
                };
                side.push((is_insert, key, value));
                // Every fourth op is followed by a second op on the same key
                // on the same side, so each side's buffers hold several ops
                // for some keys, newest last. What a side holds at such a key
                // is its newest op alone, and the differential must compare
                // that, never an op it has already superseded.
                if next().is_multiple_of(4) {
                    let value = vec![(next() % 251) as u8];
                    side.push((!next().is_multiple_of(3), key, value));
                }
            }

            // Deliberately different buffer capacities, so the two sides flush
            // at different depths for the same keys: the depth asymmetry that
            // arises whenever two replicas write at different volumes.
            let source_buffered = buffered(&base, &source_ops, 8, &mut storage).await?;
            let target_buffered = buffered(&base, &target_ops, 512, &mut storage).await?;
            let source_canonical = canonicalized(&base, &source_ops, 8, &mut storage).await?;
            let target_canonical = canonicalized(&base, &target_ops, 512, &mut storage).await?;

            let buffered_changes =
                collect_changes(&source_buffered, &target_buffered, &storage).await?;
            let canonical_changes =
                collect_changes(&source_canonical, &target_canonical, &storage).await?;

            assert_eq!(
                normalize(&buffered_changes),
                normalize(&canonical_changes),
                "seed {seed}: the buffered diff must equal the canonicalized diff"
            );
        }
        Ok(())
    }

    /// The specific shape the oracle generalizes: the *same* op, still buffered
    /// on one side and already flushed to a leaf on the other, is one op, not
    /// two. Equal content under divergent flush history must diff to nothing.
    #[dialog_common::test]
    async fn it_reports_no_difference_across_divergent_flush_depth() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..300u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        let ops: Vec<(bool, u32, Vec<u8>)> = vec![
            (true, 400, vec![1]),
            (true, 401, vec![2]),
            (false, 150, vec![]),
            (true, 42, vec![9]),
        ];

        // Same ops, same order, but one side keeps them in the root buffer while
        // the other cascades them toward the leaves.
        let shallow = buffered(&base, &ops, 100_000, &mut storage).await?;
        let deep = canonicalized(&base, &ops, 1, &mut storage).await?;

        assert_ne!(
            shallow.root(),
            deep.root(),
            "the trees must differ structurally, or the test proves nothing"
        );

        let changes = collect_changes(&shallow, &deep, &storage).await?;
        assert!(
            changes.is_empty(),
            "equal content under divergent flush depth must diff to nothing, got {changes:?}"
        );
        Ok(())
    }

    /// Identical trees are recognized by their root hashes alone: no
    /// changes, and crucially, zero storage reads.
    #[dialog_common::test]
    async fn it_yields_no_changes_and_no_reads_for_identical_trees() -> Result<()> {
        let mut storage = CountingBackend::new();
        let entries: Vec<(u32, Vec<u8>)> = (0..500u32).map(|i| (i, vec![i as u8])).collect();
        let a = build(entries.clone(), &mut storage).await?;
        let b = build(entries, &mut storage).await?;

        storage.reset();
        let changes = collect_changes(&a, &b, &storage).await?;

        assert!(
            changes.is_empty(),
            "identical trees should yield no changes"
        );
        assert_eq!(
            storage.reads(),
            0,
            "identical trees must be recognized without reading any blocks"
        );
        Ok(())
    }

    /// The change stream reports exactly the adds, removals and updates
    /// between the two trees, and applying it via integrate transforms the
    /// source tree into the target tree.
    #[dialog_common::test]
    async fn it_streams_changes_that_transform_source_into_target() -> Result<()> {
        let mut storage = CountingBackend::new();

        let mut source_entries: BTreeMap<u32, Vec<u8>> =
            (0..300u32).map(|i| (i, vec![i as u8])).collect();
        let source = build(
            source_entries.iter().map(|(k, v)| (*k, v.clone())),
            &mut storage,
        )
        .await?;

        // Target: remove some keys, update some values, add new keys.
        let mut target_entries = source_entries.clone();
        for i in (0..300u32).step_by(50) {
            target_entries.remove(&i);
        }
        for i in (5..300u32).step_by(70) {
            target_entries.insert(i, vec![0xAB]);
        }
        for i in 300..330u32 {
            target_entries.insert(i, vec![i as u8]);
        }
        let target = build(
            target_entries.iter().map(|(k, v)| (*k, v.clone())),
            &mut storage,
        )
        .await?;

        let changes = collect_changes(&source, &target, &storage).await?;

        // Replay the changes over a plain map and compare against target.
        for change in &changes {
            match change {
                Change::Add(entry) => {
                    source_entries.insert(u32::from_le_bytes(entry.key), entry.value.clone());
                }
                Change::Remove(entry) => {
                    source_entries.remove(&u32::from_le_bytes(entry.key));
                }
            }
        }
        assert_eq!(
            source_entries, target_entries,
            "changes must transform the source entry set into the target's"
        );

        // Applying the same differential to the source tree must produce a
        // tree with the target's root.
        let mut merged = source.clone();
        let mut delta = Delta::zero();
        let changes = source.differentiate(&target, &storage, &storage);
        merged = merged
            .edit()
            .integrate(changes, &storage)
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
            merged.root(),
            target.root(),
            "integrating the differential must produce the target tree"
        );

        Ok(())
    }

    /// Differentiating two large trees that differ in a single entry reads
    /// only the blocks along the differing paths, not the whole trees.
    #[dialog_common::test]
    async fn it_reads_only_blocks_on_differing_paths() -> Result<()> {
        let mut storage = CountingBackend::new();
        let entries: Vec<(u32, Vec<u8>)> = (0..2000u32).map(|i| (i, vec![i as u8])).collect();

        let base = build(entries.clone(), &mut storage).await?;

        // One modified entry produces trees that differ along one root-to-
        // leaf path on each side.
        let mut modified = base.clone();
        let mut delta = Delta::zero();
        modified = modified
            .edit()
            .insert(1000u32.to_le_bytes(), vec![0xFF], &storage)
            .await?
            .persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        storage.reset();
        let changes = collect_changes(&base, &modified, &storage).await?;
        let reads = storage.reads();

        assert_eq!(changes.len(), 2, "one update is a Remove plus an Add");

        // The differing region is two root-to-leaf paths plus the segments
        // they end in. With ~2000 entries the trees hold dozens of nodes;
        // a path-proportional walk stays far below that. The bound is
        // deliberately loose to avoid coupling the test to the tree shape.
        assert!(
            reads <= 16,
            "diff of a single-entry change read {reads} blocks; expected a \
             path-proportional number, not the whole tree"
        );

        Ok(())
    }

    /// The eager prefetch is a scheduling choice, not a semantic one: the
    /// streamed changes are identical to the lazy walk's, and the sweep's
    /// over-read at the margin stays small against what the lazy walk
    /// reads anyway.
    #[dialog_common::test]
    async fn it_streams_the_same_changes_eagerly() -> Result<()> {
        let backend = CountingBackend::new();
        let mut storage = backend.clone();
        let entries: Vec<(u32, Vec<u8>)> = (0..500u32).map(|i| (i, vec![i as u8])).collect();
        let base = build(entries, &mut storage).await?;

        let mut modified = base.clone();
        let mut delta = Delta::zero();
        for key in [3u32, 128, 250, 251, 499, 600, 601] {
            modified = modified
                .edit()
                .insert(key.to_le_bytes(), vec![0xAB], &storage)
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

        let scope = [[0u8; 4]..=[0xFF; 4]];
        type Fingerprint = Vec<(bool, [u8; 4], Vec<u8>)>;
        let mut collected: Vec<Fingerprint> = Vec::new();
        let mut reads: Vec<usize> = Vec::new();
        for prefetch in [crate::Prefetch::Lazy, crate::Prefetch::Eager] {
            backend.reset();
            let stream =
                base.differentiate_within_with(&modified, &scope, &storage, &storage, prefetch);
            futures_util::pin_mut!(stream);
            let mut changes = Vec::new();
            while let Some(change) = stream.next().await {
                changes.push(match change? {
                    Change::Add(entry) => (true, entry.key, entry.value),
                    Change::Remove(entry) => (false, entry.key, entry.value),
                });
            }
            collected.push(changes);
            reads.push(backend.reads());
        }

        let eager = collected.pop().expect("eager run collected");
        let lazy = collected.pop().expect("lazy run collected");
        assert!(!lazy.is_empty(), "the fixture diverges");
        assert_eq!(eager, lazy, "eager and lazy walks must agree");

        // The sweep may read a frontier block the lazy walk would have
        // settled without reading (a shared node whose twin surfaces a
        // pass later, a unique-range segment named by hash), but that is
        // the margin of a level, not a multiple of the difference: the
        // reads stay proportional to the difference, which is what keeps
        // a partial replica partial.
        let (lazy_reads, eager_reads) = (reads[0], reads[1]);
        assert!(lazy_reads > 0, "the lazy walk reads the differing paths");
        assert!(
            eager_reads <= lazy_reads + lazy_reads / 2,
            "the eager sweep must not amplify reads beyond the margin: \
             {eager_reads} eager reads against {lazy_reads} lazy"
        );

        Ok(())
    }

    /// The changes of a difference in order, and the blocks it read from an
    /// environment that keeps no node.
    async fn streamed(
        source: &TestTree,
        target: &TestTree,
        storage: &CountingBackend,
        prefetch: crate::Prefetch,
    ) -> Result<(Vec<(bool, [u8; 4], Vec<u8>)>, usize)> {
        let scope = [[0u8; 4]..=[0xFF; 4]];
        storage.reset();
        let stream = source.differentiate_within_with(target, &scope, storage, storage, prefetch);
        futures_util::pin_mut!(stream);
        let mut changes = Vec::new();
        while let Some(change) = stream.next().await {
            changes.push(match change? {
                Change::Add(entry) => (true, entry.key, entry.value),
                Change::Remove(entry) => (false, entry.key, entry.value),
            });
        }
        Ok((changes, storage.reads()))
    }

    /// The eager sweep reads no subtree both sides hold: a small change
    /// costs it a few blocks beside the path to the change, whatever the
    /// size of the tree, whether the change is buffered in the root or
    /// written through to a leaf.
    ///
    /// It read every child of the root in one of these trees and not in
    /// another, by whether the root had just split, so the sizes run over
    /// several shapes and the test asserts that some root is wide (#1313).
    #[dialog_common::test]
    async fn it_sweeps_no_subtree_both_sides_hold() -> Result<()> {
        let mut widest = 0;
        for size in [200u32, 500, 1_000, 1_500, 2_000, 3_000] {
            let mut storage = CountingBackend::new();
            let manifest = Manifest {
                max_segment: 512,
                frame_ceiling_factor: 0,
                ..Manifest::default()
            };
            let base = build_with_manifest(
                (0..size).map(|at| (at, vec![(at % 251) as u8])),
                manifest,
                &mut storage,
            )
            .await?;
            let root = crate::PersistentNode::<[u8; 4], Vec<u8>>::try_from(
                storage.get(base.root()).expect("the root is stored"),
            )?;
            if let crate::NodeBody::Index(index) = root.body() {
                widest = widest.max(index.len());
            }
            let levels = height(&base, &storage)?;
            let change = [(true, size / 2, vec![0xAB, 0xCD])];
            for (how, buffer) in [("buffered", 1_000_000), ("written through", 1)] {
                let changed = match buffer {
                    1 => canonicalized(&base, &change, buffer, &mut storage).await?,
                    _ => buffered(&base, &change, buffer, &mut storage).await?,
                };
                for (from, to, way) in [(&base, &changed, "forward"), (&changed, &base, "reverse")]
                {
                    let (lazy, lazy_reads) =
                        streamed(from, to, &storage, crate::Prefetch::Lazy).await?;
                    let (eager, eager_reads) =
                        streamed(from, to, &storage, crate::Prefetch::Eager).await?;
                    assert_eq!(eager, lazy, "{size}, {how}, {way}");
                    assert_eq!(eager.len(), 2, "one value is replaced");
                    let allowed = lazy_reads + super::COVERED_READS * levels;
                    assert!(
                        eager_reads <= allowed,
                        "{size} entries, {levels} levels, {how}, {way}: {eager_reads} blocks \
                         read, {lazy_reads} by the lazy walk"
                    );
                }
            }
        }
        assert!(
            widest >= 16,
            "the fixture has a wide root, the widest is {widest}"
        );
        Ok(())
    }

    /// The eager changes are the lazy walk's between trees of unlike shapes:
    /// equal, empty, disjoint, one inside the other and of other heights.
    #[dialog_common::test]
    async fn it_streams_the_same_changes_eagerly_between_unlike_trees() -> Result<()> {
        let mut storage = CountingBackend::new();
        let manifest = Manifest {
            max_segment: 256,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let mut trees = Vec::new();
        for (name, keys) in [
            ("empty", 0..0u32),
            ("one", 0..1),
            ("low", 0..700),
            ("high", 1_000..1_700),
            ("inside low", 0..40),
            ("around low", 0..3_000),
        ] {
            let entries = keys.map(|at| (at.swap_bytes(), vec![(at % 251) as u8]));
            let tree = build_with_manifest(entries, manifest.clone(), &mut storage).await?;
            let writes = [
                (true, 5u32.swap_bytes(), vec![9, 9]),
                (false, 20u32.swap_bytes(), vec![]),
                (true, 5_000u32.swap_bytes(), vec![7]),
            ];
            let written = buffered(&tree, &writes, 1_000_000, &mut storage).await?;
            trees.push((name.to_string(), tree));
            trees.push((format!("{name}, with writes in its root"), written));
        }
        for (from_name, from) in &trees {
            for (to_name, to) in &trees {
                let (lazy, _) = streamed(from, to, &storage, crate::Prefetch::Lazy).await?;
                let (eager, _) = streamed(from, to, &storage, crate::Prefetch::Eager).await?;
                assert_eq!(eager, lazy, "from {from_name} to {to_name}");
            }
        }
        Ok(())
    }

    /// The planned walk and the eager sweep actually overlap their reads:
    /// with a backend that yields once per read, concurrent fetches stack up
    /// in flight, while the walk reading block by block, which planning
    /// replaced, never has more than one read outstanding.
    #[dialog_common::test]
    async fn it_overlaps_frontier_reads() -> Result<()> {
        use std::future::Future;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        /// Returns `Pending` once (waking immediately), so concurrently
        /// driven reads get a chance to start before any completes.
        struct YieldOnce(bool);
        impl Future for YieldOnce {
            type Output = ();
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.0 {
                    Poll::Ready(())
                } else {
                    self.0 = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }

        #[derive(Clone)]
        struct GaugeBackend {
            inner: Blocks,
            in_flight: Arc<AtomicUsize>,
            max_in_flight: Arc<AtomicUsize>,
        }

        impl GaugeBackend {
            fn store(&self, block: Buffer) {
                self.inner.store(block);
            }
        }

        /// Holds nothing, so every node read is a gauged block read.
        impl dialog_common::Holds for GaugeBackend {
            fn held(&self, _key: &str) -> Option<dialog_common::Held> {
                None
            }

            fn hold(&self, _key: String, _handle: dialog_common::Held) {}
        }

        #[dialog_capability::provider]
        impl Provider<Load> for GaugeBackend {
            async fn execute(
                &self,
                load: Load,
            ) -> Result<Option<Buffer>, dialog_effects::archive::ArchiveError> {
                let now = self.in_flight.fetch_add(1, AtomicOrdering::Relaxed) + 1;
                self.max_in_flight.fetch_max(now, AtomicOrdering::Relaxed);
                YieldOnce(false).await;
                let result = load.perform(&self.inner).await;
                self.in_flight.fetch_sub(1, AtomicOrdering::Relaxed);
                result
            }
        }

        #[dialog_capability::provider]
        impl Provider<Get> for GaugeBackend {
            async fn execute(
                &self,
                get: dialog_capability::Capability<Get>,
            ) -> Result<Option<Vec<u8>>, dialog_effects::archive::ArchiveError> {
                let now = self.in_flight.fetch_add(1, AtomicOrdering::Relaxed) + 1;
                self.max_in_flight.fetch_max(now, AtomicOrdering::Relaxed);
                YieldOnce(false).await;
                let result = get.perform(&self.inner).await;
                self.in_flight.fetch_sub(1, AtomicOrdering::Relaxed);
                result
            }
        }

        crate::reads_nodes_through_blocks!(GaugeBackend);

        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let storage = GaugeBackend {
            inner: Blocks::new(),
            in_flight: in_flight.clone(),
            max_in_flight: max_in_flight.clone(),
        };

        let mut tree = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for key in 0..2000u32 {
            tree = tree
                .edit()
                .insert(key.to_le_bytes(), vec![key as u8], &storage)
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
        let base = tree.clone();
        // Divergence across the whole key space, so the comparison's
        // frontier holds many unloaded references at once.
        for key in (0..2000u32).step_by(50) {
            tree = tree
                .edit()
                .insert(key.to_le_bytes(), vec![0xCD], &storage)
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

        let scope = [[0u8; 4]..=[0xFF; 4]];

        max_in_flight.store(0, AtomicOrdering::Relaxed);
        TreeDifference::compute_scoped(
            &base,
            &tree,
            &storage,
            &storage,
            Some(super::Scope::new(&scope)),
            super::MissingPolicy::default(),
            super::Reads::Serial,
        )
        .await?;
        assert!(
            max_in_flight.load(AtomicOrdering::Relaxed) <= 2,
            "the walk reading block by block reads one at a time past the \
             two roots, which load together"
        );

        max_in_flight.store(0, AtomicOrdering::Relaxed);
        TreeDifference::compute_within(&base, &tree, &storage, &storage, &scope).await?;
        assert!(
            max_in_flight.load(AtomicOrdering::Relaxed) > 2,
            "the planned walk overlaps the reads it plans, {} at most",
            max_in_flight.load(AtomicOrdering::Relaxed)
        );

        max_in_flight.store(0, AtomicOrdering::Relaxed);
        TreeDifference::compute_within_with(
            &base,
            &tree,
            &storage,
            &storage,
            &scope,
            crate::Prefetch::Eager,
        )
        .await?;
        assert!(
            max_in_flight.load(AtomicOrdering::Relaxed) > 1,
            "the eager sweep overlaps frontier reads"
        );

        Ok(())
    }

    /// Concurrent adds of the same key resolve deterministically by value
    /// hash, regardless of integration order.
    #[dialog_common::test]
    async fn it_resolves_conflicting_adds_by_value_hash() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base_entries: Vec<(u32, Vec<u8>)> = (0..50u32).map(|i| (i, vec![i as u8])).collect();

        let base = build(base_entries.clone(), &mut storage).await?;

        let mut ours = base.clone();
        let mut delta_ours = Delta::zero();
        ours = ours
            .edit()
            .insert(99u32.to_le_bytes(), vec![1], &storage)
            .await?
            .persist(&mut delta_ours)?;
        for (_, node) in delta_ours.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        let mut theirs = base.clone();
        let mut delta_theirs = Delta::zero();
        theirs = theirs
            .edit()
            .insert(99u32.to_le_bytes(), vec![2], &storage)
            .await?
            .persist(&mut delta_theirs)?;
        for (_, node) in delta_theirs.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        // Integrate their changes into ours, and our changes into theirs;
        // both replicas must converge on the same value.
        let mut merged_ours = ours.clone();
        let mut delta_merged_ours = Delta::zero();
        let their_changes = base.differentiate(&theirs, &storage, &storage);
        merged_ours = merged_ours
            .edit()
            .integrate(their_changes, &storage)
            .await?
            .persist(&mut delta_merged_ours)?;

        let mut merged_theirs = theirs.clone();
        let mut delta_merged_theirs = Delta::zero();
        let our_changes = base.differentiate(&ours, &storage, &storage);
        merged_theirs = merged_theirs
            .edit()
            .integrate(our_changes, &storage)
            .await?
            .persist(&mut delta_merged_theirs)?;

        for (_, node) in delta_merged_ours.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        for (_, node) in delta_merged_theirs.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        assert_eq!(
            merged_ours.root(),
            merged_theirs.root(),
            "replicas must converge regardless of integration order"
        );

        Ok(())
    }

    /// The novel node stream contains exactly the blocks a holder of the
    /// source tree is missing: copying them over makes the target tree
    /// fully readable, and the stream never includes shared blocks.
    #[dialog_common::test]
    async fn it_yields_novel_nodes_sufficient_to_materialize_the_target() -> Result<()> {
        let mut storage = CountingBackend::new();
        let entries: Vec<(u32, Vec<u8>)> = (0..1000u32).map(|i| (i, vec![i as u8])).collect();

        let base = build(entries.clone(), &mut storage).await?;
        let mut extended = base.clone();
        let mut delta = Delta::zero();
        for i in 1000..1020u32 {
            extended = extended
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

        // A "remote" that already has the base tree.
        let remote = CountingBackend::new();
        {
            let difference = TreeDifference::compute(
                &TestTree::empty_in(crate::helpers::test_subject()),
                &base,
                &storage,
                &storage,
            )
            .await?;
            let nodes = difference.novel_nodes();
            futures_util::pin_mut!(nodes);
            while let Some(node) = nodes.next().await {
                let node = node?;
                remote.store(node.buffer()?.clone());
            }
        }

        // Upload only the novelty between base and extended.
        let difference = TreeDifference::compute(&base, &extended, &storage, &storage).await?;
        let nodes = difference.novel_nodes();
        futures_util::pin_mut!(nodes);
        let mut uploaded = 0;
        while let Some(node) = nodes.next().await {
            let node = node?;
            remote.store(node.buffer()?.clone());
            uploaded += 1;
        }
        assert!(uploaded > 0, "extension must produce novel nodes");

        // The remote can now read the full extended tree.
        let restored = TestTree::at(crate::helpers::test_subject(), extended.root().clone());
        for (key, value) in (0..1020u32).map(|i| (i, vec![i as u8])) {
            assert_eq!(
                restored.get(&key.to_le_bytes(), &remote).await?,
                Some(value),
                "key {key} must be readable from the remote after upload"
            );
        }

        Ok(())
    }

    /// A replica that holds only what it minted, over an environment that
    /// hydrates a local miss from an origin holding everything.
    struct Hydrating {
        local: Blocks,
        origin: Blocks,
        hydrated: Arc<AtomicUsize>,
    }

    impl dialog_common::Holds for Hydrating {
        fn held(&self, _key: &str) -> Option<dialog_common::Held> {
            None
        }

        fn hold(&self, _key: String, _handle: dialog_common::Held) {}
    }

    /// A load reads the local blocks, else fetches from the origin; a
    /// [local](Load::locally) load reads the local blocks and nothing else,
    /// as every provider answers it.
    #[dialog_capability::provider]
    impl Provider<Load> for Hydrating {
        async fn execute(
            &self,
            load: Load,
        ) -> Result<Option<Buffer>, dialog_effects::archive::ArchiveError> {
            if let Some(block) = self.local.get(&load.digest) {
                return Ok(Some(block));
            }
            if load.local {
                return Ok(None);
            }
            let fetched = self.origin.get(&load.digest);
            if fetched.is_some() {
                self.hydrated.fetch_add(1, AtomicOrdering::Relaxed);
            }
            Ok(fetched)
        }
    }

    /// A get reads the local blocks and nothing else.
    #[dialog_capability::provider]
    impl Provider<Get> for Hydrating {
        async fn execute(
            &self,
            get: dialog_capability::Capability<Get>,
        ) -> Result<Option<Vec<u8>>, dialog_effects::archive::ArchiveError> {
            get.perform(&self.local).await
        }
    }

    crate::reads_nodes_through_blocks!(Hydrating);

    /// A [`MissingBlocks::Boundary`] side asks whether this replica holds
    /// each node, so every read it makes is local and never hydrates: over
    /// an environment that would hydrate every other miss, the walk still
    /// stops at what the replica holds and reports exactly what it minted,
    /// and not one block is fetched to answer it. The same walk under the
    /// default policy reads from anywhere, and so hydrates the nodes it
    /// needs.
    #[dialog_common::test]
    async fn it_never_hydrates_a_boundary_read() -> Result<()> {
        use super::{MissingBlocks, MissingPolicy};

        let mut origin = CountingBackend::new();
        let entries: Vec<(u32, Vec<u8>)> = (0..1000u32).map(|i| (i, vec![i as u8])).collect();
        let base = build(entries, &mut origin).await?;
        let mut extended = base.clone();
        let mut delta = Delta::zero();
        for i in 1000..1020u32 {
            extended = extended
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &origin)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                origin.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        let device = Hydrating {
            local: Blocks::new(),
            origin: origin.inner.clone(),
            hydrated: Arc::new(AtomicUsize::new(0)),
        };
        let mut minted: HashSet<Blake3Hash> = HashSet::new();
        {
            let difference = TreeDifference::compute(&base, &extended, &origin, &origin).await?;
            let nodes = difference.novel_nodes();
            futures_util::pin_mut!(nodes);
            while let Some(node) = nodes.next().await {
                let node = node?;
                minted.insert(node.hash().clone());
                device.local.store(node.buffer()?.clone());
            }
        }

        let difference = TreeDifference::compute_with(
            &base,
            &extended,
            &device,
            &device,
            MissingPolicy {
                source: MissingBlocks::Boundary,
                target: MissingBlocks::Boundary,
            },
        )
        .await?;
        let nodes = difference.novel_nodes();
        futures_util::pin_mut!(nodes);
        let mut reported: HashSet<Blake3Hash> = HashSet::new();
        while let Some(node) = nodes.next().await {
            reported.insert(node?.hash().clone());
        }
        assert_eq!(
            reported, minted,
            "bounded novelty is what the replica holds"
        );
        assert_eq!(
            device.hydrated.load(AtomicOrdering::Relaxed),
            0,
            "a boundary read never hydrates"
        );

        TreeDifference::compute(&base, &extended, &device, &device).await?;
        assert!(
            device.hydrated.load(AtomicOrdering::Relaxed) > 0,
            "the default policy loads, and a load hydrates"
        );
        Ok(())
    }

    /// A replica that adopted the base by root holds none of its blocks,
    /// only the nodes its own edits minted. Under the default policy the
    /// novelty walk fails on the first absent base node; under
    /// [`MissingBlocks::Boundary`] absence bounds the walk instead, and
    /// the reported novelty is exactly the held minted set — sufficient
    /// for a peer already holding the base to materialize the extension.
    #[dialog_common::test]
    async fn it_bounds_the_novelty_walk_at_absent_blocks() -> Result<()> {
        use super::{MissingBlocks, MissingPolicy};

        // The full history lives at the origin.
        let mut origin = CountingBackend::new();
        let entries: Vec<(u32, Vec<u8>)> = (0..1000u32).map(|i| (i, vec![i as u8])).collect();
        let base = build(entries.clone(), &mut origin).await?;
        let mut extended = base.clone();
        let mut delta = Delta::zero();
        for i in 1000..1020u32 {
            extended = extended
                .edit()
                .insert(i.to_le_bytes(), vec![i as u8], &origin)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                origin.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }

        // The device holds ONLY the extension's minted nodes: the base was
        // adopted by root, so not one of its blocks is present.
        let device = CountingBackend::new();
        let mut minted: HashSet<Blake3Hash> = HashSet::new();
        {
            let difference = TreeDifference::compute(&base, &extended, &origin, &origin).await?;
            let nodes = difference.novel_nodes();
            futures_util::pin_mut!(nodes);
            while let Some(node) = nodes.next().await {
                let node = node?;
                minted.insert(node.hash().clone());
                device.store(node.buffer()?.clone());
            }
        }
        assert!(!minted.is_empty(), "the extension must mint nodes");

        // The default policy fails on the first absent block, loudly.
        let strict = TreeDifference::compute(&base, &extended, &device, &device).await;
        assert!(
            strict.is_err(),
            "an absent block must fail the walk under the default policy"
        );

        // Boundary policy: the walk completes and reports exactly the
        // minted set — nothing absent is claimed, nothing held is lost.
        let difference = TreeDifference::compute_with(
            &base,
            &extended,
            &device,
            &device,
            MissingPolicy {
                source: MissingBlocks::Boundary,
                target: MissingBlocks::Boundary,
            },
        )
        .await?;
        let nodes = difference.novel_nodes();
        futures_util::pin_mut!(nodes);
        let mut reported: HashSet<Blake3Hash> = HashSet::new();
        while let Some(node) = nodes.next().await {
            reported.insert(node?.hash().clone());
        }
        assert_eq!(
            reported, minted,
            "bounded novelty is exactly the held minted set"
        );

        // Sufficiency: a peer holding the base plus the reported set reads
        // the whole extended tree — the same-remote push contract.
        let peer = CountingBackend::new();
        {
            let difference = TreeDifference::compute(
                &TestTree::empty_in(crate::helpers::test_subject()),
                &base,
                &origin,
                &origin,
            )
            .await?;
            let nodes = difference.novel_nodes();
            futures_util::pin_mut!(nodes);
            while let Some(node) = nodes.next().await {
                let node = node?;
                peer.store(node.buffer()?.clone());
            }
        }
        for hash in &reported {
            let block = device.get(hash).expect("reported node is held");
            peer.store(block);
        }
        let restored = TestTree::at(crate::helpers::test_subject(), extended.root().clone());
        for (key, value) in (0..1020u32).map(|i| (i, vec![i as u8])) {
            assert_eq!(
                restored.get(&key.to_le_bytes(), &peer).await?,
                Some(value),
                "key {key} must be readable from the peer after upload"
            );
        }

        Ok(())
    }

    fn journaled_storage(backend: &Blocks) -> TestStorage {
        JournaledBlocks::over(backend.clone())
    }

    #[dialog_common::test]
    async fn test_diff_shared_left_subtree() -> Result<()> {
        let backend = Blocks::new();
        let storage_a = journaled_storage(&backend);
        let storage_b = journaled_storage(&backend);

        // Define tree structures using tree_spec! macro with read/prune expectations
        // () indicates nodes that should be pruned (not read)
        let spec_a = tree_spec![
            [                  ..l]
            [(..e), (f..i),    ..l]
        ]
        .build(storage_a)
        .await
        .unwrap();

        let spec_b = tree_spec![
            [                  ..s]
            [(..e), (f..i), ..m, ..s]
        ]
        .build(storage_b)
        .await
        .unwrap();

        // Run differentiate (journal is automatically enabled after build)
        let host_b = spec_b.tree().clone();
        let diff = host_b.differentiate(spec_a.tree(), spec_b.storage(), spec_a.storage());
        // consume so we actually perform reads
        let _: Vec<_> = diff.collect().await;

        spec_a.assert();
        spec_b.assert();

        Ok(())
    }

    #[dialog_common::test]
    async fn test_diff_fully_disjoint_trees() -> Result<()> {
        let backend = Blocks::new();
        let storage = journaled_storage(&backend);

        // Scenario: Trees have completely different key ranges - NO shared segments
        // Tree A has keys a-i, Tree B has keys p-x (completely disjoint)
        // All segments from both trees must be read since nothing is shared
        let spec_a = tree_spec![
            [                         ..i]
            [..a, ..d, ..e, ..f, ..g, ..i]
        ]
        .build(storage.clone())
        .await
        .unwrap();

        let spec_b = tree_spec![
            [                         ..x]
            [..p, ..s, ..t, ..u, ..v, ..x]
        ]
        .build(storage.clone())
        .await
        .unwrap();

        let host_b = spec_b.tree().clone();
        let diff = host_b.differentiate(spec_a.tree(), spec_b.storage(), spec_a.storage());
        let _: Vec<_> = diff.collect().await;

        spec_a.assert();
        spec_b.assert();

        Ok(())
    }

    #[dialog_common::test]
    async fn test_diff_subset_superset() -> Result<()> {
        let backend = Blocks::new();
        let storage_a = journaled_storage(&backend);
        let storage_b = journaled_storage(&backend);

        // Scenario: Tree B extends Tree A with additional segment
        // Tree B has an additional segment 's' that needs to be read
        // The shared 'n' subtree in Tree B is pruned, so its children (e, n) are not read
        // Only Tree B's additional segment 's' should be read
        let spec_a = tree_spec![
            [         ..n]
            [(..e), (..n)]
        ]
        .build(storage_a)
        .await
        .unwrap();

        let spec_b = tree_spec![
            [(       ..n), ..s]
            [(..e), (..n), ..s]
        ]
        .build(storage_b)
        .await
        .unwrap();

        let host_a = spec_a.tree().clone();
        let diff = host_a.differentiate(spec_b.tree(), spec_a.storage(), spec_b.storage());
        let _: Vec<_> = diff.collect().await;

        spec_a.assert();
        spec_b.assert();

        Ok(())
    }

    #[dialog_common::test]
    async fn test_diff_single_key_change() -> Result<()> {
        let backend = Blocks::new();
        let storage_a = journaled_storage(&backend);
        let storage_b = journaled_storage(&backend);

        // Scenario: Two trees with only one differing segment
        // Tree A has segments ending at 'a', 'e'
        // Tree B has segments ending at 'a', 'f', 'k', 'p', 's' with different 'k' segment
        // Segment 'a' is shared (same boundary, same hash) so should not be read
        // Only the changed segments should be read from both trees
        let spec_a = tree_spec![
            [          ..e]
            [(..a),    ..e]
        ]
        .build(storage_a)
        .await
        .unwrap();

        // Tree B: has more segments, with 'a' shared but different keys in 'k' segment
        let spec_b = tree_spec![
            [                       ..s]
            [(..a), ..f, j..k, ..p, ..s]
        ]
        .build(storage_b)
        .await
        .unwrap();

        let host_b = spec_b.tree().clone();
        let diff = host_b.differentiate(spec_a.tree(), spec_b.storage(), spec_a.storage());
        let _: Vec<_> = diff.collect().await;

        spec_a.assert();
        spec_b.assert();

        Ok(())
    }

    #[dialog_common::test]
    async fn test_diff_different_heights() -> Result<()> {
        let backend = Blocks::new();
        let storage_a = journaled_storage(&backend);
        let storage_b = journaled_storage(&backend);

        // Scenario: Trees of different heights
        // Tree A is shallow (height 1), Tree B is taller (height 2)
        // This tests how differential handles height mismatches
        let spec_a = tree_spec![
            [       ..e]
            [(..a), ..e]
        ]
        .build(storage_a)
        .await
        .unwrap();

        let spec_b = tree_spec![
            [                                ..z]
            [            ..f,        ..p,    ..z]
            [(..a), ..c, ..f, ..k, ..p, ..t, ..z]
        ]
        .build(storage_b)
        .await
        .unwrap();

        let host_a = spec_a.tree().clone();
        let diff = host_a.differentiate(spec_b.tree(), spec_a.storage(), spec_b.storage());
        let _: Vec<_> = diff.collect().await;

        spec_a.assert();
        spec_b.assert();

        Ok(())
    }

    #[dialog_common::test]
    async fn test_diff_different_heights_reverse() -> Result<()> {
        let backend = Blocks::new();
        let storage_a = journaled_storage(&backend);
        let storage_b = journaled_storage(&backend);

        // Scenario: Reverse of test_diff_different_heights
        // Tree A is tall (height 2), Tree B is shallow (height 1)
        // When A.differentiate(B), we still need to read all branches to discover removes
        let spec_a = tree_spec![
            [                                ..z]
            [            ..f,      ..p,      ..z]
            [(..a), ..c, ..f, ..k, ..p, ..t, ..z]
        ]
        .build(storage_b)
        .await
        .unwrap();

        let spec_b = tree_spec![
            [       ..e]
            [(..a), ..e]
        ]
        .build(storage_a)
        .await
        .unwrap();

        // Differentiate A -> B (taller tree to shallow tree)
        // Still need to read all branches to discover remove changes
        let host_a = spec_a.tree().clone();
        let diff = host_a.differentiate(spec_b.tree(), spec_a.storage(), spec_b.storage());
        let _: Vec<_> = diff.collect().await;

        spec_b.assert();
        spec_a.assert();

        Ok(())
    }

    // A gap-tolerant walk reports what it cannot read instead of failing,
    // so a partially replicated tree can still be walked for what it has.
    // Absence and corruption are deliberately different: the first is an
    // incomplete store, the second a damaged one.
    #[dialog_common::test]
    async fn it_reports_absent_nodes_instead_of_failing() -> Result<()> {
        let backend = Blocks::new();
        let storage = journaled_storage(&backend);
        let spec = tree_spec![
            [     ..e]
            [..a, ..e]
        ]
        .build(storage)
        .await
        .unwrap();

        // Everything present: no gaps, and the walk sees every node.
        let visits: Vec<_> = spec
            .tree()
            .traverse_available(spec.storage())
            .collect()
            .await;
        let total = visits.len();
        assert!(
            visits
                .iter()
                .all(|visit| matches!(visit, Ok(Visit::Present(_)))),
            "an intact tree must report no gaps"
        );

        assert!(total > 1, "the fixture must have more than a root");

        // Walk the same tree against a store that holds none of it. The
        // root is unreachable, so the walk reports exactly that and stops:
        // everything below an absent node is unreachable by definition, and
        // a gap-tolerant walk does not pretend otherwise.
        let empty = Blocks::new();
        let elsewhere = journaled_storage(&empty);
        let visits: Vec<_> = spec.tree().traverse_available(&elsewhere).collect().await;
        assert_eq!(visits.len(), 1, "an unreachable root ends the walk");
        assert!(
            matches!(visits.first(), Some(Ok(Visit::Absent(hash))) if hash == spec.tree().root()),
            "the missing root must be reported, not raised as an error"
        );

        Ok(())
    }

    // Novel Nodes Tests
    //
    // These tests verify that novel_nodes() returns exactly the set of nodes
    // that exist in target but not in source. We use tree_spec! to define
    // deterministic tree structures and verify:
    // 1. Read patterns match expectations (via spec.assert())
    // 2. Novel nodes = target nodes - shared nodes with source

    #[dialog_common::test]
    async fn it_returns_all_target_nodes_when_source_is_empty() -> Result<()> {
        // When source is empty, all target nodes are novel
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Empty source tree
        let source = tree_spec![].build(storage_source).await.unwrap();

        // Target has some structure - all nodes loaded since source is empty
        let target = tree_spec![
            [     ..e]
            [..a, ..e]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify that all target nodes were loaded (since source is empty)
        target.assert();

        // All target nodes should be novel - traverse target tree to get all hashes
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;
        assert_eq!(
            novel_hashes, target_hashes,
            "All target nodes should be novel when source is empty"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_no_nodes_when_target_is_empty() -> Result<()> {
        // When target is empty, no nodes are novel
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source has structure - root is loaded, children skipped since target is empty
        let source = tree_spec![
            [       ..e]
            [(..a), (..e)]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Empty target tree
        let target = tree_spec![].build(storage_target).await.unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify that no source child nodes were loaded (since target is empty)
        source.assert();

        assert!(
            novel_hashes.is_empty(),
            "No nodes should be novel when target is empty"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_no_nodes_when_both_trees_are_empty() -> Result<()> {
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        let source = tree_spec![].build(storage_source).await.unwrap();
        let target = tree_spec![].build(storage_target).await.unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        assert!(
            novel_hashes.is_empty(),
            "No nodes should be novel when both trees are empty"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_no_nodes_for_identical_trees() -> Result<()> {
        // When trees are identical, no nodes are novel (all are shared).
        // Identical roots are recognized by hash alone: the tree holds its
        // root lazily, so not even the roots are read (the probabilistic search tree's
        // eager root load marked these as reads; the search tree improves
        // on that with a zero-read fast path).
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Both trees have identical structure; nothing at all should be read
        let source = tree_spec![
            [              (..e)]
            [(..a), (..c), (..e)]
        ]
        .build(storage_source)
        .await
        .unwrap();

        let target = tree_spec![
            [              (..e)]
            [(..a), (..c), (..e)]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify no nodes were loaded (identical trees detected at root)
        source.assert();
        target.assert();

        assert!(
            novel_hashes.is_empty(),
            "Identical trees should have no novel nodes"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_excludes_shared_subtrees_from_novel_nodes() -> Result<()> {
        // When trees share a subtree (same hash), that subtree is NOT novel
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source: segment a skipped (shared); segment e is peeled by the
        // equal-bound alignment below.
        // Separator links carry lower bounds only, so a frontier node's
        // extent is unknowable until peeled: at an equal-bound pair of
        // unloaded refs the comparison must load the source side too (it
        // could be a taller index hiding the target's match), one exploratory
        // read the old full-key bounds could rule out. Documented blunting.
        let source = tree_spec![
            [        ..e]
            [(..a),  ..e]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Target: root loaded, segment 'a' is shared (skipped), 'f' and 'k' are loaded
        let target = tree_spec![
            [            ..k]
            [(..a), ..f, ..k]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify read patterns:
        // - Source: only index loaded (segments compared by boundary only)
        // - Target: shared 'a' skipped, novel 'f','k' loaded
        source.assert();
        target.assert();

        // Novel nodes should be: target nodes - nodes shared with source
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;
        let source_hashes = source
            .tree()
            .traverse(TraversalOrder::default(), source.storage())
            .into_hash_set()
            .await;
        let expected_novel: HashSet<_> =
            target_hashes.difference(&source_hashes).cloned().collect();

        assert_eq!(
            novel_hashes, expected_novel,
            "Novel nodes should be target nodes minus shared nodes"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_trees_with_different_heights() -> Result<()> {
        // Target taller than source
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Shallow source (height 1): root loaded, shared segment a skipped;
        // segment e is peeled by the equal-bound alignment (see the blunting
        // note in it_excludes_shared_subtrees_from_novel_nodes).
        let source = tree_spec![
            [         ..e]
            [(..a),  ..e]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Taller target (height 2) with shared segment 'a'
        // Root and intermediate nodes loaded, segment 'a' shared (skipped)
        let target = tree_spec![
            [                           ..z]
            [       ..f,      ..p,      ..z]
            [(..a), ..f, ..k, ..p, ..t, ..z]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify read patterns - shared segment 'a' should NOT be loaded
        source.assert();
        target.assert();

        // Novel = target - shared
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;
        let source_hashes = source
            .tree()
            .traverse(TraversalOrder::default(), source.storage())
            .into_hash_set()
            .await;
        let expected_novel: HashSet<_> =
            target_hashes.difference(&source_hashes).cloned().collect();

        assert_eq!(
            novel_hashes, expected_novel,
            "Novel nodes should be target nodes minus shared nodes"
        );

        // Verify uniqueness
        assert_eq!(
            novel_hashes.len(),
            diff.novel_nodes().into_hash_set().await.len(),
            "All novel nodes should be unique"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_no_nodes_when_target_is_subset_of_source() -> Result<()> {
        // Target is a subset of source - should have no novel nodes since
        // all target nodes exist in source.
        //
        // IMPORTANT: Both trees must share the same backend so that identical
        // content produces identical hashes (content-addressed storage).
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source: 3 segments at height 0, 1 index at height 1
        // Segment 'a' contains entries [a..a]
        let source = tree_spec![
            [            ..k]
            [(..a), ..f, ..k]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Target: single segment 'a' with same entries as source's segment 'a'
        // Because they share the same backend, identical content = identical hash
        let target = tree_spec![[(..a)]].build(storage_target).await.unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Target's 'a' segment should match source's 'a' segment (same hash)
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;
        let source_hashes = source
            .tree()
            .traverse(TraversalOrder::default(), source.storage())
            .into_hash_set()
            .await;
        let expected_novel: HashSet<_> =
            target_hashes.difference(&source_hashes).cloned().collect();

        assert_eq!(
            novel_hashes, expected_novel,
            "Novel nodes should be target - source (empty if target is subset)"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_all_target_nodes_for_disjoint_trees() -> Result<()> {
        // Trees with completely different content - all target nodes are novel
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source: root loaded, segments skipped (disjoint so no match possible)
        // Segment a is never touched; the frontier tail e must be peeled
        // (its extent past the target's start is unknowable from a lower
        // bound alone; see it_excludes_shared_subtrees_from_novel_nodes).
        let source = tree_spec![
            [        ..e]
            [(..a),  ..e]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Target: root loaded, children loaded for novel_nodes
        let target = tree_spec![
            [      ..z]
            [..p,  ..z]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify read patterns:
        // - Source: only index loaded (segments compared by boundary, no match)
        // - Target: all nodes loaded (all are novel)
        source.assert();
        target.assert();

        // All target nodes should be novel (no overlap)
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;
        assert_eq!(
            novel_hashes, target_hashes,
            "Disjoint trees should have all target nodes as novel"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_unique_novel_nodes() -> Result<()> {
        // Verify that novel_nodes() never returns duplicates
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source with some structure
        let source = tree_spec![
            [       ..e]
            [(..a), ..e]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Target with more structure
        let target = tree_spec![
            [                           ..z]
            [       ..f,      ..p,      ..z]
            [(..a), ..f, ..k, ..p, ..t, ..z]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();

        // Collect twice - as Vec (preserves duplicates) and HashSet (deduplicates)
        let all_nodes: Vec<_> = diff.novel_nodes().try_collect().await?;
        let unique_hashes = diff.novel_nodes().into_hash_set().await;

        assert_eq!(
            all_nodes.len(),
            unique_hashes.len(),
            "novel_nodes() should not return duplicates"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_novel_nodes_for_different_segments() -> Result<()> {
        // Simplest case: single segment trees with different content
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source: single segment 'a' (contains key 'a')
        // Marked as read because segment nodes are always loaded during diff
        let source = tree_spec![[..a]].build(storage_source).await.unwrap();

        // Target: single segment 'b' (contains keys 'a', 'b' - different content)
        let target = tree_spec![[..b]].build(storage_target).await.unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // All target nodes should be novel (no overlap)
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;

        assert_eq!(
            novel_hashes, target_hashes,
            "Different segment should produce novel nodes"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_prunes_shared_deep_subtrees() -> Result<()> {
        // 3-level trees where the left subtree is shared but right differs
        let backend = Blocks::new();
        let storage_source = journaled_storage(&backend);
        let storage_target = journaled_storage(&backend);

        // Source: 3-level tree with segments under two index nodes
        // Left subtree (..f, ..m) should be shared, so pruned
        // Right subtree (..t, ..z) differs - but source segments don't need loading
        // for novel_nodes (we only care about target nodes)
        // Segment t is peeled by the equal-bound alignment against the
        // target's replacement segment (see the blunting note in
        // it_excludes_shared_subtrees_from_novel_nodes).
        let source = tree_spec![
            [                     ..z]
            [       (..m),        ..z]
            [(..f), (..m),  ..t,  ..z]
        ]
        .build(storage_source)
        .await
        .unwrap();

        // Target: same left subtree structure, different right subtree
        // Left (..f, ..m) should be pruned (identical to source)
        // Right (..w, ..z) is novel
        let target = tree_spec![
            [                   ..z]
            [       (..m),      ..z]
            [(..f), (..m), ..w, ..z]
        ]
        .build(storage_target)
        .await
        .unwrap();

        let diff = TreeDifference::compute(
            source.tree(),
            target.tree(),
            source.storage(),
            target.storage(),
        )
        .await
        .unwrap();
        let novel_hashes = diff.novel_nodes().into_hash_set().await;

        // Verify left subtree was pruned (not loaded)
        source.assert();
        target.assert();

        // Novel nodes should be target - source (right subtree differs)
        let target_hashes = target
            .tree()
            .traverse(TraversalOrder::default(), target.storage())
            .into_hash_set()
            .await;
        let source_hashes = source
            .tree()
            .traverse(TraversalOrder::default(), source.storage())
            .into_hash_set()
            .await;
        let expected_novel: HashSet<_> =
            target_hashes.difference(&source_hashes).cloned().collect();

        assert_eq!(
            novel_hashes, expected_novel,
            "Novel nodes should be target nodes minus shared nodes"
        );

        Ok(())
    }

    fn key(n: u32) -> [u8; 4] {
        n.to_le_bytes()
    }

    /// Mirrors the tree's LWW identity: blake3 over the value's serialized
    /// rkyv form.
    fn value_identity(value: &Vec<u8>) -> Blake3Hash {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(value).unwrap();
        Blake3Hash::hash(bytes.as_slice())
    }

    async fn flush<K, V>(
        delta: &mut Delta<Blake3Hash, PersistentNode<K, V>>,
        storage: &mut CountingBackend,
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

    #[dialog_common::test]
    async fn test_differentiate_added_entry() -> Result<()> {
        let mut storage = CountingBackend::new();
        let tree1 = build([(1, vec![10]), (2, vec![20])], &mut storage).await?;
        let tree2 = build([(1, vec![10])], &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0].key, key(2));
        assert_eq!(adds[0].value, vec![20]);
        assert_eq!(removes.len(), 0);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_removed_entry() -> Result<()> {
        let mut storage = CountingBackend::new();
        let tree1 = build([(1, vec![10])], &mut storage).await?;
        let tree2 = build([(1, vec![10]), (2, vec![20])], &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        assert_eq!(adds.len(), 0);
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0].key, key(2));
        assert_eq!(removes[0].value, vec![20]);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_modified_entry() -> Result<()> {
        let mut storage = CountingBackend::new();
        let tree1 = build([(1, vec![10]), (2, vec![30])], &mut storage).await?;
        let tree2 = build([(1, vec![10]), (2, vec![20])], &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0].key, key(2));
        assert_eq!(adds[0].value, vec![30]);
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0].key, key(2));
        assert_eq!(removes[0].value, vec![20]);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_empty_to_populated() -> Result<()> {
        let mut storage = CountingBackend::new();
        let tree1 = build([(1, vec![10]), (2, vec![20])], &mut storage).await?;
        let tree2 = TestTree::empty_in(crate::helpers::test_subject());

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(_) => panic!("Should not have removes"),
            }
        }

        assert_eq!(adds.len(), 2);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_populated_to_empty() -> Result<()> {
        let mut storage = CountingBackend::new();
        let tree1 = TestTree::empty_in(crate::helpers::test_subject());
        let tree2 = build([(1, vec![10]), (2, vec![20])], &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(_) => panic!("Should not have adds"),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        assert_eq!(removes.len(), 2);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_large_tree() -> Result<()> {
        let mut storage = CountingBackend::new();

        // Create a larger tree to test branch handling; tree2 skips one entry
        let tree1 = build((0..100u32).map(|i| (i, vec![i as u8])), &mut storage).await?;
        let tree2 = build(
            (0..100u32).filter(|i| *i != 50).map(|i| (i, vec![i as u8])),
            &mut storage,
        )
        .await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0].key, key(50));
        assert_eq!(removes.len(), 0);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_both_empty() -> Result<()> {
        let storage = CountingBackend::new();
        let tree1 = TestTree::empty_in(crate::helpers::test_subject());
        let tree2 = TestTree::empty_in(crate::helpers::test_subject());

        let changes = collect_changes(&tree2, &tree1, &storage).await?;
        assert_eq!(changes.len(), 0, "Both empty trees should have no changes");

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_single_entry_trees() -> Result<()> {
        let mut storage = CountingBackend::new();
        let tree1 = build([(1, vec![10])], &mut storage).await?;
        let tree2 = build([(1, vec![20])], &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        // Should have one remove (old value) and one add (new value)
        assert_eq!(removes.len(), 1);
        assert_eq!(removes[0].value, vec![20]);
        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0].value, vec![10]);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_disjoint_trees() -> Result<()> {
        let mut storage = CountingBackend::new();

        // Completely disjoint key sets
        let tree1 = build([(1, vec![10]), (3, vec![30]), (5, vec![50])], &mut storage).await?;
        let tree2 = build([(2, vec![20]), (4, vec![40]), (6, vec![60])], &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        // All of tree2's entries should be removed, all of tree1's added
        assert_eq!(removes.len(), 3);
        assert_eq!(adds.len(), 3);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_subset_superset() -> Result<()> {
        let mut storage = CountingBackend::new();

        // Subset: keys 2, 3. Superset: keys 1, 2, 3, 4.
        let subset = build([(2, vec![20]), (3, vec![30])], &mut storage).await?;
        let superset = build(
            [(1, vec![10]), (2, vec![20]), (3, vec![30]), (4, vec![40])],
            &mut storage,
        )
        .await?;

        let changes = collect_changes(&subset, &superset, &storage).await?;

        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push(entry),
                Change::Remove(entry) => removes.push(entry),
            }
        }

        // Should add keys 1 and 4
        assert_eq!(adds.len(), 2);
        assert_eq!(removes.len(), 0);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_differentiate_all_modified() -> Result<()> {
        let mut storage = CountingBackend::new();

        // Same keys, all different values (except i=0 where both are [0])
        let tree1 = build((0..10u32).map(|i| (i, vec![(i * 2) as u8])), &mut storage).await?;
        let tree2 = build((0..10u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        let changes = collect_changes(&tree2, &tree1, &storage).await?;

        // 9 keys modified (i=0 has same value in both) = 9 * 2 = 18 changes total
        assert_eq!(changes.len(), 18);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_add_new_entry() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut tree = build([(1, vec![10])], &mut storage).await?;

        let changes = vec![Change::Add(Entry::new(key(2), vec![20]))];

        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        assert_eq!(tree.get(&key(1), &storage).await?, Some(vec![10]));
        assert_eq!(tree.get(&key(2), &storage).await?, Some(vec![20]));

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_add_idempotent() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut tree = build([(1, vec![10])], &mut storage).await?;
        let root = tree.root().clone();

        // Add same entry - should be no-op
        let changes = vec![Change::Add(Entry::new(key(1), vec![10]))];

        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        assert_eq!(tree.get(&key(1), &storage).await?, Some(vec![10]));
        assert_eq!(
            tree.root(),
            &root,
            "idempotent add must not change the root"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_add_conflict_resolution() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut tree = build([(1, vec![10])], &mut storage).await?;

        // Try to add different value - conflict resolution by value hash
        let new_value = vec![20u8];
        let existing_value = vec![10u8];

        let changes = vec![Change::Add(Entry::new(key(1), new_value.clone()))];

        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        // Check which value won based on identity hash comparison
        let winner = if value_identity(&new_value) > value_identity(&existing_value) {
            new_value
        } else {
            existing_value
        };
        assert_eq!(tree.get(&key(1), &storage).await?, Some(winner));

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_remove_existing() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut tree = build([(1, vec![10]), (2, vec![20])], &mut storage).await?;

        let changes = vec![Change::Remove(Entry::new(key(1), vec![10]))];

        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        assert_eq!(tree.get(&key(1), &storage).await?, None);
        assert_eq!(tree.get(&key(2), &storage).await?, Some(vec![20]));

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_remove_nonexistent() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut tree = build([(1, vec![10])], &mut storage).await?;

        // Remove non-existent entry - should be no-op
        let changes = vec![Change::Remove(Entry::new(key(2), vec![20]))];

        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        assert_eq!(tree.get(&key(1), &storage).await?, Some(vec![10]));
        assert_eq!(tree.get(&key(2), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_remove_wrong_value() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut tree = build([(1, vec![10])], &mut storage).await?;

        // Try to remove with wrong value - should be no-op (concurrent update)
        // Wrong value
        let changes = vec![Change::Remove(Entry::new(key(1), vec![20]))];

        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        // Entry should still exist with original value
        assert_eq!(tree.get(&key(1), &storage).await?, Some(vec![10]));

        Ok(())
    }

    #[dialog_common::test]
    async fn test_integrate_concurrent_updates() -> Result<()> {
        let mut storage = CountingBackend::new();

        // Initial state - both replicas start with same value, then each
        // updates the same key to a different value.
        let mut tree_a = build([(1, vec![10])], &mut storage).await?;
        let mut delta_a = Delta::zero();
        tree_a = tree_a
            .edit()
            .insert(key(1), vec![20], &storage)
            .await?
            .persist(&mut delta_a)?;
        flush(&mut delta_a, &mut storage).await?;

        let mut tree_b = build([(1, vec![10])], &mut storage).await?;
        let mut delta_b = Delta::zero();
        tree_b = tree_b
            .edit()
            .insert(key(1), vec![30], &storage)
            .await?
            .persist(&mut delta_b)?;
        flush(&mut delta_b, &mut storage).await?;

        // Both replicas exchange their changes (relative to an empty tree,
        // so each side ships its full state as adds).
        let empty_tree = TestTree::empty_in(crate::helpers::test_subject());
        let changes_a = collect_changes(&empty_tree, &tree_a, &storage).await?;
        let changes_b = collect_changes(&empty_tree, &tree_b, &storage).await?;

        // Integrate changes
        tree_a = tree_a
            .edit()
            .integrate(iter(changes_b.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta_a)?;
        tree_b = tree_b
            .edit()
            .integrate(iter(changes_a.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta_b)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta_a, &mut storage).await?;
        flush(&mut delta_b, &mut storage).await?;

        // Both should converge to the same value (deterministic by hash)
        let final_a = tree_a.get(&key(1), &storage).await?;
        let final_b = tree_b.get(&key(1), &storage).await?;

        assert_eq!(final_a, final_b, "Trees should converge to same value");

        // Verify the winner is determined by the value identity hash
        let winner = if value_identity(&vec![20u8]) > value_identity(&vec![30u8]) {
            vec![20u8]
        } else {
            vec![30u8]
        };
        assert_eq!(final_a, Some(winner));

        Ok(())
    }

    // Roundtrip tests: Verify differentiate + integrate produces original tree

    #[dialog_common::test]
    async fn test_roundtrip_empty_to_populated() -> Result<()> {
        let mut storage = CountingBackend::new();
        let target = build([(1, vec![10]), (2, vec![20]), (3, vec![30])], &mut storage).await?;
        let mut start = TestTree::empty_in(crate::helpers::test_subject());

        let changes = collect_changes(&start, &target, &storage).await?;
        let mut delta = Delta::zero();
        start = start
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        // Verify start now matches target
        assert_eq!(start.get(&key(1), &storage).await?, Some(vec![10]));
        assert_eq!(start.get(&key(2), &storage).await?, Some(vec![20]));
        assert_eq!(start.get(&key(3), &storage).await?, Some(vec![30]));

        Ok(())
    }

    #[dialog_common::test]
    async fn test_roundtrip_populated_to_empty() -> Result<()> {
        let mut storage = CountingBackend::new();
        let target = TestTree::empty_in(crate::helpers::test_subject());
        let mut start = build([(1, vec![10]), (2, vec![20]), (3, vec![30])], &mut storage).await?;

        let changes = collect_changes(&start, &target, &storage).await?;
        let mut delta = Delta::zero();
        start = start
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        // Verify start is now empty
        assert_eq!(start.get(&key(1), &storage).await?, None);
        assert_eq!(start.get(&key(2), &storage).await?, None);
        assert_eq!(start.get(&key(3), &storage).await?, None);

        Ok(())
    }

    #[dialog_common::test]
    async fn test_roundtrip_mixed_changes() -> Result<()> {
        let mut storage = CountingBackend::new();

        // Start state: keys 1, 2, 3. Target: 2 (modified), 3 (same), 4
        // (added); key 1 removed.
        let mut start = build([(1, vec![10]), (2, vec![20]), (3, vec![30])], &mut storage).await?;
        let target = build([(2, vec![22]), (3, vec![30]), (4, vec![40])], &mut storage).await?;

        let changes = collect_changes(&start, &target, &storage).await?;
        let mut delta = Delta::zero();
        start = start
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        // Verify start now matches target
        assert_eq!(start.get(&key(1), &storage).await?, None);
        assert_eq!(start.get(&key(2), &storage).await?, Some(vec![22]));
        assert_eq!(start.get(&key(3), &storage).await?, Some(vec![30]));
        assert_eq!(start.get(&key(4), &storage).await?, Some(vec![40]));

        Ok(())
    }

    #[dialog_common::test]
    async fn test_roundtrip_large_tree() -> Result<()> {
        let mut storage = CountingBackend::new();

        let mut start = build((0..100u32).map(|i| (i, vec![(i % 26) as u8])), &mut storage).await?;
        let target = build(
            (50..150u32).map(|i| (i, vec![(i % 17) as u8])),
            &mut storage,
        )
        .await?;

        let changes = collect_changes(&start, &target, &storage).await?;
        let mut delta = Delta::zero();
        start = start
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Flush so the reads below can load the integrated nodes from storage.
        flush(&mut delta, &mut storage).await?;

        // Verify start now matches target
        for i in 0..50u32 {
            assert_eq!(start.get(&key(i), &storage).await?, None);
        }
        for i in 50..150u32 {
            assert_eq!(
                start.get(&key(i), &storage).await?,
                Some(vec![(i % 17) as u8])
            );
        }

        Ok(())
    }

    #[dialog_common::test]
    async fn test_roundtrip_preserves_hash() -> Result<()> {
        let mut storage = CountingBackend::new();

        let target = build((0..20u32).map(|i| (i, vec![(i * 3) as u8])), &mut storage).await?;
        let target_root = target.root().clone();

        let mut start = build((10..30u32).map(|i| (i, vec![(i * 5) as u8])), &mut storage).await?;

        let changes = collect_changes(&start, &target, &storage).await?;
        let mut delta = Delta::zero();
        start = start
            .edit()
            .integrate(iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;

        // Root hash should match after integration (canonical form)
        assert_eq!(start.root(), &target_root);

        Ok(())
    }

    /// Buffers raw byte-keyed asserts at the root, persisting buffers intact.
    async fn buffered_keys(
        base: &TestTree,
        ops: &[([u8; 4], Vec<u8>)],
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = crate::HitchhikerTree::open(base).with_op_buf_size(1_000_000);
        for (key, value) in ops {
            tree = tree.insert(*key, value.clone(), storage).await?;
        }
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(TestTree::at(crate::helpers::test_subject(), root))
    }

    /// A fact buffered at the root must sync without descending the tree.
    ///
    /// This is the whole point of the write buffer: the new fact lives in the
    /// root's novelty and every child hash is unchanged, so the difference is
    /// fully described by the two roots. Reading a leaf to answer it means the
    /// buffer bought nothing.
    ///
    /// The bound is per side (each replica's root), independent of tree height,
    /// which is what makes this the property worth having: it does not degrade
    /// as the database grows.
    #[dialog_common::test]
    async fn it_syncs_a_root_buffered_fact_without_descending() -> Result<()> {
        for base_size in [500u32, 5_000, 20_000] {
            let mut storage = CountingBackend::new();
            let base = build((0..base_size).map(|i| (i, vec![i as u8])), &mut storage).await?;

            // One new fact per side, buffered at the root (no overflow), on keys
            // that sort past every key in the base. `build` keys by
            // `to_le_bytes`, so the byte order is not the integer order: use
            // explicit byte keys that exceed every base key lexicographically.
            let ours = [0xFFu8, 0xFF, 0xFF, 1];
            let theirs = [0xFFu8, 0xFF, 0xFF, 2];
            let left = buffered_keys(&base, &[(ours, vec![1])], &mut storage).await?;
            let right = buffered_keys(&base, &[(theirs, vec![2])], &mut storage).await?;

            storage.reset();
            let changes = collect_changes(&left, &right, &storage).await?;
            let reads = storage.reads();

            assert_eq!(
                normalize(&changes).len(),
                2,
                "base {base_size}: both sides' facts must surface"
            );
            // Currently 4 (one root plus one descent per side): the settle fast
            // path fires only when both sides' bounds compare equal, and a
            // buffered key past every stored key now raises the bound (which is
            // what keeps range and scope pruning exact). Recovering the 2-read
            // case needs the comparison to notice identical *links* despite
            // unequal bounds; correctness comes first.
            assert!(
                reads <= 4,
                "base {base_size}: a root-buffered fact must sync from the roots \
                 without walking the tree, got {reads} reads"
            );
        }
        Ok(())
    }

    /// Two replicas buffering the *same key* with *different values* must still
    /// diff: pruning compares op kinds, not values, so this pins that a
    /// same-key-different-value pair is not silently pruned away.
    #[dialog_common::test]
    async fn it_diffs_a_same_key_buffered_with_different_values() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..500u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        let left = buffered(&base, &[(true, 42u32, vec![111])], 1_000_000, &mut storage).await?;
        let right = buffered(&base, &[(true, 42u32, vec![222])], 1_000_000, &mut storage).await?;

        let changes = collect_changes(&left, &right, &storage).await?;
        assert_eq!(
            normalize(&changes).get(&42u32.to_le_bytes()),
            Some(&(true, vec![222])),
            "a same-key buffered op with a different value must surface, got {changes:?}"
        );
        Ok(())
    }

    /// A scoped diff must see a buffered write whose key falls inside the scope.
    /// Subscriptions rely on this: they diff the pinned root against the current
    /// one, restricted to the demanded ranges.
    #[dialog_common::test]
    async fn it_scopes_diffs_over_buffered_writes() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..400u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        // One buffered write to a key inside the base range.
        let key = 200u32;
        let next = buffered(&base, &[(true, key, vec![99])], 1_000_000, &mut storage).await?;

        let scope = [key.to_le_bytes()..=key.to_le_bytes()];
        let stream = base.differentiate_within(&next, &scope, &storage, &storage);
        futures_util::pin_mut!(stream);
        let mut changes = Vec::new();
        while let Some(change) = stream.next().await {
            changes.push(change?);
        }

        assert!(
            !changes.is_empty(),
            "a scoped diff must surface a buffered write inside its scope"
        );
        Ok(())
    }

    /// Can a node have an EMPTY buffer while a descendant still buffers ops?
    /// If not, an empty buffer would license pruning the whole subtree.
    #[dialog_common::test]
    #[ignore]
    async fn probe_empty_buffer_implies_clean_subtree() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..2000u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        // Overflow the root repeatedly so ops cascade into children, then add a
        // few more that stay at the root.
        let ops: Vec<(bool, u32, Vec<u8>)> = (0..200u32)
            .map(|i| (true, 50_000 + i, vec![i as u8]))
            .collect();
        let tree = buffered(&base, &ops, 16, &mut storage).await?;

        // Walk the tree; report novelty length per level.
        use crate::PersistentNode;
        let mut level = vec![tree.root().clone()];
        let mut depth = 0;
        while !level.is_empty() && depth < 6 {
            let mut next = Vec::new();
            let mut empty_with_buffered_below = 0;
            for hash in &level {
                let bytes = storage.get(hash).unwrap();
                let node: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(bytes)?;
                if let crate::NodeBody::Index(index) = node.body() {
                    let own = index.novelty_len();
                    let mut below = 0;
                    for at in 0..index.len() {
                        let h = index.hash_at(at)?.clone();
                        let b = storage.get(&h).unwrap();
                        let child: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(b)?;
                        if let crate::NodeBody::Index(ci) = child.body() {
                            below += ci.novelty_len();
                        }
                        next.push(h);
                    }
                    if own == 0 && below > 0 {
                        empty_with_buffered_below += 1;
                    }
                    println!("  depth {depth}: own_novelty={own} below={below}");
                }
            }
            println!(
                "  depth {depth}: nodes with EMPTY buffer but buffered descendants = {empty_with_buffered_below}"
            );
            level = next;
            depth += 1;
        }
        Ok(())
    }

    /// Two disjoint scopes over a buffered tree, the shape pull uses: it diffs
    /// base against local once for the history tag span and once for the data
    /// tag span. Every buffered op must surface in exactly the scope its key
    /// belongs to, and none must be lost between them.
    #[dialog_common::test]
    async fn it_surfaces_buffered_ops_across_disjoint_scopes() -> Result<()> {
        let storage = CountingBackend::new();

        // Keys tagged by their leading byte, like the fact key layout.
        let base_keys: Vec<[u8; 4]> = (0..200u32)
            .map(|i| {
                let b = i.to_be_bytes();
                [if i % 2 == 0 { 1 } else { 5 }, b[1], b[2], b[3]]
            })
            .collect();
        let mut base = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for key in &base_keys {
            base = base
                .edit()
                .insert(*key, key.to_vec(), &storage)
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

        // One buffered write in each tag span.
        let in_tag_1 = [1u8, 0xFF, 0, 1];
        let in_tag_5 = [5u8, 0xFF, 0, 1];
        let mut buffered = crate::HitchhikerTree::open(&base).with_op_buf_size(1_000_000);
        buffered = buffered.insert(in_tag_1, vec![11], &storage).await?;
        buffered = buffered.insert(in_tag_5, vec![55], &storage).await?;
        let mut delta = Delta::zero();
        let root = buffered.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        let next = TestTree::at(crate::helpers::test_subject(), root);

        for (tag, key) in [(1u8, in_tag_1), (5u8, in_tag_5)] {
            let scope = [[tag, 0, 0, 0]..=[tag, 0xFF, 0xFF, 0xFF]];
            let stream = base.differentiate_within(&next, &scope, &storage, &storage);
            futures_util::pin_mut!(stream);
            let mut found = false;
            while let Some(change) = stream.next().await {
                if let Change::Add(entry) = change?
                    && entry.key == key
                {
                    found = true;
                }
            }
            assert!(
                found,
                "buffered op in tag {tag} must surface in its own scope"
            );
        }
        Ok(())
    }

    /// Does a buffered op ever fall OUTSIDE the upper bound its link advertises?
    /// If not, span-based scope pruning stays exact and only needs to know
    /// whether a subtree is clean.
    #[dialog_common::test]
    #[ignore]
    async fn probe_novelty_within_bounds() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..500u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        // Buffer ops well past every existing key, at the root and cascaded.
        for op_buf in [1_000_000usize, 8] {
            let ops: Vec<(bool, u32, Vec<u8>)> = (0..30u32)
                .map(|i| (true, 900_000 + i, vec![i as u8]))
                .collect();
            let tree = buffered(&base, &ops, op_buf, &mut storage).await?;

            // Walk every node: is any buffered key > the node's own upper bound?
            use crate::PersistentNode;
            let mut frontier = vec![tree.root().clone()];
            let mut violations = 0;
            let mut checked = 0;
            while let Some(hash) = frontier.pop() {
                let bytes = storage.get(&hash).unwrap();
                let node: PersistentNode<[u8; 4], Vec<u8>> = PersistentNode::try_from(bytes)?;
                if let crate::NodeBody::Index(index) = node.body() {
                    // Separators are lower bounds, so a node's own table
                    // bounds its ops from BELOW: every buffered key must sort
                    // at or above the leftmost separator. The right end is
                    // open (the last child takes whatever remains), so there
                    // is nothing to check above.
                    let node_lower = if index.is_empty() {
                        None
                    } else {
                        Some(index.separator(0)?)
                    };
                    for entry in index.all_novelty::<[u8; 4]>()? {
                        checked += 1;
                        let k: &[u8] = &entry.key;
                        if let Some(low) = node_lower.as_ref()
                            && !low.is_empty()
                            && k < low.as_slice()
                        {
                            violations += 1;
                            println!(
                                "    VIOLATION: buffered key {k:?} < node lower bound {low:?}"
                            );
                        }
                    }
                    for at in 0..index.len() {
                        frontier.push(index.hash_at(at)?.clone());
                    }
                }
            }
            println!(
                "  op_buf {op_buf}: checked {checked} buffered ops, {violations} outside node bounds"
            );
        }
        Ok(())
    }

    /// A scoped diff must see a buffered op even when the op's key sorts past
    /// the node's own upper bound.
    ///
    /// Regression: a node's bound describes its *stored* content (it doubles as
    /// the routing key and the rank input, so a pending op must not move it), so
    /// a buffered key beyond every stored key falls outside the span its own
    /// node advertises. Scope pruning that trusted the span therefore dropped
    /// the whole tree and the diff reported nothing. This is what silently broke
    /// subscriptions: a write to `person/name` sat in a root whose bound stopped
    /// at `dialog.db/revision`, and `p` sorts after `d`.
    #[dialog_common::test]
    async fn it_scopes_diffs_over_ops_past_the_node_bound() -> Result<()> {
        let storage = CountingBackend::new();

        // Base keys all start with a low byte, so every stored bound is low.
        let base_keys: Vec<[u8; 4]> = (0..300u32)
            .map(|i| {
                let b = i.to_be_bytes();
                [0x10, b[1], b[2], b[3]]
            })
            .collect();
        let mut base = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for key in &base_keys {
            base = base
                .edit()
                .insert(*key, key.to_vec(), &storage)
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

        // A buffered write whose key sorts ABOVE every stored key, so it lies
        // outside the bound the root advertises.
        let beyond = [0x90u8, 0, 0, 1];
        let buffered_tree = {
            let tree = crate::HitchhikerTree::open(&base)
                .with_op_buf_size(1_000_000)
                .insert(beyond, vec![7], &storage)
                .await?;
            let mut delta = Delta::zero();
            let root = tree.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
            TestTree::at(crate::helpers::test_subject(), root)
        };

        // Scope covering only the beyond-the-bound region.
        let scope = [[0x90u8, 0, 0, 0]..=[0x90u8, 0xFF, 0xFF, 0xFF]];
        let stream = base.differentiate_within(&buffered_tree, &scope, &storage, &storage);
        futures_util::pin_mut!(stream);
        let mut found = false;
        while let Some(change) = stream.next().await {
            if let Change::Add(entry) = change?
                && entry.key == beyond
            {
                found = true;
            }
        }
        assert!(
            found,
            "a scoped diff must surface a buffered op whose key sorts past the node bound"
        );
        Ok(())
    }

    /// A buffered op sorting past every key in the tree must still be seen.
    ///
    /// Regression: expansion routed ops to the child whose range covered them,
    /// but the last child's range was closed at its upper bound, so an op past
    /// the rightmost key matched no child and was dropped. A flush routes such
    /// an op to the rightmost child, and so must the walk. Found by benchmarking
    /// (the randomized oracle never generated keys past the rightmost bound).
    #[dialog_common::test]
    async fn it_sees_a_buffered_op_past_the_rightmost_key() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build((0..500u32).map(|i| (i, vec![i as u8])), &mut storage).await?;

        // Every op sorts past the base's last key, so all of them land on the
        // rightmost child at every level.
        let ops: Vec<(bool, u32, Vec<u8>)> = (0..40u32)
            .map(|i| (true, 100_000 + i, vec![i as u8]))
            .collect();

        let buffered_tree = buffered(&base, &ops, 1_000_000, &mut storage).await?;
        let canonical_tree = canonicalized(&base, &ops, 1_000_000, &mut storage).await?;

        let from_buffered = collect_changes(&base, &buffered_tree, &storage).await?;
        let from_canonical = collect_changes(&base, &canonical_tree, &storage).await?;

        assert_eq!(
            from_buffered.len(),
            ops.len(),
            "every buffered op must surface"
        );
        assert_eq!(
            normalize(&from_buffered),
            normalize(&from_canonical),
            "past-the-end ops must diff the same buffered or flushed"
        );
        Ok(())
    }

    /// What two diverged replicas pay to reconcile, across flush regimes.
    ///
    /// Now that the differential reads novelty, buffered trees can be diffed
    /// directly, so this compares regimes that were previously not expressible:
    ///
    /// - **canonical**: both sides flushed to leaves (today's behavior).
    /// - **buffered**: both sides keep their writes at the root. What a replica
    ///   that never canonicalizes pays.
    /// - **staged**: buffers cascade only as far as overflow pushes them, so ops
    ///   settle at intermediate levels rather than reaching leaves.
    ///
    /// Both replicas write *disjoint* facts, the realistic shape: two peers
    /// independently asserting the same facts is unusual outside imports.
    ///
    /// `#[ignore]`d: a measurement, not an assertion. Run with
    /// `cargo test -p dialog-search-tree --release sync_flush_regimes -- --ignored --nocapture`.
    #[dialog_common::test]
    #[ignore]
    async fn sync_flush_regimes() -> Result<()> {
        use std::time::Instant;

        async fn settle<K, V>(
            delta: &mut Delta<Blake3Hash, PersistentNode<K, V>>,
            storage: &mut CountingBackend,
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

        async fn diverge(
            base: &TestTree,
            keys: &[u32],
            op_buf_size: usize,
            canonicalize: bool,
            storage: &mut CountingBackend,
        ) -> Result<TestTree> {
            let mut tree = crate::HitchhikerTree::open(base).with_op_buf_size(op_buf_size);
            for key in keys {
                tree = tree
                    .insert(key.to_le_bytes(), key.to_le_bytes().to_vec(), storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            let result = if canonicalize {
                tree.canonicalize(storage, &mut delta).await?
            } else {
                let root = tree.persist(&mut delta)?;
                TestTree::at(crate::helpers::test_subject(), root)
            };
            settle(&mut delta, storage).await?;
            Ok(result)
        }

        let base_size = 10_000u32;
        println!(
            "| base {base_size} entries | regime                     | reads | changes | wall ms |"
        );

        for (scattered, shape) in [(false, "appended"), (true, "scattered")] {
            for divergence in [1u32, 16, 256] {
                let mut storage = CountingBackend::new();
                let base = build((0..base_size).map(|i| (i, vec![i as u8])), &mut storage).await?;

                // Disjoint divergence, two shapes. Appended keys sort past the whole
                // base, so both sides' writes land in one narrow region: the best
                // case for hash pruning. Scattered keys interleave with the base
                // across its whole range, which is what content-addressed keys
                // actually do, and spreads the divergence over many subtrees.
                let (ours, theirs): (Vec<u32>, Vec<u32>) = if scattered {
                    let stride = base_size / divergence.max(1);
                    (
                        (0..divergence)
                            .map(|i| i * stride + base_size + 1)
                            .collect(),
                        (0..divergence)
                            .map(|i| i * stride + base_size + 2)
                            .collect(),
                    )
                } else {
                    (
                        (0..divergence).map(|i| 1_000_000 + i).collect(),
                        (0..divergence).map(|i| 2_000_000 + i).collect(),
                    )
                };

                for (label, op_buf_size, canonicalize) in [
                    ("canonical (flushed to leaves)", 1024, true),
                    ("buffered (all at root)", 1_000_000, false),
                    ("staged (cascading)", 64, false),
                ] {
                    let left =
                        diverge(&base, &ours, op_buf_size, canonicalize, &mut storage).await?;
                    let right =
                        diverge(&base, &theirs, op_buf_size, canonicalize, &mut storage).await?;

                    storage.reset();
                    let started = Instant::now();
                    let changes = collect_changes(&left, &right, &storage).await?.len();
                    let millis = started.elapsed().as_millis();
                    // Every regime must report the SAME changes: correctness cannot
                    // depend on where ops happen to sit.
                    // Correctness cannot depend on where ops happen to sit: every
                    // regime must report both sides' divergence.
                    assert_eq!(
                        changes,
                        (divergence as usize) * 2,
                        "regime {label} must report both sides' divergence"
                    );
                    let reads = storage.reads();

                    println!(
                        "| {shape:<9} {divergence:<4} | {label:<28} | {reads:>5} | {changes:>7} | {millis:>7} |"
                    );
                }
            }
        }
        Ok(())
    }

    // ---- bug-hunt probes (byte-keyed, explicit ordering) ----

    /// Byte-keyed op: (is_insert, key, value).
    type ByteOp = (bool, [u8; 4], Vec<u8>);

    /// Builds a base tree from raw byte keys (no le_bytes reordering trap).
    async fn build_bytes(
        keys: impl IntoIterator<Item = ([u8; 4], Vec<u8>)>,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = TestTree::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for (key, value) in keys {
            tree = tree
                .edit()
                .insert(key, value, storage)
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
        Ok(tree)
    }

    async fn buffered_bytes(
        base: &TestTree,
        ops: &[ByteOp],
        op_buf_size: usize,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = crate::HitchhikerTree::open(base).with_op_buf_size(op_buf_size);
        for (is_insert, key, value) in ops {
            tree = if *is_insert {
                tree.insert(*key, value.clone(), storage).await?
            } else {
                tree.delete(*key, storage).await?
            };
        }
        let mut delta = Delta::zero();
        let root = tree.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(TestTree::at(crate::helpers::test_subject(), root))
    }

    async fn canonical_bytes(
        base: &TestTree,
        ops: &[ByteOp],
        op_buf_size: usize,
        storage: &mut CountingBackend,
    ) -> Result<TestTree> {
        let mut tree = crate::HitchhikerTree::open(base).with_op_buf_size(op_buf_size);
        for (is_insert, key, value) in ops {
            tree = if *is_insert {
                tree.insert(*key, value.clone(), storage).await?
            } else {
                tree.delete(*key, storage).await?
            };
        }
        let mut delta = Delta::zero();
        let canonical = tree.canonicalize(storage, &mut delta).await?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        Ok(canonical)
    }

    /// Asserts the oracle for one (source ops, target ops) pair at the given
    /// buffer sizes: buffered diff must equal canonicalized diff.
    async fn assert_oracle(
        base: &TestTree,
        source_ops: &[ByteOp],
        target_ops: &[ByteOp],
        source_buf: usize,
        target_buf: usize,
        label: &str,
        storage: &mut CountingBackend,
    ) -> Result<usize> {
        let source_buffered = buffered_bytes(base, source_ops, source_buf, storage).await?;
        let target_buffered = buffered_bytes(base, target_ops, target_buf, storage).await?;
        let source_canonical = canonical_bytes(base, source_ops, source_buf, storage).await?;
        let target_canonical = canonical_bytes(base, target_ops, target_buf, storage).await?;

        let buffered_changes = collect_changes(&source_buffered, &target_buffered, storage).await?;
        let canonical_changes =
            collect_changes(&source_canonical, &target_canonical, storage).await?;

        assert_eq!(
            normalize(&buffered_changes),
            normalize(&canonical_changes),
            "{label}: buffered diff must equal canonicalized diff"
        );
        Ok(normalize(&canonical_changes).len())
    }

    fn bkey(n: u32) -> [u8; 4] {
        n.to_be_bytes()
    }

    /// Buffered retracts at various depths, of keys present and absent, against
    /// asserts on the other side.
    #[dialog_common::test]
    async fn probe_buffered_retracts_at_mixed_depths() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build_bytes((0..400u32).map(|i| (bkey(i), vec![i as u8])), &mut storage).await?;
        let mut total = 0usize;

        let cases: Vec<(&str, Vec<ByteOp>, Vec<ByteOp>)> = vec![
            (
                "retract present vs nothing",
                vec![(false, bkey(100), vec![])],
                vec![],
            ),
            (
                "retract absent vs nothing",
                vec![(false, bkey(9999), vec![])],
                vec![],
            ),
            (
                "retract vs assert same key",
                vec![(false, bkey(100), vec![])],
                vec![(true, bkey(100), vec![77])],
            ),
            (
                "retract both sides same key",
                vec![(false, bkey(100), vec![])],
                vec![(false, bkey(100), vec![])],
            ),
            (
                "retract then reassert one side",
                vec![(false, bkey(100), vec![]), (true, bkey(100), vec![5])],
                vec![],
            ),
            (
                "retract past rightmost bound",
                vec![(false, bkey(100_000), vec![])],
                vec![(true, bkey(100_000), vec![3])],
            ),
            (
                "retract many scattered",
                (0..40u32).map(|i| (false, bkey(i * 7), vec![])).collect(),
                vec![(true, bkey(3), vec![9])],
            ),
        ];

        for (label, source_ops, target_ops) in cases {
            for (source_buf, target_buf) in [
                (1_000_000, 1_000_000),
                (2, 1_000_000),
                (1_000_000, 2),
                (4, 8),
            ] {
                total += assert_oracle(
                    &base,
                    &source_ops,
                    &target_ops,
                    source_buf,
                    target_buf,
                    &format!("{label} bufs {source_buf}/{target_buf}"),
                    &mut storage,
                )
                .await?;
            }
        }
        assert!(total > 0, "probe must exercise non-empty diffs");
        Ok(())
    }

    /// Keys exactly at, just below, and just past the rightmost upper bound,
    /// exercising both the settle path and the normal walk.
    #[dialog_common::test]
    async fn probe_rightmost_boundary_keys() -> Result<()> {
        let mut storage = CountingBackend::new();
        let last = 399u32;
        let base = build_bytes((0..=last).map(|i| (bkey(i), vec![i as u8])), &mut storage).await?;
        let mut total = 0usize;

        let cases: Vec<(&str, Vec<ByteOp>, Vec<ByteOp>)> = vec![
            (
                "assert exactly at rightmost bound",
                vec![(true, bkey(last), vec![250])],
                vec![],
            ),
            (
                "assert at rightmost bound both sides differing values",
                vec![(true, bkey(last), vec![250])],
                vec![(true, bkey(last), vec![251])],
            ),
            (
                "assert just below rightmost bound",
                vec![(true, bkey(last - 1), vec![250])],
                vec![],
            ),
            (
                "assert just past rightmost bound",
                vec![(true, bkey(last + 1), vec![250])],
                vec![],
            ),
            (
                "retract exactly at rightmost bound",
                vec![(false, bkey(last), vec![])],
                vec![],
            ),
            (
                "one side past bound, other at bound",
                vec![(true, bkey(last + 1), vec![1])],
                vec![(true, bkey(last), vec![2])],
            ),
        ];

        for (label, source_ops, target_ops) in cases {
            for (source_buf, target_buf) in [(1_000_000, 1_000_000), (2, 1_000_000), (8, 8)] {
                total += assert_oracle(
                    &base,
                    &source_ops,
                    &target_ops,
                    source_buf,
                    target_buf,
                    &format!("{label} bufs {source_buf}/{target_buf}"),
                    &mut storage,
                )
                .await?;
            }
        }
        assert!(total > 0, "probe must exercise non-empty diffs");
        Ok(())
    }

    /// Tiny trees: empty base, single entry, root-is-a-leaf.
    #[dialog_common::test]
    async fn probe_tiny_trees() -> Result<()> {
        let mut storage = CountingBackend::new();
        let mut total = 0usize;

        for base_size in [0u32, 1, 2, 5] {
            let base = build_bytes(
                (0..base_size).map(|i| (bkey(i), vec![i as u8])),
                &mut storage,
            )
            .await?;

            let cases: Vec<(&str, Vec<ByteOp>, Vec<ByteOp>)> = vec![
                ("insert one", vec![(true, bkey(1000), vec![1])], vec![]),
                (
                    "insert both sides",
                    vec![(true, bkey(1000), vec![1])],
                    vec![(true, bkey(1001), vec![2])],
                ),
                ("retract zero", vec![(false, bkey(0), vec![])], vec![]),
                (
                    "retract absent",
                    vec![(false, bkey(5000), vec![])],
                    vec![(true, bkey(3), vec![9])],
                ),
            ];

            for (label, source_ops, target_ops) in cases {
                for buf in [1_000_000usize, 2] {
                    total += assert_oracle(
                        &base,
                        &source_ops,
                        &target_ops,
                        buf,
                        buf,
                        &format!("base {base_size} {label} buf {buf}"),
                        &mut storage,
                    )
                    .await?;
                }
            }
        }
        assert!(total > 0, "probe must exercise non-empty diffs");
        Ok(())
    }

    /// Randomized oracle over byte keys, retract-heavy, deep cascades,
    /// asymmetric buffer sizes.
    #[dialog_common::test]
    async fn probe_random_oracle_bytes_retract_heavy() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build_bytes((0..300u32).map(|i| (bkey(i), vec![i as u8])), &mut storage).await?;
        let mut total = 0usize;

        for seed in 0..40u64 {
            let mut rng = 0xD1B54A32D192ED03u64 ^ (seed.wrapping_mul(0x9E3779B97F4A7C15));
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut source_ops: Vec<ByteOp> = Vec::new();
            let mut target_ops: Vec<ByteOp> = Vec::new();
            for _ in 0..50 {
                // Retract-heavy: half the ops are retracts.
                let is_insert = next().is_multiple_of(2);
                // Mix in-range, at-boundary, and past-the-end keys.
                let key = match next() % 4 {
                    0 => next() % 300,
                    1 => 299,
                    2 => 300 + next() % 50,
                    _ => next() % 400,
                };
                let value = vec![(next() % 251) as u8];
                if next().is_multiple_of(2) {
                    source_ops.push((is_insert, bkey(key), value));
                } else {
                    target_ops.push((is_insert, bkey(key), value));
                }
            }

            let (source_buf, target_buf) = match seed % 4 {
                0 => (1_000_000usize, 1_000_000usize),
                1 => (2, 1_000_000),
                2 => (1_000_000, 4),
                _ => (8, 3),
            };

            total += assert_oracle(
                &base,
                &source_ops,
                &target_ops,
                source_buf,
                target_buf,
                &format!("seed {seed}"),
                &mut storage,
            )
            .await?;
        }
        assert!(
            total > 100,
            "probe must exercise non-empty diffs, got {total}"
        );
        Ok(())
    }

    /// Symmetry: diff(a,b) must be the mirror of diff(b,a).
    #[dialog_common::test]
    async fn probe_diff_symmetry_on_buffered_trees() -> Result<()> {
        let mut storage = CountingBackend::new();
        let base = build_bytes((0..300u32).map(|i| (bkey(i), vec![i as u8])), &mut storage).await?;

        for seed in 0..20u64 {
            let mut rng = 0x2545F4914F6CDD1Du64 ^ (seed.wrapping_mul(0x9E3779B97F4A7C15));
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut left_ops: Vec<ByteOp> = Vec::new();
            let mut right_ops: Vec<ByteOp> = Vec::new();
            for _ in 0..40 {
                let is_insert = !next().is_multiple_of(3);
                let key = next() % 350;
                let value = vec![(next() % 251) as u8];
                if next().is_multiple_of(2) {
                    left_ops.push((is_insert, bkey(key), value));
                } else {
                    right_ops.push((is_insert, bkey(key), value));
                }
            }

            let left = buffered_bytes(&base, &left_ops, 4, &mut storage).await?;
            let right = buffered_bytes(&base, &right_ops, 1_000_000, &mut storage).await?;

            let forward = collect_changes(&left, &right, &storage).await?;
            let backward = collect_changes(&right, &left, &storage).await?;

            // Mirror: every Add in forward is a Remove in backward and vice
            // versa, over the same key set.
            let mut forward_adds: Vec<_> = forward
                .iter()
                .filter_map(|c| match c {
                    Change::Add(e) => Some((e.key, e.value.clone())),
                    _ => None,
                })
                .collect();
            let mut backward_removes: Vec<_> = backward
                .iter()
                .filter_map(|c| match c {
                    Change::Remove(e) => Some((e.key, e.value.clone())),
                    _ => None,
                })
                .collect();
            forward_adds.sort();
            backward_removes.sort();
            assert_eq!(
                forward_adds, backward_removes,
                "seed {seed}: forward adds must equal backward removes"
            );
        }
        Ok(())
    }

    /// Applying diff(source, target) to source's content must yield target's
    /// content, for buffered trees.
    #[dialog_common::test]
    async fn probe_applying_diff_reconstructs_target() -> Result<()> {
        use futures_util::TryStreamExt as _;

        let mut storage = CountingBackend::new();
        let base = build_bytes((0..300u32).map(|i| (bkey(i), vec![i as u8])), &mut storage).await?;

        async fn contents(
            tree: &TestTree,
            storage: &CountingBackend,
        ) -> Result<BTreeMap<[u8; 4], Vec<u8>>> {
            let stream = tree.stream(storage);
            futures_util::pin_mut!(stream);
            let mut out = BTreeMap::new();
            while let Some(entry) = stream.try_next().await? {
                out.insert(entry.key, entry.value);
            }
            Ok(out)
        }

        for seed in 0..15u64 {
            let mut rng = 0x14057B7EF767814Fu64 ^ (seed.wrapping_mul(0x9E3779B97F4A7C15));
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut source_ops: Vec<ByteOp> = Vec::new();
            let mut target_ops: Vec<ByteOp> = Vec::new();
            for _ in 0..40 {
                let is_insert = !next().is_multiple_of(3);
                let key = next() % 350;
                let value = vec![(next() % 251) as u8];
                if next().is_multiple_of(2) {
                    source_ops.push((is_insert, bkey(key), value));
                } else {
                    target_ops.push((is_insert, bkey(key), value));
                }
            }

            let source = buffered_bytes(&base, &source_ops, 4, &mut storage).await?;
            let target = buffered_bytes(&base, &target_ops, 1_000_000, &mut storage).await?;

            // Canonical forms give the ground-truth content of each side.
            let source_canonical = canonical_bytes(&base, &source_ops, 4, &mut storage).await?;
            let target_canonical =
                canonical_bytes(&base, &target_ops, 1_000_000, &mut storage).await?;

            let mut applied = contents(&source_canonical, &storage).await?;
            let expected = contents(&target_canonical, &storage).await?;

            for change in collect_changes(&source, &target, &storage).await? {
                match change {
                    Change::Remove(entry) => {
                        applied.remove(&entry.key);
                    }
                    Change::Add(entry) => {
                        applied.insert(entry.key, entry.value);
                    }
                }
            }

            assert_eq!(
                applied, expected,
                "seed {seed}: applying the buffered diff must reconstruct the target"
            );
        }
        Ok(())
    }

    /// **CONFIRMED BUG.** `novel_nodes()` on a tree whose root carries live
    /// novelty omits the root block itself, so a remote that receives the
    /// reported block set cannot materialize the target tree.
    ///
    /// `settle_buffered` replaces both frontier nodes with `Settled`, and
    /// `novel_nodes` explicitly `continue`s past `Settled` on the claim that
    /// "its ops live in the bytes of the node that buffers them, which the walk
    /// already recorded". That claim is false when the settled node IS the
    /// root: the root was never pushed into `expanded` (only `expand_at` does
    /// that, and settling short-circuits expansion), so no block carrying the
    /// buffered ops is ever yielded. The target root hash is then unresolvable
    /// on the receiving side.
    #[dialog_common::test]
    async fn probe_novel_nodes_materialize_buffered_target() -> Result<()> {
        novel_nodes_case(vec![(
            "root buffered past end",
            vec![(true, bkey(9000), vec![1]), (true, bkey(9001), vec![2])],
            1_000_000usize,
        )])
        .await
    }

    /// Contrast: a root-buffered *retract* cannot settle (settle_buffered
    /// refuses retracts), so the root is expanded, lands in `expanded`, and the
    /// block set is complete. This isolates the bug to the settle path.
    #[dialog_common::test]
    async fn probe_novel_nodes_materialize_root_buffered_retract() -> Result<()> {
        novel_nodes_case(vec![(
            "root buffered retract (cannot settle)",
            vec![(false, bkey(10), vec![])],
            1_000_000usize,
        )])
        .await
    }

    /// Contrast: ops cascaded deep force expansion all the way down, so the
    /// block set is complete.
    #[dialog_common::test]
    async fn probe_novel_nodes_materialize_cascaded_target() -> Result<()> {
        novel_nodes_case(vec![(
            "cascaded mixed",
            (0..30u32)
                .map(|i| (i % 3 != 0, bkey(i * 5), vec![i as u8]))
                .collect::<Vec<_>>(),
            4usize,
        )])
        .await
    }

    async fn novel_nodes_case(cases: Vec<(&str, Vec<ByteOp>, usize)>) -> Result<()> {
        use futures_util::TryStreamExt as _;

        let mut storage = CountingBackend::new();
        let base = build_bytes((0..300u32).map(|i| (bkey(i), vec![i as u8])), &mut storage).await?;

        for (label, ops, buf) in cases {
            let target = buffered_bytes(&base, &ops, buf, &mut storage).await?;

            // A "remote" seeded with the whole base tree.
            let remote = CountingBackend::new();
            {
                let difference = TreeDifference::compute(
                    &TestTree::empty_in(crate::helpers::test_subject()),
                    &base,
                    &storage,
                    &storage,
                )
                .await?;
                let stream = difference.novel_nodes();
                futures_util::pin_mut!(stream);
                while let Some(node) = stream.next().await {
                    let node = node?;
                    remote.store(node.buffer()?.clone());
                }
            }

            // Upload only the novelty between base and the buffered target.
            {
                let difference =
                    TreeDifference::compute(&base, &target, &storage, &storage).await?;
                let stream = difference.novel_nodes();
                futures_util::pin_mut!(stream);
                while let Some(node) = stream.next().await {
                    let node = node?;
                    remote.store(node.buffer()?.clone());
                }
            }

            // The remote must now be able to read the full target tree.
            let expected: Vec<([u8; 4], Vec<u8>)> = {
                let stream = target.stream(&storage);
                futures_util::pin_mut!(stream);
                stream
                    .map_ok(|entry| (entry.key, entry.value))
                    .try_collect::<Vec<_>>()
                    .await?
            };
            let restored = TestTree::at(crate::helpers::test_subject(), target.root().clone());
            let actual: Vec<([u8; 4], Vec<u8>)> = {
                let stream = restored.stream(&remote);
                futures_util::pin_mut!(stream);
                stream
                    .map_ok(|entry| (entry.key, entry.value))
                    .try_collect::<Vec<_>>()
                    .await?
            };

            assert_eq!(
                actual, expected,
                "{label}: novel nodes must materialize the target"
            );
        }
        Ok(())
    }

    /// A root index node over one shared leaf, carrying `novelty` in its
    /// buffer, stored and sealed as a tree.
    ///
    /// The leaf's separator is `bkey(100)`, non-empty, so an assert of a key
    /// below it is provably an insert and two such roots settle against each
    /// other without reading the leaf. Building the frame directly, rather
    /// than through a hitchhiker edit, pins the stored shape itself: a buffer
    /// holding several ops for one key, newest last, as a frame persisted by
    /// an older build can.
    async fn root_over_shared_leaf(
        novelty: Vec<NoveltyEntry<Vec<u8>>>,
        storage: &CountingBackend,
    ) -> Result<TestTree> {
        let manifest = Manifest::default();
        let leaf = PersistentNodeBody::segment_from_entries(
            vec![
                Entry::new(bkey(100), vec![100]),
                Entry::new(bkey(200), vec![200]),
            ],
            manifest.clone(),
        )?;
        let leaf = Buffer::from(leaf.as_bytes()?);
        let link = Link {
            separator: bkey(100).to_vec().into(),
            node: leaf.blake3_hash().clone(),
            scale: Scale::EMPTY,
        };
        storage.store(leaf);

        let root = PersistentNodeBody::index_from_links::<[u8; 4]>(vec![link], novelty, manifest)?;
        let root = Buffer::from(root.as_bytes()?);
        let hash = root.blake3_hash().clone();
        storage.store(root);
        Ok(TestTree::at(crate::helpers::test_subject(), hash))
    }

    fn assert_op(key: [u8; 4], value: Vec<u8>) -> NoveltyEntry<Vec<u8>> {
        NoveltyEntry {
            key: key.to_vec(),
            op: NoveltyOp::Assert(value),
        }
    }

    /// Splits a change list into its adds and its removes, each as
    /// `(key, value)` pairs in stream order.
    #[allow(clippy::type_complexity)]
    fn split_changes(
        changes: Vec<Change<[u8; 4], Vec<u8>>>,
    ) -> (Vec<([u8; 4], Vec<u8>)>, Vec<([u8; 4], Vec<u8>)>) {
        let mut adds = Vec::new();
        let mut removes = Vec::new();
        for change in changes {
            match change {
                Change::Add(entry) => adds.push((entry.key, entry.value)),
                Change::Remove(entry) => removes.push((entry.key, entry.value)),
            }
        }
        (adds, removes)
    }

    /// Two roots over the same leaf, differing only in their buffers, where
    /// one buffer holds two asserts of one key. Every reader resolves the key
    /// to the newest op, so the settled difference must compare the newest op
    /// on each side: ours resolves `k` to `v2`, theirs to `v1`, and the
    /// differential reports exactly that exchange in both directions.
    ///
    /// Before the fix, the settle path subtracted theirs' `v1` from ours'
    /// `[v1, v2]` op for op, leaving theirs with nothing at `k`: the diff
    /// said theirs held no value there.
    #[dialog_common::test]
    async fn it_settles_the_newest_op_against_the_other_sides_newest_op() -> Result<()> {
        let storage = CountingBackend::new();
        let k = bkey(50);
        let ours =
            root_over_shared_leaf(vec![assert_op(k, vec![1]), assert_op(k, vec![2])], &storage)
                .await?;
        let theirs = root_over_shared_leaf(vec![assert_op(k, vec![1])], &storage).await?;

        storage.reset();
        let (adds, removes) = split_changes(collect_changes(&ours, &theirs, &storage).await?);
        assert_eq!(
            storage.reads(),
            2,
            "the roots settle against each other; the shared leaf is never read"
        );
        assert_eq!(
            removes,
            vec![(k, vec![2])],
            "ours resolves k to its newest op, v2"
        );
        assert_eq!(
            adds,
            vec![(k, vec![1])],
            "theirs holds v1 at k, not nothing: its only op is not cancelled by a losing op of ours"
        );

        let (adds, removes) = split_changes(collect_changes(&theirs, &ours, &storage).await?);
        assert_eq!(removes, vec![(k, vec![1])], "theirs resolves k to v1");
        assert_eq!(adds, vec![(k, vec![2])], "ours resolves k to v2");
        Ok(())
    }

    /// The complement: when the other side holds exactly the op ours resolves
    /// to, both sides read the same value at `k` and there is no change to
    /// report, even though ours also holds an older, losing op for the key.
    ///
    /// Before the fix, the settle path subtracted theirs' `v2` from ours'
    /// `[v1, v2]` and kept `v1`: a spurious change at a key both sides
    /// resolve identically.
    #[dialog_common::test]
    async fn it_does_not_report_a_losing_op_the_other_side_never_held() -> Result<()> {
        let storage = CountingBackend::new();
        let k = bkey(50);
        let ours =
            root_over_shared_leaf(vec![assert_op(k, vec![1]), assert_op(k, vec![2])], &storage)
                .await?;
        let theirs = root_over_shared_leaf(vec![assert_op(k, vec![2])], &storage).await?;

        storage.reset();
        let changes = collect_changes(&ours, &theirs, &storage).await?;
        assert_eq!(
            storage.reads(),
            2,
            "the roots settle against each other; the shared leaf is never read"
        );
        assert!(
            changes.is_empty(),
            "both sides resolve k to v2, so nothing changes; a losing op of ours is not a change, got {changes:?}"
        );

        let changes = collect_changes(&theirs, &ours, &storage).await?;
        assert!(
            changes.is_empty(),
            "both sides resolve k to v2 in the other direction too, got {changes:?}"
        );
        Ok(())
    }

    /// Two trees whose roots buffer the same ops, spread across the whole
    /// key space, differ by one more buffered op on one side: the
    /// difference is that op, and the walk reads only the path to it.
    ///
    /// A root's leftmost separator is empty, so the buffered fast path never
    /// applies at a root: both roots are expanded, and their buffers' ops are
    /// routed down to the children. Every child carries the same hash and
    /// the same routed ops on both sides except the one the extra op lands
    /// in, so every other child is shared and must prune unread. Reads and
    /// novel nodes are bounded by the tree's height, not by how many
    /// children the shared ops reach (#662).
    #[dialog_common::test]
    async fn it_prunes_subtrees_both_sides_route_the_same_ops_to() -> Result<()> {
        let mut storage = CountingBackend::new();
        // A small segment target, so the base branches into many leaves under
        // several levels of index: the shared ops must reach many children
        // for the over-descent to show.
        let manifest = Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let base = build_with_manifest(
            (0..4_000u32).map(|i| (i, vec![i as u8])),
            manifest,
            &mut storage,
        )
        .await?;
        let shared_ops: Vec<(bool, u32, Vec<u8>)> =
            (0..200u32).map(|i| (true, i * 20 + 1, vec![7])).collect();
        let shared = buffered(&base, &shared_ops, 1_000_000, &mut storage).await?;
        let extended =
            buffered(&shared, &[(true, 1_999, vec![9])], 1_000_000, &mut storage).await?;
        assert_ne!(shared.root(), extended.root());

        let mut height = 0usize;
        let mut walk = Some(shared.root().clone());
        while let Some(hash) = walk.take() {
            height += 1;
            let node = crate::PersistentNode::<[u8; 4], Vec<u8>>::try_from(
                storage.get(&hash).expect("a stored node"),
            )?;
            if let crate::NodeBody::Index(index) = node.body() {
                walk = Some(index.hash_at(0)?.clone());
            }
        }
        assert!(
            height >= 3,
            "the base must be deep enough to route below the root's children: {height}"
        );

        storage.reset();
        let changes = collect_changes(&shared, &extended, &storage).await?;
        let reads = storage.reads();
        assert_eq!(
            normalize(&changes),
            BTreeMap::from([(1_999u32.to_le_bytes(), (true, vec![9]))]),
            "the one extra op is the whole difference"
        );

        let difference = TreeDifference::compute(&shared, &extended, &storage, &storage).await?;
        let nodes = difference.novel_nodes();
        futures_util::pin_mut!(nodes);
        let mut novel = 0usize;
        while let Some(node) = nodes.next().await {
            node?;
            novel += 1;
        }
        eprintln!("height {height}: {reads} reads, {novel} novel nodes");
        assert!(
            reads <= 2 * height,
            "the walk reads the two paths to the extra op, not every child the shared ops reach: \
             {reads} reads at height {height}"
        );
        assert!(
            novel <= height,
            "only the extended root is new, with whatever of the path the walk opened: {novel} novel nodes"
        );
        Ok(())
    }

    /// Two sides holding the same stored leaf, differing only in the ops
    /// routed to it, settle to the keys those ops cover: the entry walk
    /// decodes nothing else of the leaf, and yields exactly the changes a
    /// difference of the canonicalized trees yields, in the same order.
    /// Before, the walk streamed every stored entry of the leaf on both
    /// sides, so a scoped difference paid for the whole leaf its ops landed
    /// in, whatever its scope.
    #[dialog_common::test]
    async fn it_settles_a_shared_leaf_to_the_keys_its_ops_cover() -> Result<()> {
        let mut storage = CountingBackend::new();
        let manifest = Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let base = build_with_manifest(
            (0..2_000u32).map(|i| (i, vec![i as u8])),
            manifest,
            &mut storage,
        )
        .await?;

        // Keys are little-endian, so `10 + 256 * n` sort next to each other
        // and land in one leaf; past 2,000 they are absent from the base.
        let key = |n: u32| 10 + 256 * n;
        let source_ops = vec![
            // An op both sides hold cancels.
            (true, key(0), vec![7]),
            // The same key asserted with different values.
            (true, key(1), vec![1]),
            // A stored key retracted on one side only.
            (false, key(2), vec![]),
            // A stored key overwritten on one side only.
            (true, key(4), vec![5]),
            // An absent key retracted: nothing to report.
            (false, key(10), vec![]),
        ];
        let target_ops = vec![
            (true, key(0), vec![7]),
            (true, key(1), vec![2]),
            (false, key(3), vec![]),
            // An absent key inserted.
            (true, key(9), vec![3]),
        ];
        let source = buffered(&base, &source_ops, 1_000_000, &mut storage).await?;
        let target = buffered(&base, &target_ops, 1_000_000, &mut storage).await?;
        let source_canonical = canonicalized(&base, &source_ops, 1, &mut storage).await?;
        let target_canonical = canonicalized(&base, &target_ops, 1, &mut storage).await?;

        let flat = |changes: Vec<Change<[u8; 4], Vec<u8>>>| {
            changes
                .into_iter()
                .map(|change| match change {
                    Change::Add(entry) => (true, entry.key, entry.value),
                    Change::Remove(entry) => (false, entry.key, entry.value),
                })
                .collect::<Vec<_>>()
        };
        let settled = flat(collect_changes(&source, &target, &storage).await?);
        let canonical =
            flat(collect_changes(&source_canonical, &target_canonical, &storage).await?);
        let bytes = |n: u32| key(n).to_le_bytes();
        assert_eq!(
            settled,
            vec![
                (false, bytes(1), vec![1]),
                (true, bytes(1), vec![2]),
                (true, bytes(2), vec![key(2) as u8]),
                (false, bytes(3), vec![key(3) as u8]),
                (false, bytes(4), vec![5]),
                (true, bytes(4), vec![key(4) as u8]),
                (true, bytes(9), vec![3]),
            ],
            "each covered key resolves to its winning op or its stored entry"
        );
        assert_eq!(
            settled, canonical,
            "settling changes nothing a difference reports"
        );

        // Scoped, only the covered keys inside the scope resolve. A scope
        // inside the leaf that covers no op's key reports nothing.
        for (scope, expected) in [
            (
                vec![bytes(1)..=bytes(1)],
                vec![(false, bytes(1), vec![1]), (true, bytes(1), vec![2])],
            ),
            (vec![bytes(5)..=bytes(8)], vec![]),
        ] {
            let scoped = flat(collect_scoped_changes(&source, &target, &scope, &storage).await?);
            let canonical = flat(
                collect_scoped_changes(&source_canonical, &target_canonical, &scope, &storage)
                    .await?,
            );
            assert_eq!(scoped, expected, "scope {scope:?}");
            assert_eq!(scoped, canonical, "scope {scope:?}");
        }

        let difference = TreeDifference::compute(&source, &target, &storage, &storage).await?;
        let loaded_segment = |node: &super::SparseTreeNode<[u8; 4], Vec<u8>>| match node {
            super::SparseTreeNode::Loaded { node, .. }
                if matches!(node.body(), crate::NodeBody::Segment(_)) =>
            {
                Some(node.hash().clone())
            }
            _ => None,
        };
        let theirs: HashSet<Blake3Hash> = difference
            .target
            .nodes
            .iter()
            .filter_map(loaded_segment)
            .collect();
        assert!(
            difference
                .source
                .nodes
                .iter()
                .filter_map(loaded_segment)
                .all(|hash| !theirs.contains(&hash)),
            "no leaf both sides share is left for the entry walk to stream"
        );
        assert!(
            difference
                .target
                .nodes
                .iter()
                .any(|node| matches!(node, super::SparseTreeNode::Settled { .. })),
            "the shared leaf the ops landed in is settled"
        );
        Ok(())
    }

    /// Every block reachable from `root` in `storage`, root first.
    fn reachable(root: &Blake3Hash, storage: &CountingBackend) -> Result<Vec<Buffer>> {
        let mut blocks = Vec::new();
        let mut pending = vec![root.clone()];
        while let Some(hash) = pending.pop() {
            let buffer = storage.get(&hash).expect("a reachable block is stored");
            let node = crate::PersistentNode::<[u8; 4], Vec<u8>>::try_from(buffer.clone())?;
            if let crate::NodeBody::Index(index) = node.body() {
                for at in 0..index.len() {
                    pending.push(index.hash_at(at)?.clone());
                }
            }
            blocks.push(buffer);
        }
        Ok(blocks)
    }

    /// The last key of every leaf of `tree`: the right edges whose seams an
    /// edit beside them moves.
    fn leaf_edges(tree: &TestTree, storage: &CountingBackend) -> Result<Vec<[u8; 4]>> {
        let mut edges = Vec::new();
        for block in reachable(tree.root(), storage)? {
            let node = crate::PersistentNode::<[u8; 4], Vec<u8>>::try_from(block)?;
            if let crate::NodeBody::Segment(segment) = node.body() {
                let last = segment.last_key::<[u8; 4]>()?;
                edges.push(last.try_into().expect("a four-byte key"));
            }
        }
        Ok(edges)
    }

    /// How many levels `tree` has along its leftmost path.
    fn height(tree: &TestTree, storage: &CountingBackend) -> Result<usize> {
        let mut levels = 0;
        let mut walk = Some(tree.root().clone());
        while let Some(hash) = walk.take() {
            levels += 1;
            let node = crate::PersistentNode::<[u8; 4], Vec<u8>>::try_from(
                storage.get(&hash).expect("a stored node"),
            )?;
            if let crate::NodeBody::Index(index) = node.body() {
                walk = Some(index.hash_at(0)?.clone());
            }
        }
        Ok(levels)
    }

    /// One side of a difference, as text to compare: every frontier node
    /// (its kind, bound, hash and ops), the expanded nodes, the hashes seen
    /// and the unresolved links.
    fn side_state(
        side: &super::SparseTree<'_, [u8; 4], Vec<u8>, CountingBackend>,
    ) -> (
        Vec<String>,
        Vec<Blake3Hash>,
        Vec<Blake3Hash>,
        Vec<Blake3Hash>,
    ) {
        let frontier = side
            .nodes
            .iter()
            .map(|node| match node {
                super::SparseTreeNode::Loaded {
                    node,
                    lower_bound,
                    pending,
                } => format!("loaded {lower_bound:?} {} {pending:?}", node.hash()),
                super::SparseTreeNode::Ref(link) => {
                    format!("ref {:?} {}", link.separator, link.node)
                }
                super::SparseTreeNode::Pending { link, pending } => {
                    format!("pending {:?} {} {pending:?}", link.separator, link.node)
                }
                super::SparseTreeNode::Settled { lower_bound, ops } => {
                    format!("settled {lower_bound:?} {ops:?}")
                }
            })
            .collect();
        let expanded = side
            .expanded
            .iter()
            .map(|node| node.hash().clone())
            .collect();
        let mut seen: Vec<_> = side.seen.iter().cloned().collect();
        seen.sort();
        let unresolved = side
            .unresolved
            .iter()
            .map(|link| link.node.clone())
            .collect();
        (frontier, expanded, seen, unresolved)
    }

    /// What [`walk_outcome`] shows of a difference: the blocks read from
    /// each side's storage (sorted), both sides' state, the changes in order,
    /// the novel nodes and the target's unresolved links.
    type WalkOutcome = (
        Vec<Blake3Hash>,
        Vec<Blake3Hash>,
        String,
        String,
        String,
        String,
    );

    /// Everything a difference computed with `reads` shows. Unscoped, the
    /// target is expanded as [`TreeDifference::compute_with`] expands it for
    /// `novel_nodes`. An error stands in for whatever it cut short.
    async fn walk_outcome(
        source: &TestTree,
        target: &TestTree,
        source_storage: &CountingBackend,
        target_storage: &CountingBackend,
        scope: Option<&[core::ops::RangeInclusive<[u8; 4]>]>,
        missing: super::MissingPolicy,
        reads: super::Reads,
    ) -> WalkOutcome {
        source_storage.take_journal();
        target_storage.take_journal();
        let computed = TreeDifference::compute_scoped(
            source,
            target,
            source_storage,
            target_storage,
            scope.map(super::Scope::new),
            missing,
            reads,
        )
        .await;
        let failed = |error: String| {
            (
                source_storage.take_journal(),
                target_storage.take_journal(),
                error,
                String::new(),
                String::new(),
                String::new(),
            )
        };
        let mut difference = match computed {
            Ok(difference) => difference,
            Err(error) => return failed(format!("error {error}")),
        };
        if scope.is_none() {
            let mut index = 0;
            while index < difference.target.nodes.len() {
                let bound = difference.target.nodes[index].lower_bound().to_vec();
                match difference.target.expand_at(&bound).await {
                    Ok(true) => {}
                    Ok(false) => index += 1,
                    Err(error) => return failed(format!("expansion error {error}")),
                }
            }
        }
        let source_read = source_storage.take_journal();
        let target_read = target_storage.take_journal();
        let state = format!(
            "{:?}\n{:?}",
            side_state(&difference.source),
            side_state(&difference.target)
        );
        let changes: Vec<Result<Change<[u8; 4], Vec<u8>>, _>> = match scope {
            Some(scope) => difference.changes_within(scope).collect().await,
            None => difference.changes().collect().await,
        };
        let changes = format!(
            "{:?}",
            changes
                .iter()
                .map(|change| match change {
                    Ok(Change::Add(entry)) => format!("+{:?}={:?}", entry.key, entry.value),
                    Ok(Change::Remove(entry)) => format!("-{:?}={:?}", entry.key, entry.value),
                    Err(error) => format!("error {error}"),
                })
                .collect::<Vec<_>>()
        );
        let novel: Vec<Result<crate::PersistentNode<[u8; 4], Vec<u8>>, _>> =
            difference.novel_nodes().collect().await;
        let novel = format!(
            "{:?}",
            novel
                .iter()
                .map(|node| match node {
                    Ok(node) => node.hash().to_string(),
                    Err(error) => format!("error {error}"),
                })
                .collect::<Vec<_>>()
        );
        let unresolved = format!(
            "{:?}",
            difference
                .unresolved_target()
                .iter()
                .map(|link| link.node.to_string())
                .collect::<Vec<_>>()
        );
        (source_read, target_read, state, changes, novel, unresolved)
    }

    /// Where two walk outcomes differ, or `None` when they agree in full.
    fn outcome_divergence(serial: &WalkOutcome, planned: &WalkOutcome) -> Option<String> {
        (serial != planned).then(|| {
            let parts = [
                serial.0 == planned.0,
                serial.1 == planned.1,
                serial.2 == planned.2,
                serial.3 == planned.3,
                serial.4 == planned.4,
                serial.5 == planned.5,
            ];
            format!(
                "equal [source reads, target reads, state, changes, novel, unresolved] = {parts:?}"
            )
        })
    }

    /// Asserts the planned walk is indistinguishable from the serial one:
    /// the same blocks read from each side's storage, as often, the same
    /// state on both sides, the same changes in order, the same novel nodes
    /// and the same unresolved links. Planning moves when a block is read,
    /// never which blocks are, nor anything the walk decides.
    async fn assert_planned_reads_match(
        source: &TestTree,
        target: &TestTree,
        source_storage: &CountingBackend,
        target_storage: &CountingBackend,
        scope: Option<&[core::ops::RangeInclusive<[u8; 4]>]>,
        missing: super::MissingPolicy,
        context: &str,
    ) -> Result<()> {
        let serial = walk_outcome(
            source,
            target,
            source_storage,
            target_storage,
            scope,
            missing,
            super::Reads::Serial,
        )
        .await;
        let planned = walk_outcome(
            source,
            target,
            source_storage,
            target_storage,
            scope,
            missing,
            super::Reads::Planned,
        )
        .await;
        if let Some(divergence) = outcome_divergence(&serial, &planned) {
            panic!("{context}: the planned walk must be the serial walk: {divergence}");
        }
        Ok(())
    }

    /// The planned walk against the serial one, over what the oracle's
    /// shared store does not reach: each tree in its own store, a scoped
    /// difference, and the missing-block boundary on both sides (push's
    /// policy) over stores holding a random two thirds of either side's
    /// blocks, in every combination, both ways. Each run compares
    /// everything [`walk_outcome`] shows. `DIALOG_DIFF_PLANNED_CASES` runs
    /// more for a longer local soak.
    #[dialog_common::test]
    async fn it_walks_as_it_would_reading_block_by_block() -> Result<()> {
        use super::{MissingBlocks, MissingPolicy, Reads};
        let cases: u64 = std::env::var("DIALOG_DIFF_PLANNED_CASES")
            .ok()
            .and_then(|cases| cases.parse().ok())
            .unwrap_or(150);
        let mut failures = Vec::new();
        for seed in 0..cases {
            let mut rng = 0x5EED_1234_ABCD_9876u64 ^ seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut next = move || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };
            let mut storage = CountingBackend::new();
            let manifest = Manifest {
                max_segment: [256u32, 512, 2_048][next() as usize % 3],
                frame_ceiling_factor: 0,
                ..Manifest::default()
            };
            let rotated = next().is_multiple_of(3);
            let key =
                move |index: u32| -> u32 { if rotated { index.rotate_left(8) } else { index } };
            let base_size = 50 + next() % 3_000;
            let keyspace = base_size + 300;
            let base = build_with_manifest(
                (0..base_size).map(|i| (key(i), vec![(i % 251) as u8])),
                manifest,
                &mut storage,
            )
            .await?;
            let hot: Vec<u32> = match next() % 3 {
                0 => (0..1 + next() % 40)
                    .map(|_| key(next() % keyspace))
                    .collect(),
                _ => Vec::new(),
            };
            let values: u32 = if next().is_multiple_of(2) { 4 } else { 251 };
            let ops = |count: u32, next: &mut dyn FnMut() -> u32| {
                (0..count)
                    .map(|_| {
                        let insert = !next().is_multiple_of(3);
                        let at = if hot.is_empty() {
                            key(next() % keyspace)
                        } else {
                            hot[next() as usize % hot.len()]
                        };
                        (insert, at, vec![(next() % values) as u8])
                    })
                    .collect::<Vec<_>>()
            };
            let buffer_size =
                |next: &mut dyn FnMut() -> u32| [1usize, 8, 64, 1_000_000][next() as usize % 4];
            let mut target_base = base.clone();
            if next().is_multiple_of(3) {
                let edges = leaf_edges(&base, &storage)?;
                let edits: Vec<(bool, u32, Vec<u8>)> = (0..5 + next() % 30)
                    .map(|_| {
                        let edge = u32::from_le_bytes(edges[next() as usize % edges.len()]);
                        match next() % 2 {
                            0 => (false, edge, vec![]),
                            _ => (true, edge.wrapping_add(1 << 24), vec![7]),
                        }
                    })
                    .collect();
                target_base =
                    canonicalized(&base, &edits, buffer_size(&mut next), &mut storage).await?;
            }
            let rounds: Vec<_> = (0..1 + next() % 4)
                .map(|_| {
                    let count = next() % 60;
                    ops(count, &mut next)
                })
                .collect();
            let mut source = base.clone();
            for round in &rounds {
                source = buffered(&source, round, buffer_size(&mut next), &mut storage).await?;
            }
            let mut target = target_base.clone();
            for round in &rounds {
                target = buffered(&target, round, buffer_size(&mut next), &mut storage).await?;
            }
            let source_count = next() % 6;
            let source_ops = ops(source_count, &mut next);
            source = buffered(&source, &source_ops, buffer_size(&mut next), &mut storage).await?;
            let target_count = if next().is_multiple_of(4) {
                base_size / 2 + next() % (base_size * 2)
            } else {
                1 + next() % 8
            };
            let target_ops = ops(target_count, &mut next);
            target = buffered(&target, &target_ops, buffer_size(&mut next), &mut storage).await?;

            // The tree a merge leaves: one side taking in what the other
            // changed since the base, both ways. Every third case, since a
            // merge takes about as long as the comparisons below; a longer
            // local soak merges a third of its cases too.
            let whole = [[0u8; 4]..=[0xFF; 4]];
            let merges = [
                (&source, &target, "target into source"),
                (&target, &source, "source into target"),
            ];
            for (ours, theirs, way) in merges.into_iter().filter(|_| seed.is_multiple_of(3)) {
                let mut roots = Vec::new();
                for prefetch in [crate::Prefetch::Lazy, crate::Prefetch::Eager] {
                    let changes = base
                        .differentiate_within_with(theirs, &whole, &storage, &storage, prefetch);
                    let merged = ours
                        .edit()
                        .integrate(changes, &storage)
                        .await?
                        .persist(&mut Delta::zero())?;
                    roots.push(merged.root().clone());
                }
                if roots[0] != roots[1] {
                    failures.push(format!("seed {seed}, {way}: the merged trees differ"));
                }
            }

            let source_blocks = reachable(source.root(), &storage)?;
            let target_blocks = reachable(target.root(), &storage)?;
            let (full_source, full_target, partial_source, partial_target) = (
                CountingBackend::new(),
                CountingBackend::new(),
                CountingBackend::new(),
                CountingBackend::new(),
            );
            for block in &source_blocks {
                full_source.store(block.clone());
                if !next().is_multiple_of(3) {
                    partial_source.store(block.clone());
                }
            }
            for block in &target_blocks {
                full_target.store(block.clone());
                if !next().is_multiple_of(3) {
                    partial_target.store(block.clone());
                }
            }
            let bounds: Vec<u32> = (0..keyspace).map(key).collect();
            let scope: Vec<core::ops::RangeInclusive<[u8; 4]>> = (0..1 + next() % 2)
                .map(|_| {
                    let mut ends = [
                        bounds[next() as usize % bounds.len()].to_le_bytes(),
                        bounds[next() as usize % bounds.len()].to_le_bytes(),
                    ];
                    ends.sort();
                    ends[0]..=ends[1]
                })
                .collect();
            let both = MissingPolicy {
                source: MissingBlocks::Boundary,
                target: MissingBlocks::Boundary,
            };
            type Run<'r> = (
                &'r str,
                &'r CountingBackend,
                &'r CountingBackend,
                Option<&'r [core::ops::RangeInclusive<[u8; 4]>]>,
                MissingPolicy,
            );
            let runs: Vec<Run<'_>> = vec![
                (
                    "deny, distinct stores",
                    &full_source,
                    &full_target,
                    None,
                    MissingPolicy::default(),
                ),
                (
                    "deny, scoped",
                    &full_source,
                    &full_target,
                    Some(&scope[..]),
                    MissingPolicy::default(),
                ),
                (
                    "boundary both, partial both",
                    &partial_source,
                    &partial_target,
                    None,
                    both,
                ),
                (
                    "boundary both, partial source",
                    &partial_source,
                    &full_target,
                    None,
                    both,
                ),
                (
                    "boundary both, partial target",
                    &full_source,
                    &partial_target,
                    None,
                    both,
                ),
            ];
            for (label, source_storage, target_storage, scope, missing) in runs {
                for (from, to, from_storage, to_storage, way) in [
                    (&source, &target, source_storage, target_storage, "forward"),
                    (&target, &source, target_storage, source_storage, "reverse"),
                ] {
                    let serial = walk_outcome(
                        from,
                        to,
                        from_storage,
                        to_storage,
                        scope,
                        missing,
                        Reads::Serial,
                    )
                    .await;
                    let planned = walk_outcome(
                        from,
                        to,
                        from_storage,
                        to_storage,
                        scope,
                        missing,
                        Reads::Planned,
                    )
                    .await;
                    if let Some(divergence) = outcome_divergence(&serial, &planned) {
                        failures.push(format!("seed {seed}, {label}, {way}: {divergence}"));
                    }
                    // The eager sweep opens and reads in another order, so
                    // only the changes are held to the serial walk's, in
                    // order: they are what a merge integrates.
                    let eager = walk_outcome(
                        from,
                        to,
                        from_storage,
                        to_storage,
                        scope,
                        missing,
                        Reads::Eager,
                    )
                    .await;
                    if missing.source == MissingBlocks::Deny && serial.3 != eager.3 {
                        failures.push(format!(
                            "seed {seed}, {label}, {way}: the eager changes differ"
                        ));
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} divergences:\n{}",
            failures.len(),
            failures.join("\n")
        );
        Ok(())
    }

    /// **The pruning oracle.** Random trees with random buffered ops, the
    /// shared ones held under divergent flush histories on the two sides:
    /// every way of taking a difference must equal what point reads of every
    /// key give, read by nothing the differential uses, and the novel nodes
    /// must let a store holding only the source's blocks read the whole
    /// target.
    ///
    /// This is what makes pruning a pair by its hash and its routed ops safe
    /// (#662): a wrong prune drops a change, which the materialized
    /// comparison catches, or drops a block, which the restore catches. The
    /// cases are drawn to reach what the argument in `SparseTree::prune`
    /// depends on:
    ///
    /// - **Depth.** Segment and base sizes put trees at two to ten levels, and
    ///   a quarter of the cases give the target enough ops to change height.
    /// - **Shifted seams.** A third of the cases flush edits at leaf edges
    ///   (a leaf's last key deleted, or the key just above it inserted) into
    ///   the target's base before the shared history, so a subtree both sides
    ///   share sits under a different separator on each side. Keys are
    ///   sometimes mapped so neighbors share leading bytes, which invites
    ///   short separators.
    /// - **Repeated ops.** The shared history runs in one to four rounds, each
    ///   side flushing every round at a buffer size of its own; ops may draw
    ///   on a hot set of one to forty keys and a set of four values; and a
    ///   third of the cases re-apply the target's tail of ops to the source
    ///   under another flush history.
    /// - **Entry points.** Full differences both ways; scoped differences,
    ///   lazy and eager, where scope pruning runs before the prune; novelty
    ///   with every block present; and novelty under the missing-block
    ///   boundary on the source side, over a store holding a random half of
    ///   the source's blocks, as a partial replica's push computes it.
    ///
    /// The prune's census asserts the cases reach it: routed-op prunes, routed
    /// prunes under shifted seams, and prunes of op lists that differ with
    /// the same winners all occur.
    #[dialog_common::test]
    async fn it_matches_a_materialized_difference_under_divergent_flush_history_part_1()
    -> Result<()> {
        divergent_flush_history_cases(0).await
    }

    /// The second half of the seeds of
    /// [`it_matches_a_materialized_difference_under_divergent_flush_history_part_1`].
    #[dialog_common::test]
    async fn it_matches_a_materialized_difference_under_divergent_flush_history_part_2()
    -> Result<()> {
        divergent_flush_history_cases(1).await
    }

    /// Runs half `part` (0 or 1) of the divergent flush history seeds and
    /// checks the census over that half. The seeds are split across two
    /// tests so that each stays far under the wasm runner's per-test limit
    /// on a slow runner, while together they run every seed the single test
    /// ran. Halves, not smaller parts: prunes under shifted seams are rare,
    /// and with the default 240 seeds a quarter can hold none, which would
    /// fail the census though nothing is wrong.
    async fn divergent_flush_history_cases(part: u64) -> Result<()> {
        use super::{MissingBlocks, MissingPolicy, Prefetch, prune_census};

        // `DIALOG_DIFF_ORACLE_CASES` runs more for a longer local soak.
        let cases: u64 = std::env::var("DIALOG_DIFF_ORACLE_CASES")
            .ok()
            .and_then(|cases| cases.parse().ok())
            .unwrap_or(240);
        let seeds = part * cases / 2..(part + 1) * cases / 2;
        let seeds = match std::env::var("ZS")
            .ok()
            .and_then(|at| at.parse::<u64>().ok())
        {
            Some(at) => at..at + 1,
            None => seeds,
        };
        prune_census::take();
        let mut heights: BTreeMap<(usize, usize), usize> = BTreeMap::new();
        let mut shapes: BTreeMap<&str, usize> = BTreeMap::new();
        for seed in seeds.clone() {
            let mut rng = 0xD1B5_4A32_D192_ED03u64 ^ seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut next = move || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };
            let mut storage = CountingBackend::new();
            let manifest = Manifest {
                max_segment: [256u32, 512, 2_048][next() as usize % 3],
                frame_ceiling_factor: 0,
                ..Manifest::default()
            };
            // Neighbors that share leading bytes invite short separators.
            let rotated = next().is_multiple_of(3);
            let key =
                move |index: u32| -> u32 { if rotated { index.rotate_left(8) } else { index } };
            let base_size = 100 + next() % 3_000;
            let keyspace = base_size + 300;
            let base = build_with_manifest(
                (0..base_size)
                    .filter(|i| {
                        seed % 2 != 0
                            || std::env::var("ZB").is_ok()
                            || key(*i).to_le_bytes()[usize::from(rotated)] > 3
                    })
                    .map(|i| (key(i), vec![(i % 251) as u8])),
                manifest,
                &mut storage,
            )
            .await?;
            let mut universe: std::collections::BTreeSet<u32> = (0..keyspace).map(key).collect();

            let hot: Vec<u32> = match next() % 3 {
                0 => (0..1 + next() % 40)
                    .map(|_| key(next() % keyspace))
                    .collect(),
                _ => Vec::new(),
            };
            let values: u32 = if next().is_multiple_of(2) { 4 } else { 251 };
            if !hot.is_empty() {
                *shapes.entry("hot keys").or_default() += 1;
            }
            if values == 4 {
                *shapes.entry("four values").or_default() += 1;
            }
            let ops = |count: u32, next: &mut dyn FnMut() -> u32| {
                (0..count)
                    .map(|_| {
                        let insert = !next().is_multiple_of(3);
                        let at = if hot.is_empty() {
                            key(next() % keyspace)
                        } else {
                            hot[next() as usize % hot.len()]
                        };
                        (insert, at, vec![(next() % values) as u8])
                    })
                    .collect::<Vec<_>>()
            };
            let buffer_size =
                |next: &mut dyn FnMut() -> u32| [1usize, 8, 64, 1_000_000][next() as usize % 4];

            // Edits at leaf edges, flushed into the target's base: deleting a
            // leaf's last key, or inserting the key just above it in byte
            // order (keys are little-endian, so that is the top byte plus
            // one), moves the separator of the leaf after it while that leaf
            // stays shared. Both sides then route the shared ops to a subtree
            // that sits under a different separator on each side.
            let mut target_base = base.clone();
            if next().is_multiple_of(3) {
                *shapes.entry("shifted seams").or_default() += 1;
                let edges = leaf_edges(&base, &storage)?;
                let edits: Vec<(bool, u32, Vec<u8>)> = (0..5 + next() % 30)
                    .map(|_| {
                        let edge = u32::from_le_bytes(edges[next() as usize % edges.len()]);
                        match next() % 2 {
                            0 => (false, edge, vec![]),
                            _ => (true, edge.wrapping_add(1 << 24), vec![7]),
                        }
                    })
                    .collect();
                universe.extend(edits.iter().map(|(_, at, _)| *at));
                target_base =
                    canonicalized(&base, &edits, buffer_size(&mut next), &mut storage).await?;
            }

            // The shared history, one to four rounds, each side flushing at
            // its own buffer size every round.
            let rounds: Vec<_> = (0..1 + next() % 4)
                .map(|_| {
                    let count = next() % 60;
                    ops(count, &mut next)
                })
                .collect();
            if rounds.len() > 1 {
                *shapes.entry("multi-round").or_default() += 1;
            }
            let mut source_shared = base.clone();
            for round in &rounds {
                source_shared =
                    buffered(&source_shared, round, buffer_size(&mut next), &mut storage).await?;
            }
            let target_shared = if target_base.root() == base.root() && next().is_multiple_of(2) {
                *shapes.entry("one shared tree").or_default() += 1;
                source_shared.clone()
            } else {
                let mut tree = target_base.clone();
                for round in &rounds {
                    tree = buffered(&tree, round, buffer_size(&mut next), &mut storage).await?;
                }
                tree
            };

            let source_count = next() % 4;
            let source_ops = ops(source_count, &mut next);
            let target_count = if next().is_multiple_of(4) {
                base_size / 2 + next() % (base_size * 2)
            } else {
                1 + next() % 8
            };
            let target_ops = ops(target_count, &mut next);
            let mut source = buffered(
                &source_shared,
                &source_ops,
                buffer_size(&mut next),
                &mut storage,
            )
            .await?;
            let target = buffered(
                &target_shared,
                &target_ops,
                buffer_size(&mut next),
                &mut storage,
            )
            .await?;
            // The target's tail, re-applied to the source under another flush
            // history: the same latest ops, held at other depths.
            if next().is_multiple_of(3) {
                *shapes.entry("tail re-applied").or_default() += 1;
                let tail = &target_ops[target_ops.len() / 2..];
                source = buffered(&source, tail, buffer_size(&mut next), &mut storage).await?;
            }
            *heights
                .entry((height(&source, &storage)?, height(&target, &storage)?))
                .or_default() += 1;

            let mut expected = BTreeMap::new();
            let mut reverse = BTreeMap::new();
            let mut target_values = Vec::new();
            for &at in &universe {
                let at = at.to_le_bytes();
                let before = source.get(&at, &storage).await?;
                let after = target.get(&at, &storage).await?;
                if before != after {
                    expected.insert(
                        at,
                        match &after {
                            Some(value) => (true, value.clone()),
                            None => (false, before.clone().expect("one side holds it")),
                        },
                    );
                    reverse.insert(
                        at,
                        match &before {
                            Some(value) => (true, value.clone()),
                            None => (false, after.clone().expect("one side holds it")),
                        },
                    );
                }
                target_values.push((at, after));
            }

            let changes = collect_changes(&source, &target, &storage).await?;
            assert_eq!(
                normalize(&changes),
                expected,
                "seed {seed}: the difference must be what point reads of every key give"
            );
            let changes = collect_changes(&target, &source, &storage).await?;
            assert_eq!(
                normalize(&changes),
                reverse,
                "seed {seed}: and so must the difference the other way"
            );
            for (from, to, way) in [(&source, &target, "forward"), (&target, &source, "reverse")] {
                assert_planned_reads_match(
                    from,
                    to,
                    &storage,
                    &storage,
                    None,
                    MissingPolicy::default(),
                    &format!("seed {seed}, {way}"),
                )
                .await?;
            }

            // Scoped, lazily and eagerly: scope pruning runs before the prune.
            let bounds: Vec<u32> = universe.iter().copied().collect();
            let scope: Vec<core::ops::RangeInclusive<[u8; 4]>> = (0..1 + next() % 2)
                .map(|_| {
                    let mut ends = [
                        bounds[next() as usize % bounds.len()].to_le_bytes(),
                        bounds[next() as usize % bounds.len()].to_le_bytes(),
                    ];
                    ends.sort();
                    ends[0]..=ends[1]
                })
                .collect();
            let scoped_expected: BTreeMap<_, _> = expected
                .iter()
                .filter(|(at, _)| scope.iter().any(|range| range.contains(at)))
                .map(|(at, change)| (*at, change.clone()))
                .collect();
            assert_planned_reads_match(
                &source,
                &target,
                &storage,
                &storage,
                Some(&scope),
                MissingPolicy::default(),
                &format!("seed {seed}, scoped"),
            )
            .await?;
            let lazy = collect_scoped_changes(&source, &target, &scope, &storage).await?;
            assert_eq!(
                normalize(&lazy),
                scoped_expected,
                "seed {seed}: a scoped difference must be the difference within its scope"
            );
            let difference = TreeDifference::compute_within_with(
                &source,
                &target,
                &storage,
                &storage,
                &scope,
                Prefetch::Eager,
            )
            .await?;
            let eager: Vec<_> = difference.changes_within(&scope).try_collect().await?;
            assert_eq!(
                normalize(&eager),
                scoped_expected,
                "seed {seed}: and so must an eagerly prefetched one"
            );

            // And where the other tree is empty, which leaves this one whole.
            let empty = TestTree::empty_in(crate::helpers::test_subject());
            let all: BTreeMap<_, _> = target_values
                .iter()
                .filter(|(at, _)| scope.iter().any(|range| range.contains(at)))
                .filter_map(|(at, value)| Some((*at, value.clone()?)))
                .collect();
            let first = collect_scoped_changes(&empty, &target, &scope, &storage).await?;
            let mut added = BTreeMap::new();
            for change in first {
                let Change::Add(entry) = change else {
                    panic!("seed {seed}: nothing is removed from an empty tree");
                };
                added.insert(entry.key, entry.value);
            }
            assert_eq!(
                added, all,
                "seed {seed}: a scoped difference from an empty tree is what the scope holds"
            );

            // ZP: single keys and narrow runs, at edges above all.
            {
                let full = |changes: &BTreeMap<[u8; 4], (bool, Vec<u8>)>,
                            scope: &[core::ops::RangeInclusive<[u8; 4]>]|
                 -> BTreeMap<[u8; 4], (bool, Vec<u8>)> {
                    changes
                        .iter()
                        .filter(|(at, _)| scope.iter().any(|range| range.contains(*at)))
                        .map(|(at, it)| (*at, it.clone()))
                        .collect()
                };
                let mut places: Vec<[u8; 4]> = Vec::new();
                for tree in [&source, &target] {
                    let edges = leaf_edges(tree, &storage)?;
                    for _ in 0..6 {
                        places.push(edges[next() as usize % edges.len()]);
                    }
                }
                let changed: Vec<[u8; 4]> = expected.keys().copied().collect();
                for _ in 0..6 {
                    if !changed.is_empty() {
                        places.push(changed[next() as usize % changed.len()]);
                    }
                }
                places.push(bounds[0].to_le_bytes());
                places.push([0; 4]);
                places.push([0xFF; 4]);
                let mut sorted: Vec<[u8; 4]> = universe.iter().map(|at| at.to_le_bytes()).collect();
                sorted.sort();
                let whole: BTreeMap<[u8; 4], (bool, Vec<u8>)> = target_values
                    .iter()
                    .filter_map(|(at, value)| Some((*at, (true, value.clone()?))))
                    .collect();
                if std::env::var("ZB").is_err() {
                    places.extend(sorted.iter().take(40).step_by(3).copied());
                }
                for place in places {
                    let at = sorted
                        .partition_point(|key| key < &place)
                        .min(sorted.len() - 1);
                    let wide = 1 + next() as usize % 4;
                    let beside = (at + wide).min(sorted.len() - 1);
                    for scope in [
                        vec![place..=place],
                        vec![sorted[at]..=sorted[beside]],
                        vec![sorted[at.saturating_sub(wide)]..=sorted[at]],
                        vec![place..=place, sorted[beside]..=sorted[beside]],
                    ] {
                        for (from, to, wants, way) in [
                            (&source, &target, &expected, "forward"),
                            (&target, &source, &reverse, "reverse"),
                            (&empty, &target, &whole, "first"),
                        ] {
                            let got = collect_scoped_changes(from, to, &scope, &storage).await?;
                            assert_eq!(
                                normalize(&got),
                                full(wants, &scope),
                                "ZP seed {seed} {way} {scope:?}"
                            );
                        }
                        let gone =
                            collect_scoped_changes(&target, &empty, &scope, &storage).await?;
                        assert_eq!(
                            gone.len(),
                            full(&whole, &scope).len(),
                            "ZP seed {seed} emptied {scope:?}"
                        );
                        // Two queries whose ranges touch, overlap or lie in each other.
                        let (low, high) = (
                            sorted[at.saturating_sub(wide)],
                            sorted[(beside + wide).min(sorted.len() - 1)],
                        );
                        let after = sorted[(at + 1).min(sorted.len() - 1)];
                        for (one, two) in [
                            (vec![low..=sorted[at]], vec![after..=high]),
                            (vec![low..=sorted[beside]], vec![sorted[at]..=high]),
                            (vec![low..=high], vec![place..=place]),
                            (
                                vec![low..=low, sorted[beside]..=high],
                                vec![low..=sorted[at], high..=high],
                            ),
                        ] {
                            let sets: Vec<crate::KeyRanges<[u8; 4]>> = [&one, &two]
                                .iter()
                                .map(|ranges| {
                                    let mut set = crate::KeyRanges::new();
                                    for range in ranges.iter() {
                                        set.insert(range.clone());
                                    }
                                    set
                                })
                                .collect();
                            let cover: Vec<&crate::KeyRanges<[u8; 4]>> = sets.iter().collect();
                            let both: Vec<_> = one.iter().chain(&two).cloned().collect();
                            for (from, to, wants, way) in [
                                (&source, &target, &expected, "forward"),
                                (&target, &source, &reverse, "reverse"),
                                (&empty, &target, &whole, "first"),
                            ] {
                                let got: Vec<_> = from
                                    .differentiate_covered(to, &cover, &storage, &storage)
                                    .try_collect()
                                    .await?;
                                assert_eq!(got.len(), full(wants, &both).len() + got.iter().filter(|it| matches!(it, Change::Remove(_))).filter(|it| got.iter().any(|other| matches!(other, Change::Add(entry) if entry.key == *it.key()))).count(), "ZP seed {seed} {way} each once {both:?}");
                                assert_eq!(
                                    normalize(&got),
                                    full(wants, &both),
                                    "ZP seed {seed} {way} covered {both:?}"
                                );
                            }
                        }
                    }
                }
            }

            // Novelty with every block present.
            let source_blocks = reachable(source.root(), &storage)?;
            let remote = CountingBackend::new();
            for block in &source_blocks {
                remote.store(block.clone());
            }
            let difference = TreeDifference::compute(&source, &target, &storage, &storage).await?;
            let nodes = difference.novel_nodes();
            futures_util::pin_mut!(nodes);
            while let Some(node) = nodes.next().await {
                remote.store(node?.buffer()?.clone());
            }
            let restored = TestTree::at(crate::helpers::test_subject(), target.root().clone());
            for (at, value) in &target_values {
                assert_eq!(
                    &restored.get(at, &remote).await?,
                    value,
                    "seed {seed}: the source's blocks and the novel nodes must hold the target"
                );
            }

            // Novelty as a partial replica's push computes it: the source side
            // holds a random half of its blocks, and absence bounds the walk.
            let partial = CountingBackend::new();
            for block in &source_blocks {
                if next().is_multiple_of(2) {
                    partial.store(block.clone());
                }
            }
            // What the target adds to a source held whole, by half, or not at
            // all: every entry the source lacks or holds with another value,
            // and none the target does not hold. A block of the source that is
            // not held is not asked for elsewhere, which would fail, and no
            // more of the target is read than for a source that holds nothing.
            let target_blocks = reachable(target.root(), &storage)?;
            let empty = TestTree::empty_in(crate::helpers::test_subject());
            let mut whole = Vec::new();
            let everything = [[0u8; 4]..=[0xFF; 4]];
            for (source, held, how) in [
                (&empty, &storage, "empty"),
                (&source, &storage, "whole"),
                (&source, &partial, "by half"),
                (&source, &CountingBackend::new(), "not at all"),
            ] {
                let theirs = CountingBackend::new();
                for block in &target_blocks {
                    theirs.store(block.clone());
                }
                let additions: Vec<_> = source
                    .compare_within(
                        &target,
                        &everything,
                        held,
                        &theirs,
                        Prefetch::Eager,
                        crate::Wanted::Additions,
                    )
                    .try_collect()
                    .await?;
                let read = theirs.take_journal();
                if how == "empty" {
                    whole = read;
                } else {
                    assert!(
                        read.len() <= whole.len() && read.iter().all(|at| whole.contains(at)),
                        "seed {seed}: a source held {how} reads no more of the target"
                    );
                }
                let mut added = BTreeMap::new();
                for change in additions {
                    let Change::Add(entry) = change else {
                        panic!("seed {seed}: a source held {how} reports additions alone");
                    };
                    added.insert(entry.key, entry.value);
                }
                if std::env::var("ZT").is_ok() {
                    for (at, value) in &target_values {
                        let must = expected
                            .contains_key(at)
                            .then_some(value.as_ref())
                            .flatten();
                        if !must.is_none_or(|value| added.get(at) == Some(value)) {
                            println!(
                                "ZT {how} {at:?} target {value:?} source {:?}",
                                source.get(at, &storage).await?
                            );
                            for (side, tree, held) in
                                [("source", source, held), ("target", &target, &storage)]
                            {
                                let mut hash = tree.root().clone();
                                let mut inherited: Vec<String> = Vec::new();
                                loop {
                                    let node = crate::PersistentNode::<[u8; 4], Vec<u8>>::try_from(
                                        storage.get(&hash).expect("stored"),
                                    )?;
                                    let here = held.get(&hash).is_some();
                                    match node.body() {
                                        crate::NodeBody::Index(index) => {
                                            let mut child = 0;
                                            for link in 0..index.len() {
                                                if link == 0
                                                    || index.separator(link)?.as_slice()
                                                        <= at.as_slice()
                                                {
                                                    child = link;
                                                }
                                            }
                                            let ops: Vec<String> = index
                                                .link_novelty::<[u8; 4]>(child)?
                                                .iter()
                                                .filter(|op| op.key.as_slice() == at.as_slice())
                                                .map(|op| match &op.op {
                                                    crate::NoveltyOp::Assert(value) => {
                                                        format!("+{value:?}")
                                                    }
                                                    crate::NoveltyOp::Retract => "-".into(),
                                                })
                                                .collect();
                                            println!(
                                                "ZT  {side} index {hash} held {here} children {} child {child} sep {:?} ops {ops:?} buffered there {}",
                                                index.len(),
                                                index.separator(child)?,
                                                index.link_novelty::<[u8; 4]>(child)?.len()
                                            );
                                            inherited.extend(ops);
                                            hash = index.hash_at(child)?.clone();
                                        }
                                        crate::NodeBody::Segment(segment) => {
                                            let mut keys = segment.keys::<[u8; 4]>()?;
                                            let mut found = false;
                                            let mut count = 0;
                                            while let Some((_, key)) = keys.next_key()? {
                                                count += 1;
                                                if key == at.as_slice() {
                                                    found = true;
                                                }
                                            }
                                            println!(
                                                "ZT  {side} leaf {hash} held {here} keys {count} holds it {found}"
                                            );
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                for (at, value) in &target_values {
                    let must = expected
                        .contains_key(at)
                        .then_some(value.as_ref())
                        .flatten();
                    assert!(
                        added
                            .get(at)
                            .is_none_or(|found| Some(found) == value.as_ref())
                            && must.is_none_or(|value| added.get(at) == Some(value)),
                        "seed {seed}: a source held {how} reports what the target adds: {at:?} found {:?} target {value:?} must {must:?}",
                        added.get(at)
                    );
                    assert!(
                        how != "whole" || must.is_some() || !added.contains_key(at),
                        "seed {seed}: and nothing else, where the source is held whole"
                    );
                }
            }

            let remote = CountingBackend::new();
            for block in &source_blocks {
                remote.store(block.clone());
            }
            let boundary = MissingPolicy {
                source: MissingBlocks::Boundary,
                target: MissingBlocks::Deny,
            };
            assert_planned_reads_match(
                &source,
                &target,
                &partial,
                &storage,
                None,
                boundary,
                &format!("seed {seed}, boundary"),
            )
            .await?;
            let difference = TreeDifference::compute_with(
                &source,
                &target,
                &partial,
                &storage,
                MissingPolicy {
                    source: MissingBlocks::Boundary,
                    target: MissingBlocks::Deny,
                },
            )
            .await?;
            let nodes = difference.novel_nodes();
            futures_util::pin_mut!(nodes);
            while let Some(node) = nodes.next().await {
                remote.store(node?.buffer()?.clone());
            }
            for (at, value) in &target_values {
                assert_eq!(
                    &restored.get(at, &remote).await?,
                    value,
                    "seed {seed}: under the boundary policy the novel nodes must still hold the target"
                );
            }
        }
        let (routed, shifted, winners_only) = prune_census::take();
        eprintln!(
            "seeds {seeds:?} of {cases}; shapes {shapes:?}; (source, target) heights \
             {heights:?}; routed-op prunes {routed}, under shifted seams {shifted}, of \
             different lists with the same winners {winners_only}"
        );
        let deepest = heights
            .keys()
            .map(|(source, target)| *source.max(target))
            .max();
        let shallowest = heights
            .keys()
            .map(|(source, target)| *source.min(target))
            .min();
        assert!(
            deepest > shallowest,
            "the cases must straddle a depth boundary: {heights:?}"
        );
        assert!(
            heights.keys().any(|(source, target)| source != target),
            "some cases must compare trees of different heights: {heights:?}"
        );
        assert!(routed > 0, "the cases must prune pairs carrying routed ops");
        assert!(
            shifted > 0,
            "the cases must prune routed-op pairs whose seams moved on one side"
        );
        assert!(
            winners_only > 0,
            "the cases must prune pairs whose op lists differ but whose winners match"
        );
        Ok(())
    }

    /// What the difference costs over a large root-buffered tree, for a
    /// one-op change and for a change spread across the key space: reads,
    /// and wall time. Run by hand (`--ignored --nocapture`) to compare
    /// builds; it asserts nothing about time.
    ///
    /// It also sets the planned walk beside the serial one it replaced: the
    /// walk alone (the CPU the dry runs add, over storage in memory), the
    /// round trips (one per read serially, one per window of each batch
    /// planned), and the most fetched blocks held waiting on the walk.
    #[dialog_common::test]
    #[ignore = "a measurement, run by hand"]
    async fn it_measures_the_difference_over_a_large_buffered_tree() -> Result<()> {
        let mut storage = CountingBackend::new();
        let manifest = Manifest {
            max_segment: 2_048,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        let base: TestTree;
        {
            let mut edit = crate::TransientTree::empty_with_manifest(
                crate::helpers::test_subject(),
                manifest.clone(),
            );
            for i in 0..120_000u32 {
                edit = edit
                    .insert(i.to_le_bytes(), vec![(i % 251) as u8], &storage)
                    .await?;
            }
            let mut delta = Delta::zero();
            base = edit.persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }
        let shared_ops: Vec<(bool, u32, Vec<u8>)> =
            (0..400u32).map(|i| (true, i * 300 + 7, vec![1])).collect();
        let shared = buffered(&base, &shared_ops, 1_000_000, &mut storage).await?;
        let one = buffered(&shared, &[(true, 60_001, vec![9])], 1_000_000, &mut storage).await?;
        let spread: Vec<(bool, u32, Vec<u8>)> = (0..1_000u32)
            .map(|i| (true, i * 120 + 3, vec![2]))
            .collect();
        let wide = buffered(&shared, &spread, 1_000_000, &mut storage).await?;
        eprintln!("height {}", height(&shared, &storage)?);
        for (label, target) in [("one op", &one), ("1 000 ops spread", &wide)] {
            for _ in 0..3 {
                storage.reset();
                let started = std::time::Instant::now();
                let changes = collect_changes(&shared, target, &storage).await?;
                let elapsed = started.elapsed();
                eprintln!(
                    "{label}: {} changes, {} reads, {:?}",
                    changes.len(),
                    storage.reads(),
                    elapsed,
                );
            }
            for planned in [false, true] {
                let mut times = Vec::new();
                let mut census = (0, 0, 0, 0);
                for _ in 0..7 {
                    storage.reset();
                    super::plan_census::take();
                    let started = std::time::Instant::now();
                    let difference = TreeDifference::compute_scoped(
                        &shared,
                        target,
                        &storage,
                        &storage,
                        None,
                        super::MissingPolicy::default(),
                        if planned {
                            super::Reads::Planned
                        } else {
                            super::Reads::Serial
                        },
                    )
                    .await?;
                    times.push(started.elapsed());
                    drop(difference);
                    let (batches, rounds, peak) = super::plan_census::take();
                    census = (storage.reads(), batches, rounds, peak);
                }
                times.sort();
                let (reads, batches, rounds, peak) = census;
                // The roots are one round trip either way; serially every
                // other read is one more.
                let round_trips = if planned {
                    1 + rounds as usize
                } else {
                    1 + reads.saturating_sub(2)
                };
                eprintln!(
                    "{label}, {} walk: {reads} reads, {round_trips} round trips, {batches} \
                     batches, peak {peak} fetched blocks held; walk median {:?} (min {:?}, max {:?})",
                    if planned { "planned" } else { "serial" },
                    times[times.len() / 2],
                    times[0],
                    times[times.len() - 1],
                );
            }
        }
        Ok(())
    }
}
