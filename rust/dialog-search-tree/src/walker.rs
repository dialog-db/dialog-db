use crate::nodes::{Preload, Read};
use dialog_capability::Provider;
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
};

use async_stream::try_stream;
use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync, Priority};
use futures_core::Stream;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use nonempty::NonEmpty;
use rkyv::{
    Deserialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

use std::sync::Arc;

use crate::{
    DecodedKeys, DialogSearchTreeError, Entry, IndexView, Key, Link, NodeBody, NoveltyOp,
    PersistentNode, Reading, Relevance, Value, into_owned,
};

/// How [`TreeWalker::stream`] materializes the keys of the entries it yields.
///
/// The typed instantiation (any [`Key`]) rebuilds the tree's key from the
/// entry bytes — one allocation and copy per yielded entry. The
/// [`KeyHandle`] instantiation instead hands out handles into the leaf's
/// memoized decoded-keys arena, so a warm leaf's entries yield with NO
/// per-entry copy; consumers that only need the key BYTES (the fact
/// scan, which re-splits them itself) read through `as_ref`.
pub trait ScanKey: Sized + ConditionalSend {
    /// Build a yielded key from plain bytes: a buffered novelty op, or a
    /// cold leaf's streaming decode (whose per-key buffer is transient).
    fn from_entry_bytes(bytes: &[u8]) -> Result<Self, DialogSearchTreeError>;

    /// Build a yielded key from a warm leaf's memoized arena. Defaults to
    /// copying out via [`from_entry_bytes`](Self::from_entry_bytes).
    fn from_arena(keys: &Arc<DecodedKeys>, at: usize) -> Result<Self, DialogSearchTreeError> {
        Self::from_entry_bytes(keys.get(at).ok_or_else(|| {
            DialogSearchTreeError::Operation(format!("decoded key index {at} out of range"))
        })?)
    }
}

/// The typed instantiation of [`ScanKey`]: rebuilds the tree's own [`Key`]
/// from the entry bytes. A wrapper rather than a blanket impl so it cannot
/// conflict with [`KeyHandle`]'s impl under coherence.
struct TypedKey<K>(K);

impl<K: Key + ConditionalSend> ScanKey for TypedKey<K> {
    fn from_entry_bytes(bytes: &[u8]) -> Result<Self, DialogSearchTreeError> {
        Ok(TypedKey(K::try_from_bytes(bytes)?))
    }
}

/// A yielded entry's key bytes, without the typed-key copy: either a handle
/// into a warm leaf's memoized [`DecodedKeys`] arena (cloning clones the
/// `Arc`; the arena stays alive as long as any handle does), or an owned
/// copy for the sources that have no arena — buffered novelty ops and cold
/// leaves' streaming decodes.
///
/// Order note: handles compare/read only through [`as_ref`](AsRef), so the
/// tree's byte order is preserved exactly.
#[derive(Clone, Debug)]
pub enum KeyHandle {
    /// An owned copy (novelty op or cold streaming decode).
    Owned(Vec<u8>),
    /// A borrowed slice of a warm leaf's decoded arena. `at` is validated
    /// against the arena on construction ([`ScanKey::from_arena`]).
    Arena {
        /// The leaf's decoded keys, shared with the node's memo.
        keys: Arc<DecodedKeys>,
        /// This entry's index in the arena.
        at: usize,
    },
}

impl KeyHandle {
    /// This key as a copy of its own, which keeps no leaf's arena alive.
    pub fn detached(self) -> Self {
        match self {
            KeyHandle::Owned(_) => self,
            KeyHandle::Arena { .. } => KeyHandle::Owned(self.as_ref().to_vec()),
        }
    }
}

impl AsRef<[u8]> for KeyHandle {
    fn as_ref(&self) -> &[u8] {
        match self {
            KeyHandle::Owned(bytes) => bytes,
            // In range by construction: `from_arena` validated `at`.
            KeyHandle::Arena { keys, at } => keys.get(*at).expect("arena handle in range"),
        }
    }
}

impl ScanKey for KeyHandle {
    fn from_entry_bytes(bytes: &[u8]) -> Result<Self, DialogSearchTreeError> {
        Ok(Self::Owned(bytes.to_vec()))
    }

    fn from_arena(keys: &Arc<DecodedKeys>, at: usize) -> Result<Self, DialogSearchTreeError> {
        if keys.get(at).is_none() {
            return Err(DialogSearchTreeError::Operation(format!(
                "decoded key index {at} out of range"
            )));
        }
        Ok(Self::Arena {
            keys: Arc::clone(keys),
            at,
        })
    }
}

/// A buffered op that won its key during [`pending_for_leaf`]'s collection
/// pass, located by position instead of decoded: `level` names the path layer
/// whose descended link buffers it, `at` its entry index there, and `slot` its
/// value-table slot (tracked while streaming, so decoding it later costs no
/// polarity re-scan). Values are decoded only for the winners that survive
/// every narrowing and shadowing step, in the final decode pass.
struct PendingWinner {
    key: Vec<u8>,
    level: usize,
    at: usize,
    slot: usize,
}

/// Merges two key-sorted winner lists, keeping the `shallow` entry where both
/// hold a key: across the path the root-most layer's op is the newest. Runs
/// linear in the combined length, replacing the per-key membership scan that
/// made accumulation quadratic in the buffered-op count.
fn merge_winners(shallow: Vec<PendingWinner>, deeper: Vec<PendingWinner>) -> Vec<PendingWinner> {
    if deeper.is_empty() {
        return shallow;
    }
    if shallow.is_empty() {
        return deeper;
    }
    let mut merged = Vec::with_capacity(shallow.len() + deeper.len());
    let mut left = shallow.into_iter().peekable();
    let mut right = deeper.into_iter().peekable();
    loop {
        match (left.peek(), right.peek()) {
            (Some(l), Some(r)) => match l.key.cmp(&r.key) {
                std::cmp::Ordering::Less => merged.push(left.next().expect("peeked")),
                std::cmp::Ordering::Greater => merged.push(right.next().expect("peeked")),
                std::cmp::Ordering::Equal => {
                    merged.push(left.next().expect("peeked"));
                    right.next();
                }
            },
            (Some(_), None) => merged.push(left.next().expect("peeked")),
            (None, Some(_)) => merged.push(right.next().expect("peeked")),
            (None, None) => break,
        }
    }
    merged
}

/// Whether `key` lies below `start`, i.e. before the walk's range begins.
fn below_start(start: &Bound<&[u8]>, key: &[u8]) -> bool {
    match start {
        Bound::Included(bound) => key < *bound,
        Bound::Excluded(bound) => key <= *bound,
        Bound::Unbounded => false,
    }
}

/// Whether `key` lies past `end`, i.e. beyond the walk's range.
fn past_end_bytes(end: &Bound<&[u8]>, key: &[u8]) -> bool {
    match end {
        Bound::Included(bound) => key > *bound,
        Bound::Excluded(bound) => key >= *bound,
        Bound::Unbounded => false,
    }
}

/// The buffered ops covering the leaf a walk currently sits on, resolved to one
/// winning op per key and sorted by key, restricted to the walk's `[start, end]`
/// byte bounds.
///
/// `path` is the walk's ancestor stack, root first, each entry paired with the
/// index of the child it descended into. Novelty is stored per child link, so
/// each level contributes exactly the descended link's buffer; what a
/// shallower level contributed is narrowed to the descended link's share at
/// each deeper level by the same partition rule a flush uses (child `at`
/// takes `[sep(at), sep(at + 1))`, child 0 also takes everything below its
/// own separator, the last child runs open-ended). Successive narrowing
/// leaves, at the leaf, exactly the ops a flush would deliver to it — no
/// cross-level span inheritance exists to get wrong.
///
/// The range restriction is sound because the walker only ever surfaces a
/// buffered op after an in-range check: an op outside the bounds can never
/// yield, so collecting it (let alone decoding its value) is pure waste — and
/// for a point read it was most of the buffered-path cost, since the root
/// buffer holds ops for the whole subtree while the probe wants one key.
///
/// Precedence: WITHIN one link's buffer the last entry for a key is the newest
/// and wins; ACROSS the path the first (root-most) layer holding the key wins,
/// because writes land in the root buffer and a flush only moves ops downward,
/// so deeper always means older.
#[allow(clippy::type_complexity)]
fn pending_for_leaf<Key, Value>(
    path: &[(PersistentNode<Key, Value>, Option<usize>)],
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
) -> Result<Vec<(Vec<u8>, NoveltyOp<Value>)>, DialogSearchTreeError>
where
    Key: self::Key + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
{
    let mut winners: Vec<PendingWinner> = Vec::new();
    for (level, (node, descended)) in path.iter().enumerate() {
        let NodeBody::Index(index) = node.body() else {
            continue;
        };
        let Some(at) = *descended else { continue };

        // Narrow what shallower levels handed down to the descended link's
        // share. Ops already collected sit within this node's range, so the
        // partition against this node's own separators is all it takes.
        if !winners.is_empty() {
            let lower = if at == 0 {
                None
            } else {
                Some(index.separator(at)?)
            };
            let upper = if at + 1 < index.len() {
                Some(index.separator(at + 1)?)
            } else {
                None
            };
            winners.retain(|winner| {
                lower
                    .as_ref()
                    .is_none_or(|lower| winner.key.as_slice() >= lower.as_slice())
                    && upper
                        .as_ref()
                        .is_none_or(|upper| winner.key.as_slice() < upper.as_slice())
            });
        }

        // This level's buffer is deeper (older) than everything accumulated,
        // so on a shared key the shallower layer's op wins the merge. Within
        // the buffer equal keys are contiguous and the last op of a run is
        // the newest. One streaming pass collects the in-range run winners
        // by position; no key outside the walk's bounds is materialized and
        // no value is decoded here at all.
        let Some(buffer) = index.buffer_for(at) else {
            continue;
        };
        let mut runs: Vec<PendingWinner> = Vec::new();
        // `keys()` validates the buffer (count vs polarity vs value tables),
        // so the polarity reads below cannot misread a well-formed buffer.
        let mut keys = buffer.keys::<Key>()?;
        let mut asserts = 0usize;
        while let Some((entry_at, key)) = keys.next_key()? {
            let slot = asserts;
            if buffer.is_assert(entry_at) {
                asserts += 1;
            }
            // Keys stream in sorted order: everything past the end bound
            // stays out of range for the rest of the buffer.
            if past_end_bytes(&end, key) {
                break;
            }
            if below_start(&start, key) {
                continue;
            }
            match runs.last_mut() {
                Some(last) if last.key.as_slice() == key => {
                    last.at = entry_at;
                    last.slot = slot;
                }
                _ => runs.push(PendingWinner {
                    key: key.to_vec(),
                    level,
                    at: entry_at,
                    slot,
                }),
            }
        }
        winners = merge_winners(winners, runs);
    }

    // Decode values only for the ops that actually won: everything narrowed
    // away or shadowed by a shallower layer cost a position, not a decode.
    winners
        .into_iter()
        .map(|winner| {
            let (node, descended) = &path[winner.level];
            let at = descended.ok_or_else(|| {
                DialogSearchTreeError::Node("pending winner on an undescended layer".into())
            })?;
            let buffer = node.as_index()?.buffer_for(at).ok_or_else(|| {
                DialogSearchTreeError::Node("pending winner on a bufferless link".into())
            })?;
            let op = buffer.op_with_slot(winner.at, winner.slot)?;
            Ok((winner.key, op))
        })
        .collect()
}

/// The winning buffered op for `key` along a root-to-leaf search path, or
/// `None` when no ancestor has one pending.
///
/// A write lands in a node's buffer and only reaches a leaf when that buffer
/// overflows, so a read that consults the leaf alone misses every recent write
/// to that key. Novelty rides the child links, and an op routes to exactly the
/// link the search descends (routing and enqueue share one rule), so only the
/// descended link's buffer is consulted at each layer. Within one buffer the
/// last op for a key wins (matching how a flush replays it); across the path
/// the FIRST layer holding the key wins, because ops flow root to leaf and
/// deeper therefore means older.
pub fn pending_for_key<Key, Value>(
    path: &[TreeLayer<Key, Value>],
    key: &[u8],
) -> Result<Option<NoveltyOp<Value>>, DialogSearchTreeError>
where
    Key: self::Key + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
{
    for layer in path {
        let NodeBody::Index(index) = layer.host.body() else {
            continue;
        };
        let Some(buffer) = index.buffer_for(layer.index) else {
            continue;
        };
        // One streaming pass per buffer: the walk stops at the first key past
        // the probe, the winner's value-table slot is tracked as the polarity
        // column is walked, and only a winning op's value is decoded.
        if let Some(op) = buffer.resolve::<Key>(key)? {
            // The path is root first, so this is the shallowest layer holding
            // the key: its op is the newest, and any deeper hit is an older
            // copy a flush pushed down before this one was buffered.
            return Ok(Some(op));
        }
    }
    Ok(None)
}

/// A traversal mechanism for walking through a tree structure.
pub struct TreeWalker<Key, Value>
where
    Key: self::Key,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + ConditionalSync,
{
    /// The root node to walk from, or `None` for a tree with no stored
    /// root (an empty tree that was never persisted): every walk over it
    /// yields nothing without touching storage.
    root: Option<Blake3Hash>,

    key: PhantomData<Key>,
    value: PhantomData<Value>,
}

impl<Key, Value> TreeWalker<Key, Value>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
{
    /// Creates a new [`TreeWalker`] over the given stored root — `None`
    /// walks the empty tree.
    pub fn new(root: Option<Blake3Hash>) -> Self {
        Self {
            root,

            key: PhantomData,
            value: PhantomData,
        }
    }

    /// Returns a stream of entries within the specified key range.
    pub fn stream<R, Env>(
        self,
        range: R,
        env: &Env,
        reading: Reading,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        // A thin adapter, not another generator: wrapping the walk in a
        // second `try_stream!` layer measurably bloats every future that
        // embeds a walk (clippy's `large_futures` catches it downstream).
        futures_util::TryStreamExt::map_ok(
            self.stream_scan::<R, Env, TypedKey<Key>, ()>(range, env, reading, ()),
            |entry| Entry::new(entry.key.0, entry.value),
        )
    }

    /// [`stream`](Self::stream), yielding each entry's key as a
    /// [`KeyHandle`] instead of the typed [`Key`]: a warm leaf's entries
    /// borrow the memoized decoded-keys arena with NO per-entry copy, and
    /// only novelty ops and cold streaming decodes copy. For consumers that
    /// work on the raw key bytes. It passes over the subtrees that hold no
    /// key `sought` is after ([`Relevance`]), without reading them.
    pub fn stream_handles<R, Env, Sought>(
        self,
        range: R,
        env: &Env,
        reading: Reading,
        sought: Sought,
    ) -> impl Stream<Item = Result<Entry<KeyHandle, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Sought: Relevance,
    {
        self.stream_scan::<R, Env, KeyHandle, Sought>(range, env, reading, sought)
    }

    /// [`stream`](Self::stream) in reverse: the entries within `range`, the
    /// greatest key first. It yields what a forward walk of the same range
    /// yields, buffered novelty included, in the opposite order.
    pub fn stream_reverse<R, Env>(
        self,
        range: R,
        env: &Env,
        reading: Reading,
    ) -> impl Stream<Item = Result<Entry<Key, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        futures_util::TryStreamExt::map_ok(
            self.stream_scan_reverse::<R, Env, TypedKey<Key>, ()>(range, env, reading, ()),
            |entry| Entry::new(entry.key.0, entry.value),
        )
    }

    /// [`stream_reverse`](Self::stream_reverse), yielding each entry's key
    /// as a [`KeyHandle`], as [`stream_handles`](Self::stream_handles) does.
    pub fn stream_handles_reverse<R, Env, Sought>(
        self,
        range: R,
        env: &Env,
        reading: Reading,
        sought: Sought,
    ) -> impl Stream<Item = Result<Entry<KeyHandle, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Sought: Relevance,
    {
        self.stream_scan_reverse::<R, Env, KeyHandle, Sought>(range, env, reading, sought)
    }

    /// The walk of [`stream_reverse`](Self::stream_reverse) and
    /// [`stream_handles_reverse`](Self::stream_handles_reverse).
    ///
    /// It descends from the root to the last leaf that can hold a key
    /// within the end bound, then steps to the previous child at each
    /// level, reading each leaf from its last entry. At each leaf it merges
    /// the buffered ops of the ancestors on its path, as the forward walk
    /// does, in the opposite order: an op whose key sorts above a stored
    /// entry yields first, and an op on the key of a stored entry takes its
    /// place. The walk ends at the first stored key below the start bound.
    ///
    /// A leaf is entered from its end, so its keys are decoded whole
    /// ([`PersistentNode::keys_by_position`]), whichever way the node is
    /// held. It warms no sibling ahead: a reader of the greatest keys stops
    /// after a few of them, so a read-ahead would fetch leaves that no one
    /// reads.
    fn stream_scan_reverse<R, Env, Out, Sought>(
        self,
        range: R,
        env: &Env,
        reading: Reading,
        sought: Sought,
    ) -> impl Stream<Item = Result<Entry<Out, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Out: ScanKey + 'static,
        Sought: Relevance,
    {
        // Boxed before the walk is made, so that a walk after every key in its
        // range, as most are, is larger by one empty pointer only.
        let sought = sought.selects().then(|| Box::new(sought));
        try_stream! {
            let Some(root) = self.root.clone() else {
                return;
            };
            let start_bytes = match range.start_bound() {
                Bound::Included(bound) => Bound::Included(bound.as_ref()),
                Bound::Excluded(bound) => Bound::Excluded(bound.as_ref()),
                Bound::Unbounded => Bound::Unbounded,
            };
            let end_bytes = match range.end_bound() {
                Bound::Included(bound) => Bound::Included(bound.as_ref()),
                Bound::Excluded(bound) => Bound::Excluded(bound.as_ref()),
                Bound::Unbounded => Bound::Unbounded,
            };

            // The descent to the last leaf the range can visit: at each
            // level, the last child that can hold a key within the end
            // bound. Children past it hold only keys past the bound, and so
            // does every buffered op routed to them.
            const MAXIMUM_TREE_DEPTH: usize = 32;
            let mut path: IndexedPath<Key, Value> = Vec::new();
            let mut next = root;
            loop {
                if path.len() > MAXIMUM_TREE_DEPTH {
                    Err(DialogSearchTreeError::Operation(format!(
                        "Tree depth exceded the soft maximum ({MAXIMUM_TREE_DEPTH})"
                    )))?;
                }
                let node = reading.node(env, &next).await?;
                let child = match node.body() {
                    NodeBody::Index(index) if index.is_empty() => return,
                    NodeBody::Index(index) => {
                        let child = index.children_within(end_bytes)?.saturating_sub(1);
                        next = index.hash_at(child)?.clone();
                        Some(child)
                    }
                    NodeBody::Segment(_) => None,
                };
                let leaf = child.is_none();
                path.push((node, child));
                if leaf {
                    break;
                }
            }

            'walk: while let Some((node, maybe_index)) = path.pop() {
                if let NodeBody::Index(index) = node.body() {
                    let mut child_index = match maybe_index {
                        // The first child is done: the parent steps left.
                        Some(0) => continue,
                        Some(at) => at - 1,
                        None if index.is_empty() => continue,
                        None => index.len() - 1,
                    };
                    if let Some(sought) = &sought {
                        let mut held = may_hold(&**sought, &path, index, child_index)?;
                        while !held && child_index > 0 {
                            child_index -= 1;
                            held = may_hold(&**sought, &path, index, child_index)?;
                        }
                        if !held {
                            continue;
                        }
                    }
                    let hash = index.hash_at(child_index)?;
                    let next_node = reading.node(env, hash).await?;
                    path.push((node, Some(child_index)));
                    path.push((next_node, None));
                    continue;
                }

                // The buffered ops that cover this leaf, within the range,
                // in key order: the same set the forward walk merges here.
                let pending = pending_for_leaf::<Key, Value>(&path, start_bytes, end_bytes)?;
                let mut buffered = pending.into_iter().rev().peekable();

                let keys = node.keys_by_position()?;
                let end_at = match &end_bytes {
                    Bound::Included(bound) => {
                        let at = keys.lower_bound(bound);
                        if keys.get(at) == Some(*bound) { at + 1 } else { at }
                    }
                    Bound::Excluded(bound) => keys.lower_bound(bound),
                    Bound::Unbounded => keys.len(),
                };
                // Resolved once per leaf, and only when a stored entry
                // yields, as the forward walk does.
                let mut segment = None;
                for at in (0..end_at).rev() {
                    let key = keys.get(at).ok_or_else(|| {
                        DialogSearchTreeError::Access(format!(
                            "a leaf's decoded keys hold no key at {at} of {}",
                            keys.len()
                        ))
                    })?;
                    // Buffered inserts sorting after this entry.
                    while let Some((buffered_key, op)) =
                        buffered.next_if(|(buffered_key, _)| buffered_key.as_slice() > key)
                    {
                        if let NoveltyOp::Assert(value) = op {
                            let entry_key = Out::from_entry_bytes(&buffered_key)?;
                            yield Entry::new(entry_key, value);
                        }
                    }

                    // A covering op supersedes the stored entry.
                    if let Some((buffered_key, op)) =
                        buffered.next_if(|(buffered_key, _)| buffered_key.as_slice() == key)
                    {
                        if let NoveltyOp::Assert(value) = op {
                            let entry_key = Out::from_entry_bytes(&buffered_key)?;
                            yield Entry::new(entry_key, value);
                        }
                        continue;
                    }

                    // Entries only descend, so a key below the start ends
                    // the walk. Every buffered op left sorts below it, and
                    // so below the start too.
                    if below_start(&start_bytes, key) {
                        break 'walk;
                    }
                    let segment = match &segment {
                        Some(segment) => segment,
                        None => {
                            let NodeBody::Segment(resolved) = node.body() else {
                                Err(DialogSearchTreeError::Access(
                                    "a node read as a leaf is not a segment".to_string(),
                                ))?;
                                return;
                            };
                            segment.insert(resolved)
                        }
                    };
                    let value = into_owned(segment.value_at(at)?)?;
                    let entry_key = Out::from_arena(&keys, at)?;
                    yield Entry::new(entry_key, value);
                }

                // Buffered inserts below the first stored entry of this
                // leaf. Already range-restricted, so every assert yields.
                for (buffered_key, op) in buffered {
                    if let NoveltyOp::Assert(value) = op {
                        let entry_key = Out::from_entry_bytes(&buffered_key)?;
                        yield Entry::new(entry_key, value);
                    }
                }
            }
        }
    }

    /// The walk shared by [`stream`](Self::stream) and
    /// [`stream_handles`](Self::stream_handles); `Out` decides how yielded
    /// keys materialize (see [`ScanKey`]).
    fn stream_scan<R, Env, Out, Sought>(
        self,
        range: R,
        env: &Env,
        reading: Reading,
        sought: Sought,
    ) -> impl Stream<Item = Result<Entry<Out, Value>, DialogSearchTreeError>> + ConditionalSend
    where
        R: RangeBounds<Key> + ConditionalSend,
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Out: ScanKey + 'static,
        Sought: Relevance,
    {
        // Decided once for the walk, and boxed before it is made: most are
        // after every key in their range, and carry one empty pointer and ask
        // nothing.
        let mut passing = sought.selects().then(|| Box::new(PassedOver::new(sought)));
        try_stream! {
            // Get the start key. Included/Excluded ranges are identical here,
            // the check if key is in range is below, and this will at most read
            // one unnecessary segment iff `Bound::Excluded(K)` and `K` is a
            // boundary node. An unbounded start begins at the leftmost leaf,
            // which searching for the minimum key descends to.
            let start_key = match range.start_bound() {
                Bound::Included(start) => start.clone(),
                Bound::Excluded(start) => start.clone(),
                Bound::Unbounded => <Key as self::Key>::min(),
            };
            let end_bytes = match range.end_bound() {
                Bound::Included(bound) => Bound::Included(bound.as_ref()),
                Bound::Excluded(bound) => Bound::Excluded(bound.as_ref()),
                Bound::Unbounded => Bound::Unbounded,
            };
            let Some((mut search_path, mut beside)) = self
                .enter(&start_key, end_bytes, env, &reading, passing.as_deref_mut())
                .await?
            else {
                return;
            };
            let mut held: NamedNodes<Key, Value> = Vec::new();
            let mut entered_range = false;
            let mut warming = FuturesUnordered::new();
            let mut queued = HashSet::new();

            'walk: while let Some((node, maybe_index)) = search_path.pop() {
                let body = node.body();
                let is_segment = matches!(body, NodeBody::Segment(_));
                if !is_segment {
                    let NodeBody::Index(index) = body else {
                        unreachable!("checked above")
                    };
                    let mut child_index = if let Some(index) = maybe_index {
                        index + 1
                    } else {
                        0
                    };

                    if child_index < index.len() {
                        let visitable = index.children_within(end_bytes)?;
                        // A child that holds nothing sought is passed over,
                        // and warmed neither.
                        if let Some(passing) = &mut passing {
                            for at in child_index..visitable {
                                passing.judge(&search_path, index, at)?;
                            }
                            while child_index < visitable
                                && passing.passes(index.hash_at(child_index)?)
                            {
                                child_index += 1;
                            }
                            // The range may go on in the next subtree.
                            if child_index == index.len() {
                                continue;
                            }
                        }
                        // A sibling the walk moves on to begins at its
                        // separator, and past the range's end so do every
                        // later sibling and every later subtree of the
                        // ancestors: the walk is over. A leaf that ends
                        // exactly at the range's end holds no key past it to
                        // stop the walk, so without this the scan read the
                        // next subtree down to its first leaf, a fetch on a
                        // replica that does not hold it, only to find that
                        // leaf's first key past the end. The first child is
                        // exempt: the walk entered this node, so some of it
                        // is routed keys the range can hold.
                        if child_index > 0 && child_index >= visitable {
                            break 'walk;
                        }
                        // The scan will walk this node's remaining children in
                        // turn, so start reading them now and let them land in
                        // the cache while the walk descends into the first of
                        // them. Only children the range can still visit are
                        // warmed: a narrow scan (an entity probe) would
                        // otherwise queue siblings past its end bound at every
                        // level, fetches the walk then drops mid-flight when
                        // the stream ends — paid for on a remote backend,
                        // delivered to no one. A sibling still queued from an
                        // earlier descent is not queued twice. Nothing caps
                        // the read-ahead here: a scan reads every one of these
                        // siblings unless it stops early, and how many cross
                        // the wire at once is the hydration scheduler's
                        // decision per site, where a read this scan has queued
                        // but the scheduler has not admitted costs nothing to
                        // abandon.
                        // Whether there is anywhere for a read-ahead to
                        // land is the environment's business: one that
                        // keeps nothing does nothing with a preload, and
                        // the walk reads each sibling as it reaches it.
                        for sibling in (child_index + 1)..visitable {
                            let hash = index.hash_at(sibling)?.clone();
                            if passing.as_ref().is_some_and(|it| it.passes(&hash)) {
                                continue;
                            }
                            if queued.insert(hash.clone()) {
                                warming.push(reading.warm(env, hash));
                            }
                        }

                        // A child whose read-ahead is still in flight is joined
                        // by driving that read-ahead to completion. This walk
                        // queued it, so this walk polls it: the one join that
                        // is sound. The read that follows is served from the
                        // cache, or fetches for itself if the read-ahead
                        // failed.
                        let hash = index.hash_at(child_index)?;
                        if queued.contains(hash) {
                            until_warmed(hash, &mut warming, &mut queued).await;
                        }
                        // The way to this child may have been read, or be on its
                        // way, since the scan began.
                        if beside.as_ref().is_some_and(|it| it.name == *hash)
                            && let Some(way) = beside.take()
                        {
                            held = while_warming(way.nodes(), &mut warming, &mut queued).await;
                        }
                        let next_node = match held.iter().position(|(name, _)| name == hash) {
                            Some(at) => held.swap_remove(at).1,
                            None => {
                                while_warming(reading.node(env, hash), &mut warming, &mut queued)
                                    .await?
                            }
                        };
                        search_path.push((node, Some(child_index)));
                        search_path.push((next_node, None));
                    } else {
                        // Parent needs to check next sibling
                        continue;
                    }
                    continue;
                }

                // Ops buffered on the ancestors of this leaf are part of the
                // tree's content: a write lands in a node's buffer and only
                // reaches a leaf when that buffer overflows, so a walk that
                // reads segments alone misses every recent write. Merge the
                // covering ops over the stored entries, exactly as a flush
                // would resolve them — restricted to the walk's own range,
                // since an out-of-range op can never yield (`Key`'s order
                // agrees with its bytes, so bounds compare through `as_ref`).
                let start_bytes = match range.start_bound() {
                    Bound::Included(bound) => Bound::Included(bound.as_ref()),
                    Bound::Excluded(bound) => Bound::Excluded(bound.as_ref()),
                    Bound::Unbounded => Bound::Unbounded,
                };
                let pending = pending_for_leaf::<Key, Value>(&search_path, start_bytes, end_bytes)?;
                let mut buffered = pending.into_iter().peekable();

                // A leaf re-touched across selects (a join re-selects the same
                // branch once per outer binding, landing on the same leaves)
                // reuses a decode memoized on the node buffer; a leaf touched
                // once (a single range scan) streams its keys without paying to
                // materialize a cache it would never reuse. `should_memoize_keys`
                // returns `false` on the first touch, `true` from the second on.
                //
                // Both arms resolve buffered ops identically; only how the
                // stored keys are obtained differs.
                if node.should_memoize_keys() {
                    let keys = node.memoized_keys()?;
                    // The memoized decode has random access, so enter the leaf
                    // at the range's partition point instead of visiting every
                    // entry before it — the difference between O(leaf) and
                    // O(log leaf + hits) per point-shaped read. Buffered ops
                    // are already range-restricted, so none sort below the
                    // entry point's range.
                    let start_at = match &start_bytes {
                        Bound::Included(bound) | Bound::Excluded(bound) => {
                            keys.lower_bound(bound)
                        }
                        Bound::Unbounded => 0,
                    };
                    // Resolve the segment at most once per leaf, and only when
                    // an entry actually yields: `body()` is a full bytecheck
                    // validation of the node buffer, so resolving per yielded
                    // entry costs O(entries × node size) on the memoized
                    // (join) hot path, while resolving eagerly taxes leaves
                    // the range never enters.
                    let mut segment = None;
                    for at in start_at..keys.len() {
                        let key = keys.get(at).expect("index in range");
                        // Buffered inserts sorting before this entry.
                        while let Some((buffered_key, _)) = buffered.peek() {
                            if buffered_key.as_slice() >= key {
                                break;
                            }
                            let (buffered_key, op) = buffered.next().expect("peeked");
                            if let NoveltyOp::Assert(value) = op {
                                entered_range = true;
                                let entry_key = Out::from_entry_bytes(&buffered_key)?;
                                yield Entry::new(entry_key, value);
                            }
                        }

                        // A covering op supersedes the stored entry.
                        if matches!(buffered.peek(), Some((buffered_key, _)) if buffered_key.as_slice() == key) {
                            let (buffered_key, op) = buffered.next().expect("peeked");
                            if let NoveltyOp::Assert(value) = op {
                                entered_range = true;
                                let entry_key = Out::from_entry_bytes(&buffered_key)?;
                                yield Entry::new(entry_key, value);
                            }
                            continue;
                        }

                        // Byte-level range check: `Key`'s order agrees with
                        // its bytes, so the typed key is only materialized
                        // for entries that actually yield.
                        if !below_start(&start_bytes, key) && !past_end_bytes(&end_bytes, key) {
                            entered_range = true;
                            let segment = match &segment {
                                Some(segment) => segment,
                                None => {
                                    let NodeBody::Segment(resolved) = node.body() else {
                                        unreachable!("segment checked above")
                                    };
                                    segment.insert(resolved)
                                }
                            };
                            let value = into_owned(segment.value_at(at)?)?;
                            // The memoized arena outlives the yield, so a
                            // `KeyHandle` consumer borrows it copy-free; the
                            // typed consumer copies out, as before.
                            let entry_key = Out::from_arena(&keys, at)?;
                            yield Entry::new(entry_key, value);
                        // Entries only ascend, so a key past the range's end
                        // ends the walk. The `past_end_bytes` half must NOT be
                        // gated on `entered_range`: a scan whose range hits no
                        // stored entry would otherwise never exit and would
                        // walk the rest of the tree, making an empty lookup
                        // cost the size of the database.
                        } else if entered_range || past_end_bytes(&end_bytes, key) {
                            break 'walk;
                        }
                    }
                } else {
                    let NodeBody::Segment(segment) = node.body() else {
                        unreachable!("segment checked above")
                    };
                    // Over rows the leaf is entered at the range's start;
                    // a block's columnar keys stream from the first.
                    let mut keys = match &start_bytes {
                        Bound::Included(bound) | Bound::Excluded(bound) => {
                            segment.keys_from::<Key>(bound)?
                        }
                        Bound::Unbounded => segment.keys::<Key>()?,
                    };
                    while let Some((at, key)) = keys.next_key()? {
                        // Buffered inserts sorting before this entry.
                        while let Some((buffered_key, _)) = buffered.peek() {
                            if buffered_key.as_slice() >= key {
                                break;
                            }
                            let (buffered_key, op) = buffered.next().expect("peeked");
                            if let NoveltyOp::Assert(value) = op {
                                entered_range = true;
                                let entry_key = Out::from_entry_bytes(&buffered_key)?;
                                yield Entry::new(entry_key, value);
                            }
                        }

                        // A covering op supersedes the stored entry.
                        if matches!(buffered.peek(), Some((buffered_key, _)) if buffered_key.as_slice() == key) {
                            let (buffered_key, op) = buffered.next().expect("peeked");
                            if let NoveltyOp::Assert(value) = op {
                                entered_range = true;
                                let entry_key = Out::from_entry_bytes(&buffered_key)?;
                                yield Entry::new(entry_key, value);
                            }
                            continue;
                        }

                        // Byte-level range check, as in the memoized arm.
                        if !below_start(&start_bytes, key) && !past_end_bytes(&end_bytes, key) {
                            entered_range = true;
                            let value = into_owned(segment.value_at(at)?)?;
                            let entry_key = Out::from_entry_bytes(key)?;
                            yield Entry::new(entry_key, value);
                        // See the memoized arm above: the `past_end_bytes`
                        // half must not be gated on `entered_range`, or a
                        // range matching no stored entry walks the rest of
                        // the tree.
                        } else if entered_range || past_end_bytes(&end_bytes, key) {
                            break 'walk;
                        }
                    }
                }

                // Buffered inserts past the last stored entry of this leaf.
                // Already range-restricted by `pending_for_leaf`, so every
                // assert yields.
                for (buffered_key, op) in buffered {
                    if let NoveltyOp::Assert(value) = op {
                        entered_range = true;
                        let entry_key = Out::from_entry_bytes(&buffered_key)?;
                        yield Entry::new(entry_key, value);
                    }
                }
            }

            // Drive the remaining read-aheads home before finishing. They
            // are bounded to this scan's range, so each is a block a
            // reader of the range legitimately wants — and on a remote
            // backend the transport may already have served it. Dropping
            // them here would discard paid-for bytes before they reach
            // the cache and force the next scan of the range to fetch
            // them again.
            while warming.next().await.is_some() {}
        }
    }

    /// Goes down to the leaf a scan from `start` begins in. Returns the path
    /// to it, and the reads still out beside it.
    ///
    /// Where the range goes on into the one leaf after it and no further, the
    /// way to that leaf is read beside the way to the first, level by level:
    /// the index nodes say already that both are in the range. Read one after
    /// the other, a range that holds two rows on either side of a block's end
    /// waits once more than one within a block, and once more again for each
    /// level the two ways are apart. The first leaf does not wait for the
    /// second: the scan goes on, and joins the second way where it comes to it.
    ///
    /// Whether the range holds more leaves is known only on the way down, so
    /// one that does may have asked for index nodes further on in it. The
    /// rest of it is left to the read-ahead of the walk, which starts when its
    /// reader wants more than the first leaf.
    ///
    /// Where the reader takes the range [whole](Reading::whole), all of it is
    /// read from the first node on that has two children in it.
    async fn enter<'a, Env, Sought>(
        &self,
        start: &Key,
        end: Bound<&'a [u8]>,
        env: &'a Env,
        reading: &'a Reading,
        mut passing: Option<&mut PassedOver<Sought>>,
    ) -> Result<
        Option<(
            IndexedPath<Key, Value>,
            Option<
                Box<Beside<impl Future<Output = NamedNodes<Key, Value>> + ConditionalSend + 'a>>,
            >,
        )>,
        DialogSearchTreeError,
    >
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Sought: Relevance + 'a,
    {
        let Some(root) = &self.root else {
            return Ok(None);
        };

        const MAXIMUM_TREE_DEPTH: usize = 32;

        let mut path: IndexedPath<Key, Value> = Vec::new();
        let mut node: PersistentNode<Key, Value> = reading.node(env, root).await?;
        let mut beside: Option<Box<Beside<_>>> = None;
        // Whether an ancestor's children told already how far the range goes.
        let mut parted = false;
        // Whether all of the range is still to be read at once.
        let mut whole = reading.whole;

        loop {
            if path.len() > MAXIMUM_TREE_DEPTH {
                return Err(DialogSearchTreeError::Operation(format!(
                    "Tree depth exceded the soft maximum ({MAXIMUM_TREE_DEPTH})"
                )));
            }
            let index = match node.body() {
                NodeBody::Segment(_) => {
                    // A reader that stops in this leaf drops the way, and
                    // what has come by now would be asked for again.
                    if let Some(beside) = &mut beside
                        && beside.started
                    {
                        std::future::poll_fn(|context| {
                            beside.advance(context);
                            Poll::Ready(())
                        })
                        .await;
                    }
                    path.push((node, None));
                    return Ok(Some((path, beside)));
                }
                NodeBody::Index(index) if index.is_empty() => return Ok(None),
                NodeBody::Index(index) => index,
            };
            let child = index.route(start.as_ref())?;
            let hash = index.hash_at(child)?.clone();

            if whole && index.children_within(end)? > child + 1 {
                // What is read here is at hand for the rest of the way down
                // and for the walk. Boxed, as most scans never come here.
                let sought = passing.as_deref().map(|it| it.sought.clone());
                let below = (node.clone(), path.clone());
                Box::pin(read_whole(below, start, end, env, reading, sought)).await?;
                whole = false;
                parted = true;
            }

            if parted {
                // Children after the one taken are in the range as well, so
                // it holds more leaves than two.
                if child + 1 < index.len()
                    && let Some(beside) = &beside
                {
                    beside.narrow.store(false, Ordering::Relaxed);
                }
            } else {
                let within = index.children_within(end)?;
                parted = within > child + 1;
                if within == child + 2 {
                    let after = index.hash_at(child + 1)?.clone();
                    let mut sought = None;
                    if let Some(passing) = passing.as_deref_mut() {
                        passing.judge(&path, index, child + 1)?;
                        sought = Some(passing.sought.clone());
                    }
                    if !passing.as_ref().is_some_and(|it| it.passes(&after)) {
                        let narrow = Arc::new(AtomicBool::new(true));
                        let above = match sought {
                            Some(_) => {
                                let mut above = path.clone();
                                above.push((node.clone(), Some(child + 1)));
                                above
                            }
                            None => Vec::new(),
                        };
                        beside = Some(Box::new(Beside {
                            name: after.clone(),
                            narrow: narrow.clone(),
                            way: Box::pin(second_way(
                                after, end, env, reading, narrow, sought, above,
                            )),
                            started: false,
                            read: None,
                        }));
                    }
                }
            }

            // Pinned here and not moved into what awaits it, which would keep
            // room for it twice in every scan.
            let mut read = std::pin::pin!(reading.node(env, &hash));
            let next = std::future::poll_fn(|context| {
                let next = read.as_mut().poll(context);
                if next.is_pending()
                    && let Some(beside) = &mut beside
                {
                    beside.advance(context);
                }
                next
            })
            .await?;
            path.push((node, Some(child)));
            node = next;
        }
    }

    /// Searches for the leaf segment that would contain the given key.
    pub async fn search<Env>(
        &self,
        key: &Key,
        env: &Env,
        reading: &Reading,
        options: SearchOptions,
    ) -> Result<Option<SearchResult<Key, Value>>, DialogSearchTreeError>
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        let Some(root) = &self.root else {
            return Ok(None);
        };

        // Depth scales logarithmically with number of entries, so 32 is truly
        // overkill here
        const MAXIMUM_TREE_DEPTH: usize = 32;

        let mut next_node = root.clone();
        let mut path = vec![];

        loop {
            if path.len() > MAXIMUM_TREE_DEPTH {
                return Err(DialogSearchTreeError::Operation(format!(
                    "Tree depth exceded the soft maximum ({MAXIMUM_TREE_DEPTH})"
                )));
            }

            let node = reading.node(env, &next_node).await?;

            match node.body() {
                // The empty tree's root: an index with no children, nothing
                // to descend into.
                NodeBody::Index(index) if index.is_empty() => return Ok(None),
                NodeBody::Index(index) => {
                    // Descend into the last child whose separator is at or
                    // below the key (a probe equal to a separator belongs to
                    // the seam's right side), clamping to the leftmost child
                    // when the key sits below every separator.
                    let child_index = index.route(key.as_ref())?;

                    next_node = index.hash_at(child_index)?.clone();

                    path.push(TreeLayer {
                        host: node.clone(),
                        index: child_index,
                    });
                }
                NodeBody::Segment(_) => {
                    let right_neighbor = if options.prefetch_right_neighbor {
                        prefetch_right_neighbor(key, &node, &path, env, reading).await?
                    } else {
                        None
                    };
                    return Ok(Some(SearchResult {
                        leaf: node,
                        path,
                        right_neighbor,
                    }));
                }
            }
        }
    }
}

/// Polls `read` to completion, making progress on queued cache-warming reads
/// whenever it is not ready.
///
/// The queued reads only populate the cache; nothing waits on them and their
/// outcomes are discarded, so this changes neither what `read` resolves to nor
/// when its caller observes it. A read that completes leaves `queued`, so the
/// walk knows it no longer has to be joined. Reads still queued when the
/// caller is dropped are dropped with it.
///
/// The first time `read` is not ready, every queued read is started. One poll
/// of the set may stop after two that wake themselves, and the rest would go
/// out only when the walk waits again, a round trip or many later.
async fn while_warming<Read, Warm>(
    read: Read,
    warming: &mut FuturesUnordered<Warm>,
    queued: &mut HashSet<Blake3Hash>,
) -> Read::Output
where
    Read: Future,
    Warm: Future<Output = Blake3Hash>,
{
    /// How many futures one poll of a set polls at least, or else all.
    const AT_LEAST: usize = 2;

    let mut read = std::pin::pin!(read);
    let mut unstarted = warming.len();

    std::future::poll_fn(move |context| {
        if let Poll::Ready(output) = read.as_mut().poll(context) {
            return Poll::Ready(output);
        }

        loop {
            match warming.poll_next_unpin(context) {
                Poll::Ready(Some(warmed)) => {
                    queued.remove(&warmed);
                }
                Poll::Pending if unstarted > AT_LEAST => unstarted -= AT_LEAST,
                Poll::Ready(None) | Poll::Pending => break,
            }
        }
        unstarted = 0;

        Poll::Pending
    })
    .await
}

/// Drives the queued cache-warming reads until the one for `hash` completes.
///
/// The walk that queued a read-ahead is the only thing that polls it, so a
/// walk about to read that node joins its own read-ahead here instead of
/// fetching the node a second time. Every read-ahead that completes on the
/// way leaves `queued`.
async fn until_warmed<Warm>(
    hash: &Blake3Hash,
    warming: &mut FuturesUnordered<Warm>,
    queued: &mut HashSet<Blake3Hash>,
) where
    Warm: Future<Output = Blake3Hash>,
{
    while let Some(warmed) = warming.next().await {
        queued.remove(&warmed);
        if warmed == *hash {
            break;
        }
    }
}

/// Walks the narrow "overflow" path for [`RightNeighbor`] prefetching.
///
/// Called when [`TreeWalker::search`] lands on a leaf whose last entry matches
/// the searched key — a necessary condition for boundary-delete overflow. If
/// the search path contains any layer with a right sibling, we follow the
/// leftmost descent from the first such sibling down to the next leaf. This
/// lets a boundary delete fold orphan entries into that leaf in one
/// pass when the deleted entry turns out to be the segment boundary.
///
/// Returns `None` when either the key is not the leaf's last entry or the leaf
/// has no right-adjacent neighbor (the leaf is the rightmost segment in the
/// tree).
async fn prefetch_right_neighbor<Key, Value, Env>(
    key: &Key,
    leaf: &PersistentNode<Key, Value>,
    path: &[TreeLayer<Key, Value>],
    env: &Env,
    reading: &Reading,
) -> Result<Option<RightNeighbor<Key, Value>>, DialogSearchTreeError>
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
    // Only prefetch when the caller's key matches the leaf's last entry;
    // boundary-delete overflow can't happen otherwise.
    let Some(leaf_upper_bound) = leaf.upper_bound()? else {
        return Ok(None);
    };
    if key.as_ref() != leaf_upper_bound.as_slice() {
        return Ok(None);
    }

    // Find the deepest ancestor with a right sibling: that's the lowest common
    // ancestor of the main descent and the right-adjacent descent.
    let Some(lca_depth) = path.iter().rposition(|layer| layer.has_right_siblings()) else {
        // The leaf is the rightmost segment in the tree; nothing to prefetch.
        return Ok(None);
    };

    // The right-descent starts at the LCA's first right sibling (the child just
    // past the one the main descent took).
    let lca = &path[lca_depth];
    let mut next_hash: Blake3Hash = lca.host.as_index()?.hash_at(lca.index + 1)?.clone();
    let mut diverged_path: Vec<TreeLayer<Key, Value>> = Vec::new();

    let right_leaf = loop {
        let node: PersistentNode<Key, Value> = reading.node(env, &next_hash).await?;
        match node.body() {
            NodeBody::Index(index) => {
                if index.is_empty() {
                    return Err(DialogSearchTreeError::Node(
                        "Empty index node during right-neighbor descent".into(),
                    ));
                }
                // The right-adjacent descent is leftmost, so it always takes
                // child 0; the remaining children are its right siblings.
                let child_hash = index.hash_at(0)?.clone();
                diverged_path.push(TreeLayer {
                    host: node.clone(),
                    index: 0,
                });
                next_hash = child_hash;
            }
            NodeBody::Segment(_) => break node,
        }
    };

    Ok(Some(RightNeighbor {
        lca_depth,
        diverged_path,
        leaf: right_leaf,
    }))
}

/// Options controlling the behavior of [`TreeWalker::search`].
///
/// `prefetch_right_neighbor` is only consumed by a boundary delete to
/// resolve boundary-delete overflow. All other call sites (reads, inserts,
/// range streams) should leave it at its default of `false` to avoid the extra
/// leftmost descent that the prefetch can trigger.
#[derive(Debug, Default, Clone, Copy)]
pub struct SearchOptions {
    /// When `true`, [`TreeWalker::search`] will additionally descend to the
    /// leaf immediately right-adjacent to the found leaf when the searched key
    /// matches that leaf's last entry, populating
    /// [`SearchResult::right_neighbor`].
    pub prefetch_right_neighbor: bool,
}

/// A layer in the tree traversal path: the index node descended through and the
/// position of the child the descent took.
///
/// [`TreeWalker::search`] assembles a path of these as the copy-on-write
/// frontier for an update: each layer names a node an update rebuilds and the
/// child slot within it that changes. A layer is cheap to hold: `host` is an
/// [`Arc`]-backed [`Node`] that shares its buffer when cloned, and `index` is a
/// `usize`. The host's other children stay encoded in its buffer; a read leaves
/// them there, and a write decodes the ones it needs on demand through
/// [`left_siblings`](Self::left_siblings) /
/// [`right_siblings`](Self::right_siblings) when it rebuilds the level.
///
/// [`Arc`]: std::sync::Arc
/// [`Node`]: crate::Node
pub struct TreeLayer<Key, Value> {
    /// The index node at this layer of the tree.
    pub host: PersistentNode<Key, Value>,
    /// Position within the host's children of the child the descent followed.
    pub index: usize,
}

impl<Key, Value> TreeLayer<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    /// Whether the descended child has any sibling to its left. Cheap: a length
    /// comparison, no decoding.
    pub fn has_left_siblings(&self) -> bool {
        self.index > 0
    }

    /// Whether the descended child has any sibling to its right. Cheap: a length
    /// comparison, no decoding.
    pub fn has_right_siblings(&self) -> bool {
        self.host
            .as_index()
            .map(|index| self.index + 1 < index.len())
            .unwrap_or(false)
    }

    /// The host's children strictly to the left of the descended child, decoded
    /// to owned links. Materialized on demand: only an update that rebuilds this
    /// level calls it.
    pub fn left_siblings(&self) -> Result<Option<NonEmpty<Link>>, DialogSearchTreeError> {
        self.siblings(0, self.index)
    }

    /// The host's children strictly to the right of the descended child, decoded
    /// to owned links. Materialized on demand: only an update that rebuilds this
    /// level calls it.
    pub fn right_siblings(&self) -> Result<Option<NonEmpty<Link>>, DialogSearchTreeError> {
        let links = self.host.as_index()?.len();
        self.siblings(self.index + 1, links)
    }

    fn siblings(
        &self,
        start: usize,
        end: usize,
    ) -> Result<Option<NonEmpty<Link>>, DialogSearchTreeError> {
        let index = self.host.as_index()?;
        let owned = (start..end)
            .map(|at| index.link_at(at))
            .collect::<Result<Vec<Link>, _>>()?;
        Ok(NonEmpty::from_vec(owned))
    }
}

/// What a walk that is after some of its range's keys passes over.
struct PassedOver<Sought> {
    /// Shared with the way to a second leaf ([`second_way`]).
    sought: Arc<Sought>,
    /// Whether each child asked about may hold one, asked once: a node is come
    /// back to for every child the walk reads below it.
    judged: HashMap<Blake3Hash, bool>,
}

impl<Sought: Relevance> PassedOver<Sought> {
    fn new(sought: Sought) -> Self {
        PassedOver {
            sought: Arc::new(sought),
            judged: HashMap::new(),
        }
    }

    /// Ask about the child of `index` at `at`, `above` the path to it.
    fn judge<Key, Value>(
        &mut self,
        above: &IndexedPath<Key, Value>,
        index: IndexView<'_, Value>,
        at: usize,
    ) -> Result<(), DialogSearchTreeError>
    where
        Key: self::Key,
        Value: self::Value,
        Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        let hash = index.hash_at(at)?;
        if !self.judged.contains_key(hash) {
            let held = may_hold(&*self.sought, above, index, at)?;
            self.judged.insert(hash.clone(), held);
        }
        Ok(())
    }

    /// Whether the child `hash` was found to hold no key sought.
    fn passes(&self, hash: &Blake3Hash) -> bool {
        self.judged.get(hash) == Some(&false)
    }
}

/// Whether the child of `index` at `at` may hold a key `sought` is after.
/// `above` is the path to `index`, each node with the child taken: where
/// `index` does not bound the child, an ancestor does.
fn may_hold<Key, Value>(
    sought: &impl Relevance,
    above: &IndexedPath<Key, Value>,
    index: IndexView<'_, Value>,
    at: usize,
) -> Result<bool, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
{
    let mut from = match at {
        0 => None,
        at => Some(index.separator(at)?),
    };
    let mut to = match at + 1 < index.len() {
        true => Some(index.separator(at + 1)?),
        false => None,
    };
    for (node, taken) in above.iter().rev() {
        if from.is_some() && to.is_some() {
            break;
        }
        let (NodeBody::Index(index), Some(taken)) = (node.body(), *taken) else {
            continue;
        };
        if from.is_none() && taken > 0 {
            from = Some(index.separator(taken)?);
        }
        if to.is_none() && taken + 1 < index.len() {
            to = Some(index.separator(taken + 1)?);
        }
    }
    Ok(sought.may_hold(from.as_deref(), to.as_deref()))
}

/// The path taken from the root to a leaf during a tree search.
pub type SearchPath<Key, Value> = Vec<TreeLayer<Key, Value>>;

/// An indexed path with nodes and their child indices.
pub type IndexedPath<Key, Value> = Vec<(PersistentNode<Key, Value>, Option<usize>)>;

/// Nodes, each by its name.
type NamedNodes<Key, Value> = Vec<(Blake3Hash, PersistentNode<Key, Value>)>;

/// The reads on the way to a range's second leaf, out beside those of the
/// first ([`TreeWalker::enter`]). Boxed where it is kept, so that a scan with
/// no second way is hardly larger for it.
struct Beside<Way: Future> {
    /// The first node of the way.
    name: Blake3Hash,
    /// Whether the range may still hold two leaves alone. Once it does not,
    /// the way ends with the node it is reading.
    narrow: Arc<AtomicBool>,
    way: Pin<Box<Way>>,
    /// Whether the way has asked for anything.
    started: bool,
    /// What the way read, once it is at its end.
    read: Option<Way::Output>,
}

impl<Way: Future> Beside<Way> {
    /// Goes on with the way as far as it gets without waiting.
    fn advance(&mut self, context: &mut Context<'_>) {
        self.started = true;
        if self.read.is_none()
            && let Poll::Ready(read) = self.way.as_mut().poll(context)
        {
            self.read = Some(read);
        }
    }

    /// What the way reads, awaited to its end.
    async fn nodes(self: Box<Self>) -> Way::Output {
        match self.read {
            Some(read) => read,
            None => self.way.await,
        }
    }
}

/// Reads down to the first leaf below the node `name`, for as long as the
/// range that ends at `end` is `narrow` and holds no other leaf below it.
/// Children that hold nothing `sought` are not read; `above` is the path to
/// `name` to tell that by, and empty where all is sought.
///
/// A read that fails ends it: the walk reads that node again if it comes to
/// it, and fails there.
async fn second_way<Key, Value, Env, Sought>(
    name: Blake3Hash,
    end: Bound<&[u8]>,
    env: &Env,
    reading: &Reading,
    narrow: Arc<AtomicBool>,
    sought: Option<Arc<Sought>>,
    mut above: IndexedPath<Key, Value>,
) -> NamedNodes<Key, Value>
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
    Sought: Relevance,
{
    let mut nodes = Vec::new();
    let mut name = name;
    loop {
        let Ok(node) = reading.node(env, &name).await else {
            return nodes;
        };
        let node: PersistentNode<Key, Value> = node;
        nodes.push((name, node.clone()));
        let NodeBody::Index(index) = node.body() else {
            return nodes;
        };
        if index.is_empty()
            || !narrow.load(Ordering::Relaxed)
            || !matches!(index.children_within(end), Ok(0..=1))
        {
            return nodes;
        }
        if let Some(sought) = &sought
            && !matches!(may_hold(&**sought, &above, index, 0), Ok(true))
        {
            return nodes;
        }
        let Ok(first) = index.hash_at(0) else {
            return nodes;
        };
        name = first.clone();
        if sought.is_some() {
            above.push((node, Some(0)));
        }
    }
}

/// How many nodes [`read_whole`] reads. The walk that follows finds them in a
/// cache bounded by bytes ([`NODE_CACHE_BUDGET`](crate::NODE_CACHE_BUDGET)),
/// and one put out before the walk comes to it is read twice.
const READ_WHOLE: usize = 1024;

/// The turns an early read of [`read_whole`] gives other readers before it
/// asks. Without them it takes a free place a moment before a read that
/// someone waits for, made in the same round, asks for one, and the two are
/// never compared by rank.
///
/// The number is measured, not derived: two and three recursions at once over
/// 5,000 entities of three relations took 906 round trips in all with 2 turns,
/// 880 with 4 and 8, and 874 with 16, 32 and 64. Where they are too few, the
/// early read is asked for as if there were none. It never waits for longer.
const COURTESY: usize = 32;

/// Lets every task that is ready go first, `turns` times.
async fn give_way(mut turns: usize) {
    std::future::poll_fn(|context| {
        if turns == 0 {
            return Poll::Ready(());
        }
        turns -= 1;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

/// Which way to the range's entries a node [`read_whole`] reads is on.
#[derive(Clone, Copy, PartialEq)]
enum Lane {
    /// To the first leaf, which the walk waits for before all others.
    First,
    /// To the second leaf of a range that may hold two alone, which the walk
    /// reads beside the first ([`second_way`]).
    Second,
    /// To any other leaf.
    Rest,
}

/// Reads every node below `node` of the range from `start` to `end`. `above` is
/// the path to `node`, below which the range begins. Each node is asked for as
/// soon as the one that names it is there, so it takes a round trip for each
/// level, and none is kept here: the walk that follows reads them where the
/// environment keeps them. Children that hold nothing `sought` are not read.
/// Past [`READ_WHOLE`] nodes the range is left to the read-ahead of the walk.
///
/// A site carries so many reads at once, and what this asks for sooner than
/// the walk would must not take the place of what another reader waits for. So
/// until the first leaf is there, only what the walk would have asked for by
/// then is asked for as `reading` ranks it. The rest is asked for as
/// [`Priority::Likely`], after a few turns ([`COURTESY`]), and fills the places
/// left over. Once the first leaf is there, all that is still out is asked for
/// again as `reading` ranks it, and what waits moves up. Only a node this
/// replica lacks is asked for twice: one it holds is read once.
///
/// A read that fails is left out: the walk reads that node again when it comes
/// to it, and fails there.
async fn read_whole<Key, Value, Env, Sought>(
    below: (PersistentNode<Key, Value>, IndexedPath<Key, Value>),
    start: &Key,
    end: Bound<&[u8]>,
    env: &Env,
    reading: &Reading,
    sought: Option<Arc<Sought>>,
) -> Result<(), DialogSearchTreeError>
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
    Sought: Relevance,
{
    let held = reading.clone().locally();
    let ahead = reading
        .clone()
        .ranked(reading.priority.min(Priority::Likely));
    let ask = async |reading: &Reading, name: Blake3Hash, turns: usize| {
        give_way(turns).await;
        let node = reading.read(&name).perform(env).await;
        (name, node)
    };
    // Reads of what is here, and of what this replica lacks.
    let mut here = FuturesUnordered::new();
    let mut away = FuturesUnordered::new();
    // The nodes asked for and not come yet, each with the path to it, which
    // is only asked for by what is sought.
    let mut out: HashMap<Blake3Hash, (Lane, IndexedPath<Key, Value>)> = HashMap::new();
    let mut lacking: HashSet<Blake3Hash> = HashSet::new();

    let (node, above) = below;
    let mut next = Some((node, above, Lane::First));
    let mut left = READ_WHOLE;
    // Whether the range may still hold two leaves alone.
    let mut narrow = true;
    let mut parted = false;
    let mut entered = false;
    loop {
        if let Some((node, above, lane)) = next.take() {
            let mut goes_on = false;
            if let NodeBody::Index(index) = node.body() {
                let from = match lane == Lane::First && !index.is_empty() {
                    true => index.route(start.as_ref())?,
                    false => 0,
                };
                let within = index.children_within(end)?;
                if lane == Lane::First {
                    narrow &= match parted {
                        true => from + 1 == index.len(),
                        false => within <= from + 2,
                    };
                }
                for at in from..within {
                    if let Some(sought) = &sought
                        && !may_hold(&**sought, &above, index, at)?
                    {
                        continue;
                    }
                    if left == 0 {
                        break;
                    }
                    left -= 1;
                    let below = match lane {
                        Lane::First if at == from => Lane::First,
                        Lane::First if narrow && !parted => Lane::Second,
                        Lane::Second if narrow && within <= 1 => Lane::Second,
                        _ => Lane::Rest,
                    };
                    goes_on |= below == Lane::First;
                    let mut way = Vec::new();
                    if sought.is_some() {
                        way.extend(above.iter().cloned());
                        way.push((node.clone(), Some(at)));
                    }
                    let name = index.hash_at(at)?.clone();
                    out.insert(name.clone(), (below, way));
                    here.push(ask(&held, name, 0));
                }
                parted |= within > from + 1;
            }
            // The first leaf is there, or the way to it is at its end.
            if lane == Lane::First && !goes_on && !entered {
                entered = true;
                away.extend(lacking.drain().map(|name| ask(reading, name, 0)));
            }
        }
        if out.is_empty() {
            return Ok(());
        }
        let came = std::future::poll_fn(|context| {
            if let Poll::Ready(Some(came)) = here.poll_next_unpin(context) {
                return Poll::Ready(Some((came, true)));
            }
            match away.poll_next_unpin(context) {
                Poll::Ready(Some(came)) => Poll::Ready(Some((came, false))),
                Poll::Ready(None) if here.is_empty() => Poll::Ready(None),
                _ => Poll::Pending,
            }
        })
        .await;
        let Some(((name, node), is_here)) = came else {
            return Ok(());
        };
        if let (true, Ok(None)) = (is_here, &node) {
            let lane = out.get(&name).map(|(lane, _)| *lane);
            if entered || lane != Some(Lane::Rest) {
                away.push(ask(reading, name, 0));
            } else {
                lacking.insert(name.clone());
                away.push(ask(&ahead, name, COURTESY));
            }
            continue;
        }
        // One asked for twice comes twice.
        let Some((lane, way)) = out.remove(&name) else {
            continue;
        };
        lacking.remove(&name);
        match node {
            Ok(Some(node)) => next = Some((node, way, lane)),
            _ if lane == Lane::First && !entered => {
                entered = true;
                away.extend(lacking.drain().map(|name| ask(reading, name, 0)));
            }
            _ => {}
        }
    }
}

/// The result of a tree search, containing the leaf node and the path taken to
/// reach it.
pub struct SearchResult<Key, Value> {
    /// The leaf node found by the search.
    pub leaf: PersistentNode<Key, Value>,
    /// The path from root to leaf.
    pub path: SearchPath<Key, Value>,
    /// Prefetched right-adjacent segment, populated when the searched key
    /// matched the leaf's last entry and a right neighbor exists. Used by
    /// a boundary delete to resolve boundary-delete overflow in one pass.
    pub right_neighbor: Option<RightNeighbor<Key, Value>>,
}

/// Prefetched information about the leaf segment immediately to the right of a
/// [`SearchResult::leaf`].
///
/// This is populated by [`TreeWalker::search`] only when the search key lands
/// on the main leaf's last entry (a boundary-delete candidate) and a
/// right-adjacent leaf exists. Its shape captures where the right-adjacent
/// descent diverges from the main descent so a boundary delete can rebuild
/// both subtrees and stitch them together at the lowest common ancestor.
///
/// For the common "same-parent" overflow case (the right-adjacent leaf shares
/// a parent with the main leaf), `lca_depth == SearchResult.path.len() - 1`
/// and `diverged_path` is empty. For cross-parent overflow, `lca_depth` points
/// deeper in the shared ancestor chain and `diverged_path` records the
/// leftmost descent from there down to `leaf`'s parent.
pub struct RightNeighbor<Key, Value> {
    /// Depth in the main search path at which the right-adjacent descent
    /// diverges. Main and right-adjacent descents share hosts at depths
    /// `0..=lca_depth` (this depth's host is the same node in both
    /// descents, but they descend to different children).
    pub lca_depth: usize,
    /// Tree layers traversed during the leftmost descent from the first right
    /// sibling at `lca_depth` down to `leaf`'s parent. Empty when the main
    /// leaf and the right-adjacent leaf share a parent.
    pub diverged_path: Vec<TreeLayer<Key, Value>>,
    /// The right-adjacent leaf segment.
    pub leaf: PersistentNode<Key, Value>,
}

impl<Key, Value> SearchResult<Key, Value> {
    /// Converts this search result into a root-to-leaf path of
    /// `(node, child index)` pairs, where the leaf carries `None` and each index
    /// node carries the slot of the child the search descended into.
    pub fn into_indexed(mut self) -> IndexedPath<Key, Value> {
        let mut path = Vec::new();
        path.push((self.leaf, None));

        while let Some(layer) = self.path.pop() {
            path.push((layer.host, Some(layer.index)));
        }

        path.reverse();
        path
    }
}

#[cfg(test)]
mod walker_novelty_tests {
    #![allow(unexpected_cfgs)]

    use std::ops::Bound;
    use std::sync::Arc;

    use crate::helpers::Blocks;
    use anyhow::Result;
    use dialog_common::Blake3Hash;
    use futures_util::StreamExt as _;

    use super::ScanKey as _;
    use crate::{Delta, HitchhikerTree, KeyHandle, NodeBody, PersistentNode, PersistentTree};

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

    /// Successive buffered writes must all survive: a commit buffers, the next
    /// commit opens over the *published* root and buffers again, and every
    /// earlier write must still be readable. This is the shape the repository
    /// commit path produces.
    #[dialog_common::test]
    async fn it_accumulates_across_successive_buffered_writes() -> Result<()> {
        let mut storage: Store = Blocks::new();

        let mut tree = Tree::empty_in(crate::helpers::test_subject());
        let mut expected: Vec<([u8; 4], Vec<u8>)> = Vec::new();

        // 50 successive "commits", each buffering one write over the last
        // published root, exactly as the commit path now does.
        for i in 0..50u32 {
            let key = (i * 37 % 500).to_be_bytes();
            let value = vec![i as u8];

            let buffered = HitchhikerTree::open(&tree)
                .with_op_buf_size(8)
                .insert(key, value.clone(), &storage)
                .await?;
            let mut delta = Delta::zero();
            let root = buffered.persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
            tree = Tree::at(crate::helpers::test_subject(), root);

            expected.retain(|(k, _)| *k != key);
            expected.push((key, value));

            // Every write so far must be readable, by scan and by point read.
            expected.sort_by_key(|(a, _)| *a);
            let mut seen = Vec::new();
            {
                let stream = tree.stream_range(.., &storage);
                futures_util::pin_mut!(stream);
                while let Some(entry) = stream.next().await {
                    let entry = entry?;
                    seen.push((entry.key, entry.value));
                }
            }
            assert_eq!(
                seen,
                expected,
                "after {} commits the scan must see every write",
                i + 1
            );

            for (key, value) in &expected {
                assert_eq!(
                    tree.get(key, &storage).await?.as_ref(),
                    Some(value),
                    "after {} commits the point read must see key {key:?}",
                    i + 1
                );
            }
        }
        Ok(())
    }

    /// A key of a warm leaf shares the decoded keys of the whole leaf, and
    /// lets go of them once it is detached.
    #[dialog_common::test]
    async fn it_keeps_no_other_key_of_its_leaf_once_detached() -> Result<()> {
        let storage: Store = Blocks::new();
        let mut delta = Delta::zero();
        let mut edit = Tree::empty_in(crate::helpers::test_subject()).edit();
        for at in 0..20u32 {
            edit = edit.insert(at.to_be_bytes(), vec![1], &storage).await?;
        }
        edit.persist(&mut delta)?;
        let (_, leaf) = delta
            .flush()
            .find(|(_, node)| matches!(node.body(), NodeBody::Segment(_)))
            .expect("a tree with keys has a leaf");
        let keys = leaf.memoized_keys()?;
        let shared = Arc::downgrade(&keys);
        let handles = (0..keys.len())
            .map(|at| KeyHandle::from_arena(&keys, at))
            .collect::<Result<Vec<_>, _>>()?;
        let before = shared.strong_count();
        let detached: Vec<_> = handles.into_iter().map(KeyHandle::detached).collect();
        assert_eq!(shared.strong_count(), before - detached.len());
        assert!(
            detached
                .iter()
                .all(|key| matches!(key, KeyHandle::Owned(_)))
        );
        assert_eq!(detached[7].as_ref(), 7u32.to_be_bytes());
        Ok(())
    }

    /// Several writes in ONE buffered batch, repeated across batches. The
    /// fact layer writes 3+ keys per fact (EAV/AEV/VAE orderings) plus
    /// history records, so a commit buffers many keys at once and the next
    /// commit buffers many more over it.
    #[dialog_common::test]
    async fn it_accumulates_multi_key_buffered_batches() -> Result<()> {
        for seed in 0..20u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut storage: Store = Blocks::new();
            let mut tree = Tree::empty_in(crate::helpers::test_subject());
            let mut expected: std::collections::BTreeMap<[u8; 4], Vec<u8>> = Default::default();

            for batch in 0..20u32 {
                // Scattered keys, like content-hashed fact keys.
                let keys: Vec<u32> = (0..6).map(|_| next() % 100_000).collect();

                let mut buffered = HitchhikerTree::open(&tree).with_op_buf_size(8);
                for key in &keys {
                    let value = vec![batch as u8];
                    buffered = buffered
                        .insert(key.to_be_bytes(), value.clone(), &storage)
                        .await?;
                    expected.insert(key.to_be_bytes(), value);
                }
                let mut delta = Delta::zero();
                let root = buffered.persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
                tree = Tree::at(crate::helpers::test_subject(), root);

                let mut seen = Vec::new();
                {
                    let stream = tree.stream_range(.., &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        let entry = entry?;
                        seen.push((entry.key, entry.value));
                    }
                }
                let want: Vec<_> = expected.iter().map(|(k, v)| (*k, v.clone())).collect();
                assert_eq!(
                    seen, want,
                    "seed {seed}, batch {batch}: scan must see every buffered write"
                );
            }
        }
        Ok(())
    }

    /// A buffered range scan must return exactly what the canonical tree
    /// returns, for every sub-range, across many random key layouts.
    ///
    /// The walker merges ops from the ancestors on its search path, scoped to
    /// the leaf it is sitting on; getting that scoping wrong drops or duplicates
    /// entries only for particular layouts, which is why this sweeps seeds.
    #[dialog_common::test]
    async fn it_scans_buffered_like_canonical_across_layouts() -> Result<()> {
        for seed in 0..40u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut next = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 32) as u32
            };

            let mut storage: Store = Blocks::new();

            // Random base, random keys (big-endian so byte order is key order).
            let base_keys: Vec<u32> = (0..300).map(|_| next() % 4000).collect();
            let mut base = Tree::empty_in(crate::helpers::test_subject());
            let mut delta = Delta::zero();
            for key in &base_keys {
                base = base
                    .edit()
                    .insert(key.to_be_bytes(), key.to_be_bytes().to_vec(), &storage)
                    .await?
                    .persist(&mut delta)?;
                settle(&mut delta, &mut storage).await?;
            }

            // Random ops, small buffer so they cascade across levels.
            let ops: Vec<(bool, u32)> = (0..60)
                .map(|_| (!next().is_multiple_of(3), next() % 4000))
                .collect();

            let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(8);
            let mut canonical = HitchhikerTree::open(&base).with_op_buf_size(8);
            for (insert, key) in &ops {
                if *insert {
                    buffered = buffered
                        .insert(key.to_be_bytes(), vec![7], &storage)
                        .await?;
                    canonical = canonical
                        .insert(key.to_be_bytes(), vec![7], &storage)
                        .await?;
                } else {
                    buffered = buffered.delete(key.to_be_bytes(), &storage).await?;
                    canonical = canonical.delete(key.to_be_bytes(), &storage).await?;
                }
            }

            let mut delta = Delta::zero();
            let buffered_root = buffered.persist(&mut delta)?;
            settle(&mut delta, &mut storage).await?;
            let buffered_tree = Tree::at(crate::helpers::test_subject(), buffered_root);

            let mut delta = Delta::zero();
            let canonical_tree = canonical.canonicalize(&storage, &mut delta).await?;
            settle(&mut delta, &mut storage).await?;

            for (low, high) in [
                (0u32, 4000u32),
                (0, 100),
                (500, 1500),
                (3000, 4000),
                (77, 78),
            ] {
                let range = low.to_be_bytes()..=high.to_be_bytes();

                let mut from_buffered = Vec::new();
                {
                    let stream = buffered_tree.stream_range(range.clone(), &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        let entry = entry?;
                        from_buffered.push((entry.key, entry.value));
                    }
                }

                let mut from_canonical = Vec::new();
                {
                    let stream = canonical_tree.stream_range(range, &storage);
                    futures_util::pin_mut!(stream);
                    while let Some(entry) = stream.next().await {
                        let entry = entry?;
                        from_canonical.push((entry.key, entry.value));
                    }
                }

                assert_eq!(
                    from_buffered, from_canonical,
                    "seed {seed}: buffered scan of [{low}, {high}] must match canonical"
                );
            }
        }
        Ok(())
    }

    /// A range of keys, by its two bounds.
    type Range = (Bound<[u8; 4]>, Bound<[u8; 4]>);

    /// The entries of `range` in `tree`, read forward, or in reverse.
    async fn scanned(
        tree: &Tree,
        storage: &Store,
        range: Range,
        reverse: bool,
    ) -> Result<Vec<([u8; 4], Vec<u8>)>> {
        let mut entries = Vec::new();
        if reverse {
            let stream = tree.stream_range_reverse(range, storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = stream.next().await {
                let entry = entry?;
                entries.push((entry.key, entry.value));
            }
        } else {
            let stream = tree.stream_range(range, storage);
            futures_util::pin_mut!(stream);
            while let Some(entry) = stream.next().await {
                let entry = entry?;
                entries.push((entry.key, entry.value));
            }
        }
        Ok(entries)
    }

    /// Each pair of bounds over `[low, high]`: inclusive, exclusive, and
    /// open, on each side.
    fn bounds(low: u32, high: u32) -> Vec<Range> {
        let sides = |key: u32| {
            [
                Bound::Included(key.to_be_bytes()),
                Bound::Excluded(key.to_be_bytes()),
                Bound::Unbounded,
            ]
        };
        sides(low)
            .into_iter()
            .flat_map(|start| sides(high).into_iter().map(move |end| (start, end)))
            .collect()
    }

    /// A tree of about `spread / 2` keys drawn from `0..spread` with small
    /// segments, so it is several levels deep, and the same tree with
    /// inserts and deletes buffered on the links of more than one level.
    async fn trees(seed: u64, spread: u32, storage: &mut Store) -> Result<(Tree, Tree, u32)> {
        let mut rng = 0xD1B54A32D192ED03u64 ^ seed;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng >> 32) as u32
        };
        let base_keys: Vec<u32> = (0..spread / 2).map(|_| next() % spread).collect();
        let manifest = crate::Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..crate::Manifest::default()
        };
        let mut edit = Tree::empty_with_manifest(crate::helpers::test_subject(), manifest).edit();
        for key in &base_keys {
            edit = edit
                .insert(key.to_be_bytes(), key.to_be_bytes().to_vec(), &*storage)
                .await?;
        }
        let mut delta = Delta::zero();
        let base = edit.persist(&mut delta)?;
        settle(&mut delta, storage).await?;
        let base = Tree::at(crate::helpers::test_subject(), base.root().clone());

        let mut buffered = HitchhikerTree::open(&base).with_op_buf_size(8);
        for _ in 0..400 {
            let insert = !next().is_multiple_of(3);
            let key = next() % spread;
            buffered = if insert {
                buffered
                    .insert(key.to_be_bytes(), vec![seed as u8], &*storage)
                    .await?
            } else {
                buffered.delete(key.to_be_bytes(), &*storage).await?
            };
        }
        let mut delta = Delta::zero();
        let buffered_root = buffered.persist(&mut delta)?;
        settle(&mut delta, storage).await?;
        let buffered = Tree::at(crate::helpers::test_subject(), buffered_root);

        let stored = base_keys
            .get((next() as usize) % base_keys.len())
            .copied()
            .unwrap_or_default();
        Ok((base, buffered, stored))
    }

    /// A reverse scan of a range yields the entries of a forward scan of the
    /// same range, in reverse order. The sweep covers random layouts, with
    /// ops buffered on the links at each level and with none, and each kind
    /// of bound on each side, including bounds on stored keys, bounds
    /// between them, and ranges that hold nothing. The forward scan runs
    /// first, so the reverse scan reads leaves already touched: their
    /// memoized keys.
    #[dialog_common::test]
    async fn it_scans_in_reverse_as_a_reversed_forward_scan() -> Result<()> {
        const SPREAD: u32 = 4000;
        for seed in 0..40u64 {
            let mut storage: Store = Blocks::new();
            let (base, buffered, stored) = trees(seed, SPREAD, &mut storage).await?;
            for tree in [&base, &buffered] {
                for (low, high) in [
                    (0u32, SPREAD),
                    (SPREAD / 8, SPREAD / 3),
                    (SPREAD - 3000, SPREAD),
                    (77, 78),
                    (stored, stored),
                    (stored, stored + 300),
                    (2000, 1000),
                ] {
                    for range in bounds(low, high) {
                        let mut forward = scanned(tree, &storage, range, false).await?;
                        forward.reverse();
                        let reverse = scanned(tree, &storage, range, true).await?;
                        assert_eq!(
                            reverse, forward,
                            "seed {seed}: the reverse scan of {range:?} must be the forward \
                             scan reversed"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// A reverse scan of leaves no read has touched (the first touch of a
    /// leaf decodes its keys for that scan alone and keeps nothing) yields
    /// what a forward scan yields, reversed, and so does the reverse scan
    /// after it, which reads the decode each leaf keeps from its second
    /// touch on.
    #[dialog_common::test]
    async fn it_scans_cold_leaves_in_reverse_as_warm_ones() -> Result<()> {
        const SPREAD: u32 = 4000;
        for seed in 0..10u64 {
            for buffered in [false, true] {
                let mut storage: Store = Blocks::new();
                let (base, with_ops, _) = trees(seed, SPREAD, &mut storage).await?;
                let tree = if buffered { &with_ops } else { &base };
                let all = (Bound::Unbounded, Bound::Unbounded);
                let cold = scanned(tree, &storage, all, true).await?;
                let warm = scanned(tree, &storage, all, true).await?;
                let mut forward = scanned(tree, &storage, all, false).await?;
                forward.reverse();
                assert!(!forward.is_empty(), "seed {seed}: the tree holds entries");
                assert_eq!(
                    cold, forward,
                    "seed {seed}, buffered {buffered}: a cold reverse scan"
                );
                assert_eq!(
                    warm, forward,
                    "seed {seed}, buffered {buffered}: a warm reverse scan"
                );
            }
        }
        Ok(())
    }

    /// A tree with no stored root, and a stored tree with no entries, give
    /// a reverse scan nothing.
    #[dialog_common::test]
    async fn it_scans_an_empty_tree_in_reverse() -> Result<()> {
        let mut storage: Store = Blocks::new();
        let unstored = Tree::empty_in(crate::helpers::test_subject());
        let range = (Bound::Unbounded, Bound::Unbounded);
        assert!(scanned(&unstored, &storage, range, true).await?.is_empty());

        let key = 7u32.to_be_bytes();
        let mut delta = Delta::zero();
        let held = unstored
            .edit()
            .insert(key, vec![1], &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        let emptied = held
            .edit()
            .delete(&key, &storage)
            .await?
            .persist(&mut delta)?;
        settle(&mut delta, &mut storage).await?;
        assert!(scanned(&emptied, &storage, range, true).await?.is_empty());
        Ok(())
    }
}

#[cfg(test)]
mod prefetch_tests {
    #![allow(unexpected_cfgs)]

    use std::collections::HashSet;

    use anyhow::Result;
    use dialog_common::Blake3Hash;
    use futures_util::TryStreamExt as _;

    use crate::{Delta, NodeBody, PersistentNode, PersistentTree, helpers::ObservingBlocks};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    type Tree = PersistentTree<[u8; 4], Vec<u8>>;
    type Storage = ObservingBlocks;

    /// Enough entries that the leaf-seam coin (one seam expected every
    /// `2^fanout_n = 256` keys) reliably cuts the run into many sibling
    /// leaves, the shape prefetch exists for. Values do not count toward
    /// segment weight in the datum-as-key format, so fanning the tree out
    /// takes keys, not bulk.
    const ENTRIES: u32 = 8192;

    fn value_of(entry: u32) -> Vec<u8> {
        entry.to_be_bytes().to_vec()
    }

    /// Builds a tree of [`ENTRIES`] entries and hands back a handle to it whose
    /// node cache is cold, so that reads reach the backend.
    async fn built_tree(storage: &mut Storage) -> Result<Tree> {
        let mut delta = Delta::zero();
        let mut edit = Tree::empty_in(crate::helpers::test_subject()).edit();

        for entry in 0..ENTRIES {
            edit = edit
                .insert(entry.to_be_bytes(), value_of(entry), storage)
                .await?;
        }

        let tree = edit.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }

        Ok(Tree::at(
            crate::helpers::test_subject(),
            tree.root().clone(),
        ))
    }

    async fn load(
        storage: &Storage,
        hash: &Blake3Hash,
    ) -> Result<PersistentNode<[u8; 4], Vec<u8>>> {
        let bytes = storage
            .get(hash)
            .ok_or_else(|| anyhow::anyhow!("Node not stored"))?;

        Ok(PersistentNode::try_from(bytes)?)
    }

    /// A reader that needs a node a read-ahead has claimed must not depend
    /// on that read-ahead being driven. The read-ahead here is polled
    /// exactly once — enough to claim the node and start its read — and
    /// then never again, the shape of a walk parked between two yields. A
    /// point read of a key under that node used to join the claim and wait
    /// for an outcome only further polling of the read-ahead could produce.
    // Native only: the bound is tokio's timer, which has no wasm runtime.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_serves_a_claimed_node_to_a_reader_the_read_ahead_cannot_reach() -> Result<()> {
        use std::task::{Context, Poll};

        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;
        // The read-ahead and the reader share one node cache, as a tree's
        // reads through one store do.
        let store = crate::helpers::Holding::new(&storage);
        let (env, reading) = (&store, crate::Reading::new(crate::helpers::test_subject()));

        // The root's second child, and a key from its leftmost leaf.
        let root = load(&storage, tree.root()).await?;
        let NodeBody::Index(index) = root.body() else {
            anyhow::bail!("the built tree has a single leaf; nothing to warm")
        };
        let sibling = index.hash_at(1)?.clone();
        let mut hash = sibling.clone();
        let key: [u8; 4] = loop {
            let node = load(&storage, &hash).await?;
            match node.body() {
                NodeBody::Index(index) => hash = index.hash_at(0)?.clone(),
                NodeBody::Segment(segment) => {
                    break segment.first_key::<[u8; 4]>()?.as_slice().try_into()?;
                }
            }
        };

        let mut warm =
            Box::pin(reading.warm::<crate::PersistentNode<[u8; 4], Vec<u8>>, _>(env, sibling));
        let waker = std::task::Waker::noop();
        let mut context = Context::from_waker(waker);
        assert!(matches!(warm.as_mut().poll(&mut context), Poll::Pending));

        let read = tree.get(&key, &store);
        let value = tokio::time::timeout(std::time::Duration::from_secs(2), read)
            .await
            .expect("a reader must not wait on a read-ahead nobody drives")?;
        assert_eq!(value, Some(value_of(u32::from_be_bytes(key))));
        drop(warm);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_warms_sibling_nodes_during_a_range_scan() -> Result<()> {
        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;
        let backend = storage.clone();
        backend.reset();

        // A cold node cache the read-aheads land in.
        let store = crate::helpers::Holding::new(&storage);
        let entries: Vec<_> = tree.stream(&store).try_collect().await?;

        assert_eq!(entries.len() as u32, ENTRIES);
        assert!(
            entries.windows(2).all(|pair| pair[0].key < pair[1].key),
            "the scan yields entries in key order"
        );

        let reads = backend.read_log();
        let distinct = reads.iter().collect::<HashSet<_>>();

        assert!(reads.len() > 1, "the scan reads more than the root");
        assert_eq!(
            reads.len(),
            distinct.len(),
            "no node was read from the backend twice"
        );
        assert!(
            backend.peak_reads_in_flight() > 1,
            "sibling reads overlap the read the scan is waiting on"
        );

        Ok(())
    }

    /// A range scan bounded within a single leaf's span (the shape of an
    /// entity probe inside a join) must read exactly the blocks a point
    /// lookup of the same leaf reads: the descent path, nothing beside
    /// it. Unbounded sibling warming used to queue up to sixteen
    /// siblings past the range's end at every level; the probe's stream then dropped them mid-flight — reads a
    /// remote backend had already paid for, delivered to no one and
    /// re-fetched by the next probe.
    #[dialog_common::test]
    async fn it_does_not_warm_siblings_past_the_range_bound() -> Result<()> {
        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;
        let backend = storage.clone();

        backend.reset();
        let found = tree.get(&100u32.to_be_bytes(), &storage).await?;
        assert_eq!(found, Some(value_of(100)));
        let point_path: HashSet<_> = backend.read_log().into_iter().collect();

        // A fresh handle, so the scan's node cache is cold and every node
        // it touches reaches the backend.
        let scan_tree = Tree::at(crate::helpers::test_subject(), tree.root().clone());
        backend.reset();
        let entries: Vec<_> = scan_tree
            .stream_range(100u32.to_be_bytes()..=103u32.to_be_bytes(), &storage)
            .try_collect()
            .await?;
        assert_eq!(entries.len(), 4, "the scan yields exactly the range");

        let scan_reads: HashSet<_> = backend.read_log().into_iter().collect();
        assert_eq!(
            scan_reads, point_path,
            "a leaf-narrow range scan reads the descent path and nothing beside it"
        );

        Ok(())
    }

    /// The first time a scan waits it has asked for every sibling its range
    /// can still visit, though each read here wakes itself within its first
    /// poll, of which one poll of a set starts no more than two. Over a store
    /// that answers from elsewhere one poll starts them all. A page that ends
    /// in the first leaf asks for the path to that leaf alone.
    #[dialog_common::test]
    async fn it_asks_for_every_sibling_the_first_time_it_waits() -> Result<()> {
        use futures_util::StreamExt as _;

        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;
        let backend = storage.clone();
        let root = load(&storage, tree.root()).await?;
        let NodeBody::Index(index) = root.body() else {
            anyhow::bail!("the built tree has a single leaf; nothing to warm")
        };
        let mut children = Vec::new();
        for at in 0..index.len() {
            children.push(index.hash_at(at)?.clone());
        }
        let leaf = load(&storage, &children[0]).await?;
        let NodeBody::Segment(first) = leaf.body() else {
            anyhow::bail!("the built tree has more levels than two")
        };

        for (page, asked) in [(1, 1), (first.len(), 1), (first.len() + 1, children.len())] {
            // A cold node cache the read-aheads land in.
            let store = crate::helpers::Holding::new(&storage);
            let scan = Tree::at(crate::helpers::test_subject(), tree.root().clone());
            backend.reset();
            let entries: Vec<_> = scan.stream(&store).take(page).try_collect().await?;
            assert_eq!(entries.len(), page);

            let reads: HashSet<_> = backend.read_log().into_iter().collect();
            let expected: HashSet<_> = std::iter::once(tree.root())
                .chain(&children[..asked])
                .cloned()
                .collect();
            assert_eq!(reads, expected, "a page of {page}");
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_does_not_prefetch_on_point_lookups() -> Result<()> {
        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;
        let backend = storage.clone();
        backend.reset();

        let found = tree.get(&257u32.to_be_bytes(), &storage).await?;

        assert_eq!(found, Some(value_of(257)));

        let path = backend.read_log();
        assert!(path.len() > 1, "the tree has at least one index level");
        assert_eq!(path.first(), Some(tree.root()));
        assert_eq!(backend.peak_reads_in_flight(), 1);

        // Every read but the last is an index node holding the read that
        // follows it: the lookup descended a single root-to-leaf path and
        // read nothing beside it.
        for step in path.windows(2) {
            let node = load(&storage, &step[0]).await?;
            match node.body() {
                NodeBody::Index(index) => assert!(
                    index.contains_hash(&step[1]),
                    "a read that is not a child of the read before it"
                ),
                NodeBody::Segment(_) => panic!("a segment cannot hold a further read"),
            }
        }

        let leaf = load(&storage, path.last().expect("a read")).await?;
        assert!(matches!(leaf.body(), NodeBody::Segment(_)));

        Ok(())
    }

    /// A reverse scan that stops after a few entries reads the descent to
    /// the last leaf and nothing beside it: it reads no sibling ahead, so a
    /// read of the greatest keys costs one path of the tree.
    #[dialog_common::test]
    async fn it_reads_one_path_for_the_greatest_entries() -> Result<()> {
        use futures_util::StreamExt as _;

        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;
        let backend = storage.clone();

        let scan_tree = Tree::at(crate::helpers::test_subject(), tree.root().clone());
        backend.reset();
        let entries: Vec<_> = scan_tree
            .stream_range_reverse(.., &storage)
            .take(10)
            .try_collect()
            .await?;
        let keys: Vec<u32> = entries
            .iter()
            .map(|entry| u32::from_be_bytes(entry.key))
            .collect();
        assert_eq!(keys, ((ENTRIES - 10)..ENTRIES).rev().collect::<Vec<_>>());

        let path = backend.read_log();
        assert!(path.len() > 1, "the tree has at least one index level");
        assert_eq!(path.first(), Some(tree.root()));
        for step in path.windows(2) {
            let node = load(&storage, &step[0]).await?;
            match node.body() {
                NodeBody::Index(index) => assert_eq!(
                    index.hash_at(index.len() - 1)?,
                    &step[1],
                    "each read is the last child of the read before it"
                ),
                NodeBody::Segment(_) => {
                    anyhow::bail!("a segment cannot hold a further read")
                }
            }
        }
        let last = path
            .last()
            .ok_or_else(|| anyhow::anyhow!("the scan read nothing"))?;
        let leaf = load(&storage, last).await?;
        assert!(matches!(leaf.body(), NodeBody::Segment(_)));
        Ok(())
    }

    /// The first key stored beneath `hash`, down its leftmost descent.
    async fn first_key_under(storage: &Storage, mut hash: Blake3Hash) -> Result<[u8; 4]> {
        loop {
            let node = load(storage, &hash).await?;
            match node.body() {
                NodeBody::Index(index) => hash = index.hash_at(0)?.clone(),
                NodeBody::Segment(segment) => {
                    return Ok(segment.first_key::<[u8; 4]>()?.as_slice().try_into()?);
                }
            }
        }
    }

    /// Two range scans over one tree share its node cache and, through it,
    /// each other's read-aheads. Scan A is driven just past the root's first
    /// child, so the read-aheads it queued are in flight, and then parked:
    /// the shape of a consumer that reads scan B in full between two of A's
    /// entries. B's own walk reaches nodes A has claimed and must not wait on
    /// A's read-aheads, since only A's polling would ever finish them and A
    /// is waiting on B.
    // Native only: the bound is tokio's timer, which has no wasm runtime.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_serves_one_scans_read_ahead_to_another_scan() -> Result<()> {
        let mut storage = ObservingBlocks::new();
        let tree = built_tree(&mut storage).await?;

        let root = load(&storage, tree.root()).await?;
        let NodeBody::Index(index) = root.body() else {
            anyhow::bail!("the built tree has a single leaf; nothing to read ahead")
        };
        if index.len() < 3 {
            anyhow::bail!("the root needs a third child for a read-ahead to be in flight")
        }
        let boundary = first_key_under(&storage, index.hash_at(1)?.clone()).await?;

        // One store, so the two scans share its node cache.
        let store = crate::helpers::Holding::new(&storage);
        let mut parked = std::pin::pin!(tree.stream(&store));
        loop {
            let entry = parked
                .try_next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("scan A ended before the root's second child"))?;
            if entry.key >= boundary {
                break;
            }
        }
        assert!(
            storage.reads_in_flight() > 0,
            "scan A holds read-aheads in flight while parked"
        );

        let scan = tree.stream(&store).try_collect::<Vec<_>>();
        let entries = tokio::time::timeout(std::time::Duration::from_secs(2), scan)
            .await
            .expect("a scan must not wait on another scan's read-ahead")?;
        assert_eq!(entries.len() as u32, ENTRIES);
        Ok(())
    }
}
