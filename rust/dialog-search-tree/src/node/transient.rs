use dialog_common::Blake3Hash;
use rkyv::{
    Deserialize, Serialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    ser::{Serializer, allocator::ArenaHandle, sharing::Share},
    util::AlignedVec,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};
use std::{borrow::Cow, ops::Bound};

use crate::{
    BufferView, Delta, DialogSearchTreeError, Distribution, Entry, Hashed, IndexView, Key,
    LazyHash, Link, Manifest, Node, NodeBody, NoveltyBuffer, NoveltyEntry, NoveltyOp,
    PersistentNode, PersistentNodeBody, Rank, SegmentEntry, Separator, Value, distribution::cap,
    into_owned, resolve_pending,
};

/// The rank threshold for grouping entries into leaf segments (level 0). Every
/// key has rank >= 1; a child whose rank exceeds the level threshold ends the
/// node it belongs to.
pub(crate) const BOTTOM_RANK: Rank = 1;

/// A tree node held in live, editable form prior to serialization.
///
/// Unlike a [`PersistentNode`](crate::PersistentNode), a [`TransientNode`] keeps
/// its structure as owned, mutable collections of native keys and values and
/// has no content hash. It is the working representation produced while editing
/// a tree; serializing it (bottom-up) yields the durable
/// [`PersistentNode`](crate::PersistentNode) form.
#[derive(Debug)]
pub enum TransientNode<Key, Value> {
    /// An index node holding child nodes in either representation.
    Index(TransientIndex<Key, Value>),
    /// A leaf segment holding key-value entries.
    Segment(TransientSegment<Key, Value>),
}

/// An index node holding live child nodes and a novelty buffer.
///
/// An index carries no separator of its own: its separator is by definition
/// its first child's separator (the seam at any node's left edge is the seam
/// at its leftmost leaf's left edge), so it is derived on demand via
/// [`TransientNode::separator`].
#[derive(Debug)]
pub struct TransientIndex<Key, Value> {
    /// The child nodes, each persistent or transient.
    pub children: Vec<Node<Key, Value>>,
    /// Ops pending against this subtree, grouped per child link (the node's
    /// novelty), mirroring the stored form.
    ///
    /// A canonical edit (insert/delete) never introduces novelty, so on that
    /// path this is always empty and flows through reshape untouched. It
    /// becomes non-empty only on the hitchhiker write/flush path, where every
    /// op routes to its link when it is enqueued (the same lower-bound rule
    /// stored routing uses), so a flush hands each child its link's buffer
    /// verbatim and no later partition step exists.
    ///
    /// Any structural change to `children` (a splice, a regroup, a fusion)
    /// must first take the buffered ops out via
    /// [`Novelty::take_all`] and re-route them onto whatever nodes replace
    /// this one; the reshape paths do exactly that through `carry_novelty`.
    pub novelty: Novelty<Value>,
}

/// One child link's buffered ops in transient form.
///
/// The two variants are the cache discipline made structural: a link is
/// either **sealed**, carrying exactly the stored columnar encoding it was
/// opened with and untouched by any write since, or **open**, lifted to
/// decoded entries because a write reached it. A sealed buffer is embedded
/// into the next persist verbatim (no decode at open, no re-encode at
/// persist); only an open buffer pays a fresh encode. There is no separate
/// dirty flag to forget: mutating requires lifting, and lifting discards the
/// sealed encoding.
#[derive(Debug)]
enum LinkNovelty<Value> {
    /// The stored encoding, exactly as persisted, untouched since open.
    Sealed(NoveltyBuffer<Value>),
    /// Decoded ops as sorted runs. `run` holds the settled majority;
    /// `tail` holds recent arrivals, capped at [`NOVELTY_TAIL_LIMIT`] and
    /// settled when full: into `run` while that is small, and into the runs
    /// of `recent` once it is large (see [`settle`]). Any consumer that
    /// needs one flat sorted list merges them all. Every run is sorted by
    /// key with the newest op for a key last, and every `tail` op is newer
    /// than every settled op FOR THE SAME KEY (arrivals only ever land in
    /// the tail), so the stable merge that keeps older entries first on
    /// ties reproduces exactly the order a single always-sorted buffer
    /// would hold.
    ///
    /// Nothing reads an older op for a key once a newer one is buffered
    /// at the same link, so the merge keeps only the newest op for each
    /// key (see [`merge_runs`], and [`collapse_run`] for a run decoded from
    /// a stored frame): after a persist, a lift or a take the run holds one
    /// op per key. Between them a key written again holds its older op in
    /// one run and its newer ops in a later one or the tail; every reader
    /// takes the newest. The op and weight totals over-count by at most the
    /// tail: whenever it settles they are corrected, whether the older op
    /// is dropped then or only counted as hidden. The arrival itself probes
    /// nothing: a per-op search for the key's earlier op cost a bulk commit,
    /// whose run grows to the whole batch before any flush, more than the
    /// collapse saved it.
    ///
    /// The split exists because enqueue inserts ops ONE AT A TIME (the
    /// per-op cascade timing is deliberate — batching moved where flushes
    /// fire and measured slower): insertion into one flat sorted vec walked
    /// and shifted the whole accumulated buffer per op, O(n^2) per bulk
    /// batch and the dominant cost of a bulk commit. Inserting into the
    /// bounded tail is O(tail); point and range readers binary-search each
    /// run.
    Open {
        /// The oldest settled ops, sorted by key, one op per key.
        run: Vec<NoveltyEntry<Value>>,
        /// Settled ops newer than those of `run`, not merged with it yet.
        recent: Recent<Value>,
        /// Recent arrivals, sorted by key, chronological within a key,
        /// every one newer than any settled op for its key.
        tail: Vec<NoveltyEntry<Value>>,
    },
    /// Decoded ops WITH their current encoding alongside, the state a
    /// non-consuming persist leaves an open link in: the next persist
    /// re-embeds `buffer` verbatim (like a sealed link), while the next
    /// mutation takes `entries` directly and drops the stale encoding (like
    /// an open link) — so a link that ops keep landing in never re-decodes
    /// its accumulated buffer, it only re-encodes it at each persist.
    Cached {
        /// The decoded ops, identical in content to `buffer`.
        entries: Vec<NoveltyEntry<Value>>,
        /// The encoding the last persist embedded.
        buffer: NoveltyBuffer<Value>,
    },
}

/// The size the tail run of an open link may grow to before it settles.
/// Bounds the linear share of every per-op insert and of every reader's
/// tail probe.
const NOVELTY_TAIL_LIMIT: usize = 128;

/// How many times the size of what settles a run may be and still be merged
/// with it. A larger run stays apart until as much has settled beside it, so
/// each op is moved a bounded number of times for each run there is, and
/// there are about as many as the logarithm of the ops to this base. One run
/// of any size, merged at every full tail, moved each op of a commit of n
/// ops n / [`NOVELTY_TAIL_LIMIT`] times.
const NOVELTY_RUN_RATIO: usize = 16;

/// The settled ops of an open link that are not merged into its main run.
#[derive(Debug)]
struct Recent<Value> {
    /// The runs, oldest first, each sorted by key with one op per key.
    runs: Vec<Vec<NoveltyEntry<Value>>>,
    /// The ops of the main run and of `runs` that a later run holds a newer
    /// op for. They are out of every total already, and are dropped when
    /// the two runs merge.
    hidden: Shed,
}

impl<Value> Default for Recent<Value> {
    fn default() -> Self {
        Self {
            runs: Vec::new(),
            hidden: Shed::default(),
        }
    }
}

/// What a merge collapsed: the ops a newer op for the same key superseded,
/// by count and raw weight (see [`novelty_entry_weight`]). The totals that
/// counted those ops when they arrived subtract this to stay exact.
#[derive(Debug, Default)]
struct Shed {
    /// Superseded ops dropped.
    ops: usize,
    /// Their raw weight.
    weight: usize,
}

impl Shed {
    /// Records `entry` as superseded.
    fn drop<Value>(&mut self, entry: &NoveltyEntry<Value>)
    where
        Value: self::Value,
    {
        self.ops += 1;
        self.weight += novelty_entry_weight(entry);
    }

    /// Records all of `dropped` but what was `hidden`, and so recorded when
    /// it was superseded.
    fn drop_all_but(&mut self, dropped: Shed, hidden: Shed) {
        self.ops += dropped.ops - hidden.ops;
        self.weight += dropped.weight - hidden.weight;
    }
}

#[cfg(test)]
thread_local! {
    static MERGE_MOVES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Stably merges two sorted runs into one flat sorted list holding ONE op
/// per key, the newest. `run` entries sort before `tail` entries for equal
/// keys (`tail` ops are newer), so within a key's span the newest op is
/// the last, and that is the one kept; every op it supersedes is counted
/// into `shed`. A later op for a key fully supersedes an earlier one under
/// sequential application (an assert over a retract nets to the assert, a
/// retract over an assert to the retract, an assert over an assert to the
/// newer value), and every reader and the flush already resolve a key to
/// its newest op, so the superseded op had no reader left and only grew
/// the frame on every persist.
///
/// Only a tail entry can duplicate the entry before it: the run holds one
/// op per key (see [`collapse_run`] for a run decoded from a stored frame),
/// and a run entry following a tail entry has a strictly greater key,
/// since equal keys take the run's entries first. So the key compare is
/// paid once per TAIL entry, at most the tail limit per merge, not once
/// per run entry; a bulk commit's run grows to the whole batch. An empty
/// tail returns `run` untouched.
fn merge_runs<Value>(
    run: Vec<NoveltyEntry<Value>>,
    tail: Vec<NoveltyEntry<Value>>,
    shed: &mut Shed,
) -> Vec<NoveltyEntry<Value>>
where
    Value: self::Value,
{
    if tail.is_empty() {
        return run;
    }
    #[cfg(test)]
    MERGE_MOVES.with(|moves| moves.set(moves.get() + run.len() + tail.len()));
    let mut merged: Vec<NoveltyEntry<Value>> = Vec::with_capacity(run.len() + tail.len());
    let mut left = run.into_iter().peekable();
    let mut right = tail.into_iter().peekable();
    loop {
        let from_tail = match (left.peek(), right.peek()) {
            (Some(a), Some(b)) => a.key > b.key,
            (Some(_), None) => false,
            (None, Some(_)) => true,
            (None, None) => break,
        };
        if from_tail {
            let entry = right.next().expect("peeked");
            match merged.last_mut() {
                Some(last) if last.key == entry.key => {
                    shed.drop(last);
                    *last = entry;
                }
                _ => merged.push(entry),
            }
        } else {
            merged.push(left.next().expect("peeked"));
        }
    }
    merged
}

/// Settles a full `tail`: every op an arrival supersedes is counted into
/// `shed`, as a merge of the tail with all that is settled would count it,
/// but only runs no more than [`NOVELTY_RUN_RATIO`] times the size of what
/// is merged into them are merged. An op superseded in a run that stays as
/// it is becomes hidden.
///
/// While the main run is small and the only one, this is that one merge.
fn settle<Value>(
    run: &mut Vec<NoveltyEntry<Value>>,
    recent: &mut Recent<Value>,
    tail: &mut Vec<NoveltyEntry<Value>>,
    shed: &mut Shed,
) where
    Value: self::Value,
{
    let near = |older: &[NoveltyEntry<Value>], newer: &[NoveltyEntry<Value>]| {
        older.len() <= newer.len() * NOVELTY_RUN_RATIO
    };
    if recent.runs.is_empty() && near(run, tail) {
        *run = merge_runs(std::mem::take(run), std::mem::take(tail), shed);
        return;
    }
    let mut newer = merge_runs(Vec::new(), std::mem::take(tail), shed);
    for entry in &newer {
        if let Some(older) = newest_in_runs(run, &recent.runs, &entry.key) {
            shed.drop(older);
            recent.hidden.drop(older);
        }
    }
    let mut dropped = Shed::default();
    while recent.runs.last().is_some_and(|older| near(older, &newer)) {
        let older = recent.runs.pop().expect("a last run");
        newer = merge_runs(older, newer, &mut dropped);
    }
    if recent.runs.is_empty() && near(run, &newer) {
        *run = merge_runs(std::mem::take(run), newer, &mut dropped);
    } else {
        recent.runs.push(newer);
    }
    recent.hidden.ops -= dropped.ops;
    recent.hidden.weight -= dropped.weight;
}

/// Merges every run and the tail into `run`, which then holds one op per
/// key, counting into `shed` what was not hidden already.
fn flatten<Value>(
    run: &mut Vec<NoveltyEntry<Value>>,
    recent: &mut Recent<Value>,
    tail: &mut Vec<NoveltyEntry<Value>>,
    shed: &mut Shed,
) where
    Value: self::Value,
{
    if recent.runs.is_empty() && tail.is_empty() {
        debug_assert_eq!(recent.hidden.ops, 0);
        debug_assert_eq!(recent.hidden.weight, 0);
        return;
    }
    let Recent { runs, hidden } = std::mem::take(recent);
    let mut dropped = Shed::default();
    let mut newer = std::mem::take(tail);
    for older in runs.into_iter().rev() {
        newer = merge_runs(older, newer, &mut dropped);
    }
    *run = merge_runs(std::mem::take(run), newer, &mut dropped);
    shed.drop_all_but(dropped, hidden);
}

/// The last entry `entries`, sorted by key, hold for `key`.
fn last_for_key<'a, Value>(
    entries: &'a [NoveltyEntry<Value>],
    key: &[u8],
) -> Option<&'a NoveltyEntry<Value>> {
    let past = entries.partition_point(|entry| entry.key.as_slice() <= key);
    (past > 0 && entries[past - 1].key.as_slice() == key).then(|| &entries[past - 1])
}

/// The newest settled entry for `key`: of the latest of `runs` that holds
/// one, or of `run`, which is older than all of them.
fn newest_in_runs<'a, Value>(
    run: &'a [NoveltyEntry<Value>],
    runs: &'a [Vec<NoveltyEntry<Value>>],
    key: &[u8],
) -> Option<&'a NoveltyEntry<Value>> {
    runs.iter()
        .rev()
        .find_map(|later| last_for_key(later, key))
        .or_else(|| last_for_key(run, key))
}

/// Collapses a sorted run decoded from a stored frame to one op per key,
/// the last of each key's span, counting the rest into `shed`. A frame
/// this build persisted already holds one op per key, so the pass finds
/// nothing and costs one adjacent key compare per entry, paid once at the
/// decode it follows; a frame an older build persisted may hold a key's
/// whole write history, which collapses here instead of riding every
/// persist until the next flush.
fn collapse_run<Value>(run: &mut Vec<NoveltyEntry<Value>>, shed: &mut Shed)
where
    Value: self::Value,
{
    let mut kept = 0usize;
    for at in 0..run.len() {
        if kept > 0 && run[kept - 1].key == run[at].key {
            shed.drop(&run[kept - 1]);
            run.swap(kept - 1, at);
        } else {
            run.swap(kept, at);
            kept += 1;
        }
    }
    run.truncate(kept);
}

/// Appends the winning op per key within `[start, end]` across two sorted
/// runs, in ascending key order. The winner for a key is its last tail op
/// when the tail holds the key at all (tail ops are newer than run ops for
/// the same key), and its last run op otherwise. Both runs are sorted, so
/// the in-range span of each is contiguous and sought by binary search; a
/// flat single-run buffer passes an empty tail.
fn winners_in_runs<Value>(
    run: &[NoveltyEntry<Value>],
    tail: &[NoveltyEntry<Value>],
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    out: &mut Vec<NoveltyEntry<Value>>,
) where
    Value: self::Value,
{
    let seek = |entries: &[NoveltyEntry<Value>]| match start {
        Bound::Included(bound) => entries.partition_point(|entry| entry.key.as_slice() < bound),
        Bound::Excluded(bound) => entries.partition_point(|entry| entry.key.as_slice() <= bound),
        Bound::Unbounded => 0,
    };
    let past_end = |key: &[u8]| match end {
        Bound::Included(bound) => key > bound,
        Bound::Excluded(bound) => key >= bound,
        Bound::Unbounded => false,
    };
    let mut r = seek(run);
    let mut t = seek(tail);
    while r < run.len() || t < tail.len() {
        let key = match (run.get(r), tail.get(t)) {
            (Some(a), Some(b)) => {
                if a.key <= b.key {
                    a.key.as_slice()
                } else {
                    b.key.as_slice()
                }
            }
            (Some(a), None) => a.key.as_slice(),
            (None, Some(b)) => b.key.as_slice(),
            (None, None) => unreachable!("the loop condition holds a head"),
        };
        if past_end(key) {
            break;
        }
        // Walk both heads past this key's contiguous span; the last tail
        // entry seen wins over the last run entry (assigned after it).
        let mut winner = None;
        while let Some(entry) = run.get(r) {
            if entry.key.as_slice() != key {
                break;
            }
            winner = Some(entry);
            r += 1;
        }
        while let Some(entry) = tail.get(t) {
            if entry.key.as_slice() != key {
                break;
            }
            winner = Some(entry);
            t += 1;
        }
        out.push(winner.expect("some head held the key").clone());
    }
}

/// The winning buffered op for `key` across an open link's runs: the
/// newest op for the key, which lives at the end of the key's contiguous
/// span in the tail when the tail holds the key at all (tail ops are newer
/// than settled ops for the same key), and in the latest run that holds it
/// otherwise.
fn resolve_runs<'a, Value>(
    run: &'a [NoveltyEntry<Value>],
    recent: &'a Recent<Value>,
    tail: &'a [NoveltyEntry<Value>],
    key: &[u8],
) -> Option<&'a NoveltyOp<Value>> {
    last_for_key(tail, key)
        .or_else(|| newest_in_runs(run, &recent.runs, key))
        .map(|entry| &entry.op)
}

impl<Value> LinkNovelty<Value>
where
    Value: self::Value,
{
    /// The number of ops buffered at this link.
    fn len(&self) -> usize {
        match self {
            LinkNovelty::Sealed(buffer) => buffer.count as usize,
            LinkNovelty::Open { run, recent, tail } => {
                let settled = recent.runs.iter().map(Vec::len).sum::<usize>();
                run.len() + settled + tail.len() - recent.hidden.ops
            }
            LinkNovelty::Cached { entries, .. } => entries.len(),
        }
    }

    /// The raw weight of the ops buffered at this link (no per-op
    /// overhead). A sealed link streams its encoded columns.
    fn weight<K>(&self) -> Result<usize, DialogSearchTreeError>
    where
        K: self::Key,
    {
        let of = |entries: &[NoveltyEntry<Value>]| -> usize {
            entries.iter().map(novelty_entry_weight).sum()
        };
        Ok(match self {
            LinkNovelty::Sealed(buffer) => buffer.weight::<K>()?,
            LinkNovelty::Open { run, recent, tail } => {
                let settled = recent.runs.iter().map(|run| of(run)).sum::<usize>();
                of(run) + settled + of(tail) - recent.hidden.weight
            }
            LinkNovelty::Cached { entries, .. } => of(entries),
        })
    }

    /// An empty open link.
    fn empty() -> Self {
        LinkNovelty::open(Vec::new(), Vec::new())
    }

    /// An open link of the ops of `run`, sorted with one op per key, and the
    /// newer ones of `tail`.
    fn open(run: Vec<NoveltyEntry<Value>>, tail: Vec<NoveltyEntry<Value>>) -> Self {
        LinkNovelty::Open {
            run,
            recent: Recent::default(),
            tail,
        }
    }

    /// Merges an open link's runs and its tail, so `run` is the one flat
    /// sorted op list with one op per key and the others are empty, counting
    /// what the merge collapsed into `shed`. A no-op for every other state
    /// (sealed and cached entries are already flat and sorted).
    fn consolidate(&mut self, shed: &mut Shed) {
        if let LinkNovelty::Open { run, recent, tail } = self {
            flatten(run, recent, tail, shed);
        }
    }

    /// Lifts this link to ONE flat sorted list of decoded entries for
    /// order-dependent mutation, decoding a sealed buffer and merging an
    /// open link's tail. The encoding (sealed or cached) is discarded: from
    /// here on this link's buffer is re-encoded at persist, which is exactly
    /// the invalidation the cache needs.
    fn lift<K>(
        &mut self,
        shed: &mut Shed,
    ) -> Result<&mut Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        match self {
            LinkNovelty::Sealed(buffer) => {
                let mut run = buffer.entries::<K>()?;
                collapse_run(&mut run, shed);
                *self = LinkNovelty::open(run, Vec::new());
            }
            LinkNovelty::Cached { entries, .. } => {
                *self = LinkNovelty::open(std::mem::take(entries), Vec::new());
            }
            LinkNovelty::Open { .. } => self.consolidate(shed),
        }
        match self {
            LinkNovelty::Open { run, .. } => Ok(run),
            _ => unreachable!("the buffer was lifted above"),
        }
    }

    /// Inserts one arriving op, preserving every reader's invariants
    /// without touching the settled runs: the op binary-inserts into the
    /// bounded sorted tail (after any equal keys, so chronological order
    /// within a key holds), and a full tail settles first, counting what a
    /// newer op superseded into `shed` (see [`settle`]). This is the
    /// enqueue path's insertion: O(tail limit) per op instead of a re-sort
    /// of the whole accumulated buffer.
    fn insert<K>(
        &mut self,
        entry: NoveltyEntry<Value>,
        shed: &mut Shed,
    ) -> Result<(), DialogSearchTreeError>
    where
        K: self::Key,
    {
        match self {
            LinkNovelty::Sealed(buffer) => {
                let mut run = buffer.entries::<K>()?;
                collapse_run(&mut run, shed);
                *self = LinkNovelty::open(run, vec![entry]);
            }
            LinkNovelty::Cached { entries, .. } => {
                *self = LinkNovelty::open(std::mem::take(entries), vec![entry]);
            }
            LinkNovelty::Open { run, recent, tail } => {
                if tail.len() >= NOVELTY_TAIL_LIMIT {
                    settle(run, recent, tail, shed);
                }
                let at = tail.partition_point(|held| held.key <= entry.key);
                tail.insert(at, entry);
            }
        }
        Ok(())
    }

    /// Takes this link's ops as one flat sorted list with one op per key,
    /// leaving it empty and counting what the merge collapsed into `shed`.
    fn take<K>(
        &mut self,
        shed: &mut Shed,
    ) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        match std::mem::replace(self, LinkNovelty::empty()) {
            LinkNovelty::Sealed(buffer) => {
                let mut run = buffer.entries::<K>()?;
                collapse_run(&mut run, shed);
                Ok(run)
            }
            LinkNovelty::Open {
                mut run,
                mut recent,
                mut tail,
            } => {
                flatten(&mut run, &mut recent, &mut tail, shed);
                Ok(run)
            }
            LinkNovelty::Cached { entries, .. } => Ok(entries),
        }
    }

    /// Whether this link buffers an op for `key`.
    #[cfg(debug_assertions)]
    fn contains<K>(&self, key: &[u8]) -> Result<bool, DialogSearchTreeError>
    where
        K: self::Key,
    {
        match self {
            LinkNovelty::Sealed(buffer) => Ok(buffer.resolve::<K>(key)?.is_some()),
            LinkNovelty::Open { run, recent, tail } => {
                Ok(resolve_runs(run, recent, tail, key).is_some())
            }
            LinkNovelty::Cached { entries, .. } => Ok(resolve_pending(entries, key).is_some()),
        }
    }
}

/// A transient index node's buffered ops, grouped per child link.
///
/// Grouping happens when an op is enqueued (one binary search over the
/// children's separators, the same rule [`ArchivedIndex::route`] applies to
/// stored nodes), and each link's buffer is held as a [`LinkNovelty`]:
/// sealed while untouched, lifted to decoded entries by the first write that
/// reaches it. Links are indexed positionally against the node's children; a
/// missing tail entry is an empty buffer.
///
/// Within one buffer the entries are sorted by key and the newest op for a
/// key is last, and after any merge (a persist, a take, a lift, a full
/// tail) each key holds exactly that op; across links the concatenation in
/// child order is the flat sorted op list, since links partition the key
/// space in order.
#[derive(Debug)]
pub struct Novelty<Value> {
    /// One buffer per child link, positionally aligned with the node's
    /// children; the vec may be shorter than the child list (absent tail
    /// buffers are empty).
    links: Vec<LinkNovelty<Value>>,
    /// Total buffered ops across every link, so capacity triggers read a
    /// number instead of scanning. Counts every arrival until a merge
    /// collapses a key's older ops, so between merges a key written again
    /// is over-counted by at most the tail limit; a merge corrects it.
    total: usize,
    /// Total buffered raw weight across every link (key bytes + value
    /// payload weight per op; the per-op overhead is added from the
    /// manifest when read, see [`weight`](Self::weight)), for the
    /// byte-capped flush trigger. `None` until first asked for (a spine
    /// opened from stored buffers computes it lazily by streaming the
    /// sealed columns); once computed, every mutator keeps it exact up to
    /// the same between-merges over-count as `total`.
    weight: Option<usize>,
}

/// The raw weight one buffered op contributes toward the buffer byte cap:
/// its key bytes plus its value's payload weight (a retract carries no value
/// and is charged like [`State::Removed`]'s footprint). The per-op overhead
/// ([`Manifest::entry_overhead`]) is added per op when the total is read.
fn novelty_entry_weight<Value>(entry: &NoveltyEntry<Value>) -> usize
where
    Value: self::Value,
{
    entry.key.len()
        + match &entry.op {
            NoveltyOp::Assert(value) => value.payload_weight(),
            NoveltyOp::Retract => 16,
        }
}

impl<Value> Default for Novelty<Value> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Value> Novelty<Value> {
    /// An empty novelty set.
    pub fn new() -> Self {
        Self {
            links: Vec::new(),
            total: 0,
            weight: Some(0),
        }
    }

    /// Total buffered ops across every link.
    pub fn len(&self) -> usize {
        self.total
    }

    /// Whether no link buffers anything.
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }
}

impl<Value> Novelty<Value>
where
    Value: self::Value,
{
    /// The largest number of ops buffered at any single link: the quantity
    /// the `PerChild` flush trigger thresholds on, read from per-link lengths
    /// rather than re-routing every op.
    pub(crate) fn peak(&self) -> usize {
        self.links.iter().map(LinkNovelty::len).max().unwrap_or(0)
    }

    /// Subtracts what merges collapsed from the totals that counted those
    /// ops when they arrived.
    fn absorb(&mut self, shed: Shed) {
        self.total -= shed.ops;
        if let Some(weight) = self.weight.as_mut() {
            *weight -= shed.weight;
        }
    }

    /// How many links still carry their sealed stored encoding.
    #[cfg(test)]
    pub(crate) fn sealed_links(&self) -> usize {
        self.links
            .iter()
            .filter(|link| matches!(link, LinkNovelty::Sealed(_)))
            .count()
    }

    /// Lifts every sealed link to decoded entries, discarding all cached
    /// encodings, so a persist after this re-encodes every buffer from
    /// scratch. Exists for the byte-identity pin: the cached path and the
    /// fresh path must produce the same node bytes.
    #[cfg(test)]
    pub(crate) fn lift_all<K>(&mut self) -> Result<(), DialogSearchTreeError>
    where
        K: self::Key,
    {
        let mut shed = Shed::default();
        for link in &mut self.links {
            link.lift::<K>(&mut shed)?;
        }
        self.absorb(shed);
        Ok(())
    }

    /// The link buffer at `at`, growing the positional vec with empty
    /// buffers as needed.
    fn link_mut(&mut self, at: usize) -> &mut LinkNovelty<Value> {
        if self.links.len() <= at {
            self.links.resize_with(at + 1, LinkNovelty::empty);
        }
        &mut self.links[at]
    }

    /// Routes `incoming` ops into their link buffers by the children's
    /// bounds (see [`link_bounds`]): one binary search per op, the same
    /// lower-bound rule stored routing uses, with a key below every bound
    /// clamping into link 0. Each op inserts into its link's bounded sorted
    /// tail in arrival order (see [`LinkNovelty::insert`]), so for equal
    /// keys existing ops stay before incoming ones and the newest op for a
    /// key stays last; a merge the insert triggers collapses each key to
    /// that op, and the totals are corrected by what it collapsed.
    pub(crate) fn route<K>(
        &mut self,
        bounds: &[&[u8]],
        incoming: Vec<NoveltyEntry<Value>>,
    ) -> Result<(), DialogSearchTreeError>
    where
        K: self::Key,
    {
        if incoming.is_empty() {
            return Ok(());
        }
        let mut shed = Shed::default();
        for entry in incoming {
            let at = bounds.partition_point(|separator| *separator <= entry.key.as_slice());
            self.total += 1;
            if let Some(weight) = self.weight.as_mut() {
                *weight += novelty_entry_weight(&entry);
            }
            self.link_mut(at).insert::<K>(entry, &mut shed)?;
        }
        self.absorb(shed);
        Ok(())
    }

    /// The winning buffered op for `key` at link `at` (the link that routes
    /// the key), or `None` when the key is not buffered there. A sealed link
    /// resolves against its encoded columns without lifting anything.
    pub(crate) fn resolve<K>(
        &self,
        at: usize,
        key: &[u8],
    ) -> Result<Option<NoveltyOp<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        match self.links.get(at) {
            None => Ok(None),
            Some(LinkNovelty::Sealed(buffer)) => buffer.resolve::<K>(key),
            Some(LinkNovelty::Open { run, recent, tail }) => {
                Ok(resolve_runs(run, recent, tail, key).cloned())
            }
            Some(LinkNovelty::Cached { entries, .. }) => Ok(resolve_pending(entries, key).cloned()),
        }
    }

    /// Total buffered weight across every link under `manifest` (the
    /// byte-cap trigger's quantity): the raw weight, computed lazily on
    /// first ask — a spine opened from stored buffers streams their sealed
    /// columns once — and kept exact by every mutator afterwards, plus the
    /// manifest's per-op overhead for every buffered op.
    pub(crate) fn weight<K>(&mut self, manifest: &Manifest) -> Result<usize, DialogSearchTreeError>
    where
        K: self::Key,
    {
        Ok(self.raw_weight::<K>()? + self.total * manifest.entry_overhead())
    }

    /// The buffered raw weight (no per-op overhead), cached.
    fn raw_weight<K>(&mut self) -> Result<usize, DialogSearchTreeError>
    where
        K: self::Key,
    {
        if let Some(weight) = self.weight {
            return Ok(weight);
        }
        let mut weight = 0usize;
        for link in &self.links {
            weight += link.weight::<K>()?;
        }
        self.weight = Some(weight);
        Ok(weight)
    }

    /// Per-link `(link, weight, ops)` for every non-empty link buffer, the
    /// quantities a selective flush orders its shedding by, with weights
    /// metered under `manifest`. A sealed link streams its encoded columns;
    /// nothing is lifted.
    pub(crate) fn link_measures<K>(
        &self,
        manifest: &Manifest,
    ) -> Result<Vec<(usize, usize, usize)>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        let mut measures = Vec::new();
        for (at, link) in self.links.iter().enumerate() {
            let ops = link.len();
            if ops == 0 {
                continue;
            }
            let weight = link.weight::<K>()?;
            measures.push((at, weight + ops * manifest.entry_overhead(), ops));
        }
        Ok(measures)
    }

    /// Takes link `at`'s ops, leaving that buffer empty: what a flush hands
    /// the child at `at`, verbatim: the grouping already happened at
    /// enqueue, so there is no partition step here.
    pub(crate) fn take_link<K>(
        &mut self,
        at: usize,
    ) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        match self.links.get_mut(at) {
            None => Ok(Vec::new()),
            Some(link) => {
                let mut shed = Shed::default();
                let taken = link.take::<K>(&mut shed)?;
                for entry in &taken {
                    shed.drop(entry);
                }
                self.absorb(shed);
                Ok(taken)
            }
        }
    }

    /// Takes every buffered op, concatenated in link order (the flat sorted
    /// op list, since links partition the key space in order and each buffer
    /// is sorted), leaving the set empty. The form the reshape paths carry
    /// and re-route, and the drain a canonicalize replays.
    pub(crate) fn take_all<K>(&mut self) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        let mut out = Vec::with_capacity(self.total);
        let mut shed = Shed::default();
        for link in &mut self.links {
            out.extend(link.take::<K>(&mut shed)?);
        }
        self.links.clear();
        self.total = 0;
        self.weight = Some(0);
        Ok(out)
    }

    /// Drops every op buffered for `key` at link `at` (the link that routes
    /// the key). A canonical edit descending past this node supersedes any op
    /// it buffers for the same key; a link that does not buffer the key is
    /// left untouched (sealed stays sealed).
    pub(crate) fn remove_key<K>(
        &mut self,
        at: usize,
        key: &[u8],
    ) -> Result<(), DialogSearchTreeError>
    where
        K: self::Key,
    {
        #[cfg(debug_assertions)]
        for (other, link) in self.links.iter().enumerate() {
            if other != at {
                debug_assert!(
                    !link.contains::<K>(key).unwrap_or(false),
                    "an op for a key may live only at the link that routes it"
                );
            }
        }
        let Some(link) = self.links.get_mut(at) else {
            return Ok(());
        };
        let present = match link {
            LinkNovelty::Sealed(buffer) => buffer.resolve::<K>(key)?.is_some(),
            LinkNovelty::Open { run, recent, tail } => {
                resolve_runs(run, recent, tail, key).is_some()
            }
            LinkNovelty::Cached { entries, .. } => resolve_pending(entries, key).is_some(),
        };
        if !present {
            return Ok(());
        }
        let mut shed = Shed::default();
        let entries = link.lift::<K>(&mut shed)?;
        entries.retain(|entry| {
            let keep = entry.key.as_slice() != key;
            if !keep {
                shed.drop(entry);
            }
            keep
        });
        self.absorb(shed);
        Ok(())
    }

    /// Takes out the ops below `edge`, to which the left edge of this node
    /// rose. They are all in the first link, whose range began at the old
    /// edge.
    pub(crate) fn take_below<K>(
        &mut self,
        edge: &[u8],
    ) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
    {
        let Some(link) = self.links.first_mut() else {
            return Ok(Vec::new());
        };
        let mut shed = Shed::default();
        link.consolidate(&mut shed);
        let below = match &*link {
            LinkNovelty::Open { run, .. } | LinkNovelty::Cached { entries: run, .. } => {
                run.first().is_some_and(|entry| entry.key.as_slice() < edge)
            }
            LinkNovelty::Sealed(buffer) => match buffer.keys::<K>()?.next_key()? {
                Some((_, key)) => key < edge,
                None => false,
            },
        };
        let mut taken = Vec::new();
        if below {
            let entries = link.lift::<K>(&mut shed)?;
            let split = entries.partition_point(|entry| entry.key.as_slice() < edge);
            taken.extend(entries.drain(..split));
        }
        self.absorb(shed);
        self.total -= taken.len();
        if let Some(weight) = self.weight.as_mut() {
            *weight -= taken.iter().map(novelty_entry_weight).sum::<usize>();
        }
        Ok(taken)
    }

    /// Re-homes ops after the separator at link `at`'s left edge moved to
    /// `bound` (a min-move edit in the subtree below). A rise strands ops in
    /// link `at` whose keys now sort below the bound: they belong to link
    /// `at - 1`, and every such key sorts after everything already buffered
    /// there (those keys sat below the OLD separator), so appending keeps
    /// that buffer sorted. A drop (possible under distributions whose floor
    /// rule is not monotone, like the test spec's) strands ops in link
    /// `at - 1` whose keys now sort at or above the bound: they belong to
    /// link `at` and sort before everything already buffered there, so they
    /// prepend. The two moved ranges are disjoint from their destinations'
    /// keys, so no precedence question arises, and links with nothing to
    /// move stay sealed.
    pub(crate) fn reroute_boundary<K>(
        &mut self,
        at: usize,
        bound: &[u8],
    ) -> Result<(), DialogSearchTreeError>
    where
        K: self::Key,
    {
        if at == 0 {
            return Ok(());
        }

        // The first/last probes and the partition splits below need each
        // touched link as one flat sorted list; folding a pending tail in
        // here is once-per-boundary-move, off every hot path.
        let mut shed = Shed::default();
        for touched in [at - 1, at] {
            if let Some(link) = self.links.get_mut(touched) {
                link.consolidate(&mut shed);
            }
        }

        // A risen bound: the leading ops of link `at` fall below it now.
        let strays_below = match self.links.get(at) {
            None => false,
            Some(LinkNovelty::Open { run, .. })
            | Some(LinkNovelty::Cached { entries: run, .. }) => run
                .first()
                .is_some_and(|entry| entry.key.as_slice() < bound),
            Some(LinkNovelty::Sealed(buffer)) => match buffer.keys::<K>()?.next_key()? {
                Some((_, key)) => key < bound,
                None => false,
            },
        };
        if strays_below {
            let entries = self.links[at].lift::<K>(&mut shed)?;
            let split = entries.partition_point(|entry| entry.key.as_slice() < bound);
            let moved: Vec<NoveltyEntry<Value>> = entries.drain(..split).collect();
            let left = self.link_mut(at - 1).lift::<K>(&mut shed)?;
            left.extend(moved);
            debug_assert!(
                left.windows(2).all(|pair| pair[0].key <= pair[1].key),
                "re-homed ops must keep the left buffer sorted"
            );
            self.absorb(shed);
            return Ok(());
        }

        // A dropped bound: the trailing ops of link `at - 1` reach it now.
        let strays_above = match self.links.get(at - 1) {
            None => false,
            Some(LinkNovelty::Open { run, .. })
            | Some(LinkNovelty::Cached { entries: run, .. }) => run
                .last()
                .is_some_and(|entry| entry.key.as_slice() >= bound),
            Some(LinkNovelty::Sealed(buffer)) => {
                let mut keys = buffer.keys::<K>()?;
                let mut last = None;
                while let Some((_, key)) = keys.next_key()? {
                    last = Some(key.to_vec());
                }
                last.is_some_and(|key| key.as_slice() >= bound)
            }
        };
        if strays_above {
            let entries = self.links[at - 1].lift::<K>(&mut shed)?;
            let split = entries.partition_point(|entry| entry.key.as_slice() < bound);
            let moved: Vec<NoveltyEntry<Value>> = entries.drain(split..).collect();
            let right = self.link_mut(at).lift::<K>(&mut shed)?;
            right.splice(0..0, moved);
            debug_assert!(
                right.windows(2).all(|pair| pair[0].key <= pair[1].key),
                "re-homed ops must keep the right buffer sorted"
            );
        }
        self.absorb(shed);
        Ok(())
    }

    /// Appends the winning op per key whose key falls within the bounds, per
    /// link in link order (ascending key order). Within one buffer the last
    /// op for a key wins; a sealed link streams its keys and decodes only the
    /// winners' values.
    pub(crate) fn collect_winners_in_range<K>(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        out: &mut Vec<NoveltyEntry<Value>>,
    ) -> Result<(), DialogSearchTreeError>
    where
        K: self::Key,
    {
        for link in &self.links {
            match link {
                LinkNovelty::Open { run, recent, tail } => {
                    let mut newer = Cow::Borrowed(tail.as_slice());
                    for older in recent.runs.iter().rev() {
                        let mut both = Vec::new();
                        winners_in_runs(older, &newer, start, end, &mut both);
                        newer = Cow::Owned(both);
                    }
                    winners_in_runs(run, &newer, start, end, out);
                }
                LinkNovelty::Cached { entries, .. } => {
                    winners_in_runs(entries, &[], start, end, out);
                }
                LinkNovelty::Sealed(buffer) => {
                    let mut keys = buffer.keys::<K>()?;
                    // The pending winner: the last-seen (index, value slot)
                    // for the current key, flushed when the key changes or
                    // the scan ends. The slot is tracked as the polarity
                    // column is walked (`keys()` validated it), so decoding
                    // a winner costs no per-op polarity re-scan.
                    let mut winner: Option<(usize, usize, Vec<u8>)> = None;
                    let mut asserts = 0usize;
                    while let Some((at, key)) = keys.next_key()? {
                        let slot = asserts;
                        if buffer.polarity.get(at).copied() == Some(1) {
                            asserts += 1;
                        }
                        let after_start = match start {
                            Bound::Included(bound) => key >= bound,
                            Bound::Excluded(bound) => key > bound,
                            Bound::Unbounded => true,
                        };
                        if !after_start {
                            continue;
                        }
                        let in_range = match end {
                            Bound::Included(bound) => key <= bound,
                            Bound::Excluded(bound) => key < bound,
                            Bound::Unbounded => true,
                        };
                        if !in_range {
                            break;
                        }
                        match &mut winner {
                            Some((winning, winning_slot, current)) if current.as_slice() == key => {
                                *winning = at;
                                *winning_slot = slot;
                            }
                            _ => {
                                if let Some((winning, winning_slot, current)) = winner.take() {
                                    out.push(NoveltyEntry {
                                        key: current,
                                        op: buffer.op_with_slot(winning, winning_slot)?,
                                    });
                                }
                                winner = Some((at, slot, key.to_vec()));
                            }
                        }
                    }
                    if let Some((winning, winning_slot, current)) = winner {
                        out.push(NoveltyEntry {
                            key: current,
                            op: buffer.op_with_slot(winning, winning_slot)?,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Converts the set into the stored per-link buffers for persist, in
    /// ascending child order: a sealed buffer is reused verbatim (only its
    /// child index is restamped, since siblings may have shifted it) and only
    /// an open buffer pays a fresh encode. Ops buffered beyond the node's
    /// links mark a broken grouping invariant and error rather than dropping
    /// writes.
    pub(crate) fn into_buffers<K>(
        self,
        links: &[Link],
    ) -> Result<Vec<NoveltyBuffer<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
        Value: for<'a> Serialize<
            Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
        >,
    {
        let mut buffers = Vec::new();
        for (at, link) in self.links.into_iter().enumerate() {
            if at >= links.len() {
                if link.len() == 0 {
                    continue;
                }
                return Err(DialogSearchTreeError::Node(
                    "Novelty was buffered beyond the node's links".into(),
                ));
            }
            let buffer = match link {
                LinkNovelty::Open {
                    mut run,
                    mut recent,
                    mut tail,
                } => {
                    // The set is consumed, so what the merge collapses needs
                    // no accounting.
                    flatten(&mut run, &mut recent, &mut tail, &mut Shed::default());
                    if run.is_empty() {
                        continue;
                    }
                    NoveltyBuffer::from_entries::<K>(at as u32, run)?
                }
                LinkNovelty::Cached {
                    buffer: mut sealed, ..
                }
                | LinkNovelty::Sealed(mut sealed) => {
                    sealed.child = at as u32;
                    // The cache's whole contract: the sealed bytes must be
                    // exactly what a fresh encode of the same ops produces.
                    // Verified on every debug persist, pinned by test in
                    // release.
                    #[cfg(debug_assertions)]
                    {
                        let fresh =
                            NoveltyBuffer::from_entries::<K>(sealed.child, sealed.entries::<K>()?)?;
                        let sealed_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&sealed)
                            .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
                        let fresh_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&fresh)
                            .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
                        debug_assert_eq!(
                            sealed_bytes.as_slice(),
                            fresh_bytes.as_slice(),
                            "a sealed buffer must persist byte-identical to a fresh encode"
                        );
                    }
                    sealed
                }
            };
            #[cfg(debug_assertions)]
            debug_assert_grouped::<K, Value>(&buffer, at, links)?;
            buffers.push(buffer);
        }
        Ok(buffers)
    }

    /// The stored per-link buffers for a NON-consuming persist, leaving the
    /// set intact so the live spine survives the persist and keeps taking
    /// writes.
    ///
    /// The borrowed twin of [`into_buffers`](Self::into_buffers), with one
    /// addition: an open link is encoded once and then held as
    /// [`LinkNovelty::Cached`] — the decoded ops stay live for the next
    /// append (no re-decode of the accumulated buffer) while the encoding
    /// is re-embedded verbatim by any persist that arrives before the next
    /// mutation. Encoding is a pure function of the op list, so a cached
    /// buffer is bit-identical to what a fresh open of the persisted node
    /// would carry.
    pub(crate) fn persist_buffers<K>(
        &mut self,
        links: &[Link],
    ) -> Result<Vec<NoveltyBuffer<Value>>, DialogSearchTreeError>
    where
        K: self::Key,
        Value: for<'a> Serialize<
            Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
        >,
    {
        let mut buffers = Vec::new();
        let mut shed = Shed::default();
        for (at, link) in self.links.iter_mut().enumerate() {
            if at >= links.len() {
                if link.len() == 0 {
                    continue;
                }
                return Err(DialogSearchTreeError::Node(
                    "Novelty was buffered beyond the node's links".into(),
                ));
            }
            let buffer = match link {
                LinkNovelty::Open { run, recent, tail } => {
                    // Encoding needs the one flat sorted list with one op
                    // per key; fold the rest in first (once per persist,
                    // not per op).
                    flatten(run, recent, tail, &mut shed);
                    if run.is_empty() {
                        continue;
                    }
                    let buffer = NoveltyBuffer::from_entries_ref::<K>(at as u32, run)?;
                    let emitted = buffer.clone();
                    *link = LinkNovelty::Cached {
                        entries: std::mem::take(run),
                        buffer,
                    };
                    emitted
                }
                LinkNovelty::Cached { entries, buffer } => {
                    // `entries` backs the debug-only identity check below;
                    // release builds embed the cached encoding without it.
                    #[cfg(not(debug_assertions))]
                    let _ = entries;
                    // Siblings may have shifted this buffer's child index;
                    // restamp the retained copy too so it stays in sync with
                    // what was just persisted.
                    buffer.child = at as u32;
                    #[cfg(debug_assertions)]
                    {
                        let fresh = NoveltyBuffer::from_entries_ref::<K>(buffer.child, entries)?;
                        let cached_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(buffer)
                            .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
                        let fresh_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&fresh)
                            .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
                        debug_assert_eq!(
                            cached_bytes.as_slice(),
                            fresh_bytes.as_slice(),
                            "a cached buffer must persist byte-identical to a fresh encode"
                        );
                    }
                    buffer.clone()
                }
                LinkNovelty::Sealed(sealed) => {
                    sealed.child = at as u32;
                    #[cfg(debug_assertions)]
                    {
                        let fresh =
                            NoveltyBuffer::from_entries::<K>(sealed.child, sealed.entries::<K>()?)?;
                        let sealed_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(sealed)
                            .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
                        let fresh_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&fresh)
                            .map_err(|error| DialogSearchTreeError::Encoding(format!("{error}")))?;
                        debug_assert_eq!(
                            sealed_bytes.as_slice(),
                            fresh_bytes.as_slice(),
                            "a sealed buffer must persist byte-identical to a fresh encode"
                        );
                    }
                    sealed.clone()
                }
            };
            #[cfg(debug_assertions)]
            debug_assert_grouped::<K, Value>(&buffer, at, links)?;
            buffers.push(buffer);
        }
        self.absorb(shed);
        Ok(buffers)
    }
}

impl<Value> Novelty<Value>
where
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// Opens a stored index node's novelty into the transient grouped form.
    ///
    /// Each stored buffer stays SEALED: its encoded columns and values are
    /// carried over as one bulk copy, with no columnar decode, no key
    /// reconstruction, and no per-entry allocation. A buffer is decoded only
    /// if and when a write touches its link; an untouched buffer flows back
    /// into the next persist byte-identical, never re-encoded.
    ///
    /// A node read from rows has no stored encoding to carry: each buffer is
    /// encoded from its operations, which is the encoding it was stored
    /// with, since the store kept the node only once its rows rebuilt the
    /// block exactly.
    pub(crate) fn open<K: self::Key>(
        index: IndexView<'_, Value>,
    ) -> Result<Self, DialogSearchTreeError> {
        let mut links: Vec<LinkNovelty<Value>> = Vec::new();
        let mut total = 0usize;
        let mut previous: Option<usize> = None;
        for buffer in index.buffers() {
            let child = buffer.child() as usize;
            // Strictly ascending child order and in-range children, the same
            // validation the flat decode performed; a violation marks the
            // node corrupt.
            if previous.is_some_and(|previous| child <= previous) || child >= index.len() {
                return Err(DialogSearchTreeError::Encoding(
                    "Novelty buffers are not in ascending child order".into(),
                ));
            }
            previous = Some(child);
            total += buffer.checked_count()?;
            let sealed: NoveltyBuffer<Value> = match &buffer {
                BufferView::Archived(buffer) => {
                    rkyv::deserialize::<_, rkyv::rancor::Error>(*buffer)
                        .map_err(|error| DialogSearchTreeError::Access(format!("{error}")))?
                }
                BufferView::Rows { child, .. } => {
                    NoveltyBuffer::from_entries::<K>(*child, buffer.entries::<K>()?)?
                }
            };
            if links.len() <= child {
                links.resize_with(child + 1, LinkNovelty::empty);
            }
            links[child] = LinkNovelty::Sealed(sealed);
        }
        Ok(Self {
            links,
            total,
            weight: None,
        })
    }
}

/// Verifies (debug only) that a persisted buffer's keys lie within its
/// link's range `[sep(at), sep(at + 1))`: the grouping invariant enqueue-time
/// routing maintains and every reader relies on.
#[cfg(debug_assertions)]
fn debug_assert_grouped<K, Value>(
    buffer: &NoveltyBuffer<Value>,
    at: usize,
    links: &[Link],
) -> Result<(), DialogSearchTreeError>
where
    K: self::Key,
    Value: self::Value,
{
    let mut keys = buffer.keys::<K>()?;
    let mut first: Option<Vec<u8>> = None;
    let mut last: Option<Vec<u8>> = None;
    while let Some((_, key)) = keys.next_key()? {
        if first.is_none() {
            first = Some(key.to_vec());
        }
        last = Some(key.to_vec());
    }
    if at > 0
        && let Some(first) = &first
    {
        debug_assert!(
            first.as_slice() >= links[at].separator.as_slice(),
            "a link buffer's keys must not sort below the link's separator"
        );
    }
    if at + 1 < links.len()
        && let Some(last) = &last
    {
        debug_assert!(
            last.as_slice() < links[at + 1].separator.as_slice(),
            "a link buffer's keys must sort below the next link's separator"
        );
    }
    Ok(())
}

/// The routing bounds of an index's children: the separators of every child
/// after the first, in child order. Child `at` covers `[sep(at), sep(at + 1))`
/// under the lower-bound convention, so the number of bounds at or below a key
/// is the child covering it, with a key below every bound clamping into child
/// 0, the same rule [`ArchivedIndex::route`] applies to stored nodes.
pub(crate) fn link_bounds<Key, Value>(
    children: &[Node<Key, Value>],
) -> Result<Vec<&[u8]>, DialogSearchTreeError> {
    children
        .iter()
        .skip(1)
        .map(|child| child.separator())
        .collect()
}

/// A leaf segment holding live key-value entries.
#[derive(Debug)]
pub struct TransientSegment<Key, Value> {
    /// The key-value entries stored in this segment. Private so every
    /// mutation flows through a method that keeps the cached total weight
    /// exact; readers borrow through [`TransientSegment::entries`].
    entries: Vec<SegmentEntry<Key, Value>>,
    /// The separator at this segment's left edge: the shortest byte string
    /// above everything left of the seam and at or below this segment's
    /// first key. Empty for the tree's global leftmost segment. This is the
    /// ground truth every index level above derives its separators from.
    pub separator: Separator,
    /// Cached sum of the entries' raw weights ([`Entry::raw_weight`]; the
    /// per-entry overhead is added from the manifest when read), `None` until
    /// first queried or after a wholesale mutation invalidated it. The edit
    /// path's frame-ceiling gate reads this once per edit; without the cache
    /// it re-summed the whole leaf on every membership-changing edit, which
    /// made batch commits quadratic in leaf size. The cached value must be
    /// exact whenever it is `Some`: an under-report would let a segment
    /// exceed the frame ceiling and change tree shape.
    weight: Option<usize>,
}

impl<Key, Value> TransientSegment<Key, Value> {
    /// Builds a segment from its entries and left-edge separator.
    pub fn new(entries: Vec<SegmentEntry<Key, Value>>, separator: impl Into<Separator>) -> Self {
        Self {
            entries,
            separator: separator.into(),
            weight: None,
        }
    }

    /// The key-value entries stored in this segment.
    pub fn entries(&self) -> &[SegmentEntry<Key, Value>] {
        &self.entries
    }

    /// Mutable access to the entries for wholesale edits (trims, pops).
    /// Invalidates the cached total weight; the targeted edit methods
    /// ([`upsert`](Self::upsert), [`delete`](Self::delete)) maintain it
    /// incrementally instead and should be preferred on hot paths.
    pub fn entries_mut(&mut self) -> &mut Vec<SegmentEntry<Key, Value>> {
        self.weight = None;
        &mut self.entries
    }

    /// Consumes the segment, returning its entries.
    pub fn into_entries(self) -> Vec<SegmentEntry<Key, Value>> {
        self.entries
    }

    /// Consumes the segment, returning its entries and separator.
    pub fn into_parts(self) -> (Vec<SegmentEntry<Key, Value>>, Separator) {
        (self.entries, self.separator)
    }

    /// Takes the entries out of the segment, leaving it empty.
    pub fn take_entries(&mut self) -> Vec<SegmentEntry<Key, Value>> {
        self.weight = None;
        std::mem::take(&mut self.entries)
    }
}

impl<Key, Value> TransientSegment<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
{
    /// The exact sum of the entries' weights under `manifest`
    /// ([`Entry::weight`]): the number the frame-ceiling gate compares
    /// against `Manifest::frame_ceiling`. The content part is computed once
    /// per segment and maintained incrementally by [`upsert`](Self::upsert)
    /// and [`delete`](Self::delete), so repeated edits into the same leaf
    /// pay O(1) here instead of O(entries).
    pub fn total_weight(&mut self, manifest: &Manifest) -> usize {
        let raw = match self.weight {
            Some(weight) => weight,
            None => {
                let weight = self.entries.iter().map(|entry| entry.raw_weight()).sum();
                self.weight = Some(weight);
                weight
            }
        };
        raw + self.entries.len() * manifest.entry_overhead()
    }

    /// Inserts or replaces the entry for `entry.key`, keeping the cached
    /// total weight exact: a replacement adjusts by the weight delta, an
    /// insert adds the entry's weight. An inserted entry brings the hash of
    /// its key along, if it was asked for already; a replacement keeps the
    /// hash the stored key has.
    pub fn upsert(&mut self, entry: impl Into<SegmentEntry<Key, Value>>) {
        let entry = entry.into();
        let place = self.place(&entry.key);
        self.put(place, entry);
    }

    /// Where the entry for `key` is, or else where it would go.
    pub fn place(&self, key: &Key) -> Result<usize, usize> {
        self.entries.binary_search_by(|e| e.key.cmp(key))
    }

    /// Whether one more entry makes the segment grow.
    pub fn is_full(&self) -> bool {
        self.entries.len() == self.entries.capacity()
    }

    /// Grows the segment for one more entry, and for up to `following` more
    /// that may land here in the same batch. It grows once, by as many as can
    /// still come and never by more than it holds, rather than to twice its
    /// size for the last entry of a batch.
    /// An entry nothing follows leaves the growing to [`put`](Self::put).
    pub fn make_room(&mut self, following: usize) {
        let most = self.entries.len().max(4);
        self.entries.reserve_exact((following + 1).min(most));
    }

    /// [`upsert`](Self::upsert) at the [`place`](Self::place) of its key.
    pub fn put(&mut self, place: Result<usize, usize>, entry: SegmentEntry<Key, Value>) {
        match place {
            Ok(at) => {
                if let Some(weight) = self.weight.as_mut() {
                    *weight = *weight + entry.raw_weight() - self.entries[at].raw_weight();
                }
                self.entries[at].set_value(entry.into_entry().value);
            }
            Err(at) => {
                if let Some(weight) = self.weight.as_mut() {
                    *weight += entry.raw_weight();
                }
                self.entries.insert(at, entry);
            }
        }
    }

    /// Removes the entry for `key` (a missing key is a no-op), keeping the
    /// cached total weight exact.
    pub fn delete(&mut self, key: &Key) {
        if let Ok(at) = self.entries.binary_search_by(|e| e.key.cmp(key)) {
            if let Some(weight) = self.weight.as_mut() {
                *weight -= self.entries[at].raw_weight();
            }
            self.entries.remove(at);
        }
    }
}

impl<Key, Value> TransientNode<Key, Value> {
    /// The separator at this node's left edge.
    ///
    /// A segment stores it; an index derives it from its first child (the
    /// seam at a node's left edge is its leftmost leaf's seam, so the same
    /// string propagates upward unchanged). Errors on an empty index, which
    /// violates the node invariant.
    ///
    /// Stored content only: a node's novelty is deliberately excluded, since
    /// a separator is both a routing key and a rank input, so letting a
    /// pending op move it would reshape the tree as a side effect of
    /// buffering.
    pub fn separator(&self) -> Result<&[u8], DialogSearchTreeError> {
        Ok(self.edge()?.as_slice())
    }

    /// The separator at this node's left edge as it is held, with the hash
    /// it keeps (see [`Node::edge`]).
    pub fn edge(&self) -> Result<&Separator, DialogSearchTreeError> {
        match self {
            TransientNode::Segment(segment) => Ok(&segment.separator),
            TransientNode::Index(index) => index
                .children
                .first()
                .ok_or_else(|| DialogSearchTreeError::Node("Index was unexpectedly empty".into()))?
                .edge(),
        }
    }
}

impl<Key, Value> TransientNode<Key, Value> {
    /// Interprets this node as an index, erroring if it is a segment. Mirrors
    /// [`PersistentNode::as_index`](crate::PersistentNode::as_index).
    pub fn as_index(&self) -> Result<&TransientIndex<Key, Value>, DialogSearchTreeError> {
        match self {
            TransientNode::Index(index) => Ok(index),
            TransientNode::Segment(_) => Err(DialogSearchTreeError::Node(
                "Attempted to interpret a segment node as an index node".into(),
            )),
        }
    }

    /// Interprets this node as an index for mutation, erroring if it is a
    /// segment.
    pub fn as_index_mut(
        &mut self,
    ) -> Result<&mut TransientIndex<Key, Value>, DialogSearchTreeError> {
        match self {
            TransientNode::Index(index) => Ok(index),
            TransientNode::Segment(_) => Err(DialogSearchTreeError::Node(
                "Attempted to interpret a segment node as an index node".into(),
            )),
        }
    }

    /// Interprets this node as a segment, erroring if it is an index. Mirrors
    /// [`PersistentNode::as_segment`](crate::PersistentNode::as_segment).
    pub fn as_segment(&self) -> Result<&TransientSegment<Key, Value>, DialogSearchTreeError> {
        match self {
            TransientNode::Segment(segment) => Ok(segment),
            TransientNode::Index(_) => Err(DialogSearchTreeError::Node(
                "Attempted to interpret an index node as a segment node".into(),
            )),
        }
    }

    /// Interprets this node as a segment for mutation, erroring if it is an
    /// index.
    pub fn as_segment_mut(
        &mut self,
    ) -> Result<&mut TransientSegment<Key, Value>, DialogSearchTreeError> {
        match self {
            TransientNode::Segment(segment) => Ok(segment),
            TransientNode::Index(_) => Err(DialogSearchTreeError::Node(
                "Attempted to interpret an index node as a segment node".into(),
            )),
        }
    }

    /// Returns a mutable reference to this index node's child at `at`, already
    /// lifted to transient form.
    ///
    /// Errors if this node is a segment, the index is out of range, or the child
    /// is still a [`Node::Persistent`] reference (it should have been lifted by
    /// the descent that reached it).
    pub fn child_mut(
        &mut self,
        at: usize,
    ) -> Result<&mut TransientNode<Key, Value>, DialogSearchTreeError> {
        match self.as_index_mut()?.children.get_mut(at) {
            Some(Node::Transient(child)) => Ok(child),
            Some(Node::Persistent(_)) => Err(DialogSearchTreeError::Node(
                "Re-shape path descended into a node that was not lifted".into(),
            )),
            None => Err(DialogSearchTreeError::Node(
                "Re-shape path child index out of range".into(),
            )),
        }
    }
}

impl<Key, Value> TransientNode<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// Opens an index [`PersistentNode`] one level into a [`TransientIndex`].
    ///
    /// The index's links become children, each held as a [`Node::Persistent`]
    /// reference (the grandchildren stay serialized and shared until an edit
    /// reaches them). Only one level is opened; deeper nodes are opened lazily
    /// as edits descend. A segment node is opened directly into a
    /// [`TransientSegment`] by the caller from its decoded entries.
    pub fn open_index(
        node: &PersistentNode<Key, Value>,
    ) -> Result<TransientIndex<Key, Value>, DialogSearchTreeError> {
        let index = node.as_index()?;
        // Every link keeps its separator's hash in the stored index's own
        // cells, as an opened leaf's entries do theirs.
        let hashes = node.hashes();
        let children = index
            .links()?
            .into_iter()
            .enumerate()
            .map(|(at, mut link)| {
                link.separator = link.separator.stored(&hashes, at);
                Node::Persistent(link)
            })
            .collect::<Vec<Node<Key, Value>>>();
        // Carry the node's novelty across to the transient form so a flush or
        // canonicalize can act on it. The stored form is already grouped per
        // child link, and the grouping survives verbatim: every buffer stays
        // sealed (its encoded bytes bulk-copied, nothing decoded) until a
        // write touches its link, so an untouched buffer costs no decode here
        // and no re-encode at the next persist.
        let novelty = Novelty::open::<Key>(index)?;
        Ok(TransientIndex { children, novelty })
    }
}

impl<Key, Value> TransientNode<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// Opens a [`PersistentNode`] one level into its editable
    /// [`TransientNode`] form: an index becomes a [`TransientIndex`] whose
    /// children stay [`Node::Persistent`] references (their links carry their
    /// separators), and a segment becomes a [`TransientSegment`] with its
    /// entries decoded to owned form. Deeper nodes are opened lazily as edits
    /// descend.
    ///
    /// `separator` is the seam at the opened node's left edge, taken from the
    /// link the caller followed to reach it (the empty separator for a root).
    /// A segment stores it; an index needs none of its own, since its
    /// separator is derived from its first child.
    pub fn open(
        node: &PersistentNode<Key, Value>,
        separator: impl Into<Separator>,
    ) -> Result<Self, DialogSearchTreeError> {
        match node.body() {
            NodeBody::Index(_) => Ok(TransientNode::Index(TransientNode::open_index(node)?)),
            NodeBody::Segment(segment) => {
                let mut entries = Vec::with_capacity(segment.len());
                let mut keys = segment.keys::<Key>()?;
                // Every entry keeps its key's hash in the stored leaf's own
                // cells, so what one opening of this leaf computes the next
                // finds, for as long as the node is held.
                let hashes = node.hashes();
                while let Some((at, key)) = keys.next_key()? {
                    entries.push(SegmentEntry::opened(
                        Key::try_from_bytes(key)?,
                        into_owned(segment.value_at(at)?)?,
                        LazyHash::stored(&hashes, at),
                    ));
                }
                Ok(TransientNode::Segment(TransientSegment::new(
                    entries, separator,
                )))
            }
        }
    }
}

impl<Key, Value> TransientNode<Key, Value>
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
    /// Serializes this transient node into a [`PersistentNode`] bottom-up,
    /// recording every newly created node in `delta` by hash.
    ///
    /// For a segment, the entries are encoded directly. For an index, each
    /// child is resolved to a [`Link`] first (a [`Node::Transient`] child
    /// recurses and serializes; a [`Node::Persistent`] child already is a
    /// link), and the node's novelty, already grouped per child link at
    /// enqueue time, is embedded buffer by buffer: a sealed buffer's stored
    /// encoding is reused verbatim, and only the links a write touched are
    /// freshly encoded with the segment codec. This makes no shape decisions:
    /// the children, novelty, and entries are encoded exactly as the edits
    /// left them.
    ///
    /// Every node sealed goes into `delta` carrying the hashes its entries
    /// (or links) already had ([`PersistentNode::adopt_hashes`]): it is the
    /// node the next edit of this tree opens, once the environment has
    /// written and kept it, and a node that had to hash every key again
    /// before it could be regrouped would pay that work twice.
    pub fn persist(
        self,
        delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
        manifest: &Manifest,
    ) -> Result<PersistentNode<Key, Value>, DialogSearchTreeError> {
        // Measurement-only (uncommitted, env-gated): classify the node being
        // sealed so a duplicate store downstream can be attributed to a kind.
        let audit_kind = if dialog_storage::dup_audit::enabled() {
            Some(match &self {
                TransientNode::Segment(_) => "segment",
                TransientNode::Index(index) if index.novelty.is_empty() => "index-quiet",
                TransientNode::Index(_) => "index-buffered",
            })
        } else {
            None
        };
        let (body, hashes) = match self {
            TransientNode::Segment(segment) => {
                let hashes = segment
                    .entries
                    .iter()
                    .map(SegmentEntry::known_hash)
                    .collect();
                let body =
                    PersistentNodeBody::segment_from_entries(segment.entries, manifest.clone())?;
                (body, hashes)
            }
            TransientNode::Index(TransientIndex { children, novelty }) => {
                let links = children
                    .into_iter()
                    .map(|child| child.into_link(delta, manifest))
                    .collect::<Result<Vec<Link>, DialogSearchTreeError>>()?;
                let hashes = links
                    .iter()
                    .map(|link| link.separator.known_hash())
                    .collect();
                let buffers = novelty.into_buffers::<Key>(&links)?;
                let body =
                    PersistentNodeBody::index_from_buffers(links, buffers, manifest.clone())?;
                (body, hashes)
            }
        };

        let node = PersistentNode::try_from(&body)?;
        crate::distribution::audit::node(node.buffer()?.as_ref().len());
        if let Some(kind) = audit_kind {
            dialog_storage::dup_audit::note_seal(node.hash().as_bytes(), kind);
        }
        node.adopt_hashes(hashes);
        delta.add(node.hash().clone(), node.clone());
        Ok(node)
    }

    /// Serializes this transient node into a [`PersistentNode`] WITHOUT
    /// consuming it, so the live spine survives the persist and the next
    /// write appends to it instead of re-opening the frame from bytes.
    ///
    /// Semantically identical to [`persist`](Self::persist) — same codec,
    /// same bytes, same hash — with two retention rules: transient CHILDREN
    /// are persisted and collapsed back to [`Node::Persistent`] links
    /// (children are touched only by amortized cascades, so keeping them
    /// live would re-encode untouched frames on every subsequent persist),
    /// and open novelty buffers are re-sealed in place with the encoding
    /// they just produced (see [`Novelty::persist_buffers`]), so only links a
    /// later write touches pay a fresh encode next time.
    pub fn persist_mut(
        &mut self,
        delta: &mut Delta<Blake3Hash, PersistentNode<Key, Value>>,
        manifest: &Manifest,
    ) -> Result<PersistentNode<Key, Value>, DialogSearchTreeError> {
        let audit_kind = if dialog_storage::dup_audit::enabled() {
            Some(match &self {
                TransientNode::Segment(_) => "segment",
                TransientNode::Index(index) if index.novelty.is_empty() => "index-quiet",
                TransientNode::Index(_) => "index-buffered",
            })
        } else {
            None
        };
        let (body, hashes) = match self {
            TransientNode::Segment(segment) => {
                let hashes = segment
                    .entries()
                    .iter()
                    .map(SegmentEntry::known_hash)
                    .collect();
                let entries: Vec<Entry<Key, Value>> = segment
                    .entries()
                    .iter()
                    .map(|entry| Entry::clone(entry))
                    .collect();
                let body = PersistentNodeBody::segment_from_entries(entries, manifest.clone())?;
                (body, hashes)
            }
            TransientNode::Index(TransientIndex { children, novelty }) => {
                // Collapse any live (cascade-touched) child back to its
                // persisted link; an untouched persistent child passes
                // through with no re-encode, exactly as in `persist`.
                for child in children.iter_mut() {
                    if matches!(child, Node::Transient(_)) {
                        let lifted = std::mem::replace(
                            child,
                            Node::Transient(TransientNode::Segment(TransientSegment::new(
                                Vec::new(),
                                Vec::new(),
                            ))),
                        );
                        *child = Node::Persistent(lifted.into_link(delta, manifest)?);
                    }
                }
                let links = children
                    .iter()
                    .map(|child| match child {
                        Node::Persistent(link) => Ok(link.clone()),
                        Node::Transient(_) => Err(DialogSearchTreeError::Node(
                            "A transient child survived link collapse".into(),
                        )),
                    })
                    .collect::<Result<Vec<Link>, DialogSearchTreeError>>()?;
                let hashes = links
                    .iter()
                    .map(|link| link.separator.known_hash())
                    .collect();
                let buffers = novelty.persist_buffers::<Key>(&links)?;
                let body =
                    PersistentNodeBody::index_from_buffers(links, buffers, manifest.clone())?;
                (body, hashes)
            }
        };

        let node = PersistentNode::try_from(&body)?;
        crate::distribution::audit::node(node.buffer()?.as_ref().len());
        if let Some(kind) = audit_kind {
            dialog_storage::dup_audit::note_seal(node.hash().as_bytes(), kind);
        }
        node.adopt_hashes(hashes);
        delta.add(node.hash().clone(), node.clone());
        Ok(node)
    }
}

impl<Key, Value> TransientSegment<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
{
    /// Returns the upper bound key of this segment, the key of its last entry.
    ///
    /// Errors if the segment is empty, which violates the node invariant.
    pub fn upper_bound(&self) -> Result<&Key, DialogSearchTreeError> {
        self.entries
            .last()
            .map(|entry| &entry.key)
            .ok_or_else(|| DialogSearchTreeError::Node("Segment was unexpectedly empty".into()))
    }
}

/// Regroups an ordered list of child nodes into index nodes by the canonical
/// cut rule for the given `level` (its threshold is `BOTTOM_RANK + level`).
///
/// Each child is ranked by the seam coin over its separator; a child whose
/// rank exceeds the threshold starts a new group (the cut falls on the seam
/// at the child's left edge). Because a node's separator equals its leftmost
/// leaf seam's separator, the same string is ranked at every level a seam
/// punches through, which is the rank recursion fed separator strings instead
/// of full keys. Returns one [`Node::Transient`] index per group; each
/// group's own separator is derived from its first child, so regrouping
/// never recomputes a separator.
pub(crate) fn regroup_children<Key, Value, D>(
    children: Vec<Node<Key, Value>>,
    level: Rank,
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
    regroup_children_reusing::<Key, Value, D>(children, level, manifest, &[])
}

/// The provenance of one untouched index piece inside a widened frame regroup:
/// the child-index range it contributed to the merged frame and the stored
/// link it came from. When the regroup reproduces exactly that range as a
/// group (and derives the same separator), the piece's persistent link is
/// passed through verbatim — no re-encode, no re-hash, no re-store of a
/// byte-identical index block, and no delta entry.
///
/// This is the index-level twin of [`PieceOrigin`]: the frame ceiling force-
/// splits an over-ceiling INDEX frame by re-grouping the whole widened frame,
/// and the widening (`merge_forced_index_runs`) concatenates every piece's
/// children before the regroup re-cuts them. Most pieces come back
/// boundary-and-child-identical; without provenance each was rebuilt into a
/// fresh transient index and re-stored as a byte-identical block. Provenance
/// is the only sound signal here — store identity is not observable at persist
/// time.
///
/// Only QUIET pieces (empty sealed novelty) are eligible: the widening drains
/// every piece's buffer and re-routes it over the merged children, so a piece
/// that carried ops no longer owns them and its original link would double-
/// count. In the canonical edit path every lifted index node is quiet, so this
/// covers the whole force-split frame; a buffered piece simply rebuilds as
/// before.
#[derive(Clone, Debug)]
pub(crate) struct IndexPieceOrigin {
    /// First child index (inclusive) this piece contributed to the merged frame.
    pub start: usize,
    /// One past the last child index this piece contributed.
    pub end: usize,
    /// The stored link the piece was opened from.
    pub link: Link,
}

/// [`regroup_children`] with piece provenance: any produced group that exactly
/// reproduces an untouched origin piece — same child range, same derived
/// separator — is emitted as its original persistent link instead of a fresh
/// transient index. See [`IndexPieceOrigin`].
pub(crate) fn regroup_children_reusing<Key, Value, D>(
    children: Vec<Node<Key, Value>>,
    level: Rank,
    manifest: &Manifest,
    origins: &[IndexPieceOrigin],
) -> Result<Vec<Node<Key, Value>>, DialogSearchTreeError>
where
    Key: self::Key,
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
        Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
    >,
    D: Distribution,
{
    let threshold = BOTTOM_RANK + level;

    // Coin pass: a child whose seam rank exceeds the level threshold starts
    // a new group. Decisions are collected first so the ceiling overlay can
    // see the whole frame structure before any child moves.
    let mut cut_before = vec![false; children.len()];
    for (at, child) in children.iter().enumerate() {
        cut_before[at] = at > 0 && D::seam_rank(child.edge()?.hashed(), manifest) > threshold;
    }

    // The index-level frame ceiling: under byte pacing, a frame (the run of
    // children between this level's coin cuts) whose summed link weight
    // exceeds the ceiling is force-split at elected seams, exactly like the
    // leaf machinery — bounding the seam ladder's own exponential tail (a
    // root that drew no cuts would otherwise accumulate every link).
    //
    // Unlike leaf anchors, index anchors need NO stored mark: whether a
    // stored seam is a coin cut is a pure function of its separator (the
    // ladder), so a forced seam self-identifies as "split here, but the
    // ladder says no cut" and can never be promoted at the next level —
    // quietness and piece contiguity are derived, and any later regroup of
    // the parent's children (always a whole-frame window, since frames stay
    // contiguous under one parent) re-derives the same anchors.
    if manifest.max_segment > 0 && manifest.frame_ceiling() > 0 {
        let ceiling = manifest.frame_ceiling();
        let mut weights = Vec::with_capacity(children.len());
        for child in &children {
            weights.push(cap::link_weight(child.separator()?, manifest));
        }
        let mut separators: Vec<Hashed<'_>> = Vec::with_capacity(children.len());
        for child in &children {
            separators.push(child.edge()?.hashed());
        }
        let mut start = 0usize;
        for end in 0..children.len() {
            let closes_frame = end + 1 == children.len() || cut_before[end + 1];
            if !closes_frame {
                continue;
            }
            if end > start {
                for cut in cap::index_frame_cut_positions(
                    &separators[start..=end],
                    &weights[start..=end],
                    ceiling,
                    manifest,
                ) {
                    cut_before[start + cut] = true;
                }
            }
            start = end + 1;
        }
    }

    let mut groups: Vec<Node<Key, Value>> = vec![];
    let mut pending: Vec<Node<Key, Value>> = vec![];

    let origin_for = |start: usize, end: usize| -> Option<&Link> {
        origins
            .iter()
            .find(|origin| origin.start == start && origin.end == end)
            .map(|origin| &origin.link)
    };
    // A group that exactly reproduces an untouched origin piece — same child
    // range and same derived separator (the first child's) — passes the
    // original link straight through: `into_link` hands it on with no encode,
    // no hash, and no delta entry. Otherwise a fresh canonical index node is
    // built; its novelty starts empty (a regrouped node is fresh, and a flush
    // is what moves buffered ops downward).
    let mut seal = |start: usize, end: usize, pending: Vec<Node<Key, Value>>| {
        if let Some(link) = origin_for(start, end)
            && pending
                .first()
                .and_then(|child| child.separator().ok())
                .is_some_and(|separator| separator == link.separator.as_slice())
        {
            groups.push(Node::Persistent(link.clone()));
            return;
        }
        groups.push(
            TransientNode::Index(TransientIndex {
                children: pending,
                novelty: Novelty::new(),
            })
            .into(),
        );
    };

    let mut group_start = 0usize;
    for (at, child) in children.into_iter().enumerate() {
        if cut_before[at] && !pending.is_empty() {
            seal(group_start, at, std::mem::take(&mut pending));
            group_start = at;
        }
        pending.push(child);
    }

    if !pending.is_empty() {
        let end = group_start + pending.len();
        seal(group_start, end, pending);
    }

    Ok(groups)
}

/// Regroups an ordered list of entries into leaf segments by the canonical cut
/// rule at level 0 (threshold [`BOTTOM_RANK`]): a segment ends at an entry
/// whose leaf-coin rank exceeds the threshold AND whose seam to the successor
/// entry survives the veto ([`Distribution::vetoes`]) — a vetoed seam keeps
/// the two keys in one segment at every level. Which leaf coin flips is the
/// manifest's choice (`max_segment`: zero keeps the entry-counted geometric
/// coin, non-zero paces cuts by entry weight; see
/// [`weight_paced_rank`](crate::distribution::weight_paced_rank)) — either
/// way the coin decision is per key. A non-zero `max_segment` additionally
/// arms the backstop: a fully vetoed stretch whose weight exceeds the
/// target — the one shape no coin is allowed to cut — is force-split at
/// rendezvous anchors ([`cap::forced_cut_positions`]), so the caller must
/// hand this whole stretches (the edit path widens its window across the
/// self-identifying forced seams; see `merge_vetoed_stretch` in the
/// transient tree).
///
/// The window's last entry proposes no cut: its seam partner (the tree-wide
/// successor key) lies beyond the window, and that seam's status cannot have
/// drifted — a seam's separator is invariant under every edit that keeps
/// both partner keys (the edit-stability note on [`Distribution::vetoes`]),
/// and the edits that remove a partner (boundary deletes, orphan appends)
/// widen their window across the seam before regrouping.
///
/// `floor` is the separator at the left edge of the run (the edited
/// segment's previous separator). The first produced segment re-derives its
/// separator from its (possibly changed) first key against that floor; every
/// interior seam is fresh, with both adjacent keys in hand, so its separator
/// is computed directly. Returns one [`Node::Transient`] segment per group;
/// an empty entry list produces no groups (the caller propagates the removal,
/// and with it the floor, per the boundary-delete paths).
/// The provenance of one untouched piece inside a widened regroup window:
/// the entry range it contributed to the merged window and the stored link
/// it came from. When the regroup reproduces exactly that range as a group
/// (and derives the same separator), the piece's persistent link is passed
/// through verbatim — no re-encode, no re-hash, no re-store of a
/// byte-identical block. Provenance is the only sound signal here: store
/// identity is not observable at persist time.
#[derive(Clone, Debug)]
pub(crate) struct PieceOrigin {
    /// First entry index (inclusive) this piece contributed.
    pub start: usize,
    /// One past the last entry index this piece contributed.
    pub end: usize,
    /// The stored link the piece was opened from.
    pub link: Link,
}

pub(crate) fn regroup_entries<Key, Value, D>(
    entries: Vec<SegmentEntry<Key, Value>>,
    floor: Vec<u8>,
    manifest: &Manifest,
) -> Vec<Node<Key, Value>>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    regroup_entries_reusing::<Key, Value, D>(entries, floor, manifest, &[])
}

/// The regroup's complete cut-decision pipeline over a key sequence: the
/// pair-aware coin pass (veto, bank), the vetoed-stretch
/// backstop, and the frame ceiling, in that order. Returns
/// `(cut_after, forced_start)`: `cut_after[i]` cuts after key `i`, and
/// `forced_start[i]` marks key `i` as opening a group whose stored
/// separator takes the long forced form.
///
/// Factored out of [`regroup_entries_reusing`] so the edit path's
/// forced-run quiet check evaluates EXACTLY the decisions the regroup
/// would make — the two must never drift, or the check would skip
/// widenings whose outcome differs from its prediction. `weights` must be
/// per-entry [`Entry::weight`] values when `manifest.max_segment` is
/// non-zero, and may be empty otherwise (the entry-counted coin reads no
/// weights).
pub(crate) fn cut_plan<D>(
    keys: &[Hashed<'_>],
    weights: &[usize],
    manifest: &Manifest,
) -> (Vec<bool>, Vec<bool>)
where
    D: Distribution,
{
    let count = keys.len();
    let mut vetoed = vec![false; count.saturating_sub(1)];
    let mut cut_after = vec![false; count];
    let mut bank = 0usize;
    for at in 0..count.saturating_sub(1) {
        let key = keys[at];
        vetoed[at] = D::vetoes(key.bytes(), keys[at + 1].bytes(), manifest);
        if vetoed[at] {
            // The coin is skipped entirely for vetoed seams: the veto
            // overrides whatever it would say, and the weight moves into
            // the bank instead.
            if manifest.max_segment > 0 {
                bank += weights[at];
            }
        } else {
            let weight = if manifest.max_segment == 0 {
                0
            } else {
                bank + weights[at]
            };
            cut_after[at] = D::leaf_cut(key, weight, manifest);
            bank = 0;
        }
    }

    // The frame partition is the COIN's verdicts alone, snapshotted before
    // any forced overlay: forced cuts (either backstop) never feed back
    // into frame definition, so there is no cascade.
    let coin_cut = cut_after.clone();

    // The stretch backstop: a maximal stretch of vetoed seams is uncuttable
    // by any coin, so when its summed entry weight exceeds `max_segment` it
    // is force-split at the anchors `cap::forced_cut_positions` chooses. A
    // group starting at a forced anchor carries the long-form forced
    // separator (`cap::forced_seam_separator`), which keeps the seam out
    // of every index level (the seam coin's length guard) and marks the
    // pieces as one run in stored form, so an edit can rejoin them.
    // Stretch extents never cross the window: a vetoed seam exists in
    // stored form only as a forced seam, and the edit path widens its
    // window across those before regrouping.
    let mut forced_start = vec![false; count];
    if manifest.max_segment > 0 {
        let mut at = 0usize;
        while at < vetoed.len() {
            if !vetoed[at] {
                at += 1;
                continue;
            }
            let start = at;
            while at < vetoed.len() && vetoed[at] {
                at += 1;
            }
            // The stretch covers keys `start..=at` (the last vetoed seam
            // joins keys `at - 1` and `at`).
            for cut in cap::forced_cut_positions(&keys[start..=at], &weights[start..=at], manifest)
            {
                cut_after[start + cut - 1] = true;
                forced_start[start + cut] = true;
            }
        }
    }

    // The frame ceiling: a frame (the entries between coin-decided cuts)
    // over `frame_ceiling_factor * max_segment` is force-split at accepted
    // seams (`cap::frame_cut_positions`), bounding the weight coin's
    // natural exponential tail. Same stored form and same window contract
    // as the stretch backstop: forced seams are self-identifying and the
    // edit path widens across them, so a frame is always regrouped whole.
    if manifest.frame_ceiling() > 0 {
        let mut start = 0usize;
        for end in 0..count {
            let closes_frame = coin_cut[end] || end + 1 == count;
            if !closes_frame {
                continue;
            }
            if end > start {
                let seams = &vetoed[start..end];
                for cut in cap::frame_cut_positions(
                    &keys[start..=end],
                    &weights[start..=end],
                    seams,
                    manifest,
                ) {
                    cut_after[start + cut - 1] = true;
                    forced_start[start + cut] = true;
                }
            }
            start = end + 1;
        }
    }

    (cut_after, forced_start)
}

/// [`regroup_entries`] with piece provenance: any group that exactly
/// reproduces an untouched origin piece — same entry range, same derived
/// separator — is emitted as its original persistent link instead of a
/// fresh transient segment. See [`PieceOrigin`].
pub(crate) fn regroup_entries_reusing<Key, Value, D>(
    entries: Vec<SegmentEntry<Key, Value>>,
    floor: Vec<u8>,
    manifest: &Manifest,
    origins: &[PieceOrigin],
) -> Vec<Node<Key, Value>>
where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    let mut groups: Vec<Node<Key, Value>> = vec![];
    let mut pending: Vec<SegmentEntry<Key, Value>>;
    // The last key of the previously sealed group; None while sealing the
    // first group, whose separator comes from the floor instead.
    let mut previous_last: Option<Key> = None;

    // Pair-aware cuts, decided before the entries move: the coin proposes a
    // boundary after an entry, and the veto rejects the proposal when the
    // seam to the successor cannot be told apart within the separator
    // bound. Both partner keys are needed, so the decisions are computed
    // over the borrowed list first. The veto verdicts are kept: they
    // delimit the stretches the backstop below scans.
    //
    // The weight bank rides the same walk: a vetoed seam banks its left
    // key's weight (no cut is possible there), and every ACCEPTED seam
    // spends the bank into its cut decision and resets it — reset on every
    // accepted seam, cut or no cut, so the bank is "weight since the last
    // accepted seam" (a structural property of the key sequence) and never
    // "weight since the last cut" (which would cascade decisions off coin
    // outcomes and break convergence). See `Distribution::leaf_cut`.
    let count = entries.len();
    // Every pacing decision below meters entries by their full weight (key
    // bytes plus the value's payload weight), computed once per window.
    let weights: Vec<usize> = if manifest.max_segment == 0 {
        Vec::new()
    } else {
        entries.iter().map(|entry| entry.weight(manifest)).collect()
    };
    let keys: Vec<Hashed<'_>> = entries.iter().map(SegmentEntry::hashed).collect();
    let (cut_after, forced_start) = cut_plan::<D>(&keys, &weights, manifest);
    drop(keys);

    let origin_for = |start: usize, end: usize| -> Option<&Link> {
        origins
            .iter()
            .find(|origin| origin.start == start && origin.end == end)
            .map(|origin| &origin.link)
    };
    // The per-entry weights are already in hand, so each sealed group's
    // exact total rides into the segment's weight cache: a freshly
    // regrouped leaf then answers the edit path's frame-ceiling gate
    // without re-summing its entries.
    // The cache holds the raw part (see `TransientSegment::weight`), so the
    // per-entry overhead the metered weights carry comes back off.
    let group_weight = |start: usize, end: usize| -> Option<usize> {
        (manifest.max_segment > 0).then(|| {
            weights[start..end].iter().sum::<usize>() - (end - start) * manifest.entry_overhead()
        })
    };
    // Each group moves out of the entries in one step, sized to the group
    // (`take` over the vector's iterator has an exact length): a group
    // grown entry by entry was reallocated, and copied, as it filled.
    let ends = cut_after
        .iter()
        .enumerate()
        .filter_map(|(at, cut)| cut.then_some(at + 1));
    let mut rest = entries.into_iter();
    let mut group_start = 0usize;
    for end in ends {
        pending = rest.by_ref().take(end - group_start).collect();
        seal::<Key, Value, D>(
            &mut pending,
            &mut previous_last,
            &mut groups,
            &floor,
            forced_start[group_start],
            manifest,
            origin_for(group_start, end),
            group_weight(group_start, end),
        );
        group_start = end;
    }

    if group_start < count {
        pending = rest.collect();
        seal::<Key, Value, D>(
            &mut pending,
            &mut previous_last,
            &mut groups,
            &floor,
            forced_start[group_start],
            manifest,
            origin_for(group_start, count),
            group_weight(group_start, count),
        );
    }

    groups
}

/// Seals one group of entries into a segment, deriving its left-edge
/// separator: from the floor for the very first group of a regroup, the
/// long forced form when the group starts at a backstop anchor, and the
/// canonical shortest-distinguishing prefix against the previous group's
/// last key everywhere else.
///
/// `weight`, when given, must be the exact sum of the group's entry weights
/// (the caller sums the same per-entry weights its cut decisions read); it
/// seeds the sealed segment's weight cache.
#[allow(clippy::too_many_arguments)]
fn seal<Key, Value, D>(
    pending: &mut Vec<SegmentEntry<Key, Value>>,
    previous_last: &mut Option<Key>,
    groups: &mut Vec<Node<Key, Value>>,
    floor: &[u8],
    forced: bool,
    manifest: &Manifest,
    origin: Option<&Link>,
    weight: Option<usize>,
) where
    Key: self::Key,
    Value: self::Value,
    D: Distribution,
{
    let entries = std::mem::take(pending);
    let first = entries
        .first()
        .expect("groups are sealed only when non-empty")
        .key
        .clone();
    let last = entries
        .last()
        .expect("groups are sealed only when non-empty")
        .key
        .clone();
    let separator = match previous_last.as_ref() {
        // A window-start floor that is itself a forced mark (longer than
        // the separator bound) is preserved verbatim: it is a valid
        // separator for any minimum the window can hold (routing keeps
        // `min >= floor`), and re-deriving through `reseparate` would
        // collapse it to the short natural prefix — stripping the
        // self-identifying mark that lets an edit rejoin the force-split
        // run. Reachable when a non-membership edit (a value update)
        // re-shapes a forced piece locally, which the widening does not
        // intercept.
        None if floor.len() > manifest.max_separator as usize => floor.to_vec(),
        None => D::reseparate(first.as_ref(), floor),
        Some(previous) if forced => {
            cap::forced_seam_separator(previous.as_ref(), first.as_ref(), manifest)
        }
        Some(previous) => D::separator(previous.as_ref(), first.as_ref()),
    };
    let separator = Separator::from(separator);
    *previous_last = Some(last);
    // A group that reproduces an untouched origin piece byte-for-byte —
    // same entries (the exact-range match) and same separator — passes the
    // original link through: `into_link` will hand it on with no encode,
    // no hash, and no delta entry.
    if let Some(link) = origin
        && link.separator == separator
    {
        groups.push(Node::Persistent(link.clone()));
        return;
    }
    #[cfg(test)]
    if let Some(weight) = weight {
        debug_assert_eq!(
            weight,
            entries
                .iter()
                .map(|entry| entry.raw_weight())
                .sum::<usize>(),
            "a sealed group's cached weight must equal the sum of its entry raw weights"
        );
    }
    groups.push(
        TransientNode::Segment(TransientSegment {
            entries,
            separator,
            weight,
        })
        .into(),
    );
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use anyhow::Result;
    use dialog_common::Blake3Hash;

    use super::{BOTTOM_RANK, regroup_entries};
    use crate::{Entry, Geometric, Manifest, Rank, SegmentEntry, distribution};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// The geometric rank of a `u32` key, hashed the same way the tree hashes it.
    fn rank_of(key: u32) -> Rank {
        distribution::geometric::rank(
            &Blake3Hash::hash(&key.to_le_bytes()),
            &crate::Manifest::default(),
        )
    }

    /// One regrouped leaf segment's worth of entries.
    type Segment = Vec<SegmentEntry<[u8; 4], Vec<u8>>>;

    /// Regroups `keys` (as little-endian `[u8; 4]` entries) into leaf segments
    /// with the geometric distribution, returning each segment's entries.
    fn segments_of(keys: &[u32]) -> Result<Vec<Segment>> {
        let entries: Vec<SegmentEntry<[u8; 4], Vec<u8>>> = keys
            .iter()
            .map(|&i| Entry::new(i.to_le_bytes(), vec![i as u8]).into())
            .collect();

        // Byte pacing off: this pins the pure geometric coin's segment cuts,
        // independent of the shipped `max_segment` default (which would pack
        // these tiny entries into one segment and hide the boundaries).
        let manifest = Manifest {
            max_segment: 0,
            frame_ceiling_factor: 0,
            ..Manifest::default()
        };
        regroup_entries::<[u8; 4], Vec<u8>, Geometric>(entries, Vec::new(), &manifest)
            .into_iter()
            .map(|node| Ok(node.into_transient()?.as_segment()?.entries.clone()))
            .collect()
    }

    /// Regrouping cuts a new segment exactly at every boundary entry (rank above
    /// the leaf threshold): each segment but the last ends on a boundary, and no
    /// boundary sits in a segment's interior. A trailing run with no terminating
    /// boundary forms the final open segment.
    #[dialog_common::test]
    async fn it_partitions_entries_at_rank_boundaries() -> Result<()> {
        let keys: Vec<u32> = (0..1000).collect();
        let boundary_count = keys.iter().filter(|&&k| rank_of(k) > BOTTOM_RANK).count();
        assert!(boundary_count > 0, "need at least one boundary in 0..1000");

        // The entries are byte-lexicographically ordered, the order regrouping
        // cuts in, so derive the expected count over the same order.
        let mut sorted = keys.clone();
        sorted.sort_by_key(|k| k.to_le_bytes());
        let last_is_boundary = sorted
            .last()
            .map(|&k| rank_of(k) > BOTTOM_RANK)
            .unwrap_or(false);

        let segments = segments_of(&sorted)?;

        // One segment per boundary, plus a trailing open segment unless the very
        // last entry is itself a boundary.
        let expected = if last_is_boundary {
            boundary_count
        } else {
            boundary_count + 1
        };
        assert_eq!(segments.len(), expected, "wrong number of segments");

        for (i, segment) in segments.iter().enumerate() {
            // Every segment ends on a boundary except the trailing open segment,
            // which exists only when the last entry overall is not a boundary.
            let is_trailing_open = i == segments.len() - 1 && !last_is_boundary;
            for (j, entry) in segment.iter().enumerate() {
                let at_end = j == segment.len() - 1;
                let key = u32::from_le_bytes(entry.key);
                if at_end && !is_trailing_open {
                    assert!(
                        rank_of(key) > BOTTOM_RANK,
                        "segment {i} must end on a boundary, key {key} has rank {}",
                        rank_of(key)
                    );
                } else {
                    assert!(
                        rank_of(key) <= BOTTOM_RANK,
                        "interior key {key} of segment {i} must not be a boundary"
                    );
                }
            }
        }

        Ok(())
    }

    /// Regrouping preserves key order: entries are sorted within every segment,
    /// and segments are in ascending, non-overlapping key order.
    #[dialog_common::test]
    async fn it_preserves_entry_order_within_and_across_segments() -> Result<()> {
        let mut keys: Vec<u32> = (0..500).collect();
        keys.sort_by_key(|k| k.to_le_bytes());

        let segments = segments_of(&keys)?;

        let mut prev_upper: Option<[u8; 4]> = None;
        for segment in &segments {
            for pair in segment.windows(2) {
                assert!(
                    pair[0].key < pair[1].key,
                    "entries within a segment must be sorted"
                );
            }
            if let (Some(prev), Some(first)) = (prev_upper, segment.first()) {
                assert!(prev < first.key, "segments must be in ascending key order");
            }
            if let Some(last) = segment.last() {
                prev_upper = Some(last.key);
            }
        }

        Ok(())
    }

    /// Regrouping conserves entries: the segments together hold exactly the input
    /// entries, none dropped or duplicated.
    #[dialog_common::test]
    async fn it_preserves_total_entry_count_across_segments() -> Result<()> {
        let n = 1000u32;
        let keys: Vec<u32> = (0..n).collect();

        let segments = segments_of(&keys)?;
        let total: usize = segments.iter().map(|segment| segment.len()).sum();

        assert_eq!(
            total, n as usize,
            "every entry must land in exactly one segment"
        );

        Ok(())
    }
}

#[cfg(test)]
mod kept_hash_tests {
    #![allow(unexpected_cfgs)]

    use std::sync::Arc;

    use anyhow::Result;
    use dialog_common::Blake3Hash;

    use super::{Novelty, TransientIndex, TransientNode, TransientSegment};
    use crate::distribution::summary::PieceSummary;
    use crate::{
        Delta, Entry, Geometric, Hashed, Manifest, Node, NodeCache, PersistentNode, SegmentEntry,
    };

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    type Leaf = PersistentNode<[u8; 4], Vec<u8>>;

    fn entries_of(keys: std::ops::Range<u32>) -> Vec<SegmentEntry<[u8; 4], Vec<u8>>> {
        keys.map(|key| Entry::new(key.to_be_bytes(), key.to_be_bytes().to_vec()).into())
            .collect()
    }

    fn seal(entries: Vec<SegmentEntry<[u8; 4], Vec<u8>>>) -> Result<Leaf> {
        Ok(
            TransientNode::Segment(TransientSegment::new(entries, Vec::new()))
                .persist(&mut Delta::zero(), &Manifest::default())?,
        )
    }

    fn open(leaf: &Leaf) -> Result<TransientSegment<[u8; 4], Vec<u8>>> {
        match TransientNode::open(leaf, Vec::new())? {
            TransientNode::Segment(segment) => Ok(segment),
            TransientNode::Index(_) => anyhow::bail!("a leaf opened as an index"),
        }
    }

    /// A stored leaf keeps the hashes of its keys: what one opening
    /// computes the next opening of the same node already has, and a key
    /// nobody asked about stays unhashed.
    #[dialog_common::test]
    fn it_keeps_a_stored_leafs_key_hashes_between_openings() -> Result<()> {
        let leaf = seal(entries_of(0..8))?;

        let first = open(&leaf)?;
        assert!(
            first
                .entries()
                .iter()
                .all(|entry| entry.known_hash().is_none()),
            "nothing is hashed before it is asked for"
        );
        let hash = first.entries()[3].key_hash();
        assert_eq!(hash, Blake3Hash::hash(&3u32.to_be_bytes()));
        drop(first);

        let second = open(&leaf)?;
        assert_eq!(second.entries()[3].known_hash(), Some(hash));
        assert_eq!(second.entries()[2].known_hash(), None);
        Ok(())
    }

    /// A leaf sealed from entries whose keys were ranked opens with those
    /// hashes in place: the node that replaces a regrouped leaf does not
    /// start over.
    #[dialog_common::test]
    fn it_seals_a_leaf_with_the_hashes_its_entries_had() -> Result<()> {
        let entries = entries_of(0..8);
        let ranked = entries[5].key_hash();

        let opened = open(&seal(entries)?)?;

        assert_eq!(opened.entries()[5].known_hash(), Some(ranked));
        assert_eq!(opened.entries()[4].known_hash(), None);
        Ok(())
    }

    /// An edit whose key was ranked before it landed brings the hash into
    /// the leaf, and on into the node the leaf is sealed as. An update of a
    /// stored key keeps the hash the stored key had.
    #[dialog_common::test]
    fn it_keeps_the_hashes_edits_bring_into_a_leaf() -> Result<()> {
        let mut segment = open(&seal(entries_of(0..8))?)?;
        let stored = segment.entries()[2].key_hash();

        let incoming = SegmentEntry::from(Entry::new(9u32.to_be_bytes(), vec![9]));
        let ranked = incoming.key_hash();
        segment.upsert(incoming);
        segment.upsert(Entry::new(2u32.to_be_bytes(), vec![2]));

        assert_eq!(segment.entries()[8].known_hash(), Some(ranked.clone()));
        assert_eq!(segment.entries()[2].known_hash(), Some(stored.clone()));
        assert_eq!(segment.entries()[2].value, vec![2]);

        let sealed =
            TransientNode::Segment(segment).persist(&mut Delta::zero(), &Manifest::default())?;
        let reopened = open(&sealed)?;
        assert_eq!(reopened.entries()[8].known_hash(), Some(ranked));
        assert_eq!(reopened.entries()[2].known_hash(), Some(stored));
        assert_eq!(reopened.entries()[3].known_hash(), None);
        Ok(())
    }

    /// An entry a read yields is its key and its value: the hash cell stays
    /// with the segment, so moving an entry along a scan moves nothing else.
    #[dialog_common::test]
    fn it_carries_nothing_but_the_key_and_value_in_an_entry() {
        type Key = [u8; 4];
        type Value = Vec<u8>;

        assert_eq!(
            std::mem::size_of::<Entry<Key, Value>>(),
            std::mem::size_of::<(Key, Value)>()
        );
    }

    /// An index keeps its separators' hashes the same way: sealed with the
    /// ones its links had, and handing them to whoever opens it.
    #[dialog_common::test]
    fn it_seals_an_index_with_the_hashes_its_separators_had() -> Result<()> {
        let left = seal(entries_of(0..4))?.to_link(Vec::new());
        let right = seal(entries_of(4..8))?.to_link(4u32.to_be_bytes().to_vec());
        let ranked = right.separator.hashed().hash();

        let index = TransientNode::<[u8; 4], Vec<u8>>::Index(TransientIndex {
            children: vec![Node::Persistent(left), Node::Persistent(right)],
            novelty: Novelty::new(),
        })
        .persist(&mut Delta::zero(), &Manifest::default())?;
        let opened = TransientNode::open_index(&index)?;

        assert_eq!(opened.children[1].edge()?.known_hash(), Some(ranked));
        assert_eq!(opened.children[0].edge()?.known_hash(), None);
        Ok(())
    }

    /// Every node a seal produces goes into the delta, the live children
    /// of an index with it, each under its hash: what the environment is
    /// handed to write and keep.
    #[dialog_common::test]
    fn it_seals_every_node_into_the_delta() -> Result<()> {
        let mut delta = Delta::zero();
        let index = TransientNode::<[u8; 4], Vec<u8>>::Index(TransientIndex {
            children: vec![
                Node::Transient(TransientNode::Segment(TransientSegment::new(
                    entries_of(0..4),
                    Vec::new(),
                ))),
                Node::Transient(TransientNode::Segment(TransientSegment::new(
                    entries_of(4..8),
                    4u32.to_be_bytes().to_vec(),
                ))),
            ],
            novelty: Novelty::new(),
        })
        .persist(&mut delta, &Manifest::default())?;

        assert_eq!(delta.len(), 3, "the index and both leaves are sealed");
        let sealed = delta.get(index.hash()).expect("the index is in the delta");
        assert_eq!(sealed.hash(), index.hash());
        for child in TransientNode::open_index(&index)?.children {
            let Node::Persistent(link) = child else {
                panic!("a sealed child is a link");
            };
            assert!(delta.get(&link.node).is_some(), "a leaf is in the delta");
        }
        Ok(())
    }

    /// Writing bytes the cache already holds leaves the held node in place:
    /// it is the same node, and it has whatever it derived since.
    #[dialog_common::test]
    async fn it_keeps_the_node_already_held_when_the_same_bytes_are_written_again() -> Result<()> {
        let blocks = crate::helpers::Blocks::new();
        let cache = NodeCache::new();
        let held = seal(entries_of(0..8))?;
        let hash = open(&held)?.entries()[1].key_hash();
        cache.insert(held.hash().clone(), held.clone());

        let again = seal(entries_of(0..8))?;
        assert_eq!(again.hash(), held.hash());
        crate::nodes::Write::new(crate::helpers::test_subject(), vec![again])
            .through_blocks(&blocks, Some(&cache))
            .await?;

        let cached = cache.get_cached(held.hash()).expect("the node is held");
        assert_eq!(open(&cached)?.entries()[1].known_hash(), Some(hash));
        Ok(())
    }

    /// A piece's summary stays with its node, and is read back only under
    /// the manifest knobs it was built with.
    #[dialog_common::test]
    fn it_keeps_a_piece_summary_under_the_knobs_it_was_built_with() -> Result<()> {
        let manifest = Manifest::default();
        let leaf = seal(entries_of(0..8))?;
        assert!(leaf.summary(&manifest).is_none());

        let segment = open(&leaf)?;
        let keys: Vec<Hashed<'_>> = segment.entries().iter().map(SegmentEntry::hashed).collect();
        let weights: Vec<usize> = segment
            .entries()
            .iter()
            .map(|entry| entry.weight(&manifest))
            .collect();
        let kept = leaf.summarize(
            &manifest,
            PieceSummary::build::<Geometric>(&keys, &weights, &manifest),
        );

        let found = leaf.summary(&manifest).expect("the summary is kept");
        assert!(Arc::ptr_eq(&found, &kept));

        let other = Manifest {
            max_separator: manifest.max_separator + 1,
            ..manifest.clone()
        };
        assert!(
            leaf.summary(&other).is_none(),
            "a summary built under other knobs must not be read"
        );
        Ok(())
    }
}

#[cfg(test)]
mod novelty_model_tests {
    #![allow(unexpected_cfgs)]

    use std::collections::BTreeMap;

    use super::{
        LinkNovelty, MERGE_MOVES, NOVELTY_RUN_RATIO, NOVELTY_TAIL_LIMIT, Novelty, Shed, merge_runs,
        novelty_entry_weight,
    };
    use crate::{Manifest, NoveltyBuffer, NoveltyEntry, NoveltyOp};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    type Val = Vec<u8>;

    /// A reference model of one link's buffer: the newest op per key, which
    /// is all a buffer keeps once merged. Everything the two-run structure
    /// must answer derives from it: a read resolves a key to its newest op,
    /// a flush folds last-wins per key, and after any merge the buffer
    /// holds exactly one op per key.
    #[derive(Default)]
    struct Model {
        by_key: BTreeMap<Vec<u8>, NoveltyOp<Val>>,
        /// Ops written, merged or not: the ceiling the buffer's totals
        /// may reach between merges.
        arrived: usize,
    }

    impl Model {
        fn push(&mut self, key: Vec<u8>, op: NoveltyOp<Val>) {
            self.by_key.insert(key, op);
            self.arrived += 1;
        }

        /// The number of ops a merged buffer holds: one per key written.
        fn total(&self) -> usize {
            self.by_key.len()
        }

        fn newest(&self, key: &[u8]) -> Option<&NoveltyOp<Val>> {
            self.by_key.get(key)
        }

        /// The flat sorted op list a merged buffer must produce: ascending
        /// keys, one op per key, the newest.
        fn flat(&self) -> Vec<NoveltyEntry<Val>> {
            self.by_key
                .iter()
                .map(|(key, op)| NoveltyEntry {
                    key: key.clone(),
                    op: op.clone(),
                })
                .collect()
        }

        /// The winner per key within `[start, end]`, ascending.
        fn winners(&self, start: &[u8], end: &[u8]) -> Vec<NoveltyEntry<Val>> {
            self.by_key
                .range(start.to_vec()..=end.to_vec())
                .map(|(key, op)| NoveltyEntry {
                    key: key.clone(),
                    op: op.clone(),
                })
                .collect()
        }

        /// The merged buffer's weight under `manifest`, recounted from what
        /// it holds; the buffer's own figure is kept incrementally and
        /// corrected at every merge, so after a merge it must agree.
        fn weight(&self, manifest: &Manifest) -> usize {
            self.flat().iter().map(novelty_entry_weight).sum::<usize>()
                + self.total() * manifest.entry_overhead()
        }
    }

    fn xorshift(state: &mut u64) -> u32 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        (*state >> 32) as u32
    }

    fn entry(key: &[u8], op: NoveltyOp<Val>) -> NoveltyEntry<Val> {
        NoveltyEntry {
            key: key.to_vec(),
            op,
        }
    }

    /// Single-op routing (the enqueue hot path) against the model, sweeping
    /// seeds and op counts sized to cross the tail limit repeatedly, with a
    /// small key pool so every key is rewritten many times, in the tail and
    /// in the run. Reads must agree with the model at every phase; the
    /// totals and the drained list must agree once merged.
    #[dialog_common::test]
    async fn it_matches_the_model_through_single_op_routing() {
        let manifest = Manifest::default();
        for seed in 0..8u64 {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut novelty: Novelty<Val> = Novelty::new();
            let mut model = Model::default();

            let ops = NOVELTY_TAIL_LIMIT * 3 + 17;
            let pool = 24u32;
            for at in 0..ops {
                let key = (xorshift(&mut rng) % pool).to_be_bytes().to_vec();
                let op = if xorshift(&mut rng).is_multiple_of(4) {
                    NoveltyOp::Retract
                } else {
                    NoveltyOp::Assert(vec![at as u8, seed as u8])
                };
                model.push(key.clone(), op.clone());
                novelty
                    .route::<[u8; 4]>(&[], vec![NoveltyEntry { key, op }])
                    .expect("route");

                // Point-resolve a rotating probe against the model mid-run,
                // so run/tail splits are checked at every phase, not only
                // after the final consolidation.
                if at.is_multiple_of(7) {
                    let probe = (xorshift(&mut rng) % pool).to_be_bytes();
                    assert_eq!(
                        novelty.resolve::<[u8; 4]>(0, &probe).expect("resolve"),
                        model.newest(&probe).cloned(),
                        "seed {seed}, op {at}: resolve disagrees with the model"
                    );
                }
                // Between merges the totals may over-count, never under,
                // and by no more than the tail can hold.
                assert!(
                    novelty.len() >= model.total()
                        && novelty.len() <= model.total() + NOVELTY_TAIL_LIMIT,
                    "seed {seed}, op {at}: op count {} outside [{}, {}]",
                    novelty.len(),
                    model.total(),
                    model.total() + NOVELTY_TAIL_LIMIT
                );
            }

            // Range winners while the tail is (very likely) non-empty.
            for _ in 0..8 {
                let mut lo = (xorshift(&mut rng) % pool).to_be_bytes().to_vec();
                let mut hi = (xorshift(&mut rng) % pool).to_be_bytes().to_vec();
                if lo > hi {
                    std::mem::swap(&mut lo, &mut hi);
                }
                let mut got = Vec::new();
                novelty
                    .collect_winners_in_range::<[u8; 4]>(
                        std::ops::Bound::Included(lo.as_slice()),
                        std::ops::Bound::Included(hi.as_slice()),
                        &mut got,
                    )
                    .expect("winners");
                assert_eq!(
                    got,
                    model.winners(&lo, &hi),
                    "seed {seed}: range winners [{lo:?}, {hi:?}] disagree"
                );
            }

            // One merge makes the totals exact.
            novelty.lift_all::<[u8; 4]>().expect("lift_all");
            assert_eq!(
                novelty.len(),
                model.total(),
                "seed {seed}: op count after a merge"
            );
            assert_eq!(
                novelty.peak(),
                model.total(),
                "seed {seed}: single-link peak after a merge"
            );
            assert_eq!(
                novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
                model.weight(&manifest),
                "seed {seed}: weight after a merge"
            );

            // The drained flat list is the stored order: ascending keys,
            // the newest op for each. `NoveltyBuffer::from_entries` is a
            // pure function of this list, so equality here IS sealed-bytes
            // equality with a buffer built any other way.
            assert_eq!(
                novelty.take_all::<[u8; 4]>().expect("take_all"),
                model.flat(),
                "seed {seed}: flat drain order"
            );
            assert!(novelty.is_empty());
        }
    }

    /// Multi-link routing partitions by the same lower-bound rule stored
    /// routing uses, and each link's buffer independently matches the model.
    #[dialog_common::test]
    async fn it_routes_links_like_the_model_partition() {
        let bounds: Vec<Vec<u8>> = vec![8u32.to_be_bytes().to_vec(), 16u32.to_be_bytes().to_vec()];
        for seed in 0..4u64 {
            let mut rng = 0xD1B54A32D192ED03u64 ^ seed;
            let mut novelty: Novelty<Val> = Novelty::new();
            let mut models: Vec<Model> = (0..3).map(|_| Model::default()).collect();

            for at in 0..(NOVELTY_TAIL_LIMIT * 2 + 5) {
                let key = (xorshift(&mut rng) % 24).to_be_bytes().to_vec();
                let op = NoveltyOp::Assert(vec![at as u8]);
                let slot = bounds
                    .iter()
                    .take_while(|bound| bound.as_slice() <= key.as_slice())
                    .count();
                models[slot].push(key.clone(), op.clone());
                let borrowed: Vec<&[u8]> = bounds.iter().map(Vec::as_slice).collect();
                novelty
                    .route::<[u8; 4]>(&borrowed, vec![NoveltyEntry { key, op }])
                    .expect("route");
            }

            novelty.lift_all::<[u8; 4]>().expect("lift_all");
            let expected_peak = models.iter().map(Model::total).max().unwrap_or(0);
            assert_eq!(novelty.peak(), expected_peak, "seed {seed}: peak");
            for (slot, model) in models.iter().enumerate() {
                assert_eq!(
                    novelty.take_link::<[u8; 4]>(slot).expect("take_link"),
                    model.flat(),
                    "seed {seed}: link {slot} drain"
                );
            }
            assert!(novelty.is_empty(), "seed {seed}: all links drained");
        }
    }

    /// The tail-limit boundary exactly: inserting precisely at, below, and
    /// above the limit keeps every reader consistent (the consolidation
    /// fires between the limit-th and limit+1-th insert), with one shared
    /// key so every entry is one equal-key chain, the hardest shape for
    /// "newest wins" across a consolidation that collapses the chain.
    #[dialog_common::test]
    async fn it_consolidates_exactly_at_the_tail_limit() {
        for extra in [0usize, 1, 2] {
            let mut novelty: Novelty<Val> = Novelty::new();
            let mut model = Model::default();
            let key = 7u32.to_be_bytes().to_vec();
            for at in 0..(NOVELTY_TAIL_LIMIT + extra) {
                let op = NoveltyOp::Assert(vec![at as u8, (at >> 8) as u8]);
                model.push(key.clone(), op.clone());
                novelty
                    .route::<[u8; 4]>(
                        &[],
                        vec![NoveltyEntry {
                            key: key.clone(),
                            op,
                        }],
                    )
                    .expect("route");
                assert_eq!(
                    novelty.resolve::<[u8; 4]>(0, &key).expect("resolve"),
                    model.newest(&key).cloned(),
                    "extra {extra}, op {at}: newest op must win across the limit"
                );
            }
            // Past the limit the chain has been through one merge: one op
            // stands in the run and only the overflow sits in the tail.
            if extra > 0 {
                assert_eq!(
                    novelty.len(),
                    1 + extra,
                    "extra {extra}: the merge collapsed the chain"
                );
            }
            assert_eq!(
                novelty.take_all::<[u8; 4]>().expect("take_all"),
                model.flat(),
                "extra {extra}: the newest op is the one that survives"
            );
        }
    }

    /// A buffer whose runs stay apart says and holds, after every op, what
    /// one that merges its whole run at each full tail does: the totals a
    /// flush goes by, the op each key resolves to, and the list a persist
    /// encodes. So a commit flushes when it did and stores the same blocks.
    /// Each run stands beside less than a [`NOVELTY_RUN_RATIO`]th of its
    /// size, which bounds how often an op is moved.
    #[dialog_common::test]
    async fn it_counts_and_drains_as_one_run_does() {
        let manifest = Manifest::default();
        // Few keys, written again often; many, written again now and then.
        for (seed, pool) in [(1u64, 3_000u32), (2, 9_000), (3, 200_000)] {
            let mut rng = 0x9E3779B97F4A7C15u64 ^ seed;
            let mut novelty: Novelty<Val> = Novelty::new();
            let (mut run, mut tail) = (Vec::new(), Vec::new());
            let (mut total, mut weight, mut most) = (0usize, 0usize, 0usize);
            for at in 0..20_000usize {
                let key = (xorshift(&mut rng) % pool).to_be_bytes();
                let op = match xorshift(&mut rng) % 5 {
                    0 => NoveltyOp::Retract,
                    long => NoveltyOp::Assert(vec![at as u8; long as usize]),
                };
                if tail.len() == NOVELTY_TAIL_LIMIT {
                    let mut shed = Shed::default();
                    run = merge_runs(run, std::mem::take(&mut tail), &mut shed);
                    total -= shed.ops;
                    weight -= shed.weight;
                }
                let arrival = entry(&key, op);
                total += 1;
                weight += novelty_entry_weight(&arrival);
                let place =
                    tail.partition_point(|held: &NoveltyEntry<Val>| held.key <= arrival.key);
                tail.insert(place, arrival.clone());
                novelty.route::<[u8; 4]>(&[], vec![arrival]).expect("route");

                let expected = weight + total * manifest.entry_overhead();
                assert_eq!(novelty.len(), total, "pool {pool}, op {at}: ops");
                assert_eq!(novelty.peak(), total, "pool {pool}, op {at}: peak");
                assert_eq!(
                    novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
                    expected,
                    "pool {pool}, op {at}: weight"
                );
                let LinkNovelty::Open {
                    run: first, recent, ..
                } = &novelty.links[0]
                else {
                    panic!("routing leaves the link open");
                };
                most = most.max(recent.runs.len());
                let sizes: Vec<usize> = std::iter::once(first.len())
                    .chain(recent.runs.iter().map(Vec::len))
                    .collect();
                assert!(
                    sizes
                        .windows(2)
                        .all(|pair| pair[0] > pair[1] * NOVELTY_RUN_RATIO),
                    "pool {pool}, op {at}: {sizes:?}"
                );
                if at.is_multiple_of(997) {
                    assert_eq!(
                        novelty
                            .link_measures::<[u8; 4]>(&manifest)
                            .expect("measures"),
                        vec![(0, expected, total)],
                        "pool {pool}, op {at}: measures"
                    );
                    let flat = merge_runs(run.clone(), tail.clone(), &mut Shed::default());
                    let (from, to) = (flat.len() / 3, flat.len() / 2);
                    let mut found = Vec::new();
                    novelty
                        .collect_winners_in_range::<[u8; 4]>(
                            std::ops::Bound::Included(flat[from].key.as_slice()),
                            std::ops::Bound::Excluded(flat[to].key.as_slice()),
                            &mut found,
                        )
                        .expect("winners");
                    assert_eq!(found, flat[from..to], "pool {pool}, op {at}: range");
                    for held in flat.iter().step_by(37) {
                        assert_eq!(
                            novelty.resolve::<[u8; 4]>(0, &held.key).expect("resolve"),
                            Some(held.op.clone()),
                            "pool {pool}, op {at}: resolve"
                        );
                    }
                }
            }
            assert!(most > 0, "pool {pool}: no run ever stood apart");
            let mut shed = Shed::default();
            let flat = merge_runs(run, tail, &mut shed);
            novelty.lift_all::<[u8; 4]>().expect("lift_all");
            assert_eq!(novelty.len(), total - shed.ops, "pool {pool}: ops merged");
            assert_eq!(
                novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
                weight - shed.weight + novelty.len() * manifest.entry_overhead(),
                "pool {pool}: weight merged"
            );
            assert_eq!(
                novelty.take_all::<[u8; 4]>().expect("take_all"),
                flat,
                "pool {pool}: drained"
            );
        }
    }

    /// `remove_key` drops the key's op from whichever run holds it and keeps
    /// the accounting exact, without disturbing other keys.
    #[dialog_common::test]
    async fn it_removes_keys_across_both_runs() {
        let manifest = Manifest::default();
        let mut novelty: Novelty<Val> = Novelty::new();
        let mut model = Model::default();
        // Enough fresh keys after the settled key to push it into the run
        // through a consolidation, then a late key that stays in the tail.
        let settled = 3u32.to_be_bytes().to_vec();
        let late = 5u32.to_be_bytes().to_vec();
        let mut keys = vec![settled.clone()];
        keys.extend((100..100 + NOVELTY_TAIL_LIMIT as u32).map(|at| at.to_be_bytes().to_vec()));
        keys.push(late.clone());
        for (at, key) in keys.into_iter().enumerate() {
            let op = NoveltyOp::Assert(vec![at as u8]);
            model.push(key.clone(), op.clone());
            novelty
                .route::<[u8; 4]>(&[], vec![NoveltyEntry { key, op }])
                .expect("route");
        }
        match &novelty.links[0] {
            LinkNovelty::Open { run, tail, .. } => {
                assert!(run.iter().any(|entry| entry.key == settled));
                assert!(tail.iter().any(|entry| entry.key == late));
            }
            other => panic!("routing leaves the link open, not {other:?}"),
        }

        for victim in [settled, late] {
            novelty
                .remove_key::<[u8; 4]>(0, &victim)
                .expect("remove_key");
            model.by_key.remove(&victim).expect("victim present");

            assert_eq!(novelty.len(), model.total(), "count after removal");
            assert_eq!(
                novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
                model.weight(&manifest),
                "weight after removal"
            );
            assert_eq!(
                novelty.resolve::<[u8; 4]>(0, &victim).expect("resolve"),
                None,
                "removed key must not resolve"
            );
        }
        assert_eq!(
            novelty.take_all::<[u8; 4]>().expect("take_all"),
            model.flat(),
            "surviving ops must be untouched and ordered"
        );
    }

    /// A key written on every commit resolves to its newest op at every
    /// step (an assert over a retract nets to the assert, a retract over an
    /// assert to the retract), the op and weight totals over-count it by at
    /// most the tail between merges, one merge makes them exact at one op,
    /// and the drain yields that op alone.
    #[dialog_common::test]
    async fn it_collapses_a_hot_key_to_its_newest_op() {
        let manifest = Manifest::default();
        let mut novelty: Novelty<Val> = Novelty::new();
        let hot = 7u32.to_be_bytes();
        let mut newest = None;
        let mut heaviest = 0usize;
        for at in 0..(NOVELTY_TAIL_LIMIT * 3) {
            let op = if at.is_multiple_of(3) {
                NoveltyOp::Retract
            } else {
                NoveltyOp::Assert(vec![at as u8, (at >> 8) as u8])
            };
            newest = Some(op.clone());
            heaviest = heaviest.max(novelty_entry_weight(&entry(&hot, op.clone())));
            novelty
                .route::<[u8; 4]>(&[], vec![entry(&hot, op)])
                .expect("route");
            assert_eq!(
                novelty.resolve::<[u8; 4]>(0, &hot).expect("resolve"),
                newest.clone(),
                "op {at}: the newest op wins"
            );
            assert!(
                (1..=1 + NOVELTY_TAIL_LIMIT).contains(&novelty.len()),
                "op {at}: {} ops counted for one key, more than one merged op plus a tail",
                novelty.len()
            );
            let standing = entry(&hot, newest.clone().expect("written"));
            let exact = novelty_entry_weight(&standing) + manifest.entry_overhead();
            let weight = novelty.weight::<[u8; 4]>(&manifest).expect("weight");
            assert!(
                weight >= exact
                    && weight
                        <= exact + NOVELTY_TAIL_LIMIT * (heaviest + manifest.entry_overhead()),
                "op {at}: weight {weight} over-counts the standing op by more than a tail"
            );
        }

        novelty.lift_all::<[u8; 4]>().expect("lift_all");
        let standing = entry(&hot, newest.clone().expect("written"));
        assert_eq!(novelty.len(), 1, "one merge leaves one op for the key");
        assert_eq!(
            novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
            novelty_entry_weight(&standing) + manifest.entry_overhead(),
            "one merge makes the weight exact"
        );
        assert_eq!(
            novelty.take_all::<[u8; 4]>().expect("take_all"),
            vec![standing],
            "the drain yields the one standing op"
        );
    }

    /// The collapse reaches a key wherever the link holds it: in a sealed
    /// buffer opened from a stored frame, in the cached entries a persist
    /// left behind, and in an open run. In every state the arrival wins
    /// the read at once and the next merge leaves one op for the key with
    /// exact totals.
    #[dialog_common::test]
    async fn it_collapses_into_every_link_state() {
        let manifest = Manifest::default();
        let hot = 7u32.to_be_bytes();
        let cold = 9u32.to_be_bytes();
        let stored = vec![
            entry(&hot, NoveltyOp::Assert(vec![1])),
            entry(&cold, NoveltyOp::Assert(vec![2])),
        ];
        let buffer = NoveltyBuffer::from_entries::<[u8; 4]>(0, stored.clone()).expect("encode");

        let sealed = LinkNovelty::Sealed(buffer.clone());
        let cached = LinkNovelty::Cached {
            entries: stored.clone(),
            buffer,
        };
        let open = LinkNovelty::open(stored.clone(), Vec::new());
        for link in [sealed, cached, open] {
            let state = format!("{link:?}");
            let mut novelty: Novelty<Val> = Novelty {
                links: vec![link],
                total: stored.len(),
                weight: None,
            };
            let before = novelty.weight::<[u8; 4]>(&manifest).expect("weight");

            let arrival = entry(&hot, NoveltyOp::Assert(vec![3, 3, 3]));
            novelty
                .route::<[u8; 4]>(&[], vec![arrival.clone()])
                .expect("route");

            assert_eq!(
                novelty.resolve::<[u8; 4]>(0, &hot).expect("resolve"),
                Some(arrival.op.clone()),
                "{state}: the arrival wins"
            );
            assert_eq!(
                novelty.len(),
                3,
                "{state}: until a merge the arrival counts beside the standing op"
            );

            novelty.lift_all::<[u8; 4]>().expect("lift_all");
            assert_eq!(novelty.len(), 2, "{state}: the merge collapsed the key");
            assert_eq!(
                novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
                before - novelty_entry_weight(&stored[0]) + novelty_entry_weight(&arrival),
                "{state}: the weight swaps the superseded op for the arrival"
            );
            assert_eq!(
                novelty.take_all::<[u8; 4]>().expect("take_all"),
                vec![arrival.clone(), stored[1].clone()],
                "{state}: the drain holds the arrival in the standing op's place"
            );
        }
    }

    /// A frame persisted before the collapse may hold several ops for one
    /// key, oldest first. Opened, it reads exactly as it always did (the
    /// last op wins), an arrival for the key wins over all of them, and
    /// the first merge collapses the whole chain to the arrival with exact
    /// totals.
    #[dialog_common::test]
    async fn it_keeps_reading_a_frame_holding_several_ops_per_key() {
        let manifest = Manifest::default();
        let hot = 7u32.to_be_bytes();
        let stored = vec![
            entry(&hot, NoveltyOp::Assert(vec![1])),
            entry(&hot, NoveltyOp::Retract),
            entry(&hot, NoveltyOp::Assert(vec![2])),
        ];
        let buffer = NoveltyBuffer::from_entries::<[u8; 4]>(0, stored.clone()).expect("encode");
        let mut novelty: Novelty<Val> = Novelty {
            links: vec![LinkNovelty::Sealed(buffer)],
            total: stored.len(),
            weight: None,
        };
        assert_eq!(
            novelty.resolve::<[u8; 4]>(0, &hot).expect("resolve"),
            Some(NoveltyOp::Assert(vec![2])),
            "the sealed frame resolves to its last op for the key"
        );
        let mut winners = Vec::new();
        novelty
            .collect_winners_in_range::<[u8; 4]>(
                std::ops::Bound::Unbounded,
                std::ops::Bound::Unbounded,
                &mut winners,
            )
            .expect("winners");
        assert_eq!(winners, vec![stored[2].clone()]);

        let arrival = entry(&hot, NoveltyOp::Retract);
        novelty
            .route::<[u8; 4]>(&[], vec![arrival.clone()])
            .expect("route");
        assert_eq!(
            novelty.resolve::<[u8; 4]>(0, &hot).expect("resolve"),
            Some(NoveltyOp::Retract),
            "the arrival wins over every stored op"
        );

        novelty.lift_all::<[u8; 4]>().expect("lift_all");
        assert_eq!(novelty.len(), 1, "the merge collapsed the stored chain too");
        assert_eq!(
            novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
            novelty_entry_weight(&arrival) + manifest.entry_overhead(),
        );
        assert_eq!(
            novelty.take_all::<[u8; 4]>().expect("take_all"),
            vec![arrival],
            "the drain yields the arrival alone"
        );
    }

    /// An empty-tail consolidation and a consolidation of a lifted sealed
    /// buffer are both no-ops that leave the flat order intact.
    #[dialog_common::test]
    async fn it_consolidates_idempotently() {
        let mut link: LinkNovelty<Val> = LinkNovelty::empty();
        let mut shed = Shed::default();
        for at in 0..5u8 {
            link.insert::<[u8; 4]>(
                NoveltyEntry {
                    key: vec![at],
                    op: NoveltyOp::Assert(vec![at]),
                },
                &mut shed,
            )
            .expect("insert");
        }
        link.consolidate(&mut shed);
        link.consolidate(&mut shed);
        assert_eq!(shed.ops, 0, "distinct keys collapse nothing");
        let drained = link.take::<[u8; 4]>(&mut shed).expect("take");
        assert_eq!(drained.len(), 5);
        assert!(
            drained.windows(2).all(|pair| pair[0].key <= pair[1].key),
            "consolidation must leave sorted order"
        );
    }

    /// Routing 4x as many distinct keys into one link must scale close to
    /// linearly in `merge_runs` entry moves, not with the square of the
    /// keys (which would be ~16x).
    #[dialog_common::test]
    async fn it_scales_subquadratically_on_large_single_link_batches() {
        let count_moves = |n: u32| -> usize {
            MERGE_MOVES.with(|moves| moves.set(0));
            let mut novelty: Novelty<Val> = Novelty::new();
            for at in 0..n {
                novelty
                    .route::<[u8; 4]>(
                        &[],
                        vec![entry(&at.to_be_bytes(), NoveltyOp::Assert(vec![at as u8]))],
                    )
                    .expect("route");
            }
            let drained = novelty.take_all::<[u8; 4]>().expect("take_all");
            assert_eq!(drained.len(), n as usize);
            MERGE_MOVES.with(|moves| moves.get())
        };

        let small = count_moves(10_000);
        let large = count_moves(40_000);
        assert!(
            large < small * 6,
            "4x ops moved {large} entries vs {small} ({:.2}x); expected sub-quadratic (< 6x)",
            large as f64 / small as f64,
        );
    }

    /// Multi-run `Recent` links handle hot-key overwrites (where a full tail
    /// collapses to a 1-entry run), `remove_key` on hidden/live keys,
    /// `take_below`, and `reroute_boundary` with exact accounting.
    #[dialog_common::test]
    async fn it_handles_multi_run_mutations_and_hot_key_overwrites() {
        let manifest = Manifest::default();
        let mut novelty: Novelty<Val> = Novelty::new();
        let mut model = Model::default();

        // Populate enough keys to create a settled run in `recent` (17 tails
        // fill `run` to 2176, and the 18th settles into `recent`).
        let base_count = (NOVELTY_TAIL_LIMIT * (NOVELTY_RUN_RATIO + 2) + 1) as u32;
        for at in 0..base_count {
            let key = (at + 10).to_be_bytes().to_vec();
            let op = NoveltyOp::Assert(vec![at as u8, (at >> 8) as u8]);
            model.push(key.clone(), op.clone());
            novelty
                .route::<[u8; 4]>(&[], vec![NoveltyEntry { key, op }])
                .expect("route");
        }
        let LinkNovelty::Open { recent, .. } = &novelty.links[0] else {
            panic!("expected open link");
        };
        assert!(!recent.runs.is_empty(), "expected multi-run state");

        // Overwrite a key already in `run` NOVELTY_TAIL_LIMIT + 5 times so a
        // full tail collapses to a single-key run in `recent` and hides the
        // older op in `run`.
        let hot = 15u32.to_be_bytes().to_vec();
        for step in 0..(NOVELTY_TAIL_LIMIT + 5) {
            let op = if step.is_multiple_of(3) {
                NoveltyOp::Retract
            } else {
                NoveltyOp::Assert(vec![step as u8; (step % 5) + 1])
            };
            model.push(hot.clone(), op.clone());
            novelty
                .route::<[u8; 4]>(
                    &[],
                    vec![NoveltyEntry {
                        key: hot.clone(),
                        op,
                    }],
                )
                .expect("route");
        }
        assert_eq!(
            novelty.resolve::<[u8; 4]>(0, &hot).expect("resolve"),
            model.newest(&hot).cloned(),
        );

        // Remove the overwritten key (present in both `run` and `recent`),
        // a key only in `run`, and a key in `recent`.
        let in_run = 20u32.to_be_bytes().to_vec();
        let in_recent = (base_count + 5).to_be_bytes().to_vec();
        for victim in [hot, in_run, in_recent] {
            novelty
                .remove_key::<[u8; 4]>(0, &victim)
                .expect("remove_key");
            model.by_key.remove(&victim);
            assert_eq!(novelty.len(), model.total(), "len after remove_key");
            assert_eq!(
                novelty.weight::<[u8; 4]>(&manifest).expect("weight"),
                model.weight(&manifest),
                "weight after remove_key",
            );
            assert_eq!(
                novelty.resolve::<[u8; 4]>(0, &victim).expect("resolve"),
                None,
            );
        }

        // Rebuild multi-run state across two links and test `take_below` and
        // `reroute_boundary`.
        let split_key = (base_count + 10).to_be_bytes();
        let mut two_link: Novelty<Val> = Novelty::new();
        let mut two_model = Model::default();
        for at in 0..(base_count * 2) {
            let key = (at + 10).to_be_bytes().to_vec();
            let op = NoveltyOp::Assert(vec![at as u8]);
            two_model.push(key.clone(), op.clone());
            two_link
                .route::<[u8; 4]>(&[split_key.as_slice()], vec![NoveltyEntry { key, op }])
                .expect("route");
        }
        for (idx, link) in two_link.links.iter().enumerate() {
            let LinkNovelty::Open { recent, .. } = link else {
                panic!("link {idx}: expected open");
            };
            assert!(!recent.runs.is_empty(), "link {idx}: expected multi-run");
        }
        let edge = 50u32.to_be_bytes();
        let dropped = two_link.take_below::<[u8; 4]>(&edge).expect("take_below");
        let expected_dropped: Vec<_> = two_model
            .flat()
            .into_iter()
            .filter(|e| e.key.as_slice() < edge.as_slice())
            .collect();
        assert_eq!(dropped, expected_dropped);
        for e in &expected_dropped {
            two_model.by_key.remove(&e.key);
        }

        let moved_bound = (base_count + 100).to_be_bytes();
        two_link
            .reroute_boundary::<[u8; 4]>(1, &moved_bound)
            .expect("reroute_boundary rise");
        assert_eq!(two_link.len(), two_model.total());
        assert_eq!(
            two_link.weight::<[u8; 4]>(&manifest).expect("weight"),
            two_model.weight(&manifest),
        );
        assert_eq!(
            two_link.take_all::<[u8; 4]>().expect("take_all"),
            two_model.flat(),
        );
    }
}
