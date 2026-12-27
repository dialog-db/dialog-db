use std::cmp::Ordering;

use dialog_common::Blake3Hash;
use rkyv::{
    Deserialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

use crate::{
    ArchivedIndex, ArchivedNoveltyBuffer, ArchivedSegment, DialogSearchTreeError, Key, Link,
    NoveltyEntry, NoveltyOp, Scale, Value, into_owned,
    node::columnar::{StreamingLeaf, archived_column_slices},
};

fn malformed(message: &str) -> DialogSearchTreeError {
    DialogSearchTreeError::Encoding(message.to_string())
}

impl<Value> ArchivedIndex<Value>
where
    Value: rkyv::Archive,
{
    /// Number of children in this index.
    pub fn len(&self) -> usize {
        self.hashes.len()
    }

    /// Whether this index holds no children: legitimate only for the empty
    /// tree's root (see `persist_empty_root`), an invariant violation
    /// anywhere else, and answerable without decoding.
    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// The separator suffix of the child at `at`, bounds-checked against the
    /// offset table.
    fn suffix(&self, at: usize) -> Result<&[u8], DialogSearchTreeError> {
        let end = self
            .ends
            .get(at)
            .ok_or_else(|| malformed("Index child out of range"))?
            .to_native() as usize;
        let start = if at == 0 {
            0
        } else {
            self.ends[at - 1].to_native() as usize
        };
        if start > end {
            return Err(malformed("Index suffix offsets are not monotone"));
        }
        self.suffixes
            .get(start..end)
            .ok_or_else(|| malformed("Index suffix offset exceeds the suffix table"))
    }

    /// The full separator of the child at `at`: the node prefix plus the
    /// child's suffix.
    pub fn separator(&self, at: usize) -> Result<Vec<u8>, DialogSearchTreeError> {
        let suffix = self.suffix(at)?;
        let mut separator = Vec::with_capacity(self.prefix.len() + suffix.len());
        separator.extend_from_slice(&self.prefix);
        separator.extend_from_slice(suffix);
        Ok(separator)
    }

    /// The length of the full separator of the child at `at`, without
    /// putting the separator together.
    pub(crate) fn separator_len(&self, at: usize) -> Result<usize, DialogSearchTreeError> {
        Ok(self.prefix.len() + self.suffix(at)?.len())
    }

    /// The content hash of the child at `at`.
    pub fn hash_at(&self, at: usize) -> Result<&Blake3Hash, DialogSearchTreeError> {
        self.hashes
            .get(at)
            .map(<&Blake3Hash>::from)
            .ok_or_else(|| malformed("Index child out of range"))
    }

    /// The rough size of the child subtree at `at`, for query planning.
    ///
    /// Advisory only; see [`Scale`].
    pub fn scale_at(&self, at: usize) -> Result<Scale, DialogSearchTreeError> {
        self.scales
            .get(at)
            .map(Scale::from)
            .ok_or_else(|| malformed("Index child out of range"))
    }

    /// The child at `at`, materialized as an owned [`Link`].
    pub fn link_at(&self, at: usize) -> Result<Link, DialogSearchTreeError> {
        Ok(Link {
            separator: self.separator(at)?.into(),
            node: self.hash_at(at)?.clone(),
            scale: self.scale_at(at)?,
        })
    }

    /// All children, materialized as owned [`Link`]s in child order.
    pub fn links(&self) -> Result<Vec<Link>, DialogSearchTreeError> {
        // Sized up front: collected through a `Result` the vector would grow
        // from empty, and an index is read this way on every descent.
        let mut links = Vec::with_capacity(self.len());
        for at in 0..self.len() {
            links.push(self.link_at(at)?);
        }
        Ok(links)
    }

    /// Whether any child's content hash equals `hash`. Compares raw hash
    /// bytes; no separator decoding.
    pub fn contains_hash(&self, hash: &Blake3Hash) -> bool {
        self.hashes
            .iter()
            .any(|candidate| <&Blake3Hash>::from(candidate) == hash)
    }

    /// Number of children whose separator is at or below `key`.
    ///
    /// The shared core of [`route`](Self::route) and
    /// [`children_spanning`](Self::children_spanning). Compares the probe
    /// against the node prefix once, then binary-searches the suffix slices;
    /// no separator is reconstructed. Because every separator starts with the
    /// prefix, a probe that diverges from the prefix is decided for all
    /// children at once.
    fn children_at_or_below(&self, key: &[u8]) -> Result<usize, DialogSearchTreeError> {
        let prefix: &[u8] = &self.prefix;
        let shared = prefix.len().min(key.len());
        Ok(match key[..shared].cmp(&prefix[..shared]) {
            Ordering::Less => 0,
            Ordering::Greater => self.len(),
            Ordering::Equal if key.len() < prefix.len() => 0,
            Ordering::Equal => {
                let probe = &key[prefix.len()..];
                let (mut low, mut high) = (0, self.len());
                while low < high {
                    let middle = (low + high) / 2;
                    if self.suffix(middle)? <= probe {
                        low = middle + 1;
                    } else {
                        high = middle;
                    }
                }
                low
            }
        })
    }

    /// Index of the child whose subtree covers `key`: the last child whose
    /// separator is at or below the key. A key below every separator (which
    /// can only happen when the leftmost separator is non-empty) is clamped
    /// to the leftmost child, whose subtree is the only place it could live.
    ///
    /// Compares the probe against the node prefix once, then against suffix
    /// slices; no separator is reconstructed.
    pub fn route(&self, key: &[u8]) -> Result<usize, DialogSearchTreeError> {
        Ok(self.children_at_or_below(key)?.saturating_sub(1))
    }

    /// The range of child indices whose subtrees can hold a key in the
    /// half-open range `[lower, upper)`.
    ///
    /// The result is a **conservative superset**: it is exactly the children
    /// whose separator span `[separator(i), separator(i+1))` intersects
    /// `[lower, upper)`, which may include a child at either edge that holds
    /// no key actually in the range (a child's true extent can stop short of
    /// its next sibling's separator). Reading it never misses a child that
    /// does hold a matching key, so a caller can prune every child outside the
    /// returned range without descending, and at most over-reads the edges.
    ///
    /// The lower edge is the child covering `lower` ([`route`](Self::route)).
    /// The upper edge is the last child whose separator is strictly below
    /// `upper`, since only such a child can hold a key `< upper`. An empty
    /// range (`upper <= lower`) yields an empty child range.
    pub fn children_spanning(
        &self,
        lower: &[u8],
        upper: &[u8],
    ) -> Result<core::ops::Range<usize>, DialogSearchTreeError> {
        if self.is_empty() || upper <= lower {
            return Ok(0..0);
        }

        let start = self.route(lower)?;
        // Children with separator strictly below `upper`. `children_at_or_below`
        // counts those `<= upper`; a child whose separator equals `upper`
        // holds only keys `>= upper`, which the half-open range excludes, so
        // drop it. The count is already the exclusive end index.
        let below_upper = self.children_at_or_below(upper)?;
        let end = if self.separator(below_upper.saturating_sub(1))? == upper {
            below_upper.saturating_sub(1)
        } else {
            below_upper
        };

        // `start` is the covering child of `lower`, always a valid index; the
        // end can never fall before it once the range is non-empty.
        Ok(start..end.max(start + 1))
    }

    /// The exclusive index of the last child a scan bounded by `end` can
    /// visit: children at or beyond it hold only keys past the bound. The
    /// same upper-edge rule as [`children_spanning`](Self::children_spanning),
    /// exposed over a [`Bound`] so a range walk can prune per level.
    pub fn children_within(
        &self,
        end: core::ops::Bound<&[u8]>,
    ) -> Result<usize, DialogSearchTreeError> {
        Ok(match end {
            core::ops::Bound::Unbounded => self.len(),
            // A child whose separator is at or below the bound can hold a
            // key at or below it; children beyond that count cannot.
            core::ops::Bound::Included(end) => self.children_at_or_below(end)?,
            // Same, except a child whose separator equals the bound holds
            // only keys `>= end`, all excluded by the half-open range.
            core::ops::Bound::Excluded(end) => {
                let below = self.children_at_or_below(end)?;
                if below > 0 && self.separator(below - 1)? == end {
                    below - 1
                } else {
                    below
                }
            }
        })
    }

    /// A rough estimate of how many entries in this node's subtrees fall in
    /// the half-open key range `[lower, upper)`, read from this node alone.
    ///
    /// Sums the [`Scale`] of every child the range touches
    /// ([`children_spanning`](Self::children_spanning)). Advisory only, and an
    /// upper bound in two ways at once: each child scale is itself an upper
    /// bound (see [`Scale`]), and the edge children may contribute their whole
    /// subtree when the range only clips part of it. This is exactly the input
    /// a planner wants to decide whether to scan a range or probe it, without
    /// descending: one node read yields the estimate for the whole range.
    pub fn range_scale(&self, lower: &[u8], upper: &[u8]) -> Result<Scale, DialogSearchTreeError> {
        let children = self.children_spanning(lower, upper)?;
        let mut scales = Vec::with_capacity(children.len());
        for at in children {
            scales.push(self.scale_at(at)?);
        }
        Ok(Scale::total(scales))
    }

    /// Total number of buffered ops across every link's buffer, read from the
    /// buffer counts without decoding anything.
    pub fn novelty_len(&self) -> usize {
        self.novelty
            .iter()
            .map(|buffer| buffer.count.to_native() as usize)
            .sum()
    }

    /// The stored buffer riding the child link at `at`, if any. Buffers are
    /// sparse: a link with no pending ops stores nothing.
    pub fn buffer_for(&self, at: usize) -> Option<&ArchivedNoveltyBuffer<Value>> {
        self.novelty
            .iter()
            .find(|buffer| buffer.child.to_native() as usize == at)
    }

    /// Whether any buffered key satisfies `predicate`, streaming the keys
    /// without decoding any value.
    pub fn any_novelty_key<Key>(
        &self,
        mut predicate: impl FnMut(&[u8]) -> bool,
    ) -> Result<bool, DialogSearchTreeError>
    where
        Key: self::Key,
    {
        for buffer in self.novelty.iter() {
            let mut keys = buffer.keys::<Key>()?;
            while let Some((_, key)) = keys.next_key()? {
                if predicate(key) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

impl<Value> ArchivedIndex<Value>
where
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// The decoded ops riding the child link at `at`, in buffer order (sorted
    /// by key, the newest op for a key last). Empty when the link carries no
    /// buffer. Ops route to exactly one link (the same rule
    /// [`route`](Self::route) uses), so the descent that takes link `at`
    /// takes exactly these ops — no span derivation.
    pub fn link_novelty<Key>(
        &self,
        at: usize,
    ) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        Key: self::Key,
    {
        match self.buffer_for(at) {
            Some(buffer) => buffer.entries::<Key>(),
            None => Ok(Vec::new()),
        }
    }

    /// Every buffered op of this node, concatenated in child order — which is
    /// ascending key order, since the links partition the key space in order.
    /// The flat drain the differential's settling and a canonicalize replay
    /// consume; decoding and re-encoding round-trips it exactly.
    pub fn all_novelty<Key>(&self) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError>
    where
        Key: self::Key,
    {
        let mut out = Vec::with_capacity(self.novelty_len());
        let mut previous: Option<usize> = None;
        for buffer in self.novelty.iter() {
            let child = buffer.child.to_native() as usize;
            // Strictly ascending child order and in-range children are what
            // make the concatenation sorted; a violation marks the node
            // corrupt rather than silently yielding an unsorted buffer.
            if previous.is_some_and(|previous| child <= previous) || child >= self.len() {
                return Err(malformed(
                    "Novelty buffers are not in ascending child order",
                ));
            }
            previous = Some(child);
            buffer.append_entries::<Key>(&mut out)?;
        }
        Ok(out)
    }
}

impl<Value> ArchivedNoveltyBuffer<Value>
where
    Value: rkyv::Archive,
{
    /// The op count claimed by the buffer's `count` field, validated against
    /// the polarity and value tables before it is used for anything — the raw
    /// integer arrives from untrusted bytes.
    pub fn checked_count(&self) -> Result<usize, DialogSearchTreeError> {
        let count = self.count.to_native() as usize;
        if count != self.polarity.len() {
            return Err(malformed(
                "Novelty buffer count disagrees with its polarity column",
            ));
        }
        let mut asserts = 0usize;
        for &polarity in self.polarity.iter() {
            match polarity {
                0 => {}
                1 => asserts += 1,
                _ => return Err(malformed("Novelty polarity is neither assert nor retract")),
            }
        }
        if asserts != self.values.len() {
            return Err(malformed(
                "Novelty buffer values disagree with its polarity column",
            ));
        }
        Ok(count)
    }

    /// A streaming decoder over this buffer's full keys, in entry order, for
    /// a given key schema: the same [`StreamingLeaf`] machinery segments use,
    /// on a smaller per-link buffer.
    pub fn keys<Key: self::Key>(&self) -> Result<StreamingLeaf<'_>, DialogSearchTreeError> {
        #[cfg(any(test, feature = "helpers"))]
        buffer_decodes::COUNT.with(|count| count.set(count.get() + 1));
        let count = self.checked_count()?;
        let schema = if self.layout == crate::MIXED_LAYOUT {
            crate::Schema::opaque()
        } else {
            Key::schema(self.layout)
        };
        let columns: Vec<_> = self.columns.iter().map(archived_column_slices).collect();
        StreamingLeaf::new(&schema, &columns, count)
    }

    /// Whether any key in THIS buffer satisfies `predicate`, streaming the
    /// keys without decoding any value.
    ///
    /// The per-link counterpart of
    /// [`ArchivedIndex::any_novelty_key`](super::ArchivedIndex::any_novelty_key),
    /// which asks the same question of every buffer at once. A caller
    /// deciding about one child wants this one: ops route to exactly one
    /// link and live in that link's buffer, so this answers for that child
    /// exactly, with no need to re-derive the routing from separators.
    pub fn any_key<Key>(
        &self,
        mut predicate: impl FnMut(&[u8]) -> bool,
    ) -> Result<bool, DialogSearchTreeError>
    where
        Key: self::Key,
    {
        let mut keys = self.keys::<Key>()?;
        while let Some((_, key)) = keys.next_key()? {
            if predicate(key) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl<Value> ArchivedNoveltyBuffer<Value>
where
    Value: self::Value,
    Value::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>,
{
    /// The op at entry `at`, decoded to owned form. A retract reads only the
    /// polarity column; an assert additionally deserializes its value from
    /// the assert-aligned value table, so a reader that resolves few ops
    /// (a point read, a leaf's covering set) pays value decodes only for the
    /// winners.
    pub fn op_at(&self, at: usize) -> Result<NoveltyOp<Value>, DialogSearchTreeError> {
        self.checked_count()?;
        // The value table is aligned with the assert entries in entry order:
        // this entry's slot is the number of asserts before it.
        let slot = self.polarity[..at.min(self.polarity.len())]
            .iter()
            .filter(|&&p| p == 1)
            .count();
        self.op_with_slot(at, slot)
    }

    /// The op at entry `at` given its value-table `slot` (the number of
    /// asserts before it), for readers that track the slot while streaming
    /// the buffer instead of re-scanning the polarity column per op.
    ///
    /// The caller must have validated the buffer (every streaming read goes
    /// through [`keys`](Self::keys), whose [`checked_count`](Self::checked_count)
    /// pins the polarity and value tables), so a wrong slot can at worst
    /// surface as an out-of-range error here, never a silent misread of a
    /// well-formed buffer.
    pub(crate) fn op_with_slot(
        &self,
        at: usize,
        slot: usize,
    ) -> Result<NoveltyOp<Value>, DialogSearchTreeError> {
        match self.polarity.get(at) {
            None => Err(malformed("Novelty entry out of range")),
            Some(0) => Ok(NoveltyOp::Retract),
            Some(1) => {
                let value = self
                    .values
                    .get(slot)
                    .ok_or_else(|| malformed("Novelty value out of range"))?;
                Ok(NoveltyOp::Assert(into_owned::<Value>(value)?))
            }
            Some(_) => Err(malformed("Novelty polarity is neither assert nor retract")),
        }
    }

    /// The winning op for `key` in this buffer, or `None` when the key is not
    /// buffered here: the archived counterpart of
    /// [`NoveltyBuffer::resolve`](crate::NoveltyBuffer::resolve).
    ///
    /// One streaming pass: keys arrive in sorted order, so the walk stops at
    /// the first key past the probe; within a key the last op wins (equal keys
    /// are contiguous, newest last). The value-table slot is tracked as the
    /// polarity column is walked, so resolving costs no per-op re-scan, and
    /// only the winner's value is decoded.
    pub fn resolve<Key: self::Key>(
        &self,
        key: &[u8],
    ) -> Result<Option<NoveltyOp<Value>>, DialogSearchTreeError> {
        let mut keys = self.keys::<Key>()?;
        let mut winner: Option<(usize, usize)> = None;
        let mut asserts = 0usize;
        while let Some((at, candidate)) = keys.next_key()? {
            let slot = asserts;
            // `keys()` validated every polarity byte as 0 or 1.
            if self.polarity.get(at).copied() == Some(1) {
                asserts += 1;
            }
            match candidate.cmp(key) {
                Ordering::Less => {}
                Ordering::Equal => winner = Some((at, slot)),
                Ordering::Greater => break,
            }
        }
        winner
            .map(|(at, slot)| self.op_with_slot(at, slot))
            .transpose()
    }

    /// Decodes the whole buffer to owned entries, in entry order.
    pub fn entries<Key: self::Key>(
        &self,
    ) -> Result<Vec<NoveltyEntry<Value>>, DialogSearchTreeError> {
        let mut out = Vec::with_capacity(self.count.to_native() as usize);
        self.append_entries::<Key>(&mut out)?;
        Ok(out)
    }

    /// Decodes the whole buffer to owned entries, appending onto `out`.
    pub fn append_entries<Key: self::Key>(
        &self,
        out: &mut Vec<NoveltyEntry<Value>>,
    ) -> Result<(), DialogSearchTreeError> {
        let mut keys = self.keys::<Key>()?;
        let mut slot = 0usize;
        while let Some((at, key)) = keys.next_key()? {
            let op = match self.polarity.get(at) {
                Some(0) => NoveltyOp::Retract,
                Some(1) => {
                    let value = self
                        .values
                        .get(slot)
                        .ok_or_else(|| malformed("Novelty value out of range"))?;
                    slot += 1;
                    NoveltyOp::Assert(into_owned::<Value>(value)?)
                }
                _ => return Err(malformed("Novelty polarity is neither assert nor retract")),
            };
            out.push(NoveltyEntry {
                key: key.to_vec(),
                op,
            });
        }
        Ok(())
    }
}

impl<Value> ArchivedSegment<Value>
where
    Value: self::Value,
{
    /// Number of entries in this segment.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether this segment holds no entries. Legitimate only as the empty
    /// tree's node as it was written before that node became an index (see
    /// `persist_empty_root`), which still reads as an empty tree; anywhere
    /// else a zero-entry segment violates the node invariant.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The archived value of the entry at `at`.
    pub fn value_at(&self, at: usize) -> Result<&Value::Archived, DialogSearchTreeError> {
        self.values
            .get(at)
            .ok_or_else(|| malformed("Segment entry out of range"))
    }

    /// The entry count claimed by the node's `count` field, validated against
    /// the rkyv-checked value table before it is used for anything — the raw
    /// integer arrives from untrusted bytes, so an unchecked large count is a
    /// pre-allocation exhaustion vector and a small one silently hides entries.
    fn checked_count(&self) -> Result<usize, DialogSearchTreeError> {
        let count = self.count.to_native() as usize;
        if count != self.values.len() {
            return Err(malformed("Segment count disagrees with its value table"));
        }
        Ok(count)
    }

    /// A streaming decoder over this segment's full keys, in entry order, for a
    /// given key schema. Borrows the archived columns and reconstructs each key
    /// into a single reused buffer — no owned-column deserialize, no row-major
    /// materialization, no per-entry allocation. This is the scan hot path; see
    /// [`StreamingLeaf`].
    pub fn keys<Key: self::Key>(&self) -> Result<StreamingLeaf<'_>, DialogSearchTreeError> {
        let count = self.checked_count()?;
        let schema = if self.layout == crate::MIXED_LAYOUT {
            crate::Schema::opaque()
        } else {
            Key::schema(self.layout)
        };
        let columns: Vec<_> = self.columns.iter().map(archived_column_slices).collect();
        StreamingLeaf::new(&schema, &columns, count)
    }

    /// Visit this segment's entries in order, handing each key and value to
    /// `visit`.
    ///
    /// Streams the keys and pairs each with its index-aligned value rather
    /// than materializing the leaf, so a caller that already holds the node
    /// can read its entries without a second walk of the tree to reach the
    /// same rows.
    pub fn for_each_entry<Key, Visit>(&self, mut visit: Visit) -> Result<(), DialogSearchTreeError>
    where
        Key: self::Key,
        Visit: FnMut(&[u8], &Value::Archived) -> Result<(), DialogSearchTreeError>,
    {
        let mut keys = self.keys::<Key>()?;
        while let Some((at, key)) = keys.next_key()? {
            let value = self
                .values
                .get(at)
                .ok_or_else(|| malformed("Segment value is out of range for its key"))?;
            visit(key, value)?;
        }
        Ok(())
    }

    /// The first (minimum) key of this segment, decoded to its bytes: one
    /// streaming step, no whole-leaf materialization.
    pub fn first_key<Key: self::Key>(&self) -> Result<Vec<u8>, DialogSearchTreeError> {
        self.keys::<Key>()?
            .next_key()?
            .map(|(_, key)| key.to_vec())
            .ok_or_else(|| malformed("Segment was unexpectedly empty"))
    }

    /// The last (maximum) key of this segment, decoded to its bytes: one
    /// streaming pass into a single reused buffer.
    pub fn last_key<Key: self::Key>(&self) -> Result<Vec<u8>, DialogSearchTreeError> {
        let mut keys = self.keys::<Key>()?;
        let mut last: Option<Vec<u8>> = None;
        while let Some((_, key)) = keys.next_key()? {
            match &mut last {
                Some(buffer) => {
                    buffer.clear();
                    buffer.extend_from_slice(key);
                }
                None => last = Some(key.to_vec()),
            }
        }
        last.ok_or_else(|| malformed("Segment was unexpectedly empty"))
    }

    /// Position of the entry whose key equals `probe`, or `None`. The keys
    /// stream in sorted order, so the walk stops at the first key past the
    /// probe — no row-major materialization, no owned-column deserialize, no
    /// per-entry allocation.
    pub fn find<Key: self::Key>(
        &self,
        probe: &[u8],
    ) -> Result<Option<usize>, DialogSearchTreeError> {
        let mut keys = self.keys::<Key>()?;
        while let Some((at, key)) = keys.next_key()? {
            match key.cmp(probe) {
                Ordering::Equal => return Ok(Some(at)),
                Ordering::Greater => return Ok(None),
                Ordering::Less => {}
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use anyhow::Result;
    use dialog_common::Blake3Hash;

    use crate::{
        ColumnData, Entry, Link, MIXED_LAYOUT, Manifest, NUMBER_BAND, NoveltyBuffer, NoveltyEntry,
        NoveltyOp, PersistentIndex, PersistentNode, PersistentNodeBody, PersistentSegment, Scale,
        TAGGED_LAYOUT,
    };

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    type TestNode = PersistentNode<[u8; 8], Vec<u8>>;

    fn key(text: &str) -> [u8; 8] {
        let mut bytes = [0u8; 8];
        bytes[..text.len()].copy_from_slice(text.as_bytes());
        bytes
    }

    fn segment_node(keys: &[[u8; 8]]) -> Result<TestNode> {
        let entries: Vec<Entry<[u8; 8], Vec<u8>>> = keys
            .iter()
            .map(|&key| Entry::new(key, key.to_vec()))
            .collect();
        let body = PersistentNodeBody::segment_from_entries(entries, Manifest::default())?;
        Ok(PersistentNode::try_from(&body)?)
    }

    fn index_node(separators: &[&[u8]]) -> Result<TestNode> {
        index_node_with_scales(separators, &vec![Scale::EMPTY; separators.len()])
    }

    fn index_node_with_scales(separators: &[&[u8]], scales: &[Scale]) -> Result<TestNode> {
        let links: Vec<Link> = separators
            .iter()
            .zip(scales)
            .map(|(separator, scale)| Link {
                separator: separator.to_vec().into(),
                node: Blake3Hash::hash(separator),
                scale: *scale,
            })
            .collect();
        let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::index_from_links::<[u8; 8]>(
            links,
            Vec::new(),
            Manifest::default(),
        )?;
        Ok(PersistentNode::try_from(&body)?)
    }

    /// A serialized segment decodes back to exactly the entries it encoded:
    /// keys in order via the cursor, values by position, bounds by decode.
    #[dialog_common::test]
    async fn it_round_trips_segments_through_the_coded_form() -> Result<()> {
        let keys: Vec<[u8; 8]> = (0..40u32).map(|i| key(&format!("k{i:05}"))).collect();
        let node = segment_node(&keys)?;
        let segment = node.as_segment()?;

        assert_eq!(segment.len(), keys.len());
        assert_eq!(segment.first_key::<[u8; 8]>()?, keys[0].to_vec());
        assert_eq!(
            segment.last_key::<[u8; 8]>()?,
            keys.last().unwrap().to_vec()
        );

        let mut decoded = segment.keys::<[u8; 8]>()?;
        for expected in &keys {
            let (at, bytes) = decoded.next_key()?.expect("entry present");
            assert_eq!(bytes, expected.to_vec());
            assert_eq!(segment.value_at(at)?.as_slice(), expected.as_slice());
        }
        assert!(decoded.next_key()?.is_none());

        for (at, key) in keys.iter().enumerate() {
            assert_eq!(segment.find::<[u8; 8]>(key.as_slice())?, Some(at));
        }
        assert_eq!(segment.find::<[u8; 8]>(b"absent!!")?, None);
        assert_eq!(segment.find::<[u8; 8]>(&[0xffu8; 8])?, None);
        assert_eq!(segment.find::<[u8; 8]>(&[0u8; 8])?, None);
        Ok(())
    }

    /// A serialized index materializes its links back exactly and routes
    /// probes to the last child whose separator is at or below the probe.
    #[dialog_common::test]
    async fn it_round_trips_indexes_and_routes_by_separator() -> Result<()> {
        let separators: Vec<&[u8]> = vec![b"", b"car", b"carpet", b"cat"];
        let node = index_node(&separators)?;
        let index = node.as_index()?;

        assert_eq!(index.len(), separators.len());
        for (at, separator) in separators.iter().enumerate() {
            assert_eq!(index.separator(at)?, separator.to_vec());
            assert_eq!(index.link_at(at)?.node, Blake3Hash::hash(separator));
        }

        assert_eq!(index.route(b"a")?, 0, "below every non-empty separator");
        assert_eq!(index.route(b"car")?, 1, "probe equal routes right-side");
        assert_eq!(index.route(b"carp")?, 1);
        assert_eq!(index.route(b"carpet")?, 2);
        assert_eq!(index.route(b"cat")?, 3);
        assert_eq!(index.route(b"zebra")?, 3);
        Ok(())
    }

    /// `children_spanning` returns exactly the children whose separator span
    /// intersects a query range, so a caller can prune the rest without
    /// descending. The children in this node are:
    ///   0: [   , car)   1: [car, carpet)   2: [carpet, cat)   3: [cat, +inf)
    #[dialog_common::test]
    async fn it_spans_the_children_a_range_touches() -> Result<()> {
        let separators: Vec<&[u8]> = vec![b"", b"car", b"carpet", b"cat"];
        let node = index_node(&separators)?;
        let index = node.as_index()?;

        // A range inside one child's span touches only that child.
        assert_eq!(index.children_spanning(b"card", b"care")?, 1..2);

        // A range straddling a separator touches both children.
        assert_eq!(index.children_spanning(b"card", b"caz")?, 1..4);

        // A range below every non-empty separator lands in the leftmost child.
        assert_eq!(index.children_spanning(b"aardvark", b"ant")?, 0..1);

        // A range above every separator touches only the last child.
        assert_eq!(index.children_spanning(b"dog", b"emu")?, 3..4);

        // The full key space touches every child.
        assert_eq!(index.children_spanning(b"", b"\xff")?, 0..4);

        // An empty or inverted range touches nothing.
        assert_eq!(index.children_spanning(b"car", b"car")?, 0..0);
        assert_eq!(index.children_spanning(b"cat", b"car")?, 0..0);
        Ok(())
    }

    /// A separator exactly equal to the exclusive upper bound must not pull in
    /// the child it opens: that child holds only keys `>= upper`, which the
    /// half-open range excludes.
    #[dialog_common::test]
    async fn it_excludes_a_child_opened_by_the_exclusive_bound() -> Result<()> {
        let separators: Vec<&[u8]> = vec![b"", b"m", b"t"];
        let node = index_node(&separators)?; // 0:[,m) 1:[m,t) 2:[t,+inf)
        let index = node.as_index()?;

        // upper == "m": child 1 opens at "m" and holds nothing below it.
        assert_eq!(index.children_spanning(b"a", b"m")?, 0..1);
        // upper == "t": child 2 opens at "t"; excluded.
        assert_eq!(index.children_spanning(b"a", b"t")?, 0..2);
        // Just past "t" pulls the last child back in.
        assert_eq!(index.children_spanning(b"a", b"t\x00")?, 0..3);
        Ok(())
    }

    /// `range_scale` sums the scales of exactly the touched children, giving a
    /// range cardinality estimate from a single node read.
    #[dialog_common::test]
    async fn it_estimates_range_cardinality_from_one_node() -> Result<()> {
        let separators: Vec<&[u8]> = vec![b"", b"car", b"carpet", b"cat"];
        // Child subtree sizes, exact in the exact region so the sums are
        // predictable: 10, 20, 5, 40.
        let scales = [Scale::of(10), Scale::of(20), Scale::of(5), Scale::of(40)];
        let node = index_node_with_scales(&separators, &scales)?;
        let index = node.as_index()?;

        // One child: ~20.
        assert_eq!(index.range_scale(b"card", b"care")?.estimate(), 20);

        // Children 1..4: 20 + 5 + 40 = 65, then rounded up by the scale
        // encoding, so at least 65 and within a step above.
        let est = index.range_scale(b"card", b"caz")?.estimate();
        assert!(
            (65..=73).contains(&est),
            "range scale was {est}, expected ~65"
        );

        // Whole space: 10 + 20 + 5 + 40 = 75.
        let all = index.range_scale(b"", b"\xff")?.estimate();
        assert!((75..=85).contains(&all), "full range scale was {all}");

        // Empty range: zero.
        assert_eq!(index.range_scale(b"car", b"car")?.estimate(), 0);
        Ok(())
    }

    /// Soundness: `children_spanning` must never exclude a child that could
    /// hold a key in the range. The invariant that guarantees a caller never
    /// misses data is that for every child index `i`, if that child's span
    /// intersects `[lo, hi)` then `i` is in `children_spanning(lo, hi)`. Here
    /// we assert the contrapositive directly against `route`: every key that
    /// routes into the range's interior lands inside the spanned children.
    #[dialog_common::test]
    async fn it_never_excludes_a_child_that_could_match() -> Result<()> {
        let separators: Vec<&[u8]> = vec![b"", b"d", b"h", b"m", b"s", b"w"];
        let node = index_node(&separators)?;
        let index = node.as_index()?;

        // Probe a spread of range endpoints, including ones that coincide with
        // separators and ones that fall between them.
        let points: &[&[u8]] = &[
            b"a", b"c", b"d", b"da", b"g", b"h", b"k", b"m", b"ma", b"r", b"s", b"v", b"w", b"z",
        ];

        for (i, lo) in points.iter().enumerate() {
            for hi in &points[i..] {
                let span = index.children_spanning(lo, hi)?;

                // Every key at or above lo and below hi must route into the
                // span. Route(lo) is the lower witness; the child just below
                // route(hi-ish) is the upper witness. Check both endpoints and
                // a scattering of interior separators.
                if lo < hi {
                    let low_child = index.route(lo)?;
                    assert!(
                        span.contains(&low_child),
                        "lo={lo:?} routes to child {low_child}, not in {span:?}"
                    );

                    // Any separator strictly inside [lo, hi) names a child that
                    // holds keys in range; it must be spanned.
                    for at in 0..index.len() {
                        let sep = index.separator(at)?;
                        if sep.as_slice() >= *lo && sep.as_slice() < *hi {
                            assert!(
                                span.contains(&at),
                                "separator {sep:?} (child {at}) is in [{lo:?},{hi:?}) \
                                 but child not spanned by {span:?}"
                            );
                        }
                    }
                } else {
                    assert!(span.is_empty(), "empty range must span nothing");
                }
            }
        }
        Ok(())
    }

    /// Malformed offset tables are rejected with errors at access, never a
    /// panic: nodes arrive from untrusted peers.
    #[dialog_common::test]
    async fn it_rejects_malformed_index_tables() -> Result<()> {
        // Non-monotone ends.
        let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::from_index(
            PersistentIndex {
                prefix: vec![],
                suffixes: b"abcd".to_vec(),
                ends: vec![3, 1],
                hashes: vec![Blake3Hash::hash(b"x"), Blake3Hash::hash(b"y")],
                scales: vec![Scale::of(1), Scale::of(1)],
                novelty: Vec::new(),
            },
            Manifest::default(),
        );
        let node = TestNode::try_from(&body)?;
        assert!(node.as_index()?.separator(1).is_err());
        assert!(node.as_index()?.route(b"b").is_err());

        // End offset past the suffix table.
        let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::from_index(
            PersistentIndex {
                prefix: vec![],
                suffixes: b"ab".to_vec(),
                ends: vec![9],
                hashes: vec![Blake3Hash::hash(b"x")],
                scales: vec![Scale::of(1)],
                novelty: Vec::new(),
            },
            Manifest::default(),
        );
        let node = TestNode::try_from(&body)?;
        assert!(node.as_index()?.separator(0).is_err());
        Ok(())
    }

    /// A scales column shorter than the child list is malformed input, not a
    /// panic: like every other column, it arrives from untrusted peers and
    /// must fail at access.
    #[dialog_common::test]
    async fn it_rejects_a_truncated_scales_column() -> Result<()> {
        let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::from_index(
            PersistentIndex {
                prefix: vec![],
                suffixes: b"ab".to_vec(),
                ends: vec![1, 2],
                hashes: vec![Blake3Hash::hash(b"x"), Blake3Hash::hash(b"y")],
                scales: vec![Scale::of(1)],
                novelty: Vec::new(),
            },
            Manifest::default(),
        );
        let node = TestNode::try_from(&body)?;

        assert!(node.as_index()?.scale_at(0).is_ok());
        assert!(
            node.as_index()?.scale_at(1).is_err(),
            "a child with no scale must error, not panic or read past the column"
        );
        assert!(node.as_index()?.link_at(1).is_err());
        Ok(())
    }

    /// A malformed arena column (truncated front-coded record) errors at
    /// decode rather than panicking: nodes arrive from untrusted peers.
    #[dialog_common::test]
    async fn it_rejects_malformed_segment_columns() -> Result<()> {
        // One opaque arena column whose stream is a truncated varint, but a
        // value table claiming two entries.
        let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::from_segment(
            PersistentSegment {
                count: 2,
                layout: 0,
                columns: vec![ColumnData::Arena {
                    prefix: vec![],
                    stream: vec![0x80],
                }],
                values: vec![vec![1], vec![2]],
            },
            Manifest::default(),
        );
        let node = TestNode::try_from(&body)?;
        let segment = node.as_segment()?;
        // The streaming decoder constructs lazily, so its error surfaces on
        // the first key read; the materializing paths error outright. Each
        // path is asserted on its own so none can silently rot.
        let mut keys = segment.keys::<[u8; 8]>()?;
        assert!(keys.next_key().is_err());
        assert!(segment.first_key::<[u8; 8]>().is_err());
        assert!(segment.last_key::<[u8; 8]>().is_err());
        assert!(segment.find::<[u8; 8]>(b"anything").is_err());
        Ok(())
    }

    /// A malformed dictionary column — non-monotone table ends, an end past
    /// the table, or an index past the dictionary — errors at decode rather
    /// than panicking. Driven through the streaming decoder (the only read
    /// path) with a dictionary schema (the opaque test-key schema is
    /// arena-only).
    #[dialog_common::test]
    async fn it_rejects_malformed_dictionary_columns() -> Result<()> {
        use crate::{Column, ColumnSlices, Component, Schema, StreamingLeaf};

        static DICTIONARY_SCHEMA: &[Component] = &[Component {
            column: Column::Dictionary,
            width: None,
        }];
        let schema = Schema::new(DICTIONARY_SCHEMA);

        // Streams every entry of a single-column leaf, surfacing whichever
        // error the decoder raises at construction or during the walk.
        fn drain(
            schema: &Schema,
            column: ColumnSlices<'_>,
            count: usize,
        ) -> Result<(), crate::DialogSearchTreeError> {
            let mut leaf = StreamingLeaf::new(schema, std::slice::from_ref(&column), count)?;
            while leaf.next_key()?.is_some() {}
            Ok(())
        }

        // Non-monotone ends.
        let column = ColumnSlices::Dictionary {
            table: b"abcd",
            table_ends: &[3, 1],
            indices: &[0, 1],
        };
        assert!(drain(&schema, column, 2).is_err());

        // End past the table.
        let column = ColumnSlices::Dictionary {
            table: b"ab",
            table_ends: &[9],
            indices: &[0, 0],
        };
        assert!(drain(&schema, column, 2).is_err());

        // Index past the dictionary.
        let column = ColumnSlices::Dictionary {
            table: b"ab",
            table_ends: &[2],
            indices: &[1, 1],
        };
        assert!(drain(&schema, column, 2).is_err());
        Ok(())
    }

    /// Content addressing requires canonical bytes: two nodes built from
    /// equal logical content must serialize byte-identically, for segments
    /// and indexes alike.
    #[dialog_common::test]
    async fn it_serializes_equal_content_to_equal_bytes() -> Result<()> {
        let keys: Vec<[u8; 8]> = (0..30u32).map(|i| key(&format!("k{i:04}"))).collect();
        let a = segment_node(&keys)?;
        let b = segment_node(&keys)?;
        assert_eq!(a.hash(), b.hash(), "equal segments hash equally");

        let separators: Vec<&[u8]> = vec![b"", b"dog", b"dot", b"how"];
        let a = index_node(&separators)?;
        let b = index_node(&separators)?;
        assert_eq!(a.hash(), b.hash(), "equal indexes hash equally");
        Ok(())
    }

    /// A segment whose `count` disagrees with its value table is corrupt and
    /// must error at access, never silently hide entries (count too small
    /// truncates scans) or pre-allocate by the claimed count (count too large
    /// is a memory-exhaustion vector before any bounds check).
    #[dialog_common::test]
    async fn it_rejects_a_count_that_disagrees_with_the_value_table() -> Result<()> {
        // A well-formed two-entry segment, re-stamped with count: 1. Today the
        // decode paths trust `count` and silently drop the second entry.
        let entries: Vec<Entry<[u8; 8], Vec<u8>>> = [key("a"), key("b")]
            .into_iter()
            .map(|k| Entry::new(k, k.to_vec()))
            .collect();
        let body = PersistentNodeBody::segment_from_entries(entries, Manifest::default())?;
        let Some(mut segment) = body.into_segment() else {
            panic!("expected a segment body");
        };
        segment.count = 1;
        let node = TestNode::try_from(&PersistentNodeBody::from_segment(
            segment,
            Manifest::default(),
        ))?;
        let segment = node.as_segment()?;
        assert!(segment.keys::<[u8; 8]>().is_err());
        assert!(segment.first_key::<[u8; 8]>().is_err());
        assert!(segment.last_key::<[u8; 8]>().is_err());
        assert!(segment.find::<[u8; 8]>(key("b").as_slice()).is_err());

        // A hostile count with a tiny value table must error before any
        // count-sized allocation happens (u32::MAX would be ~100 GB of row
        // spine if trusted).
        let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::from_segment(
            PersistentSegment {
                count: u32::MAX,
                layout: 0,
                columns: vec![ColumnData::Arena {
                    prefix: vec![],
                    stream: vec![],
                }],
                values: vec![],
            },
            Manifest::default(),
        );
        let node = TestNode::try_from(&body)?;
        let segment = node.as_segment()?;
        assert!(segment.keys::<[u8; 8]>().is_err());
        assert!(segment.first_key::<[u8; 8]>().is_err());
        assert!(segment.find::<[u8; 8]>(b"anything").is_err());
        Ok(())
    }

    /// A key that splits into another number of slices than its layout's
    /// schema has components (two slices under the default one-component
    /// schema here; a stored key its key type cannot read, in practice) does
    /// not fit the layout: the segment keeps the keys whole under the opaque
    /// schema ([`MIXED_LAYOUT`]) rather than failing, and rather than
    /// silently dropping a surplus slice from the content-addressed node
    /// bytes. The key reads back whole.
    #[dialog_common::test]
    async fn it_keeps_keys_whole_whose_components_do_not_fit_their_schema() -> Result<()> {
        #[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
        struct BadKey([u8; 4]);
        impl AsRef<[u8]> for BadKey {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        impl crate::Key for BadKey {
            fn try_from_bytes(bytes: &[u8]) -> Result<Self, crate::DialogSearchTreeError> {
                Ok(BadKey(bytes.try_into().map_err(|_| {
                    crate::DialogSearchTreeError::Encoding("bad key length".into())
                })?))
            }
            fn min() -> Self {
                BadKey([u8::MIN; 4])
            }
            fn max() -> Self {
                BadKey([u8::MAX; 4])
            }
            // Two slices, but `schema` stays the default single-component
            // opaque layout: the contract violation under test.
            fn components<'a>(&'a self, out: &mut Vec<&'a [u8]>) {
                out.push(&self.0[..2]);
                out.push(&self.0[2..]);
            }

            fn components_of<'a>(
                bytes: &'a [u8],
                _layout: u8,
                out: &mut Vec<&'a [u8]>,
            ) -> Result<(), crate::DialogSearchTreeError> {
                out.push(&bytes[..2]);
                out.push(&bytes[2..]);
                Ok(())
            }
        }

        let entries = vec![
            Entry::new(BadKey([1, 2, 3, 4]), vec![0u8]),
            Entry::new(BadKey([1, 2, 3, 5]), vec![1u8]),
        ];
        let segment = PersistentSegment::from_entries(entries.clone())?;
        assert_eq!(segment.layout, MIXED_LAYOUT);
        assert_eq!(segment.columns.len(), 1, "one whole-key column");

        let body = PersistentNodeBody::segment_from_entries(entries, Manifest::default())?;
        let node: PersistentNode<BadKey, Vec<u8>> = PersistentNode::try_from(&body)?;
        let segment = node.as_segment()?;
        let mut decoded = segment.keys::<BadKey>()?;
        for expected in [[1, 2, 3, 4], [1, 2, 3, 5]] {
            let (_, bytes) = decoded.next_key()?.expect("entry present");
            assert_eq!(bytes, expected.to_vec());
        }
        assert!(decoded.next_key()?.is_none());
        Ok(())
    }

    /// Every persisted node carries the tree's manifest in its bytes, readable
    /// from the node alone: a segment and an index both round-trip the default
    /// manifest through serialization.
    #[dialog_common::test]
    async fn it_persists_the_manifest_in_every_node() -> Result<()> {
        let segment = segment_node(&[key("a"), key("b")])?;
        assert_eq!(segment.manifest()?, Manifest::default());

        let index = index_node(&[b"", b"m"])?;
        assert_eq!(index.manifest()?, Manifest::default());
        Ok(())
    }

    /// A NON-default manifest survives serialization, proving the manifest is
    /// real per-node data, not a compile-time constant read back.
    #[dialog_common::test]
    async fn it_round_trips_a_non_default_manifest() -> Result<()> {
        let manifest = Manifest {
            fanout_n: 4,
            max_separator: 128,
            inline_n: 64,
            spill_prefix: 16,
            max_segment: 4096,
            frame_ceiling_factor: 2,
            anchor_selector: 0,
            entry_overhead: 48,
            key_overhead: 24,
            link_overhead: 8,
            ..Manifest::default()
        };
        let entries: Vec<Entry<[u8; 8], Vec<u8>>> = [key("x")]
            .into_iter()
            .map(|k| Entry::new(k, k.to_vec()))
            .collect();
        let body = PersistentNodeBody::segment_from_entries(entries, manifest.clone())?;
        let node = TestNode::try_from(&body)?;
        assert_eq!(node.manifest()?, manifest);
        Ok(())
    }

    /// A node is written in the tagged layout: version, kind, header length,
    /// the manifest's fields, zero padding to 16 bytes, then the body. The
    /// default manifest writes one field, the number band (`value_encoding`,
    /// code `0x05`, value 1), which is what a build before the band trips
    /// on; the table defaults write no fields at all.
    #[dialog_common::test]
    async fn it_writes_the_tagged_layout() -> Result<()> {
        let segment = segment_node(&[key("a")])?;
        assert_eq!(segment.layout_version(), TAGGED_LAYOUT);
        assert_eq!(
            &segment.buffer()?.as_ref()[..16],
            &[
                2,
                0,
                3,
                0x05,
                1,
                NUMBER_BAND as u8,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0
            ]
        );

        let index = index_node(&[b"", b"m"])?;
        assert_eq!(index.layout_version(), TAGGED_LAYOUT);
        assert_eq!(
            &index.buffer()?.as_ref()[..6],
            &[2, 1, 3, 0x05, 1, NUMBER_BAND as u8]
        );

        let manifest = Manifest {
            fanout_n: 4,
            ..Manifest::decode(&[])?
        };
        let entries = vec![Entry::new(key("a"), vec![1])];
        let body = PersistentNodeBody::segment_from_entries(entries, manifest.clone())?;
        let node = TestNode::try_from(&body)?;
        assert_eq!(
            &node.buffer()?.as_ref()[..16],
            &[2, 0, 3, 0x02, 1, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
        );
        let read = TestNode::try_from(node.buffer()?.clone())?;
        assert_eq!(read.layout_version(), TAGGED_LAYOUT);
        assert_eq!(read.manifest()?, manifest);
        Ok(())
    }

    /// The default-manifest segment's bytes with its 16-byte prelude replaced
    /// by one carrying `fields`, which must fit before the 16-byte boundary.
    fn with_fields(fields: &[u8]) -> Result<crate::Buffer> {
        let node = segment_node(&[key("a")])?;
        let mut bytes = node.buffer()?.as_ref().to_vec();
        let mut prelude = vec![2, 0, fields.len() as u8];
        prelude.extend_from_slice(fields);
        assert!(prelude.len() <= 16);
        prelude.resize(16, 0);
        bytes[..16].copy_from_slice(&prelude);
        Ok(crate::Buffer::from(bytes))
    }

    /// A field this build does not know is kept when it only shapes the tree
    /// (even code) and written back when the node is re-encoded; one that
    /// decides how data is read (odd code) makes the node unreadable.
    #[dialog_common::test]
    async fn it_keeps_unknown_shape_fields_and_refuses_unknown_critical_ones() -> Result<()> {
        let node = TestNode::try_from(with_fields(&[0x40, 1, 7])?)?;
        let manifest = node.manifest()?;
        assert_eq!(
            manifest.extensions.iter().collect::<Vec<_>>(),
            vec![(0x40, &[7u8][..])]
        );

        let entries = vec![Entry::new(key("b"), vec![2])];
        let rewritten = TestNode::try_from(&PersistentNodeBody::segment_from_entries(
            entries, manifest,
        )?)?;
        assert_eq!(&rewritten.buffer()?.as_ref()[..6], &[2, 0, 3, 0x40, 1, 7]);

        assert!(TestNode::try_from(with_fields(&[0x41, 1, 7])?).is_err());
        Ok(())
    }

    /// Bytes that are not exactly a tagged node are not read as one: padding
    /// must be zero, and fields must be canonical.
    #[dialog_common::test]
    async fn it_refuses_a_malformed_prelude() -> Result<()> {
        let node = segment_node(&[key("a")])?;
        let mut bytes = node.buffer()?.as_ref().to_vec();
        bytes[15] = 1;
        assert!(TestNode::try_from(crate::Buffer::from(bytes)).is_err());

        // fanout_n written with its default value is not canonical.
        assert!(TestNode::try_from(with_fields(&[0x02, 1, 8])?).is_err());
        Ok(())
    }

    fn assert_op(text: &str, value: Vec<u8>) -> NoveltyEntry<Vec<u8>> {
        NoveltyEntry {
            key: key(text).to_vec(),
            op: NoveltyOp::Assert(value),
        }
    }

    fn retract_op(text: &str) -> NoveltyEntry<Vec<u8>> {
        NoveltyEntry {
            key: key(text).to_vec(),
            op: NoveltyOp::Retract,
        }
    }

    fn buffered_index_node(
        separators: &[&[u8]],
        novelty: Vec<NoveltyEntry<Vec<u8>>>,
    ) -> Result<TestNode> {
        let links: Vec<Link> = separators
            .iter()
            .map(|separator| Link {
                separator: separator.to_vec().into(),
                node: Blake3Hash::hash(separator),
                scale: Scale::EMPTY,
            })
            .collect();
        let body: PersistentNodeBody<Vec<u8>> =
            PersistentNodeBody::index_from_links::<[u8; 8]>(links, novelty, Manifest::default())?;
        Ok(PersistentNode::try_from(&body)?)
    }

    /// The novelty region round-trips through the columnar coded form exactly:
    /// asserts (including a value past any inline threshold), retracts, and an
    /// equal-key run with the newest op last all decode back identically, and
    /// each op lands in the buffer of exactly the link that routes it.
    #[dialog_common::test]
    async fn it_round_trips_per_link_novelty_through_the_coded_form() -> Result<()> {
        let novelty = vec![
            assert_op("aa", vec![1]),
            retract_op("ab"),
            assert_op("gg", vec![7; 5000]),
            assert_op("gh", vec![2]),
            retract_op("gh"),
            assert_op("zz", vec![9]),
        ];
        let node = buffered_index_node(&[b"", b"g", b"n"], novelty.clone())?;
        let index = node.as_index()?;

        assert_eq!(index.novelty_len(), novelty.len());

        // Every op sits in the buffer of the link `route` picks for its key.
        for entry in &novelty {
            let at = index.route(&entry.key)?;
            let decoded = index.link_novelty::<[u8; 8]>(at)?;
            assert!(
                decoded.contains(entry),
                "op for {:?} must ride link {at}",
                entry.key
            );
        }

        // Per-link grouping is the flush partition: [aa, ab | gg, gh, gh | zz].
        assert_eq!(index.link_novelty::<[u8; 8]>(0)?, novelty[0..2].to_vec());
        assert_eq!(index.link_novelty::<[u8; 8]>(1)?, novelty[2..5].to_vec());
        assert_eq!(index.link_novelty::<[u8; 8]>(2)?, novelty[5..6].to_vec());

        // The concatenation in child order reproduces the flat sorted buffer
        // exactly: same keys, same ops, same order (newest-last preserved).
        assert_eq!(index.all_novelty::<[u8; 8]>()?, novelty);
        Ok(())
    }

    /// An op sorting below every separator clamps into the leftmost link's
    /// buffer, matching how routing and a flush clamp it, and still decodes.
    #[dialog_common::test]
    async fn it_clamps_below_all_separators_novelty_into_the_leftmost_link() -> Result<()> {
        let below_all = assert_op("aa", vec![3]);
        let node = buffered_index_node(&[b"c", b"g"], vec![below_all.clone()])?;
        let index = node.as_index()?;

        assert_eq!(index.route(&below_all.key)?, 0, "routing clamps to child 0");
        assert_eq!(index.link_novelty::<[u8; 8]>(0)?, vec![below_all.clone()]);
        assert_eq!(index.all_novelty::<[u8; 8]>()?, vec![below_all]);
        Ok(())
    }

    /// Equal novelty serializes to equal bytes (the buffers are part of the
    /// content address), an empty buffer set is byte-identical to a canonical
    /// index, and decoding then re-encoding is the identity.
    #[dialog_common::test]
    async fn it_encodes_novelty_canonically() -> Result<()> {
        let novelty = vec![
            assert_op("bb", vec![1]),
            retract_op("dd"),
            assert_op("hh", vec![2]),
        ];
        let separators: Vec<&[u8]> = vec![b"", b"g"];

        let a = buffered_index_node(&separators, novelty.clone())?;
        let b = buffered_index_node(&separators, novelty.clone())?;
        assert_eq!(a.hash(), b.hash(), "equal buffered indexes hash equally");

        // Decode-then-re-encode is the identity on the node bytes.
        let decoded = a.as_index()?.all_novelty::<[u8; 8]>()?;
        let again = buffered_index_node(&separators, decoded)?;
        assert_eq!(a.hash(), again.hash(), "re-encoding a decode is identity");

        // All-empty buffers are THE canonical form: byte-identical to an
        // index built with no novelty at all.
        let flushed = buffered_index_node(&separators, Vec::new())?;
        let canonical = index_node(&separators)?;
        assert_eq!(
            flushed.hash(),
            canonical.hash(),
            "empty buffers must be byte-identical to the canonical index"
        );
        Ok(())
    }

    /// A key type whose layout is tag-dispatched: a single-tag buffer encodes
    /// under that tag's schema, and a buffer straddling two tags falls back to
    /// the opaque whole-key schema under MIXED_LAYOUT; both decode back
    /// exactly.
    #[dialog_common::test]
    async fn it_encodes_straddling_novelty_under_the_mixed_layout() -> Result<()> {
        use crate::{Component, DialogSearchTreeError, Key, Schema};

        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        struct TaggedKey([u8; 4]);

        const LAYOUT0: &[Component] = &[
            Component::dictionary(1),
            Component::arena(2),
            Component::dictionary(1),
        ];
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

        let entry = |bytes: [u8; 4], op: NoveltyOp<Vec<u8>>| NoveltyEntry {
            key: bytes.to_vec(),
            op,
        };

        // A single-tag buffer encodes under that tag's own schema.
        let uniform = vec![
            entry([0, 1, 1, 0], NoveltyOp::Assert(vec![1])),
            entry([0, 2, 2, 1], NoveltyOp::Retract),
        ];
        let buffer = NoveltyBuffer::from_entries::<TaggedKey>(0, uniform.clone())?;
        assert_eq!(buffer.layout, 0);
        assert_eq!(buffer.columns.len(), 3, "one column per schema component");

        // A buffer straddling both tags falls back to the opaque whole-key
        // schema under MIXED_LAYOUT.
        let straddling = vec![
            entry([0, 1, 1, 0], NoveltyOp::Assert(vec![1])),
            entry([1, 2, 2, 1], NoveltyOp::Assert(vec![2])),
        ];
        let buffer = NoveltyBuffer::from_entries::<TaggedKey>(0, straddling.clone())?;
        assert_eq!(buffer.layout, MIXED_LAYOUT);
        assert_eq!(buffer.columns.len(), 1, "opaque schema has one column");

        // Both forms round-trip exactly through the archived node bytes.
        for novelty in [uniform, straddling] {
            let links = vec![Link {
                separator: Vec::new().into(),
                node: Blake3Hash::hash(b"child"),
                scale: Scale::EMPTY,
            }];
            let body: PersistentNodeBody<Vec<u8>> = PersistentNodeBody::index_from_links::<
                TaggedKey,
            >(
                links, novelty.clone(), Manifest::default()
            )?;
            let node: PersistentNode<TaggedKey, Vec<u8>> = PersistentNode::try_from(&body)?;
            assert_eq!(node.as_index()?.all_novelty::<TaggedKey>()?, novelty);
        }
        Ok(())
    }

    /// Malformed novelty buffers — a polarity byte that is neither assert nor
    /// retract, a count disagreeing with the polarity column, a value table
    /// disagreeing with the polarity column, and buffers out of child order —
    /// error at access rather than panicking or silently misreading: nodes
    /// arrive from untrusted peers.
    #[dialog_common::test]
    async fn it_rejects_malformed_novelty_buffers() -> Result<()> {
        let well_formed = |novelty: Vec<NoveltyBuffer<Vec<u8>>>| -> Result<TestNode> {
            let mut index = PersistentIndex::from_links(vec![
                Link {
                    separator: b"".to_vec().into(),
                    node: Blake3Hash::hash(b"left"),
                    scale: Scale::EMPTY,
                },
                Link {
                    separator: b"g".to_vec().into(),
                    node: Blake3Hash::hash(b"right"),
                    scale: Scale::EMPTY,
                },
            ]);
            index.novelty = novelty;
            let body: PersistentNodeBody<Vec<u8>> =
                PersistentNodeBody::from_index(index, Manifest::default());
            Ok(TestNode::try_from(&body)?)
        };
        let buffer = |child: u32| {
            NoveltyBuffer::from_entries::<[u8; 8]>(child, vec![assert_op("aa", vec![1])])
                .expect("a one-op buffer encodes")
        };

        // Polarity byte outside {0, 1}.
        let mut bad = buffer(0);
        bad.polarity = vec![2];
        let node = well_formed(vec![bad])?;
        assert!(node.as_index()?.link_novelty::<[u8; 8]>(0).is_err());
        assert!(node.as_index()?.all_novelty::<[u8; 8]>().is_err());

        // Count disagrees with the polarity column.
        let mut bad = buffer(0);
        bad.count = 9;
        let node = well_formed(vec![bad])?;
        assert!(node.as_index()?.link_novelty::<[u8; 8]>(0).is_err());

        // Value table disagrees with the polarity column (an assert with no
        // value to read).
        let mut bad = buffer(0);
        bad.values.clear();
        let node = well_formed(vec![bad])?;
        assert!(node.as_index()?.link_novelty::<[u8; 8]>(0).is_err());

        // Buffers out of ascending child order break the sorted-concatenation
        // invariant and must be rejected, not silently yielded unsorted.
        let node = well_formed(vec![buffer(1), buffer(0)])?;
        assert!(node.as_index()?.all_novelty::<[u8; 8]>().is_err());

        // A buffer naming a child past the link table is corrupt.
        let node = well_formed(vec![buffer(7)])?;
        assert!(node.as_index()?.all_novelty::<[u8; 8]>().is_err());
        Ok(())
    }
}

/// How many novelty buffers this thread has decoded, for tests that pin a
/// walk which must decode none. Per thread, so tests running side by side
/// on their own threads do not see each other's decodes.
#[cfg(any(test, feature = "helpers"))]
pub(crate) mod buffer_decodes {
    use std::cell::Cell;

    thread_local! {
        pub(crate) static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// The decodes so far on this thread.
    pub(crate) fn count() -> usize {
        COUNT.with(Cell::get)
    }
}
