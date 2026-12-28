//! Which of several key ranges holds fewest entries, told from the nodes a
//! scan of that range reads first.

use dialog_capability::Provider;
use dialog_common::{Blake3Hash, ConditionalSync};
use futures_util::future::try_join_all;

use rkyv::{
    bytecheck::CheckBytes,
    rancor::Strategy,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

use crate::nodes::{Preload, Read};
use crate::{DialogSearchTreeError, Key, PersistentNode, Reading, Value};

/// A child an edge of the range cuts, still to be read, and at most how
/// many entries it holds.
#[derive(Debug, Clone)]
struct Edge {
    node: Blake3Hash,
    most: u64,
}

/// How much of one tree lies in the half-open key range `[lower, upper)`, as
/// far as the nodes read of it say.
///
/// A range is read a level at a time, and only while it runs through one
/// node or two of a level. Those are all that a scan of it reads there, so
/// what is read here the scan finds held, and it waited for nothing it would
/// not have waited for. A range that covers a node whole is not read any
/// further: a scan asks for all of its nodes at once, and one that had read
/// the outer two before would ask for the rest a round trip late.
///
/// What it says is advisory, as a [`Scale`](crate::Scale) is, and writes
/// still buffered above their leaf are not counted.
#[derive(Debug, Clone)]
pub struct RangeExtent {
    reading: Reading,
    lower: Vec<u8>,
    upper: Vec<u8>,
    /// Entries known to lie in the range.
    least: u64,
    /// The nodes to read next: one while both edges run through it, two from
    /// where they part, none once the range is read or left.
    edges: Vec<Edge>,
    /// Whether the range covers a node whole, which `edges` are beside.
    spread: bool,
}

impl RangeExtent {
    /// The range `[lower, upper)` of the tree whose stored root is `root`,
    /// if it has one, of which nothing is read yet.
    pub(crate) fn new(
        root: Option<&Blake3Hash>,
        reading: Reading,
        lower: Vec<u8>,
        upper: Vec<u8>,
    ) -> Self {
        let edges = root.map(|root| Edge {
            node: root.clone(),
            most: u64::MAX,
        });
        Self {
            reading,
            lower,
            upper,
            least: 0,
            edges: edges.into_iter().collect(),
            spread: false,
        }
    }

    /// At most how many entries the range holds.
    fn most(&self) -> u64 {
        self.edges
            .iter()
            .fold(self.least, |most, edge| most.saturating_add(edge.most))
    }

    /// Whether another level of it can be read without reading what a scan
    /// reads later.
    fn is_open(&self) -> bool {
        !self.spread && !self.edges.is_empty()
    }

    /// Read the next level, where it [is open](Self::is_open).
    async fn descend<K, V, Env>(&mut self, storage: &Env) -> Result<(), DialogSearchTreeError>
    where
        K: Key,
        V: Value,
        V::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        Env: Provider<Read<PersistentNode<K, V>>>
            + Provider<Preload<PersistentNode<K, V>>>
            + ConditionalSync,
    {
        if !self.is_open() {
            return Ok(());
        }
        let reading = &self.reading;
        let nodes = self
            .edges
            .iter()
            .map(|edge| reading.node::<PersistentNode<K, V>, _>(storage, &edge.node));
        let nodes = try_join_all(nodes).await?;
        self.edges.clear();
        for node in nodes {
            let Ok(index) = node.as_index() else {
                let segment = node.as_segment()?;
                let mut keys = segment.keys::<K>()?;
                while let Some((_, key)) = keys.next_key()? {
                    if key >= self.upper.as_slice() {
                        break;
                    }
                    self.least += u64::from(key >= self.lower.as_slice());
                }
                continue;
            };
            // Each child whose keys may reach into the range. One between two
            // others of them lies in it whole.
            let spanned = index.children_spanning(&self.lower, &self.upper)?;
            let (start, end) = (spanned.start, spanned.end);
            for at in spanned {
                let most = index.scale_at(at)?.estimate();
                if at > start && at + 1 < end {
                    self.least = self.least.saturating_add(most);
                    self.spread = true;
                } else {
                    let node = index.hash_at(at)?.clone();
                    self.edges.push(Edge { node, most });
                }
            }
        }
        // Two nodes of a level, each of which goes on in two of the next.
        self.spread |= self.edges.len() > 2;
        Ok(())
    }

    /// Whether this is sure to hold no more than `other`, a range of the same
    /// tree read as far as this one.
    fn within(&self, other: &Self) -> bool {
        self.most() <= other.least || (!self.spread && other.spread)
    }
}

/// What several reads each cover, every one of them a range in each of the
/// same trees, as one is that is read over several layers.
#[derive(Debug, Clone, Default)]
pub struct Extents {
    reads: Vec<Vec<RangeExtent>>,
}

impl Extents {
    /// The extents of `reads`. Each names the same trees in the same order.
    pub fn new(reads: Vec<Vec<RangeExtent>>) -> Self {
        Self { reads }
    }

    /// The read that finds fewest entries, the first of several that find
    /// alike; none where there is no read.
    ///
    /// All go down together, a level of every tree in a round trip, and stop
    /// where one is known to find no more than any other. So of the one that
    /// is answered nothing was read that a scan of it does not read, and of
    /// each other no more than the way down to it and the leaves it begins
    /// and ends on.
    pub async fn narrowest<K, V, Env>(
        mut self,
        storage: &Env,
    ) -> Result<Option<usize>, DialogSearchTreeError>
    where
        K: Key,
        V: Value,
        V::Archived: for<'a> CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        Env: Provider<Read<PersistentNode<K, V>>>
            + Provider<Preload<PersistentNode<K, V>>>
            + ConditionalSync,
    {
        loop {
            if let Some(first) = self.decided() {
                return Ok(Some(first));
            }
            let ranges = self.reads.iter_mut().flatten();
            let level: Vec<_> = ranges
                .filter(|range| range.is_open())
                .map(|range| range.descend::<K, V, Env>(storage))
                .collect();
            if level.is_empty() {
                drop(level);
                return Ok(self.smallest());
            }
            try_join_all(level).await?;
        }
    }

    /// The read that finds fewest as far as is known, the first of several.
    fn smallest(&self) -> Option<usize> {
        let size = |read: &[RangeExtent]| {
            read.iter()
                .fold(0u64, |size, range| size.saturating_add(range.most()))
        };
        let sizes = self.reads.iter().map(|read| size(read)).enumerate();
        sizes
            .min_by_key(|(at, size)| (*size, *at))
            .map(|(at, _)| at)
    }

    /// The read that is sure to find no more than any other, in each tree.
    fn decided(&self) -> Option<usize> {
        let found = |one: &[RangeExtent], other: &[RangeExtent]| {
            one.iter().zip(other).all(|(one, other)| one.within(other))
        };
        (0..self.reads.len()).find(|at| {
            self.reads
                .iter()
                .enumerate()
                .all(|(other, read)| other == *at || found(&self.reads[*at], read))
        })
    }
}
