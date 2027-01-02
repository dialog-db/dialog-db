//! Which of several key ranges holds fewest entries, told from the nodes a
//! scan of that range reads first.

use dialog_capability::Provider;
use dialog_common::{Blake3Hash, ConditionalSync};
use futures_util::future::{FutureExt as _, try_join_all};
use futures_util::stream::{FuturesUnordered, StreamExt as _};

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

    /// Whether all of it is read, so that how many entries it holds is known.
    fn is_through(&self) -> bool {
        !self.spread && self.edges.is_empty()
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

    /// The read to begin with: the first, unless it is told in time that
    /// another saves something. None where there is no read.
    ///
    /// The first is the one that is read where nobody asks, and `together` is
    /// how many entries are looked up at once. Every range goes down by
    /// itself, as a scan of it would, so one whose nodes are held is through
    /// at once. Another is chosen
    ///
    /// - which is through and found nothing, as nothing is then looked up;
    /// - once the first is read as far as it is read here, where that found
    ///   more than `together` and the other finds clearly fewer, as far as is
    ///   known then: so few that they are looked up in fewer goes, where that
    ///   is what it holds at most, and no more than half, where it is an
    ///   estimate.
    ///
    /// Where the first is through and found no more than `together`, another is
    /// chosen only where the nodes held already tell that it finds nothing.
    ///
    /// Two that hold alike are estimated to differ by a little, and of no more
    /// than `together` a smaller number saves no round trip: neither is a
    /// reason to leave the first. Once the first is read the others are waited
    /// for only where it is known to find more than `together` and one of them
    /// may turn out to find clearly fewer: a node on its edge is known by an
    /// estimate of all it holds until it is read. That holds up nothing where
    /// the first is read on meanwhile, as a caller has to that would not wait
    /// for the answer. Of the one that is answered nothing was read that a scan
    /// of it does not read, and of each other no more than the way down to it
    /// and the leaves it begins and ends on.
    pub async fn narrowest<K, V, Env>(
        mut self,
        together: u64,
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
        let mut read = FuturesUnordered::new();
        let ranges = |at: usize, trees: &Vec<_>| (0..trees.len()).map(move |tree| (at, tree));
        let mut others = (self.reads.iter().enumerate())
            .flat_map(|(at, trees)| ranges(at, trees))
            .collect::<Vec<_>>();
        // What was read since it was last decided. The first begins alone, so
        // that one whose nodes are held asks for nothing of the others.
        let first = self.reads.first().map_or(0, Vec::len);
        let mut told: Vec<(usize, usize)> = others.drain(..first).collect();
        loop {
            if let Some(empty) = self.empty() {
                return Ok(Some(empty));
            }
            for (at, tree) in told.drain(..) {
                let mut range = self.reads[at][tree].clone();
                if range.is_open() {
                    read.push(async move {
                        range.descend::<K, V, Env>(storage).await?;
                        Ok::<_, DialogSearchTreeError>(((at, tree), range))
                    });
                }
            }
            // All that came in by now is taken in before it is decided.
            let next = match read.next().now_or_never().flatten() {
                None if self.finds_few(together) => {
                    return Ok(Some(self.empty_at_hand(storage).await.unwrap_or(0)));
                }
                None if !others.is_empty() => {
                    told.append(&mut others);
                    continue;
                }
                None if self.is_read(0) => match self.fewer(together) {
                    Some(0) if self.may_be_fewer(together) => read.next().await,
                    fewer => return Ok(fewer),
                },
                None => read.next().await,
                next => next,
            };
            let Some(mut next) = next else {
                return Ok(None);
            };
            loop {
                let ((at, tree), range) = next?;
                self.reads[at][tree] = range;
                told.push((at, tree));
                match read.next().now_or_never().flatten() {
                    Some(more) => next = more,
                    None => break,
                }
            }
        }
    }

    /// At most how many entries the read `at` finds.
    fn most(&self, at: usize) -> u64 {
        let sizes = self.reads[at].iter().map(RangeExtent::most);
        sizes.fold(0, u64::saturating_add)
    }

    /// At least how many entries the read `at` finds.
    fn least(&self, at: usize) -> u64 {
        let sizes = self.reads[at].iter().map(|range| range.least);
        sizes.fold(0, u64::saturating_add)
    }

    /// Whether the read `at` is read as far as it is read here.
    fn is_read(&self, at: usize) -> bool {
        self.reads
            .get(at)
            .is_none_or(|trees| trees.iter().all(|range| !range.is_open()))
    }

    /// Whether the first is read and found no more than `together`.
    fn finds_few(&self, together: u64) -> bool {
        !self.reads.is_empty()
            && self.reads[0].iter().all(RangeExtent::is_through)
            && self.most(0) <= together
    }

    /// The first read that is through and found nothing.
    fn empty(&self) -> Option<usize> {
        (0..self.reads.len()).find(|at| {
            let trees = &self.reads[*at];
            trees.iter().all(RangeExtent::is_through) && self.most(*at) == 0
        })
    }

    /// The first read that what is held here tells to find nothing. Nothing
    /// is asked for, so a read whose nodes are not all held is passed over.
    async fn empty_at_hand<K, V, Env>(&self, storage: &Env) -> Option<usize>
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
        'reads: for (at, trees) in self.reads.iter().enumerate().skip(1) {
            for range in trees {
                let mut range = range.clone();
                range.reading = range.reading.locally();
                while range.least == 0 && range.is_open() {
                    // A node that is not held is no answer here, and one that
                    // cannot be read is met, and reported, by the scan of it.
                    if range.descend::<K, V, Env>(storage).await.is_err() {
                        continue 'reads;
                    }
                }
                if range.most() > 0 {
                    continue 'reads;
                }
            }
            return Some(at);
        }
        None
    }

    /// The read that finds fewest as far as is known, where the first finds
    /// more than `together` and that is clearly fewer, and else the first.
    ///
    /// Of a range that covers no node whole it is known how many it holds at
    /// most, by the nodes it begins and ends in. That is clearly fewer where
    /// it is looked up in fewer goes of `together` each: one that saves none
    /// saves no round trip, and to leave the first may cost one. Of a range
    /// that does it is estimated, and then clearly fewer is no more than half.
    fn fewer(&self, together: u64) -> Option<usize> {
        let fewest = (0..self.reads.len()).min_by_key(|at| (self.most(*at), *at))?;
        let estimated = self.reads[fewest].iter().any(|range| range.spread);
        let (found, first) = (self.most(fewest), self.least(0));
        let goes = |entries: u64| entries.div_ceil(together.max(1));
        let fewer = first > together
            && match estimated {
                true => found.saturating_mul(2) <= first,
                false => goes(found) < goes(first),
            };
        Some(if fewer { fewest } else { 0 })
    }

    /// Whether the first finds more than `together`, and one of the others,
    /// which is not read yet, may still be told to find fewer.
    fn may_be_fewer(&self, together: u64) -> bool {
        let first = self.least(0);
        first > together
            && (1..self.reads.len()).any(|at| !self.is_read(at) && self.least(at) <= first)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::future::{Future, poll_fn};
    use std::ops::Range;
    use std::pin::pin;
    use std::task::{Poll, Waker};

    use anyhow::Result;
    use dialog_capability::Provider;
    use dialog_common::{Blake3Hash, Buffer, Held, Holds};
    use dialog_effects::archive::{ArchiveError, Load};
    use futures_util::TryStreamExt as _;
    use futures_util::future::try_join_all;
    use parking_lot::Mutex;

    use super::Extents;
    use crate::helpers::{Blocks, test_subject};
    use crate::{Delta, PersistentNode, PersistentTree};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// How many entries are looked up at once.
    const TOGETHER: u64 = 256;

    type Tree = PersistentTree<[u8; 4], Vec<u8>>;

    /// Blocks far away: what is asked for is answered a round trip later, with
    /// all that was asked for by then, and is held from then on.
    #[derive(Default)]
    struct Remote {
        blocks: Blocks,
        state: Mutex<Asked>,
    }

    #[derive(Default)]
    struct Asked {
        held: BTreeSet<Blake3Hash>,
        asked: BTreeSet<Blake3Hash>,
        waiting: Vec<Waker>,
    }

    /// What some work took: its round trips and the blocks they brought.
    #[derive(Debug, Default)]
    struct Took {
        trips: usize,
        blocks: BTreeSet<Blake3Hash>,
    }

    impl Remote {
        /// What `work` answers, and what it took.
        async fn rounds<T>(&self, work: impl Future<Output = T>) -> (T, Took) {
            let mut work = pin!(work);
            let mut took = Took::default();
            let answer = poll_fn(|context| {
                loop {
                    if let Poll::Ready(answer) = work.as_mut().poll(context) {
                        return Poll::Ready(answer);
                    }
                    let mut state = self.state.lock();
                    let asked = std::mem::take(&mut state.asked);
                    assert!(!asked.is_empty(), "it waits for something else");
                    took.trips += 1;
                    took.blocks.extend(asked.iter().cloned());
                    state.held.extend(asked);
                    let waiting = std::mem::take(&mut state.waiting);
                    drop(state);
                    waiting.into_iter().for_each(Waker::wake);
                }
            });
            (answer.await, took)
        }

        /// Hold nothing.
        fn forget(&self) {
            *self.state.lock() = Asked::default();
        }
    }

    #[dialog_capability::provider]
    impl Provider<Load> for Remote {
        async fn execute(&self, load: Load) -> Result<Option<Buffer>, ArchiveError> {
            if load.local && !self.state.lock().held.contains(&load.digest) {
                return Ok(None);
            }
            poll_fn(|context| {
                let mut state = self.state.lock();
                if state.held.contains(&load.digest) {
                    return Poll::Ready(());
                }
                state.asked.insert(load.digest.clone());
                state.waiting.push(context.waker().clone());
                Poll::Pending
            })
            .await;
            Ok(self.blocks.get(&load.digest))
        }
    }

    /// Holds no node, so that every one is asked for as a block.
    impl Holds for Remote {
        fn held(&self, _key: &str) -> Option<Held> {
            None
        }

        fn hold(&self, _key: String, _handle: Held) {}
    }

    crate::reads_nodes_through_blocks!(Remote);

    /// A tree of the numbers `held`, stored in `remote`.
    async fn tree_of(held: impl IntoIterator<Item = u32>, remote: &Remote) -> Result<Tree> {
        let mut edit = Tree::empty_in(test_subject()).edit();
        for number in held {
            edit = edit
                .insert(number.to_be_bytes(), vec![7; 40], &remote.blocks)
                .await?;
        }
        let mut delta: Delta<_, PersistentNode<[u8; 4], Vec<u8>>> = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        remote.blocks.flush(&mut delta);
        Ok(tree)
    }

    /// The read chosen of `ranges`, each over all of `trees`.
    async fn chosen(
        trees: &[Tree],
        ranges: &[Range<u32>],
        remote: &Remote,
    ) -> Result<(Option<usize>, Took)> {
        let reads = ranges.iter().map(|range| {
            let [lower, upper] = [range.start, range.end].map(|edge| edge.to_be_bytes().to_vec());
            let over = |tree: &Tree| tree.range_extent(lower.clone(), upper.clone());
            trees.iter().map(over).collect()
        });
        let extents = Extents::new(reads.collect());
        let choosing = extents.narrowest::<[u8; 4], Vec<u8>, _>(TOGETHER, remote);
        let (chosen, took) = remote.rounds(choosing).await;
        Ok((chosen?, took))
    }

    /// How many entries of `range` all `trees` hold, as a scan reads them of
    /// every one at once.
    async fn scanned(trees: &[Tree], range: &Range<u32>, remote: &Remote) -> Result<(usize, Took)> {
        let scans = trees.iter().map(|tree| {
            let range = range.start.to_be_bytes()..range.end.to_be_bytes();
            tree.stream_range(range, remote).try_collect::<Vec<_>>()
        });
        let (found, took) = remote.rounds(try_join_all(scans)).await;
        Ok((found?.iter().map(Vec::len).sum(), took))
    }

    /// Trees of different heights over the same numbers, alone and together.
    async fn heights(remote: &Remote) -> Result<Vec<Vec<Tree>>> {
        let small = tree_of((0..300).map(|at| at * 67), remote).await?;
        let middle = tree_of((0..2_000).map(|at| at * 10 + 3), remote).await?;
        let large = tree_of((0..20_000).map(|at| at + 1), remote).await?;
        Ok(vec![
            vec![large.clone()],
            vec![small.clone()],
            vec![small.clone(), large.clone()],
            vec![large, small, middle],
        ])
    }

    /// Of a range of a few entries and one of many more than are looked up at
    /// once it is the first that is chosen, whichever is named first, in one
    /// tree and over trees of different height. To choose it and then scan it
    /// waits no more often than to scan it alone, and of the other no more is
    /// read than its way down and two leaves in each tree.
    #[dialog_common::test]
    async fn it_chooses_the_range_that_holds_fewest() -> Result<()> {
        let remote = Remote::default();
        for trees in heights(&remote).await? {
            for at in (0..18_000).step_by(1_777) {
                let few = at..at + 5;
                for many in [6_000..12_000, 0..20_000, 19_000..20_500] {
                    remote.forget();
                    let (held, alone) = scanned(&trees, &few, &remote).await?;
                    remote.forget();
                    let (more, _) = scanned(&trees, &many, &remote).await?;
                    assert!(held < more, "{held} of {few:?}, {more} of {many:?}");
                    if more as u64 <= 2 * TOGETHER {
                        continue;
                    }
                    for turned in [false, true] {
                        let mut ranges = [few.clone(), many.clone()];
                        if turned {
                            ranges.reverse();
                        }
                        let case = format!("{} trees, {ranges:?}", trees.len());
                        remote.forget();
                        let (first, choosing) = chosen(&trees, &ranges, &remote).await?;
                        assert_eq!(first, Some(usize::from(turned)), "{case}");
                        let (_, then) = scanned(&trees, &few, &remote).await?;
                        let trips = choosing.trips + then.trips;
                        assert_eq!(trips, alone.trips, "{case}: trips");
                        let beside = choosing.blocks.difference(&alone.blocks).count();
                        assert!(beside <= 4 * trees.len(), "{case}: {beside} blocks beside");
                    }
                }
            }
        }
        Ok(())
    }

    /// Of a first range that runs over a few leaves it is known early that it
    /// holds more than is looked up at once. The one leaf of another may hold
    /// as many, by what is known of it before it is read, and is waited for:
    /// what it holds of that range is what tells the two apart.
    #[dialog_common::test]
    async fn it_waits_for_the_leaf_that_tells_another_holds_fewer() -> Result<()> {
        let remote = Remote::default();
        let mut told = 0;
        for held in [2_000, 20_000] {
            let tree = tree_of(0..held, &remote).await?;
            for at in (0..held - 1_500).step_by(311) {
                let first = at..at + 1_000;
                let [lower, upper] =
                    [first.start, first.end].map(|edge| edge.to_be_bytes().to_vec());
                let mut known = tree.range_extent(lower, upper);
                while known.is_open() {
                    let level = known.descend::<[u8; 4], Vec<u8>, _>(&remote);
                    remote.rounds(level).await.0?;
                }
                if known.least <= TOGETHER {
                    continue;
                }
                told += 1;
                // One entry, and none.
                for other in [held - 5..held - 4, held + 5..held + 6] {
                    let trees = [tree.clone()];
                    let ranges = [first.clone(), other.clone()];
                    remote.forget();
                    let (_, alone) = scanned(&trees, &other, &remote).await?;
                    remote.forget();
                    let (chose, took) = chosen(&trees, &ranges, &remote).await?;
                    assert_eq!(chose, Some(1), "{held}: {ranges:?}");
                    let (took, alone) = (took.trips, alone.trips);
                    assert!(took <= alone, "{held}: {ranges:?}: {took}, not {alone}");
                }
            }
        }
        assert!(told > 20, "{told} first ranges known to hold many");
        Ok(())
    }

    /// The range that is named first, as what is read where nobody asks, is
    /// not kept waiting: to choose and then scan what is chosen takes no more
    /// round trips than to scan the first, however few the others hold and
    /// however little of the first there is, unless it holds more than is
    /// looked up at once.
    #[dialog_common::test]
    async fn it_keeps_the_first_waiting_for_no_other() -> Result<()> {
        let remote = Remote::default();
        for trees in heights(&remote).await? {
            for first in [0..1, 30..90, 5_000..5_070, 19_990..20_000, 30_000..30_001] {
                for other in [7_777..7_778, 0..2, 12_000..12_200, 40_000..40_001] {
                    remote.forget();
                    let (held, alone) = scanned(&trees, &first, &remote).await?;
                    assert!(held as u64 <= TOGETHER);
                    remote.forget();
                    let ranges = [first.clone(), other.clone()];
                    let (at, choosing) = chosen(&trees, &ranges, &remote).await?;
                    let one = &ranges[at.expect("one of two")];
                    let (found, then) = scanned(&trees, one, &remote).await?;
                    let case = format!("{} trees, {ranges:?}", trees.len());
                    assert!(found <= held, "{case}: {found} for {held}");
                    let trips = choosing.trips + then.trips;
                    assert!(trips <= alone.trips, "{case}: {trips}, {}", alone.trips);
                }
            }
        }
        Ok(())
    }

    /// Where the first is held, nothing is asked for of the others.
    #[dialog_common::test]
    async fn it_asks_for_nothing_where_the_first_is_held() -> Result<()> {
        let remote = Remote::default();
        let trees = [tree_of((0..20_000).map(|at| at * 2), &remote).await?];
        let first = 30_000..30_020;
        assert_eq!(scanned(&trees, &first, &remote).await?.0, 10);
        let ranges = [first, 9_000..9_001];
        let (at, took) = chosen(&trees, &ranges, &remote).await?;
        assert_eq!((at, took.trips), (Some(0), 0), "{took:?}");
        Ok(())
    }

    /// Where the first is held and finds few, another that is known to find
    /// nothing by what is held is begun with: what the first found is then
    /// not looked up. One that finds something, or is not held, is not.
    #[dialog_common::test]
    async fn it_begins_with_a_read_that_is_held_and_finds_nothing() -> Result<()> {
        let remote = Remote::default();
        let trees = [tree_of((0..20_000).map(|at| at * 2), &remote).await?];
        let (first, none) = (30_000..30_020, 9_001..9_002);
        let ranges = [first.clone(), none.clone()];
        assert_eq!(scanned(&trees, &first, &remote).await?.0, 10);
        let (at, took) = chosen(&trees, &ranges, &remote).await?;
        assert_eq!((at, took.trips), (Some(0), 0), "not held: {took:?}");
        assert_eq!(scanned(&trees, &none, &remote).await?.0, 0);
        let (at, took) = chosen(&trees, &ranges, &remote).await?;
        assert_eq!((at, took.trips), (Some(1), 0), "held: {took:?}");
        let ranges = [first, 9_000..9_001];
        let (at, took) = chosen(&trees, &ranges, &remote).await?;
        assert_eq!((at, took.trips), (Some(0), 0), "it finds one: {took:?}");
        Ok(())
    }

    /// Of ranges that hold alike the first is chosen, and none of no ranges.
    /// A tree that holds nothing is a range that finds nothing.
    #[dialog_common::test]
    async fn it_chooses_the_first_of_those_that_hold_alike() -> Result<()> {
        let remote = Remote::default();
        let empty = Tree::empty_in(test_subject());
        let trees = [tree_of(0..5_000, &remote).await?, empty.clone()];
        let ranges = [40..42, 3_000..3_002, 4_500..4_502];
        assert_eq!(chosen(&trees, &ranges, &remote).await?.0, Some(0));
        assert_eq!(chosen(&trees, &[], &remote).await?.0, None);
        let (at, took) = chosen(&[empty], &ranges, &remote).await?;
        assert_eq!((at, took.trips), (Some(0), 0));
        // Nor is one left for another that finds a few less, or half of few.
        for ranges in [[1_000..3_000, 3_000..4_900], [40..60, 3_000..3_001]] {
            remote.forget();
            assert_eq!(chosen(&trees, &ranges, &remote).await?.0, Some(0));
        }
        // Nor where it is known that it finds a few less, as many are looked
        // up at once in either case.
        for at in (0..4_500).step_by(97) {
            for ranges in [[at..at + 300, 2_000..2_290], [2_000..2_300, at..at + 290]] {
                remote.forget();
                let (first, _) = chosen(&trees, &ranges, &remote).await?;
                assert_eq!(first, Some(0), "{ranges:?}");
            }
        }
        // One that finds nothing at all is the one to begin with.
        remote.forget();
        let ranges = [40..42, 9_000..9_500];
        assert_eq!(chosen(&trees, &ranges, &remote).await?.0, Some(1));
        Ok(())
    }
}
