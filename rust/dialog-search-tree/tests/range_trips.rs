//! The round trips of a range read, by where in the tree its range ends.
#![cfg(feature = "helpers")]
#![allow(unexpected_cfgs)]

use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

use anyhow::Result;
use dialog_capability::Provider;
use dialog_common::{Blake3Hash, Buffer, Held, Holds};
use dialog_effects::archive::{ArchiveError, Load};
use dialog_search_tree::helpers::{Blocks, Holding, test_subject};
use dialog_search_tree::{Delta, Manifest, NodeBody, PersistentNode, PersistentTree};
use futures_util::{StreamExt as _, TryStreamExt as _};
use parking_lot::Mutex;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Key = [u8; 4];
type Tree = PersistentTree<Key, Vec<u8>>;
type Node = PersistentNode<Key, Vec<u8>>;

/// Blocks that are far away: all that is asked for is answered together, once
/// the reader can do nothing more without an answer.
#[derive(Clone)]
struct Far {
    blocks: Blocks,
    round: Arc<AtomicU64>,
    waiting: Arc<Mutex<Vec<Waker>>>,
    /// The round each block was asked for in.
    asked: Arc<Mutex<Vec<u64>>>,
}

impl Holds for Far {
    fn held(&self, _key: &str) -> Option<Held> {
        None
    }

    fn hold(&self, _key: String, _handle: Held) {}
}

#[dialog_capability::provider]
impl Provider<Load> for Far {
    async fn execute(&self, load: Load) -> Result<Option<Buffer>, ArchiveError> {
        let asked = self.round.load(Ordering::SeqCst);
        self.asked.lock().push(asked);
        poll_fn(|context| {
            if self.round.load(Ordering::SeqCst) > asked {
                return Poll::Ready(());
            }
            self.waiting.lock().push(context.waker().clone());
            Poll::Pending
        })
        .await;
        Provider::<Load>::execute(&self.blocks, load).await
    }
}

dialog_search_tree::reads_nodes_through_blocks!(Far);

/// What a read cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cost {
    trips: usize,
    blocks: usize,
}

impl Far {
    fn new(blocks: &Blocks) -> Self {
        Self {
            blocks: blocks.clone(),
            round: Arc::default(),
            waiting: Arc::default(),
            asked: Arc::default(),
        }
    }

    /// Runs `work`, answering a round only when it is stuck.
    fn drive<T>(&self, work: impl Future<Output = T>) -> (T, Cost) {
        let mut work = std::pin::pin!(work);
        let mut context = Context::from_waker(Waker::noop());
        loop {
            // A set of futures may stop after a few that wake themselves, so
            // one poll is not all it can do.
            for _ in 0..3 {
                if let Poll::Ready(output) = work.as_mut().poll(&mut context) {
                    let asked = self.asked.lock();
                    let trips = asked.iter().collect::<HashSet<_>>().len();
                    return (
                        output,
                        Cost {
                            trips,
                            blocks: asked.len(),
                        },
                    );
                }
            }
            self.round.fetch_add(1, Ordering::SeqCst);
            for waker in std::mem::take(&mut *self.waiting.lock()) {
                waker.wake();
            }
        }
    }
}

/// A leaf: the position of the child taken at each level, and its keys.
struct Leaf {
    path: Vec<usize>,
    keys: Vec<Key>,
}

fn leaves(
    blocks: &Blocks,
    hash: &Blake3Hash,
    path: Vec<usize>,
    found: &mut Vec<Leaf>,
) -> Result<()> {
    let node = Node::try_from(blocks.get(hash).expect("the node is stored"))?;
    match node.body() {
        NodeBody::Index(index) => {
            for at in 0..index.len() {
                let mut path = path.clone();
                path.push(at);
                leaves(blocks, index.hash_at(at)?, path, found)?;
            }
        }
        NodeBody::Segment(segment) => {
            let mut stored = segment.keys::<Key>()?;
            let mut keys = Vec::new();
            while let Some((_, key)) = stored.next_key()? {
                keys.push(key.try_into()?);
            }
            found.push(Leaf { path, keys });
        }
    }
    Ok(())
}

/// A tree of `entries` keys drawn by `seed`, with small blocks, and its leaves.
async fn tree_of(entries: usize, seed: u32, blocks: &Blocks) -> Result<(Tree, Vec<Leaf>)> {
    let manifest = Manifest {
        max_segment: 256,
        frame_ceiling_factor: 0,
        ..Manifest::default()
    };
    let mut edit = Tree::empty_with_manifest(test_subject(), manifest).edit();
    let mut key = seed.wrapping_mul(2_654_435_761).wrapping_add(12_345);
    for _ in 0..entries {
        key ^= key << 13;
        key ^= key >> 17;
        key ^= key << 5;
        edit = edit
            .insert(key.to_be_bytes(), key.to_be_bytes().to_vec(), blocks)
            .await?;
    }
    let mut delta = Delta::zero();
    let tree = edit.persist(&mut delta)?;
    blocks.flush(&mut delta);
    let mut found = Vec::new();
    leaves(blocks, tree.root(), Vec::new(), &mut found)?;
    Ok((Tree::at(test_subject(), tree.root().clone()), found))
}

fn before(key: Key) -> Key {
    (u32::from_be_bytes(key) - 1).to_be_bytes()
}

/// A range that holds rows on both sides of a block's end takes as many trips
/// as one within a block, wherever the next block hangs and whether or not
/// anything is kept that is read ahead: one for each level, and one for the
/// leaves. It asks for no block twice, and for none out of its range.
#[dialog_common::test]
async fn it_reads_over_the_end_of_a_block_in_as_many_trips_as_within_one() -> Result<()> {
    let mut levels_seen = HashSet::new();
    let mut parents_apart = 0;
    for (entries, seeds) in [(12, 12), (100, 6), (1_500, 2)] {
        for seed in 0..seeds {
            let blocks = Blocks::new();
            let (tree, leaves) = tree_of(entries, seed, &blocks).await?;
            for pair in leaves.windows(2) {
                let (this, next) = (&pair[0], &pair[1]);
                let levels = this.path.len();
                let parted = (0..levels)
                    .find(|&at| this.path[at] != next.path[at])
                    .expect("two leaves are at two places");
                levels_seen.insert(levels);
                parents_apart += usize::from(parted + 1 < levels);
                let start = this.keys[0];
                let last = this.keys[this.keys.len() - 1];
                let first = next.keys[0];

                for (end, over) in [(last, false), (before(first), true), (first, true)] {
                    let expected: Vec<Key> = this
                        .keys
                        .iter()
                        .chain(&next.keys)
                        .filter(|key| **key <= end)
                        .copied()
                        .collect();
                    // The gap before `first` may lie before the next block's
                    // separator, and then the range does not reach into it.
                    let within = Cost {
                        trips: levels + 1,
                        blocks: levels + 1,
                    };
                    let across = Cost {
                        trips: levels + 1,
                        blocks: levels + 1 + (levels - parted),
                    };
                    for ahead in [false, true] {
                        let far = Far::new(&blocks);
                        let (rows, cost) = if ahead {
                            let held = Holding::new(&far);
                            far.drive(
                                tree.stream_range(start..=end, &held)
                                    .try_collect::<Vec<_>>(),
                            )
                        } else {
                            far.drive(tree.stream_range(start..=end, &far).try_collect::<Vec<_>>())
                        };
                        let keys: Vec<Key> = rows?.into_iter().map(|row| row.key).collect();
                        assert_eq!(keys, expected);
                        let reached = over && (end == first || cost != within);
                        assert_eq!(
                            cost,
                            if reached { across } else { within },
                            "{entries} entries, seed {seed}, from {:?} to {:?}, ahead: {ahead}",
                            this.path,
                            next.path,
                        );
                    }
                }
            }
        }
    }
    assert!(levels_seen.len() >= 3, "{levels_seen:?}");
    assert!(parents_apart > 50, "{parents_apart}");
    Ok(())
}

/// The blocks the way to each of `leaves` takes, the root among them.
fn on_the_way(leaves: &[Leaf]) -> usize {
    let nodes: HashSet<&[usize]> = leaves
        .iter()
        .flat_map(|leaf| (0..=leaf.path.len()).map(|depth| &leaf.path[..depth]))
        .collect();
    nodes.len()
}

/// A replica that holds the way to a range's first leaf and not to its second
/// answers the first row without a trip, and reads on in no more than there
/// are nodes on the way to the second.
#[dialog_common::test]
async fn it_waits_for_no_second_leaf_to_answer_from_the_first() -> Result<()> {
    for (entries, seed) in [(12, 1), (12, 2), (100, 3), (400, 4)] {
        let blocks = Blocks::new();
        let (tree, leaves) = tree_of(entries, seed, &blocks).await?;
        for pair in leaves.windows(2) {
            let (this, next) = (&pair[0], &pair[1]);
            let start = this.keys[0];
            let far = Far::new(&blocks);
            let held = Holding::new(&far);
            let first = tree.stream_range(start..=start, &held);
            far.drive(first.try_collect::<Vec<_>>()).0?;
            far.asked.lock().clear();

            let range = start..=next.keys[0];
            let rows = tree
                .stream_range(range.clone(), &held)
                .take(this.keys.len());
            let (rows, cost) = far.drive(rows.try_collect::<Vec<_>>());
            assert_eq!(rows?.len(), this.keys.len());
            let nothing = Cost {
                trips: 0,
                blocks: 0,
            };
            assert_eq!(cost, nothing, "from {:?} to {:?}", this.path, next.path);

            let rows = tree.stream_range(range, &held);
            let (rows, cost) = far.drive(rows.try_collect::<Vec<_>>());
            assert_eq!(rows?.len(), this.keys.len() + 1);
            let missing = on_the_way(pair) - on_the_way(&pair[..1]);
            assert_eq!(cost.blocks, missing);
            assert!(cost.trips <= missing, "{cost:?}");
        }
    }
    Ok(())
}

/// What has come of the second leaf by the time the first answers is kept,
/// though the reader stops there: whoever reads on asks for no block again.
#[dialog_common::test]
async fn it_keeps_what_a_reader_that_stops_was_sent() -> Result<()> {
    let blocks = Blocks::new();
    let (tree, leaves) = tree_of(400, 5, &blocks).await?;
    for pair in leaves.windows(2) {
        let range = pair[0].keys[0]..=pair[1].keys[0];
        let far = Far::new(&blocks);
        let held = Holding::new(&far);
        let first = tree.stream_range(range.clone(), &held).take(1);
        far.drive(first.try_collect::<Vec<_>>()).0?;
        let rest = tree.stream_range(range, &held);
        let (rows, cost) = far.drive(rest.try_collect::<Vec<_>>());
        assert_eq!(rows?.len(), pair[0].keys.len() + 1);
        assert_eq!(cost.blocks, on_the_way(pair));
    }
    Ok(())
}

/// Whether a range holds more than two leaves is known on the way down, so a
/// reader that stops at its first row may have asked for index nodes further on
/// in the range, and for no leaf but the first. One that reads to the end asks
/// for each block once.
#[dialog_common::test]
async fn it_reads_the_first_leaf_alone_where_the_range_holds_more_than_two() -> Result<()> {
    let blocks = Blocks::new();
    let (tree, leaves) = tree_of(400, 7, &blocks).await?;
    for width in [3, 4, 7] {
        for some in leaves.windows(width) {
            let levels = some[0].path.len();
            let last = &some[width - 1];
            let range = some[0].keys[0]..=last.keys[last.keys.len() - 1];

            let far = Far::new(&blocks);
            let held = Holding::new(&far);
            let rows = tree.stream_range(range.clone(), &held).take(1);
            let (rows, cost) = far.drive(rows.try_collect::<Vec<_>>());
            assert_eq!(rows?.len(), 1);
            assert_eq!(cost.trips, levels + 1);
            // The first leaf, and of the range's index nodes those on two ways.
            let index = on_the_way(some) - width;
            assert!(cost.blocks <= 1 + index.min(2 * levels - 1), "{cost:?}");

            for ahead in [false, true] {
                let far = Far::new(&blocks);
                let (rows, cost) = if ahead {
                    let held = Holding::new(&far);
                    far.drive(
                        tree.stream_range(range.clone(), &held)
                            .try_collect::<Vec<_>>(),
                    )
                } else {
                    far.drive(
                        tree.stream_range(range.clone(), &far)
                            .try_collect::<Vec<_>>(),
                    )
                };
                let keys: Vec<Key> = rows?.into_iter().map(|row| row.key).collect();
                assert_eq!(
                    keys,
                    some.iter()
                        .flat_map(|leaf| leaf.keys.clone())
                        .collect::<Vec<_>>()
                );
                if ahead {
                    assert_eq!(cost.blocks, on_the_way(some));
                }
            }
        }
    }
    Ok(())
}

/// A read in reverse ends where its range starts: it asks for no leaf before
/// that, where the range begins at a leaf's first key too. One over two
/// neighbouring leaves takes as many trips as one within a leaf, as a read
/// forward does.
#[dialog_common::test]
async fn it_reads_in_reverse_to_the_start_of_the_range_and_no_further() -> Result<()> {
    let mut parents_apart = 0;
    for (entries, seeds) in [(12, 12), (100, 6), (1_500, 2)] {
        for seed in 0..seeds {
            let blocks = Blocks::new();
            let (tree, leaves) = tree_of(entries, seed, &blocks).await?;
            for pair in leaves.windows(2) {
                let (before, this) = (&pair[0], &pair[1]);
                let levels = this.path.len();
                let parted = (0..levels)
                    .find(|&at| this.path[at] != before.path[at])
                    .expect("two leaves are at two places");
                parents_apart += usize::from(parted + 1 < levels);
                let last = this.keys[this.keys.len() - 1];
                let across = levels - parted;

                for (start, beside) in [
                    (this.keys[0], 0),
                    (before.keys[before.keys.len() - 1], across),
                    (before.keys[0], across),
                ] {
                    let mut expected: Vec<Key> = before
                        .keys
                        .iter()
                        .chain(&this.keys)
                        .filter(|key| **key >= start)
                        .copied()
                        .collect();
                    expected.reverse();
                    for ahead in [false, true] {
                        let far = Far::new(&blocks);
                        let (rows, cost) = if ahead {
                            let held = Holding::new(&far);
                            far.drive(
                                tree.stream_range_reverse(start..=last, &held)
                                    .try_collect::<Vec<_>>(),
                            )
                        } else {
                            far.drive(
                                tree.stream_range_reverse(start..=last, &far)
                                    .try_collect::<Vec<_>>(),
                            )
                        };
                        let keys: Vec<Key> = rows?.into_iter().map(|row| row.key).collect();
                        assert_eq!(keys, expected);
                        assert_eq!(
                            cost,
                            Cost {
                                trips: levels + 1,
                                blocks: levels + 1 + beside,
                            },
                            "{entries} entries, seed {seed}, from {:?} to {:?}, ahead: {ahead}",
                            this.path,
                            before.path,
                        );
                    }
                }
            }
        }
    }
    assert!(parents_apart > 50, "{parents_apart}");
    Ok(())
}

/// A reader in reverse that stops, as one of the newest rows does, has asked
/// for no more than twice the blocks on the way to what it read. One that reads
/// on to the start asks for each block of its range once, and waits far less
/// often than there are leaves.
#[dialog_common::test]
async fn it_asks_ahead_in_reverse_for_as_much_as_was_read() -> Result<()> {
    let blocks = Blocks::new();
    let (tree, leaves) = tree_of(400, 7, &blocks).await?;
    let (width, mut waits) = (40, 0);
    let ranges = leaves.windows(width);
    let count = ranges.len();
    for some in ranges {
        let last = &some[width - 1];
        let range = some[0].keys[0]..=last.keys[last.keys.len() - 1];
        let rows_of = |leaves: &[Leaf]| leaves.iter().map(|leaf| leaf.keys.len()).sum::<usize>();
        for stop in 1..=10 {
            let far = Far::new(&blocks);
            let held = Holding::new(&far);
            // As far as the first row of the last leaf it reads.
            let wanted = rows_of(&some[width - stop + 1..]) + 1;
            let rows = tree.stream_range_reverse(range.clone(), &held).take(wanted);
            let (rows, cost) = far.drive(rows.try_collect::<Vec<_>>());
            assert_eq!(rows?.len(), wanted);
            let read = on_the_way(&some[width - stop..]);
            assert!(cost.blocks <= 2 * read, "{stop} leaves, {read}: {cost:?}");
        }
        let far = Far::new(&blocks);
        let held = Holding::new(&far);
        let rows = tree.stream_range_reverse(range, &held);
        let (rows, cost) = far.drive(rows.try_collect::<Vec<_>>());
        assert_eq!(rows?.len(), rows_of(some));
        assert_eq!(cost.blocks, on_the_way(some));
        waits += cost.trips;
    }
    let waits = waits / count;
    assert!(waits <= width / 2, "{waits} trips for {width} leaves");
    Ok(())
}
