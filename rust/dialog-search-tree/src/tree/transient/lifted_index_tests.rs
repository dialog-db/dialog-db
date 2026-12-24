//! An edit after a delete never fails on what the delete left (#1454). A
//! delete that joins or cuts an index hands its buffered writes to the nodes
//! that take its place, and those may be indexes still in the store.

use anyhow::Result;
use dialog_common::Blake3Hash;
use futures_util::TryStreamExt as _;
use std::collections::BTreeMap;

use super::{follow, reroute_moved_seam};
use crate::helpers::{Blocks, test_subject};
use crate::{
    Delta, Entry, HitchhikerTree, Manifest, Node, Novelty, NoveltyEntry, NoveltyOp, PersistentNode,
    PersistentTree, TransientIndex, TransientNode, TransientSegment, TransientTree,
};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type TreeKey = [u8; 24];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;
type Entries = BTreeMap<TreeKey, Vec<u8>>;

fn key(at: u32) -> TreeKey {
    let mut key = [0; 24];
    key[..4].copy_from_slice(&at.to_be_bytes());
    key
}

fn store(delta: &mut Nodes, storage: &Blocks) {
    for (_, node) in delta.flush() {
        let block = node.buffer().expect("a node built from its block has one");
        storage.store(block.clone());
    }
}

/// `stored` written straight to the leaves, `buffered` over them, `deleted`
/// taken out directly, and then `inserted` put in directly.
async fn edited(
    fanout_n: u8,
    size: usize,
    [stored, buffered]: [&[u32]; 2],
    [deleted, inserted]: [u32; 2],
) -> Result<()> {
    let storage = Blocks::new();
    let manifest = Manifest {
        fanout_n,
        max_segment: 200,
        frame_ceiling_factor: 1,
        ..Manifest::default()
    };
    let mut expected = Entries::new();
    let mut edit = TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_subject(), manifest);
    for at in stored {
        edit = edit.insert(key(*at), vec![1; size], &storage).await?;
        expected.insert(key(*at), vec![1; size]);
    }
    let mut delta = Delta::zero();
    let base = edit.persist(&mut delta)?;
    store(&mut delta, &storage);
    let mut edit = HitchhikerTree::open(&base).with_op_buf_size(1 << 20);
    for at in buffered {
        edit = edit.insert(key(*at), vec![2; size], &storage).await?;
        expected.insert(key(*at), vec![2; size]);
    }
    let mut delta = Delta::zero();
    let root = edit.persist(&mut delta)?;
    store(&mut delta, &storage);

    let edit = Tree::at(test_subject(), root).edit();
    let edit = edit.delete(&key(deleted), &storage).await?;
    expected.remove(&key(deleted));
    let mut delta = Delta::zero();
    let left = edit.persist(&mut delta)?;
    store(&mut delta, &storage);
    let edit = left
        .edit()
        .insert(key(inserted), vec![3; size], &storage)
        .await?;
    expected.insert(key(inserted), vec![3; size]);
    let mut delta = Delta::zero();
    let left = edit.persist(&mut delta)?;
    store(&mut delta, &storage);
    let rows = left.stream_range([0; 24]..=[u8::MAX; 24], &storage);
    let rows: Vec<_> = rows.try_collect().await?;
    let held: Entries = rows.into_iter().map(|row| (row.key, row.value)).collect();
    assert_eq!(held, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_edits_a_tree_of_narrow_nodes_after_a_delete() -> Result<()> {
    edited(1, 1, [&[0, 4, 8, 12], &[13, 22, 17, 6]], [4, 1]).await
}

#[dialog_common::test]
async fn it_edits_a_tree_of_wide_values_after_a_delete() -> Result<()> {
    edited(2, 90, [&[4, 8, 12, 16, 20], &[14, 23, 2, 0]], [12, 5]).await
}

/// A delete of the first key of an index node moves the node's edge to the
/// right. A write buffered in the node below the new edge is still read, and
/// the key can be written again.
#[dialog_common::test]
async fn it_reads_a_write_buffered_below_the_edge_a_delete_moves() -> Result<()> {
    let storage = Blocks::new();
    let manifest = Manifest {
        fanout_n: 1,
        max_segment: 200,
        frame_ceiling_factor: 1,
        ..Manifest::default()
    };
    let mut edit = TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_subject(), manifest);
    for at in [16, 17, 13, 0] {
        edit = edit.insert(key(at), vec![1], &storage).await?;
    }
    let mut delta = Delta::zero();
    let tree = edit.persist(&mut delta)?;
    store(&mut delta, &storage);

    let mut edit = HitchhikerTree::open(&tree).with_op_buf_size(1 << 20);
    for at in [15, 18] {
        edit = edit.insert(key(at), vec![2], &storage).await?;
    }
    let mut delta = Delta::zero();
    let tree = Tree::at(test_subject(), edit.persist(&mut delta)?);
    store(&mut delta, &storage);

    let mut delta = Delta::zero();
    let tree = tree
        .edit()
        .delete(&key(13), &storage)
        .await?
        .persist(&mut delta)?;
    store(&mut delta, &storage);
    assert_eq!(tree.get(&key(15), &storage).await?, Some(vec![2]));

    let mut delta = Delta::zero();
    let tree = tree
        .edit()
        .insert(key(15), vec![3], &storage)
        .await?
        .persist(&mut delta)?;
    store(&mut delta, &storage);
    assert_eq!(tree.get(&key(15), &storage).await?, Some(vec![3]));
    let rows = tree.stream_range(key(15)..=key(15), &storage);
    let rows: Vec<_> = rows.try_collect().await?;
    assert!(matches!(&rows[..], [row] if row.value == [3]));
    Ok(())
}

/// The same where the edge moves in place: no index is split in this tree,
/// so the delete only takes the key out of its leaf, and the node that holds
/// the write is neither the leaf nor the one whose links the edge parts.
#[dialog_common::test]
async fn it_reads_a_write_buffered_below_an_edge_moved_in_place() -> Result<()> {
    let storage = Blocks::new();
    let manifest = Manifest {
        fanout_n: 2,
        max_segment: 400,
        frame_ceiling_factor: 0,
        ..Manifest::default()
    };
    let mut edit = TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_subject(), manifest);
    for at in [119, 125, 133] {
        edit = edit.insert(key(at), vec![1], &storage).await?;
    }
    let mut delta = Delta::zero();
    let tree = edit.persist(&mut delta)?;
    store(&mut delta, &storage);

    let mut edit = HitchhikerTree::open(&tree).with_op_buf_size(1);
    // The second write of 126 stays above the first.
    for (at, value) in [(10, vec![2]), (126, vec![2]), (126, vec![3; 40])] {
        edit = edit.insert(key(at), value, &storage).await?;
    }
    let mut delta = Delta::zero();
    let tree = Tree::at(test_subject(), edit.persist(&mut delta)?);
    store(&mut delta, &storage);

    let mut delta = Delta::zero();
    let tree = tree
        .edit()
        .delete(&key(125), &storage)
        .await?
        .persist(&mut delta)?;
    store(&mut delta, &storage);
    assert_eq!(tree.get(&key(126), &storage).await?, Some(vec![3; 40]));
    Ok(())
}

/// Two nodes below a moved edge hold a write of one key each. Both move up,
/// and a read finds the one that was higher, the newer. Set up by hand, as
/// programs drawn at random come to this too rarely: 1 in 6,000.
#[dialog_common::test]
fn it_keeps_the_newer_of_two_writes_lifted_from_below_an_edge() -> Result<()> {
    let leaf = |at: u32| {
        let entry = Entry::new(key(at), vec![1]);
        let separator = key(at).to_vec();
        TransientNode::Segment(TransientSegment::new(vec![entry.into()], separator))
    };
    let index = |child: TransientNode<TreeKey, Vec<u8>>, buffered: Option<u8>| -> Result<_> {
        let mut novelty = Novelty::new();
        let writes = buffered.map(|value| NoveltyEntry {
            key: key(15).to_vec(),
            op: NoveltyOp::Assert(vec![value]),
        });
        novelty.route::<TreeKey>(&[], Vec::from_iter(writes))?;
        Ok(TransientNode::Index(TransientIndex {
            children: vec![Node::Transient(child)],
            novelty,
        }))
    };
    // The edge of the right branch was at 10 and is now at 20.
    let right = index(index(leaf(20), Some(2))?, Some(3))?;
    let left = index(index(leaf(1), None)?, None)?;
    let mut root = TransientNode::Index(TransientIndex {
        children: vec![Node::Transient(left), Node::Transient(right)],
        novelty: Novelty::new(),
    });

    reroute_moved_seam(&mut root, &[1, 0, 0])?;

    let held = root.as_index()?.novelty.resolve::<TreeKey>(0, &key(15))?;
    assert_eq!(held, Some(NoveltyOp::Assert(vec![3])));
    for path in [&[1][..], &[1, 0]] {
        let below = follow(&mut root, path)?.as_index()?;
        assert!(below.novelty.is_empty(), "nothing is left at {path:?}");
    }
    Ok(())
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// What goes wrong in a program of random edits drawn from `seed`, buffered
/// and direct in turn, in a tree opened again every round: an edit that
/// fails, an entry lost or back, or a tree other than the one its entries
/// make alone. Its index frames are `split`, or as wide as they come.
async fn program(seed: u64, split: bool) -> Result<Option<String>> {
    let storage = Blocks::new();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
    let mut draw = |below: u64| xorshift(&mut rng) % below;
    let manifest = Manifest {
        fanout_n: 1 + draw(3) as u8,
        max_segment: [120, 200, 400][draw(3) as usize],
        frame_ceiling_factor: match draw(2) as u32 {
            wider if split => 1 + wider,
            _ => 0,
        },
        ..Manifest::default()
    };
    let span = [24, 60, 200][draw(3) as usize];
    let size = [1, 30, 90][draw(3) as usize];
    // Small buffers go down the tree at once, and stop at every level.
    let buffer = match split {
        true => 1 << 20,
        false => [1, 300, 1 << 20][draw(3) as usize],
    };
    let empty =
        || TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_subject(), manifest.clone());
    let mut expected = Entries::new();
    let mut edit = empty();
    for at in (0..span).step_by(4) {
        edit = edit.insert(key(at as u32), vec![1; size], &storage).await?;
        expected.insert(key(at as u32), vec![1; size]);
    }
    let mut delta = Delta::zero();
    let mut tree = edit.persist(&mut delta)?;
    store(&mut delta, &storage);
    for round in 0..8u8 {
        let mut delta = Delta::zero();
        let edits: Vec<_> = (0..1 + draw(10))
            .map(|_| (key(draw(span) as u32), draw(5) < 3))
            .collect();
        for (key, inserts) in &edits {
            match inserts {
                true => expected.insert(*key, vec![round; size]),
                false => expected.remove(key),
            };
        }
        let done: Result<Tree> = async {
            if round % 2 == 0 {
                let mut edit = HitchhikerTree::open(&tree).with_op_buf_size(buffer);
                for (key, inserts) in edits {
                    edit = match inserts {
                        true => edit.insert(key, vec![round; size], &storage).await?,
                        false => edit.delete(key, &storage).await?,
                    };
                }
                Ok(Tree::at(test_subject(), edit.persist(&mut delta)?))
            } else {
                let mut edit = tree.edit();
                for (key, inserts) in edits {
                    edit = match inserts {
                        true => edit.insert(key, vec![round; size], &storage).await?,
                        false => edit.delete(&key, &storage).await?,
                    };
                }
                Ok(edit.persist(&mut delta)?)
            }
        }
        .await;
        tree = match done {
            Ok(tree) => tree,
            Err(error) => return Ok(Some(format!("round {round}: {error}"))),
        };
        store(&mut delta, &storage);
        let rows = tree.stream_range([0; 24]..=[u8::MAX; 24], &storage);
        let rows: Vec<_> = rows.try_collect().await?;
        let held: Entries = rows.into_iter().map(|row| (row.key, row.value)).collect();
        if held != expected {
            return Ok(Some(format!(
                "round {round}: {} entries, and should hold {}",
                held.len(),
                expected.len()
            )));
        }
        // A read of one key goes down one path, where a scan sees every
        // buffer on its way.
        for at in 0..span as u32 {
            let key = key(at);
            if tree.get(&key, &storage).await?.as_ref() != expected.get(&key) {
                return Ok(Some(format!("round {round}: a read of key {at} is wrong")));
            }
        }
    }
    // The tree these entries make on their own, whatever led to it.
    let mut alone = empty();
    for (key, value) in expected {
        alone = alone.insert(key, value, &storage).await?;
    }
    let settled = HitchhikerTree::open(&tree)
        .canonicalize(&storage, &mut Delta::zero())
        .await?;
    let alone = alone.persist(&mut Delta::zero())?;
    Ok((settled.root() != alone.root())
        .then(|| "another tree than its entries make alone".to_string()))
}

/// Runs a program of each of `seeds` and of as many more as asked for.
async fn programs(seeds: &[u64], split: bool) -> Result<()> {
    let count = std::env::var("PROGRAMS").map_or(Ok(400), |count| count.parse())?;
    let from = std::env::var("FROM").map_or(Ok(0), |from| from.parse())?;
    let mut wrong = Vec::new();
    for seed in seeds.iter().copied().chain(from..from + count) {
        if let Some(what) = program(seed, split).await? {
            wrong.push(format!("seed {seed}, {what}"));
        }
    }
    assert!(wrong.is_empty(), "{} of {count}: {wrong:#?}", wrong.len());
    Ok(())
}

/// No program of random edits fails or loses an entry, over trees whose
/// index frames are split.
#[dialog_common::test]
async fn it_edits_a_tree_in_any_order_over_split_frames() -> Result<()> {
    // Seed 7340 is the first to lift a write past a piece of a split frame
    // that could have stayed as it is stored.
    programs(&[7340], true).await
}

/// The same over trees whose index frames are never split.
#[dialog_common::test]
async fn it_edits_a_tree_in_any_order_over_whole_frames() -> Result<()> {
    // Seed 15798 is the first to move an edge in place past a write.
    programs(&[15798], false).await
}
