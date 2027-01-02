//! What a merge writes, and which nodes it reads for it, when its changes go
//! through the buffers of the tree's index nodes.

use anyhow::Result;
use futures_util::stream;
use std::collections::HashSet;

use crate::helpers::{Holding, ObservingBlocks, canonical, test_subject};
use crate::{Change, Delta, Entry, HitchhikerTree, PersistentNode, PersistentTree};
use dialog_common::Blake3Hash;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Tree = PersistentTree<[u8; 4], Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<[u8; 4], Vec<u8>>>;

const HELD: u32 = 20_000;

/// What [`base`] holds at `key`.
fn first(key: u32) -> Vec<u8> {
    vec![key as u8; 24]
}

/// A tree of [`HELD`] entries, nothing buffered in it.
async fn base(storage: &ObservingBlocks) -> Result<Tree> {
    let mut edit = Tree::empty_in(test_subject()).edit();
    for key in 0..HELD {
        edit = edit.insert(key.to_be_bytes(), first(key), storage).await?;
    }
    let mut delta = Nodes::zero();
    let tree = edit.persist(&mut delta)?;
    storage.flush(&mut delta);
    Ok(tree)
}

/// The changes that replace what `keys` hold by `value`.
fn replacing(
    keys: impl Iterator<Item = u32> + Clone,
    value: &[u8],
) -> Vec<Change<[u8; 4], Vec<u8>>> {
    let (gone, new) = (keys.clone(), keys);
    gone.map(|key| Change::Remove(Entry::new(key.to_be_bytes(), first(key))))
        .chain(new.map(|key| Change::Add(Entry::new(key.to_be_bytes(), value.to_vec()))))
        .collect()
}

/// A merge of a few changes writes the root and no other node.
#[dialog_common::test]
async fn it_writes_the_root_alone_for_a_few_changes() -> Result<()> {
    let storage = ObservingBlocks::new();
    let tree = base(&storage).await?;
    let keys = (0..HELD).step_by(1_000);
    let changes = replacing(keys.clone(), b"new");

    let mut delta = Nodes::zero();
    let merged = tree
        .edit()
        .integrate(stream::iter(changes.into_iter().map(Ok)), &storage)
        .await?
        .persist(&mut delta)?;
    assert_eq!(delta.flush().count(), 1, "one node is written");

    let mut delta = Nodes::zero();
    let mut leaves = tree.edit();
    for key in keys {
        leaves = leaves
            .insert(key.to_be_bytes(), b"new".to_vec(), &storage)
            .await?;
    }
    let leaves = leaves.persist(&mut delta)?;
    assert_ne!(merged.root(), leaves.root(), "the changes are buffered");
    Ok(())
}

/// The changes of a merge that overfill the root are flushed into the nodes
/// they were resolved against, which are those the same merge reads when
/// nothing is flushed. What another writer left in the buffer over
/// another part of the tree stays there, however heavy: flushing it would
/// read nodes the merge has no other use for. Nor is the start of the tree
/// read to tell whether it is small enough to be built anew.
#[dialog_common::test]
async fn it_flushes_into_the_nodes_the_changes_were_read_from() -> Result<()> {
    let storage = ObservingBlocks::new();
    let unbuffered = base(&storage).await?;

    // The heaviest buffer in the root is one over the end of the tree.
    let mut buffered = HitchhikerTree::open(&unbuffered);
    for key in HELD - 200..HELD {
        buffered = buffered
            .insert(key.to_be_bytes(), vec![1; 100], &storage)
            .await?;
    }
    let mut delta = Nodes::zero();
    let root = buffered.persist(&mut delta)?;
    assert_eq!(delta.len(), 1, "the writes are buffered in the root");
    storage.flush(&mut delta);
    let tree = Tree::at(test_subject(), root);

    let keys = (HELD / 4..HELD / 2).step_by(50);
    let changes = replacing(keys.clone(), b"new");
    storage.reset();
    let cold = Holding::new(&storage);
    let mut delta = Nodes::zero();
    unbuffered
        .edit()
        .integrate(stream::iter(changes.clone().into_iter().map(Ok)), &cold)
        .await?
        .persist(&mut delta)?;
    assert_eq!(delta.flush().count(), 1, "nothing is flushed");
    let mut resolving: HashSet<_> = storage.read_log().into_iter().collect();
    assert!(resolving.remove(unbuffered.root()));
    resolving.insert(tree.root().clone());

    storage.reset();
    let cold = Holding::new(&storage);
    let mut delta = Nodes::zero();
    let merged = tree
        .edit()
        .integrate(stream::iter(changes.into_iter().map(Ok)), &cold)
        .await?
        .persist(&mut delta)?;
    let read: HashSet<_> = storage.read_log().into_iter().collect();
    assert_eq!(read, resolving, "no node is read to be flushed into");
    assert!(delta.len() > 1, "the merge flushes: {}", delta.len());
    storage.flush(&mut delta);

    for key in keys {
        let held = merged.get(&key.to_be_bytes(), &storage).await?;
        assert_eq!(held.as_deref(), Some(&b"new"[..]), "{key}");
    }
    for key in HELD - 200..HELD {
        let held = merged.get(&key.to_be_bytes(), &storage).await?;
        assert_eq!(held, Some(vec![1; 100]), "{key}");
    }
    Ok(())
}

/// Changes a tree already has leave its root as it is, buffers included, so a
/// replica that merges what it holds takes no new head.
#[dialog_common::test]
async fn it_keeps_the_root_when_the_changes_come_to_nothing() -> Result<()> {
    let storage = ObservingBlocks::new();
    let tree = base(&storage).await?;
    let changes = replacing((0..HELD).step_by(700), b"new");
    let merge = async |tree: &Tree| -> Result<Tree> {
        let mut delta = Nodes::zero();
        let merged = tree
            .edit()
            .integrate(stream::iter(changes.clone().into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;
        storage.flush(&mut delta);
        Ok(merged)
    };
    let once = merge(&tree).await?;
    let twice = merge(&once).await?;
    assert_ne!(once.root(), tree.root());
    assert_eq!(once.root(), twice.root());

    // One added and removed again within a merge is nothing either.
    let key = (HELD + 1).to_be_bytes();
    let changes = [
        Change::Add(Entry::new(key, vec![7])),
        Change::Remove(Entry::new(key, vec![7])),
    ];
    let same = once
        .edit()
        .integrate(stream::iter(changes.into_iter().map(Ok)), &storage)
        .await?
        .persist(&mut Nodes::zero())?;
    assert_eq!(same.root(), once.root());
    Ok(())
}

/// A long run of merges, some of a few changes and some of many, leaves the
/// entries that writing each change into the leaves does.
#[dialog_common::test]
async fn it_holds_what_the_merges_brought() -> Result<()> {
    let storage = ObservingBlocks::new();
    let tree = base(&storage).await?;
    let (mut merged, mut expected) = (tree.clone(), tree.edit());
    let mut held: std::collections::HashMap<u32, Vec<u8>> = Default::default();
    for round in 0..30u32 {
        let step = [997, 31, 211][round as usize % 3];
        let mut changes = Vec::new();
        for key in (round * 13..HELD + 500).step_by(step) {
            let at = key.to_be_bytes();
            let old = match held.get(&key) {
                Some(old) => Some(old.clone()),
                None => (key < HELD).then(|| first(key)),
            };
            if let Some(old) = old {
                changes.push(Change::Remove(Entry::new(at, old)));
            }
            let new = vec![round as u8; 24];
            changes.push(Change::Add(Entry::new(at, new.clone())));
            expected = expected.insert(at, new.clone(), &storage).await?;
            held.insert(key, new);
        }
        let mut delta = Nodes::zero();
        merged = merged
            .edit()
            .integrate(stream::iter(changes.into_iter().map(Ok)), &storage)
            .await?
            .persist(&mut delta)?;
        storage.flush(&mut delta);
    }
    let expected = expected.persist(&mut Nodes::zero())?;
    assert_eq!(canonical(&merged, &storage).await?, *expected.root());
    Ok(())
}

/// A run of look-ups that remembers its place answers each key as a look-up
/// of its own does: over a stored tree with writes in its buffers, over one
/// being edited, and for keys that go back. It walks down once for each leaf.
#[dialog_common::test]
async fn it_looks_a_run_of_keys_up_as_one_at_a_time() -> Result<()> {
    let storage = ObservingBlocks::new();
    let mut tree = base(&storage).await?;
    for (round, step) in [31, 211, 997].into_iter().enumerate() {
        let gone = (7..HELD).step_by(step * 3).map(|key| (key, None));
        let new = (round as u32..HELD + 500)
            .step_by(step)
            .map(|key| (key, Some(vec![round as u8; 24])));
        let ops = gone.chain(new);
        let mut delta = Nodes::zero();
        tree = tree
            .edit()
            .buffer(ops.map(|(key, op)| (key.to_be_bytes(), op)), &storage)
            .await?
            .persist(&mut delta)?;
        storage.flush(&mut delta);
    }
    let edited = tree
        .edit()
        .insert(9_000u32.to_be_bytes(), vec![9], &storage)
        .await?
        .delete(&15_000u32.to_be_bytes(), &storage)
        .await?
        .buffer([(4u32.to_be_bytes(), None)], &storage)
        .await?;

    let back_and_forth = (0..HELD).step_by(701).flat_map(|key| [key + 40, key]);
    let keys: Vec<u32> = (0..HELD + 600).chain(back_and_forth).collect();
    for tree in [tree.edit(), edited] {
        storage.reset();
        let (mut place, mut held) = (None, Vec::with_capacity(keys.len()));
        for key in &keys {
            let key = key.to_be_bytes();
            let found = tree.get_along(&key, Some(&mut place), &storage);
            held.push(found.await?);
        }
        let asked = storage.read_log().len();
        assert!(asked < 1_000, "{asked} nodes are asked for");
        for (key, held) in keys.iter().zip(held) {
            let alone = tree.get(&key.to_be_bytes(), &storage).await?;
            assert_eq!(held, alone, "the entry at {key}");
        }
    }
    Ok(())
}
