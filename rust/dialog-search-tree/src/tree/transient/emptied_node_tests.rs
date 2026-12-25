//! A delete keeps the writes buffered over the node it empties. A write sits
//! in the buffer of an index node until a later edit carries it down, and a
//! delete can take the last stored entry under that index while the buffer
//! still holds writes of other keys. Those writes are entries of the tree
//! like any other.

use std::collections::BTreeMap;

use anyhow::Result;
use dialog_common::Blake3Hash;
use futures_util::TryStreamExt as _;

use crate::helpers::{Blocks, test_catalog};
use crate::{Delta, HitchhikerTree, Manifest, PersistentNode, PersistentTree, TransientTree};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type TreeKey = [u8; 4];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;
type Entries = BTreeMap<TreeKey, Vec<u8>>;

fn store(delta: &mut Nodes, storage: &Blocks) {
    for (_, node) in delta.flush() {
        storage.store(
            node.buffer()
                .expect("a node built from its block has one")
                .clone(),
        );
    }
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// A stored tree of `keys`, each written straight to its leaf.
async fn stored(keys: &[u32], manifest: Manifest, storage: &Blocks) -> Result<Tree> {
    let mut edit = TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_catalog(), manifest);
    for key in keys {
        edit = edit.insert(key.to_be_bytes(), vec![1; 12], storage).await?;
    }
    let mut delta = Delta::zero();
    let tree = edit.persist(&mut delta)?;
    store(&mut delta, storage);
    Ok(tree)
}

/// Every entry a scan of `tree` finds.
async fn entries(tree: &Tree, storage: &Blocks) -> Result<Entries> {
    let rows = tree.stream_range([0; 4]..=[u8::MAX; 4], storage);
    let rows: Vec<_> = rows.try_collect().await?;
    Ok(rows.into_iter().map(|row| (row.key, row.value)).collect())
}

/// A tree of one stored entry, with writes of four more keys buffered on its
/// root. The delete takes the stored entry; the four stay.
#[dialog_common::test]
async fn it_keeps_buffered_writes_when_a_delete_empties_the_tree() -> Result<()> {
    let storage = Blocks::new();
    let base = stored(&[1], Manifest::default(), &storage).await?;
    let mut tree = HitchhikerTree::open(&base).with_op_buf_size(64);
    let mut expected = Entries::new();
    for key in [0u32, 2, 3, 4] {
        tree = tree
            .insert(key.to_be_bytes(), vec![9; 12], &storage)
            .await?;
        expected.insert(key.to_be_bytes(), vec![9; 12]);
    }
    let mut delta = Delta::zero();
    let root = tree.persist(&mut delta)?;
    store(&mut delta, &storage);
    let buffered = Tree::at(test_catalog(), root);

    let edit = buffered
        .edit()
        .delete(&1u32.to_be_bytes(), &storage)
        .await?;
    let mut delta = Delta::zero();
    let left = edit.persist(&mut delta)?;
    store(&mut delta, &storage);
    assert_eq!(entries(&left, &storage).await?, expected);

    // It is the tree those four writes make on their own.
    let mut alone = Tree::empty_in(test_catalog()).edit();
    for (key, value) in expected {
        alone = alone.insert(key, value, &storage).await?;
    }
    assert_eq!(left.root(), alone.persist(&mut Delta::zero())?.root());
    Ok(())
}

/// Trees whose greatest stored keys go one after the other while writes of
/// other keys are buffered over them. An index in the middle of a tree that
/// runs out of entries joins the one to its right, which takes its buffer
/// along. At the right end there is none, and in some of these trees an index
/// there empties with writes in its buffer.
#[dialog_common::test]
async fn it_keeps_buffered_writes_when_deletes_empty_the_last_index() -> Result<()> {
    let mut wrong = Vec::new();
    for seed in 0..200u64 {
        let storage = Blocks::new();
        let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
        let manifest = Manifest {
            max_segment: 256,
            ..Manifest::default()
        };
        // The size varies, so that the last leaf is often a short one.
        let size = 60 + (xorshift(&mut rng) % 200) as u32;
        let keys: Vec<u32> = (0..size).map(|key| key * 2).collect();
        let base = stored(&keys, manifest, &storage).await?;
        let mut expected = entries(&base, &storage).await?;
        let mut edit = HitchhikerTree::open(&base).with_op_buf_size(4);
        for _ in 0..40 {
            let key = size - 12 + (xorshift(&mut rng) % 14) as u32;
            let key = (key * 2 + 1).to_be_bytes();
            edit = edit.insert(key, vec![9; 12], &storage).await?;
            expected.insert(key, vec![9; 12]);
        }
        let mut delta = Delta::zero();
        let root = edit.persist(&mut delta)?;
        store(&mut delta, &storage);

        let mut edit = Tree::at(test_catalog(), root).edit();
        for key in keys[keys.len() - 12..].iter().rev() {
            edit = edit.delete(&key.to_be_bytes(), &storage).await?;
            expected.remove(&key.to_be_bytes());
        }
        let mut delta = Delta::zero();
        let left = edit.persist(&mut delta)?;
        store(&mut delta, &storage);
        let held = entries(&left, &storage).await?;
        if held != expected {
            let (held, expected) = (held.len(), expected.len());
            wrong.push(format!(
                "seed {seed}: {held} entries, and should hold {expected}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{} of 200 wrong: {wrong:#?}", wrong.len());
    Ok(())
}

/// Random edits, buffered and direct in turn, over trees of several shapes:
/// the tree holds what a plain map given the same edits holds.
#[dialog_common::test]
async fn it_holds_what_a_map_holds_after_buffered_and_direct_edits() -> Result<()> {
    let mut wrong = Vec::new();
    for seed in 0..240u64 {
        let storage = Blocks::new();
        let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
        let manifest = Manifest {
            max_segment: [0, 64, 256][(seed % 3) as usize],
            ..Manifest::default()
        };
        let span = [6, 24, 90][(seed / 3 % 3) as usize];
        let buffer = [2, 16, 256][(seed / 9 % 3) as usize];
        let first: Vec<u32> = (0..span)
            .filter(|key: &u32| key.is_multiple_of(3))
            .collect();
        let mut tree = stored(&first, manifest, &storage).await?;
        let mut expected = entries(&tree, &storage).await?;
        for round in 0..8u8 {
            let mut edits = Vec::new();
            for _ in 0..(xorshift(&mut rng) % 24) {
                let key = ((xorshift(&mut rng) % u64::from(span)) as u32).to_be_bytes();
                let value = xorshift(&mut rng)
                    .is_multiple_of(3)
                    .then(|| vec![round; 12]);
                match &value {
                    Some(value) => expected.insert(key, value.clone()),
                    None => expected.remove(&key),
                };
                edits.push((key, value));
            }
            let mut delta = Delta::zero();
            tree = if round % 2 == 0 {
                let mut edit = HitchhikerTree::open(&tree).with_op_buf_size(buffer);
                for (key, value) in edits {
                    edit = match value {
                        Some(value) => edit.insert(key, value, &storage).await?,
                        None => edit.delete(key, &storage).await?,
                    };
                }
                Tree::at(test_catalog(), edit.persist(&mut delta)?)
            } else {
                let mut edit = tree.edit();
                for (key, value) in edits {
                    edit = match value {
                        Some(value) => edit.insert(key, value, &storage).await?,
                        None => edit.delete(&key, &storage).await?,
                    };
                }
                edit.persist(&mut delta)?
            };
            store(&mut delta, &storage);
            let held = entries(&tree, &storage).await?;
            if held != expected {
                wrong.push(format!(
                    "seed {seed}, round {round}: {} entries, and should hold {}",
                    held.len(),
                    expected.len()
                ));
                break;
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 240 wrong: {wrong:#?}", wrong.len());
    Ok(())
}
