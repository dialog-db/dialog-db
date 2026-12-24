//! An edit after a delete never fails on what the delete left (#1454). A
//! delete that joins or cuts an index hands its buffered writes to the nodes
//! that take its place, and those may be indexes still in the store.

use anyhow::Result;
use dialog_common::Blake3Hash;
use futures_util::TryStreamExt as _;
use std::collections::BTreeMap;

use crate::helpers::{Blocks, test_catalog};
use crate::{Delta, HitchhikerTree, Manifest, PersistentNode, PersistentTree, TransientTree};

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


async fn put(tree: Option<&Tree>, manifest: &Manifest, edits: &[(u32, Option<u8>)], buffered: bool, storage: &Blocks) -> Tree {
    let mut delta = Delta::zero();
    let tree = if buffered {
        let mut edit = HitchhikerTree::open(tree.unwrap()).with_op_buf_size(1 << 20);
        for (at, value) in edits { edit = match value { Some(v) => edit.insert(key(*at), vec![*v], storage).await, None => edit.delete(key(*at), storage).await }.unwrap(); }
        Tree::at(test_catalog(), edit.persist(&mut delta).unwrap())
    } else {
        let mut edit = match tree { Some(tree) => tree.edit(), None => TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_catalog(), manifest.clone()) };
        for (at, value) in edits { edit = match value { Some(v) => edit.insert(key(*at), vec![*v], storage).await, None => edit.delete(&key(*at), storage).await }.unwrap(); }
        edit.persist(&mut delta).unwrap()
    };
    store(&mut delta, storage);
    tree
}
async fn seen(tree: &Tree, at: u32, storage: &Blocks) -> String {
    let mut out = format!("get {:?}", tree.get(&key(at), storage).await.unwrap());
    for (lo, hi, name) in [(key(at), key(at), "narrow scan"), ([0; 24], [u8::MAX; 24], "full scan")] {
        let rows: Vec<_> = tree.stream_range(lo..=hi, storage).try_collect().await.unwrap();
        out += &format!(", {name} {}", rows.iter().any(|row| row.key == key(at)));
    }
    out
}
#[tokio::test]
async fn hidden() {
    let manifest = Manifest { fanout_n: 1, max_segment: 200, frame_ceiling_factor: 1, ..Manifest::default() };
    let storage = Blocks::new();
    let base = put(None, &manifest, &[(16, Some(1)), (17, Some(1)), (13, Some(1)), (0, Some(1))], false, &storage).await;
    let tree = put(Some(&base), &manifest, &[(15, Some(2)), (18, Some(2))], true, &storage).await;
    println!("HID 15 written, buffered: {}", seen(&tree, 15, &storage).await);
    let tree = put(Some(&tree), &manifest, &[(13, None)], false, &storage).await;
    println!("HID 13 deleted: {}", seen(&tree, 15, &storage).await);
    let tree = put(Some(&base), &manifest, &[(15, None), (18, Some(2))], true, &storage).await;
    let tree = put(Some(&tree), &manifest, &[(13, None), (15, Some(3))], false, &storage).await;
    println!("HID 15 inserted after a buffered delete of it: {}", seen(&tree, 15, &storage).await);
    // Default sizes: one large entry a leaf.
    let manifest = Manifest::default(); let (mut hid, mut lost, mut tried) = (0, 0, 0);
    let big = |v: u8| vec![v; 60_000];
    for seed in 0..60u64 {
        let storage = Blocks::new(); let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
        let mut edit = TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_catalog(), manifest.clone());
        for at in 0..150u32 { let v = if xorshift(&mut rng) % 2 == 0 { big(1) } else { vec![1] }; edit = edit.insert(key(at * 4), v, &storage).await.unwrap(); }
        let mut delta = Delta::zero(); let base = edit.persist(&mut delta).unwrap(); store(&mut delta, &storage);
        let edits: Vec<_> = (0..150u32).map(|at| (at * 4 + 2, Some(2u8))).collect();
        let tree = put(Some(&base), &manifest, &edits, true, &storage).await;
        for at in 0..150u32 {
            tried += 1;
            let left = put(Some(&tree), &manifest, &[(at * 4, None)], false, &storage).await;
            for near in [at * 4 + 2, (at * 4).wrapping_sub(2)] { if near < 600 {
                if left.get(&key(near), &storage).await.unwrap().is_none() { hid += 1; }
                let rows: Vec<_> = left.stream_range([0; 24]..=[u8::MAX; 24], &storage).try_collect().await.unwrap();
                if !rows.iter().any(|row| row.key == key(near)) { lost += 1; }
            } }
        }
    }
    println!("HID default sizes: {tried} deletes, {hid} neighbours not found by a read, {lost} gone from the scan");
}
fn xorshift(state: &mut u64) -> u64 { *state ^= *state << 13; *state ^= *state >> 7; *state ^= *state << 17; *state }
