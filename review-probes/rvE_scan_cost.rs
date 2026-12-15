//! rvE probe: what a narrow range scan of an edit costs, over a tree whose
//! index nodes carry buffered ops. Run at a5676849b and with the parent's
//! `tree/transient.rs` to compare (the parent's scan is blind to buffers).
//! Place in rust/dialog-search-tree/tests/ and run
//!   cargo test -p dialog-search-tree --test rve_scan_cost -- --nocapture

#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_search_tree::helpers::{Blocks, test_subject};
use dialog_search_tree::{Delta, HitchhikerTree, Manifest, PersistentTree, TransientTree};
use futures_util::StreamExt;
use std::time::Instant;

type TreeKey = [u8; 40];
type Tree = PersistentTree<TreeKey, Vec<u8>>;

fn key(n: u32) -> TreeKey {
    let mut key = [0x61u8; 40];
    key[0..4].copy_from_slice(&n.wrapping_mul(2654435761).to_be_bytes());
    key[36..40].copy_from_slice(&n.to_be_bytes());
    key
}

async fn measure(label: &str, keys: u32, op_buf: Option<usize>) -> Result<()> {
    let manifest = Manifest::default();
    let mut storage = Blocks::new();
    let mut delta = Delta::zero();
    let tree: Tree = TransientTree::empty_with_manifest(test_subject(), manifest.clone())
        .insert(key(0), vec![0; 16], &storage)
        .await?
        .persist(&mut delta)?;
    for (_, node) in delta.flush() {
        storage.store(node.buffer().expect("block").clone());
    }
    let mut buffered = HitchhikerTree::open(&tree).with_manifest(manifest);
    if let Some(size) = op_buf {
        buffered = buffered.with_op_buf_size(size);
    }
    for n in 1..keys {
        buffered = buffered.insert(key(n), vec![n as u8; 16], &storage).await?;
    }
    let mut delta = Delta::zero();
    let root = buffered.persist(&mut delta)?;
    for (_, node) in delta.flush() {
        storage.store(node.buffer().expect("block").clone());
    }
    let tree = Tree::at(test_subject(), root);
    // One write lifts the root; its buffers ride the edit's spine.
    let edit = tree.edit().insert(key(keys + 7), vec![9], &storage).await?;

    let scans = 20_000u32;
    let mut found = 0usize;
    let started = Instant::now();
    for n in 0..scans {
        let at = key(n % keys);
        let stream = edit.stream_range(at..=at, &storage);
        futures_util::pin_mut!(stream);
        while let Some(entry) = stream.next().await {
            entry?;
            found += 1;
        }
    }
    let elapsed = started.elapsed();
    eprintln!(
        "rvE cost {label}: {keys} keys, {scans} one-key scans of an edit: {:.1} us/scan, {found} found",
        elapsed.as_secs_f64() * 1e6 / scans as f64
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn rve_scan_cost() -> Result<()> {
    measure("default op buffer", 20_000, None).await?;
    measure("op buffer 32", 20_000, Some(32)).await?;
    measure("op buffer 1024", 20_000, Some(1024)).await?;
    Ok(())
}
