//! rvE probe: a range scan of an edit (TransientTree), of a buffered tree
//! (HitchhikerTree) and of the persisted tree all agree with a BTreeMap
//! model and with point gets, over random ops, random flush points and
//! random range bounds.
//!
//! Knobs: RVE_SEEDS, RVE_STEPS, RVE_FIRST.

#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_common::Blake3Hash;
use dialog_search_tree::helpers::{Blocks, test_subject};
use dialog_search_tree::{
    Delta, HitchhikerTree, Manifest, PersistentNode, PersistentTree, TransientTree,
};
use futures_util::StreamExt;
use std::collections::BTreeMap;
use std::ops::Bound;

type TreeKey = [u8; 40];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Model = BTreeMap<TreeKey, Vec<u8>>;

fn xorshift(state: &mut u64) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    (*state >> 32) as u32
}

fn make_key(band: u8, cluster: u32, suffix: u32) -> TreeKey {
    let mut key = [0x61u8; 40];
    key[0] = band;
    key[1..4].copy_from_slice(&cluster.to_be_bytes()[1..]);
    key[36..40].copy_from_slice(&suffix.to_be_bytes());
    key
}

fn random_key(rng: &mut u64, space: u32) -> TreeKey {
    make_key(
        (xorshift(rng) % 3) as u8,
        xorshift(rng) % 3,
        xorshift(rng) % space,
    )
}

fn settle<K, V>(delta: &mut Delta<Blake3Hash, PersistentNode<K, V>>, storage: &mut Blocks) {
    for (_, node) in delta.flush() {
        storage.store(node.buffer().expect("block").clone());
    }
}

fn random_bounds(rng: &mut u64, space: u32) -> (Bound<TreeKey>, Bound<TreeKey>) {
    let mut a = random_key(rng, space);
    let mut b = random_key(rng, space);
    if a > b {
        std::mem::swap(&mut a, &mut b);
    }
    let lo = match xorshift(rng) % 4 {
        0 => Bound::Unbounded,
        1 => Bound::Excluded(a),
        _ => Bound::Included(a),
    };
    let hi = match xorshift(rng) % 4 {
        0 => Bound::Unbounded,
        1 => Bound::Included(b),
        _ => Bound::Excluded(b),
    };
    // BTreeMap::range panics on an excluded-excluded empty range at one key.
    if let (Bound::Excluded(x), Bound::Excluded(y)) = (&lo, &hi)
        && x == y
    {
        return (Bound::Included(a), hi);
    }
    (lo, hi)
}

fn expect(model: &Model, bounds: &(Bound<TreeKey>, Bound<TreeKey>)) -> Vec<(TreeKey, Vec<u8>)> {
    model
        .range(bounds.clone())
        .map(|(k, v)| (*k, v.clone()))
        .collect()
}

fn check_sorted(label: &str, got: &[(TreeKey, Vec<u8>)]) {
    for pair in got.windows(2) {
        assert!(
            pair[0].0 < pair[1].0,
            "{label}: scan out of order or duplicated at {:?}",
            &pair[0].0[..4]
        );
    }
}

async fn check_edit(
    label: &str,
    edit: &TransientTree<TreeKey, Vec<u8>>,
    model: &Model,
    storage: &Blocks,
    rng: &mut u64,
    space: u32,
    full: bool,
) -> Result<()> {
    let mut ranges = vec![random_bounds(rng, space), random_bounds(rng, space)];
    if full {
        ranges.push((Bound::Unbounded, Bound::Unbounded));
    }
    for bounds in ranges {
        let stream = edit.stream_range(bounds, storage);
        futures_util::pin_mut!(stream);
        let mut got = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            got.push((entry.key, entry.value));
        }
        check_sorted(label, &got);
        assert_eq!(got, expect(model, &bounds), "{label}: edit scan {bounds:?}");
    }
    // Point gets: a few random keys, present or absent.
    for _ in 0..6 {
        let key = random_key(rng, space);
        assert_eq!(
            edit.get(&key, storage).await?,
            model.get(&key).cloned(),
            "{label}: edit get"
        );
    }
    Ok(())
}

async fn check_buffered(
    label: &str,
    tree: &HitchhikerTree<TreeKey, Vec<u8>>,
    model: &Model,
    storage: &Blocks,
    rng: &mut u64,
    space: u32,
) -> Result<()> {
    let bounds = random_bounds(rng, space);
    let stream = tree.stream_range(bounds, storage);
    futures_util::pin_mut!(stream);
    let mut got = Vec::new();
    while let Some(entry) = stream.next().await {
        let entry = entry?;
        got.push((entry.key, entry.value));
    }
    check_sorted(label, &got);
    assert_eq!(got, expect(model, &bounds), "{label}: buffered scan");
    for _ in 0..3 {
        let key = random_key(rng, space);
        assert_eq!(
            tree.get(&key, storage).await?,
            model.get(&key).cloned(),
            "{label}: buffered get"
        );
    }
    Ok(())
}

async fn check_persisted(
    label: &str,
    tree: &Tree,
    model: &Model,
    storage: &Blocks,
    rng: &mut u64,
    space: u32,
) -> Result<()> {
    for bounds in [
        (Bound::Unbounded, Bound::Unbounded),
        random_bounds(rng, space),
    ] {
        let stream = tree.stream_range(bounds, storage);
        futures_util::pin_mut!(stream);
        let mut got = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            got.push((entry.key, entry.value));
        }
        check_sorted(label, &got);
        assert_eq!(got, expect(model, &bounds), "{label}: persisted scan");
        // An untouched edit of the persisted tree (root unloaded).
        let edit = tree.edit();
        let stream = edit.stream_range(bounds, storage);
        futures_util::pin_mut!(stream);
        let mut got = Vec::new();
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            got.push((entry.key, entry.value));
        }
        assert_eq!(got, expect(model, &bounds), "{label}: unloaded edit scan");
    }
    for _ in 0..6 {
        let key = random_key(rng, space);
        assert_eq!(
            tree.get(&key, storage).await?,
            model.get(&key).cloned(),
            "{label}: persisted get"
        );
    }
    Ok(())
}

fn knob(name: &str, fallback: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

fn manifests() -> Vec<(&'static str, Manifest)> {
    vec![
        (
            "sep8/seg2k",
            Manifest {
                max_separator: 8,
                max_segment: 2048,
                ..Manifest::default()
            },
        ),
        (
            "sep32/seg4k",
            Manifest {
                max_separator: 32,
                max_segment: 4096,
                ..Manifest::default()
            },
        ),
        ("default", Manifest::default()),
    ]
}

async fn run(seed: u64, steps: usize, label: &str, manifest: Manifest) -> Result<u64> {
    let mut rng = 0x9E3779B97F4A7C15u64 ^ seed.wrapping_mul(0xD1B54A32D192ED03) | 1;
    let space = [60u32, 400, 3000][(seed % 3) as usize];
    let mut storage = Blocks::new();
    let mut model = Model::new();
    let mut scans = 0u64;

    // Stamp the manifest through a canonical first insert.
    let first = random_key(&mut rng, space);
    let mut delta = Delta::zero();
    let mut tree: Tree = TransientTree::empty_with_manifest(test_subject(), manifest.clone())
        .insert(first, vec![1], &storage)
        .await?
        .persist(&mut delta)?;
    settle(&mut delta, &mut storage);
    model.insert(first, vec![1]);

    let mut done = 0usize;
    let mut session = 0usize;
    while done < steps {
        session += 1;
        let tag = format!("{label} seed {seed} session {session}");
        let length = 1 + (xorshift(&mut rng) as usize % 40);
        match xorshift(&mut rng) % 10 {
            // A buffered session, persisted with its buffers intact.
            0..=4 => {
                let buf = [2usize, 4, 8, 32, 128][(xorshift(&mut rng) % 5) as usize];
                let mut buffered = HitchhikerTree::open(&tree)
                    .with_manifest(manifest.clone())
                    .with_op_buf_size(buf);
                for _ in 0..length {
                    let key = random_key(&mut rng, space);
                    if xorshift(&mut rng) % 3 == 0 {
                        buffered = buffered.delete(key, &storage).await?;
                        model.remove(&key);
                    } else {
                        let value = vec![(xorshift(&mut rng) % 251) as u8; 1 + (xorshift(&mut rng) % 40) as usize];
                        buffered = buffered.insert(key, value.clone(), &storage).await?;
                        model.insert(key, value);
                    }
                    done += 1;
                    if xorshift(&mut rng) % 4 == 0 {
                        check_buffered(&tag, &buffered, &model, &storage, &mut rng, space).await?;
                        scans += 1;
                    }
                }
                let mut delta = Delta::zero();
                if xorshift(&mut rng) % 12 == 0 {
                    tree = buffered.canonicalize(&storage, &mut delta).await?;
                } else {
                    let root = buffered.persist(&mut delta)?;
                    tree = Tree::at(test_subject(), root);
                }
                settle(&mut delta, &mut storage);
            }
            // An edit session over whatever buffers the tree carries.
            _ => {
                let mut edit = tree.edit();
                for _ in 0..length {
                    let key = random_key(&mut rng, space);
                    if xorshift(&mut rng) % 3 == 0 {
                        edit = edit.delete(&key, &storage).await?;
                        model.remove(&key);
                    } else {
                        let value = vec![(xorshift(&mut rng) % 251) as u8; 1 + (xorshift(&mut rng) % 40) as usize];
                        edit = edit.insert(key, value.clone(), &storage).await?;
                        model.insert(key, value);
                    }
                    done += 1;
                    if xorshift(&mut rng) % 2 == 0 {
                        let full = xorshift(&mut rng) % 4 == 0;
                        check_edit(&tag, &edit, &model, &storage, &mut rng, space, full).await?;
                        scans += 3;
                    }
                }
                check_edit(&tag, &edit, &model, &storage, &mut rng, space, true).await?;
                let mut delta = Delta::zero();
                tree = edit.persist(&mut delta)?;
                settle(&mut delta, &mut storage);
            }
        }
        check_persisted(&tag, &tree, &model, &storage, &mut rng, space).await?;
        scans += 4;
    }
    Ok(scans)
}

#[tokio::test(flavor = "multi_thread")]
async fn rve_scans_agree_with_model_and_gets() -> Result<()> {
    let first = knob("RVE_FIRST", 0) as u64;
    let seeds = knob("RVE_SEEDS", 40) as u64;
    let steps = knob("RVE_STEPS", 1500);
    let mut scans = 0;
    for (label, manifest) in manifests() {
        for seed in first..first + seeds {
            scans += run(seed, steps, label, manifest.clone()).await?;
        }
    }
    eprintln!("rvE: seeds {first}..{} x 3 manifests, {steps} steps each, {scans} scans compared", first + seeds);
    Ok(())
}
