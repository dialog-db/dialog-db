//! A harness for `research/forced-run-widening`: what edits into one
//! force-split run of a known length cost on each of the paths that apply
//! them, against the same edits into ordinary leaves of the same tree.
//!
//! The tree is built under the default manifest from 96-byte keys in three
//! bands. Band `0x20` is one frame: every key in it is drawn so the weight
//! coin does not cut after it, except its last key, drawn so the coin does,
//! and the last key of band `0x10` before it cuts too. So the frame holds
//! exactly the band's keys and is force-split into a run whenever their
//! weight passes the frame ceiling. Bands `0x10` and `0x30` are natural keys
//! around it.
//!
//! One point of the grid per process, chosen by the environment, so each
//! runs alone under callgrind with collection toggled on
//! [`forced_run_cost_measured`]:
//!
//! - `FRC_RUN`: entries in the run (default 4000);
//! - `FRC_EDITS`: new keys inserted (default 16);
//! - `FRC_PATH`: `single` (one transient, `insert` per edit: what
//!   `integrate` does), `integrate` (one transient, `integrate` over a
//!   stream of additions: what a branch merge does), `replay` (one
//!   transient, the batch `replay`: what a commit's flush does) or
//!   `commits` (a transient, a one-op replay and a persist per key);
//! - `FRC_REGION`: `run` (the edits land strictly inside the run) or
//!   `plain` (they land among band `0x30`'s natural keys);
//! - `FRC_SEED`: the key seed (default 1).
//!
//! It prints one `frc` line to stderr with the point, the run's weight, the
//! merges, re-cuts and taken edits the edit path counted, and wall time.
//! Ignored, so the suite never runs it:
//!
//! ```sh
//! FRC_RUN=4000 FRC_EDITS=16 FRC_PATH=replay cargo test -p dialog-search-tree \
//!   --release --lib forced_run_cost -- --ignored --nocapture
//! ```

use std::time::Instant;

use anyhow::Result;
use dialog_common::Blake3Hash;

use super::run_work;
use crate::distribution::weight_paced_cut;
use crate::helpers::Blocks;
use crate::{
    Change, Delta, DialogSearchTreeError, Entry, Manifest, NoveltyEntry, NoveltyOp, PersistentNode,
    PersistentTree, TransientTree,
};

type TreeKey = [u8; 96];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;

/// Natural keys in each of the bands around the run.
const NATURAL: usize = 4000;

/// Bytes in every value.
const VALUE: usize = 16;

/// A weight no entry of these keys reaches: a key the coin does not cut
/// after at this weight is not cut after at its real one, since the coin
/// cuts with probability rising in the weight.
const HEAVY: usize = 4096;

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn env(name: &str, fallback: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

/// A key leading with `band`, then `second`, then random bytes.
fn random_key(band: u8, second: u8, rng: &mut u64) -> TreeKey {
    let mut key = [0u8; 96];
    key[0] = band;
    key[1] = second;
    for chunk in key[2..].chunks_mut(8) {
        let bytes = xorshift(rng).to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
    key
}

/// Whether the coin cuts after `key` at `weight`.
fn cuts(key: &TreeKey, weight: usize, manifest: &Manifest) -> bool {
    weight_paced_cut(key.into(), weight, manifest)
}

/// A key the coin never cuts after, whatever its value.
fn quiet_key(band: u8, second: u8, rng: &mut u64, manifest: &Manifest) -> TreeKey {
    loop {
        let key = random_key(band, second, rng);
        if !cuts(&key, HEAVY, manifest) {
            return key;
        }
    }
}

/// A key the coin always cuts after, whatever its value.
fn cutting_key(band: u8, second: u8, rng: &mut u64, manifest: &Manifest) -> TreeKey {
    loop {
        let key = random_key(band, second, rng);
        if cuts(&key, key.len(), manifest) {
            return key;
        }
    }
}

fn assert_op(key: TreeKey) -> NoveltyEntry<Vec<u8>> {
    NoveltyEntry {
        key: key.to_vec(),
        op: NoveltyOp::Assert(vec![0x5a; VALUE]),
    }
}

fn store(delta: &mut Nodes, storage: &Blocks) {
    for (_, node) in delta.flush() {
        storage.store(
            node.buffer()
                .expect("a node built from its block has one")
                .clone(),
        );
    }
}

/// The base tree, stored, and the run's weight under `manifest`.
async fn base(
    run: usize,
    manifest: &Manifest,
    rng: &mut u64,
    storage: &Blocks,
) -> Result<(Tree, usize)> {
    let mut ops = Vec::new();
    for _ in 0..NATURAL {
        ops.push(assert_op(random_key(0x10, 0x00, rng)));
    }
    ops.push(assert_op(cutting_key(0x1f, 0x00, rng, manifest)));
    // The run's first key sorts below every edit and its last above, so
    // every edit lands strictly inside it.
    ops.push(assert_op(quiet_key(0x20, 0x00, rng, manifest)));
    for _ in 0..run.saturating_sub(2) {
        let second = 1 + (xorshift(rng) % 254) as u8;
        ops.push(assert_op(quiet_key(0x20, second, rng, manifest)));
    }
    ops.push(assert_op(cutting_key(0x20, 0xff, rng, manifest)));
    for _ in 0..NATURAL {
        ops.push(assert_op(random_key(0x30, 0x00, rng)));
    }
    ops.sort_by(|a, b| a.key.cmp(&b.key));
    let weight = ops
        .iter()
        .filter(|op| op.key[0] == 0x20)
        .map(|op| op.key.len() + VALUE + manifest.entry_overhead())
        .sum();
    let mut delta = Delta::zero();
    let tree = TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest.clone())
        .replay(ops, storage)
        .await?
        .persist(&mut delta)?;
    store(&mut delta, storage);
    Ok((tree, weight))
}

/// Applies `ops` to `tree` by `path` and stores what it writes.
async fn apply(
    path: &str,
    tree: Tree,
    ops: Vec<NoveltyEntry<Vec<u8>>>,
    storage: &Blocks,
) -> Result<Tree> {
    let mut delta = Delta::zero();
    let tree = match path {
        "single" => {
            let mut edit = tree.edit();
            for op in ops {
                let key: TreeKey = op.key.as_slice().try_into()?;
                let NoveltyOp::Assert(value) = op.op else {
                    unreachable!("the harness only inserts")
                };
                edit = edit.insert(key, value, storage).await?;
            }
            edit.persist(&mut delta)?
        }
        "integrate" => {
            let changes =
                ops.into_iter()
                    .map(
                        |op| -> Result<Change<TreeKey, Vec<u8>>, DialogSearchTreeError> {
                            let key: TreeKey =
                                op.key.as_slice().try_into().map_err(|_| {
                                    DialogSearchTreeError::Node("a 96-byte key".into())
                                })?;
                            let NoveltyOp::Assert(value) = op.op else {
                                unreachable!("the harness only inserts")
                            };
                            Ok(Change::Add(Entry::new(key, value)))
                        },
                    )
                    .collect::<Vec<_>>();
            tree.edit()
                .integrate(futures_util::stream::iter(changes), storage)
                .await?
                .persist(&mut delta)?
        }
        "replay" => tree
            .edit()
            .replay(ops, storage)
            .await?
            .persist(&mut delta)?,
        "commits" => {
            let mut tree = tree;
            for op in ops {
                tree = tree
                    .edit()
                    .replay(vec![op], storage)
                    .await?
                    .persist(&mut delta)?;
                store(&mut delta, storage);
            }
            tree
        }
        other => anyhow::bail!("unknown FRC_PATH {other}"),
    };
    store(&mut delta, storage);
    Ok(tree)
}

/// The measured phase, its own symbol so callgrind can toggle on it.
#[inline(never)]
#[unsafe(no_mangle)]
fn forced_run_cost_measured(
    runtime: &tokio::runtime::Runtime,
    path: &str,
    tree: Tree,
    ops: Vec<NoveltyEntry<Vec<u8>>>,
    storage: &Blocks,
) -> Result<Tree> {
    runtime.block_on(apply(path, tree, ops, storage))
}

#[test]
#[ignore = "a measurement harness, run by hand"]
fn forced_run_cost() -> Result<()> {
    let run = env("FRC_RUN", 4000);
    let edits = env("FRC_EDITS", 16);
    let seed = env("FRC_SEED", 1) as u64;
    let path = std::env::var("FRC_PATH").unwrap_or_else(|_| "replay".into());
    let region = std::env::var("FRC_REGION").unwrap_or_else(|_| "run".into());
    let manifest = Manifest::default();
    let storage = Blocks::new();
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ seed;
    let (tree, weight) = runtime.block_on(base(run, &manifest, &mut rng, &storage))?;

    // The edits are drawn from their own stream, so every path and every
    // size of batch at one seed inserts a prefix of the same keys.
    let mut keys = 0xD1B5_4A32_D192_ED03u64 ^ seed;
    let mut ops: Vec<NoveltyEntry<Vec<u8>>> = (0..edits)
        .map(|_| match region.as_str() {
            "plain" => assert_op(random_key(0x30, 0x00, &mut keys)),
            _ => {
                let second = 1 + (xorshift(&mut keys) % 254) as u8;
                assert_op(quiet_key(0x20, second, &mut keys, &manifest))
            }
        })
        .collect();
    // A commit hands its flush the ops in key order.
    ops.sort_by(|a, b| a.key.cmp(&b.key));

    let before = run_work::counts();
    let started = Instant::now();
    let tree = forced_run_cost_measured(&runtime, &path, tree, ops, &storage)?;
    let elapsed = started.elapsed();
    let after = run_work::counts();
    eprintln!(
        "frc path={path} region={region} run={run} weight={weight} ceiling={} edits={edits} \
         seed={seed} merges={} recuts={} taken={} ns={} root={}",
        manifest.frame_ceiling(),
        after.0 - before.0,
        after.1 - before.1,
        after.2 - before.2,
        elapsed.as_nanos(),
        tree.root(),
    );
    Ok(())
}
