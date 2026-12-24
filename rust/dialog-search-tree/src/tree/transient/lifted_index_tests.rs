//! An edit after a delete never fails on what the delete left (#1454). A
//! delete that joins or cuts an index hands its buffered writes to the nodes
//! that take its place, and those may be indexes still in the store.

use anyhow::Result;
use dialog_common::Blake3Hash;
use futures_util::TryStreamExt as _;
use std::collections::BTreeMap;

use crate::helpers::{Blocks, test_subject};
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

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// What goes wrong in a program of random edits drawn from `seed`, buffered
/// and direct in turn, in a tree opened again every round: an edit that
/// fails, an entry lost or back, or a tree other than the one its entries
/// make alone.
async fn program(seed: u64) -> Result<Option<String>> {
    let storage = Blocks::new();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
    let mut draw = |below: u64| xorshift(&mut rng) % below;
    let manifest = Manifest {
        fanout_n: 1 + draw(3) as u8,
        max_segment: [120, 200, 400][draw(3) as usize],
        frame_ceiling_factor: 1 + draw(2) as u32,
        ..Manifest::default()
    };
    let span = [24, 60, 200][draw(3) as usize];
    let size = [1, 30, 90][draw(3) as usize];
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
                let mut edit = HitchhikerTree::open(&tree).with_op_buf_size(1 << 20);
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
        for at in 0..span as u32 {
            let found = tree.get(&key(at), &storage).await?;
            if found.as_ref() != expected.get(&key(at)) {
                return Ok(Some(format!(
                    "round {round}: a read of key {at} finds {}, a scan agrees with the {}",
                    if found.is_some() {
                        "a value"
                    } else {
                        "nothing"
                    },
                    if held == expected { "model" } else { "read" },
                )));
            }
        }
        if held != expected {
            return Ok(Some(format!(
                "round {round}: {} entries, and should hold {}",
                held.len(),
                expected.len()
            )));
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

/// No program of random edits fails or loses an entry, over trees whose
/// index frames are split.
#[dialog_common::test]
async fn it_edits_a_tree_in_any_order_over_split_frames() -> Result<()> {
    let count = std::env::var("PROGRAMS").map_or(Ok(400), |count| count.parse())?;
    let mut wrong = Vec::new();
    for seed in 0..count {
        if let Some(what) = program(seed).await? {
            wrong.push(format!("seed {seed}, {what}"));
        }
    }
    assert!(wrong.is_empty(), "{} of {count}: {wrong:#?}", wrong.len());
    Ok(())
}

// SHRINK
type Rounds = Vec<Vec<(u32, bool)>>;
async fn wrong(
    manifest: &Manifest,
    size: usize,
    first: &[u32],
    rounds: &Rounds,
    say: bool,
) -> Option<String> {
    let storage = Blocks::new();
    let mut expected = Entries::new();
    let mut edit =
        TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(test_subject(), manifest.clone());
    for at in first {
        edit = edit
            .insert(key(*at), vec![1; size], &storage)
            .await
            .unwrap();
        expected.insert(key(*at), vec![1; size]);
    }
    let mut delta = Delta::zero();
    let mut tree = edit.persist(&mut delta).unwrap();
    store(&mut delta, &storage);
    for (round, edits) in rounds.iter().enumerate() {
        if edits.is_empty() {
            continue;
        }
        for (at, ins) in edits {
            if *ins {
                expected.insert(key(*at), vec![round as u8; size]);
            } else {
                expected.remove(&key(*at));
            }
        }
        let mut delta = Delta::zero();
        let done: Result<Tree> = async {
            if round % 2 == 0 {
                let mut edit = HitchhikerTree::open(&tree).with_op_buf_size(1 << 20);
                for (at, ins) in edits {
                    edit = if *ins {
                        edit.insert(key(*at), vec![round as u8; size], &storage)
                            .await?
                    } else {
                        edit.delete(key(*at), &storage).await?
                    };
                }
                Ok(Tree::at(test_subject(), edit.persist(&mut delta)?))
            } else {
                let mut edit = tree.edit();
                for (at, ins) in edits {
                    edit = if *ins {
                        edit.insert(key(*at), vec![round as u8; size], &storage)
                            .await?
                    } else {
                        edit.delete(&key(*at), &storage).await?
                    };
                }
                Ok(edit.persist(&mut delta)?)
            }
        }
        .await;
        tree = match done {
            Ok(tree) => tree,
            Err(e) => return Some(e.to_string()),
        };
        store(&mut delta, &storage);
        if say {
            dump(&tree, &storage, &format!("after round {round}")).await;
        }
        let rows: Vec<_> = tree
            .stream_range([0; 24]..=[u8::MAX; 24], &storage)
            .try_collect()
            .await
            .unwrap();
        let held: Entries = rows.into_iter().map(|row| (row.key, row.value)).collect();
        if held != expected {
            let n = |k: &TreeKey| u32::from_be_bytes(k[..4].try_into().unwrap());
            return Some(format!(
                "round {round} lost {:?} back {:?}",
                expected
                    .keys()
                    .filter(|k| !held.contains_key(*k))
                    .map(n)
                    .collect::<Vec<_>>(),
                held.keys()
                    .filter(|k| !expected.contains_key(*k))
                    .map(n)
                    .collect::<Vec<_>>()
            ));
        }
    }
    None
}
#[tokio::test]
async fn shrink() {
    let seed: u64 = std::env::var("SEED").unwrap().parse().unwrap();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
    let mut draw = |below: u64| xorshift(&mut rng) % below;
    let manifest = Manifest {
        fanout_n: 1 + draw(3) as u8,
        max_segment: [120, 200, 400][draw(3) as usize],
        frame_ceiling_factor: 1 + draw(2) as u32,
        ..Manifest::default()
    };
    let span = [24, 60, 200][draw(3) as usize];
    let size = [1, 30, 90][draw(3) as usize];
    let mut first: Vec<u32> = (0..span as u32).step_by(4).collect();
    let mut rounds: Rounds = (0..8)
        .map(|_| {
            (0..1 + draw(10))
                .map(|_| (draw(span) as u32, draw(5) < 3))
                .collect()
        })
        .collect();
    println!(
        "full: {:?}",
        wrong(&manifest, size, &first, &rounds, false).await
    );
    loop {
        let mut less = false;
        for at in (0..first.len()).rev() {
            let mut f = first.clone();
            f.remove(at);
            if wrong(&manifest, size, &f, &rounds, false).await.is_some() {
                first = f;
                less = true;
            }
        }
        for r in 0..rounds.len() {
            for at in (0..rounds[r].len()).rev() {
                let mut f = rounds.clone();
                f[r].remove(at);
                if wrong(&manifest, size, &first, &f, false).await.is_some() {
                    rounds = f;
                    less = true;
                }
            }
        }
        if !less {
            break;
        }
    }
    println!(
        "fanout {} segment {} factor {} size {size} first {first:?} rounds {rounds:?}\n {:?}",
        manifest.fanout_n,
        manifest.max_segment,
        manifest.frame_ceiling_factor,
        wrong(&manifest, size, &first, &rounds, false).await
    );
}
async fn dump(tree: &Tree, storage: &Blocks, label: &str) {
    use super::*;
    println!("--- {label}");
    let n = |k: &[u8]| {
        if k.is_empty() {
            "min".to_string()
        } else {
            let mut b = [0u8; 4];
            let l = k.len().min(4);
            b[..l].copy_from_slice(&k[..l]);
            format!("{}({})", u32::from_be_bytes(b), k.len())
        }
    };
    let mut root = Node::<TreeKey, Vec<u8>>::Persistent(Link {
        separator: Vec::new().into(),
        node: tree.root().clone(),
        scale: Default::default(),
    });
    let reading = Reading::new(test_subject());
    lift(&mut root, storage, &reading).await.unwrap();
    let mut stack = vec![(0usize, root)];
    while let Some((depth, node)) = stack.pop() {
        let Node::Transient(node) = node else {
            panic!()
        };
        let at = n(node
            .separator()
            .map(|s| s.to_vec())
            .unwrap_or_default()
            .as_slice());
        match node {
            TransientNode::Index(mut index) => {
                let ops: Vec<_> = index
                    .novelty
                    .take_all::<TreeKey>()
                    .unwrap()
                    .iter()
                    .map(|o| {
                        format!(
                            "{}{}",
                            if matches!(o.op, NoveltyOp::Retract) {
                                "-"
                            } else {
                                "+"
                            },
                            n(&o.key)
                        )
                    })
                    .collect();
                println!(
                    "{:w$}index from {at}, {} links, buffer {ops:?}",
                    "",
                    index.children.len(),
                    w = depth * 4
                );
                for mut child in index.children.into_iter().rev() {
                    lift(&mut child, storage, &reading).await.unwrap();
                    stack.push((depth + 1, child));
                }
            }
            TransientNode::Segment(segment) => println!(
                "{:w$}leaf from {at}: {:?}",
                "",
                segment
                    .entries()
                    .iter()
                    .map(|e| n(&e.key))
                    .collect::<Vec<_>>(),
                w = depth * 4
            ),
        }
    }
}
#[tokio::test]
async fn seven() {
    let manifest = Manifest {
        fanout_n: 1,
        max_segment: 200,
        frame_ceiling_factor: 1,
        ..Manifest::default()
    };
    let rounds = vec![
        vec![],
        vec![(17, true), (13, true)],
        vec![],
        vec![(0, true)],
        vec![(15, false), (18, true)],
        vec![(13, false), (15, true)],
    ];
    {
        let storage = Blocks::new();
        let mut delta = Delta::zero();
        let mut edit = TransientTree::<TreeKey, Vec<u8>>::empty_with_manifest(
            test_subject(),
            manifest.clone(),
        );
        for at in [16, 17, 13, 0] {
            edit = edit.insert(key(at), vec![1], &storage).await.unwrap();
        }
        let tree = edit.persist(&mut delta).unwrap();
        store(&mut delta, &storage);
        let edit = HitchhikerTree::open(&tree)
            .with_op_buf_size(1 << 20)
            .insert(key(15), vec![2], &storage)
            .await
            .unwrap()
            .insert(key(18), vec![2], &storage)
            .await
            .unwrap();
        let mut delta = Delta::zero();
        let tree = Tree::at(test_subject(), edit.persist(&mut delta).unwrap());
        store(&mut delta, &storage);
        println!(
            "GET before {:?}",
            tree.get(&key(15), &storage).await.unwrap()
        );
        let mut delta = Delta::zero();
        let tree = tree
            .edit()
            .delete(&key(13), &storage)
            .await
            .unwrap()
            .persist(&mut delta)
            .unwrap();
        store(&mut delta, &storage);
        println!(
            "GET after deleting 13 {:?}",
            tree.get(&key(15), &storage).await.unwrap()
        );
    }
    println!(
        "SEVEN {:?}",
        wrong(&manifest, 1, &[16], &rounds, false).await
    );
    for upto in [1usize, 2] {
        let mut r = rounds.clone();
        r[5].truncate(upto);
        println!(
            "SEVEN upto {upto}: {:?}",
            wrong(&manifest, 1, &[16], &r, true).await
        );
    }
}
