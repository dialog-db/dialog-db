//! A stitch keeps the writes its sources still hold in buffers. A buffered
//! write sits in an index node, pending against the keys that node covers,
//! and a node covers keys past its last stored entry, up to the next node's
//! first. A range that starts in that gap takes no stored entry from the
//! node, so the carve drops the node; the writes buffered in it for keys
//! inside the range are the range's content all the same.

use anyhow::Result;
use dialog_common::Blake3Hash;

use super::Piece;
use crate::helpers::Blocks;
use crate::{Delta, HitchhikerTree, Manifest, PersistentNode, PersistentTree, TransientTree};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type TreeKey = [u8; 4];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;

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

/// A tree of the even keys below 600 with writes of some odd keys still
/// buffered in its index nodes, and those odd keys.
async fn buffered(seed: u64, storage: &Blocks) -> Result<(Tree, Vec<TreeKey>)> {
    // A small `max_segment` gives a few hundred keys several index levels
    // for the buffers to sit in.
    let manifest = Manifest {
        max_segment: 256,
        ..Manifest::default()
    };
    let mut edit: TransientTree<TreeKey, Vec<u8>> =
        TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest);
    for n in 0..300u32 {
        edit = edit
            .insert((n * 2).to_be_bytes(), vec![1; 12], storage)
            .await?;
    }
    let mut delta = Delta::zero();
    let base = edit.persist(&mut delta)?;
    store(&mut delta, storage);

    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
    let mut written = Vec::new();
    let mut tree = HitchhikerTree::open(&base).with_op_buf_size(4);
    for _ in 0..40 {
        let key = ((xorshift(&mut rng) % 300) as u32 * 2 + 1).to_be_bytes();
        tree = tree.insert(key, vec![9; 12], storage).await?;
        written.push(key);
    }
    let mut delta = Delta::zero();
    let root = tree.persist(&mut delta)?;
    store(&mut delta, storage);
    written.sort();
    written.dedup();
    Ok((Tree::at(crate::helpers::test_subject(), root), written))
}

/// Every buffered write is the first key of a range in turn, and the last
/// key of another. The stitch of that one range must read the write back.
/// Some of these keys follow the last stored entry of the index node that
/// buffers them; the carve dropped that node, and the write with it.
#[dialog_common::test]
async fn it_keeps_a_write_buffered_in_a_node_the_range_takes_no_entry_from() -> Result<()> {
    let seeds: u64 = if cfg!(target_arch = "wasm32") { 2 } else { 6 };
    for seed in 0..seeds {
        let storage = Blocks::new();
        let (source, written) = buffered(seed, &storage).await?;
        for key in &written {
            for range in [*key..=[0xFF; 4], [0; 4]..=*key, *key..=*key] {
                let stitched = TransientTree::stitch(
                    &crate::helpers::test_subject(),
                    vec![Piece::Range {
                        source: &source,
                        range: range.clone(),
                    }],
                    &storage,
                )
                .await?;
                let mut delta = Delta::zero();
                let stitched = stitched.persist(&mut delta)?;
                store(&mut delta, &storage);
                assert_eq!(
                    stitched.get(key, &storage).await?,
                    Some(vec![9; 12]),
                    "seed {seed}: the range {range:?} lost the write buffered at {key:?}"
                );
            }
        }
    }
    Ok(())
}

/// A stitch does not flush. Forty stored keys with some writes buffered
/// over them are cut into three ranges around each buffered key in turn,
/// the middle range holding that key alone, so no stored entry. The write
/// reads back, and the stitched root still counts forty stored entries: the
/// write went on waiting in a buffer of the part beside its range, and was
/// not written into a leaf.
#[dialog_common::test]
async fn it_leaves_a_write_buffered_when_its_range_holds_nothing_stored() -> Result<()> {
    let storage = Blocks::new();
    let manifest = Manifest {
        max_segment: 256,
        ..Manifest::default()
    };
    let mut edit: TransientTree<TreeKey, Vec<u8>> =
        TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest);
    for n in 0..40u32 {
        edit = edit
            .insert((n * 2).to_be_bytes(), vec![1; 12], &storage)
            .await?;
    }
    let mut delta = Delta::zero();
    let base = edit.persist(&mut delta)?;
    store(&mut delta, &storage);

    let written: Vec<TreeKey> = [3u32, 17, 31, 45, 59, 77]
        .iter()
        .map(|n| n.to_be_bytes())
        .collect();
    let mut tree = HitchhikerTree::open(&base).with_op_buf_size(2);
    for key in &written {
        tree = tree.insert(*key, vec![9; 12], &storage).await?;
    }
    let mut delta = Delta::zero();
    let root = tree.persist(&mut delta)?;
    store(&mut delta, &storage);
    let source = Tree::at(crate::helpers::test_subject(), root);

    let reading = crate::Reading::new(crate::helpers::test_subject());
    let stored = |tree: &Tree| {
        let (reading, storage, root) = (&reading, &storage, tree.root().clone());
        async move {
            let node: PersistentNode<TreeKey, Vec<u8>> = reading.node(storage, &root).await?;
            anyhow::Ok(node.scale())
        }
    };
    assert_eq!(stored(&source).await?, crate::Scale::of(40));

    for key in &written {
        let n = u32::from_be_bytes(*key);
        let stitched = TransientTree::stitch(
            &crate::helpers::test_subject(),
            vec![
                Piece::Range {
                    source: &source,
                    range: [0; 4]..=(n - 1).to_be_bytes(),
                },
                Piece::Range {
                    source: &source,
                    range: *key..=*key,
                },
                Piece::Range {
                    source: &source,
                    range: (n + 1).to_be_bytes()..=[0xFF; 4],
                },
            ],
            &storage,
        )
        .await?;
        let mut delta = Delta::zero();
        let stitched = stitched.persist(&mut delta)?;
        store(&mut delta, &storage);
        for other in &written {
            assert_eq!(
                stitched.get(other, &storage).await?,
                Some(vec![9; 12]),
                "a range of {key:?} alone lost the write at {other:?}"
            );
        }
        assert_eq!(
            stored(&stitched).await?,
            crate::Scale::of(40),
            "a range of {key:?} alone wrote a buffered write into a leaf"
        );
    }
    Ok(())
}
