//! An edit that dissolves an index-level coin cut fuses the subtree after
//! the cut into the one before it. When the frame ceiling split the index
//! frame after the cut, the frame's later pieces are re-cut with the fused
//! head: their forced cuts were placed greedily from the frame's old start,
//! and the fusion moves that start. These pin that the edit lands on the
//! tree the same entries make when inserted from scratch.

use anyhow::Result;
use dialog_common::Blake3Hash;

use crate::helpers::Blocks;
use crate::{Delta, Manifest, NodeBody, PersistentNode, PersistentTree, TransientTree};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type TreeKey = [u8; 40];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// A 40-byte key: `band` and `cluster` lead, `suffix` ends it, and 32
/// shared bytes sit between, so keys of one cluster differ only in their
/// last bytes.
fn key(band: u8, cluster: u32, suffix: u32) -> TreeKey {
    let mut key = [0x61u8; 40];
    key[0] = band;
    key[1..4].copy_from_slice(&cluster.to_be_bytes()[1..]);
    key[36..40].copy_from_slice(&suffix.to_be_bytes());
    key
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

/// The tree `entries` make inserted one at a time under `manifest`.
async fn inserted(
    manifest: &Manifest,
    entries: &[(TreeKey, Vec<u8>)],
    storage: &Blocks,
) -> Result<Tree> {
    let mut edit =
        TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest.clone());
    for (key, value) in entries {
        edit = edit.insert(*key, value.clone(), storage).await?;
    }
    let mut delta = Delta::zero();
    let tree = edit.persist(&mut delta)?;
    store(&mut delta, storage);
    Ok(tree)
}

/// `tree` with `keys` deleted, one persisted edit each.
async fn deleted(tree: &Tree, keys: &[TreeKey], storage: &Blocks) -> Result<Tree> {
    let mut tree = tree.clone();
    for key in keys {
        let mut delta = Delta::zero();
        tree = tree
            .edit()
            .delete(key, storage)
            .await?
            .persist(&mut delta)?;
        store(&mut delta, storage);
    }
    Ok(tree)
}

/// Natural keys `key(2, n, 0)` with a value of `length` bytes each.
fn naturals(spec: &[(u32, usize)]) -> Vec<(TreeKey, Vec<u8>)> {
    spec.iter()
        .map(|&(n, length)| (key(2, n, 0), vec![length as u8; length]))
        .collect()
}

/// Deleting `key(2, 286, 0)` dissolves the level-1 coin cut at its seam
/// (the joined seam's separator ranks lower), so the level-1 node it began
/// fuses into its left sibling. The level-1 frame after the cut was split
/// by the ceiling, at `key(2, 350, 0)`, greedily from `key(2, 286, 0)`.
/// The fused frame starts further left and the ceiling places no cut
/// there: the tree built without the key has none. Fusing only the frame's
/// first piece kept the old cut, so the delete made a tree no insert order
/// makes, and the root depended on whether the key had ever been there.
///
/// Every byte-pacing parameter is the default but `max_segment`, which is
/// small so 25 entries span split index frames (the defaults need
/// thousands of leaves for one).
#[dialog_common::test]
async fn it_recuts_a_split_frame_fused_into_its_left_sibling() -> Result<()> {
    let storage = Blocks::new();
    let manifest = Manifest {
        max_segment: 256,
        ..Manifest::default()
    };
    let entries = naturals(&[
        (272, 22),
        (274, 19),
        (280, 18),
        (284, 13),
        (286, 22),
        (290, 10),
        (292, 18),
        (298, 31),
        (302, 16),
        (306, 24),
        (310, 31),
        (312, 24),
        (324, 14),
        (326, 22),
        (330, 31),
        (332, 30),
        (338, 21),
        (340, 29),
        (344, 15),
        (350, 22),
        (352, 12),
        (354, 25),
        (356, 11),
        (372, 18),
        (374, 8),
    ]);
    let doomed = key(2, 286, 0);
    let tree = inserted(&manifest, &entries, &storage).await?;
    let edited = deleted(&tree, &[doomed], &storage).await?;

    let survivors: Vec<_> = entries
        .iter()
        .filter(|(key, _)| *key != doomed)
        .cloned()
        .collect();
    let scratch = inserted(&manifest, &survivors, &storage).await?;
    assert_eq!(
        edited.canonical_divergences(&storage).await?,
        Vec::<String>::new()
    );
    assert_eq!(edited.root(), scratch.root());
    Ok(())
}

/// The same fusion one level up: deleting `key(1, 0, 332)`, a level-2
/// coin cut, fuses the level-2 node it began into its left sibling, and
/// the fusion descends to level 1, where the neighbour's first level-1
/// node is the head of a frame the ceiling split. The pieces after the
/// head are re-cut with it there too, not only at the level the fusion
/// starts from.
#[dialog_common::test]
async fn it_recuts_a_split_frame_below_the_fused_level() -> Result<()> {
    let storage = Blocks::new();
    let manifest = Manifest {
        max_segment: 512,
        ..Manifest::default()
    };
    let entries: Vec<(TreeKey, Vec<u8>)> = [
        (324, 25),
        (332, 9),
        (336, 15),
        (356, 10),
        (380, 18),
        (384, 31),
        (388, 17),
        (396, 12),
        (408, 24),
        (416, 10),
        (420, 25),
        (424, 12),
        (432, 21),
        (436, 28),
        (440, 31),
        (444, 10),
        (456, 25),
        (460, 14),
        (464, 21),
        (468, 10),
        (472, 15),
        (476, 23),
    ]
    .iter()
    .map(|&(suffix, length)| (key(1, 0, suffix), vec![length as u8; length]))
    .collect();
    let doomed = key(1, 0, 332);
    let tree = inserted(&manifest, &entries, &storage).await?;
    let edited = deleted(&tree, &[doomed], &storage).await?;

    let survivors: Vec<_> = entries
        .iter()
        .filter(|(key, _)| *key != doomed)
        .cloned()
        .collect();
    let scratch = inserted(&manifest, &survivors, &storage).await?;
    assert_eq!(
        edited.canonical_divergences(&storage).await?,
        Vec::<String>::new()
    );
    assert_eq!(edited.root(), scratch.root());
    Ok(())
}

/// Seed `seed`'s entries, sorted: up to three clusters of keys that share
/// 32 bytes (one stretch under a small `max_separator`, which the backstop
/// force-splits), each followed by natural keys.
fn clustered(seed: u64) -> Vec<(TreeKey, Vec<u8>)> {
    const NATURAL: u32 = 96;
    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (seed + 1);
    let clusters = 1 + (xorshift(&mut rng) % 3) as u32;
    let width = 40 + (xorshift(&mut rng) % 200) as u32;
    let mut entries = Vec::new();
    for cluster in 0..clusters {
        for suffix in 0..width {
            if !xorshift(&mut rng).is_multiple_of(4) {
                let length = 8 + (xorshift(&mut rng) % 24) as usize;
                entries.push((key(1, cluster, suffix * 4), vec![length as u8; length]));
            }
        }
        for natural in 0..NATURAL {
            if !xorshift(&mut rng).is_multiple_of(4) {
                let length = 8 + (xorshift(&mut rng) % 24) as usize;
                entries.push((
                    key(2, cluster * NATURAL * 2 + natural * 2, 0),
                    vec![length as u8; length],
                ));
            }
        }
    }
    entries.sort();
    entries
}

/// The separators of every link to an index node: the seams that are cuts
/// at level 1 or above, coin or forced.
async fn index_seams(tree: &Tree, storage: &Blocks) -> Result<Vec<Vec<u8>>> {
    let mut seams = Vec::new();
    let mut level: Vec<Blake3Hash> = vec![tree.root().clone()];
    loop {
        let mut next = Vec::new();
        for hash in &level {
            let node: PersistentNode<TreeKey, Vec<u8>> = tree.reading().node(storage, hash).await?;
            if let NodeBody::Index(index) = node.body() {
                for at in 0..index.len() {
                    next.push(index.hash_at(at)?.clone());
                }
            }
        }
        let Some(first) = next.first() else { break };
        let child: PersistentNode<TreeKey, Vec<u8>> = tree.reading().node(storage, first).await?;
        if !matches!(child.body(), NodeBody::Index(_)) {
            break;
        }
        for hash in &level {
            let node: PersistentNode<TreeKey, Vec<u8>> = tree.reading().node(storage, hash).await?;
            if let NodeBody::Index(index) = node.body() {
                for at in 0..index.len() {
                    seams.push(index.separator(at)?);
                }
            }
        }
        level = next;
    }
    Ok(seams)
}

/// The manifests the property test runs under: byte pacing with a frame
/// ceiling, at targets small enough that a few hundred entries make split
/// index frames, with natural separators and with a separator bound that
/// vetoes the clusters' seams.
fn manifests() -> Vec<Manifest> {
    vec![
        Manifest {
            max_segment: 256,
            ..Manifest::default()
        },
        Manifest {
            max_segment: 512,
            ..Manifest::default()
        },
        Manifest {
            fanout_n: 2,
            max_separator: 8,
            max_segment: 256,
            ..Manifest::default()
        },
    ]
}

/// For trees of clusters and natural keys under several manifests, every
/// key that begins an index node (the edits that can dissolve an index
/// cut, and so fuse frames) is deleted on its own, and the result must be
/// the canonical shape of what is left. Seed 198 under the
/// `max_separator: 8` manifest is the report this was found from: two
/// deletes there, `key(2, 338, 0)` and `key(2, 286, 0)`, made different
/// roots in the two orders, which the test also checks.
///
/// Fails without the re-cut of a fused frame's later pieces: when written,
/// 23 of its 1,567 deletes were not canonical, and the two orders differed.
#[dialog_common::test]
async fn it_deletes_index_cuts_into_canonical_trees() -> Result<()> {
    let seeds: u64 = if cfg!(target_arch = "wasm32") { 3 } else { 12 };
    let mut tried = 0usize;
    for manifest in manifests() {
        for seed in (0..seeds).chain([198]) {
            let storage = Blocks::new();
            let entries = clustered(seed);
            let tree = inserted(&manifest, &entries, &storage).await?;
            for seam in index_seams(&tree, &storage).await? {
                let at = entries.partition_point(|(key, _)| key.as_slice() < seam.as_slice());
                let Some((doomed, _)) = entries.get(at) else {
                    continue;
                };
                let edited = deleted(&tree, &[*doomed], &storage).await?;
                assert_eq!(
                    edited.canonical_divergences(&storage).await?,
                    Vec::<String>::new(),
                    "seed {seed} under {manifest:?}: deleting {doomed:?}"
                );
                tried += 1;
            }
        }
    }
    // 1,567 deletes natively and fewer on wasm, which runs fewer seeds.
    let least = if cfg!(target_arch = "wasm32") {
        100
    } else {
        1000
    };
    assert!(
        tried > least,
        "the trees must have index cuts to delete ({tried})"
    );

    let storage = Blocks::new();
    let manifest = manifests()[2].clone();
    let tree = inserted(&manifest, &clustered(198), &storage).await?;
    let (first, second) = (key(2, 338, 0), key(2, 286, 0));
    let one = deleted(&tree, &[first, second], &storage).await?;
    let other = deleted(&tree, &[second, first], &storage).await?;
    assert_eq!(one.root(), other.root(), "the order of two deletes");
    Ok(())
}

/// The edits of the report the insert path was named in, under its
/// manifest: two inserts of keys that are not in seed 35's tree and the
/// delete of one that is. Applied in every one of the six orders, each one
/// persisted on its own, they must make one root, the one the surviving
/// entries make from scratch. Without the re-cut of a fused frame's later
/// pieces the orders that delete last made a second root.
#[dialog_common::test]
async fn it_lands_on_one_root_whatever_order_the_edits_take() -> Result<()> {
    let manifest = Manifest {
        fanout_n: 1,
        max_separator: 8,
        max_segment: 300,
        frame_ceiling_factor: 1,
        ..Manifest::default()
    };
    let storage = Blocks::new();
    let entries = clustered(35);
    let (first, second, doomed) = (key(2, 57, 0), key(2, 148, 0), key(2, 192, 0));
    let held = |key: &TreeKey| {
        entries
            .binary_search_by(|(other, _)| other.cmp(key))
            .is_ok()
    };
    assert!(!held(&first) && !held(&second) && held(&doomed));
    let tree = inserted(&manifest, &entries, &storage).await?;

    let mut survivors: Vec<_> = entries
        .iter()
        .filter(|(key, _)| *key != doomed)
        .cloned()
        .collect();
    survivors.push((first, vec![14; 14]));
    survivors.push((second, vec![12; 12]));
    survivors.sort();
    let scratch = inserted(&manifest, &survivors, &storage).await?;

    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut edited = tree.clone();
        for edit in order {
            let mut delta = Delta::zero();
            let transient = match edit {
                0 => edited.edit().insert(first, vec![14; 14], &storage).await?,
                1 => edited.edit().insert(second, vec![12; 12], &storage).await?,
                _ => edited.edit().delete(&doomed, &storage).await?,
            };
            edited = transient.persist(&mut delta)?;
            store(&mut delta, &storage);
        }
        assert_eq!(
            edited.root(),
            scratch.root(),
            "edits in the order {order:?}"
        );
    }
    Ok(())
}

/// An insert cannot dissolve an index cut, so only a delete reaches the
/// fusion these tests pin. A key inserted as its leaf's new first key was
/// routed there, so it sorts at or after the leaf's separator and before
/// the old first key. The separator is a prefix of the old first key, so
/// it is a prefix of the new key too, and re-deriving the separator from
/// the new key (`Distribution::reseparate`) gives the same bytes. A key
/// that sorts below the separator goes to the leaf on the left, as its
/// last key, and the separator still sorts above it. Either way the seam
/// keeps its separator, and with it its rank.
#[dialog_common::test]
async fn it_rederives_the_same_separator_for_a_key_inserted_at_a_leaf_start() -> Result<()> {
    use crate::{Distribution, Geometric};

    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut tried = 0usize;
    for _ in 0..4000 {
        // Two keys that share a prefix of random length, then diverge.
        let shared = (xorshift(&mut rng) % 12) as usize;
        let mut left: Vec<u8> = (0..shared).map(|_| xorshift(&mut rng) as u8).collect();
        let mut right = left.clone();
        let low = (xorshift(&mut rng) % 200) as u8;
        left.push(low);
        right.push(low + 1 + (xorshift(&mut rng) % 50) as u8);
        for _ in 0..(xorshift(&mut rng) % 6) {
            left.push(xorshift(&mut rng) as u8);
        }
        for _ in 0..1 + (xorshift(&mut rng) % 6) {
            right.push(1 + (xorshift(&mut rng) % 255) as u8);
        }
        let separator = Geometric::separator(&left, &right);
        assert!(right.starts_with(&separator));

        // Every key from the separator up to the old first key: the
        // separator itself, the separator with a tail below the old first
        // key's, and the old first key cut short.
        let mut candidates = vec![separator.clone()];
        let mut padded = separator.clone();
        padded.extend(std::iter::repeat_n(0u8, 4));
        candidates.push(padded);
        for length in separator.len()..right.len() {
            candidates.push(right[..length].to_vec());
        }
        for inserted in candidates {
            if inserted.as_slice() >= right.as_slice() {
                continue;
            }
            assert!(inserted.as_slice() >= separator.as_slice());
            assert_eq!(
                Geometric::reseparate(&inserted, &separator),
                separator,
                "inserting {inserted:?} below {right:?}, after {left:?}"
            );
            tried += 1;
        }
    }
    assert!(tried > 4000, "the keys must leave room to insert ({tried})");
    Ok(())
}

/// The same in a tree: for every coin cut at an index level, a key is
/// inserted at the start of the leaf that begins there (the cut's
/// separator, padded to a key). The cut is still there afterwards, under
/// the same separator, and the tree is the one its entries make from
/// scratch. So no insert at a leaf's start moves the start of an index
/// frame, where a delete of the leaf's first key can.
///
/// A key just below the separator is inserted too. It lands at the end of
/// the leaf on the left, where it can dissolve that leaf's closing cut and
/// with it the index cut. That is a fusion into the right neighbour, whose
/// frames the edit merges whole before it re-cuts them, so the tree must
/// be canonical there as well; only the cut itself is not expected to
/// stay.
#[dialog_common::test]
async fn it_keeps_an_index_cut_when_a_key_is_inserted_at_its_leaf_start() -> Result<()> {
    use crate::{BOTTOM_RANK, Distribution, Geometric, Hashed};

    let seeds: u64 = if cfg!(target_arch = "wasm32") { 2 } else { 6 };
    let (mut starts, mut ends) = (0usize, 0usize);
    for manifest in manifests() {
        for seed in 0..seeds {
            let storage = Blocks::new();
            let entries = clustered(seed);
            let tree = inserted(&manifest, &entries, &storage).await?;
            for seam in index_seams(&tree, &storage).await? {
                // Coin cuts only: a forced cut is placed by weight, and any
                // insert into its frame may move it.
                if seam.is_empty()
                    || seam.len() > 39
                    || Geometric::seam_rank(Hashed::from(&seam), &manifest) <= BOTTOM_RANK + 1
                {
                    continue;
                }
                let held = |key: &TreeKey| {
                    entries
                        .binary_search_by(|(other, _)| other.cmp(key))
                        .is_ok()
                };

                let mut start = [0u8; 40];
                start[..seam.len()].copy_from_slice(&seam);
                if !held(&start) {
                    let mut delta = Delta::zero();
                    let edited = tree
                        .edit()
                        .insert(start, vec![9; 9], &storage)
                        .await?
                        .persist(&mut delta)?;
                    store(&mut delta, &storage);
                    assert_eq!(
                        edited.canonical_divergences(&storage).await?,
                        Vec::<String>::new(),
                        "seed {seed} under {manifest:?}: inserting {start:?}"
                    );
                    assert!(
                        index_seams(&edited, &storage).await?.contains(&seam),
                        "seed {seed} under {manifest:?}: inserting {start:?} dissolved its cut"
                    );
                    starts += 1;
                }

                let last = seam.len() - 1;
                if seam[last] > 0 {
                    let mut end = [0xFFu8; 40];
                    end[..seam.len()].copy_from_slice(&seam);
                    end[last] -= 1;
                    if !held(&end) {
                        let mut delta = Delta::zero();
                        let edited = tree
                            .edit()
                            .insert(end, vec![9; 9], &storage)
                            .await?
                            .persist(&mut delta)?;
                        store(&mut delta, &storage);
                        assert_eq!(
                            edited.canonical_divergences(&storage).await?,
                            Vec::<String>::new(),
                            "seed {seed} under {manifest:?}: inserting {end:?}"
                        );
                        ends += 1;
                    }
                }
            }
        }
    }
    let least = if cfg!(target_arch = "wasm32") {
        30
    } else {
        300
    };
    assert!(
        starts > least && ends > least,
        "the trees must have coin cuts at index levels ({starts}, {ends})"
    );
    Ok(())
}
