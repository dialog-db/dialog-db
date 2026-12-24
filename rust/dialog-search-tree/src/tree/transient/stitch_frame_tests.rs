//! A stitch must land on the tree its entries make when inserted from
//! scratch, also where the frame ceiling split an index frame. The forced
//! cuts of a split frame are placed left to right from the frame's first
//! child, and each is placed only because the frame is heavier than the
//! ceiling. Carving a range out of a source can drop the frame's first
//! children (which moves its start) or its last ones (which can bring it
//! under the ceiling), and joining two parts puts a new start in front of
//! the right part's first frame. A stitch that re-cut only the nodes on
//! the seam spines left the frame's other pieces with cuts placed for a
//! frame that is no longer there.
//!
//! The stitch now merges each spine node with the other pieces of its
//! split frame before it re-cuts a seam (`lift_edge_frames`,
//! `widen_end_frames`) and re-cuts the outer edges a carve trimmed
//! (`recut_edges`). The property test at the end also covers the leaf
//! level: split leaf frames, vetoed stretches the backstop split, and the
//! leaf cut that closes a stretch, which a trim or a join can dissolve
//! (`split_dissolved_leaf`).

use anyhow::Result;
use dialog_common::Blake3Hash;

use super::Piece;
use crate::helpers::Blocks;
use crate::{Delta, Manifest, PersistentNode, PersistentTree, TransientTree};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type TreeKey = [u8; 40];
type Tree = PersistentTree<TreeKey, Vec<u8>>;
type Nodes = Delta<Blake3Hash, PersistentNode<TreeKey, Vec<u8>>>;

/// The natural key `n`: 40 bytes that differ from their neighbours' in the
/// first four.
fn key(n: u32) -> TreeKey {
    let mut key = [0x61u8; 40];
    key[0] = 2;
    key[1..4].copy_from_slice(&n.to_be_bytes()[1..]);
    key[36..40].copy_from_slice(&0u32.to_be_bytes());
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

/// The tree `entries` (key number, value length) make inserted one at a
/// time under `manifest`.
async fn inserted(manifest: &Manifest, entries: &[(u32, usize)], storage: &Blocks) -> Result<Tree> {
    let mut edit =
        TransientTree::empty_with_manifest(crate::helpers::test_subject(), manifest.clone());
    for &(n, length) in entries {
        edit = edit
            .insert(key(n), vec![length as u8; length], storage)
            .await?;
    }
    let mut delta = Delta::zero();
    let tree = edit.persist(&mut delta)?;
    store(&mut delta, storage);
    Ok(tree)
}

/// The persisted stitch of `pieces`.
async fn stitched(pieces: Vec<Piece<'_, TreeKey, Vec<u8>>>, storage: &Blocks) -> Result<Tree> {
    let tree = TransientTree::stitch(&crate::helpers::test_subject(), pieces, storage).await?;
    let mut delta = Delta::zero();
    let tree = tree.persist(&mut delta)?;
    store(&mut delta, storage);
    Ok(tree)
}

/// The default format with a small `max_segment`, so 25 entries span a
/// split index frame (the defaults need thousands of leaves for one).
fn manifest() -> Manifest {
    Manifest {
        max_segment: 256,
        ..Manifest::default()
    }
}

/// The entries of `it_recuts_a_split_frame_fused_into_its_left_sibling`.
/// Key 286 begins a level-1 node, and the level-1 frame after it is split
/// by the ceiling at key 350. Without key 286 the frame starts further
/// left and has no cut there.
const ENTRIES: [(u32, usize); 25] = [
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
];

fn without(doomed: u32) -> Vec<(u32, usize)> {
    ENTRIES
        .iter()
        .copied()
        .filter(|(n, _)| *n != doomed)
        .collect()
}

/// Two trees that differ only in key 286. Taking the keys up to 286 from
/// the tree that has it and the rest from the tree that does not gives
/// exactly the entries of the first tree, so the stitch must give its
/// root. The right part's frame was cut from a start that the join moves,
/// and the stitch keeps those cuts.
#[dialog_common::test]
async fn it_stitches_a_split_frame_behind_a_new_start_into_the_canonical_tree() -> Result<()> {
    let storage = Blocks::new();
    let with = inserted(&manifest(), &ENTRIES, &storage).await?;
    let lacking = inserted(&manifest(), &without(286), &storage).await?;

    let stitched = stitched(
        vec![
            Piece::Range {
                source: &with,
                range: key(0)..=key(286),
            },
            Piece::Range {
                source: &lacking,
                range: key(287)..=key(999),
            },
        ],
        &storage,
    )
    .await?;

    assert_eq!(
        stitched.canonical_divergences(&storage).await?,
        Vec::<String>::new()
    );
    assert_eq!(stitched.root(), with.root());
    Ok(())
}

/// The mirror image: the keys before 286 from the tree without it and the
/// rest from the tree with it are exactly the entries of the tree without
/// it. The right part brings the cut at key 350, which was placed for a
/// frame starting at 286; the joined frame starts further left and has no
/// cut there.
#[dialog_common::test]
async fn it_stitches_a_split_frame_into_a_longer_one_into_the_canonical_tree() -> Result<()> {
    let storage = Blocks::new();
    let with = inserted(&manifest(), &ENTRIES, &storage).await?;
    let lacking = inserted(&manifest(), &without(286), &storage).await?;

    let stitched = stitched(
        vec![
            Piece::Range {
                source: &lacking,
                range: key(0)..=key(285),
            },
            Piece::Range {
                source: &with,
                range: key(287)..=key(999),
            },
        ],
        &storage,
    )
    .await?;

    assert_eq!(
        stitched.canonical_divergences(&storage).await?,
        Vec::<String>::new()
    );
    assert_eq!(stitched.root(), lacking.root());
    Ok(())
}

/// One range with its start trimmed, so no join is involved: the keys from
/// 344 on. Seven entries fit one index frame, so the tree they make has a
/// root over its leaves. The carve keeps the cut at key 350 and the level
/// above it.
#[dialog_common::test]
async fn it_carves_the_end_of_a_split_frame_into_the_canonical_tree() -> Result<()> {
    let storage = Blocks::new();
    let source = inserted(&manifest(), &ENTRIES, &storage).await?;
    let kept: Vec<_> = ENTRIES.iter().copied().filter(|(n, _)| *n >= 344).collect();

    let carved = stitched(
        vec![Piece::Range {
            source: &source,
            range: key(344)..=key(999),
        }],
        &storage,
    )
    .await?;

    let scratch = inserted(&manifest(), &kept, &storage).await?;
    assert_eq!(
        carved.canonical_divergences(&storage).await?,
        Vec::<String>::new()
    );
    assert_eq!(carved.root(), scratch.root());
    Ok(())
}

/// One range with its end trimmed: the keys up to 350. The cut at key 350
/// was placed because the frame, with the keys after it, was heavier than
/// the ceiling. Without those keys the frame fits and has no cut, and the
/// carve keeps it.
#[dialog_common::test]
async fn it_carves_the_start_of_a_split_frame_into_the_canonical_tree() -> Result<()> {
    let storage = Blocks::new();
    let source = inserted(&manifest(), &ENTRIES, &storage).await?;
    let kept: Vec<_> = ENTRIES.iter().copied().filter(|(n, _)| *n <= 350).collect();

    let carved = stitched(
        vec![Piece::Range {
            source: &source,
            range: key(0)..=key(350),
        }],
        &storage,
    )
    .await?;

    let scratch = inserted(&manifest(), &kept, &storage).await?;
    assert_eq!(
        carved.canonical_divergences(&storage).await?,
        Vec::<String>::new()
    );
    assert_eq!(carved.root(), scratch.root());
    Ok(())
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// A 40-byte key: `band` and `cluster` lead, `suffix` ends it, and 32
/// shared bytes sit between, so keys of one cluster differ only in their
/// last bytes.
fn clustered_key(band: u8, cluster: u32, suffix: u32) -> TreeKey {
    let mut key = [0x61u8; 40];
    key[0] = band;
    key[1..4].copy_from_slice(&cluster.to_be_bytes()[1..]);
    key[36..40].copy_from_slice(&suffix.to_be_bytes());
    key
}

/// Seed `seed`'s entries, sorted: up to three clusters of keys that share
/// 32 bytes (one stretch under a small `max_separator`, which the backstop
/// force-splits), each followed by natural keys. The shape of
/// `frame_fusion_tests::clustered`.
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
                entries.push((
                    clustered_key(1, cluster, suffix * 4),
                    vec![length as u8; length],
                ));
            }
        }
        for natural in 0..NATURAL {
            if !xorshift(&mut rng).is_multiple_of(4) {
                let length = 8 + (xorshift(&mut rng) % 24) as usize;
                entries.push((
                    clustered_key(2, cluster * NATURAL * 2 + natural * 2, 0),
                    vec![length as u8; length],
                ));
            }
        }
    }
    entries.sort();
    entries
}

/// The tree `entries` make inserted one at a time under `manifest`.
async fn built(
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

/// The key one past `key`: no clustered key, and every key after `key`
/// sorts at or after it.
fn after(key: &TreeKey) -> TreeKey {
    let mut next = *key;
    for byte in next.iter_mut().rev() {
        let (sum, carry) = byte.overflowing_add(1);
        *byte = sum;
        if !carry {
            break;
        }
    }
    next
}

/// The key one before `key`: no clustered key, and every key before `key`
/// sorts at or before it.
fn before(key: &TreeKey) -> TreeKey {
    let mut previous = *key;
    for byte in previous.iter_mut().rev() {
        let (difference, borrow) = byte.overflowing_sub(1);
        *byte = difference;
        if !borrow {
            break;
        }
    }
    previous
}

/// The manifests the property test runs under: byte pacing with a frame
/// ceiling, at targets small enough that a few hundred entries make split
/// index frames, with natural separators and with a separator bound that
/// vetoes the clusters' seams, and with the ceiling at its tightest.
fn ceiling_manifests() -> Vec<Manifest> {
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
        Manifest {
            max_segment: 200,
            frame_ceiling_factor: 1,
            ..Manifest::default()
        },
        Manifest {
            max_segment: 160,
            frame_ceiling_factor: 2,
            ..Manifest::default()
        },
        Manifest {
            fanout_n: 1,
            max_separator: 8,
            max_segment: 300,
            frame_ceiling_factor: 1,
            ..Manifest::default()
        },
    ]
}

/// The range from `start` to the last key, inclusive.
fn from(start: TreeKey) -> std::ops::RangeInclusive<TreeKey> {
    start..=[0xffu8; 40]
}

/// The range from the first key to `end`, inclusive.
fn to(end: TreeKey) -> std::ops::RangeInclusive<TreeKey> {
    [0u8; 40]..=end
}

/// Asserts `stitched` has the root of `expected`, naming how its shape
/// differs from the canonical one when it does not.
async fn assert_root(stitched: &Tree, expected: &Tree, storage: &Blocks, what: &str) -> Result<()> {
    if stitched.root() != expected.root() {
        panic!(
            "{what}: the stitch is not the tree its entries make: {:?}",
            stitched.canonical_divergences(storage).await?
        );
    }
    Ok(())
}

/// For trees of clusters and natural keys under several manifests with a
/// frame ceiling, stitched trees must be the trees their entries make from
/// scratch, at split points across the tree:
///
/// - a prefix and a suffix carved on their own, each bound on a key or in
///   the gap beside one;
/// - two trees that differ only in one to four keys just left of the split,
///   joined both ways round (the left part of one with the right part of
///   the other gives exactly the first one's entries);
/// - three pieces, the middle one from the other tree.
///
/// Fails without the re-cut of the split frames a carve or a join cuts
/// into: when written, a third of the carves and a quarter of the joins
/// were not canonical.
#[dialog_common::test]
async fn it_stitches_split_frames_into_canonical_trees() -> Result<()> {
    let seeds: u64 = if cfg!(target_arch = "wasm32") { 1 } else { 4 };
    let mut stitched_count = 0usize;
    for manifest in ceiling_manifests() {
        for seed in 0..seeds {
            let storage = Blocks::new();
            let entries = clustered(seed);
            let source = built(&manifest, &entries, &storage).await?;
            let mut rng = 0xD1B5_4A32_D192_ED03u64 ^ (seed + 1);
            for round in 0..4usize {
                let split = 5 + (xorshift(&mut rng) as usize) % (entries.len() - 10);
                let on_key = round % 2 == 0;
                let message = format!("seed {seed}, split {split}, under {manifest:?}");

                // A prefix and a suffix on their own.
                let (left_end, right_start) = if on_key {
                    (entries[split - 1].0, entries[split].0)
                } else {
                    (before(&entries[split].0), after(&entries[split - 1].0))
                };
                let prefix = stitched(
                    vec![Piece::Range {
                        source: &source,
                        range: to(left_end),
                    }],
                    &storage,
                )
                .await?;
                let scratch = built(&manifest, &entries[..split], &storage).await?;
                assert_root(&prefix, &scratch, &storage, &format!("prefix: {message}")).await?;
                let suffix = stitched(
                    vec![Piece::Range {
                        source: &source,
                        range: from(right_start),
                    }],
                    &storage,
                )
                .await?;
                let scratch = built(&manifest, &entries[split..], &storage).await?;
                assert_root(&suffix, &scratch, &storage, &format!("suffix: {message}")).await?;

                // Another tree without one to four keys just left of the
                // split, joined with the source both ways round.
                let missing = 1 + (xorshift(&mut rng) as usize) % 4;
                let lacking_entries: Vec<_> = entries[..split - missing]
                    .iter()
                    .chain(&entries[split..])
                    .cloned()
                    .collect();
                let lacking = built(&manifest, &lacking_entries, &storage).await?;
                let whole = stitched(
                    vec![
                        Piece::Range {
                            source: &source,
                            range: to(left_end),
                        },
                        Piece::Range {
                            source: &lacking,
                            range: from(right_start),
                        },
                    ],
                    &storage,
                )
                .await?;
                assert_root(
                    &whole,
                    &source,
                    &storage,
                    &format!("join into the source: {message}"),
                )
                .await?;
                let short = stitched(
                    vec![
                        Piece::Range {
                            source: &lacking,
                            range: to(left_end),
                        },
                        Piece::Range {
                            source: &source,
                            range: from(right_start),
                        },
                    ],
                    &storage,
                )
                .await?;
                assert_root(
                    &short,
                    &lacking,
                    &storage,
                    &format!("join into the other: {message}"),
                )
                .await?;

                // Three pieces: the middle one from the other tree, which
                // holds the same entries there.
                let later =
                    (split + 1 + (xorshift(&mut rng) as usize) % (entries.len() - split - 1))
                        .min(entries.len() - 1);
                let three = stitched(
                    vec![
                        Piece::Range {
                            source: &source,
                            range: to(left_end),
                        },
                        Piece::Range {
                            source: &lacking,
                            range: right_start..=entries[later - 1].0,
                        },
                        Piece::Range {
                            source: &source,
                            range: from(entries[later].0),
                        },
                    ],
                    &storage,
                )
                .await?;
                assert_root(
                    &three,
                    &source,
                    &storage,
                    &format!("three pieces: {message}"),
                )
                .await?;
                stitched_count += 5;
            }
        }
    }
    assert!(stitched_count > 0);
    Ok(())
}

/// Under byte pacing the leaf cut that closes a vetoed stretch is decided
/// with the stretch's whole weight banked, so it moves with where the
/// stretch starts. Seed 6 holds a cluster (one vetoed stretch under
/// `max_separator: 8`) whose closing cut, after the keys before
/// `clustered_key(1, 1, 388)` are trimmed away, is funded by too little
/// weight to stand: the canonical tree has no cut there. The regroup at a
/// trimmed edge never decides the cut after its last entry, so the stitch
/// kept it.
#[dialog_common::test]
async fn it_dissolves_the_cut_closing_a_trimmed_stretch() -> Result<()> {
    let manifest = ceiling_manifests()[2].clone();
    let storage = Blocks::new();
    let entries = clustered(6);
    let source = built(&manifest, &entries, &storage).await?;
    let start = entries.partition_point(|(key, _)| *key < clustered_key(1, 1, 388));
    assert_eq!(entries[start].0, clustered_key(1, 1, 388));

    let suffix = stitched(
        vec![Piece::Range {
            source: &source,
            range: from(entries[start].0),
        }],
        &storage,
    )
    .await?;
    let scratch = built(&manifest, &entries[start..], &storage).await?;
    assert_root(&suffix, &scratch, &storage, "a suffix inside the stretch").await
}

/// The same cut at a join: seed 5's tree without the 64 keys before the
/// 150th, joined with the full tree from the 150th key on, is the tree
/// without those keys. The right part's first leaf closes a stretch whose
/// cut the full tree funded with the missing keys' weight; the joined tree
/// has too little weight there for the cut.
#[dialog_common::test]
async fn it_dissolves_the_cut_closing_a_stretch_across_a_join() -> Result<()> {
    let manifest = ceiling_manifests()[2].clone();
    let storage = Blocks::new();
    let entries = clustered(5);
    let split = 150;
    let source = built(&manifest, &entries, &storage).await?;
    let lacking_entries: Vec<_> = entries[..split - 64]
        .iter()
        .chain(&entries[split..])
        .cloned()
        .collect();
    let lacking = built(&manifest, &lacking_entries, &storage).await?;

    let joined = stitched(
        vec![
            Piece::Range {
                source: &lacking,
                range: to(entries[split - 1].0),
            },
            Piece::Range {
                source: &source,
                range: from(entries[split].0),
            },
        ],
        &storage,
    )
    .await?;
    assert_root(&joined, &lacking, &storage, "a join inside the stretch").await
}
