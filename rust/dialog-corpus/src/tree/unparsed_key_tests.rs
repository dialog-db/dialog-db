//! A stored claim whose key this release does not parse, beside a readable
//! claim of its cell.
//!
//! A key's value slot is a type byte and a payload whose length the type
//! decides, so a claim of a value type this release does not know, written
//! by a newer release or another implementation, has a key this release
//! cannot read past its type byte. Every read treats such a claim as if it
//! did not exist, and nothing deletes or rewrites it.

#![allow(unexpected_cfgs)]
// The dialog_common::test macro requires async test fns; one here awaits
// nothing.
#![allow(clippy::unused_async)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::Manifest;
use dialog_search_tree::helpers::{Blocks, test_subject};
use futures_util::{TryStreamExt as _, stream};

use super::{Corpus, CorpusExt as _, fetch_spilled, rekey::rekey, spill_cache};
use crate::selector::Constrained;
use crate::{
    ArchiveDelta, AttributeKey, Cardinality, Datum, DialogCorpusError, EntityKey, Fact,
    FactViewStream as _, Instruction, Key, NUMBER_BAND, Selector, State, Value, ValueKey,
};

/// Value type bytes this release keys no value under: one among the sized
/// number types' bytes, which sorts inside a cell's key range, and one past
/// every type, which sorts above it, so a read of one cell does not meet
/// it while a read of an entity's or an attribute's claims does.
pub(crate) const UNKNOWN_TYPES: [u8; 2] = [10, 250];

/// `item/size` of `item:1` as `is`.
fn size(is: &str) -> anyhow::Result<Fact> {
    Ok(Fact {
        the: "item/size".parse()?,
        of: "item:1".parse()?,
        is: Value::String(is.into()),
        cause: None,
    })
}

/// The three index entries of a claim of `item/size` of `item:1` whose
/// value is of a type this release does not know: the entries of the text
/// `QZ`, with the text's type byte replaced by `type_byte`.
pub(crate) fn unknown_typed(type_byte: u8) -> anyhow::Result<Vec<(Key, State<Datum>)>> {
    let fact = size("QZ")?;
    let manifest = Manifest::default();
    let datum = Datum::for_fact(&fact);
    [
        EntityKey::from_fact(&fact, &manifest).into_key(),
        AttributeKey::from_fact(&fact, &manifest).into_key(),
        ValueKey::from_fact(&fact, &manifest).into_key(),
    ]
    .into_iter()
    .map(|key| {
        let mut bytes = key.as_ref().to_vec();
        let at = bytes
            .windows(3)
            .position(|window| window == b"\x03QZ")
            .ok_or_else(|| anyhow::anyhow!("the key holds the text's type byte"))?;
        bytes[at] = type_byte;
        Ok((Key::from(bytes), State::Added(datum.clone())))
    })
    .collect()
}

/// A tree whose cell of `item/size` of `item:1` holds the readable claim
/// `large` and a claim of the type `type_byte`, which this release does not
/// know, and the keys of the latter.
async fn cell(type_byte: u8) -> anyhow::Result<(Corpus, Blocks, Vec<Key>)> {
    let store = Blocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.apply(
        &store,
        &mut delta,
        stream::iter(vec![Instruction::Assert(size("large")?, Cardinality::Many)]),
    )
    .await?;
    let entries = unknown_typed(type_byte)?;
    let keys = entries.iter().map(|(key, _)| key.clone()).collect();
    tree.record(&store, &mut delta, entries.into()).await?;
    delta.flush_into(&store);
    Ok((tree, store, keys))
}

/// Whether `tree` still stores every one of `keys`.
async fn holds(tree: &Corpus, store: &Blocks, keys: &[Key]) -> anyhow::Result<bool> {
    for key in keys {
        if !matches!(tree.get(key, store).await?, Some(State::Added(_))) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The selectors that read the cell: its entity's claims, its attribute's,
/// and the cell's own.
fn selectors() -> anyhow::Result<Vec<Selector<Constrained>>> {
    Ok(vec![
        Selector::new().of("item:1".parse()?),
        Selector::new().the("item/size".parse()?),
        Selector::new()
            .of("item:1".parse()?)
            .the("item/size".parse()?),
    ])
}

/// What a scan of `selector` answers, read three ways: as views
/// materialized, as owned facts, and in reverse.
async fn scanned(
    tree: &Corpus,
    store: &Blocks,
    selector: Selector<Constrained>,
) -> anyhow::Result<[Vec<Fact>; 3]> {
    let viewed = tree
        .clone()
        .scan(store.clone(), spill_cache(), selector.clone())
        .owned()
        .try_collect()
        .await?;
    let owned = tree
        .clone()
        .scan_owned(store.clone(), spill_cache(), selector.clone())
        .try_collect()
        .await?;
    let reversed = tree
        .clone()
        .scan_reverse(store.clone(), spill_cache(), selector)
        .owned()
        .try_collect()
        .await?;
    Ok([viewed, owned, reversed])
}

/// A scan of a cell holding a claim whose value type this release does not
/// know answers the cell's readable claim, forward, owned and in reverse,
/// through either ordering; it does not fail, and the claim stays stored.
#[dialog_common::test]
async fn a_scan_passes_over_a_claim_of_a_type_it_does_not_know() -> anyhow::Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let (tree, store, keys) = cell(type_byte).await?;
        for selector in selectors()? {
            let answers = scanned(&tree, &store, selector.clone()).await?;
            for answer in answers {
                assert_eq!(
                    answer,
                    vec![size("large")?],
                    "type {type_byte}, {selector:?}"
                );
            }
        }
        assert!(holds(&tree, &store, &keys).await?, "the claim stays stored");
    }
    Ok(())
}

/// A key whose value type this release does not know is a stored entry
/// this release cannot read: resolving its spilled value and reading its
/// fact both answer `CorruptEntry`, the error every reader passes over,
/// rather than an error that fails the read.
#[dialog_common::test]
async fn a_key_of_a_type_it_does_not_know_reads_as_a_corrupt_entry() -> anyhow::Result<()> {
    let archive = ArchiveScope::new(test_subject());
    for type_byte in UNKNOWN_TYPES {
        let (_, store, keys) = cell(type_byte).await?;
        for key in &keys {
            assert!(matches!(
                fetch_spilled(&store, &archive, key).await,
                Err(DialogCorpusError::CorruptEntry(_))
            ));
            assert!(matches!(
                Fact::from_key_datum_with_value(key, &Datum::for_fact(&size("QZ")?), None),
                Err(DialogCorpusError::CorruptEntry(_))
            ));
        }
    }
    Ok(())
}

/// A cardinality-one write to a cell holding a claim of a type this release
/// does not know lands and reads back, and leaves that claim in place: its
/// stratum cannot be read off its key, so the write does not succeed it.
#[dialog_common::test]
async fn a_cardinality_one_write_leaves_a_claim_of_a_type_it_does_not_know() -> anyhow::Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let (mut tree, store, keys) = cell(type_byte).await?;
        let mut delta = ArchiveDelta::zero();
        tree.apply(
            &store,
            &mut delta,
            stream::iter(vec![Instruction::Assert(size("fine")?, Cardinality::One)]),
        )
        .await?;
        delta.flush_into(&store);
        for selector in selectors()? {
            let answers = scanned(&tree, &store, selector.clone()).await?;
            for answer in answers {
                assert_eq!(
                    answer,
                    vec![size("fine")?],
                    "type {type_byte}, {selector:?}"
                );
            }
        }
        assert!(holds(&tree, &store, &keys).await?, "the claim stays stored");
    }
    Ok(())
}

/// The claims of `item/size` of `count` entities around `item:1`, each its
/// own text: enough that each ordering's region of the tree spans several
/// leaves, and every leaf but the region's first and last holds keys of
/// that ordering alone.
fn neighbours(count: usize) -> anyhow::Result<Vec<Instruction>> {
    (0..count)
        .map(|at| {
            Ok(Instruction::Assert(
                Fact {
                    the: "item/size".parse()?,
                    of: format!("item:0{at:05}").parse()?,
                    is: Value::String(format!("size {at}")),
                    cause: None,
                },
                Cardinality::Many,
            ))
        })
        .chain((0..count).map(|at| {
            Ok(Instruction::Assert(
                Fact {
                    the: "item/size".parse()?,
                    of: format!("item:2{at:05}").parse()?,
                    is: Value::String(format!("size {at}")),
                    cause: None,
                },
                Cardinality::Many,
            ))
        }))
        .collect()
}

/// A write that lands in a leaf whose every other key is of the same
/// ordering as a stored key this release does not parse succeeds: the leaf
/// cannot be split into that ordering's columns, so it is stored whole-key,
/// and the claim stays stored and passed over. The leaf's keys are fixed,
/// so the position does not depend on the tree's shape elsewhere.
#[dialog_common::test]
async fn a_write_beside_a_claim_of_a_type_it_does_not_know_in_a_leaf_of_its_ordering_lands()
-> anyhow::Result<()> {
    for type_byte in UNKNOWN_TYPES {
        let store = Blocks::new();
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        tree.apply(&store, &mut delta, stream::iter(neighbours(2_000)?))
            .await?;
        let entries = unknown_typed(type_byte)?;
        let keys: Vec<Key> = entries.iter().map(|(key, _)| key.clone()).collect();
        tree.record(&store, &mut delta, entries.into()).await?;
        tree.apply(
            &store,
            &mut delta,
            stream::iter(vec![Instruction::Assert(size("large")?, Cardinality::Many)]),
        )
        .await?;
        delta.flush_into(&store);
        for selector in selectors()? {
            let answers = scanned(&tree, &store, selector.clone()).await?;
            for answer in answers {
                let of_the_cell: Vec<Fact> = answer
                    .into_iter()
                    .filter(|fact| fact.of.to_string() == "item:1")
                    .collect();
                assert_eq!(
                    of_the_cell,
                    vec![size("large")?],
                    "type {type_byte}, {selector:?}"
                );
            }
        }
        assert!(holds(&tree, &store, &keys).await?, "the claim stays stored");
    }
    Ok(())
}

/// Rewriting a tree under another value encoding carries a key whose value
/// type this release does not know as it is: it cannot tell whether the
/// value is a number, so it does not rewrite it, and the rewrite does not
/// fail on it.
#[dialog_common::test]
async fn a_rewrite_carries_a_key_of_a_type_it_does_not_know_as_it_is() -> anyhow::Result<()> {
    for type_byte in UNKNOWN_TYPES {
        for (key, _) in unknown_typed(type_byte)? {
            assert_eq!(rekey(key.as_ref(), NUMBER_BAND)?, key);
            assert_eq!(rekey(key.as_ref(), 0)?, key);
        }
    }
    Ok(())
}
