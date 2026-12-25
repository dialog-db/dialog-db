//! What a write does to an entry whose reserved slot (see [`Datum`]) is
//! filled, as an entry a writer of the per-fact cause may have stored.
//!
//! No constructor fills the slot, so an entry built for a write starts with
//! it empty. A write beside the entry, or a cardinality-one assertion of the
//! value a read already returns, leaves the entry as it was read. Any other
//! assertion of its claim builds the entry anew and empties the slot. A
//! merge of two entries at one key keeps the winner's slot and drops the
//! loser's. A retraction deletes the entry, slot included. All of this is
//! what a write of a fact with no cause did while the slot was the
//! per-fact cause.

#![allow(unexpected_cfgs)]
// The dialog_common::test macro requires async test fns; one here awaits
// nothing.
#![allow(clippy::unused_async)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::{Blocks, test_subject};
use dialog_search_tree::{Manifest, Value as TreeValue};
use futures_util::stream;

use super::{Corpus, CorpusExt as _};
use crate::history::{Edition, Origin, Version};
use crate::{
    ArchiveDelta, AttributeKey, Cardinality, Datum, EntityKey, Fact, Instruction, Key, State,
    Value, ValueKey,
};

fn version(origin: u8, edition: u64) -> Version {
    Version::new(Origin([origin; 32]), Edition::new(edition))
}

/// An entry whose reserved slot holds `slot`, read as a stored one is.
fn filled(slot: [u8; 32], version: Option<Version>) -> anyhow::Result<Datum> {
    let mut datum: Datum = serde_json::from_value(serde_json::json!({
        "cause": slot,
        "blob": null,
    }))?;
    datum.version = version;
    Ok(datum)
}

/// What `state`'s reserved slot holds, as its serde form names it: the 32
/// bytes as a JSON array, or `null` when it is empty.
fn slot(state: &State<Datum>) -> anyhow::Result<serde_json::Value> {
    let State::Added(datum) = state else {
        anyhow::bail!("a removed entry has no slot");
    };
    Ok(serde_json::to_value(datum)?["cause"].clone())
}

/// The serde form of a slot holding `slot`.
fn bytes(slot: [u8; 32]) -> serde_json::Value {
    serde_json::json!(slot)
}

/// `item/size` of `item:{of}` as `is`.
fn size(of: u8, is: &str) -> anyhow::Result<Fact> {
    Ok(Fact {
        the: "item/size".parse()?,
        of: format!("item:{of}").parse()?,
        is: Value::String(is.into()),
    })
}

/// The three index keys of `fact`.
fn keys(fact: &Fact) -> Vec<Key> {
    let manifest = Manifest::default();
    vec![
        EntityKey::from_fact(fact, &manifest).into_key(),
        AttributeKey::from_fact(fact, &manifest).into_key(),
        ValueKey::from_fact(fact, &manifest).into_key(),
    ]
}

/// A tree holding `fact`'s three index entries, each `stored`.
async fn holding(fact: &Fact, stored: &Datum) -> anyhow::Result<(Corpus, Blocks)> {
    let store = Blocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    let entries: Vec<(Key, State<Datum>)> = keys(fact)
        .into_iter()
        .map(|key| (key, State::Added(stored.clone())))
        .collect();
    tree.record(&store, &mut delta, entries.into()).await?;
    delta.flush_into(&store);
    Ok((tree, store))
}

/// Applies `instructions` as the revision `at`.
async fn write(
    tree: &mut Corpus,
    store: &Blocks,
    at: Version,
    instructions: Vec<Instruction>,
) -> anyhow::Result<()> {
    let mut delta = ArchiveDelta::zero();
    tree.apply_versioned(store, &mut delta, Some(at), stream::iter(instructions))
        .await?;
    delta.flush_into(store);
    Ok(())
}

/// A merge of two entries at one key keeps the slot of the entry that
/// wins, in either order, and drops the other's: only the loser's
/// versions are folded in.
#[dialog_common::test]
async fn a_merge_keeps_the_winners_slot() -> anyhow::Result<()> {
    let ours = State::Added(filled([7; 32], Some(version(1, 3)))?);
    let theirs = State::Added(filled([9; 32], Some(version(2, 3)))?);

    let fused = <State<Datum> as TreeValue>::fuse(ours.clone(), &theirs);
    assert_eq!(slot(&fused)?, bytes([7; 32]));
    let mut expected = filled([7; 32], Some(version(1, 3)))?;
    expected.absorb_versions(&[version(2, 3)]);
    assert_eq!(fused, State::Added(expected));

    let fused = <State<Datum> as TreeValue>::fuse(theirs, &ours);
    assert_eq!(slot(&fused)?, bytes([9; 32]));
    let mut expected = filled([9; 32], Some(version(2, 3)))?;
    expected.absorb_versions(&[version(1, 3)]);
    assert_eq!(fused, State::Added(expected));
    Ok(())
}

/// Asserts that each of `fact`'s index entries in `tree` is `expected`,
/// its slot `expected_slot`.
async fn assert_entries(
    tree: &Corpus,
    store: &Blocks,
    fact: &Fact,
    expected_slot: &serde_json::Value,
    expected: &Datum,
) -> anyhow::Result<()> {
    for key in keys(fact) {
        let entry = tree
            .get(&key, store)
            .await?
            .ok_or_else(|| anyhow::anyhow!("the claim is stored"))?;
        assert_eq!(&slot(&entry)?, expected_slot);
        assert_eq!(entry, State::Added(expected.clone()));
    }
    Ok(())
}

/// Re-asserting a claim whose entries hold a filled slot, of cardinality
/// many, builds the entries anew with an empty slot: the standing claim's
/// version is folded in, its slot is not.
#[dialog_common::test]
async fn a_reassertion_empties_the_slot() -> anyhow::Result<()> {
    let fact = size(1, "large")?;
    let (mut tree, store) = holding(&fact, &filled([7; 32], Some(version(1, 1)))?).await?;

    write(
        &mut tree,
        &store,
        version(2, 1),
        vec![Instruction::Assert(fact.clone(), Cardinality::Many)],
    )
    .await?;

    let mut expected = Datum::default();
    expected.version = Some(version(2, 1));
    expected.absorb_versions(&[version(1, 1)]);
    assert_entries(&tree, &store, &fact, &serde_json::Value::Null, &expected).await
}

/// A cardinality-one assertion of a value its cell holds, while a read
/// returns another, builds the value's entries anew with an empty slot.
#[dialog_common::test]
async fn a_cardinality_one_assertion_of_an_outvoted_value_empties_the_slot() -> anyhow::Result<()> {
    let fact = size(1, "large")?;
    let (mut tree, store) = holding(&fact, &filled([7; 32], Some(version(1, 1)))?).await?;
    // A newer claim of another value, which a read returns over `fact`.
    write(
        &mut tree,
        &store,
        version(2, 2),
        vec![Instruction::Assert(size(1, "small")?, Cardinality::Many)],
    )
    .await?;

    write(
        &mut tree,
        &store,
        version(3, 3),
        vec![Instruction::Assert(fact.clone(), Cardinality::One)],
    )
    .await?;

    let mut expected = Datum::default();
    expected.version = Some(version(3, 3));
    expected.absorb_versions(&[version(1, 1)]);
    assert_entries(&tree, &store, &fact, &serde_json::Value::Null, &expected).await
}

/// A cardinality-one assertion of the value a read already returns writes
/// nothing, so its entries keep their slot.
#[dialog_common::test]
async fn a_cardinality_one_assertion_of_the_standing_value_keeps_the_slot() -> anyhow::Result<()> {
    let fact = size(1, "large")?;
    let stored = filled([7; 32], Some(version(1, 1)))?;
    let (mut tree, store) = holding(&fact, &stored).await?;

    write(
        &mut tree,
        &store,
        version(2, 1),
        vec![Instruction::Assert(fact.clone(), Cardinality::One)],
    )
    .await?;

    assert_entries(&tree, &store, &fact, &bytes([7; 32]), &stored).await
}

/// A write beside an entry with a filled slot leaves the entry as it was
/// read, slot included.
#[dialog_common::test]
async fn a_neighbouring_write_keeps_the_slot() -> anyhow::Result<()> {
    let fact = size(1, "large")?;
    let stored = filled([7; 32], Some(version(1, 1)))?;
    let (mut tree, store) = holding(&fact, &stored).await?;

    write(
        &mut tree,
        &store,
        version(2, 1),
        vec![Instruction::Assert(size(2, "small")?, Cardinality::One)],
    )
    .await?;

    assert_entries(&tree, &store, &fact, &bytes([7; 32]), &stored).await
}

/// A retraction of a claim whose entries hold a filled slot deletes the
/// entries, slot included.
#[dialog_common::test]
async fn a_retraction_deletes_the_entry_and_its_slot() -> anyhow::Result<()> {
    let fact = size(1, "large")?;
    let (mut tree, store) = holding(&fact, &filled([7; 32], Some(version(1, 1)))?).await?;

    write(
        &mut tree,
        &store,
        version(2, 1),
        vec![Instruction::Retract(fact.clone())],
    )
    .await?;

    for key in keys(&fact) {
        assert_eq!(tree.get(&key, &store).await?, None);
    }
    Ok(())
}

/// A tree splits by what its entries weigh. A fact with the slot filled weighs
/// what it always has, so the trees that hold one keep their shape, and a
/// record that says which claims it takes out weighs what one that does not
/// would: the slot takes its bytes either way.
#[dialog_common::test]
async fn a_record_weighs_the_same_whether_it_names_what_it_takes_out() -> anyhow::Result<()> {
    let weight = |datum: Datum| State::Added(datum).payload_weight();
    let written = Some(version(1, 2));
    let mut plain = Datum::default();
    plain.version = written;
    assert_eq!(weight(filled([7; 32], written)?), weight(plain) + 40);

    let mut record = filled([7; 32], written)?;
    record.supersedes = vec![version(1, 1)];
    let mut unnamed = Datum::default();
    unnamed.version = written;
    unnamed.supersedes = vec![version(1, 1)];
    assert_eq!(weight(record), weight(unnamed));
    Ok(())
}
