//! Pins the bytes a fact index stores: the archived (rkyv) and serde
//! encodings of the per-entry [`Datum`], and the root hash of small trees
//! built from facts. A change to the model that is meant to leave storage
//! alone must leave every literal here as it is; a test that fails here is
//! a storage format change, whatever the Rust diff looks like.
//!
//! Facts and the one datum that holds a slot no constructor sets are built
//! through serde, so this file reads the same before and after the Rust
//! API that names those slots changes.

#![allow(unexpected_cfgs)]
// The dialog_common::test macro requires async test fns; the encoding
// tests await nothing.
#![allow(clippy::unused_async)]

use anyhow::Result;
use dialog_corpus::history::{Edition, Origin, Version};
use dialog_corpus::tree::{Corpus, CorpusExt as _};
use dialog_corpus::{ArchiveDelta, Cardinality, Datum, Fact, Instruction, State};
use dialog_search_tree::helpers::Blocks;
use serde_json::json;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A fact from its text form, the one the CSV interchange reads.
fn fact(the: &str, of: &str, is: &str) -> Fact {
    serde_json::from_value(json!({ "the": the, "of": of, "is": is })).expect("a valid fact")
}

fn version(origin: u8, edition: u64) -> Version {
    Version::new(Origin([origin; 32]), Edition::new(edition))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The bytes a tree node holds for `state`: its standalone rkyv archive,
/// the same bytes the tree hashes for value identity.
fn archived(state: &State<Datum>) -> Vec<u8> {
    rkyv::to_bytes::<rkyv::rancor::Error>(state)
        .expect("archivable")
        .to_vec()
}

/// Checks the archived, JSON and dag-cbor encodings of `datum` (added) and
/// that each decodes to a value that encodes to the same bytes again: what
/// is read is carried through as read.
fn pin(datum: Datum, rkyv_hex: &str, json_text: &str, cbor_hex: &str) {
    let state = State::Added(datum);

    let bytes = archived(&state);
    assert_eq!(hex(&bytes), rkyv_hex, "archived bytes");
    let read = rkyv::from_bytes::<State<Datum>, rkyv::rancor::Error>(&bytes).expect("readable");
    assert_eq!(hex(&archived(&read)), rkyv_hex, "archived round trip");

    let text = serde_json::to_string(&state).expect("json");
    assert_eq!(text, json_text, "json");
    let read: State<Datum> = serde_json::from_str(&text).expect("json readable");
    assert_eq!(serde_json::to_string(&read).expect("json"), json_text);
    assert_eq!(
        hex(&archived(&read)),
        rkyv_hex,
        "json read archives the same"
    );

    let cbor = serde_ipld_dagcbor::to_vec(&state).expect("dag-cbor");
    assert_eq!(hex(&cbor), cbor_hex, "dag-cbor");
    let read: State<Datum> = serde_ipld_dagcbor::from_slice(&cbor).expect("dag-cbor readable");
    assert_eq!(
        hex(&serde_ipld_dagcbor::to_vec(&read).expect("dag-cbor")),
        cbor_hex
    );
    assert_eq!(
        hex(&archived(&read)),
        rkyv_hex,
        "dag-cbor read archives the same"
    );
}

fn alice() -> Fact {
    fact("person/name", "entity:pin-0001", "string:Alice")
}

/// An index entry written unversioned.
#[dialog_common::test]
async fn it_pins_an_unversioned_index_entry() -> Result<()> {
    pin(
        Datum::for_fact(&alice()),
        "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000098ffffff0000000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":null,"blob":null,"retraction":false}}"#,
        "a1654164646564a364626c6f62f6656361757365f66a72657472616374696f6ef4",
    );
    Ok(())
}

/// An index entry written by a version-tagged revision.
#[dialog_common::test]
async fn it_pins_a_versioned_index_entry() -> Result<()> {
    let mut datum = Datum::for_fact(&alice());
    datum.version = Some(version(1, 3));
    pin(
        datum,
        "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101030000000000000098ffffff0000000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":null,"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},"retraction":false}}"#,
        "a1654164646564a464626c6f62f6656361757365f66776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e036a72657472616374696f6ef4",
    );
    Ok(())
}

/// An index entry standing for several writers' claims of one value.
#[dialog_common::test]
async fn it_pins_an_entry_with_collapsed_versions() -> Result<()> {
    let mut datum = Datum::for_fact(&alice());
    datum.absorb_versions(&[version(2, 4), version(1, 3), version(3, 4)]);
    pin(
        datum,
        "0202020202020202020202020202020202020202020202020202020202020202040000000000000003030303030303030303030303030303030303030303030303030303030303030400000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101030000000000000048ffffff0200000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":null,"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},"collapsed":[{"origin":[2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2],"edition":4},{"origin":[3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3],"edition":4}],"retraction":false}}"#,
        "a1654164646564a564626c6f62f6656361757365f66776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e0369636f6c6c617073656482a2666f726967696e582002020202020202020202020202020202020202020202020202020202020202026765646974696f6e04a2666f726967696e582003030303030303030303030303030303030303030303030303030303030303036765646974696f6e046a72657472616374696f6ef4",
    );
    Ok(())
}

/// A history record superseding prior claims, and one withdrawing its
/// value.
#[dialog_common::test]
async fn it_pins_history_records() -> Result<()> {
    let mut datum = Datum::for_fact(&alice());
    datum.version = Some(version(1, 5));
    datum.supersedes = vec![version(1, 3), version(2, 4)];
    pin(
        datum.clone(),
        "0101010101010101010101010101010101010101010101010101010101010101030000000000000002020202020202020202020202020202020202020202020202020202020202020400000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101050000000000000048ffffff0000000040ffffff020000000000000000000000",
        r#"{"Added":{"cause":null,"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":5},"supersedes":[{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},{"origin":[2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2],"edition":4}],"retraction":false}}"#,
        "a1654164646564a564626c6f62f6656361757365f66776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e056a72657472616374696f6ef46a7375706572736564657382a2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e03a2666f726967696e582002020202020202020202020202020202020202020202020202020202020202026765646974696f6e04",
    );

    datum.retraction = true;
    pin(
        datum,
        "0101010101010101010101010101010101010101010101010101010101010101030000000000000002020202020202020202020202020202020202020202020202020202020202020400000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101050000000000000048ffffff0000000040ffffff020000000100000000000000",
        r#"{"Added":{"cause":null,"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":5},"supersedes":[{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},{"origin":[2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2],"edition":4}],"retraction":true}}"#,
        "a1654164646564a564626c6f62f6656361757365f66776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e056a72657472616374696f6ef56a7375706572736564657382a2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e03a2666f726967696e582002020202020202020202020202020202020202020202020202020202020202026765646974696f6e04",
    );
    Ok(())
}

/// A blob index entry, which carries only its record.
#[dialog_common::test]
async fn it_pins_a_blob_entry() -> Result<()> {
    let mut datum = Datum::for_fact(&alice());
    datum.blob = Some(vec![1, 0, 0, 0, 0, 0, 0, 16, 0]);
    pin(
        datum,
        "01000000000000100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000000c0ffffff0900000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000098ffffff0000000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":null,"blob":[1,0,0,0,0,0,0,16,0],"retraction":false}}"#,
        "a1654164646564a364626c6f6289010000000000001000656361757365f66a72657472616374696f6ef4",
    );
    Ok(())
}

/// An entry whose first slot holds a hash, as an entry written by an early
/// release may: it is read and written back with that slot as it was.
#[dialog_common::test]
async fn it_carries_a_filled_first_slot_through() -> Result<()> {
    let hash = [7u8; 32];
    let mut datum: Datum = serde_json::from_value(json!({
        "cause": hash,
        "blob": null,
    }))?;
    datum.version = Some(version(1, 3));
    pin(
        datum.clone(),
        "000000000000000001070707070707070707070707070707070707070707070707070707070707070700000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101030000000000000098ffffff0000000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":[7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7],"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},"retraction":false}}"#,
        "a1654164646564a464626c6f62f6656361757365982007070707070707070707070707070707070707070707070707070707070707076776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e036a72657472616374696f6ef4",
    );

    let mut absorbed = datum.clone();
    absorbed.absorb_versions(&[version(2, 3)]);
    pin(
        absorbed,
        "02020202020202020202020202020202020202020202020202020202020202020300000000000000000000000000000001070707070707070707070707070707070707070707070707070707070707070700000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101030000000000000070ffffff0100000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":[7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7],"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},"collapsed":[{"origin":[2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2],"edition":3}],"retraction":false}}"#,
        "a1654164646564a564626c6f62f6656361757365982007070707070707070707070707070707070707070707070707070707070707076776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e0369636f6c6c617073656481a2666f726967696e582002020202020202020202020202020202020202020202020202020202020202026765646974696f6e036a72657472616374696f6ef4",
    );

    let retired = datum
        .retire_covered(&[])
        .expect("an uncovered entry survives");
    pin(
        retired,
        "000000000000000001070707070707070707070707070707070707070707070707070707070707070700000000000000000000000000000001000000000000000101010101010101010101010101010101010101010101010101010101010101030000000000000098ffffff0000000090ffffff000000000000000000000000",
        r#"{"Added":{"cause":[7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7],"blob":null,"version":{"origin":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],"edition":3},"retraction":false}}"#,
        "a1654164646564a464626c6f62f6656361757365982007070707070707070707070707070707070707070707070707070707070707076776657273696f6ea2666f726967696e582001010101010101010101010101010101010101010101010101010101010101016765646974696f6e036a72657472616374696f6ef4",
    );
    Ok(())
}

/// A retracted entry.
#[dialog_common::test]
async fn it_pins_a_removed_entry() -> Result<()> {
    let state = State::<Datum>::Removed;
    assert_eq!(
        hex(&archived(&state)),
        "0100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
    );
    assert_eq!(serde_json::to_string(&state)?, r#""Removed""#);
    assert_eq!(
        hex(&serde_ipld_dagcbor::to_vec(&state)?),
        "6752656d6f766564"
    );
    Ok(())
}

fn facts() -> Vec<Fact> {
    vec![
        alice(),
        fact("person/age", "entity:pin-0001", "uint:41"),
        fact("person/name", "entity:pin-0002", "string:Bob"),
        fact("person/friend", "entity:pin-0002", "entity:entity:pin-0001"),
        fact(
            "person/bio",
            "entity:pin-0002",
            &format!("string:{}", "b".repeat(2048)),
        ),
    ]
}

/// The root of a tree built unversioned from a few facts.
#[dialog_common::test]
async fn it_pins_an_unversioned_tree_root() -> Result<()> {
    let blocks = Blocks::new();
    let mut index = Corpus::empty_in(dialog_search_tree::helpers::test_subject());
    let mut delta = ArchiveDelta::zero();
    let instructions = facts()
        .into_iter()
        .map(|fact| Instruction::Assert(fact, Cardinality::Many));
    index
        .apply(
            &blocks,
            &mut delta,
            futures_util::stream::iter(instructions),
        )
        .await?;
    assert_eq!(
        hex(index.root().as_ref()),
        "acc6e7ff66de1bc51e41967ed7743e9402fd01f851a68d4235a5d7fa5de29c58"
    );
    Ok(())
}

/// The root of a tree built by two version-tagged revisions: the second
/// replaces a cardinality-one value and retracts another, so the tree holds
/// history records with supersedes, the replacement's saying which value it
/// replaced (#1419), and a retraction beside the index
/// entries.
#[dialog_common::test]
async fn it_pins_a_versioned_tree_root() -> Result<()> {
    let blocks = Blocks::new();
    let mut index = Corpus::empty_in(dialog_search_tree::helpers::test_subject());
    let mut delta = ArchiveDelta::zero();
    let first = facts()
        .into_iter()
        .map(|fact| Instruction::Assert(fact, Cardinality::One));
    index
        .apply_versioned(
            &blocks,
            &mut delta,
            Some(version(1, 1)),
            futures_util::stream::iter(first),
        )
        .await?;
    delta.flush_into(&blocks);
    let after_first = hex(index.root().as_ref());

    let mut delta = ArchiveDelta::zero();
    let second = vec![
        Instruction::Assert(
            fact("person/name", "entity:pin-0001", "string:Alicia"),
            Cardinality::One,
        ),
        Instruction::Retract(fact("person/age", "entity:pin-0001", "uint:41")),
    ];
    index
        .apply_versioned(
            &blocks,
            &mut delta,
            Some(version(1, 2)),
            futures_util::stream::iter(second),
        )
        .await?;
    assert_eq!(
        after_first,
        "ccb2c42ba4cb638c793b2a59d71295bf9cbec1da64f165f1381b1f667ffce1b7"
    );
    assert_eq!(
        hex(index.root().as_ref()),
        "0dc53e799836d2b2e8dc9f1e9ae4595c656a2674baa28e1fb797c2b1e2e57022"
    );
    Ok(())
}
