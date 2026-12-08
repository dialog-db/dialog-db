//! A covering record or a covered claim this release cannot read, met by
//! a merge's coverage pass.
//!
//! A record names the cell it covers by the entity and attribute bytes of
//! its key, which are the bytes the cell's claims are keyed by, so the
//! cell is found without reading the entity as one: a record whose entity
//! this release does not read covers the claims its writer meant. A
//! covered claim whose key this release does not parse is left as it is.

#![allow(unexpected_cfgs)]
// The dialog_common::test macro requires async test fns; one here awaits
// nothing.
#![allow(clippy::unused_async)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::{Blocks, test_subject};
use dialog_search_tree::{Change, Entry, Manifest};
use futures_util::{StreamExt as _, stream};

use super::{coverage_range, screen_history};
use crate::history::{Cause, Claim, Edition, Origin, Record, Version};
use crate::key::varkey::{KeyParts, ValuePayload, build_key};
use crate::tree::unparsed_key_tests::{UNKNOWN_TYPES, unknown_typed};
use crate::tree::{Corpus, CorpusExt as _};
use crate::{
    ATTRIBUTE_KEY_TAG, ArchiveDelta, Datum, ENTITY_KEY_TAG, Key, State, Value, ValueDataType,
    encode_value_owned, value_index_tag,
};

/// An entity that is not a URI, as another writer could key a claim by.
const NOT_A_URI: &[u8] = b"r f:qq";

/// The version of the claims the records here cover.
fn covered() -> Version {
    Version::new(Origin::from([1u8; 32]), Edition::new(0))
}

/// The version of the records here.
fn retracting() -> Version {
    Version::new(Origin::from([2u8; 32]), Edition::new(1))
}

/// The three index entries of the claim of `item/size` of `entity` as
/// `is`, standing at [`covered`]: keyed by `entity`'s bytes as they are,
/// the third in the value order a fresh tree keys text in.
fn claim_entries(entity: &[u8], is: &str) -> Vec<(Key, State<Datum>)> {
    let mut datum = Datum {
        cause: None,
        blob: None,
        version: None,
        collapsed: vec![],
        supersedes: vec![],
        retraction: false,
    };
    datum.absorb_versions([&covered()]);
    let value_tag = value_index_tag(ValueDataType::String, &Manifest::default());
    [ENTITY_KEY_TAG, ATTRIBUTE_KEY_TAG, value_tag]
        .into_iter()
        .map(|tag| {
            let parts = KeyParts {
                tag,
                entity: entity.to_vec(),
                attribute: b"item/size".to_vec(),
                value_type: ValueDataType::String,
                value: ValuePayload::Inline(encode_value_owned(&Value::String(is.into()))),
                version: None,
            };
            (Key::from(build_key(&parts)), State::Added(datum.clone()))
        })
        .collect()
}

/// The history entry of a retraction of `item/size` of `entity` as
/// `large`, standing at [`retracting`] and covering [`covered`]. An entity
/// other than `ref:qq` is put in its key in place of `ref:qq`'s bytes,
/// which are as long.
fn retraction(entity: &[u8]) -> anyhow::Result<(Key, State<Datum>)> {
    anyhow::ensure!(entity.len() == b"ref:qq".len(), "same length");
    let record = Record::Retract(Claim {
        the: "item/size".parse()?,
        of: "ref:qq".parse()?,
        is: Value::String("large".into()),
        cause: Cause::new(vec![covered()]),
    });
    let (key, datum) = record.into_entry(&retracting(), &Manifest::default());
    let mut bytes = key.as_ref().to_vec();
    let at = bytes
        .windows(6)
        .position(|window| window == b"ref:qq")
        .ok_or_else(|| anyhow::anyhow!("the key holds the entity"))?;
    bytes[at..at + 6].copy_from_slice(entity);
    Ok((Key::from(bytes), datum))
}

/// A tree holding `entries`, and the store it was written to.
async fn holding(entries: Vec<(Key, State<Datum>)>) -> anyhow::Result<(Corpus, Blocks)> {
    let store = Blocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.record(&store, &mut delta, entries.into()).await?;
    delta.flush_into(&store);
    Ok((tree, store))
}

/// What screening `record` against `local` emits.
async fn screened(
    record: (Key, State<Datum>),
    local: Corpus,
    store: Blocks,
) -> anyhow::Result<Vec<Change<Key, State<Datum>>>> {
    let (key, value) = record;
    let incoming = stream::iter(vec![Ok(Change::Add(Entry::new(key, value)))]);
    Ok(screen_history(incoming, local, store)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?)
}

/// The keys `changes` remove.
fn removed(changes: &[Change<Key, State<Datum>>]) -> Vec<Key> {
    let mut keys: Vec<Key> = changes
        .iter()
        .filter_map(|change| match change {
            Change::Remove(entry) => Some(entry.key.clone()),
            Change::Add(_) => None,
        })
        .collect();
    keys.sort();
    keys
}

/// The cell a record whose entity is not a URI covers is the cell keyed by
/// its entity's bytes: the range holds that cell's claims and no other's.
#[dialog_common::test]
async fn the_cell_of_a_record_whose_entity_does_not_parse_is_its_bytes() -> anyhow::Result<()> {
    let (key, _) = retraction(NOT_A_URI)?;
    let range = coverage_range(&key).ok_or_else(|| anyhow::anyhow!("the record names a cell"))?;
    let (inside, _) = claim_entries(NOT_A_URI, "large").remove(0);
    let (outside, _) = claim_entries(b"ref:qq", "large").remove(0);
    assert!(range.contains(&inside));
    assert!(!range.contains(&outside));
    Ok(())
}

/// A merge screening a retraction whose entity is not a URI carries the
/// record and retires the claim it names, at every ordering, as its writer
/// did; it does not fail, and a claim of another cell stays.
#[dialog_common::test]
async fn a_retraction_whose_entity_does_not_parse_is_screened() -> anyhow::Result<()> {
    let named = claim_entries(NOT_A_URI, "large");
    let mut local = named.clone();
    local.extend(claim_entries(b"ref:qq", "large"));
    let (tree, store) = holding(local).await?;
    let record = retraction(NOT_A_URI)?;
    let changes = screened(record.clone(), tree, store).await?;
    assert!(
        matches!(&changes[0], Change::Add(entry) if entry.key == record.0),
        "the record is carried first"
    );
    let mut expected: Vec<Key> = named.into_iter().map(|(key, _)| key).collect();
    expected.sort();
    assert_eq!(removed(&changes), expected);
    Ok(())
}

/// A merge screening a retraction whose cell holds a claim this release
/// cannot parse the key of, named by the record, leaves that claim as it
/// is: its other orderings cannot be read off its key, so retiring it would
/// leave them behind. The readable claim the record names is retired.
#[dialog_common::test]
async fn a_covered_claim_whose_key_does_not_parse_is_left_in_place() -> anyhow::Result<()> {
    let readable = claim_entries(b"ref:qq", "large");
    // A claim of a type this release does not know whose key sorts inside
    // the cell's range, in `ref:qq`'s cell and named by the record.
    let [inside, _] = UNKNOWN_TYPES;
    let mut unknown = unknown_typed(inside)?;
    for (key, value) in &mut unknown {
        let mut bytes = key.as_ref().to_vec();
        let at = bytes
            .windows(6)
            .position(|window| window == b"item:1")
            .ok_or_else(|| anyhow::anyhow!("the key holds the entity"))?;
        bytes[at..at + 6].copy_from_slice(b"ref:qq");
        *key = Key::from(bytes);
        if let State::Added(datum) = value {
            datum.absorb_versions([&covered()]);
        }
    }
    let mut local = readable.clone();
    local.extend(unknown);
    let (tree, store) = holding(local).await?;
    let changes = screened(retraction(b"ref:qq")?, tree, store).await?;
    let mut expected: Vec<Key> = readable.into_iter().map(|(key, _)| key).collect();
    expected.sort();
    assert_eq!(removed(&changes), expected);
    Ok(())
}
