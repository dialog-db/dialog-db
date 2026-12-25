//! An entry that several records of one delta cover between them (#1384).

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::{Blocks, test_catalog};
use dialog_search_tree::{Change, Entry, Manifest};
use futures_util::stream;

use super::screen_history;
use crate::history::{Cause, Claim, Edition, Origin, Record, Version};
use crate::tree::{Corpus, CorpusExt as _};
use crate::{ArchiveDelta, Datum, EntityKey, Fact, Key, State, Value};

/// The write of the replica `origin` at `edition`.
fn write(origin: u8, edition: u64) -> Version {
    Version::new(Origin::from([origin; 32]), Edition::new(edition))
}

/// The entry of one fact, holding `writes`.
fn entry(writes: &[Version]) -> anyhow::Result<Entry<Key, State<Datum>>> {
    let fact = Fact {
        the: "item/size".parse()?,
        of: "item:1".parse()?,
        is: Value::String("large".into()),
        cause: None,
    };
    let mut datum = Datum::for_fact(&fact);
    datum.absorb_versions(writes);
    let key = EntityKey::from_fact(&fact, &Manifest::default()).into_key();
    Ok(Entry::new(key, State::Added(datum)))
}

/// A retraction of the fact by the replica `origin`, covering `writes`.
fn retraction(origin: u8, writes: &[Version]) -> anyhow::Result<Entry<Key, State<Datum>>> {
    let record = Record::Retract(Claim {
        the: "item/size".parse()?,
        of: "item:1".parse()?,
        is: Value::String("large".into()),
        cause: Cause::new(writes.to_vec()),
    });
    let (key, value) = record.into_entry(&write(origin, 9), &Manifest::default());
    Ok(Entry::new(key, value))
}

/// What is left of the fact in a tree that holds `held`, once a merge that
/// brings `records`, in that order, is integrated.
async fn left(
    held: &[Version],
    records: Vec<Entry<Key, State<Datum>>>,
) -> anyhow::Result<Option<State<Datum>>> {
    let store = Blocks::new();
    let mut tree = Corpus::empty_in(test_catalog());
    let mut delta = ArchiveDelta::zero();
    let Entry { key, value, .. } = entry(held)?;
    let entries = vec![(key.clone(), value)];
    tree.record(&store, &mut delta, entries.into()).await?;
    delta.flush_into(&store);
    let incoming = stream::iter(records.into_iter().map(|record| Ok(Change::Add(record))));
    let screened = screen_history(incoming, tree.clone(), store.clone());
    let merged = tree.edit().integrate(screened, &store).await?;
    Ok(merged.get(&key, &store).await?)
}

/// Every record of one delta retires its writes from what the records
/// before it left, in whichever order they come.
#[dialog_common::test]
async fn records_that_cover_one_entry_between_them_retire_it() -> anyhow::Result<()> {
    let (one, two, three) = (write(1, 1), write(2, 1), write(3, 1));
    let apart = [vec![one], vec![two]];
    let whole = [vec![one, two], vec![one]];
    for covers in [apart, whole] {
        for order in [[0, 1], [1, 0]] {
            let mut records = Vec::new();
            for at in order {
                records.push(retraction(4 + at as u8, &covers[at])?);
            }
            assert_eq!(
                left(&[one, two], records.clone()).await?,
                None,
                "{covers:?} in the order {order:?}"
            );
            assert_eq!(
                left(&[one, two, three], records).await?,
                Some(entry(&[three])?.value),
                "a write neither covers stands, {covers:?} in the order {order:?}"
            );
        }
    }
    Ok(())
}
