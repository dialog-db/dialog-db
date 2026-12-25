//! An entry the upstream changed, as a merge screens it (#1384): it holds
//! every write of one fact, and is taken over write by write.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::{Change, Entry, Manifest};
use futures_util::{TryStreamExt as _, stream};

use super::screen_data;
use crate::history::{Context, Edition, Origin, Version};
use crate::{Datum, EntityKey, Fact, Key, State, Value};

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

/// What `screen_data` passes of an entry the upstream changed from `old`
/// to `new`, to a receiver that has seen `seen`.
async fn changed(
    old: &[Version],
    new: &[Version],
    seen: &[Version],
) -> anyhow::Result<Vec<Change<Key, State<Datum>>>> {
    let mut context = Context::new();
    for version in seen {
        context.record(*version);
    }
    let changes = stream::iter(vec![
        Ok(Change::Remove(entry(old)?)),
        Ok(Change::Add(entry(new)?)),
    ]);
    Ok(screen_data(changes, context).try_collect().await?)
}

/// An entry the upstream changed is never removed: the write the receiver
/// has not seen is news, and the ones it has are its own to keep.
#[dialog_common::test]
async fn an_entry_the_upstream_changed_is_not_removed() -> anyhow::Result<()> {
    let (one, two) = (write(1, 1), write(2, 1));
    let again = changed(&[one], &[one, two], &[one]).await?;
    assert!(
        matches!(&again[..], [Change::Add(news)] if news.value == entry(&[two])?.value),
        "{again:?}"
    );
    let fewer = changed(&[one, two], &[two], &[one, two]).await?;
    assert!(fewer.is_empty(), "{fewer:?}");
    Ok(())
}

/// An entry the upstream no longer holds is removed, whatever follows it.
#[dialog_common::test]
async fn an_entry_the_upstream_dropped_is_removed() -> anyhow::Result<()> {
    let one = write(1, 1);
    let dropped = stream::iter(vec![Ok(Change::Remove(entry(&[one])?))]);
    let passed: Vec<_> = screen_data(dropped, Context::new()).try_collect().await?;
    assert!(
        matches!(&passed[..], [Change::Remove(gone)] if gone.value == entry(&[one])?.value),
        "{passed:?}"
    );
    Ok(())
}
