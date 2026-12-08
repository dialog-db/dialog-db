//! A value prefix holding a zero byte finds the strings that begin with it,
//! and only those, on every index a prefix scan reads.
//!
//! A key carries a string escaped: each zero byte is written `00 FF` and the
//! string ends in a `00` terminator. A prefix compared or bounded by its raw
//! bytes misreads both: the raw `A 00` is the whole encoding of `A`, and it
//! sorts below the stored `A 00 FF ...`, which then lies above an upper edge
//! of `A 00 FE ...`.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::{Blocks, test_subject};
use futures_util::{TryStreamExt as _, stream};

use super::{Corpus, CorpusExt as _, SpillCache};
use crate::selector::Constrained;
use crate::{ArchiveDelta, Cardinality, Entity, Fact, Instruction, Relation, Selector, Value};

/// The entity every name belongs to.
fn person() -> anyhow::Result<Entity> {
    Ok("person:alice".parse()?)
}

/// The attribute the names are under.
fn name() -> anyhow::Result<Relation> {
    Ok("person/name".parse()?)
}

/// A name long enough to spill out of its key, beginning with `A\0`.
fn spilled() -> String {
    format!("A\0{}", "c".repeat(5000))
}

/// A tree of names, each under its own entity but one: `A`, `A\0`, `A\0b`,
/// `A\x01`, `B` and a spilled name beginning with `A\0`; `A\0` again under
/// [`person`], with the nick `A`; and a city `A\0x`, which no prefix on
/// `person/name` may find.
async fn names() -> anyhow::Result<(Corpus, Blocks)> {
    let fact = |of: &str, the: &str, is: String| -> anyhow::Result<Fact> {
        Ok(Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is),
            cause: None,
        })
    };
    let facts = vec![
        fact("person:a", "person/name", "A".into())?,
        fact("person:a0", "person/name", "A\0".into())?,
        fact("person:a0b", "person/name", "A\0b".into())?,
        fact("person:a1", "person/name", "A\x01".into())?,
        fact("person:b", "person/name", "B".into())?,
        fact("person:long", "person/name", spilled())?,
        fact("person:alice", "person/name", "A\0".into())?,
        fact("person:alice", "person/nick", "A".into())?,
        fact("person:city", "person/city", "A\0x".into())?,
    ];
    let store = Blocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.apply(
        &store,
        &mut delta,
        stream::iter(
            facts
                .into_iter()
                .map(|fact| Instruction::Assert(fact, Cardinality::Many)),
        ),
    )
    .await?;
    delta.flush_into(&store);
    Ok((tree, store))
}

/// The `entity attribute value` of each row a selector's scan yields, sorted,
/// with a spilled value shown by its length.
async fn scanned(
    tree: &Corpus,
    store: &Blocks,
    selector: Selector<Constrained>,
) -> anyhow::Result<Vec<String>> {
    let rows: Vec<Fact> = tree
        .clone()
        .scan_owned(store.clone(), SpillCache::with_budget(0), selector)
        .try_collect()
        .await?;
    let mut rows: Vec<String> = rows
        .into_iter()
        .map(|row| {
            let Value::String(value) = row.is else {
                panic!("every value is a string, got {:?}", row.is)
            };
            let value = if value.len() > 64 {
                format!("<{} bytes>", value.len())
            } else {
                format!("{value:?}")
            };
            format!("{} {} {value}", row.of, row.the)
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// A prefix ending in a zero byte finds the strings that continue past it
/// and the one equal to it, and not the string it extends: `A\0` finds
/// `A\0`, `A\0b` and the spilled name, never `A` or `A\x01`. With no
/// attribute named it reads the value index across attributes, so it finds
/// the city too. (A named attribute on the value index is covered by
/// [`it_finds_a_prefix_holding_zero_under_one_entity`] through the entity
/// index, and needs the fix of #995 on the value index.)
#[dialog_common::test]
async fn it_finds_the_strings_beginning_with_a_prefix_ending_in_zero() -> anyhow::Result<()> {
    let (tree, store) = names().await?;
    let long = format!("<{} bytes>", spilled().len());
    assert_eq!(
        scanned(&tree, &store, Selector::new().is_starting_with("A\0")).await?,
        vec![
            "person:a0 person/name \"A\\0\"".to_string(),
            "person:a0b person/name \"A\\0b\"".into(),
            "person:alice person/name \"A\\0\"".into(),
            "person:city person/city \"A\\0x\"".into(),
            format!("person:long person/name {long}"),
        ],
        "every value beginning with A\\0, on any attribute"
    );
    Ok(())
}

/// A prefix with a zero byte inside it compares past the zero: `A\0b`
/// finds `A\0b` alone.
#[dialog_common::test]
async fn it_finds_the_strings_beginning_with_a_prefix_holding_zero() -> anyhow::Result<()> {
    let (tree, store) = names().await?;
    assert_eq!(
        scanned(&tree, &store, Selector::new().is_starting_with("A\0b")).await?,
        vec!["person:a0b person/name \"A\\0b\"".to_string()],
    );
    Ok(())
}

/// Under one entity the prefix reads the entity index, and finds the same
/// way: `A\0` under [`person`] is its one name. With no attribute named the
/// range spans every attribute of the entity and each entry is matched on
/// its own, so the nick `A`, which `A\0` extends, must not match.
#[dialog_common::test]
async fn it_finds_a_prefix_holding_zero_under_one_entity() -> anyhow::Result<()> {
    let (tree, store) = names().await?;
    let expected = vec!["person:alice person/name \"A\\0\"".to_string()];
    assert_eq!(
        scanned(
            &tree,
            &store,
            Selector::new()
                .of(person()?)
                .the(name()?)
                .is_starting_with("A\0")
        )
        .await?,
        expected,
        "under the name"
    );
    assert_eq!(
        scanned(
            &tree,
            &store,
            Selector::new().of(person()?).is_starting_with("A\0")
        )
        .await?,
        expected,
        "under any attribute"
    );
    Ok(())
}

/// A prefix without a zero byte is untouched: `A` finds every value but
/// `B`.
#[dialog_common::test]
async fn it_still_finds_a_prefix_without_zero() -> anyhow::Result<()> {
    let (tree, store) = names().await?;
    let long = format!("<{} bytes>", spilled().len());
    assert_eq!(
        scanned(&tree, &store, Selector::new().is_starting_with("A")).await?,
        vec![
            "person:a person/name \"A\"".to_string(),
            "person:a0 person/name \"A\\0\"".into(),
            "person:a0b person/name \"A\\0b\"".into(),
            "person:a1 person/name \"A\\u{1}\"".into(),
            "person:alice person/name \"A\\0\"".into(),
            "person:alice person/nick \"A\"".into(),
            "person:city person/city \"A\\0x\"".into(),
            format!("person:long person/name {long}"),
        ],
    );
    Ok(())
}
