//! A selector bounded below an attribute scans the facts whose attribute
//! sorts strictly below the bound, in every index that reads it.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::{Blocks, test_subject};
use futures_util::{TryStreamExt as _, stream};

use super::{Corpus, CorpusExt as _, SpillCache, selector_range};
use crate::selector::Constrained;
use crate::{ArchiveDelta, Cardinality, Entity, Fact, Instruction, NameShape, Selector, Value};

/// The entity that holds the collection.
fn channel() -> anyhow::Result<Entity> {
    Ok("channel:general".parse()?)
}

/// A fact of `of` under `the`.
fn fact(of: &str, the: &str, is: &str) -> anyhow::Result<Fact> {
    Ok(Fact {
        the: the.parse()?,
        of: of.parse()?,
        is: Value::String(is.to_string()),
        cause: None,
    })
}

/// A tree holding a collection of `channel()` under `chat.channel.log`,
/// keyed by symbols `n1` to `n5`; a fact of the channel in another domain
/// on each side of it; and the same collection of another channel.
async fn chat() -> anyhow::Result<(Corpus, Blocks)> {
    let mut facts = vec![
        fact("channel:general", "chat.channel/name", "general")?,
        fact("channel:general", "chat.channel.zone/n2", "zone")?,
        fact("channel:other", "chat.channel.log/n2", "other")?,
    ];
    for key in 1..=5 {
        facts.push(fact(
            "channel:general",
            &format!("chat.channel.log/n{key}"),
            &format!("message {key}"),
        )?);
    }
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

/// What `selector` scans, as `of the` pairs in scan order.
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
    Ok(rows
        .into_iter()
        .map(|row| format!("{} {}", row.of, row.the))
        .collect())
}

/// Under one entity, a bound below an attribute of its collection scans
/// the entries whose key sorts below it, and not the entry at the bound.
/// Beside a domain it keeps the facts of other domains out; without one
/// it takes every attribute of the entity below the bound.
#[dialog_common::test]
async fn it_scans_the_facts_of_an_entity_below_an_attribute() -> anyhow::Result<()> {
    let (tree, store) = chat().await?;
    let log = || -> anyhow::Result<Selector<Constrained>> {
        Ok(Selector::new()
            .of(channel()?)
            .with_domain(&"chat.channel.log".parse()?))
    };
    assert_eq!(
        scanned(&tree, &store, log()?.the_less_than("chat.channel.log/n3")).await?,
        vec![
            "channel:general chat.channel.log/n1",
            "channel:general chat.channel.log/n2",
        ]
    );
    assert_eq!(
        scanned(&tree, &store, log()?.the_less_than("chat.channel.log/n1")).await?,
        Vec::<String>::new(),
        "nothing sorts below the least key"
    );
    assert_eq!(
        scanned(&tree, &store, log()?.the_less_than("chat.channel.log/z")).await?,
        (1..=5)
            .map(|key| format!("channel:general chat.channel.log/n{key}"))
            .collect::<Vec<_>>(),
        "a bound above every key keeps the whole collection"
    );
    assert_eq!(
        scanned(
            &tree,
            &store,
            Selector::new()
                .of(channel()?)
                .the_less_than("chat.channel.zone/n3")
        )
        .await?,
        (1..=5)
            .map(|key| format!("channel:general chat.channel.log/n{key}"))
            .chain(["channel:general chat.channel.zone/n2".to_string()])
            .collect::<Vec<_>>(),
        "without a domain the bound keeps every attribute of the entity below it, \
         of any domain, and none above it (`chat.channel/name`, as `.` sorts below `/`)"
    );
    assert_eq!(
        scanned(
            &tree,
            &store,
            log()?
                .with_name_shape(NameShape::Symbol)
                .the_less_than("chat.channel.log/n3")
        )
        .await?,
        vec![
            "channel:general chat.channel.log/n1",
            "channel:general chat.channel.log/n2",
        ],
        "beside a name shape"
    );
    Ok(())
}

/// With no entity, the bound is a range of the attribute index: the facts
/// of every entity whose attribute sorts below it.
#[dialog_common::test]
async fn it_scans_the_attribute_index_below_an_attribute() -> anyhow::Result<()> {
    let (tree, store) = chat().await?;
    let selector = Selector::new()
        .the_starting_with("chat.channel.log/")
        .the_less_than("chat.channel.log/n3");
    let mut rows = scanned(&tree, &store, selector).await?;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            "channel:general chat.channel.log/n1",
            "channel:general chat.channel.log/n2",
            "channel:other chat.channel.log/n2",
        ]
    );
    Ok(())
}

/// The key range of a bound under one entity ends at the bound, not at
/// the end of the domain, so a scan below a key reads no entry above it.
#[dialog_common::test]
fn it_ends_the_key_range_at_the_bound() -> anyhow::Result<()> {
    let manifest = dialog_search_tree::Manifest::default();
    let log = Selector::new()
        .of(channel()?)
        .with_domain(&"chat.channel.log".parse()?);
    let whole = selector_range(&log, &manifest);
    let below = selector_range(&log.clone().the_less_than("chat.channel.log/n3"), &manifest);
    assert_eq!(below.start(), whole.start());
    assert!(
        below.end() < whole.end(),
        "the range ends at the bound, below the end of the domain"
    );
    Ok(())
}

/// Two selectors that differ only by their bound are two selectors.
#[dialog_common::test]
fn it_tells_selectors_apart_by_their_bound() -> anyhow::Result<()> {
    let log = Selector::new().of(channel()?);
    assert_ne!(log.clone().the_less_than("chat.channel.log/n3"), log);
    assert_ne!(
        log.clone().the_less_than("chat.channel.log/n3"),
        log.clone().the_less_than("chat.channel.log/n4")
    );
    assert_eq!(
        log.clone().the_less_than("chat.channel.log/n3"),
        log.the_less_than("chat.channel.log/n3")
    );
    Ok(())
}
