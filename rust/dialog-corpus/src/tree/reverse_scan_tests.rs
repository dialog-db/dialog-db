//! A selector scanned in reverse yields the rows of its forward scan, the
//! greatest key first, and a read of the greatest few reads about those.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::atomic::{AtomicUsize, Ordering};

use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::helpers::{Blocks, test_subject};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};

use super::{
    Corpus, CorpusExt as _, SPILL_LOOKAHEAD, SpillCache, scanned_views, selector_range, spill_cache,
};
use crate::helpers::CountingBlocks;
use crate::selector::Constrained;
use crate::{ArchiveDelta, Cardinality, Entity, Fact, Instruction, NameShape, Selector, Value};

/// The entity that holds the log.
fn channel() -> anyhow::Result<Entity> {
    Ok("channel:general".parse()?)
}

/// The attribute of the log's entry `number`.
fn entry(number: usize) -> String {
    format!("chat.channel.log/n{number:05}")
}

/// The entry `number` of the log of `of`, whose message is `is`.
fn logged(of: &str, number: usize, is: Value) -> anyhow::Result<Fact> {
    Ok(Fact {
        the: entry(number).parse()?,
        of: of.parse()?,
        is,
        cause: None,
    })
}

/// The instructions that write `facts`.
fn asserting(facts: Vec<Fact>) -> impl futures_util::Stream<Item = Instruction> {
    stream::iter(
        facts
            .into_iter()
            .map(|fact| Instruction::Assert(fact, Cardinality::Many)),
    )
}

/// A tree holding a log of 10,000 entries of `channel()`, each a message
/// entity, a few of them a text long enough to spill; facts of the channel
/// outside the log; and another channel's log.
async fn chat() -> anyhow::Result<(Corpus, Blocks)> {
    let mut facts = Vec::new();
    for number in 0..10_000 {
        let is = if number % 997 == 0 {
            Value::String(format!("{number}").repeat(4096))
        } else {
            Value::Entity(format!("message:{number}").parse()?)
        };
        facts.push(logged("channel:general", number, is)?);
    }
    for number in [2, 4950, 9998] {
        facts.push(logged(
            "channel:other",
            number,
            Value::Entity(format!("message:{number}").parse()?),
        )?);
    }
    facts.push(Fact {
        the: "chat.channel/name".parse()?,
        of: channel()?,
        is: Value::String("general".into()),
        cause: None,
    });
    facts.push(Fact {
        the: "chat.channel.zone/n00001".parse()?,
        of: channel()?,
        is: Value::String("zone".into()),
        cause: None,
    });
    let store = Blocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    tree.apply(&store, &mut delta, asserting(facts)).await?;
    delta.flush_into(&store);
    Ok((tree, store))
}

/// The rows of `selector`, read in reverse, in scan order.
async fn scanned_in_reverse(
    tree: &Corpus,
    store: &Blocks,
    selector: Selector<Constrained>,
) -> anyhow::Result<Vec<Fact>> {
    let views: Vec<_> = tree
        .clone()
        .scan_reverse(store.clone(), spill_cache(), selector)
        .try_collect()
        .await?;
    Ok(views
        .into_iter()
        .map(|view| view.to_owned())
        .collect::<Result<_, _>>()?)
}

/// A reverse scan of a selector yields the rows of its forward scan, in
/// reverse order: in each index, below an attribute and at none, beside a
/// prefix and beside the shape of a name, and over spilled values.
#[dialog_common::test]
async fn it_scans_each_selector_in_reverse_as_a_reversed_forward_scan() -> anyhow::Result<()> {
    let (tree, store) = chat().await?;
    let log = || -> anyhow::Result<Selector<Constrained>> {
        Ok(Selector::new()
            .of(channel()?)
            .the_starting_with("chat.channel.log/"))
    };
    let selectors = vec![
        log()?,
        log()?.the_less_than(entry(9997)),
        log()?.the_less_than(entry(2)),
        log()?.the_less_than(entry(0)),
        log()?.the_less_than("chat.channel.log/n04950x"),
        Selector::new()
            .of(channel()?)
            .with_domain(&"chat.channel.log".parse()?)
            .with_name_shape(NameShape::Symbol)
            .the_less_than(entry(300)),
        Selector::new().of(channel()?),
        Selector::new()
            .of(channel()?)
            .the_less_than("chat.channel.zone/"),
        Selector::new()
            .the_starting_with("chat.channel.log/")
            .the_less_than(entry(4951)),
        Selector::new().the_starting_with("chat.channel.zone/"),
        Selector::new().is(Value::Entity("message:4950".parse()?)),
        Selector::new().of_starting_with("channel:"),
    ];
    for selector in selectors {
        let mut forward: Vec<Fact> = tree
            .clone()
            .scan_owned(store.clone(), spill_cache(), selector.clone())
            .try_collect()
            .await?;
        forward.reverse();
        let reverse = scanned_in_reverse(&tree, &store, selector.clone()).await?;
        assert_eq!(
            reverse, forward,
            "the reverse scan of {selector:?} is the forward scan reversed"
        );
    }
    Ok(())
}

/// A log of `entries` entries of `channel()`, in a store that counts its
/// reads.
async fn counted_log(entries: usize) -> anyhow::Result<(Corpus, CountingBlocks)> {
    let store = CountingBlocks::new();
    let mut tree = Corpus::empty_in(test_subject());
    let mut delta = ArchiveDelta::zero();
    let mut facts = Vec::with_capacity(entries);
    for number in 0..entries {
        facts.push(logged(
            "channel:general",
            number,
            Value::Entity(format!("message:{number}").parse()?),
        )?);
    }
    tree.apply(&store, &mut delta, asserting(facts)).await?;
    store.flush(&mut delta);
    Ok((tree, store))
}

/// A reverse read of the greatest entries of a log of 100,000 entries
/// reads about the blocks of one path of the tree, as a read of a log of
/// 1,000 does: it reads no leaf beside the ones that hold its rows. A
/// forward scan of the same log reads each of its leaves.
#[dialog_common::test]
async fn it_reads_the_greatest_entries_of_a_long_log_from_one_path() -> anyhow::Result<()> {
    // A fresh handle, so that its node cache is cold and each node a read
    // touches reaches the store.
    let cold = |tree: &Corpus| Corpus::at(test_subject(), tree.root().clone());
    let log = Selector::new()
        .of(channel()?)
        .the_starting_with("chat.channel.log/");
    let mut reads = Vec::new();
    for entries in [1_000, 100_000] {
        let (tree, store) = counted_log(entries).await?;
        store.reset();
        let rows: Vec<_> = cold(&tree)
            .scan_reverse(store.clone(), spill_cache(), log.clone())
            .take(50)
            .try_collect()
            .await?;
        let keys: Vec<String> = rows
            .iter()
            .map(|row| row.to_owned().map(|row| row.the.to_string()))
            .collect::<Result<_, _>>()?;
        let expected: Vec<String> = ((entries - 50)..entries).rev().map(entry).collect();
        assert_eq!(keys, expected, "the 50 greatest entries of {entries}");
        reads.push(store.reads());

        if entries == 100_000 {
            store.reset();
            let all = cold(&tree)
                .scan(store.clone(), spill_cache(), log.clone())
                .count()
                .await;
            assert_eq!(all, entries);
            assert!(
                store.reads() > 20 * reads[1],
                "a forward scan of the log reads each of its leaves: {} blocks against {}",
                store.reads(),
                reads[1]
            );
        }
    }
    let (small, large) = (reads[0], reads[1]);
    assert!(
        large <= small + 3,
        "the read of 100,000 entries reads {large} blocks, and of 1,000 reads {small}"
    );
    assert!(
        large <= 8,
        "the read reads one path and a leaf or two: {large} blocks"
    );
    Ok(())
}

/// A reverse read of the 50 greatest entries of a log visits about 50
/// entries of the tree, for a log of 100,000 entries as for one of 1,000.
/// A counter on the walk counts each entry that it gives the scan: the
/// rows that the read takes, and the few that the fetch of spilled values
/// reads ahead. The walk is the one of `scan_reverse`, with the same range,
/// match, and stages.
#[dialog_common::test]
async fn it_visits_about_the_count_of_entries_for_the_greatest_entries() -> anyhow::Result<()> {
    let log = Selector::new()
        .of(channel()?)
        .the_starting_with("chat.channel.log/");
    let mut visits = Vec::new();
    for entries in [1_000, 100_000] {
        let store = Blocks::new();
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        let mut facts = Vec::with_capacity(entries);
        for number in 0..entries {
            facts.push(logged(
                "channel:general",
                number,
                Value::Entity(format!("message:{number}").parse()?),
            )?);
        }
        tree.apply(&store, &mut delta, asserting(facts)).await?;
        delta.flush_into(&store);

        let manifest = tree.manifest(&store).await?;
        let selector = log.clone().for_manifest(&manifest);
        let range = selector_range(&selector, &manifest);
        let cache = SpillCache::with_budget(0);
        let visited = AtomicUsize::new(0);
        let walk = tree
            .stream_range_handles_reverse(range, &store)
            .inspect(|_| {
                visited.fetch_add(1, Ordering::SeqCst);
            });
        let archive = ArchiveScope::new(tree.subject().clone());
        let rows: Vec<_> = scanned_views(walk, &selector, &manifest, &store, &archive, &cache)
            .take(50)
            .try_collect()
            .await?;
        assert_eq!(rows.iter().flatten().count(), 50);
        let visited = visited.load(Ordering::SeqCst);
        assert!(
            visited <= 50 + SPILL_LOOKAHEAD,
            "the read of 50 of {entries} entries visits {visited}"
        );
        visits.push(visited);
    }
    assert_eq!(
        visits[0], visits[1],
        "the visits follow the count, and not the length of the log"
    );
    Ok(())
}
