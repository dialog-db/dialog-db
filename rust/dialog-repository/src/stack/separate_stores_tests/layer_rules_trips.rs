//! What a poll waits for where facts arrived in layers it reads no fact in:
//! the primary's own walk, and beside it the rules of the layers that moved.

use super::*;
use crate::helpers::{Counting, Order};

fn layer(at: usize) -> Entity {
    format!("memory:other{at}").parse().expect("an entity")
}

/// Facts enough that a layer's tree has blocks under its root, and that the
/// rules a layer may hold lie in one with some of the facts.
fn filler() -> Result<Changes> {
    let mut changes = Changes::new();
    for id in 0..600 {
        for the in ["doc/filler", "zz/filler"] {
            let is = Value::String(format!("{id} {}", "x".repeat(300)));
            let of = format!("{}:{id}", &the[..2]);
            changes.associate(the.parse()?, of.parse()?, is, Cardinality::One);
        }
    }
    Ok(changes)
}

/// Facts that arrive beside those.
fn more() -> Result<Changes> {
    let mut changes = Changes::new();
    for id in 0..5 {
        let is = Value::String("y".into());
        changes.associate(
            "doc/filler".parse()?,
            format!("do:y{id}").parse()?,
            is,
            Cardinality::One,
        );
    }
    Ok(changes)
}

/// Write `items` into every layer of `layers` in one commit.
async fn write<S: PeerSpace>(at: &Apart<S>, layers: &[Entity], items: Changes) -> Result<()> {
    let mut placed = Changes::new();
    for (of, the, change) in items.iter() {
        if let dialog_corpus::Change::Assert(is, _) = change {
            for layer in layers {
                let fact = AttributeStatement {
                    the: QueryRelation::from(the.clone()),
                    of: of.clone(),
                    is: is.clone(),
                    cardinality: Some(Cardinality::One),
                };
                fact.at(layer.clone()).assert(&mut placed);
            }
        }
    }
    let transaction = at.stack.transaction().assert(placed);
    transaction.commit().publish().perform(&at.operator).await?;
    Ok(())
}

/// `doc/r` read in `memory:notes`.
fn derived() -> Result<AttributeQuery> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/r".parse::<Relation>()?))
            .of(Term::<Entity>::var("e"))
            .is(Term::<bool>::var("v")),
    );
    Ok(query.with_layer(Term::Constant(Value::Entity(notes()))))
}

/// The blocks a poll waits for in each round trip, after facts arrived in
/// each of `count` layers it reads no fact in, on a replica that synced its
/// stack, or pulled the primary with `pulled` and nothing of the layers.
async fn waits(count: usize, pulled: Option<Download>) -> Result<Vec<usize>> {
    let seed = Seed::new(1_708_100 + count as u64);
    let _entropy = seed.entropy();
    let (a, b) = pair(apart(&seed, volatile_peers(&seed, 2).await).await?);
    let layers: Vec<Entity> = (0..count).map(layer).collect();
    let mut declared = Changes::new();
    for layer in &layers {
        LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
    }
    a.commit(declared).await?;
    a.stack.repoint(&a.operator).await?;
    write(&a, &layers, filler()?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.pull().await?;

    let mut subscription = b.stack.subscription(derived()?);
    subscription.poll(&b.operator).await?;
    write(&a, &layers, more()?).await?;
    a.sync(Download::MinimalRanges).await?;
    match pulled {
        Some(download) => {
            let pull = b.stack.primary().pull(download);
            pull.perform(&b.operator).await?;
        }
        None => b.sync(Download::MinimalRanges).await?,
    }

    let env = Counting::new(b.operator.clone());
    let evaluated = subscription.recomputes();
    let (polled, rounds) = env.rounds(Order::Together, subscription.poll(&env)).await;
    polled?;
    assert_eq!(subscription.recomputes(), evaluated, "no rule moved");
    Ok(rounds)
}

/// The rules of all layers that moved are compared together: how many there
/// are adds no round trip. With the primary held whole the poll waits for
/// the layers' roots, and then for the block of each beside its rules.
#[dialog_common::test]
async fn it_waits_no_longer_for_the_rules_of_more_layers() -> Result<()> {
    for count in [1, 2, 12] {
        let rounds = waits(count, Some(Download::Everything)).await?;
        assert_eq!(rounds, [count, count], "{count} layers");
    }
    Ok(())
}

/// The layers are read beside the primary's own changes and not after them:
/// the primary's block that says where a layer stands, the layer's root, and
/// the block beside its rules.
#[dialog_common::test]
async fn it_reads_the_layers_beside_the_primary() -> Result<()> {
    let rounds = waits(2, Some(Download::MinimalRanges)).await?;
    assert_eq!(rounds, [1, 2, 2]);
    Ok(())
}

/// A sync of the stack reads where its layers stand, their roots among it, so
/// the poll waits only for the block of each beside its rules.
#[dialog_common::test]
async fn it_waits_for_one_round_trip_after_a_sync() -> Result<()> {
    let rounds = waits(2, None).await?;
    assert_eq!(rounds, [2]);
    Ok(())
}

/// What arrives between two polls.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Arrives {
    Nothing,
    Primary,
    OneLayer,
    AllLayers,
    RuleInOne,
    LayerRead,
}

/// Prints the blocks waited for in each round trip of one poll, for each
/// thing that arrives, number of layers and way of fetching. `WATCH_OFF=1`
/// takes the watch on the layers' rules out.
#[dialog_common::test]
async fn it_prints_the_trips_of_a_poll() -> Result<()> {
    use Arrives::*;
    let off = std::env::var("WATCH_OFF").is_ok();
    for count in [1usize, 10, 40] {
        for arrives in [Nothing, Primary, OneLayer, AllLayers, RuleInOne, LayerRead] {
            for synced in [false, true] {
                let seed = Seed::new(1_708_900 + count as u64);
                let _entropy = seed.entropy();
                let (a, b) = pair(apart(&seed, volatile_peers(&seed, 2).await).await?);
                let layers: Vec<Entity> = (0..count).map(layer).collect();
                let mut declared = Changes::new();
                for layer in &layers {
                    LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
                }
                a.commit(declared).await?;
                a.stack.repoint(&a.operator).await?;
                write(&a, &layers, filler()?).await?;
                write(&a, &[notes()], filler()?).await?;
                let mut base = Changes::new();
                let one = Cardinality::One;
                base.associate(
                    "doc/base".parse()?,
                    "doc:1".parse()?,
                    Value::Boolean(true),
                    one,
                );
                write(&a, &[notes()], base).await?;
                a.sync(Download::MinimalRanges).await?;
                b.pull().await?;
                let mut subscription = b.stack.subscription(derived()?);
                subscription.poll(&b.operator).await?;
                match arrives {
                    Nothing => {}
                    Primary => a.commit(more()?).await?,
                    OneLayer => write(&a, &layers[..1], more()?).await?,
                    AllLayers => write(&a, &layers, more()?).await?,
                    LayerRead => write(&a, &[notes()], more()?).await?,
                    RuleInOne => {
                        let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "boolean:" } } });
                        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
                        let rule: dialog_query::DeductiveRule =
                            serde_json::from_value(serde_json::json!({
                                "deduce": concept("doc/r"),
                                "when": [{
                                    "assert": concept("doc/base"),
                                    "where": { "this": var("this"), "v": var("v") }
                                }]
                            }))?;
                        let placed = rule.at(layers[0].clone());
                        let transaction = a.stack.transaction().assert(placed);
                        transaction.commit().publish().perform(&a.operator).await?;
                    }
                }
                a.sync(Download::MinimalRanges).await?;
                if synced {
                    b.sync(Download::MinimalRanges).await?;
                } else {
                    let pull = b.stack.primary().pull(Download::MinimalRanges);
                    pull.perform(&b.operator).await?;
                }
                let env = Counting::new(b.operator.clone());
                let before = subscription.recomputes();
                let (polled, rounds) = env.rounds(Order::Together, subscription.poll(&env)).await;
                polled?;
                println!(
                    "TRIPS off={off} layers={count} {arrives:?} synced={synced}: {} {rounds:?} evaluated {} rows {}",
                    rounds.len(),
                    subscription.recomputes() - before,
                    subscription.results().len()
                );
            }
        }
    }
    Ok(())
}

/// Prints the trips of one poll after five facts of `space`:n arrived in the
/// primary alone, which holds the pointers of many layers. The poll reads
/// where every layer stands, so a fact in a block beside a pointer has it
/// wait for that block.
#[dialog_common::test]
async fn it_prints_the_trips_after_a_write_into_the_primary() -> Result<()> {
    let off = std::env::var("WATCH_OFF").is_ok();
    for count in [10usize, 40, 100] {
        for filled in [false, true] {
            for (the, space) in [
                ("aa/x", "aa"),
                ("doc/filler", "do"),
                ("doc/filler", "memory"),
                ("zz/x", "zz"),
            ] {
                let seed = Seed::new(1_709_000 + count as u64);
                let _entropy = seed.entropy();
                let (a, b) = pair(apart(&seed, volatile_peers(&seed, 2).await).await?);
                let layers: Vec<Entity> = (0..count).map(layer).collect();
                let mut declared = Changes::new();
                for layer in &layers {
                    LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
                }
                a.commit(declared).await?;
                if filled {
                    a.commit(filler()?).await?;
                }
                a.stack.repoint(&a.operator).await?;
                write(&a, &layers, more()?).await?;
                write(&a, &[notes()], more()?).await?;
                a.sync(Download::MinimalRanges).await?;
                b.pull().await?;
                let mut subscription = b.stack.subscription(derived()?);
                subscription.poll(&b.operator).await?;
                let mut facts = Changes::new();
                for id in 0..5 {
                    let of = format!("{space}:p{id}").parse()?;
                    let is = Value::String("p".into());
                    facts.associate(the.parse()?, of, is, Cardinality::One);
                }
                a.commit(facts).await?;
                a.sync(Download::MinimalRanges).await?;
                let pull = b.stack.primary().pull(Download::MinimalRanges);
                pull.perform(&b.operator).await?;
                let env = Counting::new(b.operator.clone());
                let (polled, rounds) = env.rounds(Order::Together, subscription.poll(&env)).await;
                polled?;
                println!(
                    "TRIPS off={off} layers={count} filled={filled} {the} of {space}: {rounds:?}"
                );
            }
        }
    }
    Ok(())
}

/// Two replicas pull the same head and poll the same query, one with the
/// watch on the layers' rules and one without: how many trips each waits,
/// over many writes into the primary alone.
#[dialog_common::test]
async fn it_compares_the_trips_after_a_write_into_the_primary() -> Result<()> {
    use crate::repository::branch::subscription::WATCH_ON;
    use std::collections::BTreeMap;
    use std::sync::atomic::Ordering::SeqCst;
    for count in [1usize, 10, 40, 100] {
        for filled in [false, true] {
            for (the, space) in [
                ("doc/filler", "do"),
                ("doc/filler", "memory"),
                ("dialog-x/x", "memory"),
                ("zz/x", "zz"),
            ] {
                let mut cold: BTreeMap<(usize, usize), usize> = BTreeMap::new();
                let mut warm: BTreeMap<(usize, usize), usize> = BTreeMap::new();
                for run in 0..4u64 {
                    let seed = Seed::new(1_710_000 + count as u64 * 100 + run);
                    let _entropy = seed.entropy();
                    let mut all = apart(&seed, volatile_peers(&seed, 3).await).await?;
                    let (c, b, a) = (all.remove(2), all.remove(1), all.remove(0));
                    let layers: Vec<Entity> = (0..count).map(layer).collect();
                    let mut declared = Changes::new();
                    for layer in &layers {
                        LayerDeclaration::new(layer.clone(), LayerType::Branch)
                            .assert(&mut declared);
                    }
                    a.commit(declared).await?;
                    if filled {
                        a.commit(filler()?).await?;
                    }
                    a.stack.repoint(&a.operator).await?;
                    write(&a, &layers, more()?).await?;
                    write(&a, &[notes()], more()?).await?;
                    a.sync(Download::MinimalRanges).await?;
                    b.pull().await?;
                    c.pull().await?;
                    let mut with = b.stack.subscription(derived()?);
                    let mut without = c.stack.subscription(derived()?);
                    WATCH_ON.store(true, SeqCst);
                    with.poll(&b.operator).await?;
                    WATCH_ON.store(false, SeqCst);
                    without.poll(&c.operator).await?;
                    for round in 0..12 {
                        let mut facts = Changes::new();
                        for id in 0..3 {
                            let of = format!("{space}:p{run}-{round}-{id}").parse()?;
                            let is = Value::String("p".into());
                            facts.associate(the.parse()?, of, is, Cardinality::One);
                        }
                        a.commit(facts).await?;
                        a.sync(Download::MinimalRanges).await?;
                        let mut waited = Vec::new();
                        for (on, at, live) in [(true, &b, &mut with), (false, &c, &mut without)] {
                            let pull = at.stack.primary().pull(Download::MinimalRanges);
                            pull.perform(&at.operator).await?;
                            WATCH_ON.store(on, SeqCst);
                            let env = Counting::new(at.operator.clone());
                            let (polled, rounds) =
                                env.rounds(Order::Together, live.poll(&env)).await;
                            polled?;
                            waited.push(rounds.len());
                        }
                        let counts = if round == 0 { &mut cold } else { &mut warm };
                        *counts.entry((waited[1], waited[0])).or_default() += 1;
                    }
                }
                WATCH_ON.store(true, SeqCst);
                println!(
                    "PAIRS layers={count} filled={filled} {the} of {space} (without, with): cold {cold:?} warm {warm:?}"
                );
            }
        }
    }
    Ok(())
}

/// Two replicas hold the same and poll the same query, one with the watch
/// on the layers' rules and one without: the trips each waits after each
/// thing that can arrive, after a pull of the primary and after a sync.
#[dialog_common::test]
async fn it_compares_the_trips_of_each_arrival() -> Result<()> {
    use crate::repository::branch::subscription::WATCH_ON;
    use Arrives::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::Ordering::SeqCst;
    for count in [1usize, 10, 40] {
        for arrives in [Nothing, OneLayer, AllLayers, RuleInOne, LayerRead] {
            for synced in [false, true] {
                let mut cold: BTreeMap<(usize, usize), usize> = BTreeMap::new();
                let mut warm: BTreeMap<(usize, usize), usize> = BTreeMap::new();
                for run in 0..3u64 {
                    let seed = Seed::new(1_712_000 + count as u64 * 100 + run);
                    let _entropy = seed.entropy();
                    let mut all = apart(&seed, volatile_peers(&seed, 3).await).await?;
                    let (c, b, a) = (all.remove(2), all.remove(1), all.remove(0));
                    let layers: Vec<Entity> = (0..count).map(layer).collect();
                    let mut declared = Changes::new();
                    for layer in &layers {
                        LayerDeclaration::new(layer.clone(), LayerType::Branch)
                            .assert(&mut declared);
                    }
                    a.commit(declared).await?;
                    a.stack.repoint(&a.operator).await?;
                    write(&a, &layers, filler()?).await?;
                    write(&a, &[notes()], filler()?).await?;
                    a.sync(Download::MinimalRanges).await?;
                    b.pull().await?;
                    c.pull().await?;
                    let mut with = b.stack.subscription(derived()?);
                    let mut without = c.stack.subscription(derived()?);
                    WATCH_ON.store(true, SeqCst);
                    with.poll(&b.operator).await?;
                    WATCH_ON.store(false, SeqCst);
                    without.poll(&c.operator).await?;
                    for round in 0..5 {
                        let mut facts = Changes::new();
                        for id in 0..5 {
                            let of = format!("do:p{run}-{round}-{id}").parse()?;
                            let is = Value::String("y".into());
                            facts.associate("doc/filler".parse()?, of, is, Cardinality::One);
                        }
                        match arrives {
                            Nothing | Primary => {}
                            OneLayer => write(&a, &layers[..1], facts).await?,
                            AllLayers => write(&a, &layers, facts).await?,
                            LayerRead => write(&a, &[notes()], facts).await?,
                            RuleInOne => {
                                let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "boolean:" } } });
                                let var = |name: &str| serde_json::json!({ "?": { "name": name } });
                                let rule: dialog_query::DeductiveRule =
                                    serde_json::from_value(serde_json::json!({
                                        "deduce": concept("doc/r"),
                                        "when": [{
                                            "assert": concept(&format!("doc/base{round}")),
                                            "where": { "this": var("this"), "v": var("v") }
                                        }]
                                    }))?;
                                let placed = rule.at(layers[0].clone());
                                let transaction = a.stack.transaction().assert(placed);
                                transaction.commit().publish().perform(&a.operator).await?;
                            }
                        }
                        a.sync(Download::MinimalRanges).await?;
                        let mut waited = Vec::new();
                        for (on, at, live) in [(true, &b, &mut with), (false, &c, &mut without)] {
                            if synced {
                                at.sync(Download::MinimalRanges).await?;
                            } else {
                                let pull = at.stack.primary().pull(Download::MinimalRanges);
                                pull.perform(&at.operator).await?;
                            }
                            WATCH_ON.store(on, SeqCst);
                            let env = Counting::new(at.operator.clone());
                            let (polled, rounds) =
                                env.rounds(Order::Together, live.poll(&env)).await;
                            polled?;
                            waited.push(rounds.len());
                        }
                        let counts = if round == 0 { &mut cold } else { &mut warm };
                        *counts.entry((waited[1], waited[0])).or_default() += 1;
                    }
                }
                WATCH_ON.store(true, SeqCst);
                println!(
                    "EACH layers={count} {arrives:?} synced={synced} (without, with): first {cold:?} later {warm:?}"
                );
            }
        }
    }
    Ok(())
}
