//! What a poll waits for where facts arrived in layers it reads no fact in:
//! the primary's own walk, which says too that no rule of theirs changed.

use super::*;
use crate::helpers::{Counting, Order};
use dialog_query::{Claim, DeductiveRule};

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
    match &pulled {
        // What a pull changed is told from the tree before it too, so that
        // one is held whole as well.
        Some(Download::Everything) => {
            b.pull_unfetched().await?;
            b.stack.repoint(&b.operator).await?;
        }
        _ => b.pull().await?,
    }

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

/// What the primary says of the layers' rules is enough: with it held whole
/// the poll waits for nothing, however many layers moved. The blocks of the
/// layers are asked for by the look that no poll waits for.
#[dialog_common::test]
async fn it_waits_for_no_layer_whose_rules_stand() -> Result<()> {
    for count in [1, 2, 12, 40] {
        let rounds = waits(count, Some(Download::Everything)).await?;
        assert!(rounds.is_empty(), "{count} layers: {rounds:?}");
    }
    Ok(())
}

/// Where the primary is not held whole, the poll waits for its block that says
/// where the layers stand, which says of their rules too.
#[dialog_common::test]
async fn it_reads_of_the_rules_beside_where_the_layers_stand() -> Result<()> {
    for count in [1, 2] {
        let rounds = waits(count, Some(Download::MinimalRanges)).await?;
        assert_eq!(rounds, [1], "{count} layers");
    }
    Ok(())
}

/// A sync of the stack reads where its layers stand, so nothing is left to
/// wait for. With many layers their rows fill several blocks of the primary,
/// of which its own walk may lack one or two whether or not a poll asks after
/// rules: that none of the layers' is waited for then is what
/// [`it_waits_for_no_layer_whose_rules_stand`] says.
#[dialog_common::test]
async fn it_waits_for_nothing_after_a_sync() -> Result<()> {
    for count in [1, 2] {
        let rounds = waits(count, None).await?;
        assert!(rounds.is_empty(), "{count} layers: {rounds:?}");
    }
    Ok(())
}

/// A rule deducing `doc/r` from `doc/base`, both in `memory:notes`.
fn rule() -> Result<DeductiveRule> {
    let concept = |the: &str| {
        serde_json::json!({
            "with": { "v": { "the": the, "as": "boolean:", "in": "memory:notes" } }
        })
    };
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": concept("doc/r"),
        "when": [{
            "assert": concept("doc/base"),
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))?)
}

/// A poll that finds a rule which arrived in a layer the query reads no fact
/// in waits for no more round trips than the same query asked anew by a
/// replica that holds the same, however many layers were written into. So
/// what says that a rule moved costs nothing beside reading the rule.
#[dialog_common::test]
async fn it_finds_a_rule_in_the_trips_of_a_new_query() -> Result<()> {
    for count in [1, 10, 40] {
        for synced in [false, true] {
            let seed = Seed::new(1_739_100 + count as u64);
            let _entropy = seed.entropy();
            let mut all = apart(&seed, volatile_peers(&seed, 3).await).await?;
            let (c, b, a) = (all.remove(2), all.remove(1), all.remove(0));
            let layers: Vec<Entity> = (0..count).map(layer).collect();
            let mut declared = Changes::new();
            for layer in &layers {
                LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
            }
            a.commit(declared).await?;
            a.stack.repoint(&a.operator).await?;
            write(&a, &layers, filler()?).await?;
            let mut base = Changes::new();
            let holds = Value::Boolean(true);
            base.associate(
                "doc/base".parse()?,
                "doc:1".parse()?,
                holds,
                Cardinality::One,
            );
            write(&a, &[notes()], base).await?;
            a.sync(Download::MinimalRanges).await?;
            let mut live = Vec::new();
            for at in [&b, &c] {
                at.pull().await?;
                let mut subscription = at.stack.subscription(derived()?);
                subscription.poll(&at.operator).await?;
                assert!(subscription.results().is_empty());
                live.push(subscription);
            }

            write(&a, &layers, more()?).await?;
            let mut written = Changes::new();
            rule()?.at(layers[0].clone()).assert(&mut written);
            let transaction = a.stack.transaction().assert(written);
            transaction.commit().publish().perform(&a.operator).await?;
            a.sync(Download::MinimalRanges).await?;
            for at in [&b, &c] {
                if synced {
                    at.sync(Download::MinimalRanges).await?;
                } else {
                    let pull = at.stack.primary().pull(Download::MinimalRanges);
                    pull.perform(&at.operator).await?;
                }
            }

            let env = Counting::new(b.operator.clone());
            let (polled, poll) = env.rounds(Order::Together, live[0].poll(&env)).await;
            polled?;
            assert_eq!(live[0].results().len(), 1, "the rule's row");
            let env = Counting::new(c.operator.clone());
            let asked = c.stack.query();
            let read = asked.select(derived()?).perform(&env).try_vec();
            let (read, query) = env.rounds(Order::Together, read).await;
            let read: Vec<Claim> = read?;
            assert_eq!(read.len(), 1);
            let label = format!("{count} layers, synced {synced}: {poll:?}, anew {query:?}");
            assert!(poll.len() <= query.len(), "{label}");
        }
    }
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

/// Two replicas hold the same and poll the same query, one with the watch
/// on the layers' rules and one without: the trips each waits after each
/// thing that can arrive, after a pull of the primary and after a sync.
#[dialog_common::test]
async fn it_compares_the_trips_of_each_arrival() -> Result<()> {
    use crate::repository::branch::WATCH_ON;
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
                                let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "boolean:", "in": "memory:notes" } } });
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
                        if arrives == RuleInOne {
                            // What a new query waits for to find that rule,
                            // where the poll without the watch did not look.
                            let env = Counting::new(c.operator.clone());
                            let read = async {
                                let asked = c.stack.query();
                                let read = asked.select(derived()?).perform(&env);
                                let read: Vec<dialog_query::Claim> =
                                    futures_util::TryStreamExt::try_collect(read).await?;
                                Ok::<_, anyhow::Error>(read.len())
                            };
                            let (read, rounds) = env.rounds(Order::Together, read).await;
                            read?;
                            println!(
                                "EACH fresh layers={count} synced={synced} round={round}: poll without {} then a query {:?}; poll with {}",
                                waited[1], rounds, waited[0]
                            );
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

/// Two replicas make the same commits into a layer, one noting the rules it
/// writes and one not: what each waits for, cold and then warm.
#[dialog_common::test]
async fn it_compares_the_trips_of_a_commit() -> Result<()> {
    use crate::repository::branch::NOTE_ON;
    use std::sync::atomic::Ordering::SeqCst;
    for count in [1usize, 40] {
        for rule in [false, true] {
            let seed = Seed::new(1_739_000 + count as u64);
            let _entropy = seed.entropy();
            let mut all = apart(&seed, volatile_peers(&seed, 3).await).await?;
            let (c, b, a) = (all.remove(2), all.remove(1), all.remove(0));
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
            c.pull().await?;
            for round in 0..3 {
                for (on, at) in [(true, &b), (false, &c)] {
                    NOTE_ON.store(on, SeqCst);
                    let field = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "boolean:", "in": "memory:notes" } } });
                    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
                    let written: dialog_query::DeductiveRule =
                        serde_json::from_value(serde_json::json!({
                            "deduce": field("doc/r"),
                            "when": [{
                                "assert": field(&format!("doc/base{round}")),
                                "where": { "this": var("this"), "v": var("v") }
                            }]
                        }))?;
                    let mut placed = Changes::new();
                    if rule {
                        written.at(layers[0].clone()).assert(&mut placed);
                    } else {
                        let fact = AttributeStatement {
                            the: QueryRelation::from("doc/filler".parse::<Relation>()?),
                            of: format!("do:c{round}").parse()?,
                            is: Value::String("y".into()),
                            cardinality: Some(Cardinality::One),
                        };
                        fact.at(layers[0].clone()).assert(&mut placed);
                    }
                    let env = Counting::new(at.operator.clone());
                    let transaction = at.stack.transaction().assert(placed);
                    let commit = transaction.commit().publish().perform(&env);
                    let (done, rounds) = env.rounds(Order::Together, commit).await;
                    done?;
                    NOTE_ON.store(true, SeqCst);
                    println!(
                        "EACH commit layers={count} rule={rule} {round} noted={on}: {rounds:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// What a poll after a sync waits for with 40 layers, with and without the
/// watch, over a number of runs.
#[dialog_common::test]
async fn it_compares_the_trips_with_forty_layers_synced() -> Result<()> {
    use crate::repository::branch::WATCH_ON;
    use std::sync::atomic::Ordering::SeqCst;
    for on in [true, false] {
        let mut seen = std::collections::BTreeMap::new();
        for _ in 0..10 {
            WATCH_ON.store(on, SeqCst);
            *seen.entry(waits(40, None).await?).or_insert(0) += 1;
        }
        println!("EACH forty watch={on}: {seen:?}");
    }
    WATCH_ON.store(true, SeqCst);
    Ok(())
}

/// The first poll after a sync with 40 layers, by two replicas that hold the
/// same, one with the look at the layers' rules: 30 pairs.
#[dialog_common::test]
async fn it_compares_the_trips_in_pairs() -> Result<()> {
    use crate::repository::branch::WATCH_ON;
    use std::sync::atomic::Ordering::SeqCst;
    let mut seen = std::collections::BTreeMap::new();
    for run in 0..30u64 {
        let seed = Seed::new(1_739_500 + run);
        let _entropy = seed.entropy();
        let mut all = apart(&seed, volatile_peers(&seed, 3).await).await?;
        let (c, b, a) = (all.remove(2), all.remove(1), all.remove(0));
        let layers: Vec<Entity> = (0..40).map(layer).collect();
        let mut declared = Changes::new();
        for layer in &layers {
            LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
        }
        a.commit(declared).await?;
        a.stack.repoint(&a.operator).await?;
        write(&a, &layers, more()?).await?;
        write(&a, &[notes()], filler()?).await?;
        a.sync(Download::MinimalRanges).await?;
        let mut live = Vec::new();
        for (on, at) in [(true, &b), (false, &c)] {
            at.pull().await?;
            let mut subscription = at.stack.subscription(derived()?);
            WATCH_ON.store(on, SeqCst);
            subscription.poll(&at.operator).await?;
            live.push(subscription);
        }
        let mut facts = Changes::new();
        let of = format!("do:p{run}").parse()?;
        let is = Value::String("y".into());
        facts.associate("doc/filler".parse()?, of, is, Cardinality::One);
        write(&a, &layers, facts).await?;
        a.sync(Download::MinimalRanges).await?;
        let mut waited = Vec::new();
        for (index, (on, at)) in [(true, &b), (false, &c)].into_iter().enumerate() {
            at.sync(Download::MinimalRanges).await?;
            WATCH_ON.store(on, SeqCst);
            let env = Counting::new(at.operator.clone());
            let (polled, rounds) = env.rounds(Order::Together, live[index].poll(&env)).await;
            polled?;
            waited.push(rounds);
        }
        *seen
            .entry(format!("with {:?} without {:?}", waited[0], waited[1]))
            .or_insert(0) += 1;
    }
    WATCH_ON.store(true, SeqCst);
    println!("EACH pairs {seen:?}");
    Ok(())
}

/// Trial: the trips of a poll that finds a rule, as it is, with the layer's
/// new root named to it, and after a pull that brings the ranges held.
#[dialog_common::test]
async fn zz_tries_ways_to_save_the_trip() -> Result<()> {
    use crate::stack::durable::HINTED;
    for (count, facts, rules) in [(1usize, 1, 1usize), (10, 1, 1), (40, 1, 1), (10, 10, 1), (10, 10, 60), (10, 1, 10)] {
        for way in ["as it is", "named", "ranges held", "ranges held, synced once"] {
            let mut seen = Vec::new();
            for run in 0..2u64 {
                let seed = Seed::new(1_713_000 + count as u64 * 100 + run);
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
                for part in 1..facts {
                    let mut more = Changes::new();
                    for id in 0..600 {
                        let is = Value::String(format!("{part} {id} {}", "x".repeat(300)));
                        more.associate("mm/filler".parse()?, format!("mm:{part}-{id}").parse()?, is, Cardinality::One);
                    }
                    write(&a, &layers[..1], more).await?;
                }
                a.sync(Download::MinimalRanges).await?;
                b.pull().await?;
                if way == "ranges held, synced once" {
                    b.sync(Download::QueriedRanges).await?;
                }
                let mut live = b.stack.subscription(derived()?);
                live.poll(&b.operator).await?;
                // `rules` rules, each into its own layer where there are as
                // many, or all into the first, in one commit.
                let mut written = Changes::new();
                for at in 0..rules {
                    let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "boolean:", "in": "memory:notes" } } });
                    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
                    let rule: DeductiveRule = serde_json::from_value(serde_json::json!({
                        "deduce": concept(if at == 0 { "doc/r" } else { "doc/other" }),
                        "when": [{ "assert": concept(&format!("doc/base{at}")), "where": { "this": var("this"), "v": var("v") } }]
                    }))?;
                    rule.at(layers[if rules == count { at } else { 0 }].clone()).assert(&mut written);
                }
                let transaction = a.stack.transaction().assert(written);
                transaction.commit().publish().perform(&a.operator).await?;
                a.sync(Download::MinimalRanges).await?;
                let env = Counting::new(b.operator.clone());
                let download = match way {
                    "as it is" | "named" => Download::MinimalRanges,
                    _ => Download::QueriedRanges,
                };
                let pull = b.stack.primary().pull(download).perform(&env);
                let (pulled, pull) = env.rounds(Order::Together, pull).await;
                pulled?;
                if way == "named" {
                    let moved = layers[..if rules == count { rules } else { 1 }].iter();
                    *HINTED.lock() = moved.filter_map(|layer| Some(a.stack.pointed(layer)?.tree)).collect();
                }
                let before = live.recomputes();
                let env = Counting::new(b.operator.clone());
                let archive = b.stack.primary().archive();
                let both = async {
                    let hinted = crate::stack::durable::begin_hinted(&archive, crate::erased(&env));
                    futures_util::future::join(live.poll(&env), hinted).await.0
                };
                let (polled, poll) = env.rounds(Order::Together, both).await;
                HINTED.lock().clear();
                polled?;
                assert!(live.recomputes() > before, "the rule was found");
                seen.push(format!("pull {pull:?} poll {poll:?}"));
            }
            println!("WAY layers={count} facts={} rules={rules} {way}: {seen:?}", facts * 1200);
        }
    }
    Ok(())
}
