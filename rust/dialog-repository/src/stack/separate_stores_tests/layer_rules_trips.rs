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

/// After facts of the primary alone, which name no other revision of a layer,
/// the poll waits for its own walk and for nothing of the layers, held whole
/// or not. That their pointers name the trees they did is left to the look,
/// which reads them in blocks the poll has read, and none of a layer.
#[dialog_common::test]
async fn it_leaves_where_the_layers_stand_to_the_look() -> Result<()> {
    for count in [1, 2, 12, 40] {
        for pulled in [Download::Everything, Download::MinimalRanges] {
            let label = format!("{count} layers, {pulled:?}");
            let seed = Seed::new(1_739_200 + count as u64);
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
            a.commit(more()?).await?;
            a.sync(Download::MinimalRanges).await?;
            let pull = b.stack.primary().pull(pulled);
            pull.perform(&b.operator).await?;

            let env = Counting::new(b.operator.clone());
            let evaluated = subscription.recomputes();
            let (polled, poll) = env.rounds(Order::Together, subscription.poll(&env)).await;
            polled?;
            let env = Counting::new(b.operator.clone());
            let (found, look) = env.rounds(Order::Together, subscription.check(&env)).await;
            assert!(!found?, "{label}");
            assert_eq!(subscription.recomputes(), evaluated, "{label}");
            // The block of the primary that its own walk reads.
            let walked: &[usize] = match pulled {
                Download::Everything => &[],
                _ => &[1],
            };
            assert_eq!(poll, walked, "{label}: the poll");
            assert!(look.is_empty(), "{label}: the look after it: {look:?}");
        }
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

/// Where facts arrived in the primary alone, the poll waits for no more than
/// its own walk, and the look after it for no layer: it reads where they
/// stand, in a block of the primary, if the poll did not.
#[dialog_common::test]
async fn it_looks_where_the_layers_stand_and_into_none() -> Result<()> {
    for count in [1, 2, 12, 40] {
        for synced in [false, true] {
            let seed = Seed::new(1_326_100 + count as u64);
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
            a.commit(filler()?).await?;
            a.sync(Download::MinimalRanges).await?;
            b.pull().await?;
            let mut live = b.stack.subscription(derived()?);
            live.poll(&b.operator).await?;
            for round in 0..3 {
                let mut facts = Changes::new();
                let of = format!("do:z{round}").parse()?;
                let is = Value::String("z".into());
                facts.associate("doc/filler".parse()?, of, is, Cardinality::One);
                a.commit(facts).await?;
                a.sync(Download::MinimalRanges).await?;
                if synced {
                    b.sync(Download::MinimalRanges).await?;
                } else {
                    let pull = b.stack.primary().pull(Download::MinimalRanges);
                    pull.perform(&b.operator).await?;
                }
                let env = Counting::new(b.operator.clone());
                let (polled, poll) = env.rounds(Order::Together, live.poll(&env)).await;
                polled?;
                let env = Counting::new(b.operator.clone());
                let (misled, look) = env.rounds(Order::Together, live.check(&env)).await;
                assert!(!misled?);
                println!("EACH {count} synced {synced} {round}: poll {poll:?} look {look:?}");
            }
        }
    }
    Ok(())
}
