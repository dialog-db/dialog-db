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
