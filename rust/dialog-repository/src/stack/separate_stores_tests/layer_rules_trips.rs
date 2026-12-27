//! What a poll waits for where facts arrived in layers it reads no fact in:
//! the primary's own walk, which says too that no rule of theirs changed.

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
