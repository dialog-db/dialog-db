//! A replica that holds no effect looks nothing up for what a sync brings
//! in, since nothing could fire on it. Whether one is held is asked of what
//! the sync brought as well: the first effect a replica ever holds, written
//! by a peer, fires on the facts that arrive in the same sync.

use super::*;

/// The session layer the effect here writes into.
const TAB: &str = "session:tab";

/// What the effect answers to, written into the layer it says.
const SENT: &str = "post/sent";

/// What the effect writes, into [`TAB`].
const SEEN: &str = "post/seen";

/// `post/seen` of an entity is `post/sent` of it in `layer`, in the session.
fn seeing(layer: &str) -> Result<InductiveRule> {
    let it = serde_json::json!({ "?": { "name": "it" } });
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "it": {
            "the": SEEN, "as": "Entity", "cardinality": "many", "in": TAB
        } } },
        "when": [{
            "assert": { "with": { "it": { "the": SENT, "as": "Entity", "in": layer } } },
            "where": { "this": { "?": { "name": "this" } }, "it": it }
        }]
    }))?)
}

/// `post/sent` of one entity, in `layer`.
fn sent(layer: &Entity) -> Result<Changes> {
    let mut changes = Changes::new();
    AttributeStatement {
        the: QueryRelation::from(SENT.parse::<Relation>()?),
        of: "post:one".parse()?,
        is: Value::Entity("post:two".parse()?),
        cardinality: Some(Cardinality::Many),
    }
    .at(layer.clone())
    .assert(&mut changes);
    Ok(changes)
}

/// How many claims of [`SEEN`] the session of `a` holds.
async fn seen<S: PeerSpace>(a: &Apart<S>) -> Result<usize> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(SEEN.parse::<Relation>()?))
            .of(Term::<Entity>::var("e"))
            .is(Term::<Entity>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(TAB.parse()?)));
    let found: Vec<dialog_query::Claim> = a
        .stack
        .query()
        .select(query)
        .perform(&a.operator)
        .try_vec()
        .await?;
    Ok(found.len())
}

/// How the peer writes its first effect and the fact beside it.
#[derive(Debug, Clone, Copy)]
enum Written {
    Together,
    EffectFirst,
    FactFirst,
}

/// `b` writes the first effect either replica holds, into `effect`, and a
/// fact it watches, into `fact`, and syncs once. The one sync of `a` that
/// brings both fires it. `apart` has `a` write into the layer meanwhile, so
/// the sync merges the layer too.
async fn fires<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    effect: &Entity,
    fact: &Entity,
    written: Written,
    apart: bool,
) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;

    let mut rule = Changes::new();
    seeing(fact.as_str())?.at(effect.clone()).assert(&mut rule);
    let fact_written = sent(fact)?;
    match written {
        Written::Together => {
            b.stack
                .transaction()
                .assert(rule)
                .assert(fact_written)
                .commit()
                .publish()
                .perform(&b.operator)
                .await?;
        }
        Written::EffectFirst => {
            b.commit(rule).await?;
            b.commit(fact_written).await?;
        }
        Written::FactFirst => {
            b.commit(fact_written).await?;
            b.commit(rule).await?;
        }
    }
    b.sync(Download::QueriedRanges).await?;
    if apart {
        a.write("a2").await?;
    }
    assert_eq!(seen(&a).await?, 0);
    a.sync(Download::QueriedRanges).await?;
    assert_eq!(
        seen(&a).await?,
        1,
        "the effect in {effect}, the fact in {fact}, {written:?}, apart: {apart}"
    );
    Ok(())
}

/// Every way of [`fires`].
fn ways() -> impl Iterator<Item = (Entity, Entity, Written, bool)> {
    let memory: Entity = "memory:".parse().unwrap();
    let layers = [memory, notes()];
    let written = [Written::Together, Written::EffectFirst, Written::FactFirst];
    layers.clone().into_iter().flat_map(move |effect| {
        layers.clone().into_iter().flat_map(move |fact| {
            let effect = effect.clone();
            written.into_iter().flat_map(move |written| {
                [false, true].map(|apart| (effect.clone(), fact.clone(), written, apart))
            })
        })
    })
}

#[dialog_common::test]
async fn it_fires_a_peers_first_effect_on_what_arrives_beside_it() -> Result<()> {
    for (at, (effect, fact, written, meanwhile)) in ways().enumerate() {
        let seed = Seed::new(3200 + at as u64);
        let _entropy = seed.entropy();
        let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
        fires(replicas, &effect, &fact, written, meanwhile).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_fires_a_peers_first_effect_on_what_arrives_beside_it_on_the_filesystem() -> Result<()> {
    for (at, (effect, fact, written, meanwhile)) in ways().enumerate() {
        let seed = Seed::new(3240 + at as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let replicas = apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?;
        fires(replicas, &effect, &fact, written, meanwhile).await?;
    }
    Ok(())
}
