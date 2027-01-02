//! A fact written again unchanged, on replicas with a store each that meet
//! at one remote (#1384): in the primary and in a durable layer, held
//! against the model of `branch::rewritten_fact_tests`.

use super::*;
use crate::repository::branch::rewritten_fact_tests::{Draw, Seen};

/// How many facts a program writes in each area: enough that one is often
/// left alone between two syncs.
const FACTS: usize = 40;

/// The primary, and the layer `memory:notes`, by their place in [`WRITES`].
const PRIMARY: usize = 0;
const LAYER: usize = 1;

/// How a fact of each area is written: asserted or retracted, by its id.
const WRITES: [fn(&str, bool) -> Changes; 2] = [tag, noted];

/// `doc/tag` of `doc:<id>` as `tag <id>`, asserted or retracted in the
/// primary.
fn tag(id: &str, asserted: bool) -> Changes {
    if asserted {
        return tagged(id);
    }
    let mut changes = Changes::new();
    changes.dissociate(
        "doc/tag".parse().unwrap(),
        format!("doc:{id}").parse().unwrap(),
        Value::String(format!("tag {id}")),
    );
    changes
}

/// The ids of the facts that stand in `seen`, as the replicas read them.
fn standing(seen: &Seen) -> Vec<String> {
    let ids: BTreeSet<String> = seen.standing().iter().map(usize::to_string).collect();
    ids.into_iter().collect()
}

/// Two replicas and one remote. `a` writes a fact it holds again, `b` pulls
/// that beside more work of its own and pushes, and `a` pulls it back beside
/// more work of its own: the fact stands on both, in `area`.
async fn written_again<S: PeerSpace>(replicas: Vec<Apart<S>>, area: usize) -> Result<()> {
    let write = WRITES[area];
    let (a, b) = pair(replicas);
    // A layer that holds something, for the replicas to settle on.
    a.write("layer").await?;
    a.commit(write("kept", true)).await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    a.commit(write("kept", true)).await?;
    a.sync(Download::QueriedRanges).await?;
    let mut expected = [ids(&[]), ids(&["layer"])];
    expected[area].push("kept".to_string());
    for (replica, writes) in [(&b, 3), (&a, 6)] {
        for index in 0..writes {
            let id = format!("{}{index}", replica.name);
            replica.commit(write(&id, true)).await?;
            expected[area].push(id);
        }
        replica.sync(Download::QueriedRanges).await?;
        expected[area].sort();
        assert_eq!(
            [replica.tags().await?, replica.read().await?],
            expected,
            "{}, the primary and the layer",
            replica.name
        );
    }
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    for replica in &replicas {
        assert_eq!(replica.tags().await?, expected[PRIMARY], "{}", replica.name);
    }
    let failures = unsettled(&mut replicas, &expected[LAYER]).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Three replicas and one remote. `c` holds two writes of a fact, `a`
/// retracts the first, having seen no other, `b` retracts both, and one sync
/// brings `c` both retractions beside more work of its own: the fact is gone
/// from all three, in `area`.
async fn retracted_apart<S: PeerSpace>(mut replicas: Vec<Apart<S>>, area: usize) -> Result<()> {
    let write = WRITES[area];
    let [a, b, c] = &replicas[..] else {
        return Err(anyhow!("three replicas"));
    };
    a.write("layer").await?;
    a.commit(write("gone", true)).await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(write("gone", true)).await?;
    b.sync(Download::QueriedRanges).await?;
    c.sync(Download::QueriedRanges).await?;
    a.commit(write("gone", false)).await?;
    b.commit(write("gone", false)).await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let mut expected = [ids(&[]), ids(&["layer"])];
    for index in 0..8 {
        let id = format!("c{index}");
        c.commit(write(&id, true)).await?;
        expected[area].push(id);
    }
    expected[area].sort();
    c.sync(Download::QueriedRanges).await?;
    assert_eq!(
        [c.tags().await?, c.read().await?],
        expected,
        "the primary and the layer"
    );
    quiesce(&replicas).await?;
    for replica in &replicas {
        assert_eq!(replica.tags().await?, expected[PRIMARY], "{}", replica.name);
    }
    let failures = unsettled(&mut replicas, &expected[LAYER]).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// `length` steps drawn from `draw`: writes and retractions in the primary
/// and in the layer, and syncs, each replica held against what it has seen
/// after every sync and all of them equal once they quiesce.
async fn any_order<S: PeerSpace>(
    mut replicas: Vec<Apart<S>>,
    mut draw: Draw,
    length: usize,
) -> Result<()> {
    let mut writes = 0;
    let mut taken = Vec::new();
    // What each replica has seen of the primary and of the layer, and what
    // the remote has.
    let mut seen = vec![[Seen::default(), Seen::default()]; replicas.len()];
    let mut remote = [Seen::default(), Seen::default()];
    replicas[0].write("0").await?;
    seen[0][1].put(0, writes);
    for _ in 0..length {
        let at = draw.below(replicas.len());
        let area = draw.below(2);
        let replica = &replicas[at];
        let write = WRITES[area];
        match draw.below(10) {
            0..=4 => {
                replica.sync(Download::QueriedRanges).await?;
                taken.push(format!("{} syncs", replica.name));
                for area in 0..2 {
                    seen[at][area].see(&remote[area]);
                    remote[area].see(&seen[at][area]);
                }
                assert_eq!(
                    [replica.tags().await?, replica.read().await?],
                    [standing(&seen[at][0]), standing(&seen[at][1])],
                    "{}, the primary and the layer, after {taken:?}",
                    replica.name
                );
            }
            5 => {
                let fact = draw.below(FACTS);
                if seen[at][area].standing().contains(&fact) {
                    replica.commit(write(&fact.to_string(), false)).await?;
                    seen[at][area].retract(fact);
                    taken.push(format!("{} retracts {fact} of {area}", replica.name));
                }
            }
            _ => {
                // One commit or several, each of facts written before, so
                // a sync finds either side with more done than the other.
                for _ in 0..1 + draw.below(6) {
                    let fact = draw.below(FACTS);
                    replica.commit(write(&fact.to_string(), true)).await?;
                    writes += 1;
                    seen[at][area].put(fact, writes);
                    taken.push(format!("{} writes {fact} of {area}", replica.name));
                }
            }
        }
    }
    quiesce(&replicas).await?;
    for area in 0..2 {
        for replica in &seen {
            remote[area].see(&replica[area]);
        }
    }
    for replica in &replicas {
        assert_eq!(
            replica.tags().await?,
            standing(&remote[0]),
            "{} at rest, after {taken:?}",
            replica.name
        );
    }
    let failures = unsettled(&mut replicas, &standing(&remote[1])).await?;
    assert!(failures.is_empty(), "{taken:?}\n{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_fact_of_the_primary_written_again() -> Result<()> {
    let seed = Seed::new(1384);
    let _entropy = seed.entropy();
    written_again(apart(&seed, volatile_peers(&seed, 2).await).await?, PRIMARY).await
}

#[dialog_common::test]
async fn it_keeps_a_fact_of_a_layer_written_again() -> Result<()> {
    let seed = Seed::new(1385);
    let _entropy = seed.entropy();
    written_again(apart(&seed, volatile_peers(&seed, 2).await).await?, LAYER).await
}

#[dialog_common::test]
async fn it_keeps_a_fact_written_again_on_the_filesystem() -> Result<()> {
    for area in [PRIMARY, LAYER] {
        let seed = Seed::new(1386 + area as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 2, root.path()).await?;
        written_again(apart(&seed, peers).await?, area).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_retires_a_fact_of_the_primary_two_retractions_cover() -> Result<()> {
    let seed = Seed::new(1388);
    let _entropy = seed.entropy();
    retracted_apart(apart(&seed, volatile_peers(&seed, 3).await).await?, PRIMARY).await
}

#[dialog_common::test]
async fn it_retires_a_fact_of_a_layer_two_retractions_cover() -> Result<()> {
    let seed = Seed::new(1389);
    let _entropy = seed.entropy();
    retracted_apart(apart(&seed, volatile_peers(&seed, 3).await).await?, LAYER).await
}

#[dialog_common::test]
async fn it_retires_a_fact_two_retractions_cover_on_the_filesystem() -> Result<()> {
    for area in [PRIMARY, LAYER] {
        let seed = Seed::new(1390 + area as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let replicas = apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?;
        retracted_apart(replicas, area).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_holds_what_it_has_seen_after_any_syncs() -> Result<()> {
    // Five that lost a fact before, and some more.
    for value in [16, 23, 30, 177, 311].into_iter().chain(0..8) {
        let seed = Seed::new(13840 + value);
        let _entropy = seed.entropy();
        let replicas = apart(&seed, volatile_peers(&seed, 2 + value as usize % 3).await).await?;
        any_order(replicas, Draw(value), 60).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_holds_what_it_has_seen_after_any_syncs_on_the_filesystem() -> Result<()> {
    for value in 0..3 {
        let seed = Seed::new(13870 + value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 3, root.path()).await?;
        any_order(apart(&seed, peers).await?, Draw(100 + value), 30).await?;
    }
    Ok(())
}

/// The values `doc/label` of `doc:pair` holds in `area`, as `replica` reads
/// them.
async fn labels<S: PeerSpace>(replica: &Apart<S>, area: usize) -> Result<BTreeSet<String>> {
    let layer = match area {
        PRIMARY => dialog_corpus::MEMORY.parse()?,
        _ => notes(),
    };
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/label".parse::<Relation>()?))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(layer)));
    let claims: Vec<dialog_query::Claim> = replica
        .stack
        .query()
        .select(query)
        .perform(&replica.operator)
        .try_vec()
        .await?;
    let label = |claim: dialog_query::Claim| match claim.is {
        Value::String(label) => Some(label),
        _ => None,
    };
    Ok(claims.into_iter().filter_map(label).collect())
}

/// `a` writes two labels of one document in one commit, `b` takes them over,
/// and `a` retracts one while `b` works on: the other stands on both, in
/// `area` (#1419).
async fn one_of_two_retracted<S: PeerSpace>(replicas: Vec<Apart<S>>, area: usize) -> Result<()> {
    let (a, b) = pair(replicas);
    let change = |labels: &[&str], asserted: bool| -> Result<Changes> {
        let mut changes = Changes::new();
        for label in labels {
            let statement = AttributeStatement {
                the: QueryRelation::from("doc/label".parse::<Relation>()?),
                of: "doc:pair".parse()?,
                is: Value::String(label.to_string()),
                cardinality: Some(Cardinality::Many),
            };
            match (area, asserted) {
                (PRIMARY, true) => statement.assert(&mut changes),
                (PRIMARY, false) => statement.retract(&mut changes),
                (_, true) => statement.at(notes()).assert(&mut changes),
                (_, false) => statement.at(notes()).retract(&mut changes),
            }
        }
        Ok(changes)
    };
    a.write("layer").await?;
    a.commit(change(&["red", "blue"], true)?).await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    a.commit(change(&["red"], false)?).await?;
    for (replica, writes) in [(&a, 2), (&b, 4)] {
        for index in 0..writes {
            let id = format!("{}{index}", replica.name);
            replica.commit(WRITES[area](&id, true)).await?;
        }
        replica.sync(Download::QueriedRanges).await?;
    }
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    for replica in &replicas {
        assert_eq!(
            labels(replica, area).await?,
            BTreeSet::from(["blue".to_string()]),
            "{} in area {area}",
            replica.name
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_other_value_of_a_commit_in_the_primary_and_in_a_layer() -> Result<()> {
    for area in [PRIMARY, LAYER] {
        let seed = Seed::new(1419 + area as u64);
        let _entropy = seed.entropy();
        one_of_two_retracted(apart(&seed, volatile_peers(&seed, 2).await).await?, area).await?;
    }
    Ok(())
}
