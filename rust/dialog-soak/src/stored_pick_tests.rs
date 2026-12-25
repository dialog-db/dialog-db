//! What a premise that picks costs a cold replica where a rule concludes
//! into the relation it picks of: every stored value is ranked (#1487), at
//! the round trips of the plain read of them.

// One writer commits here, so no commit loses its branch's race.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Relation as CorpusRelation, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality, Premise, Proposition, Relation};
use dialog_remote_fs::simulation;
use dialog_repository::Download;
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn fact(the: &str, of: &str, is: String) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is: Value::String(is),
        cardinality: Some(Cardinality::Many),
    })
}

/// Entities, each of eight values stored under `k/r` and one a rule
/// derives there; what the read of `k/r` costs a fresh client, picking the
/// greatest or reading each, of every entity or of one.
async fn read_cold(
    entities: usize,
    pick: bool,
    one: bool,
    ahead: bool,
) -> Result<(Vec<PremiseRow>, PhaseReport)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-stored-pick"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let read = json!({ "assert": { "the": { "symbol:": "c/n" }, "cardinality": "many" },
                       "where": { "of": var("e"), "is": var("v") } });
    let rule = serde_json::from_value::<DeduceDescriptor>(json!({
        "deduce": [{ "attribute": { "the": "k/r", "cardinality": "many" },
                     "of": var("e"), "is": var("v") }],
        "when": [read]
    }))?
    .compile()?;
    let mut transaction = site.branch.transaction().assert(&rule);
    for at in 0..entities {
        let entity = format!("item:{at:05}");
        transaction = transaction.assert(fact("c/n", &entity, format!("5{at:y>200}"))?);
        for value in [3, 0, 9, 1, 7, 2, 8, 4] {
            transaction = transaction.assert(fact("k/r", &entity, format!("{value}{at:x>200}"))?);
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("the values are pushed")?;

    let mut read = json!({ "assert": { "the": { "symbol:": "k/r" }, "cardinality": "many" },
                           "where": { "of": var("e"), "is": var("v") } });
    if pick {
        read["assert"]["cardinality"] = json!("one");
        read["assert"]["pick"] = json!({ "aggregate": "max", "listed": [] });
    }
    if one {
        read["where"]["of"] = json!({ "entity:": "item:00001" });
    }
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(read)?);
    let names: &[&str] = if one { &["v"] } else { &["e", "v"] };
    let query = PremiseQuery::new(vec![premise], names.iter().copied())?;

    site.unshaped = !ahead;
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount("stored-pick").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let mut phases = Vec::new();
    let rows: Result<Vec<PremiseRow>> = measured("read", &mut phases, async {
        Ok(client
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?)
    })
    .await;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let phase = phases.pop();
    Ok((rows?, phase.context("the read is measured")?))
}

fn cost(entities: usize, pick: bool, one: bool, ahead: bool) -> Result<(usize, u64, u64)> {
    let (rows, phase) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?
        .block_on(read_cold(entities, pick, one, ahead))?;
    if pick {
        for row in &rows {
            assert!(format!("{:?}", row.get("v")).contains("\"9"), "{row:?}");
        }
    }
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((rows.len(), trips, phase.traffic.requests))
}

/// One test, since the requests are counted for the whole process.
#[test]
fn it_ranks_every_stored_value_for_the_trips_of_the_plain_read() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    for entities in [20, 400] {
        for one in [false, true] {
            for ahead in [false, true] {
                let (picked, trips, requests) = cost(entities, true, one, ahead)?;
                let (every, plain, asked) = cost(entities, false, one, ahead)?;
                println!(
                    "COST {entities} one={one} ahead={ahead}: pick {trips} trips {requests} \
                     requests, plain {plain} trips {asked} requests"
                );
                let entities = if one { 1 } else { entities };
                assert_eq!((picked, every), (entities, 9 * entities));
                assert!(trips <= plain, "{trips} trips, {plain} of the plain read");
                assert!(requests <= asked, "{requests} requests, {asked} of it");
            }
        }
    }
    Ok(())
}
