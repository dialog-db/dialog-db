//! What the first save of a replica that holds nothing waits for, where an
//! effect retracts a relation that a rule concludes as well.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::rule::{DeductiveRuleDescriptor, InduceDescriptor};
use dialog_query::{AttributeStatement, Cardinality, Relation};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};
use tokio::runtime::Builder;

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

const THINGS: usize = 3000;

fn thing(at: usize) -> String {
    format!("node:{:0>40}", (at * 7919) % 100_003)
}

fn fact(the: &str, of: usize, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: thing(of).parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

fn link(the: &str, of: usize, to: usize) -> Result<AttributeStatement> {
    fact(the, of, Value::Entity(thing(to % THINGS).parse()?))
}

fn read(the: &str, of: &str, is: &str, layer: Option<&str>) -> Json {
    let mut read = json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": { "?": { "name": of } }, "is": { "?": { "name": is } } }
    });
    if let Some(layer) = layer {
        read["where"]["in"] = json!({ "entity:": layer });
    }
    read
}

/// The round trips and requests of saving one link on a cold replica of a
/// stack, `apart` percent of whose facts are in a second layer.
async fn save(apart: usize) -> Result<(u64, u64)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let site = Site::seed(&Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-save-beside-rules"),
        seed: DEFAULT_SEED,
    })
    .await?;
    let far: Entity = "memory:far".parse()?;
    let main = Some("memory:");
    let concludes = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
        "deduce": { "with": { "to": { "the": "g/pal", "as": "entity:", "cardinality": "many" } } },
        "when": [
            read("g/link1", "this", "to", main),
            read("g/text", "to", "t", main),
        ]
    }))?
    .compile()?;
    let retracts = serde_json::from_value::<InduceDescriptor>(json!({
        "when": [
            read("g/link0", "this", "to", main),
            read("g/link0", "to", "next", None),
            read("g/pal", "this", "to", None),
        ],
        "induce": { "retract": [{
            "attribute": { "the": "g/pal", "as": "entity:", "cardinality": "many" },
            "of": { "?": { "name": "this" } },
            "is": { "?": { "name": "to" } }
        }] }
    }))?
    .compile()?;
    site.branch
        .transact(async |to| {
            let layer = LayerDeclaration::new(far.clone(), LayerType::Branch);
            Ok::<_, CommitError>(to.assert(layer).assert(&concludes).assert(&retracts))
        })
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    let mut to = stack.transaction();
    for at in 0..THINGS {
        let mut facts = vec![
            fact("g/text", at, Value::String(format!("{at:0>200}")))?,
            fact("g/kind", at, Value::String(format!("kind{}", at % 5)))?,
            link("g/link0", at, at * 31 + 7)?,
            link("g/link1", at, at * 37 + 11)?,
        ];
        if at % 4 == 0 {
            facts.push(link("g/pal", at, at * 41 + 13)?);
        }
        for (nth, fact) in facts.into_iter().enumerate() {
            to = match (at * 53 + nth * 17) % 100 < apart {
                true => to.assert(fact.at(far.clone())),
                false => to.assert(fact),
            };
        }
    }
    to.commit().publish().perform(&site.operator).await?;
    let pushed = site.branch.push().perform(&site.operator).await?;
    pushed.context("the facts are pushed")?;

    simulation::lockstep(true);
    let (client, operator) = site.mount_ahead("save-beside-rules").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let mut phases = Vec::new();
    measured("save", &mut phases, async {
        let to = stack.transaction().assert(link("g/link0", 1234, 99)?);
        to.commit().publish().perform(&operator).await?;
        Ok(())
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let phase = phases.pop().context("measured")?;
    Ok((
        phase.round_trips.context("counted")?,
        phase.traffic.requests,
    ))
}

/// The effect's body begins with the link that was written. That few facts are
/// stored of the relation it retracts says nothing: a rule derives more of it,
/// and what that rule reads would be read first. It took 81 requests.
#[test]
fn it_begins_with_no_derived_relation_for_the_few_facts_stored_of_it() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    // Counted with no room on top. How many round trips a layout takes follows
    // the names of its rules: over 24 sets of names, 6.3 on average.
    let before = [(0, (6, 8)), (2, (6, 10)), (20, (7, 14)), (60, (5, 10))];
    for (apart, (most_trips, most_requests)) in before {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?;
        let (trips, requests) = runtime.block_on(save(apart))?;
        assert!(
            trips <= most_trips && requests <= most_requests,
            "{apart}% in the second layer: {trips} trips and {requests} requests, \
             where {most_trips} and {most_requests} do"
        );
    }
    Ok(())
}
