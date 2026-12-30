//! What the first save of a replica that holds nothing waits for, where an
//! effect retracts a relation that a rule concludes as well.
//!
//! Put this in `rust/dialog-soak/src/` as `save_beside_rules_tests.rs`, with
//! `#[cfg(test)] mod save_beside_rules_tests;` in `lib.rs`, and run
//! `RUST_MIN_STACK=67108864 cargo test -p dialog-soak --lib save_beside_rules -- --nocapture`.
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
async fn save(apart: usize, shape: &str) -> Result<(u64, u64)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let site = Site::seed(&Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-shapes"),
        seed: DEFAULT_SEED,
    })
    .await?;
    let far: Entity = "memory:far".parse()?;
    let main = Some("memory:");
    let concludes = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
        "deduce": { "with": { "to": match shape {
            "far" => json!({ "the": "g/pal", "as": "entity:", "cardinality": "many", "in": "memory:far" }),
            _ => json!({ "the": "g/pal", "as": "entity:", "cardinality": "many" }),
        } } },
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
            match shape {
                "concept" => json!({
                    "assert": { "with": { "pal": { "the": "g/pal", "as": "entity:", "cardinality": "many" } } },
                    "where": { "this": { "?": { "name": "this" } }, "pal": { "?": { "name": "to" } } }
                }),
                _ => read("g/pal", "this", "to", None),
            },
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
            let to = to.assert(layer).assert(&retracts);
            Ok::<_, CommitError>(match shape {
                "pulled" | "staged" | "none" => to,
                _ => to.assert(&concludes),
            })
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
    client.pull(Download::MinimalRanges).perform(&operator).await?;
    let stack = client.stack().perform(&operator).await?;
    if shape == "pulled" {
        // The rule comes after the replica has read the relation.
        simulation::lockstep(false);
        site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(&concludes))).perform(&site.operator).await?;
        site.branch.push().perform(&site.operator).await?;
        simulation::lockstep(true);
        client.pull(Download::MinimalRanges).perform(&operator).await?;
    }
    let mut phases = Vec::new();
    measured("save", &mut phases, async {
        let mut to = stack.transaction().assert(link("g/link0", 1234, 99)?);
        if shape == "staged" { to = to.assert(&concludes) }
        to.commit().publish().perform(&operator).await?;
        Ok(())
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let phase = phases.pop().context("measured")?;
    Ok((phase.round_trips.context("counted")?, phase.traffic.requests))
}

#[test]
fn zz_shapes() -> Result<()> {
    for shape in ["plain", "none", "pulled", "staged", "far", "concept"] {
        for apart in [0, 20] {
            let runtime = Builder::new_current_thread().enable_all().start_paused(true).build()?;
            match runtime.block_on(save(apart, shape)) {
                Ok((trips, requests)) => println!("SHAPE {shape} {apart}%: {trips}/{requests}"),
                Err(error) => println!("SHAPE {shape} {apart}%: {:.300}", format!("{error:#}")),
            }
        }
    }
    Ok(())
}
