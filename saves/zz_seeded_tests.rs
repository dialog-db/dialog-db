//! What the first save of a cold replica waits for, where it fires an effect
//! through a concept: such a save plans the body with the row it wrote.
//!
//! Put this in `rust/dialog-soak/src/` as `zz_seeded_tests.rs`, with
//! `#[cfg(test)] mod zz_seeded_tests;` in `lib.rs`, and run
//! `RUST_MIN_STACK=67108864 ZZ_FIRST=1 ZZ_COUNT=40 cargo test -p dialog-soak --lib zz_seeded -- --nocapture`.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::rule::{InduceDescriptor, InductiveRule};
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

/// A random effect whose first condition is a concept, so that a save fires it
/// with the row it wrote: the other reads find by value, or follow one another.
fn effect(seed: u64) -> Result<InductiveRule> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut dice = |sides: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 20) as usize % sides
    };
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut when = vec![json!({
        "assert": { "with": { "link": { "the": "g/due", "as": "entity:", "cardinality": "many" } } },
        "where": { "this": var("this"), "link": var("to") }
    })];
    let mut names = vec!["this".to_string(), "to".to_string()];
    let mut apart = false;
    for at in 0..2 + dice(3) {
        let new = format!("v{at}");
        let held = names[dice(names.len())].clone();
        let the = ["g/link0", "g/link1", "g/pal"][dice(3)];
        let pick = match dice(5) {
            2 if apart => 3,
            pick => pick,
        };
        apart |= pick == 2;
        let (the, of, is) = match pick {
            0 | 1 => (the, var(&new), var(&held)),
            2 => ("g/kind", var(&new), json!(format!("kind{}", dice(5)))),
            3 => ("g/kind", var(&held), json!(format!("kind{}", dice(5)))),
            _ => (the, var(&held), var(&new)),
        };
        names.push(new);
        let mut read = json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": of, "is": is } });
        match dice(4) {
            0 => {}
            1 => read["where"]["in"] = json!({ "entity:": "memory:far" }),
            _ => read["where"]["in"] = json!({ "entity:": "memory:" }),
        }
        when.push(read);
    }
    let ends = json!({ "assert": { "the": { "symbol:": "g/seen" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("to") } });
    let read: InduceDescriptor = serde_json::from_value(json!({
        "when": when, "unless": [ends],
        "induce": { "assert": [{ "attribute": { "the": "g/seen", "as": "entity:", "cardinality": "many" }, "of": var("this"), "is": var("to") }] }
    }))?;
    if std::env::var_os("ZZ_SHOW").is_some() {
        println!("EFFECT {}", serde_json::to_string(&read)?);
    }
    Ok(read.compile()?)
}

/// The round trips and requests of saving one link on a cold replica of a
/// stack, `apart` percent of whose facts are in a second layer.
async fn save(apart: usize, seed: u64) -> Result<(u64, u64)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let site = Site::seed(&Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-seeded"),
        seed: DEFAULT_SEED,
    })
    .await?;
    let far: Entity = "memory:far".parse()?;
    let main = Some("memory:");
    let retracts = effect(seed)?;
    site.branch
        .transact(async |to| {
            let layer = LayerDeclaration::new(far.clone(), LayerType::Branch);
            let to = to.assert(layer);
            Ok::<_, CommitError>(to)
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
        // Few, as an effect runs for all there are when it is stored.
        if at % 1000 == 1 {
            facts.push(link("g/due", at, at * 43 + 17)?);
        }
        for (nth, fact) in facts.into_iter().enumerate() {
            to = match (at * 53 + nth * 17) % 100 < apart {
                true => to.assert(fact.at(far.clone())),
                false => to.assert(fact),
            };
        }
    }
    to.commit().publish().perform(&site.operator).await?;
    // Held after the facts, which it would fire for otherwise.
    site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(&retracts))).perform(&site.operator).await?;
    let pushed = site.branch.push().perform(&site.operator).await?;
    pushed.context("the facts are pushed")?;

    simulation::lockstep(true);
    let (client, operator) = site.mount_ahead("save-beside-rules").await?;
    client.pull(Download::MinimalRanges).perform(&operator).await?;
    let stack = client.stack().perform(&operator).await?;
    let mut phases = Vec::new();
    measured("save", &mut phases, async {
        let to = stack.transaction().assert(link("g/due", 1234, 99)?);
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
fn zz_seeded() -> Result<()> {
    let of = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let (first, count) = (of("ZZ_FIRST", 1), of("ZZ_COUNT", 40));
    for seed in first..first + count {
        for apart in [0, 20] {
            let runtime = Builder::new_current_thread().enable_all().start_paused(true).build()?;
            match runtime.block_on(save(apart, seed)) {
                Ok((trips, requests)) => println!("SEED {seed} {apart} {trips} {requests}"),
                Err(error) => println!("SEED {seed} {apart} refused {:.120}", format!("{error:#}").replace('\n', " ")),
            }
        }
    }
    Ok(())
}
