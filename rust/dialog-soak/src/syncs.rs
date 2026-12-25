#![allow(deprecated)]
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};
use tokio::runtime::Builder;

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}
fn read(the: &str, is: &str) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" }, "where": { "of": variable("d"), "is": variable(is) } })
}
fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::One),
    })
}
fn unrelated(at: usize) -> Result<DeductiveRule> {
    let d: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{ "attribute": { "the": format!("other/r{at}"), "cardinality": "one" }, "of": variable("d"), "is": variable("rank") }],
        "when": [read(&format!("far/s{at}"), "rank")]
    }))?;
    Ok(d.compile()?)
}
fn note(at: usize, fill: &str) -> Value {
    Value::String(format!("{fill}{at:0>200}"))
}

/// One sync: of a plain branch (`layers` 0) or a stack; after one side
/// wrote `writes` notes or both did; on a replica that read and committed.
async fn run(
    notes: usize,
    layers: usize,
    rules: usize,
    writes: usize,
    both: bool,
    held: bool,
    ahead: bool,
) -> Result<Vec<(String, u64, u64, u64)>> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-syncs"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let names = (0..layers)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let place = |at: usize, statement: AttributeStatement| match names.is_empty() {
        true => statement.at("memory:none".parse().unwrap()),
        false => statement.at(names[at % names.len()].clone()),
    };
    if layers > 0 {
        site.branch
            .transact(async |mut declared| {
                for name in &names {
                    declared =
                        declared.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
                }
                Ok::<_, CommitError>(declared)
            })
            .perform(&site.operator)
            .await?;
    }
    macro_rules! put {
        ($t:expr, $at:expr, $the:expr, $doc:expr, $is:expr) => {{
            let s = fact($the, $doc, $is)?;
            if layers == 0 {
                $t = $t.assert(s)
            } else {
                $t = $t.assert(place($at, s))
            }
        }};
    }
    let theirs = site.branch.stack().perform(&site.operator).await?;
    let mut t = theirs.transaction();
    for at in 0..notes {
        let doc = format!("doc:{at:05}");
        t = t.assert(fact("doc/title", &doc, note(at, "t"))?);
        put!(t, at, "doc/note", &doc, note(at, "n"));
    }
    for at in 0..rules {
        let rule = unrelated(at)?;
        t = match at % (layers + 1) {
            0 => t.assert(rule),
            line => t.assert(rule.at(names[line - 1].clone())),
        };
    }
    t.commit().publish().perform(&site.operator).await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("pushed")?;
    site.unshaped = !ahead;
    simulation::lockstep(true);
    simulation::reset_tally();
    let mut phases = Vec::new();
    let (client, operator) = site.mount("syncs").await?;
    client
        .pull(match held {
            true => Download::Everything,
            false => Download::MinimalRanges,
        })
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    if held && layers > 0 {
        stack.sync(Download::Everything).perform(&operator).await?;
    }
    for round in 0..5usize {
        if both {
            let mut t = stack.transaction();
            for at in 0..writes {
                put!(
                    t,
                    at,
                    "doc/note",
                    &format!("doc:{:05}", (at * 97 + 11 + round * 701) % notes),
                    note(round, "mine")
                );
            }
            t.commit().publish().perform(&operator).await?;
        }
        site.branch
            .pull(Download::Everything)
            .perform(&site.operator)
            .await?;
        let theirs = site.branch.stack().perform(&site.operator).await?;
        if layers > 0 {
            theirs
                .sync(Download::Everything)
                .perform(&site.operator)
                .await?;
        }
        let mut t = theirs.transaction();
        for at in 0..writes {
            put!(
                t,
                at,
                "doc/note",
                &format!("doc:{:05}", (at * 89 + 503 + round * 911) % notes),
                note(round, "theirs")
            );
        }
        t.commit().publish().perform(&site.operator).await?;
        site.branch.push().perform(&site.operator).await?;
        if layers == 0 {
            measured(&format!("{round} pull"), &mut phases, async {
                client
                    .pull(Download::MinimalRanges)
                    .perform(&operator)
                    .await?;
                Ok(())
            })
            .await?;
            measured(&format!("{round} push"), &mut phases, async {
                client.push().perform(&operator).await?;
                Ok(())
            })
            .await?;
        } else {
            measured(&format!("{round} sync"), &mut phases, async {
                stack
                    .sync(Download::MinimalRanges)
                    .perform(&operator)
                    .await?;
                Ok(())
            })
            .await?;
        }
    }
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(phases
        .into_iter()
        .map(|p| {
            (
                p.name,
                p.round_trips.unwrap_or(0),
                p.traffic.requests,
                p.traffic.bytes,
            )
        })
        .collect())
}

#[test]
fn zz_syncs() -> Result<()> {
    for notes in [200, 500, 2000] {
        for ahead in [true] {
            for layers in [0, 1, 3] {
                for rules in [0, 300] {
                    for writes in [1, 20] {
                        for both in [false, true] {
                            for held in [false, true] {
                                let took = Builder::new_current_thread()
                                    .enable_all()
                                    .start_paused(true)
                                    .build()?
                                    .block_on(run(
                                        notes, layers, rules, writes, both, held, ahead,
                                    ))?;
                                for (name, trips, requests, bytes) in took {
                                    println!(
                                        "SYN {ahead}|{notes}-{layers}|{rules}|{writes}|{both}|{held}|{name}|{trips}|{requests}|{bytes}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
