#![allow(deprecated)]
use std::time::Duration;
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{DeductiveRule, Premise, Proposition};
use dialog_remote_fs::simulation::{self, NetworkShape};
use dialog_repository::Download;
use serde_json::{Value as Json, json};
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn rule(the: &str, key: Option<&str>) -> Result<DeductiveRule> {
    let mut write = json!({
        "attribute": { "the": the, "cardinality": "one" }, "of": var("p"), "is": var("t")
    });
    if let Some(key) = key {
        write["attribute"]["the"] = json!({ "domain": the, "keyed": "dictionary" });
        write["key"] = json!({ "text:": key });
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [write],
        "when": [{ "assert": { "the": { "symbol:": "bug/rank" }, "cardinality": "one" },
                   "where": { "of": var("p"), "is": var("t") } }]
    }))?;
    Ok(descriptor.compile()?)
}
fn read(the: &str, one: bool, joined: bool) -> Result<PremiseQuery> {
    let subject = if one { json!({ "entity:": "bug:0" }) } else { var("p") };
    let mut premises = vec![json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": subject, "is": var("value") } })];
    if joined {
        premises.push(json!({ "assert": { "the": { "symbol:": "bug/status" }, "cardinality": "one" },
            "where": { "of": var("p"), "is": { "text:": "open" } } }));
    }
    let premises = premises.into_iter()
        .map(|p| Ok(Premise::Assert(serde_json::from_value::<Proposition>(p)?)))
        .collect::<Result<Vec<_>>>()?;
    Ok(if one { PremiseQuery::new(premises, ["value"])? } else { PremiseQuery::new(premises, ["p", "value"])?.this("p")? })
}
#[tokio::test(start_paused = true)]
async fn it_counts() -> Result<()> {
    for (shape, elsewhere, within) in [("one", 0usize, 1usize), ("many", 1000, 1), ("wide", 0, 1000)] {
        for ahead in [false, true] {
            for layout in 0..4 {
                let l = format!("l{layout}");
                let scenario = Scenario {
                    kind: Kind::Join, entities: 1000, commits: 4, members: 5,
                    network: ahead.then_some(NetworkShape {
                        latency: Duration::from_micros(400), auth_latency: Duration::from_micros(400),
                        bandwidth: Some(125_000_000), connections: None }),
                    network_label: "keys".into(),
                    vault_dir: std::env::temp_dir().join(format!("dialog-soak-keys-{}", std::process::id())),
                    seed: DEFAULT_SEED,
                };
                let _entropy = entropy::seed(scenario.seed);
                let site = Site::seed(&scenario).await?;
                let mut tx = site.branch.transaction();
                for n in 0..elsewhere { tx = tx.assert(rule(&format!("u{layout}n{n}/x"), None)?); }
                for n in 0..within { tx = tx.assert(rule(&format!("{l}/r{n}"), None)?); }
                tx = tx.assert(rule(&l, Some("entry"))?);
                tx = tx.assert(rule(&format!("{l}only/alone"), None)?);
                tx.commit().publish().perform(&site.operator).await?;
                site.branch.push().perform(&site.operator).await?.context("pushed")?;
                simulation::configure(scenario.network);
                simulation::lockstep(!ahead);
                simulation::reset_tally();
                let mut phases = Vec::new();
                for (case, the) in [
                    ("stored", "bug/title".to_string()),
                    ("own", format!("{l}/r{}", within / 2)),
                    ("own-alone", format!("{l}only/alone")),
                    ("entry", format!("{l}/entry")),
                    ("absent", format!("{l}/zz")),
                ] {
                    for (asked, one, joined) in [("every", false, false), ("subject", true, false), ("joined", false, true)] {
                        let name = format!("{case}-{asked}");
                        let (client, operator) = site.mount(&name).await?;
                        client.pull(Download::MinimalRanges).perform(&operator).await?;
                        let query = read(&the, one, joined)?;
                        let rows = measured(&name, &mut phases, async {
                            Ok(client.query().select(query).perform(&operator).try_vec().await?.len())
                        }).await?;
                        println!("ROWS {shape} {ahead} {layout} {name} {rows}");
                    }
                }
                simulation::configure(None);
                simulation::lockstep(false);
                let _ = std::fs::remove_dir_all(&site.run_dir);
                for phase in phases {
                    println!("KEYS {shape} {ahead} {layout} {} {} {}", phase.name, phase.round_trips.context("trips")?, phase.traffic.requests);
                }
            }
        }
    }
    Ok(())
}
