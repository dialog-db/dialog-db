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

async fn run(
    layers: usize,
    rules: usize,
    ahead: bool,
    cold_commit: bool,
) -> Result<Vec<(String, u64, u64, u64)>> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-ops"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let names = (0..layers)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    site.branch
        .transact(async |mut declared| {
            for name in &names {
                declared = declared.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
            }
            Ok::<_, CommitError>(declared)
        })
        .perform(&site.operator)
        .await?;
    let theirs = site.branch.stack().perform(&site.operator).await?;
    let mut t = theirs.transaction();
    for at in 0..2000 {
        let doc = format!("doc:{at:05}");
        t = t
            .assert(fact("doc/title", &doc, note(at, "t"))?)
            .assert(fact("doc/note", &doc, note(at, "n"))?.at(names[at % layers].clone()));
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
    let (client, operator) = site.mount("ops").await?;
    measured("pull", &mut phases, async {
        client
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    })
    .await?;
    let stack;
    if cold_commit {
        stack = client.stack().perform(&operator).await?;
    } else {
        let mut asked = read("doc/note", "n");
        asked["where"]["of"] = json!("doc:00007");
        asked["where"]["in"] = variable("l");
        let query = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                asked,
            )?)],
            ["n", "l"],
        )?;
        stack = measured("open and read one note", &mut phases, async {
            let stack = client.stack().perform(&operator).await?;
            let rows = stack
                .query()
                .select(query)
                .perform(&operator)
                .try_vec()
                .await?
                .len();
            assert_eq!(rows, 1);
            Ok(stack)
        })
        .await?;
    }
    measured(
        if cold_commit {
            "first commit"
        } else {
            "commit"
        },
        &mut phases,
        async {
            stack
                .transaction()
                .assert(fact("doc/note", "doc:00011", note(1, "mine"))?.at(names[0].clone()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            Ok(())
        },
    )
    .await?;
    measured("push", &mut phases, async {
        client.push().perform(&operator).await?;
        Ok(())
    })
    .await?;
    // Another writes, and this one pulls it.
    site.branch
        .pull(Download::Everything)
        .perform(&site.operator)
        .await?;
    let theirs = site.branch.stack().perform(&site.operator).await?;
    theirs
        .transaction()
        .assert(fact("doc/note", "doc:00500", note(2, "theirs"))?.at(names[0].clone()))
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch.push().perform(&site.operator).await?;
    measured("sync of another's", &mut phases, async {
        stack
            .sync(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    })
    .await?;
    stack
        .transaction()
        .assert(fact("doc/note", "doc:00012", note(3, "mine"))?.at(names[0].clone()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    theirs
        .transaction()
        .assert(fact("doc/note", "doc:00501", note(4, "theirs"))?.at(names[0].clone()))
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch.push().perform(&site.operator).await?;
    measured("sync where both wrote", &mut phases, async {
        stack
            .sync(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    })
    .await?;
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
fn zz_ops() -> Result<()> {
    for ahead in [false, true] {
        for layers in [1, 3, 10] {
            for rules in [0, 10, 300] {
                for cold in [false, true] {
                    let took = Builder::new_current_thread()
                        .enable_all()
                        .start_paused(true)
                        .build()?
                        .block_on(run(layers, rules, ahead, cold))?;
                    for (name, trips, requests, bytes) in took {
                        println!(
                            "OPS {ahead}|{layers}|{rules}|{cold}|{name}|{trips}|{requests}|{bytes}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
