//! Counts the round trips, by dependence, of a cold replica's first read or
//! commit beside 0, 1,000 and 3,000 rules it has nothing to do with, on
//! demand and with fetch-ahead, in four orders of answers
//! ([`crate::helpers::gate`]).
//!
//! The rules are in domains of their own (`far`) or in the domain read and
//! written (`near`); `facts` holds six plain facts for each rule instead, the
//! control for what a larger tree costs by itself. `commit` publishes, `stage`
//! stops before the branch's head moves. A row is the distinct blocks fetched
//! and the rounds they took, and how many of the four orders gave it.
//!
//! Not a check: it asserts nothing, prints, and is ignored. Native only.
//! The gate's state is the process's, so run one count at a time:
//!
//! `cargo test -p dialog-repository --lib trips_beside_rules -- --ignored --nocapture --test-threads=1`
//!
//! `ONLY=<text>` counts only the cases whose name holds the text.
use crate::helpers::{Counting, connect, gate};
use crate::{Download, RepositoryExt as _, SiteAddress};
use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, FetchBudget, Instruction, Speculation, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Statement as _};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::env;

fn var(n: &str) -> Json {
    json!({ "?": { "name": n } })
}
fn direct(the: Json) -> Json {
    json!({ "assert": { "the": the, "cardinality": "many" }, "where": { "of": var("this"), "is": var("v") } })
}
fn sym(s: &str) -> Json {
    json!({ "symbol:": s })
}
/// Reads (by their own field) or commits of a cold replica beside `rules` unrelated rules, in a domain apart or the read's own.
async fn cost(what: &str, rules: usize, beside: &str, ahead: bool, order: u64) -> Result<String> {
    let (held, filler) = (12, 1500);
    let seed = Seed::new(1313);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let up = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    up.set_upstream(served).perform(&operator).await?;
    let fact = |the: &str, of: String, is: Value| -> Result<Instruction> {
        Ok(Instruction::Assert(
            Fact {
                the: the.parse()?,
                of: of.parse()?,
                is,
            },
            Cardinality::Many,
        ))
    };
    let mut all = Vec::new();
    for i in 0..held {
        let e = format!("id:{:04}", i * 7);
        for (n, r) in ["x/n", "x/m", "x/s"].iter().enumerate() {
            all.push(fact(r, e.clone(), Value::UnsignedInt((i % 5 + n) as u128))?);
        }
    }
    for i in 0..filler {
        all.push(fact(
            "plain/name",
            format!("id:{i:04}f"),
            Value::String(format!("{i:0>200}")),
        )?);
    }
    for i in 0..held {
        all.push(fact(
            "x.list/a",
            format!("id:{:04}", i * 7),
            Value::String(format!("e{i}")),
        )?);
        all.push(fact(
            "x.list/b",
            format!("id:{:04}", i * 7),
            Value::String(format!("f{i}")),
        )?);
    }
    let deduce = |the: Json, when: Json| -> Result<DeductiveRule> {
        Ok(serde_json::from_value::<DeduceDescriptor>(json!({ "deduce": [{ "attribute": { "the": the, "cardinality": "many" }, "of": var("this"), "is": var("v") }], "when": [when] }))?.compile()?)
    };
    // The control: as many plain facts, for what a larger tree costs alone.
    for i in 0..if beside == "facts" { rules * 6 } else { 0 } {
        let is = Value::String(format!("{i:0>80}"));
        all.push(fact(
            &format!("more/f{}", i % 6),
            format!("more:{:05}", i / 6),
            is,
        )?);
    }
    let mut changes = all.into_iter().collect::<Changes>();
    for i in 0..rules {
        if beside == "facts" {
            continue;
        }
        let d = if beside == "near" {
            "x".to_string()
        } else {
            format!("u{i}")
        };
        deduce(
            json!(format!("{d}/r{i}")),
            direct(sym(&format!("{d}/s{i}"))),
        )?
        .assert(&mut changes);
    }
    deduce(json!("x/d"), direct(sym("x/n")))?.assert(&mut changes);
    deduce(json!("x.list/b"), direct(sym("x/m")))?.assert(&mut changes);
    up.transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    up.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("adopt")?;
    let branch = replica.branch("main").open().perform(&session).await?;
    if !ahead {
        Provider::<Speculation>::execute(&session, ())
            .await
            .set_budget(FetchBudget::ZERO);
    }
    let env = Counting::new(session);
    let query = |the: Json| -> Result<ConceptQuery> {
        Ok(serde_json::from_value(
            json!({ "assert": { "with": { "shown": { "the": the, "cardinality": "many" } } }, "where": { "this": var("this"), "shown": var("shown") } }),
        )?)
    };
    env.reset();
    let read = match what {
        "plain x/n" | "warm x/n" => Some(json!("x/n")),
        "derived x/d" | "warm x/d" => Some(json!("x/d")),
        "entry x.list/a" => Some(json!("x.list/a")),
        "derived entry x.list/b" => Some(json!("x.list/b")),
        "missing y/z" => Some(json!("y/z")),
        _ => None,
    };
    let (said, rounds) = if let Some(the) = read {
        let q = query(the)?;
        if what.starts_with("warm") {
            branch
                .query()
                .select(q.clone())
                .perform(&env)
                .try_vec()
                .await?;
        }
        let (rows, rounds) = gate::rounds(order, async {
            branch.query().select(q).perform(&env).try_vec().await
        })
        .await;
        (format!("{} rows", rows?.len()), rounds)
    } else {
        let (the, twice) = match what {
            "commit x/n" | "stage x/n" => ("x/n", false),
            "commit y/z" => ("y/z", false),
            "commit x.list/a" => ("x.list/a", false),
            "second commit x/n" => ("x/n", true),
            _ => panic!("{what}"),
        };
        if twice {
            branch
                .transaction()
                .integrate(
                    [fact("x/n", "id:n0".into(), Value::UnsignedInt(1))?]
                        .into_iter()
                        .collect::<Changes>(),
                )
                .commit()
                .publish()
                .perform(&env)
                .await?;
        }
        let changes = [fact(the, "id:new".into(), Value::UnsignedInt(1))?]
            .into_iter()
            .collect::<Changes>();
        let (made, rounds) = gate::rounds(order, async {
            let batch = branch.transaction().integrate(changes).commit();
            if what.starts_with("stage") {
                batch.perform(&env).await.map(|_| ())
            } else {
                batch.publish().perform(&env).await.map(|_| ())
            }
        })
        .await;
        made?;
        ("committed".to_string(), rounds)
    };
    let sizes: Vec<String> = rounds.iter().map(|r| r.len().to_string()).collect();
    Ok(format!(
        "{said}, {} blocks {} rounds ({})",
        rounds.iter().map(Vec::len).sum::<usize>(),
        rounds.len(),
        sizes.join("+")
    ))
}
#[tokio::test]
#[ignore = "a measurement, not a check"]
async fn it_counts_the_trips_beside_rules() -> Result<()> {
    for what in [
        "plain x/n",
        "derived x/d",
        "entry x.list/a",
        "derived entry x.list/b",
        "missing y/z",
        "warm x/n",
        "warm x/d",
        "commit x/n",
        "commit y/z",
        "commit x.list/a",
        "second commit x/n",
        "stage x/n",
    ] {
        if !env::var("ONLY")
            .ok()
            .is_none_or(|only| what.contains(&only))
        {
            continue;
        }
        for (rules, beside) in [
            (0, "none"),
            (1000, "far"),
            (1000, "near"),
            (1000, "facts"),
            (3000, "far"),
            (3000, "near"),
            (3000, "facts"),
        ] {
            for ahead in [false, true] {
                let mut seen = BTreeMap::<String, usize>::new();
                for order in [0, 1, 4, 5] {
                    let said = cost(what, rules, beside, ahead, order).await?;
                    *seen.entry(said).or_default() += 1;
                }
                println!(
                    "RULES {what:<22} {rules:>4} {beside:<5} {}: {seen:?}",
                    if ahead { "ahead " } else { "demand" }
                );
            }
        }
    }
    Ok(())
}
