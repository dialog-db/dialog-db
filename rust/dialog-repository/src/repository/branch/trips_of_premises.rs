//! Counts the round trips, by dependence, of a cold replica's read of a rule
//! with several premises, some of a relation a variable names, on demand and
//! with fetch-ahead, in eight orders of answers ([`crate::helpers::gate`]).
//!
//! Not a check: it asserts nothing, prints, and is ignored. Native only.
//! The gate's state is the process's, so run one count at a time:
//!
//! `cargo test -p dialog-repository --lib trips_of_premises -- --ignored --nocapture --test-threads=1`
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
use dialog_query::{ConceptQuery, DeductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::env;

fn var(n: &str) -> Json {
    json!({ "?": { "name": n } })
}
fn direct(the: Json, one: bool, v: &str, at: Option<Json>) -> Json {
    let mut w = json!({ "of": var("this"), "is": var(v) });
    if let Some(at) = at {
        w["in"] = at
    }
    json!({ "assert": { "the": the, "cardinality": if one { "one" } else { "many" } }, "where": w })
}
fn concept(the: &str, v: &str) -> Json {
    json!({ "assert": { "with": { "f": { "the": the, "as": "natural:" } } }, "where": { "this": var("this"), "f": var(v) } })
}
fn sym(s: &str) -> Json {
    json!({ "symbol:": s })
}
fn every() -> Option<Json> {
    Some(json!({ "?": {} }))
}
fn bodies() -> Vec<(&'static str, Vec<Json>)> {
    vec![
        (
            "constants: n, m, s",
            vec![
                direct(sym("x/n"), true, "a", None),
                direct(sym("x/m"), true, "b", None),
                direct(sym("x/s"), true, "v", None),
            ],
        ),
        (
            "constants :in _",
            vec![
                direct(sym("x/n"), true, "a", every()),
                direct(sym("x/m"), true, "b", every()),
                direct(sym("x/s"), true, "v", every()),
            ],
        ),
        (
            "n, ?r",
            vec![
                direct(sym("x/n"), true, "a", None),
                direct(var("r"), false, "v", None),
            ],
        ),
        (
            "?r, n",
            vec![
                direct(var("r"), false, "v", None),
                direct(sym("x/n"), true, "a", None),
            ],
        ),
        (
            "n, m, ?r",
            vec![
                direct(sym("x/n"), true, "a", None),
                direct(sym("x/m"), true, "b", None),
                direct(var("r"), false, "v", None),
            ],
        ),
        (
            "?r, m, n",
            vec![
                direct(var("r"), false, "v", None),
                direct(sym("x/m"), true, "b", None),
                direct(sym("x/n"), true, "a", None),
            ],
        ),
        (
            "n, m, ?r :in _",
            vec![
                direct(sym("x/n"), true, "a", every()),
                direct(sym("x/m"), true, "b", every()),
                direct(var("r"), false, "v", every()),
            ],
        ),
        (
            "n, m, _ one :in _",
            vec![
                direct(sym("x/n"), true, "a", every()),
                direct(sym("x/m"), true, "b", every()),
                direct(json!({ "?": {} }), true, "v", every()),
            ],
        ),
        (
            "concept n, ?r",
            vec![concept("x/n", "a"), direct(var("r"), false, "v", None)],
        ),
        (
            "concept n, m, ?r",
            vec![
                concept("x/n", "a"),
                concept("x/m", "b"),
                direct(var("r"), false, "v", None),
            ],
        ),
        (
            "n, ?r in memory:",
            vec![
                direct(sym("x/n"), true, "a", None),
                direct(var("r"), false, "v", Some(json!({ "entity:": "memory:" }))),
            ],
        ),
        (
            "n=3, ?r",
            vec![
                json!({ "assert": { "the": sym("x/n"), "cardinality": "one" }, "where": { "of": var("this"), "is": 3 } }),
                direct(var("r"), false, "v", None),
            ],
        ),
    ]
}
/// `held` entities with x/n, x/m, x/s among `filler` others; what one read of z/u costs a cold replica.
async fn cost(
    when: &[Json],
    held: usize,
    filler: usize,
    ahead: bool,
    order: u64,
) -> Result<String> {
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
    up.transaction()
        .integrate(all.into_iter().collect::<Changes>())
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
    let rule: DeductiveRule = serde_json::from_value::<DeduceDescriptor>(json!({ "deduce": [{ "attribute": { "the": "z/u", "cardinality": "many" }, "of": var("this"), "is": var("v") }], "when": when }))?.compile()?;
    let field = json!({ "the": "z/u", "cardinality": "many" });
    let terms = json!({ "this": var("this"), "shown": var("shown") });
    let query: ConceptQuery = serde_json::from_value(
        json!({ "assert": { "with": { "shown": field } }, "where": terms }),
    )?;
    env.reset();
    let (rows, rounds) = gate::rounds(order, async {
        branch
            .query()
            .with(rule)
            .select(query)
            .perform(&env)
            .try_vec()
            .await
    })
    .await;
    let sizes: Vec<String> = rounds.iter().map(|r| r.len().to_string()).collect();
    Ok(format!(
        "{} rows, {} rounds ({})",
        rows?.len(),
        rounds.len(),
        sizes.join("+")
    ))
}
#[tokio::test]
#[ignore = "a measurement, not a check"]
async fn it_counts_the_trips_of_premises() -> Result<()> {
    for (name, when) in bodies() {
        if !env::var("ONLY")
            .ok()
            .is_none_or(|only| name.contains(&only))
        {
            continue;
        }
        for ahead in [false, true] {
            let mut seen = BTreeMap::<String, usize>::new();
            for order in 0..8 {
                *seen
                    .entry(cost(&when, 150, 1500, ahead, order).await?)
                    .or_default() += 1;
            }
            println!(
                "TRIPS {name:<20} {}: {seen:?}",
                if ahead { "ahead " } else { "demand" }
            );
        }
    }
    Ok(())
}
