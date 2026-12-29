//! A read that a rule computes beside waits no longer over a replica that
//! holds none of the tree than the reads alone: neither where it is merged,
//! nor where the first read is narrow and the others are looked up for it.

use std::slice::from_ref;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, FetchBudget, Speculation, Statement as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, ConceptDescriptor, ConceptQuery, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::entity;
use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The relations every thing has a number of, but for one in how many.
const NUMBERS: [(&str, usize); 6] = [
    ("t/a", 7),
    ("t/b", 1),
    ("t/c", 50),
    ("t/d", 1),
    ("t/e", 2),
    ("t/key", 2),
];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A rule that concludes `r{at}/v` from `reads` of one thing, each binding a
/// number by the name of its relation, and what it computes. One named with a
/// `?` is optional, and one with a `#` is read as a number.
fn rule(at: usize, reads: &[&str], computes: &[Json], unless: &[Json]) -> Result<DeduceDescriptor> {
    let read = |the: &&str| {
        let name = the.trim_end_matches(['?', '#']);
        if the.ends_with('#') {
            let number = json!({
                "the": format!("t/{name}"), "as": "natural:", "cardinality": "one"
            });
            return json!({
                "assert": { "with": { "is": number } },
                "where": { "this": var("this"), "is": var(name) }
            });
        }
        let mut read = json!({
            "assert": { "the": { "symbol:": format!("t/{name}") }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var(name) }
        });
        if the.ends_with('?') {
            read["assert"]["optional"] = json!(true);
        }
        read
    };
    let when: Vec<Json> = reads
        .iter()
        .map(read)
        .chain(computes.iter().cloned())
        .collect();
    let mut rule = json!({
        "deduce": [{
            "attribute": { "the": format!("r{at}/v"), "cardinality": "many" },
            "of": var("this"),
            "is": var(reads[0].trim_end_matches('#'))
        }],
        "when": when
    });
    if !unless.is_empty() {
        rule["unless"] = json!(unless);
    }
    Ok(serde_json::from_value(rule)?)
}

fn sum(of: Json, with: Json, is: Json) -> Json {
    json!({ "assert": "math/sum", "where": { "of": of, "with": with, "is": is } })
}

/// The blocks each round of requests brings to a replica that holds none of
/// the tree, for each of `rules`, and how many rows it finds. The things hold
/// numbers below `below`. Unless `ahead`, the replica fetches nothing before a
/// read asks for it.
async fn rounds(
    things: usize,
    below: usize,
    ahead: bool,
    rules: &[DeduceDescriptor],
) -> Result<Vec<(Vec<usize>, usize)>> {
    let seed = Seed::new(2048);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("computed"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("computed"));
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
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let mut all = Changes::new();
    for of in 0..things {
        for (nth, (the, every)) in NUMBERS.into_iter().enumerate() {
            if (of * 31 + nth) % every == 0 {
                AttributeStatement {
                    the: the.parse()?,
                    of: entity(of).parse()?,
                    is: Value::UnsignedInt(((of * 7 + nth * 11) % below) as u128),
                    cardinality: Some(Cardinality::One),
                }
                .assert(&mut all);
            }
        }
        AttributeStatement {
            the: "z/pad".parse()?,
            of: entity(of).parse()?,
            is: Value::String(format!("{of:0>120}")),
            cardinality: Some(Cardinality::One),
        }
        .assert(&mut all);
    }
    for rule in rules {
        rule.clone().compile()?.assert(&mut all);
    }
    upstream
        .transaction()
        .integrate(all)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut found = Vec::new();
    for at in 0..rules.len() {
        let keys = Seed::new(1510);
        let (session, peer) = keys.session_with_peer().await;
        if !ahead {
            Provider::<Speculation>::execute(&session, ())
                .await
                .set_budget(FetchBudget::ZERO);
        }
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
            .space(keys.name("replica"))
            .create()
            .with_credential(keys.signer("replica").await?)
            .perform(&session)
            .await?;
        let origin = connect("origin", address.clone(), repository.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        let env = Counting::new(session);
        branch
            .pull(Download::MinimalRanges)
            .perform(&env)
            .await?
            .context("the replica adopts the head")?;
        let env = match ahead {
            true => env,
            false => env.on_demand().await,
        };
        let predicate: ConceptDescriptor = serde_json::from_value(json!({
            "with": { "x": { "the": format!("r{at}/v"), "cardinality": "many" } }
        }))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("x".into(), Term::var("x"));
        let read = branch
            .select(ConceptQuery { predicate, terms })
            .perform(&env)
            .try_collect::<Vec<_>>();
        let (rows, rounds) = env.rounds(Order::Together, read).await;
        found.push((rounds, rows?.len()));
    }
    Ok(found)
}

/// Read card by card, what the other relations hold of the cards that have a
/// number of the narrow one is looked up as far ahead as it is where nothing is
/// computed. A second loop beside that one, begun while the sizes of the
/// relations were fetched, took half of what may be looked up ahead (#2048).
#[dialog_common::test]
async fn it_looks_up_as_far_ahead_beside_a_computation() -> Result<()> {
    let five = sum(var("a"), var("b"), json!({ "natural:": 5 }));
    let more = sum(var("a"), var("b"), var("s"));
    let rules = [
        rule(0, &["b", "a", "d"], &[], &[])?,
        rule(1, &["b", "a", "d"], &[], &[five])?,
        rule(2, &["b", "a", "d"], from_ref(&more), &[])?,
        rule(3, &["c", "d", "b", "a"], &[], &[])?,
        rule(4, &["c", "d", "b", "a"], &[more], &[])?,
    ];
    for things in [600, 2_000] {
        let found = rounds(things, 40, false, &rules).await?;
        for (reads, computes) in [(0, 1), (0, 2), (3, 4)] {
            let ((alone, rows), (beside, _)) = (&found[reads], &found[computes]);
            assert!(*rows > 0, "{things} things, rule {reads}");
            assert!(
                beside.len() <= alone.len(),
                "{things} things, rule {computes}: {beside:?}, the reads alone {alone:?}"
            );
        }
    }
    Ok(())
}

/// What an optional relation holds is estimated in the round trip that
/// estimates the others: a rule that computes waits for its choice no longer
/// than it does for its first read.
#[dialog_common::test]
async fn it_weighs_an_optional_relation_beside_the_others() -> Result<()> {
    let twice = sum(var("b"), var("b"), var("s"));
    let rules = [
        rule(0, &["b", "d?", "c", "e?"], from_ref(&twice), &[])?,
        rule(1, &["b", "d?", "c"], &[twice], &[])?,
    ];
    for (found, rows) in rounds(2_000, 40, false, &rules).await? {
        assert_eq!(rows, 40);
        assert!(found.len() <= 12, "{found:?}");
    }
    Ok(())
}

/// A comparison of one relation with a number, beside another relation, waits
/// no more often than the two relations alone: how many facts it leaves does
/// not say how the second relation is read (#2265). A small space sees it as a
/// large one does.
#[dialog_common::test]
async fn it_waits_for_a_comparison_no_longer_than_for_the_reads() -> Result<()> {
    let below = |of: &str, with: usize| json!({ "assert": "<", "where": { "of": var(of), "with": { "natural:": with } } });
    // Each with the place of the compared relation among `NUMBERS`.
    let compared = [("b", 1, 4_000), ("b", 1, 250), ("b", 1, 5), ("d", 3, 4_000)];
    let rules = |reads: [&str; 2]| -> Result<Vec<DeduceDescriptor>> {
        let mut rules = vec![rule(0, &reads, &[], &[])?];
        for (at, (of, _, with)) in compared.into_iter().enumerate() {
            rules.push(rule(at + 1, &reads, &[below(of, with)], &[])?);
        }
        Ok(rules)
    };
    for (reads, things) in [["b", "d"], ["b#", "d#"]]
        .into_iter()
        .flat_map(|reads| [50, 500, 2_000].map(|things| (reads, things)))
    {
        let rules = rules(reads)?;
        for ahead in [false, true] {
            let found = rounds(things, 5_000, ahead, &rules).await?;
            let (alone, every) = &found[0];
            assert_eq!(*every, things);
            for ((of, nth, with), (read, rows)) in compared.into_iter().zip(&found[1..]) {
                let kept = |of: &usize| (of * 7 + nth * 11) % 5_000 < with;
                assert_eq!(*rows, (0..things).filter(kept).count());
                assert!(
                    read.len() <= alone.len(),
                    "{things} things, {reads:?}, {of} < {with}: {read:?}, the reads alone {alone:?}"
                );
            }
        }
    }
    Ok(())
}
