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
/// `?` is optional.
fn rule(at: usize, reads: &[&str], computes: &[Json], unless: &[Json]) -> Result<DeduceDescriptor> {
    let read = |the: &&str| {
        let name = the.trim_end_matches('?');
        let mut read = json!({
            "assert": { "the": { "symbol:": format!("t/{name}") }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var(name) }
        });
        if name.len() < the.len() {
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
            "is": var(reads[0])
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

/// The read of what the rule at `at` concludes.
fn concluded(at: usize) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "x": { "the": format!("r{at}/v"), "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery { predicate, terms })
}

/// The blocks each round of requests brings to a replica that holds none of
/// the tree and fetches nothing before a read asks for it, for each of `rules`,
/// and how many rows it finds.
async fn rounds(things: usize, rules: &[DeduceDescriptor]) -> Result<Vec<(Vec<usize>, usize)>> {
    let reads = (0..rules.len())
        .map(concluded)
        .collect::<Result<Vec<_>>>()?;
    rounds_of(things, &NUMBERS, rules, &reads, false).await
}

/// [`rounds`] of `reads` where the things have the numbers `held`, fetching
/// `ahead` of what a read asks for or not.
async fn rounds_of(
    things: usize,
    held: &[(&str, usize)],
    rules: &[DeduceDescriptor],
    reads: &[ConceptQuery],
    ahead: bool,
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
        for (nth, (the, every)) in held.iter().copied().enumerate() {
            if (of * 31 + nth) % every == 0 {
                AttributeStatement {
                    the: the.parse()?,
                    of: entity(of).parse()?,
                    is: Value::UnsignedInt(((of * 7 + nth * 11) % 40) as u128),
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
    for read in reads {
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
        let read = branch
            .select(read.clone())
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
        let found = rounds(things, &rules).await?;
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
    for (found, rows) in rounds(2_000, &rules).await? {
        assert_eq!(rows, 40);
        assert!(found.len() <= 12, "{found:?}");
    }
    Ok(())
}

/// What a thing may have twelve of, as tonk's spaces do, and one in how many
/// does: every one, some, few, or none.
const FIELDS: [(&str, usize); 13] = [
    ("t/a", 1),
    ("t/b", 1),
    ("t/c", 1),
    ("t/d", 2),
    ("t/e", 2),
    ("t/f", 3),
    ("t/g", 3),
    ("t/h", 7),
    ("t/i", 7),
    ("t/j", 50),
    ("t/k", 50),
    ("t/l", usize::MAX),
    ("t/m", usize::MAX),
];

/// Twelve fields that may be missing are read beside the one that is not, as a
/// concept or by a rule, and each relation in order: none is looked up thing by
/// thing.
#[dialog_common::test]
async fn it_reads_twelve_optional_fields_in_order() -> Result<()> {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    let mut read = Vec::new();
    for (the, _) in FIELDS {
        let name = the.trim_start_matches("t/");
        let mut field = json!({ "the": the, "as": "natural:", "cardinality": "one" });
        if name != "a" {
            field["optional"] = json!(true);
        }
        with.insert(name.into(), field);
        terms.insert(name.into(), Term::var(name));
        read.push(match name {
            "a" => name.to_string(),
            _ => format!("{name}?"),
        });
    }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": with }))?;
    let read: Vec<&str> = read.iter().map(String::as_str).collect();
    let rules = [rule(0, &read, &[], &[])?];
    let reads = [ConceptQuery { predicate, terms }, concluded(0)?];
    // Looked up thing by thing they took 9 and 13 round trips, 8 and 13 where
    // the replica fetches ahead, and one more by the rule on demand.
    for (things, most) in [(600, 5), (2_000, 7)] {
        for ahead in [false, true] {
            let found = rounds_of(things, &FIELDS, &rules, &reads, ahead).await?;
            for (at, (rounds, rows)) in found.iter().enumerate() {
                assert_eq!(*rows, things);
                // The rule itself is read first, on demand in a trip of its own.
                let most = most + usize::from(at == 1 && !ahead);
                assert!(
                    rounds.len() <= most,
                    "{things} things, ahead {ahead}, read {at}: {rounds:?}"
                );
            }
        }
    }
    Ok(())
}

/// Relations of which few things, or none, hold some.
const RARE: [(&str, usize); 15] = [
    ("t/a", 1),
    ("t/h", 1),
    ("t/o", 1),
    ("t/g", 2),
    ("t/n", 2),
    ("t/f", 3),
    ("t/m", 3),
    ("t/e", 7),
    ("t/l", 7),
    ("t/d", 50),
    ("t/k", 50),
    ("t/c", 400),
    ("t/j", 400),
    ("t/b", usize::MAX),
    ("t/i", usize::MAX),
];

/// A concept that has a field few things hold beside one that may be missing is
/// looked up from the first, and the choice to do so is no round trip of its
/// own. The most each read takes is what it took where a plan with an optional
/// field was looked up without a choice, on demand and fetching ahead.
#[dialog_common::test]
async fn it_takes_no_trip_to_choose_for_an_optional_field() -> Result<()> {
    let few: [(&str, [usize; 2]); 6] = [
        ("b j?", [3, 2]),
        ("b n?", [3, 2]),
        ("b c? o? l?", [3, 2]),
        ("a b i? k? o? l?", [5, 4]),
        ("c d m? g?", [4, 3]),
        ("g b c? l? o?", [3, 3]),
    ];
    let many: [(&str, [usize; 2]); 6] = [
        ("b n?", [3, 3]),
        ("c d m? g?", [4, 4]),
        ("l c d? f? h?", [8, 8]),
        ("o j b? h?", [8, 8]),
        ("m b a c? g? i?", [11, 11]),
        ("j a g? k? n?", [40, 40]),
    ];
    for (things, concepts) in [(300, few), (2_000, many)] {
        let mut reads = Vec::new();
        for (fields, _) in concepts {
            let mut with = serde_json::Map::new();
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            for field in fields.split(' ') {
                let name = field.trim_end_matches('?');
                let the = format!("t/{name}");
                let mut read = json!({ "the": the, "as": "natural:", "cardinality": "one" });
                if name != field {
                    read["optional"] = json!(true);
                }
                with.insert(name.into(), read);
                terms.insert(name.into(), Term::var(name));
            }
            let predicate = serde_json::from_value(json!({ "with": with }))?;
            reads.push(ConceptQuery { predicate, terms });
        }
        for (at, ahead) in [false, true].into_iter().enumerate() {
            let found = rounds_of(things, &RARE, &[], &reads, ahead).await?;
            for ((fields, most), (rounds, _)) in concepts.iter().zip(found) {
                assert!(
                    rounds.len() <= most[at],
                    "{things} things, {fields}, ahead {ahead}: {rounds:?}, not {}",
                    most[at]
                );
            }
        }
    }
    Ok(())
}
