//! The round trips a replica that holds none of the database waits for to
//! answer a relation on a cycle of rules, which reads the relation's stored
//! facts once for each type and count it is read by (#2098).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the cycle answers is held on
//! both by `rewriting_rule.rs`.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, apply, check_on};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

/// How many entities have a value of each relation.
const HELD: usize = 1000;

const CLAIMS: &str = "(concept :n/e :the app.n/e :as text) (concept :n/i :the app.n/e :as integer)
     (concept :n/any :the app.n/e :as any) (concept :a/e :the app.a/e :as text)";

/// What the entity at `at` holds: a text, an integer, or both.
fn held(at: usize) -> Vec<Value> {
    let text = Value::String(match at % 10 {
        0 => "a".to_string(),
        _ => format!("{at:0>200}"),
    });
    let number = Value::from(at as i128);
    match at % 3 {
        0 => vec![text],
        1 => vec![number],
        _ => vec![text, number],
    }
}

/// What a document cost, and its answers.
struct Cost {
    trips: u128,
    requests: u64,
    answers: Vec<Vec<String>>,
}

/// What several documents asked at once cost, and the answers of them all.
struct Together {
    /// The trips each document waited for.
    trips: Vec<u128>,
    requests: u64,
    answers: Vec<Vec<String>>,
}

/// What answering each of `texts` costs a replica of its own, as
/// [`costs_together`] counts it.
async fn costs(rules: &str, texts: &[&str], layers: usize, ahead: bool) -> Result<Vec<Cost>> {
    let alone: Vec<&[&str]> = texts.iter().map(std::slice::from_ref).collect();
    let told = costs_together(HELD, rules, &alone, layers, ahead).await?;
    Ok(told
        .into_iter()
        .map(|cost| Cost {
            trips: cost.trips[0],
            requests: cost.requests,
            answers: cost.answers,
        })
        .collect())
}

/// What answering the documents of each of `runs` at once costs a replica of
/// its own, which pulled the head and holds no block of the tree, over a stack
/// of `layers` layers that hold `rules` and values of `held_by` entities,
/// fetching ahead of what it reads or not.
async fn costs_together(
    held_by: usize,
    rules: &str,
    runs: &[&[&str]],
    layers: usize,
    ahead: bool,
) -> Result<Vec<Together>> {
    simulation::configure(None);
    let seed = Seed::new(2098);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("trips"));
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
    let origin = contact(seed.signer("origin").await?.did());
    origin
        .clone()
        .add_address(address.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    let remote = origin
        .clone()
        .connect()
        .repository(repository.did())
        .open()
        .perform(&operator)
        .await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut author = Analyzer::new()?;
    let checked = check_on(&author, &upstream, &(CLAIMS.to_string() + rules), &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut facts = Changes::new();
    for at in 0..held_by {
        // Beside the relation read, others, so that it is a part of the tree.
        for relation in ["app.a/e", "app.n/e", "app.z/e"] {
            for value in held(at) {
                facts.record(
                    relation.parse()?,
                    format!("id:{at:0>4}").parse()?,
                    value,
                    Cardinality::Many,
                );
            }
        }
    }
    upstream
        .transaction()
        .integrate(facts)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    for layer in 1..layers {
        let layer: dialog_corpus::Entity = format!("memory:l{layer}").parse()?;
        upstream
            .transaction()
            .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        upstream.refresh(&operator).await?;
        let stack = upstream.stack().perform(&operator).await?;
        let mut transaction = stack.transaction();
        for at in 0..held_by {
            let the: dialog_query::Relation = "app.n/e".parse()?;
            transaction = transaction.assert(
                the.of(format!("own:{at:0>4}").parse::<dialog_corpus::Entity>()?)
                    .is(format!("{at:0>400}"))
                    .at(layer.clone()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;
        upstream.refresh(&operator).await?;
    }
    upstream.push().perform(&operator).await?.context("push")?;

    let mut costs = Vec::with_capacity(runs.len());
    for texts in runs {
        let (session, peer) = Seed::new(2099).session_with_peer().await;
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
        if !ahead {
            let queue = Provider::<dialog_corpus::Speculation>::execute(&session, ()).await;
            queue.set_budget(dialog_corpus::FetchBudget::ZERO);
        }
        let replica = peer.space("replica").open().perform(&session).await?;
        origin
            .clone()
            .add_address(address.clone())
            .name("origin")
            .perform(&session)
            .await?;
        let remote = origin
            .clone()
            .connect()
            .repository(repository.did())
            .open()
            .perform(&session)
            .await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = remote.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&session)
            .await?
            .context("the replica adopts the head")?;

        let mut analyzer = Analyzer::new()?;
        let told = check(&analyzer, CLAIMS);
        analyzer.applied(&told);
        let documents: Vec<_> = texts.iter().map(|text| check(&analyzer, text)).collect();
        for document in &documents {
            assert_eq!(document.refusals().next(), None);
        }
        simulation::lockstep(true);
        simulation::reset_tally();
        let started = tokio::time::Instant::now();
        let tally = simulation::tally();
        let told = futures_util::future::join_all(documents.iter().map(|document| {
            let (branch, session) = (&branch, &session);
            async move {
                let answers = match layers {
                    1 => Box::pin(answer(branch, document, session)).await,
                    _ => {
                        let stack = branch.stack().perform(session).await?;
                        Box::pin(answer(&stack, document, session)).await
                    }
                };
                // In lockstep a round of requests is one millisecond.
                Ok::<_, anyhow::Error>((started.elapsed().as_millis(), answers))
            }
        }))
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
        let requests = simulation::tally().since(&tally).total().0;
        simulation::lockstep(false);
        // A query that has ended is counted no more, or the next recursion of
        // the session would read as if it were beside one.
        let queue = Provider::<dialog_corpus::Speculation>::execute(&session, ()).await;
        assert!(
            queue
                .evaluate(&dialog_repository::Asker::default())
                .is_alone(),
            "{texts:?} is still under way"
        );
        let trips = told.iter().map(|(trips, _)| *trips).collect();
        let forms = || told.iter().flat_map(|(_, answers)| &answers.forms);
        let failed = forms().filter(|form| form.answered.is_err());
        assert_eq!(failed.count(), 0, "{rules} {texts:?}");
        let answers = forms()
            .map(|form| form.answered.iter().flatten())
            .map(|rows| rows.map(ToString::to_string).collect())
            .collect();
        costs.push(Together {
            trips,
            requests,
            answers,
        });
    }
    Ok(costs)
}

/// A cycle that reads its relation in several ways waits for as many trips as
/// one that reads it in one, and asks for as many blocks: each read is of the
/// same leaves, and those after the first find them at hand.
#[tokio::test(start_paused = true)]
async fn it_reads_a_relation_in_several_ways_in_the_trips_of_one() -> Result<()> {
    let _alone = simulation::counting().await;
    // By how many ways the cycle reads the relation.
    let programs = [
        ("one", r#"(rule (deduce (?p :n/e "b")) (?p :n/e "a"))"#),
        ("two types", r#"(rule (deduce (?p :n/e "b")) (?p :n/i 1))"#),
        (
            "last and every",
            r#"(rule (deduce (?p :n/e "b")) (?p :n/e* "a"))"#,
        ),
        (
            "five",
            r#"(rule (deduce (?p :n/e "b")) (?p :n/i 1)) (rule (deduce (?p :n/e "c")) (?p :n/i* 4))
               (rule (deduce (?p :n/e "d")) (?p :n/e* "a")) (rule (deduce (?p :n/e "f")) (?p :n/any 7))"#,
        ),
    ];
    let texts = [
        "(select (?p :n/e ?v))",
        "(select (?p :n/i ?v))",
        "(select (id:0001 :n/e ?v))",
        r#"(select (?p :n/e "b"))"#,
    ];
    let mut dearer = Vec::new();
    for (layers, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
        let mut one = None;
        for (name, rules) in programs {
            let costs = costs(rules, &texts, layers, ahead).await?;
            let trips: Vec<u128> = costs.iter().map(|cost| cost.trips).collect();
            let requests: Vec<u64> = costs.iter().map(|cost| cost.requests).collect();
            let rows: Vec<usize> = costs
                .iter()
                .map(|cost| cost.answers.concat().len())
                .collect();
            // Seen with `--nocapture`.
            println!(
                "{layers} layers, ahead {ahead}, {name}: trips {trips:?}, requests {requests:?}, rows {rows:?}"
            );
            let (waits, asks) = one.get_or_insert_with(|| (trips.clone(), requests.clone()));
            let dear = trips.iter().zip(waits).any(|(trips, one)| trips > one)
                || requests
                    .iter()
                    .zip(asks)
                    .any(|(requests, one)| requests > one);
            if dear {
                dearer.push((layers, ahead, name, trips, requests));
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}

/// A recursion takes every row of the relation it starts from, so it asks for
/// all its leaves together: a select of one entity, or of one value, of what
/// it derives answers in no more trips than one of the whole relation. That
/// one's own scan is begun beside it, and brings the leaves it starts from.
/// Read as any other scan is, first one leaf and then the others, the two
/// waited for a trip more.
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_for_one_entity_of_a_recursion_than_for_all() -> Result<()> {
    let _alone = simulation::counting().await;
    let texts = [
        "(select (?p :n/e ?v))",
        "(select (id:0001 :n/e ?v))",
        r#"(select (?p :n/e "b"))"#,
    ];
    let rule = r#"(rule (deduce (?p :n/e "b")) (?p :n/e "a"))"#;
    for (layers, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
        let costs = costs(rule, &texts, layers, ahead).await?;
        let trips: Vec<u128> = costs.iter().map(|cost| cost.trips).collect();
        // Seen with `--nocapture`.
        println!("{layers} layers, ahead {ahead}: {trips:?} trips");
        assert!(costs[0].answers.concat().len() > 600);
        assert!(!costs[2].answers.concat().is_empty(), "the rule answers");
        assert!(
            trips.iter().all(|one| *one <= trips[0]),
            "{layers} layers, ahead {ahead}: {trips:?} trips"
        );
    }
    Ok(())
}

/// Beside another query a recursion reads as any scan does, so nobody waits
/// longer for it: of two at once, each takes the trips it took before a
/// recursion asked for its range at once. The numbers are those trips.
#[tokio::test(start_paused = true)]
async fn it_takes_no_place_from_a_query_under_way() -> Result<()> {
    let _alone = simulation::counting().await;
    let rules = r#"(rule (deduce (?p :n/e "b")) (?p :n/e "a")) (rule (deduce (?p :a/e "b")) (?p :a/e "a"))"#;
    let (one, other) = ("(select (?p :n/e ?v))", "(select (?p :a/e ?v))");
    let runs: [&[&str]; 2] = [&[one, other], &[other, one]];
    for (ahead, before) in [(false, [[4, 5], [4, 5]]), (true, [[4, 5], [4, 5]])] {
        // So many that the two want more blocks at once than the site carries.
        let costs = costs_together(8000, rules, &runs, 1, ahead).await?;
        let trips: Vec<_> = costs.iter().map(|cost| cost.trips.clone()).collect();
        // Seen with `--nocapture`.
        println!("ahead {ahead}: {trips:?}");
        for (trips, before) in trips.iter().zip(&before) {
            let later = trips.iter().zip(before).any(|(now, before)| now > before);
            assert!(!later, "ahead {ahead}: {trips:?}, {before:?} before");
        }
    }
    Ok(())
}
