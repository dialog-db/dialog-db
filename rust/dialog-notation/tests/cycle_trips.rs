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

const CLAIMS: &str = "(concept :n/o :the app.n/o :as any) (concept :n/e :the app.n/e :as text) (concept :n/i :the app.n/e :as integer)
     (concept :n/any :the app.n/e :as any)
     (concept :j/left :the app.j/left :as natural) (concept :j/a :the app.a/e :as integer)
     (concept :j/z :the app.z/e :as text) (concept :j/next :the app.j/next :as entity)";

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

/// What answering each of `texts` costs a replica of its own, which pulled
/// the head and holds no block of the tree, over a stack of `layers`
/// layers that hold `rules`, fetching ahead of what it reads or not.
async fn costs(rules: &str, texts: &[&str], layers: usize, ahead: bool) -> Result<Vec<Cost>> {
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
    for at in 0..HELD {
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
        for at in 0..HELD {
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

    let mut costs = Vec::with_capacity(texts.len());
    for text in texts {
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
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);
        simulation::reset_tally();
        let started = tokio::time::Instant::now();
        let tally = simulation::tally();
        let answers = match layers {
            1 => answer(&branch, &checked, &session).await,
            _ => {
                let stack = branch.stack().perform(&session).await?;
                answer(&stack, &checked, &session).await
            }
        };
        let trips = started.elapsed().as_millis();
        let requests = simulation::tally().since(&tally).total().0;
        simulation::lockstep(false);
        let failed = answers.forms.iter().filter(|form| form.answered.is_err());
        assert_eq!(failed.count(), 0, "{rules} {text}");
        let answers = answers
            .forms
            .into_iter()
            .map(|form| form.answered.unwrap_or_default())
            .map(|rows| rows.iter().map(ToString::to_string).collect())
            .collect();
        costs.push(Cost {
            // In lockstep a round of requests is one millisecond.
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

/// A read of what rules deduced alone, `:deduced true`, waits for no more trips
/// and asks for no more blocks than the same read of all there is, on a cycle
/// and off, and reads no stored fact of the relation: none of them is in its
/// answer (#2331).
#[tokio::test(start_paused = true)]
async fn it_reads_what_was_deduced_alone_in_no_trip_more() -> Result<()> {
    let _alone = simulation::counting().await;
    const ALONE: &str = "(_ claim-many {:the :app.n/e :of ?p :is ?v :deduced true})";
    const EVERY: &str = "(_ claim-many {:the :app.n/e :of ?p :is ?v})";
    // Each with the rows it answers of every entity. `id:0001` alone holds the
    // number 1, and two entities of three hold a number.
    let programs = [
        ("off", r#"(rule (deduce (?p :n/any* "b")) (?p :a/e 1))"#, 1),
        (
            "on",
            r#"(rule (deduce (?p :n/any* "b")) (?p :a/e 1))
               (rule (deduce (?p :n/any* "c")) INNER)"#,
            2,
        ),
        // The same circle, through another relation, and through two.
        (
            "through one",
            r#"(rule (deduce (?p :n/any* "b")) (?p :a/e 1))
               (rule (deduce (?p :c/x* 1)) INNER) (rule (deduce (?p :n/any* "c")) (?p :c/x* 1))"#,
            2,
        ),
        (
            "through two",
            r#"(rule (deduce (?p :n/any* "b")) (?p :a/e 1))
               (rule (deduce (?p :c/x* 1)) INNER) (rule (deduce (?p :c/y* 1)) (?p :c/x* 1))
               (rule (deduce (?p :n/any* "c")) (?p :c/y* 1))"#,
            2,
        ),
        // Every entity has a stored fact of the relation, and most a count.
        (
            "counted",
            "(rule (deduce (?p :n/any* (count ?x))) (?p :a/e* ?x))",
            HELD - HELD.div_ceil(3),
        ),
    ];
    let texts = ["(select (?p :n/o* ?v))", "(select (id:0001 :n/o* ?v))"];
    let mut dearer = Vec::new();
    for (layers, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
        for (name, rules, answered) in programs {
            let mut both = Vec::new();
            for read in [EVERY, ALONE] {
                let inner = match read {
                    ALONE => ALONE.replace("?v", "\"b\""),
                    _ => r#"(?p :n/any* "b")"#.to_string(),
                };
                let inner = rules.replace("INNER", &inner);
                let rules = format!(
                    "(concept :a/e :the app.a/e :as integer) (concept :c/x :the app.c/x :as integer)
                     (concept :c/y :the app.c/y :as integer) {inner} (rule (deduce (?p :n/o* ?v)) {read})"
                );
                let costs = costs(&rules, &texts, layers, ahead).await?;
                let trips: Vec<u128> = costs.iter().map(|cost| cost.trips).collect();
                let requests: Vec<u64> = costs.iter().map(|cost| cost.requests).collect();
                let rows: Vec<usize> = costs
                    .iter()
                    .map(|cost| cost.answers.concat().len())
                    .collect();
                // Seen with `--nocapture`.
                println!(
                    "{layers} layers, ahead {ahead}, {name}, {}: trips {trips:?}, requests {requests:?}, rows {rows:?}",
                    if read == ALONE { "deduced" } else { "all" }
                );
                both.push((trips, requests, rows));
            }
            let [(waits, asks, _), (trips, requests, rows)] = &both[..] else {
                unreachable!("two reads");
            };
            assert_eq!(
                *rows,
                [answered, answered.min(2 - usize::from(name == "counted"))]
            );
            if trips.iter().zip(waits).any(|(one, other)| one > other)
                || requests.iter().zip(asks).any(|(one, other)| one > other)
            {
                dearer.push((layers, ahead, name, both));
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}

/// A join that reads what rules deduced alone waits for no more trips, and asks
/// for no more blocks, than one that reads the same relation by its name. How
/// many facts are stored under it says nothing of its rows: it was taken for
/// the narrowest read where none is, read to its end, and only then was the
/// other one asked for (#2331).
#[tokio::test(start_paused = true)]
async fn it_joins_what_was_deduced_alone_in_no_trip_more() -> Result<()> {
    let _alone = simulation::counting().await;
    let rule = "(rule (deduce (?p :j/left* (count ?x))) (?p :j/a* ?x))
        (assert (id:0001 :j/next id:0002)) (assert (id:0002 :j/next id:0004))";
    let read = |alone: bool, of: &str, is: &str| match alone {
        true => format!("(_ claim-many {{:the :app.j/left :of {of} :is {is} :deduced true}})"),
        false => format!("({of} :j/left* {is})"),
    };
    let texts = |alone: bool| {
        let read = |of: &str, is: &str| read(alone, of, is);
        [
            format!("(select {} (?p :j/z* ?x))", read("?p", "?n")),
            format!("(select (?p :j/z* ?x) {})", read("?p", "?n")),
            format!("(select (?p :j/z* ?x) (?p :j/a* ?y) {})", read("?p", "?n")),
            format!("(select (?p :j/z* ?x) {})", read("?p", "1")),
            format!("(select (?q :j/next ?p) {})", read("?p", "?n")),
            format!("(select (id:0002 :j/z* ?x) {})", read("id:0002", "?n")),
        ]
    };
    let mut dearer = Vec::new();
    for (layers, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
        let mut both = Vec::new();
        for alone in [false, true] {
            let texts = texts(alone);
            let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
            both.push(costs(rule, &texts, layers, ahead).await?);
        }
        for ((text, plain), alone) in texts(true).iter().zip(&both[0]).zip(&both[1]) {
            // Seen with `--nocapture`.
            println!(
                "{layers} layers, ahead {ahead}, {text}: trips {} and {}, requests {} and {}, rows {}",
                plain.trips,
                alone.trips,
                plain.requests,
                alone.requests,
                alone.answers.concat().len()
            );
            assert!(!alone.answers.concat().is_empty(), "{text}");
            if alone.trips > plain.trips || alone.requests > plain.requests {
                dearer.push((layers, ahead, text.clone()));
            }
        }
    }
    assert_eq!(dearer, []);
    Ok(())
}
