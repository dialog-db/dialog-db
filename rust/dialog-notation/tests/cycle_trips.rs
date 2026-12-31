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
     (concept :n/any :the app.n/e :as any)";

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

/// What the entities are named by. Where a tree is cut follows its keys, and with
/// it how many trips one read takes, so programs are compared by the sum over
/// these names.
const NAMES: [&str; 10] = ["id", "a", "b", "c", "f", "k", "m", "p", "t", "x"];

/// What a document cost, and its answers.
struct Cost {
    trips: u128,
    requests: u64,
    answers: Vec<Vec<String>>,
}

/// What answering each of `texts` costs a replica of its own, which pulled
/// the head and holds no block of the tree, over a stack of `layers`
/// layers that hold `rules`, fetching ahead of what it reads or not.
async fn costs(
    of: &str,
    rules: &str,
    texts: &[&str],
    layers: usize,
    ahead: bool,
) -> Result<Vec<Cost>> {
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
                    format!("{of}:{at:0>4}").parse()?,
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
                the.of(format!("own-{of}:{at:0>4}").parse::<dialog_corpus::Entity>()?)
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
///
/// What the rules say is read as well, so one of several is held to one of four
/// rules that read it in one way.
///
/// For each program and each document, over [`NAMES`]: the round trips together,
/// the most one took, and the requests. Counted at 54529e146, with no room on
/// top: over one layer, over one with reads ahead, over three, and over three
/// with reads ahead.
const SEVERAL_WAYS: [[[(u128, u128, u64); 4]; 5]; 4] = [
    [
        [(40, 4, 93), (40, 4, 93), (48, 5, 101), (50, 5, 103)],
        [(40, 4, 93), (40, 4, 93), (48, 5, 101), (50, 5, 103)],
        [(40, 4, 93), (40, 4, 93), (48, 5, 101), (50, 5, 103)],
        [(40, 4, 94), (40, 4, 94), (48, 5, 102), (50, 5, 104)],
        [(40, 4, 94), (40, 4, 94), (48, 5, 102), (50, 5, 104)],
    ],
    [
        [(30, 3, 94), (30, 3, 94), (40, 4, 102), (40, 4, 104)],
        [(30, 3, 95), (30, 3, 95), (40, 4, 103), (40, 4, 105)],
        [(30, 3, 95), (30, 3, 95), (40, 4, 103), (40, 4, 105)],
        [(30, 3, 96), (30, 3, 96), (40, 4, 104), (40, 4, 106)],
        [(30, 3, 97), (30, 3, 97), (40, 4, 105), (40, 4, 107)],
    ],
    [
        [(61, 7, 162), (61, 7, 162), (70, 7, 170), (71, 8, 172)],
        [(62, 7, 163), (62, 7, 163), (71, 8, 171), (72, 8, 173)],
        [(62, 7, 163), (62, 7, 163), (71, 8, 171), (72, 8, 173)],
        [(62, 7, 164), (62, 7, 164), (71, 8, 172), (72, 8, 174)],
        [(63, 7, 165), (63, 7, 165), (72, 8, 173), (73, 8, 175)],
    ],
    [
        [(60, 6, 149), (60, 6, 149), (61, 7, 159), (61, 7, 159)],
        [(60, 6, 150), (60, 6, 150), (62, 7, 160), (62, 7, 160)],
        [(60, 6, 150), (60, 6, 150), (62, 7, 160), (62, 7, 160)],
        [(60, 6, 150), (60, 6, 150), (62, 7, 160), (62, 7, 160)],
        [(60, 6, 151), (60, 6, 151), (63, 7, 161), (63, 7, 161)],
    ],
];

/// See [`SEVERAL_WAYS`].
#[tokio::test(start_paused = true)]
async fn it_reads_a_relation_in_several_ways_in_the_trips_of_one() -> Result<()> {
    let _alone = simulation::counting().await;
    // By how many ways the cycle reads the relation. What the rules conclude is
    // named too, since where the leaf that holds them is cut follows their names.
    let programs = [
        ("one", r#"(rule (deduce (?p :n/e "b~")) (?p :n/e "a"))"#),
        ("two types", r#"(rule (deduce (?p :n/e "b~")) (?p :n/i 1))"#),
        (
            "last and every",
            r#"(rule (deduce (?p :n/e "b~")) (?p :n/e* "a"))"#,
        ),
        (
            "four rules, one way",
            r#"(rule (deduce (?p :n/e "b~")) (?p :n/e "a")) (rule (deduce (?p :n/e "c~")) (?p :n/e "g"))
               (rule (deduce (?p :n/e "d~")) (?p :n/e "h")) (rule (deduce (?p :n/e "f~")) (?p :n/e "i"))"#,
        ),
        (
            "five",
            r#"(rule (deduce (?p :n/e "b~")) (?p :n/i 1)) (rule (deduce (?p :n/e "c~")) (?p :n/i* 4))
               (rule (deduce (?p :n/e "d~")) (?p :n/e* "a")) (rule (deduce (?p :n/e "f~")) (?p :n/any 7))"#,
        ),
    ];
    let mut dearer = Vec::new();
    let over = [(1, false), (1, true), (3, false), (3, true)];
    for ((layers, ahead), most) in over.into_iter().zip(SEVERAL_WAYS) {
        let mut sums = [[(0, 0, 0); 4]; 5];
        for of in NAMES {
            let named = format!("(select ({of}:0001 :n/e ?v))");
            let texts = [
                "(select (?p :n/e ?v))",
                "(select (?p :n/i ?v))",
                named.as_str(),
                &format!(r#"(select (?p :n/e "b{of}"))"#),
            ];
            for ((_, rules), sums) in programs.iter().zip(&mut sums) {
                let costs = costs(of, &rules.replace('~', of), &texts, layers, ahead).await?;
                for (cost, sum) in costs.iter().zip(sums) {
                    sum.0 += cost.trips;
                    sum.1 = cost.trips.max(sum.1);
                    sum.2 += cost.requests;
                }
            }
        }
        // Seen with `--nocapture`.
        println!("{layers} layers, ahead {ahead}: {sums:?}");
        for (((name, _), sums), most) in programs.iter().zip(sums).zip(most) {
            let dear = |(sum, most): ((u128, u128, u64), (u128, u128, u64))| {
                sum.0 > most.0 || sum.1 > most.1 || sum.2 > most.2
            };
            if sums.into_iter().zip(most).any(dear) {
                dearer.push((layers, ahead, name, sums, most));
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:?}");
    Ok(())
}

/// A rule that reads a relation of its cycle as another type than the cycle
/// concludes asks for no block more than one that reads it as the type
/// concluded, and waits as long. Each waits a trip more in some runs than in
/// others, so that is what the two may differ by.
#[tokio::test(start_paused = true)]
async fn it_reads_a_cycle_as_another_type_in_the_trips_of_its_own() -> Result<()> {
    let _alone = simulation::counting().await;
    let claim = "(concept :n/w :the app.n/w :as any)";
    let closing = "(rule (deduce (?p :n/i* ?v)) (?p :n/w* ?v))";
    let texts =
        ["(?p :n/w* ?v)", "(id:0001 :n/w* ?v)"].map(|read| format!("{claim} (select {read})"));
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let mut wrong = Vec::new();
    for (layers, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
        let mut own = None;
        for (name, read) in [("own", ":n/i*"), ("another", ":n/e*")] {
            let rules = format!("{claim} {closing} (rule (deduce (?p :n/w* ?v)) (?p {read} ?v))");
            let costs = costs("id", &rules, &texts, layers, ahead).await?;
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
            let (waits, asks) = own.get_or_insert_with(|| (trips.clone(), requests.clone()));
            let dear = trips
                .iter()
                .zip(waits)
                .any(|(trips, own)| *trips > *own + 1)
                || requests.iter().zip(asks).any(|(asked, own)| asked > own);
            if dear {
                wrong.push((layers, ahead, name, trips, requests));
            }
        }
    }
    assert_eq!(wrong, []);
    Ok(())
}
