//! A probe, not a test: the round trips and requests a cold replica needs for
//! recursions, alone and several at once (#2242). It prints and asserts nothing.
//!
//! ```sh
//! cd rust/dialog-notation
//! ZW_HELD=5000 ZW_TEXTS=$PWD/tests/zz_whole.txt \
//!   cargo test --test suite zz_whole::zw_whole -- --nocapture | grep ^ZW
//! ```
//!
//! A line of the file is one case: documents joined by `||` are asked together,
//! each as many rounds late as stands before its `@`. A line printed is entities,
//! layers, read-ahead, the case, the trips of each document from when it was
//! asked, requests and rows. A document is done at its delay and its trips
//! together. The trips leave out what opening the stack takes.
#![allow(deprecated, dead_code, unused_imports)]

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
fn held_count() -> usize {
    std::env::var("ZW_HELD")
        .ok()
        .and_then(|it| it.parse().ok())
        .unwrap_or(1000)
}

const CLAIMS: &str = "(claim :n/e :the app.n/e :as text) (claim :n/i :the app.n/e :as integer)
     (claim :n/any :the app.n/e :as any) (claim :a/e :the app.a/e :as text) (claim :z/e :the app.z/e :as text) (claim :z/i :the app.z/e :as integer)";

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
    trips: Vec<u128>,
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
    for at in 0..held_count() {
        // Beside the relation read, others, so that it is a part of the tree.
        for relation in ["app.a/e", "app.n/e", "app.z/e"] {
            for value in held(at) {
                facts.record(
                    relation.parse()?,
                    format!("id:{at:0>5}").parse()?,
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
        for at in 0..held_count() {
            let the: dialog_query::Relation = "app.n/e".parse()?;
            transaction = transaction.assert(
                the.of(format!("own:{at:0>5}").parse::<dialog_corpus::Entity>()?)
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
        // Parts written `after@document`, asked at once, each after so many rounds.
        let parts: Vec<(u64, _)> = text
            .split("||")
            .map(|part| {
                let (after, text) = part.split_once('@').expect("after@document");
                let checked = check(&analyzer, text);
                assert_eq!(checked.refusals().next(), None, "{text}");
                (after.parse().expect("a number"), checked)
            })
            .collect();
        simulation::lockstep(true);
        simulation::reset_tally();
        let tally = simulation::tally();
        let stack = branch.stack().perform(&session).await?;
        let told = futures_util::future::join_all(parts.iter().map(|(after, checked)| {
            let (branch, stack, session) = (&branch, &stack, &session);
            async move {
                if *after > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(*after)).await;
                }
                let started = tokio::time::Instant::now();
                let answers = match layers {
                    1 => Box::pin(answer(branch, checked, session)).await,
                    _ => Box::pin(answer(stack, checked, session)).await,
                };
                (started.elapsed().as_millis(), answers)
            }
        }))
        .await;
        let requests = simulation::tally().since(&tally).total().0;
        simulation::lockstep(false);
        let trips = told.iter().map(|it| it.0).collect::<Vec<_>>();
        let answers = told
            .into_iter()
            .flat_map(|it| it.1.forms)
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

const RULES: &str = r#"(assert (?p :n/e "b") (?p :n/e "a")) (assert (?p :a/e "b") (?p :a/e "a")) (assert (?p :z/e "b") (?p :z/e "a"))"#;
#[tokio::test(start_paused = true)]
async fn zw_whole() -> Result<()> {
    let _alone = simulation::counting().await;
    let texts: Vec<String> = std::fs::read_to_string(std::env::var("ZW_TEXTS")?)?
        .lines()
        .map(ToString::to_string)
        .collect();
    let mut analyzer = Analyzer::new()?;
    let told = check(&analyzer, CLAIMS);
    analyzer.applied(&told);
    let texts: Vec<String> = texts
        .into_iter()
        .filter(|text| {
            text.split("||").all(|part| {
                let checked = check(&analyzer, part.split_once('@').expect("after@document").1);
                let refused = checked.refusals().next().map(|it| format!("{it:?}"));
                if let Some(refused) = &refused {
                    println!("ZW-ERR {part}: {refused}");
                }
                refused.is_none()
            })
        })
        .collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    for (layers, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
        let told = Box::pin(costs(
            &std::env::var("ZW_RULES").unwrap_or(RULES.to_string()),
            &texts,
            layers,
            ahead,
        ))
        .await?;
        for (text, cost) in texts.iter().zip(told) {
            let digest = dialog_common::Blake3Hash::hash(format!("{:?}", cost.answers).as_bytes());
            println!(
                "ZW {} {layers} {ahead} {text} | {:?} | {} | {} rows {digest}",
                held_count(),
                cost.trips,
                cost.requests,
                cost.answers.concat().len()
            );
        }
    }
    Ok(())
}
