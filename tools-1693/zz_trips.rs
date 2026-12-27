//! The round trips a replica that holds none of the database waits for to
//! answer a document of several selects: they are read together, so as many
//! as are read at once take the trips of the slowest (#1682).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the selects answer is held on
//! both by the other tests of `answer`.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::fmt::Write as _;
use std::ops::Range;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use tokio::sync::Mutex;

/// The simulated remote's clock and counts are one for the process.
static REMOTE: Mutex<()> = Mutex::const_new(());

const HELD: usize = 400;
const FACTS: usize = 20;

/// The relation the document's select at `at` reads, no two in one leaf.
fn relation(at: usize, of: usize) -> usize {
    at * (HELD / of)
}

fn claims() -> String { std::fs::read_to_string(std::env::var("ZR").unwrap()).unwrap() }

/// The round trips a document waited for one after another, the requests,
/// what each form answered, and how many failed, which answer nothing. A
/// request made ahead that nothing waits for is no trip.
#[derive(Debug, Clone, PartialEq)]
struct Cost {
    trips: u128,
    requests: u64,
    answers: Vec<Vec<String>>,
    failed: usize,
    /// The GETs the remote answered, with a block or an error.
    answered: u64,
}

/// What answering each of `texts` costs a replica of its own, which pulled
/// the head and holds no block of the tree, over a stack of `layers`
/// layers.
async fn costs(texts: &[String], layers: usize) -> Result<Vec<Cost>> {
    let runs: Vec<(&str, Range<u64>)> = texts.iter().map(|text| (text.as_str(), 0..0)).collect();
    let costs = costs_failing(&runs, layers).await?;
    assert_eq!(costs.iter().map(|cost| cost.failed).sum::<usize>(), 0);
    Ok(costs)
}

/// [`costs`], the GETs of each text's run failing, counted from 1.
async fn costs_failing(texts: &[(&str, Range<u64>)], layers: usize) -> Result<Vec<Cost>> {
    simulation::configure(None);
    let seed = Seed::new(1682);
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
    {
        let mut author = Analyzer::new()?;
        let checked = check(&author, &claims());
        assert_eq!(checked.refusals().next(), None);
        dialog_notation::apply(&mut author, &upstream, &checked, &operator).await?;
        upstream.refresh(&operator).await?;
    }
    let mut facts = Changes::new();
    for at in 0..4000usize {
        let of: dialog_corpus::Entity = format!("p:{at}").parse()?;
        let mut put = |name: String, value: Value| -> Result<()> {
            facts.record(name.parse()?, of.clone(), value, Cardinality::One);
            Ok(())
        };
        put("app.r/up".into(), Value::Entity(format!("p:{}", at / 10).parse()?))?;
        put("app.r/from".into(), Value::String(format!("{:0>100}", at % 7)))?;
        for (n, key) in ["a", "b", "c", "e"].iter().enumerate() {
            if (at + n) % 3 == 0 {
                for domain in ["app.ks", "app.n"] {
                    put(format!("{domain}/{key}"), Value::String(if at % 2 == 0 { "open".into() } else { format!("{at:0>100}") }))?;
                }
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
            let the: dialog_query::Relation = format!("app.k{at}/v").parse()?;
            transaction = transaction.assert(
                the.of(format!("own:{at}").parse::<dialog_corpus::Entity>()?)
                    .is(format!("{at:0>400}"))
                    .at(layer.clone()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;
        upstream.refresh(&operator).await?;
    }
    upstream.push().perform(&operator).await?.context("push")?;

    let mut costs = Vec::with_capacity(texts.len());
    for (text, failing) in texts {
        let (session, peer) = Seed::new(1683).session_with_peer().await;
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

        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let told = check(&analyzer, &claims());
        analyzer.applied(&told);
        if std::env::var("ZB").is_ok() {
            let queue = dialog_capability::Provider::<dialog_corpus::Speculation>::execute(&session, ()).await;
            queue.set_budget(dialog_corpus::FetchBudget::ZERO);
        }
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);
        simulation::reset_tally();
        let started = tokio::time::Instant::now();
        let tally = simulation::tally();
        let answers = match layers {
            1 => {
                simulation::fail_gets(failing.clone());
                answer(&branch, &checked, &session).await
            }
            _ => {
                let stack = branch.stack().perform(&session).await?;
                simulation::fail_gets(failing.clone());
                answer(&stack, &checked, &session).await
            }
        };
        let trips = started.elapsed().as_millis();
        let answered = simulation::get_ledger().requests();
        let requests = simulation::tally().since(&tally).total().0;
        simulation::fail_gets(0..0);
        simulation::lockstep(false);
        let failed = answers.forms.iter().filter(|form| form.answered.is_err());
        let failed = failed.count();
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
            failed,
            answered,
        });
    }
    Ok(costs)
}


#[tokio::test(start_paused = true)]
async fn zz_trips() -> Result<()> {
    let _alone = REMOTE.lock().await;
    let texts: Vec<String> = std::fs::read_to_string(std::env::var("ZT")?)?.lines().map(String::from).collect();
    for (text, cost) in texts.iter().zip(costs(&texts, 1).await?) {
        println!("T {text} trips {} requests {} rows {}", cost.trips, cost.requests, cost.answers.iter().map(Vec::len).sum::<usize>());
    }
    Ok(())
}
