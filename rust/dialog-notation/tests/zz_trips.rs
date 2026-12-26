//! The round trips a replica that holds none of the database waits for to
//! answer a document of several selects: they are read together, so as many
//! as are read at once take the trips of the slowest (#1925).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the selects answer is held on
//! both by the other tests of `answer`.

#![allow(deprecated)]

use std::fmt::Write as _;
use std::ops::Range;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use tokio::sync::Mutex;

/// The simulated remote's clock and counts are one for the process.
static REMOTE: Mutex<()> = Mutex::const_new(());

/// How many relations the database holds, and how many facts of each.
const HELD: usize = 400;
const FACTS: usize = 20;

/// The relation the document's select at `at` reads, no two in one leaf.
fn relation(at: usize, of: usize) -> usize {
    at * (HELD / of)
}

fn claims() -> String {
    "(claim (:m/b* natural) :xyz.m/b) (claim (:m/h* natural) :xyz.m/h) (claim (:m/a* any) :xyz.m.e/a) (claim (:m/e* {keyword any}) :xyz.m.e) (claim (:o/x0* natural) :xyz.o/x0) (claim (:o/x1* natural) :xyz.o/x1) (claim (:o/x2* natural) :xyz.o/x2) (claim (:o/x3* natural) :xyz.o/x3)".into()
}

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
    let seed = Seed::new(1925);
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
    let mut facts = Changes::new();
    let mut put = |the: &str, of: &str, is: Value| -> Result<()> {
        facts.record(the.parse()?, of.parse()?, is, Cardinality::Many);
        Ok(())
    };
    // `c:big` holds 20,000 entries, 1,000 others 20 each, and `c:1` one.
    let long = |at: usize| Value::String(format!("{at:0>60}"));
    for at in 0..20_000 {
        put(&format!("xyz.m.e/k{at}"), "c:big", long(at))?;
    }
    for of in 0..1_000 {
        for at in 0..20 {
            put(&format!("xyz.m.e/k{at}"), &format!("id:{of}"), long(at))?;
        }
    }
    put("xyz.m.e/a", "c:1", Value::from(3u32))?;
    for of in ["c:1", "c:big", "id:1", "id:2", "id:500"] {
        put("xyz.m/b", of, Value::from(1u32))?;
    }
    for of in 0..100 {
        put("xyz.m/h", &format!("id:{of}"), Value::from(1u32))?;
    }
    for at in 0..4_000 {
        put(&format!("other.n{at}/x"), &format!("zz:{at}"), long(at))?;
    }
    upstream
        .transaction()
        .integrate(facts)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    for (at, unless) in RULES.iter().enumerate() {
        let mut writer = Analyzer::new()?;
        let text = format!("{} (deduce (?x :o/x{at}* ?v) (?x :m/b* ?v) {unless})", claims());
        let checked = check(&writer, &text);
        match dialog_notation::apply(&mut writer, &upstream, &checked, &operator).await {
            Ok(_) => println!("YT stored {at} {unless}"),
            Err(error) => println!("YT not stored {at} {unless}: {error:?}"),
        }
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
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() { anyhow::bail!("refused: {}", refused.message); }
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


const RULES: [&str; 4] = [
    "",
    "(unless (?x :m/a* 3))",
    "(unless (?x :m/e* {:a 3}))",
    "(unless (?x :m/e* {_ 3}))",
];

/// What each read costs cold.
#[tokio::test(start_paused = true)]
async fn zz_deny_trips() -> Result<()> {
    let _alone = REMOTE.lock().await;
    let mut texts = Vec::new();
    for at in 0..4 {
        for x in ["c:1", "c:big", "?x"] {
            texts.push(format!("(select ({x} :o/x{at}* ?v))"));
        }
    }
    for x in ["c:big", "?x"] {
        for unless in ["(unless (X :m/a* 3))", "(unless (X :m/e* {:a 3}))", "(unless (X :m/e* {:k7 3}))"] {
            texts.push(format!("(select ({x} :m/b* ?v) {})", unless.replace('X', x)));
        }
    }
    for cost in 0..texts.len() {
        // All in one site.
        let _ = cost;
    }
    let runs: Vec<(&str, Range<u64>)> = texts.iter().map(|text| (text.as_str(), 0..0)).collect();
    for (text, cost) in texts.iter().zip(costs_failing(&runs, 1).await?) {
        let rows: usize = cost.answers.iter().map(Vec::len).sum();
        println!("YT {text} | trips {} requests {} rows {rows} failed {}", cost.trips, cost.requests, cost.failed);
    }
    Ok(())
}
