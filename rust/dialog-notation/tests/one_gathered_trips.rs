//! What a gather costs where it is read for one thing by a replica that holds
//! none of the database: the group of that thing is found and folded, and no
//! other (#2715).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, apply, check_on};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

const CLAIMS: &str = "(concept :s/name :the p.s/name :as text)
    (concept :i/shop :the p.i/shop :as entity) (concept :i/amt :the p.i/amt :as integer)
    (concept :i/at :the p.i/at :as natural) (concept :i/tag :the p.i/tag :as keyword)
    (concept :i/note :the p.i/note :as text)";

fn claims() -> String {
    let concluded = (0..KINDS.len()).map(|at| format!("(concept :o/c{at} :the p.o/c{at} :as any)"));
    concluded.fold(CLAIMS.to_string(), |claims, claim| claims + &claim)
}

/// What each rule gathers of a shop, and what it asks of an item.
const KINDS: [(&str, &str); 11] = [
    ("(count ?item)", ""),
    ("(count ?item)", "(?item :i/amt* ?a) (?a > 2)"),
    ("(count ?item)", "(?item :i/at ?at) (?at > 50)"),
    ("(count ?item)", "(?item :i/tag* :x)"),
    ("(distinct ?a)", "(?item :i/amt* ?a) (?a > 2)"),
    ("(max ?a)", "(?item :i/amt* ?a) (?a > 2)"),
    ("(list ?item :by ?at)", "(?item :i/at ?at) (?at > 50)"),
    (
        "?n",
        "(?item :i/amt* ?a) (?a > 2) (?n = (count ?item)) (?n > 1)",
    ),
    (
        "{:n (count ?item) :m (distinct ?a)}",
        "(?item :i/amt* ?a) (?a > 2)",
    ),
    (
        "[... (distinct {:i ?item :tags (count ?g)})]",
        "(?item :i/tag* ?g)",
    ),
    (
        "(list {:i ?item :amts (distinct ?a)} :by ?at)",
        "(?item :i/at ?at) (?at > 50) (?item :i/amt* ?a)",
    ),
];

const ITEMS: usize = 1500;
const SHOPS: usize = ITEMS / 15;

/// The most waves a read for one shop waits for. Folding for every shop takes
/// 11 to 12 where a condition asks something of the items.
const WAVES: u128 = 9;

fn rule(at: usize) -> String {
    let (value, conditions) = KINDS[at];
    format!(
        "(rule (deduce (?shop :o/c{at} {value})) (?shop :s/name _) (?item :i/shop ?shop) {conditions})"
    )
}

/// The items over the shops, with notes that fill blocks.
fn facts() -> Vec<String> {
    let mut facts = Vec::new();
    for shop in 0..SHOPS {
        facts.push(format!("(assert (s:{shop:0>4} :s/name \"n{shop}\"))"));
    }
    for at in 0..ITEMS {
        let item = format!("i:{at:0>4}");
        facts.push(format!("(assert ({item} :i/note \"{at:0>200}\"))"));
        facts.push(format!(
            "(assert ({item} :i/shop s:{:0>4}))",
            (at * 7) % SHOPS
        ));
        facts.push(format!("(assert ({item} :i/amt* {}))", at % 7));
        facts.push(format!("(assert ({item} :i/amt* {}))", at % 4 + 2));
        facts.push(format!("(assert ({item} :i/at {}))", (at * 13) % 97));
        facts.push(format!(
            "(assert ({item} :i/tag* :{}))",
            ["x", "y", "z"][at % 3]
        ));
    }
    facts
}

/// The waves each of `texts` waits for on a replica of its own, which pulled
/// the head and holds no block of the tree, and its rows.
async fn costs(texts: &[String]) -> Result<Vec<(u128, Vec<String>)>> {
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
    let checked = check_on(&author, &upstream, &claims(), &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    let (rules, facts) = ((0..KINDS.len()).map(rule), facts());
    for text in rules.chain(facts.chunks(100).map(|part| part.join(" "))) {
        let checked = check_on(&author, &upstream, &text, &operator).await?;
        assert_eq!(checked.refusals().next(), None, "{text}");
        apply(&mut author, &upstream, &checked, &operator).await?;
    }
    upstream.refresh(&operator).await?;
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
        let queue = Provider::<Speculation>::execute(&session, ()).await;
        queue.set_budget(FetchBudget::ZERO);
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
        let told = check(&analyzer, &claims());
        analyzer.applied(&told);
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);
        let started = tokio::time::Instant::now();
        let answers = answer(&branch, &checked, &session).await;
        let trips = started.elapsed().as_millis();
        simulation::lockstep(false);
        let failed = answers.forms.iter().filter(|form| form.answered.is_err());
        assert_eq!(failed.count(), 0, "{text}");
        let rows = answers
            .forms
            .into_iter()
            .flat_map(|form| form.answered.unwrap_or_default());
        // In lockstep a round of requests is one millisecond.
        costs.push((trips, rows.map(|row| row.to_string()).collect()));
    }
    Ok(costs)
}

/// A gather read for one shop answers as it does for that shop among all, and
/// waits no longer for what a condition asks of the items.
#[tokio::test(start_paused = true)]
async fn it_gathers_for_the_one_thing_asked_for() -> Result<()> {
    let _alone = simulation::counting().await;
    let texts: Vec<String> = (0..KINDS.len())
        .flat_map(|at| ["?e", "s:0003"].map(|of| format!("(select ({of} :o/c{at} ?v))")))
        .collect();
    let costs = costs(&texts).await?;
    for (at, pair) in costs.chunks(2).enumerate() {
        let [(_, all), (waves, one)] = pair else {
            unreachable!("two reads of each");
        };
        let of_it = all.iter().filter(|row| row.starts_with("(s:0003 "));
        let of_it: Vec<&String> = of_it.collect();
        assert_eq!(of_it.len(), 1, "{:?}", KINDS[at]);
        assert_eq!(one.iter().collect::<Vec<_>>(), of_it, "{:?}", KINDS[at]);
        assert!(*waves <= WAVES, "{:?} waits for {waves} waves", KINDS[at]);
    }
    Ok(())
}
