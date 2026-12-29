//! What a join of two written values costs a replica that holds none of the
//! database: it begins with the value that fewest entities have, whichever
//! relation holds it (#2292).
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. That each read a join can begin
//! with finds the same rows is held on both in `dialog-query`
//! (`it_finds_the_same_rows_whichever_read_a_join_begins_with`).
#![cfg(not(target_arch = "wasm32"))]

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
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

const CONCEPTS: &str = "(concept :a/v :the app.a/v :as any)
     (concept :b/v :the app.b/v :as any)
     (concept :c/v :the app.c/v :as any)";

/// What the entity at `at` has of each relation. Of `app.a/v` and `app.b/v`
/// one in eight has 4 and every entity a number and a text of its own; of
/// `app.c/v` one in eight has 5.
fn held(at: usize) -> Vec<(&'static str, Value)> {
    let own = at as u128 + 100;
    let mut held = vec![
        ("app.a/v", Value::from(own)),
        ("app.b/v", Value::from(own)),
        ("app.a/v", Value::String(format!("t{own}"))),
        ("app.b/v", Value::String(format!("t{own}"))),
    ];
    if at % 8 == 0 {
        held.push(("app.a/v", Value::from(4u128)));
        held.push(("app.b/v", Value::from(4u128)));
        held.push(("app.c/v", Value::from(5u128)));
        held.push(("app.a/v", Value::String("most".into())));
        held.push(("app.b/v", Value::String("most".into())));
    }
    held
}

/// The trips one after another that each of `texts` takes a replica of its
/// own, which pulled the head and holds no block of the tree, and its rows.
async fn trips(entities: usize, texts: &[&str]) -> Result<Vec<(u128, Vec<String>)>> {
    simulation::configure(None);
    let seed = Seed::new(2292);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("rarer"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("rarer"));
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
    let checked = check_on(&author, &upstream, CONCEPTS, &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut facts = Changes::new();
    for at in 0..entities {
        for (relation, value) in held(at) {
            let of = format!("id:{at:0>5}").parse()?;
            facts.record(relation.parse()?, of, value, Cardinality::Many);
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
    upstream.push().perform(&operator).await?.context("push")?;

    let mut told = Vec::with_capacity(texts.len());
    for text in texts {
        let (session, peer) = Seed::new(2293).session_with_peer().await;
        let access = repository
            .access()
            .claim(&repository)
            .delegate(peer.did())
            .perform(&operator)
            .await?;
        peer.access().save(access).perform(&session).await?;
        // Only what is asked for, so that each trip is one the join waits for.
        Provider::<dialog_corpus::Speculation>::execute(&session, ())
            .await
            .set_budget(dialog_corpus::FetchBudget::ZERO);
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
        analyzer.applied(&check(&analyzer, CONCEPTS));
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None, "{text}");
        simulation::lockstep(true);
        let started = tokio::time::Instant::now();
        let answered = Box::pin(answer(&branch, &checked, &session)).await;
        // In lockstep a round of requests is one millisecond.
        let trips = started.elapsed().as_millis();
        simulation::lockstep(false);
        let mut rows: Vec<String> = Vec::new();
        for form in answered.forms {
            rows.extend(
                form.answered
                    .unwrap_or_default()
                    .iter()
                    .map(ToString::to_string),
            );
        }
        told.push((trips, rows));
    }
    Ok(told)
}

/// A join of a value that an eighth of the entities have with one that a
/// single entity has waits for as many trips whichever relation has the
/// rarer, as many entities as there are, and in either written order.
#[tokio::test(start_paused = true)]
async fn it_waits_as_long_whichever_relation_has_the_rarer_value() -> Result<()> {
    let _alone = simulation::counting().await;
    let joins = [
        // 900 is of the entity at 800, which has 4 as well.
        "(select (?p :a/v* 4) (?p :b/v* 900))",
        "(select (?p :a/v* 900) (?p :b/v* 4))",
        "(select (?p :b/v* 900) (?p :a/v* 4))",
        "(select (?p :b/v* 4) (?p :a/v* 900))",
        "(select (?p :a/v* \"most\") (?p :b/v* \"t900\"))",
        "(select (?p :a/v* \"t900\") (?p :b/v* \"most\"))",
        "(select (?p :a/v* 4) (?p :c/v* 5) (?p :b/v* 900))",
        "(select (?p :b/v* 4) (?p :c/v* 5) (?p :a/v* 900))",
    ];
    let mut counted = Vec::new();
    for entities in [4_000, 16_000] {
        counted.push((entities, trips(entities, &joins).await?));
    }
    for (entities, told) in &counted {
        for (text, (trips, rows)) in joins.iter().zip(told) {
            println!("{entities} {text}: {trips} trips, {rows:?}");
        }
    }
    for (entities, told) in &counted {
        for (text, (trips, rows)) in joins.iter().zip(told) {
            assert_eq!(rows.len(), 1, "{entities} {text}: {rows:?}");
            assert!(*trips <= 3, "{entities} {text}: {trips} trips");
        }
    }
    Ok(())
}
