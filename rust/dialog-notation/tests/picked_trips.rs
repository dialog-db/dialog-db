//! How many round trips a cold replica waits for to read what `(max ?v)`
//! picks beside another read of the same entities (#1814): no more than one
//! beyond the same select of every value. The picks were looked up a group of
//! entities at a time, each group after the one before it.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. `picked_beside.rs` holds what is
//! picked on both.
#![cfg(not(target_arch = "wasm32"))]
// Seeds with the one-shot commit.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, FetchBudget, Speculation, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, compiler::check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

/// Enough entities for several groups of lookups, each of blocks of its own.
const ENTITIES: usize = 1_500;

const CLAIMS: &str = "
(concept :p/n :the app.p/n :as natural)
(concept :p/m :the app.p/m :as natural)
";

/// The round trips each of `selects` waits for one after another, each on a
/// replica of its own that pulled the head and holds no block of the tree,
/// and how many rows it answers.
async fn costs(selects: &[&str], ahead: bool) -> Result<Vec<(u128, usize)>> {
    simulation::configure(None);
    let seed = Seed::new(1814);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("picked"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("picked"));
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
    for at in 0..ENTITIES {
        let of: dialog_corpus::Entity = format!("p:{at:05}").parse()?;
        let mut hold = |the: &str, is: u128| -> Result<()> {
            let is = Value::UnsignedInt(is);
            facts.record(the.parse()?, of.clone(), is, Cardinality::Many);
            Ok(())
        };
        hold("app.p/n", at as u128)?;
        for value in 0..4 {
            hold("app.p/m", (at * 7 + value * 1_000) as u128)?;
        }
    }
    upstream
        .transaction()
        .integrate(facts)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let mut costs = Vec::with_capacity(selects.len());
    for select in selects {
        let (session, peer) = Seed::new(1815).session_with_peer().await;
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

        if !ahead {
            let queue = Provider::<Speculation>::execute(&session, ()).await;
            queue.set_budget(FetchBudget::ZERO);
        }
        let mut analyzer = Analyzer::new()?;
        let told = check(&analyzer, CLAIMS);
        analyzer.applied(&told);
        let checked = check(&analyzer, select);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);
        let started = tokio::time::Instant::now();
        let answers = answer(&branch, &checked, &session).await;
        // In lockstep a round of requests is one millisecond.
        let trips = started.elapsed().as_millis();
        simulation::lockstep(false);
        let mut rows = 0;
        for form in answers.forms {
            rows += form.answered?.len();
        }
        costs.push((trips, rows));
    }
    Ok(costs)
}

#[tokio::test(start_paused = true)]
async fn it_picks_beside_another_read_within_a_trip_of_reading_both() -> Result<()> {
    let _counted = simulation::counting().await;
    for ahead in [false, true] {
        let costs = costs(
            &[
                "(select (?c :p/n ?k) (?c :p/m* ?v))",
                "(select (?c :p/n ?k) (?c :p/m* (max ?v)))",
                "(select (?c :p/m* (max ?v)) (?c :p/n ?k))",
                "(select (?c :p/n ?k) (?c :p/m* (min ?v)))",
            ],
            ahead,
        )
        .await?;
        let [(both, _), picks @ ..] = &costs[..] else {
            unreachable!("one of each select");
        };
        for (trips, rows) in picks {
            assert_eq!(*rows, ENTITIES);
            assert!(*trips <= both + 1, "ahead {ahead}: {costs:?}");
        }
    }
    Ok(())
}
