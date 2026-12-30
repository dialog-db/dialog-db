//! The round trips a replica that holds none of the database waits for to
//! read its paths.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of. What the paths open is held on both
//! by `paths.rs`.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::fmt::Write as _;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_router::Paths;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

/// What a replica waits for to read `pages` pages, in round trips and in
/// requests.
async fn cost(pages: usize) -> Result<(u128, u64)> {
    simulation::configure(None);
    let seed = Seed::new(2596);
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
    let mut text = String::from("(concept :page/path :the router.dialog/path :as any)\n");
    for at in 0..pages {
        writeln!(text, "(concept :p{at}/page :the app.p{at}/page :as text)")?;
        writeln!(text, "(assert (:p{at}/page :page/path '[:p{at} ?note]))")?;
    }
    let mut analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &text);
    assert_eq!(checked.refusals().next(), None);
    apply(&mut analyzer, &upstream, &checked, &operator).await?;
    upstream.refresh(&operator).await?;
    // What else a space holds, so that the pages are a small part of it.
    let mut facts = Changes::new();
    for at in 0..8_000 {
        facts.record(
            format!("app.k{}/v", at % 400).parse()?,
            format!("id:{at}").parse()?,
            Value::String(format!("{at:0>200}")),
            Cardinality::Many,
        );
    }
    let written = upstream.transaction().integrate(facts).commit().publish();
    written.perform(&operator).await?;
    upstream.refresh(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = Seed::new(2597).session_with_peer().await;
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

    simulation::lockstep(true);
    simulation::reset_tally();
    let (started, tally) = (tokio::time::Instant::now(), simulation::tally());
    let paths = Paths::of(&branch, &session).await?;
    // In lockstep a round of requests is one millisecond.
    let trips = started.elapsed().as_millis();
    let requests = simulation::tally().since(&tally).total().0;
    simulation::lockstep(false);
    let last = format!("/p{}/a", pages - 1);
    assert!(paths.open(&last).is_some());
    Ok((trips, requests))
}

/// The pages are read together, so the trips are those of a walk down the tree
/// and not of a page: 3 for 20 pages and 4 for 200, whose facts lie in more
/// than one leaf.
#[tokio::test(start_paused = true)]
async fn it_reads_many_pages_in_the_trips_of_a_few() -> Result<()> {
    let _alone = simulation::counting().await;
    let (few, many) = (cost(20).await?, cost(200).await?);
    // Seen with `--nocapture`.
    println!("20 pages: {few:?}, 200 pages: {many:?}");
    assert!(
        many.0 <= few.0 + 1,
        "20 pages: {few:?}, 200 pages: {many:?}"
    );
    Ok(())
}
