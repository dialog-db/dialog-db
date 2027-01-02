//! What reading a document against the claims a database holds costs a
//! replica that has fetched none of it (#1484): nothing where the document
//! claims every name it uses, and otherwise as many round trips one after
//! another for many names as for one.

use std::time::Duration;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_common::time::Instant;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, Checked, apply, check, check_on};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::helpers::Counting;
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many claims the database holds, and facts beside them.
const HELD: usize = 400;

/// What one check cost.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Cost {
    /// Blocks read from the replica's own store.
    read: u64,
    /// Fetches asked of the peer. Reads that ask for one block at one time
    /// each count here, and the peer shares the fetch among them.
    fetched: u64,
    /// The most fetches made one after another, each alone.
    serial: usize,
    /// The most fetches open together.
    together: usize,
}

fn claim(at: usize) -> String {
    format!("(concept :k{at}/v :the app.k{at}/v :as text)\n")
}

fn select(at: usize) -> String {
    format!("(select (?t :k{at}/v ?x))\n")
}

/// What checking `text` costs a replica that pulled a branch of [`HELD`]
/// claims and holds none of its tree, and how many claims it took.
async fn checked(text: &str) -> Result<(Cost, Checked)> {
    checked_after(None, text).await
}

/// [`checked`] of `text`, by a replica that has checked `first` where there is
/// one, and then loses the network: what it asks for never comes.
async fn checked_after(first: Option<&str>, text: &str) -> Result<(Cost, Checked)> {
    let seed = Seed::new(1484);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("claimed"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("claimed"));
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
    // Any DID names the peer at an address: it is this one's contact.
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
    let mut held: String = (0..HELD).map(claim).collect();
    for at in 0..HELD {
        held.push_str(&format!("(assert (id:{at} :k{at}/v \"{at:0>400}\"))\n"));
    }
    let mut author = Analyzer::new()?;
    let checked = check(&author, &upstream, &held, &operator).await?;
    apply(&mut author, &upstream, &checked, &operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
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
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    origin
        .clone()
        .add_address(address)
        .name("origin")
        .perform(&session)
        .await?;
    let remote = origin
        .connect()
        .repository(repository.did())
        .open()
        .perform(&session)
        .await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = remote.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;

    let analyzer = Analyzer::new()?;
    if let Some(first) = first {
        check_on(&analyzer, &branch, first, &env).await?;
        #[cfg(not(target_arch = "wasm32"))]
        simulation::configure(Some(
            simulation::NetworkShape::parse("latency=3600s").map_err(anyhow::Error::msg)?,
        ));
    }
    env.reset();
    let started = Instant::now();
    let checked = check_on(&analyzer, &branch, text, &env).await;
    #[cfg(not(target_arch = "wasm32"))]
    simulation::configure(None);
    let checked = checked?;
    let took = started.elapsed();
    if first.is_some() {
        anyhow::ensure!(took < Duration::from_secs(5), "it waited for {took:?}");
    }
    let cost = Cost {
        read: env.block_reads(),
        fetched: env.count("Hydrate"),
        serial: env.longest_serial_fetch_run(),
        together: env.peak_forks_in_flight(),
    };
    Ok((cost, checked))
}

/// What [`checked`] costs, and how many names it took, of a text that is
/// accepted.
async fn cost(text: &str) -> Result<(Cost, usize)> {
    let (cost, checked) = checked(text).await?;
    assert_eq!(checked.refusals().next(), None);
    Ok((cost, checked.taken().len()))
}

/// A document that claims every name it uses reads nothing of the database.
#[dialog_common::test]
async fn it_asks_nothing_for_a_document_that_claims_its_own_names() -> Result<()> {
    let _alone = simulation::counting().await;
    let own: String = (0..16).map(|at| claim(at) + &select(at)).collect();
    let (cost, taken) = cost(&own).await?;
    assert_eq!((cost.read, cost.fetched, taken), (0, 0, 0));
    Ok(())
}

/// Sixteen names cost no more round trips one after another than one name
/// does: all are asked for together.
#[dialog_common::test]
async fn it_asks_for_every_name_together() -> Result<()> {
    let _alone = simulation::counting().await;
    let (one, taken) = cost(&select(7)).await?;
    assert_eq!(taken, 1);
    let names: String = (0..16).map(|at| select(at * 23)).collect();
    let (many, taken) = cost(&names).await?;
    assert_eq!(taken, 16);
    assert!(one.fetched > 0, "the replica held nothing: {one:?}");
    assert!(
        many.together >= one.together + 15,
        "a fetch of each name is open at once: {many:?} against {one:?}"
    );
    assert!(many.serial <= one.serial, "{many:?} against {one:?}");
    assert!(
        many.fetched <= one.fetched + 15 * 2,
        "a further name is two fetches, down to the claim: {many:?} against {one:?}"
    );
    Ok(())
}

/// A text refused for a name nothing declares reads the names the database
/// holds, all at once, to ask which is meant. An accepted one reads none of
/// them: the tests above hold what it costs.
#[dialog_common::test]
async fn it_reads_every_name_for_a_refused_one() -> Result<()> {
    let _alone = simulation::counting().await;
    let (one, _) = cost(&select(7)).await?;
    let (refused, checked) = checked("(select (?t :k7/size ?x))").await?;
    assert_eq!(checked.refusals().count(), 1);
    assert!(
        refused.fetched > one.fetched,
        "the names are asked for: {refused:?} against {one:?}"
    );
    assert!(
        refused.serial <= one.serial && refused.fetched <= one.fetched + 4,
        "the names are fetched side by side: {refused:?} against {one:?}"
    );
    Ok(())
}

/// A replica that holds what the check needs, and not the names, says a
/// refusal where the network never answers: without a suggestion, and within
/// five seconds. Native only, where the simulated network can be made to hang.
/// In a browser the same race is run against the platform's timer, and
/// `undeclared_names::it_asks_whether_a_stored_name_is_meant` runs its other
/// side there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_without_a_suggestion_where_the_network_hangs() -> Result<()> {
    let _alone = simulation::counting().await;
    let text = "(select (?t :k7/size ?x))";
    let (cost, checked) = checked_after(Some(&select(7)), text).await?;
    let said: Vec<_> = checked.refusals().map(|it| it.message.as_str()).collect();
    assert_eq!(
        said,
        [
            ":k7/size is a relation no concept declares: declare it, `(concept :k7/size :the \
             domain.name/size :as text)`"
        ]
    );
    assert!(cost.fetched > 0, "the names were asked for: {cost:?}");
    Ok(())
}
