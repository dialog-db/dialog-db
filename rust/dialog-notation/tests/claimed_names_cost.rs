//! What reading a document against the claims a database holds costs a
//! replica that has fetched none of it (#1484): nothing where the document
//! claims every name it uses, and otherwise as many round trips one after
//! another for many names as for one.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, apply, check, check_on};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::Counting;
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Held by a test that fetches from the simulated remote: its requests are
/// counted for the process.
pub(crate) static REMOTE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
    format!("(claim (:k{at}/v text) :app.k{at}/v)\n")
}

fn select(at: usize) -> String {
    format!("(select (?t :k{at}/v ?x))\n")
}

/// What checking `text` costs a replica that pulled a branch of [`HELD`]
/// claims and holds none of its tree, and how many claims it took.
async fn cost(text: &str) -> Result<(Cost, usize)> {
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
    let checked = check(&author, &held);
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
    env.reset();
    let checked = check_on(&analyzer, &branch, text, &env).await?;
    let cost = Cost {
        read: env.block_reads(),
        fetched: env.count("Hydrate"),
        serial: env.longest_serial_fetch_run(),
        together: env.peak_forks_in_flight(),
    };
    assert_eq!(checked.refusals().next(), None);
    Ok((cost, checked.taken().len()))
}

/// A document that claims every name it uses reads nothing of the database.
#[dialog_common::test]
async fn it_asks_nothing_for_a_document_that_claims_its_own_names() -> Result<()> {
    let _alone = REMOTE.lock().await;
    let own: String = (0..16).map(|at| claim(at) + &select(at)).collect();
    let (cost, taken) = cost(&own).await?;
    assert_eq!((cost.read, cost.fetched, taken), (0, 0, 0));
    Ok(())
}

/// Sixteen names cost no more round trips one after another than one name
/// does: all are asked for together, and then every claim found.
#[dialog_common::test]
async fn it_asks_for_every_name_together() -> Result<()> {
    let _alone = REMOTE.lock().await;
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
        many.fetched <= one.fetched + 15 * 5,
        "a further name is three fetches, down to the claim, and two to see that no concept is \
         called it: {many:?} against {one:?}"
    );
    Ok(())
}
