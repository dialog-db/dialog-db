//! What a commit costs a replica that holds none of the tree but its root,
//! as another peer pushed it: what its facts read of their cells is asked for
//! together (dialog-db/dialog-db#1603).
//!
//! Native only, as the whole harness is. One test, since the count is of the
//! process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, FetchBudget, Speculation, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, ConnectedReplica, Download, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

/// The documents upstream holds, each with a body.
const DOCUMENTS: usize = 6_000;

type Operator = Peer<VolatileSpace, Session>;

/// The replica of `subject` served at `address`, as `operator` reaches it
/// through a contact, the peer `vault`.
async fn connect(
    address: SiteAddress,
    vault: &Did,
    subject: Did,
    operator: &Operator,
) -> Result<ConnectedReplica> {
    contact(vault)
        .add_address(address)
        .name("origin")
        .perform(operator)
        .await?;
    Ok(contact("origin")
        .connect()
        .repository(subject)
        .open()
        .perform(operator)
        .await?)
}

/// What a commit does to each of the documents it writes to.
#[derive(Clone, Copy, Debug)]
enum Write {
    /// Asserts a fact of another attribute.
    New,
    /// Replaces the body.
    Replace,
    /// Retracts the body.
    Retract,
}

fn body(document: usize) -> Value {
    Value::String(format!("{document:0>200}"))
}

/// `write` to `writes` documents, spread over all.
fn facts(writes: usize, write: Write) -> Result<Changes> {
    let mut changes = Changes::new();
    for at in 0..writes {
        let document = at * (DOCUMENTS / writes);
        let of = format!("doc:{document}").parse()?;
        let the = "doc/body".parse()?;
        match write {
            Write::New => {
                changes.associate("doc/note".parse()?, of, body(at), Cardinality::Many);
            }
            Write::Replace => {
                let is = Value::String(format!("new {at:0>200}"));
                changes.associate(the, of, is, Cardinality::One);
            }
            Write::Retract => changes.dissociate(the, of, body(document)),
        }
    }
    Ok(changes)
}

/// The body of every document.
fn bodies() -> Result<Changes> {
    let mut changes = Changes::new();
    for document in 0..DOCUMENTS {
        let of = format!("doc:{document}").parse()?;
        changes.associate("doc/body".parse()?, of, body(document), Cardinality::Many);
    }
    Ok(changes)
}

async fn write(branch: &Branch, operator: &Operator, changes: Changes) -> Result<()> {
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// The round trips of a commit of `writes` facts, and the blocks it asked for.
async fn cost(writes: usize, ahead: bool, how: Write) -> Result<(u64, u64)> {
    let seed = Seed::new(1_603);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("commit"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("commit"));
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let remote = connect(address.clone(), &vault, repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    write(&upstream, &operator, bodies()?).await?;
    upstream.push().perform(&operator).await?;

    let joiner = Seed::new(9_419);
    let (session, peer) = joiner.session_with_peer().await;
    if !ahead {
        Provider::<Speculation>::execute(&session, ())
            .await
            .set_budget(FetchBudget::ZERO);
    }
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
        .space(joiner.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect(address, &vault, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("adopts")?;

    simulation::lockstep(true);
    let at = simulation::longest_chain();
    let before = simulation::get_ledger();
    write(&branch, &session, facts(writes, how)?).await?;
    let trips = simulation::longest_chain() - at;
    let gets = simulation::get_ledger().since(&before);
    simulation::lockstep(false);
    Ok((trips, gets.unique_blocks()))
}

#[tokio::test(start_paused = true)]
async fn it_reads_for_the_facts_of_a_commit_together() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    // A commit now and then takes a trip more than usual, for the order its
    // answers come in, so the limits leave room. Read for one fact after
    // another, ten facts took 15, a hundred 33 and a thousand 37 or more.
    let mut over = Vec::new();
    for (writes, most) in [
        (1, [7, 8, 7]),
        (10, [8, 9, 8]),
        (100, [10, 12, 11]),
        (1_000, [15, 22, 18]),
    ] {
        for (how, most) in [Write::New, Write::Replace, Write::Retract]
            .into_iter()
            .zip(most)
        {
            for ahead in [true, false] {
                let (trips, blocks) = cost(writes, ahead, how).await?;
                let case = format!("{how:?}, {writes} facts, read-ahead {ahead}");
                println!("{case}: {trips} round trips, {blocks} blocks");
                if trips > most {
                    over.push(format!("{case}: {trips} round trips, at most {most}"));
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
