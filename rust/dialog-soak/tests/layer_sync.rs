//! What a sync costs a replica that holds none of the tree but its root,
//! where it and another replica both wrote to a durable layer: the push at
//! its end does not ask the remote for the layer's tree, which the remote
//! has served it in the same sync (dialog-db/dialog-db#1348).
//!
//! No scenario of the Replication gate syncs a layer yet, so this test is
//! what holds the count. Native only, as the whole harness is. One test,
//! since the count is of the process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::ops::Range;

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
    Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, RepositoryExt as _,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

/// The documents upstream holds in each layer, each with a body.
const DOCUMENTS: usize = 1_500;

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

/// A body of each of `documents`, in each of `layers` durable layers.
fn bodies(layers: usize, documents: Range<usize>, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    for layer in 0..layers {
        for at in documents.clone() {
            changes.associate_in(
                format!("memory:layer-{layer}").parse()?,
                "doc/body".parse()?,
                format!("doc:{at}").parse()?,
                Value::String(format!("{is} {at:0>200}")),
                Cardinality::One,
            );
        }
    }
    Ok(changes)
}

async fn write(branch: &Branch, operator: &Operator, changes: Changes) -> Result<()> {
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

async fn sync(branch: &Branch, operator: &Operator) -> Result<()> {
    branch
        .stack()
        .perform(operator)
        .await?
        .sync(Download::MinimalRanges)
        .perform(operator)
        .await?;
    Ok(())
}

/// The round trips of the sync of a replica that wrote to each of `layers`
/// layers, as another did, with the blocks it asked for and how many of
/// those requests were for a block it had asked for before.
async fn cost(layers: usize, ahead: bool) -> Result<(u64, u64, u64)> {
    let seed = Seed::new(1_348);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("layers"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("layers"));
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
    let mut declared = upstream.transaction();
    for layer in 0..layers {
        declared = declared.assert(LayerDeclaration::new(
            format!("memory:layer-{layer}").parse()?,
            LayerType::Branch,
        ));
    }
    declared.commit().publish().perform(&operator).await?;
    write(&upstream, &operator, bodies(layers, 0..DOCUMENTS, "first")?).await?;
    sync(&upstream, &operator).await?;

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
    write(&branch, &session, bodies(layers, 3..4, "own")?).await?;
    write(&upstream, &operator, bodies(layers, 700..701, "theirs")?).await?;
    sync(&upstream, &operator).await?;

    simulation::lockstep(true);
    let at = simulation::longest_chain();
    let before = simulation::get_ledger();
    sync(&branch, &session).await?;
    let trips = simulation::longest_chain() - at;
    let gets = simulation::get_ledger().since(&before);
    simulation::lockstep(false);
    Ok((trips, gets.unique_blocks(), gets.duplicate_requests()))
}

#[tokio::test(start_paused = true)]
async fn it_syncs_layers_without_asking_for_a_tree_twice() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    // A sync now and then takes a trip more than usual, for the order its
    // answers come in: usually 12, 22 and 57. Where every push asked for a
    // tree again, they were 13, 25 and 67.
    let mut over = Vec::new();
    for (layers, most) in [(1, 12), (3, 24), (10, 66)] {
        for ahead in [true, false] {
            let (trips, blocks, again) = cost(layers, ahead).await?;
            let case = format!("{layers} layers, read-ahead {ahead}");
            println!("{case}: {trips} round trips, {blocks} blocks, {again} asked for again");
            if trips > most || again > 0 {
                over.push(format!(
                    "{case}: {trips} round trips, at most {most}, {again} blocks again"
                ));
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
