//! What a commit costs a replica that holds none of the layers it writes to
//! but their roots: the layers are read together, so its round trips do not
//! grow with them (dialog-db/dialog-db#1620).
//!
//! Native only, as the whole harness is. One test, since the count is of the
//! process.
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

/// The round trips of a commit that replaces `writes` held facts, spread
/// evenly over `layers` layers, on a cold replica, and the blocks it asked
/// for.
async fn cost(writes: usize, layers: usize, ahead: bool) -> Result<(u64, u64)> {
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
    sync(&branch, &session).await?;

    simulation::lockstep(true);
    let at = simulation::longest_chain();
    let before = simulation::get_ledger();
    let mut changes = Changes::new();
    for at in 0..writes {
        // Apart from one another in the layer each falls into.
        let doc = at * layers * (DOCUMENTS / writes.max(layers));
        let of = format!("doc:{}", doc % DOCUMENTS).parse()?;
        let layer = format!("memory:layer-{}", at % layers).parse()?;
        changes.associate_in(
            layer,
            "doc/body".parse()?,
            of,
            Value::String(format!("own {at:0>200}")),
            Cardinality::One,
        );
    }
    write(&branch, &session, changes).await?;
    let trips = simulation::longest_chain() - at;
    let gets = simulation::get_ledger().since(&before);
    simulation::lockstep(false);
    assert_eq!(gets.duplicate_requests(), 0, "no block is asked for twice");
    Ok((trips, gets.unique_blocks()))
}

#[tokio::test(start_paused = true)]
async fn it_reads_for_the_layers_of_a_commit_together() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    // Read for one layer after another, ten facts over ten layers took 40,
    // and a hundred over three 21. The limits leave a trip or two of room
    // for the order the answers come in.
    let mut over = Vec::new();
    for (writes, most) in [(10, [5, 5, 6]), (100, [8, 10, 6]), (1_000, [7, 10, 5])] {
        for (layers, most) in [1, 3, 10].into_iter().zip(most) {
            for ahead in [true, false] {
                let (trips, blocks) = cost(writes, layers, ahead).await?;
                let case = format!("{writes} facts, {layers} layers, read-ahead {ahead}");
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
