//! Two replicas of one repository that sync through a folder: the author's,
//! and one that adopts its head and holds none of its blocks, which the tests
//! of what is stored on one and used on the other share.

#![allow(dead_code)]

use anyhow::{Context as _, Result};
use dialog_common::{Held, Holds as _};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, ConnectedReplica, Download, Repository, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Did as Principal;
use std::sync::Arc;

/// The replica of `subject` that the peer at `address` serves, which is neither
/// of the two that sync through it.
pub async fn connect(
    address: &SiteAddress,
    subject: Principal,
    session: &Peer<VolatileSpace, Session>,
) -> Result<ConnectedReplica> {
    let did: Principal = "did:web:origin.test".parse()?;
    (contact(&did).add_address(address.clone()).name("origin"))
        .perform(session)
        .await?;
    let replica = contact(&did).connect().repository(subject).open();
    Ok(replica.perform(session).await?)
}

pub type Env = Peer<VolatileSpace, Session>;

/// A branch that a second replica can follow through a folder.
pub struct Origin {
    /// This test's turn, held by both replicas for as long as either is: no
    /// other test counts the requests of this one as its own.
    turn: Held,
    pub writer: Env,
    pub repository: Repository<SignerCredential>,
    pub address: SiteAddress,
    pub branch: Branch,
}

impl Origin {
    pub async fn new() -> Result<Origin> {
        Origin::taking(Arc::new(simulation::uncounted().await)).await
    }

    /// One whose test counts its requests, which no other test sends any
    /// beside.
    pub async fn counting() -> Result<Origin> {
        Origin::taking(Arc::new(simulation::counting().await)).await
    }

    async fn taking(turn: Held) -> Result<Origin> {
        let (writer, profile) = test_session_with_peer().await;
        writer.hold("turn".into(), turn.clone());
        let repository = (profile.space(unique_name("origin")).create())
            .perform(&writer)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("origin"));
        let site = FileSystem::open(&location).await?;
        (repository.did().credential().key("self"))
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect(&address, repository.did(), &writer).await?;
        let branch = repository.branch("main").open().perform(&writer).await?;
        let served = remote.branch("main").open().perform(&writer).await?;
        branch.set_upstream(served).perform(&writer).await?;
        Ok(Origin {
            turn,
            writer,
            repository,
            address,
            branch,
        })
    }

    /// A replica at the head of the branch, holding none of its blocks.
    pub async fn replica(&self) -> Result<(Env, Branch)> {
        let writer = &self.writer;
        (self.branch.push().perform(writer).await?).context("push")?;
        let (reader, peer) = test_session_with_peer().await;
        reader.hold("turn".into(), self.turn.clone());
        let access = self.repository.access();
        let granted = access.claim(&self.repository).delegate(peer.did());
        peer.access()
            .save(granted.perform(writer).await?)
            .perform(&reader)
            .await?;
        let replica = (peer.space(unique_name("replica")).open())
            .perform(&reader)
            .await?;
        let origin = connect(&self.address, self.repository.did(), &reader).await?;
        let branch = replica.branch("main").open().perform(&reader).await?;
        let tracked = origin.branch("main").open().perform(&reader).await?;
        branch.set_upstream(tracked).perform(&reader).await?;
        (branch.pull(Download::MinimalRanges).perform(&reader))
            .await?
            .context("the replica adopts the head")?;
        Ok((reader, branch))
    }
}
