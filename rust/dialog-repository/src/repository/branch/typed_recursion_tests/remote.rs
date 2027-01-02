//! A branch and the remote it is pushed to, for the cases about what a
//! replica of it fetches.
//!
//! Native only: the remote is on the filesystem, as that of
//! `stack::separate_stores_tests` is.

use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::unique_name;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;

use super::*;
use crate::helpers::connect;
use crate::{Repository, RepositoryExt as _, SiteAddress};

/// A repository, its branch `main`, and the remote that tracks.
pub(super) struct Shared {
    source: Repository<SignerCredential>,
    pub(super) main: Branch,
    address: SiteAddress,
}

impl Shared {
    pub(super) async fn new<S: PeerSpace>(
        owner: &Peer<S, Session>,
        profile: &Peer<S>,
    ) -> Result<Self> {
        let source = profile
            .space(unique_name("shared-source"))
            .create()
            .perform(owner)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("shared-remote"));
        let site = FileSystem::open(&location).await?;
        source
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(source.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let main = source.branch("main").open().perform(owner).await?;
        let origin = connect("origin", address.clone(), source.did(), owner).await?;
        main.set_upstream(origin.branch("main").open().perform(owner).await?)
            .perform(owner)
            .await?;
        Ok(Shared {
            source,
            main,
            address,
        })
    }

    /// A branch of `operator`'s own store tracking the remote, holding
    /// nothing of it yet.
    pub(super) async fn replica<S: PeerSpace>(
        &self,
        owner: &Peer<S, Session>,
        operator: &Peer<S, Session>,
        profile: &Peer<S>,
    ) -> Result<Branch> {
        let grant = self
            .source
            .access()
            .claim(&self.source)
            .delegate(profile.did())
            .perform(owner)
            .await?;
        profile.access().save(grant).perform(operator).await?;
        let replica = profile
            .space(unique_name("shared-replica"))
            .open()
            .perform(operator)
            .await?;
        let origin = connect("origin", self.address.clone(), self.source.did(), operator).await?;
        let branch = replica.branch("main").open().perform(operator).await?;
        branch
            .set_upstream(origin.branch("main").open().perform(operator).await?)
            .perform(operator)
            .await?;
        Ok(branch)
    }
}
