//! A notebook's repository kept on the filesystem, under a directory,
//! so that it opens again, with what it held, after a restart. Native
//! only: the filesystem provider is the native one.

use std::path::Path;

use dialog_capability::Subject;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, RepositoryExt as _};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal as _;

/// The peer a notebook is kept by, under `root`: its key and its
/// spaces are files there, so the same peer opens again.
const PEER: &str = "notebook";

/// The repository the notebook is a branch of.
const REPOSITORY: &str = "notebook";

/// A session on the peer kept under `root`, and the `main` branch of its
/// notebook repository: made the first time, opened again after.
pub async fn open(root: &Path) -> anyhow::Result<(Peer<NativeSpace, Session>, Branch)> {
    let (session, repo) = repository(root).await?;
    let branch = repo.branch("main").open().perform(&session).await?;
    Ok((session, branch))
}

/// A session on the peer kept under `root`, and its notebook repository:
/// made the first time, opened again after.
pub async fn repository(
    root: &Path,
) -> anyhow::Result<(Peer<NativeSpace, Session>, dialog_repository::Repository)> {
    let base = Directory::At(root.to_string_lossy().into_owned());
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let credential = dialog_peer::OpenCredential::open(PEER)
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), PEER))
        .with(storage)
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    onboard(&peer).await?;
    let session = peer
        .session(b"notebook")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    let repo = peer.space(REPOSITORY).open().perform(&session).await?;
    Ok((session, repo))
}
