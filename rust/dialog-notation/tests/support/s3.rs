//! Two peers, each with a store of its own, syncing one repository
//! through a local S3 server a test provisions natively
//! (`#[dialog_common::test]` with an `S3Address`, behind
//! `integration-tests`).

use anyhow::Result;
use dialog_capability::Subject;
use dialog_effects::storage::Location;
use dialog_peer::helpers::{open_peer, test_storage, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_s3::helpers::S3Address;
use dialog_remote_s3::{Address as S3SiteAddress, S3Credential};
use dialog_repository::{Branch, RepositoryExt as _, contact};
use dialog_storage::provider::storage::VolatileSpace;
use dialog_varsig::Did;

/// The DID a peer reached at `address` goes by: `did:web` of the
/// endpoint's origin, the bucket a path segment for a path-style
/// endpoint. Worked out here as `dialog-repository`'s `peer_did` does,
/// which is private to it: an application is given a peer's DID, and a
/// test of a provisioned server has only its address.
fn peer(address: &S3SiteAddress) -> Result<Did> {
    let endpoint = address.endpoint();
    let host = endpoint
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("no host in {endpoint}"))?;
    let mut did = match endpoint.port() {
        Some(port) => format!("did:web:{host}%3A{port}"),
        None => format!("did:web:{host}"),
    };
    if address.path_style() {
        did.push(':');
        did.push_str(address.bucket());
    }
    Ok(did.parse()?)
}

/// A peer with a store of its own, its session, and the `main` branch of
/// the repository `subject` (its own new one where `subject` is `None`),
/// pushing to and pulling from that repository on the S3 server; and the
/// repository's subject, for the next peer to join.
pub async fn joined(
    s3: &S3Address,
    subject: Option<Did>,
) -> Result<(Peer<VolatileSpace, Session>, Branch, Did)> {
    let profile = open_peer(test_storage().await, Location::profile(unique_name("peer"))).await?;
    let operator = profile
        .session(b"test")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    let repo = profile
        .space(unique_name("notes"))
        .open()
        .perform(&operator)
        .await?;
    let subject = subject.unwrap_or_else(|| repo.did());
    let site = S3SiteAddress::builder(&s3.endpoint)
        .region("us-east-1")
        .bucket(&s3.bucket)
        .build()?;
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let did = peer(&site)?;
    contact(&did)
        .add_address(site)
        .name("origin")
        .perform(&operator)
        .await?;
    let origin = contact(&did)
        .connect()
        .repository(subject.clone())
        .open()
        .perform(&operator)
        .await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let remote = origin.branch("main").open().perform(&operator).await?;
    branch.set_upstream(remote).perform(&operator).await?;
    Ok((operator, branch, subject))
}
