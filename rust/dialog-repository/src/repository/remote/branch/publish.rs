//! Publish command for remote branches.

use crate::{
    ConnectedBranch, PublishError, PublishRemoteBranchError, REGISTRY, RemoteSite, Revision,
};
use dialog_capability::{Fork, Provider};
use dialog_common::ConditionalSync;
use dialog_effects::memory::{Current, Publish, Version};

/// Command to publish a revision to the remote.
///
/// Publishes the revision to the remote memory via Fork and persists the
/// new remote edition to the local snapshot cache.
///
/// The cache is written against the edition this handle last saw, not
/// read again first, unlike [`ObserveRemoteBranch`](super::ObserveRemoteBranch):
/// what is written is what the remote answered, not a head ordered against
/// the one recorded, so writing it over a newer head recorded through
/// another handle would move the record back. A pull or push opens the
/// handle for the one operation, so only a write to the same cache in
/// between is refused, as a version mismatch, and the next fetch records
/// where the remote stands.
pub struct PublishRemoteBranch<'a> {
    branch: &'a ConnectedBranch,
    revision: Revision,
    /// The version of the remote's head to replace, when it is one this
    /// release does not take, which the upstream cell does not hold.
    over: Option<Version>,
}

impl<'a> PublishRemoteBranch<'a> {
    /// Create a new publish command.
    pub fn new(branch: &'a ConnectedBranch, revision: Revision) -> Self {
        Self {
            branch,
            revision,
            over: None,
        }
    }

    /// Replace the head at `version`, one [examined](super::FetchRemoteBranch::examine)
    /// as damaged. A remote that has moved since refuses it.
    pub(crate) fn over(mut self, version: Option<Version>) -> Self {
        self.over = version;
        self
    }

    /// Execute the publish. A revision that awaits a migration, by what its
    /// own head says, is refused as a push of it is, and nothing is sent. The
    /// head of a [`REGISTRY`] does not say it.
    pub async fn perform<Env>(self, env: &Env) -> Result<(), PublishRemoteBranchError>
    where
        Env: Provider<Fork<RemoteSite, Publish>> + Provider<Publish> + ConditionalSync,
    {
        if self.branch.name() != REGISTRY && self.revision.format.await_migration() {
            return Err(PublishRemoteBranchError::NeedsMigration);
        }

        // Publish to the upstream via fork. The in-memory upstream cell
        // picks up the new CAS edition internally; we then snapshot it
        // below.
        let remote = self.branch.repository().connection(env);
        let upstream = self.branch.upstream();
        let when = self.over.or_else(|| upstream.version());
        upstream
            .publish(self.revision)
            .expecting(when, &remote)
            .await?;

        // Persist the upstream edition so that a future open/load can
        // hydrate its in-memory upstream cache without a round trip.
        let edition = self
            .branch
            .upstream()
            .edition()
            .ok_or(PublishRemoteBranchError::MissingEdition)?;
        // A record refused for one written first through another handle
        // says what the record holds, not what the remote does: the
        // remote took the revision. A caller rebasing onto what the remote
        // holds must not take the record for its head, so the refusal
        // says nothing of the cell.
        self.branch
            .cache()
            .publish(edition)
            .perform(env)
            .await
            .map_err(|error| match error {
                PublishError::VersionMismatch { expected, .. } => PublishError::VersionMismatch {
                    expected,
                    current: Current::Unknown,
                },
                error => error,
            })?;

        Ok(())
    }
}
