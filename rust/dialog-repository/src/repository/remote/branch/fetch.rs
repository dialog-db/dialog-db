//! Fetch command for remote branches.

use crate::{ConnectedBranch, FetchRemoteBranchError, RemoteSite, Revision};
use dialog_capability::history::HistoryError;
use dialog_capability::{Fork, Provider};
use dialog_common::{Blake3Hash, ConditionalSync};
use dialog_corpus::DialogCorpusError;
use dialog_effects::memory::{Publish, Resolve, Version};

/// Command to fetch the latest revision from the remote.
///
/// Resolves the remote branch revision via Fork and persists the resulting
/// (revision, edition) pair to the local snapshot cache.
///
/// The cache is written against the edition this handle last saw, not
/// read again first, unlike [`ObserveRemoteBranch`](super::ObserveRemoteBranch):
/// what is written is what the remote answered, not a head ordered against
/// the one recorded, so writing it over a newer head recorded through
/// another handle would move the record back. A pull or push opens the
/// handle for the one operation, so only a write to the same cache in
/// between is refused, as a version mismatch, and the next fetch records
/// where the remote stands.
pub struct FetchRemoteBranch<'a> {
    branch: &'a ConnectedBranch,
}

impl<'a> FetchRemoteBranch<'a> {
    /// Create a new fetch command.
    pub fn new(branch: &'a ConnectedBranch) -> Self {
        Self { branch }
    }

    /// Execute the fetch. A head this release does not take is refused
    /// ([`FetchRemoteBranchError::Fact`]) and not recorded.
    pub async fn perform<Env>(self, env: &Env) -> Result<Option<Revision>, FetchRemoteBranchError>
    where
        Env: Provider<Fork<RemoteSite, Resolve>> + Provider<Publish> + ConditionalSync,
    {
        match self.examine(env).await? {
            Examined::Empty => Ok(None),
            Examined::Sound { revision, .. } => Ok(Some(revision)),
            Examined::Refused(error) | Examined::Damaged { error, .. } => {
                Err(DialogCorpusError::from(error).into())
            }
        }
    }

    /// [`examine`](Self::examine), for a caller that replaces a damaged head:
    /// it is one only where a second read finds the same bytes. Bytes damaged
    /// on their way here look the same as a damaged head, and the head they
    /// were of may be sound. Where the two differ, nothing is known of it, and
    /// that fails ([`FetchRemoteBranchError::Fact`]).
    pub(crate) async fn examine_twice<Env>(
        self,
        env: &Env,
    ) -> Result<Examined, FetchRemoteBranchError>
    where
        Env: Provider<Fork<RemoteSite, Resolve>> + Provider<Publish> + ConditionalSync,
    {
        let branch = self.branch;
        let (version, read) = match self.examine(env).await? {
            Examined::Damaged { version, read, .. } => (version, read),
            examined => return Ok(examined),
        };
        match Self::new(branch).examine(env).await? {
            Examined::Damaged {
                version: again,
                read: reread,
                error,
            } if again != version || reread != read => Err(DialogCorpusError::from(error).into()),
            examined => Ok(examined),
        }
    }

    /// Fetch, and say what the remote's head is: a head this release cannot
    /// use is an answer here, not a failure. Only a sound head is recorded.
    pub(crate) async fn examine<Env>(self, env: &Env) -> Result<Examined, FetchRemoteBranchError>
    where
        Env: Provider<Fork<RemoteSite, Resolve>> + Provider<Publish> + ConditionalSync,
    {
        let remote = self.branch.repository().connection(env);
        let untaken = self
            .branch
            .upstream()
            .resolve()
            .perform_reading(&remote, Revision::read)
            .await?;
        if let Some(untaken) = untaken {
            let read = Some(untaken.bytes);
            return Ok(Examined::untaken(untaken.version, read, untaken.error));
        }

        // Persist the new remote edition if the remote has one.
        let Some(edition) = self.branch.upstream().edition() else {
            return Ok(Examined::Empty);
        };
        let (revision, version) = (edition.content.clone(), Some(edition.version.clone()));
        self.branch.cache().publish(edition).perform(env).await?;

        Ok(Examined::Sound { revision, version })
    }
}

/// What a remote's head is to this release.
pub(crate) enum Examined {
    /// The remote has no head for the branch.
    Empty,
    /// A head this release can use, its signature checked.
    Sound {
        /// The head.
        revision: Revision,
        /// The version of it at the remote; `None` for a head of a branch on
        /// this replica.
        version: Option<Version>,
    },
    /// Another release wrote it. It is sound to that release, so nothing
    /// replaces it.
    Refused(HistoryError),
    /// It does not decode, its signature does not hold, or it carries what
    /// no release writes: no release can use it.
    Damaged {
        /// The version of it, for a write that replaces it.
        version: Version,
        /// The hash of its bytes, where they were read from the remote and not
        /// from what is recorded of it.
        read: Option<Blake3Hash>,
        /// What is wrong with it.
        error: HistoryError,
    },
}

impl Examined {
    /// What the head at `version` is, that reading it refused with `error`.
    pub(crate) fn untaken(version: Version, read: Option<Blake3Hash>, error: HistoryError) -> Self {
        if error.is_other_release() {
            Self::Refused(error)
        } else {
            Self::Damaged {
                version,
                read,
                error,
            }
        }
    }
}
