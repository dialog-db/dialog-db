use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_corpus::tree::CorpusNode;
use dialog_effects::Rejection;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get as ArchiveGet, Put as ArchivePut};
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::{Publish, Resolve};
use dialog_search_tree::nodes;
use futures_util::future::join;

use super::context::{full_context, head_observes};
use crate::repository::archive::erased;
use crate::{Branch, PublishError, Revision};

/// Command that resets a branch to a given revision.
///
/// Reset moves a branch forward only: to a revision that holds the
/// branch's head, as a head established elsewhere does (a push, a pull on
/// another handle). A reset to a revision that does not hold the head is
/// refused with [`PublishError::Rejected`] carrying
/// [`Rejection::Unsupported`], and the head does not move. So is a reset to
/// a revision at a format level past what this release reads
/// ([`Revision::readable`]).
///
/// Moving a branch back, or onto another writer's line that lacks this
/// writer's commits, and then committing, breaks what every causal context
/// assumes: that one origin's revisions form one chain. Below the writer's
/// last revision the next commit re-mints a version already used; above
/// it, on a line that lacks that revision, the commit forks the origin.
/// Either way a context that holds one revision claims the other, and a
/// merge drops writes as already seen (#682). To go back, start a new
/// branch from the older revision; to take another line's work, pull it.
pub struct Reset<'a> {
    branch: &'a Branch,
    revision: Revision,
}

impl<'a> Reset<'a> {
    fn new(branch: &'a Branch, revision: Revision) -> Self {
        Self { branch, revision }
    }
}

impl Branch {
    /// Create a command to move the branch forward to a given revision,
    /// one that holds its head (see [`Reset`]).
    pub fn reset(&self, revision: Revision) -> Reset<'_> {
        Reset::new(self, revision)
    }
}

impl Reset<'_> {
    /// Execute the reset operation.
    ///
    /// The head moves under the branch's write lock, as it does for a
    /// commit or a pull: a writer of this branch minting on the head in
    /// this process sees it move before or after, never in between.
    ///
    /// Whether the revision holds the head is one entry of its context:
    /// the memo, its edition when the head is of the same origin, or one
    /// point read of its region, through the store that serves the
    /// branch's blocks. A branch with no head, or a revision of the head's
    /// own tree, moves at no read.
    pub async fn perform<Env>(self, env: &Env) -> Result<(), PublishError>
    where
        Env: Provider<Publish>
            + Provider<BlobRead>
            + Provider<ArchiveGet>
            + Provider<ArchivePut>
            + Provider<Resolve>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        // Checked before the revision's tree is read.
        self.revision.readable().map_err(|error| {
            PublishError::Rejected(Rejection::Unsupported {
                reason: format!("branch {} cannot be reset: {error}", self.branch.name()),
            })
        })?;
        let writer = self.branch.writer();
        let _writing = writer.lock().await;
        if let Some(head) = self.branch.revision()
            && head.tree != self.revision.tree
            && !holds(self.branch, &self.revision, &head, env).await?
        {
            return Err(PublishError::Rejected(Rejection::Unsupported {
                reason: format!(
                    "branch {} cannot be reset to a revision that does not hold its head \
                     ({}@{}): a reset only moves a branch forward. Pull the work instead, \
                     or start a new branch from that revision",
                    self.branch.name(),
                    head.edition,
                    head.origin(),
                ),
            }));
        }
        move_to(self.branch, self.revision, env).await
    }

    /// Move the head to the revision without checking that it holds the
    /// head.
    ///
    /// For a caller that has established that already (a push checks the
    /// target's head against its own before moving it), and for tests that
    /// rewind a branch on purpose: a release before #682 resets any way, so
    /// its replicas still produce the heads those tests build, and pulls and
    /// pushes on this release have to meet them.
    pub(crate) async fn perform_unchecked<Env>(self, env: &Env) -> Result<(), PublishError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    {
        let writer = self.branch.writer();
        let _writing = writer.lock().await;
        move_to(self.branch, self.revision, env).await
    }
}

/// Move the head of `branch` to `revision`, and read the line of the branch
/// again beside it where it had no head: the name may have got another since
/// this handle was opened, and the next commit mints on it.
async fn move_to<Env>(branch: &Branch, revision: Revision, env: &Env) -> Result<(), PublishError>
where
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
{
    let first = branch.revision().is_none();
    let held = branch.own_line().entity();
    let line = async {
        match first {
            true => branch.own_line().stands(held.as_ref(), env).await,
            false => Ok(true),
        }
    };
    let (moved, line) = join(branch.revision.publish(revision).perform(env), line).await;
    line.map_err(|error| PublishError::Storage(error.to_string()))?;
    moved
}

/// Whether `revision` holds `head`: its context observes `head`'s version.
async fn holds<Env>(
    branch: &Branch,
    revision: &Revision,
    head: &Revision,
    env: &Env,
) -> Result<bool, PublishError>
where
    Env: Provider<BlobRead>
        + Provider<ArchiveGet>
        + Provider<ArchivePut>
        + Provider<Resolve>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    let version = head.version();
    let store = erased(env);
    let subject = branch.subject();
    let unreadable = |error: dialog_corpus::DialogCorpusError| {
        PublishError::Storage(format!(
            "could not tell whether the revision holds branch {}'s head: {error}",
            branch.name()
        ))
    };
    if let Some(seen) = head_observes(
        revision,
        &version,
        &branch.contexts(),
        &branch.records(),
        &subject,
        &store,
    )
    .await
    .map_err(unreadable)?
    {
        return Ok(seen);
    }
    let history = branch.history(env);
    let known = full_context(revision, &branch.contexts(), &subject, &store, &history)
        .await
        .map_err(unreadable)?;
    Ok(known.context.observes(&version))
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;

    use dialog_capability::Subject;
    use dialog_corpus::history::Edition;
    use dialog_storage::provider::Volatile;
    use dialog_varsig::did;

    use crate::{RepositoryMemoryExt, Revision, TreeReference};

    /// The head cell takes the revision. A bare storage provider cannot
    /// read an archive, so it moves the head without the check; the checked
    /// path is covered with sessions in `pull::sync_base_tests`.
    #[dialog_common::test]
    async fn it_sets_revision() -> Result<()> {
        use dialog_capability::identity::Fields;

        let provider = Volatile::new();
        let subject = Subject::from(did!("key:zBranchResetTest"));

        let branch = subject.branch("main").open().perform(&provider).await?;
        assert!(branch.revision().is_none());

        let revision = Revision {
            branch: "branch:main".parse()?,
            issuer: subject.did().clone(),
            tree: TreeReference::from([7u8; 32]),
            edition: Edition::GENESIS,
            context: None,
            region: false,
            count: None,
            format: Fields::default(),
            signature: Vec::new(),
        };
        branch
            .reset(revision.clone())
            .perform_unchecked(&provider)
            .await?;

        assert_eq!(branch.revision(), Some(revision));
        Ok(())
    }
}
