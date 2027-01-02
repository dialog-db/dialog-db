//! Observe command for remote branches.

use super::RemoteEdition;
use crate::{ConnectedBranch, ObserveRemoteBranchError, PublishError, Revision};
use dialog_capability::Provider;
use dialog_capability::identity::Precedence;
use dialog_common::ConditionalSync;
use dialog_corpus::DialogCorpusError;
use dialog_effects::memory::{Publish, Resolve};

/// Command to record a head of the remote branch that was observed
/// rather than fetched: delivered by a subscription, say, or by a peer.
///
/// An observed head may arrive late, after a newer one was fetched or
/// observed, so it is recorded only when it is ahead of the head already
/// known (see [`Revision::precedence`]). Recording it makes it the head a
/// pull or push [assuming upstream](crate::Pull::assuming_upstream)
/// acts on, without a round trip to the remote.
///
/// The head known is the one recorded locally, read when the head is
/// observed rather than taken from this handle: more than one handle
/// records heads of the same remote branch (a watch holds one for as long
/// as it runs, and each pull opens its own), so what this handle last saw
/// may be behind.
pub struct ObserveRemoteBranch<'a> {
    branch: &'a ConnectedBranch,
    edition: RemoteEdition,
}

/// What observing a head did to the head recorded for the remote branch.
///
/// An observation says what is recorded, never what a local branch has
/// taken: recording a head merges nothing into any branch. A watcher
/// therefore syncs its branch after [`Advanced`](Self::Advanced) and
/// [`Stale`](Self::Stale) alike, and fetches after
/// [`Diverged`](Self::Diverged), as [`Replicate`](crate::Replicate) does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// The head is ahead of the one recorded, and is now the one recorded.
    Advanced(Revision),
    /// The head is the one recorded or an earlier one, and was not
    /// recorded again.
    ///
    /// Recorded is not taken. Another handle of the remote branch may
    /// have recorded the head first and merged nothing: a push the remote
    /// refused because it had moved records where the remote stands, then
    /// fails with [`PushError::NonFastForward`](crate::PushError::NonFastForward).
    /// A watcher that drops a stale head can leave its branch behind a
    /// head that nothing pulls. Pull assuming the upstream instead
    /// ([`Pull::assuming_upstream`](crate::Pull::assuming_upstream)),
    /// which asks the remote for nothing and takes nothing when the
    /// branch already holds the head.
    Stale,
    /// Neither the head nor the one known built on the other, so which is
    /// newer is not known. Nothing was recorded; fetch to learn where the
    /// remote stands.
    Diverged,
}

impl<'a> ObserveRemoteBranch<'a> {
    /// Create a new observe command.
    pub fn new(branch: &'a ConnectedBranch, edition: RemoteEdition) -> Self {
        Self { branch, edition }
    }

    /// Execute the observation.
    pub async fn perform<Env>(mut self, env: &Env) -> Result<Observation, ObserveRemoteBranchError>
    where
        Env: Provider<Resolve> + Provider<Publish> + ConditionalSync,
    {
        let observed = self.edition.content.verified();
        self.edition.content = observed.map_err(DialogCorpusError::from)?;
        let observed = &self.edition.content;

        // A head recorded through another handle between the read and the
        // write loses the write; it is read again and compared once more,
        // since the head it recorded may be this one or one after it.
        let mut raced = false;
        loop {
            self.branch.cache().resolve().perform(env).await?;
            if let Some(known) = self.branch.revision() {
                match observed.precedence(&known) {
                    Precedence::After => {}
                    Precedence::Same | Precedence::Before => return Ok(Observation::Stale),
                    Precedence::Concurrent => return Ok(Observation::Diverged),
                }
            }
            match self
                .branch
                .cache()
                .publish(self.edition.clone())
                .perform(env)
                .await
            {
                Ok(()) => break,
                Err(PublishError::VersionMismatch { .. }) if !raced => raced = true,
                Err(error) => return Err(error.into()),
            }
        }

        let revision = observed.clone();
        self.branch.upstream().reset(self.edition);
        Ok(Observation::Advanced(revision))
    }
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Observation;
    use crate::helpers::{connect, test_repo};
    use crate::{
        Branch, ConnectedBranch, ObserveRemoteBranchError, RemoteEdition, ResolveEnv, Revision,
        TreeReference, Upstream,
    };
    use anyhow::Result;
    use dialog_corpus::{DialogCorpusError, Entity, Fact, Instruction, Value};
    use dialog_effects::memory::Version;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_remote_s3::Address;
    use futures_util::stream;

    /// A remote nothing answers at: a test that reached it would fail
    /// rather than wait.
    fn unreachable() -> Address {
        Address::builder("http://127.0.0.1:1")
            .region("us-east-1")
            .bucket("bucket")
            .build()
            .unwrap()
    }

    fn edition(revision: &Revision, version: &[u8]) -> RemoteEdition {
        RemoteEdition {
            content: revision.clone(),
            version: Version::from(version),
        }
    }

    /// The remote branch `branch` pulls from, as its pull reaches it: the
    /// handle whose recorded head a pull assuming the upstream merges.
    async fn upstream_of<Env>(branch: &Branch, env: &Env) -> Result<ConnectedBranch>
    where
        Env: ResolveEnv,
    {
        let Some(Upstream::Remote { remote, branch, .. }) = branch.pulls().iter().next().cloned()
        else {
            anyhow::bail!("the branch pulls from no remote");
        };
        Ok(remote.branch(branch).open().perform(env).await?)
    }

    async fn commit<Env>(branch: &Branch, name: &str, env: &Env) -> Result<Revision>
    where
        Env: ResolveEnv,
    {
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: format!("user:{name}").parse()?,
                    is: Value::String(name.into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(env)
            .await?;
        Ok(branch.revision().expect("a commit leaves a head"))
    }

    /// A head observed after a newer one was observed is ignored, so a
    /// pull assuming the upstream keeps its sync point at the newer head
    /// and a push assuming it has nothing to send. Recording the stale
    /// head would move the sync point back to it, and the push would
    /// then try to upload to the remote.
    #[dialog_common::test]
    async fn it_ignores_a_head_observed_after_a_newer_one() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // Two heads the remote branch took in turn, minted here.
        let writer = repo.branch("writer").open().perform(&operator).await?;
        let first = commit(&writer, "first", &operator).await?;
        let second = commit(&writer, "second", &operator).await?;

        let origin = connect("origin", unreachable(), repo.did(), &operator).await?;
        let main = repo.branch("main").open().perform(&operator).await?;
        let target = origin.branch("main").open().perform(&operator).await?;
        main.set_upstream(target).perform(&operator).await?;
        let remote = upstream_of(&main, &operator).await?;

        // The newer head is observed first, and pulled.
        let observed = remote
            .observe(edition(&second, b"second"))
            .perform(&operator)
            .await?;
        assert_eq!(observed, Observation::Advanced(second.clone()));
        main.pull(crate::Download::MinimalRanges)
            .assuming_upstream()
            .perform(&operator)
            .await?;
        assert_eq!(
            main.revision().map(|head| head.tree),
            Some(second.tree.clone())
        );

        // The older head arrives late.
        let remote = upstream_of(&main, &operator).await?;
        let late = remote
            .observe(edition(&first, b"first"))
            .perform(&operator)
            .await?;

        main.pull(crate::Download::MinimalRanges)
            .assuming_upstream()
            .perform(&operator)
            .await?;
        let pushed = main.push().assuming_upstream().perform(&operator).await?;
        assert_eq!(
            pushed.map(|head| head.tree),
            Some(second.tree.clone()),
            "nothing to push: the sync point is still the newer head"
        );
        assert_eq!(late, Observation::Stale);
        let remote = upstream_of(&main, &operator).await?;
        assert_eq!(remote.revision(), Some(second));
        Ok(())
    }

    /// A head that neither built on the one known nor was built on by it
    /// is not recorded: which is newer is not known.
    #[dialog_common::test]
    async fn it_records_nothing_for_a_head_built_apart() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let ours = repo.branch("ours").open().perform(&operator).await?;
        let theirs = repo.branch("theirs").open().perform(&operator).await?;
        let known = commit(&ours, "ours", &operator).await?;
        let apart = commit(&theirs, "theirs", &operator).await?;

        let origin = connect("origin", unreachable(), repo.did(), &operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        remote
            .observe(edition(&known, b"known"))
            .perform(&operator)
            .await?;
        let observed = remote
            .observe(edition(&apart, b"apart"))
            .perform(&operator)
            .await?;

        assert_eq!(observed, Observation::Diverged);
        let remote = origin.branch("main").open().perform(&operator).await?;
        assert_eq!(remote.revision(), Some(known));
        Ok(())
    }

    /// A head of another origin at a lower edition than the one known is
    /// not taken for a stale one: without contexts on the heads nothing
    /// says it is older, and it is what a remote branch reset to another
    /// writer's head looks like. It is reported as diverged, which every
    /// watcher fetches, and nothing is recorded.
    #[dialog_common::test]
    async fn it_does_not_drop_a_lower_head_of_another_origin_as_stale() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let ahead = repo.branch("ahead").open().perform(&operator).await?;
        let mut known = commit(&ahead, "ahead-0", &operator).await?;
        for i in 1..10 {
            known = commit(&ahead, &format!("ahead-{i}"), &operator).await?;
        }
        let reset = repo.branch("reset").open().perform(&operator).await?;
        let mut lower = commit(&reset, "reset-0", &operator).await?;
        for i in 1..5 {
            lower = commit(&reset, &format!("reset-{i}"), &operator).await?;
        }
        assert!(lower.edition < known.edition);
        assert_ne!(lower.origin(), known.origin());

        let origin = connect("origin", unreachable(), repo.did(), &operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        remote
            .observe(edition(&known, b"known"))
            .perform(&operator)
            .await?;
        let observed = remote
            .observe(edition(&lower, b"lower"))
            .perform(&operator)
            .await?;

        assert_eq!(observed, Observation::Diverged, "not dropped as stale");
        let remote = origin.branch("main").open().perform(&operator).await?;
        assert_eq!(remote.revision(), Some(known));
        Ok(())
    }

    /// A head its issuer did not sign is refused, and nothing is recorded.
    #[dialog_common::test]
    async fn it_refuses_an_unsigned_head() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let origin = connect("origin", unreachable(), repo.did(), &operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        let forged = Revision::new(
            TreeReference::from([9u8; 32]),
            "branch:main".parse::<Entity>()?,
            operator.did(),
        );
        let observed = remote
            .observe(edition(&forged, b"forged"))
            .perform(&operator)
            .await;

        assert!(
            matches!(
                observed,
                Err(ObserveRemoteBranchError::Fact(
                    DialogCorpusError::InvalidSignature(_)
                ))
            ),
            "an unsigned head must be refused; got {observed:?}"
        );
        let remote = origin.branch("main").open().perform(&operator).await?;
        assert_eq!(remote.revision(), None);
        Ok(())
    }

    /// A head at a format level past what this release reads is refused by
    /// its level, though its signature holds, and nothing is
    /// recorded.
    #[dialog_common::test]
    async fn it_refuses_a_head_at_a_newer_format() -> Result<()> {
        use dialog_capability::identity::{Fields, READS_UP_TO};
        use dialog_effects::authority::Attest;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let origin = connect("origin", unreachable(), repo.did(), &operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        let mut head = Revision::new(
            TreeReference::from([9u8; 32]),
            "branch:main".parse::<Entity>()?,
            operator.did(),
        );
        head.format = Fields::at_level(READS_UP_TO + 1);
        head.signature = Attest::new(head.payload()).perform(&operator).await?;
        let observed = remote
            .observe(edition(&head, b"required"))
            .perform(&operator)
            .await;

        assert!(
            matches!(
                &observed,
                Err(ObserveRemoteBranchError::Fact(
                    DialogCorpusError::NewerFormat { level, .. }
                )) if *level == READS_UP_TO + 1
            ),
            "{observed:?}"
        );
        let remote = origin.branch("main").open().perform(&operator).await?;
        assert_eq!(remote.revision(), None);
        Ok(())
    }

    /// A remote branch is reached through more than one handle: the one a
    /// watch holds for as long as it runs, and the one each pull opens.
    /// A head recorded through one must not stop the other from recording
    /// the next: the watch handle compares a delivered head against what
    /// it last saw and writes the cache against that, so once a pull has
    /// written the cache past it, every head it delivers is refused as a
    /// version mismatch and is never recorded.
    ///
    /// In `Branch::replicate` this is the watch handle (opened once in
    /// `begin`) and the handle the first confirmed `sync` fetches through;
    /// the loopback service masks it because it delivers every state and
    /// the cache store accepts an identical re-publish, but a service that
    /// coalesces states (which `EditionSource` permits) does not.
    #[dialog_common::test]
    async fn it_records_a_head_through_a_handle_another_handle_wrote_past() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let writer = repo.branch("writer").open().perform(&operator).await?;
        let first = commit(&writer, "first", &operator).await?;
        let second = commit(&writer, "second", &operator).await?;
        let third = commit(&writer, "third", &operator).await?;

        let origin = connect("origin", unreachable(), repo.did(), &operator).await?;
        let watching = origin.branch("main").open().perform(&operator).await?;
        let observed = watching
            .observe(edition(&first, b"first"))
            .perform(&operator)
            .await?;
        assert_eq!(observed, Observation::Advanced(first));

        // A pull opens its own handle and records the next head through it.
        let pulling = origin.branch("main").open().perform(&operator).await?;
        let observed = pulling
            .observe(edition(&second, b"second"))
            .perform(&operator)
            .await?;
        assert_eq!(observed, Observation::Advanced(second));

        // The watch delivers the head after that.
        let observed = watching
            .observe(edition(&third, b"third"))
            .perform(&operator)
            .await;
        assert!(
            matches!(observed, Ok(Observation::Advanced(ref head)) if head == &third),
            "a head ahead of everything known must be recorded; got {observed:?}"
        );
        let remote = origin.branch("main").open().perform(&operator).await?;
        assert_eq!(remote.revision(), Some(third));
        Ok(())
    }
}
