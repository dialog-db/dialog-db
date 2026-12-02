//! A head at a format level past what this release reads is refused
//! wherever a head minted elsewhere is taken (pull, in every arm, and
//! push), by its level, and nothing of it is adopted or published. A merge
//! takes the higher level of its two sides.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::fmt::Debug;

use anyhow::Result;
use dialog_capability::identity::{Fields, READS_UP_TO};
use dialog_corpus::{DialogCorpusError, Fact, Instruction, Value};
use dialog_effects::authority::Attest;
use dialog_peer::helpers::test_session_with_peer;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::stream;

use crate::helpers::test_repo;
use crate::{Branch, CommitError, Download, PullError, PushError, ResolveError, Revision};
use dialog_peer::{Peer, PeerSpace, Session};

/// A level past what this release reads.
const PAST: u64 = READS_UP_TO + 1;

fn post(of: &str) -> Instruction {
    Instruction::Assert(
        Fact {
            the: "post/title".parse().expect("attribute parses"),
            of: of.parse().expect("entity parses"),
            is: Value::String(of.to_string()),
            cause: None,
        },
        dialog_corpus::Cardinality::Many,
    )
}

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

async fn commit(branch: &Branch, of: &str, env: &Operator) -> Result<Revision> {
    Ok(branch
        .commit(stream::iter(vec![post(of)]))
        .perform(env)
        .await?)
}

/// `branch`'s head made to be at `level`, signed again by its issuer
/// and planted as the head.
async fn at_level(branch: &Branch, level: u64, env: &Operator) -> Result<Revision> {
    let mut head = branch.revision().expect("a head");
    head.format = Fields::at_level(level);
    head.signature = Attest::new(head.payload()).perform(env).await?;
    branch.reset(head.clone()).perform_unchecked(env).await?;
    Ok(head)
}

/// A pull refused by the head's level: here the upstream is a branch of
/// this replica, so it is refused when the upstream's head is loaded
/// (`ResolveError::NewerFormat`); a remote upstream's head is refused
/// when it is verified (`DialogCorpusError::NewerFormat`), which the
/// S3 tests pin.
fn refused_for_its_level<T: Debug>(result: &Result<T, PullError>) -> bool {
    match result {
        Err(PullError::Fact(DialogCorpusError::NewerFormat { level, .. })) => *level == PAST,
        Err(PullError::LoadBranch(error)) => {
            matches!(error, crate::LoadBranchError::Resolve(ResolveError::NewerFormat { level, .. }) if *level == PAST)
        }
        _ => false,
    }
}

/// A pull with no head of its own would adopt the upstream's: refused,
/// and nothing adopted.
#[dialog_common::test]
async fn it_refuses_to_adopt_a_head_at_a_newer_format() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    commit(&upstream, "post:1", &operator).await?;
    at_level(&upstream, PAST, &operator).await?;

    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&upstream).perform(&operator).await?;
    let pulled = local.pull(Download::MinimalRanges).perform(&operator).await;
    assert!(refused_for_its_level(&pulled), "{pulled:?}");
    assert_eq!(local.revision(), None, "nothing adopted");
    Ok(())
}

/// A pull that would fast-forward to the upstream's head: refused, and the
/// local head stays where it was.
#[dialog_common::test]
async fn it_refuses_to_fast_forward_to_a_head_at_a_newer_format() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    commit(&upstream, "post:1", &operator).await?;
    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&upstream).perform(&operator).await?;
    local
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let before = local.revision();

    commit(&upstream, "post:2", &operator).await?;
    at_level(&upstream, PAST, &operator).await?;
    let pulled = local.pull(Download::MinimalRanges).perform(&operator).await;
    assert!(refused_for_its_level(&pulled), "{pulled:?}");
    assert_eq!(local.revision(), before, "the local head stays");
    Ok(())
}

/// A pull that would merge, the local branch having its own commit:
/// refused, and the local head stays where it was.
#[dialog_common::test]
async fn it_refuses_to_merge_a_head_at_a_newer_format() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    commit(&upstream, "post:1", &operator).await?;
    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&upstream).perform(&operator).await?;
    local
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    commit(&local, "post:mine", &operator).await?;
    let before = local.revision();

    commit(&upstream, "post:theirs", &operator).await?;
    at_level(&upstream, PAST, &operator).await?;
    let pulled = local.pull(Download::MinimalRanges).perform(&operator).await;
    assert!(refused_for_its_level(&pulled), "{pulled:?}");
    assert_eq!(local.revision(), before, "the local head stays");
    Ok(())
}

/// A push to an upstream on this replica reads its head as a local head,
/// unverified, as opening a branch does: a local branch only holds a head
/// at a newer format if this replica took one, which pull refuses. A
/// remote upstream's head is verified before the push acts on it
/// (`Push`'s remote arm), with the level check `Revision::verify` makes.
#[dialog_common::test]
async fn it_pushes_to_a_local_upstream_without_reading_its_head_as_foreign() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&upstream).perform(&operator).await?;
    commit(&local, "post:1", &operator).await?;
    local.push().perform(&operator).await?;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    at_level(&upstream, PAST, &operator).await?;
    commit(&local, "post:2", &operator).await?;

    let pushed = local.push().perform(&operator).await;
    assert!(
        !matches!(
            &pushed,
            Err(PushError::Fact(DialogCorpusError::NewerFormat { .. }))
        ),
        "{pushed:?}"
    );
    Ok(())
}

/// A pull that merges a head at the level this release reads up to (the
/// test level) mints a merge at that level.
#[dialog_common::test]
async fn it_takes_the_upstream_level_at_a_pull_merge() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    commit(&upstream, "post:1", &operator).await?;
    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&upstream).perform(&operator).await?;
    local
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    commit(&local, "post:mine", &operator).await?;
    commit(&upstream, "post:theirs", &operator).await?;
    at_level(&upstream, READS_UP_TO, &operator).await?;

    local
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let merged = local.revision().expect("a merged head");
    assert_eq!(
        merged.format.level().ok(),
        Some(READS_UP_TO),
        "the merge takes the higher level"
    );
    let next = commit(&local, "post:after", &operator).await?;
    assert_eq!(
        next.format.level().ok(),
        Some(READS_UP_TO),
        "a commit carries it on"
    );
    Ok(())
}

/// A local branch whose head is at a format level past what this release
/// reads, as a newer release writing the same storage leaves it: opening
/// it, refreshing a handle opened before, and committing through that
/// handle are each refused by the head's level, and the head is left as
/// it was.
async fn a_local_head_at_a_newer_format_is_refused<S: PeerSpace>(
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, profile).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .commit(stream::iter(vec![post("post:1")]))
        .perform(operator)
        .await?;
    let stale = repo.branch("main").open().perform(operator).await?;

    let mut head = branch.revision().expect("a head");
    head.format = Fields::at_level(PAST);
    head.signature = Attest::new(head.payload()).perform(operator).await?;
    branch
        .reset(head.clone())
        .perform_unchecked(operator)
        .await?;

    let refused = |error: &ResolveError| matches!(error, ResolveError::NewerFormat { level, .. } if *level == PAST);
    let opened = repo.branch("main").open().perform(operator).await;
    assert!(
        matches!(&opened, Err(error) if refused(error)),
        "open: {:?}",
        opened.err()
    );
    let refreshed = stale.refresh(operator).await;
    assert!(
        matches!(&refreshed, Err(error) if refused(error)),
        "refresh: {refreshed:?}"
    );
    let committed = stale
        .commit(stream::iter(vec![post("post:2")]))
        .perform(operator)
        .await;
    assert!(
        matches!(&committed, Err(CommitError::Resolve(error)) if refused(error)),
        "commit: {committed:?}"
    );

    let cell = repo.branch("main").revision();
    cell.resolve().perform(operator).await?;
    assert_eq!(cell.content(), Some(head), "the head is left as it was");
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_refuses_a_local_head_at_a_newer_format_on_a_volatile_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    a_local_head_at_a_newer_format_is_refused(&operator, &profile).await
}

/// On the filesystem provider. Native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of
/// `it_refuses_a_local_head_at_a_newer_format_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_local_head_at_a_newer_format_on_a_filesystem_branch() -> Result<()> {
    use dialog_capability::Subject;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::{open_peer, test_owned, unique_name};
    use dialog_storage::provider::storage::Storage;

    let storage = test_owned(Storage::temp()).await;
    let profile = open_peer(storage, Location::profile(unique_name("format"))).await?;
    let operator = profile
        .session(b"test")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    a_local_head_at_a_newer_format_is_refused(&operator, &profile).await
}
