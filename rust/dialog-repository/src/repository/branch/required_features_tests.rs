//! A head that requires a feature this release does not know is refused
//! wherever a head minted elsewhere is taken (pull, in every arm, and
//! push), by the feature's name, and nothing of it is adopted or
//! published. A merge requires what either side required.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{DialogCorpusError, Fact, Instruction, Value};
use dialog_effects::authority::Attest;
use dialog_peer::helpers::test_session_with_peer;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::stream;

use crate::helpers::test_repo;
use crate::{Branch, Download, PullError, PushError, Revision};

/// A feature this release does not know.
const UNKNOWN: &str = "dialog/not-a-feature";

fn post(of: &str) -> Instruction {
    Instruction::Assert(
        Fact {
            the: "post/title".parse().expect("attribute parses"),
            of: of.parse().expect("entity parses"),
            is: Value::String(of.to_string()),
            cause: None,
        },
        dialog_corpus::Pick::All,
    )
}

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

async fn commit(branch: &Branch, of: &str, env: &Operator) -> Result<Revision> {
    Ok(branch
        .commit(stream::iter(vec![post(of)]))
        .perform(env)
        .await?)
}

/// `branch`'s head made to require `features`, signed again by its issuer
/// and planted as the head.
async fn require(branch: &Branch, features: &[&str], env: &Operator) -> Result<Revision> {
    let mut head = branch.revision().expect("a head");
    head.requires = features.iter().map(|feature| feature.to_string()).collect();
    head.signature = Attest::new(head.payload()).perform(env).await?;
    branch.reset(head.clone()).perform_unchecked(env).await?;
    Ok(head)
}

fn refused_for_the_feature<T: std::fmt::Debug>(result: &Result<T, PullError>) -> bool {
    matches!(
        result,
        Err(PullError::Fact(DialogCorpusError::RequiresFeature { feature })) if feature == UNKNOWN
    )
}

/// A pull with no head of its own would adopt the upstream's: refused,
/// and nothing adopted.
#[dialog_common::test]
async fn it_refuses_to_adopt_a_head_requiring_an_unknown_feature() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let upstream = repo.branch("upstream").open().perform(&operator).await?;
    commit(&upstream, "post:1", &operator).await?;
    require(&upstream, &[UNKNOWN], &operator).await?;

    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&upstream).perform(&operator).await?;
    let pulled = local.pull(Download::MinimalRanges).perform(&operator).await;
    assert!(refused_for_the_feature(&pulled), "{pulled:?}");
    assert_eq!(local.revision(), None, "nothing adopted");
    Ok(())
}

/// A pull that would fast-forward to the upstream's head: refused, and the
/// local head stays where it was.
#[dialog_common::test]
async fn it_refuses_to_fast_forward_to_a_head_requiring_an_unknown_feature() -> Result<()> {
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
    require(&upstream, &[UNKNOWN], &operator).await?;
    let pulled = local.pull(Download::MinimalRanges).perform(&operator).await;
    assert!(refused_for_the_feature(&pulled), "{pulled:?}");
    assert_eq!(local.revision(), before, "the local head stays");
    Ok(())
}

/// A pull that would merge, the local branch having its own commit:
/// refused, and the local head stays where it was.
#[dialog_common::test]
async fn it_refuses_to_merge_a_head_requiring_an_unknown_feature() -> Result<()> {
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
    require(&upstream, &[UNKNOWN], &operator).await?;
    let pulled = local.pull(Download::MinimalRanges).perform(&operator).await;
    assert!(refused_for_the_feature(&pulled), "{pulled:?}");
    assert_eq!(local.revision(), before, "the local head stays");
    Ok(())
}

/// A push to an upstream on this replica reads its head as a local head,
/// unverified, as opening a branch does: a local branch only holds a head
/// requiring a feature if this replica took one, which pull refuses. A
/// remote upstream's head is verified before the push acts on it
/// (`Push`'s remote arm), with the feature check `Revision::verify` makes.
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
    require(&upstream, &[UNKNOWN], &operator).await?;
    commit(&local, "post:2", &operator).await?;

    let pushed = local.push().perform(&operator).await;
    assert!(
        !matches!(
            &pushed,
            Err(PushError::Fact(DialogCorpusError::RequiresFeature { .. }))
        ),
        "{pushed:?}"
    );
    Ok(())
}

/// A pull that merges a head requiring a feature this release knows (the
/// test feature) mints a merge that requires it too.
#[dialog_common::test]
async fn it_requires_at_a_pull_merge_what_the_upstream_required() -> Result<()> {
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
    require(
        &upstream,
        &[dialog_capability::identity::TEST_FEATURE],
        &operator,
    )
    .await?;

    local
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let merged = local.revision().expect("a merged head");
    assert!(
        merged
            .requires
            .contains(dialog_capability::identity::TEST_FEATURE),
        "{:?}",
        merged.requires
    );
    let next = commit(&local, "post:after", &operator).await?;
    assert_eq!(next.requires, merged.requires, "a commit carries it on");
    Ok(())
}
