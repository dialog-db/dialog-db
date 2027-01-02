//! A head at a format level past what this release reads is refused
//! wherever a head minted elsewhere is taken (pull, in every arm, and
//! push), by its level, and nothing of it is adopted or published. A merge
//! takes the higher level of its two sides.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::fmt::Debug;

use anyhow::Result;
use dialog_capability::history::HistoryError;
use dialog_capability::identity::{Fields, MINTS, READS_UP_TO};
use dialog_corpus::{DialogCorpusError, Fact, Instruction, Value};
use dialog_effects::authority::Attest;
use dialog_peer::helpers::test_session_with_peer;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::stream;

use crate::helpers::test_repo;
use crate::{
    Branch, CommitError, Download, DownloadError, PullError, PushError, ResolveError, Revision,
    Snapshot,
};
use dialog_peer::{Peer, PeerSpace, Session};

/// A level past what this release reads.
const PAST: u64 = READS_UP_TO + 1;

fn post(of: &str) -> Instruction {
    Instruction::Assert(
        Fact {
            the: "post/title".parse().expect("attribute parses"),
            of: of.parse().expect("entity parses"),
            is: Value::String(of.to_string()),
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

/// A replica that only pulls takes a head of level 0, as 0.5.0 minted it,
/// and leaves it at that level: a fast-forward mints nothing, so replicas
/// of the older release go on reading the branch. The first commit here
/// mints this release's level over it, and so does a merge of the two.
#[dialog_common::test]
async fn it_raises_the_level_where_it_writes_and_not_where_it_pulls() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let older = repo.branch("older").open().perform(&operator).await?;
    let local = repo.branch("local").open().perform(&operator).await?;
    local.set_upstream(&older).perform(&operator).await?;
    for of in ["post:1", "post:2"] {
        commit(&older, of, &operator).await?;
        let head = at_level(&older, 0, &operator).await?;
        local
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let pulled = local.revision().expect("a head");
        assert_eq!(pulled, head, "adopted, then fast-forwarded to, as it is");
        assert!(pulled.format.is_empty(), "and states no level");
    }

    let mine = commit(&local, "post:mine", &operator).await?;
    assert_eq!(mine.format.level()?, MINTS, "a commit over level 0");
    commit(&older, "post:theirs", &operator).await?;
    at_level(&older, 0, &operator).await?;
    local
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let merged = local.revision().expect("a merged head");
    assert_ne!(merged, mine);
    assert_eq!(merged.format.level()?, MINTS, "a merge with a level 0 side");
    merged.verify()?;
    Ok(())
}

/// Two branches 0.5 wrote, each with a commit the other lacks: a pull of
/// this release merges them, and its head is at the level this release mints.
/// 0.5 reads level 0 alone, so it opens the branch no longer, though nobody
/// wrote to it here. The upstream stays as it was, until it takes that head.
#[dialog_common::test]
async fn it_raises_the_level_where_a_pull_merges_two_branches_of_level_0() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let theirs = repo.branch("theirs").open().perform(&operator).await?;
    commit(&theirs, "post:1", &operator).await?;
    at_level(&theirs, 0, &operator).await?;
    let ours = repo.branch("ours").open().perform(&operator).await?;
    ours.set_upstream(&theirs).perform(&operator).await?;
    ours.pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    commit(&ours, "post:ours", &operator).await?;
    let mine = at_level(&ours, 0, &operator).await?;
    commit(&theirs, "post:theirs", &operator).await?;
    let upstream = at_level(&theirs, 0, &operator).await?;
    assert_eq!(mine.format.level()?, 0);
    assert_eq!(upstream.format.level()?, 0);

    ours.pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let merged = ours.revision().expect("a merged head");
    assert_ne!(merged, mine);
    assert_ne!(merged, upstream);
    assert_eq!(merged.format.level()?, MINTS);
    let theirs = repo.branch("theirs").open().perform(&operator).await?;
    assert_eq!(theirs.revision(), Some(upstream), "the upstream stays");

    // And a branch at level 0 that merges nothing takes that head as it is.
    theirs
        .pull(Download::MinimalRanges)
        .from(&ours)
        .perform(&operator)
        .await?;
    assert_eq!(theirs.revision(), Some(merged));
    Ok(())
}

/// A branch is not reset to a revision at a newer format: refused by name,
/// and the head stays.
#[dialog_common::test]
async fn it_refuses_a_reset_to_a_revision_at_a_newer_format() -> Result<()> {
    use dialog_effects::Rejection;

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let held = commit(&branch, "post:1", &operator).await?;
    let mut newer = held.clone();
    newer.format = Fields::at_level(PAST);
    newer.signature = Attest::new(newer.payload()).perform(&operator).await?;

    let reset = branch.reset(newer).perform(&operator).await;
    assert!(
        matches!(
            &reset,
            Err(crate::PublishError::Rejected(Rejection::Unsupported { reason }))
                if reason.contains("format level")
        ),
        "{reset:?}"
    );
    assert_eq!(branch.revision(), Some(held), "the head stays");
    Ok(())
}

/// A transaction that lost its race to a head at a newer format is not
/// run again over it: refused by the head's level, twice, with the handle
/// left at the head it had and the newer head left as it was.
#[dialog_common::test]
async fn it_refuses_to_run_a_transaction_again_over_a_head_at_a_newer_format() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let newer = repo.branch("main").open().perform(&operator).await?;
    commit(&newer, "post:1", &operator).await?;
    let stale = repo.branch("main").open().perform(&operator).await?;
    let held = stale.revision();
    commit(&newer, "post:2", &operator).await?;
    let head = at_level(&newer, PAST, &operator).await?;

    for attempt in ["first", "second"] {
        let done = stale
            .transact(|transaction| async move {
                Ok::<_, CommitError>(transaction.integrate([post("post:3")].into_iter().collect()))
            })
            .perform(&operator)
            .await;
        assert!(
            matches!(
                &done,
                Err(CommitError::Resolve(ResolveError::NewerFormat { level, .. })) if *level == PAST
            ),
            "{attempt}: {done:?}"
        );
        assert_eq!(stale.revision(), held, "{attempt}: the handle's head");
    }
    let cell = repo.branch("main").revision();
    cell.resolve().perform(&operator).await?;
    assert_eq!(cell.content(), Some(head), "the head is left as it was");
    Ok(())
}

/// A revision at a newer format is refused where a view of it would be
/// made, whichever way the caller came by it, and where its blocks would
/// be downloaded: a pull refuses it, and a fetch hands it out, so it could
/// be read past the pull's refusal otherwise.
#[dialog_common::test]
async fn it_refuses_a_snapshot_or_a_download_of_a_revision_at_a_newer_format() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let theirs = repo.branch("theirs").open().perform(&operator).await?;
    let readable = commit(&theirs, "post:1", &operator).await?;
    let past = at_level(&theirs, PAST, &operator).await?;
    let ours = repo.branch("ours").open().perform(&operator).await?;

    let refused = |error: &ResolveError| matches!(error, ResolveError::NewerFormat { level, .. } if *level == PAST);
    for (made, view) in [
        ("snapshot", repo.snapshot(past.clone())),
        ("snapshot_in", repo.snapshot_in(&operator, past.clone())),
        ("new", Snapshot::new(repo.subject(), past.clone())),
    ] {
        assert!(
            matches!(&view, Err(error) if refused(error)),
            "{made}: {view:?}"
        );
    }
    for extent in [
        Download::Everything,
        Download::Operational,
        Download::QueriedRanges,
        Download::MinimalRanges,
    ] {
        let downloaded = ours
            .download(extent.clone())
            .of(past.clone())
            .perform(&operator)
            .await;
        assert!(
            matches!(&downloaded, Err(DownloadError::Resolve(error)) if refused(error)),
            "{extent:?}: {downloaded:?}"
        );
    }
    assert_eq!(ours.revision(), None, "nothing is adopted");

    repo.snapshot(readable.clone())?;
    repo.snapshot_in(&operator, readable.clone())?;
    ours.download(Download::Everything)
        .of(readable)
        .perform(&operator)
        .await?;
    Ok(())
}

/// A head refused at a refresh is never seen through another handle of
/// the branch, whose cell every clone shares: not even while the refresh
/// looks at it. In a browser a worker runs one thread and the refresh does
/// not wait between reading the head and refusing it, so nothing could
/// look then; that the handle keeps its head there is
/// `it_refuses_a_local_head_at_a_newer_format_on_a_volatile_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_shows_a_refused_head_to_no_other_handle() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, mpsc};
    use std::thread;

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let held = commit(&branch, "post:1", &operator).await?;
    let stale = repo.branch("main").open().perform(&operator).await?;
    at_level(&branch, PAST, &operator).await?;

    let done = Arc::new(AtomicBool::new(false));
    let (begun, begins) = mpsc::channel();
    let reader = {
        let (stale, held, done) = (stale.clone(), held.clone(), done.clone());
        thread::spawn(move || {
            let (mut reads, mut others) = (0u64, 0u64);
            while !done.load(Ordering::Relaxed) {
                if stale.revision().as_ref() != Some(&held) {
                    others += 1;
                }
                reads += 1;
                if reads == 1 {
                    begun.send(()).expect("the test waits for the first read");
                }
            }
            (reads, others)
        })
    };
    // On a busy machine every refresh can be over before the reader runs
    // at all.
    begins.recv().expect("the reader reads");
    for _ in 0..2_000 {
        let refreshed = stale.refresh(&operator).await;
        assert!(
            matches!(&refreshed, Err(ResolveError::NewerFormat { level, .. }) if *level == PAST),
            "{refreshed:?}"
        );
    }
    done.store(true, Ordering::Relaxed);
    let (reads, others) = reader.join().expect("the reader ends");
    assert!(reads > 0, "the reader read");
    assert_eq!(others, 0, "of {reads} reads");
    assert_eq!(stale.revision(), Some(held));
    Ok(())
}

/// Every refusal of a head a newer release wrote ends in the same words. An
/// application that holds only the text of one goes by them, as one on 0.5
/// does, whose peer keeps no more of it.
#[dialog_common::test]
fn it_says_to_upgrade_in_the_same_words_everywhere() {
    let (level, reads_up_to, code) = (PAST, READS_UP_TO, 0x7f);
    let refusals = [
        HistoryError::NewerFormat { level, reads_up_to }.to_string(),
        HistoryError::UnknownField { code }.to_string(),
        DialogCorpusError::NewerFormat { level, reads_up_to }.to_string(),
        DialogCorpusError::UnknownField { code }.to_string(),
        ResolveError::NewerFormat { level, reads_up_to }.to_string(),
        ResolveError::UnknownField { code }.to_string(),
    ];
    for refusal in refusals {
        assert!(
            refusal.ends_with("; upgrade dialog to read it"),
            "{refusal}"
        );
    }
}
