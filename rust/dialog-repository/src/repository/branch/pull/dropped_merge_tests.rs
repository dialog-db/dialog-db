//! A push after a pull that dropped our merge (#1490).
//!
//! Two replicas that merge the same writes at the same moment hold one set
//! of facts in two merges, and the pull that meets the other's keeps the
//! greater. A replica whose own merge is dropped may have pushed it before.
//! Its new head does not observe that merge, but holds all it held, so the
//! next push moves the upstream on.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::env;

use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::history::Origin;
use dialog_corpus::{Cardinality, Fact, Instruction, Selector, Value};
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::{TryStreamExt as _, stream};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::{Branch, Download, PushError, RepositoryExt as _};

/// What the replica does between dropping its merge and pushing.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Between {
    /// Nothing.
    Nothing,
    /// It writes a fact.
    Write,
    /// Its process ends, and another opens the branch.
    Reopen,
    /// Another writer's fact lands upstream.
    UpstreamMoves,
}

/// Branch `at` of space `name`, opened through `session`.
async fn open<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    name: &str,
    at: &str,
) -> Result<Branch> {
    let space = peer.space(name.to_string()).open().perform(session).await?;
    Ok(space.branch(at).open().perform(session).await?)
}

/// A title of `of`.
fn title(of: &str) -> Result<Fact> {
    Ok(Fact {
        the: "post/title".parse()?,
        of: of.parse()?,
        is: Value::String("body".to_string()),
    })
}

/// Commit a title of `of` to `branch`.
async fn write<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>, of: &str) -> Result<()> {
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            title(of)?,
            Cardinality::Many,
        )]))
        .perform(session)
        .await?;
    Ok(())
}

/// The entities `branch` holds a title of, in order.
async fn titles<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<String>> {
    let mut titles: Vec<String> = branch
        .claims()
        .select(Selector::new().the("post/title".parse()?))
        .to_owned()
        .perform(session)
        .await?
        .map_ok(|fact| fact.of.to_string())
        .try_collect()
        .await?;
    titles.sort();
    Ok(titles)
}

/// Which replica drops the merge.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Who {
    /// The one that made it, and pushed it to the upstream.
    Maker,
    /// One that took it from the upstream as its own head. No edition of its
    /// own says that it saw the merge, whatever it writes later.
    Follower,
}

/// The origin `branch` mints under through `session`.
async fn origin<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Origin> {
    let authority = Identify.perform(session).await?;
    Ok(branch
        .commit_identity(authority.profile(), &authority.did())
        .1)
}

/// Two replicas merge the same two writes at the same moment. The one with
/// the lesser merge pushes it to `shared`, then pulls the other replica and
/// takes its merge as its head; or `who` does that is a follower of `shared`.
/// Then `between`, and its push to `shared`.
async fn scenario<S: PeerSpace>(
    peer: &Peer<S>,
    first: &Peer<S, Session>,
    who: Who,
    between: Between,
) -> Result<()> {
    let name = unique_name("repo");
    peer.space(name.clone()).open().perform(first).await?;
    let mut replicas = Vec::new();
    for at in ["one", "two", "three"] {
        let session = peer
            .session(at.as_bytes())
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        let branch = open(&session, peer, &name, at).await?;
        replicas.push((origin(&branch, &session).await?, at, session, branch));
    }
    // Of two merges of one edition the origins decide which is the greater.
    replicas.sort_by_key(|(origin, ..)| *origin);
    let [
        (_, follower, ws, writer),
        (_, at, ls, lesser),
        (_, _, gs, greater),
    ] = &replicas[..]
    else {
        unreachable!("three replicas");
    };
    write(writer, ws, "post:a").await?;
    write(greater, gs, "post:b").await?;
    for from in [writer, greater] {
        lesser
            .pull(Download::MinimalRanges)
            .from(from)
            .perform(ls)
            .await?;
    }
    greater
        .pull(Download::MinimalRanges)
        .from(writer)
        .perform(gs)
        .await?;
    let kept = greater.revision().expect("the greater merge");
    let dropped = lesser.revision().expect("the lesser merge");
    assert!(kept.version() > dropped.version(), "two merges");

    let shared = open(ls, peer, &name, "shared").await?;
    lesser.push().to(&shared).perform(ls).await?;
    let ((branch, session, at), (other, os)) = match who {
        Who::Maker => ((lesser, ls, *at), (writer, ws)),
        Who::Follower => {
            writer
                .pull(Download::MinimalRanges)
                .from(&shared)
                .perform(ws)
                .await?;
            assert_eq!(writer.revision().as_ref(), Some(&dropped), "follows");
            ((writer, ws, *follower), (lesser, ls))
        }
    };
    branch
        .pull(Download::MinimalRanges)
        .from(greater)
        .perform(session)
        .await?;
    assert_eq!(branch.revision().as_ref(), Some(&kept), "takes the greater");

    let mut expected = vec!["post:a", "post:b"];
    let mut reopened = None;
    match between {
        Between::Nothing => {}
        Between::Write => {
            write(branch, session, "post:c").await?;
            expected.push("post:c");
        }
        Between::Reopen => reopened = Some(open(session, peer, &name, at).await?),
        Between::UpstreamMoves => {
            other
                .pull(Download::MinimalRanges)
                .from(&shared)
                .perform(os)
                .await?;
            write(other, os, "post:theirs").await?;
            other.push().to(&shared).perform(os).await?;
        }
    }
    let branch = reopened.as_ref().unwrap_or(branch);
    let head = branch.revision();
    let pushed = branch.push().to(&shared).perform(session).await;
    let shared = open(session, peer, &name, "shared").await?;
    if between == Between::UpstreamMoves {
        assert!(
            matches!(pushed, Err(PushError::NonFastForward { .. })),
            "the upstream holds a fact we lack: {pushed:?}"
        );
        assert_eq!(
            titles(&shared, session).await?,
            ["post:a", "post:b", "post:theirs"],
            "and keeps it"
        );
        return Ok(());
    }
    assert_eq!(pushed?, head, "the push lands");
    assert_eq!(shared.revision(), head, "on our head");
    assert_eq!(titles(&shared, session).await?, expected);
    Ok(())
}

/// Every case of [`scenario`].
async fn scenarios<S: PeerSpace>(peer: &Peer<S>, session: &Peer<S, Session>) -> Result<()> {
    let mut failed = Vec::new();
    for who in [Who::Maker, Who::Follower] {
        for between in [
            Between::Nothing,
            Between::Write,
            Between::Reopen,
            Between::UpstreamMoves,
        ] {
            if let Err(error) = scenario(peer, session, who, between).await {
                failed.push(format!("{who:?}, {between:?}: {error}"));
            }
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_pushes_over_its_dropped_merge_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenarios(&peer, &session).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_pushes_over_its_dropped_merge_on_a_volatile_branch` pins the cases
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_pushes_over_its_dropped_merge_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenarios(&peer, &session).await
}

/// Random programs of three replicas and the upstream they share: each
/// writes, retracts, pushes to the upstream, pulls it, and two of them pull
/// each other at the same moment, which is what makes rival merges.
///
/// A fact is written once and never again after a retraction. So a push that
/// lands leaves on the upstream every fact it held, less those that somebody
/// retracted: also one that lands over a merge that its head has no record
/// of, of which the programs make several.
#[dialog_common::test]
async fn it_loses_no_fact_pushing_over_a_dropped_merge() -> Result<()> {
    let seeds: u64 = env::var("DIALOG_DROPPED_MERGE_PROGRAMS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(40);
    let (first, peer) = test_session_with_peer().await;
    let (mut landed, mut over_dropped, mut refused) = (0, 0, 0);
    for seed in 0..seeds {
        let name = unique_name("repo");
        peer.space(name.clone()).open().perform(&first).await?;
        let mut replicas = Vec::new();
        for at in ["one", "two", "three"] {
            let session = peer
                .session(at.as_bytes())
                .space(peer.state())
                .allow(Subject::any())
                .await?;
            replicas.push((open(&session, &peer, &name, at).await?, session));
        }
        let mut retracted = BTreeSet::new();
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        for step in 0..40 {
            let at = next(3);
            let other = (at + 1 + next(2)) % 3;
            let (branch, session) = &replicas[at];
            let what = format!("seed {seed} step {step} replica {at}");
            match next(18) {
                0 | 1 => write(branch, session, &format!("post:{seed}-{step}")).await?,
                2 => {
                    let held = titles(branch, session).await?;
                    if !held.is_empty() {
                        let of = held[next(held.len())].clone();
                        branch
                            .commit(stream::iter(vec![Instruction::Retract(title(&of)?)]))
                            .perform(session)
                            .await?;
                        retracted.insert(of);
                    }
                }
                3..=8 => {
                    // Each pulls the head the other had when both began.
                    let mut heads = Vec::new();
                    for side in [at, other] {
                        let (branch, session) = &replicas[side];
                        let stood = open(session, &peer, &name, &format!("stood-{side}")).await?;
                        if let Some(head) = branch.revision() {
                            stood.reset(head).perform_unchecked(session).await?;
                        }
                        heads.push(stood);
                    }
                    for (side, theirs) in [(at, &heads[1]), (other, &heads[0])] {
                        if theirs.revision().is_none() {
                            continue;
                        }
                        let (branch, session) = &replicas[side];
                        branch
                            .pull(Download::MinimalRanges)
                            .from(theirs)
                            .perform(session)
                            .await?;
                    }
                }
                9 | 10 => {
                    let shared = open(session, &peer, &name, "shared").await?;
                    if shared.revision().is_some() {
                        branch
                            .pull(Download::MinimalRanges)
                            .from(&shared)
                            .perform(session)
                            .await?;
                    }
                }
                _ => {
                    let shared = open(session, &peer, &name, "shared").await?;
                    let before = shared.revision();
                    let held = titles(&shared, session).await?;
                    let recorded = match (branch.revision(), &before) {
                        (Some(_), Some(theirs)) => branch
                            .history(session)
                            .revision_record(&theirs.version())
                            .await?
                            .is_some(),
                        _ => true,
                    };
                    let pushed = branch.push().to(&shared).perform(session).await;
                    let shared = open(session, &peer, &name, "shared").await?;
                    match pushed {
                        Ok(_) => {
                            landed += 1;
                            if !recorded && shared.revision() != before {
                                over_dropped += 1;
                            }
                        }
                        Err(PushError::NonFastForward { .. }) => {
                            refused += 1;
                            assert_eq!(shared.revision(), before, "{what}: nothing is written");
                        }
                        Err(error) => return Err(error.into()),
                    }
                    let now = titles(&shared, session).await?;
                    let lost: Vec<_> = held
                        .iter()
                        .filter(|of| !now.contains(of) && !retracted.contains(*of))
                        .collect();
                    assert!(lost.is_empty(), "{what}: the push lost {lost:?}");
                }
            }
        }
    }
    eprintln!(
        "{seeds} programs: {landed} pushes, {over_dropped} over a dropped merge, {refused} refused"
    );
    assert!(over_dropped > 0 && refused > 0, "each kind of push ran");
    Ok(())
}
