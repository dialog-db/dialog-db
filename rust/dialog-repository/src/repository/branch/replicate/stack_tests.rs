//! A stack replicated in the background merges the layers a pull leaves with
//! two sides, right after the pull (dialog-db/dialog-db#1780).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use anyhow::Result;
use dialog_capability::{Fork, Provider};
use dialog_common::time::{self, Duration};
use dialog_common::{Blake3Hash, ConditionalSend};
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_effects::memory::Watch;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::future::{Either, select};
use futures_util::{Stream, StreamExt as _, pin_mut, stream};
#[cfg(not(target_arch = "wasm32"))]
use parking_lot::Mutex;

use super::{Merged, Replicated, Step, Take, pass};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Interposing, Order, Under};
use crate::stack::sync::Pass;
use crate::stack::sync_race_tests::{all, apart, held, note, overtaking, row, written_by_two};
use crate::{
    CommitError, Download, PublishError, PullError, PushError, RemoteSite, ReplicateError, Stack,
    SyncEnv,
};

/// What a replication with `ticks` ticks does, to its end: the upstream is a
/// branch of the same store, so there is nothing to watch.
async fn replicated<Env>(
    stack: &Stack,
    ticks: usize,
    env: &Env,
) -> Vec<Result<Replicated, ReplicateError>>
where
    Env: SyncEnv + Provider<Fork<RemoteSite, Watch>>,
{
    let ticks = stream::iter(vec![(); ticks]);
    let replicate = stack.replicate(Download::MinimalRanges).every(ticks);
    replicate.perform(env).collect().await
}

/// A tick where every upstream is watched: nothing to pull.
const WATCHED: Step = Step {
    pull: Take::Nothing,
    push: true,
    confirm: false,
    unsure: false,
    again: false,
};

/// Take [`WATCHED`] as the replication does.
async fn tick<Env: SyncEnv>(
    stack: &Stack,
    merged: &mut Merged,
    env: &Env,
) -> Vec<Result<Replicated, ReplicateError>> {
    let merges = merged.waits(stack);
    pass(
        stack,
        env,
        &WATCHED,
        merges,
        merged,
        &Download::MinimalRanges,
    )
    .await
}

/// A host may hold either stream on any thread.
#[dialog_common::test]
async fn it_can_be_spawned() -> Result<()> {
    fn spawned(_: &(impl Stream + ConditionalSend)) {}
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    spawned(&ours.replicate(Download::MinimalRanges).perform(&session));
    let branch = ours.primary();
    spawned(&branch.replicate(Download::MinimalRanges).perform(&session));
    Ok(())
}

/// Both sides of a layer two replicas wrote are read once the replication
/// caught up, and it says so once, with the head the merge left. The peer
/// reads them once it syncs.
#[dialog_common::test]
async fn it_merges_a_layer_two_replicas_wrote() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, theirs) = written_by_two(&session, &peer).await?;
    let done = replicated(&ours, 0, &session).await;
    let head = ours.primary().revision().expect("a head");
    assert!(
        matches!(
            &done[..],
            [Ok(Replicated::Pulled(pulled)), Ok(Replicated::Pushed(_))] if *pulled == head
        ),
        "{done:?}"
    );
    let both = [all()[1], all()[2]];
    assert_eq!(held(&ours, &session).await?, both);
    theirs
        .sync(Download::MinimalRanges)
        .perform(&session)
        .await?;
    assert_eq!(held(&theirs, &session).await?, both);
    Ok(())
}

/// Pushing alone merges nothing and pulls nothing.
#[dialog_common::test]
async fn it_merges_nothing_where_it_only_pushes() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    let pull = ours.primary().pull(Download::MinimalRanges);
    pull.perform(&session).await?;
    let done: Vec<_> = ours
        .replicate(Download::MinimalRanges)
        .push()
        .every(stream::iter([()]))
        .perform(&session)
        .collect()
        .await;
    assert!(matches!(&done[..], [Ok(Replicated::Pushed(_))]), "{done:?}");
    assert_eq!(held(&ours, &session).await?.len(), 1, "one side is read");
    Ok(())
}

/// A commit into the layer, landing under each block the replication reads in
/// turn, is kept: here, by a stack opened anew, and at the peer.
async fn it_keeps_it_wherever_it_lands<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()>
where
    Peer<S, Session>: Clone,
{
    let mut lost = Vec::new();
    for at in 1.. {
        let (ours, theirs) = written_by_two(env, peer).await?;
        let interposing = Interposing::new(env.clone());
        let stack = ours.clone();
        interposing.under(Under::NodeRead, at, move |env| {
            Box::pin(async move {
                let between = stack.assert(note("between")).perform(env).await;
                between.expect("the commit lands");
            })
        });
        for done in replicated(&ours, 1, &interposing).await {
            match done {
                // It landed while the pull merged the heads, which moves
                // nothing, so the remote refuses the push after it too: the
                // tick takes both.
                Ok(_)
                | Err(ReplicateError::Pull(PullError::Publish(PublishError::VersionMismatch {
                    ..
                })))
                | Err(ReplicateError::Push(PushError::NonFastForward { .. })) => {}
                Err(error) => return Err(error.into()),
            }
        }
        if !interposing.fired() {
            assert!(at > 1, "a replication reads a block");
            break;
        }
        let here = held(&ours, env).await?;
        let anew = ours.primary().stack().perform(env).await?;
        let anew = held(&anew, env).await?;
        theirs.sync(Download::MinimalRanges).perform(env).await?;
        let theirs = theirs.primary().stack().perform(env).await?;
        let there = held(&theirs, env).await?;
        if here != all() || anew != all() || there != all() {
            lost.push(format!(
                "block {at}: here {here:?}, opened anew {anew:?}, at the peer {there:?}"
            ));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_replication() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_replication_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}

/// A merge that failed, overtaken each time, is told, and what was pulled
/// and written is pushed all the same. The next tick merges the layer with
/// nothing to pull, and the one after it reads nothing.
#[dialog_common::test]
async fn it_merges_on_a_tick_what_a_step_failed_to() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    let mut merged = Merged::default();
    let env = Interposing::new(session.clone());
    let commits = Arc::new(AtomicUsize::new(0));
    overtaking(&env, &ours, &ours.primary().revision(), &commits);
    let step = Step {
        pull: Take::Upstreams,
        push: true,
        confirm: true,
        unsure: false,
        again: false,
    };
    let download = Download::MinimalRanges;
    let done = pass(&ours, &env, &step, true, &mut merged, &download).await;
    env.disarm();
    assert!(
        matches!(
            &done[..],
            [
                Ok(Replicated::Pulled(_)),
                Err(ReplicateError::Commit(CommitError::Publish(
                    PublishError::VersionMismatch { .. }
                ))),
                Ok(Replicated::Pushed(_)),
                // Recording where the layers stand may be overtaken as well.
                ..,
            ]
        ),
        "{done:?}"
    );
    assert_eq!(held(&ours, &session).await?.len(), 1, "one side is read");

    let done = tick(&ours, &mut merged, &session).await;
    assert!(
        matches!(
            &done[..],
            [Ok(Replicated::Pulled(_)), Ok(Replicated::Pushed(_))]
        ),
        "{done:?}"
    );
    assert_eq!(held(&ours, &session).await?, [all()[1], all()[2]]);

    let head = ours.primary().revision();
    let env = Interposing::new(session.clone());
    env.under(Under::NodeRead, 1, |_| Box::pin(async {}));
    let done = tick(&ours, &mut merged, &env).await;
    assert!(done.is_empty() && !env.fired(), "{done:?}");
    assert_eq!(ours.primary().revision(), head);
    Ok(())
}

/// A merge that failed is made again where nothing more comes: the upstreams
/// say nothing and the host gives no ticks.
#[dialog_common::test]
async fn it_merges_after_a_while_what_a_step_failed_to() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    let env = Interposing::new(session.clone());
    let commits = Arc::new(AtomicUsize::new(0));
    overtaking(&env, &ours, &ours.primary().revision(), &commits);
    let events = ours.replicate(Download::MinimalRanges).pull().perform(&env);
    pin_mut!(events);
    assert!(matches!(
        events.next().await,
        Some(Ok(Replicated::Pulled(_)))
    ));
    let overtaken = |event: &Option<Result<Replicated, ReplicateError>>| {
        matches!(
            event,
            Some(Err(ReplicateError::Commit(CommitError::Publish(
                PublishError::VersionMismatch { .. }
            ))))
        )
    };
    let failed = events.next().await;
    assert!(overtaken(&failed), "{failed:?}");
    env.disarm();
    assert_eq!(held(&ours, &session).await?.len(), 1, "one side is read");

    let mut merged = events.next().await;
    if overtaken(&merged) {
        // Recording where the layers stand may have been overtaken as well.
        merged = events.next().await;
    }
    let head = ours.primary().revision().expect("a head");
    assert!(
        matches!(&merged, Some(Ok(Replicated::Pulled(at))) if *at == head),
        "{merged:?}"
    );
    assert_eq!(held(&ours, &session).await?, [all()[1], all()[2]]);
    Ok(())
}

/// A pull that a commit of this replica got in the way of is made again where
/// nothing more comes, and merges the layer as the first would have.
#[dialog_common::test]
async fn it_pulls_again_what_a_commit_got_in_the_way_of() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for at in 1.. {
        let (ours, _) = written_by_two(&session, &peer).await?;
        let env = Interposing::new(session.clone());
        let stack = ours.clone();
        env.under(Under::NodeRead, at, move |env| {
            Box::pin(async move {
                let between = stack.assert(note("between")).perform(env).await;
                between.expect("the commit lands");
            })
        });
        let events = ours.replicate(Download::MinimalRanges).pull().perform(&env);
        pin_mut!(events);
        let first = events.next().await;
        assert!(env.fired(), "a pull loses to a commit at some block");
        if !matches!(
            first,
            Some(Err(ReplicateError::Pull(PullError::Publish(
                PublishError::VersionMismatch { .. }
            ))))
        ) {
            continue;
        }
        let again = events.next().await;
        let head = ours.primary().revision().expect("a head");
        assert!(
            matches!(&again, Some(Ok(Replicated::Pulled(at))) if *at == head),
            "{again:?}"
        );
        assert_eq!(held(&ours, &session).await?, all());
        return Ok(());
    }
    Ok(())
}

/// A step that could not read where the layers stand made no pull, so the
/// upstream is pulled from once that reads, where nothing more comes.
#[dialog_common::test]
async fn it_pulls_what_a_step_that_could_not_begin_was_to() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    let before = ours.primary().revision().expect("a head");
    let env = Failing::new(session.clone());
    env.fail(Blake3Hash::from(*before.tree.hash()));
    let events = ours.replicate(Download::MinimalRanges).pull().perform(&env);
    pin_mut!(events);
    let first = events.next().await;
    assert!(
        matches!(first, Some(Err(ReplicateError::Commit(_)))),
        "{first:?}"
    );
    assert_eq!(ours.primary().revision(), Some(before));
    env.heal();

    let next = select(
        events.next(),
        Box::pin(time::sleep(Duration::from_secs(20))),
    )
    .await;
    let Either::Left((next, _)) = next else {
        panic!("nothing is pulled");
    };
    let head = ours.primary().revision().expect("a head");
    assert!(
        matches!(&next, Some(Ok(Replicated::Pulled(at))) if *at == head),
        "{next:?}"
    );
    assert_eq!(held(&ours, &session).await?, [all()[1], all()[2]]);
    Ok(())
}

/// The peer writes and pushes again, and another handle of the branch pulls
/// it, where nothing got in its way.
async fn pulled_by_another<S: PeerSpace>(
    ours: &Stack,
    theirs: &Stack,
    env: &Peer<S, Session>,
) -> Result<bool> {
    theirs.assert(note("again")).perform(env).await?;
    theirs.primary().push().perform(env).await?;
    let pull = ours.primary().pull(Download::MinimalRanges);
    Ok(matches!(pull.perform(env).await, Ok(Some(_))))
}

/// The three notes a layer holds once what [`pulled_by_another`] brought is
/// merged.
fn has_all_three(rows: &[impl AsRef<str>]) -> bool {
    let has = |text: &str| rows.iter().any(|row| row.as_ref().contains(text));
    has("\"again\"") && has("\"ours\"") && has("\"theirs\"")
}

/// What another handle pulls once the layers were merged is not taken for
/// merged: the step notes the head it merged at, and the next tick merges.
#[dialog_common::test]
async fn it_merges_what_another_handle_pulled_after_a_merge() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, theirs) = written_by_two(&session, &peer).await?;
    let mut step = Pass::begin(&ours, &session).await?;
    step.pull(Download::MinimalRanges, None, true, &session)
        .await?;
    let done = step.merge(&session).await?;
    assert!(done.pointed, "the layer had two sides");
    assert_eq!(done.head, ours.primary().revision());
    assert!(pulled_by_another(&ours, &theirs, &session).await?);
    let mut merged = Merged {
        head: done.head,
        ..Merged::default()
    };
    assert!(merged.waits(&ours));
    tick(&ours, &mut merged, &session).await;
    let rows = held(&ours, &session).await?;
    assert!(has_all_three(&rows), "{rows:?}");
    Ok(())
}

/// The same with the other handle's pull beside each cell write of a step in
/// turn, so that some land as the merge ends. Native only: it needs a second
/// task. On the web `it_merges_what_another_handle_pulled_after_a_merge`
/// covers what the step notes.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_what_another_handle_pulls_as_a_merge_ends() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut unread = Vec::new();
    for under in [Under::CellWrite, Under::CellTaken] {
        for at in 1.. {
            let (ours, theirs) = written_by_two(&session, &peer).await?;
            let env = Interposing::new(session.clone());
            let beside = Arc::new(Mutex::new(None));
            let (one, two, own, handle) = (
                ours.clone(),
                theirs.clone(),
                session.clone(),
                beside.clone(),
            );
            env.under(under, at, move |_| {
                Box::pin(async move {
                    // Beside the write, whose writer holds the branch.
                    let other = async move { pulled_by_another(&one, &two, &own).await };
                    *handle.lock() = Some(tokio::spawn(other));
                    for _ in 0..(at % 7) * 5 {
                        tokio::task::yield_now().await;
                    }
                })
            });
            let step = Step {
                pull: Take::Upstreams,
                push: false,
                confirm: true,
                unsure: false,
                again: false,
            };
            let mut merged = Merged::default();
            let download = Download::MinimalRanges;
            let first = pass(&ours, &env, &step, true, &mut merged, &download).await;
            env.disarm();
            if !env.fired() {
                assert!(at > 1, "a step writes a cell");
                break;
            }
            let other = beside.lock().take().expect("the other handle was begun");
            let landed = other.await??;
            // Every upstream is watched and says nothing more.
            for _ in 0..3 {
                tick(&ours, &mut merged, &session).await;
            }
            let rows = held(&ours, &session).await?;
            if landed && !has_all_three(&rows) {
                unread.push(format!("{under:?} {at}: {rows:?} after {first:?}"));
            }
        }
    }
    assert!(unread.is_empty(), "{unread:#?}");
    Ok(())
}

/// The round trips the merge after a pull waits for, on a replica that read
/// none of `layers` layers of `size` rows another peer wrote; those of the
/// next commit into every layer; and those of that commit after a pull that
/// merged nothing.
async fn trips(size: usize, layers: usize) -> Result<(usize, usize, usize)> {
    let next = |layers: &[Entity]| {
        let mut rows = Changes::new();
        for layer in layers {
            row(layer, "doc:102", "next").assert(&mut rows);
        }
        rows
    };
    let cold = apart(size, layers).await?;
    let (ours, env) = (cold.ours, cold.env);
    let mut step = Pass::begin(&ours, &env).await?;
    step.pull(Download::MinimalRanges, None, true, &env).await?;
    let (done, merge) = env.rounds(Order::Together, step.merge(&env)).await;
    assert!(done?.pointed, "the layers had two sides");
    let commit = ours.assert(next(&cold.layers)).perform(&env);
    let (committed, after) = env.rounds(Order::Together, commit).await;
    committed?;

    let cold = apart(size, layers).await?;
    let (ours, env) = (cold.ours, cold.env);
    let pull = ours.primary().pull(Download::MinimalRanges);
    pull.perform(&env).await?;
    let commit = ours.assert(next(&cold.layers)).perform(&env);
    let (committed, unmerged) = env.rounds(Order::Together, commit).await;
    committed?;
    Ok((merge.len(), after.len(), unmerged.len()))
}

/// The merge waits for no more round trips than it takes off the next commit
/// into the layers, which then waits for none; and for no more over several
/// layers than over one.
#[dialog_common::test]
async fn it_takes_the_round_trips_of_a_merge_off_the_next_commit() -> Result<()> {
    for size in [1, 1_500] {
        let one = trips(size, 1).await?;
        let (merge, after, unmerged) = one;
        assert!(merge <= unmerged && after == 0, "{size} rows: {one:?}");
        assert_eq!(trips(size, 3).await?, one, "{size} rows in each of 3");
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_wide() -> Result<()> {
    for size in [1, 1_500] {
        for layers in [1, 32, 33, 64, 65] {
            println!(
                "ZW {size} rows, {layers} layers: {:?}",
                trips(size, layers).await?
            );
        }
    }
    Ok(())
}
