//! A sync that stops at a cell it writes, before the store takes the cell or
//! after, loses no note: the space is opened again, both replicas write and
//! sync, and every note is read on both.
//!
//! One that stops once its pull has landed and before the layer's two sides
//! are merged leaves the layer read at its newer side, which may not be the
//! replica's own. The stack reports it ([`Stack::set_aside`]), and the next
//! write into the layer or the next sync merges them.
//!
//! It stops at the cells only. The blocks a cell names are stored before it,
//! so a stop between two of them leaves blocks nothing names.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::pending;
use std::sync::Arc;

use anyhow::Result;
use dialog_identity::SpaceHandle;
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::future::{Either, select};
use tokio::sync::Notify;

use crate::helpers::{Interposing, Under};
#[cfg(not(target_arch = "wasm32"))]
use crate::stack::merge_history_tests::seeded_on_the_filesystem;
use crate::stack::sync_race_tests::{missing, note, notes};
use crate::{Download, LayerDeclaration, LayerType, RepositoryExt as _, Stack};

/// The replicas of the space `name`, `ours` and `theirs`, as the store holds
/// them.
async fn opened<S: PeerSpace>(
    name: &str,
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<[Stack; 2]> {
    let handle = SpaceHandle {
        peer: peer.did(),
        name: name.to_string(),
    };
    let repo = handle.open().perform(env).await?;
    let ours = repo.branch("ours").open().perform(env).await?;
    let theirs = repo.branch("theirs").open().perform(env).await?;
    Ok([
        ours.stack().perform(env).await?,
        theirs.stack().perform(env).await?,
    ])
}

async fn sync<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>) -> Result<()> {
    stack.sync(Download::MinimalRanges).perform(env).await?;
    Ok(())
}

/// Both replicas write into the layer, `ours` more often, and its sync stops
/// at the `at`-th cell it writes. Whether there was such a cell.
async fn stopped<S: PeerSpace>(
    name: &str,
    env: &Peer<S, Session>,
    peer: &Peer<S>,
    under: Under,
    at: u64,
) -> Result<bool>
where
    Peer<S, Session>: Clone,
{
    let handle = SpaceHandle {
        peer: peer.did(),
        name: name.to_string(),
    };
    let repo = handle.open().perform(env).await?;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    for replica in ["ours", "theirs"] {
        let branch = repo.branch(replica).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(env)
            .await?;
    }
    let [ours, theirs] = opened(name, env, peer).await?;
    ours.primary().push().perform(env).await?;
    ours.assert(note("first")).perform(env).await?;
    sync(&theirs, env).await?;
    ours.assert(note("second")).perform(env).await?;
    theirs.assert(note("theirs")).perform(env).await?;
    sync(&theirs, env).await?;

    let interposing = Interposing::new(env.clone());
    let reached = Arc::new(Notify::new());
    let stop = reached.clone();
    interposing.under(under, at, move |_| {
        Box::pin(async move {
            stop.notify_one();
            pending::<()>().await;
        })
    });
    let syncing = Box::pin(ours.sync(Download::MinimalRanges).perform(&interposing));
    match select(syncing, Box::pin(reached.notified())).await {
        Either::Left((synced, _)) => {
            synced?;
            Ok(false)
        }
        Either::Right(_) => Ok(true),
    }
}

/// What is wrong with the space `name` once it is opened again after
/// [`stopped`].
async fn resumed<S: PeerSpace>(
    name: &str,
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<Vec<String>> {
    let [ours, theirs] = opened(name, env, peer).await?;
    let mut wrong = Vec::new();
    // Stopped between its pull and its merge, the layer stands at its newer
    // side, theirs here, and says so. That it stays so until a sync gets
    // through, or a write merges the two, is issue #2310.
    let own = ["first", "second"];
    let hidden = missing(&ours, &own, env).await?;
    let told = ours.set_aside().iter().any(|aside| aside.layer == notes());
    if !hidden.is_empty() && !told {
        wrong.push(format!("ours hides {hidden:?} and does not say so"));
    }
    // A write into the layer merges the two, with no sync.
    ours.assert(note("ours after")).perform(env).await?;
    let hidden = missing(&ours, &["first", "second", "ours after"], env).await?;
    if !hidden.is_empty() {
        wrong.push(format!("ours misses {hidden:?} after its write"));
    }
    theirs.assert(note("theirs after")).perform(env).await?;
    for _ in 0..3 {
        sync(&ours, env).await?;
        sync(&theirs, env).await?;
    }
    let all = ["first", "second", "theirs", "ours after", "theirs after"];
    for (replica, stack) in ["ours", "theirs"]
        .iter()
        .zip(opened(name, env, peer).await?)
    {
        let missing = missing(&stack, &all, env).await?;
        if !missing.is_empty() {
            wrong.push(format!("{replica} misses {missing:?} once synced"));
        }
    }
    Ok(wrong)
}

/// In memory, and so in the browser too, the space goes on in the session it
/// was stopped in, its stacks opened anew.
#[dialog_common::test]
async fn it_loses_no_note_when_a_sync_stops() -> Result<()> {
    let mut wrong = Vec::new();
    for under in [Under::CellWrite, Under::CellTaken] {
        for at in 1.. {
            let (session, peer) = test_session_with_peer().await;
            let name = unique_name("stopped");
            if !stopped(&name, &session, &peer, under, at).await? {
                assert!(at > 1, "a sync writes a cell");
                break;
            }
            for what in resumed(&name, &session, &peer).await? {
                wrong.push(format!("{under:?} {at}: {what}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// On the filesystem the space is opened again from its folder, by a peer and
/// a session that share nothing with those it was stopped in. Native only: the
/// filesystem provider is the native one; `it_loses_no_note_when_a_sync_stops`
/// covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_loses_no_note_when_a_sync_stops_and_its_folder_is_opened_again() -> Result<()> {
    let mut wrong = Vec::new();
    for under in [Under::CellWrite, Under::CellTaken] {
        for at in 1.. {
            let root = tempfile::tempdir()?;
            let seed = Seed::new(at);
            let name = unique_name("stopped");
            let reached = {
                let (session, peer) = seeded_on_the_filesystem(&seed, root.path()).await?;
                stopped(&name, &session, &peer, under, at).await?
            };
            if !reached {
                assert!(at > 1, "a sync writes a cell");
                break;
            }
            let (session, peer) = seeded_on_the_filesystem(&seed, root.path()).await?;
            for what in resumed(&name, &session, &peer).await? {
                wrong.push(format!("{under:?} {at}: {what}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
