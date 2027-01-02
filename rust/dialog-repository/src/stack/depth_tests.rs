//! How much stack a host's own sync, pull and commit take (#2210).
//!
//! A future that holds another by value is laid out, and built, on the stack
//! of whoever polls it, so a merge that wraps one stream in the next takes
//! the room of all of them several times over. A thread of a Rust program has
//! 2 MiB unless it asks for more, and the host's own frames come out of the
//! same. The cure of a failure here is a box round the largest frame
//! (`gdb` lists them), not a larger number.
//!
//! Native only: a browser gives no thread a stack of a chosen size, and needs
//! far less. Of the 1 MiB a WebAssembly module gets, an optimized sync took
//! 128 KiB there where it took 975 here. `sync_race_tests` syncs, pulls and
//! commits there on the stack it has.

use std::thread;

use anyhow::Result;
use dialog_common::ConditionalSend;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use tokio::runtime::Builder;

use crate::Download;
use crate::stack::sync_race_tests::{note, written_by_two};

/// The stack a debug build gets, in KiB. Its frames hold every
/// value on its own, so it says little of what a host needs, and is there
/// for a frame that grows many times over.
const DEBUG: usize = 2048;

/// What an optimized sync that merges a layer gets, in KiB. It took 351 when
/// this was written, and 975 when the test of #2210 overflowed.
const SYNC: usize = 512;

/// What an optimized pull that merges gets: it took 95, and 543 before.
const PULL: usize = 256;

/// What an optimized commit gets: it took 287 through a stack, 223 on its
/// branch.
const COMMIT: usize = 384;

/// Runs `work` on a thread with a stack of `optimized` KiB, or [`DEBUG`] in
/// a debug build.
fn on_a_stack_of<T: ConditionalSend>(
    optimized: usize,
    work: impl Future<Output = T> + ConditionalSend,
) -> Result<T> {
    let size = if cfg!(debug_assertions) {
        DEBUG
    } else {
        optimized
    };
    thread::scope(|scope| {
        let thread = thread::Builder::new()
            .stack_size(size * 1024)
            .spawn_scoped(scope, || {
                let runtime = Builder::new_current_thread().enable_all().build()?;
                Ok(runtime.block_on(Box::pin(work)))
            })?;
        thread.join().expect("the work does not panic")
    })
}

#[dialog_common::test]
async fn it_syncs_a_layer_two_replicas_wrote_on_a_small_stack() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    on_a_stack_of(SYNC, ours.sync(Download::MinimalRanges).perform(&session))??;
    Ok(())
}

#[dialog_common::test]
async fn it_pulls_on_a_small_stack() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    let pull = ours.primary().pull(Download::MinimalRanges);
    let pulled = on_a_stack_of(PULL, pull.perform(&session))??;
    assert!(pulled.is_some(), "there was something to pull");
    Ok(())
}

#[dialog_common::test]
async fn it_commits_into_a_layer_on_a_small_stack() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    on_a_stack_of(COMMIT, ours.assert(note("again")).perform(&session))??;
    Ok(())
}

#[dialog_common::test]
async fn it_commits_to_a_branch_on_a_small_stack() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (ours, _) = written_by_two(&session, &peer).await?;
    let label = dialog_query::the!("doc/label")
        .of("doc:1".parse::<Entity>()?)
        .is("a label".to_string());
    let commit = ours.primary().transaction().assert(label).commit();
    on_a_stack_of(COMMIT, commit.publish().perform(&session))??;
    Ok(())
}
