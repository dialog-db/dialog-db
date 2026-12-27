//! How deep in its own calls a host may spawn a write.
//!
//! The compiler proves that a spawned future is `Send` by walking through
//! every future inside it, and gives up after the crate's recursion limit,
//! 128 steps unless the crate asks for more. The futures a write nests use
//! up some of them, and the rest is what a host has for its own calls.
//!
//! Laying the future out goes through the same futures and counts against
//! the same limit.
//!
//! The guard is that this file builds: a write nested deeper fails it with
//! `overflow evaluating the requirement` (E0275) or, for the layout,
//! `queries overflow the depth limit`. Which comes first differs between
//! compilers, so a build with a newer one than CI's can pass where CI's
//! fails. The cure is a future of the write whose type is erased
//! (`untyped.rs`), not fewer calls here. It is a test target, so a
//! crate of its own, and says nothing of a recursion limit. It must not.
//! The levels are the most v0.5.0 built. On the web nothing asks for `Send`,
//! so there the file builds whatever the depth, and only the writes are
//! checked.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_common::ConditionalSend;
use dialog_peer::Peer;
use dialog_peer::helpers::{test_peer, test_repo};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

/// What a runtime asks of a future it spawns.
fn spawnable<F: Future + ConditionalSend + 'static>(future: F) -> F {
    future
}

/// An `async fn` for each name, each awaiting the one before it.
macro_rules! calls {
    ($inner:ident) => {};
    ($inner:ident $outer:ident $($more:ident)*) => {
        async fn $outer(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
            $inner(branch, peer).await
        }
        calls!($outer $($more)*);
    };
}

#[dialog_common::test]
async fn it_spawns_a_commit_twenty_one_calls_deep() -> anyhow::Result<()> {
    async fn commit(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
        branch.transaction().commit().perform(&peer).await.is_ok()
    }
    calls!(commit a b c d e f g h i j k l m n o p q r s t u);

    let peer = test_peer().await;
    let repo = test_repo(&peer, &peer).await;
    let branch = repo.branch("main").open().perform(&peer).await?;
    assert!(spawnable(u(branch, peer)).await);
    Ok(())
}

#[dialog_common::test]
async fn it_spawns_a_publish_eighteen_calls_deep() -> anyhow::Result<()> {
    async fn publish(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
        let publishing = branch.transaction().commit().publish();
        publishing.perform(&peer).await.is_ok()
    }
    calls!(publish a b c d e f g h i j k l m n o p q r);

    let peer = test_peer().await;
    let repo = test_repo(&peer, &peer).await;
    let branch = repo.branch("main").open().perform(&peer).await?;
    assert!(spawnable(r(branch, peer)).await);
    Ok(())
}

#[dialog_common::test]
async fn it_spawns_a_migration_eighteen_calls_deep() -> anyhow::Result<()> {
    async fn migrate(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
        branch.migrate().perform(&peer).await.is_ok()
    }
    calls!(migrate a b c d e f g h i j k l m n o p q r);

    let peer = test_peer().await;
    let repo = test_repo(&peer, &peer).await;
    let branch = repo.branch("main").open().perform(&peer).await?;
    assert!(spawnable(r(branch, peer)).await);
    Ok(())
}

/// A stack writes through its branch and one future more. What v0.5.0 built
/// of it is not measured, so it gets as many calls as a publish.

#[dialog_common::test]
async fn it_spawns_an_applications_migration_eighteen_calls_deep() -> anyhow::Result<()> {
    async fn migrate(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
        let Ok(Some(begun)) = branch.migration().perform(&peer).await else {
            // A branch with no head has nothing to migrate.
            return branch.revision().is_none();
        };
        match begun.batch.transaction().commit().perform(&peer).await {
            Ok(batch) => batch.migrate().perform(&peer).await.is_ok(),
            Err(_) => false,
        }
    }
    calls!(migrate a b c d e f g h i j k l m n o p q r);

    let peer = test_peer().await;
    let repo = test_repo(&peer, &peer).await;
    let branch = repo.branch("main").open().perform(&peer).await?;
    assert!(spawnable(r(branch, peer)).await);
    Ok(())
}

/// A stack writes through its branch and one future more. What v0.5.0 built
/// of it is not measured, so it gets as many calls as a publish.

#[dialog_common::test]
async fn it_spawns_a_publish_through_a_stack_eighteen_calls_deep() -> anyhow::Result<()> {
    async fn publish(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
        let Ok(stack) = branch.stack().perform(&peer).await else {
            return false;
        };
        let publishing = stack.transaction().commit().publish();
        publishing.perform(&peer).await.is_ok()
    }
    calls!(publish a b c d e f g h i j k l m n o p q r);

    let peer = test_peer().await;
    let repo = test_repo(&peer, &peer).await;
    let branch = repo.branch("main").open().perform(&peer).await?;
    assert!(spawnable(r(branch, peer)).await);
    Ok(())
}
