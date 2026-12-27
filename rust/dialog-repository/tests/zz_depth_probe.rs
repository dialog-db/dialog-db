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
async fn it_probes() -> anyhow::Result<()> {
    async fn c0(branch: Branch, peer: Peer<VolatileSpace>) -> bool {
        branch.transaction().commit().perform(&peer).await.is_ok()
    }
    calls!(c0 c1 c2 c3 c4 c5 c6 c7 c8 c9 c10 c11 c12 c13 c14 c15 c16 c17 c18 c19 c20 c21 c22 c23 c24 c25 c26 c27 c28 c29 c30 c31 c32);
    let peer = test_peer().await;
    let repo = test_repo(&peer, &peer).await;
    let branch = repo.branch("main").open().perform(&peer).await?;
    assert!(spawnable(c32(branch, peer)).await);
    Ok(())
}
