//! How deep the futures inside one commit nest.
//!
//! The compiler proves the futures of a commit `Send` in the crate that
//! makes the commit, and gives up after that crate's recursion limit, 128
//! steps unless it asks for more. A commit that evaluates rules nests the
//! futures of a query in its own, and where the types are erased on the way
//! (`untyped.rs`) no caller's own calls count, so `spawned_depth.rs` does not
//! see how much of the limit is used up between two of those places.
//!
//! The guard is that this file builds, under a limit lower than any crate has
//! that asks for none: a change that nests a commit's futures deeper fails
//! here, with `overflow evaluating the requirement` (E0275), before it fails
//! in the crates that use this one. The cure is a future whose type is erased
//! where the chain the error lists is longest, not a higher limit here.
//! Raising the limit gives away the room that is left.
//!
//! The commit must stay the only thing this crate builds. The compiler keeps
//! what it has proved, so a crate that also opens a space, which commits to
//! the registry, may prove a rule's read there by a shorter way, and the
//! commit's own way to it is then never walked. So the test makes no peer and
//! runs no commit: it only has one compiled.
//!
//! On the web nothing asks for `Send`, so there the file builds whatever the
//! depth, and the test says nothing.

#![recursion_limit = "112"]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::hint::black_box;
use std::pin::Pin;

use dialog_peer::Peer;
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

type Committing = Pin<Box<dyn Future<Output = bool>>>;

#[dialog_common::test]
fn it_builds_a_commit_with_room_left_under_the_recursion_limit() {
    let commit: fn(Branch, Peer<VolatileSpace>) -> Committing = |branch, peer| {
        Box::pin(async move { branch.transaction().commit().perform(&peer).await.is_ok() })
    };
    black_box(commit);
}
