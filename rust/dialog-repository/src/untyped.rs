//! A future whose type is erased, to leave a host room for its own calls.

#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;

/// A future, its type erased. A host that spawns a write has the compiler
/// prove the write's future `Send` and lay it out, both through every
/// future it awaits, and the ones a write nests are deep enough to use up
/// most of the default recursion limit. Both stop at a `dyn`.
///
/// `tests/spawned_depth.rs` holds the room this leaves.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type Untyped<'a, T> = BoxFuture<'a, T>;
/// A future, its type erased.
#[cfg(target_arch = "wasm32")]
pub(crate) type Untyped<'a, T> = LocalBoxFuture<'a, T>;
