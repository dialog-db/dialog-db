//! What the notation reads and stages through: the traits it asks of
//! the store it is given, so that nothing else in it names a branch.
//!
//! - [`Read`]: the rows of a query as the store stands, with rules laid
//!   over that read alone. A branch, a stack and a transaction are each
//!   read alike, a transaction with what it stages.
//!
//! The env a read is performed with is the caller's, and what it must
//! provide is the implementation's to say: the notation names no effect.
//! Resolution is not a trait of its own: what the analyzer needs of the
//! definitions in force is a read, through
//! [`Facts`](dialog_query::supplied::Facts).
//!
//! The implementations for the repository's branch, stack and
//! transactions are in this module's `repository` for now; they move to
//! `dialog-repository` once it may depend on the notation
//! (`design/macros/design-boundary.md`).

use std::future::Future;

use dialog_common::ConditionalSend;
use dialog_query::DeductiveRule;
use dialog_query::error::EvaluationError;
use dialog_query::query::Application;

mod repository;

/// A store the notation reads from: the rows of a query as it stands.
pub trait Read<E> {
    /// The rows `query` answers, each rule of `rules` laid over this read
    /// alone: resolved by it, and not written to the store.
    fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> impl Future<Output = Result<Vec<Q::Conclusion>, EvaluationError>> + ConditionalSend + 'a
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend;
}
