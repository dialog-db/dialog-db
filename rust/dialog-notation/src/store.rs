//! What the notation reads and stages through: the traits it asks of
//! the store it is given, so that nothing else in it names a branch.
//!
//! - [`Read`]: the rows of a query as the store stands, with rules laid
//!   over that read alone, and what the read left out ([`Rows`]). A
//!   branch, a stack and a transaction are each read alike, a
//!   transaction with what it stages.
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

use dialog_capability::Pending;
use dialog_common::ConditionalSend;
use dialog_query::DeductiveRule;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::error::EvaluationError;
use dialog_query::query::Application;
use dialog_repository::Asker;

mod repository;

pub(crate) use repository::left_out_of;

pub use crate::diagnostic::LeftOut;

/// What a read gave: its rows, and what its derivation reached and left
/// out, so the rows may be fewer than the store would give with it.
#[derive(Clone, Debug)]
pub struct Rows<T> {
    /// The rows, as the read gave them.
    pub rows: Vec<T>,
    /// What the read left out, each once.
    pub left_out: Vec<LeftOut>,
}

/// A store the notation reads from: the rows of a query as it stands.
pub trait Read<E> {
    /// The rows `query` answers, each rule of `rules` laid over this read
    /// alone: resolved by it, and not written to the store. And what the
    /// read left out, which nothing drops: a caller that reads only the
    /// rows says so by not reading `left_out`.
    ///
    /// The future is boxed, `Send` on native: an embedder awaits it inside
    /// a future it spawns, and a future returned as `impl Future` with a
    /// lifetime is not `Send` for every lifetime there (rust-lang/rust#100013).
    fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend;

    /// Read as much of the store as the first fact `query` answers takes, so
    /// that a read of it after this one waits for that much less. What it
    /// answers, and a failure, are the later read's to say.
    fn begin<'a>(&'a self, query: AttributeQueryAll, env: &'a E) -> Pending<'a, ()>;

    /// [`read`](Self::read), for `asker`: what was begun for the same asker
    /// does not count as another reader beside it
    /// ([`SelectQuery::asked_by`](dialog_repository::SelectQuery::asked_by)).
    fn read_for<'a, Q>(
        &'a self,
        _asker: &'a Asker,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        self.read(query, rules, env)
    }

    /// [`begin`](Self::begin), for `asker`, who reads the answer it is begun
    /// for ([`read_for`](Self::read_for)).
    fn begin_for<'a>(
        &'a self,
        _asker: &'a Asker,
        query: AttributeQueryAll,
        env: &'a E,
    ) -> Pending<'a, ()> {
        self.begin(query, env)
    }

    /// Read what a commit of this store reads first, whatever it writes, so
    /// that the commit does not. Nothing, unless this is a transaction.
    fn begin_commit<'a>(&'a self, _env: &'a E) -> Pending<'a, ()> {
        Box::pin(async {})
    }
}
