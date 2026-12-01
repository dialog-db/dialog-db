use async_stream::try_stream;
use dialog_common::ConditionalSend;
use dialog_corpus::Entity;

use crate::concept::descriptor::ConceptDescriptor;
use crate::error::EvaluationError;
use crate::selection;
use crate::selection::Match;

use super::Output;

/// The outcome of restricting an [`Application`] to a single subject
/// entity — the goal-directed unit incremental maintenance
/// re-derives with (DRed's delete/re-derive step, scoped to one
/// entity).
#[derive(Clone, Debug)]
pub enum Restriction<Q> {
    /// The query restricted to the entity: evaluating it yields
    /// exactly the original query's rows whose subject is the
    /// entity.
    Scoped(Q),
    /// The original query can never produce rows for this entity
    /// (its subject is pinned to a different one); nothing to
    /// re-derive.
    Unaffected,
    /// The query cannot be scoped to one subject; the maintainer
    /// falls back to full re-evaluation.
    Unsupported,
}

/// A query pattern that can be evaluated against a provider to produce
/// typed results.
///
/// Every `#[derive(Concept)]` and `#[derive(Formula)]` query struct
/// implements `Application`. The trait has two core methods:
/// - [`evaluate`](Application::evaluate) — takes a selection stream and an
///   environment, and returns a new selection stream with additional bindings.
/// - [`realize`](Application::realize) — converts a fully-bound
///   [`Match`](crate::selection::Match) into the concrete `Conclusion` type.
///
/// The convenience method [`perform`](Application::perform) chains them
/// together into a single `Output<Conclusion>` stream ready for consumption.
pub trait Application: Clone + ConditionalSend + 'static {
    /// The concrete result type produced by this query.
    type Conclusion: ConditionalSend + 'static;

    /// Evaluate this query, producing a selection stream.
    fn evaluate<'a, Env, M: selection::Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl selection::Selection + 'a
    where
        Env: crate::Scope<'a>;

    /// Convert a match into a concrete result value.
    fn realize(&self, input: selection::Match) -> Result<Self::Conclusion, EvaluationError>;

    /// Restrict this query to a single subject entity, when the
    /// query type supports it. The default is
    /// [`Restriction::Unsupported`]: incremental maintainers fall
    /// back to full re-evaluation.
    fn restrict(&self, _entity: &Entity) -> Restriction<Self>
    where
        Self: Sized,
    {
        Restriction::Unsupported
    }

    /// Re-express a conclusion derived by one of this query's
    /// [restrictions](Self::restrict) in this query's own shape. A
    /// restriction pins the subject to a constant, so what it
    /// realizes can differ in form from what this query realizes for
    /// the same facts (a concept conclusion's match lacks the subject
    /// variable's binding). Incremental maintainers pass every
    /// re-derived row through here so maintained and recomputed rows
    /// are indistinguishable. The default returns the conclusion
    /// unchanged, which is right for any conclusion that carries only
    /// resolved values.
    fn adopt(&self, conclusion: Self::Conclusion) -> Result<Self::Conclusion, EvaluationError> {
        Ok(conclusion)
    }

    /// The bindings `conclusion` was realized from: the row of this
    /// query's [`evaluate`](Self::evaluate) that [`realize`](Self::realize)
    /// turned into it, as far as its variables go. What a maintainer
    /// that holds conclusions needs to join them again, as a
    /// subscription of a [`Fold`](crate::Fold) folds the rows its inner
    /// subscriptions report. Only the bindings are given, not the
    /// claims a row cites. The default is `None`: the conclusion does
    /// not carry them, and such a maintainer cannot use this query.
    fn bindings(&self, _conclusion: &Self::Conclusion) -> Option<Match> {
        None
    }

    /// The variables every row of this query binds, present or absent,
    /// when the query can say: what a [`Fold`](crate::Fold) needs to
    /// know, when it is built, of the query whose rows are its groups.
    /// The default is `None`: the query does not say, and a fold over it
    /// assumes it binds nothing it needs.
    fn binds(&self) -> Option<Vec<&str>> {
        None
    }

    /// The concept this query applies, when it is a concept query.
    /// Incremental maintainers use it to resolve the rule set and
    /// decide whether per-entity restriction is sound (every rule
    /// entity-local, no recursion).
    fn concept(&self) -> Option<&ConceptDescriptor> {
        None
    }

    /// Execute this query against an environment, returning a stream of typed results.
    fn perform<'a, Env>(self, env: &'a Env) -> impl Output<Self::Conclusion> + 'a
    where
        Env: crate::Scope<'a>,
        Self: Sized,
    {
        let query = self.clone();
        let results = Box::pin(self.evaluate(Match::new().seed(), env));
        try_stream! {
            for await each in results {
                yield query.realize(each?)?;
            }
        }
    }
}
