//! A nested fold whose depth is set at run time.
//!
//! A [`Fold`] over a fold over a fold is a type as deep as the nesting:
//! `Fold<G, Fold<G, Fold<G, Q>>>`. A structure whose depth only its
//! text knows, a view's chain of repeats, cannot be written as one such
//! type for every depth. [`Deep`] is any depth of folds over one query
//! type `Q`: the innermost level a [`Fold`] of `Q` over `Q`, and each
//! level above it a fold of `Q` over the level below, boxed. It reads,
//! realizes and hashes as the nesting it holds, level for level, so a
//! `Deep` of two levels gives the rows, the conclusions and the
//! [`QueryHash`](crate::QueryHash) of the `Fold<Q, Fold<Q, Q>>` it holds.

use std::pin::Pin;

use super::Application;
use super::fold::{Fold, FoldConclusion};
use crate::error::EvaluationError;
use crate::selection::{Match, Selection};

/// Folds of `Q`, nested to a depth set at run time (see the [module
/// docs](self)).
#[derive(Clone, Debug)]
pub enum Deep<Q> {
    /// The innermost level: a fold of `Q` over `Q`.
    One(Fold<Q, Q>),
    /// A level over the level below it.
    More(Box<Fold<Q, Deep<Q>>>),
}

impl<Q> Deep<Q> {
    /// The levels it nests, one for [`Deep::One`].
    pub fn depth(&self) -> usize {
        match self {
            Deep::One(_) => 1,
            Deep::More(fold) => 1 + fold.inputs().depth(),
        }
    }
}

/// Written as the fold it holds, so that it hashes as that nesting does.
impl<Q: serde::Serialize> serde::Serialize for Deep<Q> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Deep::One(fold) => fold.serialize(serializer),
            Deep::More(fold) => fold.serialize(serializer),
        }
    }
}

impl<Q: Application> Application for Deep<Q> {
    type Conclusion = FoldConclusion;

    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        // Boxed, so that a level's selection does not hold the type of
        // the levels below it.
        let selection: Pin<Box<dyn Selection + 'a>> = match self {
            Deep::One(fold) => Box::pin(fold.evaluate(selection, env)),
            Deep::More(fold) => Box::pin((*fold).evaluate(selection, env)),
        };
        selection
    }

    fn realize(&self, input: Match) -> Result<FoldConclusion, EvaluationError> {
        match self {
            Deep::One(fold) => fold.realize(input),
            Deep::More(fold) => fold.realize(input),
        }
    }

    fn binds(&self) -> Option<Vec<&str>> {
        match self {
            Deep::One(fold) => fold.binds(),
            Deep::More(fold) => fold.binds(),
        }
    }

    fn bindings(&self, conclusion: &FoldConclusion) -> Option<Match> {
        match self {
            Deep::One(fold) => fold.bindings(conclusion),
            Deep::More(fold) => fold.bindings(conclusion),
        }
    }
}
