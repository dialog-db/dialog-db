//! A nested fold whose depth is set at run time, [`Deep`], standing:
//! each level a [`FoldSubscription`] over the level below, as a
//! `Fold<G, Fold<G, Q>>` stands, the levels boxed instead of typed.

use std::future::Future;
use std::pin::Pin;

use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::Changes;
use dialog_query::error::EvaluationError;
use dialog_query::query::{Application, Deep};
use dialog_query::selection::Match;
use dialog_query::{Conclusion, FoldConclusion};

use super::levels::{LevelCounts, LevelRow, Lifted};
use super::{Delta, FoldInput, FoldSubscription, Standing, Subscription, sealed};
use crate::{Branch, OpenStackEnv, Stack};

/// A poll of a level below, boxed so that a level's future does not hold
/// the type of the levels below it.
#[cfg(not(target_arch = "wasm32"))]
type Polled<'a> = Pin<
    Box<dyn Future<Output = Result<Option<Delta<FoldConclusion>>, EvaluationError>> + Send + 'a>,
>;
#[cfg(target_arch = "wasm32")]
type Polled<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Delta<FoldConclusion>>, EvaluationError>> + 'a>>;

/// What keeps a [`Deep`] current: its innermost level a standing fold of
/// `Q` over `Q`, each level above a standing fold over the one below.
pub enum DeepSubscription<Q: Application> {
    /// The innermost level.
    One(Box<FoldSubscription<Q, Q, Subscription<Q>>>),
    /// A level over the level below it.
    More(Box<FoldSubscription<Q, Deep<Q>, DeepSubscription<Q>>>),
}

impl<Q: Application> sealed::Sealed for DeepSubscription<Q> {}

/// The same on each kind of level.
macro_rules! each {
    ($deep:expr, $level:ident => $then:expr) => {
        match $deep {
            DeepSubscription::One($level) => $then,
            DeepSubscription::More($level) => $then,
        }
    };
}

impl<Q> FoldInput<FoldConclusion> for DeepSubscription<Q>
where
    Q: Application + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    fn poll_input<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> impl Future<Output = Result<Option<Delta<FoldConclusion>>, EvaluationError>>
    + ConditionalSend
    + 'a {
        let polled: Polled<'a> = match self {
            DeepSubscription::One(level) => Box::pin(level.poll_input(env)),
            DeepSubscription::More(level) => Box::pin(level.poll_input(env)),
        };
        polled
    }

    fn recomputes(&self) -> usize {
        match self {
            DeepSubscription::One(level) => FoldInput::recomputes(&**level),
            DeepSubscription::More(level) => FoldInput::recomputes(&**level),
        }
    }

    fn maintenances(&self) -> usize {
        match self {
            DeepSubscription::One(level) => FoldInput::maintenances(&**level),
            DeepSubscription::More(level) => FoldInput::maintenances(&**level),
        }
    }

    fn projection(&self) -> Option<&str> {
        match self {
            DeepSubscription::One(level) => FoldInput::projection(&**level),
            DeepSubscription::More(level) => FoldInput::projection(&**level),
        }
    }

    fn enter_levels(&mut self, outer: &[String], read_whole: bool) {
        each!(self, level => level.enter_levels(outer, read_whole))
    }

    fn take_lifted(&mut self) -> Vec<Lifted> {
        each!(self, level => level.take_lifted())
    }

    fn level_rows(&self) -> Result<Vec<(Match, LevelRow)>, EvaluationError> {
        each!(self, level => level.level_rows())
    }

    fn rows_built(&self) -> usize {
        each!(self, level => level.rows_built())
    }

    fn level_counts(&self, counts: &mut Vec<LevelCounts>) {
        each!(self, level => level.level_counts(counts))
    }

    fn left_out(&self, into: &mut Vec<crate::Entry>) {
        each!(self, level => level.left_out(into))
    }

    fn lay(self, laid: Changes) -> Self {
        match self {
            DeepSubscription::One(level) => DeepSubscription::One(Box::new((*level).lay(laid))),
            DeepSubscription::More(level) => DeepSubscription::More(Box::new((*level).lay(laid))),
        }
    }
}

impl<Q> Standing for Deep<Q>
where
    Q: Standing<Standing = Subscription<Q>> + Clone + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    type Standing = DeepSubscription<Q>;

    fn stand_over_branch(self, branch: &Branch) -> DeepSubscription<Q> {
        match self {
            Deep::One(fold) => DeepSubscription::One(Box::new(fold.stand_over_branch(branch))),
            Deep::More(fold) => DeepSubscription::More(Box::new((*fold).stand_over_branch(branch))),
        }
    }

    fn stand_over_stack(self, stack: &Stack) -> DeepSubscription<Q> {
        match self {
            Deep::One(fold) => DeepSubscription::One(Box::new(fold.stand_over_stack(stack))),
            Deep::More(fold) => DeepSubscription::More(Box::new((*fold).stand_over_stack(stack))),
        }
    }
}
