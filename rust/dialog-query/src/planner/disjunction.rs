use core::pin::Pin;

use crate::Value;
use crate::concept::query::nesting::Descent;
use crate::selection::{Match, Selection};
use crate::stream::{fork_stream, stream_select};
use crate::try_stream;
use crate::type_system::Type as Kind;
use futures_util::stream::empty;

use super::Conjunction;

/// A union of alternative [`Conjunction`] plans whose result streams are merged.
///
/// When a concept has multiple deductive rules, each rule body produces a
/// separate `Conjunction`. A `Disjunction` combines them so that evaluation runs all
/// alternatives concurrently and yields the union of their matches. This
/// is the disjunction counterpart to `Conjunction`'s conjunction.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Disjunction {
    /// No alternatives - produces no results
    #[default]
    Empty,
    /// Single alternative join
    Solo(Conjunction),
    /// Two alternative joins
    Duet(Conjunction, Conjunction),
    /// Three or more alternative joins (recursive)
    Or(Box<Disjunction>, Conjunction),
}

impl Disjunction {
    /// Creates a new empty join (identity).
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a new join of two plans.
    /// Every alternative, in order.
    pub fn conjunctions(&self) -> Vec<&Conjunction> {
        match self {
            Self::Empty => Vec::new(),
            Self::Solo(one) => vec![one],
            Self::Duet(left, right) => vec![left, right],
            Self::Or(left, right) => {
                let mut all = left.conjunctions();
                all.push(right);
                all
            }
        }
    }

    /// This disjunction with `right` as one more alternative.
    pub fn or(self, right: Conjunction) -> Self {
        match self {
            Self::Empty => Self::Solo(right),
            Self::Solo(left) => Self::Duet(left, right),
            _ => Self::Or(Box::new(self), right),
        }
    }

    /// This disjunction with `bounds` stated on the scans of its first
    /// alternative, a concept's stored facts. A rule of the concept derives
    /// its rows another way, and the comparison above filters what it gives.
    pub fn bounded(&self, bounds: &[(String, Kind)]) -> Self {
        match self {
            Self::Empty => Self::Empty,
            Self::Solo(first) => Self::Solo(first.bounded(bounds)),
            Self::Duet(first, second) => Self::Duet(first.bounded(bounds), second.clone()),
            Self::Or(rest, last) => Self::Or(Box::new(rest.bounded(bounds)), last.clone()),
        }
    }

    /// Whether [`ranges_widely`](Self::ranges_widely) is worth asking. See
    /// [`Conjunction::may_range_widely`].
    pub(crate) fn may_range_widely(&self, whole: &Self, base: &Match) -> bool {
        match (self.conjunctions().first(), whole.conjunctions().first()) {
            (Some(ranged), Some(whole)) => ranged.may_range_widely(whole, base),
            _ => false,
        }
    }

    /// Whether the first alternative, the one [`bounded`](Self::bounded)
    /// ranges, does better as `whole` has it. See
    /// [`Conjunction::ranges_widely`].
    pub(crate) async fn ranges_widely<'a, Env>(
        &self,
        whole: &Self,
        base: &Match,
        env: &'a Env,
    ) -> bool
    where
        Env: crate::Scope<'a>,
    {
        match (self.conjunctions().first(), whole.conjunctions().first()) {
            (Some(ranged), Some(whole)) => ranged.ranges_widely(whole, base, env).await,
            _ => false,
        }
    }

    /// This disjunction with `narrowed` stated on every alternative's scans
    /// and nested concept reads. See [`Conjunction::narrowed`].
    pub fn narrowed(&self, narrowed: &[(String, Kind)]) -> Self {
        match self {
            Self::Empty => Self::Empty,
            Self::Solo(first) => Self::Solo(first.narrowed(narrowed)),
            Self::Duet(first, second) => {
                Self::Duet(first.narrowed(narrowed), second.narrowed(narrowed))
            }
            Self::Or(rest, last) => {
                Self::Or(Box::new(rest.narrowed(narrowed)), last.narrowed(narrowed))
            }
        }
    }

    /// This disjunction asking what each alternative gathers for the entities
    /// of `named` alone, or `None` where none gathers for one. See
    /// [`Conjunction::gathering_for`].
    pub(crate) fn gathering_for(&self, named: &[(&str, &Value)]) -> Option<Self> {
        match self {
            Self::Empty => None,
            Self::Solo(first) => first.gathering_for(named).map(Self::Solo),
            Self::Duet(one, other) => {
                match (one.gathering_for(named), other.gathering_for(named)) {
                    (None, None) => None,
                    (first, second) => Some(Self::Duet(
                        first.unwrap_or_else(|| one.clone()),
                        second.unwrap_or_else(|| other.clone()),
                    )),
                }
            }
            Self::Or(rest, last) => match (rest.gathering_for(named), last.gathering_for(named)) {
                (None, None) => None,
                (rested, lasted) => Some(Self::Or(
                    Box::new(rested.unwrap_or_else(|| (**rest).clone())),
                    lasted.unwrap_or_else(|| last.clone()),
                )),
            },
        }
    }

    /// This disjunction with the value of its first alternative's scan, the
    /// one of the stored facts, read as it is stored. See
    /// [`Conjunction::reading_stored`].
    pub(crate) fn reading_stored(&self) -> Self {
        match self {
            Self::Empty => Self::Empty,
            Self::Solo(first) => Self::Solo(first.reading_stored()),
            Self::Duet(first, second) => Self::Duet(first.reading_stored(), second.clone()),
            Self::Or(rest, last) => Self::Or(Box::new(rest.reading_stored()), last.clone()),
        }
    }

    /// Evaluate all alternatives, merging their result streams.
    ///
    /// Returns `Pin<Box<...>>` because Disjunction is recursive — Or holds a
    /// `Box<Disjunction>` whose evaluate calls back into this method. Boxing
    /// keeps each alternative at pointer size on the stack.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_within(selection, env, Descent::default())
    }

    /// [`evaluate`](Self::evaluate), the reads of the alternatives polled
    /// on `descent`: that of the read whose rules these are (see
    /// [`nesting`](crate::concept::query::nesting)).
    pub(crate) fn evaluate_within<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        match self {
            Self::Empty => Box::pin(empty()),
            Self::Solo(join) => Box::pin(join.evaluate_within(selection, env, descent)),
            Self::Duet(left, right) => {
                Self::merge(Self::Solo(left), right, selection, env, descent)
            }
            Self::Or(left, right) => Self::merge(*left, right, selection, env, descent),
        }
    }
}

impl FromIterator<Conjunction> for Disjunction {
    fn from_iter<I: IntoIterator<Item = Conjunction>>(iter: I) -> Self {
        iter.into_iter()
            .fold(Self::new(), |fork, join| fork.or(join))
    }
}

impl Disjunction {
    /// Disjunction the input stream and merge two alternative evaluations.
    fn merge<'a, Env, M: Selection + 'a>(
        left: Disjunction,
        right: Conjunction,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        Box::pin(try_stream! {
            let (left_input, right_input) = fork_stream(selection);

            let left_output = left.evaluate_within(left_input, env, descent.clone());
            let right_output = right.evaluate_within(right_input, env, descent);

            tokio::pin!(left_output);
            tokio::pin!(right_output);

            for await each in stream_select!(left_output, right_output) {
                yield each?;
            }
        })
    }
}
