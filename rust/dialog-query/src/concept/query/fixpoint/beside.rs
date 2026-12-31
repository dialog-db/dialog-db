//! The rules of a round read side by side.
//!
//! Every rule of a round reads the tables the round before left, so none
//! waits for what another derives. Read one after another, each waits by
//! itself for the blocks it lacks, and a cold read takes as many round trips
//! as they need together. Side by side they wait at the same time.
//!
//! What a rule joins is held until it is staged. One after another, one rule's
//! rows are held at a time. A peer writes the rules, and may write any number
//! that each derive all there is, so side by side they share an [`Allowance`].
//! A round that goes over it is given up and worked out one rule after
//! another, which holds what it always did. The blocks it read are at hand by
//! then, and what was worked out for nothing is no more than the allowance.
//!
//! Every place that collects rows of a plan over stored facts counts them: a
//! stage of a rule, a join with a table of the recursion, the candidates of an
//! `unless`, and an input that is sorted. What some rule derives is collected
//! in more places (a fold, an election, a body that is remembered). The rules
//! that read any of it ([`reads_stored`]) are read one after another as they
//! were, beside the others: what is held is the allowance and one rule's rows.

use super::super::growth::weight;
use super::Answer;
use crate::Value;
use crate::attribute::The;
use crate::concept::descriptor::ConceptDescriptor;
use crate::error::EvaluationError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::statement::Reach;
use crate::selection::Match;
use crate::source::DerivesRelation;
use crate::term::Term;
use core::future::{Future, pending, poll_fn};
use core::pin::pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::Poll;
use dialog_capability::Provider;

/// How many rules are read at once. Each holds what its scans read ahead, so
/// they are not as many as a peer may write.
pub(super) const AT_ONCE: usize = 16;

/// How many rows the rules of a round may join between them side by side. A
/// round of more has much to work out for each trip it waits for.
pub(super) const ROWS: usize = 16_384;

/// How many bytes of text and composites those rows may hold.
const BYTES: usize = 2 << 20;

/// What the rules of one round joined between them.
#[derive(Debug, Default)]
pub(crate) struct Allowance {
    rows: AtomicUsize,
    bytes: AtomicUsize,
}

impl Allowance {
    /// Counts `row`. Does not return once the allowance is spent: who counts
    /// is inside [`within`](Self::within), which gives it up then.
    pub(crate) async fn take(&self, row: &Match) {
        self.rows.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(row.weight(), Ordering::Relaxed);
        if self.is_spent() {
            pending().await
        }
    }

    fn is_spent(&self) -> bool {
        self.rows.load(Ordering::Relaxed) > super::super::ZB_ROWS.load(Ordering::SeqCst) || self.bytes.load(Ordering::Relaxed) > BYTES
    }

    /// `work`, one of several, left where it is once they spent the allowance
    /// between them: what it would join next is not joined.
    pub(super) async fn one_of<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|context| match self.is_spent() {
            true => Poll::Pending,
            false => work.as_mut().poll(context),
        })
        .await
    }

    /// What `work` comes to, or none once it spent the allowance. It is
    /// dropped then, with all it holds.
    pub(super) async fn within<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let mut work = pin!(work);
        let done = poll_fn(|context| match work.as_mut().poll(context) {
            Poll::Ready(done) => Poll::Ready(Some(done)),
            // Only polling `work` spends it, so nothing has to wake this.
            Poll::Pending if self.is_spent() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
        .await;
        super::super::ZB_ROUNDS.fetch_add(1, Ordering::SeqCst); if done.is_none() { super::super::ZB_OVER.fetch_add(1, Ordering::SeqCst); } super::super::ZB_MOST.fetch_max(self.rows.load(Ordering::Relaxed), Ordering::SeqCst);
        #[cfg(test)]
        spent::note(self.rows.load(Ordering::Relaxed), done.is_none());
        done
    }
}

/// Lets one of several rules go on each time they are polled together, once one
/// of them waits.
///
/// A rule asks ahead for what its next rows will read, and whoever polls the
/// evaluation sets out on that between two polls. What is asked for waits in a
/// line that keeps the newest: a rule that has its blocks at hand goes through
/// a thousand rows in one poll, and would push out what the others asked for
/// in the same one. They would then wait for their blocks one by one.
///
/// While none waits the next goes on in the same poll. To give way where nothing
/// has to be waited for would let whoever reads this recursion for many rows
/// begin it for each of them, before the first has its answer to share.
#[derive(Default)]
pub(super) struct Turns {
    /// Whether one went on in this poll, and the others are to wait.
    taken: AtomicBool,
    /// Whether one has had to wait.
    waits: AtomicBool,
}

impl Turns {
    /// `work`, one of several, polled when it is its turn.
    pub(super) async fn one_of<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|context| {
            if self.taken.swap(true, Ordering::Relaxed) {
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            let polled = work.as_mut().poll(context);
            if polled.is_pending() {
                self.waits.store(true, Ordering::Relaxed);
            } else if !self.waits.load(Ordering::Relaxed) {
                self.taken.store(false, Ordering::Relaxed);
            }
            polled
        })
        .await
    }

    /// `work`, all of them.
    pub(super) async fn all<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|context| {
            self.taken.store(false, Ordering::Relaxed);
            work.as_mut().poll(context)
        })
        .await
    }
}

/// What rules derived that is not staged yet.
#[derive(Default)]
pub(super) struct Derived {
    rows: usize,
    bytes: usize,
}

impl Derived {
    /// Adds the rows of one rule.
    pub(super) fn add(&mut self, answers: &[Answer]) {
        self.rows += answers.len();
        let values = answers.iter().flat_map(|answer| answer.row.0.iter());
        self.bytes += values.map(|(_, value)| weight(value)).sum::<usize>();
    }

    /// Whether it is as much as an [`Allowance`].
    pub(super) fn is_much(&self) -> bool {
        self.rows > ROWS || self.bytes > BYTES
    }
}

/// Whether each of `premises` reads stored facts alone, and none that some
/// rule derives.
pub(super) async fn reads_stored<Env>(
    premises: &[Premise],
    env: &Env,
) -> Result<bool, EvaluationError>
where
    Env: Provider<DerivesRelation>,
{
    let mut relations = Vec::new();
    for premise in premises {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
        let read = match proposition {
            Proposition::Concept(query) => {
                fields(&query.predicate, &mut relations);
                continue;
            }
            Proposition::Attribute(read) => &**read,
            Proposition::OptionalAttribute(read) => read.query(),
            Proposition::Formula(_) | Proposition::Constraint(_) => continue,
            Proposition::Resolver(_) | Proposition::Shaped(_) => return Ok(false),
        };
        match read.the() {
            _ if read.written_only() => {}
            Term::Constant(Value::Symbol(the)) => relations.push(Reach::Relation(the.clone())),
            _ => return Ok(false),
        }
    }
    for relation in relations {
        if Provider::<DerivesRelation>::execute(env, relation).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// What a read of `concept` reads: its fields, and those of the concepts they
/// conform to.
fn fields(concept: &ConceptDescriptor, relations: &mut Vec<Reach>) {
    for (_, field) in concept.with().iter() {
        let the: &The = field.the();
        relations.push(Reach::of(the));
        if let Some(target) = field.conforms() {
            fields(target, relations);
        }
    }
}

/// What rounds read side by side counted, for tests.
#[cfg(test)]
pub(super) mod spent {
    use std::cell::RefCell;

    thread_local! {
        static NOTED: RefCell<Vec<(usize, bool)>> = const { RefCell::new(Vec::new()) };
    }

    /// Notes that a round joined `rows`, and whether it was given up.
    pub(super) fn note(rows: usize, over: bool) {
        NOTED.with(|noted| noted.borrow_mut().push((rows, over)));
    }

    /// The rounds noted since the last take.
    pub(in crate::concept::query::fixpoint) fn take() -> Vec<(usize, bool)> {
        NOTED.with(|noted| noted.take())
    }
}

#[cfg(test)]
mod tests;
