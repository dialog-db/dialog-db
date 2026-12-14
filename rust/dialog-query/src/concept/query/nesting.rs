//! How concept reads nest inside one another without a limit on depth.
//!
//! A read of a concept some rule derives evaluates the rule's body, whose
//! premises read further concepts, each inside the one reading it: one
//! stream polling the next, stack frames each. A chain of concepts each
//! reading the next is as deep as the chain, and nothing bounds that: a
//! program of two hundred concepts in a row answers as one of two does.
//!
//! So the descent is not left to the stack. A read polled inside
//! [`INLINE`] others hands itself to the outermost read being polled on
//! this thread, the driver, and waits: the driver polls it from the top
//! of its own poll, where it again has [`INLINE`] reads of room, and
//! polls the reads above it again to take what it yielded. The stack a
//! poll uses is bounded by [`INLINE`] reads whatever the depth; what the
//! descent holds lives in the streams it built, on the heap.
//!
//! A program on a cycle of rules never descends without end, since the
//! program analysis sends a cycle to its fixpoint or sets a rule of it
//! aside. Were a cycle ever missed, the descent would read the cycle's
//! concepts again and again: a read deeper than [`SUSPECT_FROM`] whose
//! enclosing read's concept is read [`REPEATS`] times above it fails
//! with [`EvaluationError::ReadsItself`] rather than descending for ever.
//! An acyclic program reads each concept along a descent once (as at
//! most a few nested reads of the one concept), so the check never fails
//! it, however deep it is.
//!
//! A read names its concept by the cell its identity is kept in
//! ([`Identity`]), filled once some rule dispatch asked for it. Every
//! read enclosing another has dispatched (its rules are what read the
//! inner one), so the reads a check compares are named.

use crate::error::EvaluationError;
use crate::memo::Memo;
use crate::selection::Match;
use core::marker::PhantomPinned;
use core::mem::{take, transmute};
use core::pin::Pin;
use core::task::{Context, Poll};
use dialog_corpus::Entity;
use futures_util::Stream;
use merkle_reference::Reference;
use std::cell::RefCell;
use std::sync::Arc;

/// How many reads are polled one inside the other before the next is
/// handed to the driver: well inside the stack a thread has (the least is
/// a test thread's, and a browser worker's).
pub const INLINE: usize = 16;

/// How deep a read is before it looks for its own concept above it: past
/// any chain a program commonly writes, so a shallow read checks nothing.
pub const SUSPECT_FROM: usize = 48;

/// How many times a read's own concept is read above it before the read
/// is taken for a cycle the analysis missed. A read of one concept nests
/// a few reads of it (the read, and the relation it reads through); an
/// acyclic program has no more.
pub const REPEATS: usize = 8;

type Item = Result<Match, EvaluationError>;

/// The cell a concept's identity is kept in
/// ([`ConceptDescriptor::identity_cell`](crate::concept::ConceptDescriptor)).
pub(crate) type Identity = Memo<(Reference, Entity)>;

/// The concept `identity` names, where it was computed.
fn named(identity: &Identity) -> Option<&Entity> {
    identity.get().map(|(_, entity)| entity)
}

/// A read the driver polls for it: its rows polled once, from the top of
/// the driver's poll, and what they yielded kept for the read. Whether
/// that moved anything.
trait Advance {
    fn advance(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool;
    /// Let go by the driver without being advanced.
    fn let_go(self: Pin<&mut Self>);
}

/// The descent being polled on this thread.
#[derive(Default)]
struct Descent {
    /// The concept of each read being polled, outermost first: the
    /// reads on the stack, under the lineage of the read the driver is
    /// advancing. Each points into a read (or a lineage) that outlives
    /// its place here.
    reads: Vec<*const Identity>,
    /// Where in `reads` the reads polled on this stack start: the ones
    /// before are the lineage of the read the driver advances.
    base: usize,
    /// The reads handed to the driver, waiting to be advanced. Each is
    /// pinned and takes itself out of here when dropped.
    waiting: Vec<*mut (dyn Advance + 'static)>,
}

std::thread_local! {
    static DESCENT: RefCell<Descent> = RefCell::new(Descent::default());
}

/// What a read keeps once it has been handed to the driver.
struct Handed {
    /// What its rows yielded when the driver advanced it, not yet taken.
    ready: Option<Option<Item>>,
    /// The concepts of the reads above it, outermost first.
    lineage: Arc<[Identity]>,
    /// Whether it is waiting in [`Descent::waiting`].
    waiting: bool,
}

/// `rows`, a read of `concept`, polled so that reads nested in it to any
/// depth use a bounded stack (see the [module](self)).
pub(crate) struct Nested<S> {
    rows: S,
    concept: Identity,
    finished: bool,
    checked: bool,
    /// Kept apart, and only by a read deep enough to be handed over, so
    /// a read that never is holds no more than a pointer for it.
    handed: Option<Box<Handed>>,
    /// The driver and the reads below hold pointers into a read.
    _pinned: PhantomPinned,
}

impl<S> Nested<S> {
    pub(crate) fn new(concept: Identity, rows: S) -> Self {
        Nested {
            rows,
            concept,
            finished: false,
            checked: false,
            handed: None,
            _pinned: PhantomPinned,
        }
    }
}

/// One read entered: its concept on the descent, taken off when dropped,
/// so a poll that panics leaves the descent as it found it.
struct Entered;

impl Entered {
    fn enter(concept: &Identity) -> Entered {
        DESCENT.with(|descent| descent.borrow_mut().reads.push(concept as *const Identity));
        Entered
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        let _ = DESCENT.try_with(|descent| descent.borrow_mut().reads.pop());
    }
}

/// The driver's poll: whatever reads were handed to it and not advanced
/// when it ends, by an answer or a panic, are let go, to hand themselves
/// over again when next polled.
struct Driving;

impl Drop for Driving {
    fn drop(&mut self) {
        let _ = DESCENT.try_with(|descent| {
            let waiting: Vec<_> = {
                let mut descent = descent.borrow_mut();
                descent.reads.clear();
                descent.base = 0;
                take(&mut descent.waiting)
            };
            for read in waiting {
                // Safety: a read waiting is pinned and alive; a read
                // dropped took itself out of `waiting` first.
                unsafe { Pin::new_unchecked(&mut *read) }.let_go();
            }
        });
    }
}

impl<S> Nested<S>
where
    S: Stream<Item = Item>,
{
    /// The rows polled with this read entered on the descent.
    fn poll_rows(&mut self, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        let _entered = Entered::enter(&self.concept);
        // Safety: `self` is pinned (every caller holds it pinned), and
        // so are its rows; they are never moved out of it.
        unsafe { Pin::new_unchecked(&mut self.rows) }.poll_next(cx)
    }

    /// A row polled, the read finished where it ended or failed.
    fn yielded(&mut self, polled: Poll<Option<Item>>) -> Poll<Option<Item>> {
        if let Poll::Ready(None | Some(Err(_))) = &polled {
            self.finished = true;
        }
        polled
    }

    /// The concept of the read enclosing this one, where it is read
    /// [`REPEATS`] times on the descent.
    fn repeated() -> Option<Entity> {
        DESCENT.with(|descent| {
            let descent = descent.borrow();
            // Safety: every read on the descent outlives its place.
            let named = |at: &*const Identity| named(unsafe { &**at });
            let enclosing = descent.reads.last().and_then(named)?;
            let count = descent
                .reads
                .iter()
                .filter(|at| named(at) == Some(enclosing))
                .count();
            (count >= REPEATS).then(|| enclosing.clone())
        })
    }

    /// Handed to the driver to be polled from the top of its poll, its
    /// lineage taken the first time.
    fn hand_over(&mut self) {
        let handed = self.handed.get_or_insert_with(|| {
            let lineage = DESCENT.with(|descent| {
                descent
                    .borrow()
                    .reads
                    .iter()
                    // Safety: every read on the descent outlives its place.
                    .map(|concept| unsafe { (**concept).clone() })
                    .collect()
            });
            Box::new(Handed {
                ready: None,
                lineage,
                waiting: false,
            })
        });
        if handed.waiting {
            return;
        }
        handed.waiting = true;
        let read: *mut (dyn Advance + '_) = self as *mut Self;
        // Safety: only the lifetime is erased. The pointer is used while
        // the read is alive: it is taken out of `waiting` when dropped,
        // and `waiting` is emptied before the driver's poll ends.
        let read: *mut (dyn Advance + 'static) = unsafe { transmute(read) };
        DESCENT.with(|descent| descent.borrow_mut().waiting.push(read));
    }
}

impl<S> Advance for Nested<S>
where
    S: Stream<Item = Item>,
{
    fn advance(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
        // Safety: nothing is moved out of the pinned read.
        let this = unsafe { self.get_unchecked_mut() };
        let Some(handed) = this.handed.as_mut() else {
            return false;
        };
        handed.waiting = false;
        if handed.ready.is_some() {
            return false;
        }
        // The rows are polled under the read's lineage, at the top of
        // the driver's stack: the lineage held here for the poll.
        let lineage = handed.lineage.clone();
        DESCENT.with(|descent| {
            let mut descent = descent.borrow_mut();
            descent.reads.clear();
            descent
                .reads
                .extend(lineage.iter().map(|concept| concept as *const Identity));
            descent.base = descent.reads.len();
        });
        let polled = this.poll_rows(cx);
        DESCENT.with(|descent| {
            let mut descent = descent.borrow_mut();
            descent.reads.clear();
            descent.base = 0;
        });
        match polled {
            Poll::Ready(item) => {
                if let Some(handed) = this.handed.as_mut() {
                    handed.ready = Some(item);
                }
                true
            }
            Poll::Pending => false,
        }
    }

    fn let_go(self: Pin<&mut Self>) {
        // Safety: nothing is moved out of the pinned read.
        let this = unsafe { self.get_unchecked_mut() };
        if let Some(handed) = this.handed.as_mut() {
            handed.waiting = false;
        }
    }
}

impl<S> Drop for Nested<S> {
    fn drop(&mut self) {
        if self.handed.as_ref().is_some_and(|handed| handed.waiting) {
            let at = self as *mut Self as *mut ();
            let _ = DESCENT.try_with(|descent| {
                descent
                    .borrow_mut()
                    .waiting
                    .retain(|waiting| *waiting as *mut () != at)
            });
        }
    }
}

impl<S> Stream for Nested<S>
where
    S: Stream<Item = Item>,
{
    type Item = Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        // Safety: nothing is moved out of the pinned read; the pointers
        // handed out into it live no longer than it (see `Drop`).
        let this = unsafe { self.get_unchecked_mut() };
        if this.finished {
            return Poll::Ready(None);
        }
        if let Some(ready) = this.handed.as_mut().and_then(|handed| handed.ready.take()) {
            return this.yielded(Poll::Ready(ready));
        }
        let (depth, inline) = DESCENT.with(|descent| {
            let descent = descent.borrow();
            (descent.reads.len(), descent.reads.len() - descent.base)
        });
        if !this.checked {
            this.checked = true;
            if depth >= SUSPECT_FROM
                && let Some(concept) = Self::repeated()
            {
                this.finished = true;
                return Poll::Ready(Some(Err(EvaluationError::ReadsItself {
                    concept: concept.to_string(),
                })));
            }
        }
        if inline >= INLINE {
            this.hand_over();
            return Poll::Pending;
        }
        if depth > 0 {
            let polled = this.poll_rows(cx);
            return this.yielded(polled);
        }
        // The outermost read: the driver of every read handed over.
        let _driving = Driving;
        loop {
            let polled = this.poll_rows(cx);
            if polled.is_ready() {
                return this.yielded(polled);
            }
            let mut moved = false;
            while let Some(read) = DESCENT.with(|descent| descent.borrow_mut().waiting.pop()) {
                // Safety: a read waiting is pinned and alive; a read
                // dropped took itself out of `waiting` first.
                moved |= unsafe { Pin::new_unchecked(&mut *read) }.advance(cx);
            }
            if !moved {
                return Poll::Pending;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_corpus::identity::SYMBOL;
    use futures_util::StreamExt;
    use futures_util::stream::{self, BoxStream};

    /// A read of `concepts[at]` reading the next, the last answering one
    /// row; round `concepts` without end when `cycle` is set.
    fn chain(concepts: Arc<Vec<Identity>>, at: usize, cycle: bool) -> BoxStream<'static, Item> {
        let concept = concepts[at % concepts.len()].clone();
        if !cycle && at + 1 == concepts.len() {
            return Box::pin(Nested::new(
                concept,
                stream::once(async { Ok(Match::new()) }),
            ));
        }
        let inner = stream::once(async move { chain(concepts, at + 1, cycle) }).flatten();
        Box::pin(Nested::new(concept, inner))
    }

    /// `count` concepts, each named as a dispatch names it.
    fn concepts(count: usize) -> Vec<Identity> {
        (0..count)
            .map(|at| {
                let identity = Identity::default();
                identity.get_or_init(|| {
                    (
                        SYMBOL.reference_of(&at.to_le_bytes()),
                        Entity::new().expect("an entity"),
                    )
                });
                identity
            })
            .collect()
    }

    /// A chain of reads far deeper than a stack holds answers.
    #[dialog_common::test]
    async fn it_reads_a_chain_of_any_depth() {
        let rows: Vec<Item> = chain(Arc::new(concepts(5_000)), 0, false).collect().await;
        assert!(matches!(rows.as_slice(), [Ok(_)]), "{rows:?}");
    }

    /// A deep chain nesting a few reads of each concept is no cycle.
    #[dialog_common::test]
    async fn it_reads_a_deep_chain_reading_each_concept_a_few_times() {
        let thrice: Vec<Identity> = concepts(200)
            .into_iter()
            .flat_map(|concept| [concept.clone(), concept.clone(), concept])
            .collect();
        let rows: Vec<Item> = chain(Arc::new(thrice), 0, false).collect().await;
        assert!(matches!(rows.as_slice(), [Ok(_)]), "{rows:?}");
    }

    /// Reads round a cycle fail rather than descending for ever.
    #[dialog_common::test]
    async fn it_fails_reads_round_a_cycle() {
        let rows: Vec<Item> = chain(Arc::new(concepts(3)), 0, true).collect().await;
        assert!(
            matches!(rows.as_slice(), [Err(EvaluationError::ReadsItself { .. })]),
            "{rows:?}"
        );
    }
}
