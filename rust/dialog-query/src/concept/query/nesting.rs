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
//! A read handed over keeps the waker it was polled with, and is advanced
//! under it: what it waits on wakes the task that polled it, and a read
//! the driver advanced to a row wakes that task, so a combinator that
//! polls only the children it was woken for (a `FuturesUnordered`, say)
//! polls the read again to take the row.
//!
//! A waker is the reader's code, and may do anything a reader may: drop
//! the read it wakes for, or a read beside it. So the driver wakes with
//! no pointer into a read in hand: it takes what it needs of a read
//! first, and wakes after.
//!
//! A program on a cycle of rules never descends without end, since the
//! program analysis sends a cycle to its fixpoint or sets a rule of it
//! aside. Were a cycle ever missed, the descent would read a concept
//! inside a read of the same concept, again and again. A read tells the
//! two ways a read is polled inside another apart: inside the body of
//! the read deriving it, or as the input of a read it feeds, the rows
//! the next premise joins on ([`Input`]). Only the first is a
//! derivation: the reads polling their inputs are left out of the
//! descent's derivation path. A read deeper than [`SUSPECT_FROM`] whose
//! deriving read's concept is on that path above it fails with
//! [`EvaluationError::ReadsItself`], naming the cycle. An acyclic program
//! never derives a concept inside its own derivation, however deep its
//! chains are and however many of its premises read one concept, so the
//! check never fails it; only a cycle of rules does.
//!
//! A read names its concept by the cell its identity is kept in
//! ([`Identity`]), filled once some rule dispatch asked for it. Every
//! read deriving another has dispatched (its rules are what read the
//! inner one), so the reads a check compares are named.

use crate::error::EvaluationError;
use crate::memo::Memo;
use crate::selection::Match;
use core::marker::PhantomPinned;
use core::mem::{take, transmute};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use dialog_corpus::Entity;
use futures_util::Stream;
use merkle_reference::Reference;
use std::cell::RefCell;
use std::sync::Arc;

/// How many reads are polled one inside the other before the next is
/// handed to the driver: well inside the stack a thread has (the least is
/// a test thread's, and a browser worker's).
pub const INLINE: usize = 16;

/// How deep a read is before it looks for its deriving read's concept
/// on the derivation path above it: past any chain a program commonly
/// writes, so a shallow read checks nothing. The check has no false
/// positive at any depth; the threshold only keeps a shallow read from
/// paying for it.
pub const SUSPECT_FROM: usize = 48;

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
///
/// Neither method wakes: each hands back the waker to wake, which the
/// driver wakes once it holds no pointer into the read (a waker may drop
/// the read).
trait Advance {
    /// Whether that moved anything, and the reader to wake for a row it
    /// has not been polled to take.
    fn advance(self: Pin<&mut Self>, cx: &mut Context<'_>) -> (bool, Option<Waker>);
    /// Let go by the driver, whose own task `driver` wakes, without
    /// being advanced: the reader to wake, where one must be.
    fn let_go(self: Pin<&mut Self>, driver: &Waker) -> Option<Waker>;
}

/// A read being polled on this thread.
#[derive(Clone, Copy)]
struct Polled {
    /// Its concept. Points into a read (or a lineage) that outlives its
    /// place on the descent.
    concept: *const Identity,
    /// Whether it is polling its input ([`Input`]): what is polled
    /// beneath it then feeds it, and is not derived inside it.
    input: bool,
}

impl Polled {
    fn deriving(concept: *const Identity) -> Self {
        Polled {
            concept,
            input: false,
        }
    }

    /// The concept, where it is named.
    fn named(&self) -> Option<&Entity> {
        // Safety: every read on the descent outlives its place.
        named(unsafe { &*self.concept })
    }
}

/// The descent being polled on this thread.
#[derive(Default)]
struct Descent {
    /// Each read being polled, outermost first: the reads on the stack,
    /// under the lineage of the read the driver is advancing.
    reads: Vec<Polled>,
    /// Where in `reads` the reads polled on this stack start: the ones
    /// before are the lineage of the read the driver advances.
    base: usize,
    /// The reads handed to the driver, waiting to be advanced. Each is
    /// pinned and takes itself out of here when dropped.
    waiting: Vec<*mut (dyn Advance + 'static)>,
}

impl Descent {
    /// The cycle the read about to be first polled closes, if its
    /// deriving read, the innermost read on the descent not polling its
    /// input, is of a concept the derivation path holds above it: the
    /// concepts from that earlier read to the deriving one, the deriving
    /// read's concept first. Nothing is allocated unless it does.
    fn reads_itself(&self) -> Option<Vec<Entity>> {
        let path = || self.reads.iter().rev().filter(|read| !read.input);
        let mut above = path();
        let deriving = above.next()?.named()?;
        let at = above.position(|read| read.named() == Some(deriving))?;
        let mut cycle: Vec<Entity> = path()
            .skip(1)
            .take(at + 1)
            .filter_map(Polled::named)
            .cloned()
            .collect();
        cycle.reverse();
        Some(cycle)
    }
}

std::thread_local! {
    static DESCENT: RefCell<Descent> = RefCell::new(Descent::default());
}

/// What a read keeps once it has been handed to the driver.
struct Handed {
    /// What its rows yielded when the driver advanced it, not yet taken.
    ready: Option<Option<Item>>,
    /// The concepts of the reads deriving it, outermost first: its
    /// derivation path.
    lineage: Arc<[Identity]>,
    /// Whether it is waiting in [`Descent::waiting`].
    waiting: bool,
    /// The waker it was last polled with: what it waits on wakes it, and
    /// what it yields when advanced wakes its reader.
    waker: Option<Waker>,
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
        DESCENT.with(|descent| {
            descent
                .borrow_mut()
                .reads
                .push(Polled::deriving(concept as *const Identity))
        });
        Entered
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        let _ = DESCENT.try_with(|descent| descent.borrow_mut().reads.pop());
    }
}

/// The driver's poll, under the waker it was polled with: whatever reads
/// were handed to it and not advanced when it ends, by an answer or a
/// panic, are let go, to hand themselves over again when next polled.
struct Driving<'a>(&'a Waker);

impl Drop for Driving<'_> {
    fn drop(&mut self) {
        // In two passes. The first marks every read let go and takes the
        // wakers to wake; the second wakes them. A waker runs the
        // reader's code, which may drop any read, one still to be let go
        // among them, and a read dropped once `waiting` was taken has
        // nowhere to take itself out of.
        let mut wakers: Vec<Waker> = Vec::new();
        let _ = DESCENT.try_with(|descent| {
            let waiting: Vec<_> = {
                let mut descent = descent.borrow_mut();
                descent.reads.clear();
                descent.base = 0;
                take(&mut descent.waiting)
            };
            for read in waiting {
                // Safety: every pointer in `waiting` is to a read pinned
                // and alive when `waiting` was taken, since a read
                // dropped before then took itself out first. None is
                // dropped during this loop: it runs no code but
                // `let_go`, which clears a flag and moves a waker out,
                // and neither polls, wakes nor drops anything. Each
                // pointer is used once and gone when the loop ends,
                // before any waker runs.
                wakers.extend(unsafe { Pin::new_unchecked(&mut *read) }.let_go(self.0));
            }
        });
        for waker in wakers {
            waker.wake();
        }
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

    /// Handed to the driver to be polled from the top of its poll, its
    /// lineage taken the first time, and the waker it was polled with
    /// kept.
    fn hand_over(&mut self, cx: &Context<'_>) {
        let handed = self.handed.get_or_insert_with(|| {
            let lineage = DESCENT.with(|descent| {
                descent
                    .borrow()
                    .reads
                    .iter()
                    .filter(|read| !read.input)
                    // Safety: every read on the descent outlives its place.
                    .map(|read| unsafe { (*read.concept).clone() })
                    .collect()
            });
            Box::new(Handed {
                ready: None,
                lineage,
                waiting: false,
                waker: None,
            })
        });
        match &handed.waker {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => handed.waker = Some(cx.waker().clone()),
        }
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
    fn advance(self: Pin<&mut Self>, cx: &mut Context<'_>) -> (bool, Option<Waker>) {
        // Safety: nothing is moved out of the pinned read.
        let this = unsafe { self.get_unchecked_mut() };
        let Some(handed) = this.handed.as_mut() else {
            return (false, None);
        };
        handed.waiting = false;
        if handed.ready.is_some() {
            return (false, None);
        }
        // The rows are polled under the read's lineage, at the top of
        // the driver's stack, and under the waker its reader polled it
        // with: the lineage and the waker held here for the poll.
        let lineage = handed.lineage.clone();
        let waker = handed.waker.take();
        DESCENT.with(|descent| {
            let mut descent = descent.borrow_mut();
            descent.reads.clear();
            descent.reads.extend(
                lineage
                    .iter()
                    .map(|concept| Polled::deriving(concept as *const Identity)),
            );
            descent.base = descent.reads.len();
        });
        let polled = match &waker {
            Some(waker) => this.poll_rows(&mut Context::from_waker(waker)),
            None => this.poll_rows(cx),
        };
        DESCENT.with(|descent| {
            let mut descent = descent.borrow_mut();
            descent.reads.clear();
            descent.base = 0;
        });
        let Some(handed) = this.handed.as_mut() else {
            return (false, None);
        };
        match polled {
            Poll::Ready(item) => {
                handed.ready = Some(item);
                // The reader polls the read again only when woken, where
                // it polled with a waker other than the driver's. That
                // waker is given to the driver to wake, once nothing
                // here points into the read; polled again, the read
                // keeps the waker of that poll.
                match waker {
                    Some(waker) if !waker.will_wake(cx.waker()) => (true, Some(waker)),
                    waker => {
                        handed.waker = waker;
                        (true, None)
                    }
                }
            }
            Poll::Pending => {
                handed.waker = waker;
                (false, None)
            }
        }
    }

    /// The read's reader is to be woken: it polled the read and was told
    /// to wait for the driver, which ended its poll without advancing
    /// it. A reader that polls only the children woken (a join, a select
    /// of several) would otherwise never poll it again, and the read
    /// would never hand itself over again. Polled again, it hands itself
    /// over with the waker of that poll.
    ///
    /// Not where the reader polled it with the driver's own waker: that
    /// reader is polled whenever the driver is, having no waker of its
    /// own to tell its children apart by, and the driver lets go only as
    /// its poll ends with an answer (a row, the end or a panic; a poll
    /// that ends pending advanced every read handed over first). Whoever
    /// polled the driver has its answer and is owed no wake for it: it
    /// polls again when it wants the next row, and that poll reaches the
    /// read. Waking it would schedule one more poll of the task per row
    /// answered, for nothing.
    fn let_go(self: Pin<&mut Self>, driver: &Waker) -> Option<Waker> {
        // Safety: nothing is moved out of the pinned read.
        let this = unsafe { self.get_unchecked_mut() };
        let handed = this.handed.as_mut()?;
        handed.waiting = false;
        match &handed.waker {
            Some(waker) if waker.will_wake(driver) => None,
            _ => handed.waker.take(),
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
        let (depth, inline, cycle) = DESCENT.with(|descent| {
            let descent = descent.borrow();
            let depth = descent.reads.len();
            let cycle = match this.checked || depth < SUSPECT_FROM {
                true => None,
                false => descent.reads_itself(),
            };
            (depth, depth - descent.base, cycle)
        });
        this.checked = true;
        if let Some(cycle) = cycle {
            this.finished = true;
            let concept = cycle.first().map(ToString::to_string).unwrap_or_default();
            return Poll::Ready(Some(Err(EvaluationError::ReadsItself { concept, cycle })));
        }
        if inline >= INLINE {
            this.hand_over(cx);
            return Poll::Pending;
        }
        if depth > 0 {
            let polled = this.poll_rows(cx);
            return this.yielded(polled);
        }
        // The outermost read: the driver of every read handed over.
        let _driving = Driving(cx.waker());
        loop {
            let polled = this.poll_rows(cx);
            if polled.is_ready() {
                return this.yielded(polled);
            }
            let mut moved = false;
            while let Some(read) = DESCENT.with(|descent| descent.borrow_mut().waiting.pop()) {
                // Safety: a read waiting is pinned and alive; a read
                // dropped took itself out of `waiting` first. The
                // pointer is used for this call alone, which wakes
                // nothing: the reads its rows drop as they are polled
                // are other reads, taking themselves out of `waiting`,
                // which is read afresh for the next.
                let (advanced, wake) = unsafe { Pin::new_unchecked(&mut *read) }.advance(cx);
                moved |= advanced;
                // Woken with no pointer into a read in hand: the waker
                // may drop the read just advanced, or any other.
                if let Some(waker) = wake {
                    waker.wake();
                }
            }
            if !moved {
                return Poll::Pending;
            }
        }
    }
}

/// The input of a read: the rows its premise joins on, which the
/// premises before it, or its reader's own input, produce. Polled with
/// the read marked as polling its input, so the reads polled beneath are
/// not taken for reads it derives (see the [module](self)).
///
/// A read's input is polled only inside the read's own poll, beneath
/// whatever reads of its body are polling their inputs in turn, so the
/// read is the innermost read on the descent not polling its input.
pub(crate) struct Input<S> {
    rows: S,
}

impl<S> Input<S> {
    pub(crate) fn new(rows: S) -> Self {
        Input { rows }
    }
}

/// The read polling its input, marked so on the descent until dropped.
struct Feeding(Option<usize>);

impl Feeding {
    fn enter() -> Self {
        DESCENT.with(|descent| {
            let mut descent = descent.borrow_mut();
            let at = descent.reads.iter().rposition(|read| !read.input);
            if let Some(at) = at {
                descent.reads[at].input = true;
            }
            Feeding(at)
        })
    }
}

impl Drop for Feeding {
    fn drop(&mut self) {
        if let Some(at) = self.0 {
            let _ = DESCENT.try_with(|descent| {
                if let Some(read) = descent.borrow_mut().reads.get_mut(at) {
                    read.input = false;
                }
            });
        }
    }
}

impl<S: Stream> Stream for Input<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let _feeding = Feeding::enter();
        // Safety: the rows are pinned with the input and never moved out.
        unsafe { self.map_unchecked_mut(|input| &mut input.rows) }.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_corpus::identity::SYMBOL;
    use futures_util::StreamExt;
    use futures_util::future::try_join_all;
    use futures_util::stream::{self, BoxStream};
    use futures_util::task::{ArcWake, waker};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A concept named as a dispatch names it.
    fn concept(seed: usize) -> Identity {
        let identity = Identity::default();
        identity.get_or_init(|| {
            (
                SYMBOL.reference_of(&seed.to_le_bytes()),
                Entity::new().expect("an entity"),
            )
        });
        identity
    }

    /// `count` concepts.
    fn concepts(count: usize) -> Vec<Identity> {
        (0..count).map(concept).collect()
    }

    /// A read of `concepts[at]` whose body reads the next, the last
    /// answering one row; round `concepts` without end when `cycle` is
    /// set.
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

    /// One read of each concept of `path`, each derived in the body of
    /// the one before, the innermost reading `bottom`.
    fn path(path: Vec<Identity>, bottom: BoxStream<'static, Item>) -> BoxStream<'static, Item> {
        let mut rows = bottom;
        for concept in path.into_iter().rev() {
            rows = Box::pin(Nested::new(concept, rows));
        }
        rows
    }

    fn one() -> BoxStream<'static, Item> {
        Box::pin(stream::once(async { Ok(Match::new()) }))
    }

    /// Counts its wakes.
    struct Count(AtomicUsize);

    impl ArcWake for Count {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// `rows` polled to its first item, as a task polls it, and how many
    /// times it was polled; an error where it is pending with no wake
    /// registered (nothing here waits on anything, so nothing would wake
    /// it), or where it is still pending after `limit` polls.
    fn first(mut rows: BoxStream<'static, Item>, limit: usize) -> Result<(Item, usize), String> {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = waker(count.clone());
        let mut cx = Context::from_waker(&waker);
        for polls in 1..=limit {
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => return Ok((item, polls)),
                Poll::Ready(None) => return Err(format!("ended after {polls} polls")),
                Poll::Pending => {
                    if count.0.swap(0, Ordering::SeqCst) == 0 {
                        return Err(format!(
                            "pending after {polls} polls with nothing to wake it"
                        ));
                    }
                }
            }
        }
        Err(format!("still pending after {limit} polls"))
    }

    /// Every item of `rows`, polled as a task polls it; an error where an
    /// item failed, where it is pending with no wake registered, or where
    /// it is still pending after `limit` polls.
    fn all(mut rows: BoxStream<'static, Item>, limit: usize) -> Result<usize, String> {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = waker(count.clone());
        let mut cx = Context::from_waker(&waker);
        let mut items = 0;
        for polls in 1..=limit {
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.map_err(|error| format!("{error:?}"))?;
                    items += 1;
                }
                Poll::Ready(None) => return Ok(items),
                Poll::Pending => {
                    if count.0.swap(0, Ordering::SeqCst) == 0 {
                        return Err(format!(
                            "pending after {polls} polls and {items} items with nothing to wake it"
                        ));
                    }
                }
            }
        }
        Err(format!("still pending after {limit} polls"))
    }

    /// A join of `width` reads, each twenty deep, polled through
    /// `try_join_all`, which past thirty polls only the children it is
    /// woken for; one row once every read answered.
    fn wide_join(width: usize, seed: &mut usize) -> BoxStream<'static, Item> {
        let children: Vec<BoxStream<'static, Item>> = (0..width)
            .map(|_| {
                let concepts = (0..20)
                    .map(|_| {
                        *seed += 1;
                        concept(*seed)
                    })
                    .collect();
                path(concepts, one())
            })
            .collect();
        Box::pin(stream::once(async move {
            try_join_all(
                children
                    .into_iter()
                    .map(|mut child| async move { child.next().await.expect("a row") }),
            )
            .await?;
            Ok(Match::new())
        }))
    }

    /// A chain of reads far deeper than a stack holds answers.
    #[dialog_common::test]
    async fn it_reads_a_chain_of_any_depth() {
        let rows: Vec<Item> = chain(Arc::new(concepts(5_000)), 0, false).collect().await;
        assert!(matches!(rows.as_slice(), [Ok(_)]), "{rows:?}");
    }

    /// A deep chain whose reads each take the reads of a few concepts
    /// before it as their input is no cycle, however often one concept
    /// is read along it: `c0` takes `c1`'s rows, which take `c2`'s, and
    /// each concept is read three times in a row.
    #[dialog_common::test]
    async fn it_reads_a_deep_chain_reading_each_concept_a_few_times() {
        let thrice: Vec<Identity> = concepts(200)
            .into_iter()
            .flat_map(|concept| [concept.clone(), concept.clone(), concept])
            .collect();
        let mut rows = one();
        for concept in thrice.into_iter().rev() {
            rows = Box::pin(Nested::new(concept, Input::new(rows)));
        }
        let rows: Vec<Item> = rows.collect().await;
        assert!(matches!(rows.as_slice(), [Ok(_)]), "{rows:?}");
    }

    /// Reads round a cycle fail rather than descending for ever, naming
    /// the cycle's concepts.
    #[dialog_common::test]
    async fn it_fails_reads_round_a_cycle() {
        let round = concepts(3);
        let rows: Vec<Item> = chain(Arc::new(round.clone()), 0, true).collect().await;
        let [Err(EvaluationError::ReadsItself { cycle, .. })] = rows.as_slice() else {
            panic!("{rows:?}");
        };
        let mut cycle = cycle.clone();
        cycle.sort();
        let mut expected: Vec<Entity> = round.iter().filter_map(named).cloned().collect();
        expected.sort();
        assert_eq!(cycle, expected);
    }

    /// A concept every link of a deep chain reads, each read taking the
    /// link's own rows as its input, is no cycle: `c0` reads `x` with
    /// `c1`'s rows, `c1` reads `x` with `c2`'s, and so on, eighty links
    /// deep. A count of the reads of `x` above a read would take it for
    /// one.
    #[dialog_common::test]
    fn it_reads_a_concept_every_link_of_a_deep_chain_reads() {
        let shared = concept(1_000_000);
        let links = 80;
        let mut rows = one();
        for at in (0..links).rev() {
            let read = Box::pin(Nested::new(shared.clone(), Input::new(rows)));
            rows = Box::pin(Nested::new(concept(at), read));
        }
        let (item, _) = first(rows, 10_000).expect("the chain answers");
        assert!(item.is_ok(), "{item:?}");
    }

    /// A concept read many times over, each read the input of the next,
    /// at the end of a chain deeper than the check starts from: a wide
    /// self-join of one concept is no cycle.
    #[dialog_common::test]
    fn it_reads_a_wide_self_join_under_a_deep_chain() {
        let shared = concept(1_000_000);
        let mut joined = one();
        for _ in 0..12 {
            joined = Box::pin(Nested::new(shared.clone(), Input::new(joined)));
        }
        let rows = path(concepts(60), joined);
        let (item, _) = first(rows, 10_000).expect("the join answers");
        assert!(item.is_ok(), "{item:?}");
    }

    /// A read deep enough to be handed to the driver, beneath a join that
    /// polls only the children it is woken for (`try_join_all` of more
    /// than thirty keeps them in a `FuturesOrdered`), answers: the read
    /// advanced by the driver wakes the child that polled it.
    #[dialog_common::test]
    fn it_answers_a_read_handed_over_beneath_a_join_of_woken_children() {
        for width in [30usize, 31, 64] {
            let mut seed = 0;
            let mut next = || {
                seed += 1;
                concept(seed)
            };
            let children: Vec<BoxStream<'static, Item>> = (0..width)
                .map(|_| path((0..20).map(|_| next()).collect(), one()))
                .collect();
            let joined: BoxStream<'static, Item> = Box::pin(stream::once(async move {
                let rows = try_join_all(
                    children
                        .into_iter()
                        .map(|mut child| async move { child.next().await.expect("a row") }),
                )
                .await?;
                assert_eq!(rows.len(), width);
                Ok(Match::new())
            }));
            let top = path((0..4).map(|_| next()).collect(), joined);
            let (item, polls) =
                first(top, 10_000).unwrap_or_else(|error| panic!("a join of {width}: {error}"));
            assert!(item.is_ok(), "a join of {width}: {item:?}");
            // Each child wakes the task once, for the row it was handed:
            // no wake is spent where nothing moved.
            assert!(
                polls <= width + 2,
                "a join of {width} answered after {polls} polls"
            );
        }
    }

    /// Reads handed over beneath a join of woken children, beside a
    /// branch of a `select` that yields in the same poll, answer: the
    /// driver returns that row and lets the handed reads go, and a read
    /// let go wakes the child that polled it, so the join polls it again.
    #[dialog_common::test]
    fn it_answers_a_read_let_go_beneath_a_select() {
        for width in [30usize, 31, 64] {
            let mut seed = 0;
            let selected: BoxStream<'static, Item> =
                Box::pin(stream::select(wide_join(width, &mut seed), one()));
            let top = path(
                (0..4)
                    .map(|k| concept(1_000_000 + width * 10 + k))
                    .collect(),
                selected,
            );
            let items =
                all(top, 10_000).unwrap_or_else(|error| panic!("a join of {width}: {error}"));
            assert_eq!(items, 2, "a join of {width}");
        }
    }

    /// The same beneath `stream_select!`, which the disjunction and a
    /// concept read's merge of its folds and its plan poll through.
    #[dialog_common::test]
    fn it_answers_a_read_let_go_beneath_stream_select() {
        let mut seed = 5_000;
        let joined = wide_join(31, &mut seed);
        let selected: BoxStream<'static, Item> =
            Box::pin(crate::stream::stream_select!(joined, one()));
        let top = path((0..4).map(|k| concept(2_000_000 + k)).collect(), selected);
        assert_eq!(all(top, 10_000), Ok(2));
    }

    /// A read of a concept derived directly inside a read of the same
    /// concept is a cycle, deep enough to be checked: the inner read is
    /// derived in the outer one's body, as a rule reading its own
    /// conclusion is.
    #[dialog_common::test]
    fn it_fails_a_read_derived_inside_a_read_of_its_own_concept() {
        let own = concept(9_000);
        let mut reads = concepts(50);
        reads.extend([own.clone(), own, concept(9_001)]);
        let error = all(path(reads, one()), 10_000).expect_err("a cycle");
        assert!(error.contains("ReadsItself"), "{error}");
    }

    /// A read handed over that waits on something wakes when that does,
    /// and only then: it is not polled again and again while it waits.
    #[dialog_common::test]
    fn it_waits_without_spinning_for_a_read_handed_over() {
        // Open once `open` is set, waking whoever polled it shut.
        let gate: Arc<Mutex<(bool, Option<Waker>)>> = Arc::default();
        let shut = gate.clone();
        let waiting: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |cx| {
            let mut gate = shut.lock().expect("the gate");
            if gate.0 {
                gate.0 = false;
                return Poll::Ready(Some(Ok(Match::new())));
            }
            gate.1 = Some(cx.waker().clone());
            Poll::Pending
        }));
        let mut rows = path(concepts(40), waiting);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = waker(count.clone());
        let mut cx = Context::from_waker(&waker);
        for _ in 0..3 {
            assert!(rows.as_mut().poll_next(&mut cx).is_pending());
            assert_eq!(
                count.0.swap(0, Ordering::SeqCst),
                0,
                "nothing wakes the task before the read it waits on can move"
            );
        }
        let opened = {
            let mut gate = gate.lock().expect("the gate");
            gate.0 = true;
            gate.1.take()
        };
        opened.expect("a read waits at the gate").wake();
        assert!(
            count.0.load(Ordering::SeqCst) > 0,
            "the send wakes the task"
        );
        let polled = rows.as_mut().poll_next(&mut cx);
        assert!(matches!(polled, Poll::Ready(Some(Ok(_)))), "{polled:?}");
    }

    /// `count` rows, at hand.
    fn many(count: usize) -> BoxStream<'static, Item> {
        Box::pin(stream::iter((0..count).map(|_| Ok(Match::new()))))
    }

    /// A read held where its reader's waker can reach it.
    type Held = Arc<Mutex<Option<BoxStream<'static, Item>>>>;

    /// A reader's waker that drops the read it holds when woken, as a
    /// reader cancelling a read from its wake does, and counts its wakes.
    struct Dropping {
        held: Held,
        wakes: AtomicUsize,
    }

    impl ArcWake for Dropping {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.wakes.fetch_add(1, Ordering::SeqCst);
            let dropped = arc.held.lock().expect("the read").take();
            drop(dropped);
        }
    }

    /// Two reads wait for the driver, whose poll ends with a row before
    /// it advances either, so both are let go. The first was polled with
    /// a waker that drops the second when woken. The driver takes what
    /// it needs of both before it wakes either: the second read's waker
    /// is woken once and released, where waking the first while still
    /// holding a pointer to the second would reach into a read dropped.
    #[dialog_common::test]
    fn it_lets_go_of_a_read_whose_waker_drops_the_read_beside_it() {
        let second: Held = Arc::new(Mutex::new(Some(path(concepts(30), one()))));
        let dropping = Arc::new(Dropping {
            held: second.clone(),
            wakes: AtomicUsize::new(0),
        });
        let beside = Arc::new(Count(AtomicUsize::new(0)));
        let (first_waker, second_waker) = (waker(dropping.clone()), waker(beside.clone()));
        let mut first = Some(path(
            (0..30).map(|at| concept(100_000 + at)).collect(),
            one(),
        ));
        let held = second.clone();
        let mut polled_both = false;
        let reader: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |_| {
            let Some(rows) = first.as_mut() else {
                return Poll::Ready(None);
            };
            let polled = rows
                .as_mut()
                .poll_next(&mut Context::from_waker(&first_waker));
            if !polled_both {
                polled_both = true;
                assert!(polled.is_pending(), "the first read waits for the driver");
                let mut second = held.lock().expect("the read");
                let second = second.as_mut().expect("the second read");
                let polled = second
                    .as_mut()
                    .poll_next(&mut Context::from_waker(&second_waker));
                assert!(polled.is_pending(), "the second read waits for the driver");
                // A row at once: the driver's poll ends with both waiting.
                return Poll::Ready(Some(Ok(Match::new())));
            }
            if let Poll::Ready(Some(_)) = &polled {
                first = None;
            }
            polled
        }));
        let mut top = path((0..3).map(|at| concept(200_000 + at)).collect(), reader);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let task = waker(count.clone());
        let mut cx = Context::from_waker(&task);

        let polled = top.as_mut().poll_next(&mut cx);
        assert!(matches!(polled, Poll::Ready(Some(Ok(_)))), "{polled:?}");
        assert_eq!(
            dropping.wakes.load(Ordering::SeqCst),
            1,
            "the first read's reader is woken"
        );
        assert!(
            second.lock().expect("the read").is_none(),
            "and its waker dropped the second read"
        );
        assert_eq!(
            beside.0.load(Ordering::SeqCst),
            1,
            "the second read's reader is woken once, by the waker taken from it before"
        );
        // This test's handle and the waker the reader polls with: the
        // clone the second read kept was woken and released exactly once.
        assert_eq!(
            Arc::strong_count(&beside),
            2,
            "nothing reached into the read dropped for its waker"
        );

        // The first read still answers: handed over again, advanced, and
        // its reader woken for the row (and once more for each read
        // nested in it that was handed over in turn).
        let polled = top.as_mut().poll_next(&mut cx);
        assert!(matches!(polled, Poll::Ready(Some(Ok(_)))), "{polled:?}");
        assert!(dropping.wakes.load(Ordering::SeqCst) > 1);
        assert!(matches!(top.as_mut().poll_next(&mut cx), Poll::Ready(None)));
    }

    /// A read the driver advances to a row wakes its reader, whose waker
    /// drops that very read. The driver wakes once it holds nothing of
    /// the read: the waker the read kept is woken and released exactly
    /// once, where putting it back into the read after the wake would
    /// write into a read dropped, and never release it.
    #[dialog_common::test]
    fn it_advances_a_read_whose_waker_drops_it() {
        let held: Held = Arc::new(Mutex::new(Some(path(concepts(30), one()))));
        let dropping = Arc::new(Dropping {
            held: held.clone(),
            wakes: AtomicUsize::new(0),
        });
        let reader_waker = waker(dropping.clone());
        let read = held.clone();
        let reader: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |_| {
            let mut read = read.lock().expect("the read");
            match read.as_mut() {
                Some(rows) => rows
                    .as_mut()
                    .poll_next(&mut Context::from_waker(&reader_waker)),
                None => Poll::Ready(None),
            }
        }));
        let mut top = path((0..3).map(|at| concept(300_000 + at)).collect(), reader);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let task = waker(count.clone());
        let mut cx = Context::from_waker(&task);

        // The read hands itself over, the driver advances it to its row
        // and wakes its reader, which drops it; polled again in the same
        // poll, the reader has no read left.
        let polled = top.as_mut().poll_next(&mut cx);
        assert!(matches!(polled, Poll::Ready(None)), "{polled:?}");
        assert_eq!(dropping.wakes.load(Ordering::SeqCst), 1);
        assert!(held.lock().expect("the read").is_none());
        // This test's handle and the waker the reader polls with.
        assert_eq!(
            Arc::strong_count(&dropping),
            2,
            "the waker the read kept was released, not written back into the read dropped"
        );
    }

    /// A deep read of many rows beside a branch that answers in the same
    /// poll, both polled with the driver's own waker (a `select` has none
    /// of its own): each poll ends with a row of the branch while the
    /// deep read waits for the driver, and is let go. Its reader is the
    /// task being polled, which polls again for the next row whatever
    /// wakes it, so letting go wakes nothing: no wake per row.
    #[dialog_common::test]
    fn it_wakes_nothing_letting_go_of_a_read_polled_by_the_drivers_own_task() {
        const ROWS: usize = 1001;
        let deep = path(concepts(40), many(ROWS));
        let selected: BoxStream<'static, Item> = Box::pin(stream::select(deep, many(ROWS)));
        let mut top = path((0..4).map(|at| concept(400_000 + at)).collect(), selected);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let task = waker(count.clone());
        let mut cx = Context::from_waker(&task);
        let mut items = 0;
        loop {
            match top.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.expect("a row");
                    items += 1;
                }
                Poll::Ready(None) => break,
                Poll::Pending => panic!("pending after {items} rows, where every row is at hand"),
            }
        }
        assert_eq!(items, 2 * ROWS, "every row of both, once");
        assert_eq!(
            count.0.load(Ordering::SeqCst),
            0,
            "the task is not woken to poll again for rows it was handed"
        );
    }
}
