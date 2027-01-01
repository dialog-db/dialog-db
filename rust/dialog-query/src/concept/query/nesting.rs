//! How concept reads nest inside one another without a limit on depth.
//!
//! A read of a concept some rule derives evaluates the rule's body, whose
//! premises read further concepts, each inside the one reading it: one
//! stream polling the next, stack frames each. A chain of concepts each
//! reading the next is as deep as the chain, and nothing bounds that: a
//! program of two hundred concepts in a row answers as one of two does.
//!
//! So the descent is not left to the stack. The reads of one evaluation
//! share a [`Descent`], handed from each read to the reads its body
//! makes. A read polled inside [`INLINE`] others of its descent hands
//! its rows to the outermost of them being polled, the driver, and
//! waits: the driver polls them from the top of its own poll, where it
//! again has [`INLINE`] reads of room, and polls the reads above it
//! again to take what they yielded. The stack a poll uses is bounded by
//! [`INLINE`] reads whatever the depth; what the descent holds lives in
//! the streams it built, on the heap.
//!
//! A read owns its rows through a box, so they change hands without
//! moving: the first time it is handed over, a read puts them in a cell
//! it shares with its descent ([`Handed`]), and the driver reaches them
//! there. Nothing points into a read. Whoever polls the rows takes them
//! out of the cell for the poll and puts them back after, and a read
//! dropped empties its cell, so a driver holding the cell of a read
//! dropped finds nothing in it to poll.
//!
//! The descent is a value of the evaluation, not of the thread: the rows
//! handed over borrow the environment the evaluation reads, which
//! nothing kept for a thread may hold. An evaluation entered with no
//! descent (a query run by itself) starts one, and its outermost read is
//! the driver; unless that read is of a concept no rule derives, which
//! derives nothing inside it, and is polled directly without entering
//! [`Nested`], starting no descent: a read its rows make that some rule derives
//! starts its own. A read made without the descent of the read it is
//! polled inside is driven by itself the same way, with [`INLINE`] reads
//! of room of its own, so evaluation hands the descent down every path by
//! which a rule's body reads a concept.
//!
//! A read handed over keeps the waker it was polled with, and is advanced
//! under it: what it waits on wakes the task that polled it, and a read
//! the driver advanced to a row wakes that task, so a combinator that
//! polls only the children it was woken for (a `FuturesUnordered`, say)
//! polls the read again to take the row.
//!
//! A waker is the reader's code, and may do anything a reader may: drop
//! the read it wakes for, or a read beside it. So the driver wakes with
//! no cell locked and none in hand: it takes what it needs of a read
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
//! inner one), so the reads a check compares are named. A read of an
//! entry of a keyed collection at a text key is named by the key beside
//! the concept: it evaluates the rules of that entry alone, so a read of
//! one entry inside a read of another is no cycle, as the program
//! analysis has it. A cycle of reads repeats a concept and a key, since
//! the keys a program's rules name are finitely many.

use super::exit::{Exit, Exiting, Way};
use super::fixpoint::beside::Allowance;
use crate::concept::descriptor::ConceptDescriptor;
use crate::error::EvaluationError;
use crate::memo::Memo;
use crate::selection::Match;
use crate::session::ProgramAnalysis;
use core::mem::{replace, take};
use core::pin::Pin;
use core::ptr::addr_eq;
use core::task::{Context, Poll, Waker};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::{Entity, Value};
use futures_util::Stream;
use merkle_reference::Reference;
use pin_project_lite::pin_project;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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

/// What a read is named by: the cell its concept's identity is kept in
/// ([`ConceptDescriptor::identity_cell`](crate::concept::ConceptDescriptor)),
/// and the text key it reads a keyed collection's entry at, where it
/// reads one at a key its terms hold.
#[derive(Clone, Default)]
pub(crate) struct Identity {
    cell: Memo<(Reference, Entity)>,
    key: Option<Arc<Value>>,
}

impl Identity {
    /// The name of a read of the concept whose identity `cell` keeps, at
    /// `key`.
    pub(crate) fn of(cell: Memo<(Reference, Entity)>, key: Option<&Value>) -> Self {
        Identity {
            cell,
            key: key.map(|key| Arc::new(key.clone())),
        }
    }

    /// The concept and the key, where the concept was named.
    fn name(&self) -> Option<(&Entity, Option<&Value>)> {
        let (_, entity) = self.cell.get()?;
        Some((entity, self.key.as_deref()))
    }
}

/// The concept `identity` names, where it was computed.
fn named(identity: &Identity) -> Option<&Entity> {
    identity.name().map(|(entity, _)| entity)
}

/// What `mutex` guards. Nothing here runs a reader's code, or polls or
/// drops a stream, with a lock held, so a panic never leaves what a lock
/// guards half changed: a lock poisoned is taken all the same.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A read the driver polls for it: its rows polled once, from the top of
/// the driver's poll, and what they yielded kept for the read.
///
/// Neither method wakes: each hands back the waker to wake, which the
/// driver wakes once it has let the read go (a waker may drop the read).
trait Advance<'a>: ConditionalSend + ConditionalSync {
    /// Whether that moved anything, and the reader to wake for a row it
    /// has not been polled to take.
    fn advance(&self, descent: &Shared<'a>, cx: &mut Context<'_>) -> (bool, Option<Waker>);
    /// Let go by the driver, whose own task `driver` wakes, without
    /// being advanced: the reader to wake, where one must be.
    fn let_go(&self, driver: &Waker) -> Option<Waker>;
}

/// A read being polled.
struct Polled {
    /// Its concept.
    concept: Identity,
    /// Whether it is polling its input ([`Input`]): what is polled
    /// beneath it then feeds it, and is not derived inside it.
    input: bool,
}

impl Polled {
    fn deriving(concept: Identity) -> Self {
        Polled {
            concept,
            input: false,
        }
    }

    /// The concept, where it is named.
    fn named(&self) -> Option<&Entity> {
        named(&self.concept)
    }

    /// The concept and the key it is read at, where it is named.
    fn name(&self) -> Option<(&Entity, Option<&Value>)> {
        self.concept.name()
    }
}

/// What the reads of one descent share.
#[derive(Default)]
struct State<'a> {
    /// Each read being polled, outermost first: the reads on the stack,
    /// under the lineage of the read the driver is advancing.
    reads: Vec<Polled>,
    /// Where in `reads` the reads polled on this stack start: the ones
    /// before are the lineage of the read the driver advances.
    base: usize,
    /// The reads handed to the driver, waiting to be advanced. Each
    /// takes itself out of here when dropped.
    waiting: Vec<Arc<dyn Advance<'a> + 'a>>,
    /// What was read out of the cycles read here, once a read asks for it to
    /// be kept ([`Descent::keeping`]); `None` until one does.
    settled: Option<Vec<Arc<Exit>>>,
}

/// How a read about to be polled is polled.
enum Admitted {
    /// Not at all: it closes this cycle.
    Cycle(Vec<Entity>),
    /// By the driver, which it is handed to.
    Deep,
    /// Here, inside the reads polling it: it was entered on the descent.
    Inline,
    /// Here, as the driver of every read handed over.
    Driver,
}

impl State<'_> {
    /// The cycle the read about to be first polled closes, if its
    /// deriving read, the innermost read on the descent not polling its
    /// input, is of a concept the derivation path holds above it: the
    /// concepts from that earlier read to the deriving one, the deriving
    /// read's concept first. Nothing is allocated unless it does.
    fn reads_itself(&self) -> Option<Vec<Entity>> {
        let path = || self.reads.iter().rev().filter(|read| !read.input);
        let mut above = path();
        let deriving = above.next()?.name()?;
        let at = above.position(|read| {
            read.name().is_some_and(|(entity, key)| {
                entity == deriving.0
                    && match (key, deriving.1) {
                        (Some(a), Some(b)) => a.same_number(b),
                        (None, None) => true,
                        _ => false,
                    }
            })
        })?;
        let mut cycle: Vec<Entity> = path()
            .skip(1)
            .take(at + 1)
            .filter_map(Polled::named)
            .cloned()
            .collect();
        cycle.reverse();
        Some(cycle)
    }

    /// The cycle a read first polled here closes, where it is deep
    /// enough to look for one.
    fn suspected(&self) -> Option<Vec<Entity>> {
        match self.reads.len() < SUSPECT_FROM {
            true => None,
            false => self.reads_itself(),
        }
    }

    /// How a read of `concept` polled here is polled, looking for the
    /// cycle it closes unless it was `checked`. A read polled here is
    /// entered: inline, it is on the descent until its [`Entered`] is
    /// dropped; as the driver, until its [`Driving`] is, or it advances
    /// a read handed over.
    fn admit(&mut self, concept: &Identity, checked: bool) -> Admitted {
        if !checked && let Some(cycle) = self.suspected() {
            return Admitted::Cycle(cycle);
        }
        let depth = self.reads.len();
        if depth - self.base >= INLINE {
            return Admitted::Deep;
        }
        self.reads.push(Polled::deriving(concept.clone()));
        match depth {
            0 => Admitted::Driver,
            _ => Admitted::Inline,
        }
    }
}

type Shared<'a> = Arc<Mutex<State<'a>>>;

/// The error of a read that closes `cycle`.
fn reads_itself(cycle: Vec<Entity>) -> EvaluationError {
    let concept = cycle.first().map(ToString::to_string).unwrap_or_default();
    EvaluationError::ReadsItself { concept, cycle }
}

/// How many reads inside one another may derive what they read more than once
/// ([`Descent::repeating`]).
const REPEATED: u8 = 3;

/// The descent the reads of one evaluation are polled on: what a read
/// is given to know how deep it is polled, and to be handed to the
/// driver past [`INLINE`] reads (see the [module](self)).
///
/// A read hands its descent to every read its body makes. One given no
/// descent, the default, [roots](Self::root) one: it is the outermost
/// read of its evaluation. A read given none of a concept no rule
/// derives roots none. An evaluation that may make several reads at
/// its top (a conjunction of premises, each the input of the next)
/// roots the descent they share before it makes any.
///
/// A read waiting for the driver is held by its descent only for as
/// long as the driver's poll lasts, so a descent is freed with the last
/// of the streams it was handed to.
///
/// It also says whether the reads on it may be of a rule's body, where no
/// negation asks for each relation of a concept by itself
/// ([`unsplit`](Self::unsplit)).
#[derive(Clone, Default)]
pub(crate) struct Descent<'a> {
    shared: Option<Shared<'a>>,
    unsplit: bool,
    /// See [`in_part`](Self::in_part).
    partly: bool,
    /// See [`repeating`](Self::repeating).
    repeated: u8,
    /// See [`read_ahead`](Self::read_ahead).
    ahead: bool,
    /// See [`allowed`](Self::allowed).
    allowance: Option<Arc<Allowance>>,
}

impl<'a> Descent<'a> {
    /// This descent, or one of its own where there is none yet.
    pub(crate) fn root(self) -> Self {
        Descent {
            shared: Some(Self::shared(self.shared.clone())),
            ..self
        }
    }

    /// This descent for a read that may evaluate the body of a rule: of a
    /// concept, of a relation some rule derives, or of a body recalled. No
    /// negation below it asks for each relation of a concept by itself, which
    /// only a query's own `unless` does: the work of a chain of rules would
    /// multiply with each.
    pub(crate) fn unsplit(self) -> Self {
        Descent {
            unsplit: true,
            ..self
        }
    }

    /// Whether a negation here may ask for each relation of a concept by
    /// itself ([`unsplit`](Self::unsplit)).
    pub(crate) fn splits(&self) -> bool {
        !self.unsplit
    }

    /// [`root`](Self::root), keeping the rows of each cycle of rules read on
    /// it for the next read of the same: for a read that makes the same ones
    /// over and over. An evaluation reads one state of the facts and of the
    /// rules, so what a cycle settled at stays right for as long as it lasts.
    /// A query keeps the same on its memo, and this is for a read without one:
    /// a subscription's, whose cycles are carried from poll to poll, or one of
    /// an environment that remembers nothing.
    pub(crate) fn keeping(self) -> Self {
        let shared = Self::shared(self.shared.clone());
        lock(&shared).settled.get_or_insert_default();
        Descent {
            shared: Some(shared),
            ..self
        }
    }

    /// Whether the rows of each cycle read on this are kept
    /// ([`keeping`](Self::keeping)).
    pub(crate) fn keeps(&self) -> bool {
        self.shared
            .as_ref()
            .is_some_and(|it| lock(it).settled.is_some())
    }

    /// What `reading` read of `concept`, on a cycle of rules, by `analysis`
    /// and `way`, if that is kept.
    pub(crate) fn settled(
        &self,
        concept: &ConceptDescriptor,
        analysis: &Arc<ProgramAnalysis>,
        way: &Way,
        reading: &Exiting,
    ) -> Option<Arc<Exit>> {
        let state = lock(self.shared.as_ref()?);
        let mut kept = state.settled.as_ref()?.iter();
        let found = kept.find(|exit| exit.answers(concept, analysis, way, reading));
        found.cloned()
    }

    /// Keeps `exit` for [`settled`](Self::settled), where a read asked for
    /// that.
    pub(crate) fn settle(&self, exit: &Arc<Exit>) {
        let Some(shared) = &self.shared else { return };
        if let Some(settled) = &mut lock(shared).settled {
            Exit::keep(settled, exit.clone());
        }
    }

    /// Whether a read has rooted this descent: whether reads polled
    /// on it share one.
    pub(crate) fn rooted(&self) -> bool {
        self.shared.is_some()
    }

    /// This descent, for reads whose rows may be left before the last: the
    /// inputs of a merge, which ends as soon as one of them does. Such a read
    /// asks ahead for no more than it is sure to need (see
    /// [`ends`](crate::attribute::query)).
    pub(crate) fn in_part(self) -> Self {
        Descent {
            partly: true,
            ..self
        }
    }

    /// This descent, for reads of which several may derive the same: those a
    /// merge makes side by side. Each makes the reads below it again, so their
    /// number is multiplied at every rule of a chain that does so.
    pub(crate) fn repeating(self) -> Self {
        Descent {
            repeated: self.repeated.saturating_add(1),
            ..self
        }
    }

    /// Whether the reads made on this may be [repeated](Self::repeating) once
    /// more, as they may [`REPEATED`] times from the outermost read down. That
    /// saves the first links their waits, and leaves the work of a chain
    /// proportional to its length.
    pub(crate) fn may_repeat(&self) -> bool {
        self.repeated < REPEATED
    }

    /// This descent, for what is read below a plan that was chosen while its
    /// reads were begun, derived ones too.
    pub(crate) fn read_ahead(self) -> Self {
        Descent {
            ahead: true,
            ..self
        }
    }

    /// Whether no read above these began what rules derive before it was
    /// chosen how to read ([`read_ahead`](Self::read_ahead)).
    pub(crate) fn reads_ahead(&self) -> bool {
        !self.ahead
    }

    /// This descent, for the reads of a rule that is read beside others: the
    /// rows they collect count in what those may hold together.
    pub(crate) fn allowed(self, allowance: Arc<Allowance>) -> Self {
        Descent {
            allowance: Some(allowance),
            ..self
        }
    }

    /// Counts `row`, which a read of this descent goes on to hold. Does not
    /// return where that is more than it may ([`allowed`](Self::allowed)).
    pub(crate) async fn hold(&self, row: &Match) {
        if let Some(allowance) = &self.allowance {
            allowance.take(row).await;
        }
    }

    /// Whether the rows of these reads may be left before the last.
    pub(crate) fn is_partial(&self) -> bool {
        self.partly
    }

    /// What the reads of `descent` share, made where there is none yet.
    // Not `Send` where the streams of an evaluation are not: in a
    // browser, where one thread polls them all.
    #[allow(clippy::arc_with_non_send_sync)]
    fn shared(descent: Option<Shared<'a>>) -> Shared<'a> {
        descent.unwrap_or_else(|| Arc::new(Mutex::new(State::default())))
    }

    /// Fails where a read first polled here closes a cycle of rules
    /// (see the [module](self)). For a read that polls its input, or
    /// asks for its rules, before the stream it keeps as [`Nested`] is
    /// first polled: the cycle is met before either, and that stream is
    /// then [`admitted`](Nested::admitted).
    pub(crate) fn acyclic(&self) -> Result<(), EvaluationError> {
        let Some(shared) = &self.shared else {
            return Ok(());
        };
        let cycle = lock(shared).suspected();
        cycle.map_or(Ok(()), |cycle| Err(reads_itself(cycle)))
    }
}

/// What a read shares with its descent once it has been handed to the
/// driver: its rows, and what the driver leaves it.
struct Handed<S> {
    /// The read's concept.
    concept: Identity,
    /// The concepts of the reads deriving it, outermost first: its
    /// derivation path.
    lineage: Arc<[Identity]>,
    state: Mutex<Kept<S>>,
}

/// What a read handed over keeps where its driver reaches it.
struct Kept<S> {
    /// The read's rows: out of here while they are polled, and for good
    /// once the read is dropped.
    rows: Option<Pin<Box<S>>>,
    /// What the rows yielded when the driver advanced the read, not yet
    /// taken.
    ready: Option<Option<Item>>,
    /// Whether the read is waiting in [`State::waiting`].
    waiting: bool,
    /// The waker the read was last polled with: what it waits on wakes
    /// it, and what it yields when advanced wakes its reader.
    waker: Option<Waker>,
    /// Whether the read was dropped: rows out being polled are then
    /// dropped by whoever polls them, and not put back.
    dropped: bool,
}

impl<S> Handed<S>
where
    S: Stream<Item = Item>,
{
    /// The rows polled once, taken out for the poll. No lock is held
    /// while they are polled, so whatever the poll does to this read
    /// (drop it, where the driver polls it) finds the cell free.
    fn poll_rows(&self, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        let rows = lock(&self.state).rows.take();
        let Some(mut rows) = rows else {
            return Poll::Ready(None);
        };
        let polled = rows.as_mut().poll_next(cx);
        // Put back, unless the read was dropped meanwhile: its rows are
        // then dropped here, once the lock is.
        let orphaned = {
            let mut state = lock(&self.state);
            match state.dropped {
                true => Some(rows),
                false => {
                    state.rows = Some(rows);
                    None
                }
            }
        };
        drop(orphaned);
        polled
    }
}

impl<'a, S> Advance<'a> for Handed<S>
where
    S: Stream<Item = Item> + ConditionalSend + 'a,
{
    fn advance(&self, descent: &Shared<'a>, cx: &mut Context<'_>) -> (bool, Option<Waker>) {
        // The rows are polled under the read's lineage, at the top of
        // the driver's stack, and under the waker its reader polled it
        // with: the waker held here for the poll.
        let waker = {
            let mut state = lock(&self.state);
            state.waiting = false;
            if state.ready.is_some() || state.rows.is_none() {
                return (false, None);
            }
            state.waker.take()
        };
        {
            let mut descent = lock(descent);
            descent.reads.clear();
            descent
                .reads
                .extend(self.lineage.iter().cloned().map(Polled::deriving));
            descent.base = descent.reads.len();
            descent.reads.push(Polled::deriving(self.concept.clone()));
        }
        let polled = {
            let _entered = Entered(descent);
            match &waker {
                Some(waker) => self.poll_rows(&mut Context::from_waker(waker)),
                None => self.poll_rows(cx),
            }
        };
        {
            let mut descent = lock(descent);
            descent.reads.clear();
            descent.base = 0;
        }
        let mut state = lock(&self.state);
        if state.dropped {
            return (false, None);
        }
        match polled {
            Poll::Ready(item) => {
                state.ready = Some(item);
                // The reader polls the read again only when woken, where
                // it polled with a waker other than the driver's. That
                // waker is given to the driver to wake, once it has let
                // this read go; polled again, the read keeps the waker
                // of that poll.
                match waker {
                    Some(waker) if !waker.will_wake(cx.waker()) => (true, Some(waker)),
                    waker => {
                        state.waker = waker;
                        (true, None)
                    }
                }
            }
            Poll::Pending => {
                state.waker = waker;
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
    fn let_go(&self, driver: &Waker) -> Option<Waker> {
        let mut state = lock(&self.state);
        state.waiting = false;
        match &state.waker {
            Some(waker) if waker.will_wake(driver) => None,
            _ => state.waker.take(),
        }
    }
}

/// `rows`, a read of `concept`, polled so that reads nested in it to any
/// depth use a bounded stack (see the [module](self)).
pub(crate) struct Nested<'a, S> {
    /// The descent it is polled on.
    descent: Shared<'a>,
    concept: Identity,
    finished: bool,
    checked: bool,
    /// The rows, until the read is first handed over.
    rows: Option<Pin<Box<S>>>,
    /// Where the rows are from then on. Made only by a read deep enough
    /// to be handed over, so a read that never is holds no more than a
    /// pointer for it.
    handed: Option<Arc<Handed<S>>>,
}

impl<'a, S> Nested<'a, S> {
    /// `rows` as a read of `concept` on `descent`, which is
    /// [rooted](Descent::root) here where it is not yet: the read is
    /// then alone on a descent of its own. A read whose body makes
    /// further reads roots its descent first, and hands it to them.
    pub(crate) fn within(descent: Descent<'a>, concept: Identity, rows: Pin<Box<S>>) -> Self {
        Nested {
            descent: Descent::shared(descent.shared),
            concept,
            finished: false,
            checked: false,
            rows: Some(rows),
            handed: None,
        }
    }

    /// This read, found to close no cycle before it was made
    /// ([`Descent::acyclic`]): it does not look again.
    pub(crate) fn admitted(mut self) -> Self {
        self.checked = true;
        self
    }
}

/// One read entered on the descent (by [`State::admit`], or by the
/// driver for a read it advances), taken off when this is dropped, so a
/// poll that panics leaves the descent as it found it.
struct Entered<'d, 'a>(&'d Shared<'a>);

impl Drop for Entered<'_, '_> {
    fn drop(&mut self) {
        lock(self.0).reads.pop();
    }
}

/// The driver's poll, under the waker it was polled with: whatever reads
/// were handed to it and not advanced when it ends, by an answer or a
/// panic, are let go, to hand themselves over again when next polled.
struct Driving<'d, 'a> {
    descent: &'d Shared<'a>,
    waker: &'d Waker,
}

impl Drop for Driving<'_, '_> {
    fn drop(&mut self) {
        // In two passes. The first marks every read let go and takes the
        // wakers to wake; the second wakes them, with every read let go
        // of. A waker runs the reader's code, which may drop any read,
        // one let go among them.
        let waiting = {
            let mut descent = lock(self.descent);
            descent.reads.clear();
            descent.base = 0;
            // Mostly none is: a poll that answers advanced every read
            // handed over, or was handed none.
            if descent.waiting.is_empty() {
                return;
            }
            take(&mut descent.waiting)
        };
        let mut wakers: Vec<Waker> = Vec::new();
        for read in waiting {
            wakers.extend(read.let_go(self.waker));
        }
        for waker in wakers {
            waker.wake();
        }
    }
}

/// A read waiting to be advanced, taken off the descent, which is free
/// again before the read is advanced.
fn waiting<'a>(descent: &Shared<'a>) -> Option<Arc<dyn Advance<'a> + 'a>> {
    lock(descent).waiting.pop()
}

impl<'a, S> Nested<'a, S>
where
    S: Stream<Item = Item> + ConditionalSend + 'a,
{
    /// The rows polled, wherever they are.
    fn poll_rows(
        rows: &mut Option<Pin<Box<S>>>,
        handed: &Option<Arc<Handed<S>>>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Item>> {
        match (rows, handed) {
            (Some(rows), _) => rows.as_mut().poll_next(cx),
            (None, Some(handed)) => handed.poll_rows(cx),
            (None, None) => Poll::Ready(None),
        }
    }

    /// A row polled, the read `finished` where it ended or failed.
    fn yielded(finished: &mut bool, polled: Poll<Option<Item>>) -> Poll<Option<Item>> {
        if let Poll::Ready(None | Some(Err(_))) = &polled {
            *finished = true;
        }
        polled
    }

    /// Handed to the driver to be polled from the top of its poll: its
    /// rows put where the driver reaches them and its lineage taken, the
    /// first time, and the waker it was polled with kept.
    fn hand_over(
        descent: &Shared<'a>,
        concept: &Identity,
        rows: &mut Option<Pin<Box<S>>>,
        handed: &mut Option<Arc<Handed<S>>>,
        cx: &Context<'_>,
    ) {
        let handed = match handed {
            Some(handed) => handed,
            None => {
                let lineage = lock(descent)
                    .reads
                    .iter()
                    .filter(|read| !read.input)
                    .map(|read| read.concept.clone())
                    .collect();
                // Not `Send` where the rows are not: see `Descent::shared`.
                #[allow(clippy::arc_with_non_send_sync)]
                let cell = Arc::new(Handed {
                    concept: concept.clone(),
                    lineage,
                    state: Mutex::new(Kept {
                        rows: rows.take(),
                        ready: None,
                        waiting: false,
                        waker: None,
                        dropped: false,
                    }),
                });
                handed.insert(cell)
            }
        };
        let waited = {
            let mut state = lock(&handed.state);
            match &state.waker {
                Some(waker) if waker.will_wake(cx.waker()) => {}
                _ => state.waker = Some(cx.waker().clone()),
            }
            replace(&mut state.waiting, true)
        };
        if !waited {
            let read: Arc<dyn Advance<'a> + 'a> = handed.clone();
            lock(descent).waiting.push(read);
        }
    }

    /// Polled as the outermost read of its descent, entered on it: the
    /// driver of every read handed over. The descent is left as the
    /// driver found it by [`Driving`] when the poll ends, so the driver
    /// is not taken off it otherwise; a read it advances clears the
    /// descent for its own lineage, and the driver enters again after.
    fn drive(
        descent: &Shared<'a>,
        concept: &Identity,
        rows: &mut Option<Pin<Box<S>>>,
        handed: &Option<Arc<Handed<S>>>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Item>> {
        let _driving = Driving {
            descent,
            waker: cx.waker(),
        };
        let mut entered = true;
        loop {
            if !entered {
                lock(descent).reads.push(Polled::deriving(concept.clone()));
            }
            let polled = Self::poll_rows(rows, handed, cx);
            if polled.is_ready() {
                return polled;
            }
            entered = false;
            let mut moved = false;
            while let Some(read) = waiting(descent) {
                let (advanced, wake) = read.advance(descent, cx);
                moved |= advanced;
                // Woken with the read let go of: the waker may drop the
                // read just advanced, or any other.
                drop(read);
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

impl<S> Drop for Nested<'_, S> {
    fn drop(&mut self) {
        let Some(handed) = self.handed.take() else {
            return;
        };
        // The cell is emptied and taken off the descent, so nothing is
        // left for a driver to poll or to wake; what it held is dropped
        // once its lock is.
        let (kept, waited) = {
            let mut state = lock(&handed.state);
            state.dropped = true;
            let kept = (state.rows.take(), state.ready.take(), state.waker.take());
            (kept, replace(&mut state.waiting, false))
        };
        if waited {
            lock(&self.descent)
                .waiting
                .retain(|read| !addr_eq(Arc::as_ptr(read), Arc::as_ptr(&handed)));
        }
        drop(kept);
    }
}

impl<'a, S> Stream for Nested<'a, S>
where
    S: Stream<Item = Item> + ConditionalSend + 'a,
{
    type Item = Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        // A read holds its rows through a pointer, and may itself move.
        let Nested {
            descent,
            concept,
            finished,
            checked,
            rows,
            handed,
        } = self.get_mut();
        if *finished {
            return Poll::Ready(None);
        }
        let ready = handed
            .as_ref()
            .and_then(|handed| lock(&handed.state).ready.take());
        if let Some(ready) = ready {
            return Self::yielded(finished, Poll::Ready(ready));
        }
        let admitted = lock(descent).admit(concept, *checked);
        *checked = true;
        let polled = match admitted {
            Admitted::Cycle(cycle) => {
                *finished = true;
                return Poll::Ready(Some(Err(reads_itself(cycle))));
            }
            Admitted::Deep => {
                Self::hand_over(descent, concept, rows, handed, cx);
                return Poll::Pending;
            }
            Admitted::Inline => {
                let _entered = Entered(descent);
                Self::poll_rows(rows, handed, cx)
            }
            // The outermost read: the driver of every read handed over.
            Admitted::Driver => Self::drive(descent, concept, rows, handed, cx),
        };
        Self::yielded(finished, polled)
    }
}

pin_project! {
    /// The input of a read: the rows its premise joins on, which the
    /// premises before it, or its reader's own input, produce. Polled with
    /// the read marked as polling its input, so the reads polled beneath are
    /// not taken for reads it derives (see the [module](self)).
    ///
    /// A read's input is polled only inside the read's own poll, beneath
    /// whatever reads of its body are polling their inputs in turn, so the
    /// read is the innermost read on the descent not polling its input.
    pub(crate) struct Input<'a, S> {
        descent: Descent<'a>,
        #[pin]
        rows: S,
    }
}

impl<'a, S> Input<'a, S> {
    /// `rows` as the input of a read on `descent`.
    pub(crate) fn within(descent: Descent<'a>, rows: S) -> Self {
        Input { descent, rows }
    }

    /// The rows, as they came.
    pub(crate) fn into_rows(self) -> S {
        self.rows
    }
}

/// The read polling its input, marked so on the descent until dropped.
struct Feeding<'d, 'a>(Option<(&'d Shared<'a>, usize)>);

impl<'d, 'a> Feeding<'d, 'a> {
    fn enter(descent: &'d Descent<'a>) -> Self {
        let Some(shared) = &descent.shared else {
            return Feeding(None);
        };
        let mut state = lock(shared);
        let at = state.reads.iter().rposition(|read| !read.input);
        if let Some(at) = at {
            state.reads[at].input = true;
        }
        Feeding(at.map(|at| (shared, at)))
    }
}

impl Drop for Feeding<'_, '_> {
    fn drop(&mut self) {
        if let Some((shared, at)) = self.0
            && let Some(read) = lock(shared).reads.get_mut(at)
        {
            read.input = false;
        }
    }
}

impl<S: Stream> Stream for Input<'_, S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let this = self.project();
        let _feeding = Feeding::enter(this.descent);
        this.rows.poll_next(cx)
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
    use futures_util::stream;
    #[cfg(not(target_arch = "wasm32"))]
    use futures_util::stream::BoxStream;
    /// A boxed stream of the tests, `Send` only where `Send` exists.
    #[cfg(target_arch = "wasm32")]
    type BoxStream<'a, T> = futures_util::stream::LocalBoxStream<'a, T>;
    use futures_util::task::{ArcWake, waker};
    use std::cell::RefCell;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    std::thread_local! {
        /// The descent of the reads a test makes, which are one
        /// evaluation's: a test runs on a thread of its own, or after
        /// the test before it ended.
        static DESCENT: Descent<'static> = Descent::default().root();
    }

    impl<S> Nested<'static, S> {
        /// A read on the test's descent, as evaluation makes one on the
        /// descent it hands down.
        fn new(concept: Identity, rows: S) -> Self {
            Nested::within(DESCENT.with(Clone::clone), concept, Box::pin(rows))
        }
    }

    impl<S> Input<'static, S> {
        /// The input of a read on the test's descent.
        fn new(rows: S) -> Self {
            Input::within(DESCENT.with(Clone::clone), rows)
        }
    }

    /// A concept named as a dispatch names it.
    fn concept(seed: usize) -> Identity {
        let cell = Memo::default();
        cell.get_or_init(|| {
            (
                SYMBOL.reference_of(&seed.to_le_bytes()),
                Entity::new().expect("an entity"),
            )
        });
        Identity::of(cell, None)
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

    std::thread_local! {
        /// The read a [`Dropping`] waker drops when woken. It is kept on
        /// the thread that polls it rather than in the waker: a waker is
        /// `Send + Sync`, and on wasm a read is neither.
        static HELD: RefCell<Option<BoxStream<'static, Item>>> = const { RefCell::new(None) };
    }

    /// `rows`, held where a [`Dropping`] waker reaches it.
    fn hold(rows: BoxStream<'static, Item>) {
        // A read left held by an earlier test is dropped outside the
        // borrow: its drop may reach `HELD` again.
        let earlier = HELD.with(|held| held.borrow_mut().replace(rows));
        drop(earlier);
    }

    /// Whether the read [`hold`] keeps is still held.
    fn is_held() -> bool {
        HELD.with(|held| held.borrow().is_some())
    }

    /// A reader's waker that drops the read [`hold`] keeps when woken, as
    /// a reader cancelling a read from its wake does, and counts its wakes.
    struct Dropping {
        wakes: AtomicUsize,
    }

    impl ArcWake for Dropping {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.wakes.fetch_add(1, Ordering::SeqCst);
            let dropped = HELD.with(|held| held.borrow_mut().take());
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
        hold(path(concepts(30), one()));
        let dropping = Arc::new(Dropping {
            wakes: AtomicUsize::new(0),
        });
        let beside = Arc::new(Count(AtomicUsize::new(0)));
        let (first_waker, second_waker) = (waker(dropping.clone()), waker(beside.clone()));
        let mut first = Some(path(
            (0..30).map(|at| concept(100_000 + at)).collect(),
            one(),
        ));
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
                let polled = HELD.with(|held| {
                    let mut second = held.borrow_mut();
                    let second = second.as_mut().expect("the second read");
                    second
                        .as_mut()
                        .poll_next(&mut Context::from_waker(&second_waker))
                });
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
        assert!(!is_held(), "and its waker dropped the second read");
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
        hold(path(concepts(30), one()));
        let dropping = Arc::new(Dropping {
            wakes: AtomicUsize::new(0),
        });
        let reader_waker = waker(dropping.clone());
        let reader: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |_| {
            HELD.with(|held| match held.borrow_mut().as_mut() {
                Some(rows) => rows
                    .as_mut()
                    .poll_next(&mut Context::from_waker(&reader_waker)),
                None => Poll::Ready(None),
            })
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
        assert!(!is_held());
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
