use dialog_capability::Command;
use futures_util::{Stream, StreamExt as _};
use std::collections::{HashSet, VecDeque};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::selector::Constrained;
use crate::{DialogCorpusError, Entity, FactView, Selector, memory_layer};

/// A boxed stream of fact query results, as borrowed-access
/// [`FactView`]s: read fields off each row, or call
/// [`FactView::to_owned`] where ownership is genuinely needed.
#[cfg(not(target_arch = "wasm32"))]
pub type FactStream<'a> =
    Pin<Box<dyn Stream<Item = Result<FactView, DialogCorpusError>> + Send + 'a>>;

/// A boxed stream of fact query results, as borrowed-access
/// [`FactView`]s: read fields off each row, or call
/// [`FactView::to_owned`] where ownership is genuinely needed.
#[cfg(target_arch = "wasm32")]
pub type FactStream<'a> = Pin<Box<dyn Stream<Item = Result<FactView, DialogCorpusError>> + 'a>>;

/// Command for selecting facts from a source.
///
/// The lifetime parameter `'a` ties the output stream to the provider,
/// allowing the stream to borrow from the environment.
pub struct Select<'a> {
    _borrow: PhantomData<&'a ()>,
}

impl<'a> Command for Select<'a> {
    type Input = Selector<Constrained>;
    type Output = Result<FactStream<'a>, DialogCorpusError>;
}

/// Where a row of a read over layers was read from: an index into the
/// layers the read names ([`Layered::layers`]).
pub type LayerIndex = u16;

/// A boxed stream of the rows of a read over layers, each with the
/// index of the layer it was read from.
#[cfg(not(target_arch = "wasm32"))]
pub type LayeredStream<'a> =
    Pin<Box<dyn Stream<Item = Result<(FactView, LayerIndex), DialogCorpusError>> + Send + 'a>>;

/// A boxed stream of the rows of a read over layers, each with the
/// index of the layer it was read from.
#[cfg(target_arch = "wasm32")]
pub type LayeredStream<'a> =
    Pin<Box<dyn Stream<Item = Result<(FactView, LayerIndex), DialogCorpusError>> + 'a>>;

/// What a read over layers yields ([`SelectIn`]): the layers it read,
/// and its rows, each with the index of the layer it was read from.
/// A row carries the index, two bytes beside it, and the layer's
/// entity is looked up only by a reader that binds it.
pub struct Layered<'a> {
    /// The layers read, by the index a row carries. The primary is
    /// [`memory:`](crate::MEMORY).
    pub layers: Vec<Entity>,
    /// The rows, in the order a [`Select`] of the same selector yields
    /// them. A claim is one a layer: a fact two layers hold is two rows,
    /// where a [`Select`] yields one.
    pub rows: LayeredStream<'a>,
}

impl<'a> Layered<'a> {
    /// `rows` as read from the primary alone: what a source holding one
    /// layer yields.
    pub fn primary(rows: FactStream<'a>) -> Self {
        Self {
            layers: vec![memory_layer()],
            rows: Box::pin(rows.map(|row| row.map(|view| (view, 0)))),
        }
    }
}

/// Command for selecting facts from a source, with the layer each row
/// was read from.
///
/// [`Select`] reads the same rows bare: a reader that never asks where
/// a row came from takes that, and pays nothing for the layer. This is
/// for a read that binds each row's layer (a descriptor's `in:` named
/// by a variable).
pub struct SelectIn<'a> {
    _borrow: PhantomData<&'a ()>,
}

impl<'a> Command for SelectIn<'a> {
    type Input = Selector<Constrained>;
    type Output = Result<Layered<'a>, DialogCorpusError>;
}

/// How confident the requester is that a preloaded range will be read.
///
/// The distinction is scheduling, not semantics: `Likely` work (a range
/// the evaluation has committed to, a spine) is served before `Maybe`
/// work (leaf frontiers, ranges a decision point may abandon).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Likelihood {
    /// A lookup of a row the evaluation already holds, which it makes
    /// itself once its reader asks for that row: no guess, so it is asked
    /// for beside the others also where nothing is fetched on a guess. It
    /// belongs to the evaluation that holds the row: only that one drives
    /// it, and what is left of it ends with the evaluation. The ambient
    /// [`PreloadQueue`] refuses it.
    ///
    /// An evaluation also asks so for the block a rule it reads lies in by
    /// entity, where facts it reads next may lie. That one is a guess, and
    /// whoever asks checks first that the ambient queue is
    /// [`listening`](PreloadQueue::listening).
    Needed,
    /// The evaluation will read this range unless it fails first.
    Likely,
    /// The evaluation may read this range; a decision point ahead may
    /// abandon it.
    Maybe,
}

impl From<Likelihood> for dialog_common::Priority {
    /// A speculative job's reads rank below every demand read at the
    /// site, and a committed range before one a decision may abandon.
    fn from(likelihood: Likelihood) -> Self {
        match likelihood {
            // The read being waited for goes first here too.
            Likelihood::Needed | Likelihood::Likely => Self::Likely,
            Likelihood::Maybe => Self::Maybe,
        }
    }
}

/// A hint that a selector's blocks should replicate ahead of demand.
#[derive(Debug, Clone)]
pub struct PreloadRequest {
    /// The selector whose backing blocks are wanted.
    pub selector: Selector<Constrained>,
    /// How the request ranks against other speculative work.
    pub likelihood: Likelihood,
}

/// Command hinting that a selector's backing blocks will probably be
/// needed, so replication may fetch them ahead of demand.
///
/// Purely advisory: a provider may do nothing, and no fetch outcome is
/// ever reported, because a preload that fails must surface as nothing
/// — the demand read that actually needs the data owns the error. The
/// output says only whether anyone is listening (the env's
/// [`PreloadQueue`] has a non-zero budget), so an evaluator can stop
/// composing hints nobody will act on.
pub struct Preload;

impl Command for Preload {
    type Input = PreloadRequest;
    type Output = bool;
}

/// Command an evaluator performs before it looks ahead, to say how many rows
/// it is to hold and learn what the env makes of the lookups of them.
pub struct Lookahead;

impl Command for Lookahead {
    type Input = Holding;
    type Output = Outlook;
}

/// How many rows a premise holds ahead of the one it reads: what it said it
/// would hold the last time, and what it is to hold from now on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Holding {
    /// What it said last, zero at first.
    pub before: usize,
    /// What it is to hold now, zero once it has ended.
    pub now: usize,
}

/// What an env makes of looking ahead ([`Lookahead`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Outlook {
    /// What a hint of a lookup is taken as: [`Likelihood::Likely`] where
    /// ranges are fetched on a guess, [`Likelihood::Needed`] where only
    /// lookups of rows in hand are. `None` where hints are refused, or are
    /// not worth making yet, as nothing the evaluation read had to be fetched
    /// from a remote so far: an evaluator may ask again.
    pub likelihood: Option<Likelihood>,
    /// How many rows the evaluation's premises hold ahead between them, the
    /// asking one's included.
    pub held: usize,
}

/// Command acquiring the env's ambient speculative-fetch state: the
/// [`PreloadQueue`] that [`Preload`] hints land in.
///
/// A driven evaluation stream performs this once at construction and
/// then pops jobs synchronously while it polls, borrowing the env for
/// its own poll — the queue holds descriptions only (selectors and
/// ranks, no futures, no env), so handing out the shared handle moves
/// no work and owns nothing.
pub struct Speculation;

impl Command for Speculation {
    type Input = ();
    type Output = Arc<PreloadQueue>;
}

/// How many speculative fetch jobs may run concurrently, per rank.
///
/// A budget is per driver, not global: each driven evaluation stream
/// counts its own in-flight jobs against it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchBudget {
    /// Concurrent jobs for [`Likelihood::Likely`] work.
    pub likely: usize,
    /// Concurrent jobs for [`Likelihood::Maybe`] work.
    pub maybe: usize,
}

impl FetchBudget {
    /// Speculation off: hints are refused and nothing is driven. The
    /// deterministic soak profile pins the engine's exact demand shape
    /// with this.
    pub const ZERO: Self = Self {
        likely: 0,
        maybe: 0,
    };
}

impl Default for FetchBudget {
    /// Sized from the soak's cold-join budget sweep (see
    /// `notes/fetch-scheduler.md`): rounds shrink with budget up to a
    /// knee near 256 once hydration is single-flighted; `Maybe` work
    /// stays narrow.
    fn default() -> Self {
        Self {
            likely: 256,
            maybe: 16,
        }
    }
}

/// Pending speculative preloads a rank may hold; the oldest hint is
/// dropped past this. Hints age fast — they describe what a running
/// evaluation is about to read — so keeping the freshest is the point.
const PENDING_LIMIT: usize = 1024;

#[derive(Debug)]
struct QueueState {
    budget: FetchBudget,
    likely: Rank,
    maybe: Rank,
}

/// One rank's pending hints, in arrival order, with one entry per
/// selector: a hint for a range already pending is not a second job.
#[derive(Debug, Default)]
struct Rank {
    order: VecDeque<Selector<Constrained>>,
    pending: HashSet<Selector<Constrained>>,
}

impl Rank {
    fn len(&self) -> usize {
        self.order.len()
    }

    /// Enqueue unless the selector is already pending.
    fn push(&mut self, selector: Selector<Constrained>) {
        if self.pending.insert(selector.clone()) {
            self.order.push_back(selector);
        }
    }

    fn pop(&mut self) -> Option<Selector<Constrained>> {
        let selector = self.order.pop_front()?;
        self.pending.remove(&selector);
        Some(selector)
    }
}

/// The env's ambient queue of speculative preloads: pure data (ranked
/// selectors and the budget they are driven under), shared by every
/// evaluation performing through one env.
///
/// [`Preload`] hints enqueue here from any path — queries,
/// subscriptions, transaction queries — and any driven evaluation
/// stream pops and executes them while it polls, so cross-query warming
/// needs no per-query wiring. The queue owns no futures and no env:
/// work materializes only inside a driver borrowing the env, and a
/// queue nobody drives holds descriptions, not resources.
#[derive(Debug)]
pub struct PreloadQueue {
    state: parking_lot::Mutex<QueueState>,
    fetched: AtomicU64,
    evaluating: AtomicUsize,
}

/// Whoever waits for one answer. An answer may take several evaluations, as a
/// select whose first scan is begun beside it does: each is told the same
/// asker, and none counts as another reader to the rest. A clone is the same
/// asker.
#[derive(Clone, Debug, Default)]
pub struct Asker(Arc<AtomicUsize>);

/// One evaluation under way beside an env's [`PreloadQueue`], until dropped
/// ([`PreloadQueue::evaluate`]).
#[derive(Debug)]
pub struct Evaluating {
    queue: Arc<PreloadQueue>,
    asker: Asker,
}

impl Evaluating {
    /// Whether nothing is under way in the env for anybody but the asker of
    /// this evaluation.
    pub fn is_alone(&self) -> bool {
        self.queue.evaluating.load(Ordering::Relaxed) == self.asker.0.load(Ordering::Relaxed)
    }
}

impl Drop for Evaluating {
    fn drop(&mut self) {
        self.queue.evaluating.fetch_sub(1, Ordering::Relaxed);
        self.asker.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Default for PreloadQueue {
    fn default() -> Self {
        Self::new(FetchBudget::default())
    }
}

impl PreloadQueue {
    /// An empty queue driven under `budget`.
    pub fn new(budget: FetchBudget) -> Self {
        Self {
            state: parking_lot::Mutex::new(QueueState {
                budget,
                likely: Rank::default(),
                maybe: Rank::default(),
            }),
            fetched: AtomicU64::new(0),
            evaluating: AtomicUsize::new(0),
        }
    }

    /// Says that an evaluation is under way in the env for `asker`, until what
    /// this returns is dropped.
    pub fn evaluate(self: &Arc<Self>, asker: &Asker) -> Evaluating {
        self.evaluating.fetch_add(1, Ordering::Relaxed);
        asker.0.fetch_add(1, Ordering::Relaxed);
        Evaluating {
            queue: self.clone(),
            asker: asker.clone(),
        }
    }

    /// Say that the env asks a remote for a block, whoever wants it.
    pub fn fetch(&self) {
        self.fetched.fetch_add(1, Ordering::Relaxed);
    }

    /// How many blocks the env has asked a remote for. A reader that finds
    /// it as it was when it began has had all it read at hand.
    pub fn fetched(&self) -> u64 {
        self.fetched.load(Ordering::Relaxed)
    }

    /// Whether hints are acted on: the budget admits at least one job.
    pub fn listening(&self) -> bool {
        let state = self.state.lock();
        state.budget.likely > 0 || state.budget.maybe > 0
    }

    /// The budget drivers count their in-flight jobs against.
    pub fn budget(&self) -> FetchBudget {
        self.state.lock().budget
    }

    /// Change the budget. [`FetchBudget::ZERO`] turns speculation off:
    /// later hints are refused, and drivers start nothing new.
    /// Already-running jobs complete (started fetches are paid for).
    pub fn set_budget(&self, budget: FetchBudget) {
        self.state.lock().budget = budget;
    }

    /// Enqueue a hint, returning whether anyone is listening. With a
    /// zero budget nothing enqueues; a selector already pending in the
    /// rank is not enqueued twice (the same range is one job); past
    /// [`PENDING_LIMIT`] the rank's oldest pending hint is dropped.
    pub fn preload(&self, request: PreloadRequest) -> bool {
        let mut state = self.state.lock();
        if state.budget.likely == 0 && state.budget.maybe == 0 {
            return false;
        }
        let rank = match request.likelihood {
            // Whoever drives this queue next need not hold the row.
            Likelihood::Needed => return false,
            Likelihood::Likely => &mut state.likely,
            Likelihood::Maybe => &mut state.maybe,
        };
        if rank.len() >= PENDING_LIMIT {
            rank.pop();
        }
        rank.push(request.selector);
        true
    }

    /// Pending hints, for tests and introspection.
    pub fn pending(&self) -> usize {
        let state = self.state.lock();
        state.likely.len() + state.maybe.len()
    }

    /// Dequeue the next hint whose rank has spare capacity: `Likely`
    /// drains before `Maybe`.
    pub fn next(
        &self,
        likely_spare: bool,
        maybe_spare: bool,
    ) -> Option<(Selector<Constrained>, Likelihood)> {
        let mut state = self.state.lock();
        if likely_spare && let Some(selector) = state.likely.pop() {
            return Some((selector, Likelihood::Likely));
        }
        if maybe_spare && let Some(selector) = state.maybe.pop() {
            return Some((selector, Likelihood::Maybe));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    fn selector(attribute: &str) -> Selector<Constrained> {
        Selector::new().the(attribute.parse().expect("a valid attribute"))
    }

    fn hint(attribute: &str, likelihood: Likelihood) -> PreloadRequest {
        PreloadRequest {
            selector: selector(attribute),
            likelihood,
        }
    }

    /// An evaluation is alone until another begins, and again once that one
    /// has ended.
    #[dialog_common::test]
    fn it_tells_whether_an_evaluation_is_alone() {
        let queue = Arc::new(PreloadQueue::default());
        let one = queue.evaluate(&Asker::default());
        assert!(one.is_alone());
        let other = queue.evaluate(&Asker::default());
        assert!(!one.is_alone() && !other.is_alone());
        drop(one);
        assert!(other.is_alone());
    }

    /// What is evaluated for one asker is alone together, and all of it has
    /// company once another asks.
    #[dialog_common::test]
    fn it_is_alone_beside_what_its_own_asker_evaluates() {
        let queue = Arc::new(PreloadQueue::default());
        let asker = Asker::default();
        let begun = queue.evaluate(&asker);
        let answer = queue.evaluate(&asker);
        assert!(begun.is_alone() && answer.is_alone());
        let other = queue.evaluate(&Asker::default());
        assert!(!begun.is_alone() && !answer.is_alone() && !other.is_alone());
        drop(begun);
        assert!(!answer.is_alone() && !other.is_alone());
        drop(other);
        assert!(answer.is_alone());
    }

    /// `Likely` work drains before `Maybe` work regardless of enqueue
    /// order, and a rank without spare capacity is skipped.
    #[dialog_common::test]
    fn it_drains_likely_before_maybe_within_capacity() {
        let queue = PreloadQueue::default();
        assert!(queue.preload(hint("a/b", Likelihood::Maybe)));
        assert!(queue.preload(hint("c/d", Likelihood::Likely)));

        let (_, rank) = queue.next(true, true).expect("two hints pending");
        assert_eq!(rank, Likelihood::Likely, "likely rank drains first");
        assert!(
            queue.next(false, false).is_none(),
            "no capacity, no dequeue"
        );
        let (_, rank) = queue.next(true, true).expect("one hint pending");
        assert_eq!(rank, Likelihood::Maybe);
        assert!(queue.next(true, true).is_none());
    }

    /// A zero budget refuses hints outright — nothing enqueues, so an
    /// evaluator that sees `false` can stop composing them and a
    /// deterministic run stays deterministic.
    #[dialog_common::test]
    fn it_refuses_hints_with_a_zero_budget() {
        let queue = PreloadQueue::new(FetchBudget::ZERO);
        assert!(!queue.listening());
        assert!(!queue.preload(hint("a/b", Likelihood::Likely)));
        assert_eq!(queue.pending(), 0, "a refused hint enqueues nothing");

        queue.set_budget(FetchBudget::default());
        assert!(queue.listening());
        assert!(queue.preload(hint("a/b", Likelihood::Likely)));
        assert_eq!(queue.pending(), 1);
    }

    /// A selector already pending in a rank is one job, however many
    /// times it is hinted: the merge path hints its ranges per incoming
    /// row and probe pipelining hints per buffered row, and neither
    /// should turn into a pile of identical traversals.
    #[dialog_common::test]
    fn it_keeps_one_pending_hint_per_selector() {
        let queue = PreloadQueue::default();
        for _ in 0..5 {
            assert!(queue.preload(hint("a/b", Likelihood::Likely)));
        }
        assert!(queue.preload(hint("a/b", Likelihood::Maybe)));
        assert_eq!(queue.pending(), 2, "one per selector per rank");

        let (first, _) = queue.next(true, false).expect("the likely hint");
        assert_eq!(first, selector("a/b"));
        assert!(
            queue.next(true, false).is_none(),
            "the duplicates never became jobs"
        );
        // Once drained the selector may be hinted again: the queue knows
        // what is pending, not what has run.
        assert!(queue.preload(hint("a/b", Likelihood::Likely)));
        assert_eq!(queue.pending(), 2);
    }

    /// A lookup of a row one evaluation holds is refused, whatever the
    /// budget: another evaluation may be the next to drive this queue.
    #[dialog_common::test]
    fn it_refuses_a_lookup_of_a_row_an_evaluation_holds() {
        let queue = PreloadQueue::default();
        assert!(!queue.preload(hint("a/b", Likelihood::Needed)));
        assert_eq!(queue.pending(), 0);
    }

    /// Past the pending limit the rank's oldest hint drops: hints
    /// describe what a running evaluation is about to read, so the
    /// freshest are the ones worth keeping.
    #[dialog_common::test]
    fn it_drops_the_oldest_hint_past_the_pending_limit() {
        let queue = PreloadQueue::default();
        assert!(queue.preload(hint("first/attr", Likelihood::Likely)));
        for index in 0..PENDING_LIMIT {
            assert!(queue.preload(hint(&format!("later/attr{index}"), Likelihood::Likely)));
        }
        assert_eq!(queue.pending(), PENDING_LIMIT, "the rank stays bounded");
        let (front, _) = queue.next(true, true).expect("hints pending");
        assert_eq!(
            front,
            selector("later/attr0"),
            "the oldest hint was the one dropped"
        );
    }
}
