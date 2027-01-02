//! A priority window over the env's remote block reads: the "who goes
//! first" half of bead dialog-db-88.
//!
//! Every reader that learns it needs a block submits it the moment it
//! knows (a traversal when a node lands, integrate's opening pass when a
//! path stops, a scan when it sees the next sibling, a preload when its
//! range is hinted). Nothing in those readers meters the reads out any
//! more; a per-reader cap could not express what actually matters,
//! which is that a demand read is never queued behind a speculative
//! walk and that a request still waiting here can be reordered or
//! dropped for free, while one already handed to the transport cannot.
//!
//! [`Scheduler`] holds one lane per remote site. A lane admits at most
//! its window of reads at once and picks the next one by
//! [`Priority`], then by arrival. It is also the digest-keyed
//! single-flight ([`WeakFlight`](crate::WeakFlight) folded in): joiners
//! of one key share one computation, and a joiner arriving at a higher
//! priority promotes a waiting key.
//!
//! The liveness rule from [`Flight`](crate::Flight) is kept: work makes
//! progress exactly while some caller is awaiting it, and nothing here
//! waits on progress it cannot drive. A caller waiting for a slot
//! co-drives the admitted work of its lane (it polls those shared
//! futures itself), so a holder whose own joiner has parked, say inside
//! an unpolled read-ahead set, is still driven to completion by whoever
//! is waiting behind it.
//!
//! That is not enough where a transport carries fewer requests than the
//! window admits (six connections to a host): work under way may hold every
//! connection while its joiners are away, and the work of a joiner that
//! waits needs one. So each scheduler has a [`Keeper`], a task that polls
//! work that was woken and that no joiner polled since. It gives them
//! [`PATIENCE`] turns first, so where joiners are there it finds nothing to do,
//! and sends nothing that a busy one is about to give up. It
//! wakes no other reader, so what it costs grows with the work left behind
//! alone. Work must not join its own scheduler, or it would wait for itself.
//!
//! Whether a joiner is away shows only once its turn is over, so there has to
//! be a keeper to look. Where none is away it polls nothing, and costs one
//! task a scheduler and a few looks a wake.
//!
//! The keeper is started once two pieces of work are under way, on the tokio
//! runtime of a joiner that waits, or as a task of the page or worker in a
//! browser. It holds work weakly but while it polls it, so work that every
//! joiner dropped is cancelled, and it ends with the scheduler. One lost with
//! its runtime wakes every joiner, and the first that still waits starts
//! another where it runs. Work that panics as the keeper polls it is left to
//! its own joiners, and the keeper goes on. Without either (a native
//! caller outside of tokio, a component on WASI) there is none, and work is
//! driven by its joiners and by those that wait for a slot.
//!
//! A slot is held by a guard inside the shared
//! future, so abandoning the work (every joiner dropped) frees the slot
//! with it, and a waiter that is dropped before admission simply leaves
//! the queue.
//!
//! The window is a per-site setting. What the transport can carry is
//! the transport's fact (the browser caps connections per host on
//! HTTP/1.1, an h2 origin multiplexes), and a page cannot read it for a
//! cross-origin response without `Timing-Allow-Origin`, so the window
//! defaults to [`DEFAULT_WINDOW`] and the application sets it per site
//! from what it knows about the route.

use std::cell::Cell;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::future::{Future, poll_fn};
use std::hash::Hash;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};

use futures_util::FutureExt;
use futures_util::future::{Shared, WeakShared};

use crate::{ConditionalSend, ConditionalSync};

#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;

#[cfg(not(target_arch = "wasm32"))]
type Stored<V> = Shared<Stirring<BoxFuture<'static, V>>>;
#[cfg(target_arch = "wasm32")]
type Stored<V> = Shared<Stirring<LocalBoxFuture<'static, V>>>;

#[cfg(not(target_arch = "wasm32"))]
type WeakStored<V> = WeakShared<Stirring<BoxFuture<'static, V>>>;
#[cfg(target_arch = "wasm32")]
type WeakStored<V> = WeakShared<Stirring<LocalBoxFuture<'static, V>>>;

#[cfg(not(target_arch = "wasm32"))]
type Lock<T> = parking_lot::Mutex<T>;
// A worker context is single-threaded; RefCell is enough, and no borrow
// is ever held across an await or a poll of another future.
#[cfg(target_arch = "wasm32")]
type Lock<T> = std::cell::RefCell<T>;

#[cfg(not(target_arch = "wasm32"))]
type Guard<'a, T> = parking_lot::MutexGuard<'a, T>;
#[cfg(target_arch = "wasm32")]
type Guard<'a, T> = std::cell::RefMut<'a, T>;

#[cfg(not(target_arch = "wasm32"))]
fn lock<T>(lock: &Lock<T>) -> Guard<'_, T> {
    lock.lock()
}

#[cfg(target_arch = "wasm32")]
fn lock<T>(lock: &Lock<T>) -> Guard<'_, T> {
    lock.borrow_mut()
}

/// How many reads a lane admits at once until the application sets its
/// window.
///
/// Sized for an origin that multiplexes (h2 and h3 carry dozens of
/// streams on one connection). Over HTTP/1.1 a browser holds six
/// connections per host and queues the rest itself, which loses nothing
/// but the ordering of those six; a site known to be on such a route
/// can be set narrower.
pub const DEFAULT_WINDOW: usize = 64;

/// How urgently a read is wanted, highest first.
///
/// Demand is a read some evaluation is blocked on. The two speculative
/// ranks are the preload queue's: a range the evaluation has committed
/// to, and one a decision point ahead may abandon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    /// Speculative: the evaluation may read this; a decision ahead may
    /// abandon it.
    Maybe,
    /// Speculative: the evaluation will read this unless it fails first.
    Likely,
    /// Someone is waiting on this read right now.
    Demand,
}

/// How many joins a lane has taken at each priority since it was
/// created: which readers a site's traffic came from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    /// Joins at [`Priority::Demand`].
    pub demand: u64,
    /// Joins at [`Priority::Likely`].
    pub likely: u64,
    /// Joins at [`Priority::Maybe`].
    pub maybe: u64,
}

/// A per-site priority window over keyed, shared computations. See the
/// module docs.
pub struct Scheduler<Site, K, V> {
    state: Arc<Lock<State<Site, K, V>>>,
    stir: Arc<Stir>,
}

/// Which work can go on, for the [`Keeper`].
///
/// The lock is held for no wake and no poll. Wakers may be called from any
/// thread on native, so it is a lock on wasm as well.
#[derive(Default)]
struct Stir(Mutex<Stirred>);

#[derive(Default)]
struct Stirred {
    /// Work woken and not polled since, by the number it was given as it
    /// was queued. In order, so that a run polls as the next one does.
    woken: BTreeSet<u64>,
    /// The last number given.
    last: u64,
    /// How many pieces of work there are.
    under_way: usize,
    /// Whether there is a keeper.
    kept: bool,
    /// Wakes the keeper, while it waits.
    keeper: Option<Waker>,
    /// Whether the scheduler is gone.
    closed: bool,
}

impl Stir {
    fn lock(&self) -> MutexGuard<'_, Stirred> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn number(&self) -> u64 {
        let mut stirred = self.lock();
        stirred.last += 1;
        stirred.last
    }

    /// Waits until some work was woken; `false` once the scheduler is gone.
    async fn stirred(&self) -> bool {
        poll_fn(|context| {
            let mut stirred = self.lock();
            if stirred.closed || !stirred.woken.is_empty() {
                return Poll::Ready(!stirred.closed);
            }
            stirred.keeper = Some(context.waker().clone());
            Poll::Pending
        })
        .await
    }
}

/// Ends the keeper with the scheduler and the last of its work.
struct Closes(Arc<Stir>);

impl Drop for Closes {
    fn drop(&mut self) {
        let keeper = {
            let mut stirred = self.0.lock();
            stirred.closed = true;
            stirred.keeper.take()
        };
        if let Some(keeper) = keeper {
            keeper.wake();
        }
    }
}

thread_local! {
    static DRIVEN_FOR_ANOTHER: Cell<bool> = const { Cell::new(false) };
}

/// Whether what runs now is work of a [`Scheduler`] that its readers left,
/// polled in their place so that it goes on. A transport that holds back
/// what nobody waits for asks this: a poll is then no sign that the reader
/// of the request came.
///
/// It holds within one poll. It is not so while another read waits for a
/// place at the request's own site: what the request holds back is wanted
/// then. A queue at another site changes nothing.
pub fn is_driven_for_another() -> bool {
    DRIVEN_FOR_ANOTHER.get()
}

/// [`is_driven_for_another`], until dropped.
struct ForAnother(bool);

impl ForAnother {
    fn enter() -> Self {
        Self(DRIVEN_FOR_ANOTHER.replace(true))
    }
}

impl Drop for ForAnother {
    fn drop(&mut self) {
        DRIVEN_FOR_ANOTHER.set(self.0);
    }
}

/// The waker one piece of work is polled with: it wakes the work's own
/// joiners, and then the keeper, which looks whether they came.
struct Stirs {
    work: u64,
    stir: Arc<Stir>,
    /// Whether the work may be among the woken, so that a poll looks there
    /// only then.
    is_noted: AtomicBool,
    /// `None` once the work has ended or been abandoned: what still holds
    /// its waker, a timer for one, then wakes nobody.
    joiners: Mutex<Option<Waker>>,
}

impl Stirs {
    fn joiners(&self) -> MutexGuard<'_, Option<Waker>> {
        self.joiners.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes back the note that the work was woken.
    fn forget(&self) {
        if self.is_noted.swap(false, Ordering::AcqRel) {
            self.stir.lock().woken.remove(&self.work);
        }
    }
}

impl Wake for Stirs {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let (joiners, keeper) = {
            // Held until the work is noted, so that work that ends
            // meanwhile takes its note back.
            let joiners = self.joiners();
            let Some(waker) = joiners.as_ref() else {
                return;
            };
            let mut stirred = self.stir.lock();
            stirred.woken.insert(self.work);
            self.is_noted.store(true, Ordering::Release);
            (waker.clone(), stirred.keeper.take())
        };
        joiners.wake();
        if let Some(keeper) = keeper {
            keeper.wake();
        }
    }
}

/// Work polled with a waker that [`Stirs`], whoever polls it.
struct Stirring<F> {
    work: F,
    stirs: Arc<Stirs>,
    waker: Waker,
    /// The waker `stirs` holds, to compare without its lock.
    joiners: Option<Waker>,
}

impl<F> Stirring<F> {
    fn new(work: F, number: u64, stir: Arc<Stir>) -> Self {
        stir.lock().under_way += 1;
        let stirs = Arc::new(Stirs {
            work: number,
            stir,
            is_noted: AtomicBool::new(false),
            joiners: Mutex::new(None),
        });
        Self {
            work,
            waker: Waker::from(stirs.clone()),
            stirs,
            joiners: None,
        }
    }
}

impl<F: Future + Unpin> Future for Stirring<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        if !(this.joiners.as_ref()).is_some_and(|waker| waker.will_wake(context.waker())) {
            this.joiners = Some(context.waker().clone());
            this.stirs.joiners().clone_from(&this.joiners);
        }
        // Before the work is polled: woken while it is, it is polled again.
        this.stirs.forget();
        Pin::new(&mut this.work).poll(&mut Context::from_waker(&this.waker))
    }
}

impl<F> Drop for Stirring<F> {
    fn drop(&mut self) {
        self.stirs.joiners().take();
        self.stirs.forget();
        self.stirs.stir.lock().under_way -= 1;
    }
}

struct State<Site, K, V> {
    /// In-flight work by key, held weakly (see `WeakFlight`), each with
    /// what wakes its joiners.
    inflight: HashMap<K, (Arc<Stirs>, WeakStored<V>)>,
    lanes: HashMap<Site, Lane<K>>,
    default_window: usize,
    /// Arrival order across every lane.
    sequence: u64,
    _closes: Closes,
}

struct Lane<K> {
    window: usize,
    /// Keys holding a slot: their shared future has been let through and
    /// has not completed or been abandoned. Each with its arrival
    /// sequence, the order a waiter co-drives them in: a set's own order
    /// is keyed at random per process, and would decide from run to run
    /// which read a waiter polls first.
    admitted: HashMap<K, u64>,
    /// Keys waiting for a slot, with what the heap entry must match to
    /// still be current.
    waiting: HashMap<K, Waiting>,
    /// Admission order. Entries go stale when a key is promoted, admitted
    /// or dropped; they are skipped on pop.
    order: BinaryHeap<Entry<K>>,
    tally: Tally,
}

struct Waiting {
    priority: Priority,
    sequence: u64,
    waker: Option<Waker>,
}

struct Entry<K> {
    priority: Priority,
    sequence: u64,
    key: K,
}

impl<K> PartialEq for Entry<K> {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.sequence == other.sequence
    }
}

impl<K> Eq for Entry<K> {}

impl<K> PartialOrd for Entry<K> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<K> Ord for Entry<K> {
    /// Higher priority first; among equals, the earlier arrival.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

impl<K> Lane<K>
where
    K: Eq + Hash,
{
    fn new(window: usize) -> Self {
        Self {
            window,
            admitted: HashMap::new(),
            waiting: HashMap::new(),
            order: BinaryHeap::new(),
            tally: Tally::default(),
        }
    }

    /// Let waiting keys through while the window has room, highest
    /// priority first, waking each one admitted.
    fn admit_ready(&mut self) {
        while self.admitted.len() < self.window {
            let Some(entry) = self.order.pop() else {
                return;
            };
            let current = self.waiting.get(&entry.key).is_some_and(|waiting| {
                waiting.priority == entry.priority && waiting.sequence == entry.sequence
            });
            if !current {
                continue;
            }
            let waiting = self
                .waiting
                .remove(&entry.key)
                .expect("checked to be waiting above");
            self.admitted.insert(entry.key, entry.sequence);
            if let Some(waker) = waiting.waker {
                waker.wake();
            }
        }
    }

    /// Whether the work of `key` is this lane's, waiting or admitted.
    fn holds(&self, key: &K) -> bool {
        self.admitted.contains_key(key) || self.waiting.contains_key(key)
    }

    fn count(&mut self, priority: Priority) {
        match priority {
            Priority::Demand => self.tally.demand += 1,
            Priority::Likely => self.tally.likely += 1,
            Priority::Maybe => self.tally.maybe += 1,
        }
    }
}

impl<K> Lane<K>
where
    K: Eq + Hash + Clone,
{
    /// Raise a waiting key's priority; a key already admitted or not
    /// waiting here is left alone.
    fn promote(&mut self, key: &K, priority: Priority) {
        let Some(waiting) = self.waiting.get_mut(key) else {
            return;
        };
        if waiting.priority >= priority {
            return;
        }
        waiting.priority = priority;
        self.order.push(Entry {
            priority,
            sequence: waiting.sequence,
            key: key.clone(),
        });
    }
}

impl<Site, K, V> State<Site, K, V>
where
    Site: Eq + Hash + Clone,
    K: Eq + Hash + Clone,
{
    fn lane(&mut self, site: &Site) -> &mut Lane<K> {
        let window = self.default_window;
        self.lanes
            .entry(site.clone())
            .or_insert_with(|| Lane::new(window))
    }
}

impl<Site, K, V> Default for Scheduler<Site, K, V> {
    fn default() -> Self {
        Self::new(DEFAULT_WINDOW)
    }
}

impl<Site, K, V> std::fmt::Debug for Scheduler<Site, K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.lock();
        f.debug_struct("Scheduler")
            .field("inflight", &state.inflight.len())
            .field("lanes", &state.lanes.len())
            .finish()
    }
}

impl<Site, K, V> Scheduler<Site, K, V> {
    /// A scheduler whose lanes open with `window` slots each.
    pub fn new(window: usize) -> Self {
        let stir = Arc::<Stir>::default();
        Self {
            state: Arc::new(Lock::new(State {
                inflight: HashMap::new(),
                lanes: HashMap::new(),
                default_window: window,
                sequence: 0,
                _closes: Closes(stir.clone()),
            })),
            stir,
        }
    }

    fn lock(&self) -> Guard<'_, State<Site, K, V>> {
        lock(&self.state)
    }
}

impl<Site, K, V> Scheduler<Site, K, V>
where
    Site: Eq + Hash + Clone + Unpin + ConditionalSend + 'static,
    K: Eq + Hash + Clone + Unpin + ConditionalSend + 'static,
    V: Clone + ConditionalSend + ConditionalSync + 'static,
{
    /// Set how many reads `site`'s lane admits at once. Widening lets
    /// waiting reads through immediately; narrowing takes effect as
    /// admitted reads complete.
    pub fn set_window(&self, site: &Site, window: usize) {
        let mut state = self.lock();
        let lane = state.lane(site);
        lane.window = window;
        lane.admit_ready();
    }

    /// The window `site`'s lane admits at once.
    pub fn window(&self, site: &Site) -> usize {
        self.lock().lane(site).window
    }

    /// Reads of `site` holding a slot right now.
    pub fn admitted(&self, site: &Site) -> usize {
        self.lock().lane(site).admitted.len()
    }

    /// Reads of `site` waiting for a slot right now.
    pub fn waiting(&self, site: &Site) -> usize {
        self.lock().lane(site).waiting.len()
    }

    /// How many joins `site`'s lane has taken at each priority.
    pub fn tally(&self, site: &Site) -> Tally {
        self.lock().lane(site).tally
    }

    /// Sees to it that there is a [`Keeper`], where tasks can be started.
    ///
    /// None is started for work that is alone: whoever left it, nobody
    /// waits behind it. Whether a reader is away cannot be known sooner than
    /// by a look after its turn, which is what the keeper is.
    ///
    /// Without a runtime (another executor drives the reader) none is
    /// started: work goes on as its joiners poll it. So it does where the
    /// keeper's runtime still exists and is not run.
    fn keep(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        let runtime = tokio::runtime::Handle::try_current();
        #[cfg(not(target_arch = "wasm32"))]
        if runtime.is_err() {
            return;
        }
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "unknown"))))]
        {
            {
                let mut stirred = self.stir.lock();
                if stirred.kept || stirred.under_way < 2 {
                    return;
                }
                stirred.kept = true;
            }
            let keeper = Keeper {
                state: Arc::downgrade(&self.state),
                stir: self.stir.clone(),
            };
            #[cfg(not(target_arch = "wasm32"))]
            if let Ok(runtime) = runtime {
                runtime.spawn(keeper.run());
            }
            #[cfg(target_arch = "wasm32")]
            wasm_bindgen_futures::spawn_local(keeper.run());
        }
    }

    /// Join the in-flight computation for `key`, or queue `make()` as the
    /// shared one on `site`'s lane at `priority`.
    ///
    /// Every joiner polls the shared future itself, so completion never
    /// depends on the caller that started it, and a joiner waiting for a
    /// slot drives the lane's admitted work meanwhile. What the joiners of
    /// some work leave under way, the [`Keeper`] drives. The work is held
    /// weakly: if every joiner drops before completion it drops with
    /// them, freeing its slot or its place in the queue, and the next
    /// caller under the key starts clean. Joining a waiting key at a
    /// higher priority promotes it. Outcomes, failures included, are
    /// shared only with callers in flight, never cached.
    pub async fn join<F, Make>(&self, site: Site, key: K, priority: Priority, make: Make) -> V
    where
        Make: FnOnce() -> F,
        F: Future<Output = V> + ConditionalSend + 'static,
    {
        let shared = {
            let mut state = self.lock();
            state.lane(&site).count(priority);
            match state
                .inflight
                .get(&key)
                .and_then(|(_, weak)| weak.upgrade())
            {
                Some(shared) => {
                    state.lane(&site).promote(&key, priority);
                    shared
                }
                None => {
                    let ticket = Ticket {
                        state: self.state.clone(),
                        site,
                        key: key.clone(),
                        priority,
                        phase: Phase::Queued,
                    };
                    let work = make();
                    let future = async move {
                        let slot = ticket.await;
                        let value = work.await;
                        drop(slot);
                        value
                    };
                    let number = self.stir.number();
                    #[cfg(not(target_arch = "wasm32"))]
                    let work = future.boxed();
                    #[cfg(target_arch = "wasm32")]
                    let work = future.boxed_local();
                    let work = Stirring::new(work, number, self.stir.clone());
                    let stirs = work.stirs.clone();
                    let shared = work.shared();
                    if let Some(weak) = shared.downgrade() {
                        state.inflight.insert(key.clone(), (stirs, weak));
                    }
                    shared
                }
            }
            // The guard drops here: the lock is never held across an await.
        };

        let mut own = shared.clone();
        let value = poll_fn(|context| {
            let polled = own.poll_unpin(context);
            if polled.is_pending() {
                self.keep();
            }
            polled
        })
        .await;

        // Remove the entry we completed (or one already dead); a fresh
        // flight started under the same key is left alone.
        let mut state = self.lock();
        if state.inflight.get(&key).is_some_and(|(_, current)| {
            current
                .upgrade()
                .is_none_or(|current| current.ptr_eq(&shared))
        }) {
            state.inflight.remove(&key);
        }
        drop(state);

        value
    }
}

/// The turns the keeper gives the joiners before it polls what they left. It
/// stops sooner once nothing is left unpolled.
///
/// That work goes on does not depend on the number. Too many turns cost
/// turns. With one, a page of ten rows sent one to four requests more, a round
/// trip later. Why is not shown.
///
/// The number is measured, not derived: first pages of 1 to 2,000 rows of
/// 3,000 entities, over 6, 200 and 1,000 connections, took no more round trips
/// than without a keeper with 16, 32, 64 and 256 turns, and one more in one of
/// 120 cases with 8.
const PATIENCE: usize = 32;

/// The task that polls the work whose joiners are away.
struct Keeper<Site, K, V: Clone> {
    state: Weak<Lock<State<Site, K, V>>>,
    stir: Arc<Stir>,
}

impl<Site, K, V> Keeper<Site, K, V>
where
    K: Eq + Hash,
    V: Clone,
{
    async fn run(self) {
        while self.stir.stirred().await {
            // The joiners were woken first; this lets them poll first, and
            // drop what they no longer want before it is polled.
            for _ in 0..PATIENCE {
                a_turn().await;
                if self.stir.lock().woken.is_empty() {
                    break;
                }
            }
            let Some(state) = self.state.upgrade() else {
                return;
            };
            self.drive(&state);
        }
    }

    /// Polls what was woken and not polled since, once each. What is woken
    /// meanwhile, or is being polled by another thread, stays noted for the
    /// next turn.
    fn drive(&self, state: &Lock<State<Site, K, V>>) {
        let woken = self.stir.lock().woken.clone();
        if woken.is_empty() {
            return;
        }
        let mut away: Vec<(u64, Stored<V>, bool)> = {
            // Only what is woken is upgraded, and all of it is kept: a
            // handle dropped here could be the last one, and what it frees
            // takes this lock.
            let state = lock(state);
            let queues: Vec<&Lane<K>> = (state.lanes.values())
                .filter(|lane| !lane.waiting.is_empty())
                .collect();
            (state.inflight.iter())
                .filter(|(_, (stirs, _))| woken.contains(&stirs.work))
                .filter_map(|(key, (stirs, weak))| {
                    let is_wanted = queues.iter().any(|lane| lane.holds(key));
                    Some((stirs.work, weak.upgrade()?, is_wanted))
                })
                .collect()
            // The lock drops here, before any work is polled.
        };
        away.sort_by_key(|(number, ..)| *number);
        let mut context = Context::from_waker(Waker::noop());
        for (number, work, is_wanted) in &mut away {
            let _for_another = (!*is_wanted).then(ForAnother::enter);
            // Its own joiners are told if it ends, and meet its panic if it
            // panics: the rest of the work still needs a keeper.
            let polled = catch_unwind(AssertUnwindSafe(|| work.poll_unpin(&mut context)));
            if polled.is_err() {
                // Polled again it panics before it can take back the note of
                // a wake it made, so it would be polled for ever.
                self.stir.lock().woken.remove(number);
            }
        }
        // Noted work that is gone has nobody left to want it.
        let mut stirred = self.stir.lock();
        for number in woken {
            if away.binary_search_by_key(&number, |(at, ..)| *at).is_err() {
                stirred.woken.remove(&number);
            }
        }
    }
}

impl<Site, K, V: Clone> Drop for Keeper<Site, K, V> {
    /// Its runtime may end before the scheduler does. Every joiner is woken
    /// then, and the first that still waits, on whatever runtime, starts
    /// another.
    fn drop(&mut self) {
        {
            let mut stirred = self.stir.lock();
            stirred.kept = false;
            stirred.keeper = None;
        }
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let under_way: Vec<Arc<Stirs>> = (lock(&state).inflight.values())
            .map(|(stirs, _)| stirs.clone())
            .collect();
        for stirs in under_way {
            stirs.wake_by_ref();
        }
    }
}

/// Lets every task that is ready now run first.
async fn a_turn() {
    #[cfg(not(target_arch = "wasm32"))]
    tokio::task::yield_now().await;
    #[cfg(target_arch = "wasm32")]
    {
        let mut is_over = false;
        poll_fn(|context| {
            if std::mem::replace(&mut is_over, true) {
                return Poll::Ready(());
            }
            context.waker().wake_by_ref();
            Poll::Pending
        })
        .await
    }
}

#[derive(PartialEq, Eq)]
enum Phase {
    /// Waiting for, or granted but not yet holding, a slot.
    Queued,
    /// The slot has been handed to its guard.
    Admitted,
}

/// The wait for a slot, at the head of every shared future.
struct Ticket<Site, K, V>
where
    Site: Eq + Hash,
    K: Eq + Hash,
{
    state: Arc<Lock<State<Site, K, V>>>,
    site: Site,
    key: K,
    priority: Priority,
    phase: Phase,
}

/// Holds a slot on a lane for as long as the work runs. Dropping it,
/// on completion or on abandonment, frees the slot and admits whoever
/// is next.
struct Slot<Site, K, V>
where
    Site: Eq + Hash,
    K: Eq + Hash,
{
    state: Arc<Lock<State<Site, K, V>>>,
    site: Site,
    key: K,
}

impl<Site, K, V> Future for Ticket<Site, K, V>
where
    Site: Eq + Hash + Clone + Unpin,
    K: Eq + Hash + Clone + Unpin,
    V: Clone,
{
    type Output = Slot<Site, K, V>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            // Queue, or refresh the waker, and take a slot if one is
            // free for us; otherwise collect the lane's admitted work.
            let admitted: Vec<Stored<V>> = {
                let mut state = lock(&this.state);
                let State {
                    inflight,
                    lanes,
                    default_window,
                    sequence,
                    ..
                } = &mut *state;
                let lane = lanes
                    .entry(this.site.clone())
                    .or_insert_with(|| Lane::new(*default_window));
                if !lane.admitted.contains_key(&this.key) {
                    match lane.waiting.get_mut(&this.key) {
                        Some(waiting) => waiting.waker = Some(context.waker().clone()),
                        None => {
                            let arrived = *sequence;
                            *sequence += 1;
                            lane.waiting.insert(
                                this.key.clone(),
                                Waiting {
                                    priority: this.priority,
                                    sequence: arrived,
                                    waker: Some(context.waker().clone()),
                                },
                            );
                            lane.order.push(Entry {
                                priority: this.priority,
                                sequence: arrived,
                                key: this.key.clone(),
                            });
                        }
                    }
                    lane.admit_ready();
                }
                if lane.admitted.contains_key(&this.key) {
                    this.phase = Phase::Admitted;
                    return Poll::Ready(this.slot());
                }
                let mut admitted: Vec<(u64, Stored<V>)> = lane
                    .admitted
                    .iter()
                    .filter_map(|(key, arrived)| {
                        let work = inflight.get(key).and_then(|(_, weak)| weak.upgrade())?;
                        Some((*arrived, work))
                    })
                    .collect();
                admitted.sort_by_key(|(arrived, _)| *arrived);
                admitted.into_iter().map(|(_, work)| work).collect()
                // The lock drops here, before any other future is polled
                // and before the collected handles can drop.
            };

            // Co-drive the admitted work: whoever is waiting on this lane
            // makes progress for whatever holds its slots, so a holder
            // whose own joiner parked cannot hold the lane hostage.
            let mut landed = false;
            for mut shared in admitted {
                if shared.poll_unpin(context).is_ready() {
                    landed = true;
                }
            }
            if !landed {
                return Poll::Pending;
            }
            // A completion freed a slot and ran admission; look again.
        }
    }
}

impl<Site, K, V> Ticket<Site, K, V>
where
    Site: Eq + Hash + Clone,
    K: Eq + Hash + Clone,
{
    fn slot(&self) -> Slot<Site, K, V> {
        Slot {
            state: self.state.clone(),
            site: self.site.clone(),
            key: self.key.clone(),
        }
    }
}

impl<Site, K, V> Drop for Ticket<Site, K, V>
where
    Site: Eq + Hash,
    K: Eq + Hash,
{
    fn drop(&mut self) {
        if self.phase == Phase::Admitted {
            return;
        }
        // Abandoned before the slot was taken: leave the queue, and give
        // back a slot granted while nobody was polling.
        let mut state = lock(&self.state);
        let Some(lane) = state.lanes.get_mut(&self.site) else {
            return;
        };
        lane.waiting.remove(&self.key);
        if lane.admitted.remove(&self.key).is_some() {
            lane.admit_ready();
        }
    }
}

impl<Site, K, V> Drop for Slot<Site, K, V>
where
    Site: Eq + Hash,
    K: Eq + Hash,
{
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        if let Some(lane) = state.lanes.get_mut(&self.site) {
            lane.admitted.remove(&self.key);
            lane.admit_ready();
        }
    }
}

// Gated on `helpers` because `dialog_common::test` (the cross-target
// async test macro) is only exported there; CI's test archives build the
// workspace with `--features integration-tests`, which implies it.
#[cfg(all(test, feature = "helpers"))]
mod tests {
    use std::future::Future;
    use std::mem;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Wake, Waker};

    use futures_util::future::{join, join_all, join3, join4};
    use tokio::sync::Semaphore;
    #[cfg(not(target_arch = "wasm32"))]
    use {
        std::panic::{AssertUnwindSafe, catch_unwind},
        std::time::Duration,
        tokio::time::{sleep, timeout},
    };

    use super::{PATIENCE, Priority, Scheduler, Tally, a_turn};
    use crate::ConditionalSend;

    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test_configure;
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A piece of work that records its first poll and completes once
    /// opened. Every test hand-polls with a noop waker, so a gate needs
    /// no waker of its own: the next poll re-checks it.
    #[derive(Clone, Default)]
    struct Gate {
        started: Arc<AtomicBool>,
        open: Arc<AtomicBool>,
    }

    impl Gate {
        fn started(&self) -> bool {
            self.started.load(Ordering::SeqCst)
        }

        fn open(&self) {
            self.open.store(true, Ordering::SeqCst);
        }

        fn work(&self, value: u8) -> impl Future<Output = u8> + ConditionalSend + 'static {
            let started = self.started.clone();
            let open = self.open.clone();
            std::future::poll_fn(move |_| {
                started.store(true, Ordering::SeqCst);
                if open.load(Ordering::SeqCst) {
                    Poll::Ready(value)
                } else {
                    Poll::Pending
                }
            })
        }
    }

    type Scheduled = Scheduler<&'static str, u8, u8>;

    fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        Pin::new(future).poll(&mut context)
    }

    /// A lane admits at most its window, first come first served among
    /// equals, and the next in line goes out the moment a slot frees.
    #[dialog_common::test]
    async fn it_admits_at_most_the_window_per_site() {
        let scheduler = Scheduled::new(2);
        let gates: Vec<Gate> = (0..5).map(|_| Gate::default()).collect();
        let mut all = Box::pin(join_all(gates.iter().enumerate().map(|(at, gate)| {
            scheduler.join("site", at as u8, Priority::Demand, move || {
                gate.work(at as u8)
            })
        })));

        assert!(poll_once(&mut all).is_pending());
        let started: Vec<bool> = gates.iter().map(Gate::started).collect();
        assert_eq!(started, [true, true, false, false, false]);
        assert_eq!(scheduler.admitted(&"site"), 2);
        assert_eq!(scheduler.waiting(&"site"), 3);

        gates[0].open();
        assert!(poll_once(&mut all).is_pending());
        let started: Vec<bool> = gates.iter().map(Gate::started).collect();
        assert_eq!(started, [true, true, true, false, false]);

        for gate in &gates {
            gate.open();
        }
        // Each poll lands the admitted work and admits the next.
        let mut polls = 0;
        let values = loop {
            if let Poll::Ready(values) = poll_once(&mut all) {
                break values;
            }
            polls += 1;
            assert!(polls < 10, "the lane drains in a few polls");
        };
        assert_eq!(values, [0, 1, 2, 3, 4]);
        assert_eq!(scheduler.admitted(&"site"), 0);
    }

    /// Priority decides who takes a freed slot, and arrival breaks ties:
    /// a Likely read queued after two Maybe reads goes before both.
    #[dialog_common::test]
    async fn it_admits_by_priority_then_arrival() {
        let scheduler = Scheduled::new(1);
        let (a, b, c, d) = (
            Gate::default(),
            Gate::default(),
            Gate::default(),
            Gate::default(),
        );
        let mut all = Box::pin(join4(
            scheduler.join("site", 1, Priority::Demand, || a.work(1)),
            scheduler.join("site", 2, Priority::Maybe, || b.work(2)),
            scheduler.join("site", 3, Priority::Likely, || c.work(3)),
            scheduler.join("site", 4, Priority::Maybe, || d.work(4)),
        ));

        assert!(poll_once(&mut all).is_pending());
        assert!(a.started() && !b.started() && !c.started() && !d.started());

        a.open();
        assert!(poll_once(&mut all).is_pending());
        assert!(
            c.started(),
            "the Likely read goes before the earlier Maybe reads"
        );
        assert!(!b.started() && !d.started());

        c.open();
        assert!(poll_once(&mut all).is_pending());
        assert!(
            b.started(),
            "among Maybe reads the earlier arrival goes first"
        );
        assert!(!d.started());

        b.open();
        assert!(poll_once(&mut all).is_pending());
        assert!(d.started());
    }

    /// Joining a waiting key at a higher priority moves it up: a demand
    /// read for a block a speculative walk already queued is not stuck
    /// behind the walk.
    #[dialog_common::test]
    async fn it_promotes_a_waiting_key_joined_at_a_higher_priority() {
        let scheduler = Scheduled::new(1);
        let (a, b, c) = (Gate::default(), Gate::default(), Gate::default());
        let mut all = Box::pin(join3(
            scheduler.join("site", 1, Priority::Demand, || a.work(1)),
            scheduler.join("site", 2, Priority::Maybe, || b.work(2)),
            scheduler.join("site", 3, Priority::Likely, || c.work(3)),
        ));
        assert!(poll_once(&mut all).is_pending());
        assert!(a.started() && !b.started() && !c.started());

        let mut demand = Box::pin(scheduler.join("site", 2, Priority::Demand, || b.work(2)));
        assert!(poll_once(&mut demand).is_pending());
        assert_eq!(
            scheduler.waiting(&"site"),
            2,
            "the demand joiner shares the queued read"
        );

        a.open();
        assert!(poll_once(&mut all).is_pending());
        assert!(b.started(), "the promoted read takes the slot");
        assert!(!c.started());

        b.open();
        assert_eq!(poll_once(&mut demand), Poll::Ready(2));
    }

    /// A waiter co-drives the admitted work in the order it was admitted,
    /// the same in every process: which read it polls first decides
    /// whether a read that lands frees its slot to the next waiting key
    /// in the same round or the next.
    #[dialog_common::test]
    async fn it_co_drives_admitted_work_in_admission_order() {
        let scheduler = Scheduled::new(16);
        let polled = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut holders: Vec<_> = (0..16u8)
            .map(|key| {
                let polled = polled.clone();
                Box::pin(scheduler.join("site", key, Priority::Demand, move || {
                    std::future::poll_fn(move |_| {
                        polled.lock().expect("unpoisoned").push(key);
                        Poll::<u8>::Pending
                    })
                }))
            })
            .collect();
        for holder in &mut holders {
            assert!(poll_once(holder).is_pending());
        }
        polled.lock().expect("unpoisoned").clear();

        let mut waiter = Box::pin(scheduler.join("site", 99, Priority::Demand, || {
            std::future::pending::<u8>()
        }));
        assert!(poll_once(&mut waiter).is_pending());
        assert_eq!(
            *polled.lock().expect("unpoisoned"),
            (0..16u8).collect::<Vec<_>>()
        );
    }

    /// A waiter drives the lane's admitted work: a holder whose own
    /// joiner was polled once and then parked is completed by the caller
    /// waiting behind it, which then takes the slot. This is the liveness
    /// rule that a notification-based design broke.
    #[dialog_common::test]
    async fn it_lets_a_waiter_drive_a_parked_holder() {
        let scheduler = Scheduled::new(1);
        let a = Gate::default();
        let mut parked = Box::pin(scheduler.join("site", 1, Priority::Demand, || a.work(1)));
        assert!(poll_once(&mut parked).is_pending());
        assert!(a.started());

        // The holder's own joiner is never polled again; its work opens
        // meanwhile, but only a poll can land it.
        a.open();
        let b = Gate::default();
        b.open();
        let mut waiter = Box::pin(scheduler.join("site", 2, Priority::Maybe, || b.work(2)));
        let mut polls = 0;
        let value = loop {
            if let Poll::Ready(value) = poll_once(&mut waiter) {
                break value;
            }
            polls += 1;
            assert!(polls < 4, "the waiter drives the parked holder through");
        };
        assert_eq!(value, 2);
        assert_eq!(scheduler.admitted(&"site"), 0);

        drop(parked);
    }

    /// A transport that carries `free` requests at once and gives a
    /// connection to them in the order they asked, as a browser does to the
    /// requests of one host. A request holds its connection until it is
    /// polled to its end.
    #[derive(Clone)]
    struct Connections(Arc<Semaphore>);

    impl Connections {
        fn request(self, value: u8) -> impl Future<Output = u8> + ConditionalSend + 'static {
            let connections = self.0;
            async move {
                let held = connections.acquire_owned().await;
                let mut sent = false;
                std::future::poll_fn(|context| {
                    if mem::replace(&mut sent, true) {
                        return Poll::Ready(());
                    }
                    context.waker().wake_by_ref();
                    Poll::Pending
                })
                .await;
                drop(held);
                value
            }
        }
    }

    /// A read that waits for a connection is answered, though requests that
    /// readers left hold them all and the window has room for every one: the
    /// program that stopped a merge for ever (#1383). The readers find their
    /// answers.
    #[dialog_common::test]
    async fn it_drives_the_requests_that_readers_left() {
        for free in [1, 2, 4, 6] {
            let scheduler = Scheduled::new(64);
            let connections = Connections(Arc::new(Semaphore::new(free)));
            let ask = |key: u8| {
                let connections = connections.clone();
                scheduler.join("site", key, Priority::Demand, move || {
                    connections.request(key)
                })
            };
            let mut away: Vec<_> = (0..16u8).map(|key| Box::pin(ask(key))).collect();
            for reader in &mut away {
                assert!(poll_once(reader).is_pending());
            }

            let waiting = join_all([ask(16), ask(17)]);
            assert_eq!(in_turns(waiting).await, Some(vec![16, 17]), "{free} free");
            assert_eq!(in_turns(join_all(away)).await, Some((0..16).collect()));
            assert_eq!(scheduler.admitted(&"site"), 0);
        }
    }

    /// Work that has ended is noted no more, though what held its waker
    /// wakes it late.
    #[dialog_common::test]
    async fn it_forgets_work_that_is_woken_after_it_ended() {
        let scheduler = Scheduled::new(64);
        let held = Arc::new(Mutex::new(None::<Waker>));
        let gate = Gate::default();
        let mut reader = Box::pin(scheduler.join("site", 1, Priority::Demand, || {
            let (held, work) = (held.clone(), gate.work(1));
            let mut work = Box::pin(work);
            std::future::poll_fn(move |context| {
                *held.lock().expect("unpoisoned") = Some(context.waker().clone());
                work.as_mut().poll(context)
            })
        }));
        assert!(poll_once(&mut reader).is_pending());
        let waker = held.lock().expect("unpoisoned").take().expect("polled");
        waker.wake_by_ref();
        assert_eq!(scheduler.stir.lock().woken.len(), 1);

        gate.open();
        assert_eq!(poll_once(&mut reader), Poll::Ready(1));
        waker.wake();
        assert!(scheduler.stir.lock().woken.is_empty());
    }

    /// Work that waits for its wakers, as a transport's does, and counts how
    /// often it is polled.
    #[derive(Clone, Default)]
    struct Answer(Arc<Mutex<Asked>>);

    #[derive(Default)]
    struct Asked {
        value: Option<Result<u8, u8>>,
        waker: Option<Waker>,
        polls: usize,
    }

    impl Answer {
        fn work(&self) -> impl Future<Output = Result<u8, u8>> + ConditionalSend + 'static {
            let asked = self.0.clone();
            std::future::poll_fn(move |context| {
                let mut asked = asked.lock().expect("unpoisoned");
                asked.polls += 1;
                if let Some(value) = asked.value {
                    return Poll::Ready(value);
                }
                asked.waker = Some(context.waker().clone());
                Poll::Pending
            })
        }

        fn come(&self, value: Result<u8, u8>) {
            let waker = {
                let mut asked = self.0.lock().expect("unpoisoned");
                asked.value = Some(value);
                asked.waker.take()
            };
            waker.expect("a request that was polled").wake();
        }

        fn wake(&self) {
            let waker = self.0.lock().expect("unpoisoned").waker.take();
            waker.expect("a request that was polled").wake();
        }

        fn polls(&self) -> usize {
            self.0.lock().expect("unpoisoned").polls
        }
    }

    type Answering = Scheduler<&'static str, usize, Result<u8, u8>>;

    /// Many readers of one slow block cost it a poll each for a wake, and a
    /// reader of another block none: nobody polls in circles, and the keeper
    /// leaves to the readers what they poll. All are answered.
    #[dialog_common::test]
    async fn it_polls_a_slow_block_no_more_than_its_readers_ask() {
        const READERS: usize = 1_000;
        let scheduler = Answering::new(64);
        let (slow, other) = (Answer::default(), Answer::default());
        let mut readers =
            Box::pin(join_all((0..READERS).map(|_| {
                scheduler.join("site", 1, Priority::Demand, || slow.work())
            })));
        let mut beside = Box::pin(scheduler.join("site", 2, Priority::Demand, || other.work()));
        assert_eq!(in_turns(&mut readers).await, None);
        assert_eq!(in_turns(&mut beside).await, None);

        for _ in 0..3 {
            let before = slow.polls();
            slow.wake();
            assert_eq!(in_turns(join(&mut beside, &mut readers)).await, None);
            let polls = slow.polls() - before;
            assert!(polls <= READERS, "{polls} polls for one wake");
        }
        slow.come(Ok(1));
        assert_eq!(in_turns(&mut readers).await, Some(vec![Ok(1); READERS]));
        assert_eq!(in_turns(&mut beside).await, None, "the other still waits");
        other.come(Ok(2));
        assert_eq!(in_turns(&mut beside).await, Some(Ok(2)));
    }

    /// What a wave of reads costs grows with the reads, not with their
    /// square, though every answer comes by itself while all the others
    /// wait: a request is polled for its own readers and for those that
    /// take a place at the site, and for nobody who merely waits.
    #[dialog_common::test]
    async fn it_polls_a_wave_of_reads_in_proportion() {
        for reads in [100, 1_000, 4_000] {
            let scheduler = Answering::new(64);
            let answers: Vec<Answer> = (0..reads).map(|_| Answer::default()).collect();
            let mut wave = Box::pin(join_all((answers.iter().enumerate()).map(
                |(key, answer)| scheduler.join("site", key, Priority::Demand, || answer.work()),
            )));
            assert_eq!(in_turns(&mut wave).await, None);
            for answer in &answers[..reads - 1] {
                answer.come(Ok(1));
                assert_eq!(polled_while_woken(&mut wave), None);
                a_turn().await;
            }
            answers[reads - 1].come(Ok(1));
            assert_eq!(in_turns(&mut wave).await, Some(vec![Ok(1); reads]));
            let polls: usize = answers.iter().map(Answer::polls).sum();
            assert!(polls <= 70 * reads, "{polls} polls for {reads} reads");
        }
    }

    /// Requests whose readers were dropped give their connections back, and
    /// whoever waits for one has it: nobody has to poll what is gone.
    #[dialog_common::test]
    async fn it_gives_on_the_connection_of_a_dropped_reader() {
        let scheduler = Scheduled::new(64);
        let connections = Connections(Arc::new(Semaphore::new(2)));
        let ask = |key: u8| {
            let connections = connections.clone();
            scheduler.join("site", key, Priority::Demand, move || {
                connections.request(key)
            })
        };
        let mut dropped: Vec<_> = (0..6u8).map(|key| Box::pin(ask(key))).collect();
        for reader in &mut dropped {
            assert!(poll_once(reader).is_pending());
        }
        let mut waiting = Box::pin(ask(6));
        assert!(poll_once(&mut waiting).is_pending());
        drop(dropped);
        assert_eq!(in_turns(&mut waiting).await, Some(6));
        assert_eq!(scheduler.admitted(&"site"), 0);
        assert!(scheduler.stir.lock().woken.is_empty());
    }

    /// A request that fails while its reader is away fails for that reader,
    /// when it comes back, and for nobody else. The failure is not kept: the
    /// next reader asks again.
    #[dialog_common::test]
    async fn it_leaves_a_failure_for_the_reader_that_asked() {
        let scheduler = Answering::new(64);
        let (failing, other) = (Answer::default(), Answer::default());
        let mut away = Box::pin(scheduler.join("site", 1, Priority::Demand, || failing.work()));
        assert!(poll_once(&mut away).is_pending());
        let mut waiting = Box::pin(scheduler.join("site", 2, Priority::Demand, || other.work()));
        assert_eq!(in_turns(&mut waiting).await, None);

        let before = failing.polls();
        failing.come(Err(7));
        assert_eq!(in_turns(&mut waiting).await, None);
        assert_eq!(failing.polls(), before + 1, "it was driven to its end");
        other.come(Ok(2));
        assert_eq!(in_turns(&mut waiting).await, Some(Ok(2)));

        assert_eq!(poll_once(&mut away), Poll::Ready(Err(7)));
        assert_eq!(failing.polls(), before + 1, "it was asked once");
        let again = Answer::default();
        let mut next = Box::pin(scheduler.join("site", 1, Priority::Demand, || again.work()));
        assert_eq!(in_turns(&mut next).await, None);
        again.come(Ok(1));
        assert_eq!(in_turns(&mut next).await, Some(Ok(1)));
    }

    /// Work that panics while its reader is away is left to that reader. The
    /// keeper goes on, and what else was left gives its connection to the read
    /// that waits.
    ///
    /// Native only: in a browser a panic ends the whole program.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_leaves_a_panic_to_the_reader_that_asked() {
        let scheduler = Scheduled::new(64);
        let connections = Connections(Arc::new(Semaphore::new(1)));
        let ask = |key: u8| {
            let connections = connections.clone();
            scheduler.join("site", key, Priority::Demand, move || {
                connections.request(key)
            })
        };
        let mut panics = Box::pin(scheduler.join("site", 1, Priority::Demand, || async {
            a_turn().await;
            panic!("as this test asks");
        }));
        let mut left = Box::pin(ask(2));
        assert!(poll_once(&mut panics).is_pending());
        assert!(poll_once(&mut left).is_pending());

        let answered = timeout(Duration::from_secs(5), ask(3)).await;
        assert_eq!(answered, Ok(3));
        assert!(scheduler.stir.lock().kept);
        assert_eq!(poll_once(&mut left), Poll::Ready(2));
        assert!(catch_unwind(AssertUnwindSafe(|| poll_once(&mut panics))).is_err());
    }

    /// Work that wakes itself and panics in one poll is polled once: it is not
    /// found woken again at every turn.
    ///
    /// Native only: in a browser a panic ends the whole program.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_polls_work_that_woke_itself_and_panicked_no_more() {
        let scheduler = Scheduled::new(64);
        let polls = Arc::new(AtomicUsize::new(0));
        let mut panics = Box::pin(scheduler.join("site", 1, Priority::Demand, || {
            let polls = polls.clone();
            async move {
                a_turn().await;
                std::future::poll_fn(|context| -> Poll<u8> {
                    polls.fetch_add(1, Ordering::SeqCst);
                    context.waker().wake_by_ref();
                    panic!("as this test asks")
                })
                .await
            }
        }));
        let gate = Gate::default();
        let mut other = Box::pin(scheduler.join("site", 2, Priority::Demand, || gate.work(2)));
        assert!(poll_once(&mut panics).is_pending());
        assert!(poll_once(&mut other).is_pending());
        assert!(scheduler.stir.lock().kept);

        for _ in 0..TURNS {
            a_turn().await;
        }
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(scheduler.stir.lock().woken.is_empty());
        gate.open();
        assert_eq!(poll_once(&mut other), Poll::Ready(2));
        assert!(catch_unwind(AssertUnwindSafe(|| poll_once(&mut panics))).is_err());
    }

    /// A transport that asks is told that nobody waits for a request, unless
    /// another waits for a place at the request's own site. A queue at another
    /// site says nothing of it.
    #[dialog_common::test]
    async fn it_says_of_each_site_whether_a_read_waits_there() {
        for (queue, is_for_another) in [("other", true), ("site", false)] {
            let scheduler = Answering::new(2);
            scheduler.set_window(&"other", 1);
            let answers: Vec<Answer> = (0..4).map(|_| Answer::default()).collect();
            let said = Arc::new(Mutex::new(Vec::new()));
            let mut left = Box::pin(scheduler.join("site", 0, Priority::Demand, || {
                let (said, mut work) = (said.clone(), Box::pin(answers[0].work()));
                std::future::poll_fn(move |context| {
                    let is_for_another = super::is_driven_for_another();
                    said.lock().expect("unpoisoned").push(is_for_another);
                    work.as_mut().poll(context)
                })
            }));
            assert!(poll_once(&mut left).is_pending());
            let mut queued: Vec<_> = (1..4)
                .map(|key| {
                    let answer = &answers[key];
                    Box::pin(scheduler.join(queue, key, Priority::Demand, || answer.work()))
                })
                .collect();
            for reader in &mut queued {
                assert!(poll_once(reader).is_pending());
            }
            assert!(scheduler.waiting(&queue) > 0);

            said.lock().expect("unpoisoned").clear();
            answers[0].wake();
            for _ in 0..TURNS {
                a_turn().await;
            }
            assert_eq!(*said.lock().expect("unpoisoned"), [is_for_another]);
        }
    }

    /// No keeper is started for a read that is alone, one is for the second,
    /// and it ends with its scheduler.
    #[dialog_common::test]
    async fn it_keeps_one_keeper_while_the_scheduler_lives() {
        let scheduler = Answering::new(64);
        let stir = scheduler.stir.clone();
        let (one, two) = (Answer::default(), Answer::default());
        let mut reader = Box::pin(scheduler.join("site", 1, Priority::Demand, || one.work()));
        assert_eq!(in_turns(&mut reader).await, None);
        assert!(!stir.lock().kept, "nobody waits behind it");

        let mut other = Box::pin(scheduler.join("site", 2, Priority::Demand, || two.work()));
        assert_eq!(in_turns(&mut other).await, None);
        assert!(stir.lock().kept);

        drop((reader, other));
        assert_eq!(stir.lock().under_way, 0);
        // What asked for them holds their wakers.
        drop((one, two));
        drop(scheduler);
        for _ in 0..TURNS {
            a_turn().await;
        }
        assert!(!stir.lock().kept, "it ended");
        assert_eq!(Arc::strong_count(&stir), 1, "and holds nothing");
    }

    /// A reader that takes a few turns to go through what a wave brought gives
    /// up what it had asked for ahead before the keeper sends it. What nobody
    /// gives up is sent.
    #[dialog_common::test]
    async fn it_sends_nothing_a_busy_reader_is_about_to_give_up() {
        for is_given_up in [true, false] {
            let scheduler = Answering::new(2);
            let sent = Arc::new(AtomicBool::new(false));
            let (one, two, three) = (Answer::default(), Answer::default(), Answer::default());
            let mut reader = Box::pin(scheduler.join("site", 1, Priority::Demand, || one.work()));
            let mut other = Box::pin(scheduler.join("site", 2, Priority::Demand, || two.work()));
            assert_eq!(in_turns(&mut reader).await, None);
            assert_eq!(in_turns(&mut other).await, None);
            let mut ahead = Box::pin(scheduler.join("site", 3, Priority::Likely, || {
                let (work, sent) = (three.work(), sent.clone());
                async move {
                    sent.store(true, Ordering::Relaxed);
                    work.await
                }
            }));
            assert!(poll_once(&mut ahead).is_pending());

            // Its answer frees the slot the read ahead waits for.
            one.come(Ok(1));
            assert!(poll_once(&mut reader).is_ready());
            for _ in 0..8 {
                a_turn().await;
            }
            assert!(!sent.load(Ordering::Relaxed), "the reader is still busy");
            if is_given_up {
                drop(ahead);
            }
            for _ in 0..2 * PATIENCE {
                a_turn().await;
            }
            assert_eq!(sent.load(Ordering::Relaxed), !is_given_up);
        }
    }

    /// A read that asked for a block first and is dropped, as one read ahead
    /// for nothing is, leaves no other reader of it waiting or without its
    /// answer, whether it was the last to ask how far the request is or not.
    #[dialog_common::test]
    async fn it_answers_a_reader_beside_one_that_left() {
        for left_polled_last in [false, true] {
            let scheduler = Answering::new(64);
            let one = Answer::default();
            let mut left = Box::pin(scheduler.join("site", 1, Priority::Demand, || one.work()));
            assert!(poll_once(&mut left).is_pending());
            let mut reader =
                Box::pin(scheduler.join("site", 1, Priority::Demand, || async { Ok(2) }));
            let comes = async {
                if left_polled_last {
                    assert!(poll_once(&mut left).is_pending());
                }
                drop(left);
                one.come(Ok(1));
            };
            // The reader is polled again only if it is woken.
            let (answered, ()) = futures_util::future::join(&mut reader, comes).await;
            assert_eq!(answered, Ok(1));
        }
    }

    /// The keeper keeps no request alive: one whose every reader is dropped
    /// ends there and then, woken or not, with the keeper waiting.
    #[dialog_common::test]
    async fn it_cancels_a_request_nobody_wants_any_more() {
        for is_woken in [false, true] {
            let scheduler = Answering::new(64);
            let held = Arc::new(());
            let (one, two) = (Answer::default(), Answer::default());
            let mut readers: Vec<_> = (0..2)
                .map(|_| {
                    let (work, held) = (one.work(), held.clone());
                    Box::pin(scheduler.join("site", 1, Priority::Demand, || async move {
                        let answered = work.await;
                        drop(held);
                        answered
                    }))
                })
                .collect();
            for reader in &mut readers {
                assert!(poll_once(reader).is_pending());
            }
            let mut other = Box::pin(scheduler.join("site", 2, Priority::Demand, || two.work()));
            assert_eq!(in_turns(&mut other).await, None);
            assert!(scheduler.stir.lock().kept);
            if is_woken {
                one.come(Ok(1));
            }

            readers.pop();
            assert_eq!(Arc::strong_count(&held), 2, "one reader still wants it");
            readers.pop();
            assert_eq!(Arc::strong_count(&held), 1, "it is cancelled");
            assert_eq!(scheduler.admitted(&"site"), 1);
            two.come(Ok(2));
            assert_eq!(in_turns(&mut other).await, Some(Ok(2)));
        }
    }

    /// A keeper lost with its runtime keeps nothing alive, and the next
    /// runtime that waits gets one of its own.
    ///
    /// Native only: a browser has one event loop, which ends with the page.
    /// `it_keeps_one_keeper_while_the_scheduler_lives` covers the keeper's
    /// end there.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_starts_another_keeper_when_a_runtime_is_shut_down() {
        let scheduler = Answering::new(64);
        let (left, answer) = (Answer::default(), Answer::default());
        let mut away = Box::pin(scheduler.join("site", 1, Priority::Demand, || left.work()));
        let mut reader = Box::pin(scheduler.join("site", 2, Priority::Demand, || answer.work()));
        let runtime = || tokio::runtime::Builder::new_current_thread().build();

        let first = runtime().expect("a runtime");
        first.block_on(async {
            assert!(poll_once(&mut away).is_pending());
            assert_eq!(in_turns(&mut reader).await, None);
        });
        assert!(scheduler.stir.lock().kept);
        drop(first);
        assert!(!scheduler.stir.lock().kept);
        assert_eq!(Arc::weak_count(&scheduler.state), 0, "nothing is held");

        let second = runtime().expect("a runtime");
        second.block_on(async {
            assert_eq!(in_turns(&mut reader).await, None);
            assert!(scheduler.stir.lock().kept);
            let before = left.polls();
            left.come(Ok(1));
            assert_eq!(in_turns(&mut reader).await, None);
            assert_eq!(left.polls(), before + 1, "the new one drives it");
        });
    }

    /// A read that waits on one runtime is answered, though the keeper was on
    /// another that ends meanwhile, and nothing but the keeper would go on with
    /// the request that holds the connection.
    ///
    /// Native only: a browser has one event loop, which ends with the page.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_wakes_a_reader_when_the_runtime_of_the_keeper_ends() {
        let scheduler = Scheduled::new(64);
        let connections = Connections(Arc::new(Semaphore::new(1)));
        let ask = |key: u8| {
            let connections = connections.clone();
            scheduler.join("site", key, Priority::Demand, move || {
                connections.request(key)
            })
        };
        let gates = [Gate::default(), Gate::default()];
        let mut others: Vec<_> = (gates.iter().zip(1u8..))
            .map(|(gate, key)| {
                Box::pin(scheduler.join("other", key, Priority::Demand, move || gate.work(key)))
            })
            .collect();
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
        };
        let first = runtime().expect("a runtime");
        first.block_on(async {
            for other in &mut others {
                assert!(poll_once(other).is_pending());
            }
        });
        assert!(scheduler.stir.lock().kept);

        let second = runtime().expect("a runtime");
        second.block_on(async {
            let mut left = Box::pin(ask(3));
            assert!(poll_once(&mut left).is_pending());
            let ends = async {
                sleep(Duration::from_millis(20)).await;
                first.shutdown_background();
            };
            let (answered, ()) = join(timeout(Duration::from_secs(5), ask(4)), ends).await;
            assert_eq!(answered, Ok(4));
        });
    }

    /// Where another executor than tokio drives the readers, there is no
    /// keeper and no panic: reads answer as their joiners poll them.
    ///
    /// Native only: in a browser there is always an event loop to start the
    /// keeper on, and wasm without one starts none (`Scheduler::keep`).
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_answers_without_a_runtime() {
        let scheduler = Answering::new(1);
        let answers: Vec<Answer> = (0..3).map(|_| Answer::default()).collect();
        let mut reads = Box::pin(join_all((answers.iter().enumerate()).map(
            |(key, answer)| scheduler.join("site", key, Priority::Demand, || answer.work()),
        )));
        let mut values = polled_while_woken(&mut reads);
        for answer in &answers {
            assert_eq!(values, None);
            answer.come(Ok(1));
            values = polled_while_woken(&mut reads);
        }
        assert_eq!(values, Some(vec![Ok(1); 3]));
        assert!(!scheduler.stir.lock().kept);
    }

    /// However many requests are woken at once, the keeper polls them
    /// one after another and never one inside another: the stack holds as much
    /// for ten thousand as for one, whether the window has room for them or
    /// they wait for a place.
    #[dialog_common::test]
    async fn it_drives_ten_thousand_requests_in_the_stack_of_one() {
        const REQUESTS: usize = 10_000;
        for window in [1, 64, REQUESTS + 1] {
            let scheduler = Answering::new(window);
            let depth = Arc::new(AtomicUsize::new(0));
            let deepest = Arc::new(AtomicUsize::new(0));
            let answers: Vec<Answer> = (0..REQUESTS).map(|_| Answer::default()).collect();
            let mut away: Vec<_> = (answers.iter().enumerate())
                .map(|(key, answer)| {
                    let (depth, deepest) = (depth.clone(), deepest.clone());
                    Box::pin(scheduler.join("site", key, Priority::Demand, move || {
                        let mut work = Box::pin(answer.work());
                        std::future::poll_fn(move |context| {
                            let now = depth.fetch_add(1, Ordering::SeqCst) + 1;
                            deepest.fetch_max(now, Ordering::SeqCst);
                            let polled = work.as_mut().poll(context);
                            depth.fetch_sub(1, Ordering::SeqCst);
                            polled
                        })
                    }))
                })
                .collect();
            for reader in away.iter_mut().take(window.min(REQUESTS)) {
                assert!(poll_once(reader).is_pending());
            }
            let last = Answer::default();
            let mut waiting =
                Box::pin(scheduler.join("site", REQUESTS, Priority::Demand, || last.work()));
            assert_eq!(in_turns(&mut waiting).await, None);

            for answer in answers.iter().take(window) {
                answer.come(Ok(1));
            }
            assert_eq!(in_turns(&mut waiting).await, None);
            assert_eq!(scheduler.admitted(&"site"), 1, "window {window}");
            last.come(Ok(2));
            assert_eq!(in_turns(&mut waiting).await, Some(Ok(2)), "window {window}");
            assert_eq!(deepest.load(Ordering::SeqCst), 1, "window {window}");
        }
    }

    /// How many turns are given to work before it counts as stopped.
    const TURNS: usize = 32 * PATIENCE;

    /// What `future` answers within [`TURNS`], polled as often as it is
    /// woken, with every other task run in between.
    async fn in_turns<F: Future + Unpin>(mut future: F) -> Option<F::Output> {
        for _ in 0..TURNS {
            if let Some(answer) = polled_while_woken(&mut future) {
                return Some(answer);
            }
            a_turn().await;
        }
        None
    }

    /// What `future` answers, polled as often as it is woken; `None` where
    /// it waits and nothing wakes it, which is for ever.
    fn polled_while_woken<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
        struct Woken(AtomicBool);
        impl Wake for Woken {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let woken = Arc::new(Woken(AtomicBool::new(true)));
        let waker = Waker::from(woken.clone());
        while woken.0.swap(false, Ordering::SeqCst) {
            if let Poll::Ready(value) =
                Pin::new(&mut *future).poll(&mut Context::from_waker(&waker))
            {
                return Some(value);
            }
        }
        None
    }

    /// A waiter dropped before admission leaves the queue: the slot its
    /// turn would have taken goes to the next in line.
    #[dialog_common::test]
    async fn it_frees_a_dropped_waiters_place() {
        let scheduler = Scheduled::new(1);
        let (a, b, c) = (Gate::default(), Gate::default(), Gate::default());
        let mut holder = Box::pin(scheduler.join("site", 1, Priority::Demand, || a.work(1)));
        let mut dropped = Box::pin(scheduler.join("site", 2, Priority::Likely, || b.work(2)));
        let mut next = Box::pin(scheduler.join("site", 3, Priority::Maybe, || c.work(3)));
        assert!(poll_once(&mut holder).is_pending());
        assert!(poll_once(&mut dropped).is_pending());
        assert!(poll_once(&mut next).is_pending());
        assert_eq!(scheduler.waiting(&"site"), 2);

        drop(dropped);
        assert_eq!(scheduler.waiting(&"site"), 1);

        a.open();
        assert_eq!(poll_once(&mut holder), Poll::Ready(1));
        assert!(poll_once(&mut next).is_pending());
        assert!(
            c.started(),
            "the Maybe read is admitted, not the dropped Likely one"
        );
        assert!(!b.started());
    }

    /// Abandoning admitted work (every joiner dropped) frees its slot: a
    /// holder that nobody awaits any more cannot keep the lane full.
    #[dialog_common::test]
    async fn it_frees_the_slot_of_abandoned_work() {
        let scheduler = Scheduled::new(1);
        let (a, b) = (Gate::default(), Gate::default());
        let mut abandoned = Box::pin(scheduler.join("site", 1, Priority::Demand, || a.work(1)));
        assert!(poll_once(&mut abandoned).is_pending());
        assert_eq!(scheduler.admitted(&"site"), 1);

        drop(abandoned);
        assert_eq!(scheduler.admitted(&"site"), 0);

        b.open();
        let mut next = Box::pin(scheduler.join("site", 2, Priority::Maybe, || b.work(2)));
        assert_eq!(poll_once(&mut next), Poll::Ready(2));
    }

    /// A slot granted to a key while nothing polled it is given back if
    /// that key's work is dropped before it is polled again.
    #[dialog_common::test]
    async fn it_gives_back_a_slot_granted_to_dropped_work() {
        let scheduler = Scheduled::new(1);
        let (a, b, c) = (Gate::default(), Gate::default(), Gate::default());
        let mut holder = Box::pin(scheduler.join("site", 1, Priority::Demand, || a.work(1)));
        let mut granted = Box::pin(scheduler.join("site", 2, Priority::Likely, || b.work(2)));
        let mut next = Box::pin(scheduler.join("site", 3, Priority::Maybe, || c.work(3)));
        assert!(poll_once(&mut holder).is_pending());
        assert!(poll_once(&mut granted).is_pending());
        assert!(poll_once(&mut next).is_pending());

        // The holder lands; the slot passes to key 2, which nobody polls.
        a.open();
        assert_eq!(poll_once(&mut holder), Poll::Ready(1));
        assert_eq!(scheduler.admitted(&"site"), 1);
        assert!(!b.started());

        drop(granted);
        assert_eq!(
            scheduler.admitted(&"site"),
            1,
            "the slot passed on to key 3"
        );
        assert!(poll_once(&mut next).is_pending());
        assert!(c.started());
    }

    /// Lanes are per site: a full lane on one site does not hold a read
    /// on another.
    #[dialog_common::test]
    async fn it_keeps_a_window_per_site() {
        let scheduler = Scheduled::new(1);
        let (a, b, c) = (Gate::default(), Gate::default(), Gate::default());
        let mut all = Box::pin(join3(
            scheduler.join("one", 1, Priority::Demand, || a.work(1)),
            scheduler.join("one", 2, Priority::Demand, || b.work(2)),
            scheduler.join("two", 3, Priority::Demand, || c.work(3)),
        ));
        assert!(poll_once(&mut all).is_pending());
        assert!(a.started() && !b.started() && c.started());
    }

    /// Widening a lane lets waiting reads through at once.
    #[dialog_common::test]
    async fn it_admits_waiting_reads_when_the_window_widens() {
        let scheduler = Scheduled::new(1);
        let gates: Vec<Gate> = (0..3).map(|_| Gate::default()).collect();
        let mut all = Box::pin(join_all(gates.iter().enumerate().map(|(at, gate)| {
            scheduler.join("site", at as u8, Priority::Demand, move || {
                gate.work(at as u8)
            })
        })));
        assert!(poll_once(&mut all).is_pending());
        assert_eq!(gates.iter().filter(|gate| gate.started()).count(), 1);

        scheduler.set_window(&"site", 3);
        assert_eq!(scheduler.window(&"site"), 3);
        assert!(poll_once(&mut all).is_pending());
        assert_eq!(gates.iter().filter(|gate| gate.started()).count(), 3);
    }

    /// Concurrent joins of one key run the work once and share its value,
    /// and the lane tallies every join by priority.
    #[dialog_common::test]
    async fn it_shares_one_computation_per_key_and_tallies_joins() {
        let scheduler = Scheduled::new(4);
        let runs = Arc::new(AtomicUsize::new(0));
        let gate = Gate::default();
        let make = || {
            let runs = runs.clone();
            let work = gate.work(7);
            move || async move {
                runs.fetch_add(1, Ordering::SeqCst);
                work.await
            }
        };
        let mut all = Box::pin(join3(
            scheduler.join("site", 1, Priority::Demand, make()),
            scheduler.join("site", 1, Priority::Likely, make()),
            scheduler.join("site", 1, Priority::Maybe, make()),
        ));
        // Every joiner is in before the work can land.
        assert!(poll_once(&mut all).is_pending());
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "one computation for three joiners"
        );

        gate.open();
        let mut polls = 0;
        let values = loop {
            if let Poll::Ready(values) = poll_once(&mut all) {
                break values;
            }
            polls += 1;
            assert!(polls < 4, "the shared work lands for every joiner");
        };
        assert_eq!(values, (7, 7, 7));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(
            scheduler.tally(&"site"),
            Tally {
                demand: 1,
                likely: 1,
                maybe: 1
            }
        );

        let again = scheduler.join("site", 1, Priority::Demand, make()).await;
        assert_eq!(again, 7);
        assert_eq!(runs.load(Ordering::SeqCst), 2, "nothing was cached");
        assert_eq!(scheduler.admitted(&"site"), 0);
    }
}
