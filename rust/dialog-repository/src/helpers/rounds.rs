//! Counting round trips by what waits for what, not by what chance put one
//! after the other.

use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::mem::take;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

use dialog_common::Blake3Hash;
use dialog_common::time::{Duration, sleep};
use futures_util::future::{Either, select};
use parking_lot::Mutex;
use tokio::sync::oneshot;

/// How long the program is left to run between two looks at whether it
/// still does, and how many looks in a row must find it still.
const LOOK: Duration = Duration::from_millis(2);
const STILL: usize = 3;

/// The same while an effect still runs. One the program began and does not
/// poll, since it waits for a read held here, never ends by itself: a remote
/// would answer that read, so the program is taken to wait for it.
const STILL_RUNNING: usize = 100;

/// Holds each remote block read until the program can go no further, then
/// answers all it holds: one round trip. See
/// [`Counting::rounds`](super::Counting::rounds).
#[derive(Debug, Default)]
pub(super) struct Gate(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    /// Whether reads are held at all.
    on: bool,
    /// Moves with every effect begun or ended.
    moves: u64,
    /// How many effects run now, those held left out.
    running: usize,
    held: Vec<(Blake3Hash, oneshot::Sender<()>)>,
    /// The blocks answered already. One asked for again joins that answer.
    answered: HashSet<Blake3Hash>,
}

/// An effect that runs, until it is dropped, answered or not.
pub(super) struct Running<'a>(&'a Gate);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        let mut state = self.0.0.lock();
        state.moves += 1;
        state.running -= 1;
    }
}

/// Wakes the program, and notes that it asked to go on.
struct Woken {
    asked: Arc<AtomicBool>,
    program: Waker,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.asked.store(true, Ordering::SeqCst);
        self.program.wake_by_ref();
    }
}

impl Gate {
    /// Begin an effect: at once, or once its round is answered where it is
    /// the remote read of a block, `fetched`.
    pub(super) async fn begin(&self, fetched: Option<Blake3Hash>) -> Running<'_> {
        let held = fetched.and_then(|block| {
            let mut state = self.0.lock();
            if !state.on || state.answered.contains(&block) {
                return None;
            }
            let (sender, answer) = oneshot::channel();
            state.moves += 1;
            state.held.push((block, sender));
            Some(answer)
        });
        if let Some(answer) = held {
            // A gate that closes answers what it held by dropping it.
            let _ = answer.await;
        }
        let mut state = self.0.lock();
        state.moves += 1;
        state.running += 1;
        Running(self)
    }

    /// Poll `work` until it is done, or waits for nothing but what is held.
    /// One that asks to be polled again, as a join of many reads does after
    /// some of them, goes on, however long each poll takes.
    async fn settle<W: Future + Unpin>(&self, work: &mut W) -> Option<W::Output> {
        let mut still = 0;
        let mut enough = STILL;
        let mut last = self.0.lock().moves;
        let asked = Arc::new(AtomicBool::new(false));
        while still < enough {
            let program = poll_fn(|cx| {
                let waker = Waker::from(Arc::new(Woken {
                    asked: asked.clone(),
                    program: cx.waker().clone(),
                }));
                Pin::new(&mut *work).poll(&mut Context::from_waker(&waker))
            });
            if let Either::Left((done, _)) = select(program, pin!(sleep(LOOK))).await {
                return Some(done);
            }
            let state = self.0.lock();
            enough = match state.running {
                0 => STILL,
                _ => STILL_RUNNING,
            };
            let goes_on = asked.swap(false, Ordering::SeqCst) || state.moves != last;
            match !goes_on && (state.running == 0 || !state.held.is_empty()) {
                true => still += 1,
                false => still = 0,
            }
            last = state.moves;
        }
        None
    }

    /// See [`Counting::rounds`](super::Counting::rounds).
    pub(super) async fn rounds<T>(
        &self,
        order: Order,
        work: impl Future<Output = T>,
    ) -> (T, Vec<usize>) {
        let mut work = pin!(work);
        let mut rounds = Vec::new();
        self.0.lock().on = true;
        let done = 'work: loop {
            if let Some(done) = self.settle(&mut work).await {
                break done;
            }
            let mut held = {
                let mut state = self.0.lock();
                let mut held = take(&mut state.held);
                held.retain(|(_, answer)| !answer.is_closed());
                assert!(
                    !held.is_empty(),
                    "nothing is left to answer, and the program neither ends nor goes on: it \
                     waits for a timer, or for an effect the counter does not see"
                );
                let blocks: HashSet<_> = held.iter().map(|(block, _)| block.clone()).collect();
                rounds.push(blocks.len());
                state.answered.extend(blocks);
                held
            };
            if matches!(order, Order::LastFirst | Order::LastFirstAlone) {
                held.reverse();
            }
            for (_, answer) in held {
                let _ = answer.send(());
                if matches!(order, Order::Alone | Order::LastFirstAlone)
                    && let Some(done) = self.settle(&mut work).await
                {
                    break 'work done;
                }
            }
        };
        let mut state = self.0.lock();
        state.on = false;
        state.held.clear();
        state.answered.clear();
        (done, rounds)
    }
}

/// In what order the reads of one round are answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    /// Together, as they were asked.
    Together,
    /// Together, the last one asked first.
    LastFirst,
    /// One at a time, the program running between them.
    Alone,
    /// One at a time, the last one asked first.
    LastFirstAlone,
}

impl Order {
    /// Every order there is.
    pub const ALL: [Order; 4] = [
        Order::Together,
        Order::LastFirst,
        Order::Alone,
        Order::LastFirstAlone,
    ];
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::future::join;
    use futures_util::poll;

    /// A program that computes for long between two reads, and lets others
    /// run as it does, is not taken to wait: what it then asks for is of the
    /// round that is open.
    #[dialog_common::test]
    async fn it_waits_for_a_program_that_computes() {
        let gate = Gate::default();
        let fetch = async |block: &[u8]| {
            drop(gate.begin(Some(Blake3Hash::hash(block))).await);
        };
        let computes = async {
            for _ in 0..STILL * 10 {
                sleep(LOOK / 2).await;
            }
            fetch(b"after it").await;
        };
        let work = async {
            join(fetch(b"at once"), computes).await;
            fetch(b"by what they answered").await;
        };
        let ((), rounds) = gate.rounds(Order::Together, work).await;
        assert_eq!(rounds, [2, 1]);
    }

    /// It ends where nothing is read, however long that takes.
    #[dialog_common::test]
    async fn it_counts_no_round_of_a_program_that_reads_nothing() {
        let gate = Gate::default();
        let computes = async {
            for _ in 0..STILL * 10 {
                sleep(LOOK / 2).await;
            }
        };
        let ((), rounds) = gate.rounds(Order::Together, computes).await;
        assert!(rounds.is_empty(), "{rounds:?}");
    }

    /// Work beside a fetch may read the local store first, for longer than
    /// a program that waits is looked at. What it fetches then is of the
    /// same round.
    #[dialog_common::test]
    async fn it_waits_for_a_local_read_before_it_ends_a_round() {
        let gate = Gate::default();
        let slow = async {
            let read = gate.begin(None).await;
            sleep(LOOK * 10).await;
            drop(read);
            drop(gate.begin(Some(Blake3Hash::hash(b"after the read"))).await);
        };
        let at_once = async { drop(gate.begin(Some(Blake3Hash::hash(b"at once"))).await) };
        let (_, rounds) = gate.rounds(Order::Together, join(at_once, slow)).await;
        assert_eq!(rounds, [2]);
    }

    /// A read nobody waits for any more does not hold the round open.
    #[dialog_common::test]
    async fn it_ends_a_round_beside_a_read_that_was_dropped() {
        let gate = Gate::default();
        let work = async {
            let block = Blake3Hash::hash(b"dropped");
            let mut read = Box::pin(gate.begin(Some(block)));
            assert!(poll!(&mut read).is_pending(), "it is held");
            drop(read);
            drop(gate.begin(None).await);
            drop(gate.begin(Some(Blake3Hash::hash(b"block"))).await);
        };
        let ((), rounds) = gate.rounds(Order::Together, work).await;
        assert_eq!(rounds, [1]);
    }

    /// A read that is answered, and that its reader has not come back to,
    /// does not hold the round open: the reader may wait for the round.
    #[dialog_common::test]
    async fn it_ends_a_round_beside_a_read_its_reader_left() {
        let gate = Gate::default();
        let work = async {
            let left = gate.begin(None).await;
            drop(gate.begin(Some(Blake3Hash::hash(b"block"))).await);
            drop(left);
        };
        let ((), rounds) = gate.rounds(Order::Together, work).await;
        assert_eq!(rounds, [1]);
    }
}
