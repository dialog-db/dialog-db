//! Counting round trips by what waits for what, not by what chance put one
//! after the other.

use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::mem::take;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

use dialog_common::Blake3Hash;
use dialog_common::time::{Duration, sleep};
use futures_util::future::{Either, select};
use parking_lot::Mutex;
use tokio::sync::oneshot;

/// How long the program is left to run between two looks at whether it
/// still does, and how many looks in a row must find it still: it was not
/// woken, and no effect of its began or ended.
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

/// Wakes whoever polls the program, and notes that it was woken: it goes on,
/// and may ask for more. A long computation that lets others run in between
/// begins no effect for as long as it takes, and is seen by this alone.
struct Woken {
    noted: Arc<AtomicBool>,
    reader: Waker,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.noted.store(true, Ordering::SeqCst);
        self.reader.wake_by_ref();
    }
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
    async fn settle<W: Future + Unpin>(&self, work: &mut W) -> Option<W::Output> {
        let mut still = 0;
        let mut enough = STILL;
        let mut last = self.0.lock().moves;
        let woken = Arc::new(AtomicBool::new(false));
        while still < enough {
            let program = poll_fn(|context| {
                let waker = Waker::from(Arc::new(Woken {
                    noted: woken.clone(),
                    reader: context.waker().clone(),
                }));
                pin!(&mut *work).poll(&mut Context::from_waker(&waker))
            });
            if let Either::Left((done, _)) = select(program, pin!(sleep(LOOK))).await {
                return Some(done);
            }
            let state = self.0.lock();
            enough = match state.running {
                0 => STILL,
                _ => STILL_RUNNING,
            };
            let moved = woken.swap(false, Ordering::SeqCst) || state.moves != last;
            match !moved && (state.running == 0 || !state.held.is_empty()) {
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
                assert!(!held.is_empty(), "it waits, and for no remote read");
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
}
