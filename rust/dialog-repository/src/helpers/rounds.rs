//! Counting round trips by what waits for what, not by what chance put one
//! after the other.

use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::mem::take;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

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

/// The same while a read of the round is being made. It ends by itself,
/// however slow the store is, unless its reader left it once it had begun.
/// Nothing tells the two apart but time.
const STILL_MADE: usize = 2000;

/// The same while nothing is held and no effect runs. Then no answer can
/// come too early, so to look for longer costs a sound program nothing. A
/// browser checks a signature beside the program, and the gate does not see
/// it: given up on after [`STILL`] looks, such a program failed its test.
const STILL_ALONE: usize = 2000;

/// Holds each remote block read until the program can go no further, then
/// makes all it holds and gives their answers: one round trip. See
/// [`Counting::rounds`](super::Counting::rounds).
///
/// The answers are given once each of the round is here. Given as they come,
/// the store decides what a program finds answered when it looks. One that
/// asks two things, and leaves the second unread while it goes on from the
/// first, then reads on from both or from one, and takes a trip more or not
/// from run to run (#2032).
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
    held: Vec<Held>,
    /// The blocks answered already. One asked for again joins that answer.
    answered: HashSet<Blake3Hash>,
    /// How many blocks each round answered until now.
    rounds: Vec<usize>,
}

/// A read of a block that waits for its round.
#[derive(Debug)]
struct Held {
    block: Blake3Hash,
    /// Lets the read be made. None once it was let.
    make: Option<oneshot::Sender<()>>,
    /// Lets its reader have the answer.
    give: oneshot::Sender<()>,
    /// Whether the read began once it was let. One whose reader has not come
    /// back to it does not.
    began: Arc<AtomicBool>,
    /// Whether the answer is here.
    here: Arc<AtomicBool>,
}

impl Held {
    /// Whether nothing of the read is left to wait for: its answer is here,
    /// or its reader dropped it.
    fn settled(&self) -> bool {
        self.here.load(Ordering::SeqCst) || self.give.is_closed()
    }

    /// Whether the read is under way.
    fn is_made(&self) -> bool {
        self.began.load(Ordering::SeqCst) && !self.settled()
    }
}

/// An effect that runs, until it is dropped, answered or not.
pub(super) struct Running<'a> {
    gate: &'a Gate,
    /// Of the read of a block, how its answer waits for those of its round.
    answer: Option<(Arc<AtomicBool>, oneshot::Receiver<()>)>,
    ended: bool,
}

impl Running<'_> {
    fn end(&mut self) {
        if !self.ended {
            self.ended = true;
            let mut state = self.gate.0.lock();
            state.moves += 1;
            state.running -= 1;
        }
    }

    /// End the effect, whose answer is here, and wait until its reader may
    /// have it.
    pub(super) async fn answered(mut self) {
        self.end();
        if let Some((here, given)) = self.answer.take() {
            here.store(true, Ordering::SeqCst);
            // A gate that closes gives what it held by dropping it.
            let _ = given.await;
        }
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.end();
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
            let ((make, made), (give, given)) = (oneshot::channel(), oneshot::channel());
            let (began, here) = (Arc::default(), Arc::default());
            state.moves += 1;
            state.held.push(Held {
                block,
                make: Some(make),
                give,
                began: Arc::clone(&began),
                here: Arc::clone(&here),
            });
            Some((made, began, (here, given)))
        });
        let mut answer = None;
        if let Some((made, began, given)) = held {
            // A gate that closes lets go of what it held by dropping it.
            let _ = made.await;
            began.store(true, Ordering::SeqCst);
            answer = Some(given);
        }
        let mut state = self.0.lock();
        state.moves += 1;
        state.running += 1;
        Running {
            gate: self,
            answer,
            ended: false,
        }
    }

    /// Poll `work` until it is done, or waits for nothing but what is held.
    /// One that asks to be polled again, as a join of many reads does after
    /// some of them, goes on, however long each poll takes. It is polled no
    /// further once `round`, where there is one, is all here. `waiting` says
    /// that reads asked for before are still to be let, which it may wait for
    /// as for one that is held.
    async fn settle<W: Future + Unpin>(
        &self,
        work: &mut W,
        round: Option<&[Held]>,
        waiting: bool,
    ) -> Option<W::Output> {
        let zz_at = std::time::Instant::now();
        let zz_begun = self.0.lock().running;
        let (mut zz_looks, mut zz_polls, mut zz_woken, mut zz_moved, mut zz_in) =
            (0u32, 0u32, 0u32, 0u32, std::time::Duration::ZERO);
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
                let zz_poll = std::time::Instant::now();
                let zz_out = Pin::new(&mut *work).poll(&mut Context::from_waker(&waker));
                zz_in += zz_poll.elapsed();
                zz_polls += 1;
                match zz_out {
                    Poll::Ready(done) => Poll::Ready(Some(done)),
                    Poll::Pending if round.is_some_and(|all| all.iter().all(Held::settled)) => {
                        Poll::Ready(None)
                    }
                    Poll::Pending => Poll::Pending,
                }
            });
            if let Either::Left((done, _)) = select(program, pin!(sleep(LOOK))).await {
                if zz_at.elapsed().as_millis() > 500 {
                    println!(
                        "ZZSLOW done {} {:.1}s looks {zz_looks} polls {zz_polls} polling {:.1}s woken {zz_woken} moved {zz_moved} enough {enough} round {:?} waiting {waiting}",
                        done.is_some(),
                        zz_at.elapsed().as_secs_f32(),
                        zz_in.as_secs_f32(),
                        round.map(|r| r.len())
                    );
                }
                return done;
            }
            let state = self.0.lock();
            // A read of the round that is being made keeps its turn. One that
            // never began is waited for by nobody who runs.
            let made = round.is_some_and(|all| all.iter().any(Held::is_made));
            // A read that its reader dropped is held for nobody.
            let nobody = state.held.iter().all(|read| read.give.is_closed());
            let alone = round.is_none() && !waiting && nobody;
            enough = match state.running {
                0 if alone => STILL_ALONE,
                0 => STILL,
                _ if made => STILL_MADE,
                _ => STILL_RUNNING,
            };
            let zz_a = asked.swap(false, Ordering::SeqCst);
            zz_looks += 1;
            zz_woken += u32::from(zz_a);
            zz_moved += u32::from(state.moves != last);
            let goes_on = zz_a || state.moves != last;
            let waits = waiting || round.is_some() || !state.held.is_empty();
            match !goes_on && (state.running == 0 || waits) {
                true => still += 1,
                false => still = 0,
            }
            last = state.moves;
        }
        println!(
            "ZZSETTLE looks {zz_looks} enough {enough} running {zz_begun}>{} {}us {:?}",
            self.0.lock().running,
            zz_at.elapsed().as_micros(),
            super::ZZNAMES
                .lock()
                .iter()
                .filter(|(_, n)| **n != 0)
                .collect::<Vec<_>>()
        );
        if zz_at.elapsed().as_millis() > 500 {
            println!(
                "ZZSLOW still {:.1}s looks {zz_looks} polls {zz_polls} polling {:.1}s woken {zz_woken} moved {zz_moved} enough {enough} round {:?} waiting {waiting}",
                zz_at.elapsed().as_secs_f32(),
                zz_in.as_secs_f32(),
                round.map(|r| r.len())
            );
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
        {
            let mut state = self.0.lock();
            state.on = true;
            state.rounds.clear();
        }
        let done = 'work: loop {
            if let Some(done) = self.settle(&mut work, None, false).await {
                break done;
            }
            let mut held = {
                let mut state = self.0.lock();
                let mut held = take(&mut state.held);
                let zz_all = held.len();
                held.retain(|read| !read.give.is_closed());
                assert!(
                    !held.is_empty(),
                    "nothing is left to answer, and the program neither ends nor goes on: it \
                     waits for a timer, or for an effect the counter does not see"
                );
                let blocks: HashSet<_> = held.iter().map(|read| read.block.clone()).collect();
                state.rounds.push(blocks.len());
                println!(
                    "ZZROUND {} blocks {} readers {} left {}",
                    state.rounds.len(),
                    blocks.len(),
                    held.len(),
                    zz_all - held.len()
                );
                state.answered.extend(blocks);
                held
            };
            if matches!(order, Order::LastFirst | Order::LastFirstAlone) {
                held.reverse();
            }
            let alone = matches!(order, Order::Alone | Order::LastFirstAlone);
            let together = if alone { 1 } else { held.len() };
            while !held.is_empty() {
                let mut round: Vec<Held> = held.drain(..together).collect();
                for read in &mut round {
                    if let Some(make) = read.make.take() {
                        let _ = make.send(());
                    }
                }
                if let Some(done) = self.settle(&mut work, Some(&round), false).await {
                    break 'work done;
                }
                for read in round {
                    let _ = read.give.send(());
                }
                if alone && let Some(done) = self.settle(&mut work, None, !held.is_empty()).await {
                    break 'work done;
                }
            }
        };
        let mut state = self.0.lock();
        state.on = false;
        state.held.clear();
        state.answered.clear();
        (done, take(&mut state.rounds))
    }

    /// See [`Counting::rounds_so_far`](super::Counting::rounds_so_far).
    pub(super) fn rounds_so_far(&self) -> usize {
        self.0.lock().rounds.len()
    }
}

/// In what order the reads of one round are answered. What the next round asks
/// for first follows from it, so these are four schedules of many, and none is
/// sure to be the one that takes the most trips.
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
    use futures_util::StreamExt as _;
    use futures_util::future::{join, join3};
    use futures_util::poll;
    use futures_util::stream::FuturesUnordered;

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

    /// A browser checks a signature beside the program, and the gate sees
    /// neither that it began nor that it ends.
    #[dialog_common::test]
    async fn it_waits_for_what_it_does_not_see_where_nothing_is_held() {
        let gate = Gate::default();
        let unseen = sleep(Duration::from_millis(200));
        let ((), rounds) = gate.rounds(Order::Together, unseen).await;
        assert_eq!(rounds, Vec::<usize>::new());
    }

    /// Nor does a read that was asked for and dropped hold anything.
    #[dialog_common::test]
    async fn it_waits_for_what_it_does_not_see_beside_a_read_that_was_dropped() {
        let gate = Gate::default();
        let work = async {
            let mut read = Box::pin(gate.begin(Some(Blake3Hash::hash(b"dropped"))));
            assert!(poll!(&mut read).is_pending());
            drop(read);
            sleep(Duration::from_millis(200)).await;
        };
        let ((), rounds) = gate.rounds(Order::Together, work).await;
        assert_eq!(rounds, Vec::<usize>::new());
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

    /// The same where the reads of a round are answered one at a time: those
    /// still to be answered are what the program waits for.
    #[dialog_common::test]
    async fn it_answers_one_at_a_time_beside_a_read_its_reader_left() {
        for order in Order::ALL {
            let gate = Gate::default();
            let fetch = async |block: &[u8]| {
                let read = gate.begin(Some(Blake3Hash::hash(block))).await;
                read.answered().await;
            };
            let work = async {
                let left = gate.begin(None).await;
                join3(fetch(b"one"), fetch(b"two"), fetch(b"three")).await;
                drop(left);
            };
            let ((), rounds) = gate.rounds(order, work).await;
            assert_eq!(rounds, [3], "{order:?}");
        }
    }

    /// The same where a read of the round was left as well: nobody who runs
    /// begins it, and its answer is not waited for.
    #[dialog_common::test]
    async fn it_answers_a_round_beside_a_read_of_it_its_reader_left() {
        for order in Order::ALL {
            let gate = Gate::default();
            let fetch = async |block: &[u8]| {
                let read = gate.begin(Some(Blake3Hash::hash(block))).await;
                read.answered().await;
            };
            let work = async {
                let left = gate.begin(None).await;
                let mut question = pin!(fetch(b"two"));
                assert!(poll!(question.as_mut()).is_pending(), "it is held");
                fetch(b"one").await;
                question.await;
                drop(left);
            };
            let ((), rounds) = gate.rounds(order, work).await;
            assert_eq!(rounds, [2], "{order:?}");
        }
    }

    /// A read that is slow to make keeps its turn, whether or not an effect
    /// was left beside it.
    #[dialog_common::test]
    async fn it_keeps_the_turn_of_a_slow_read() {
        for beside in [false, true] {
            let gate = Gate::default();
            let fetch = async |name: &'static str| {
                let running = gate.begin(Some(Blake3Hash::hash(name.as_bytes()))).await;
                if name == "one" {
                    sleep(LOOK * STILL_RUNNING as u32 * 3).await;
                }
                running.answered().await;
                name
            };
            let work = async {
                let left = match beside {
                    true => Some(gate.begin(None).await),
                    false => None,
                };
                let all = FuturesUnordered::from_iter([fetch("one"), fetch("two"), fetch("three")]);
                let answers: Vec<_> = all.collect().await;
                drop(left);
                answers
            };
            let (answers, rounds) = gate.rounds(Order::Alone, work).await;
            assert_eq!(answers, ["one", "two", "three"], "beside {beside}");
            assert_eq!(rounds, [3], "beside {beside}");
        }
    }

    /// A read its reader left once it had begun does not hold the others for
    /// ever.
    #[dialog_common::test]
    async fn it_ends_a_round_beside_a_read_that_was_left_as_it_was_made() {
        let gate = Gate::default();
        let begun = AtomicBool::new(false);
        let work = async {
            let mut left = pin!(async {
                let running = gate.begin(Some(Blake3Hash::hash(b"left"))).await;
                begun.store(true, Ordering::SeqCst);
                sleep(LOOK).await;
                running.answered().await;
            });
            let mut one = pin!(async {
                let running = gate.begin(Some(Blake3Hash::hash(b"one"))).await;
                running.answered().await;
            });
            // Both, until the first is being made, and then the second alone.
            poll_fn(|cx| {
                let _ = one.as_mut().poll(cx);
                let _ = left.as_mut().poll(cx);
                match begun.load(Ordering::SeqCst) {
                    true => Poll::Ready(()),
                    false => Poll::Pending,
                }
            })
            .await;
            one.await;
            left.await;
        };
        let ((), rounds) = gate.rounds(Order::Together, work).await;
        assert_eq!(rounds, [2]);
    }

    /// What a program asks for may go by which of two answers it has first.
    /// How soon the store makes each is chance, and does not decide that: they
    /// are given in the order a test names.
    #[dialog_common::test]
    async fn it_gives_the_answers_of_a_round_in_one_order_whatever_the_store_does() {
        let block = |name: &str| Some(Blake3Hash::hash(name.as_bytes()));
        for slow in ["first", "second"] {
            for (order, expected) in [
                (Order::Together, vec![2, 1, 2]),
                (Order::LastFirst, vec![2, 3]),
            ] {
                let gate = Gate::default();
                let fetch = async |name: &'static str| {
                    let running = gate.begin(block(name)).await;
                    if name == slow {
                        sleep(LOOK * 5).await;
                    }
                    running.answered().await;
                    name
                };
                let work = async {
                    let both = FuturesUnordered::from_iter([fetch("first"), fetch("second")]);
                    let answers: Vec<_> = both.collect().await;
                    match answers[0] {
                        "first" => {
                            fetch("alone").await;
                            join(fetch("left"), fetch("right")).await;
                        }
                        _ => {
                            join3(fetch("alone"), fetch("left"), fetch("right")).await;
                        }
                    }
                };
                let ((), rounds) = gate.rounds(order, work).await;
                assert_eq!(rounds, expected, "{order:?}, the {slow} one slow");
            }
        }
    }

    /// A program that leaves one read while it waits for what another led to
    /// takes a trip more than one that reads on from both. Which it does was
    /// chance, where the second answer came sooner or later than the first.
    #[dialog_common::test]
    async fn it_counts_a_read_that_is_left_the_same_whichever_answer_is_slow() {
        for slow in ["question", "input"] {
            let gate = Gate::default();
            let fetch = async |name: &'static str| {
                let block = Blake3Hash::hash(name.as_bytes());
                let running = gate.begin(Some(block)).await;
                if name == slow {
                    sleep(LOOK * 5).await;
                }
                running.answered().await;
            };
            let work = async {
                let input = pin!(async {
                    fetch("input").await;
                    fetch("rest of the input").await;
                });
                match select(pin!(fetch("question")), input).await {
                    // The input is left until the rules are here.
                    Either::Left(((), input)) => {
                        fetch("rules").await;
                        input.await;
                    }
                    Either::Right(((), question)) => question.await,
                }
            };
            let ((), rounds) = gate.rounds(Order::Together, work).await;
            assert_eq!(rounds, [2, 1, 1], "the {slow} slow");
        }
    }
}
