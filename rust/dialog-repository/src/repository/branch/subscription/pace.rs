//! How a subscription answers a change that touches every row it keeps.
//!
//! Such a change can be answered in two ways: by the join that finds the
//! rows and derives each again, or by evaluating the query whole. Either
//! can read many times what the other does, and what decides it is the
//! data, not the look of the query. So a poll begins with the way it
//! expects to read less, by what each read before ([`Costs`]), stops it
//! where it reads more than that ([`Meter`]), and turns to the other.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures_util::future::poll_fn;
use futures_util::stream::{Stream, StreamExt as _, poll_fn as stream_fn};

/// Counts the rows that fact scans give, and can stop them at a number.
///
/// A scan that would give a row past the limit gives nothing instead, not
/// even an end, and [`run`](Self::run) drops the work that waits for it.
#[derive(Debug)]
pub(crate) struct Meter {
    rows: Arc<AtomicUsize>,
    /// The count at which every scan stops. The highest number is none.
    stop: AtomicUsize,
    /// Whether a scan that begins now is counted.
    counts: AtomicBool,
    /// Whether a limit was set since the scans were last counted afresh, so
    /// that what they read is weighed against another way to answer.
    weighed: AtomicBool,
}

impl Meter {
    /// A meter with no limit, that adds what it counts to `rows`.
    pub(crate) fn new(rows: Arc<AtomicUsize>) -> Self {
        Meter {
            rows,
            stop: AtomicUsize::new(usize::MAX),
            counts: AtomicBool::new(true),
            weighed: AtomicBool::new(false),
        }
    }

    /// The rows counted so far.
    pub(crate) fn read(&self) -> usize {
        self.rows.load(Ordering::Relaxed)
    }

    /// Stop every scan once `more` further rows were read.
    pub(super) fn stop_after(&self, more: usize) {
        let at = self.read().saturating_add(more);
        self.stop.store(at, Ordering::Relaxed);
        self.weighed.store(true, Ordering::Relaxed);
    }

    /// Lift the limit.
    pub(super) fn free(&self) {
        self.stop.store(usize::MAX, Ordering::Relaxed);
    }

    /// Count every scan from here on, until [`rest`](Self::rest).
    pub(super) fn watch(&self) {
        self.counts.store(true, Ordering::Relaxed);
        self.weighed.store(false, Ordering::Relaxed);
    }

    /// Count no scan that begins from here on, unless a limit was set since
    /// [`watch`](Self::watch): then what is read is weighed.
    pub(super) fn rest(&self) {
        let weighed = self.weighed.load(Ordering::Relaxed);
        self.counts.store(weighed, Ordering::Relaxed);
    }

    /// Whether a scan that begins now is counted.
    pub(crate) fn counts(&self) -> bool {
        self.counts.load(Ordering::Relaxed)
    }

    fn is_spent(&self) -> bool {
        self.read() >= self.stop.load(Ordering::Relaxed)
    }

    /// `scan`, each row counted, and stopped at the limit.
    pub(crate) fn over<S>(self: Arc<Self>, mut scan: S) -> impl Stream<Item = S::Item>
    where
        S: Stream + Unpin,
    {
        stream_fn(move |context: &mut Context<'_>| {
            if self.is_spent() {
                return Poll::Pending;
            }
            let row = scan.poll_next_unpin(context);
            if let Poll::Ready(Some(_)) = &row {
                self.rows.fetch_add(1, Ordering::Relaxed);
            }
            row
        })
    }

    /// What `work` answers, or `None` when its scans came to the limit,
    /// which it may set itself. The limit is lifted after it.
    ///
    /// Work that has to wait for something other than the limit, a block
    /// that is not on this replica most often, is not stopped any more:
    /// what it waited for is paid, and turning to other work would wait
    /// again.
    pub(super) async fn run<T, F>(&self, mut work: Pin<Box<F>>) -> Option<T>
    where
        F: Future<Output = T> + ?Sized,
    {
        let answer = poll_fn(|context| match work.as_mut().poll(context) {
            Poll::Ready(answer) => Poll::Ready(Some(answer)),
            Poll::Pending if self.is_spent() => Poll::Ready(None),
            Poll::Pending => {
                self.free();
                Poll::Pending
            }
        })
        .await;
        self.free();
        answer
    }
}

/// The two ways to answer a change that touches every row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Way {
    /// Find the rows by the join and derive each again.
    Join,
    /// Evaluate the query whole.
    Whole,
}

impl Way {
    pub(super) fn other(self) -> Way {
        match self {
            Way::Join => Way::Whole,
            Way::Whole => Way::Join,
        }
    }
}

/// The rows each way read when it was last taken.
#[derive(Clone, Debug)]
pub(super) struct Costs {
    whole: usize,
    /// What the join read, or twice the limit it was stopped at.
    join: Option<usize>,
    /// How many entities had rows when the join was measured.
    kept: usize,
    /// How many polls began with the cheaper way since the other was tried.
    alike: usize,
    /// After how many of them the other is tried. Twice as many each time
    /// the try comes to nothing.
    patience: usize,
}

impl Default for Costs {
    fn default() -> Self {
        Costs {
            whole: 0,
            join: None,
            kept: 0,
            alike: 0,
            patience: TRY_AGAIN,
        }
    }
}

/// After how many polls the way not taken is first tried again, up to what
/// the one taken reads: its cost can fall while nothing the poll sees
/// changes.
const TRY_AGAIN: usize = 16;

/// The least a way is let read before it is stopped. Below it the other
/// is not worth turning to.
const LEAST: usize = 32;

impl Costs {
    /// What makes the next poll of `kept` entities begin with `way`, for a
    /// test, and stop it after `most` rows. The other way may then read
    /// twice as many.
    #[cfg(test)]
    pub(super) fn beginning_with(way: Way, most: usize, kept: usize) -> Self {
        let own = most / 2;
        let (join, whole) = match way {
            Way::Join => (own, usize::MAX),
            Way::Whole => (usize::MAX, own),
        };
        Costs {
            whole,
            join: Some(join),
            kept,
            alike: 0,
            patience: usize::MAX,
        }
    }

    /// The way to begin with, and the rows it may read, where rows are kept
    /// for `kept` entities and each is derived from `facts` facts at least.
    ///
    /// The join finds each entity, by one fact at least, and derives it
    /// again, by no fewer than those facts. Where the last whole evaluation read no more than
    /// that, the join is not tried to find out.
    pub(super) fn begin(&mut self, facts: usize, kept: usize) -> (Way, usize) {
        if kept > self.kept.saturating_mul(2) || kept < self.kept / 2 {
            self.join = None;
            self.patience = TRY_AGAIN;
        }
        let floor = facts.saturating_add(1).saturating_mul(kept);
        let join = self.join.unwrap_or(floor);
        let way = if join < self.whole {
            Way::Join
        } else {
            Way::Whole
        };
        let own = join.min(self.whole);
        self.alike += 1;
        if self.alike > self.patience && floor < self.whole {
            self.alike = 0;
            self.patience = self.patience.saturating_mul(2);
            return (way.other(), own.max(LEAST));
        }
        let most = match (way, self.join) {
            (Way::Join, None) => self.whole,
            _ => own.saturating_mul(2),
        };
        (way, most.max(LEAST))
    }

    /// Note that `way` answered with `rows` rows read, for `kept` entities.
    pub(super) fn answered(&mut self, way: Way, rows: usize, kept: usize) {
        match way {
            Way::Whole => self.whole = rows,
            Way::Join => {
                self.join = Some(rows);
                self.kept = kept;
            }
        }
    }

    /// Note that `way` was stopped at `rows` rows, for `kept` entities.
    pub(super) fn stopped(&mut self, way: Way, rows: usize, kept: usize) {
        match way {
            Way::Whole => self.whole = self.whole.max(rows),
            Way::Join => {
                // It reads more than that, and how much more is not known.
                // Taken for twice as much, it is not tried again each time
                // the whole evaluation reads a row more.
                let twice = rows.saturating_mul(2);
                self.join = Some(self.join.unwrap_or(0).max(twice));
                self.kept = kept;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use anyhow::Result;
    use futures_util::stream::iter;
    use std::mem::replace;

    /// The rows that polls read in all, of a query whose two ways read
    /// `join` and `whole` rows, for ten entities of `facts` facts each.
    fn polled(costs: &mut Costs, facts: usize, join: usize, whole: usize) -> usize {
        let (mut way, mut most) = costs.begin(facts, 10);
        let mut read = 0;
        loop {
            let takes = match way {
                Way::Join => join,
                Way::Whole => whole,
            };
            if takes <= most {
                costs.answered(way, takes, 10);
                return read + takes;
            }
            costs.stopped(way, most, 10);
            read += most;
            way = way.other();
            most *= 2;
        }
    }

    /// What is read once the rows to derive again are found is counted where
    /// it is weighed against the other way, also after the limit was lifted,
    /// and nowhere else.
    #[dialog_common::test]
    fn it_counts_the_reads_that_are_weighed() {
        let meter = Meter::new(Arc::default());
        assert!(meter.counts(), "whoever makes a meter wants a count");
        meter.watch();
        assert!(meter.counts());
        meter.rest();
        assert!(!meter.counts(), "no limit was set");
        meter.watch();
        meter.stop_after(10);
        meter.free();
        meter.rest();
        assert!(meter.counts(), "the join was weighed");
        meter.watch();
        meter.rest();
        assert!(!meter.counts(), "each poll begins anew");
    }

    /// Whatever the two ways cost, and however far off what is known of
    /// them is, a poll reads a few times the cheaper at most, or what the
    /// join alone reads: where the whole evaluation is taken for dearer
    /// than it became, that is found out by a later poll.
    #[dialog_common::test]
    fn it_reads_a_few_times_the_cheaper_way_at_most() -> Result<()> {
        let sizes = [40, 300, 2_000, 15_000, 100_000];
        for (first, join, whole) in sizes
            .iter()
            .flat_map(|first| sizes.iter().map(move |join| (first, join)))
            .flat_map(|(first, join)| sizes.iter().map(move |whole| (*first, *join, *whole)))
        {
            let mut costs = Costs::default();
            costs.answered(Way::Whole, first, 10);
            let least = join.min(whole);
            // The join is first let read what the evaluation before read,
            // which can be far more than either way takes now.
            let once = polled(&mut costs, 1, join, whole);
            assert!(
                once <= first + 6 * least || once == join,
                "{first} {join} {whole}: {once}"
            );
            let mut last = 0;
            for _ in 0..40 {
                last = polled(&mut costs, 1, join, whole);
                assert!(
                    last <= 6 * least || last == join,
                    "{first} {join} {whole}: {last}"
                );
            }
            assert_eq!(last, least, "{first} {join} {whole}");
        }
        Ok(())
    }

    /// Where the rows kept are derived from as many facts as the whole
    /// evaluation read, no join can read less, and none is ever tried.
    #[dialog_common::test]
    fn it_tries_no_join_that_cannot_read_less() -> Result<()> {
        let mut costs = Costs::default();
        costs.answered(Way::Whole, 208, 10);
        for _ in 0..200 {
            assert_eq!(costs.begin(20, 10).0, Way::Whole);
        }
        Ok(())
    }

    /// The way not taken is tried again, more and more rarely, and taken
    /// once it has become the cheaper.
    #[dialog_common::test]
    fn it_finds_that_the_other_way_became_cheaper() -> Result<()> {
        let mut costs = Costs::default();
        costs.answered(Way::Whole, 1_000, 10);
        let polls: usize = (0..200).map(|_| polled(&mut costs, 1, 5_000, 1_000)).sum();
        assert!(polls <= 200 * 1_000 + 5 * 1_000, "{polls}");
        // Nothing but the join itself says that it reads less now.
        let polls: Vec<usize> = (0..400).map(|_| polled(&mut costs, 1, 40, 1_000)).collect();
        assert_eq!(polls.last(), Some(&40));
        Ok(())
    }

    /// Scans stop at the limit, between two rows, and the work waiting for
    /// them is dropped. The rows read count on, and the limit is lifted.
    #[dialog_common::test]
    async fn it_stops_work_at_the_limit() -> Result<()> {
        let meter = Arc::new(Meter::new(Arc::default()));
        let work = || Box::pin(meter.clone().over(iter(0..10)).count());
        assert_eq!(meter.run(work()).await, Some(10));
        meter.stop_after(4);
        assert_eq!(meter.run(work()).await, None);
        assert_eq!(meter.read(), 14);
        assert_eq!(meter.run(work()).await, Some(10));
        Ok(())
    }

    /// Work that waited for something else is not stopped any more: a
    /// replica that fetched for it does not fetch for other work after it.
    #[dialog_common::test]
    async fn it_does_not_stop_work_that_waited() -> Result<()> {
        let meter = Arc::new(Meter::new(Arc::default()));
        meter.stop_after(4);
        let mut waited = false;
        let work = async {
            poll_fn(|context| {
                if replace(&mut waited, true) {
                    return Poll::Ready(());
                }
                context.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
            meter.clone().over(iter(0..10)).count().await
        };
        assert_eq!(meter.run(Box::pin(work)).await, Some(10));
        Ok(())
    }
}
