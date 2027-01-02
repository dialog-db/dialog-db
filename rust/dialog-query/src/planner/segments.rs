//! The steps of a long plan, run from a list.
//!
//! Each step of a conjunction reads the rows the step before it yields. A
//! short plan nests them: each step holds the one before it and polls it,
//! stack frames each. That is as deep as the plan is long, and nothing
//! bounds how many premises a rule has, so a long plan is cut into
//! segments of at most [`SEGMENT`] steps. Only the steps of a segment nest
//! in one another. A segment reads the one before it through an
//! [`Inlet`], which holds no stream: it says that it wants a row and
//! waits, and [`Segments`] polls the segment before it from its own poll
//! and leaves the row there. So the stack a plan takes, to be polled and to
//! be dropped, is that of one segment.
//!
//! The segments are polled as the steps would be: the last first, and the
//! one before it only once it asks. So a plan reads what it did, when it
//! did.
//!
//! A read nested deeper than its stack has room for is polled by the
//! outermost read of its descent
//! ([`nesting`](crate::concept::query::nesting)), which may be polling
//! these segments. Its inlet is then polled outside the poll of the
//! segments: it wakes them, and they are polled again to run the segment
//! it waits for.

use crate::error::EvaluationError;
use crate::selection::{Match, Selection};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use futures_util::Stream;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// How many steps are nested in one another. Most plans have no more, and
/// are not cut.
pub(crate) const SEGMENT: usize = 8;

type Item = Result<Match, EvaluationError>;

/// The rows of a segment.
type Rows<'a> = Pin<Box<dyn Selection + 'a>>;

/// What a segment leaves the next.
#[derive(Default)]
struct Slot {
    /// A row, or the end, not yet taken.
    ready: Option<Option<Item>>,
    /// Whether the next segment waits for one.
    wanted: bool,
    /// Whether the end was left here.
    ended: bool,
    /// The waker the next segment waits under.
    reader: Option<Waker>,
    /// Whether it asked outside the poll of the segments, which then do not
    /// poll it again on their own.
    outside: bool,
}

/// What the segments of a plan and their inlets share. No lock is held
/// while a stream is polled or dropped or a waker woken.
struct Shared {
    /// The slot each segment but the last leaves its rows in.
    slots: Vec<Slot>,
    /// Whether the segments are being polled.
    running: bool,
    /// The waker they were last polled with.
    waker: Option<Waker>,
}

type Handle = Arc<Mutex<Shared>>;

fn lock(shared: &Handle) -> MutexGuard<'_, Shared> {
    // Nothing runs with the lock held that can leave it half changed.
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The waker of `cx`, kept in `held`.
fn keep(held: &mut Option<Waker>, cx: &Context<'_>) {
    if !held
        .as_ref()
        .is_some_and(|waker| waker.will_wake(cx.waker()))
    {
        *held = Some(cx.waker().clone());
    }
}

/// The input of a segment: the rows the segment at `index`, before it,
/// yields.
struct Inlet {
    shared: Handle,
    index: usize,
}

impl Stream for Inlet {
    type Item = Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        let mut shared = lock(&self.shared);
        let running = shared.running;
        let slot = &mut shared.slots[self.index];
        if let Some(item) = slot.ready.take() {
            return Poll::Ready(item);
        }
        if slot.ended {
            return Poll::Ready(None);
        }
        slot.wanted = true;
        slot.outside = !running;
        keep(&mut slot.reader, cx);
        // Polled outside the poll of the segments, which will not see on
        // their own that a row is wanted.
        let waker = match running {
            true => None,
            false => shared.waker.take(),
        };
        drop(shared);
        if let Some(waker) = waker {
            waker.wake();
        }
        Poll::Pending
    }
}

/// The segments of one plan, in order (see the [module](self)).
pub(crate) struct Segments<'a> {
    /// Each segment's rows, until they end.
    segments: Vec<Option<Rows<'a>>>,
    shared: Handle,
}

impl<'a> Segments<'a> {
    /// `count` segments over `selection`, each made by `segment` of its
    /// input, in order.
    pub(crate) fn over(
        selection: Rows<'a>,
        count: usize,
        mut segment: impl FnMut(Rows<'a>) -> Rows<'a>,
    ) -> Self {
        let shared = Arc::new(Mutex::new(Shared {
            slots: (1..count).map(|_| Slot::default()).collect(),
            running: false,
            waker: None,
        }));
        let mut first = Some(selection);
        let segments = (0..count)
            .map(|index| {
                let input = first.take().unwrap_or_else(|| {
                    Box::pin(Inlet {
                        shared: shared.clone(),
                        index: index - 1,
                    })
                });
                Some(segment(input))
            })
            .collect();
        Segments { segments, shared }
    }
}

/// The segments being polled, marked so until this is dropped.
struct Running<'s>(&'s Handle);

impl<'s> Running<'s> {
    fn enter(shared: &'s Handle, cx: &Context<'_>) -> Self {
        let mut state = lock(shared);
        state.running = true;
        keep(&mut state.waker, cx);
        drop(state);
        Running(shared)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        lock(self.0).running = false;
    }
}

impl Stream for Segments<'_> {
    type Item = Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        let Segments { segments, shared } = self.get_mut();
        let _running = Running::enter(shared, cx);
        let last = segments.len() - 1;
        let mut at = last;
        loop {
            let polled = match &mut segments[at] {
                Some(rows) => rows.as_mut().poll_next(cx),
                None => Poll::Ready(None),
            };
            match polled {
                Poll::Ready(item) => {
                    if item.is_none() {
                        segments[at] = None;
                    }
                    if at == last {
                        return Poll::Ready(item);
                    }
                    // Left for the next segment, which is polled again. It
                    // may have asked from a stream that polls only what was
                    // woken, so its waker is woken where it is another, or
                    // where it asked from outside this poll.
                    let (reader, outside) = {
                        let slot = &mut lock(shared).slots[at];
                        slot.wanted = false;
                        slot.ended = item.is_none();
                        slot.ready = Some(item);
                        (slot.reader.take(), slot.outside)
                    };
                    if let Some(reader) = reader
                        && (outside || !reader.will_wake(cx.waker()))
                    {
                        reader.wake();
                    }
                    at += 1;
                }
                // It waits for the segment before it, now or since an
                // earlier poll, or for what it reads itself.
                Poll::Pending => {
                    if at == 0 || !lock(shared).slots[at - 1].wanted {
                        return Poll::Pending;
                    }
                    at -= 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::{Term, Value, types::Any};
    use futures_util::future::{join, poll_fn};
    use futures_util::stream::FuturesUnordered;
    use futures_util::{StreamExt, TryStreamExt, stream};
    use std::mem;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    fn row(number: u128) -> Match {
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("n"), Value::UnsignedInt(number))
            .expect("a row");
        row
    }

    fn rows(count: u128) -> Rows<'static> {
        Box::pin(stream::iter((0..count).map(|number| Ok(row(number)))))
    }

    /// `rows` through `count` segments, each passing on what it reads.
    fn passing(rows: Rows<'static>, count: usize) -> Segments<'static> {
        Segments::over(rows, count, |input| Box::pin(input.map(|item| item)))
    }

    #[dialog_common::test]
    async fn it_passes_every_row_through_every_segment() -> anyhow::Result<()> {
        for count in [1, 2, 7, 500] {
            let found: Vec<Match> = passing(rows(5), count).try_collect().await?;
            assert_eq!(found, (0..5).map(row).collect::<Vec<_>>(), "{count}");
        }
        Ok(())
    }

    /// Nothing nests, polled or dropped: this many streams, one holding the
    /// next, would overflow any stack.
    #[dialog_common::test]
    async fn it_holds_segments_beside_one_another() -> anyhow::Result<()> {
        let mut segments = passing(rows(3), 200_000);
        assert_eq!(segments.try_next().await?, Some(row(0)));
        drop(segments);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_ends_after_an_error() -> anyhow::Result<()> {
        let failing: Rows<'static> = Box::pin(stream::iter([
            Ok(row(0)),
            Err(EvaluationError::Store("no".into())),
        ]));
        let mut segments = Segments::over(failing, 9, |input| Box::pin(input));
        assert_eq!(segments.next().await, Some(Ok(row(0))));
        assert!(matches!(
            segments.next().await,
            Some(Err(EvaluationError::Store(_)))
        ));
        assert_eq!(segments.next().await, None);
        assert_eq!(segments.next().await, None);
        Ok(())
    }

    /// A row is read once it is asked for, and no row past it.
    #[dialog_common::test]
    async fn it_reads_no_row_before_it_is_asked_for() -> anyhow::Result<()> {
        let read = Arc::new(AtomicUsize::new(0));
        let counted = {
            let read = read.clone();
            rows(10).inspect(move |_| {
                read.fetch_add(1, Ordering::Relaxed);
            })
        };
        let mut segments = passing(Box::pin(counted), 5);
        assert_eq!(read.load(Ordering::Relaxed), 0);
        for asked in 1..=3 {
            segments.next().await;
            assert_eq!(read.load(Ordering::Relaxed), asked);
        }
        Ok(())
    }

    /// A segment that reads its input under a waker of its own, as a
    /// combinator that polls only what was woken does, takes every row.
    #[dialog_common::test]
    async fn it_wakes_the_reader_of_a_segment() -> anyhow::Result<()> {
        let segments = Segments::over(rows(4), 6, |input| {
            Box::pin(stream::unfold(input, |mut input| async move {
                let mut reading: FuturesUnordered<_> = [input.next()].into_iter().collect();
                let item = reading.next().await.flatten();
                drop(reading);
                item.map(|item| (item, input))
            }))
        });
        let found: Vec<Match> = segments.try_collect().await?;
        assert_eq!(found, (0..4).map(row).collect::<Vec<_>>());
        Ok(())
    }

    /// Two segments, the last of which waits for ever, and the input of that
    /// one, to be polled outside them.
    fn parted() -> (Segments<'static>, Rows<'static>) {
        let mut inputs = Vec::new();
        let mut first = true;
        let segments = Segments::over(rows(1), 2, |input| {
            if mem::take(&mut first) {
                return input;
            }
            inputs.push(input);
            Box::pin(stream::pending())
        });
        let input = inputs.pop().expect("the last one's input");
        (segments, input)
    }

    struct Woken(AtomicUsize);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A row left for an inlet polled outside the segments wakes it, though
    /// both wait under one waker: the segments do not poll it again.
    #[dialog_common::test]
    fn it_wakes_an_inlet_polled_outside_under_the_same_waker() {
        let (mut segments, mut input) = parted();
        // The waker the segments were polled with before is another.
        let mut idle = Context::from_waker(Waker::noop());
        assert!(segments.poll_next_unpin(&mut idle).is_pending());
        let woken = Arc::new(Woken(AtomicUsize::new(0)));
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(input.poll_next_unpin(&mut cx).is_pending());
        assert!(segments.poll_next_unpin(&mut cx).is_pending());
        assert_eq!(woken.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            input.poll_next_unpin(&mut cx),
            Poll::Ready(Some(Ok(row(0))))
        );
    }

    /// An inlet polled outside the poll of the segments, as one a read was
    /// handed over with is, has them polled again.
    #[dialog_common::test]
    async fn it_is_woken_by_an_inlet_polled_outside() -> anyhow::Result<()> {
        let (mut segments, mut input) = parted();
        let mut idle = Context::from_waker(Waker::noop());
        assert!(segments.poll_next_unpin(&mut idle).is_pending());
        let run = poll_fn(|cx| {
            let _ = segments.poll_next_unpin(cx);
            match lock(&segments.shared).slots[0].ended {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        });
        let (first, ()) = join(
            async {
                let first = input.next().await;
                assert_eq!(input.next().await, None);
                first
            },
            run,
        )
        .await;
        assert_eq!(first, Some(Ok(row(0))));
        Ok(())
    }
}
