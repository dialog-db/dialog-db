
// REVIEW PROBE rvF (not for commit): appended to nesting.rs.
#[cfg(test)]
mod rvf_probes {
    use super::*;
    use dialog_corpus::identity::SYMBOL;
    use futures_util::StreamExt;
    use futures_util::future::{self, try_join_all};
    use futures_util::stream::{self, BoxStream, FuturesUnordered};
    use futures_util::task::{ArcWake, waker};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
    static SEED: AtomicUsize = AtomicUsize::new(10_000_000);
    fn fresh(count: usize) -> Vec<Identity> {
        (0..count)
            .map(|_| concept(SEED.fetch_add(1, Ordering::SeqCst)))
            .collect()
    }
    fn path(path: Vec<Identity>, bottom: BoxStream<'static, Item>) -> BoxStream<'static, Item> {
        let mut rows = bottom;
        for concept in path.into_iter().rev() {
            rows = Box::pin(Nested::new(concept, rows));
        }
        rows
    }
    fn many(count: usize) -> BoxStream<'static, Item> {
        Box::pin(stream::iter((0..count).map(|_| Ok(Match::new()))))
    }
    fn deep(depth: usize, rows: usize) -> BoxStream<'static, Item> {
        path(fresh(depth), many(rows))
    }
    struct Count(AtomicUsize);
    impl ArcWake for Count {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    /// (items, polls, wakes) as a task polls; Err on a pending poll with no wake.
    fn all(mut rows: BoxStream<'static, Item>) -> Result<(usize, usize, usize), String> {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let mut cx = Context::from_waker(&w);
        let mut items = 0;
        let mut wakes = 0;
        for polls in 1..=200_000 {
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.map_err(|e| format!("{e:?}"))?;
                    wakes += count.0.swap(0, Ordering::SeqCst);
                    items += 1;
                }
                Poll::Ready(None) => return Ok((items, polls, wakes)),
                Poll::Pending => {
                    let woken = count.0.swap(0, Ordering::SeqCst);
                    wakes += woken;
                    if woken == 0 {
                        return Err(format!(
                            "HANG: pending after {polls} polls and {items} items with nothing to wake it"
                        ));
                    }
                }
            }
        }
        Err(format!("SPIN: busy after 200000 polls, {items} items"))
    }
    fn descent_state() -> (usize, usize, usize) {
        DESCENT.with(|d| {
            let d = d.borrow();
            (d.reads.len(), d.base, d.waiting.len())
        })
    }

    /// select_all (a FuturesUnordered of stream futures: polls only the
    /// woken) of deep multi-row reads, beside a branch that yields rows
    /// in the same polls: every row once.
    #[test]
    fn rvf_select_all_of_deep_reads_beside_a_ready_branch() {
        for (width, depth, rows, side) in [
            (40usize, 20usize, 3usize, 5usize),
            (40, 40, 3, 50),
            (3, 100, 7, 1),
            (64, 17, 1, 200),
            (64, 33, 4, 0),
        ] {
            let merged: BoxStream<'static, Item> =
                Box::pin(stream::select_all((0..width).map(|_| deep(depth, rows))));
            let selected: BoxStream<'static, Item> = Box::pin(stream::select(merged, many(side)));
            let top = path(fresh(4), selected);
            let got = all(top);
            println!(
                "PROBE select_all w={width} d={depth} r={rows} side={side}: {got:?} expect items={}",
                width * rows + side
            );
            assert_eq!(got.as_ref().map(|g| g.0), Ok(width * rows + side));
            assert_eq!(descent_state(), (0, 0, 0));
        }
    }

    /// The same beneath a handed read (the merge itself forty deep), so
    /// reads are let go at two levels.
    #[test]
    fn rvf_let_go_at_two_levels() {
        for side in [0usize, 1, 9] {
            let merged: BoxStream<'static, Item> =
                Box::pin(stream::select_all((0..40).map(|_| deep(20, 3))));
            let inner: BoxStream<'static, Item> = Box::pin(stream::select(merged, many(side)));
            let mid = path(fresh(40), inner);
            let outer: BoxStream<'static, Item> = Box::pin(stream::select(mid, many(side)));
            let top = path(fresh(3), outer);
            let got = all(top);
            println!("PROBE two levels side={side}: {got:?} expect {}", 120 + 2 * side);
            assert_eq!(got.as_ref().map(|g| g.0), Ok(120 + 2 * side));
        }
    }

    /// buffer_unordered / buffered / FuturesUnordered / join of deep
    /// reads beside a ready branch.
    #[test]
    fn rvf_buffered_and_unordered() {
        let first = |mut s: BoxStream<'static, Item>| async move { s.next().await.expect("a row") };
        let side = 6;
        let a: BoxStream<'static, Item> = Box::pin(
            stream::iter((0..40).map(move |_| first(deep(25, 1)))).buffer_unordered(8),
        );
        let b: BoxStream<'static, Item> =
            Box::pin(stream::iter((0..40).map(move |_| first(deep(25, 1)))).buffered(8));
        let c: BoxStream<'static, Item> = Box::pin(
            (0..40)
                .map(|_| first(deep(25, 1)))
                .collect::<FuturesUnordered<_>>(),
        );
        let d: BoxStream<'static, Item> = Box::pin(stream::once(async move {
            let (x, y) = future::join(first(deep(30, 1)), first(deep(70, 1))).await;
            x?;
            y
        }));
        for (name, s, expect) in [
            ("buffer_unordered", a, 40 + side),
            ("buffered", b, 40 + side),
            ("FuturesUnordered", c, 40 + side),
            ("join", d, 1 + side),
        ] {
            let top = path(
                fresh(4),
                Box::pin(stream::select(s, many(side))) as BoxStream<'static, Item>,
            );
            let got = all(top);
            println!("PROBE {name}: {got:?} expect {expect}");
            assert_eq!(got.as_ref().map(|g| g.0), Ok(expect), "{name}");
        }
    }

    /// A wide join (woken children only) beside a branch yielding many
    /// rows: how many polls and wakes it takes; a spin shows as polls
    /// growing far past the rows.
    #[test]
    fn rvf_poll_and_wake_counts() {
        for side in [1usize, 10, 100, 1000] {
            let children: Vec<BoxStream<'static, Item>> = (0..64).map(|_| deep(20, 1)).collect();
            let joined: BoxStream<'static, Item> = Box::pin(stream::once(async move {
                try_join_all(
                    children
                        .into_iter()
                        .map(|mut c| async move { c.next().await.expect("a row") }),
                )
                .await?;
                Ok(Match::new())
            }));
            let top = path(
                fresh(4),
                Box::pin(stream::select(joined, many(side))) as BoxStream<'static, Item>,
            );
            let got = all(top);
            println!("PROBE counts side={side}: (items, polls, wakes)={got:?}");
            let (items, polls, _) = got.expect("answers");
            assert_eq!(items, side + 1);
            assert!(polls <= side + 64 + 8, "polls {polls} for side {side}");
        }
    }

    /// A reader that polls a deep read once (it hands itself over) and
    /// drops it in the same poll, or on the next: nothing dangles.
    #[test]
    fn rvf_reader_drops_a_handed_read() {
        for later in [false, true] {
            let mut held: Option<BoxStream<'static, Item>> = Some(deep(30, 1));
            let mut polled = 0;
            let dropper: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |cx| {
                polled += 1;
                if let Some(child) = held.as_mut() {
                    let first = child.as_mut().poll_next(cx);
                    assert!(first.is_pending(), "the read hands itself over");
                    if !later || polled > 1 {
                        held = None;
                    } else {
                        // Polled again once woken by the let-go.
                        return Poll::Ready(Some(Ok(Match::new())));
                    }
                    return Poll::Ready(Some(Ok(Match::new())));
                }
                Poll::Ready(None)
            }));
            let top = path(fresh(3), dropper);
            let got = all(top);
            println!("PROBE reader drops handed read later={later}: {got:?} state={:?}", descent_state());
            assert_eq!(descent_state(), (0, 0, 0));
        }
    }

    /// The same, the reader pending after the drop (the driver then
    /// advances what is left: nothing).
    #[test]
    fn rvf_reader_drops_a_handed_read_and_waits() {
        let mut held: Option<BoxStream<'static, Item>> = Some(deep(30, 1));
        let mut other: Option<BoxStream<'static, Item>> = Some(deep(30, 2));
        let dropper: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |cx| {
            if let Some(child) = held.as_mut() {
                assert!(child.as_mut().poll_next(cx).is_pending());
                held = None;
            }
            match other.as_mut() {
                Some(rows) => rows.as_mut().poll_next(cx),
                None => Poll::Ready(None),
            }
        }));
        let got = all(path(fresh(3), dropper));
        println!("PROBE drop then wait: {got:?} state={:?}", descent_state());
        assert_eq!(got.map(|g| g.0), Ok(2));
    }

    /// A handed read that panics when the driver advances it, and a
    /// branch that panics while reads wait: the descent is left clean and
    /// a fresh read on the thread answers.
    #[test]
    fn rvf_panics() {
        let boom = || -> BoxStream<'static, Item> {
            Box::pin(stream::poll_fn(|_| -> Poll<Option<Item>> { panic!("rvf boom") }))
        };
        // Panic inside a handed read.
        let mut rows = path(fresh(40), boom());
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let caught = catch_unwind(AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(&w);
            let _ = rows.as_mut().poll_next(&mut cx);
        }));
        println!(
            "PROBE panic in handed read: caught={} state={:?} wakes={}",
            caught.is_err(),
            descent_state(),
            count.0.load(Ordering::SeqCst)
        );
        assert_eq!(descent_state(), (0, 0, 0));
        drop(rows);
        // Panic in an inline branch while 40 reads wait.
        let merged: BoxStream<'static, Item> =
            Box::pin(stream::select_all((0..40).map(|_| deep(20, 1))));
        let mut rows = path(
            fresh(3),
            Box::pin(stream::select(merged, boom())) as BoxStream<'static, Item>,
        );
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let caught = catch_unwind(AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(&w);
            let _ = rows.as_mut().poll_next(&mut cx);
        }));
        println!(
            "PROBE panic beside waiting reads: caught={} state={:?} wakes={}",
            caught.is_err(),
            descent_state(),
            count.0.load(Ordering::SeqCst)
        );
        assert_eq!(descent_state(), (0, 0, 0));
        drop(rows);
        let got = all(deep(300, 2));
        println!("PROBE fresh read after panics: {got:?}");
        assert_eq!(got.map(|g| g.0), Ok(2));
    }

    /// A read that waits at a gate beneath a wide woken join beside a
    /// ready branch: pending polls are not woken until the gate opens.
    #[test]
    fn rvf_waits_without_spinning_after_let_go() {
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
        let mut children: Vec<BoxStream<'static, Item>> = (0..40).map(|_| deep(20, 1)).collect();
        children.push(path(fresh(20), waiting));
        let joined: BoxStream<'static, Item> = Box::pin(stream::once(async move {
            try_join_all(
                children
                    .into_iter()
                    .map(|mut c| async move { c.next().await.expect("a row") }),
            )
            .await?;
            Ok(Match::new())
        }));
        let mut rows = path(
            fresh(4),
            Box::pin(stream::select(joined, many(3))) as BoxStream<'static, Item>,
        );
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let mut cx = Context::from_waker(&w);
        let mut items = 0;
        let mut idle = 0;
        let mut polls = 0;
        loop {
            polls += 1;
            assert!(polls < 10_000, "spin");
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.expect("ok");
                    items += 1;
                    count.0.swap(0, Ordering::SeqCst);
                }
                Poll::Ready(None) => break,
                Poll::Pending => {
                    if count.0.swap(0, Ordering::SeqCst) == 0 {
                        idle += 1;
                        // Quiescent: nothing woke the task. Open the gate.
                        let opened = {
                            let mut gate = gate.lock().expect("the gate");
                            gate.0 = true;
                            gate.1.take()
                        };
                        match opened {
                            Some(waker) => waker.wake(),
                            None => panic!("HANG: quiescent with nobody at the gate, {items} items"),
                        }
                        assert!(count.0.load(Ordering::SeqCst) > 0, "the gate wakes the task");
                    }
                }
            }
        }
        println!("PROBE gate: items={items} polls={polls} idle={idle}");
        assert_eq!(items, 4);
        assert_eq!(idle, 1);
    }

    /// Two drivers taking turns on one thread (two top-level reads polled
    /// alternately), each with reads let go.
    #[test]
    fn rvf_two_drivers_interleaved() {
        let make = || -> BoxStream<'static, Item> {
            let merged: BoxStream<'static, Item> =
                Box::pin(stream::select_all((0..35).map(|_| deep(20, 2))));
            path(
                fresh(4),
                Box::pin(stream::select(merged, many(4))) as BoxStream<'static, Item>,
            )
        };
        let both: BoxStream<'static, Item> = Box::pin(stream::select_all([make(), make()]));
        let got = all(both);
        println!("PROBE two drivers: {got:?}");
        assert_eq!(got.map(|g| g.0), Ok(148));
    }
}
