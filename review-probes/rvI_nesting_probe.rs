// REVIEW PROBE rvI (not for commit): appended to nesting.rs.
#[cfg(test)]
mod rvi_probes {
    use super::*;
    use dialog_corpus::identity::SYMBOL;
    use futures_util::StreamExt;
    use futures_util::future::try_join_all;
    use futures_util::stream::{self, BoxStream, FuturesUnordered};
    use futures_util::task::{ArcWake, noop_waker, waker};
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
    static SEED: AtomicUsize = AtomicUsize::new(50_000_000);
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
    /// `count` rows, each after `yields` pending polls that wake the
    /// waker they were polled with, as a leaf waiting on storage that
    /// answers at once does (or a task yielding to its executor).
    fn yielding(count: usize, yields: usize) -> BoxStream<'static, Item> {
        let mut left = count;
        let mut waited = 0;
        Box::pin(stream::poll_fn(move |cx| {
            if left == 0 {
                return Poll::Ready(None);
            }
            if waited < yields {
                waited += 1;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            waited = 0;
            left -= 1;
            Poll::Ready(Some(Ok(Match::new())))
        }))
    }
    struct Count(AtomicUsize);
    impl ArcWake for Count {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    /// (items, polls) as a task polls; Err on a pending poll nothing woke.
    fn all(mut rows: BoxStream<'static, Item>) -> Result<(usize, usize), String> {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let mut cx = Context::from_waker(&w);
        let mut items = 0;
        for polls in 1..=2_000_000 {
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.map_err(|e| format!("{e:?}"))?;
                    count.0.swap(0, Ordering::SeqCst);
                    items += 1;
                }
                Poll::Ready(None) => return Ok((items, polls)),
                Poll::Pending => {
                    if count.0.swap(0, Ordering::SeqCst) == 0 {
                        return Err(format!(
                            "HANG: pending after {polls} polls and {items} items with nothing to wake it"
                        ));
                    }
                }
            }
        }
        Err(format!("SPIN: {items} items"))
    }

    /// Leaves that wait and wake, beneath every reader shape, beside a
    /// branch that answers at once: the wake a let-go read is owed is
    /// never skipped (no hang), whatever polls it.
    #[test]
    fn rvi_yielding_leaves_under_every_reader() {
        let first = |mut s: BoxStream<'static, Item>| async move { s.next().await.expect("a row") };
        for yields in [1usize, 3] {
            for side in [0usize, 1, 7, 300] {
                let deep = move |depth: usize, rows: usize| path(fresh(depth), yielding(rows, yields));
                let shapes: Vec<(&str, BoxStream<'static, Item>, usize)> = vec![
                    ("plain", deep(40, 5), 5),
                    (
                        "select_all",
                        Box::pin(stream::select_all((0..20).map(|_| deep(25, 3)))),
                        60,
                    ),
                    (
                        "buffer_unordered",
                        Box::pin(
                            stream::iter((0..20).map(move |_| first(deep(25, 1))))
                                .buffer_unordered(4),
                        ),
                        20,
                    ),
                    (
                        "futures_unordered",
                        Box::pin(
                            (0..20)
                                .map(|_| first(deep(25, 1)))
                                .collect::<FuturesUnordered<_>>(),
                        ),
                        20,
                    ),
                    (
                        "try_join_all",
                        Box::pin(stream::once(async move {
                            try_join_all((0..40).map(|_| first(deep(22, 1)))).await?;
                            Ok(Match::new())
                        })),
                        1,
                    ),
                    (
                        "select of two deep",
                        Box::pin(stream::select(deep(30, 4), deep(45, 4))),
                        8,
                    ),
                    (
                        "deep under deep select",
                        path(
                            fresh(30),
                            Box::pin(stream::select(deep(30, 4), many(3))),
                        ),
                        7,
                    ),
                ];
                for (name, shape, expect) in shapes {
                    let top = path(
                        fresh(4),
                        Box::pin(stream::select(shape, many(side))) as BoxStream<'static, Item>,
                    );
                    let got = all(top);
                    assert_eq!(
                        got.as_ref().map(|g| g.0),
                        Ok(expect + side),
                        "{name} yields={yields} side={side}: {got:?}"
                    );
                    let state = DESCENT.with(|d| {
                        let d = d.borrow();
                        (d.reads.len(), d.base, d.waiting.len())
                    });
                    assert_eq!(state, (0, 0, 0), "{name}");
                }
            }
        }
        println!("PROBE rvi yielding leaves: every shape answered every row");
    }

    /// The driver polled with a no-op waker in a loop (a caller that
    /// polls until ready, with no executor): every row arrives.
    #[test]
    fn rvi_noop_waker_driver() {
        let noop = noop_waker();
        let mut cx = Context::from_waker(&noop);
        let merged: BoxStream<'static, Item> = Box::pin(stream::select_all(
            (0..20).map(|_| path(fresh(25), yielding(3, 1))),
        ));
        let mut top = path(
            fresh(4),
            Box::pin(stream::select(merged, many(9))) as BoxStream<'static, Item>,
        );
        let mut items = 0;
        let mut polls = 0;
        loop {
            polls += 1;
            assert!(polls < 100_000, "spin: {items} items");
            match top.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.expect("a row");
                    items += 1;
                }
                Poll::Ready(None) => break,
                Poll::Pending => {}
            }
        }
        println!("PROBE rvi noop driver: items={items} polls={polls}");
        assert_eq!(items, 69);
    }

    type Held = Arc<Mutex<Option<BoxStream<'static, Item>>>>;
    struct Dropping {
        held: Held,
        wakes: AtomicUsize,
    }
    impl ArcWake for Dropping {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.wakes.fetch_add(1, Ordering::SeqCst);
            // `try_lock`: a reader polling the read holds the lock.
            if let Ok(mut held) = arc.held.try_lock() {
                let dropped = held.take();
                drop(dropped);
            }
        }
    }

    /// Flags its drop.
    struct Flag(Arc<AtomicUsize>);
    impl Drop for Flag {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The module says a waker may drop the read it wakes for. A read's
    /// leaf wakes the waker it is polled with as it returns pending (a
    /// leaf yielding to its executor). Advanced by the driver, the read
    /// is polled under its reader's waker, by a pointer, with the
    /// reader's borrow of it long over: the waker can drop the read
    /// while the driver is inside its poll.
    #[test]
    fn rvi_a_leaf_wakes_a_dropping_waker_while_the_driver_advances_its_read() {
        let dropped = Arc::new(AtomicUsize::new(0));
        let flag = Flag(dropped.clone());
        let seen_dropped = dropped.clone();
        let observed = Arc::new(AtomicUsize::new(usize::MAX));
        let observe = observed.clone();
        let mut polled = 0;
        let leaf: BoxStream<'static, Item> = Box::pin(stream::poll_fn(move |cx| {
            let _held = &flag;
            polled += 1;
            if polled == 1 {
                cx.waker().wake_by_ref();
                // Whether this leaf was dropped while it is being polled.
                observe.store(seen_dropped.load(Ordering::SeqCst), Ordering::SeqCst);
                return Poll::Pending;
            }
            Poll::Ready(Some(Ok(Match::new())))
        }));
        let held: Held = Arc::new(Mutex::new(Some(path(fresh(30), leaf))));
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
        let mut top = path(fresh(3), reader);
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let task = waker(count.clone());
        let mut cx = Context::from_waker(&task);
        let polled = top.as_mut().poll_next(&mut cx);
        println!(
            "PROBE rvi leaf wakes dropping waker: polled={polled:?} wakes={} leaf dropped while polled={} ",
            dropping.wakes.load(Ordering::SeqCst),
            observed.load(Ordering::SeqCst),
        );
        assert_ne!(
            observed.load(Ordering::SeqCst),
            1,
            "the read was dropped while the driver was polling it"
        );
    }
}
