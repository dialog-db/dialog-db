
#[cfg(test)]
mod review_probes {
    use super::*;
    use dialog_corpus::identity::SYMBOL;
    use futures_util::StreamExt;
    use futures_util::future::try_join_all;
    use futures_util::stream::{self, BoxStream};
    use futures_util::task::{ArcWake, waker};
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

    /// One read of each concept of `path`, each inside the one before,
    /// the innermost reading `bottom`.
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

    struct Count(AtomicUsize);
    impl ArcWake for Count {
        fn wake_by_ref(arc: &Arc<Self>) {
            arc.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Polls `rows` to its first item; an error where it is pending with
    /// no wake registered (a lost wakeup: nothing here waits on I/O).
    fn first(mut rows: BoxStream<'static, Item>) -> Result<Option<Item>, String> {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let mut cx = Context::from_waker(&w);
        for polls in 1..=10_000 {
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(item) => return Ok(item),
                Poll::Pending => {
                    if count.0.swap(0, Ordering::SeqCst) == 0 {
                        return Err(format!("pending after {polls} polls with no wake: hangs"));
                    }
                }
            }
        }
        Err("busy".into())
    }

    /// An acyclic descent reading a shared concept X under each of 40
    /// distinct callers: c0 > X > c1 > X > ... (each X read is a separate
    /// read, of one concept, whose input is the next caller).
    #[test]
    fn probe_shared_concept_under_distinct_callers() {
        let x = concept(1_000_000);
        let mut descent = Vec::new();
        for at in 0..40 {
            descent.push(concept(at));
            descent.push(x.clone());
        }
        let got = first(path(descent, one()));
        eprintln!("PROBE shared X under 40 callers: {got:?}");
    }

    /// A read deep enough to be handed to the driver, under a join of
    /// `width` reads polled through `try_join_all` (which keeps a
    /// FuturesOrdered beyond 30).
    #[test]
    fn probe_hand_off_under_a_join() {
        for width in [30usize, 31] {
            let mut seed = 0;
            let mut next = || {
                seed += 1;
                concept(seed)
            };
            let children: Vec<BoxStream<'static, Item>> = (0..width)
                .map(|_| path((0..20).map(|_| next()).collect(), one()))
                .collect();
            let joined: BoxStream<'static, Item> = Box::pin(stream::once(async move {
                let rows = try_join_all(children.into_iter().map(|mut child| async move {
                    child.next().await.expect("a row")
                }))
                .await?;
                assert_eq!(rows.len(), width);
                Ok(Match::new())
            }));
            let top = path((0..4).map(|_| next()).collect(), joined);
            let got = first(top);
            eprintln!("PROBE hand-off under try_join_all of {width}: {got:?}");
        }
    }
}
