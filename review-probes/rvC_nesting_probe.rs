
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
    /// Every item, as a task polls; Err on a pending poll with no wake.
    fn all(mut rows: BoxStream<'static, Item>) -> Result<usize, String> {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let w = waker(count.clone());
        let mut cx = Context::from_waker(&w);
        let mut items = 0;
        for polls in 1..=10_000 {
            match rows.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(item)) => {
                    item.map_err(|e| format!("{e:?}"))?;
                    items += 1;
                }
                Poll::Ready(None) => return Ok(items),
                Poll::Pending => {
                    if count.0.swap(0, Ordering::SeqCst) == 0 {
                        return Err(format!(
                            "pending after {polls} polls and {items} items with nothing to wake it: hangs"
                        ));
                    }
                }
            }
        }
        Err("busy".into())
    }

    fn wide_join(width: usize, seed: &mut usize) -> BoxStream<'static, Item> {
        let children: Vec<BoxStream<'static, Item>> = (0..width)
            .map(|_| {
                path(
                    (0..20)
                        .map(|_| {
                            *seed += 1;
                            concept(*seed)
                        })
                        .collect(),
                    one(),
                )
            })
            .collect();
        Box::pin(stream::once(async move {
            try_join_all(
                children
                    .into_iter()
                    .map(|mut c| async move { c.next().await.expect("a row") }),
            )
            .await?;
            Ok(Match::new())
        }))
    }

    /// A read handed over beneath a join of woken children (try_join_all
    /// of 31), beside a branch of a `select` that yields in the same poll:
    /// the driver returns the row and lets the handed reads go, waking
    /// nothing; the join never polls them again.
    #[test]
    fn probe_let_go_under_select_loses_the_wake() {
        for width in [30usize, 31] {
            let mut seed = 0;
            let left = wide_join(width, &mut seed);
            let selected: BoxStream<'static, Item> = Box::pin(stream::select(left, one()));
            let top = path(
                (0..4)
                    .map(|k| concept(1_000_000 + width * 10 + k))
                    .collect(),
                selected,
            );
            eprintln!(
                "PROBE let_go under select, join of {width}: {:?}",
                all(top)
            );
        }
    }

    /// Same, under the `stream_select!` the disjunction and the concept
    /// read's fold-and-plan merge use.
    #[test]
    fn probe_let_go_under_stream_select_macro() {
        let mut seed = 5_000;
        let left = wide_join(31, &mut seed);
        let right = one();
        let selected: BoxStream<'static, Item> =
            Box::pin(crate::stream::stream_select!(left, right));
        let top = path((0..4).map(|k| concept(2_000_000 + k)).collect(), selected);
        eprintln!("PROBE let_go under stream_select!: {:?}", all(top));
    }

    /// One concept's read nested directly in a read of the same concept,
    /// a read beneath them, 50 deep.
    #[test]
    fn probe_concept_nesting_its_own_identity_once() {
        let x = concept(9_000);
        let mut p: Vec<Identity> = (0..50).map(|k| concept(3_000_000 + k)).collect();
        p.push(x.clone());
        p.push(x.clone());
        p.push(concept(9_001));
        eprintln!("PROBE X nested in X under 50: {:?}", all(path(p, one())));
    }
}
