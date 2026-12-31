
/// The same space pulled with the weighing and without.
#[dialog_common::test]
async fn w2767_pairs() -> Result<()> {
    use std::sync::atomic::Ordering::SeqCst;
    let of = |name: &str, or: usize| std::env::var(name).ok().and_then(|is| is.parse().ok()).unwrap_or(or);
    let (cells, times) = (of("W_CELLS", 300), of("W_TIMES", 8));
    let (_, packed) = SHARED[of("W_SPACE", 0)];
    for meet in [("plain/note", true, 0), (LABEL, true, 0), (TEXT, true, 0), (TEXT, true, 12), (TEXT, false, 0)] {
        for order in [Order::Together, Order::LastFirstAlone] {
            let mut all = vec![];
            for time in 0..times {
                // Of this one test alone in its process.
                let mut two = vec![];
                for off in [true, true, false] {
                    crate::W_OFF.store(off, SeqCst);
                    crate::W_AT.store(time * 1000, SeqCst);
                    two.push(meets(packed, cells, meet, order).await?);
                }
                assert_eq!(two[0], two[1], "one space is counted the same twice");
                all.push((two[1].clone(), two[2].clone()));
            }
            let more = all.iter().filter(|(off, on)| on.len() > off.len()).count();
            let blocks = all.iter().filter(|(off, on)| on != off).count();
            println!("WP {cells} cells {meet:?} {order:?}: {more} of {times} wait more, {blocks} differ {all:?}");
        }
    }
    Ok(())
}
