s=open('/CHECKOUT/rust/dialog-notation/tests/election.rs').read()
s='#![allow(dead_code)]\n'.join(['',s]) if False else s
s=s.replace('#![allow(deprecated)]','#![allow(deprecated, dead_code)]',1)
s+='''
#[dialog_common::test]
async fn zz_bench() -> Result<()> {
    for (kind, witnesses) in [("one layer", vec!["(assert (n:0 :n/z* 1))"]), ("layers differ", vec!["(assert (n:0 :n/z* 1))", "(assert (n:0 :n/z* 2 :in :session))"])] {
        for size in [100usize, 990] {
            let mut replica = Replica::open(r#"(claim (:n/w* text) :app.n/w)
(claim (:n/z* integer) :app.n/z)
(claim (:n/next* entity) :app.n/next)
(claim (:h/r* text) :demo.h/r)
(deduce (?t :h/r* ?x) (?t :n/w* ?x :in _) (?t :n/z* _ :in _))
(deduce (?t :h/r* ?x) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _))"#).await?;
            let mut text = String::from("(assert (n:0 :n/w* \\"v\\"))");
            for w in &witnesses { text.push_str(w); }
            for at in 1..size { text.push_str(&format!("(assert (n:{at} :n/next* n:{}))", at - 1)); }
            replica.write(&text).await?;
            let start = std::time::Instant::now();
            let mut kept = Kept::open(&replica, "(select (?t :h/r* ?x))").await?;
            let open = start.elapsed();
            let (mut leaf, mut undo) = (Vec::new(), Vec::new());
            for turn in 0..5 {
                for (write, into) in [("assert", &mut leaf), ("retract", &mut undo)] {
                    replica.write(&format!("({write} (n:{} :n/next* n:0))", 5000 + turn)).await?;
                    let start = std::time::Instant::now();
                    let rows = kept.poll(&replica).await?.len();
                    into.push(start.elapsed());
                    assert_eq!(rows, size + usize::from(write == "assert"));
                }
            }
            leaf.sort(); undo.sort();
            println!("BENCH {kind} {size}: open {open:?}, add {:?}, retract {:?}", leaf[2], undo[2]);
        }
    }
    Ok(())
}
'''
open('/CHECKOUT/rust/dialog-notation/tests/zz_bench.rs','w').write(s)
