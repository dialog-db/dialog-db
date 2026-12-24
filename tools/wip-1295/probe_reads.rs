use dialog_corpus::Statement as _;
use dialog_notation::{Analyzer, Step, check};
#[path = "support/session.rs"]
mod session;
use session::Notebook;
const CLAIMS: &str = r#"
 (claim (:c/s [:done :todo]) :xyz.c/s) (claim (:c/r [:todo :done]) :xyz.c/r) (claim (:c/d [:done]) :xyz.c/d) (claim (:c/h [:done :huge]) :xyz.c/h)
 (claim (:c/a any) :xyz.c/a) (claim (:c/i integer) :xyz.c/i) (claim (:c/n natural) :xyz.c/n) (claim (:c/t text) :xyz.c/t) (claim (:c/f float32) :xyz.c/f)
 (claim (:out/s* [:done :todo]) :xyz.out/s) (claim (:out/i* integer) :xyz.out/i) (claim (:out/yes boolean) :xyz.out/yes)
 (assert (c:1 :c/s :done)) (assert (c:1 :c/r :todo)) (assert (c:1 :c/d :done)) (assert (c:1 :c/h :huge)) (assert (c:1 :c/a :done))
 (assert (c:1 :c/i 4)) (assert (c:1 :c/n 4)) (assert (c:1 :c/t "t")) (assert (c:1 :c/f 0.1))"#;
#[dialog_common::test]
async fn probe() -> anyhow::Result<()> {
    let w = "(deduce (?t :out/s* ?v) (?t :k/w ?v))";
    let r = "(concept (?x :k/r {:a ?v}) (?x :k/w ?v))";
    let ws = "(deduce (?t :out/s* ?v) (?t :k/w* ?v))";
    let s = "(concept (?x :k/w ?v) (?x :c/s ?v))";
    let two = |a: &str, b: &str| vec![format!("(concept (?x :k/w* ?v) (?x :c/{a} ?v))"), format!("(concept (?x :k/w* ?v) (?x :c/{b} ?v))"), ws.to_string()];
    let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let cases: Vec<(&str, Vec<String>, &str)> = vec![
        ("enum member", v(&[s, r]), "(select (?t :k/r ?v))"),
        ("enum write", v(&[s, w]), "(select (?t :out/s* ?v))"),
        ("enum chain member", v(&[s, "(concept (?x :k/c ?v) (?x :k/w ?v))", "(concept (?x :k/r {:a ?v}) (?x :k/c ?v))"]), "(select (?t :k/r ?v))"),
        ("enum chain write", v(&[s, "(concept (?x :k/c ?v) (?x :k/w ?v))", "(deduce (?t :out/s* ?v) (?t :k/c ?v))"]), "(select (?t :out/s* ?v))"),
        ("member then write", v(&[s, r, "(deduce (?t :out/s* ?v) (?t :k/r {:a ?v}))"]), "(select (?t :out/s* ?v))"),
        ("member of member", v(&[s, r, "(concept (?x :k/q {:b ?v}) (?x :k/r {:a ?v}))"]), "(select (?t :k/q ?v))"),
        ("narrow write", v(&["(concept (?x :k/w ?v) (?x :c/d ?v))", w]), "(select (?t :out/s* ?v))"),
        ("wide write", v(&["(concept (?x :k/w ?v) (?x :c/h ?v))", w]), "(select (?t :out/s* ?v))"),
        ("any write", v(&["(concept (?x :k/w ?v) (?x :c/a ?v))", w]), "(select (?t :out/s* ?v))"),
        ("tied write", v(&[s, "(deduce (?t :out/s* ?u) (?t :k/w ?v) (?u = ?v))"]), "(select (?t :out/s* ?v))"),
        ("two defs same reorder", two("s", "r"), "(select (?t :out/s* ?v))"),
        ("two defs narrow", two("s", "d"), "(select (?t :out/s* ?v))"),
        ("two defs wide", two("s", "h"), "(select (?t :out/s* ?v))"),
        ("two defs text", two("s", "t"), "(select (?t :out/s* ?v))"),
        ("two defs member", vec![two("s","r")[0].clone(), two("s","r")[1].clone(), "(concept (?x :k/r* {:a ?v}) (?x :k/w* ?v))".into()], "(select (?t :k/r* ?v))"),
        ("body two enums", v(&["(concept (?x :k/w ?v) (?x :c/s ?v) (?x :c/d ?v))", w]), "(select (?t :out/s* ?v))"),
        ("body two enums member", v(&["(concept (?x :k/w ?v) (?x :c/s ?v) (?x :c/d ?v))", r]), "(select (?t :k/r ?v))"),
        ("body enum+any", v(&["(concept (?x :k/w ?v) (?x :c/s ?v) (?x :c/a ?v))", w]), "(select (?t :out/s* ?v))"),
        ("body enum+any member", v(&["(concept (?x :k/w ?v) (?x :c/s ?v) (?x :c/a ?v))", r]), "(select (?t :k/r ?v))"),
        ("record enum elected", v(&["(concept (?x :k/w ?v) (?x :c/s ?v))", "(concept (?x :k/r {:a (last ?v)}) (?x :k/w ?v))"]), "(select (?t :k/r ?v))"),
        ("num pair", v(&["(concept (?x :k/w ?v) (?x :c/n ?v))", "(deduce (?t :out/yes true) (?t :k/w ?v) (?t :c/i ?v))"]), "(select (?t :out/yes ?v))"),
        ("num pair tied", v(&["(concept (?x :k/w ?v) (?x :c/n ?v))", "(deduce (?t :out/yes true) (?t :k/w ?v) (?t :c/i ?v) (?v = 4))"]), "(select (?t :out/yes ?v))"),
        ("num pair claims tied", v(&["(deduce (?t :out/yes true) (?t :c/n ?v) (?t :c/i ?v) (?v = 4))"]), "(select (?t :out/yes ?v))"),
        ("num pair rewritten", v(&["(concept (?x :k/w ?v) (?x :c/n ?v))", "(deduce (?t :out/yes true) (?t :k/w 4) (?t :c/i 4))"]), "(select (?t :out/yes ?v))"),
        ("num pair rewritten2", v(&["(concept (?x :k/w ?v) (?x :c/n ?v))", "(deduce (?t :out/yes true) (?t :k/w ?v) (?t :c/i ?w) (?v = 4) (?w = 4))"]), "(select (?t :out/yes ?v))"),
        ("text&int", v(&["(concept (?x :k/w ?v) (?x :c/i ?v))", "(deduce (?t :out/yes true) (?t :k/w ?v) (?t :c/t ?v))"]), "(select (?t :out/yes ?v))"),
        ("count beside concept", v(&["(concept (?x :k/w ?v) (?x :c/i ?v))", "(deduce (?t :out/yes true) (?t :out/i* (count ?n)) (?t :k/w ?n))"]), "(select (?t :out/yes ?v))"),
        ("float cmp", v(&["(concept (?x :k/f ?v) (?x :c/f ?v))", "(deduce (?t :out/yes true) (?t :k/f ?v) (?v > 0.1))"]), "(select (?t :out/yes ?v))"),
        ("float member", v(&["(concept (?x :k/f ?v) (?x :c/f ?v))", "(concept (?t :k/r {:m ?v}) (?t :k/f ?v))", "(deduce (?t :out/yes true) (?t :k/r {:m ?v}))"]), "(select (?t :out/yes ?v))"),
        ("text member", v(&["(concept (?x :k/f ?v) (?x :c/t ?v))", "(concept (?t :k/r {:m ?v}) (?t :k/f ?v))", "(deduce (?t :out/yes true) (?t :k/r {:m ?v}))"]), "(select (?t :out/yes ?v))"),
    ];
    for (label, docs, read) in cases {
        let n = docs.len();
        let mut orders: Vec<Vec<usize>> = vec![vec![]];
        for i in 0..n { orders = orders.into_iter().flat_map(|o| (0..=i).map(move |at| { let mut o = o.clone(); o.insert(at, i); o })).collect(); }
        let mut seen: std::collections::BTreeMap<String, Vec<String>> = Default::default();
        for o in &orders {
            let text = o.iter().map(|i| docs[*i].as_str()).collect::<Vec<_>>().join(" ");
            let mut a = Analyzer::new()?; check(&mut a, CLAIMS); let c = check(&mut a, &text);
            let mut ids: Vec<String> = c.steps().iter().filter_map(|s| match s { Step::Deduce(r) => Some(r.this().to_string()[..12].to_string()), _ => None }).collect(); ids.sort();
            let mut nb = Notebook::open().await?; nb.submit(CLAIMS).await?;
            let out = match nb.submit(&text).await { Err(e) => format!("REFUSED {:.230}", format!("{e:?}").replace('\n', " ")), Ok(_) => format!("{ids:?} {:?}", nb.submit(read).await.map(|r| r.0)) };
            seen.entry(out).or_default().push(format!("{o:?}"));
        }
        // the definitions one document each, reads last
        if n == 3 { for o in [[0, 1, 2], [1, 0, 2]] {
            let mut nb = Notebook::open().await?; nb.submit(CLAIMS).await?; let mut bad = None;
            for i in o { if let Err(e) = nb.submit(&docs[i]).await { bad = Some(format!("{i}: {:.200}", format!("{e:?}").replace('\n', " "))); break; } }
            let out = match bad { Some(b) => format!("DOCS REFUSED {b}"), None => format!("DOCS {:?}", nb.submit(read).await.map(|r| r.0)) };
            seen.entry(out).or_default().push(format!("{o:?}"));
        } }
        for (out, at) in seen { println!("@ {label} | {out} | {}", if at.len() == orders.len() { "all".into() } else { at.join(" ") }); }
    }
    for (label, text) in [("one", "(concept (?x :k/f ?v) (?x :c/f ?v)) (deduce (?t :out/yes true) (?t :k/f ?v) (?v > 0.1))"), ("two", "(concept (?x :k/f ?v) (?x :c/t ?v)) (concept (?t :k/r {:m ?v}) (?t :k/f ?v)) (deduce (?t :out/yes true) (?t :k/r {:m ?v}))"), ("three", "(concept (?x :k/f ?v) (?x :c/f ?v)) (concept (?t :k/r {:m ?v}) (?t :k/f ?v))"), ("effect", "(concept (?x :k/f ?v) (?x :c/t ?v)) (concept (?t :k/r {:m ?v}) (?t :k/f ?v)) (effect (?t :k/r {:m ?v}) :name :app/e (assert (?t :out/yes true)))")] {
        let mut a = Analyzer::new()?; check(&mut a, CLAIMS); let c = check(&mut a, text);
        for s in c.steps() { let mut ch = dialog_corpus::Changes::new(); let id = match s { Step::Deduce(r) => { let i = r.this(); (**r).clone().assert(&mut ch); i.to_string() } Step::Induce(r) => { let i = r.this(); r.clone().assert(&mut ch); i.to_string() } o => { println!("$ {label} other {o:?}"); continue } };
            println!("$ {label} {id} {ch:?}"); }
    }
    Ok(())
}
