//! Scratch.
use anyhow::Result;
#[path = "support/session.rs"]
mod session;
use session::Notebook;
const BASE: &str = r#"
 (claim (:c/t text) :xyz.c/t) (claim (:c/i integer) :xyz.c/i) (claim (:c/n natural) :xyz.c/n)
 (claim (:c/f float) :xyz.c/f) (claim (:c/k keyword) :xyz.c/k) (claim (:c/e entity) :xyz.c/e)
 (claim (:out/a* any) :xyz.out/a)
 (claim (:rule/quarantined* entity) :dialog.rule/quarantined)
 (assert (c:1 :c/i 1)) (assert (c:2 :c/t "tt")) (assert (c:3 :c/k :kk)) (assert (c:4 :c/n 4))
 (assert (c:5 :c/f 5.5)) (assert (c:6 :c/e c:1)) (assert (c:7 :c/e c:2)) (assert (c:8 :c/e c:6)) (assert (c:9 :c/e c:7))"#;
#[dialog_common::test]
async fn it_probes() -> Result<()> {
    let types = [":c/t ?v", ":c/i ?v", ":c/k ?v", ":c/n ?v", ":c/f ?v"];
    let mut sets: Vec<(String, Vec<String>, String)> = Vec::new();
    for a in types { for b in types { if a != b {
        for (head, star) in [("{:m ?v}", "*"), ("?v", "*"), ("{:m ?v}", ""), ("?v", "")] {
            let d = |t: &str| format!("(concept (?x :k/b{star} {head}) (?x {t}))");
            let r = format!("(concept (?x :k/b{star} {head}) (?x :c/e ?y) (?y :k/b{star} {head}))");
            let s = format!("(select (?x :k/b{star} {head}))");
            sets.push((format!("plain {head}{star} {a} {b}"), vec![d(a), d(b)], s.clone()));
            sets.push((format!("cycle {head}{star} {a} {b}"), vec![d(a), r, d(b)], s));
        }
        sets.push((format!("deduce {a} {b}"), vec![format!("(deduce (?x :out/a* ?v) (?x {a}))"), format!("(deduce (?x :out/a* ?v) (?x {b}))")], "(select (?x :out/a* ?v))".into()));
        sets.push((format!("typed {a} {b}"), vec!["(concept (?x :k/c* {:m ?v}) (?x :c/i ?v))".into(), "(concept (?x :k/c* {:m ?v}) (?x :c/t ?v))".into(), format!("(deduce (?x :out/a* ?v) (?x :k/c* {{:m ?v}}))"), format!("(deduce (?x :out/a* ?v) (?x {b}))")], "(select (?x :out/a* ?v))".into()));
    }}}
    for (name, set, select) in sets {
        let mut n = Notebook::open().await?;
        n.submit(BASE).await?;
        let mut refused = Vec::new();
        for d in &set { if let Err(e) = n.submit(d).await { refused.push(format!("{e:#}").chars().take(140).collect::<String>()); } }
        let rows = match n.submit(&select).await { Ok(r) => format!("{:?}", r.0), Err(e) => format!("ERR {e:#}").chars().take(200).collect() };
        let aside = match n.submit("(select (?r :rule/quarantined* ?v))").await { Ok(r) => r.0.len(), Err(_) => 99 };
        println!("PROBE {name} | rows {rows} | aside {aside} | refused {refused:?}");
    }
    Ok(())
}
