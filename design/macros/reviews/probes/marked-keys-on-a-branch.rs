use dialog_notation::syntax_rules::check;
use dialog_notation::{Analyzer, Step, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
#[tokio::test]
async fn follow() -> anyhow::Result<()> {
    let claims = "(claim (:app/name text) :demo.app/name)(claim (:app/nick (option text)) :demo.app/nick)(claim (:app/tags* text) :demo.app/tags)(claim (:app/x text) :demo.app/x)(claim (:app/card {:name text :nick (option text)}) :demo.app/card)";
    let m = |t: &str| format!("(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `(app/p {{:who ?p :name ?name :nick (option ?nick)}})))");
    let use2 = "(app/p {:who person:ada :name \"Ada\" :nick \"A\"})(app/p {:who person:bob :name \"Bob\"})";
    let facts = "(assert (person:c :app/name \"C\"))(assert (person:d :app/name \"D\" :app/nick \"d\"))";
    let q = "(select (?p :app/name ?n)) (select (?p :app/nick ?n)) (select (?p :app/x ?n)) (select (?p :app/tags* ?n)) (select (?p :app/card ?n))";
    let i = "(induce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/x ?m) (?t :app/tags* (option ?n))}})";
    let d = "(deduce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/card {:name ?m :nick (option ?n)})}})";
    for (name, texts) in [
        ("macro marks always-there", vec![m("(assert (?p :app/name (option ?name)))"), use2.into()]),
        ("hand option constant, required claim", vec!["(assert (person:ada :app/name (option \"Ada\")))".into()]),
        ("hand option constant, optional claim", vec!["(assert (person:ada :app/nick (option \"Ada\")))".into()]),
        ("starred claim", vec![m("(assert (?p :app/name ?name :app/tags* (option ?nick)))"), use2.into()]),
        ("run in option", vec!["(deduce (?f :syntax/expansion* `(assert (?p :app/name ?name :app/x (option ?name)))) (?f :syntax/form `(app/p {:who ?p :name ?name :nick (option ?_nick)})))".into(), use2.into()]),
        ("hand induce into required", vec!["(induce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/tags* ?m) (?t :app/x (option ?n))}})".into(), facts.into()]),
        ("hand induce starred", vec![i.into(), facts.into()]),
        ("macro induce starred", vec![m(i), use2.into(), facts.into()]),
        ("hand deduce record", vec![d.into(), facts.into()]),
        ("macro deduce record", vec![m(d), "(app/p {:who person:ada :name \"Ada\"})".into(), facts.into()]),
        ("set of asserts", vec![m("#{(assert (?p :app/name ?name)) (assert (?p :app/nick (option ?nick)))}"), use2.into()]),
        ("two rules alike", vec![m("(assert (?p :app/name ?name))") + "(deduce (?f :syntax/expansion* `(assert (?p :app/nick ?nick))) (?f :syntax/form `(app/p {:who ?p :nick ?nick ... _})))", use2.into()]),
        ("stored, then claim retyped", vec!["(claim (:new/k (option text)) :new.k/one)".into(), m("(assert (?p :app/name ?name :new/k (option ?nick)))"), "(claim (:new/k text) :new.k/one)".into(), use2.into()]),
    ] {
        println!("%% {name}");
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut a = Analyzer::new()?;
        for t in std::iter::once(claims.to_string()).chain(texts).chain([q.to_string()]) {
            match check(&a, &branch, &t, &op).await {
                Err(e) => println!("   ERR {e}"),
                Ok(c) => {
                    for d in c.diagnostics() { println!("   {} {}", if d.refusal.is_some() { "REFUSED" } else { "warned" }, d.message.chars().take(330).collect::<String>()); }
                    for s in c.steps() { if let Step::Deduce(r) = s { println!("   rule {}", r.this()); } }
                    if c.refusals().next().is_some() { println!("     in {}", t.chars().take(110).collect::<String>()); continue }
                    match apply(&mut a, &branch, &c, &op).await { Err(e) => println!("   APPLY {e}"), Ok(r) => for f in r.answers.forms { match f.answered { Ok(rows) => { let s = format!("{rows:?}"); println!("   rows {}", rows.len()); let _ = s; } Err(e) => println!("   ANSWER {e}") } } }
                }
            }
        }
    }
    Ok(())
}
