use dialog_notation::syntax_rules::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
#[tokio::test]
async fn optional() -> anyhow::Result<()> {
    let claims = "(claim (:a/name text) :demo.a/name)(claim (:a/nick (option text)) :demo.a/nick)(claim (:a/tags* text) :demo.a/tags)(claim (:a/pal (option entity)) :demo.a/pal)(claim (:a/age (option integer)) :demo.a/age)(claim (:a/card {:name text :nick (option text)}) :demo.a/card)(claim (:a/out text) :demo.a/out)";
    let facts = "(assert (person:a :a/name \"A\"))(assert (person:b :a/name \"B\" :a/nick \"b\"))(assert (person:c :a/nick \"c\"))(assert (person:d :a/name \"D\" :a/nick \"D\" :a/pal person:a :a/age 3))(assert (person:a :a/card {:name \"A\"}))(assert (person:b :a/card {:name \"B\" :nick \"b\"}))";
    for q in std::fs::read_to_string("/tmp/ex/opt3.txt")?.lines().filter(|l| !l.trim().is_empty()) {
        println!("%% {q}");
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut a = Analyzer::new()?;
        for (at, t) in [claims, facts].into_iter().chain(q.split(" ;; ")).enumerate() {
            match check(&a, &branch, t, &op).await {
                Err(e) => println!("   ERR {e}"),
                Ok(c) => {
                    for d in c.diagnostics() { println!("   {} {}", if d.refusal.is_some() { "REFUSED" } else { "warned" }, d.message.chars().take(230).collect::<String>()); }
                    if c.refusals().next().is_some() { continue }
                    match apply(&mut a, &branch, &c, &op).await { Err(e) => println!("   APPLY {e}"), Ok(r) => if at > 1 { for f in r.answers.forms { match f.answered { Ok(rows) => { println!("   rows {}: {}", rows.len(), format!("{rows:?}").chars().take(700).collect::<String>()); } Err(e) => println!("   ANSWER {e}") } } } }
                }
            }
        }
    }
    Ok(())
}
