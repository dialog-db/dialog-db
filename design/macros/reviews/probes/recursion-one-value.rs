use anyhow::Result;
use dialog_notation::{Analyzer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
async fn run(texts: &[&str], ask: &str) -> Result<Vec<String>> {
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let branch = repo.branch("main").open().perform(&op).await?;
    let mut analyzer = Analyzer::new()?;
    let mut rows = vec![];
    for text in texts.iter().chain([&ask]) {
        let checked = check(&analyzer, text);
        if let Some(r) = checked.refusals().next() { anyhow::bail!("{}", r.message); }
        for f in apply(&mut analyzer, &branch, &checked, &op).await?.answers.forms { rows.extend(f.answered?.iter().map(ToString::to_string)); }
    }
    rows.sort(); Ok(rows)
}
#[tokio::test]
async fn recur() -> Result<()> {
    let c = "(claim (:t/done boolean) :demo.t/done)(claim (:t/drop boolean) :demo.t/drop)(claim (:t/over* boolean) :demo.t/over)(claim (:s/done* boolean) :demo.s/done)(claim (:rule/quarantined* any) :dialog.rule/quarantined)(claim (:rule/error* any) :dialog.rule/error)";
    let f = "(assert (t:1 :t/done true)) (assert (t:2 :t/drop true)) (assert (t:1 :s/done* true))";
    let rules = "(deduce (?t :t/over* true) (?t :t/done true))(deduce (?t :t/over* true) (?t :t/drop true))(deduce (?t :t/done true) (?t :t/over* true))";
    let plain = "(deduce (?t :t/over* true) (?t :t/drop true))";
    for r in [rules, plain] { for ask in ["(select (?t :t/done ?v))", "(select (?r :rule/quarantined* ?why))", "(select (?r :rule/error* ?why))"] { println!("%% {ask} {:?}", run(&[c, r, f], ask).await); } }
    Ok(())
}
