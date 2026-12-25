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
    let c = "(claim (:t/done boolean) :demo.t/done)(claim (:t/drop boolean) :demo.t/drop)(claim (:t/over* boolean) :demo.t/over)(claim (:s/done* boolean) :demo.s/done)";
    let f = "(assert (t:1 :t/done true)) (assert (t:2 :t/drop true)) (assert (t:1 :s/done* true))";
    for (rules, asks) in [
        ("(deduce (?t :t/over* true) (?t :t/done true))(deduce (?t :t/over* true) (?t :t/drop true))(deduce (?t :t/done true) (?t :t/over* true))", ["(select (?t :t/done ?v))","(select (?t :t/over* ?v))"]),
        ("(deduce (?t :t/over* true) (?t :t/drop true))(deduce (?t :t/done true) (?t :t/over* true))", ["(select (?t :t/done ?v))","(select (?t :t/over* ?v))"]),
        ("(deduce (?t :t/over* true) (?t :s/done* true))(deduce (?t :t/over* true) (?t :t/drop true))(deduce (?t :s/done* true) (?t :t/over* true))", ["(select (?t :s/done* ?v))","(select (?t :t/over* ?v))"]),
        ("(deduce (?t :s/done* true) (?t :s/done* true))(deduce (?t :s/done* true) (?t :t/drop true))", ["(select (?t :s/done* ?v))","(select (?t :t/drop ?v))"]),
        ("(deduce (?t :t/done true) (?t :t/done true))(deduce (?t :t/done true) (?t :t/drop true))", ["(select (?t :t/done ?v))","(select (?t :t/drop ?v))"]),
    ] { for ask in asks { println!("%% {rules}\n   {ask} {:?}", run(&[c, rules, f], ask).await); } }
    Ok(())
}
