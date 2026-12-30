//! Seed 304 of #2562, on two replicas that installed its rules in the
//! other order.
use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :k/s :the app.ks :as {text text})
    (concept :r/up :the app.r/up :as entity) (concept :r/from :the app.r/from :as text)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";
const FACTS: &str = r#"(assert (p:2 :r/up p:1)) (assert (p:3 :r/up p:0)) (assert (p:0 :r/from "yes"))
    (assert (p:2 :r/from "open")) (assert (p:0 :k/s {"b" "open"})) (assert (p:1 :k/s {"a" "yes"}))
    (assert (p:2 :k/s {"a" "shut"})) (assert (p:2 :k/s {"b" "shut"}))"#;
const C: &str = r#"(rule (deduce (?p :k/s {"c" ?t})) (?p :r/from ?t) (?p :k/s {"b" "shut"}))"#;
const K: &str = "(rule (deduce (?p :k/s {?k ?t})) (?p :r/up _) (?p :k/s {?k ?t}))";

async fn said(notebook: &mut Notebook) -> Result<String> {
    let (mut aside, _) = notebook.submit("(select (?r :rule/quarantined* ?c))").await?;
    let (mut rows, _) = notebook.submit("(select (?p :k/s {?k ?v}))").await?;
    aside.sort(); rows.sort();
    let c = rows.iter().any(|row| row.contains("p:2") && row.contains("\"c\""));
    Ok(format!("{} rows, p:2 c {}, aside {}", rows.len(), c, aside.iter().map(|r| r[..14].to_string()).collect::<Vec<_>>().join(",")))
}

async fn pull(to: &Notebook) -> Result<()> {
    to.branch.pull(dialog_repository::Download::MinimalRanges).perform(&to.operator).await?;
    Ok(())
}

#[tokio::test]
async fn zz_two_orders() -> Result<()> {
    // `late`: whether the two sync once each holds both, or once each holds one.
    for late in [true, false] {
        for (first, second, name) in [(C, K, "c then k"), (K, C, "k then c")] {
            let (mut one, mut other) = Notebook::open_two().await?;
            other.branch.set_upstream(&one.branch).perform(&other.operator).await?;
            one.submit(CLAIMS).await?;
            one.submit(FACTS).await?;
            pull(&other).await?;
            other.submit(CLAIMS).await?;
            one.submit(first).await?;
            other.submit(second).await?;
            if late {
                one.submit(second).await?;
                other.submit(first).await?;
            }
            println!("ZZO late {late} one: {name}");
            println!("ZZO   before  one {} | other {}", said(&mut one).await?, said(&mut other).await?);
            pull(&other).await?;
            println!("ZZO   other pulled {}", said(&mut other).await?);
            let pushed = other.branch.push().perform(&other.operator).await;
            println!("ZZO   pushed {}", pushed.is_ok());
            one.branch.refresh(&one.operator).await?;
            println!("ZZO   after   one {} | other {}", said(&mut one).await?, said(&mut other).await?);
        }
    }
    Ok(())
}
