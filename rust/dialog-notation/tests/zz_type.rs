//! Probe for the review of #1925: a 3 overwritten by a text, read and denied.
use anyhow::Result;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[dialog_common::test]
async fn zz_overwritten() -> Result<()> {
    for (name, claim, old, new) in [
        ("relation, one claim", "(claim (:m/q any) :xyz.m/q)", "(c:1 :m/q 3)", "(c:1 :m/q \"t\")"),
        ("relation, one claim, number", "(claim (:m/q any) :xyz.m/q)", "(c:1 :m/q 3)", "(c:1 :m/q 4)"),
        ("entry, one claim", "(claim (:m/q {keyword any}) :xyz.m.q)", "(c:1 :m/q {:a 3})", "(c:1 :m/q {:a \"t\"})"),
        ("entry, one claim, number", "(claim (:m/q {keyword any}) :xyz.m.q)", "(c:1 :m/q {:a 3})", "(c:1 :m/q {:a 4})"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submitted(&format!("{claim} (claim (:m/b* natural) :xyz.m/b)")).await?;
        notebook.submitted("(assert (c:1 :m/b* 1))").await?;
        notebook.submitted(&format!("(assert {old})")).await?;
        notebook.submitted(&format!("(assert {new})")).await?;
        let any = old.replace(":a", "_");
        let whole = if old.contains('{') { "(c:1 :m/q {?k ?v})" } else { "(c:1 :m/q ?v)" };
        for read in [
            format!("(select {whole})"),
            format!("(select {old})"),
            format!("(select (c:1 :m/b* ?v) {old})"),
            format!("(select (c:1 :m/b* ?v) (unless {old}))"),
            format!("(select (c:1 :m/b* ?v) {any})"),
            format!("(select (c:1 :m/b* ?v) (unless {any}))"),
        ] {
            let said = match notebook.submitted(&read).await {
                Ok((rows, _)) => format!("{rows:?}"),
                Err(error) => format!("REFUSED {error:#}"),
            };
            println!("YO {name} | {read} | {said}");
        }
    }
    Ok(())
}
