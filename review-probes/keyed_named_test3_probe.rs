use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const BASE: &str = r#"(claim (:list/lead {text entity}) {:the :xyz.list.lead :cardinality :one})
(claim (:lead/b entity) {:the :xyz.list.lead/b :cardinality :one})
(claim (:todo/title text) :xyz.todo/title)
(assert (list:todos :list/lead {"b" todo:a}))
(assert (todo:z :todo/title "z"))
(assert (todo:c :todo/title "c"))"#;

#[dialog_common::test]
async fn probe() -> Result<()> {
    for rules in [
        r#"(deduce (list:todos :lead/b ?t) (?t :todo/title "z"))"#,
        r#"(deduce (list:todos :list/lead {"b" ?t}) (?t :todo/title "c"))"#,
        r#"(deduce (list:todos :lead/b (max ?t)) (?t :todo/title "z"))"#,
        r#"(deduce (list:todos :list/lead {"b" (max ?t)}) (?t :todo/title "c"))"#,
        r#"(deduce (list:todos :lead/b todo:z) (todo:z :todo/title "z"))"#,
        r#"(deduce (list:todos :list/lead {"b" todo:c}) (todo:c :todo/title "c"))"#,
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(BASE).await?;
        let outcome = notebook.submit(rules).await;
        println!("PROBE {rules}\n  => {:?}", outcome.as_ref().map(|(a, d)| (a, d.len())).map_err(|e| format!("{e:#}")));
        if outcome.is_ok() {
            for select in [
                r#"(select (list:todos :list/lead {"b" ?r}))"#,
                "(select (list:todos :lead/b ?r))",
            ] {
                println!("  {select} => {:?}", notebook.submit(select).await.map(|(a, _)| a).map_err(|e| format!("{e:#}")));
            }
        }
    }
    Ok(())
}
