//! Reviewer probes (temporary).
use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(answers)
}

/// One rule concludes entry "z" by its text key, another concludes
/// entries by a variable key, "z" among them.
const MIXED: &str = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/pinned text) :xyz.todo/pinned)
(deduce (list:todos :list/item* {?title ?t})
  (?t :todo/title ?title))
(deduce (list:todos :list/item* {"z" ?t})
  (?t :todo/pinned ?x))
(concept (?l :list/zed* {:member ?r})
  (?l :list/item* {"z" ?r}))
(concept (?l :list/keyed* {:key ?k :member ?r})
  (?l :list/item* {?k ?r}))
(assert (todo:z :todo/title "z"))
(assert (todo:p :todo/pinned "yes"))
"#;

#[dialog_common::test]
async fn probe_mixed_text_and_variable_key_conclusions() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(MIXED).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let every = answers(&mut notebook, "(select (?l :list/keyed* {:key ?k :member ?r}))").await?;
    println!("every: {every:?}");
    let zed = answers(&mut notebook, "(select (?l :list/zed* {:member ?r}))").await?;
    println!("zed: {zed:?}");
    let direct = answers(&mut notebook, "(select (?l :list/item* {\"z\" ?r}))").await?;
    println!("direct: {direct:?}");
    assert_eq!(zed.len(), 2, "both members under z through a concept: {zed:?}");
    assert_eq!(direct.len(), 2, "both members under z in a select: {direct:?}");
    Ok(())
}

async fn quarantined(notebook: &mut Notebook) -> Result<Vec<String>> {
    answers(
        notebook,
        "(claim (:rule/quarantined entity) :dialog.rule/quarantined)
         (select (?r :rule/quarantined ?c))",
    )
    .await
}

/// Reader reads entry "b"; concluder concludes only entry "c" under a
/// negation of what the reader concludes. No cycle.
const READ_B: &str = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(assert (list:todos :list/item* {"b" todo:x}))
(assert (todo:x :todo/title "x"))
(assert (todo:y :todo/title "y"))
(deduce (?t :todo/done "y")
  (?l :list/item* {"b" ?t}))
"#;
const CONCLUDE_C: &str = r#"
(deduce (list:todos :list/item* {"c" ?t})
  (?t :todo/title ?x)
  (unless (?t :todo/done _)))
"#;

#[dialog_common::test]
async fn probe_text_keys_apart_are_no_cycle() -> Result<()> {
    for order in [[READ_B, CONCLUDE_C], [CONCLUDE_C, READ_B]] {
        let mut notebook = Notebook::open().await?;
        for text in order {
            let (_, diagnostics) = notebook.submit(text).await?;
            anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
        }
        let (done, d1) = notebook.submit("(select (?t :todo/done ?v))").await?;
        let (c, d2) = notebook.submit("(select (?l :list/item* {\"c\" ?t}))").await?;
        let q = quarantined(&mut notebook).await?;
        println!("done {done:?} {d1:?}\nc {c:?} {d2:?}\nquarantined {q:?}");
        assert!(q.is_empty(), "no cycle, nothing quarantined: {q:?}");
    }
    Ok(())
}

/// A collection over a domain that also holds named relations; a rule
/// concluding one text-keyed entry under a negation of a relation
/// derived from another relation of the domain.
const SHARED_DOMAIN: &str = r#"
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
(deduce (?t :todo/done "y")
  (?t :todo/title "b"))
(deduce (?t :todo/meta* {"seen" "x"})
  (?t :todo/title ?k)
  (unless (?t :todo/done _)))
"#;

#[dialog_common::test]
async fn probe_shared_domain_is_no_cycle() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(SHARED_DOMAIN).await?;
    println!("submit diagnostics {diagnostics:?}");
    let (done, d1) = notebook.submit("(select (?t :todo/done ?v))").await?;
    let (m, d2) = notebook.submit("(select (?t :todo/meta* {?k ?v}))").await?;
    let q = quarantined(&mut notebook).await?;
    println!("done {done:?} {d1:?}\nmeta {m:?} {d2:?}\nquarantined {q:?}");
    assert!(q.is_empty(), "no cycle, nothing quarantined: {q:?}");
    Ok(())
}

const SHARED_DOMAIN_PLAIN: &str = r#"
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(assert (todo:x :todo/title "b"))
(deduce (?t :todo/meta* {"seen" ?k})
  (?t :todo/title ?k))
"#;

#[dialog_common::test]
async fn probe_shared_domain_plain() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(SHARED_DOMAIN_PLAIN).await?;
    println!("submit diagnostics {diagnostics:?}");
    let r = std::panic::AssertUnwindSafe(notebook.submit("(select (?t :todo/meta* {?k ?v}))"));
    let m = futures_util::FutureExt::catch_unwind(r).await;
    println!("meta {:?}", m.as_ref().map(|r| r.as_ref().map(|x| x.0.clone())));
    let r = std::panic::AssertUnwindSafe(notebook.submit("(select (?t :todo/title ?v))"));
    let t = futures_util::FutureExt::catch_unwind(r).await;
    println!("title {:?}", t.as_ref().map(|r| r.as_ref().map(|x| x.0.clone())));
    Ok(())
}

async fn caught(notebook: &mut Notebook, text: &str) -> String {
    let r = std::panic::AssertUnwindSafe(notebook.submit(text));
    match futures_util::FutureExt::catch_unwind(r).await {
        Ok(Ok((rows, d))) => format!("rows {rows:?} diags {:?}", d.iter().map(|d| d.message.clone()).collect::<Vec<_>>()),
        Ok(Err(e)) => format!("error {e}"),
        Err(_) => "PANIC (spoken check)".to_string(),
    }
}

#[dialog_common::test]
async fn probe_shared_domain_answers() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(SHARED_DOMAIN).await?;
    println!("submit diagnostics {diagnostics:?}");
    for s in [
        "(select (?t :todo/meta* {?k ?v}))",
        "(select (?t :todo/meta* {?k ?v}))",
        "(select (?t :todo/done ?v))",
        "(claim (:rule/quarantined entity) :dialog.rule/quarantined) (select (?r :rule/quarantined ?c))",
    ] {
        println!("{s} => {}", caught(&mut notebook, s).await);
    }
    // fresh notebook, done read first
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(SHARED_DOMAIN).await?;
    assert!(diagnostics.is_empty());
    println!("fresh done first => {}", caught(&mut notebook, "(select (?t :todo/done ?v))").await);
    Ok(())
}
