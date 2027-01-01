//! A fact asserted with no subject says where it goes, by a `!` or an `:in`:
//! one that says neither is most likely a command whose `!` was forgotten, and
//! is refused.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::phase::compile::compile;
use dialog_notation::phase::primitive::Definition;
use dialog_notation::{Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :todo/add :the demo.todo/add :as {:title text})
(concept :todo/title :the demo.todo/title :as text)
(concept :todo/old :the demo.todo/old :as text)
(concept :todo/heard :the demo.todo/heard :as text)
(rule (_ :todo/add! {:title ?t}) (assert (todo:heard :todo/heard* ?t)))
"#;

const STORED: &str = "(select (?e :todo/add ?v :in _))";

async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// On its own, in a rule, and as what a macro writes; and nothing beside it is
/// written.
#[dialog_common::test]
async fn it_refuses_an_assert_that_says_no_place() -> Result<()> {
    for text in [
        r#"(assert (:todo/add {:title "a"}))"#,
        r#"(assert #{(todo:1 :todo/title "beside") (:todo/add {:title "a"})})"#,
        "(rule (?t :todo/old ?title) (assert (:todo/add {:title ?title})))",
        "(induce {:when #{(?t :todo/old ?title)} :assert #{(:todo/add {:title ?title})}})",
        r#"(:todo/add {:title "a"})"#,
        r#"(rule (deduce (?f :syntax-expansion* `(assert (:todo/add {:title ?title}))))
             (?f :syntax-form `(todo/new ?title)))
           (todo/new "a")"#,
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let refused = notebook
            .submitted(&format!(r#"(assert (todo:2 :todo/title "beside")) {text}"#))
            .await;
        let refused = refused.err().with_context(|| text.to_string())?;
        assert!(
            matches!(refused.downcast_ref::<Error>(),
                Some(Error::PlaceUnsaid(_, relation)) if relation == ":todo/add"),
            "{text}: {refused:#}"
        );
        assert!(rows(&mut notebook, STORED).await?.is_empty(), "{text}");
        let beside = rows(&mut notebook, "(select (?e :todo/title ?t))").await?;
        assert!(beside.is_empty(), "{text}: {beside:?}");
    }
    Ok(())
}

/// A `!` sends it; an `:in` puts it where it says, any layer; and what a rule
/// deduces is stored nowhere.
#[dialog_common::test]
async fn it_takes_an_assert_that_says_its_place() -> Result<()> {
    let old = r#"(assert (todo:1 :todo/old "a"))"#;
    for (text, read) in [
        (
            r#"(assert (:todo/add! {:title "a"}))"#.to_string(),
            "(select (todo:heard :todo/heard* ?t))",
        ),
        (
            r#"(assert (:todo/add {:title "a"} :in :channel))"#.to_string(),
            "(select (todo:heard :todo/heard* ?t))",
        ),
        (
            r#"(assert (:todo/add {:title "a"} :in :session))"#.to_string(),
            STORED,
        ),
        (
            format!(
                "(rule (?t :todo/old ?title :in ?layer)
                   (assert (:todo/add {{:title ?title}} :in ?layer))
                   (retract (?t :todo/old ?title :in ?layer))) {old}"
            ),
            STORED,
        ),
        (
            format!(
                "(deduce {{:when #{{(?t :todo/old ?title)}} :assert #{{(:todo/title ?title)}}}}) {old}"
            ),
            "(select (?e :todo/title ?t))",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&text)
            .await
            .with_context(|| text.to_string())?;
        assert_eq!(rows(&mut notebook, read).await?.len(), 1, "{text}");
    }
    Ok(())
}

/// A rule an older build stored that writes such a fact stands: the space
/// opens and the rule writes what it did.
#[dialog_common::test]
async fn it_runs_a_stored_rule_that_says_no_place() -> Result<()> {
    let stored = "(induce {:when #{(:memory claim-one {:the :demo.todo/old :of _ :is (text ?t)})
                                   ({:relation :demo.todo/add :payload {:title ?t}} entity-from ?e)}
                           :assert #{(:memory claim-one {:the :demo.todo/add :of ?e :is {:title ?t}})}})";
    let form = dialog_notation::parse(stored)?;
    let form = form.first().context("a form")?;
    let definition = Definition::read(form).map_err(|(_, error)| error)?;
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let mut transaction = notebook.branch.transaction();
    for step in compile(&definition)?.steps {
        if let Step::Induce(rule) = step {
            transaction = transaction.assert(rule.rule);
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    notebook.reopen(&[CLAIMS])?;
    notebook
        .submit(r#"(assert (todo:1 :todo/old "a"))"#)
        .await?;
    assert_eq!(rows(&mut notebook, STORED).await?.len(), 1);
    Ok(())
}
