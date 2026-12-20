//! A retraction by pattern, `(retract (s :a _))`: a retraction at the top
//! level with no premise whose fact holds `_`, as its entity or a value,
//! retracts every stored fact it matches, each field on its own (target
//! notation C4, migration step 5).

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim (:todo/tag* text) :app.todo/tag)
                      (claim (:todo/title text) :app.todo/title)";

/// Two tags and a title on `todo:1`, a tag on `todo:2`.
async fn seeded() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{CLAIMS}
               (assert (todo:1 :todo/tag* "a"))
               (assert (todo:1 :todo/tag* "b"))
               (assert (todo:2 :todo/tag* "a"))
               (assert (todo:1 :todo/title "t"))"#
        ))
        .await?;
    Ok(notebook)
}

/// What `retract` leaves: every tag and title, sorted.
async fn after(retract: &str) -> Result<Vec<String>> {
    let mut notebook = seeded().await?;
    notebook.submit(&format!("{CLAIMS} {retract}")).await?;
    let mut rows = notebook
        .submit(&format!(
            "{CLAIMS} (select (?t :todo/tag* ?x)) (select (?t :todo/title ?x))"
        ))
        .await?
        .0;
    rows.sort();
    Ok(rows)
}

/// `_` as the value retracts every value the entity holds, and nothing of
/// any other entity.
#[dialog_common::test]
async fn it_retracts_every_value_of_an_entity() -> Result<()> {
    assert_eq!(
        after("(retract (todo:1 :todo/tag* _))").await?,
        [r#"(todo:1 :todo/title "t")"#, r#"(todo:2 :todo/tag* "a")"#]
    );
    Ok(())
}

/// `_` as the entity retracts the value from every entity holding it.
#[dialog_common::test]
async fn it_retracts_a_value_from_every_entity() -> Result<()> {
    assert_eq!(
        after(r#"(retract (_ :todo/tag* "a"))"#).await?,
        [r#"(todo:1 :todo/tag* "b")"#, r#"(todo:1 :todo/title "t")"#]
    );
    Ok(())
}

/// `_` as both retracts every fact of the relation.
#[dialog_common::test]
async fn it_retracts_every_fact_of_a_relation() -> Result<()> {
    assert_eq!(
        after("(retract (_ :todo/tag* _))").await?,
        [r#"(todo:1 :todo/title "t")"#]
    );
    Ok(())
}

/// Each field is retracted on its own: an entity holding one field and
/// not the other has the one it holds retracted, where a read of both
/// would match nothing.
#[dialog_common::test]
async fn it_retracts_each_field_on_its_own() -> Result<()> {
    assert_eq!(
        after("(retract (todo:1 :todo/tag* _ :todo/title _))").await?,
        [r#"(todo:2 :todo/tag* "a")"#]
    );
    assert_eq!(
        after("(retract (todo:2 :todo/tag* _ :todo/title _))").await?,
        [
            r#"(todo:1 :todo/tag* "a")"#,
            r#"(todo:1 :todo/tag* "b")"#,
            r#"(todo:1 :todo/title "t")"#
        ]
    );
    Ok(())
}

/// A variable is no pattern: a retraction with no premise naming one
/// still needs its value, as before, and nothing is retracted.
#[dialog_common::test]
async fn it_still_refuses_a_variable_no_premise_binds() -> Result<()> {
    let mut notebook = seeded().await?;
    let refused = notebook
        .submit(&format!("{CLAIMS} (retract (todo:1 :todo/tag* ?x))"))
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Refused(said))) if said.contains("bound")
            || said.contains("needs a value")),
        "{refused:?}"
    );
    let mut rows = notebook
        .submit(&format!("{CLAIMS} (select (?t :todo/tag* ?x))"))
        .await?
        .0;
    rows.sort();
    assert_eq!(rows.len(), 3, "nothing is retracted: {rows:?}");
    Ok(())
}
