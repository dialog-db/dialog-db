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

const CLAIMS: &str = "(concept :todo/tag :the app.todo/tag :as text)
                      (concept :todo/title :the app.todo/title :as text)";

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

/// A pattern matches what was there before its text, so what the text writes
/// beside it stands: in one form, and in two in either order.
#[dialog_common::test]
async fn it_leaves_what_its_text_writes() -> Result<()> {
    const ALL: &str = "(retract (todo:1 :todo/tag* _))";
    const NEW: &str = r#"(assert (todo:1 :todo/tag* "c"))"#;
    for text in [
        format!("{ALL} {NEW}"),
        format!("{NEW} {ALL}"),
        r#"(induce {:retract #{(todo:1 :todo/tag* _)} :assert #{(todo:1 :todo/tag* "c")}})"#.into(),
    ] {
        assert_eq!(
            after(&text).await?,
            [
                r#"(todo:1 :todo/tag* "c")"#,
                r#"(todo:1 :todo/title "t")"#,
                r#"(todo:2 :todo/tag* "a")"#
            ],
            "{text}"
        );
    }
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
            || said.contains("nothing says what ?x is")),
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

/// What submitting `document` to a notebook seeded as `seeded` refuses,
/// with every tag and title it holds after.
async fn refused(document: &str) -> Result<(Result<(), Error>, Vec<String>)> {
    let mut notebook = seeded().await?;
    notebook
        .submit("(concept :todo/pt :the app.todo/pt :as {:x integer :y integer}) (assert (todo:1 :todo/pt {:x 1 :y 2}))")
        .await?;
    let outcome = match notebook.submit(&format!("{CLAIMS} {document}")).await {
        Ok(_) => Ok(()),
        Err(error) => Err(error.downcast::<Error>()?),
    };
    let mut rows = notebook
        .submit(&format!(
            "{CLAIMS} (concept :todo/pt :the app.todo/pt :as {{:x integer :y integer}})
             (select (?t :todo/tag* ?x)) (select (?t :todo/title ?x)) (select (?t :todo/pt ?p))"
        ))
        .await?
        .0;
    rows.sort();
    Ok((outcome, rows))
}

/// Every tag, title and point `seeded` holds, with the point `refused`
/// adds, sorted.
const UNTOUCHED: [&str; 5] = [
    r#"(todo:1 :todo/pt {:x 1 :y 2})"#,
    r#"(todo:1 :todo/tag* "a")"#,
    r#"(todo:1 :todo/tag* "b")"#,
    r#"(todo:1 :todo/title "t")"#,
    r#"(todo:2 :todo/tag* "a")"#,
];

/// Each form a retract by pattern does not take, refused where it is
/// written, `Error::Refused`, the stored facts it would match left as
/// they are:
///
/// - a `_` inside a value, which would be refused only when a fact it
///   matches is stored;
/// - a `_` entity with more than one field, which would read as every
///   entity's every field;
/// - a retract by pattern beside another write in one `induce`, which
///   would read what that write stages.
#[dialog_common::test]
async fn it_refuses_what_a_retract_by_pattern_does_not_take() -> Result<()> {
    for (document, said) in [
        (
            "(concept :todo/pt :the app.todo/pt :as {:x integer :y integer}) (retract (_ :todo/pt {:x 1 :y _}))",
            "inside the value",
        ),
        (
            r#"(retract (_ :todo/tag* "a" :todo/title _))"#,
            "names more than one field",
        ),
        (
            r#"(induce {:retract #{(_ :todo/tag* "a") (todo:1 :todo/title "t")}})"#,
            "names more than one field",
        ),
    ] {
        // Refused at the check, where its author acts on it, not first
        // when a matching fact is stored.
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!("{CLAIMS} {document}"),
        );
        assert!(
            checked.refusals().any(|refusal| matches!(&refusal.refusal,
                Some(Error::Refused(message)) if message.contains(said))),
            "{document}: checked as {:?}",
            checked.diagnostics()
        );
        let (outcome, rows) = refused(document).await?;
        assert!(
            matches!(&outcome, Err(Error::Refused(message)) if message.contains(said)),
            "{document}: {outcome:?}"
        );
        assert_eq!(rows, UNTOUCHED, "{document}: nothing is retracted");
    }
    Ok(())
}

/// A retract by pattern of a concept's relation is a write of it, refused
/// as every write of one is, `Error::Derived`: a concept holds no stored
/// fact to take. Nothing is retracted.
#[dialog_common::test]
async fn it_refuses_a_retract_by_pattern_of_a_view() -> Result<()> {
    let (outcome, rows) = refused(
        "(view/html (?t :todo/item [:p ?x]) (?t :todo/title ?x)) (retract (todo:1 :todo/item _))",
    )
    .await?;
    assert!(
        matches!(&outcome, Err(Error::Derived(derived)) if derived.relation == ":todo/item"),
        "{outcome:?}"
    );
    assert_eq!(rows, UNTOUCHED, "nothing is retracted");
    Ok(())
}

/// A retract beside premises is no pattern: it names the layer it takes from,
/// so `_` is refused there, `Error::Unplaced`. At the top level it takes from
/// every layer (`any_layer.rs`).
#[dialog_common::test]
async fn it_refuses_any_layer_beside_premises() -> Result<()> {
    let (outcome, rows) =
        refused("(rule (?t :todo/title ?x) (retract (?t :todo/title ?x :in _)))").await?;
    assert!(matches!(&outcome, Err(Error::Unplaced(_))), "{outcome:?}");
    assert_eq!(rows, UNTOUCHED);
    Ok(())
}
