//! The examples of "What may be missing" in the guide's chapter on
//! definitions (`guide/src/definitions.md`), each written here as it is
//! there, and what the section says of it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "\
(claim (:grocery/name text) :demo.grocery/name)
(claim (:grocery/quantity (option natural)) :demo.grocery/quantity)
(claim (:grocery/note text) :demo.grocery/note)
(claim (:grocery/order {:item entity :note (option text)}) :demo.grocery/order)";

/// Oat milk has a quantity and eggs have none.
const LIST: &str = r#"
(assert (item:1 :grocery/name "Oat milk" :grocery/quantity 2))
(assert (item:2 :grocery/name "Eggs"))"#;

async fn grocery() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(LIST).await?;
    Ok(notebook)
}

/// The refusal of `text`.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    let error = notebook
        .submit(text)
        .await
        .err()
        .with_context(|| format!("{text} is accepted"))?;
    error
        .downcast::<Error>()
        .map_err(|error| anyhow::anyhow!("{text}: {error:#}"))
}

/// Each select of the section answers with the items it says.
#[dialog_common::test]
async fn it_selects_the_items_the_section_says() -> Result<()> {
    let mut notebook = grocery().await?;
    let both = "(select (?item :grocery/name _ :grocery/quantity (option ?n)))";
    assert_eq!(
        notebook.submit(both).await?.0,
        [
            r#"(item:1 :grocery/name "Oat milk" :grocery/quantity 2)"#,
            r#"(item:2 :grocery/name "Eggs")"#,
        ]
    );
    for (text, item) in [
        (
            "(select (?item :grocery/name _ :grocery/quantity (option ?n)) (natural ?n))",
            "item:1",
        ),
        (
            "(select (?item :grocery/name _) (?item :grocery/quantity _))",
            "item:1",
        ),
        (
            "(select (?item :grocery/name _) (unless (?item :grocery/quantity _)))",
            "item:2",
        ),
        (
            "(select (?item :grocery/name _) (?item :grocery/quantity 2))",
            "item:1",
        ),
    ] {
        let rows = notebook.submit(text).await.context(text)?.0;
        assert!(
            !rows.is_empty() && rows.iter().all(|row| row.contains(item)),
            "{text}: {rows:?}"
        );
    }
    Ok(())
}

/// What the section says is refused: a plain variable, an optional premise
/// alone, a value that may be missing written where one always is, and a
/// plain variable at an optional member of a record.
#[dialog_common::test]
async fn it_refuses_what_the_section_says_is_refused() -> Result<()> {
    let mut notebook = grocery().await?;
    for text in [
        "(select (?item :grocery/name _) (?item :grocery/quantity ?n))",
        "(select (?o :grocery/order {:item ?item :note ?note}))",
    ] {
        let error = refusal(&mut notebook, text).await?;
        assert!(matches!(error, Error::ReadUnmarked(_)), "{text}: {error:?}");
    }
    let alone = "(select (?item :grocery/quantity (option ?n)))";
    let error = refusal(&mut notebook, alone).await?;
    assert!(matches!(error, Error::OnlyOptional(..)), "{error:?}");
    let written = "(effect (_ :grocery/order! {:item ?item :note (option ?note)}) @name :demo/note \
                   (assert (?item :grocery/note (option ?note))))";
    let error = refusal(&mut notebook, written).await?;
    assert!(matches!(error, Error::WritesOptional(..)), "{error:?}");
    Ok(())
}
