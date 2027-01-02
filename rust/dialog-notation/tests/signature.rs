//! Definitions of one concept name are sources of one relation (A1,
//! `design/notation-integration.md`): a constant in a head tells them
//! apart, and a read that gives the constant answers the definitions it
//! fits alone, while one that leaves it free answers every definition's
//! rows. A read reaches the definitions through every concept that
//! passes its own field down, however deep (the maintainer, 2026-12-13:
//! "Discriminated ones are what html and tui views do basically").
//!
//! Choosing one definition by its signature, refusing a read that fits
//! several (`Error::Several`) and a later definition superseding an
//! earlier one went with `query` (the maintainer, 2026-12-13).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Two things, one of size 3 and one of size 30, each with a title.
const THINGS: &str = r#"
    (concept :thing/size :the xyz.thing/size :as integer)
    (concept :thing/title :the xyz.thing/title :as text)
    (assert (thing:a :thing/size 3 :thing/title "small"))
    (assert (thing:b :thing/size 30 :thing/title "large"))
"#;

/// A notebook holding `THINGS` and `document`, which it says nothing of.
async fn holding(document: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(THINGS).await?;
    let (_, diagnostics) = notebook.submit(document).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(notebook)
}

/// The rows a document's asks answer.
async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// The views of the maintainer's design, a root view reading a view
/// that reads the leaf view, each called in where the one above reads
/// it: the ask of the root for one thing lays out its own box and its
/// own leaf alone.
#[dialog_common::test]
async fn it_lays_out_a_chain_of_views_for_the_thing_asked() -> Result<()> {
    let mut notebook = holding(
        r#"
        (concept :thing/shown :the xyz.thing/shown :as {:html any})
        (view/html (?x :thing/shown ?v)
          (?x :thing/title ?t)
          (?v = [:li ?t]))
        (concept :thing/box :the xyz.thing/box :as {:html any})
        (view/html (?x :thing/box ?b)
          (?x :thing/size ?n)
          (?x :thing/shown {:html ?shown})
          (?b = [:section ?n ?shown]))
        (concept :thing/page :the xyz.thing/page :as {:html any})
        (view/html (?x :thing/page ?p)
          (?x :thing/title ?t)
          (?x :thing/box {:html ?box})
          (?p = [:div ?t ?box]))
        "#,
    )
    .await?;
    assert_eq!(
        report(&mut notebook, "(select (thing:a :thing/page {:html ?p}))").await?,
        vec![r#"(thing:a :thing/page {:html [:div "small" [:section 3 [:li "small"]]]})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (thing:b :thing/page {:html ?p}))").await?,
        vec![r#"(thing:b :thing/page {:html [:div "large" [:section 30 [:li "large"]]]})"#]
    );
    Ok(())
}
