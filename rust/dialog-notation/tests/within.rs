//! `distinct` over a concept's premises, in a field of its head:
//! `{:blocks (distinct ?b)}` over `(?n :nb/blocks* {?k ?b})` is the
//! whole of what the premises only it names give. A variable a premise
//! outside the gathered ones binds correlates; one first bound in a
//! gathered premise is its own. An empty source gives `#{}`. The entries
//! of a keyed collection are gathered as the records of a concept
//! answering each, or spread in the order of their keys,
//! `[... {?k {:key ?k :block ?b}}]`; a map value, `(distinct {?k ?b})`,
//! went with `query` (`track-concept.md` C14).

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::view::shape::ShapeError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(answered) => panic!("{text} is answered: {answered:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{text} fails with no notation error: {error:#}"),
        },
    }
}

/// Notebooks and their blocks: one with two, one whose two keys hold one
/// block, and one with none.
const NOTEBOOKS: &str = r#"
    (claim (:nb/title text) :xyz.nb/title)
    (claim (:nb/blocks* {position entity}) :xyz.nb)
    (assert (nb:1 :nb/title "Field notes"))
    (assert (nb:1 :nb/blocks* {"N1" block:a}))
    (assert (nb:1 :nb/blocks* {"N2" block:b}))
    (assert (nb:2 :nb/title "Shared"))
    (assert (nb:2 :nb/blocks* {"N1" block:a}))
    (assert (nb:2 :nb/blocks* {"N2" block:a}))
    (assert (nb:3 :nb/title "Untitled"))
"#;

/// The same outline as a concept answering each entry, gathered.
const ANSWERED: &str = r#"
    (concept (?n :nb/entry* {:key ?k :block ?b})
      (?n :nb/blocks* {?k ?b}))
    (concept (?n :nb/outline {:title ?t :blocks (distinct ?e)})
      (?n :nb/title ?t)
      (?n :nb/entry* ?e))
"#;

async fn outline(definitions: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    notebook.submit(definitions).await?;
    report(&mut notebook, "(select (?n :nb/outline ?o))").await
}

/// The entries gathered as the records of a concept answering each: two
/// keys of one block kept apart, and a notebook with no block `#{}`.
#[dialog_common::test]
async fn it_collects_entries_as_a_concept_answering_them_does() -> Result<()> {
    assert_eq!(
        outline(ANSWERED).await?,
        vec![
            r#"(concept.nb nb:1 outline: {:title "Field notes" :blocks #{{:block block:a :key "N1"} {:block block:b :key "N2"}}})"#,
            r#"(concept.nb nb:2 outline: {:title "Shared" :blocks #{{:block block:a :key "N1"} {:block block:a :key "N2"}}})"#,
            r#"(concept.nb nb:3 outline: {:title "Untitled" :blocks #{}})"#,
        ]
    );
    Ok(())
}

/// One variable gathered from the premises is the set of what it binds,
/// and the empty set for none.
#[dialog_common::test]
async fn it_collects_a_reads_variable_as_a_set() -> Result<()> {
    assert_eq!(
        outline(
            r#"(concept (?n :nb/outline {:title ?t :blocks (distinct ?b)})
                 (?n :nb/title ?t)
                 (?n :nb/blocks* {?k ?b}))"#
        )
        .await?,
        vec![
            r#"(concept.nb nb:1 outline: {:title "Field notes" :blocks #{block:a block:b}})"#,
            r#"(concept.nb nb:2 outline: {:title "Shared" :blocks #{block:a}})"#,
            r#"(concept.nb nb:3 outline: {:title "Untitled" :blocks #{}})"#,
        ]
    );
    Ok(())
}

/// A gathered premise's own variable used elsewhere in the value is
/// refused at the check, `ShapeError::Unbound`: what the gathered
/// premise first binds is its own.
#[dialog_common::test]
async fn it_refuses_a_reads_own_variable_used_outside_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(concept (?n :nb/leak {:key ?k :blocks (distinct ?b)})
             (?n :nb/title ?t)
             (?n :nb/blocks* {?k ?b}))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Shape(ShapeError::Unbound(name)) if name == "k"),
        "{error:?}"
    );
    Ok(())
}
