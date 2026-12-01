//! `distinct` over a read it names, in a shape: `(distinct {?k ?b}
//! (notebook/blocks ?n key: ?k block: ?b))` is the whole of what the
//! read gives, each row giving the item (the coordinator's decision of
//! 2026-12-01, A′). The read is `distinct`'s own: a variable bound
//! outside it correlates, one first bound in it is its own. Its meaning
//! is that of collecting the answers of a query whose head is
//! `is: {?k ?b}` over the same read, and an empty source gives `{}`, as
//! any whole of nothing does, with no rule of its own.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;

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
    (concept (nb/named ?n title: ?t)
      (xyz.nb/title of: ?n is: ?t as: :text cardinality: :one))
    (concept (nb/blocks ?n key: ?k block: ?b)
      (xyz.nb/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))
    (assert (nb/named nb:1 title: "Field notes"))
    (assert (nb/blocks nb:1 key: "N1" block: block:a))
    (assert (nb/blocks nb:1 key: "N2" block: block:b))
    (assert (nb/named nb:2 title: "Shared"))
    (assert (nb/blocks nb:2 key: "N1" block: block:a))
    (assert (nb/blocks nb:2 key: "N2" block: block:a))
    (assert (nb/named nb:3 title: "Untitled"))
"#;

/// The outline as A′ writes it.
const WITHIN: &str = r#"
    (query (nb/outline ?n is: ?o)
      (nb/named ?n title: ?t)
      (is ?o {:title ?t :blocks (distinct {?k ?b} (nb/blocks ?n key: ?k block: ?b))}))
"#;

/// The same outline as a query answering each entry, collected.
const ANSWERED: &str = r#"
    (query (nb/entry ?n is: {?k ?b})
      (nb/blocks ?n key: ?k block: ?b))
    (query (nb/outline ?n is: ?o)
      (nb/named ?n title: ?t)
      (nb/entry ?n is: (distinct ?blocks))
      (is ?o {:title ?t :blocks ?blocks}))
"#;

async fn outline(definitions: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    notebook.submit(definitions).await?;
    report(&mut notebook, "(select (nb/outline ?n is: ?o))").await
}

/// Collecting `{?k ?b}` from the read is collecting the answers of a
/// query whose head is `is: {?k ?b}` over it: the same answers, two keys
/// of one block kept apart, and a notebook with no block `{}`.
#[dialog_common::test]
async fn it_collects_a_reads_entries_as_a_query_answering_them_does() -> Result<()> {
    let within = outline(WITHIN).await?;
    assert_eq!(within, outline(ANSWERED).await?);
    assert_eq!(
        within,
        vec![
            r#"(nb/outline nb:1 is: {:title "Field notes" :blocks {"N1" block:a "N2" block:b}})"#,
            r#"(nb/outline nb:2 is: {:title "Shared" :blocks {"N1" block:a "N2" block:a}})"#,
            r#"(nb/outline nb:3 is: {:title "Untitled" :blocks {}})"#,
        ]
    );
    Ok(())
}

/// One variable collected from the read is the set of what it binds, and
/// the empty set for none.
#[dialog_common::test]
async fn it_collects_a_reads_variable_as_a_set() -> Result<()> {
    assert_eq!(
        outline(
            r#"(query (nb/outline ?n is: ?o)
                 (nb/named ?n title: ?t)
                 (is ?o {:title ?t :blocks (distinct ?b (nb/blocks ?n key: ?k block: ?b))}))"#
        )
        .await?,
        vec![
            r#"(nb/outline nb:1 is: {:title "Field notes" :blocks {: block:a : block:b}})"#,
            r#"(nb/outline nb:2 is: {:title "Shared" :blocks {: block:a}})"#,
            r#"(nb/outline nb:3 is: {:title "Untitled" :blocks {:}})"#,
        ]
    );
    Ok(())
}

/// A read's own variable used outside it is refused: what the read first
/// binds is its own.
#[dialog_common::test]
async fn it_refuses_a_reads_own_variable_used_outside_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(query (nb/leak ?n is: ?o)
             (nb/named ?n title: ?t)
             (is ?o {:key ?k :blocks (distinct {?k ?b} (nb/blocks ?n key: ?k block: ?b))}))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("?k") && why.contains("read's own")),
        "{error:?}"
    );
    Ok(())
}

/// What distinct collects from is one read.
#[dialog_common::test]
async fn it_refuses_a_distinct_over_two_reads() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(query (nb/two ?n is: ?o)
             (nb/named ?n title: ?t)
             (is ?o (distinct ?b (nb/blocks ?n key: ?k block: ?b) (nb/named ?n title: ?t))))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("one read")),
        "{error:?}"
    );
    Ok(())
}

/// The old in-read spelling over a keyed concept leaves its key out: it
/// is refused as any read that leaves a field out is, pointing at the
/// read named by distinct to collect key and value together.
#[dialog_common::test]
async fn it_points_a_keyed_read_collecting_its_value_at_the_named_read() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(query (nb/old ?n is: ?o)
             (nb/named ?n title: ?t)
             (nb/blocks ?n block: (distinct ?blocks))
             (is ?o {:title ?t :blocks ?blocks}))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("(distinct {?k ?v}")),
        "{error:?}"
    );
    Ok(())
}

/// The read named by distinct is folded by Dialog-DB, as a read that
/// collects its own field is: one fold for the outline.
#[dialog_common::test]
fn it_asks_dialog_db_to_fold_a_read_named_by_distinct() -> Result<()> {
    let text = format!("{NOTEBOOKS}{WITHIN}(select (nb/outline ?n is: ?o))");
    let analysis = dialog_notation::Analyzer::new()?.analyze(&dialog_notation::parse(&text)?);
    let folds = analysis
        .analyzed
        .iter()
        .filter_map(|tree| dialog_notation::compile(tree).ok())
        .flat_map(|steps| steps.into_iter())
        .find_map(|step| match step {
            dialog_notation::Step::Select(selection) => Some(selection.folds.len()),
            _ => None,
        });
    assert_eq!(folds, Some(1), "{:?}", analysis.diagnostics);
    Ok(())
}
