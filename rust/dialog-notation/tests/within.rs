//! `distinct` over a concept's premises, in a field of its head:
//! `{:blocks (distinct ?b)}` over `(?n :nb/blocks* {?k ?b})` is the
//! whole of what the premises only it names give. A variable a premise
//! outside the gathered ones binds correlates; one first bound in a
//! gathered premise is its own. An empty source gives `#{}`. The entries
//! of a keyed collection are gathered as the records of a concept
//! answering each, or spread in the order of their keys,
//! `(list {:key ?k :block ?b} :by ?k)`; a map value, `(distinct {?k ?b})`,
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
    (concept :nb/title :the xyz.nb/title :as text)
    (concept :nb/blocks :the xyz.nb :as {position entity})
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
    (concept :nb/entry :the xyz.nb/entry :as {:block entity :key text})
    (rule (deduce (?n :nb/entry* {:key ?k :block ?b}))
      (?n :nb/blocks* {?k ?b}))
    (concept :nb/outline :the xyz.nb/outline :as {:blocks any :title text})
    (rule (deduce (?n :nb/outline {:title ?t :blocks (distinct ?e)}))
      (?n :nb/title ?t)
      (?n :nb/entry* ?e))
"#;

async fn outline(definitions: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    notebook.submit(definitions).await?;
    report(&mut notebook, "(?n :nb/outline ?o)").await
}

/// The entries gathered as the records of a concept answering each: two
/// keys of one block kept apart, and a notebook with no block `#{}`.
#[dialog_common::test]
async fn it_collects_entries_as_a_concept_answering_them_does() -> Result<()> {
    assert_eq!(
        outline(ANSWERED).await?,
        vec![
            r#"(nb:1 :nb/outline {:blocks #{{:block block:a :key "N1"} {:block block:b :key "N2"}} :title "Field notes"})"#,
            r#"(nb:2 :nb/outline {:blocks #{{:block block:a :key "N1"} {:block block:a :key "N2"}} :title "Shared"})"#,
            r#"(nb:3 :nb/outline {:blocks #{} :title "Untitled"})"#,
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
            r#"(concept :nb/outline :the xyz.nb/outline :as {:blocks any :title text})
               (rule (deduce (?n :nb/outline {:title ?t :blocks (distinct ?b)}))
                 (?n :nb/title ?t)
                 (?n :nb/blocks* {?k ?b}))"#
        )
        .await?,
        vec![
            r#"(nb:1 :nb/outline {:blocks #{block:a block:b} :title "Field notes"})"#,
            r#"(nb:2 :nb/outline {:blocks #{block:a} :title "Shared"})"#,
            r#"(nb:3 :nb/outline {:blocks #{} :title "Untitled"})"#,
        ]
    );
    Ok(())
}

/// A gathered premise's own variable used elsewhere in the value is
/// refused at the check, `ShapeError::Undetermined`: it can take a value
/// for each that is gathered, and the row is one.
#[dialog_common::test]
async fn it_refuses_a_reads_own_variable_used_outside_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(concept :nb/leak :the xyz.nb/leak :as {:blocks any :key text})
           (rule (deduce (?n :nb/leak {:key ?k :blocks (distinct ?b)}))
             (?n :nb/title ?t)
             (?n :nb/blocks* {?k ?b}))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Shape(ShapeError::Undetermined(name)) if name == "k"),
        "{error:?}"
    );
    Ok(())
}

/// The outline gathering the blocks in a premise: `(distinct ?b)` as the
/// read's term, at every key, `{_ (distinct ?b)}`.
const FOLDED: &str = r#"
    (concept :nb/outline :the xyz.nb/outline :as {:blocks any :title text})
    (rule (deduce (?n :nb/outline {:title ?t :blocks ?b}))
      (?n :nb/title ?t)
      (?n :nb/blocks* {_ ?each}) (?b = (distinct ?each)))
"#;

/// The read whose term is `(distinct ?b)` is folded by Dialog-DB, as part
/// of the outline's rule: what a select reads in a premise is
/// folded by one rule laid over it alone. A notebook with no block is a
/// group the title binds, `#{}`, and two keys of one block are one
/// value: the set a `distinct` gives, as the outline holds it.
#[dialog_common::test]
async fn it_asks_dialog_db_to_fold_a_read_named_by_distinct() -> Result<()> {
    let text = format!("{NOTEBOOKS}{FOLDED}");
    let mut analyzer = dialog_notation::Analyzer::new()?;
    let checked = dialog_notation::compiler::check(&analyzer, &text);
    analyzer.applied(&checked);
    let rules = checked
        .steps()
        .iter()
        .filter(|step| matches!(step, dialog_notation::Step::Shaped(_)))
        .count();
    assert_eq!(
        rules,
        1,
        "the outline, and no fold beside it: {:?}",
        checked.diagnostics()
    );
    let select = dialog_notation::compiler::check(
        &analyzer,
        "(query (deduce (my:row :my/row* {:n ?n :t ?t})) (?n :nb/title ?t) (?n :nb/blocks* {_ ?each}) (?b = (distinct ?each)))",
    );
    let laid = select.steps().iter().find_map(|step| match step {
        dialog_notation::Step::Query(query) => Some(query.laid.len()),
        _ => None,
    });
    assert_eq!(laid, Some(1), "{:?}", select.diagnostics());
    assert_eq!(
        outline(FOLDED).await?,
        vec![
            r#"(nb:1 :nb/outline {:blocks #{block:a block:b} :title "Field notes"})"#,
            r#"(nb:2 :nb/outline {:blocks #{block:a} :title "Shared"})"#,
            r#"(nb:3 :nb/outline {:blocks #{} :title "Untitled"})"#,
        ]
    );
    Ok(())
}

/// A name is of one fold: one of two is refused, `Error::Twofold`, naming both.
#[dialog_common::test]
async fn it_refuses_a_distinct_over_two_reads() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(concept :nb/two :the xyz.nb/two :as {:blocks any :title text})
           (rule (deduce (?n :nb/two {:title ?t :blocks ?b}))
             (?n :nb/title ?t)
             (?n :nb/blocks* {_ ?each}) (?b = (distinct ?each))
             (?n :nb/title ?each2) (?b = (distinct ?each2)))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Twofold(first, second)
            if first.contains("(distinct ?each)") && second.contains("(distinct ?each2)")),
        "{error:?}"
    );
    Ok(())
}

/// A keyed collection folded with its key left out is refused, pointing
/// at an entry as it is written, `{key value}`.
#[dialog_common::test]
async fn it_points_a_keyed_read_collecting_its_value_at_the_named_read() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(NOTEBOOKS).await?;
    let error = refused(
        &mut notebook,
        r#"(concept :nb/old :the xyz.nb/old :as {:blocks any :title text})
           (rule (deduce (?n :nb/old {:title ?t :blocks ?b}))
             (?n :nb/title ?t)
             (?n :nb/blocks* ?each) (?b = (distinct ?each)))"#,
    )
    .await;
    assert!(
        matches!(&error, Error::Unsupported(why) if why.contains("`{key value}`")),
        "{error:?}"
    );
    Ok(())
}

/// One read may bind what a row shows and what it gathers: the row is
/// there for what it shows, and counts the rest.
#[dialog_common::test]
async fn it_counts_a_member_of_the_read_that_binds_the_row() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let defined = r#"
        (concept :c/x :the app.c/x :as text)
        (concept :c/y :the app.c/y :as text)
        (concept :c/req :the app.c/req :as {:x text :y text})
        (concept :c/r :the app.c/r :as {:x text :all natural})
        (rule (deduce (?t :c/req* {:x ?x :y ?y})) (?t :c/x ?x) (?t :c/y* ?y))
        (rule (deduce (?t :c/r {:x ?x :all (count ?y)})) (?t :c/x ?x) (?t :c/req* {:x ?x :y ?y}))
        (assert (t:1 :c/x "a"))
        (assert (t:1 :c/y* "p"))
        (assert (t:1 :c/y* "q"))
        (assert (t:2 :c/x "b"))
        (assert (t:2 :c/y* "p"))"#;
    notebook.submit(defined).await?;
    assert_eq!(
        report(&mut notebook, "(?t :c/r ?r)").await?,
        vec![
            r#"(t:1 :c/r {:all 2 :x "a"})"#,
            r#"(t:2 :c/r {:all 1 :x "b"})"#,
        ]
    );
    Ok(())
}
