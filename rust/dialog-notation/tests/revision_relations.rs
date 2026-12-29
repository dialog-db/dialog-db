//! The relations dialog derives of its own revisions are read as stored
//! ones are: a claim of any type that takes their values answers, not
//! only the exact type they are concluded under (#689).

#[path = "support/session.rs"]
mod session;

use anyhow::Result;
use session::Notebook;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Three commits, so three revisions, of editions 0, 1 and 2.
async fn written() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for document in [
        "(concept :x/n :the app.x/n :as natural) (assert (x:1 :x/n 1))",
        "(assert (x:1 :x/n 2))",
        "(assert (x:1 :x/n 3))",
    ] {
        notebook.submit(document).await?;
    }
    Ok(notebook)
}

async fn rows(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// What is read of the rows `select` answers, sorted: each less the
/// entity and the relation it names.
async fn values(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let mut values: Vec<String> = rows(notebook, select)
        .await?
        .iter()
        .map(|row| {
            row.trim_end_matches(')')
                .rsplit(' ')
                .next()
                .unwrap_or_default()
                .into()
        })
        .collect();
    values.sort();
    Ok(values)
}

/// The editions beside the same numbers stored: each type reads of the
/// one what it reads of the other.
#[dialog_common::test]
async fn it_reads_an_edition_under_every_type_a_stored_number_is_read_under() -> Result<()> {
    let mut notebook = written().await?;
    notebook
        .submit("(concept :y/n :the app.y/n :as natural) (assert (y:0 :y/n 0)) (assert (y:1 :y/n 1)) (assert (y:2 :y/n 2))")
        .await?;
    // The commit above made a fourth revision. A claim is stored, so a
    // document holding one is a commit: every claim read below is made
    // in the fifth, and the reads commit nothing.
    let claims: String = ["natural", "integer", "float", "any", "text", "entity"]
        .iter()
        .map(|kind| {
            format!(
                "(concept :rev/{kind} :the dialog.revision/edition :as {kind}) \
                 (concept :st/{kind} :the app.y/n :as {kind}) "
            )
        })
        .collect();
    notebook
        .submit(&format!("{claims}(assert (y:3 :y/n 3))"))
        .await?;
    for (kind, expected) in [
        ("natural", vec!["0", "1", "2", "3", "4"]),
        ("integer", vec!["0", "1", "2", "3", "4"]),
        ("float", vec!["0.0", "1.0", "2.0", "3.0", "4.0"]),
        ("any", vec!["0", "1", "2", "3", "4"]),
        ("text", vec![]),
        ("entity", vec![]),
    ] {
        let derived = format!("(select (?r :rev/{kind} ?e))");
        assert_eq!(values(&mut notebook, &derived).await?, expected, "{kind}");
        let stored = format!("(select (?r :st/{kind} ?e))");
        assert_eq!(
            values(&mut notebook, &stored).await?,
            expected[..expected.len().min(4)],
            "{kind}, stored"
        );
    }
    Ok(())
}

const REVISIONS: &str = "(concept :rev/edition :the dialog.revision/edition :as natural)
(concept :rev/issuer :the dialog.revision/issuer :as entity)
(concept :rev/made :the app.rev/made :as {:edition natural :issuer entity})
(rule (deduce (?r :rev/made {:edition ?e :issuer ?i})) (?r :rev/edition ?e) (?r :rev/issuer ?i))";

#[dialog_common::test]
async fn it_reads_an_edition_in_a_concept_and_in_a_rule() -> Result<()> {
    let mut notebook = written().await?;
    notebook.submit(REVISIONS).await?;
    let made = rows(
        &mut notebook,
        "(select (?r :rev/made {:edition ?e :issuer ?i}))",
    )
    .await?;
    // The concept's own definition is a revision too.
    assert_eq!(made.len(), 4, "{made:?}");
    let one = rows(
        &mut notebook,
        "(select (?r :rev/made {:edition 1 :issuer ?i}))",
    )
    .await?;
    assert_eq!(one.len(), 1, "{one:?}");

    notebook
        .submit(
            "(concept :rev/late :the app.rev/late :as integer)
             (rule (deduce (x:1 :rev/late* ?e)) (_ :rev/edition ?e) (?e > 0))",
        )
        .await?;
    let late = values(&mut notebook, "(select (x:1 :rev/late* ?e))").await?;
    assert_eq!(late[..2], ["1", "2"], "{late:?}");
    Ok(())
}

/// A standing read hears of each revision made after it.
#[dialog_common::test]
async fn it_keeps_a_read_of_the_editions_current() -> Result<()> {
    let mut notebook = written().await?;
    notebook.submit(REVISIONS).await?;
    let query = notebook.select("(select (?r :rev/edition ?e))")?;
    let mut live = notebook.branch.subscribe(query.select.clone());
    let changed = live.poll(&notebook.operator).await?;
    assert!(changed.is_some(), "the first poll answers");
    let before = values(&mut notebook, "(select (?r :rev/edition ?e))")
        .await?
        .len();
    notebook.submit("(assert (x:1 :x/n 4))").await?;
    let changed = live.poll(&notebook.operator).await?;
    let delta = changed.expect("a revision was made");
    assert_eq!(delta.asserted.len(), 1);
    let after = values(&mut notebook, "(select (?r :rev/edition ?e))")
        .await?
        .len();
    assert_eq!(after, before + 1);
    Ok(())
}

/// A type that takes none of a relation's values reads nothing of it, and
/// the read says of a revision's relation what it says of a stored one.
#[dialog_common::test]
async fn it_says_of_an_edition_read_as_text_what_it_says_of_a_stored_number() -> Result<()> {
    let mut notebook = written().await?;
    notebook
        .submit("(concept :y/n :the app.y/n :as natural) (assert (y:0 :y/n 0))")
        .await?;
    for kind in ["text", "entity", "boolean"] {
        let mut said = Vec::new();
        for (name, relation) in [
            ("derived", "dialog.revision/edition"),
            ("stored", "app.y/n"),
        ] {
            let (rows, diagnostics) = notebook
                .submit(&format!(
                    "(concept :{name}/{kind} :the {relation} :as {kind}) (select (?r :{name}/{kind} ?e))"
                ))
                .await?;
            assert_eq!(rows, Vec::<String>::new(), "{relation} as {kind}");
            said.push(diagnostics);
        }
        // Today nothing is said of either.
        assert_eq!(said[0], said[1], "{kind}");
        assert!(said[1].is_empty(), "{kind}: {said:?}");
    }
    Ok(())
}
