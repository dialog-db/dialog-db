//! A select whose first read is required and whose other premises read
//! the same subject where it may be missing answers each subject, with
//! the fact or without it. Before, the check accepted it and the select
//! failed on every row as "the row of a/t says no value of it".

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/t text) :xyz.a/t)
(claim (:a/n natural) :xyz.a/n)
(claim (:a/b boolean) :xyz.a/b)"#;

/// z:1 has a text and a natural; z:2 a text only.
const FACTS: &str = r#"
(assert (z:1 :a/t "one"))
(assert (z:1 :a/n 3))
(assert (z:2 :a/t "two"))"#;

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

/// The select reports its first read for each subject, the one with the
/// optional fact and the one without, in either kind of value and with
/// two optional reads.
#[dialog_common::test]
async fn it_reports_a_required_read_beside_an_optional_one() -> Result<()> {
    let mut notebook = notebook().await?;
    for select in [
        "(select (?p :a/t ?t) (?p :a/n (option ?n)))",
        "(select (?p :a/t ?t) (?p :a/b (option ?b)))",
        "(select (?p :a/t ?t) (?p :a/n (option ?n)) (?p :a/b (option ?b)))",
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        rows.sort();
        assert_eq!(
            rows,
            [r#"(z:1 :a/t "one")"#, r#"(z:2 :a/t "two")"#],
            "{select}"
        );
    }
    // A required read of the same relation keeps only the subject that
    // has it, as before.
    let (rows, _) = notebook
        .submit("(select (?p :a/t ?t) (?p :a/n ?n))")
        .await?;
    assert_eq!(rows, [r#"(z:1 :a/t "one")"#]);
    Ok(())
}
