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
/// optional fact and the one without, whatever its variables are called:
/// as the attributes, unrelated to them, swapped, or named after another
/// attribute of the same read. Before, the report looked for the first
/// read's field by position, and the merged read names its fields by
/// attribute.
#[dialog_common::test]
async fn it_reports_a_required_read_beside_an_optional_one() -> Result<()> {
    let mut notebook = notebook().await?;
    let mut wrong = Vec::new();
    for select in [
        "(select (?p :a/t ?t) (?p :a/n (option ?n)))",
        "(select (?p :a/t ?x) (?p :a/n (option ?y)))",
        "(select (?p :a/t ?title) (?p :a/n (option ?count)))",
        "(select (?p :a/t ?n) (?p :a/n (option ?t)))",
        "(select (?p :a/t ?n) (?p :a/n (option ?m)))",
        "(select (?p :a/t ?r1) (?p :a/n (option ?r0)))",
        "(select (?p :a/t ?t) (?p :a/b (option ?b)))",
        "(select (?p :a/t ?b) (?p :a/n (option ?n)) (?p :a/b (option ?t)))",
        "(select (?p :a/t _) (?p :a/n (option ?n)))",
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        rows.sort();
        if said.iter().any(|said| said.refusal.is_some())
            || rows != [r#"(z:1 :a/t "one")"#, r#"(z:2 :a/t "two")"#]
        {
            wrong.push(format!("{select}: {rows:?} {said:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // A required read of the same relation keeps only the subject that
    // has it, as before; and a first read of a natural beside a boolean
    // that may be missing reports the natural, not the boolean.
    let (rows, _) = notebook
        .submit("(select (?p :a/t ?t) (?p :a/n ?n))")
        .await?;
    assert_eq!(rows, [r#"(z:1 :a/t "one")"#]);
    let (rows, _) = notebook
        .submit("(select (?p :a/n ?b) (?p :a/b (option ?n)))")
        .await?;
    assert_eq!(rows, ["(z:1 :a/n 3)"]);
    Ok(())
}
