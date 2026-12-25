//! A select whose first read is required and whose other premises read
//! the same subject where it may be missing answers each subject, with
//! the fact or without it. Before, the check accepted it and the select
//! failed on every row as "the row of a/t says no value of it".

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/t text) :xyz.a/t)
(claim (:a/n natural) :xyz.a/n)
(claim (:a/b boolean) :xyz.a/b)
(claim (:a/s text) :xyz.a/s)
(claim (:a/m* text) :xyz.a/m)
(claim (:b/t text) :xyz.b/t)
(claim (:c/t text) :xyz.c/n)
(claim (:c/n natural) :xyz.c/t)
(claim (:c/title text) :xyz.c/ttl)
(claim (:d/t text) :xyz.s/t)
(claim (:e/t natural) :xyz.s/u)"#;

/// z:1 has a text and a natural; z:2 a text only.
const FACTS: &str = r#"
(assert (z:1 :a/t "one"))
(assert (z:1 :a/n 3))
(assert (z:2 :a/t "two"))
(assert (z:2 :a/s "two"))
(assert (z:1 :a/m* "m1"))
(assert (x:1 :a/s "one"))
(assert (z:2 :b/t "two"))
(assert (y:1 :c/t "one"))
(assert (y:1 :c/n 3))
(assert (y:2 :c/t "two"))
(assert (y:1 :c/title "first"))
(assert (y:2 :c/title "second"))
(assert (w:1 :d/t "dt"))
(assert (w:1 :e/t 4))
(assert (w:2 :e/t 5))"#;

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
/// read's field by position, and the merged read names its fields by the
/// claims' attributes; it now finds the field bound to the first read's
/// variable.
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

/// The field is found whatever the claims call the engine's attributes:
/// two claims that swap them, a claim whose engine attribute has another
/// name, and two claims of different domains landing in one engine
/// domain. Each select reports the first read's own value.
#[dialog_common::test]
async fn it_reports_the_first_read_whatever_the_claims_call_their_attributes() -> Result<()> {
    let mut notebook = notebook().await?;
    for (select, expected) in [
        (
            "(select (?p :c/t ?t) (?p :c/n (option ?n)))",
            vec![r#"(y:1 :c/t "one")"#, r#"(y:2 :c/t "two")"#],
        ),
        (
            "(select (?p :c/n ?n) (?p :c/t (option ?t)))",
            vec!["(y:1 :c/n 3)"],
        ),
        (
            "(select (?p :c/title ?t) (?p :c/n (option ?x)))",
            vec![r#"(y:1 :c/title "first")"#, r#"(y:2 :c/title "second")"#],
        ),
        (
            "(select (?p :e/t ?x) (?p :d/t (option ?y)))",
            vec!["(w:1 :e/t 4)", "(w:2 :e/t 5)"],
        ),
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        rows.sort();
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// Beside a filter, an `unless` or a read of another subject, which make
/// the report read the first read's value through the row's record, the
/// select answers too, with the optional fact and without; and a
/// collection first read written with a variable answers.
#[dialog_common::test]
async fn it_reports_the_first_read_beside_a_filter_unless_or_another_subject() -> Result<()> {
    let mut notebook = notebook().await?;
    for (select, expected) in [
        (
            r#"(select (?p :a/t ?t) (?p :a/n (option ?n)) (?t > "one"))"#,
            vec![r#"(z:2 :a/t "two")"#],
        ),
        (
            "(select (?p :a/t ?t) (?p :a/n (option ?n)) (unless (?p :a/n 3)))",
            vec![r#"(z:2 :a/t "two")"#],
        ),
        (
            r#"(select (?p :a/t ?t) (?p :a/n (option ?n)) (unless (?p :a/s "two")))"#,
            vec![r#"(z:1 :a/t "one")"#],
        ),
        (
            "(select (?p :a/t ?t) (?p :a/n (option ?n)) (?q :a/s ?t))",
            vec![r#"(z:1 :a/t "one")"#, r#"(z:2 :a/t "two")"#],
        ),
        (
            // `?t` is bound by the required read, so the optional read
            // of it holds only where its fact is there and equal: z:2.
            "(select (?p :a/t ?t) (?p :a/n (option ?n)) (?p :b/t (option ?t)))",
            vec![r#"(z:2 :a/t "two")"#],
        ),
        (
            "(select (?p :a/m* ?m) (?p :a/n (option ?n)))",
            vec![r#"(z:1 :a/m* "m1")"#],
        ),
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{select}: {said:?}"
        );
        rows.sort();
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// A select whose first part may be missing answers as the same select
/// with that part written later does: a row for each subject, with the
/// fact or without it (#1124).
#[dialog_common::test]
async fn it_reports_a_first_read_that_may_be_missing() -> Result<()> {
    let mut notebook = notebook().await?;
    for (select, expected) in [
        (
            "(select (?p :a/n (option ?n)) (?p :a/t ?t))",
            vec!["(z:1 :a/n 3)", "(z:2)"],
        ),
        (
            "(select (?p :a/n (option ?n) :a/b (option ?b)) (?p :a/t ?t))",
            vec!["(z:1 :a/n 3)", "(z:2)"],
        ),
        (
            r#"(select (?p :a/n (option ?n)) (?p :a/t "two"))"#,
            vec!["(z:2)"],
        ),
        (
            "(select (?p :a/n (option ?n)) (?p :a/t ?t) (unless (?p :a/n 3)))",
            vec!["(z:2)"],
        ),
        ("(select (z:2 :a/n (option ?n)))", vec!["(z:2)"]),
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{select}: {said:?}"
        );
        rows.sort();
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// A select of nothing but facts that may be missing names no subject to
/// list, and is refused in those words.
#[dialog_common::test]
fn it_refuses_a_select_whose_every_read_may_be_missing() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    for select in [
        "(select (?p :a/n (option ?n)))",
        "(select (?p :a/n (option ?n) :a/b (option ?b)))",
        "(select (?p :a/n (option ?n)) (?p :a/b (option ?b)))",
    ] {
        let checked = check(&analyzer, select);
        let refused = checked.refusals().next().map(|said| said.refusal.clone());
        assert!(
            matches!(&refused, Some(Some(Error::Refused(why)))
                if why.contains("which subjects to list")),
            "{select}: {refused:?}"
        );
    }
    Ok(())
}
