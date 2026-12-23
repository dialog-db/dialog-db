//! A read that fits several claims of one name is told apart by the type
//! its value is written under, `(text ?v)`: every type a claim declares by
//! a word can be written so (#1311), and chooses the claim of that type.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Each word a claim declares a type by, and a value of it.
const TYPES: [(&str, &str); 8] = [
    ("text", "\"t\""),
    ("boolean", "true"),
    ("natural", "1"),
    ("integer", "-1"),
    ("float", "1.5"),
    ("entity", "e:1"),
    ("keyword", ":done"),
    ("any", "\"a\""),
];

/// Two claims of one name, a value and a record's member, of the types
/// `one` and `other`.
fn claims(one: &str, other: &str) -> String {
    format!(
        "(claim (:c/v* {one}) :xyz.c/one)
         (claim (:c/v* {other}) :xyz.c/other)
         (claim (:c/r* {{:m {one}}}) :xyz.r/one)
         (claim (:c/r* {{:m {other}}}) :xyz.r/other)
         (claim (:one/v* {one}) :xyz.c/one)
         (claim (:one/r* {{:m {one}}}) :xyz.r/one)
         (claim (:other/v* {other}) :xyz.c/other)
         (claim (:out/v* any) :xyz.out/v)
         (claim (:out/w* any) :xyz.out/w)"
    )
}

/// The rules `text` compiles to beside `claims`, or what it is refused
/// with.
fn rules(claims: &str, text: &str) -> Result<Result<Vec<String>, Option<Error>>> {
    let mut analyzer = Analyzer::new()?;
    if let Some(refused) = check(&mut analyzer, claims).refusals().next() {
        return Err(anyhow!("{claims}: {}", refused.message));
    }
    let checked = check(&mut analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(Err(refused.refusal.clone()));
    }
    Ok(Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()))
}

/// Of two claims of one name a bare read is refused, and one whose value
/// is written under either type reads the claim of it: the rule is the one
/// that reads that claim by a name of its own.
#[dialog_common::test]
fn it_reads_the_claim_of_the_type_written() -> Result<()> {
    for (one, _) in TYPES {
        for (other, _) in TYPES {
            if one == other {
                continue;
            }
            let claims = claims(one, other);
            for (bare, typed, named) in [
                (
                    "(deduce (?t :out/v* ?v) (?t :c/v* ?v))".to_string(),
                    format!("(deduce (?t :out/v* ?v) (?t :c/v* ({one} ?v)))"),
                    "(deduce (?t :out/v* ?v) (?t :one/v* ?v))",
                ),
                (
                    "(deduce (?t :out/v* ?v) (?t :c/r* {:m ?v}))".to_string(),
                    format!("(deduce (?t :out/v* ?v) (?t :c/r* {{:m ({one} ?v)}}))"),
                    "(deduce (?t :out/v* ?v) (?t :one/r* {:m ?v}))",
                ),
            ] {
                let refused = rules(&claims, &bare)?;
                assert!(
                    matches!(refused, Err(Some(Error::Several(..)))),
                    "{one} {other} {bare}: {refused:?}"
                );
                let read = rules(&claims, &typed)?;
                assert!(read.is_ok(), "{one} {other} {typed}: {read:?}");
                assert_eq!(read, rules(&claims, named)?, "{one} {other} {typed}");
            }
        }
    }
    Ok(())
}

/// Written so, a select, a rule, a concept and an effect answer what the
/// claim of the type holds, and nothing of the other.
#[dialog_common::test]
async fn it_answers_what_the_claim_of_the_type_holds() -> Result<()> {
    for (one, value) in TYPES {
        for (other, beside) in [("text", "\"x\""), ("any", "\"x\""), ("entity", "e:2")] {
            if one == other {
                continue;
            }
            let mut notebook = Notebook::open().await?;
            notebook.submit(&claims(one, other)).await?;
            notebook
                .submit(&format!(
                    "(concept (?x :k/v* {{:a ?v}}) (?x :c/v* ({one} ?v)))
                     (deduce (?t :out/v* ?v) (?t :c/v* ({one} ?v)))
                     (effect (?t :c/v* ({one} ?v)) :name :app/e (assert (?t :out/w* ?v)))"
                ))
                .await
                .map_err(|error| error.context(format!("{one} {other}")))?;
            notebook
                .submit(&format!(
                    "(assert (c:1 :one/v* {value})) (assert (c:2 :other/v* {beside}))
                     (assert (c:1 :one/r* {{:m {value}}}))"
                ))
                .await?;
            for (read, answer) in [
                (
                    format!("(select (?t :c/v* ({one} ?v)))"),
                    format!("(c:1 :c/v* {value})"),
                ),
                (
                    format!("(select (?t :c/r* {{:m ({one} ?v)}}))"),
                    format!("(c:1 :c/r* {{:m {value}}})"),
                ),
                (
                    "(select (?t :k/v* ?v))".into(),
                    format!("(c:1 :k/v* {{:a {value}}})"),
                ),
                (
                    "(select (?t :out/v* ?v))".into(),
                    format!("(c:1 :out/v* {value})"),
                ),
                (
                    "(select (?t :out/w* ?v))".into(),
                    format!("(c:1 :out/w* {value})"),
                ),
            ] {
                let answers = notebook.submit(&read).await?.0;
                assert_eq!(answers.len(), 1, "{one} {other} {read}: {answers:?}");
                assert!(
                    answers[0].contains(value) && answers[0].starts_with("(c:1"),
                    "{one} {other} {read}: {answers:?}, not {answer}"
                );
            }
        }
    }
    Ok(())
}
