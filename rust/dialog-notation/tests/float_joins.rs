//! A float joined with a number of another type, or beside a read of `any`
//! where it may be missing, answers alike in a select, a `deduce`, a rule
//! and a concept: by the number each holds (#1142).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/f :the xyz.a/f :as float)
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/u :the xyz.a/u :as any)
(concept :a/t :the xyz.a/t :as text)
(concept :hit/yes :the xyz.hit/yes :as boolean)
(concept :hit/stored :the xyz.hit/stored :as boolean)"#;

/// The subjects `premises` hold of in each form, `(form, subjects)`.
async fn answers(facts: &str, premises: &str) -> Result<Vec<(&'static str, BTreeSet<String>)>> {
    let mut answers = Vec::new();
    for (form, define, read) in [
        ("select", String::new(), asking(&premises)),
        (
            "deduce",
            format!("(rule (deduce (?p :hit/yes true)) {premises})"),
            "(select (?p :hit/yes ?y))".to_string(),
        ),
        (
            "induce",
            format!(
                "(induce {{:when #{{{}}} :assert #{{(?p :hit/stored true)}}}})",
                premises
            ),
            "(select (?p :hit/stored ?y))".to_string(),
        ),
        (
            "concept",
            format!(
                "(concept :hit/one :the xyz.hit/one :as {{:x any}})
                     (rule (deduce (?p :hit/one {{:x ?x}})) {premises})"
            ),
            "(select (?p :hit/one {:x ?x}))".to_string(),
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, define.as_str(), facts] {
            let (_, said) = notebook.submit(text).await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        }
        let (rows, _) = notebook.submit(&read).await?;
        let subjects = rows
            .iter()
            .filter_map(|row| {
                Some(
                    row.trim_start_matches(['(', '['])
                        .split_once(' ')?
                        .0
                        .to_string(),
                )
            })
            .collect();
        answers.push((form, subjects));
    }
    Ok(answers)
}

/// `3.0` is the whole number 3, and `3.5` is none: a `float` joined with an
/// `integer` or a `natural`, through one variable or two tied by `=`, in
/// either order, answers the first alone.
#[dialog_common::test]
async fn it_joins_a_float_with_a_whole_number_alike_in_every_form() -> Result<()> {
    let facts = "(assert (x:1 :a/f 3.0)) (assert (x:1 :a/i 3)) (assert (x:1 :a/n 3))
                 (assert (x:4 :a/f 3.5)) (assert (x:4 :a/i 3)) (assert (x:4 :a/n 3))";
    for whole in [":a/i", ":a/n"] {
        for premises in [
            format!("(?p :a/f ?x) (?p {whole} ?x)"),
            format!("(?p {whole} ?x) (?p :a/f ?x)"),
            format!("(?p :a/f ?x) (?p {whole} ?y) (?x = ?y)"),
            format!("(?p {whole} ?y) (?p :a/f ?x) (?y = ?x)"),
        ] {
            for (form, subjects) in answers(facts, &premises).await? {
                assert_eq!(
                    subjects,
                    BTreeSet::from(["x:1".to_string()]),
                    "{form} of {premises}"
                );
            }
        }
    }
    Ok(())
}

/// A `float` that may be missing beside an `any` read of the same variable:
/// a `2.5` beside a `2` is two numbers, a `2.0` beside a `2` one.
#[dialog_common::test]
async fn it_joins_a_float_that_may_be_missing_with_any_alike_in_every_form() -> Result<()> {
    let facts = "(assert (x:1 :a/t \"a\")) (assert (x:1 :a/f 2.0)) (assert (x:1 :a/u 2))
                 (assert (x:4 :a/t \"a\")) (assert (x:4 :a/f 0.5)) (assert (x:4 :a/u 0.5))
                 (assert (x:5 :a/t \"a\")) (assert (x:5 :a/f 2.5)) (assert (x:5 :a/u 2))";
    let held = BTreeSet::from(["x:1".to_string(), "x:4".to_string()]);
    for premises in [
        "(?p :a/t ?t) (?p :a/f (option ?x)) (?p :a/u ?x)",
        "(?p :a/t ?t) (?p :a/u ?x) (?p :a/f (option ?x))",
    ] {
        for (form, subjects) in answers(facts, premises).await? {
            assert_eq!(subjects, held, "{form} of {premises}");
        }
    }
    Ok(())
}
