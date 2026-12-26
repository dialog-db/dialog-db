//! A comparison of a variable that no premise gives a value is refused in
//! every form, at that comparison, however the premises are ordered (#1820).
//! It is almost always a misspelt name, and an `=` of two of them was passed
//! over in silence by a select, a concept and a short `deduce`.

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
#[path = "support/spellings.rs"]
mod spellings;
use session::Notebook;
use spellings::orders;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim (:a/t text) :xyz.a/t) (claim (:a/n integer) :xyz.a/n) \
     (claim (:a/o* text) :xyz.a/o) (claim (:out/r* any) :xyz.out/r)";

/// Each form that holds premises, theirs at the `%`.
const FORMS: [&str; 6] = [
    "(select (?p :a/t ?t) %)",
    "(concept (?p :c/r* {:t ?t}) (?p :a/t ?t) %)",
    "(deduce (?p :out/r* ?t) (?p :a/t ?t) %)",
    "(deduce {:when #{(?p :a/t ?t) %} :assert #{(?p :out/r* ?t)}})",
    "(induce {:when #{(?p :a/t ?t) %} :assert #{(?p :out/r* ?t)}})",
    "(effect (?p :a/t ?t) @name :xyz.out/told % (assert (?p :out/r* ?t)))",
];

/// What `document` is refused with, beside the part each refusal is said of.
fn refused(document: &str) -> Result<Vec<(Error, String)>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    let refused = checked.refusals().map(|said| {
        let error = said.refusal.clone().expect("a refusal has an error");
        let span = said.span.expect("a refusal of a text has a place");
        let part = span.start.column as usize..span.end.column as usize;
        (error, document[part].to_string())
    });
    Ok(refused.collect())
}

/// Asserts that every form with `premises`, in every order, is refused of
/// each of `said`, a comparison and the names in it without a value, and of
/// nothing else.
fn assert_unvalued(premises: &[&str], said: &[(&str, &[&str])]) -> Result<()> {
    for form in FORMS {
        for order in orders(premises) {
            let document = form.replace('%', &order.join(" "));
            let mut found = Vec::new();
            for (error, part) in refused(&document)? {
                assert!(
                    matches!(&error, Error::Unvalued(..)),
                    "{document}: {part}: {error}"
                );
                if let Error::Unvalued(comparison, names) = error {
                    assert_eq!(comparison, part, "{document}");
                    found.push((part, names));
                }
            }
            found.sort();
            let mut said: Vec<(String, Vec<String>)> = said
                .iter()
                .map(|(part, names)| {
                    let names = names.iter().map(ToString::to_string);
                    (part.to_string(), names.collect())
                })
                .collect();
            said.sort();
            assert_eq!(found, said, "{document}");
        }
    }
    Ok(())
}

#[dialog_common::test]
fn it_refuses_an_equality_nothing_gives_a_value() -> Result<()> {
    assert_unvalued(&["(?x = ?y)"], &[("(?x = ?y)", &["x", "y"])])?;
    assert_unvalued(&["(?x = ?x)"], &[("(?x = ?x)", &["x"])])?;
    assert_unvalued(
        &["(?x = ?y)", "(?y = ?z)"],
        &[("(?x = ?y)", &["x", "y"]), ("(?y = ?z)", &["y", "z"])],
    )?;
    assert_unvalued(
        &["(?p :a/o* ?o)", "(?x = ?y)", "(unless (?p :a/n 1))"],
        &[("(?x = ?y)", &["x", "y"])],
    )
}

/// Each comparison is said, not the one the order of the premises chooses.
#[dialog_common::test]
fn it_refuses_every_comparison_nothing_gives_a_value() -> Result<()> {
    assert_unvalued(&["(?x < ?t)"], &[("(?x < ?t)", &["x"])])?;
    assert_unvalued(
        &["(?z1 > 3)", "(?z2 < 4)"],
        &[("(?z1 > 3)", &["z1"]), ("(?z2 < 4)", &["z2"])],
    )?;
    assert_unvalued(
        &["(?x = ?y)", "(?z < 4)", "(?t > \"a\")"],
        &[("(?x = ?y)", &["x", "y"]), ("(?z < 4)", &["z"])],
    )
}

/// What a comparison without a value stands beside is said too, and what
/// follows from it is not: `?x` has no value for the `unless` either.
#[dialog_common::test]
fn it_says_what_stands_beside_it() -> Result<()> {
    for form in FORMS {
        for order in orders(&["(?x = ?y)", "(?p :no/a ?a)", "(unless (?p :a/o* ?x))"]) {
            let document = form.replace('%', &order.join(" "));
            let said = refused(&document)?;
            let [first, second] = said.as_slice() else {
                panic!("{document}: {said:#?}");
            };
            let both = [first, second];
            assert!(
                both.iter()
                    .any(|(error, _)| matches!(error, Error::Unvalued(..)))
                    && both
                        .iter()
                        .any(|(error, _)| matches!(error, Error::Undeclared(..))),
                "{document}: {said:#?}"
            );
        }
    }
    Ok(())
}

/// A value reaches a variable through any number of equalities, from a read,
/// a constant or a formula, whichever is written first.
#[dialog_common::test]
async fn it_accepts_a_variable_an_equality_gives_a_value() -> Result<()> {
    for premises in [
        vec!["(?t = ?x)", "(?x = ?y)"],
        vec!["(?x = 3)", "(?y = ?x)", "(?y < 4)"],
        vec![
            "(?p :a/n ?n)",
            "({:of ?n :with 1} math/sum ?r)",
            "(?r = ?q)",
        ],
    ] {
        for order in orders(&premises) {
            for form in FORMS {
                let document = form.replace('%', &order.join(" "));
                assert_eq!(refused(&document)?, [], "{document}");
            }
            let premises = order.join(" ");
            for (define, select, row) in [
                (
                    "",
                    format!("(select (?p :a/t ?t) {premises})"),
                    r#"(z:1 :a/t "1")"#,
                ),
                (
                    FORMS[1],
                    "(select (?p :c/r* ?r))".into(),
                    r#"(z:1 :c/r* {:t "1"})"#,
                ),
                (
                    FORMS[2],
                    "(select (?p :out/r* ?r))".into(),
                    r#"(z:1 :out/r* "1")"#,
                ),
                (
                    FORMS[3],
                    "(select (?p :out/r* ?r))".into(),
                    r#"(z:1 :out/r* "1")"#,
                ),
                (
                    FORMS[4],
                    "(select (?p :out/r* ?r))".into(),
                    r#"(z:1 :out/r* "1")"#,
                ),
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                notebook.submit(&define.replace('%', &premises)).await?;
                notebook.submit(r#"(assert (z:1 :a/t "1" :a/n 2))"#).await?;
                let (rows, refused) = notebook.submit(&select).await?;
                assert_eq!(refused, [], "{define} {select}");
                assert_eq!(rows, [row], "{define} {select}");
            }
        }
    }
    Ok(())
}
