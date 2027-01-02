//! A select gives one verdict and one answer in every order that begins
//! with the fact it shows, the one a `deduce` and a concept give of its
//! premises, and is refused in those words where it begins with no fact
//! (#1869, #1042).

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const FACTS: &str = r#"
(concept :a/t :the xyz.a/t :as text)
(concept :a/n :the xyz.a/n :as natural)
(concept :a/n8 :the xyz.a/n8 :as natural8)
(concept :a/b :the xyz.a/b :as boolean)
(concept :k/r :the xyz.k/r :as any)
(concept :o/v :the xyz.o/v :as any)
(assert (x:1 :a/t "a"))
(assert (x:1 :a/n 3))
(assert (x:1 :k/r {:m 1}))
(assert (x:2 :a/t "b"))
(assert (x:2 :k/r {:m 1 :n 2}))
(assert (x:3 :a/t "c"))
(assert (x:3 :k/r {:m 2}))
(assert (x:3 :a/b true))"#;

/// `premises` in every order.
fn orders(premises: &[&str]) -> Vec<Vec<String>> {
    if premises.is_empty() {
        return vec![Vec::new()];
    }
    let mut found = Vec::new();
    for at in 0..premises.len() {
        let mut left = premises.to_vec();
        let first = left.remove(at);
        for mut tail in orders(&left) {
            tail.insert(0, first.to_string());
            found.push(tail);
        }
    }
    found
}

/// The subjects `form` answers, or those `ask` does once it is given.
async fn answered(form: &str, ask: Option<&str>) -> Result<BTreeSet<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(FACTS).await?;
    let (mut rows, _) = notebook.submit(form).await?;
    if let Some(ask) = ask {
        (rows, _) = notebook.submit(ask).await?;
    }
    Ok(["x:1", "x:2", "x:3"]
        .into_iter()
        .filter(|of| rows.iter().any(|row| row[1..].starts_with(of)))
        .map(str::to_string)
        .collect())
}

/// Each body answers the same subjects in every order, whichever fact of it
/// the select shows, and in both spellings of a `deduce`.
#[dialog_common::test]
async fn it_answers_alike_whichever_fact_a_select_shows() -> Result<()> {
    let cases: &[(&[&str], &[&str])] = &[
        // Two reads that may be missing and share no type meet where both
        // are missing.
        (
            &[
                "(?p :a/t ?t)",
                "(?p :a/n (option ?v))",
                "(?p :a/b (option ?v))",
            ],
            &["x:2"],
        ),
        (
            &[
                "(?p :a/t ?t)",
                "(?p :a/n (option ?v))",
                "(?p :a/t (option ?v))",
            ],
            &[],
        ),
        // A record tied by `=` is a value as a tuple is.
        (&["(?p :a/t ?t)", "(?h = {:a 1})"], &["x:1", "x:2", "x:3"]),
        (
            &["(?p :a/t _)", "(?h = {:m \"done\"})"],
            &["x:1", "x:2", "x:3"],
        ),
        (&["(?p :a/t ?t)", "(?h = {:a ?t})"], &["x:1", "x:2", "x:3"]),
        (&["(?p :a/t ?t)", "(?h = [?t])"], &["x:1", "x:2", "x:3"]),
        (
            &[
                "(?p :a/t ?t)",
                "(?p :a/n (option ?w))",
                "(?h = {:a (option ?w)})",
            ],
            &["x:1", "x:2", "x:3"],
        ),
        // It is the record it says and no more.
        (&["(?p :k/r ?h)", "(?h = {:m ?a})"], &["x:1", "x:3"]),
        (
            &["(?p :k/r ?h)", "(?h = {:m ?a ... _})"],
            &["x:1", "x:2", "x:3"],
        ),
        // So it is under `unless`: each record is equal to it or is not.
        (&["(?p :k/r ?h)", "(unless (?h = {:m 1}))"], &["x:2", "x:3"]),
        (&["(?p :k/r ?h)", "(unless (?h = {:m _}))"], &["x:2"]),
        (&["(?p :k/r ?h)", "(unless (?h = {:m 1 ... _}))"], &["x:3"]),
        // A blank equals every record, one whose member is missing too, so
        // `unless` leaves out each row.
        (&["(?p :a/t ?t)", "(unless ({:k ?t} = _))"], &[]),
        (&["(?p :a/t ?t)", "(unless ({:k ?t} = {:k _}))"], &[]),
        (
            &[
                "(?p :a/t ?t)",
                "(?p :a/n (option ?n))",
                "(unless ({:k ?n} = _))",
            ],
            &[],
        ),
        // A sized read is a read of its type.
        (
            &[
                "(?p :a/t ?t)",
                "(?p :a/n8 (option ?v))",
                "(?p :a/b (option ?v))",
            ],
            &["x:1", "x:2"],
        ),
    ];
    for (premises, expected) in cases {
        let expected: BTreeSet<String> = expected.iter().map(|of| of.to_string()).collect();
        for order in orders(premises) {
            let body = order.join(" ");
            let ask = Some("(?p :o/v ?v)");
            let mut forms = vec![
                (format!("(rule (deduce (?p :o/v true)) {body})"), ask),
                (
                    format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/v true)}}}})"),
                    ask,
                ),
            ];
            if order[0].starts_with("(?p ") {
                forms.push((asking(&body), None));
            }
            for (form, ask) in forms {
                let found = answered(&form, ask).await;
                assert!(
                    matches!(&found, Ok(found) if *found == expected),
                    "{form}: {found:?}"
                );
            }
        }
    }
    Ok(())
}

/// A select that begins with a premise that is no fact is refused, whatever
/// premise it is, saying what to write first, which then runs.
#[dialog_common::test]
async fn it_refuses_a_select_that_begins_with_no_fact() -> Result<()> {
    for first in [
        "(?t = ?w)",
        "(?h = {:a 1})",
        "(?t = \"a\")",
        "(?t != \"a\")",
        "(?t < \"b\")",
        "(text ?t)",
        "(?t text-length ?n)",
        "(unless (?p :a/n _))",
        "(unless (?t = ?w))",
    ] {
        for (form, select) in [
            (
                format!("(query (deduce (my:row :my/row* {first})) (?p :a/t ?t))"),
                Some(format!("(query (deduce (my:row :my/row* {{:p ?p :t ?t}})) {first} (?p :a/t ?t))")),
            ),
            (format!("{first}"), None),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(FACTS).await?;
            let error = notebook.submit(&form).await.expect_err(&form);
            let said = format!("{error:#}");
            assert!(said.contains("line 1, column 9"), "{form}: {said}");
            assert!(said.contains(first), "{form}: {said}");
            assert!(
                said.contains(select.as_deref().unwrap_or("(?t :rel ?v)")),
                "{form}: {said}"
            );
            let error = error.downcast::<Error>()?;
            assert!(
                matches!(&error, Error::Unshown(_, shown) if *shown == select),
                "{form}: {error:?}"
            );
        }
    }
    // What is no premise at all is no form, as before.
    let mut notebook = Notebook::open().await?;
    let error = notebook
        .submit("(nothing ?t)")
        .await
        .expect_err("no form");
    let error = error.downcast::<Error>()?;
    assert!(matches!(&error, Error::Unknown(_)), "{error:?}");
    Ok(())
}
