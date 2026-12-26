//! A form with several problems is refused with each of them, the same ones
//! in every order it is written in (#1191), and with none that only follows
//! from another.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
    (claim (:c/n integer) :xyz.c/n)
    (claim (:c/t text) :xyz.c/t)
    (claim (:c/tag entity) :xyz.c/tag)
    (claim (:c/any any) :xyz.c/any)
    (claim (:c/score* integer) :xyz.c/score)
    (claim (:out/n integer) :xyz.out/n)
    (claim (:out/t text) :xyz.out/t)
    (claim (:app/page {:html any}) :xyz.app/page)
    (claim (:app/save {:t text :n integer}) :xyz.app/save)"#;

/// What `document` is refused with: each refusal, and the part of the
/// document it is said of, as it is written there.
fn refused(document: &str) -> Result<Vec<(Error, String)>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    Ok(checked
        .refusals()
        .map(|said| {
            let error = said.refusal.clone().expect("a refusal has an error");
            let span = said.span.expect("a refusal of a text has a place");
            let line = document
                .lines()
                .nth(span.start.line as usize)
                .unwrap_or_default();
            (
                error,
                line[span.start.column as usize..span.end.column as usize].to_string(),
            )
        })
        .collect())
}

/// Asserts that `form`, with `premises` at its `%` in every order, is
/// refused of each of `parts`, and of nothing else, for the same reasons.
fn assert_refused(form: &str, premises: &[&str], parts: &[&str]) -> Result<()> {
    let mut first: Option<BTreeSet<(String, String)>> = None;
    for order in orders(premises) {
        let document = form.replace('%', &order.join(" "));
        let found = refused(&document)?;
        let said: BTreeSet<(String, String)> = found
            .iter()
            .map(|(error, part)| (error.to_string(), part.clone()))
            .collect();
        assert_eq!(said.len(), found.len(), "{document}: {found:#?}");
        let of: BTreeSet<&str> = said.iter().map(|(_, part)| part.as_str()).collect();
        assert_eq!(of, parts.iter().copied().collect(), "{document}: {said:#?}");
        assert_eq!(&said, first.get_or_insert(said.clone()), "{document}");
    }
    Ok(())
}

/// Each relation no claim declares is said, in a select, a rule and a
/// concept, among its premises, under `unless` and in what it concludes.
#[dialog_common::test]
fn it_says_every_relation_no_claim_declares() -> Result<()> {
    let premises = [
        "(?c :no/a ?x)",
        "(?c :c/t ?t)",
        "(?c :no/b ?y :no/c ?z)",
        "(unless (?c :no/d ?x))",
    ];
    let parts = [":no/a", ":no/b", ":no/c", ":no/d"];
    assert_refused("(select (?c :c/n ?n) %)", &premises, &parts)?;
    assert_refused("(deduce (?c :out/t ?t) %)", &premises, &parts)?;
    assert_refused("(concept (?c :it/is {:t ?t}) %)", &premises, &parts)?;
    assert_refused(
        "(deduce (?c :no/e ?t) %)",
        &premises,
        &[&parts[..], &[":no/e"]].concat(),
    )
}

/// Problems of several kinds in one form are each said: a formula there is
/// not, and a value read as two types, which took turns by the order.
#[dialog_common::test]
fn it_says_problems_of_several_kinds() -> Result<()> {
    assert_refused(
        "(select (?c :c/n ?h) %)",
        &[
            "(?h != ?n)",
            "(?h :c/tag x:1)",
            "(?c :no/a ?n)",
            "(frobnicate ?c)",
        ],
        &["(?h != ?n)", "(?h :c/tag x:1)", ":no/a", "(frobnicate ?c)"],
    )
}

/// What only follows from a premise that is refused is not said: the
/// variable it would have bound is of no type, and nothing is said of what
/// is written with it.
#[dialog_common::test]
fn it_says_the_cause_alone() -> Result<()> {
    assert_refused(
        "(deduce (?c :out/n ?x) %)",
        &[
            "(?c :no/a ?x)",
            "(?c :c/t ?t)",
            "({:of ?x :with 1} math/sum ?r)",
        ],
        &[":no/a"],
    )?;
    // Two writes of a value of another type are two problems.
    assert_refused(
        "(induce {:when #{(?c :c/t ?t)} :assert #{%}})",
        &["(?c :out/n ?t)", "(?c :c/n ?t)"],
        &["(?c :out/n ?t)", "(?c :c/n ?t)"],
    )
}

/// Every handler of a view that posts what it may not is said, every field
/// of one that is filled with what it does not hold, and what is wrong
/// with the view's premises beside them.
#[dialog_common::test]
fn it_says_every_handler_of_a_view() -> Result<()> {
    let view = "(view/html (?c :app/page [:div \
        [:button {:onclick (:no/post! {:t ?t})}] \
        [:button {:onclick (:app/save! {:t ?t})}] \
        [:button {:onclick (:app/save! {:t ?n :n ?t})}]]) %)";
    let handlers = [
        "(:no/post! {:t ?t})",
        "(:app/save! {:t ?t})",
        "(:app/save! {:t ?n :n ?t})",
    ];
    assert_refused(view, &["(?c :c/t ?t)", "(?c :c/n ?n)"], &handlers)?;
    assert_eq!(
        refused(&view.replace('%', "(?c :c/t ?t) (?c :c/n ?n)"))?
            .iter()
            .filter(|(error, _)| matches!(error, Error::Mistyped(_)))
            .count(),
        2
    );
    assert_refused(
        view,
        &["(?c :c/t ?t)", "(?c :c/n ?n)", "(?c :no/a ?x)"],
        &[&handlers[..], &[":no/a"]].concat(),
    )
}

/// A refusal of a form that folds, or whose equalities are closed, is said
/// of the part its author wrote, and not of what stands at its place once
/// the form is read.
#[dialog_common::test]
fn it_says_the_part_as_written_of_a_form_read_as_another() -> Result<()> {
    assert_refused(
        "(concept (?c :it/is {:n ?n :all ?s}) %)",
        &[
            "(?c :no/name _)",
            "(?c :c/score* (count ?n))",
            "(?c :no/score* (distinct ?s))",
        ],
        &[":no/name", ":no/score*"],
    )?;
    assert_refused(
        "(deduce (?c :out/t ?t) %)",
        &[
            "(?k = \"a\")",
            "(?c :c/t ?t)",
            "(?c :no/a ?k)",
            "(?c :no/b ?t)",
        ],
        &[":no/a", ":no/b"],
    )
}
