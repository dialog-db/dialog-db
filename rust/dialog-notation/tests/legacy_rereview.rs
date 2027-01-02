//! The checks the re-review of the legacy-removal fix round probed: a
//! number written out reaching a formula through a variable, a quotient
//! of a read of `any` by a whole float, a literal kept in a `float`
//! field read back by a pattern, and one variable tied to one number
//! written two ways.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :src/n :the xyz.src/n :as natural)
(concept :src/any :the xyz.src/any :as any)
(concept :dst/n :the xyz.dst/n :as natural)
(concept :dst/f :the xyz.dst/f :as float)
(concept :dst/f2 :the xyz.dst/f2 :as float)
(concept :dst/any :the xyz.dst/any :as any)
(concept :app/title :the xyz.app/title :as text)
(concept :x/pair :the xyz.x/pair :as {:a any :b any})"#;

fn refusals(document: &str) -> Vec<Error> {
    let analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{CLAIMS}\n{document}"));
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// Finding 7's class (2860121f4 covers `?n + 1.5` written in the formula,
/// and `?y + 1.5` with `(?y = ?n)`): a number written out that a natural
/// cannot hold reaches the formula through a variable, `(?k = 1.5)`.
/// The check accepts it, and the rule concludes `4` of `3 + 1.5`, into a
/// natural field and into an `any` one alike. Required: `Error::Mistyped`
/// at the check, naming the types written, and nothing concluded.
#[dialog_common::test]
async fn it_refuses_an_inexact_literal_reaching_a_formula_through_a_variable() -> Result<()> {
    for (rule, read) in [
        (
            "(deduce {:when #{(?p :src/n ?x) (?k = 1.5) ({:of ?x :with ?k} math-sum ?r)} :assert #{(?p :dst/n ?r)}})",
            "(?p :dst/n ?v)",
        ),
        (
            "(deduce {:when #{(?p :src/n ?x) (?k = 1.5) ({:of ?x :with ?k} math-sum ?r)} :assert #{(?p :dst/any ?r)}})",
            "(?p :dst/any ?v)",
        ),
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.declared == "natural" && mistyped.bound == "float"),
            "{rule}: {refused:?}"
        );
        let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
        notebook.submit(CLAIMS).await?;
        assert!(notebook.submit(rule).await.is_err(), "{rule} is refused");
        notebook.submit("(assert (e:1 :src/n 3))").await?;
        let (rows, _) = notebook.submit(read).await?;
        assert!(rows.is_empty(), "{rule} concluded {rows:?}");
    }
    Ok(())
}

/// The engine change of 04cda2167 (`Numeric::admissible` of `2.0` is
/// every number type): a quotient of a read of `any` by `2.0` now divides
/// a natural value as naturals. Of `3` it concluded `1.5` into a float
/// field on 0161bed1e, and concludes `1.0` on 2860121f4; into an `any`
/// field `1.5` before, `1` now. Required: what answered before answers
/// the same, or the rule is refused at the check, `Error::Mistyped`, and
/// concludes nothing.
#[dialog_common::test]
async fn a_quotient_of_any_by_a_whole_float_answers_as_before() -> Result<()> {
    let rule =
        "(rule (deduce (?p :dst/f ?r)) (?p :src/any ?x) ({:of ?x :by 2.0} math-quotient ?r))";
    let refused = refusals(rule);
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    if !refused.is_empty() {
        // Arithmetic of an `any` read is refused at the check as no one
        // number type (the maintainer, 2026-12-16, "Approve narrowing").
        assert!(
            matches!(refused.as_slice(), [Error::Unsupported(_)]),
            "{refused:?}"
        );
        assert!(notebook.submit(rule).await.is_err(), "{rule} is refused");
        notebook.submit("(assert (e:1 :src/any 3))").await?;
        let (rows, _) = notebook.submit("(?p :dst/f ?v)").await?;
        assert!(rows.is_empty(), "{rows:?}");
        return Ok(());
    }
    notebook.submit(rule).await?;
    notebook
        .submit("(assert (e:1 :src/any 3)) (assert (e:2 :src/any 2.5))")
        .await?;
    let (rows, _) = notebook.submit("(?p :dst/f ?v)").await?;
    assert_eq!(
        rows,
        ["(xyz.dst {:of e:1 :f 1.5})", "(xyz.dst {:of e:2 :f 1.25})"]
    );
    Ok(())
}

/// The nearest-float ruling (the maintainer, 2026-12-15: a literal
/// flowing into a float type takes the nearest value of that type): 2^53 + 1
/// written into a `float` field is kept as 2^53, so a pattern of either
/// number finds it, and what is reported is a float. `0.1` written in is
/// `(?v <= 0.1)`.
#[dialog_common::test]
async fn a_literal_kept_in_a_float_field_is_its_nearest_float_however_read() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (x:1 :dst/f2 9007199254740993)) (assert (x:2 :dst/f2 0.1))")
        .await?;
    let (rows, _) = notebook
        .submit("(?p :dst/f2 9007199254740992)")
        .await?;
    assert!(
        rows.iter().any(|row| row.starts_with("(x:1 ")),
        "x:1 reads 9007199254740992.0 as ?v, and a read of 9007199254740992 misses it: {rows:?}"
    );
    let (rows, _) = notebook
        .submit("(?p :dst/f2 9007199254740993)")
        .await?;
    assert!(
        !rows
            .iter()
            .any(|row| row.ends_with(":dst/f2 9007199254740993)")),
        "a float fact reported as 9007199254740993: {rows:?}"
    );
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (?v <= 0.1))")
        .await?;
    assert!(
        rows.iter().any(|row| row.starts_with("[x:2 ")),
        "0.1 written in is not at most 0.1: {rows:?}"
    );
    Ok(())
}

/// Finding 5's class: `[:a 1]` and `[:a 1.0]` are one value (2860121f4),
/// but one variable tied to `1` and to `1.0` is refused, `Error::Refused`
/// ("?h is tied to both 1 and 1.0, which no value is"). Required: one
/// number written two ways is one value, accepted, and the select
/// answers what `(?h = 1) (?h = 1)` answers.
#[dialog_common::test]
async fn one_variable_tied_to_one_number_written_two_ways_is_one_value() -> Result<()> {
    let read = "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :app/title ?t) (?h = 1) (?h = 1.0))";
    let refused = refusals(read);
    assert!(refused.is_empty(), "{refused:?}");
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit("(assert (e:1 :app/title \"t\"))").await?;
    let (rows, _) = notebook.submit(read).await?;
    let (same, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :app/title ?t) (?h = 1) (?h = 1))")
        .await?;
    assert_eq!(rows, same);
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}
