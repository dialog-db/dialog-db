//! The checks the re-review of the legacy-removal fix round probed: a
//! number written out reaching a formula through a variable, a quotient
//! of a read of `any` by a whole float, a literal kept in a `float32`
//! field read back by a pattern, a concept's kept clauses after its rule
//! is retracted, and one variable tied to one number written two ways.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/n natural) :xyz.src/n)
(claim (:src/any any) :xyz.src/any)
(claim (:dst/n natural) :xyz.dst/n)
(claim (:dst/f float) :xyz.dst/f)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/any any) :xyz.dst/any)
(claim (:app/title text) :xyz.app/title)
(claim (:x/pair {:a any :b any}) :xyz.x/pair)"#;

fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{document}"));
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
            "(deduce (?p :dst/n ?r) (?p :src/n ?x) (?k = 1.5) ({:of ?x :with ?k} math/sum ?r))",
            "(select (?p :dst/n ?v))",
        ),
        (
            "(deduce (?p :dst/any ?r) (?p :src/n ?x) (?k = 1.5) ({:of ?x :with ?k} math/sum ?r))",
            "(select (?p :dst/any ?v))",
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
    let rule = "(deduce (?p :dst/f ?r) (?p :src/any ?x) ({:of ?x :by 2.0} math/quotient ?r))";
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
        let (rows, _) = notebook.submit("(select (?p :dst/f ?v))").await?;
        assert!(rows.is_empty(), "{rows:?}");
        return Ok(());
    }
    notebook.submit(rule).await?;
    notebook
        .submit("(assert (e:1 :src/any 3)) (assert (e:2 :src/any 2.5))")
        .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/f ?v))").await?;
    assert_eq!(rows, ["(xyz.dst e:1 f: 1.5)", "(xyz.dst e:2 f: 1.25)"]);
    Ok(())
}

/// The nearest-float ruling (the maintainer, 2026-12-15: a literal
/// flowing into a float type takes the nearest value of that type). On
/// 2860121f4 a literal is kept as written and only a read through the
/// `float32` lens rounds it, so `16777217` written into a `float32` field
/// reads `16777216.0` as `?v`, but a read of the field's value written
/// out disagrees: `(?p :dst/f32 16777216)` misses it, and `(?p :dst/f32
/// 16777217)` finds it and reports `16777217`, a value no `float32` is.
/// Likewise `0.1` written in is not `(<= ?v 0.1)`. Before the round both
/// literals were refused, so every value kept was its own nearest
/// `float32`. Required: the fact is the nearest `float32` however it is
/// read.
#[dialog_common::test]
async fn a_literal_kept_in_a_float32_field_is_its_nearest_float32_however_read() -> Result<()> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (x:1 :dst/f32 16777217)) (assert (x:2 :dst/f32 0.1))")
        .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/f32 16777216))").await?;
    assert!(
        rows.iter().any(|row| row.starts_with("(x:1 ")),
        "x:1 reads 16777216.0 as ?v, and a read of 16777216 misses it: {rows:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/f32 16777217))").await?;
    assert!(
        !rows.iter().any(|row| row.ends_with(":dst/f32 16777217)")),
        "a float32 fact reported as 16777217: {rows:?}"
    );
    let (rows, _) = notebook
        .submit("(select (?p :dst/f32 ?v) (?v <= 0.1))")
        .await?;
    assert!(
        rows.iter().any(|row| row.starts_with("(x:2 ")),
        "0.1 written in is not at most 0.1: {rows:?}"
    );
    Ok(())
}

/// Finding 6's fix keeps an earlier document's concept clauses in
/// `Relations::bindings`, which only accumulate. A concept's rule can be
/// retracted in milestone 1, `(retract rule:…)` (`Analyzer::unrule`),
/// and once it is, a read of the concept that no clause can make hold
/// itself is still refused, `Error::Circular`. Required: after the
/// retraction the read is checked through the clauses that remain, and
/// accepted.
#[dialog_common::test]
fn a_retracted_concepts_clauses_no_longer_refuse_a_read() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, CLAIMS);
    assert!(checked.refusals().next().is_none());
    let defined = check(
        &mut analyzer,
        "(concept (?p :x/pair {:a ?a :b ?b}) (?p :app/title ?t) (?a = [:w ?b]) (?b = ?t))",
    );
    assert!(defined.refusals().next().is_none());
    let rules: Vec<String> = defined
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(rules.len(), 1, "{rules:?}");
    let read = "(select (?p :x/pair {:a ?h :b ?h}))";
    let refused: Vec<Error> = check(&mut analyzer.clone(), read)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(refused.as_slice(), [Error::Circular(..)]),
        "{refused:?}"
    );
    let retracted = check(&mut analyzer, &format!("(retract {})", rules[0]));
    assert!(retracted.refusals().next().is_none());
    assert!(
        retracted
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Unrule(_)))
    );
    let refused: Vec<Error> = check(&mut analyzer, read)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        refused.is_empty(),
        "the retracted clause refuses: {refused:?}"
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
    let read = "(select (?p :app/title ?t) (?h = 1) (?h = 1.0))";
    let refused = refusals(read);
    assert!(refused.is_empty(), "{refused:?}");
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit("(assert (e:1 :app/title \"t\"))").await?;
    let (rows, _) = notebook.submit(read).await?;
    let (same, _) = notebook
        .submit("(select (?p :app/title ?t) (?h = 1) (?h = 1))")
        .await?;
    assert_eq!(rows, same);
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}
