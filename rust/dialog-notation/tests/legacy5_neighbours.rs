//! Neighbours of the fourth legacy re-review's probes: arithmetic
//! computed on what each claim reads, whichever path writes it (infix,
//! by the engine's name, `!=` of it) and whether it must hold or
//! must not, its result read through a claim of its own type too; two
//! variables read by claims of other types compared as the join of the
//! two reads compares them, by `=`, `!=` and `unless`; a whole number
//! written with a point where a natural or an integer stands; a
//! concept's field typed by every clause that reads it; and an infix
//! operand that holds no number refused at the check under `unless` and
//! `!=` too, nothing written; and a number written out tied to a
//! variable read as two number types refused at the check as
//! unsupported.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/n natural) :xyz.src/n)
(claim (:src/i integer) :xyz.src/i)
(claim (:src/f float) :xyz.src/f)
(claim (:src/g float) :xyz.src/g)
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:src/any any) :xyz.src/any)
(claim (:src/t text) :xyz.src/t)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/n natural) :xyz.dst/n)
(claim (:dst/any any) :xyz.dst/any)"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    assert!(check(&mut analyzer, CLAIMS).refusals().next().is_none());
    check(&mut analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        let (_, said) = notebook.submit(step).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{step}: {said:?}"
        );
    }
    Ok(notebook)
}

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect()
}

/// Write `the` of `of` as `is` through the engine's own spelling, as a
/// peer's fact arrives, past the checked claim.
async fn planted(notebook: &Notebook, the: &str, of: &str, is: dialog_query::Value) -> Result<()> {
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is,
        cardinality: Some(dialog_query::Cardinality::One),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// The subjects `(select premises extra)` answers, or what refused it.
async fn answered(
    notebook: &mut Notebook,
    premises: &str,
    extra: &str,
) -> Result<BTreeSet<String>, String> {
    match notebook
        .submit(&format!("(select {premises} {extra})"))
        .await
    {
        Ok((rows, said)) => match said.iter().find_map(|said| said.refusal.as_ref()) {
            Some(refusal) => Err(format!("{refusal:?}")),
            None => Ok(subjects(&rows)),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

/// Whether `holds`, among `premises`, and each of `fails` are each other's
/// exact complement among what `premises` alone answer: no subject in
/// both, none in neither. A mistake is pushed to `wrong`.
async fn partitioned(
    notebook: &mut Notebook,
    premises: &str,
    holds: &str,
    fails: &[String],
    wrong: &mut Vec<String>,
) -> Result<()> {
    let all = answered(notebook, premises, "")
        .await
        .map_err(anyhow::Error::msg)?;
    let held = match answered(notebook, premises, holds).await {
        Ok(held) => held,
        Err(error) => {
            wrong.push(format!("{premises} {holds}: {error}"));
            return Ok(());
        }
    };
    for fails in fails {
        let failed = match answered(notebook, premises, fails).await {
            Ok(failed) => failed,
            Err(error) => {
                wrong.push(format!("{premises} {fails}: {error}"));
                continue;
            }
        };
        let both: Vec<_> = held.intersection(&failed).collect();
        let neither: Vec<_> = all
            .iter()
            .filter(|s| !held.contains(*s) && !failed.contains(*s))
            .collect();
        if !both.is_empty() || !neither.is_empty() {
            wrong.push(format!(
                "{premises}: {holds} and {fails}: in both {both:?}, in neither {neither:?}"
            ));
        }
    }
    Ok(())
}

/// Arithmetic is computed on what each claim reads, whichever way it is
/// written and whether it must hold or must not: an `any` holding `0.5`
/// beside a natural operand is `0.5`, a `float` beside a `float32` is the
/// `float` it holds, and a result read through a `float32` claim, or as
/// `any` holding a natural `5` beside a `5.5` made, is compared with the
/// number made as one number, as `unless` compares it. So `=` of
/// infix arithmetic and `!=` of it, and the engine's formula by name and
/// `unless` of it, answer no subject twice and leave none out.
#[dialog_common::test]
async fn it_computes_arithmetic_on_what_each_claim_reads_either_way() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :src/n 1)) (assert (x:1 :src/f 1.5)) (assert (x:1 :src/g 2.0)) \
         (assert (x:1 :src/f32 1.5))",
        "(assert (x:2 :src/n 0)) (assert (x:2 :src/f 0.1)) (assert (x:2 :src/g 0.05)) \
         (assert (x:2 :src/f32 0.1))",
        "(assert (x:3 :src/n 1)) (assert (x:3 :src/f 0.0)) (assert (x:3 :src/g 3.0)) \
         (assert (x:3 :src/f32 2.0))",
        "(assert (x:4 :src/g 2.5))",
    ])
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:1",
        dialog_query::Value::Float(0.5),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:2",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:3",
        dialog_query::Value::Float(1.5),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:4",
        dialog_query::Value::UnsignedInt(5),
    )
    .await?;
    let mut wrong = Vec::new();
    // One number type, whichever way it is written.
    for (premises, holds, unequal) in [
        (
            "(?p :src/g ?x) (?p :src/f ?r)",
            "(?r = (+ ?x : ?x))",
            Some("(?r != (+ ?x : ?x))"),
        ),
        (
            "(?p :src/g ?x) (?p :src/f ?r)",
            "({:of ?x :times 2} math/product ?r)",
            None,
        ),
        (
            "(?p :src/f32 ?x) (?p :src/f32 ?r)",
            "(?r = (+ ?x : ?x))",
            Some("(?r != (+ ?x : ?x))"),
        ),
    ] {
        let mut fails = vec![format!("(unless {holds})")];
        fails.extend(unequal.map(str::to_string));
        partitioned(&mut notebook, premises, holds, &fails, &mut wrong).await?;
    }
    // Each row below is a mix of number types, or reads `any`, refused at
    // the check (the maintainer, 2026-12-16, "Approve narrowing").
    for (premises, holds, unequal) in [
        // A result read as `any` holding a natural, beside a fraction made.
        (
            "(?p :src/g ?x) (?p :src/any ?r)",
            "(?r = (+ ?x : 3))",
            Some("(?r != (+ ?x : 3))"),
        ),
        (
            "(?p :src/g ?x) (?p :src/any ?r)",
            "({:of ?x :with 3} math/sum ?r)",
            None,
        ),
        // An `any` holding a fraction beside a natural operand.
        (
            "(?p :src/any ?x) (?p :src/n ?y) (?p :src/f ?r)",
            "(?r = (+ ?x : ?y))",
            Some("(?r != (+ ?x : ?y))"),
        ),
        (
            "(?p :src/any ?x) (?p :src/n ?y) (?p :src/f ?r)",
            "({:of ?x :with ?y} math/sum ?r)",
            None,
        ),
        (
            "(?p :src/any ?x) (?p :src/n ?y) (?p :src/f ?r)",
            "({:of ?x :by ?y} math/modulo ?r)",
            None,
        ),
        // A `float` beside a `float32` operand, of a natural result.
        (
            "(?p :src/f ?x) (?p :src/f32 ?y) (?p :src/n ?r)",
            "(?r = (- ?x : ?y))",
            Some("(?r != (- ?x : ?y))"),
        ),
        (
            "(?p :src/f ?x) (?p :src/f32 ?y) (?p :src/n ?r)",
            "({:of ?x :subtract ?y} math/difference ?r)",
            None,
        ),
        // A result read through a `float32` claim.
        (
            "(?p :src/g ?x) (?p :src/f32 ?r)",
            "(?r = (+ ?x : ?x))",
            Some("(?r != (+ ?x : ?x))"),
        ),
        (
            "(?p :src/g ?x) (?p :src/f32 ?r)",
            "({:of ?x :times 2} math/product ?r)",
            None,
        ),
    ] {
        let mut forms = vec![holds.to_string(), format!("(unless {holds})")];
        forms.extend(unequal.map(str::to_string));
        for form in forms {
            let read = format!("(select {premises} {form})");
            let refused = refusals(&read);
            if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
                wrong.push(format!("{read}: {refused:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Two variables read by claims of other types are compared by `=`,
/// `!=` and `unless` of `=` as the join of the two reads compares them,
/// through what both claims read: a peer's unrounded `0.1` read as `any`
/// beside a `float32` read of `0.1`, and an `any` holding a fraction
/// beside a natural, are each in exactly one of `=` and `!=`.
#[dialog_common::test]
async fn it_compares_two_variables_read_by_other_claims_as_their_join() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :src/n 1)) (assert (x:1 :src/f32 0.1))",
        "(assert (x:2 :src/n 1)) (assert (x:2 :src/f32 0.5))",
        "(assert (x:3 :src/n 2)) (assert (x:3 :src/f32 1.0))",
    ])
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:2",
        dialog_query::Value::Float(1.5),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:3",
        dialog_query::Value::UnsignedInt(1),
    )
    .await?;
    let mut wrong = Vec::new();
    for premises in [
        "(?p :src/any ?x) (?p :src/f32 ?y)",
        "(?p :src/f32 ?y) (?p :src/any ?x)",
        "(?p :src/any ?x) (?p :src/n ?y)",
    ] {
        partitioned(
            &mut notebook,
            premises,
            "(?x = ?y)",
            &["(?x != ?y)".into(), "(unless (?x = ?y))".into()],
            &mut wrong,
        )
        .await?;
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A whole number written with a point is the number it is where a
/// natural or an integer stands: `(?n = -0.0)` of a natural read answers
/// the stored `0`, `(?n = 1.0)` the stored `1`, and `(?i = -1.0)` of an
/// integer read the stored `-1`, as the same number written in the
/// read's pattern does, and `!=` of it answers every other.
#[dialog_common::test]
async fn it_reads_a_whole_number_written_with_a_point_as_the_number() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :src/n 0)) (assert (x:1 :src/i -1))",
        "(assert (x:2 :src/n 1)) (assert (x:2 :src/i 3))",
    ])
    .await?;
    let mut wrong = Vec::new();
    for (premises, holds, pattern, expected) in [
        ("(?p :src/n ?v)", "(?v = -0.0)", "(?p :src/n -0.0)", "x:1"),
        ("(?p :src/n ?v)", "(?v = 0.0)", "(?p :src/n 0.0)", "x:1"),
        ("(?p :src/n ?v)", "(?v = 1.0)", "(?p :src/n 1.0)", "x:2"),
        ("(?p :src/i ?v)", "(?v = -1.0)", "(?p :src/i -1.0)", "x:1"),
    ] {
        let expected: BTreeSet<String> = [expected.to_string()].into();
        for (premises, extra) in [(premises, holds), (pattern, "")] {
            match answered(&mut notebook, premises, extra).await {
                Ok(found) if found == expected => {}
                found => wrong.push(format!("{premises} {extra}: {found:?}")),
            }
        }
        let unequal = holds.replacen(" = ", " != ", 1);
        partitioned(&mut notebook, premises, holds, &[unequal], &mut wrong).await?;
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A concept's field carries every type the clauses reading it give it:
/// one read as `any` and `float32` reaches a `float32` field, one read as
/// `any` and `natural` reaches a natural field, and one read as `any` and
/// `text` is `Error::Mistyped` into a natural field, naming the text,
/// whichever clause is written first. The refused rule writes nothing.
#[dialog_common::test]
async fn it_types_a_concept_field_by_every_clause_that_reads_it() -> Result<()> {
    let mut wrong = Vec::new();
    for document in [
        "(concept (?p :c/u {:x ?x}) (?p :src/any ?x) (?p :src/f32 ?x)) \
         (deduce (?q :dst/f32 ?v) (?q :c/u {:x ?v}))",
        "(concept (?p :c/u {:x ?x}) (?p :src/f32 ?x) (?p :src/any ?x)) \
         (deduce (?q :dst/f32 ?v) (?q :c/u {:x ?v}))",
        "(concept (?p :c/m {:x ?x}) (?p :src/any ?x) (?p :src/n ?x)) \
         (deduce (?q :dst/n ?v) (?q :c/m {:x ?v}))",
    ] {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    for document in [
        "(concept (?p :c/t {:x ?x}) (?p :src/any ?x) (?p :src/t ?x)) \
         (deduce (?q :dst/n ?v) (?q :c/t {:x ?v}))",
        "(concept (?p :c/t {:x ?x}) (?p :src/t ?x) (?p :src/any ?x)) \
         (deduce (?q :dst/n ?v) (?q :c/t {:x ?v}))",
    ] {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Mistyped(m)] if m.bound == "text") {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    let mut notebook = notebook(&["(assert (x:1 :src/t \"a\"))"]).await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:1",
        dialog_query::Value::String("a".into()),
    )
    .await?;
    let submitted = notebook
        .submit(
            "(concept (?p :c/t {:x ?x}) (?p :src/any ?x) (?p :src/t ?x)) \
             (deduce (?q :dst/n ?v) (?q :c/t {:x ?v}))",
        )
        .await;
    let refused = match &submitted {
        Ok((_, said)) => said
            .iter()
            .any(|said| matches!(said.refusal, Some(Error::Mistyped(_)))),
        Err(error) => matches!(error.downcast_ref::<Error>(), Some(Error::Mistyped(_))),
    };
    assert!(refused, "{submitted:?}");
    let (rows, _) = notebook.submit("(select (?p :dst/n ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// An infix operand that holds no number is `Error::Mistyped` at the
/// check, naming it, wherever the arithmetic stands: `=` of it, `!=` of
/// it, and `unless` of it, a difference, a product and a sum nested in
/// another. Nothing is written of it.
#[dialog_common::test]
async fn it_refuses_an_infix_operand_of_no_number_wherever_it_stands() -> Result<()> {
    let mut wrong = Vec::new();
    for arithmetic in ["(- ?o : 1)", "(* 2 : ?o)", "(+ (+ ?o : 1) : 2)"] {
        for stands in [
            format!("(?r = {arithmetic})"),
            format!("(?r != {arithmetic})"),
            format!("(unless (?r = {arithmetic}))"),
        ] {
            let document = format!("(select (?p :src/n ?r) (?p :src/t ?o) {stands})");
            let refused = refusals(&document);
            if !matches!(refused.as_slice(), [Error::Mistyped(m)] if m.variable == "?o") {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    let mut notebook = notebook(&["(assert (x:1 :src/n 3)) (assert (x:1 :src/t \"a\"))"]).await?;
    let submitted = notebook
        .submit(
            "(deduce (?p :dst/any ?r) (?p :src/n ?n) (?p :src/t ?o) (?r != (- ?o : 1)) (?r = ?n))",
        )
        .await;
    let refused = match &submitted {
        Ok((_, said)) => said
            .iter()
            .any(|said| matches!(said.refusal, Some(Error::Mistyped(_)))),
        Err(error) => matches!(error.downcast_ref::<Error>(), Some(Error::Mistyped(_))),
    };
    assert!(refused, "{submitted:?}");
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// A number written out tied by `=` to a variable that claims of two
/// declared number types read is refused at the check as unsupported,
/// naming the equality, in a select, a rule and a concept alike, through
/// a chain of equalities too, and a refused rule concludes nothing: each
/// read would match the number as its own claim holds it while the join
/// compares in the type the reads share, so the rows would be wrong. One
/// number type, and the same tie under `unless` or as `!=` (which
/// compare through the join), are accepted. A read of a relation claimed
/// as `any` is a hole the other read fills (#1071): beside a float type,
/// tied to a number that type holds, it is accepted; beside a natural it
/// is refused as before, and tied to a number the type does not hold,
/// `0.1` to a natural, it is refused as matching nothing.
#[dialog_common::test]
async fn it_refuses_a_number_written_out_tied_to_a_variable_of_two_number_types() -> Result<()> {
    let mut wrong = Vec::new();
    let ties = [
        "(?x = 0.1)",
        "(0.1 = ?x)",
        "(?x = ?y) (?y = 1)",
        "(?y = ?x) (?y = 1)",
    ];
    let forms = |reads: &str, tie: &str| {
        [
            format!("(select {reads} {tie})"),
            format!("(deduce (?p :dst/any ?x) {reads} {tie})"),
            format!("(concept (?p :c/v {{:x ?x}}) {reads} {tie})"),
        ]
    };
    for reads in [
        "(?p :src/f ?x) (?p :src/f32 ?x)",
        "(?p :src/n ?x) (?p :src/f ?x)",
    ] {
        for tie in ties {
            for document in forms(reads, tie) {
                let refused = refusals(&document);
                if !matches!(
                    refused.as_slice(),
                    [Error::Unsupported(m)] if m.contains("two number types")
                ) {
                    wrong.push(format!("{document}: {refused:?}"));
                }
            }
        }
    }
    for reads in [
        "(?p :src/any ?x) (?p :src/f32 ?x)",
        "(?p :src/f32 ?x) (?p :src/any ?x)",
    ] {
        for tie in ties {
            for document in forms(reads, tie) {
                let refused = refusals(&document);
                if !refused.is_empty() {
                    wrong.push(format!("{document}: {refused:?}"));
                }
            }
        }
    }
    // A hole a `natural` read narrows reads a stored fraction rounded
    // down, while a number tied to it matches exactly, so a number it holds
    // is refused as before; one it does not hold is no value of both.
    for tie in ties {
        for document in forms("(?p :src/any ?x) (?p :src/n ?x)", tie) {
            let refused = refusals(&document);
            let fits = match tie.contains("0.1") {
                true => matches!(
                    refused.as_slice(),
                    [Error::Refused(m)] if m.contains("no value is both")
                ),
                false => matches!(
                    refused.as_slice(),
                    [Error::Unsupported(m)] if m.contains("two number types")
                ),
            };
            if !fits {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    for document in [
        "(select (?p :src/f32 ?x) (?x = 0.1))",
        "(select (?p :src/f32 ?x) (?q :src/f32 ?x) (?x = 0.1))",
        "(select (?p :src/any ?x) (?p :src/f32 ?x) (?x != 0.1))",
        "(select (?p :src/any ?x) (?p :src/f32 ?x) (unless (?x = 0.1)))",
        "(select (?p :src/any ?x) (?p :src/f32 ?x) (?x <= 0.1) (?x >= 0.1))",
        "(select (?p :src/any ?x) (?p :src/f32 ?y) (?x = 0.1))",
        "(deduce (?p :dst/any ?x) (?p :src/f ?x) (?p :src/g ?x) (?x = 0.1))",
        "(concept (?p :c/w {:x ?x}) (?p :src/any ?x) (?x = 0.1))",
    ] {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    let mut notebook = notebook(&[]).await?;
    planted(
        &notebook,
        "xyz.src/any",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/f32",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/f",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    let submitted = notebook
        .submit("(deduce (?p :dst/any ?x) (?p :src/f ?x) (?p :src/f32 ?x) (?x = 0.1))")
        .await;
    let refused = match &submitted {
        Ok((_, said)) => said
            .iter()
            .any(|said| matches!(said.refusal, Some(Error::Unsupported(_)))),
        Err(error) => matches!(error.downcast_ref::<Error>(), Some(Error::Unsupported(_))),
    };
    assert!(refused, "{submitted:?}");
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    // The hole and `float32` tied to `0.1` concludes x:1 (#1071).
    notebook
        .submit("(deduce (?p :dst/any ?x) (?p :src/any ?x) (?p :src/f32 ?x) (?x = 0.1))")
        .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].starts_with("(x:1 "), "{rows:?}");
    Ok(())
}

/// Each rule `text` compiles to, stored and read back as the primitive
/// form it is shown as, compiles to the same rule: the variables the
/// compile reads arithmetic's operands and result through are shown as
/// the terms written.
fn stored_reads_back(text: &str) -> Result<usize> {
    use dialog_notation::Step;
    use dialog_notation::phase::{self, Definition, Kind, Relations, engine};
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(&format!("{CLAIMS}\n{text}"))?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let compiled = |definition: &Definition| -> Result<Vec<String>> {
        Ok(phase::compile(definition)?
            .steps
            .into_iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .collect())
    };
    let mut read = 0;
    for form in phase::read(text)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let primitive = phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive;
        for step in phase::compile(&primitive)?.steps {
            let Step::Deduce(rule) = step else {
                continue;
            };
            let back = dialog_query::DeductiveRule::read(&rule.encode())?;
            let deduce = back
                .definition()
                .ok_or_else(|| anyhow::anyhow!("a rule of writes"))?
                .deduce;
            let shown = engine::shown(
                Kind::Deduce,
                &deduce.when,
                &deduce.unless,
                &deduce.assert,
                &[],
            )?;
            anyhow::ensure!(
                compiled(&shown)? == vec![rule.this().to_string()],
                "{form}, compiled from {}, stored reads back as {}",
                primitive.form(),
                shown.form()
            );
            read += 1;
        }
    }
    Ok(read)
}

/// A rule of arithmetic, infix or by name, where it must hold and under
/// `unless`, `!=` of infix and `unless` of an `=` of infix among them,
/// each accepted in a rule as in a select, stored and read back,
/// compiles to the same rule.
#[dialog_common::test]
fn it_reads_back_a_stored_rule_of_arithmetic_as_the_rule_written() -> Result<()> {
    // Arithmetic of an `any` read is no one number type, refused at the
    // check (the maintainer, 2026-12-16, "Approve narrowing").
    for mixed in [
        "(deduce (?p :dst/any ?r) (?p :src/any ?x) (?p :src/n ?y) (?r = (+ ?x : ?y)))",
        "(deduce (?p :dst/any ?r) (?p :src/any ?x) (?p :src/n ?y) ({:of ?x :with ?y} math/sum ?r))",
        "(deduce (?p :dst/n ?y) (?p :src/any ?x) (?p :src/n ?y) (?p :src/f ?r)
           (unless ({:of ?x :subtract ?y} math/difference ?r)))",
    ] {
        let refused = stored_reads_back(mixed);
        assert!(
            matches!(
                refused
                    .as_ref()
                    .err()
                    .and_then(|error| error.downcast_ref::<Error>()),
                Some(Error::Unsupported(_))
            ),
            "{mixed}: {refused:?}"
        );
    }
    let read = stored_reads_back(
        "(deduce (?p :dst/any ?r) (?p :src/g ?x) (?p :src/f ?y) (?r = (+ ?x : ?y)))
         (deduce (?p :dst/any ?r) (?p :src/g ?x) (?p :src/f ?y) ({:of ?x :with ?y} math/sum ?r))
         (deduce (?p :dst/n ?y) (?p :src/g ?x) (?p :src/n ?y) (?p :src/f ?r)
           (unless ({:of ?x :subtract ?r} math/difference ?x)))
         (deduce (?p :dst/any ?r) (?p :src/f ?x) (?p :src/f ?r) (?r != (* ?x : 2)))
         (deduce (?p :dst/any ?r) (?p :src/f ?x) (?p :src/f ?r) (unless (?r = (- ?x : 1))))",
    )?;
    assert_eq!(read, 5);
    Ok(())
}
