//! Arithmetic of one number type (the maintainer, 2026-12-16, "Approve
//! narrowing"): a formula by name or infix is accepted only where every
//! operand and its result are read as one of natural, integer, float or
//! float32, or are numbers written out that fit it, and then answers
//! exactly, where it must hold and under `unless` alike, row by row.
//! Every other mix, `any` included, is refused at the check as
//! `Error::Unsupported`, nothing written. A select's `_` (#1049), a
//! concept's field read as two number types tied to a number, and the
//! refusal of a quotient through `!=`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/n natural) :xyz.a/n)
(claim (:a/i integer) :xyz.a/i)
(claim (:a/f float) :xyz.a/f)
(claim (:a/f32 float32) :xyz.a/f32)
(claim (:a/any any) :xyz.a/any)
(claim (:b/f32 float32) :xyz.b/f32)
(claim (:r/n natural) :xyz.r/n)
(claim (:r/i integer) :xyz.r/i)
(claim (:r/f float) :xyz.r/f)
(claim (:r/f32 float32) :xyz.r/f32)
(claim (:r/any any) :xyz.r/any)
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

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.split_whitespace().nth(1).map(str::to_string))
        .collect()
}

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
async fn notebook(facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is: is.clone(),
            cardinality: Some(dialog_query::Cardinality::One),
        });
    }
    notebook
        .branch
        .transact(|mut transaction| {
            let statements = statements.clone();
            async move {
                for statement in statements {
                    transaction = transaction.assert(statement);
                }
                Ok::<_, dialog_repository::CommitError>(transaction)
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(notebook)
}

/// The subjects `read` answers, none refused.
async fn answered(notebook: &mut Notebook, read: &str) -> Result<BTreeSet<String>> {
    let (rows, said) = notebook.submit(read).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{read}: {said:?}"
    );
    Ok(subjects(&rows))
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// A `float32` sum compared with a `float32` read answers each row by its
/// own operands, where it must hold and under `unless`: `3 + 2` is the
/// stored `5`, `-3 + 2` is not, though another row's sum is `5`, and
/// `0.5 + 2` is the stored `2.5`. A scan of a value a formula bound
/// through a sized float was checked against the first row's value.
#[dialog_common::test]
async fn it_compares_a_float32_sum_with_each_rows_own_read() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f32", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/f32", "x:1", Value::UnsignedInt(5)),
        ("xyz.a/f32", "x:2", Value::SignedInt(-3)),
        ("xyz.r/f32", "x:2", Value::UnsignedInt(5)),
        ("xyz.a/f32", "x:3", Value::UnsignedInt(10)),
        ("xyz.r/f32", "x:3", Value::UnsignedInt(7)),
        ("xyz.a/f32", "x:4", Value::Float(0.5)),
        ("xyz.r/f32", "x:4", Value::Float(2.5)),
    ])
    .await?;
    let premises = "(?p :a/f32 ?x) (?p :r/f32 ?r)";
    for formula in [
        "(?r = (+ ?x : 2))",
        "({:of ?x :with 2} math/sum ?r)",
        "({:of ?x :with 2.0} math/sum ?r)",
    ] {
        let held = answered(&mut notebook, &format!("(select {premises} {formula})")).await?;
        assert_eq!(held, set(&["x:1", "x:4"]), "{formula}");
        let negated = answered(
            &mut notebook,
            &format!("(select {premises} (unless {formula}))"),
        )
        .await?;
        assert_eq!(negated, set(&["x:2", "x:3"]), "unless {formula}");
    }
    Ok(())
}

/// A `float32` sum is the `float32` nearest it, compared with a `float32`
/// read so whether it must hold or must not: `0.1 + 0.5` read as
/// `float32` is the `float32` `0.6`, so the sum holds and its `unless`
/// does not.
#[dialog_common::test]
async fn it_rounds_a_float32_sum_alike_under_unless() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f32", "x:1", Value::Float(0.1)),
        ("xyz.b/f32", "x:1", Value::Float(0.5)),
        ("xyz.r/f32", "x:1", Value::Float(0.6)),
        ("xyz.a/f32", "x:2", Value::Float(0.1)),
        ("xyz.b/f32", "x:2", Value::Float(0.5)),
        ("xyz.r/f32", "x:2", Value::Float(0.7)),
    ])
    .await?;
    let premises = "(?p :a/f32 ?x) (?p :b/f32 ?y) (?p :r/f32 ?r)";
    for (held, negated) in [
        (
            "({:of ?x :with ?y} math/sum ?r)",
            "(unless ({:of ?x :with ?y} math/sum ?r))",
        ),
        ("(?r = (+ ?x : ?y))", "(unless (?r = (+ ?x : ?y)))"),
        ("(?r = (+ ?x : ?y))", "(?r != (+ ?x : ?y))"),
    ] {
        let found = answered(&mut notebook, &format!("(select {premises} {held})")).await?;
        assert_eq!(found, set(&["x:1"]), "{held}");
        let found = answered(&mut notebook, &format!("(select {premises} {negated})")).await?;
        assert_eq!(found, set(&["x:2"]), "{negated}");
    }
    Ok(())
}

/// Every mix of number types in arithmetic, written by name, infix,
/// nested, under `unless` and in `!=`, is refused at the check as
/// `Error::Unsupported`: two number types, `any`, a quotient (a float)
/// into a natural, a difference of naturals (an integer) into a natural,
/// a floor (an integer) into a float, and a number written out that the
/// type does not hold, `1e39` past `float32`'s range.
#[dialog_common::test]
async fn it_refuses_every_mix_of_number_types_at_the_check() -> Result<()> {
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/n ?x) (?p :r/f32 ?r) ({:of ?x :with 2} math/sum ?r)",
        "(?p :a/n ?x) (?p :r/f32 ?r) (?r = (+ ?x : 2))",
        "(?p :a/n ?x) (?p :r/f32 ?r) (?r = (+ (+ ?x : 0) : 2))",
        "(?p :a/n ?x) (?p :r/f32 ?r) (unless (?r = (+ ?x : 2)))",
        "(?p :a/n ?x) (?p :r/f32 ?r) (?r != (+ ?x : 2))",
        "(?p :a/f ?x) (?p :a/f32 ?y) ({:of ?x :with ?y} math/sum ?r)",
        "(?p :a/any ?x) (?p :r/any ?r) ({:of ?x :times 2} math/product ?r)",
        "(?p :a/any ?x) (?p :a/f32 ?x) ({:of ?x :with 1} math/sum ?r)",
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :by 2} math/quotient ?r)",
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :subtract 1} math/difference ?r)",
        "(?p :a/f ?x) (?p :r/f ?r) ({:of ?x} math/floor ?r)",
        "(?p :a/f32 ?x) ({:of ?x :with 1e39} math/sum ?r)",
        "(?p :a/f32 ?x) (?p :r/f ?r) ({:of ?x :with ?x} math/sum ?s) (?r = (+ ?s : 1))",
    ] {
        let document = format!("(deduce (?p :dst/any ?p) {body})");
        let refused = refusals(&document);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
        let select = format!("(select {body})");
        let refused = refusals(&select);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{select}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // Nothing is installed by a rule so refused.
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/f32", "x:1", Value::UnsignedInt(5)),
    ])
    .await?;
    let submitted = notebook
        .submit("(deduce (?p :dst/any ?r) (?p :a/n ?x) (?p :r/f32 ?r) (?r = (+ ?x : 2)))")
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .err()
                .and_then(|error| error.downcast_ref::<Error>()),
            Some(Error::Unsupported(_))
        ),
        "{:?}",
        submitted.map(|(rows, _)| rows)
    );
    assert!(
        answered(&mut notebook, "(select (?p :dst/any ?v))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// What one number type, or numbers written out that fit it, makes is
/// accepted and runs: a natural sum, an integer difference of naturals
/// compared with a number written out, below zero or not,
/// a quotient of naturals into a float, a floor of a float into an
/// integer, a `float32` product, and arithmetic of what arithmetic made.
#[dialog_common::test]
async fn it_runs_arithmetic_of_one_number_type() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(7)),
        ("xyz.a/f", "x:1", Value::Float(7.5)),
        ("xyz.a/f32", "x:1", Value::Float(1.5)),
        ("xyz.r/n", "x:1", Value::UnsignedInt(9)),
        ("xyz.r/i", "x:1", Value::SignedInt(7)),
        ("xyz.r/f", "x:1", Value::Float(3.5)),
        ("xyz.r/f32", "x:1", Value::Float(3.0)),
    ])
    .await?;
    for body in [
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :with 2} math/sum ?r)",
        "(?p :a/n ?x) (?p :r/n ?r) (?r = (+ (+ ?x : 1) : 1))",
        "(?p :a/n ?x) ({:of 5 :subtract ?x} math/difference -2)",
        "(?p :a/n ?x) ({:of ?x :subtract 5} math/difference 2)",
        "(?p :a/n ?x) ({:of 5 :subtract ?x} math/difference ?d) (?d = -2)",
        "(?p :a/n ?x) (?p :r/f ?r) (?r = (/ ?x : 2))",
        "(?p :a/f ?x) (?p :r/i ?r) ({:of ?x} math/floor ?r)",
        "(?p :a/f32 ?x) (?p :r/f32 ?r) ({:of ?x :times 2} math/product ?r)",
        "(?p :a/n ?x) ({:of ?x :with 1} math/sum ?s) ({:of ?s :with 1} math/sum 9)",
    ] {
        let read = format!("(select {body})");
        assert!(refusals(&read).is_empty(), "{read}: {:?}", refusals(&read));
        assert_eq!(
            answered(&mut notebook, &read).await?,
            set(&["x:1"]),
            "{read}"
        );
    }
    Ok(())
}

/// A select of a fact with `_` as its value, `(select (?p :a/f32 _))`,
/// answers every subject that has one, and names no relation of the
/// notation's own (#1049).
#[dialog_common::test]
async fn it_selects_a_fact_with_a_blank_value() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f32", "x:1", Value::Float(-1e-50)),
        ("xyz.a/f32", "x:2", Value::Float(0.5)),
    ])
    .await?;
    assert_eq!(
        answered(&mut notebook, "(select (?p :a/f32 _))").await?,
        set(&["x:1", "x:2"])
    );
    assert_eq!(
        answered(
            &mut notebook,
            "(select (?p :a/f32 _) (unless (?p :a/f32 0)))"
        )
        .await?,
        set(&["x:2"])
    );
    Ok(())
}

/// A number tied to a concept's field whose variable the concept's body
/// reads as two number types is refused at the check as `Unsupported`,
/// as one tied to the variable is: written in the field or tied to it by
/// `=`, in either order of the body's reads. A concept whose field is
/// read as one type is not.
#[dialog_common::test]
async fn it_refuses_a_number_tied_to_a_field_read_as_two_number_types() -> Result<()> {
    let mut wrong = Vec::new();
    for concept in [
        "(concept (?p :c/k {:x ?x}) (?p :a/any ?x) (?p :a/f32 ?x))",
        "(concept (?p :c/k {:x ?x}) (?p :a/f32 ?x) (?p :a/any ?x))",
    ] {
        for read in [
            "(select (?p :c/k {:x 0.1}))",
            "(select (?p :c/k {:x ?x}) (?x = 0.1))",
        ] {
            let refused = refusals(&format!("{concept} {read}"));
            if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
                wrong.push(format!("{concept} {read}: {refused:?}"));
            }
        }
    }
    let refused = refusals(
        "(concept (?p :c/j {:x ?x}) (?p :a/f32 ?x)) (select (?p :c/j {:x ?x}) (?x = 0.1))",
    );
    if !refused.is_empty() {
        wrong.push(format!("one type: {refused:?}"));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A quotient by a divisor a premise binds refused through `!=` says it
/// of the `!=`.
#[dialog_common::test]
async fn it_speaks_of_the_unequal_that_asks_a_quotient() -> Result<()> {
    let refused = refusals("(select (?p :a/f ?x) (?p :r/f ?y) (?p :a/f ?r) (?r != (/ ?x : ?y)))");
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(said)] if said.starts_with("`!=`")),
        "{refused:?}"
    );
    Ok(())
}
