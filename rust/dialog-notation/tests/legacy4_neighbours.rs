//! Neighbours of the third legacy re-review's probes: a quotient under
//! `unless` by a divisor a premise binds, of an operand that may hold no
//! number, and refused where `unless` cannot say what the quotient
//! answers; a sum of a `float32` read under `unless`; a quotient of a
//! float by a whole zero and of a whole number by a float zero; the zeros
//! as one number wherever a `float32` read is compared or joined;
//! a variable read by facts of claims of two types typed by both; and
//! an operand of any arithmetic that holds no number refused at the
//! check, nothing written.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/n natural) :xyz.src/n)
(claim (:src/d natural) :xyz.src/d)
(claim (:src/f float) :xyz.src/f)
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:src/any any) :xyz.src/any)
(claim (:src/t text) :xyz.src/t)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/n natural) :xyz.dst/n)
(claim (:dst/i integer) :xyz.dst/i)
(claim (:dst/any any) :xyz.dst/any)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(command (:app/r! {:r float32 :t text}) :xyz.app/r)"#;

/// The refusals of `document` checked after [`CLAIMS`], views drawn by
/// the html policies.
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    assert!(check(&mut analyzer, CLAIMS).refusals().next().is_none());
    check(&mut analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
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

/// The subjects of `rows`, sorted.
fn subjects(rows: &[String]) -> Vec<String> {
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    subjects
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

/// A quotient under `unless` by a divisor a premise binds, of a number
/// written out, asks what the same quotient asks outside it, the rows
/// `unless` keeps being those the positive read leaves out: `3 / 2` is
/// `1.5`, `3 / 0` (a whole zero, read or written out, `-0.0` too) is no
/// quotient, `3 / 0.0` an infinity, and a quotient of an `any` holding
/// text is none, so `unless` keeps each row the positive read does not
/// answer.
#[dialog_common::test]
async fn it_divides_by_a_bound_divisor_under_unless_as_outside_it() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :src/n 3)) (assert (x:1 :src/d 2)) (assert (x:1 :src/any 3))",
        "(assert (x:2 :src/n 3)) (assert (x:2 :src/d 0)) (assert (x:2 :src/any \"a\"))",
        "(assert (x:3 :src/n 3)) (assert (x:3 :src/f 0.0)) (assert (x:3 :src/any 4))",
    ])
    .await?;
    for (premises, quotient) in [
        (
            "(?p :src/n ?x) (?p :src/d ?y)",
            "({:of ?x :by ?y} math/quotient 1.5)",
        ),
        (
            "(?p :src/n ?x) (?p :src/f ?y)",
            "({:of ?x :by ?y} math/quotient 1.5)",
        ),
        ("(?p :src/any ?x)", "({:of ?x :by 2} math/quotient 1.5)"),
        ("(?p :src/any ?x)", "({:of ?x :by 2} math/quotient 2)"),
        (
            "(?p :src/n ?x) (?p :src/d ?y)",
            "({:of ?x :by ?y} math/quotient 1)",
        ),
        ("(?p :src/n ?x)", "({:of ?x :by 0} math/quotient 1.5)"),
        ("(?p :src/n ?x)", "({:of ?x :by -0.0} math/quotient 1.5)"),
    ] {
        // A natural by a float, and an `any` read, are mixes of number
        // types, refused at the check (the maintainer, 2026-12-16,
        // "Approve narrowing").
        if premises.contains(":src/f ") || premises.contains(":src/any ") {
            for read in [
                format!("(select {premises} {quotient})"),
                format!("(select {premises} (unless {quotient}))"),
            ] {
                let refused = refusals(&read);
                assert!(
                    matches!(refused.as_slice(), [Error::Unsupported(_)]),
                    "{read}: {refused:?}"
                );
            }
            continue;
        }
        let (all, _) = notebook.submit(&format!("(select {premises})")).await?;
        let (positive, _) = notebook
            .submit(&format!("(select {premises} {quotient})"))
            .await?;
        let (negated, _) = notebook
            .submit(&format!("(select {premises} (unless {quotient}))"))
            .await?;
        let mut together = subjects(&positive);
        together.extend(subjects(&negated));
        together.sort();
        assert_eq!(
            together,
            subjects(&all),
            "{premises} {quotient}: {positive:?} and unless {negated:?}"
        );
        assert!(
            subjects(&positive)
                .iter()
                .all(|subject| !subjects(&negated).contains(subject)),
            "{premises} {quotient}: {positive:?} and unless {negated:?}"
        );
    }
    let (positive, _) = notebook
        .submit("(select (?p :src/n ?x) (?p :src/d ?y) ({:of ?x :by ?y} math/quotient 1.5))")
        .await?;
    assert_eq!(subjects(&positive), ["x:1"], "{positive:?}");
    Ok(())
}

/// A quotient under `unless` that `unless` cannot ask as it is asked
/// outside, by a divisor a premise binds of a result that is anything
/// at all or a variable, is refused at the check, `Error::Unsupported`,
/// and nothing is installed: the negation is one proposition, which
/// cannot say that a whole zero divides nothing.
#[dialog_common::test]
async fn it_refuses_a_quotient_under_unless_it_cannot_ask_as_outside() -> Result<()> {
    let mut wrong = Vec::new();
    for document in [
        "(select (?p :src/n ?x) (?p :src/d ?y) (unless ({:of ?x :by ?y} math/quotient _)))",
        "(deduce (?p :dst/any ?x) (?p :src/n ?x) (?p :src/d ?y) (?p :src/f ?r) \
         (unless ({:of ?x :by ?y} math/quotient ?r)))",
    ] {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    let mut notebook = notebook(&["(assert (x:1 :src/n 3)) (assert (x:1 :src/d 0))"]).await?;
    let submitted = notebook
        .submit(
            "(deduce (?p :dst/any ?x) (?p :src/n ?x) (?p :src/d ?y) \
             (unless ({:of ?x :by ?y} math/quotient _)))",
        )
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Unsupported(_)))
        ),
        "{submitted:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// The refusal of a quotient under `unless` by a divisor a premise binds
/// suggests only a rewrite that asks the same: of `_`, a test of the
/// divisor, `(?y = 0)` of naturals or integers, where no quotient exists;
/// of a variable, none, the form said to be unsupported. Neither
/// suggests binding the quotient where it must hold, which leaves out
/// the rows of a whole zero that `unless` keeps.
#[dialog_common::test]
async fn it_suggests_only_an_equivalent_rewrite_of_a_quotient_under_unless() -> Result<()> {
    let mut wrong = Vec::new();
    for (document, said, unsaid) in [
        (
            "(select (?p :src/n ?x) (?p :src/d ?y) (unless ({:of ?x :by ?y} math/quotient _)))",
            &["no quotient exists", "whole zero", "`(?y = 0)`"][..],
            &["bind the quotient", "unsupported"][..],
        ),
        (
            "(select (?p :src/n ?x) (?p :src/d ?y) (?p :src/f ?r) \
             (unless ({:of ?x :by ?y} math/quotient ?r)))",
            &["?r", "unsupported", "no form that asks the same"][..],
            &["bind the quotient", "= 0)"][..],
        ),
        (
            "(select (?p :src/n ?x) (?p :src/d ?y) (?p :src/f ?r) (?r != (/ ?x : ?y)))",
            &["?r", "unsupported", "no form that asks the same"][..],
            &["bind the quotient", "= 0)"][..],
        ),
    ] {
        let refused = refusals(document);
        let ok = matches!(refused.as_slice(), [Error::Unsupported(message)]
            if said.iter().all(|word| message.contains(word))
                && unsaid.iter().all(|word| !message.contains(word)));
        if !ok {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // The rewrite suggested of `_` asks the same of naturals: the rows
    // `(?y = 0)` answers are those no quotient exists of.
    let mut notebook = notebook(&[
        "(assert (x:1 :src/n 3)) (assert (x:1 :src/d 0))",
        "(assert (x:2 :src/n 3)) (assert (x:2 :src/d 2))",
    ])
    .await?;
    let (rows, _) = notebook
        .submit("(select (?p :src/n ?x) (?p :src/d ?y) (?y = 0))")
        .await?;
    assert_eq!(subjects(&rows), vec!["x:1".to_string()], "{rows:?}");
    let (rows, _) = notebook
        .submit("(select (?p :src/n ?x) (?p :src/d ?y) ({:of ?x :by ?y} math/quotient _))")
        .await?;
    assert_eq!(subjects(&rows), vec!["x:2".to_string()], "{rows:?}");
    Ok(())
}

/// A sum of a `float32` read under `unless` asks what the same sum asks
/// outside it, a peer's unrounded value included: the rows `unless`
/// keeps are those the positive read leaves out.
#[dialog_common::test]
async fn it_sums_a_float32_read_under_unless_as_outside_it() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    for (subject, value) in [
        ("x:1", 0.1),
        ("x:2", f64::from(0.1f32)),
        ("x:3", 0.25),
        ("x:4", 1.0),
    ] {
        planted(
            &notebook,
            "xyz.src/f32",
            subject,
            dialog_query::Value::Float(value),
        )
        .await?;
    }
    let with = f64::from(0.1f32) + 0.5;
    for sum in [
        "({:of ?v :with 0.5} math/sum 0.75)".to_string(),
        format!("({{:of ?v :with 0.5}} math/sum {with:?})"),
        "({:of ?v :with 0.5} math/sum 0.6)".to_string(),
        "({:of ?v :with 1} math/sum 2)".to_string(),
    ] {
        let (positive, _) = notebook
            .submit(&format!("(select (?p :src/f32 ?v) {sum})"))
            .await?;
        let (negated, _) = notebook
            .submit(&format!("(select (?p :src/f32 ?v) (unless {sum}))"))
            .await?;
        let mut together = subjects(&positive);
        together.extend(subjects(&negated));
        together.sort();
        assert_eq!(
            together,
            ["x:1", "x:2", "x:3", "x:4"],
            "{sum}: {positive:?} and unless {negated:?}"
        );
    }
    Ok(())
}

/// A quotient of a float by a whole zero, of a whole number by a float
/// zero, and of a whole number by an `any` read are mixes of number
/// types, refused at the check (the maintainer, 2026-12-16, "Approve
/// narrowing"). Of naturals, a whole zero divides nothing (#1042).
#[dialog_common::test]
async fn it_divides_by_a_float_zero_and_not_by_a_whole_one() -> Result<()> {
    for rule in [
        "(deduce (?p :dst/any ?r) (?p :src/f ?x) (?p :src/d ?y) ({:of ?x :by ?y} math/quotient ?r))",
        "(deduce (?p :dst/any ?r) (?p :src/n ?x) (?p :src/f ?y) ({:of ?x :by ?y} math/quotient ?r))",
        "(deduce (?p :dst/any ?r) (?p :src/n ?x) (?p :src/any ?y) ({:of ?x :by ?y} math/quotient ?r))",
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Unsupported(_)]),
            "{rule}: {refused:?}"
        );
    }
    let mut notebook = notebook(&[
        "(deduce (?p :dst/any ?r) (?p :src/n ?x) (?p :src/d ?y) ({:of ?x :by ?y} math/quotient ?r))",
        "(assert (x:1 :src/n 3)) (assert (x:1 :src/d 0))",
        "(assert (x:2 :src/n 3)) (assert (x:2 :src/d 2))",
    ])
    .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(subjects(&rows), ["x:2"], "{rows:?}");
    assert!(rows[0].contains("1.5"), "{rows:?}");
    // Of floats, a float zero read from data divides as a float does,
    // into an infinity (#1058 asks whether it should).
    let mut floats = self::notebook(&[
        "(deduce (?p :dst/any ?r) (?p :src/f ?y) ({:of 3.5 :by ?y} math/quotient ?r))",
        "(assert (x:1 :src/f 0.0))",
    ])
    .await?;
    let (rows, _) = floats.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(subjects(&rows), ["x:1"], "{rows:?}");
    assert!(rows[0].contains("inf"), "{rows:?}");
    Ok(())
}

/// A peer's value that a `float32` read rounds to `-0.0` is the number
/// zero wherever it is compared or joined: a join on it with a `float`
/// holding `0.0`, `=` to a variable bound to `0.0`, a formula whose
/// result is `0.0` written out, and `!=` of `0.0` agree.
#[dialog_common::test]
async fn it_reads_a_negative_zero_as_zero_in_every_comparison() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    let tiny = f64::from(f32::from_bits(1)) / 2.0;
    planted(
        &notebook,
        "xyz.src/f32",
        "x:1",
        dialog_query::Value::Float(-tiny),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/f32",
        "x:2",
        dialog_query::Value::Float(0.5),
    )
    .await?;
    planted(
        &notebook,
        "xyz.src/f",
        "y:1",
        dialog_query::Value::Float(0.0),
    )
    .await?;
    for (read, expected) in [
        ("(select (?p :src/f32 ?v) (?q :src/f ?v))", vec!["x:1"]),
        (
            "(select (?p :src/f32 ?v) (?w = 0.0) (?v = ?w))",
            vec!["x:1"],
        ),
        (
            "(select (?p :src/f32 ?v) (?w = 0.0) (?v != ?w))",
            vec!["x:2"],
        ),
        (
            "(select (?p :src/f32 ?v) ({:of ?v :times 1} math/product 0.0))",
            vec!["x:1"],
        ),
        (
            "(select (?p :src/f32 ?v) (unless ({:of ?v :times 1} math/product 0.0)))",
            vec!["x:2"],
        ),
    ] {
        let (rows, _) = notebook.submit(read).await?;
        assert_eq!(subjects(&rows), expected, "{read}: {rows:?}");
    }
    Ok(())
}

/// A variable read by facts of claims of two types holds a value of
/// each, and a write is checked against every one: a `float` also read
/// as `float32` written into a `float32` field, or sent into a `float32`
/// command field, is `Error::Mistyped` naming `float`, and text also read
/// as `any` written into a natural field names `text`; a variable read
/// as `float32` and as `any` is a `float32`, and accepted there, and one
/// read as `float` and `float32` is accepted into an `any` field.
#[dialog_common::test]
async fn it_types_a_variable_by_every_claim_that_reads_it() -> Result<()> {
    let mut wrong = Vec::new();
    for (document, declared, bound) in [
        (
            "(deduce (?p :dst/f32 ?x) (?p :src/f ?x) (?p :src/f32 ?x))",
            "float32",
            "float",
        ),
        (
            "(deduce (?p :dst/f32 ?x) (?p :src/f32 ?x) (?p :src/any ?x) (?p :src/f ?x))",
            "float32",
            "float",
        ),
        (
            r#"(view/html (?p :app/page [:button {:onclick (:app/r! {:r ?x :t "a"})} "go"])
                 (?p :src/any ?x) (?p :src/f ?x))"#,
            "float32",
            "float",
        ),
        (
            "(deduce (?p :dst/n ?x) (?p :src/any ?x) (?p :src/t ?x))",
            "natural",
            "text",
        ),
    ] {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
            if mistyped.declared == declared && mistyped.bound == bound)
        {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    for document in [
        "(deduce (?p :dst/f32 ?x) (?p :src/f32 ?x) (?p :src/any ?x))",
        "(deduce (?p :dst/any ?x) (?p :src/f ?x) (?p :src/f32 ?x))",
    ] {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    let mut notebook = notebook(&["(assert (x:1 :src/f 0.1)) (assert (x:1 :src/any 0.1))"]).await?;
    let submitted = notebook
        .submit("(deduce (?p :dst/f32 ?x) (?p :src/any ?x) (?p :src/f ?x))")
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Mistyped(_)))
        ),
        "{submitted:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/f32 ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// An operand of any arithmetic that holds no number, the rule's
/// subject or a variable `=` binds to text, a boolean, a keyword or a
/// list, is `Error::Mistyped` at the check naming it: `number` of a sum,
/// a difference, a product, a remainder, a floor, a rounding and a
/// truncation, `float` of a quotient. Nothing is written of it.
#[dialog_common::test]
async fn it_refuses_arithmetic_of_what_holds_no_number() -> Result<()> {
    let mut wrong = Vec::new();
    for (formula, declared) in [
        ("({:of ?o :with 2} math/sum ?r)", "number"),
        ("({:of ?o :subtract 2} math/difference ?r)", "number"),
        ("({:of ?o :times 2} math/product ?r)", "number"),
        ("({:of ?o :by 2} math/modulo ?r)", "number"),
        ("({:of ?o} math/floor ?r)", "number"),
        ("({:of ?o} math/round ?r)", "number"),
        ("({:of ?o} math/truncate ?r)", "number"),
        ("({:of 2 :by ?o} math/quotient ?r)", "float"),
    ] {
        for (binding, bound) in [
            ("(?o = ?p)", "entity"),
            (r#"(?o = "a")"#, "text"),
            ("(?o = true)", "boolean"),
            ("(?o = :x/y)", "keyword"),
            ("(?o = [1 2])", "a list"),
        ] {
            let document = format!("(deduce (?p :dst/any ?r) (?p :src/n _) {binding} {formula})");
            let refused = refusals(&document);
            // A deduce is closed over its `=` as a rule is (#1078), so the
            // refusal names what `?o` is tied to, not `?o` (#1147).
            if !matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.declared == declared
                    && mistyped.bound == bound)
            {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    let mut notebook = notebook(&["(assert (x:1 :src/n 3))"]).await?;
    let submitted = notebook
        .submit(
            r#"(deduce (?p :dst/any ?r) (?p :src/n _) (?o = "a") ({:of ?o :with 2} math/sum ?r))"#,
        )
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Mistyped(_)))
        ),
        "{submitted:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}
