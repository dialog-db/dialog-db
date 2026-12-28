//! A number is kept as it is written, with every digit, in a claim, a rule
//! and a premise, and is one number with the same one read through any type
//! or made by a formula (#2161, #2177).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_repository::helpers::arrive;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
(concept :s/v :the xyz.s/v :as any)
(concept :s/f :the xyz.s/v :as float)
(concept :s/n :the xyz.s/v :as natural)
(concept :w/f :the xyz.w/f :as float)
(concept :w/n :the xyz.w/n :as natural)
(concept :w/i :the xyz.w/i :as integer)
(concept :o/v :the xyz.o/v :as any)";

/// What `ask` answers over the claims once each of `steps` is submitted.
async fn after(steps: &[&str], ask: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        notebook
            .submit(step)
            .await
            .map_err(|error| anyhow::anyhow!("{step}: {error:#}"))?;
    }
    let (mut rows, _) = notebook
        .submit(ask)
        .await
        .map_err(|error| anyhow::anyhow!("{ask}: {error:#}"))?;
    rows.sort();
    Ok(rows)
}

/// What `text`, written after the claims, is refused for.
fn refusals(text: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"))
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Each number of more digits than a float holds, with the float nearest it
/// and the whole number a natural reads of it.
const LONG: [(&str, &str, Option<&str>); 6] = [
    ("0.12345678901234567", "0.12345678901234567", Some("0")),
    ("0.1234567890123456789", "0.12345678901234568", Some("0")),
    ("1.0000000000000000001", "1.0", Some("1")),
    (
        "9007199254740993.5",
        "9007199254740994.0",
        Some("9007199254740993"),
    ),
    ("1e-400", "0.0", Some("0")),
    (
        "18446744073709551616",
        "18446744073709552000.0",
        Some("18446744073709551616"),
    ),
];

/// What is stored is the number written, whichever way it came to be written,
/// and a read through a type sees what that type reads of it.
#[dialog_common::test]
async fn it_stores_every_digit_and_reads_it_through_a_type() -> Result<()> {
    for (written, float, natural) in LONG {
        let stored = format!("(x:1 :s/v {written})");
        for write in [
            format!("(assert (x:1 :s/v {written}))"),
            format!("(rule (deduce (x:1 :s/v ?n)) (?n = {written}))"),
        ] {
            let write = [write.as_str()];
            assert_eq!(after(&write, "(select (?p :s/v ?v))").await?, [&*stored]);
            let read = after(&write, "(select (?p :s/f ?v))").await?;
            let near: f64 = float.parse()?;
            assert_eq!(read, [format!("(x:1 :s/f {near:?})")], "{written}");
            let read = after(&write, "(select (?p :s/n ?v))").await?;
            let whole: Vec<String> = natural
                .map(|n| format!("(x:1 :s/n {n})"))
                .into_iter()
                .collect();
            assert_eq!(read, whole, "{written}");
        }
    }
    Ok(())
}

/// A premise finds the number it writes and no other, not the float nearest
/// it, in every form.
#[dialog_common::test]
async fn it_finds_the_number_a_premise_writes() -> Result<()> {
    for (written, float, _) in LONG.into_iter().skip(1) {
        let facts = format!("(assert (x:1 :s/v {written}))\n(assert (x:2 :s/v {float}))");
        for body in [
            format!("(?p :s/v {written})"),
            format!("(?p :s/v ?x) (?x = {written})"),
            format!("(?x = {written}) (?p :s/v ?x)"),
            format!("(?p :s/v ?x) (unless (?x = {float}))"),
            format!("(?p :s/v ?x) (?x <= {written}) (?x >= {written})"),
        ] {
            // A select shows the fact it begins with, so it begins with one.
            if body.starts_with("(?p ") {
                let rows = after(&[&facts], &format!("(select {body})")).await?;
                assert!(
                    matches!(rows.as_slice(), [row] if row.starts_with("(x:1 ")),
                    "{body}: {rows:?}"
                );
            }
            for rule in [
                format!("(rule (deduce (?p :o/v 1)) {body})"),
                format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/v 1)}}}})"),
            ] {
                let rows = after(&[&facts, &rule], "(select (?p :o/v ?v))").await?;
                assert_eq!(rows, ["(x:1 :o/v 1)"], "{rule}");
            }
        }
    }
    Ok(())
}

/// A rule concludes the number it writes with every digit.
#[dialog_common::test]
async fn it_concludes_the_number_a_rule_writes() -> Result<()> {
    for (written, _, _) in LONG {
        for rule in [
            format!("(rule (deduce (?p :o/v {written})) (?p :s/v ?x))"),
            format!("(deduce {{:when #{{(?p :s/v ?x)}} :assert #{{(?p :o/v {written})}}}})"),
            format!(
                "(deduce {{:when #{{(?p :s/v ?x) (?n = {written})}} :assert #{{(?p :o/v ?n)}}}})"
            ),
        ] {
            let rows = after(&["(assert (x:1 :s/v 1))", &rule], "(select (?p :o/v ?v))").await?;
            assert_eq!(rows, [format!("(x:1 :o/v {written})")], "{rule}");
        }
    }
    Ok(())
}

/// A number written into a `float` claim is the float nearest it, as any
/// number written where a float stands is, and a whole-number claim takes the
/// whole number written, or refuses a fraction.
#[dialog_common::test]
async fn it_writes_the_number_a_claim_takes() -> Result<()> {
    for (written, float, _) in LONG {
        let near: f64 = float.parse()?;
        let write = format!("(assert (x:1 :w/f {written}))");
        let rows = after(&[&write], "(select (?p :w/f ?v))").await?;
        assert_eq!(rows, [format!("(x:1 :w/f {near:?})")], "{written}");
    }
    for (claim, number) in [
        ("w/n", "18446744073709551616"),
        ("w/n", "340282366920938463463374607431768211455"),
        ("w/i", "-9223372036854775809"),
        ("w/i", "-170141183460469231731687303715884105728"),
    ] {
        for written in [number.to_string(), format!("{number}.0")] {
            let write = format!("(assert (x:1 :{claim} {written}))");
            let rows = after(&[&write], &format!("(select (?p :{claim} ?v))")).await?;
            assert_eq!(rows, [format!("(x:1 :{claim} {number})")], "{written}");
        }
    }
    for refused in [
        "(assert (x:1 :w/n 1.0000000000000000001))",
        "(assert (x:1 :w/i 1e-400))",
        "(assert (x:1 :w/i 170141183460469231731687303715884105728))",
        "(assert (x:1 :w/f 1e400))",
        "(assert (x:1 :s/v 1e999999999))",
        "(assert (x:1 :s/v 1e-271292))",
    ] {
        let errors = refusals(refused)?;
        assert!(
            matches!(errors.as_slice(), [Error::Refused(_)]),
            "{refused}: {errors:?}"
        );
    }
    Ok(())
}

/// A number past a float's range is stored, and a `float` read sees none.
#[dialog_common::test]
async fn it_hides_a_number_past_a_floats_range_from_a_float_read() -> Result<()> {
    let write = ["(assert (x:1 :s/v 1e400))\n(assert (x:2 :s/v -1e400))\n(assert (x:3 :s/v 2.5))"];
    assert_eq!(
        after(&write, "(select (?p :s/v ?v))").await?,
        ["(x:1 :s/v 1e400)", "(x:2 :s/v -1e400)", "(x:3 :s/v 2.5)"]
    );
    assert_eq!(
        after(&write, "(select (?p :s/f ?v))").await?,
        ["(x:3 :s/f 2.5)"]
    );
    Ok(())
}

/// Arithmetic computes with a long fraction as the float nearest it, tied to
/// a variable or written in its place, alike in every form and order.
#[dialog_common::test]
async fn it_computes_with_a_long_fraction_as_a_float() -> Result<()> {
    let facts = "(assert (x:1 :w/f 0.5))\n(assert (x:2 :w/f 0.12345678901234567890))";
    for (body, found) in [
        (
            "({:of ?x :with 0.12345678901234567890} math-sum 0.62345678901234568)",
            "x:1",
        ),
        ("({:of ?x :with 0} math-sum 0.12345678901234567890)", "x:2"),
        (
            "({:of ?x :with 0} math-sum ?y) (?y = 0.12345678901234567890)",
            "x:2",
        ),
        (
            "(?y = 0.12345678901234567890) ({:of ?x :with 0} math-sum ?y)",
            "x:2",
        ),
        (
            "({:of ?x :by 1} math-quotient ?y) (?y = 0.12345678901234567890)",
            "x:2",
        ),
        (
            "(?y = 0.12345678901234567890) ({:of ?x :by 1} math-quotient ?y)",
            "x:2",
        ),
        ("(?x = 0.12345678901234567890)", "x:2"),
    ] {
        let body = format!("(?p :w/f ?x) {body}");
        let rows = after(&[facts], &format!("(select {body})")).await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.starts_with(&format!("({found} "))),
            "{body}: {rows:?}"
        );
        for rule in [
            format!("(rule (deduce (?p :o/v 1)) {body})"),
            format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/v 1)}}}})"),
        ] {
            let rows = after(&[facts, &rule], "(select (?p :o/v ?v))").await?;
            assert_eq!(rows, [format!("({found} :o/v 1)")], "{rule}");
        }
    }
    Ok(())
}

/// A list, a record and a quoted form keep every digit of the numbers in
/// them, and read back as they are written.
#[dialog_common::test]
async fn it_keeps_the_digits_inside_a_value() -> Result<()> {
    for (written, _, _) in LONG {
        for held in [
            format!("[{written}]"),
            format!("{{:a {written}}}"),
            format!("'(f {written})"),
        ] {
            let write = format!("(assert (x:1 :s/v {held}))");
            let rows = after(&[&write], "(select (?p :s/v ?v))").await?;
            assert_eq!(rows, [format!("(x:1 :s/v {held})")], "{held}");
            let rows = after(&[&write], &format!("(select (?p :s/v {held}))")).await?;
            assert_eq!(rows.len(), 1, "{held}: {rows:?}");
        }
    }
    Ok(())
}

/// What `max` and `min` pick of one number past 64 bits, held as the natural
/// the notation writes and as the decimal a peer wrote, is the number as it is
/// written, whichever of the two an entity earlier in the order holds: a
/// premise that writes it meets what is picked, in a select, in a rule and in
/// either order (#2246).
#[dialog_common::test]
async fn it_meets_what_a_fold_picks_of_a_number_past_64_bits() -> Result<()> {
    let number = "18446744073709551616";
    for (author, peer) in [("x:1", "x:2"), ("x:2", "x:1")] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!(
                "(concept :s/in :the xyz.s/in :as entity)
                 (concept :o/most :the xyz.o/most :as any)
                 (concept :o/least :the xyz.o/least :as any)
                 (assert (x:1 :s/in g:1)) (assert (x:2 :s/in g:1))
                 (assert ({author} :s/v {number}))
                 (rule (deduce (?g :o/most (max ?v))) (?x :s/in ?g) (?x :s/v ?v))
                 (rule (deduce (?g :o/least (min ?v))) (?x :s/in ?g) (?x :s/v ?v))"
            ))
            .await?;
        let mut changes = Changes::new();
        changes.associate(
            "xyz.s/v".parse::<Relation>()?,
            peer.parse::<Entity>()?,
            Value::Decimal(number.parse()?),
            Cardinality::One,
        );
        arrive(&notebook.branch, &notebook.operator, changes).await?;
        let (rows, _) = notebook
            .submit(&format!("(select (?x :s/v {number}))"))
            .await?;
        assert_eq!(rows.len(), 2, "both hold the number: {rows:?}");
        for picked in ["o/most", "o/least"] {
            let (rows, _) = notebook
                .submit(&format!("(select (g:1 :{picked} ?m))"))
                .await?;
            assert_eq!(rows, [format!("(g:1 :{picked} {number})")]);
            for body in [
                format!("(?g :{picked} ?m) (?m = {number})"),
                format!("(?g :{picked} {number})"),
            ] {
                let (rows, _) = notebook.submit(&format!("(select {body})")).await?;
                assert_eq!(rows.len(), 1, "{body}: {rows:?}");
            }
            for (at, body) in [
                format!("(?g :{picked} ?m) (?m = {number})"),
                format!("(?m = {number}) (?g :{picked} ?m)"),
            ]
            .iter()
            .enumerate()
            {
                let met = format!("{picked}-met-{at}");
                notebook
                    .submit(&format!(
                        "(concept :{met} :the xyz.{met} :as natural)
                         (rule (deduce (?g :{met} 1)) {body})"
                    ))
                    .await?;
                let (rows, _) = notebook.submit(&format!("(select (?g :{met} ?v))")).await?;
                assert_eq!(rows, [format!("(g:1 :{met} 1)")], "{body}");
            }
        }
    }
    Ok(())
}
