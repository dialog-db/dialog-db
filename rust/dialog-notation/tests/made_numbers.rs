//! A number written as what `math-floor`, `math-round` or
//! `math-truncate` makes is compared with the integer made by value,
//! whichever type it is written in and wherever it is written (#1909): a
//! select, a concept, a rule and an effect of one body hold of the same
//! subjects, in every order of the premises.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :a/f :the xyz.a/f :as float)
    (concept :a/n :the xyz.a/n :as natural)
    (concept :a/i :the xyz.a/i :as integer)
    (concept :c/go :the xyz.c/go :as any)
    (concept :k/cell :the xyz.k/cell :as {:x any})
    (concept :k/tie :the xyz.k/tie :as {:x any})
    (concept :k/v :the xyz.k/v :as {:x any})
    (concept :o/any :the xyz.o/any :as any)
    (concept :o/int :the xyz.o/int :as integer)
    (concept :o/one :the xyz.o/one :as any)
    (concept :o/fired :the xyz.o/fired :as any)";

/// What each relation holds of `t:0`, `t:1` and so on.
const STORED: [(&str, &[&str]); 3] = [
    ("f", &["3.5", "-2.5", "0.25", "2.5", "-0.75"]),
    ("n", &["3", "0", "4"]),
    ("i", &["3", "-3", "0", "4"]),
];

/// A number written out: whole ones in each spelling, below zero, zero,
/// and one no formula here makes.
const WRITTEN: [&str; 9] = ["3", "3.0", "-3", "-3.0", "0", "0.0", "4", "1", "77"];

/// What `formula` makes of `x`.
fn made(formula: &str, x: f64) -> f64 {
    match formula {
        "math-floor" => x.floor(),
        "math-round" => x.round(),
        _ => x.trunc(),
    }
}

/// The subjects a row of `rows` is of, in order.
fn subjects(rows: &[String]) -> Vec<String> {
    let mut found: Vec<String> = rows
        .iter()
        .filter_map(|row| row.trim_start_matches(['(', '[']).split([' ', ']']).next())
        .map(str::to_string)
        .collect();
    found.sort();
    found
}

/// A notebook of `CLAIMS` where `:a/kind` holds what `STORED` says, and
/// every subject has gone.
async fn stored(kind: &str, documents: &[String]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for document in documents {
        notebook.submit(document).await?;
    }
    for (relation, values) in STORED {
        if relation != kind {
            continue;
        }
        for (at, value) in values.iter().enumerate() {
            notebook
                .submit(&format!("(assert (t:{at} :a/{kind} {value}))"))
                .await?;
            notebook
                .submit(&format!("(assert (t:{at} :c/go! 1))"))
                .await?;
        }
    }
    Ok(notebook)
}

/// Each formula, over each type of number, with each number written out as
/// its result: in the formula, and tied to its result by `=`.
#[dialog_common::test]
async fn it_compares_a_number_written_as_the_result_by_value_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for formula in ["math-floor", "math-round", "math-truncate"] {
        for (kind, values) in STORED {
            for written in WRITTEN {
                let number: f64 = written.parse()?;
                let (mut holds, mut fails) = (Vec::new(), Vec::new());
                for (at, value) in values.iter().enumerate() {
                    match made(formula, value.parse()?) == number {
                        true => holds.push(format!("t:{at}")),
                        false => fails.push(format!("t:{at}")),
                    }
                }
                let read = format!("(?p :a/{kind} ?x)");
                let cell = format!("({{:of ?x}} {formula} {written})");
                let bound = format!("({{:of ?x}} {formula} ?r)");
                let tie = format!("(?r = {written})");
                let mut notebook = stored(
                    kind,
                    &[
                        format!("(rule (deduce (?p :k/cell {{:x ?x}})) {read} {cell})"),
                        format!("(rule (deduce (?p :k/tie {{:x ?x}})) {read} {bound} {tie})"),
                        format!("(rule (deduce (?p :o/one* 1)) {read} {cell})"),
                        format!("(rule (deduce (?p :o/any* ?r)) {read} {bound} {tie})"),
                        format!("(rule (deduce (?p :o/int* ?r)) {read} {bound} {tie})"),
                        format!(
                            "(rule (?p :c/go! _) @name :app/cell {read} {cell}
                               (assert (?p :o/fired* :cell)))"
                        ),
                        format!(
                            "(rule (?p :c/go! _) @name :app/tie {read} {bound} {tie}
                               (assert (?p :o/fired* :tie)))"
                        ),
                    ],
                )
                .await?;
                for (select, expected) in [
                    (asking(&format!("{read} {cell}")), &holds),
                    (asking(&format!("{read} {bound} {tie}")), &holds),
                    (asking(&format!("{read} {tie} {bound}")), &holds),
                    (asking(&format!("{read} (unless {cell})")), &fails),
                    (asking(&format!("{read} {bound} (unless {tie})")), &fails),
                    ("(?p :k/cell {:x ?x})".to_string(), &holds),
                    ("(?p :k/tie {:x ?x})".to_string(), &holds),
                    ("(?p :o/one* ?r)".to_string(), &holds),
                    ("(?p :o/any* ?r)".to_string(), &holds),
                    ("(?p :o/int* ?r)".to_string(), &holds),
                    ("(?p :o/fired* :cell)".to_string(), &holds),
                    ("(?p :o/fired* :tie)".to_string(), &holds),
                ] {
                    let answered = notebook.submit(&select).await;
                    let agrees = matches!(&answered, Ok((rows, _)) if subjects(rows) == *expected);
                    if !agrees {
                        wrong.push(format!(
                            "{formula} of {kind} as {written}: {select}: {:?}, not {expected:?}",
                            answered.map(|(rows, _)| rows)
                        ));
                    }
                }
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

/// A concept, a rule and a select over the same premises answer the same,
/// whichever premise is written first.
#[dialog_common::test]
async fn it_answers_the_same_in_every_order_of_the_premises() -> Result<()> {
    const PREMISES: [&str; 3] = ["(?p :a/f ?x)", "({:of ?x} math-floor ?r)", "(?r = 3)"];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let body = order.map(|at| PREMISES[at]).join(" ");
        let mut notebook = stored(
            "f",
            &[
                format!("(rule (deduce (?p :k/v {{:x ?x}})) {body})"),
                format!("(rule (deduce (?p :o/int* ?r)) {body})"),
            ],
        )
        .await?;
        for select in ["(?p :k/v {:x ?x})", "(?p :o/int* ?r)"] {
            let (rows, _) = notebook.submit(select).await?;
            assert_eq!(subjects(&rows), ["t:0"], "{body}: {select}");
        }
    }
    Ok(())
}

/// A number no floor makes is refused at the check, and the refusal names
/// types as they are written, not as the engine holds them.
#[dialog_common::test]
async fn it_refuses_a_fraction_as_the_result_in_words() -> Result<()> {
    let mut notebook = stored("f", &[]).await?;
    for select in [
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) ({:of ?x} math-floor 2.5))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) ({:of ?x} math-floor ?r) (?r = 2.5))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) ({:of ?x} math-floor ?r) (?r = \"3\"))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) (?x text-length ?r))",
    ] {
        let Err(refused) = notebook.submit(select).await else {
            anyhow::bail!("{select} is accepted");
        };
        let refused = format!("{refused:#}");
        assert!(!refused.contains("bits"), "{select}: {refused}");
        assert!(!refused.contains("Primitive"), "{select}: {refused}");
    }
    Ok(())
}
