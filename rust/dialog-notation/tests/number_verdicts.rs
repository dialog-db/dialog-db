//! A constant at what a formula makes, written there or tied to it, and a
//! number written with an exponent, have one verdict and one answer in every
//! form and every order of the premises (#1044, #1156).

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const FACTS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/n8 :the xyz.a/n8 :as natural8)
(concept :a/i8 :the xyz.a/i8 :as integer8)
(concept :a/f :the xyz.a/f :as float)
(concept :a/t :the xyz.a/t :as text)
(concept :o/v :the xyz.o/v :as any)
(concept :o/k :the xyz.o/k :as {:x any})
(assert (x:1 :a/n 3))
(assert (x:1 :a/i 3))
(assert (x:1 :a/n8 255))
(assert (x:1 :a/i8 127))
(assert (x:1 :a/f 1e20))
(assert (x:1 :a/t "hi"))
(assert (x:2 :a/n 100))
(assert (x:2 :a/i -7))
(assert (x:2 :a/n8 200))
(assert (x:2 :a/i8 -128))
(assert (x:2 :a/f 2.5))
(assert (x:2 :a/t "2"))
(assert (x:3 :a/f 1e30))"#;

/// The premises, the one reading `?x` of `?p` first, in every order that
/// keeps it first (a select reports it) or, where `any`, in every order.
fn orders(premises: &[&str], any: bool) -> Vec<String> {
    fn each(rest: &[&str]) -> Vec<Vec<String>> {
        if rest.is_empty() {
            return vec![Vec::new()];
        }
        let mut found = Vec::new();
        for at in 0..rest.len() {
            let mut left = rest.to_vec();
            let first = left.remove(at);
            for mut tail in each(&left) {
                tail.insert(0, first.to_string());
                found.push(tail);
            }
        }
        found
    }
    each(premises)
        .into_iter()
        .filter(|order| any || order.first().is_some_and(|first| first == premises[0]))
        .map(|order| order.join(" "))
        .collect()
}

/// Each form holding `premises`, with what asks it where it defines.
fn forms(premises: &[&str]) -> Vec<(String, Option<&'static str>)> {
    let mut forms = Vec::new();
    for body in orders(premises, false) {
        forms.push((format!("(select {body})"), None));
    }
    for body in orders(premises, true) {
        let relation = Some("(select (?p :o/v ?v))");
        forms.push((format!("(rule (deduce (?p :o/v ?x)) {body})"), relation));
        forms.push((
            format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/v ?x)}}}})"),
            relation,
        ));
        forms.push((
            format!("(rule (deduce (?p :o/k {{:x ?x}})) {body})"),
            Some("(select (?p :o/k ?v))"),
        ));
    }
    forms
}

async fn answered(form: &str, ask: Option<&str>) -> Result<BTreeSet<String>> {
    answered_of(FACTS, form, ask).await
}

/// The subjects `form` answers over `facts`, or `ask` after it.
async fn answered_of(facts: &str, form: &str, ask: Option<&str>) -> Result<BTreeSet<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(facts).await?;
    let (mut rows, _) = notebook.submit(form).await?;
    if let Some(ask) = ask {
        (rows, _) = notebook.submit(ask).await?;
    }
    Ok(["x:1", "x:2", "x:3"]
        .into_iter()
        .filter(|of| rows.iter().any(|row| row.contains(&format!("({of} "))))
        .map(str::to_string)
        .collect())
}

/// What the premises answer, whichever form holds them.
#[dialog_common::test]
async fn it_answers_a_number_alike_in_every_form() -> Result<()> {
    let cases: &[(&[&str], &[&str])] = &[
        (&["(?p :a/f ?x)", "(?x = 1e20)"], &["x:1"]),
        (
            &["(?p :a/f ?x)", "(?x = 100000000000000000000.0)"],
            &["x:1"],
        ),
        (&["(?p :a/f ?x)", "(?x < 1e39)"], &["x:1", "x:2", "x:3"]),
        (&["(?p :a/f ?x)", "(?x > 1e-46)"], &["x:1", "x:2", "x:3"]),
        (&["(?p :a/n ?x)", "(?x = 1e2)"], &["x:2"]),
        (&["(?p :a/i ?x)", "(?x = 1e30)"], &[]),
        (
            &[
                "(?p :a/i ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = 4.0)",
            ],
            &["x:1"],
        ),
        (
            &[
                "(?p :a/n ?x)",
                "({:of ?x :by 2} math-quotient ?y)",
                "(?y = 1.5)",
            ],
            &["x:1"],
        ),
        // The whole number written with a point is the one a formula makes.
        (
            &["(?p :a/f ?x)", "(?x math-floor ?y)", "(?y = 2.0)"],
            &["x:2"],
        ),
        (&["(?p :a/f ?x)", "(?x math-floor 2.0)"], &["x:2"]),
        // One past 64 bits is a whole number too.
        (
            &["(?p :a/f ?x)", "(?x math-floor ?y)", "(?y = 1.0e30)"],
            &["x:3"],
        ),
        (&["(?p :a/f ?x)", "(?x math-floor 1.0e30)"], &["x:3"]),
        (&["(?p :a/f ?x)", "(?x math-round 1e20)"], &["x:1"]),
        (
            &["(?p :a/f ?x)", "(unless (?x math-floor 1.0e30))"],
            &["x:1", "x:2"],
        ),
        (
            &[
                "(?p :a/f ?x)",
                "(unless (?x math-floor ?y))",
                "(?y = 1.0e30)",
            ],
            &["x:1", "x:2"],
        ),
        (&["(?p :a/t ?x)", "(?x text-length 1.0e30)"], &[]),
        (
            &["(?p :a/t ?x)", "(?x text-length ?y)", "(?y = 2.0)"],
            &["x:1"],
        ),
        (&["(?p :a/t ?x)", "(?x text-length 2.0)"], &["x:1"]),
        (&["(?p :a/t ?x)", "(unless (?x text-length 2.0))"], &["x:2"]),
        (
            &["(?p :a/t ?x)", "(?x float-parse ?y)", "(?y = 2)"],
            &["x:2"],
        ),
        (&["(?p :a/t ?x)", "(?x float-parse 2)"], &["x:2"]),
        // The size an operand is read as is not the size of what is made.
        (
            &[
                "(?p :a/n8 ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = 256)",
            ],
            &["x:1"],
        ),
        (
            &["(?p :a/n8 ?x)", "({:of ?x :with 1} math-sum 256)"],
            &["x:1"],
        ),
        (
            &[
                "(?p :a/n8 ?x)",
                "(unless ({:of ?x :with 1} math-sum ?y))",
                "(?y = 256)",
            ],
            &["x:2"],
        ),
        (
            &["(?p :a/n8 ?x)", "(unless ({:of ?x :with 1} math-sum 256))"],
            &["x:2"],
        ),
        (
            &[
                "(?p :a/n8 ?x)",
                "({:of ?x :times 2} math-product ?y)",
                "(?y = 400)",
            ],
            &["x:2"],
        ),
        (
            &["(?p :a/n8 ?x)", "({:of ?x :times 2} math-product 400)"],
            &["x:2"],
        ),
        (
            &[
                "(?p :a/n8 ?x)",
                "(unless ({:of ?x :times 2} math-product ?y))",
                "(?y = 400)",
            ],
            &["x:1"],
        ),
        (
            &[
                "(?p :a/n8 ?x)",
                "(unless ({:of ?x :times 2} math-product 400))",
            ],
            &["x:1"],
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = 128)",
            ],
            &["x:1"],
        ),
        (
            &["(?p :a/i8 ?x)", "({:of ?x :with 1} math-sum 128)"],
            &["x:1"],
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "(unless ({:of ?x :with 1} math-sum ?y))",
                "(?y = 128)",
            ],
            &["x:2"],
        ),
        (
            &["(?p :a/i8 ?x)", "(unless ({:of ?x :with 1} math-sum 128))"],
            &["x:2"],
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "({:of ?x :subtract 1} math-difference ?y)",
                "(?y = -129)",
            ],
            &["x:2"],
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "({:of ?x :subtract 1} math-difference -129)",
            ],
            &["x:2"],
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "(unless ({:of ?x :subtract 1} math-difference ?y))",
                "(?y = -129)",
            ],
            &["x:1"],
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "(unless ({:of ?x :subtract 1} math-difference -129))",
            ],
            &["x:1"],
        ),
        (
            &["(?p :a/t ?x)", "(?x text-upper-case ?y)", "(?y = \"HI\")"],
            &["x:1"],
        ),
    ];
    for (premises, expected) in cases {
        let expected: BTreeSet<String> = expected.iter().map(|of| of.to_string()).collect();
        for (form, ask) in forms(premises) {
            let found = answered(&form, ask).await;
            assert!(
                matches!(&found, Ok(found) if *found == expected),
                "{form}: {found:?}"
            );
        }
    }
    Ok(())
}

/// A value a formula never makes is refused in every form, in words that
/// name the formula and the value and no variable of the compile.
#[dialog_common::test]
async fn it_refuses_a_value_no_formula_makes_in_every_form() -> Result<()> {
    let cases: &[(&[&str], &str)] = &[
        (
            &[
                "(?p :a/i ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = 3.5)",
            ],
            "3.5 is no integer",
        ),
        (
            &[
                "(?p :a/i ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?z = ?y)",
                "(?z = 3.5)",
            ],
            "3.5 is no integer",
        ),
        (
            &[
                "(?p :a/n ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = -3)",
            ],
            "-3 is no natural",
        ),
        (
            &[
                "(?p :a/n8 ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = -1)",
            ],
            "-1 is no natural",
        ),
        (
            &[
                "(?p :a/n8 ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = 1.5)",
            ],
            "1.5 is no natural",
        ),
        (
            &[
                "(?p :a/i8 ?x)",
                "({:of ?x :with 1} math-sum ?y)",
                "(?y = 1.5)",
            ],
            "1.5 is no integer",
        ),
        (
            &["(?p :a/f ?x)", "(?x math-floor ?y)", "(?y = 2.5)"],
            "2.5 is no integer",
        ),
        (
            &["(?p :a/i ?x)", "({:of ?x :with 1} math-sum \"a\")"],
            "`\"a\"` is none",
        ),
        (
            &["(?p :a/t ?x)", "(?x text-length ?y)", "(?y = 3.5)"],
            "`3.5` is none",
        ),
        (&["(?p :a/t ?x)", "(?x text-length 3.5)"], "`3.5` is none"),
        (
            &["(?p :a/t ?x)", "(?x text-length ?y)", "(?y = -1)"],
            "`-1` is none",
        ),
        (&["(?p :a/t ?x)", "(?x text-upper-case 3)"], "`3` is none"),
        (
            &["(?p :a/t ?x)", "(unless (?x text-length ?y))", "(?y = 3.5)"],
            "`3.5` is none",
        ),
        // A value of another kind under `unless`, whatever the formula makes.
        (
            &[
                "(?p :a/t ?x)",
                "(unless (?x text-length ?y))",
                "(?y = \"HI\")",
            ],
            "`\"HI\"` is none",
        ),
        (
            &[
                "(?p :a/t ?x)",
                "(unless (?x text-length ?z))",
                "(?y = ?z)",
                "(\"HI\" = ?y)",
            ],
            "`\"HI\"` is none",
        ),
        (
            &[
                "(?p :a/t ?x)",
                "(unless (?x text-upper-case ?y))",
                "(?y = 1)",
            ],
            "`1` is none",
        ),
        (
            &["(?p :a/n ?x)", "(unless (?x text-from ?y))", "(?y = 1)"],
            "`1` is none",
        ),
        (
            &["(?p :a/t ?x)", "(unless (true boolean-not ?y))", "(?y = 1)"],
            "`1` is none",
        ),
        (
            &[
                "(?p :a/i ?x)",
                "(unless ({:of ?x :with 1} math-sum ?y))",
                "(?y = \"a\")",
            ],
            "`\"a\"` is none",
        ),
        (
            &[
                "(?p :a/i ?x)",
                "(unless ({:of ?x :with 1} math-sum ?y))",
                "(?y = 3.5)",
            ],
            "3.5 is no integer",
        ),
    ];
    for (premises, why) in cases {
        for (form, _) in forms(premises) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(FACTS).await?;
            let error = notebook.submit(&form).await.expect_err(&form);
            let said = format!("{error:#}");
            assert!(said.contains(why), "{form}: {said}");
            let error = error.downcast::<Error>()?;
            assert!(
                matches!(&error, Error::Refused(_) | Error::Unsupported(_)),
                "{form}: {error:?}"
            );
        }
    }
    // Said where it is written, under `unless` too.
    let form = "(rule (deduce (?p :o/v ?x)) (?p :a/t ?x) (unless (?x text-length 3.5)))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(FACTS).await?;
    let said = format!("{:#}", notebook.submit(form).await.expect_err(form));
    assert!(said.contains("column 43"), "{said}");
    Ok(())
}

/// `formula` of `?x` makes `made` for the rows of `of`, and says so of a
/// constant tied to it, written in its place and under `unless`, in every
/// form. `facts` has `:s/v` of `x:1` and `x:2`. A `deduce` map is not asked
/// for a whole number past 64 bits: it keeps the tie, and there the number is
/// a float to the engine, which no sum of whole numbers meets (#1992).
async fn makes(facts: &str, formula: &str, made: &str, of: &[&str]) -> Result<()> {
    let tied = format!("(?y = {made})");
    let bodies = [
        (format!("({formula} ?y) {tied}"), true),
        (format!("{tied} ({formula} ?y)"), true),
        (format!("({formula} {made})"), true),
        (format!("(unless ({formula} ?y)) {tied}"), false),
        (format!("(unless ({formula} {made}))"), false),
    ];
    for (body, held) in bodies {
        let expected: BTreeSet<String> = ["x:1", "x:2"]
            .into_iter()
            .filter(|row| of.contains(row) == held)
            .map(str::to_string)
            .collect();
        let body = format!("(?p :s/v ?x) {body}");
        let relation = Some("(select (?p :o/v ?v))");
        for (form, ask) in [
            (format!("(select {body})"), None),
            (format!("(rule (deduce (?p :o/v ?x)) {body})"), relation),
            (
                format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/v ?x)}}}})"),
                relation,
            ),
            (
                format!("(rule (deduce (?p :o/k {{:x ?x}})) {body})"),
                Some("(select (?p :o/k ?v))"),
            ),
        ] {
            if form.starts_with("(deduce") && made.ends_with(".0") && !formula.contains("quotient")
            {
                continue;
            }
            let found = answered_of(facts, &form, ask).await;
            assert!(
                matches!(&found, Ok(found) if *found == expected),
                "{facts}\n{form}: {found:?}, not {expected:?}"
            );
        }
    }
    Ok(())
}

/// The declaration of `:s/v` as `word`, which `x:1` holds `most` of and `x:2`
/// `least`.
fn sized(word: &str, most: &str, least: &str) -> String {
    format!(
        "(concept :s/v :the xyz.s/v :as {word})
         (concept :o/v :the xyz.o/v :as any)
         (concept :o/k :the xyz.o/k :as {{:x any}})
         (assert (x:1 :s/v {most}))
         (assert (x:2 :s/v {least}))"
    )
}

/// `made` as a document writes it: past 64 bits a whole number is written with
/// a point, and only one a float holds can be.
fn written(made: i128) -> Option<String> {
    if u64::try_from(made).is_ok() || i64::try_from(made).is_ok() {
        return Some(made.to_string());
    }
    (made as f64 as i128 == made).then(|| format!("{made}.0"))
}

/// The size a number is read as never limits what is made of it: each
/// operator makes of the largest and of the smallest number of each sized
/// type what it makes of that number.
#[dialog_common::test]
async fn it_makes_of_a_sized_number_what_it_makes_of_the_number() -> Result<()> {
    for size in [8u32, 16, 32, 64, 128] {
        // A document writes a whole number of 64 bits at most.
        let bits = size.min(64);
        for signed in [false, true] {
            let (word, most, least) = match signed {
                false => (format!("natural{size}"), (1i128 << bits) - 1, 0),
                true => (
                    format!("integer{size}"),
                    (1i128 << (bits - 1)) - 1,
                    -(1i128 << (bits - 1)),
                ),
            };
            let facts = sized(&word, &most.to_string(), &least.to_string());
            let mut whole: Vec<(&str, i128, i128)> = vec![
                ("{:of ?x :with 1} math-sum", most + 1, least + 1),
                ("{:of ?x :times 2} math-product", most * 2, least * 2),
                ("{:of ?x :subtract 1} math-difference", most - 1, least - 1),
                ("{:of ?x :by 7} math-modulo", most % 7, least % 7),
            ];
            if signed {
                whole.push(("{:of ?x :with -1} math-sum", most - 1, least - 1));
                whole.push(("{:of ?x :times -2} math-product", most * -2, least * -2));
            }
            for (formula, first, second) in whole {
                for made in BTreeSet::from([first, second]) {
                    let Some(written) = written(made) else {
                        continue;
                    };
                    let of: Vec<&str> = [("x:1", first), ("x:2", second)]
                        .into_iter()
                        .filter(|(_, result)| *result == made)
                        .map(|(row, _)| row)
                        .collect();
                    makes(&facts, formula, &written, &of).await?;
                }
            }
            // A quotient is one of floats, and has no result past the whole
            // numbers every float holds, whatever the size.
            if most > 1 << 53 {
                continue;
            }
            let quotient = "{:of ?x :by 2} math-quotient";
            for (row, of) in [("x:1", most), ("x:2", least)] {
                let made = format!("{:?}", of as f64 / 2.0);
                makes(&facts, quotient, &made, &[row]).await?;
            }
        }
    }
    Ok(())
}
