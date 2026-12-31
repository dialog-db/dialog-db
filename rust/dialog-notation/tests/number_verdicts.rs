//! A constant at what a formula makes, written there or tied to it, and a
//! number written with an exponent, have one verdict and one answer in every
//! form and every order of the premises (#1044, #1156).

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
        forms.push((asking(&body), None));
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
        .filter(|of| {
            rows.iter()
                .any(|row| row[1..].starts_with(&format!("{of} ")))
        })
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
    assert!(said.contains("column 50"), "{said}");
    Ok(())
}

/// `formula` of `?x` makes `made` for the rows of `of`, and says so of a
/// constant tied to it, written in its place and under `unless`, in every
/// form. `facts` has `:s/v` of `x:1` and `x:2`.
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
            (asking(&body), None),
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

/// The size a number is read as never limits what is made of it: each
/// operator makes of the largest and of the smallest number of each sized
/// type what it makes of that number.
#[dialog_common::test]
async fn it_makes_of_a_sized_number_what_it_makes_of_the_number() -> Result<()> {
    for size in [8u32, 16, 32, 64, 128] {
        // What each operator makes of the numbers here is one of 128 bits.
        let bits = size.min(126);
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
                    let of: Vec<&str> = [("x:1", first), ("x:2", second)]
                        .into_iter()
                        .filter(|(_, result)| *result == made)
                        .map(|(row, _)| row)
                        .collect();
                    // Past 64 bits with a point too: it is one number.
                    makes(&facts, formula, &made.to_string(), &of).await?;
                    if u64::try_from(made.unsigned_abs()).is_err() {
                        makes(&facts, formula, &format!("{made}.0"), &of).await?;
                    }
                }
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

/// All five forms (select, relation-head rule, deduce map, induce, record-head
/// rule) give one verdict and one answer when a constant is tied to what a
/// formula makes and another relation reads that variable too (#2163), in every
/// order of the premises. Without the constant, all five are still refused.
#[dialog_common::test]
async fn it_gives_one_verdict_when_constant_ties_made_value_also_read_by_another_relation()
-> Result<()> {
    let five_forms = |premises: &[&str]| -> Vec<(String, Option<&'static str>, bool)> {
        let mut out = Vec::new();
        for body in orders(premises, true) {
            if body.starts_with("(?p :z/") {
                out.push((asking(&body), None, false));
            } else if body.starts_with("(?q :z/") {
                out.push((asking(&body), None, true));
            }
            out.push((
                format!("(rule (deduce (?p :o/a ?r)) {body})"),
                Some("(select (?p :o/a ?v))"),
                false,
            ));
            out.push((
                format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/a ?r)}}}})"),
                Some("(select (?p :o/a ?v))"),
                false,
            ));
            out.push((
                format!("(induce {{:when #{{{body}}} :assert #{{(?p :o/i ?r)}}}})"),
                Some("(select (?p :o/i ?v))"),
                false,
            ));
            out.push((
                format!("(rule (deduce (?p :o/c {{:x ?r}})) {body})"),
                Some("(select (?p :o/c ?v))"),
                false,
            ));
        }
        out
    };

    // Test all five operand types with `any` and with `natural8` as the other
    // relation, for `(?k = 128)`, `(?k = 128.0)`, and `(?k = 201)` (no match).
    for (op_type, other_type, tie, expect_hit) in [
        ("natural", "any", "(?k = 128)", true),
        ("integer", "any", "(?k = 128)", true),
        ("natural8", "any", "(?k = 128)", true),
        ("natural16", "any", "(?k = 128)", true),
        ("integer8", "any", "(?k = 128)", true),
        ("natural", "any", "(?k = 128.0)", true),
        ("natural", "natural8", "(?k = 128)", true),
        ("natural", "any", "(?k = 201)", false),
    ] {
        let setup = format!(
            "(concept :z/op :the app.z/v :as {op_type})
             (concept :z/raw :the app.z/v :as {other_type})
             (concept :z/other :the app.z/other :as natural)
             (concept :o/a :the app.o/a :as any)
             (concept :o/i :the app.o/i :as any)
             (concept :o/c :the app.o/c :as {{:x any}})"
        );
        let seed_rows = match op_type {
            "integer8" => {
                "(assert (x:1 :z/op 127)) (assert (x:2 :z/raw 128)) (assert (x:3 :z/op 100))"
            }
            _ => "(assert (x:1 :z/op 127)) (assert (x:2 :z/op 128)) (assert (x:3 :z/op 100))",
        };
        let want_p: BTreeSet<String> = if expect_hit {
            BTreeSet::from(["x:1".to_string()])
        } else {
            BTreeSet::new()
        };
        let want_q: BTreeSet<String> = if expect_hit {
            BTreeSet::from(["x:2".to_string()])
        } else {
            BTreeSet::new()
        };
        let premises = [
            "(?p :z/op ?r)",
            "({:of ?r :with 1} math-sum ?k)",
            "(?q :z/raw ?k)",
            tie,
        ];
        for (form, ask, reports_q) in five_forms(&premises) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&setup).await?;
            let want = if reports_q { &want_q } else { &want_p };
            let match_of = |rows: &[String]| -> BTreeSet<String> {
                ["x:1", "x:2", "x:3"]
                    .into_iter()
                    .filter(|of| {
                        rows.iter()
                            .any(|row| row[1..].starts_with(&format!("{of} ")))
                    })
                    .map(str::to_string)
                    .collect()
            };
            if form.starts_with("(induce") {
                notebook.submit(&form).await?;
                notebook.submit(seed_rows).await?;
                let (rows, _) = notebook.submit(ask.unwrap()).await?;
                assert_eq!(
                    &match_of(&rows),
                    want,
                    "op={op_type} other={other_type} tie={tie} form={form}"
                );
            } else {
                notebook.submit(seed_rows).await?;
                let (mut rows, _) = notebook.submit(&form).await?;
                if let Some(ask) = ask {
                    (rows, _) = notebook.submit(ask).await?;
                }
                assert_eq!(
                    &match_of(&rows),
                    want,
                    "op={op_type} other={other_type} tie={tie} form={form}"
                );
            }
        }
    }

    // Also test `math-floor` with `(?k = 128)` and `(?k = 128.0)`.
    for tie in ["(?k = 128)", "(?k = 128.0)"] {
        let setup = "(concept :z/op :the app.z/f :as float)
                     (concept :z/raw :the app.z/raw :as any)
                     (concept :o/a :the app.o/a :as any)
                     (concept :o/i :the app.o/i :as any)
                     (concept :o/c :the app.o/c :as {:x any})";
        let seed_rows =
            "(assert (x:1 :z/op 128.4)) (assert (x:2 :z/raw 128)) (assert (x:3 :z/op 10.2))";
        let want_p = BTreeSet::from(["x:1".to_string()]);
        let want_q = BTreeSet::from(["x:2".to_string()]);
        let premises = ["(?p :z/op ?r)", "(?r math-floor ?k)", "(?q :z/raw ?k)", tie];
        for (form, ask, reports_q) in five_forms(&premises) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(setup).await?;
            let want = if reports_q { &want_q } else { &want_p };
            let match_of = |rows: &[String]| -> BTreeSet<String> {
                ["x:1", "x:2", "x:3"]
                    .into_iter()
                    .filter(|of| {
                        rows.iter()
                            .any(|row| row[1..].starts_with(&format!("{of} ")))
                    })
                    .map(str::to_string)
                    .collect()
            };
            if form.starts_with("(induce") {
                notebook.submit(&form).await?;
                notebook.submit(seed_rows).await?;
                let (rows, _) = notebook.submit(ask.unwrap()).await?;
                assert_eq!(&match_of(&rows), want, "math-floor tie={tie} form={form}");
            } else {
                notebook.submit(seed_rows).await?;
                let (mut rows, _) = notebook.submit(&form).await?;
                if let Some(ask) = ask {
                    (rows, _) = notebook.submit(ask).await?;
                }
                assert_eq!(&match_of(&rows), want, "math-floor tie={tie} form={form}");
            }
        }
    }

    // Chained equality tie `(?k = ?j) (?j = 128)` is accepted in all five forms too.
    {
        let setup = "(concept :z/op :the app.z/v :as natural)
                     (concept :z/raw :the app.z/v :as any)
                     (concept :o/a :the app.o/a :as any)
                     (concept :o/i :the app.o/i :as any)
                     (concept :o/c :the app.o/c :as {:x any})";
        let seed_rows = "(assert (x:1 :z/op 127)) (assert (x:2 :z/op 128))";
        let body =
            "(?p :z/op ?r) ({:of ?r :with 1} math-sum ?k) (?q :z/raw ?k) (?k = ?j) (?j = 128)";
        for (form, ask) in [
            (asking(&body), None),
            (
                format!("(rule (deduce (?p :o/a ?r)) {body})"),
                Some("(select (?p :o/a ?v))"),
            ),
            (
                format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/a ?r)}}}})"),
                Some("(select (?p :o/a ?v))"),
            ),
            (
                format!("(induce {{:when #{{{body}}} :assert #{{(?p :o/i ?r)}}}})"),
                Some("(select (?p :o/i ?v))"),
            ),
            (
                format!("(rule (deduce (?p :o/c {{:x ?r}})) {body})"),
                Some("(select (?p :o/c ?v))"),
            ),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(setup).await?;
            if form.starts_with("(induce") {
                notebook.submit(&form).await?;
                notebook.submit(seed_rows).await?;
                let (rows, _) = notebook.submit(ask.unwrap()).await?;
                assert!(
                    rows.iter().any(|r| r[1..].starts_with("x:1 ")),
                    "chained {form}: {rows:?}"
                );
            } else {
                notebook.submit(seed_rows).await?;
                let (mut rows, _) = notebook.submit(&form).await?;
                if let Some(ask) = ask {
                    (rows, _) = notebook.submit(ask).await?;
                }
                assert!(
                    rows.iter().any(|r| r[1..].starts_with("x:1 ")),
                    "chained {form}: {rows:?}"
                );
            }
        }
    }

    // Without the constant, all five forms are still refused in every order;
    // and with an impossible constant (`128.5`, `-1`), all five are still refused.
    let setup = "(concept :z/op :the app.z/v :as natural)
                 (concept :z/raw :the app.z/v :as any)
                 (concept :o/a :the app.o/a :as any)
                 (concept :o/i :the app.o/i :as any)
                 (concept :o/c :the app.o/c :as {:x any})";
    let without = [
        "(?p :z/op ?r)",
        "({:of ?r :with 1} math-sum ?k)",
        "(?q :z/raw ?k)",
    ];
    for (form, _, _) in five_forms(&without) {
        let mut notebook = Notebook::open().await?;
        notebook.submit(setup).await?;
        let err = notebook
            .submit(&form)
            .await
            .expect_err(&format!("expected refusal without constant: {form}"));
        let said = format!("{err:#}");
        assert!(
            said.contains("no one number type"),
            "unexpected refusal for {form}: {said}"
        );
    }
    for (bad_tie, why) in [
        ("(?k = 128.5)", "128.5 is no natural"),
        ("(?k = -1)", "-1 is no natural"),
    ] {
        let bad = [
            "(?p :z/op ?r)",
            "({:of ?r :with 1} math-sum ?k)",
            "(?q :z/raw ?k)",
            bad_tie,
        ];
        for (form, _, _) in five_forms(&bad) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(setup).await?;
            let err = notebook
                .submit(&form)
                .await
                .expect_err(&format!("expected refusal for {bad_tie}: {form}"));
            let said = format!("{err:#}");
            assert!(
                said.contains(why),
                "unexpected refusal for {bad_tie} {form}: {said}"
            );
        }
    }

    // Two numbers in one class:
    // - `(?k = 128) (?k = 200)`: contradictory, refused in all five forms.
    // - `(?k = 128) (?k = 128.0)`: one value, accepted and answers `x:1` in all five forms.
    // - `(?k = 128) (?k = 128.5)`: contradictory / invalid, refused in all five forms.
    {
        let seed_rows = "(assert (x:1 :z/op 127)) (assert (x:2 :z/op 128))";
        let five_of = |body: &str| -> [(String, Option<&'static str>); 5] {
            [
                (asking(&body), None),
                (
                    format!("(rule (deduce (?p :o/a ?r)) {body})"),
                    Some("(select (?p :o/a ?v))"),
                ),
                (
                    format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/a ?r)}}}})"),
                    Some("(select (?p :o/a ?v))"),
                ),
                (
                    format!("(induce {{:when #{{{body}}} :assert #{{(?p :o/i ?r)}}}})"),
                    Some("(select (?p :o/i ?v))"),
                ),
                (
                    format!("(rule (deduce (?p :o/c {{:x ?r}})) {body})"),
                    Some("(select (?p :o/c ?v))"),
                ),
            ]
        };
        let same_val =
            "(?p :z/op ?r) ({:of ?r :with 1} math-sum ?k) (?q :z/raw ?k) (?k = 128) (?k = 128.0)";
        for (form, ask) in five_of(same_val) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(setup).await?;
            if form.starts_with("(induce") {
                notebook.submit(&form).await?;
                notebook.submit(seed_rows).await?;
                let (rows, _) = notebook.submit(ask.unwrap()).await?;
                assert!(
                    rows.iter().any(|r| r[1..].starts_with("x:1 ")),
                    "128 & 128.0 {form}: {rows:?}"
                );
            } else {
                notebook.submit(seed_rows).await?;
                let (mut rows, _) = notebook.submit(&form).await?;
                if let Some(ask) = ask {
                    (rows, _) = notebook.submit(ask).await?;
                }
                assert!(
                    rows.iter().any(|r| r[1..].starts_with("x:1 ")),
                    "128 & 128.0 {form}: {rows:?}"
                );
            }
        }
        for bad_pair in [
            "(?p :z/op ?r) ({:of ?r :with 1} math-sum ?k) (?q :z/raw ?k) (?k = 128) (?k = 200)",
            "(?p :z/op ?r) ({:of ?r :with 1} math-sum ?k) (?q :z/raw ?k) (?k = 128) (?k = 128.5)",
        ] {
            for (form, _) in five_of(bad_pair) {
                let mut notebook = Notebook::open().await?;
                notebook.submit(setup).await?;
                notebook
                    .submit(&form)
                    .await
                    .expect_err(&format!("expected refusal for {bad_pair}: {form}"));
            }
        }
    }

    // Large tied numbers after #2344:
    // - `9007199254740993` (2^53 + 1, no 64-bit float holds it exactly)
    // - `18446744073709551616` (2^64, more than 64 bits)
    // through `natural`, `integer`, `float`, and `any`.
    for (op_type, other_type, seed_op, seed_raw, tied, expect_hit) in [
        (
            "natural",
            "any",
            "9007199254740992",
            "9007199254740993",
            "9007199254740993",
            true,
        ),
        (
            "integer",
            "any",
            "9007199254740992",
            "9007199254740993",
            "9007199254740993",
            true,
        ),
        (
            "natural",
            "float",
            "9007199254740992",
            "9007199254740994.0",
            "9007199254740993",
            false,
        ),
        (
            "float",
            "any",
            "9007199254740992.0",
            "9007199254740993",
            "9007199254740993",
            false,
        ),
        (
            "natural",
            "any",
            "18446744073709551615",
            "18446744073709551616",
            "18446744073709551616",
            true,
        ),
        (
            "integer",
            "any",
            "18446744073709551615",
            "18446744073709551616",
            "18446744073709551616",
            true,
        ),
        (
            "float",
            "any",
            "100000000000000000000.0",
            "100000000000000000000",
            "100000000000000000000",
            true,
        ),
        (
            "float",
            "any",
            "18446744073709551616.0",
            "18446744073709551616",
            "18446744073709551616",
            false,
        ),
    ] {
        let setup_big = format!(
            "(concept :z/op :the app.z/big :as {op_type})
             (concept :z/raw :the app.z/bigraw :as {other_type})
             (concept :o/a :the app.o/a :as any)
             (concept :o/i :the app.o/i :as any)
             (concept :o/c :the app.o/c :as {{:x any}})"
        );
        let seed_rows = format!("(assert (x:1 :z/op {seed_op})) (assert (x:2 :z/raw {seed_raw}))");
        let formula = if op_type == "float" {
            "(?r math-floor ?k)"
        } else {
            "({:of ?r :with 1} math-sum ?k)"
        };
        let body = format!("(?p :z/op ?r) {formula} (?q :z/raw ?k) (?k = {tied})");
        let want: BTreeSet<String> = if expect_hit {
            BTreeSet::from(["x:1".to_string()])
        } else {
            BTreeSet::new()
        };
        for (form, ask) in [
            (asking(&body), None),
            (
                format!("(rule (deduce (?p :o/a ?r)) {body})"),
                Some("(select (?p :o/a ?v))"),
            ),
            (
                format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/a ?r)}}}})"),
                Some("(select (?p :o/a ?v))"),
            ),
            (
                format!("(induce {{:when #{{{body}}} :assert #{{(?p :o/i ?r)}}}})"),
                Some("(select (?p :o/i ?v))"),
            ),
            (
                format!("(rule (deduce (?p :o/c {{:x ?r}})) {body})"),
                Some("(select (?p :o/c ?v))"),
            ),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&setup_big).await?;
            let match_of = |rows: &[String]| -> BTreeSet<String> {
                ["x:1", "x:2"]
                    .into_iter()
                    .filter(|of| {
                        rows.iter()
                            .any(|row| row[1..].starts_with(&format!("{of} ")))
                    })
                    .map(str::to_string)
                    .collect()
            };
            if form.starts_with("(induce") {
                notebook.submit(&form).await?;
                notebook.submit(&seed_rows).await?;
                let (rows, _) = notebook.submit(ask.unwrap()).await?;
                assert_eq!(
                    match_of(&rows),
                    want,
                    "big op={op_type} other={other_type} tied={tied} form={form}"
                );
            } else {
                notebook.submit(&seed_rows).await?;
                let (mut rows, _) = notebook.submit(&form).await?;
                if let Some(ask) = ask {
                    (rows, _) = notebook.submit(ask).await?;
                }
                assert_eq!(
                    match_of(&rows),
                    want,
                    "big op={op_type} other={other_type} tied={tied} form={form}"
                );
            }
        }
    }

    Ok(())
}
