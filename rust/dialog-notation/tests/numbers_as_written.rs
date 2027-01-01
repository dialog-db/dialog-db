//! A number is kept as it is written, with every digit, in a claim, a rule
//! and a premise, and is one number with the same one read through any type
//! or made by a formula (#2161, #2177).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_repository::helpers::arrive;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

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
                let rows = after(&[&facts], &asking(&body)).await?;
                assert!(
                    matches!(rows.as_slice(), [row] if row[1..].starts_with("x:1 ")),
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
        let rows = after(&[facts], &asking(&body)).await?;
        assert!(
            matches!(rows.as_slice(), [row] if row[1..].starts_with(&format!("{found} "))),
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
                let (rows, _) = notebook.submit(&asking(&body)).await?;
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

/// Whole numbers about and past 2^53, 2^64 and 2^128.
const BIG: [&str; 7] = [
    "9007199254740993",
    "18446744073709551615",
    "18446744073709551616",
    "18446744073709551617",
    "18446744073709551617.0",
    "340282366920938463463374607431768211456",
    "-170141183460469231731687303715884105729",
];

/// Arithmetic that makes a number written out, under `unless`, leaves the
/// rows the same premise takes, in a select, in a rule and in a map, whatever
/// the size of the number.
#[dialog_common::test]
async fn it_parts_the_rows_under_unless() -> Result<()> {
    let mut wrong = Vec::new();
    for number in BIG.into_iter().chain(["0.12345678901234567890"]) {
        // A fraction, 2^128 and -2^127 - 1 are no natural and no integer.
        let past = ["0.", "34", "-"]
            .iter()
            .any(|start| number.starts_with(start));
        for read in match past {
            true => &["s/f"][..],
            false => &["s/f", "s/n", "s/i"][..],
        } {
            let facts = format!(
                "(concept :s/i :the xyz.s/v :as integer)
                 (assert (x:1 :s/v 5)) (assert (x:2 :s/v {number}))"
            );
            for formula in [
                "({:of ?x :with 0} math-sum N)",
                "({:of ?x :subtract 0} math-difference N)",
                "({:of ?x :times 1} math-product N)",
                "({:of ?x :by 1} math-quotient N)",
                "({:of ?x :with 0} math-sum ?y)",
                "({:of ?x :by 1} math-quotient ?y)",
            ] {
                let formula = formula.replace('N', number);
                let read = match formula.contains("?y") {
                    true => format!("(?p :{read} ?x) (?y = {number})"),
                    false => format!("(?p :{read} ?x)"),
                };
                for body in [
                    format!("{read} {formula}"),
                    format!("{read} (unless {formula})"),
                ] {
                    let left = match body.contains("unless") {
                        true => "x:1",
                        false => "x:2",
                    };
                    for (form, rule) in [
                        ("select", None),
                        ("rule", Some(format!("(rule (deduce (?p :o/v 1)) {body})"))),
                        (
                            "map",
                            Some(format!(
                                "(deduce {{:when #{{{body}}} :assert #{{(?p :o/v 1)}}}})"
                            )),
                        ),
                    ] {
                        let (steps, ask) = match &rule {
                            None => (vec![facts.as_str()], asking(&body)),
                            Some(rule) => (
                                vec![facts.as_str(), rule.as_str()],
                                "(select (?p :o/v ?v))".to_string(),
                            ),
                        };
                        let rows = after(&steps, &ask).await.map_err(|error| error.to_string());
                        let right = matches!(&rows, Ok(rows)
                            if matches!(rows.as_slice(), [row] if row[1..].starts_with(&format!("{left} "))));
                        if !right {
                            wrong.push(format!("{form}: {body}: {rows:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A whole number of any size stands in a list, a tuple's run, a record and a
/// set in a rule, read and concluded, as it does in a select and a fact.
#[dialog_common::test]
async fn it_takes_a_big_number_inside_a_value_in_a_rule() -> Result<()> {
    let mut wrong = Vec::new();
    for number in BIG {
        for held in [
            "[N]",
            "[1 ?w N]",
            "{:m N}",
            "{:m [N ?w]}",
            "#{N}",
            "[[N 1] 2]",
        ] {
            let held = held.replace('N', number);
            let stored = held.replace("?w", "7");
            let facts = format!("(assert (x:1 :s/v {stored})) (assert (x:2 :s/v 7))");
            let tied = format!("(?p :s/v ?k) (?k = {stored})");
            for (premise, concluded) in [
                (format!("(?p :s/v {held})"), "1".to_string()),
                (tied, "1".to_string()),
                ("(?p :s/v ?w) (?w = 7)".to_string(), held.clone()),
                (
                    format!("(?p :s/v ?k) (unless (?k = {stored}))"),
                    "1".to_string(),
                ),
            ] {
                let found = match concluded == "1" && !premise.contains("unless") {
                    true => "x:1",
                    false => "x:2",
                };
                let expected = match concluded == "1" {
                    true => format!("({found} :o/v 1)"),
                    false => format!("({found} :o/v {stored})"),
                };
                for rule in [
                    format!("(rule (deduce (?p :o/v {concluded})) {premise})"),
                    format!("(deduce {{:when #{{{premise}}} :assert #{{(?p :o/v {concluded})}}}})"),
                ] {
                    let rows = after(&[&facts, &rule], "(select (?p :o/v ?v))")
                        .await
                        .map_err(|error| error.to_string());
                    let same = matches!(&rows, Ok(rows) if matches!(rows.as_slice(), [row]
                        if row.replace(".0", "") == expected.replace(".0", "")));
                    if !same {
                        wrong.push(format!("{rule}: {rows:?}, not {expected}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A whole number past 2^53 stands as each operand and each result of
/// arithmetic over a float, and the same premise under `unless` leaves out
/// just the rows it holds of. Beside a float, and in a quotient, it is the
/// float nearest it. A sum, a difference and a product of written numbers
/// alone are of whole numbers and exact, so they make no float but one that
/// prints as they do; past 128 bits they are of floats too.
/// Past 64 bits a rule holds the number by its digits, which changes nothing,
/// and a variable tied to the number asks what the number written there asks.
#[dialog_common::test]
async fn it_computes_with_a_big_number_over_a_float() -> Result<()> {
    // Each with whether what it makes is made of written numbers alone.
    const PREMISES: [(&str, bool); 13] = [
        ("({:of N :by 1} math-quotient ?x)", false),
        ("({:of N :by ?x} math-quotient 1)", false),
        ("({:of ?x :by 1} math-quotient N)", false),
        ("({:of N :with 0} math-sum ?x)", true),
        ("({:of 0 :with N} math-sum ?x)", true),
        ("({:of ?x :with 0} math-sum N)", false),
        ("({:of N :subtract 0} math-difference ?x)", true),
        ("({:of ?x :subtract 0} math-difference N)", false),
        ("({:of ?x :subtract N} math-difference 0)", false),
        ("({:of N :times 1} math-product ?x)", true),
        ("({:of ?x :times 1} math-product N)", false),
        ("({:of N :by ?x} math-modulo 0)", false),
        ("({:of ?x :by N} math-modulo 0)", false),
    ];
    let mut wrong = Vec::new();
    // Each with the float nearest it, and whether what is made of it alone is
    // that float.
    for (number, near, same) in [
        ("9007199254740993", "9007199254740992.0", false),
        ("18446744073709551615", "18446744073709552000.0", false),
        ("18446744073709551616", "18446744073709552000.0", false),
        ("18446744073709551617", "18446744073709552000.0", false),
        ("-18446744073709551616", "-18446744073709552000.0", false),
        (
            "1000000000000000000000000000000",
            "1000000000000000000000000000000.0",
            true,
        ),
        (
            "170141183460469231731687303715884105729",
            "170141183460469230000000000000000000000.0",
            false,
        ),
        (
            "340282366920938463463374607431768211455",
            "340282366920938460000000000000000000000.0",
            false,
        ),
        (
            "340282366920938463463374607431768211456",
            "340282366920938460000000000000000000000.0",
            true,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!(
                "(assert (x:1 :s/v {number})) (assert (x:2 :s/v {near})) (assert (x:3 :s/v 7))"
            ))
            .await?;
        for (at, (premise, alone)) in PREMISES.iter().enumerate() {
            let tied = premise.replace('N', "?k");
            let premise = premise.replace('N', number);
            let (holds, rest) = match *alone && !same {
                true => (vec![], vec!["x:1", "x:2", "x:3"]),
                false => (vec!["x:1", "x:2"], vec!["x:3"]),
            };
            for (way, body, found) in [
                (0, format!("(?p :s/f ?x) {premise}"), holds.clone()),
                (1, format!("(?p :s/f ?x) (unless {premise})"), rest.clone()),
                (2, format!("(?p :s/f ?x) (?k = {number}) {tied}"), holds),
                (
                    3,
                    format!("(?p :s/f ?x) (?k = {number}) (unless {tied})"),
                    rest,
                ),
            ] {
                let made = format!("o{at}{way}/v");
                let map = format!("m{at}{way}/v");
                let mut answers = Vec::new();
                for (step, ask) in [
                    (None, asking(&body)),
                    (
                        Some(format!(
                            "(concept :{made} :the xyz.{made} :as any) \
                             (rule (deduce (?p :{made} 1)) {body})"
                        )),
                        format!("(select (?p :{made} ?v))"),
                    ),
                    (
                        Some(format!(
                            "(concept :{map} :the xyz.{map} :as any) \
                             (deduce {{:when #{{{body}}} :assert #{{(?p :{map} 1)}}}})"
                        )),
                        format!("(select (?p :{map} ?v))"),
                    ),
                ] {
                    if let Some(step) = step
                        && let Err(error) = notebook.submit(&step).await
                    {
                        answers.push(Err(error.to_string()));
                        continue;
                    }
                    answers.push(match notebook.submit(&ask).await {
                        Ok((mut rows, _)) => {
                            rows.sort();
                            Ok(rows)
                        }
                        Err(error) => Err(error.to_string()),
                    });
                }
                for answer in answers {
                    let right = matches!(&answer, Ok(rows) if rows.len() == found.len()
                        && rows.iter().zip(&found)
                            .all(|(row, found)| row[1..].starts_with(&format!("{found} "))));
                    if !right {
                        wrong.push(format!("{body}: {answer:?}, not {found:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A number tied to a variable that arithmetic is computed of is the number
/// written there, `1.0` beside a natural too: each row is taken by a premise
/// or by the same premise under `unless`, never by both and never by neither
/// (#2169).
#[dialog_common::test]
async fn it_parts_the_rows_of_a_tied_operand_past_2_to_the_53() -> Result<()> {
    const FIRST: u64 = 9007199254740990;
    let facts: Vec<String> = (0..8)
        .map(|at| format!("(assert (x:{at} :s/n {}))", FIRST + at))
        .collect();
    let mut wrong = Vec::new();
    // Each with the row it holds of.
    for (tie, formula, found) in [
        (
            "1.0",
            "({:of ?n :with ?r} math-sum 9007199254740993)",
            "x:2",
        ),
        (
            "1.0",
            "({:of ?n :subtract ?r} math-difference 9007199254740991)",
            "x:2",
        ),
        (
            "1.0",
            "({:of ?n :times ?r} math-product 9007199254740993)",
            "x:3",
        ),
        (
            "9007199254740993.0",
            "({:of ?r :with 1} math-sum ?n)",
            "x:4",
        ),
        (
            "9007199254740993.0",
            "({:of ?r :subtract 1} math-difference ?n)",
            "x:2",
        ),
        (
            "9007199254740993.0",
            "({:of ?r :times 1} math-product ?n)",
            "x:3",
        ),
    ] {
        for number in [tie, tie.trim_end_matches(".0")] {
            for premise in [formula.to_string(), format!("(unless {formula})")] {
                for body in [
                    format!("(?p :s/n ?n) (?r = {number}) {premise}"),
                    format!("(?r = {number}) (?p :s/n ?n) {premise}"),
                ] {
                    for rule in [
                        format!("(rule (deduce (?p :o/v 1)) {body})"),
                        format!("(deduce {{:when #{{{body}}} :assert #{{(?p :o/v 1)}}}})"),
                    ] {
                        let rows =
                            after(&[&facts.join("\n"), &rule], "(select (?p :o/v ?v))").await?;
                        let right = match premise.contains("unless") {
                            false => rows == [format!("({found} :o/v 1)")],
                            true => {
                                rows.len() == 7
                                    && !rows
                                        .iter()
                                        .any(|row| row[1..].starts_with(&format!("{found} ")))
                            }
                        };
                        if !right {
                            wrong.push(format!("{rule}: {rows:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
