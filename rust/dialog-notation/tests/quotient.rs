//! A quotient is a float whatever it divides (the maintainer, 2026-12-15:
//! "it probably should be inferred as float even if it's / 2"): `3 / 2`
//! is `1.5`, a quotient flowing into a natural or an integer field is
//! `Error::Mistyped` at the check, integer division is `math-floor` of
//! the quotient, a quotient concluded into a `float` field is kept as it
//! is, and a division by an integer zero still answers
//! nothing (#1042).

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
(concept :src/i :the xyz.src/i :as integer)
(concept :src/f :the xyz.src/f :as float)
(concept :src/any :the xyz.src/any :as any)
(concept :src/t :the xyz.src/t :as text)
(concept :src/e :the xyz.src/e :as entity)
(concept :src/m :the xyz.src/m :as natural)
(concept :dst/fs :the xyz.dst/fs :as float)
(concept :dst/n :the xyz.dst/n :as natural)
(concept :dst/i :the xyz.dst/i :as integer)
(concept :dst/f :the xyz.dst/f :as float)
(concept :dst/f2 :the xyz.dst/f2 :as float)
(concept :dst/any :the xyz.dst/any :as any)"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let landed = check(&analyzer, CLAIMS);
    assert!(landed.refusals().next().is_none());
    analyzer.applied(&landed);
    check(&analyzer, document)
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

/// A quotient of naturals, of integers and of floats is the float
/// quotient, written as a formula by name, in a `deduce` and an inductive
/// rule, into a `float` and an `any` field. One of a natural by an integer
/// is one of integers (#1079). One of a natural by a float, and of a read of
/// `any`, is a mix of number types,
/// refused at the check (the maintainer, 2026-12-16, "Approve narrowing").
#[dialog_common::test]
async fn it_divides_as_floats_whatever_the_operands() -> Result<()> {
    for premises in [
        "(?p :src/n ?x) (?p :src/f ?y) ({:of ?x :by ?y} math-quotient ?r)",
        "(?p :src/any ?x) ({:of ?x :by 2} math-quotient ?r)",
        "(?p :src/any ?x) ({:of ?x :by 2.0} math-quotient ?r)",
    ] {
        for rule in [
            format!("(rule (deduce (?p :dst/f ?r)) {premises})"),
            format!(
                "(induce {{:when   #{{{premises}}}
                              :assert #{{(?p :dst/any ?r)}}}})"
            ),
        ] {
            let refused = refusals(&rule);
            assert!(
                matches!(refused.as_slice(), [Error::Unsupported(_)]),
                "{rule}: {refused:?}"
            );
        }
    }
    let data = "(assert (e:1 :src/n 3)) (assert (e:1 :src/i -3)) (assert (e:1 :src/f 2.0)) \
                (assert (e:1 :src/any 3))";
    for (premises, quotient) in [
        ("(?p :src/n ?x) ({:of ?x :by 2} math-quotient ?r)", "1.5"),
        ("(?p :src/i ?x) ({:of ?x :by 2} math-quotient ?r)", "-1.5"),
        ("(?p :src/f ?x) ({:of ?x :by 4} math-quotient ?r)", "0.5"),
        ("(?p :src/n ?x) ({:of 3 :by 2} math-quotient ?r)", "1.5"),
        ("(?p :src/n ?x) ({:of ?x :by 2.5} math-quotient ?r)", "1.2"),
        (
            "(?p :src/n ?x) (?p :src/i ?y) ({:of ?x :by ?y} math-quotient ?q) \
             ({:of ?q :by 2} math-quotient ?r)",
            "-0.5",
        ),
    ] {
        for (rule, read) in [
            (
                format!("(rule (deduce (?p :dst/f ?r)) {premises})"),
                "(select (?p :dst/f ?v))",
            ),
            (
                format!(
                    "(induce {{:when   #{{{premises}}}
                                  :assert #{{(?p :dst/any ?r)}}}})"
                ),
                "(select (?p :dst/any ?v))",
            ),
        ] {
            let mut notebook = notebook(&[&rule, data]).await?;
            let (rows, _) = notebook.submit(read).await?;
            assert!(
                matches!(rows.as_slice(), [row] if row.ends_with(&format!(" {quotient})"))),
                "{rule}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// A quotient flowing into a natural or an integer field is refused at
/// the check, `Error::Mistyped` naming the field's type and `float`, and
/// nothing is written: the document is refused whole.
#[dialog_common::test]
async fn it_refuses_a_quotient_into_a_natural_or_an_integer_field() -> Result<()> {
    for (rule, declared, read) in [
        (
            "(rule (deduce (?p :dst/n ?r)) (?p :src/n ?x) ({:of ?x :by 2} math-quotient ?r))",
            "natural",
            "(select (?p :dst/n ?v))",
        ),
        (
            "(induce {:when   #{(?p :src/i ?x)
                                ({:of ?x :by 2} math-quotient ?r)}
                      :assert #{(?p :dst/i ?r)}})",
            "integer",
            "(select (?p :dst/i ?v))",
        ),
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == "?r" && mistyped.declared == declared
                    && mistyped.bound == "float"),
            "{rule}: {refused:?}"
        );
        let mut notebook = notebook(&["(assert (e:1 :src/n 4)) (assert (e:1 :src/i 4))"]).await?;
        let submitted = notebook.submit(rule).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Mistyped(_)))
            ),
            "{rule}: {submitted:?}"
        );
        let (rows, _) = notebook.submit(read).await?;
        assert!(rows.is_empty(), "{rule} wrote {rows:?}");
    }
    Ok(())
}

/// Integer division is the floor of the quotient, which is an integer:
/// `math-floor` of `7 / 2` concluded into an integer field is `3`, and
/// of `-7 / 2` is `-4`.
#[dialog_common::test]
async fn it_divides_whole_numbers_by_the_floor_of_the_quotient() -> Result<()> {
    let rule = "(rule (deduce (?p :dst/i ?r)) (?p :src/i ?x) ({:of ?x :by 2} math-quotient ?q) \
                (?q math-floor ?r))";
    assert!(refusals(rule).is_empty(), "{:?}", refusals(rule));
    for (value, floor) in [(7, 3), (-7, -4)] {
        let mut notebook = notebook(&[rule, &format!("(assert (e:1 :src/i {value}))")]).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/i ?v))").await?;
        assert_eq!(rows, [format!("(e:1 :dst/i {floor})")], "{value}");
    }
    Ok(())
}

/// A quotient concluded into a `float` field is kept as the engine makes
/// it, `1 / 3` as `0.3333333333333333`, which a pattern of it finds and one
/// of the number next to it does not.
#[dialog_common::test]
async fn it_keeps_a_quotient_concluded_into_a_float_field() -> Result<()> {
    let mut notebook = notebook(&[
        "(concept :wide/f :the xyz.dst/f2 :as float)",
        "(rule (deduce (?p :dst/f2 ?r)) (?p :src/n ?x) ({:of ?x :by 3} math-quotient ?r))",
        "(assert (e:1 :src/n 1))",
    ])
    .await?;
    for read in ["(select (?p :dst/f2 ?v))", "(select (?p :wide/f ?v))"] {
        let (rows, _) = notebook.submit(read).await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(" 0.3333333333333333)")),
            "{read}: {rows:?}"
        );
    }
    for (number, found) in [("0.3333333333333333", 1), ("0.33333333333333337", 0)] {
        let (rows, _) = notebook
            .submit(&format!("(select (?p :dst/f2 {number}))"))
            .await?;
        assert_eq!(rows.len(), found, "{number}: {rows:?}");
    }
    Ok(())
}

/// A division by a whole zero answers nothing, as it did when a
/// quotient of naturals divided naturals (#1042), and a division by a
/// float zero is the float it was: the other rows answer. The zero is a
/// natural's, and an integer's.
#[dialog_common::test]
async fn it_answers_nothing_of_a_division_by_an_integer_zero() -> Result<()> {
    for by in ["n", "i"] {
        let rule = format!(
            "(rule (deduce (?p :dst/any ?r)) (?p :src/n ?x) (?p :src/e ?d) (?d :src/{by} ?y) \
             ({{:of ?x :by ?y}} math-quotient ?r))"
        );
        let zero =
            format!("(assert (e:1 :src/n 3)) (assert (e:1 :src/e d:1)) (assert (d:1 :src/{by} 0))");
        let two =
            format!("(assert (e:2 :src/n 3)) (assert (e:2 :src/e d:2)) (assert (d:2 :src/{by} 2))");
        let mut notebook = notebook(&[&rule, &zero, &two]).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
        assert_eq!(rows, ["(e:2 :dst/any 1.5)"], "{by}");
    }
    Ok(())
}

/// A quotient divides numbers: an operand read as a type that holds no
/// number, text or an entity, or read as a layer's name, `:in ?l`, is
/// `Error::Mistyped` at the check, naming the operand, `float` and what
/// it is read as, and nothing is installed. So no layer's name reaches a
/// quotient, and what a quotient makes is a float, which names no layer:
/// no notation rule passes a layer's name through `math-quotient`, and
/// `dialog_repository`'s reading of where a rule names a layer, which
/// ties no formula's number to its input, sees every one there is.
#[dialog_common::test]
async fn it_refuses_a_quotient_of_a_layer_or_of_what_is_no_number() -> Result<()> {
    for (rule, variable, bound) in [
        (
            "(rule (deduce (?p :dst/fs* ?r)) (?p :src/m* ?x :in ?l) ({:of ?l :by 2} math-quotient ?r))",
            "?l",
            "entity",
        ),
        (
            "(rule (deduce (?p :dst/fs* ?r)) (?p :src/m* ?x :in ?l) ({:of 2 :by ?l} math-quotient ?r))",
            "?l",
            "entity",
        ),
        (
            "(rule (deduce (?p :dst/f ?r)) (?p :src/t ?t) ({:of ?t :by 2} math-quotient ?r))",
            "?t",
            "text",
        ),
        (
            "(rule (deduce (?p :dst/f ?r)) (?p :src/e ?e) ({:of 2 :by ?e} math-quotient ?r))",
            "?e",
            "entity",
        ),
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == variable && mistyped.declared == "float"
                    && mistyped.bound == bound),
            "{rule}: {refused:?}"
        );
        let mut notebook = notebook(&[
            "(assert (e:1 :src/m* 4)) (assert (e:1 :src/t \"a\")) (assert (e:1 :src/e e:2))",
        ])
        .await?;
        let submitted = notebook.submit(rule).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Mistyped(_)))
            ),
            "{rule}: {submitted:?}"
        );
        for read in ["(select (?p :dst/fs* ?v))", "(select (?p :dst/f ?v))"] {
            let (rows, _) = notebook.submit(read).await?;
            assert!(rows.is_empty(), "{rule} wrote {rows:?}");
        }
    }
    Ok(())
}

/// The least and the greatest whole number of each sign about the last a
/// float holds all of, 2^53, and the ends of 64 bits.
const WHOLE: [i128; 13] = [
    7,
    -7,
    9_007_199_254_740_991,
    9_007_199_254_740_992,
    9_007_199_254_740_993,
    -9_007_199_254_740_991,
    -9_007_199_254_740_992,
    -9_007_199_254_740_993,
    9_223_372_036_854_775_807,
    -9_223_372_036_854_775_807,
    9_223_372_036_854_775_808,
    -9_223_372_036_854_775_808,
    18_446_744_073_709_551_615,
];

/// A whole number that no float holds exactly divides, and is divided, as the
/// float nearest it (#2154): the quotient has a result, whichever way the
/// rule is written. It had none, and its row was gone.
#[dialog_common::test]
async fn it_divides_a_whole_number_no_float_holds_as_the_nearest() -> Result<()> {
    for number in WHOLE {
        let field = if number < 0 { ":src/i" } else { ":src/n" };
        let near = number as f64;
        for (formula, quotient) in [
            ("{:of ?x :by 1}", near),
            ("{:of ?x :by 2}", near / 2.0),
            ("{:of 1 :by ?x}", 1.0 / near),
            ("{:of ?x :by ?x}", 1.0),
            (&format!("{{:of {number} :by 1}}"), near),
        ] {
            let premises = format!("(?p {field} ?x) ({formula} math-quotient ?r)");
            for rule in [
                format!("(rule (deduce (?p :dst/f ?r)) {premises})"),
                format!("(deduce {{:when #{{{premises}}} :assert #{{(?p :dst/f ?r)}}}})"),
            ] {
                let fact = format!("(assert (e:1 {field} {number}))");
                let mut notebook = notebook(&[&rule, &fact]).await?;
                let (rows, _) = notebook.submit("(select (?p :dst/f ?v))").await?;
                let answered: Vec<f64> = rows
                    .iter()
                    .filter_map(|row| {
                        row.trim_end_matches(')')
                            .split(' ')
                            .next_back()?
                            .parse()
                            .ok()
                    })
                    .collect();
                assert_eq!(answered, [quotient], "{rule} over {number}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// Under `unless` a quotient leaves out the rows it holds of and no other
/// (#2154): a rule and the one with the opposite premise part the numbers.
#[dialog_common::test]
async fn it_keeps_under_unless_what_a_quotient_does_not_hold_of() -> Result<()> {
    for field in [":src/n", ":src/i"] {
        let numbers: Vec<i128> = WHOLE
            .into_iter()
            .filter(|number| match field {
                ":src/i" => i64::try_from(*number).is_ok(),
                _ => *number >= 0,
            })
            .collect();
        let facts: String = numbers
            .iter()
            .map(|number| {
                format!(
                    "(assert (e:{} {field} {number}))",
                    number.unsigned_abs() as i128 + i128::from(*number < 0) * (1 << 100)
                )
            })
            .collect();
        for quotient in [
            "({:of ?x :by 1} math-quotient 7)",
            "({:of ?x :by 1} math-quotient 9007199254740992.0)",
            "({:of ?x :by 1} math-quotient 5.5)",
            "({:of 1 :by ?x} math-quotient 5)",
            "({:of ?x :by ?x} math-quotient 1)",
        ] {
            let found = format!(
                "(deduce {{:when #{{(?p {field} ?x) {quotient}}} :assert #{{(?p :dst/any ?x)}}}})"
            );
            let kept = format!(
                "(deduce {{:when #{{(?p {field} ?x) (unless {quotient})}} :assert #{{(?p :dst/any ?x)}}}})"
            );
            let mut rows = Vec::new();
            for rule in [&found, &kept] {
                let mut notebook = notebook(&[rule, &facts]).await?;
                rows.extend(notebook.submit("(select (?p :dst/any ?v))").await?.0);
            }
            rows.sort();
            let every = {
                let mut notebook = notebook(&[&facts]).await?;
                let read = format!("(select (?p {field} ?v))");
                let mut every = notebook.submit(&read).await?.0;
                for row in &mut every {
                    *row = row.replace(field, ":dst/any");
                }
                every.sort();
                every
            };
            assert_eq!(rows, every, "{field} {quotient}");
        }
    }
    Ok(())
}

/// The nearest float is what the quotient takes in, and nothing else (#1120):
/// a variable that is its operand and is also joined, compared, tied or read under
/// `unless` is the whole number itself there, in every order of the premises.
#[dialog_common::test]
async fn it_joins_the_operand_of_a_quotient_as_the_number_it_is() -> Result<()> {
    let facts = "(assert (e:1 :src/n 9007199254740993)) (assert (e:1 :src/f 9007199254740992.0)) \
                 (assert (e:2 :src/n 9007199254740992)) (assert (e:2 :src/f 9007199254740992.0)) \
                 (assert (e:1 :src/any 9007199254740992.0)) \
                 (assert (e:2 :src/any 9007199254740992.0)) \
                 (assert (e:1 :src/m* 9007199254740992)) (assert (e:2 :src/m* 9007199254740992))";
    for (beside, subjects) in [
        ("(?p :src/f ?y) (?x >= ?y) (?x <= ?y)", &["e:2"][..]),
        ("(?p :src/f ?y) (?x > ?y)", &["e:1"]),
        ("(?p :src/f ?y) (unless (?x > ?y))", &["e:2"]),
        ("(?x > 9007199254740992.0)", &["e:1"]),
        ("(unless (?p :src/any ?x))", &["e:1"]),
        ("(?p :src/m* ?x)", &["e:2"]),
        ("(?x = 9007199254740993)", &["e:1"]),
        ("(?x = 9007199254740992)", &["e:2"]),
        ("(?p :src/f ?y) (unless (?x = ?y))", &["e:1"]),
        ("(unless (?p :src/m* ?x))", &["e:1"]),
        ("(unless (?x = 9007199254740992))", &["e:1"]),
        ("(unless (?x = 9007199254740993))", &["e:2"]),
        ("(?x > 9007199254740992)", &["e:1"]),
    ] {
        let read = "(?p :src/n ?x)";
        let quotient = "({:of ?x :by 1} math-quotient ?r)";
        for premises in [
            [read, quotient, beside],
            [beside, quotient, read],
            [quotient, beside, read],
        ] {
            let premises = premises.join(" ");
            let rule = format!("(deduce {{:when #{{{premises}}} :assert #{{(?p :dst/f ?r)}}}})");
            let mut notebook = notebook(&[&rule, facts]).await?;
            let (mut rows, _) = notebook.submit("(select (?p :dst/f ?v))").await?;
            rows.sort();
            let found: Vec<&str> = rows
                .iter()
                .filter_map(|row| row.trim_start_matches('(').split(' ').next())
                .collect();
            assert_eq!(found, subjects, "{premises}: {rows:?}");
        }
    }
    Ok(())
}
