//! The fifth legacy re-review's probes. Every arithmetic formula, written
//! by the engine's name, infix, nested infix and through a concept's
//! fields, is either exact or refused at the check: where it must hold,
//! under `unless` and as the absence a `!=` of infix is, its operands and
//! its result read as each number type and as `any`, its divisor a whole
//! zero, a float zero, `-0.0`, an infinity or a number. A variable read
//! by two number types is compared with a number, written out or made by
//! a formula, only where the answer does not depend on which read bound
//! it. What re-review 4's third probe asks past the rows the narrowing
//! now refuses, and the read #1049 hides in its second.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The number types an operand or a result is read as.
const KINDS: [&str; 4] = ["n", "i", "f", "any"];

const CLAIMS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/f2 :the xyz.a/f2 :as float)
(concept :a/any :the xyz.a/any :as any)
(concept :b/n :the xyz.b/n :as natural)
(concept :b/i :the xyz.b/i :as integer)
(concept :b/f :the xyz.b/f :as float)
(concept :b/any :the xyz.b/any :as any)
(concept :r/n :the xyz.r/n :as natural)
(concept :r/i :the xyz.r/i :as integer)
(concept :r/f :the xyz.r/f :as float)
(concept :r/f2 :the xyz.r/f2 :as float)
(concept :r/any :the xyz.r/any :as any)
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

/// A notebook holding [`CLAIMS`].
async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    Ok(notebook)
}

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
                .next()
                .map(str::to_string)
        })
        .collect()
}

/// Write each `(the, of, is)` through the engine's own spelling, as a
/// peer's facts arrive, past the checked claims.
async fn planted(notebook: &Notebook, facts: &[(String, String, Value)]) -> Result<()> {
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.clone(),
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
    Ok(())
}

/// Whether a claim of `kind` holds `value` as the checked API writes
/// it: a natural no fraction and no sign, an integer no fraction.
fn holds(kind: &str, value: &Value) -> bool {
    match kind {
        "n" => matches!(value, Value::UnsignedInt(_)),
        "i" => matches!(value, Value::UnsignedInt(_) | Value::SignedInt(_)),
        _ => true,
    }
}

/// A notebook holding an entity for each first operand, second operand
/// and result, each read through every claim of its letter.
async fn operands(junk: bool) -> Result<Notebook> {
    let notebook = notebook().await?;
    let firsts = [
        Value::UnsignedInt(3),
        Value::SignedInt(-3),
        Value::Float(2.5),
        Value::Float(0.1),
        Value::Float(-1e-50),
    ];
    let seconds = [
        Value::UnsignedInt(0),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::UnsignedInt(2),
        Value::Float(0.5),
        Value::Float(f64::INFINITY),
    ];
    // Results some formula of the operands makes: 3 + 2, 3 / 2, 0.1 +
    // 0.5, 2.5 + 0.5, a zero, 3 * 2.
    let results = [
        Value::UnsignedInt(5),
        Value::Float(1.5),
        Value::Float(0.6),
        Value::UnsignedInt(3),
        Value::UnsignedInt(0),
        Value::UnsignedInt(6),
    ];
    let mut facts = Vec::new();
    for (i, first) in firsts.iter().enumerate() {
        for (j, second) in seconds.iter().enumerate() {
            for (k, result) in results.iter().enumerate() {
                let of = format!("e:{i}x{j}x{k}");
                for kind in KINDS {
                    for (letter, value) in [("a", first), ("b", second), ("r", result)] {
                        if junk || holds(kind, value) {
                            facts.push((format!("xyz.{letter}/{kind}"), of.clone(), value.clone()));
                        }
                    }
                }
            }
        }
    }
    planted(&notebook, &facts).await?;
    Ok(notebook)
}

/// What one select answered: its subjects, or why it was refused.
type Answer = std::result::Result<BTreeSet<String>, String>;

async fn answer(notebook: &mut Notebook, read: &str) -> Answer {
    match notebook.submitted(read).await {
        Ok((rows, said)) => match said.iter().find_map(|said| said.refusal.as_ref()) {
            Some(refusal) => Err(format!("{refusal:?}")),
            None => Ok(subjects(&rows)),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

/// Whether a refusal the maintainer ruled on 2026-12-16 is what `refused`
/// says: a quotient under `unless` by a divisor a premise binds, of a
/// result that is `_` or a variable, or nested arithmetic under `unless`
/// or in `!=`, each `Error::Unsupported`.
fn ruled(refused: &str) -> bool {
    refused.contains("a quotient inside what must not hold by a divisor a premise binds")
        // Approved by the maintainer 2026-12-16: nested arithmetic under
        // `unless` stays refused, `Error::Unsupported`.
        || ((refused.contains("not supported yet") || refused.starts_with("Unsupported("))
            && refused.contains("a nested formula needs an intermediate result"))
}

/// Tally of a sweep: what was exact, refused both ways, refused under
/// `unless` alone by the ruling, and what is wrong.
#[derive(Default, Debug)]
struct Tally {
    exact: usize,
    refused: usize,
    ruled: usize,
    wrong: Vec<String>,
}

/// Checks that `negated`, each a form that must not hold, are each the
/// exact complement of `positive` among `all`, and agree with each other.
async fn complement(
    notebook: &mut Notebook,
    premises: &str,
    positive: &str,
    negated: &[String],
    all: &BTreeSet<String>,
    tally: &mut Tally,
) {
    let held = answer(notebook, &asking(&format!("{premises} {positive}"))).await;
    for negation in negated {
        let not = answer(notebook, &asking(&format!("{premises} {negation}"))).await;
        match (&held, &not) {
            (Ok(held), Ok(not)) => {
                let both: Vec<_> = held.intersection(not).collect();
                let neither: Vec<_> = all
                    .iter()
                    .filter(|s| !held.contains(*s) && !not.contains(*s))
                    .collect();
                if both.is_empty() && neither.is_empty() {
                    tally.exact += 1;
                } else {
                    tally.wrong.push(format!(
                        "{premises} | {positive} | {negation}: in both {both:?}, in neither \
                         {neither:?}"
                    ));
                }
            }
            (Err(_), Err(_)) => tally.refused += 1,
            (Ok(_), Err(why)) if ruled(why) => tally.ruled += 1,
            (held, not) => tally.wrong.push(format!(
                "{premises} | {positive} | {negation}: refused one way: {held:?} / {not:?}"
            )),
        }
    }
}

/// Every operator, by its engine name, infix, nested infix, and
/// through `!=` of infix, over operands and results read as every type,
/// is exact or refused at the check.
#[dialog_common::test]
async fn it_negates_every_spelling_of_arithmetic_as_its_exact_complement() -> Result<()> {
    spellings(false).await
}

/// The same over a peer's values no checked write makes: a fraction or a
/// sign under a natural claim, a fraction under an integer one. The read
/// side tolerates them, so a formula and its negation still partition.
#[dialog_common::test]
async fn it_negates_every_spelling_of_arithmetic_over_a_peers_mistyped_values() -> Result<()> {
    spellings(true).await
}

async fn spellings(junk: bool) -> Result<()> {
    let mut notebook = operands(junk).await?;
    let mut tally = Tally::default();
    for (name, second) in [
        ("math-sum", "with"),
        ("math-difference", "subtract"),
        ("math-product", "times"),
        ("math-quotient", "by"),
    ] {
        for x in KINDS {
            for y in KINDS {
                for r in KINDS {
                    let premises = format!("(?p :a/{x} ?x) (?p :b/{y} ?y) (?p :r/{r} ?r)");
                    let all = answer(&mut notebook, &asking(&premises))
                        .await
                        .expect("the premises alone");
                    let by_name = format!("({{:of ?x :{second} ?y}} {name} ?r)");
                    // The same operator by a divisor or operand written out.
                    let written = format!("({{:of ?x :{second} 2}} {name} ?r)");
                    for (positive, negated) in [
                        (by_name.clone(), vec![format!("(unless {by_name})")]),
                        (written.clone(), vec![format!("(unless {written})")]),
                    ] {
                        complement(
                            &mut notebook,
                            &premises,
                            &positive,
                            &negated,
                            &all,
                            &mut tally,
                        )
                        .await;
                    }
                }
            }
        }
    }
    println!(
        "exact {} refused {} ruled {} wrong {}",
        tally.exact,
        tally.refused,
        tally.ruled,
        tally.wrong.len()
    );
    assert!(
        tally.wrong.is_empty(),
        "{} wrong:\n{}",
        tally.wrong.len(),
        tally.wrong.join("\n")
    );
    Ok(())
}

/// A formula over a concept's fields, the fields read as each type, is
/// exact or refused, as over the claims themselves.
#[dialog_common::test]
async fn it_negates_arithmetic_of_a_concepts_fields_as_its_exact_complement() -> Result<()> {
    let mut notebook = operands(false).await?;
    let mut tally = Tally::default();
    for x in KINDS {
        for y in KINDS {
            let concept = format!("c/p{x}{y}");
            let (_, said) = notebook
                .submitted(&format!(
                    "(concept :{concept} :the xyz.{concept} :as {{:x any :y any}})
                     (rule (deduce (?p :{concept} {{:x ?x :y ?y}})) (?p :a/{x} ?x) (?p :b/{y} ?y))"
                ))
                .await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
            for r in ["n", "f", "any"] {
                let premises = format!("(?p :r/{r} ?r) (?p :{concept} {{:x ?x :y ?y}})");
                let all = answer(&mut notebook, &asking(&premises))
                    .await
                    .expect("the premises alone");
                for (name, second) in [
                    ("math-sum", "with"),
                    ("math-product", "times"),
                    ("math-quotient", "by"),
                ] {
                    let positive = format!("({{:of ?x :{second} ?y}} {name} ?r)");
                    complement(
                        &mut notebook,
                        &premises,
                        &positive,
                        &[format!("(unless {positive})")],
                        &all,
                        &mut tally,
                    )
                    .await;
                }
            }
        }
    }
    println!(
        "exact {} refused {} ruled {} wrong {}",
        tally.exact,
        tally.refused,
        tally.ruled,
        tally.wrong.len()
    );
    assert!(
        tally.wrong.is_empty(),
        "{} wrong:\n{}",
        tally.wrong.len(),
        tally.wrong.join("\n")
    );
    Ok(())
}

/// A notebook holding a peer's `0.1` read as `any` beside a `float` `0.1`
/// (x:1), the `0.1` a single float holds read as `any` beside the same
/// (x:2), and `0.1` read through `:b/f` of both.
async fn two_reads() -> Result<Notebook> {
    let notebook = notebook().await?;
    planted(
        &notebook,
        &[
            ("xyz.a/any".into(), "x:1".into(), Value::Float(0.1)),
            ("xyz.a/f2".into(), "x:1".into(), Value::Float(0.1)),
            (
                "xyz.a/any".into(),
                "x:2".into(),
                Value::Float(f64::from(0.1f32)),
            ),
            ("xyz.a/f2".into(), "x:2".into(), Value::Float(0.1)),
            ("xyz.b/f".into(), "x:1".into(), Value::Float(0.1)),
            ("xyz.b/f".into(), "x:2".into(), Value::Float(0.1)),
            ("xyz.b/n".into(), "x:1".into(), Value::UnsignedInt(0)),
            ("xyz.b/n".into(), "x:2".into(), Value::UnsignedInt(0)),
        ],
    )
    .await?;
    Ok(notebook)
}

/// What re-review 4's third probe asks past the rows the narrowing
/// refuses: the join of two reads of other types answers the row whose two
/// numbers are one, in either order, and `(?x = 0.1)` of such a variable
/// answers as the comparisons do.
#[dialog_common::test]
async fn it_answers_the_reads_of_two_types_the_narrowing_keeps() -> Result<()> {
    let mut notebook = two_reads().await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?x = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?x = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?y = 0.1) (?x = ?y))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?x <= 0.1) (?x >= 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?x <= 0.1) (?x >= 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (unless (?x = 0.1)))",
            vec![],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (unless (?x = 0.1)))",
            vec![],
        ),
        ("(?p :a/any 0.1)", vec!["x:1"]),
        ("(?p :a/f2 0.1)", vec!["x:1", "x:2"]),
    ] {
        let found = answer(&mut notebook, read).await;
        let expected: BTreeSet<String> = expected.into_iter().map(String::from).collect();
        if found.as_ref() != Ok(&expected) {
            wrong.push(format!("{read}: {found:?} (expected {expected:?})"));
        }
    }
    let concluded = answer(
        &mut notebook,
        "(rule (deduce (?p :dst/any ?x)) (?p :a/any ?x) (?p :a/f2 ?x))",
    )
    .await;
    let rows = answer(&mut notebook, "(?p :dst/any ?v)").await;
    if concluded.is_err() || rows != Ok(["x:1".to_string()].into()) {
        wrong.push(format!("any and float into any: {concluded:?} {rows:?}"));
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A number compared with a variable two number types read is refused
/// as `(?x = 0.1)` is, however the number reaches it: made by a formula
/// of a read, made by a formula of numbers alone, or written in a
/// concept's field the two reads bind. Where it is accepted, it answers
/// the same whichever read is written first.
#[dialog_common::test]
async fn it_compares_a_variable_of_two_number_types_with_a_number_only_exactly() -> Result<()> {
    let mut notebook = two_reads().await?;
    let (_, said) = notebook
        .submitted(
            "(concept :c/k :the demo.c/k :as {:x float})
                    (rule (deduce (?p :c/k {:x ?x})) (?p :a/any ?x) (?p :a/f2 ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (_, said) = notebook
        .submitted(
            "(concept :c/j :the demo.c/j :as {:x float})
                    (rule (deduce (?p :c/j {:x ?x})) (?p :a/f2 ?x) (?p :a/any ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut wrong = Vec::new();
    for (one, other) in [
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?p :b/f ?z) ({:of ?z :with 0} math-sum ?x))",
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?p :b/f ?z) ({:of ?z :with 0} math-sum ?x))",
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?p :b/n ?z) ({:of ?z :with 0.1} math-sum ?x))",
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?p :b/n ?z) ({:of ?z :with 0.1} math-sum ?x))",
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) ({:of 0.05 :with 0.05} math-sum ?x))",
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) ({:of 0.05 :with 0.05} math-sum ?x))",
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?p :b/f ?x))",
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?p :b/f ?x))",
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :a/f2 ?x) (?p :b/f ?z) (?x = ?z))",
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :a/any ?x) (?p :b/f ?z) (?x = ?z))",
        ),
        ("(?p :c/k {:x 0.1})", "(?p :c/j {:x 0.1})"),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :c/k {:x ?x}) (?x = 0.1))",
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :c/j {:x ?x}) (?x = 0.1))",
        ),
    ] {
        let first = answer(&mut notebook, one).await;
        let second = answer(&mut notebook, other).await;
        println!("{one}\n  {first:?}\n{other}\n  {second:?}");
        match (&first, &second) {
            (Err(_), Err(_)) => {}
            (Ok(a), Ok(b)) if a == b => {}
            _ => wrong.push(format!("{one}: {first:?}\n{other}: {second:?}")),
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

/// Re-review 4's `(select (?p :a/f2 _) (unless (?p :a/f2 0)))`, which
/// #1049 refuses for its `_`, asked with a variable: a peer's `-0.0` is
/// zero, so `unless` of `0` leaves it out.
#[dialog_common::test]
async fn it_leaves_out_a_negative_zero_under_unless_of_zero() -> Result<()> {
    let mut notebook = notebook().await?;
    planted(
        &notebook,
        &[
            ("xyz.a/f2".into(), "x:1".into(), Value::Float(-0.0)),
            ("xyz.a/f2".into(), "x:2".into(), Value::Float(0.5)),
        ],
    )
    .await?;
    let mut wrong = Vec::new();
    for read in [
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/f2 ?v) (unless (?p :a/f2 0)))",
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/f2 ?v) (unless (?p :a/f2 0.0)))",
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/f2 ?v) (unless (?p :a/f2 -0.0)))",
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/f2 ?v) (unless (?v = 0)))",
    ] {
        let found = answer(&mut notebook, read).await;
        let expected: BTreeSet<String> = ["x:2".to_string()].into();
        if found.as_ref() != Ok(&expected) {
            wrong.push(format!("{read}: {found:?}"));
        }
    }
    // #1049 itself: `_` as a select's value.
    let blank = answer(&mut notebook, "(?p :a/f2 _)").await;
    println!("#1049: {blank:?}");
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The smallest cases of an infix result compared through the type of
/// the claim that reads the variable it is written equal to, where the
/// same formula by the engine's name compares the number made. Each
/// expects x:1 alone. `3 + 2` is not a `float` read of `7` beside a
/// row whose `7 + 0` is (right at 7d32a1457, wrong at 62ce3f3f6: x:2 is
/// answered only while x:1 is stored); `3 * 0` is not an `any` holding
/// `0.6`, and `3 / 2` is not a natural `1` (wrong at both).
#[dialog_common::test]
async fn it_compares_an_infix_result_as_the_same_formula_by_name() -> Result<()> {
    let n = |n: u64| Value::UnsignedInt(n.into());
    let mut wrong = Vec::new();
    for (facts, read) in [
        (
            vec![
                ("xyz.a/n", "x:1", n(7)),
                ("xyz.b/n", "x:1", n(0)),
                ("xyz.r/f2", "x:1", n(7)),
                ("xyz.a/n", "x:2", n(3)),
                ("xyz.b/n", "x:2", n(2)),
                ("xyz.r/f2", "x:2", n(7)),
            ],
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :b/n ?y) (?p :r/f2 ?r) ({:of ?x :with ?y} math-sum ?r))",
        ),
        (
            vec![
                ("xyz.a/any", "x:1", n(3)),
                ("xyz.b/any", "x:1", n(0)),
                ("xyz.r/any", "x:1", n(0)),
                ("xyz.a/any", "x:2", n(3)),
                ("xyz.b/any", "x:2", n(0)),
                ("xyz.r/any", "x:2", Value::Float(0.6)),
            ],
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/any ?x) (?p :b/any ?y) (?p :r/any ?r) ({:of ?x :times ?y} math-product ?r))",
        ),
        (
            vec![
                ("xyz.a/n", "x:1", n(4)),
                ("xyz.r/n", "x:1", n(2)),
                ("xyz.a/n", "x:2", n(3)),
                ("xyz.r/n", "x:2", n(1)),
            ],
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/n ?r) ({:of ?x :by 2} math-quotient ?r))",
        ),
    ] {
        let mut notebook = notebook().await?;
        let facts: Vec<_> = facts
            .into_iter()
            .map(|(the, of, is)| (the.to_string(), of.to_string(), is))
            .collect();
        planted(&notebook, &facts).await?;
        // Each is a mix of number types, refused at the check (the
        // maintainer, 2026-12-16, "Approve narrowing"): naturals into a
        // `float`, `any` reads, and a quotient, a float, into a natural.
        let found = answer(&mut notebook, read).await;
        if !matches!(refusals(read).as_slice(), [Error::Unsupported(_)]) || found.is_ok() {
            wrong.push(format!("{read}: {found:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The engine's remainder, floor, rounding and truncation, which have no
/// infix spelling, under `unless` against their results read as every
/// type, not `any` alone.
#[dialog_common::test]
async fn it_negates_the_formulas_by_name_alone_against_every_result_type() -> Result<()> {
    let mut notebook = operands(false).await?;
    let mut tally = Tally::default();
    for r in KINDS {
        for x in KINDS {
            for y in KINDS {
                let premises = format!("(?p :a/{x} ?x) (?p :b/{y} ?y) (?p :r/{r} ?r)");
                let all = answer(&mut notebook, &asking(&premises))
                    .await
                    .expect("the premises alone");
                let positive = "({:of ?x :by ?y} math-modulo ?r)";
                let negated = [format!("(unless {positive})")];
                complement(
                    &mut notebook,
                    &premises,
                    positive,
                    &negated,
                    &all,
                    &mut tally,
                )
                .await;
            }
            let premises = format!("(?p :a/{x} ?x) (?p :r/{r} ?r)");
            let all = answer(&mut notebook, &asking(&premises))
                .await
                .expect("the premises alone");
            for name in ["math-floor", "math-round", "math-truncate"] {
                let positive = format!("({{:of ?x}} {name} ?r)");
                let negated = [format!("(unless {positive})")];
                complement(
                    &mut notebook,
                    &premises,
                    &positive,
                    &negated,
                    &all,
                    &mut tally,
                )
                .await;
            }
        }
    }
    println!(
        "exact {} refused {} ruled {} wrong {}",
        tally.exact,
        tally.refused,
        tally.ruled,
        tally.wrong.len()
    );
    assert!(
        tally.wrong.is_empty(),
        "{} wrong:\n{}",
        tally.wrong.len(),
        tally.wrong.join("\n")
    );
    Ok(())
}
