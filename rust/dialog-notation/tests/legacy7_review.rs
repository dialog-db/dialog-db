//! Review probes of round 7 of the legacy number slice: float
//! arithmetic answers exactly in any premise order (F1), and what
//! arithmetic makes is written only into a field of its own number type,
//! sized types their own (F2/F4).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/n8 :the xyz.a/n8 :as natural8)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/f2 :the xyz.a/f2 :as float)
(concept :a/any :the xyz.a/any :as any)
(concept :r/n :the xyz.r/n :as natural)
(concept :r/n8 :the xyz.r/n8 :as natural8)
(concept :r/i :the xyz.r/i :as integer)
(concept :r/f :the xyz.r/f :as float)
(concept :r/f2 :the xyz.r/f2 :as float)
(concept :a/n16 :the xyz.a/n16 :as natural16)
(concept :a/i8 :the xyz.a/i8 :as integer8)
(concept :b/f2 :the xyz.b/f2 :as float)
(concept :c/n8 :the xyz.c/n8 :as natural8)
(concept :c/n16 :the xyz.c/n16 :as natural16)
(concept :c/n :the xyz.c/n :as natural)
(concept :c/i :the xyz.c/i :as integer)
(concept :c/i8 :the xyz.c/i8 :as integer8)
(concept :c/f :the xyz.c/f :as float)
(concept :c/f2 :the xyz.c/f2 :as float)
(concept :c/n8-any :the xyz.c/n8 :as any)
(concept :c/rec :the xyz.c/rec :as {:v natural8})
(concept :c/recn :the xyz.c/recn :as {:v natural})
(concept :c/k :the xyz.c/k :as {:v natural})
(concept :app/title :the xyz.app/title :as text)
(concept :app/page :the xyz.app/page :as {:html any})
(concept :app/n :the xyz.app/n :as {:n natural})
(concept :app/n8 :the xyz.app/n8 :as {:n natural8})
(concept :dst/any :the xyz.dst/any :as any)
(concept :item/page :the xyz.item/page :as {:html any})"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let landed = check(&analyzer, CLAIMS);
    assert!(landed.refusals().next().is_none());
    analyzer.applied(&landed);
    check(&analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// Whether `refused` is one refusal at the check of the kind the round
/// allows for a mix: `Unsupported`, or the earlier `Mistyped`.
fn refused_at_check(refused: &[Error]) -> bool {
    matches!(refused, [Error::Unsupported(_) | Error::Mistyped(_)])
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

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// `(the, of, is)` as the engine's own statement, as a peer's fact
/// arrives.
fn statement(the: &str, of: &str, is: &Value) -> Result<dialog_query::AttributeStatement> {
    Ok(dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is: is.clone(),
        cardinality: Some(dialog_query::Cardinality::One),
    })
}

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
async fn notebook(facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(statement(the, of, is)?);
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

/// The subjects `read` answers, or the error it was refused with.
async fn answer(notebook: &mut Notebook, read: &str) -> Result<BTreeSet<String>, String> {
    match notebook.submit(read).await {
        Ok((rows, said)) => match said.iter().find_map(|said| said.refusal.clone()) {
            Some(refused) => Err(format!("{refused:?}")),
            None => Ok(subjects(&rows)),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

/// The rows `read` answers, as written.
async fn rows(notebook: &mut Notebook, read: &str) -> Result<Vec<String>, String> {
    match notebook.submit(read).await {
        Ok((rows, said)) => match said.iter().find_map(|said| said.refusal.clone()) {
            Some(refused) => Err(format!("{refused:?}")),
            None => Ok(rows),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

/// The first `a` among a few of which and `c` `op` in single floats, each
/// operand rounded first, makes another number than `op64` does, so an
/// answer in singles is told.
fn telling(op: fn(f32, f32) -> f32, op64: fn(f64, f64) -> f64, c: f64) -> Option<f64> {
    (1..40_000u32)
        .map(|k| f64::from(k) / 1000.0 + 0.0001)
        .find(|a| {
            let narrow = op(*a as f32, c as f32);
            narrow.is_finite() && narrow != op64(*a, c) as f32
        })
}

/// An infix operator, its engine name and operand cell, and it on
/// single and double floats.
type Op = (
    &'static str,
    &'static str,
    &'static str,
    fn(f32, f32) -> f32,
    fn(f64, f64) -> f64,
);

const OPS: [Op; 4] = [
    ("+", "math-sum", ":with", |a, b| a + b, |a, b| a + b),
    (
        "-",
        "math-difference",
        ":subtract",
        |a, b| a - b,
        |a, b| a - b,
    ),
    ("*", "math-product", ":times", |a, b| a * b, |a, b| a * b),
    ("/", "math-quotient", ":by", |a, b| a / b, |a, b| a / b),
];

/// `body` written as a rule of `kind`, concluding or writing `head`: a
/// `deduce` in short, or the core `induce` that asserts or retracts it.
fn written(kind: &str, head: &str, body: &str) -> String {
    match kind {
        "deduce" => format!("(deduce {{:when #{{{body}}} :assert #{{{head}}}}})"),
        write => format!("(induce {{:when #{{{body}}} :{write} #{{{head}}}}})"),
    }
}

/// F1. Each operation of a `float` read and a whole number, compared with
/// a `float` read, answers the row holding what it makes in doubles, and
/// `unless` of it the row holding what it makes in singles:
/// infix and by name, with the reads before the formula and after it.
#[dialog_common::test]
async fn it_answers_each_float_operation_exactly_in_any_order() -> Result<()> {
    let mut wrong = Vec::new();
    for (_infix, name, cell, op, op64) in OPS {
        for c in [3.0f64, 7.0] {
            let Some(a) = telling(op, op64, c) else {
                continue;
            };
            let narrow = op(a as f32, c as f32);
            let wide = op64(a, c);
            let mut notebook = notebook(&[
                ("xyz.a/f2", "x:1", Value::Float(a)),
                ("xyz.r/f2", "x:1", Value::Float(wide)),
                ("xyz.a/f2", "x:2", Value::Float(a)),
                ("xyz.r/f2", "x:2", Value::Float(f64::from(narrow))),
            ])
            .await?;
            let c = c as u64;
            let formula = format!("({{:of ?x {cell} {c}}} {name} ?r)");
            for (read, expected) in [
                (
                    format!(
                        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :r/f2 ?r) {formula})"
                    ),
                    ["x:1"],
                ),
                (
                    format!(
                        "(query (deduce (my:row :my/row* [?p ?r])) (?p :r/f2 ?r) {formula} (?p :a/f2 ?x))"
                    ),
                    ["x:1"],
                ),
                (
                    format!(
                        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) {formula} (?p :r/f2 ?r))"
                    ),
                    ["x:1"],
                ),
                (
                    format!(
                        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :r/f2 ?r) (unless {formula}))"
                    ),
                    ["x:2"],
                ),
                (
                    format!(
                        "(query (deduce (my:row :my/row* [?p ?r])) (?p :r/f2 ?r) (unless {formula}) (?p :a/f2 ?x))"
                    ),
                    ["x:2"],
                ),
            ] {
                match answer(&mut notebook, &read).await {
                    Ok(found) if found == set(&expected) => {}
                    other => wrong.push(format!(
                        "a = {a}, c = {c}: {read}: expected {expected:?}, {other:?}"
                    )),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// F1. Two `float` reads combined, `?x op ?y` compared with a `float`
/// read, answer what it makes in doubles and not in singles, in either
/// order of the premises, and `unless` of it is its complement.
#[dialog_common::test]
async fn it_combines_two_float_reads_exactly() -> Result<()> {
    let mut wrong = Vec::new();
    let (a, b) = (0.1f64, 0.7f64);
    for (_infix, name, cell, op, op64) in OPS {
        let narrow = op(a as f32, b as f32);
        let wide = op64(a, b);
        if narrow == wide as f32 {
            continue;
        }
        let mut notebook = notebook(&[
            ("xyz.a/f2", "x:1", Value::Float(a)),
            ("xyz.b/f2", "x:1", Value::Float(b)),
            ("xyz.r/f2", "x:1", Value::Float(wide)),
            ("xyz.a/f2", "x:2", Value::Float(a)),
            ("xyz.b/f2", "x:2", Value::Float(b)),
            ("xyz.r/f2", "x:2", Value::Float(f64::from(narrow))),
        ])
        .await?;
        let formula = format!("({{:of ?x {cell} ?y}} {name} ?r)");
        for (read, expected) in [
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :b/f2 ?y) (?p :r/f2 ?r) {formula})"
                ),
                ["x:1"],
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?r])) (?p :r/f2 ?r) {formula} (?p :b/f2 ?y) (?p :a/f2 ?x))"
                ),
                ["x:1"],
            ),
            (
                format!(
                    "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :b/f2 ?y) (?p :r/f2 ?r) (unless {formula}))"
                ),
                ["x:2"],
            ),
        ] {
            // A quotient under `unless` by a divisor a premise binds
            // is refused by the ruling; that refusal is not asked
            // here.
            if name == "math-quotient" && read.contains("unless") {
                continue;
            }
            match answer(&mut notebook, &read).await {
                Ok(found) if found == set(&expected) => {}
                other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// F1. A chain of `float` arithmetic, a product then a sum, compared
/// with a `float` read, answers what each step makes in doubles in
/// turn: nested infix, by name through an intermediate, and by name
/// written backwards; `unless` of the last step is its complement.
#[dialog_common::test]
async fn it_chains_float_arithmetic_exactly() -> Result<()> {
    let found = (1..40_000u32)
        .map(|k| f64::from(k) / 1000.0 + 0.0001)
        .find(|a| {
            let narrow = (*a as f32) * 3.0f32 + 1.0f32;
            narrow != ((*a * 3.0) as f32 + 1.0f32) && narrow != (*a * 3.0 + 1.0) as f32
        });
    let Some(a) = found else {
        anyhow::bail!("no telling operand");
    };
    let narrow = (a as f32) * 3.0f32 + 1.0f32;
    let wide = a * 3.0 + 1.0;
    let mut notebook = notebook(&[
        ("xyz.a/f2", "x:1", Value::Float(a)),
        ("xyz.r/f2", "x:1", Value::Float(wide)),
        ("xyz.a/f2", "x:2", Value::Float(a)),
        ("xyz.r/f2", "x:2", Value::Float(f64::from(narrow))),
    ])
    .await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :r/f2 ?r) ({:of ?x :times 3} math-product ?_n) ({:of ?_n :with 1} math-sum ?r))",
            ["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?r])) (?p :r/f2 ?r) ({:of ?x :times 3} math-product ?_n) ({:of ?_n :with 1} math-sum ?r) (?p :a/f2 ?x))",
            ["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :r/f2 ?r) ({:of ?x :times 3} math-product ?t) ({:of ?t :with 1} math-sum ?r))",
            ["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?r])) (?p :r/f2 ?r) ({:of ?t :with 1} math-sum ?r) ({:of ?x :times 3} math-product ?t) (?p :a/f2 ?x))",
            ["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f2 ?x) (?p :r/f2 ?r) ({:of ?x :times 3} math-product ?t) (unless ({:of ?t :with 1} math-sum ?r)))",
            ["x:2"],
        ),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!("a = {a}: {read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// F2/F4. What arithmetic makes, written into a field of another number
/// type, is refused at the check, in every place a result is written: a
/// `deduce`, an `assert`, a `retract`, a declared concept's field, a
/// record field and a command a view sends; sized types their own.
#[dialog_common::test]
fn it_refuses_a_result_written_into_another_number_type_everywhere() {
    let mut wrong = Vec::new();
    for (head, body) in [
        (
            "(?p :c/n ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/n8 ?r)",
            "(?p :a/n16 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/n16 ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/i ?r)",
            "(?p :a/i8 ?x) ({:of ?x :times 2} math-product ?r)",
        ),
        (
            "(?p :c/i8 ?r)",
            "(?p :a/i ?x) ({:of ?x :subtract 1} math-difference ?r)",
        ),
        (
            "(?p :c/i ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/f ?r)",
            "(?p :a/n ?x) ({:of ?x :times 2} math-product ?r)",
        ),
        (
            "(?p :c/f2 ?r)",
            "(?p :a/i8 ?x) ({:of ?x :times 2} math-product ?r)",
        ),
        ("(?p :c/i8 ?r)", "(?p :a/f ?x) ({:of ?x} math-floor ?r)"),
        (
            "(?p :c/recn {:v ?r})",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/rec {:v ?r})",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/k {:v ?r})",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        // Through a variable `=` ties to what arithmetic makes.
        (
            "(?p :c/n ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s)",
        ),
        (
            "(?p :c/i ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?s) (?s = ?r)",
        ),
    ] {
        for kind in ["deduce", "assert", "retract"] {
            let document = written(kind, head, body);
            let refused = refusals(&document);
            if !refused_at_check(&refused) {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    for document in [
        "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?n))",
        "(view/html (?p :app/page [:h1 {:onclick (:app/n8! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n ?x) ({:of ?x :with 1} math-sum ?n))",
    ] {
        let refused = refusals(document);
        if !refused_at_check(&refused) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// F2/F4 (nothing correct refused). What arithmetic of one type makes,
/// written into a field of that type, is accepted in every place: sized
/// types, a quotient into a float, a difference of
/// naturals into an integer, a floor into an integer, anything into
/// `any`, numbers written out alone.
#[dialog_common::test]
fn it_accepts_a_result_written_into_its_own_number_type_everywhere() {
    let mut wrong = Vec::new();
    for (head, body) in [
        (
            "(?p :c/n8 ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/n16 ?r)",
            "(?p :a/n16 ?x) ({:of ?x :times 2} math-product ?r)",
        ),
        (
            "(?p :c/i8 ?r)",
            "(?p :a/i8 ?x) ({:of ?x :subtract 1} math-difference ?r)",
        ),
        (
            "(?p :c/f2 ?r)",
            "(?p :a/f2 ?x) ({:of ?x :times 2} math-product ?r)",
        ),
        (
            "(?p :c/f2 ?r)",
            "(?p :a/f2 ?x) ({:of ?x :by 2} math-quotient ?r)",
        ),
        (
            "(?p :c/f2 ?r)",
            "(?p :a/n ?x) ({:of ?x :by 2} math-quotient ?r)",
        ),
        (
            "(?p :c/f ?r)",
            "(?p :a/n ?x) ({:of ?x :by 2} math-quotient ?r)",
        ),
        (
            "(?p :c/i ?r)",
            "(?p :a/n ?x) ({:of ?x :subtract 5} math-difference ?r)",
        ),
        ("(?p :c/i ?r)", "(?p :a/f ?x) ({:of ?x} math-floor ?r)"),
        (
            "(?p :c/n ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?_n) ({:of ?_n :with 1} math-sum ?r)",
        ),
        (
            "(?p :dst/any ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/n8 ?r)",
            "(?p :a/n ?x) ({:of 1 :with 2} math-sum ?r)",
        ),
        (
            "(?p :c/rec {:v ?r})",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/k {:v ?r})",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
    ] {
        for kind in ["deduce", "assert", "retract"] {
            let document = written(kind, head, body);
            let refused = refusals(&document);
            if !refused.is_empty() {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    for document in [
        "(view/html (?p :app/page [:h1 {:onclick (:app/n8! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?n))",
        "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n ?x) ({:of ?x :with 1} math-sum ?n))",
    ] {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// F2/F4 range limits. A sized sum, product or difference past its
/// type's range, concluded into a field of that type, concludes nothing:
/// a `natural8` `200 + 100` is not `300` (nor the `44` it wraps to), an
/// `integer8` `100 + 100` and `-100 - 100` nothing, a `natural16` `60000 +
/// 10000` nothing; read through an `any` lens over the same relation too.
/// The rows in range conclude their sum.
#[dialog_common::test]
async fn it_concludes_nothing_past_a_sized_types_range() -> Result<()> {
    let facts = [
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
        ("xyz.a/i8", "x:1", Value::SignedInt(100)),
        ("xyz.a/i8", "x:2", Value::SignedInt(-100)),
        ("xyz.a/i8", "x:3", Value::SignedInt(10)),
        ("xyz.a/n16", "x:1", Value::UnsignedInt(60000)),
        ("xyz.a/n16", "x:2", Value::UnsignedInt(6)),
    ];
    let mut wrong = Vec::new();
    for (rule, read, expected) in [
        (
            "(rule (deduce (?p :c/n8 ?r)) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?r))",
            "(?p :c/n8-any ?v)",
            vec!["(x:2 :c/n8-any 120)"],
        ),
        (
            "(rule (deduce (?p :c/rec {:v ?r})) (?p :a/n8 ?x) ({:of ?x :times 2} math-product ?r))",
            "(?p :c/rec ?v)",
            vec!["x:2"],
        ),
        (
            "(rule (deduce (?p :c/i8 ?r)) (?p :a/i8 ?x) ({:of ?x :with 100} math-sum ?r))",
            "(?p :c/i8 ?v)",
            vec!["x:3", "x:2"],
        ),
        (
            "(rule (deduce (?p :c/i8 ?r)) (?p :a/i8 ?x) ({:of ?x :subtract 100} math-difference ?r))",
            "(?p :c/i8 ?v)",
            vec!["x:1", "x:3"],
        ),
        (
            "(rule (deduce (?p :c/n16 ?r)) (?p :a/n16 ?x) ({:of ?x :with 10000} math-sum ?r))",
            "(?p :c/n16 ?v)",
            vec!["x:2"],
        ),
    ] {
        let refused = refusals(rule);
        if refused_at_check(&refused) {
            // Refused at the check is not "answers wrongly"; said apart.
            wrong.push(format!("{rule}: refused {refused:?}"));
            continue;
        }
        // Each rule in a notebook of its own, so one row's conclusions
        // are not read by another row's select.
        let mut notebook = notebook(&facts).await?;
        notebook.submit(rule).await?;
        match rows(&mut notebook, read).await {
            Ok(found) => {
                let subjects = subjects(&found);
                let expected_subjects: BTreeSet<String> = expected
                    .iter()
                    .map(|row| {
                        row.trim_start_matches(['(', '['])
                            .split([' ', ']'])
                            .next()
                            .unwrap_or(row)
                            .to_string()
                    })
                    .collect();
                let rows_ok = expected
                    .iter()
                    .filter(|row| row.starts_with('('))
                    .all(|row| found.contains(&row.to_string()));
                if subjects != expected_subjects || !rows_ok {
                    wrong.push(format!("{rule}: {read}: {found:?}, expected {expected:?}"));
                }
            }
            Err(error) => wrong.push(format!("{rule}: {read}: {error}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// F2/F4 range limits through a write. An `assert` rule writing a
/// `natural8` sum past its range writes nothing an `any` lens over the
/// relation sees: no `300`, no `44`.
#[dialog_common::test]
async fn it_writes_nothing_past_a_sized_types_range() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
    ])
    .await?;
    let rule = "(induce {:when   #{(?p :a/n8 ?x)
                                   ({:of ?x :with 100} math-sum ?r)
                                   (unless (?p :c/n8 _))}
                         :assert #{(?p :c/n8 ?r)}})";
    let refused = refusals(rule);
    anyhow::ensure!(refused.is_empty(), "{rule}: {refused:?}");
    notebook.submit(rule).await?;
    let found = rows(&mut notebook, "(?p :c/n8-any ?v)")
        .await
        .map_err(|error| anyhow::anyhow!(error))?;
    assert_eq!(found, ["(x:2 :c/n8-any 120)"], "{found:?}");
    Ok(())
}

/// C4. A sum of `float` reads, equal by `=` to both a `float` read and a
/// `float` read, answers as the `float` sum it is (`0.1 + 1` is the
/// stored `1.1`, which the `float` read joins), or is refused: the
/// planner's tie of a variable to a `float` one must not round a
/// `float` result.
#[dialog_common::test]
async fn it_keeps_a_float_sum_tied_to_a_float_read_exact() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f", "x:1", Value::Float(0.1)),
        ("xyz.r/f", "x:1", Value::Float(0.1 + 1.0)),
        ("xyz.r/f2", "x:1", Value::Float(0.1 + 1.0)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for read in [
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) (?p :r/f ?a) (?p :r/f2 ?b) (?a = ?b) ({:of ?x :with 1} math-sum ?a))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) (?p :r/f ?a) (?p :r/f2 ?b) (?a = ?b) ({:of ?x :with 1} math-sum ?a))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) (?p :r/f ?a) ({:of ?x :with 1} math-sum ?a))",
    ] {
        if refused_at_check(&refusals(read)) {
            continue;
        }
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&["x:1"]) => {}
            other => wrong.push(format!("{read}: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// F2. A `natural8` sum tied by `=` to the variable a rule writes into a
/// natural relation is the mix the check refuses when written directly:
/// refused at the check, or it concludes nothing past `natural8`'s range
/// (`200 + 100` is no `natural8`).
#[dialog_common::test]
async fn it_concludes_no_natural8_sum_through_an_equality_into_a_natural() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
    ])
    .await?;
    let rule =
        "(rule (deduce (?p :c/n ?r)) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?s) (?r = ?s))";
    if refused_at_check(&refusals(rule)) {
        return Ok(());
    }
    notebook.submit(rule).await?;
    let found = rows(&mut notebook, "(?p :c/n ?v)")
        .await
        .map_err(|error| anyhow::anyhow!(error))?;
    assert_eq!(
        found,
        ["(xyz.c {:of x:2 :n 120})"],
        "accepted, and {found:?}"
    );
    Ok(())
}

/// F2/F4. A `natural8` product concluded into a record field of
/// `natural8`, read back through that record's own claim, never answers
/// a value past `natural8`'s range: `200 * 2` is no `natural8`.
#[dialog_common::test]
async fn it_reads_no_natural8_record_field_past_its_range() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
    ])
    .await?;
    let rule =
        "(rule (deduce (?p :c/rec {:v ?r})) (?p :a/n8 ?x) ({:of ?x :times 2} math-product ?r))";
    anyhow::ensure!(refusals(rule).is_empty(), "{:?}", refusals(rule));
    notebook.submit(rule).await?;
    let mut wrong = Vec::new();
    for read in ["(?p :c/rec ?v)", "(?p :c/rec {:v ?v})"] {
        let found = rows(&mut notebook, read)
            .await
            .map_err(|error| anyhow::anyhow!(error))?;
        if found.iter().any(|row| row.contains("400")) || subjects(&found) != set(&["x:2"]) {
            wrong.push(format!("{read}: {found:?}"));
        }
    }
    // A read of `400` is refused at the check, `Error::Refused`, the
    // constant being no `natural8` (a written constant the field's type
    // cannot hold), or answers nothing: only a `400` concluded is wrong.
    let read = "(?p :c/rec {:v 400})";
    let refused = refusals(read);
    if !(refused_at_check(&refused) || matches!(refused.as_slice(), [Error::Refused(_)])) {
        let found = rows(&mut notebook, read).await;
        if !matches!(&found, Ok(rows) if rows.is_empty()) {
            wrong.push(format!("{read}: {found:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
