//! Review probes of round 6 of the legacy number slice: arithmetic is
//! accepted only of one number type and answers exactly; every other mix
//! is refused at the check. Each probe asks one question of the rule in
//! `design/notation-requirements.md` R41 (milestone 1, strict form).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::Value;
use dialog_query::query::Output as _;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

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
(concept :c/n8 :the xyz.c/n8 :as natural8)
(concept :c/n :the xyz.c/n :as natural)
(concept :c/i :the xyz.c/i :as integer)
(concept :c/rec :the xyz.c/rec :as {:v float})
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

/// `body` written as a rule of `kind`, concluding or writing `head`: a
/// `deduce` in short, or the core `induce` that asserts or retracts it.
fn written(kind: &str, head: &str, body: &str) -> String {
    match kind {
        "deduce" => format!("(deduce {{:when #{{{body}}} :assert #{{{head}}}}})"),
        write => format!("(induce {{:when #{{{body}}} :{write} #{{{head}}}}})"),
    }
}

/// C2. Arithmetic of one number type whose result is concluded, not read,
/// into a field of another number type (a natural sum into a `float`,
/// an `integer` or a `natural8` relation or record field, a quotient into
/// a natural, a difference of naturals into a natural, a floor into a
/// float) is a mix, refused at the check, in a `deduce` and an `assert`
/// rule alike.
#[dialog_common::test]
fn it_refuses_a_result_concluded_into_another_number_type() {
    let mut wrong = Vec::new();
    for (head, body) in [
        (
            "(?p :r/f2 ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :r/f2 ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :r/i ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :r/n8 ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :r/n ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :c/rec {:v ?r})",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?r)",
        ),
        (
            "(?p :r/n ?r)",
            "(?p :a/n ?x) ({:of ?x :by 2} math-quotient ?r)",
        ),
        (
            "(?p :r/n ?r)",
            "(?p :a/n ?x) ({:of ?x :subtract 1} math-difference ?r)",
        ),
        ("(?p :r/f ?r)", "(?p :a/f ?x) ({:of ?x} math-floor ?r)"),
        (
            "(?p :r/f2 ?r)",
            "(?p :a/i ?x) ({:of ?x :times 2} math-product ?r)",
        ),
    ] {
        for kind in ["deduce", "assert"] {
            let document = written(kind, head, body);
            let refused = refusals(&document);
            if !refused_at_check(&refused) {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// C1/C2. The refusal of a mix does not depend on the order of the
/// premises: the formula written first, and a chain of arithmetic
/// written backwards.
#[dialog_common::test]
fn it_refuses_a_mix_whatever_the_order_of_the_premises() {
    let mut wrong = Vec::new();
    for body in [
        "({:of ?x :with 2} math-sum ?r) (?p :r/f2 ?r) (?p :a/n ?x)",
        "({:of ?x :with 2} math-sum ?r) (?p :a/n ?x) (?p :r/f2 ?r)",
        "({:of ?s :with 1} math-sum ?t) (?p :r/f2 ?t) ({:of ?x :with 1} math-sum ?s) (?p :a/n ?x)",
        "({:of ?d :with 1} math-sum ?r) (?p :r/n ?r) ({:of ?x :subtract 1} math-difference ?d) (?p :a/n ?x)",
        "(?p :a/n ?x) ({:of ?x :subtract 1} math-difference ?d) ({:of ?d :with 1} math-sum ?r) (?p :r/n ?r)",
    ] {
        for document in [
            format!("(query (deduce (my:row :my/row* [?p])) (?p :dst/any ?p) {body})"),
            format!("(rule (deduce (?p :dst/any ?p)) {body})"),
        ] {
            let refused = refusals(&document);
            if !refused_at_check(&refused) {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// C2. A number written out that the formula's one type does not hold is
/// refused at the check, whether written among the operands, as the
/// result, or reaching the formula through a variable `=` binds.
#[dialog_common::test]
fn it_refuses_a_number_the_type_does_not_hold_wherever_it_is_written() {
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/n ?x) ({:of ?x :with 1} math-sum 2.5)",
        "(?p :a/n ?x) ({:of ?x :with 1} math-sum -1)",
        "(?p :a/n ?x) (?y = 1.5) ({:of ?x :with ?y} math-sum ?r)",
        "(?p :a/n8 ?x) (?y = 300) ({:of ?x :with ?y} math-sum ?r)",
        "(?p :a/n8 ?x) ({:of ?x :with 300} math-sum ?r)",
        "(?p :a/n8 ?x) (?p :r/n8 ?r) ({:of ?x :with 256} math-sum ?r)",
        "(?p :a/f ?x) ({:of ?x} math-floor 2.5)",
    ] {
        let document = asking(body);
        let refused = refusals(&document);
        if !refused_at_check(&refused) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// C2. A mix in a view's premises is refused at the check, as in a
/// select; nested arithmetic under `unless` is refused with
/// `Unsupported`, and accepted where it must hold.
#[dialog_common::test]
fn it_refuses_a_mix_in_a_view_and_nested_arithmetic_under_unless() {
    let mut wrong = Vec::new();
    for document in [
        "(view/html (?i :item/page ?p) (?i :a/n ?v) (?i :r/f2 ?r) ({:of ?v :with 1} math-sum ?r) (?p = [:b ?r]))",
        "(view/html (?i :item/page ?p) (?i :a/any ?v) ({:of ?v :with 1} math-sum ?w) (?p = [:b ?w]))",
        "(view/html (?i :item/page ?p) (?i :a/n ?v) ({:of ?v :by 2} math-quotient ?w) (?i :r/n ?w) (?p = [:b ?w]))",
    ] {
        let refused = refusals(document);
        if !refused_at_check(&refused) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    for document in [
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/n ?r) (unless ({:of ?x :with 0} math-sum ?_n)) (unless ({:of ?_n :with 1} math-sum ?r)))",
        "(rule (deduce (?p :dst/any ?r)) (?p :a/n ?x) (?p :r/n ?r) (unless ({:of ?x :with 0} math-sum ?_n)) (unless ({:of ?_n :times 1} math-product ?r)))",
    ] {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Refused(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    let one = "(view/html (?i :item/page ?p) (?i :a/n ?v) (?i :r/n ?r) ({:of ?v :with 1} math-sum ?_n) ({:of ?_n :with 1} math-sum ?r) (?p = [:b ?r]))";
    let refused = refusals(one);
    if !refused.is_empty() {
        wrong.push(format!("{one}: {refused:?}"));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// C1/C2. A variable arithmetic makes, set equal by `=` to a read of
/// another number type, joins a natural sum with a `float` read: it is
/// either refused at the check or answers exactly (`3 + 1` is the stored
/// `4.0`, not `4.5`).
#[dialog_common::test]
async fn it_joins_a_made_variable_with_a_read_of_another_type_exactly_or_refuses() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/f2", "x:1", Value::Float(4.0)),
        ("xyz.a/n", "x:2", Value::UnsignedInt(3)),
        ("xyz.r/f2", "x:2", Value::Float(4.5)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/n ?x) (?p :r/f2 ?y) ({:of ?x :with 1} math-sum ?s) (?s = ?y)",
        "(?p :a/n ?x) (?p :r/f2 ?y) ({:of ?x :with 1} math-sum ?s) (?y = ?s)",
        "(?p :a/n ?x) (?p :r/f2 ?y) ({:of ?x :with 1} math-sum ?s) (?s = ?y)",
    ] {
        let read = asking(body);
        let refused = refusals(&read);
        if refused_at_check(&refused) {
            continue;
        }
        match answer(&mut notebook, &read).await {
            Ok(found) if found == set(&["x:1"]) => {}
            other => wrong.push(format!("{read}: accepted, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// C1. A `natural8` sum past `natural8`'s range answers no row, where it
/// must hold and when concluded into a `natural8` relation: `200 + 100`
/// is no `natural8`, neither the `44` it wraps to nor a `300` the
/// relation cannot hold.
#[dialog_common::test]
async fn it_answers_no_row_of_a_natural8_sum_past_its_range() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.r/n8", "x:1", Value::UnsignedInt(44)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
        ("xyz.r/n8", "x:2", Value::UnsignedInt(120)),
    ])
    .await?;
    let read = "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n8 ?x) (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r))";
    assert!(refusals(read).is_empty(), "{:?}", refusals(read));
    assert_eq!(
        answer(&mut notebook, read).await,
        Ok(set(&["x:2"])),
        "{read}"
    );
    Ok(())
}

/// C4 (over-refusal). A `natural8` sum concluded into a `natural8`
/// relation is arithmetic of one number type, accepted by the rule; past
/// the range it answers no row, neither the `300` the relation cannot
/// hold nor the `44` it wraps to.
#[dialog_common::test]
async fn it_concludes_a_natural8_sum_into_a_natural8_relation() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
    ])
    .await?;
    let rule = "(rule (deduce (?p :c/n8 ?r)) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?r))";
    assert!(refusals(rule).is_empty(), "{:?}", refusals(rule));
    notebook.submit(rule).await?;
    let found = rows(&mut notebook, "(?p :c/n8 ?v)").await;
    let found = found.map_err(|error| anyhow::anyhow!(error))?;
    assert!(
        found.iter().all(|row| !row.contains("300")),
        "a natural8 relation holds 300: {found:?}"
    );
    assert_eq!(subjects(&found), set(&["x:2"]), "{found:?}");
    Ok(())
}

/// C1. A difference of naturals is an integer, and arithmetic of it as
/// an integer answers exactly, nested infix and by name alike: `3 - 5 +
/// 1` is `-1`.
#[dialog_common::test]
async fn it_computes_on_an_integer_difference_of_naturals() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/i", "x:1", Value::SignedInt(-1)),
        ("xyz.a/n", "x:2", Value::UnsignedInt(3)),
        ("xyz.r/i", "x:2", Value::SignedInt(1)),
        ("xyz.a/n", "x:3", Value::UnsignedInt(7)),
        ("xyz.r/i", "x:3", Value::SignedInt(3)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/n ?x) (?p :r/i ?r) ({:of ?x :subtract 5} math-difference ?_n) ({:of ?_n :with 1} math-sum ?r)",
        "(?p :a/n ?x) (?p :r/i ?r) ({:of ?x :subtract 5} math-difference ?d) ({:of ?d :with 1} math-sum ?r)",
        "(?p :r/i ?r) ({:of ?d :with 1} math-sum ?r) ({:of ?x :subtract 5} math-difference ?d) (?p :a/n ?x)",
    ] {
        let read = asking(body);
        match answer(&mut notebook, &read).await {
            Ok(found) if found == set(&["x:1", "x:3"]) => {}
            other => wrong.push(format!("{read}: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// An operand `a` stored as a float, and a whole number `c`, of which `op`
/// in single floats, each operand rounded first, makes another number than
/// `op64` does: that number too, where an answer in singles would be told.
fn telling(op: fn(f32, f32) -> f32, op64: fn(f64, f64) -> f64) -> (f64, f64, f32) {
    for k in 1..20_000u32 {
        let a = f64::from(k) / 1000.0 + 0.0001;
        for c in [3.0f64, 7.0, 11.0] {
            let narrow = op(a as f32, c as f32);
            let wide = op64(a, c) as f32;
            if narrow != wide && narrow.is_finite() {
                return (a, c, narrow);
            }
        }
    }
    panic!("no telling operand found");
}

/// An infix operator, its engine name, and it on single and double floats.
type Op = (
    &'static str,
    &'static str,
    fn(f32, f32) -> f32,
    fn(f64, f64) -> f64,
);

/// C1. `float` arithmetic computes on each operand as it is stored, in
/// doubles, and answers exactly, a quotient as a sum or a product: by name,
/// infix, and under `unless` its complement. What the same arithmetic makes
/// in single floats is another number and is not met.
#[dialog_common::test]
async fn it_computes_float_arithmetic_on_operands_as_stored() -> Result<()> {
    let mut wrong = Vec::new();
    let ops: [Op; 3] = [
        ("/", "math-quotient", |a, b| a / b, |a, b| a / b),
        ("*", "math-product", |a, b| a * b, |a, b| a * b),
        ("+", "math-sum", |a, b| a + b, |a, b| a + b),
    ];
    for (_infix, name, op, op64) in ops {
        let (a, c, narrow) = telling(op, op64);
        let cell = match name {
            "math-quotient" => ":by",
            "math-product" => ":times",
            _ => ":with",
        };
        let mut notebook = notebook(&[
            ("xyz.a/f2", "x:1", Value::Float(a)),
            ("xyz.r/f2", "x:1", Value::Float(op64(a, c))),
            ("xyz.a/f2", "x:2", Value::Float(a)),
            ("xyz.r/f2", "x:2", Value::Float(f64::from(narrow))),
        ])
        .await?;
        let c = c as u64;
        let premises = "(?p :a/f2 ?x) (?p :r/f2 ?r)";
        for (formula, expected) in [
            (format!("({{:of ?x {cell} {c}}} {name} ?r)"), ["x:1"]),
            (
                format!("(unless ({{:of ?x {cell} {c}}} {name} ?r))"),
                ["x:2"],
            ),
        ] {
            let read = asking(&format!("{premises} {formula}"));
            let expected = set(&expected);
            match answer(&mut notebook, &read).await {
                Ok(found) if found == expected => {}
                other => wrong.push(format!(
                    "a = {a}, c = {c}: {read}: expected {expected:?}, {other:?}"
                )),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// C1/C4. A concept's field made by arithmetic is of the type the
/// arithmetic makes, and arithmetic of it in another select of that one
/// type is accepted and answers exactly: a natural sum's field plus one
/// is a natural, a natural quotient's field plus one a float. Of another
/// type, it is refused.
#[dialog_common::test]
#[ignore = "fails: #1067 (milestone 1.2)"]
async fn it_types_a_concept_field_made_by_arithmetic_as_what_it_makes() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/n", "x:1", Value::UnsignedInt(5)),
        ("xyz.r/f", "x:1", Value::Float(2.5)),
        ("xyz.r/f2", "x:1", Value::Float(5.0)),
    ])
    .await?;
    notebook
        .submit(
            "(concept :c/s :the xyz.c/s :as {:v any})
             (rule (deduce (?p :c/s {:v ?r})) (?p :a/n ?x) ({:of ?x :with 1} math-sum ?r))
             (rule (deduce (?p :c/q {:v ?r})) (?p :a/n ?x) ({:of ?x :by 2} math-quotient ?r))",
        )
        .await?;
    let mut wrong = Vec::new();
    for read in [
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :c/s {:v ?v}) (?p :r/n ?w) ({:of ?v :with 1} math-sum ?w))",
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :c/q {:v ?v}) (?p :r/f ?w) ({:of ?v :with 1} math-sum ?w))",
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&["x:1"]) => {}
            other => wrong.push(format!("{read}: {other:?}")),
        }
    }
    for read in [
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :c/s {:v ?v}) (?p :r/f2 ?w) ({:of ?v :with 1} math-sum ?w))",
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :c/q {:v ?v}) (?p :r/n ?w) ({:of ?v :with 1} math-sum ?w))",
    ] {
        if answer(&mut notebook, read).await.is_ok() {
            wrong.push(format!("{read}: accepted"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// C5 (the `=` side 51ca2b2 stopped asserting). A float quotient by a
/// float divisor a premise binds, `({:of ?x :by ?y} math-quotient ?r)`, still answers
/// exactly where it must hold, and a float zero divides nothing, as a
/// whole one does (#1690).
#[dialog_common::test]
async fn it_divides_floats_by_a_bound_float_divisor_exactly() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f", "x:1", Value::Float(3.0)),
        ("xyz.r/f", "x:1", Value::Float(1.5)),
        ("xyz.a/f", "x:2", Value::Float(3.0)),
        ("xyz.r/f", "x:2", Value::Float(1.0)),
        ("xyz.a/i", "x:1", Value::SignedInt(0)),
    ])
    .await?;
    notebook
        .submit(
            "(concept :b/f :the xyz.b/f :as float) (assert (x:1 :b/f 2.0)) (assert (x:2 :b/f 2.0))",
        )
        .await?;
    assert_eq!(
        answer(
            &mut notebook,
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) (?p :b/f ?y) (?p :r/f ?r) ({:of ?x :by ?y} math-quotient ?r))"
        )
        .await,
        Ok(set(&["x:1"]))
    );
    notebook
        .submit(
            "(concept :z/f :the xyz.z/f :as float) (assert (x:1 :z/f 0.0))
             (rule (deduce (?p :dst/any ?q)) (?p :a/f ?x) (?p :z/f ?y) ({:of ?x :by ?y} math-quotient ?q))",
        )
        .await?;
    let found = rows(&mut notebook, "(?p :dst/any ?v)")
        .await
        .map_err(|error| anyhow::anyhow!(error))?;
    assert!(found.is_empty(), "{found:?}");
    Ok(())
}

/// C2/C1. A sum accepted though concluded into a relation of another
/// number type (a natural sum into an integer, a `natural8` sum into a
/// natural) is either refused at the check or answers what the relation
/// holds: no integer relation answers a natural past `integer`'s range,
/// and a `natural8` sum past its range answers no row, as the same sum
/// read does.
#[dialog_common::test]
async fn it_concludes_a_sum_into_another_number_type_only_exactly() -> Result<()> {
    let big = u128::try_from(i128::MAX).expect("in range");
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(big)),
        ("xyz.a/n", "x:2", Value::UnsignedInt(3)),
        ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for (rule, read, expected) in [
        (
            "(rule (deduce (?p :c/i ?r)) (?p :a/n ?x) ({:of ?x :with 1} math-sum ?r))",
            "(?p :c/i ?v)",
            "x:2 4",
        ),
        (
            "(rule (deduce (?p :c/n ?r)) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?r))",
            "(?p :c/n ?v)",
            "x:2 120",
        ),
    ] {
        if refused_at_check(&refusals(rule)) {
            continue;
        }
        notebook.submit(rule).await?;
        let found = rows(&mut notebook, read).await;
        let ok = matches!(&found, Ok(rows) if rows.len() == 1
            && rows[0].contains(expected.split(' ').next().unwrap_or_default())
            && rows[0].contains(expected.split(' ').nth(1).unwrap_or_default()));
        if !ok {
            wrong.push(format!(
                "{rule} accepted; {read}: {found:?}, expected only {expected}"
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// C3. A peer's stored rule that reads a natural relation through a
/// `float` lens, its arithmetic of one type, written through the peer's
/// path (the rule as stored, not the checked notation), reads each number
/// through its own lens, as the guide's Numbers section says (guide/src/
/// facts.md, "### Numbers": a number is viewed through each type's lens):
/// the natural `3` is the `float` `3.0`, so the rule answers `5.0` for
/// x:1 and nothing for x:2. It is not set aside, and unrelated reads
/// answer as before (the maintainer, 2026-12-17: reads follow the guide).
#[dialog_common::test]
async fn it_reads_a_peers_rule_through_its_own_lenses() -> Result<()> {
    use dialog_notation::Step;
    use dialog_notation::phase;
    // The rule of one type as this build compiles it, its operand's
    // relation then swapped to a natural one: what a peer of another
    // build, or one bypassing the check, stores.
    let single = "(rule (deduce (?p :dst/any ?r)) (?p :a/f2 ?x) (?p :r/f2 ?r) ({:of ?x :with 2} math-sum ?r))";
    let mut relations = phase::Relations::new();
    let refused = phase::declare(
        &phase::read(&format!("{CLAIMS}\n{single}"))?,
        &mut relations,
    );
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let mut stored = None;
    for form in phase::read(single)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let primitive = phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Deduce(rule) = step {
                stored = Some(rule.rule);
            }
        }
    }
    let stored = stored.ok_or_else(|| anyhow::anyhow!("no rule compiled"))?;
    let json = serde_json::to_string(&stored)?;
    anyhow::ensure!(json.contains("xyz.a/f2"), "{json}");
    let mixed: dialog_query::DeductiveRule =
        serde_json::from_str(&json.replace("xyz.a/f2", "xyz.a/n"))?;

    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/f2", "x:1", Value::Float(5.0)),
        ("xyz.a/n", "x:2", Value::UnsignedInt(3)),
        ("xyz.r/f2", "x:2", Value::Float(5.5)),
        ("xyz.a/i", "x:9", Value::SignedInt(-7)),
    ])
    .await?;
    let rule = mixed.clone();
    notebook
        .branch
        .transact(|transaction| {
            let rule = rule.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(rule)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;

    // Unrelated reads answer as before.
    assert_eq!(
        answer(&mut notebook, "(?p :a/i ?x)").await,
        Ok(set(&["x:9"]))
    );
    // What the stored rule answers, and whether it is set aside.
    let derived = rows(&mut notebook, "(?p :dst/any ?v)").await;
    let predicate: dialog_query::ConceptDescriptor =
        serde_json::from_value(serde_json::json!({ "with": {
            "concept": { "the": "dialog.rule/quarantined", "as": "entity:" }
        }}))?;
    let mut terms = dialog_query::Parameters::new();
    terms.insert(
        "this".to_string(),
        dialog_query::Term::<dialog_query::types::Any>::var("this"),
    );
    terms.insert(
        "concept".to_string(),
        dialog_query::Term::<dialog_query::types::Any>::var("concept"),
    );
    let quarantined = notebook
        .branch
        .select(dialog_query::ConceptQuery { predicate, terms })
        .perform(&notebook.operator)
        .try_vec()
        .await?;
    let set_aside: Vec<_> = quarantined
        .iter()
        .filter_map(|row| row.get::<dialog_query::Entity>("this").ok())
        .collect();
    assert!(
        !set_aside.contains(&mixed.this()),
        "the peer's rule is set aside: {set_aside:?}"
    );
    let derived = derived.map_err(|error| anyhow::anyhow!(error))?;
    assert_eq!(subjects(&derived), set(&["x:1"]), "{derived:?}");
    assert!(derived[0].contains("5.0"), "{derived:?}");
    Ok(())
}

/// The rule of one type `single` compiles to under [`CLAIMS`], each
/// `(from, to)` relation in it then swapped: what a peer of another
/// build, or one bypassing the check, stores.
fn stored_as_a_peer(single: &str, swaps: &[(&str, &str)]) -> Result<dialog_query::DeductiveRule> {
    use dialog_notation::Step;
    use dialog_notation::phase;
    let mut relations = phase::Relations::new();
    let refused = phase::declare(
        &phase::read(&format!("{CLAIMS}\n{single}"))?,
        &mut relations,
    );
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let mut stored = None;
    for form in phase::read(single)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let primitive = phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Deduce(rule) = step {
                stored = Some(rule.rule);
            }
        }
    }
    let stored = stored.ok_or_else(|| anyhow::anyhow!("no rule compiled"))?;
    let mut json = serde_json::to_string(&stored)?;
    for (from, to) in swaps {
        anyhow::ensure!(json.contains(from), "{json}");
        json = json.replace(from, to);
    }
    Ok(serde_json::from_str(&json)?)
}

/// C3. A peer's stored rule summing two reads through a natural lens,
/// one of them over a relation the replica claims as `any`, sees each
/// number as the guide's Numbers section says (guide/src/facts.md, "###
/// Numbers": "A fraction is always rounded down"): the `0.5` read through
/// natural is `0`, so x:1 answers `3 + 0 = 3`, and x:2 `3 + 2 = 5` (the
/// maintainer, 2026-12-17: reads follow the guide).
#[dialog_common::test]
async fn it_sums_a_peers_any_read_through_its_natural_lens() -> Result<()> {
    let mixed = stored_as_a_peer(
        "(rule (deduce (?p :dst/any ?r)) (?p :a/n ?x) (?p :r/n ?y) ({:of ?x :with ?y} math-sum ?r))",
        &[("xyz.r/n", "xyz.a/any")],
    )?;
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.a/any", "x:1", Value::Float(0.5)),
        ("xyz.a/n", "x:2", Value::UnsignedInt(3)),
        ("xyz.a/any", "x:2", Value::UnsignedInt(2)),
    ])
    .await?;
    notebook
        .branch
        .transact(|transaction| {
            let rule = mixed.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(rule)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let derived = rows(&mut notebook, "(?p :dst/any ?v)")
        .await
        .map_err(|error| anyhow::anyhow!(error))?;
    let mut found = derived.clone();
    found.sort();
    assert_eq!(
        found,
        ["(x:1 :dst/any 3)", "(x:2 :dst/any 5)"],
        "{derived:?}"
    );
    Ok(())
}

/// C1/C4 (pins of the engine's changes this round). A difference of
/// naturals read into an integer, or compared with a number written out,
/// answers exactly where it must hold and its complement under `unless`;
/// an integer and a float difference compared with a number written out
/// answer as before; a concept whose field arithmetic makes answers it.
#[dialog_common::test]
async fn it_answers_differences_and_a_made_field_exactly() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/i", "x:1", Value::SignedInt(-2)),
        ("xyz.a/n", "x:2", Value::UnsignedInt(9)),
        ("xyz.r/i", "x:2", Value::SignedInt(-2)),
        ("xyz.a/i", "x:1", Value::SignedInt(7)),
        ("xyz.a/i", "x:2", Value::SignedInt(-7)),
        ("xyz.a/f", "x:1", Value::Float(2.5)),
        ("xyz.a/f", "x:2", Value::Float(3.5)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/i ?r) ({:of ?x :subtract 5} math-difference ?r))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/i ?r) ({:of ?x :subtract 5} math-difference ?r))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/i ?r) (unless ({:of ?x :subtract 5} math-difference ?r)))",
            set(&["x:2"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/i ?r) (unless ({:of ?x :subtract 5} math-difference ?r)))",
            set(&["x:2"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) ({:of ?x :subtract 5} math-difference 4))",
            set(&["x:2"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (unless ({:of ?x :subtract 5} math-difference 4)))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/i ?x) ({:of ?x :subtract 5} math-difference 2))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/i ?x) ({:of ?x :subtract 5} math-difference -12))",
            set(&["x:2"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/f ?x) ({:of ?x :subtract 0.5} math-difference 2))",
            set(&["x:1"]),
        ),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == expected => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    notebook
        .submit(
            "(concept :c/s :the xyz.c/s :as {:v any})
                 (rule (deduce (?p :c/s {:v ?r})) (?p :a/n ?x) ({:of ?x :with 1} math-sum ?r))",
        )
        .await?;
    for (read, expected) in [
        ("(?p :c/s {:v 4})", set(&["x:1"])),
        ("(?p :c/s {:v 10})", set(&["x:2"])),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == expected => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
