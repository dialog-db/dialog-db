//! Review probes of round 8 of the legacy number slice: a formula's
//! result is typed by where it flows, through `=` ties and into a view's
//! sends, and reads tied by `=` are merged (class 1); a conclusion or a
//! write past its head's sized number type is nothing, for every reader
//! and every width (class 2).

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
(claim (:a/n natural) :xyz.a/n)
(claim (:a/n8 natural8) :xyz.a/n8)
(claim (:a/i integer) :xyz.a/i)
(claim (:a/f float) :xyz.a/f)
(claim (:a/f2 float) :xyz.a/f2)
(claim (:a/any any) :xyz.a/any)
(claim (:r/n natural) :xyz.r/n)
(claim (:r/n8 natural8) :xyz.r/n8)
(claim (:r/i integer) :xyz.r/i)
(claim (:r/f float) :xyz.r/f)
(claim (:r/f2 float) :xyz.r/f2)
(claim (:a/n16 natural16) :xyz.a/n16)
(claim (:a/i8 integer8) :xyz.a/i8)
(claim (:b/f2 float) :xyz.b/f2)
(claim (:c/n8 natural8) :xyz.c/n8)
(claim (:c/n16 natural16) :xyz.c/n16)
(claim (:c/n natural) :xyz.c/n)
(claim (:c/i integer) :xyz.c/i)
(claim (:c/i8 integer8) :xyz.c/i8)
(claim (:c/f float) :xyz.c/f)
(claim (:c/f2 float) :xyz.c/f2)
(claim (:c/n8-any any) :xyz.c/n8)
(claim (:a/n32 natural32) :xyz.a/n32)
(claim (:a/n64 natural64) :xyz.a/n64)
(claim (:a/i16 integer16) :xyz.a/i16)
(claim (:a/i32 integer32) :xyz.a/i32)
(claim (:a/i64 integer64) :xyz.a/i64)
(claim (:c/n32 natural32) :xyz.c/n32)
(claim (:c/n64 natural64) :xyz.c/n64)
(claim (:c/i16 integer16) :xyz.c/i16)
(claim (:c/i32 integer32) :xyz.c/i32)
(claim (:c/i64 integer64) :xyz.c/i64)
(claim (:any/n16 any) :xyz.c/n16)
(claim (:any/n32 any) :xyz.c/n32)
(claim (:any/n64 any) :xyz.c/n64)
(claim (:any/i8 any) :xyz.c/i8)
(claim (:any/i16 any) :xyz.c/i16)
(claim (:any/i32 any) :xyz.c/i32)
(claim (:any/i64 any) :xyz.c/i64)
(claim (:c/rec {:v natural8}) :xyz.c/rec)
(claim (:c/recn {:v natural}) :xyz.c/recn)
(claim (:c/k {:v natural}) :xyz.c/k)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(claim (:app/n {:n natural}) :xyz.app/n)
(claim (:app/n8 {:n natural8}) :xyz.app/n8)
(claim (:dst/any any) :xyz.dst/any)
(claim (:item/page {:html any}) :xyz.item/page)"#;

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
            row.trim_start_matches('(')
                .split_whitespace()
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
        "deduce" => format!("(deduce {head} {body})"),
        write => format!("(induce {{:when #{{{body}}} :{write} #{{{head}}}}})"),
    }
}

/// Class 1. What arithmetic makes, tied by `=` (either direction, a
/// chain, a tie written before the formula) to a variable written into
/// a field of another number type, or sent into a command's field of
/// another type, is refused at the check, in a `deduce`, an `assert` and
/// a `retract`.
#[dialog_common::test]
fn it_refuses_a_result_tied_into_another_number_type() {
    let mut wrong = Vec::new();
    for (head, body) in [
        (
            "(?p :c/n ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s)",
        ),
        (
            "(?p :c/n ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?s = ?r)",
        ),
        (
            "(?p :c/n ?r)",
            "(?r = ?t) (?t = ?s) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s)",
        ),
        (
            "(?p :c/n ?r)",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?u) (?t = ?u) (?r = ?t)",
        ),
        (
            "(?p :c/i ?r)",
            "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s)",
        ),
        (
            "(?p :c/i8 ?r)",
            "(?p :a/i16 ?x) ({:of ?x :subtract 1} math-difference ?s) (?r = ?s)",
        ),
        (
            "(?p :c/n ?r)",
            "(?p :a/f2 ?x) ({:of ?x :times 2} math-product ?s) (?s = ?r)",
        ),
        (
            "(?p :c/recn {:v ?r})",
            "(?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s)",
        ),
        (
            "(?p :c/rec {:v ?r})",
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
        "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?n = ?s))",
        "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n8 ?x) (?n = ?s) ({:of ?x :with 1} math-sum ?s))",
        "(view/html (?p :app/page [:h1 {:onclick (:app/n8! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n ?x) ({:of ?x :with 1} math-sum ?s) (?s = ?n))",
        "(view/html (?p :app/page [:div [:h1 {:onclick (:app/n! {:n ?n})} ?t]]) (?p :app/title ?t) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?n))",
    ] {
        let refused = refusals(document);
        if !refused_at_check(&refused) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Class 1 (nothing correct refused). Ties between variables of one
/// number type, and a result tied into a field of its own type, are
/// accepted.
#[dialog_common::test]
fn it_accepts_a_result_tied_into_its_own_number_type() {
    let mut wrong = Vec::new();
    for document in [
        "(deduce (?p :c/n8 ?r) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s))",
        "(deduce (?p :c/n ?r) (?p :a/n ?x) (?r = ?t) ({:of ?x :with 1} math-sum ?t))",
        "(deduce (?p :c/f2 ?r) (?p :a/n ?x) ({:of ?x :by 2} math-quotient ?s) (?r = ?s))",
        "(deduce (?p :dst/any ?r) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s))",
        "(select (?p :a/n ?x) (?p :r/n ?a) (?a = ?b) ({:of ?x :with 1} math-sum ?b))",
        "(view/html (?p :app/page [:h1 {:onclick (:app/n8! {:n ?n})} ?t]) (?p :app/title ?t) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?n = ?s))",
    ] {
        let refused = refusals(document);
        if !refused.is_empty() {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Class 1, G6. Arithmetic of a variable tied by `=`, directly, reversed
/// or along a chain, to reads of two number types is refused at the
/// check, by infix and by name alike.
#[dialog_common::test]
fn it_refuses_arithmetic_of_a_tie_of_two_number_types() {
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/f ?x) (?p :r/f ?a) (?p :r/n ?b) (?a = ?b) ({:of ?x :with 1} math-sum ?a)",
        "(?p :a/f ?x) (?p :r/f ?a) (?p :r/n ?b) (?b = ?a) ({:of ?x :with 1} math-sum ?a)",
        "(?p :a/f ?x) (?p :r/f ?a) (?p :r/n ?b) (?a = ?c) (?c = ?b) ({:of ?x :with 1} math-sum ?a)",
        "(?p :a/f ?x) (?c = ?b) ({:of ?x :with 1} math-sum ?a) (?p :r/f ?a) (?a = ?c) (?p :r/n ?b)",
        "(?p :a/n ?x) (?p :r/n ?a) (?p :r/i ?b) (?a = ?b) ({:of ?a :with 1} math-sum ?r)",
        "(?p :a/n8 ?x) (?p :a/n ?y) (?x = ?y) ({:of ?x :with 1} math-sum ?r)",
    ] {
        let document = format!("(select {body})");
        let refused = refusals(&document);
        if !refused_at_check(&refused) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Class 2. A sum or difference of each sized natural and integer width
/// past its range, concluded into a field of that width, concludes
/// nothing for any reader: through the field's own type and through an
/// `any` claim over the same relation. The row in range concludes its
/// value.
#[dialog_common::test]
async fn it_concludes_nothing_past_any_sized_width() -> Result<()> {
    let mut wrong = Vec::new();
    for (from, to, any, past, inside, formula, in_range) in [
        (
            "xyz.a/n16",
            "c/n16",
            "any/n16",
            Value::UnsignedInt(60000),
            Value::UnsignedInt(6),
            "({:of ?x :with 10000} math-sum ?r)",
            "10006",
        ),
        (
            "xyz.a/n32",
            "c/n32",
            "any/n32",
            Value::UnsignedInt(4_000_000_000),
            Value::UnsignedInt(6),
            "({:of ?x :with 1000000000} math-sum ?r)",
            "1000000006",
        ),
        (
            "xyz.a/n64",
            "c/n64",
            "any/n64",
            Value::UnsignedInt(u128::from(u64::MAX)),
            Value::UnsignedInt(6),
            "({:of ?x :with 1} math-sum ?r)",
            "7",
        ),
        (
            "xyz.a/i8",
            "c/i8",
            "any/i8",
            Value::SignedInt(-100),
            Value::SignedInt(6),
            "({:of ?x :subtract 100} math-difference ?r)",
            "-94",
        ),
        (
            "xyz.a/i16",
            "c/i16",
            "any/i16",
            Value::SignedInt(30000),
            Value::SignedInt(6),
            "({:of ?x :with 10000} math-sum ?r)",
            "10006",
        ),
        (
            "xyz.a/i32",
            "c/i32",
            "any/i32",
            Value::SignedInt(-2_000_000_000),
            Value::SignedInt(6),
            "({:of ?x :subtract 1000000000} math-difference ?r)",
            "-999999994",
        ),
        (
            "xyz.a/i64",
            "c/i64",
            "any/i64",
            Value::SignedInt(i128::from(i64::MAX)),
            Value::SignedInt(6),
            "({:of ?x :times 2} math-product ?r)",
            "12",
        ),
    ] {
        let read_claim = from.trim_start_matches("xyz.");
        let mut notebook = notebook(&[(from, "x:1", past), (from, "x:2", inside)]).await?;
        let rule = format!("(deduce (?p :{to} ?r) (?p :{read_claim} ?x) {formula})");
        let refused = refusals(&rule);
        if !refused.is_empty() {
            wrong.push(format!("{rule}: refused {refused:?}"));
            continue;
        }
        notebook.submit(&rule).await?;
        for read in [
            format!("(select (?p :{to} ?v))"),
            format!("(select (?p :{any} ?v))"),
        ] {
            match rows(&mut notebook, &read).await {
                Ok(found)
                    if found.len() == 1
                        && found[0].contains("x:2")
                        && found[0].contains(in_range) => {}
                other => wrong.push(format!("{rule}: {read}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Class 2 through a write and a record. An `assert` rule writing a sized
/// result past its range writes nothing any reader sees; a record field
/// of `natural8` concludes and writes nothing past it; a sum written
/// through a tie concludes nothing past it either.
#[dialog_common::test]
async fn it_writes_nothing_past_a_sized_range_by_any_path() -> Result<()> {
    let mut wrong = Vec::new();
    for (rule, reads, expected) in [
        (
            "(induce {:when   #{(?p :a/i16 ?x)
                                ({:of ?x :with 10000} math-sum ?r)}
                      :assert #{(?p :c/i16 ?r)}})",
            vec!["(select (?p :c/i16 ?v))", "(select (?p :any/i16 ?v))"],
            "10006",
        ),
        (
            "(induce {:when   #{(?p :a/n8 ?x)
                                ({:of ?x :times 2} math-product ?r)}
                      :assert #{(?p :c/rec {:v ?r})}})",
            vec!["(select (?p :c/rec ?v))"],
            "12",
        ),
        (
            "(deduce (?p :c/n8 ?r) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?s) (?r = ?s))",
            vec!["(select (?p :c/n8 ?v))", "(select (?p :c/n8-any ?v))"],
            "106",
        ),
        (
            "(induce {:when   #{(?p :a/n8 ?x)
                                ({:of ?x :with 100} math-sum ?s)
                                (?s = ?r)}
                      :assert #{(?p :c/n8 ?r)}})",
            vec!["(select (?p :c/n8 ?v))", "(select (?p :c/n8-any ?v))"],
            "106",
        ),
    ] {
        let mut notebook = notebook(&[
            ("xyz.a/i16", "x:1", Value::SignedInt(30000)),
            ("xyz.a/i16", "x:2", Value::SignedInt(6)),
            ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
            ("xyz.a/n8", "x:2", Value::UnsignedInt(6)),
        ])
        .await?;
        let refused = refusals(rule);
        if !refused.is_empty() {
            wrong.push(format!("{rule}: refused {refused:?}"));
            continue;
        }
        notebook.submit(rule).await?;
        for read in reads {
            match rows(&mut notebook, read).await {
                Ok(found)
                    if found.len() == 1
                        && found[0].contains("x:2")
                        && found[0].contains(expected) => {}
                other => wrong.push(format!("{rule}: {read}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Class 2, a concept. A field claimed as `any` holds what arithmetic makes
/// of a sized number whole: `200` read as a `natural8` and `100` are `300`
/// (#1785). A claim that declares the field a `natural8` holds nothing past
/// the range.
#[dialog_common::test]
async fn it_concludes_a_sized_operands_sum_whole_in_a_field_of_any() -> Result<()> {
    for (claim, expected) in [
        (
            "(claim (:c/z {:v any}) :xyz.c/z)",
            vec!["(x:1 :c/z {:v 300})", "(x:2 :c/z {:v 106})"],
        ),
        (
            "(claim (:c/z {:v natural8}) :xyz.c/z)",
            vec!["(x:2 :c/z {:v 106})"],
        ),
    ] {
        let mut notebook = notebook(&[
            ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
            ("xyz.a/n8", "x:2", Value::UnsignedInt(6)),
        ])
        .await?;
        let concept = "(concept (?p :c/z {:v ?r}) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?r))";
        notebook.submit(&format!("{claim} {concept}")).await?;
        let mut found = rows(&mut notebook, "(select (?p :c/z ?v))")
            .await
            .map_err(|error| anyhow::anyhow!(error))?;
        found.sort();
        assert_eq!(found, expected, "{claim}");
    }
    Ok(())
}

/// Regression pins: sized arithmetic in range, by name and infix, where
/// it must hold and under `unless`, compared with sized reads, answers as
/// before the sized heads: `natural8` `20 + 100` is the stored `120`, and
/// `unless` of it is the other row.
#[dialog_common::test]
async fn it_answers_sized_arithmetic_in_range_as_before() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n8", "x:1", Value::UnsignedInt(20)),
        ("xyz.r/n8", "x:1", Value::UnsignedInt(120)),
        ("xyz.a/n8", "x:2", Value::UnsignedInt(20)),
        ("xyz.r/n8", "x:2", Value::UnsignedInt(121)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            "(select (?p :a/n8 ?x) (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r))",
            set(&["x:1"]),
        ),
        (
            "(select (?p :a/n8 ?x) (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r))",
            set(&["x:1"]),
        ),
        (
            "(select (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r) (?p :a/n8 ?x))",
            set(&["x:1"]),
        ),
        (
            "(select (?p :a/n8 ?x) (?p :r/n8 ?r) (unless ({:of ?x :with 100} math-sum ?r)))",
            set(&["x:2"]),
        ),
        (
            "(select (?p :a/n8 ?x) (?p :r/n8 ?r) (unless ({:of ?x :with 100} math-sum ?r)))",
            set(&["x:2"]),
        ),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == expected => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
