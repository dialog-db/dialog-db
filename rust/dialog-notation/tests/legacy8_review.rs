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
(concept :a/n32 :the xyz.a/n32 :as natural32)
(concept :a/n64 :the xyz.a/n64 :as natural64)
(concept :a/i16 :the xyz.a/i16 :as integer16)
(concept :a/i32 :the xyz.a/i32 :as integer32)
(concept :a/i64 :the xyz.a/i64 :as integer64)
(concept :c/n32 :the xyz.c/n32 :as natural32)
(concept :c/n64 :the xyz.c/n64 :as natural64)
(concept :c/i16 :the xyz.c/i16 :as integer16)
(concept :c/i32 :the xyz.c/i32 :as integer32)
(concept :c/i64 :the xyz.c/i64 :as integer64)
(concept :any/n16 :the xyz.c/n16 :as any)
(concept :any/n32 :the xyz.c/n32 :as any)
(concept :any/n64 :the xyz.c/n64 :as any)
(concept :any/i8 :the xyz.c/i8 :as any)
(concept :any/i16 :the xyz.c/i16 :as any)
(concept :any/i32 :the xyz.c/i32 :as any)
(concept :any/i64 :the xyz.c/i64 :as any)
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

/// `body` written as a rule of `kind`, concluding or writing `head`: a
/// `deduce` in short, or the core `induce` that asserts or retracts it.
fn written(kind: &str, head: &str, body: &str) -> String {
    match kind {
        "deduce" => format!("(deduce {{:when #{{{body}}} :assert #{{{head}}}}})"),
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
        "(rule (deduce (?p :c/n8 ?r)) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s))",
        "(rule (deduce (?p :c/n ?r)) (?p :a/n ?x) (?r = ?t) ({:of ?x :with 1} math-sum ?t))",
        "(rule (deduce (?p :c/f2 ?r)) (?p :a/n ?x) ({:of ?x :by 2} math-quotient ?s) (?r = ?s))",
        "(rule (deduce (?p :dst/any ?r)) (?p :a/n8 ?x) ({:of ?x :with 1} math-sum ?s) (?r = ?s))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?p :r/n ?a) (?a = ?b) ({:of ?x :with 1} math-sum ?b))",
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
        let document = asking(body);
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
        let rule = format!("(rule (deduce (?p :{to} ?r)) (?p :{read_claim} ?x) {formula})");
        let refused = refusals(&rule);
        if !refused.is_empty() {
            wrong.push(format!("{rule}: refused {refused:?}"));
            continue;
        }
        notebook.submit(&rule).await?;
        for read in [
            format!("(?p :{to} ?v)"),
            format!("(?p :{any} ?v)"),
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
                                ({:of ?x :with 10000} math-sum ?r)
                                (unless (?p :c/i16 _))}
                      :assert #{(?p :c/i16 ?r)}})",
            vec!["(?p :c/i16 ?v)", "(?p :any/i16 ?v)"],
            "10006",
        ),
        (
            "(induce {:when   #{(?p :a/n8 ?x)
                                ({:of ?x :times 2} math-product ?r)
                                (unless (?p :c/rec _))}
                      :assert #{(?p :c/rec {:v ?r})}})",
            vec!["(?p :c/rec ?v)"],
            "12",
        ),
        (
            "(rule (deduce (?p :c/n8 ?r)) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?s) (?r = ?s))",
            vec!["(?p :c/n8 ?v)", "(?p :c/n8-any ?v)"],
            "106",
        ),
        (
            "(induce {:when   #{(?p :a/n8 ?x)
                                ({:of ?x :with 100} math-sum ?s)
                                (?s = ?r)
                                (unless (?p :c/n8 _))}
                      :assert #{(?p :c/n8 ?r)}})",
            vec!["(?p :c/n8 ?v)", "(?p :c/n8-any ?v)"],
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
            "(concept :c/z :the xyz.c/z :as {:v any})",
            vec!["(x:1 :c/z {:v 300})", "(x:2 :c/z {:v 106})"],
        ),
        (
            "(concept :c/z :the xyz.c/z :as {:v natural8})",
            vec!["(x:2 :c/z {:v 106})"],
        ),
    ] {
        let mut notebook = notebook(&[
            ("xyz.a/n8", "x:1", Value::UnsignedInt(200)),
            ("xyz.a/n8", "x:2", Value::UnsignedInt(6)),
        ])
        .await?;
        let concept =
            "(rule (deduce (?p :c/z {:v ?r})) (?p :a/n8 ?x) ({:of ?x :with 100} math-sum ?r))";
        notebook.submit(&format!("{claim} {concept}")).await?;
        let mut found = rows(&mut notebook, "(?p :c/z ?v)")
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
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n8 ?x) (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n8 ?x) (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?r])) (?p :r/n8 ?r) ({:of ?x :with 100} math-sum ?r) (?p :a/n8 ?x))",
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n8 ?x) (?p :r/n8 ?r) (unless ({:of ?x :with 100} math-sum ?r)))",
            set(&["x:2"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n8 ?x) (?p :r/n8 ?r) (unless ({:of ?x :with 100} math-sum ?r)))",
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
