//! A read of a claim of `any` gives each number as it is stored, whatever
//! type another read gives its variable (#1081): a row is in a join or in the
//! `unless` of the same two reads, never in both.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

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

/// A notebook holding `claims` and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
async fn notebook(claims: &str, facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(claims).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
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
    Ok(notebook)
}

/// One number under two relations, read through each pair of number types: a
/// subject the join finds is hidden by the `unless` of the same reads, and one
/// it does not find is kept, over a stored relation and a derived one.
#[dialog_common::test]
async fn it_leaves_no_row_in_a_join_and_in_its_unless() -> Result<()> {
    let numbers = [
        ("x:1", Value::Float(4.3)),
        ("x:2", Value::Float(3.0)),
        ("x:3", Value::UnsignedInt(3)),
        ("x:4", Value::UnsignedInt(9_007_199_254_740_993)),
    ];
    let mut wrong = Vec::new();
    for read in ["float", "natural", "integer", "any"] {
        for hidden in ["float", "natural", "integer", "any"] {
            let claims = format!(
                "(claim (:a/v {read}) :xyz.a/v) (claim (:u/v {hidden}) :xyz.u/v) \
                 (claim (:d/v any) :xyz.d/v) (deduce (?p :d/v ?v) (?p :u/v ?v))"
            );
            let facts: Vec<_> = numbers
                .iter()
                .flat_map(|(of, is)| ["xyz.a/v", "xyz.u/v"].map(|the| (the, *of, is.clone())))
                .collect();
            let mut notebook = notebook(&claims, &facts).await?;
            for over in [":u/v", ":d/v"] {
                let mut said = Vec::new();
                for body in [
                    "(?p :a/v ?v)",
                    "(?p :a/v ?v) (?p OVER ?v)",
                    "(?p :a/v ?v) (unless (?p OVER ?v))",
                ] {
                    let body = body.replace("OVER", over);
                    let (found, _) = notebook.submit(&format!("(select {body})")).await?;
                    said.push(subjects(&found));
                }
                let kept: BTreeSet<String> = said[0].difference(&said[1]).cloned().collect();
                if said[0].len() != numbers.len() || said[2] != kept {
                    wrong.push(format!("{read} and {over} {hidden}: {said:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A stored number that a claim's type rounds meets an `any` read of it as the
/// number stored: `4.3` is not the natural `4`, nor `2^53 + 1` the float below
/// it. A join finds a row or its `unless` keeps it, never both, in each order
/// of the premises, through a variable of each read tied by `=`, and in a
/// select, a `deduce` and a `concept` (#1081).
#[dialog_common::test]
async fn it_meets_an_any_read_by_the_number_stored() -> Result<()> {
    let claims = "(claim (:a/n natural) :xyz.a/n) (claim (:a/f float) :xyz.a/f) \
                  (claim (:a/u any) :xyz.a/u) (claim (:a/t text) :xyz.a/t)";
    let past = Value::UnsignedInt(9_007_199_254_740_993);
    let mut facts = Vec::new();
    for (of, is) in [
        ("x:1", Value::Float(4.3)),
        ("x:2", Value::Float(4.0)),
        ("x:3", Value::UnsignedInt(4)),
        ("x:4", past),
    ] {
        for the in ["xyz.a/n", "xyz.a/f", "xyz.a/u"] {
            facts.push((the, of, is.clone()));
        }
        facts.push(("xyz.a/t", of, Value::String("t".into())));
    }
    let mut notebook = notebook(claims, &facts).await?;
    let mut wrong = Vec::new();
    let mut at = 0;
    for (typed, met) in [
        (":a/n", ["x:2", "x:3", "x:4"]),
        (":a/f", ["x:1", "x:2", "x:3"]),
    ] {
        let met: BTreeSet<String> = met.map(String::from).into();
        let all: BTreeSet<String> = (1..5).map(|at| format!("x:{at}")).collect();
        let left: BTreeSet<String> = all.difference(&met).cloned().collect();
        for (body, expected) in [
            (format!("(?p {typed} ?x) (?p :a/u ?x)"), &met),
            (format!("(?p :a/u ?x) (?p {typed} ?x)"), &met),
            (format!("(?p {typed} ?x) (?p :a/u ?y) (?x = ?y)"), &met),
            (format!("(?p :a/u ?y) (?p {typed} ?x) (?y = ?x)"), &met),
            (
                format!("(?p :a/t ?t) (?p :a/u (option ?x)) (?p {typed} ?x)"),
                &met,
            ),
            (
                format!("(?p :a/t ?t) (?p {typed} (option ?x)) (?p :a/u ?x)"),
                &met,
            ),
            (format!("(?p {typed} ?x) (unless (?p :a/u ?x))"), &left),
            (format!("(?p :a/u ?x) (unless (?p {typed} ?x))"), &left),
            (
                format!("(?p {typed} ?x) (?p :a/u ?y) (unless (?x = ?y))"),
                &left,
            ),
        ] {
            at += 1;
            let (_, said) = notebook
                .submit(&format!(
                    "(claim (:r{at}/x any) :xyz.r{at}/x) (deduce (?p :r{at}/x ?x) {body}) \
                     (claim (:c{at}/x any) :xyz.c{at}/x) (concept (?p :c{at}/k {{:x ?x}}) {body})"
                ))
                .await?;
            if let Some(refused) = said.iter().find_map(|said| said.refusal.as_ref()) {
                wrong.push(format!("{body}: {refused:?}"));
                continue;
            }
            for read in [
                format!("(select {body})"),
                format!("(select (?p :r{at}/x ?x))"),
                format!("(select (?p :c{at}/k {{:x ?x}}))"),
            ] {
                let (found, said) = notebook.submit(&read).await?;
                if said.iter().any(|said| said.refusal.is_some()) || subjects(&found) != *expected {
                    wrong.push(format!("{read}  <- {body}: {found:?} {said:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
