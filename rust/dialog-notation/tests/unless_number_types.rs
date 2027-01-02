//! Two reads of one number, each claimed by a number type of its own: an
//! `unless` hides the same rows over few rows as over many, and a join
//! answers alike in every form (#1211, #1142).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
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

/// One number under both relations of each entity. An `unless` is evaluated a
/// row at a time over 15 rows and in bulk over 16, and hides all of them or
/// none either way: what the join of the same two reads finds is hidden, and
/// the rest kept (#1081).
#[dialog_common::test]
async fn it_hides_the_same_rows_over_few_as_over_many() -> Result<()> {
    let mut wrong = Vec::new();
    for value in [
        Value::Float(4.3),
        Value::Float(3.0),
        Value::UnsignedInt(3),
        Value::UnsignedInt(9_007_199_254_740_993),
    ] {
        for read in ["float", "natural", "integer", "any"] {
            for hidden in ["float", "natural", "integer", "any"] {
                let claims = format!(
                    "(concept :a/v :the xyz.a/v :as {read}) (concept :u/v :the xyz.u/v :as {hidden}) \
                     (concept :d/v :the xyz.d/v :as any) (rule (deduce (?p :d/v ?v)) (?p :u/v ?v))"
                );
                for over in [":u/v", ":d/v"] {
                    let mut said = Vec::new();
                    for rows in [15, 16] {
                        let names: Vec<String> = (0..rows).map(|at| format!("e:{at}")).collect();
                        let facts: Vec<(&str, &str, Value)> = names
                            .iter()
                            .flat_map(|name| {
                                [
                                    ("xyz.a/v", name.as_str(), value.clone()),
                                    ("xyz.u/v", name.as_str(), value.clone()),
                                ]
                            })
                            .collect();
                        let mut notebook = notebook(&claims, &facts).await?;
                        for read in [
                            "(?p :a/v ?v)".to_string(),
                            format!(
                                "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/v ?v) (?p {over} ?v))"
                            ),
                            format!(
                                "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/v ?v) (unless (?p {over} ?v)))"
                            ),
                        ] {
                            let (found, _) = notebook.submit(&read).await?;
                            said.push(subjects(&found).len());
                        }
                    }
                    // All, joined and kept, of 15 rows and then of 16.
                    let consistent = (0..3).all(|at| match said[at] {
                        0 => said[at + 3] == 0,
                        15 => said[at + 3] == 16,
                        _ => false,
                    });
                    if !consistent || said[1] + said[2] != said[0] {
                        wrong.push(format!("{value:?} {read} unless {over} {hidden}: {said:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The two joins of #1142 answer one set of rows in a select, a `deduce` and
/// a rule: a number is met by its value, `2.5` is not the `2` beside it, and
/// a number that is missing is not the `6` beside it.
#[dialog_common::test]
async fn it_joins_two_number_types_alike_in_every_form() -> Result<()> {
    let claims = "(concept :a/s :the xyz.a/s :as float) (concept :a/i :the xyz.a/i :as integer) \
                  (concept :a/u :the xyz.a/u :as any) (concept :d/v :the xyz.d/v :as any) (concept :a/t :the xyz.a/t :as text)";
    let facts = [
        ("xyz.a/s", "x:1", Value::Float(3.0)),
        ("xyz.a/i", "x:1", Value::UnsignedInt(3)),
        ("xyz.a/u", "x:1", Value::UnsignedInt(3)),
        ("xyz.a/s", "x:4", Value::Float(3.5)),
        ("xyz.a/i", "x:4", Value::UnsignedInt(3)),
        ("xyz.a/s", "x:5", Value::Float(2.5)),
        ("xyz.a/u", "x:5", Value::UnsignedInt(2)),
        ("xyz.a/u", "x:6", Value::UnsignedInt(6)),
        ("xyz.a/t", "x:1", Value::String("t".into())),
        ("xyz.a/t", "x:4", Value::String("t".into())),
        ("xyz.a/t", "x:5", Value::String("t".into())),
        ("xyz.a/t", "x:6", Value::String("t".into())),
    ];
    let mut wrong = Vec::new();
    for (body, expected) in [
        ("(?p :a/s ?x) (?p :a/i ?x)", vec!["x:1"]),
        ("(?p :a/i ?x) (?p :a/s ?x)", vec!["x:1"]),
        ("(?p :a/s ?x) (?p :a/i ?y) (?x = ?y)", vec!["x:1"]),
        (
            "(?p :a/t ?t) (?p :a/s (option ?x)) (?p :a/u ?x)",
            vec!["x:1"],
        ),
        (
            "(?p :a/t ?t) (?p :a/u ?x) (?p :a/s (option ?x))",
            vec!["x:1"],
        ),
    ] {
        let expected: BTreeSet<String> = expected.into_iter().map(str::to_string).collect();
        let mut asked = notebook(claims, &facts).await?;
        let (rows, said) = asked.submit(&asking(body)).await?;
        if subjects(&rows) != expected {
            wrong.push(format!("select {body}: {rows:?} {said:?}"));
        }
        for rule in [
            format!("(rule (deduce (?p :d/v ?x)) {body})"),
            format!("(induce {{:when #{{{body}}} :assert #{{(?p :d/v ?x)}}}})"),
        ] {
            let mut held = notebook(&format!("{claims} {rule}"), &facts).await?;
            let (rows, said) = held.submit("(?p :d/v ?x)").await?;
            if subjects(&rows) != expected {
                wrong.push(format!("{rule}: {rows:?} {said:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
