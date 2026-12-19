//! A value read as two number types holds what both hold, and matches by
//! exact value (the maintainer, 2026-12-18; #1078): a natural and an
//! integer meet at the naturals, a float and a whole number at the whole
//! floats. Each pair answers alike joined by one variable or tied by `=`,
//! in either premise order, as a select, a `deduce`, a `rule` and a
//! concept, over a peer's facts holding negatives, `0`, fractions and a
//! natural past `integer`'s range.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/n natural) :xyz.a/n)
(claim (:a/i integer) :xyz.a/i)
(claim (:a/f float) :xyz.a/f)"#;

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

/// A notebook holding [`CLAIMS`], a relation `:dN/any` and a concept
/// `:cN/k` for each rule a test installs, and each `(the, of, is)`
/// written through the engine's own spelling, as a peer's facts arrive.
async fn notebook(facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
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

/// The subjects `read` answers, none refused.
async fn answered(notebook: &mut Notebook, read: &str) -> Result<BTreeSet<String>> {
    let (rows, said) = notebook.submit(read).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{read}: {said:?}"
    );
    Ok(subjects(&rows))
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// The facts every test reads: each entity's number as some of the three
/// number types hold it.
fn facts() -> Vec<(&'static str, &'static str, Value)> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        ("xyz.a/n", "x:1", UnsignedInt(3)),
        ("xyz.a/i", "x:1", SignedInt(3)),
        ("xyz.a/f", "x:1", Float(3.0)),
        ("xyz.a/n", "x:2", UnsignedInt(0)),
        ("xyz.a/i", "x:2", SignedInt(0)),
        ("xyz.a/f", "x:2", Float(-0.0)),
        ("xyz.a/i", "x:3", SignedInt(-3)),
        ("xyz.a/f", "x:3", Float(-3.0)),
        ("xyz.a/i", "x:4", SignedInt(3)),
        ("xyz.a/f", "x:4", Float(3.5)),
        ("xyz.a/n", "x:5", UnsignedInt(2)),
        ("xyz.a/f", "x:5", Float(2.5)),
        ("xyz.a/n", "x:6", UnsignedInt(5)),
        ("xyz.a/i", "x:6", SignedInt(-5)),
        ("xyz.a/n", "x:7", UnsignedInt(1 << 127)),
        ("xyz.a/i", "x:7", SignedInt(i128::MAX)),
        ("xyz.a/i", "x:8", SignedInt(-2)),
        ("xyz.a/f", "x:8", Float(-2.5)),
    ]
}

/// Each pair of number types read of one entity matches by exact value,
/// in every spelling: the natural 3, the integer 3 and the float 3.0 are
/// one number, `0` and `-0.0` are one, a negative is no natural, a
/// fraction no whole number, and a natural past `integer`'s range no
/// integer.
#[dialog_common::test]
async fn it_matches_two_number_types_by_exact_value_in_every_spelling() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let mut wrong = Vec::new();
    let mut rule = 0;
    for (a, b, expected) in [
        (":a/n", ":a/i", set(&["x:1", "x:2"])),
        (":a/i", ":a/f", set(&["x:1", "x:2", "x:3"])),
        (":a/n", ":a/f", set(&["x:1", "x:2"])),
    ] {
        for (a, b) in [(a, b), (b, a)] {
            for body in [
                format!("(?p {a} ?x) (?p {b} ?x)"),
                format!("(?p {a} ?x) (?p {b} ?y) (?x = ?y)"),
                format!("(?p {a} ?x) (?p {b} ?y) (?y = ?x)"),
            ] {
                let found = answered(&mut notebook, &format!("(select {body})")).await?;
                if found != expected {
                    wrong.push(format!("select {body}: {found:?}"));
                }
                for (install, read) in [
                    (
                        format!(
                            "(claim (:d{rule}/any any) :xyz.d{rule}/any)\n(deduce (?p :d{rule}/any ?p) {body})"
                        ),
                        format!("(select (?p :d{rule}/any ?q))"),
                    ),
                    (
                        format!(
                            "(claim (:r{rule}/any any) :xyz.r{rule}/any)\n(rule (?p :r{rule}/any ?x) {body})"
                        ),
                        format!("(select (?p :r{rule}/any ?q))"),
                    ),
                    (
                        format!("(concept (?p :c{rule}/k {{:x ?x}}) {body})"),
                        format!("(select (?p :c{rule}/k {{:x ?v}}))"),
                    ),
                ] {
                    let (_, said) = notebook.submit(&install).await?;
                    if let Some(refused) = said.iter().find_map(|said| said.refusal.as_ref()) {
                        wrong.push(format!("{install}: refused {refused:?}"));
                        continue;
                    }
                    let found = answered(&mut notebook, &read).await?;
                    if found != expected {
                        wrong.push(format!("{install}: {found:?}"));
                    }
                }
                rule += 1;
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A value of two number types is the narrower: one a natural and an
/// integer read is a natural, concluded as the stored natural; a whole
/// float joined with an integer is that integer.
#[dialog_common::test]
async fn it_concludes_the_number_both_reads_hold() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let (_, said) = notebook
        .submit(
            "(claim (:dst/n natural) :xyz.dst/n)\n(claim (:dst/i integer) :xyz.dst/i)\n\
             (rule (?p :dst/n ?x) (?p :a/n ?x) (?p :a/i ?x))\n\
             (rule (?p :dst/i ?x) (?p :a/i ?x) (?p :a/f ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (rows, _) = notebook.submit("(select (?p :dst/n ?x))").await?;
    assert_eq!(subjects(&rows), set(&["x:1", "x:2"]), "{rows:?}");
    assert!(
        rows.iter()
            .any(|row| row.starts_with("(x:1") && row.ends_with(" 3)")),
        "{rows:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/i ?x))").await?;
    assert_eq!(subjects(&rows), set(&["x:1", "x:2", "x:3"]), "{rows:?}");
    assert!(
        rows.iter()
            .any(|row| row.starts_with("(x:3") && row.ends_with(" -3)")),
        "{rows:?}"
    );
    Ok(())
}

/// Installing a rule never changes what an earlier one answers: each
/// `deduce`, `rule` and concept over a natural and an integer read of one
/// number answers the same after every later one is installed. A later
/// rule's stored descriptor reshapes the tree, which turns a join of the
/// two reads from a probe per row into a merge of two scans, and the merge
/// joins one number held as two types as the probe does.
#[dialog_common::test]
async fn it_answers_each_rule_alike_after_later_rules_are_installed() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let expected = set(&["x:1", "x:2"]);
    let mut installed: Vec<String> = Vec::new();
    let mut wrong = Vec::new();
    for (rule, body) in [
        "(?p :a/n ?x) (?p :a/i ?x)",
        "(?p :a/n ?x) (?p :a/i ?y) (?x = ?y)",
        "(?p :a/n ?x) (?p :a/i ?y) (?y = ?x)",
    ]
    .iter()
    .enumerate()
    {
        for (install, read) in [
            (
                format!(
                    "(claim (:d{rule}/any any) :xyz.d{rule}/any)\n(deduce (?p :d{rule}/any ?p) {body})"
                ),
                format!("(select (?p :d{rule}/any ?q))"),
            ),
            (
                format!(
                    "(claim (:r{rule}/any any) :xyz.r{rule}/any)\n(rule (?p :r{rule}/any ?x) {body})"
                ),
                format!("(select (?p :r{rule}/any ?q))"),
            ),
            (
                format!("(concept (?p :c{rule}/k {{:x ?x}}) {body})"),
                format!("(select (?p :c{rule}/k {{:x ?v}}))"),
            ),
        ] {
            let (_, said) = notebook.submit(&install).await?;
            assert!(
                said.iter().all(|said| said.refusal.is_none()),
                "{install}: {said:?}"
            );
            installed.push(read);
            for read in &installed {
                let found = answered(&mut notebook, read).await?;
                if found != expected {
                    wrong.push(format!("after {install}: {read} answers {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
