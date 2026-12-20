//! A whole number tied to a variable read as `float` compares exactly in
//! every spelling (R78; the maintainer, 2026-12-19): `(?p :a/f ?v)
//! (?v = 1)` answers the stored `1.0` and not `1.5`, as a select, a
//! `deduce`, a `rule` and a concept alike. A rule or a concept writes the
//! number into each read of the variable, and a whole number written in
//! a read matches through its own lens, which reads `1.5` as `1`; written
//! as the float it is, it compares with the stored float as it is. A read
//! of `any` beside the `float` read is read through `float64`, the
//! float `float` is (#1071), as through a sized float. A number written
//! straight into a `float` read, `(?p :a/f 1)`, is read the same way.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/f float) :xyz.a/f)
(claim (:a/any any) :xyz.a/any)"#;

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

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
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

/// The facts: under `:a/f` the float `1.0`, a peer's natural `1`, `1.5`,
/// `-1.0` and `2.0`; under `:a/any` the same entities' numbers, one of
/// them a fraction where `:a/f` holds a whole one.
fn facts() -> Vec<(&'static str, &'static str, Value)> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        ("xyz.a/f", "x:1", Float(1.0)),
        ("xyz.a/any", "x:1", UnsignedInt(1)),
        ("xyz.a/f", "x:2", UnsignedInt(1)),
        ("xyz.a/any", "x:2", Float(1.0)),
        ("xyz.a/f", "x:3", Float(1.5)),
        ("xyz.a/any", "x:3", Float(1.5)),
        ("xyz.a/f", "x:4", Float(-1.0)),
        ("xyz.a/any", "x:4", SignedInt(-1)),
        ("xyz.a/f", "x:5", Float(1.0)),
        ("xyz.a/any", "x:5", Float(1.5)),
        ("xyz.a/f", "x:6", Float(2.0)),
        ("xyz.a/any", "x:6", UnsignedInt(2)),
    ]
}

/// Each body answers the entities whose numbers are the one tied, in
/// every spelling and premise order.
#[dialog_common::test]
async fn it_compares_a_whole_number_tied_to_a_float_read_exactly() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let mut wrong = Vec::new();
    let mut at = 0;
    for (bodies, expected) in [
        (
            vec![
                "(?p :a/f ?v) (?v = 1)",
                "(?p :a/f ?v) (1 = ?v)",
                "(?p :a/f ?v) (== ?v is: 1)",
                "(?p :a/f ?v) (== 1 is: ?v)",
                "(?p :a/f ?v) (== ?v 1)",
                "(?p :a/f 1) (?p :a/f ?v)",
            ],
            set(&["x:1", "x:2", "x:5"]),
        ),
        (vec!["(?p :a/f ?v) (?v = -1)"], set(&["x:4"])),
        (vec!["(?p :a/f ?v) (?v = 1.5)"], set(&["x:3"])),
        (
            vec![
                "(?p :a/any ?v) (?p :a/f ?v) (?v = 1)",
                "(?p :a/f ?v) (?p :a/any ?v) (?v = 1)",
                "(?p :a/any ?v) (?p :a/f ?w) (?v = ?w) (?w = 1)",
                "(?p :a/any ?v) (?p :a/f ?v) (== ?v is: 1)",
            ],
            set(&["x:1", "x:2"]),
        ),
        (vec!["(?p :a/any ?v) (?p :a/f ?v) (?v = 2)"], set(&["x:6"])),
    ] {
        for body in bodies {
            let mut found = Vec::new();
            let (rows, said) = notebook.submit(&format!("(select {body})")).await?;
            found.push((
                "select",
                subjects(&rows),
                said.iter().any(|said| said.refusal.is_some()),
            ));
            for (install, read) in [
                (
                    format!(
                        "(claim (:d{at}/any any) :xyz.d{at}/any)\n(deduce (?p :d{at}/any ?p) {body})"
                    ),
                    format!("(select (?p :d{at}/any ?q))"),
                ),
                (
                    format!(
                        "(claim (:r{at}/any any) :xyz.r{at}/any)\n(rule (?p :r{at}/any ?v) {body})"
                    ),
                    format!("(select (?p :r{at}/any ?q))"),
                ),
                (
                    format!("(concept (?p :c{at}/k {{:v ?v}}) {body})"),
                    format!("(select (?p :c{at}/k {{:v ?q}}))"),
                ),
            ] {
                // A `deduce` refuses an equality by keyword (#1115).
                if install.contains("deduce") && body.contains("(==") {
                    continue;
                }
                let (_, said) = notebook.submit(&install).await?;
                let refused = said.iter().any(|said| said.refusal.is_some());
                let (rows, _) = notebook.submit(&read).await?;
                found.push((
                    if install.contains("deduce") {
                        "deduce"
                    } else if install.contains("(rule") {
                        "rule"
                    } else {
                        "concept"
                    },
                    subjects(&rows),
                    refused,
                ));
            }
            at += 1;
            for (spelling, answered, refused) in found {
                if refused || answered != expected {
                    wrong.push(format!("{spelling} {body}: {answered:?} refused {refused}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A whole number no float holds, past 2^53, tied to a `float` read is the
/// float nearest it in every form, and so is a read of `any` beside the
/// `float` read: each answers the stored numbers that read as that float,
/// as a `float64` read does (#1085). (A natural past 2^53 stored under the
/// `float` claim itself is keyed as that natural, so whether a read meets
/// it depends on whether it is probed or scanned: the band's identity of
/// numbers past 2^53, left out of #1078.)
#[dialog_common::test]
async fn it_reads_a_number_past_two_to_the_53_as_its_nearest_float_in_every_form() -> Result<()> {
    use Value::{Float, UnsignedInt};
    const TWO_53: u128 = 1 << 53;
    let mut notebook = notebook(&[
        ("xyz.a/f", "x:11", Float(TWO_53 as f64)),
        ("xyz.a/any", "x:11", UnsignedInt(TWO_53)),
        ("xyz.a/f", "x:19", Float(TWO_53 as f64)),
        ("xyz.a/any", "x:19", UnsignedInt(TWO_53 + 1)),
        ("xyz.a/f", "x:20", Float(1.0)),
        ("xyz.a/any", "x:20", UnsignedInt(1)),
    ])
    .await?;
    let expected = set(&["x:11", "x:19"]);
    let mut wrong = Vec::new();
    for (at, body) in [
        "(?p :a/f ?v) (?v = 9007199254740993)",
        "(?p :a/f ?v) (?v = 9007199254740992)",
        "(?p :a/any ?v) (?p :a/f ?v) (?v = 9007199254740993)",
        "(?p :a/f ?v) (?p :a/any ?v) (?v = 9007199254740992)",
        "(?p :a/any ?v) (?p :a/f ?w) (?v = ?w) (?w = 9007199254740993)",
    ]
    .into_iter()
    .enumerate()
    {
        let (rows, said) = notebook.submit(&format!("(select {body})")).await?;
        let mut found = vec![(
            "select",
            subjects(&rows),
            said.iter().any(|said| said.refusal.is_some()),
        )];
        for (spelling, install, read) in [
            (
                "deduce",
                format!(
                    "(claim (:bd{at}/any any) :xyz.bd{at}/any)\n(deduce (?p :bd{at}/any ?p) {body})"
                ),
                format!("(select (?p :bd{at}/any ?q))"),
            ),
            (
                "rule",
                format!(
                    "(claim (:br{at}/any any) :xyz.br{at}/any)\n(rule (?p :br{at}/any ?v) {body})"
                ),
                format!("(select (?p :br{at}/any ?q))"),
            ),
            (
                "concept",
                format!("(concept (?p :bc{at}/k {{:v ?v}}) {body})"),
                format!("(select (?p :bc{at}/k {{:v ?q}}))"),
            ),
        ] {
            let (_, said) = notebook.submit(&install).await?;
            let refused = said.iter().any(|said| said.refusal.is_some());
            let (rows, _) = notebook.submit(&read).await?;
            found.push((spelling, subjects(&rows), refused));
        }
        for (spelling, answered, refused) in found {
            if refused || answered != expected {
                wrong.push(format!("{spelling} {body}: {answered:?} refused {refused}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
