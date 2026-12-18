//! Review probes of #1073 (H2): a join of an undeclared relation with a
//! `float32` read answers through the `float32` lens in every spelling
//! and premise order; narrowing reaches only undeclared fields; types tie
//! only through positive equalities.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/any any) :xyz.a/any)
(claim (:r/f32 float32) :xyz.r/f32)
(claim (:one/f32 float32) :xyz.one/f32)
(claim (:k/t text) :xyz.k/t)
(claim (:a/n natural) :xyz.a/n)
(claim (:a/i integer) :xyz.a/i)"#;

/// The subject of each row, `(x:1 :a/any 0.1)`'s `x:1`.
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
/// the engine's own spelling, as a peer's facts arrive, with `many` for
/// the relations of cardinality many.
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

/// The subjects `read` answers, or what refused it.
async fn answer(notebook: &mut Notebook, read: &str) -> Result<BTreeSet<String>, String> {
    match notebook.submit(read).await {
        Ok((rows, said)) => match said.iter().find_map(|said| said.refusal.clone()) {
            Some(refused) => Err(format!("{refused:?}")),
            None => Ok(subjects(&rows)),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

fn facts() -> Vec<(&'static str, &'static str, Value)> {
    vec![
        ("xyz.a/any", "x:1", Value::String("a".into())),
        ("xyz.a/any", "x:2", Value::Float(0.1)),
        ("xyz.a/any", "x:3", Value::String("0.1".into())),
        ("xyz.a/any", "x:4", Value::Float(0.5)),
        ("xyz.r/f32", "y:1", Value::Float(0.1)),
        ("xyz.r/f32", "y:2", Value::Float(0.5)),
    ]
}

/// Criterion 1. The join through a concept or a `deduce` whose own
/// variable is named otherwise than the field it concludes, `{:v ?r}`,
/// answers `0.1` and `0.5` in every premise order, as the same join
/// whose variable is named as the field does.
#[dialog_common::test]
async fn it_joins_through_a_rule_whose_variable_is_not_named_as_its_field() -> Result<()> {
    let mut wrong = Vec::new();
    for (index, (definition, read, expected)) in [
        (
            "(concept (?p :c/u {:v ?r}) (?p :a/any ?r))",
            "(select (?q :r/f32 ?v) (?p :c/u {:v ?v}))",
            vec!["y:1", "y:2"],
        ),
        (
            "(concept (?p :c/u {:v ?r}) (?p :a/any ?r))",
            "(select (?q :r/f32 ?w) (?p :c/u {:v ?v}) (?v = ?w))",
            vec!["y:1", "y:2"],
        ),
        (
            "(claim (:hit/v any) :xyz.hit/v) (deduce (?p :hit/v ?r) (?p :a/any ?r))",
            "(select (?q :r/f32 ?v) (?p :hit/v ?v))",
            vec!["y:1", "y:2"],
        ),
        (
            "(claim (:hit/v any) :xyz.hit/v) (deduce (?p :hit/v ?r) (?p :a/any ?r))",
            "(select (?p :hit/v ?v) (?q :r/f32 ?v))",
            vec!["x:2", "x:4"],
        ),
        (
            "(concept (?p :c/u {:v ?r}) (?p :a/any ?s) (?r = ?s))",
            "(select (?q :r/f32 ?v) (?p :c/u {:v ?v}))",
            vec!["y:1", "y:2"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut notebook = notebook(&facts()).await?;
        let (_, said) = notebook.submit(definition).await?;
        if let Some(refused) = said.iter().find_map(|said| said.refusal.clone()) {
            wrong.push(format!("{index}: {definition}: refused {refused:?}"));
            continue;
        }
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!(
                "{index}: {definition} {read}: expected {expected:?}, {other:?}"
            )),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Criterion 2. Text never joins a number: the text `"0.1"` in the
/// undeclared relation answers no `float32` row, in either order and
/// through `=`; a comparison on the narrowed variable still filters
/// (`> 0.2` keeps `0.5` alone), the interval stripped from the narrowing
/// and pushed by the concept's bounds; a declared field keeps its own
/// lens (a natural `3` joins the `float32` `3`, and `0.5` read through
/// the natural lens is `0`, which no `float32` row holds).
#[dialog_common::test]
async fn it_narrows_only_undeclared_fields_and_keeps_text_and_bounds_apart() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/n", "n:2", Value::Float(0.5)));
    facts.push(("xyz.r/f32", "y:3", Value::UnsignedInt(3)));
    let mut notebook = notebook(&facts).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        ("(select (?p :a/any ?v) (?q :r/f32 ?v))", vec!["x:2", "x:4"]),
        ("(select (?q :r/f32 ?v) (?p :a/any ?v))", vec!["y:1", "y:2"]),
        (
            "(select (?p :a/any ?v) (?q :r/f32 ?w) (?w = ?v))",
            vec!["x:2", "x:4"],
        ),
        (
            "(select (?q :r/f32 ?v) (?p :a/any ?v) (?v > 0.2))",
            vec!["y:2"],
        ),
        (
            "(select (?p :a/any ?v) (?q :r/f32 ?v) (?v > 0.2))",
            vec!["x:4"],
        ),
        (
            "(select (?p :a/any ?v) (?v > 0.2) (?q :r/f32 ?v))",
            vec!["x:4"],
        ),
        ("(select (?q :r/f32 ?v) (?p :a/n ?v))", vec!["y:3"]),
        ("(select (?p :a/n ?v) (?q :r/f32 ?v))", vec!["n:1"]),
        (r#"(select (?p :a/any ?v) (?v = "0.1"))"#, vec!["x:3"]),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Criterion 3. Disjoint number types tied by `=` still compare by value
/// (a natural `3` equals an integer `3`), and a negated or unequal tie
/// narrows nothing: `!=` and `unless` of a `float32` read keep every
/// row of the undeclared relation that is not the `float32` value.
#[dialog_common::test]
async fn it_ties_types_only_through_positive_equalities() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/i", "n:1", Value::SignedInt(3)));
    facts.push(("xyz.a/i", "n:2", Value::SignedInt(-3)));
    let mut notebook = notebook(&facts).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        // The text rows are no float32: a `!=` against a float32 row
        // keeps them, as before any tie.
        (
            "(select (?p :a/any ?v) (y:2 :r/f32 ?w) (?v != ?w))",
            vec!["x:1", "x:2", "x:3"],
        ),
        (
            "(select (?p :a/any ?v) (unless (y:2 :r/f32 ?v)))",
            vec!["x:1", "x:2", "x:3"],
        ),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Pre-existing at 2377a0241, not from #1073, and fixed by #1074: a
/// select reading a concept whose rule reads an `any` relation first
/// answers; natural and integer tied by `=` are refused at the check, as
/// not supported in milestone 1 (the maintainer, 2026-12-18), where
/// before the check accepted them and Dialog-DB refused them at select.
/// `joined_reads.rs` asserts the refusal's variant.
#[dialog_common::test]
async fn it_answers_what_was_wrong_before_h2() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/n", "n:2", Value::Float(0.5)));
    facts.push(("xyz.r/f32", "y:3", Value::UnsignedInt(3)));
    let mut notebook = notebook(&facts).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        ("(select (?p :a/any ?v) (?q :r/f32 ?v))", vec!["x:2", "x:4"]),
        ("(select (?q :r/f32 ?v) (?p :a/any ?v))", vec!["y:1", "y:2"]),
        (
            "(select (?p :a/any ?v) (?q :r/f32 ?w) (?w = ?v))",
            vec!["x:2", "x:4"],
        ),
        (
            "(select (?q :r/f32 ?v) (?p :a/any ?v) (?v > 0.2))",
            vec!["y:2"],
        ),
        (
            "(select (?p :a/any ?v) (?q :r/f32 ?v) (?v > 0.2))",
            vec!["x:4"],
        ),
        (
            "(select (?p :a/any ?v) (?v > 0.2) (?q :r/f32 ?v))",
            vec!["x:4"],
        ),
        ("(select (?q :r/f32 ?v) (?p :a/n ?v))", vec!["y:3"]),
        ("(select (?p :a/n ?v) (?q :r/f32 ?v))", vec!["n:1"]),
        (r#"(select (?p :a/any ?v) (?v = "0.1"))"#, vec!["x:3"]),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Criterion 3. Disjoint number types tied by `=` still compare by value
/// (a natural `3` equals an integer `3`), and a negated or unequal tie
/// narrows nothing: `!=` and `unless` of a `float32` read keep every
/// row of the undeclared relation that is not the `float32` value.
#[dialog_common::test]
async fn it_ties_types_only_through_positive_equalities() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/i", "n:1", Value::SignedInt(3)));
    facts.push(("xyz.a/i", "n:2", Value::SignedInt(-3)));
    let mut notebook = notebook(&facts).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        // The text rows are no float32: a `!=` against a float32 row
        // keeps them, as before any tie.
        (
            "(select (?p :a/any ?v) (y:2 :r/f32 ?w) (?v != ?w))",
            vec!["x:1", "x:2", "x:3"],
        ),
        (
            "(select (?p :a/any ?v) (unless (y:2 :r/f32 ?v)))",
            vec!["x:1", "x:2", "x:3"],
        ),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Pre-existing at 2377a0241, not from #1073 (tracked in #1074):
/// natural and integer tied by `=` are refused by Dialog-DB at select,
/// though the check accepts them; a select reading a concept whose rule
/// reads an `any` relation first is refused by Dialog-DB.
#[dialog_common::test]
#[ignore = "fails at 2377a0241 too: tracked in #1074"]
async fn it_answers_what_was_wrong_before_h2() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/n", "n:2", Value::Float(0.5)));
    facts.push(("xyz.r/f32", "y:3", Value::UnsignedInt(3)));
    facts.push(("xyz.a/i", "n:1", Value::SignedInt(3)));
    let mut notebook = notebook(&facts).await?;
    notebook
        .submit("(concept (?p :c/u {:v ?r}) (?p :a/any ?r))")
        .await?;
    let mut wrong = Vec::new();
    let read = "(select (?p :c/u {:v ?v}) (?q :r/f32 ?v))";
    match answer(&mut notebook, read).await {
        Ok(found) if found == set(&["x:2", "x:4"]) => {}
        other => wrong.push(format!("{read}: expected x:2 and x:4, {other:?}")),
    }
    for (read, variable) in [
        ("(select (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))", "?y"),
        ("(select (?q :a/i ?y) (?p :a/n ?x) (?y = ?x))", "?x"),
    ] {
        match answer(&mut notebook, read).await {
            Err(refused)
                if refused.contains("not supported yet")
                    && refused.contains(&format!("reads {variable} as")) => {}
            other => wrong.push(format!("{read}: expected refused at the check, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
