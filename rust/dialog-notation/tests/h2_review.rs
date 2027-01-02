//! Review probes of #1073 (H2): a join of an undeclared relation with a
//! `float` read answers the same in every spelling and premise order; narrowing reaches only undeclared fields; types tie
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
(concept :a/any :the xyz.a/any :as any)
(concept :r/f2 :the xyz.r/f2 :as float)
(concept :one/f2 :the xyz.one/f2 :as float)
(concept :k/t :the xyz.k/t :as text)
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)"#;

/// The subject of each row, `(x:1 :a/any 0.1)`'s `x:1`.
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
        ("xyz.r/f2", "y:1", Value::Float(0.1)),
        ("xyz.r/f2", "y:2", Value::Float(0.5)),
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
            "(concept :c/u :the demo.c/u :as {:v any}) (rule (deduce (?p :c/u {:v ?r})) (?p :a/any ?r))",
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :c/u {:v ?v}))",
            vec!["y:1", "y:2"],
        ),
        (
            "(concept :c/u :the demo.c/u :as {:v any}) (rule (deduce (?p :c/u {:v ?r})) (?p :a/any ?r))",
            "(query (deduce (my:row :my/row* [?q ?w])) (?q :r/f2 ?w) (?p :c/u {:v ?v}) (?v = ?w))",
            vec!["y:1", "y:2"],
        ),
        (
            "(concept :hit/v :the xyz.hit/v :as any) (rule (deduce (?p :hit/v ?r)) (?p :a/any ?r))",
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :hit/v ?v))",
            vec!["y:1", "y:2"],
        ),
        (
            "(concept :hit/v :the xyz.hit/v :as any) (rule (deduce (?p :hit/v ?r)) (?p :a/any ?r))",
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :hit/v ?v) (?q :r/f2 ?v))",
            vec!["x:2", "x:4"],
        ),
        (
            "(concept :c/u :the demo.c/u :as {:v any}) (rule (deduce (?p :c/u {:v ?r})) (?p :a/any ?s) (?r = ?s))",
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :c/u {:v ?v}))",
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
/// undeclared relation answers no `float` row, in either order and
/// through `=`; a comparison on the narrowed variable still filters
/// (`> 0.2` keeps `0.5` alone), the interval stripped from the narrowing
/// and pushed by the concept's bounds; a declared field keeps its own
/// lens (a natural `3` joins the `float` `3`, and `0.5` read through
/// the natural lens is `0`, which no `float` row holds).
#[dialog_common::test]
async fn it_narrows_only_undeclared_fields_and_keeps_text_and_bounds_apart() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/n", "n:2", Value::Float(0.5)));
    facts.push(("xyz.r/f2", "y:3", Value::UnsignedInt(3)));
    let mut notebook = notebook(&facts).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?v))",
            vec!["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :a/any ?v))",
            vec!["y:1", "y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?w) (?w = ?v))",
            vec!["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :a/any ?v) (?v > 0.2))",
            vec!["y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?v) (?v > 0.2))",
            vec!["x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v > 0.2) (?q :r/f2 ?v))",
            vec!["x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :a/n ?v))",
            vec!["y:3"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/n ?v) (?q :r/f2 ?v))",
            vec!["n:1"],
        ),
        (
            r#"(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v = "0.1"))"#,
            vec!["x:3"],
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

/// A declared whole-number field joined with a `float` read keeps its
/// own number in both premise orders when `float` cannot hold it:
/// `2^53 + 1` read through `float` is `2^53`, which the natural and the
/// integer fields do not hold, so neither order answers it. A `3` and
/// `2^24 + 1`, which both hold, answer in both orders.
///
/// This pins the float branch of `can_round_declared`: skipping the
/// exactness check for a whole-number field read by a caller whose kind
/// holds a float answers the rounded `float` row when it runs first.
#[dialog_common::test]
async fn it_keeps_a_whole_number_float_cannot_hold_out_of_the_join() -> Result<()> {
    const PAST_SINGLE: u64 = (1 << 24) + 1;
    const PAST_FLOAT: u64 = (1 << 53) + 1;
    let mut notebook = notebook(&[
        ("xyz.a/n", "n:1", Value::UnsignedInt(3)),
        ("xyz.a/n", "n:2", Value::UnsignedInt(PAST_SINGLE.into())),
        ("xyz.a/n", "n:3", Value::UnsignedInt(PAST_FLOAT.into())),
        ("xyz.a/i", "i:1", Value::SignedInt(3)),
        ("xyz.a/i", "i:2", Value::SignedInt(PAST_SINGLE.into())),
        ("xyz.a/i", "i:3", Value::SignedInt(PAST_FLOAT.into())),
        ("xyz.r/f2", "y:1", Value::UnsignedInt(3)),
        ("xyz.r/f2", "y:2", Value::UnsignedInt(PAST_SINGLE.into())),
        ("xyz.r/f2", "y:3", Value::UnsignedInt(PAST_FLOAT.into())),
    ])
    .await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :a/n ?v))",
            vec!["y:1", "y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/n ?v) (?q :r/f2 ?v))",
            vec!["n:1", "n:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :a/i ?v))",
            vec!["y:1", "y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/i ?v) (?q :r/f2 ?v))",
            vec!["i:1", "i:2"],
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

/// Criterion 3. Disjoint number types tied by `=` still compare by value
/// (a natural `3` equals an integer `3`), and a negated or unequal tie
/// narrows nothing: `(unless (?v = ?w))` and `unless` of a `float` read keep every
/// row of the undeclared relation that is not the `float` value.
#[dialog_common::test]
async fn it_ties_types_only_through_positive_equalities() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/i", "n:1", Value::SignedInt(3)));
    facts.push(("xyz.a/i", "n:2", Value::SignedInt(-3)));
    let mut notebook = notebook(&facts).await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        // The text rows are no float: an `(unless (?v = ?w))` against a float row
        // keeps them, as before any tie.
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (y:2 :r/f2 ?w) (unless (?v = ?w)))",
            vec!["x:1", "x:2", "x:3"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (unless (y:2 :r/f2 ?v)))",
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
/// answers; natural and integer tied by `=` answer by exact value (#1078):
/// the natural 3 and the integer 3, and not a peer's `0.5` held as a
/// natural beside the integer -3.
#[dialog_common::test]
async fn it_answers_what_was_wrong_before_h2() -> Result<()> {
    let mut facts = facts();
    facts.push(("xyz.a/n", "n:1", Value::UnsignedInt(3)));
    facts.push(("xyz.a/n", "n:2", Value::Float(0.5)));
    facts.push(("xyz.r/f2", "y:3", Value::UnsignedInt(3)));
    facts.push(("xyz.a/i", "n:1", Value::SignedInt(3)));
    let mut notebook = notebook(&facts).await?;
    notebook
        .submit(
            "(concept :c/u :the demo.c/u :as {:v any}) (rule (deduce (?p :c/u {:v ?r})) (?p :a/any ?r))",
        )
        .await?;
    let mut wrong = Vec::new();
    let read = "(query (deduce (my:row :my/row* [?p ?v])) (?p :c/u {:v ?v}) (?q :r/f2 ?v))";
    match answer(&mut notebook, read).await {
        Ok(found) if found == set(&["x:2", "x:4"]) => {}
        other => wrong.push(format!("{read}: expected x:2 and x:4, {other:?}")),
    }
    for read in [
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))",
        "(query (deduce (my:row :my/row* [?q ?y])) (?q :a/i ?y) (?p :a/n ?x) (?y = ?x))",
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == set(&["n:1"]) => {}
            other => wrong.push(format!("{read}: expected n:1, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
