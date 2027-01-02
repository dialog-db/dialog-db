//! The second re-review of the legacy-removal fix round (3b7ee1bec): a
//! `float` read compared with a number written out by `!=` and under a
//! select's `unless`, a number written out reaching a `float` field
//! through a variable, and a peer's float under a `float` claim.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :src/f2 :the xyz.src/f2 :as float)
(concept :dst/f2 :the xyz.dst/f2 :as float)
(concept :dst/n :the xyz.dst/n :as natural)
(concept :hit/a :the xyz.hit/a :as natural)
(concept :hit/b :the xyz.hit/b :as natural)
(concept :x/pair :the xyz.x/pair :as {:a any :b any})
(concept :app/title :the xyz.app/title :as text)
(concept :app/page :the xyz.app/page :as {:html any})"#;

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        let (_, said) = notebook.submit(step).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{step}: {said:?}"
        );
    }
    Ok(notebook)
}

/// The subjects of `rows`, sorted.
fn subjects(rows: &[String]) -> Vec<String> {
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    subjects
}

/// `(unless (?v = 9007199254740993))` of a `float` read compares the read
/// with the number's nearest float (`view::compared_nearest`), so it answers
/// the subjects `=` does not.
#[dialog_common::test]
async fn it_answers_unequal_of_a_float_read_as_not_equal() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :dst/f2 0.1)) (assert (x:2 :dst/f2 0.5)) (assert (x:3 :dst/f2 9007199254740993))",
    ])
    .await?;
    for (literal, equal, unequal) in [
        ("0.1", vec!["x:1"], vec!["x:2", "x:3"]),
        ("9007199254740993", vec!["x:3"], vec!["x:1", "x:2"]),
        ("0.5", vec!["x:2"], vec!["x:1", "x:3"]),
    ] {
        let (rows, _) = notebook
            .submit(&format!(
                "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (?v = {literal}))"
            ))
            .await?;
        assert_eq!(subjects(&rows), equal, "(?v = {literal})");
        let (rows, _) = notebook
            .submit(&format!(
                "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (unless (?v = {literal})))"
            ))
            .await?;
        assert_eq!(subjects(&rows), unequal, "(unless (?v = {literal}))");
    }
    Ok(())
}

/// A comparison under `unless` compares with the nearest float in a select,
/// as it does in a rule and a view: 2^53 + 1 written into a `float` field is
/// kept as 2^53, and equals the number written again.
#[dialog_common::test]
async fn it_compares_a_float_read_under_unless_with_the_nearest_float() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :dst/f2 9007199254740993 :app/title \"a\")) \
         (assert (x:2 :dst/f2 9007199254740996 :app/title \"b\"))",
        "(rule (deduce (?p :dst/n 1)) (?p :dst/f2 ?v) (unless (?v = 9007199254740993)))",
        "(view/html (?p :app/page [:b \"kept\"]) (?p :dst/f2 ?v) \
         (unless (?v = 9007199254740993)))",
    ])
    .await?;
    let (rows, _) = notebook
        .submit(
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (?v = 9007199254740993))",
        )
        .await?;
    assert_eq!(subjects(&rows), ["x:1"]);
    let mut wrong = Vec::new();
    for read in [
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (unless (?v = 9007199254740993)))",
        "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (unless (?v <= 9007199254740993)))",
        "(?p :dst/n ?v)",
        "(?p :app/page ?v)",
    ] {
        let (rows, _) = notebook.submit(read).await?;
        if subjects(&rows) != ["x:2"] {
            wrong.push(format!("{read}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A number written out reaching a `float` field through a variable,
/// `(?k = 9007199254740993)` sent into the head of a `deduce` or an
/// inductive rule, is kept as the nearest float, as when the number is
/// written in the head: a variable reads it so, and a pattern of the number
/// finds it. An effect's write says the type it is written through. A number
/// no float is stays as it was written in what a `deduce` keeps, and the
/// pattern, seen through the type, meets it all the same (#1281).
#[dialog_common::test]
async fn it_keeps_a_number_reaching_a_float_field_through_a_variable_as_its_nearest() -> Result<()>
{
    for (rule, literal, kept, found) in [
        (
            "(deduce {:when #{(?p :app/title ?t) (?k = 0.1)} :assert #{(?p :dst/f2 ?k)}})",
            "0.1",
            ":dst/f2 0.1)",
            1,
        ),
        (
            "(induce {:when   #{(?p :app/title ?t)
                                (?k = 9007199254740993)}
                      :assert #{(?p :dst/f2 ?k)}})",
            "9007199254740993",
            ":dst/f2 9007199254740992.0)",
            1,
        ),
        (
            "(deduce {:when #{(?p :app/title ?t) (?k = 9007199254740993) (?j = ?k)} :assert #{(?p :dst/f2 ?j)}})",
            "9007199254740993",
            ":dst/f2 9007199254740992.0)",
            1,
        ),
    ] {
        let mut notebook = notebook(&[rule, "(assert (x:1 :app/title \"a\"))"]).await?;
        let (rows, _) = notebook.submit("(?p :dst/f2 ?v)").await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(kept)),
            "{rule}: {rows:?}"
        );
        let read = format!("(?p :dst/f2 {literal})");
        let (rows, _) = notebook.submit(&read).await?;
        assert!(
            rows.len() == found && rows.iter().all(|row| row.ends_with(kept)),
            "{rule} {read}: {rows:?}"
        );
    }
    Ok(())
}

/// Write `the` of `of` as `is` through the engine's own spelling, as a
/// peer's fact arrives, past the checked claim.
async fn planted(notebook: &Notebook, the: &str, of: &str, is: dialog_query::Value) -> Result<()> {
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is,
        cardinality: Some(dialog_query::Cardinality::One),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// A peer's fact holding `0.1` under an attribute a `float` claim reads:
/// every way of reading through the claim answers it, and the rest of the
/// branch answers as before.
#[dialog_common::test]
async fn it_reads_a_peers_float_under_a_float_claim_one_way() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\"))",
        "(assert (x:3 :app/title \"c\")) (assert (x:3 :dst/f2 0.5))",
        "(rule (deduce (?p :hit/a 1)) (?p :dst/f2 0.1))",
        "(deduce {:when #{(?p :dst/f2 ?v) (?v = 0.1)} :assert #{(?p :hit/b 1)}})",
    ])
    .await?;
    planted(
        &notebook,
        "xyz.dst/f2",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    let (rows, _) = notebook.submit("(?p :app/title ?t)").await?;
    assert_eq!(subjects(&rows), ["x:1", "x:2", "x:3"], "unrelated reads");
    let (rows, _) = notebook.submit("(?p :dst/f2 ?v)").await?;
    assert_eq!(rows, ["(x:1 :dst/f2 0.1)", "(x:3 :dst/f2 0.5)"]);
    let mut wrong = Vec::new();
    for (read, answer) in [
        ("(?p :dst/f2 0.1)", vec!["x:1"]),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (?v = 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (?v <= 0.1))",
            vec!["x:1"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (?v >= 0.1))",
            vec!["x:1", "x:3"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :dst/f2 ?v) (unless (?v = 0.1)))",
            vec!["x:3"],
        ),
        ("(?p :hit/a ?n)", vec!["x:1"]),
        ("(?p :hit/b ?n)", vec!["x:1"]),
        (
            "(query (deduce (my:row :my/row* [?p ?t])) (?p :app/title ?t) (unless (?p :dst/f2 0.1)))",
            vec!["x:2", "x:3"],
        ),
    ] {
        let (rows, _) = notebook.submit(read).await?;
        if subjects(&rows) != answer {
            wrong.push(format!("{read}: {rows:?}, expected {answer:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
