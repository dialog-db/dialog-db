//! The second re-review of the legacy-removal fix round (3b7ee1bec): a
//! `float32` read compared with a number written out by `!=` and under a
//! select's `unless`, a number written out reaching a `float32` field
//! through a variable, a peer's unrounded float under a `float32` claim,
//! and a concept defined again in the document that retracts its rule.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/n natural) :xyz.dst/n)
(claim (:hit/a natural) :xyz.hit/a)
(claim (:hit/b natural) :xyz.hit/b)
(claim (:x/pair {:a any :b any}) :xyz.x/pair)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)"#;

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
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    subjects
}

/// `(?v = 0.1)` of a `float32` read compares the read with `0.1`'s
/// nearest `float32` (3b7ee1bec, `view::compared_nearest`), but `(?v !=
/// 0.1)` compares it with `0.1` as written, so the `0.1` written into a
/// `float32` field is both equal to `0.1` and unequal to it. Required:
/// `!=` answers the subjects `=` does not, as of the nearest `float32`.
#[dialog_common::test]
async fn it_answers_unequal_of_a_float32_read_as_not_equal() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :dst/f32 0.1)) (assert (x:2 :dst/f32 0.5)) (assert (x:3 :dst/f32 16777217))",
    ])
    .await?;
    for (literal, equal, unequal) in [
        ("0.1", vec!["x:1"], vec!["x:2", "x:3"]),
        ("16777217", vec!["x:3"], vec!["x:1", "x:2"]),
        ("0.5", vec!["x:2"], vec!["x:1", "x:3"]),
    ] {
        let (rows, _) = notebook
            .submit(&format!("(select (?p :dst/f32 ?v) (?v = {literal}))"))
            .await?;
        assert_eq!(subjects(&rows), equal, "(?v = {literal})");
        let (rows, _) = notebook
            .submit(&format!("(select (?p :dst/f32 ?v) (?v != {literal}))"))
            .await?;
        assert_eq!(subjects(&rows), unequal, "(?v != {literal})");
    }
    Ok(())
}

/// A select's comparison under `unless` is not rounded: `(?v = 0.1)`
/// finds the `0.1` written into a `float32` field, and `(unless (?v =
/// 0.1))` keeps it too (`phase::ask::lower` rounds the select's own
/// premises, not those under its `unless`). Required: a comparison under
/// `unless` compares with the nearest `float32` in a select, as it does
/// in a rule and a view, and as the changelog says ("in a select, a
/// rule's `:when` and under `unless`").
#[dialog_common::test]
async fn it_compares_a_float32_read_under_unless_with_the_nearest_float32() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :dst/f32 0.1 :app/title \"a\")) (assert (x:2 :dst/f32 0.5 :app/title \"b\"))",
        "(deduce (?p :dst/n 1) (?p :dst/f32 ?v) (unless (?v = 0.1)))",
        "(view/html (?p :app/page [:b \"kept\"]) (?p :dst/f32 ?v) (unless (?v = 0.1)))",
    ])
    .await?;
    let (rows, _) = notebook
        .submit("(select (?p :dst/f32 ?v) (?v = 0.1))")
        .await?;
    assert_eq!(subjects(&rows), ["x:1"]);
    let mut wrong = Vec::new();
    for read in [
        "(select (?p :dst/f32 ?v) (unless (?v = 0.1)))",
        "(select (?p :dst/f32 ?v) (unless (?v <= 0.1)))",
        "(select (?p :dst/n ?v))",
        "(select (?p :app/page ?v))",
    ] {
        let (rows, _) = notebook.submit(read).await?;
        if subjects(&rows) != ["x:2"] {
            wrong.push(format!("{read}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A number written out reaching a `float32` field through a variable,
/// `(?k = 0.1)` or `(?k = 16777217)` sent into the head of a `deduce` or
/// an inductive rule, is kept as written: `?v` reads its nearest
/// `float32`, but a pattern of the number written in, which looks up the
/// nearest `float32` (3b7ee1bec), finds nothing. Required: what is kept
/// is the nearest `float32`, as when the number is written in the head,
/// so the pattern finds it.
#[dialog_common::test]
async fn it_keeps_a_number_reaching_a_float32_field_through_a_variable_as_its_nearest() -> Result<()>
{
    for (rule, literal, kept) in [
        (
            "(deduce (?p :dst/f32 ?k) (?p :app/title ?t) (?k = 0.1))",
            "0.1",
            ":dst/f32 0.10000000149011612)",
        ),
        (
            "(assert (?p :dst/f32 ?k) (?p :app/title ?t) (?k = 0.1))",
            "0.1",
            ":dst/f32 0.10000000149011612)",
        ),
        (
            "(deduce (?p :dst/f32 ?j) (?p :app/title ?t) (?k = 16777217) (?j = ?k))",
            "16777217",
            ":dst/f32 16777216.0)",
        ),
    ] {
        let mut notebook = notebook(&[rule, "(assert (x:1 :app/title \"a\"))"]).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/f32 ?v))").await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(kept)),
            "{rule}: {rows:?}"
        );
        let read = format!("(select (?p :dst/f32 {literal}))");
        let (rows, _) = notebook.submit(&read).await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(kept)),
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

/// A peer's fact holding the 64-bit `0.1` under an attribute a `float32`
/// claim reads, as a peer, a wider claim of the attribute or a build
/// before 3b7ee1bec writes it. Every read through the claim must agree
/// on it: `?v` reads `0.10000000149011612`, and `(?v <= 0.1)` and `(?v >=
/// 0.1)` hold of it, but since 3b7ee1bec a pattern of `0.1`, `(?v =
/// 0.1)`, a rule of either, and `unless` of the pattern no longer find
/// it (on 7b12b5347 the pattern did). Required: every way of reading
/// answers it as the `float32` it reads as, and the rest of the branch
/// answers as before.
#[dialog_common::test]
async fn it_reads_a_peers_unrounded_float_under_a_float32_claim_one_way() -> Result<()> {
    let mut notebook = notebook(&[
        "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\"))",
        "(assert (x:3 :app/title \"c\")) (assert (x:3 :dst/f32 0.5))",
        "(deduce (?p :hit/a 1) (?p :dst/f32 0.1))",
        "(deduce (?p :hit/b 1) (?p :dst/f32 ?v) (?v = 0.1))",
    ])
    .await?;
    planted(
        &notebook,
        "xyz.dst/f32",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    let (rows, _) = notebook.submit("(select (?p :app/title ?t))").await?;
    assert_eq!(subjects(&rows), ["x:1", "x:2", "x:3"], "unrelated reads");
    let (rows, _) = notebook.submit("(select (?p :dst/f32 ?v))").await?;
    assert_eq!(
        rows,
        ["(x:1 :dst/f32 0.10000000149011612)", "(x:3 :dst/f32 0.5)"]
    );
    let mut wrong = Vec::new();
    for (read, answer) in [
        ("(select (?p :dst/f32 0.1))", vec!["x:1"]),
        ("(select (?p :dst/f32 0.10000000149011612))", vec!["x:1"]),
        ("(select (?p :dst/f32 ?v) (?v = 0.1))", vec!["x:1"]),
        ("(select (?p :dst/f32 ?v) (?v <= 0.1))", vec!["x:1"]),
        ("(select (?p :dst/f32 ?v) (?v >= 0.1))", vec!["x:1", "x:3"]),
        ("(select (?p :dst/f32 ?v) (?v != 0.1))", vec!["x:3"]),
        ("(select (?p :hit/a ?n))", vec!["x:1"]),
        ("(select (?p :hit/b ?n))", vec!["x:1"]),
        (
            "(select (?p :app/title ?t) (unless (?p :dst/f32 0.1)))",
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

/// The concept the clauses of which make [`CIRCLE`] hold a list itself.
const PAIR: &str =
    "(concept (?p :x/pair {:a ?a :b ?b}) (?p :app/title ?t) (?a = [:w ?b]) (?b = ?t))";

/// The read [`PAIR`]'s clauses refuse.
const CIRCLE: &str = "(select (?p :x/pair {:a ?h :b ?h}))";

/// Finding 3's fix forgets a concept's clause when its rule is
/// retracted, after keeping the clauses of the same document: a document
/// that retracts the rule and defines the concept again, `(retract
/// rule:…) (concept …)`, leaves the rule standing, concluding as before,
/// yet forgets its clause, so [`CIRCLE`] is accepted (on 7b12b5347 it
/// was `Error::Circular`). Required: while a rule of the concept stands,
/// the read is `Error::Circular`.
#[dialog_common::test]
async fn it_keeps_the_clause_of_a_concept_defined_again_where_its_rule_is_retracted() -> Result<()>
{
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    assert!(check(&mut analyzer, CLAIMS).refusals().next().is_none());
    let defined = check(&mut analyzer, PAIR);
    let rules: Vec<String> = defined
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(rules.len(), 1, "{rules:?}");
    let again = format!("(retract {})\n{PAIR}", rules[0]);
    assert!(check(&mut analyzer, &again).refusals().next().is_none());
    let refused: Vec<Error> = check(&mut analyzer, CIRCLE)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(refused.as_slice(), [Error::Circular(..)]),
        "{refused:?}"
    );

    let mut notebook = notebook(&[PAIR]).await?;
    notebook.submit(&again).await?;
    notebook.submit("(assert (p:1 :app/title \"t\"))").await?;
    let (rows, _) = notebook.submit("(select (?p :x/pair ?v))").await?;
    assert_eq!(
        rows,
        [r#"(p:1 :x/pair {:a [:w "t"] :b "t"})"#],
        "the rule stands"
    );
    let refused = notebook.submit(CIRCLE).await.expect_err("refused");
    assert!(
        matches!(refused.downcast_ref::<Error>(), Some(Error::Circular(..))),
        "{refused:#}"
    );
    Ok(())
}
