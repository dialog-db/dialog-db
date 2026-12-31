//! What a read through a transaction answers of the writes staged in
//! it, against what committing them makes true: the ground the crate's
//! driver stands on when a write's premises reads what earlier forms of
//! its document wrote.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptConclusion;
use dialog_query::query::Output as _;
use dialog_repository::{Branch, Transaction};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :r/o :the xyz.r/o :as text)
(concept :d/v :the xyz.d/v :as text)
(concept :r/item :the xyz.r/item :as {:o text})
(rule (deduce (?t :r/item {:o ?o})) (?t :r/o ?o))"#;

/// The steps of `text`, refused if any form of it is.
fn steps(analyzer: &mut Analyzer, text: &str) -> Vec<Step> {
    let checked = check(analyzer, text);
    analyzer.applied(&checked);
    assert!(
        checked.refusals().next().is_none(),
        "{text}: {:?}",
        checked.diagnostics()
    );
    checked.steps().to_vec()
}

/// A transaction of `steps` on `branch`.
fn staged(branch: &Branch, steps: Vec<Step>) -> Transaction<&Branch> {
    let mut transaction = branch.transaction();
    for step in steps {
        transaction = match step {
            Step::Assert(statement) => transaction.assert(statement),
            Step::Retract(statement) => transaction.retract(statement),
            Step::Deduce(rule) => transaction.assert(*rule),
            other => panic!("{other:?}"),
        };
    }
    transaction
}

/// What `read`, a write's premise, answers: through a transaction that stages
/// `document` over `stored`, and on the branch once that transaction is
/// committed.
async fn compare(stored: &str, document: &str, read: &str) -> Result<(Vec<String>, Vec<String>)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    staged(&branch, steps(&mut analyzer, CLAIMS))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    staged(&branch, steps(&mut analyzer, stored))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;

    let probe = asking(&read);
    let probed = steps(&mut analyzer, &probe);
    let [Step::Query(query)] = probed.as_slice() else {
        panic!("{probe} is no query: {probed:?}");
    };
    let answers = |rows: &[ConceptConclusion]| -> Result<Vec<String>> {
        let mut all = rows
            .iter()
            .map(|row| Ok(query.row(row)?.to_string()))
            .collect::<Result<Vec<_>>>()?;
        all.sort();
        all.dedup();
        Ok(all)
    };

    let document = steps(&mut analyzer, document);
    assert!(
        query.rule.is_none(),
        "{read} reads through a rule of its own"
    );
    let transaction = staged(&branch, document.clone());
    let through: Vec<ConceptConclusion> = transaction
        .query()
        .select(query.select.clone())
        .perform(&operator)
        .try_vec()
        .await?;
    let through = answers(&through)?;
    drop(transaction);

    staged(&branch, document)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let mut layer = branch.query();
    if let Some(rule) = &query.rule {
        layer = layer.with(rule.clone());
    }
    let committed: Vec<ConceptConclusion> = layer
        .select(query.select.clone())
        .perform(&operator)
        .try_vec()
        .await?;
    Ok((through, answers(&committed)?))
}

/// A read through a transaction answers what its commit then holds: an
/// assert over a stored claim of a `:one` field, read through the
/// concept and through the relation; a retract of a stored claim; an
/// assert and then a retract of one claim, and a retract and then an
/// assert; and a relation a rule installed in the document derives.
#[dialog_common::test]
async fn it_reads_through_a_transaction_what_its_commit_holds() -> Result<()> {
    let stored = r#"(assert (x:1 :r/o "A"))"#;
    let mut differ = Vec::new();
    for (document, read) in [
        (r#"(assert (x:1 :r/o "B"))"#, "(x:1 :r/item {:o ?v})"),
        (r#"(assert (x:1 :r/o "B"))"#, "(x:1 :r/o ?v)"),
        (r#"(retract (x:1 :r/o "A"))"#, "(x:1 :r/o ?v)"),
        (
            r#"(assert (x:2 :r/o "A")) (assert (x:2 :r/o "B"))"#,
            "(x:2 :r/o ?v)",
        ),
        (
            r#"(assert (x:1 :r/o "C")) (retract (x:1 :r/o "C"))"#,
            "(x:1 :r/o ?v)",
        ),
        (
            r#"(retract (x:1 :r/o "A")) (assert (x:1 :r/o "A"))"#,
            "(x:1 :r/o ?v)",
        ),
        (
            r#"(rule (deduce (?t :d/v ?v)) (?t :r/o ?v)) (assert (x:1 :r/o "C"))"#,
            "(x:1 :d/v ?v)",
        ),
    ] {
        let (through, committed) = compare(stored, document, read).await?;
        if through != committed {
            differ.push((document, read, through, committed));
        }
    }
    assert!(differ.is_empty(), "{differ:?}");
    Ok(())
}
