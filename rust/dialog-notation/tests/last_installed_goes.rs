//! A rule saved over a keyed collection does not set an older one aside in
//! place of itself (#1825), saved one at a time and where a peer wrote them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :r/best :the app.best :as {text integer})
    (concept :r/b :the xyz.r/b :as integer) (concept :r/c :the xyz.r/c :as integer)
    (concept :p/key :the xyz.p/key :as text)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

const FACTS: &str = r#"(assert (p:1 :r/best {"x" 7})) (assert (p:1 :p/key "k"))"#;

/// The rule that worked before the last was saved, after the one it tests
/// for.
const OLDER: [&str; 2] = [
    r#"(rule (deduce (?p :r/c ?v)) (?p :r/best {"z" ?v}))"#,
    r#"(rule (deduce (?p :r/best {"y" ?v})) (?p :r/best {"x" ?v}) (unless (?p :r/c ?v)))"#,
];

/// How many rules are set aside, and the entry `y`.
async fn said(notebook: &mut Notebook) -> Result<(usize, Vec<String>)> {
    let (aside, _) = notebook
        .submit("(select (?r :rule/quarantined* ?c))")
        .await?;
    let (rows, _) = notebook.submit(r#"(select (?p :r/best {"y" ?v}))"#).await?;
    Ok((aside.len(), rows))
}

async fn keeps_the_older(newer: &[&str]) -> Result<()> {
    let answers = vec![r#"(p:1 :r/best {"y" 7})"#.to_string()];
    let (mut one, mut other) = Notebook::open_two().await?;
    one.submit(CLAIMS).await?;
    one.submit(FACTS).await?;
    for rule in OLDER {
        one.submit(rule).await?;
    }
    assert_eq!(said(&mut one).await?, (0, answers.clone()));
    for rule in newer {
        one.submit(rule).await?;
    }
    let here = said(&mut one).await?;
    assert_eq!(here.1, answers, "{newer:?}: {} set aside", here.0);

    let upstream = other.branch.set_upstream(&one.branch);
    upstream.perform(&other.operator).await?;
    let pull = (other.branch).pull(dialog_repository::Download::MinimalRanges);
    pull.perform(&other.operator).await?;
    other.submit(CLAIMS).await?;
    assert_eq!(said(&mut other).await?, here, "{newer:?} pulled");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_an_older_rule_of_a_collection() -> Result<()> {
    keeps_the_older(&["(rule (deduce (?p :r/best {?k ?v})) (?p :p/key ?k) (?p :r/c ?v))"]).await
}

#[dialog_common::test]
async fn it_keeps_an_older_rule_where_another_passes_the_value_along() -> Result<()> {
    keeps_the_older(&[
        "(rule (deduce (?p :r/b ?v)) (?p :r/c ?v))",
        "(rule (deduce (?p :r/best {?k ?v})) (?p :p/key ?k) (?p :r/b ?v))",
    ])
    .await
}
