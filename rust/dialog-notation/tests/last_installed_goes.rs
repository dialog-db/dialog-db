//! A rule saved over a keyed collection does not set an older one aside in
//! place of itself (#1825): one that closes a loop is refused where it is
//! saved, and set aside where a peer wrote it, and the older one answers.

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

/// The last of `newer` closes a loop: saved, it is refused, and the rule
/// that worked goes on answering. Written by a peer that has none of the
/// older ones, and later than they were, it arrives by a pull: it is set
/// aside, and the older rule answers as before.
async fn keeps_the_older(newer: &[&str]) -> Result<()> {
    let answers = vec![r#"(p:1 :r/best {"y" 7})"#.to_string()];
    let mut one = Notebook::open().await?;
    older(&mut one).await?;
    let (last, before) = newer.split_last().expect("a rule");
    for rule in before {
        one.submit(rule).await?;
    }
    let refused = match one.submitted(last).await {
        Ok(answer) => panic!("{last} closes a loop: {answer:?}"),
        Err(refused) => format!("{refused:#}"),
    };
    assert!(refused.contains("closes-cycle: "), "{last}: {refused}");
    assert_eq!(said(&mut one).await?, (0, answers.clone()), "{last}");

    for theirs in [true, false] {
        let (mut one, mut other) = Notebook::open_two().await?;
        older(&mut one).await?;
        other.submit(CLAIMS).await?;
        // Commits enough that its rules are the later ones.
        for at in 0..16 {
            other
                .submit(&format!(r#"(assert (p:{} :p/key "k"))"#, at + 2))
                .await?;
        }
        for rule in newer {
            other.submit(rule).await?;
        }
        assert_eq!(said(&mut one).await?, (0, answers.clone()));
        let (into, from) = match theirs {
            true => (&mut one, &other),
            false => (&mut other, &one),
        };
        let upstream = into.branch.set_upstream(&from.branch);
        upstream.perform(&into.operator).await?;
        let pull = (into.branch).pull(dialog_repository::Download::MinimalRanges);
        pull.perform(&into.operator).await?;
        let found = said(into).await?;
        assert_eq!(found, (1, answers.clone()), "{newer:?}, theirs {theirs}");
    }
    Ok(())
}

/// A book of the older rules, each saved.
async fn older(notebook: &mut Notebook) -> Result<()> {
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    for rule in OLDER {
        notebook.submit(rule).await?;
    }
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
