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

/// `mine` with what `theirs` holds, or the other way round, whose rules are the
/// later ones: the older rules on one side, `newer` on the other, and the one
/// that pulled.
async fn pulled(newer: &[&str], theirs: bool) -> Result<Notebook> {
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
    let (into, from) = match theirs {
        true => (one, &other),
        false => (other, &one),
    };
    let upstream = into.branch.set_upstream(&from.branch);
    upstream.perform(&into.operator).await?;
    let pull = (into.branch).pull(dialog_repository::Download::MinimalRanges);
    pull.perform(&into.operator).await?;
    Ok(into)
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
        let found = said(&mut pulled(newer, theirs).await?).await?;
        assert_eq!(found, (1, answers.clone()), "{newer:?}, theirs {theirs}");
    }
    Ok(())
}

/// The last of `newer` concludes any entry from what the older rule tests for,
/// which rests on `"z"` and never on `"y"`: no loop goes through the test. It is
/// saved, and every rule answers, saved here or pulled.
async fn stands_beside_the_older(newer: &[&str]) -> Result<()> {
    let mut one = Notebook::open().await?;
    older(&mut one).await?;
    for rule in newer {
        one.submit(rule).await?;
    }
    let mut books = vec![one];
    for theirs in [true, false] {
        books.push(pulled(newer, theirs).await?);
    }
    for (at, book) in books.iter_mut().enumerate() {
        let before = vec![r#"(p:1 :r/best {"y" 7})"#.to_string()];
        assert_eq!(said(book).await?, (0, before), "{newer:?}, {at}");
        // Tested for, 7 goes from `"y"`, and the newer rule concludes it.
        book.submit(r#"(assert (p:1 :r/best {"z" 7}))"#).await?;
        assert_eq!(said(book).await?, (0, vec![]), "{newer:?}, {at}");
        let (rows, _) = book.submit(r#"(select (p:1 :r/best {"k" ?v}))"#).await?;
        assert_eq!(rows, [r#"(p:1 :r/best {"k" 7})"#], "{newer:?}, {at}");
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
    keeps_the_older(&[r#"(rule (deduce (?p :r/best {"z" ?v})) (?p :r/best {"y" ?v}))"#]).await
}

#[dialog_common::test]
async fn it_keeps_an_older_rule_where_another_passes_the_value_along() -> Result<()> {
    keeps_the_older(&[
        r#"(rule (deduce (?p :r/b ?v)) (?p :r/best {"y" ?v}))"#,
        r#"(rule (deduce (?p :r/best {"z" ?v})) (?p :r/b ?v))"#,
    ])
    .await
}

#[dialog_common::test]
async fn it_saves_a_rule_of_every_entry_that_closes_no_loop() -> Result<()> {
    stands_beside_the_older(&["(rule (deduce (?p :r/best {?k ?v})) (?p :p/key ?k) (?p :r/c ?v))"])
        .await?;
    stands_beside_the_older(&[
        "(rule (deduce (?p :r/b ?v)) (?p :r/c ?v))",
        "(rule (deduce (?p :r/best {?k ?v})) (?p :p/key ?k) (?p :r/b ?v))",
    ])
    .await
}
