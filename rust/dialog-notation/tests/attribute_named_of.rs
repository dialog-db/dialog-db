//! An attribute whose name is `of` is claimed, written and read as one of
//! any other name (#2094).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_corpus::Entity;
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::phase::{Kind, engine};
use dialog_notation::{Analyzer, Step};
use dialog_query::{DeductiveRule, InductiveRule, the};
use dialog_repository::{CommitError, Download};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Documents that claim, write and read an attribute named `on`.
const SAID: [&[&str]; 9] = [
    // One text, written over and retracted.
    &[
        r#"(concept :a/kind :the xyz.a/on :as text)
           (assert (t:1 :a/kind "x")) (assert (t:2 :a/kind "y"))"#,
        "(select (?t :a/kind ?v))",
        r#"(assert (t:1 :a/kind "z")) (retract (t:2 :a/kind "y"))"#,
        "(select (?t :a/kind ?v))",
        r#"(select (?t :a/kind "z"))"#,
        "(select (t:1 :a/kind ?v))",
    ],
    // Called by its own name.
    &[
        r#"(concept :a/on :the xyz.a/on :as text) (assert (t:1 :a/on "x"))"#,
        "(select (?t :a/on ?v))",
    ],
    // Several of one entity.
    &[
        r#"(concept :a/kind :the xyz.a/on :as text)
           (assert (t:1 :a/kind* "x")) (assert (t:1 :a/kind* "y"))"#,
        "(select (?t :a/kind* ?v))",
        r#"(retract (t:1 :a/kind* "x"))"#,
        "(select (?t :a/kind* ?v))",
    ],
    // A record, with a member of that name and with none.
    &[
        r#"(concept :a/kind :the xyz.a/on :as {:x text})
           (concept :a/pair :the xyz.b/on :as {:of text :x text})
           (assert (t:1 :a/kind {:x "x"})) (assert (t:1 :a/pair {:of "o" :x "x"}))"#,
        "(select (?t :a/kind {:x ?x}))",
        "(select (?t :a/pair {:of ?o :x ?x}))",
    ],
    // Beside another attribute of the domain, and joined through an entity.
    &[
        r#"(concept :a/kind :the xyz.a/on :as entity) (concept :a/name :the xyz.a/name :as text)
           (assert (t:1 :a/kind t:2)) (assert (t:1 :a/name "one")) (assert (t:2 :a/name "two"))"#,
        "(select {:t ?t :n ?n} (?t :a/name ?n) (?s :a/kind ?t) (?t :a/name ?n))",
    ],
    // The primitive form.
    &[
        r#"(concept :a/go :the xyz.a/go :as {:item entity :to text})
           (concept :a/kind :the xyz.a/on :as text)
           (induce {:when #{(_ :a/go! {:item ?t :to ?v})}
                    :assert #{(:memory claim-one {:the :xyz.a/on :of ?t :is ?v})}})"#,
        r#"(:a/go! {:item t:1 :to "x"})"#,
        "(select (?t :a/kind ?v))",
    ],
    // Rules that read it, conclude it, and ask that there is none.
    &[
        r#"(concept :a/kind :the xyz.a/on :as text) (concept :a/name :the xyz.a/name :as text)
           (concept :a/said :the xyz.a/said :as text) (concept :a/none :the xyz.a/none :as text)
           (concept :a/of-all :the xyz.c/on :as natural)
           (rule (deduce (?t :a/said ?v)) (?t :a/kind ?v))
           (rule (deduce (?t :a/none ?n)) (?t :a/name ?n) (unless (?t :a/kind _)))
           (rule (deduce (?t :a/of-all (count ?v))) (?t :a/kind _) (?t :a/kind* ?v))
           (assert (t:1 :a/kind "x")) (assert (t:1 :a/name "one")) (assert (t:2 :a/name "two"))"#,
        "(select (?t :a/said ?v))",
        "(select (?t :a/none ?v))",
        "(select (?t :a/of-all ?v))",
    ],
    // An effect that it fires, and that writes it.
    &[
        r#"(concept :a/kind :the xyz.a/on :as text) (concept :b/kind :the xyz.b/on :as text)
           (rule (?t :a/kind ?v) @name :xyz.e/copy (unless (?t :b/kind ?v))
             (assert (?t :b/kind ?v)))"#,
        r#"(assert (t:1 :a/kind "x"))"#,
        "(select (?t :b/kind ?v))",
    ],
    // In a layer, and as a command.
    &[
        r#"(concept :a/kind :the xyz.a/on :as text)
           (concept :b/kind :the xyz.b/on :as text)
           (rule (?t :a/kind! ?v) @name :xyz.e/go (assert (?t :b/kind ?v :in :session)))"#,
        r#"(assert (t:1 :a/kind! "x"))"#,
        "(select (?t :b/kind ?v :in :session))",
    ],
];

/// `text` with the attribute named `name` where it is named `on`.
fn naming(text: &str, name: &str) -> String {
    let mut text = text.to_string();
    for (at, after) in [
        (".a/on", ".a/"),
        (".b/on", ".b/"),
        (".c/on", ".c/"),
        (":a/on", ":a/"),
    ] {
        text = text.replace(at, &format!("{after}{name}"));
    }
    text
}

#[dialog_common::test]
async fn it_says_and_reads_it_as_an_attribute_of_another_name() -> Result<()> {
    let mut wrong = Vec::new();
    for documents in SAID {
        let (mut of, mut on) = (Notebook::open().await?, Notebook::open().await?);
        for document in documents {
            let expected = on.submit(document).await?;
            let expected: Vec<_> = expected.0.iter().map(|row| naming(row, "of")).collect();
            if document.starts_with("(select") {
                assert!(!expected.is_empty(), "nothing answers {document}");
            }
            match of.submit(&naming(document, "of")).await {
                Ok((rows, said)) if rows == expected && said.is_empty() => {}
                Ok(other) => wrong.push(format!("{document}\n  {other:?}\n  not {expected:?}")),
                Err(error) => wrong.push(format!("{document}\n  {error:#}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The answers of `standing` now, sorted.
async fn answers(standing: &mut Standing, notebook: &Notebook) -> Result<Vec<String>> {
    let polled = standing.poll(&notebook.operator).await?;
    let mut rows: Vec<String> = (polled.iter().flat_map(|rows| rows.iter()))
        .map(ToString::to_string)
        .collect();
    rows.sort();
    Ok(rows)
}

/// A fact that another replica wrote, with no notation, is read by a select,
/// through a rule and by a live query, which follows what is written after.
#[dialog_common::test]
async fn it_reads_what_a_peer_wrote_and_follows_it() -> Result<()> {
    let (mut ours, theirs) = Notebook::open_two().await?;
    ours.submit(
        "(concept :a/of :the xyz.a/of :as text) (concept :a/said :the xyz.a/said :as text)
         (rule (deduce (?t :a/said ?v)) (?t :a/of ?v))",
    )
    .await?;
    let live = Live::new(ours.branch.clone());
    let mut fact = live.standing(&ours.select("(select (?t :a/of ?v))")?)?;
    let mut said = live.standing(&ours.select("(select (?t :a/said ?v))")?)?;
    assert_eq!(answers(&mut fact, &ours).await?, [""; 0]);
    assert_eq!(answers(&mut said, &ours).await?, [""; 0]);

    let of = "t:1".parse::<Entity>()?;
    let theirs_said = the!("xyz.a/of").of(of).is("x".to_string());
    theirs
        .branch
        .transact(|transaction| {
            let fact = theirs_said.clone();
            async move { Ok::<_, CommitError>(transaction.assert(fact)) }
        })
        .perform(&theirs.operator)
        .await?;
    let upstream = ours.branch.set_upstream(&theirs.branch);
    upstream.perform(&ours.operator).await?;
    ours.branch
        .pull(Download::MinimalRanges)
        .perform(&ours.operator)
        .await?;
    let held = r#"(t:1 :a/of "x")"#;
    assert_eq!(ours.submit("(select (?t :a/of ?v))").await?.0, [held]);
    assert_eq!(answers(&mut fact, &ours).await?, [held]);
    assert_eq!(answers(&mut said, &ours).await?, [r#"(t:1 :a/said "x")"#]);

    ours.submit(r#"(retract (t:1 :a/of "x")) (assert (t:2 :a/of "y"))"#)
        .await?;
    assert_eq!(answers(&mut fact, &ours).await?, [r#"(t:2 :a/of "y")"#]);
    assert_eq!(answers(&mut said, &ours).await?, [r#"(t:2 :a/said "y")"#]);
    Ok(())
}

/// Rules that read, conclude, write and retract an attribute named `of`, or
/// ask that there is none.
const RULES: [&str; 6] = [
    "(deduce {:when #{(?t :a/of ?v)} :assert #{(?t :a/said ?v)}})",
    "(deduce {:when #{(?t :a/said ?v)} :assert #{(?t :a/of ?v)}})",
    "(deduce {:when #{(?t :a/said ?v) (unless (?t :a/of _))} :assert #{(?t :a/other ?v)}})",
    "(induce {:when #{(_ :a/go! {:item ?t :to ?v})} :assert #{(?t :a/of ?v)}})",
    "(induce {:when #{(_ :a/go! {:item ?t :to _}) (?t :a/of ?v)} :retract #{(?t :a/of ?v)}})",
    "(induce {:when #{(_ :a/go! {:item ?t :to ?v})} :assert #{(?t :b/of {:x ?v})}})",
];

/// Such a rule, shown as text and read again, is the same rule.
#[dialog_common::test]
fn it_is_the_same_rule_shown_as_text_and_read_again() -> Result<()> {
    let compiled = |text: &str| -> Result<Step> {
        let checked = check(&Analyzer::new()?, text);
        let rule = |step: &&Step| matches!(step, Step::Deduce(_) | Step::Induce(_));
        let found = checked.steps().iter().find(rule).cloned();
        found.ok_or_else(|| anyhow!("no rule: {text}: {:?}", checked.diagnostics()))
    };
    for rule in RULES {
        let (shown, entity) = match compiled(&format!(
            "(concept :a/of :the xyz.a/of :as text) (concept :a/said :the xyz.a/said :as text)
             (concept :a/other :the xyz.a/other :as text) (concept :b/of :the xyz.b/of :as {{:x text}})
             (concept :a/go :the xyz.a/go :as {{:item entity :to text}}) {rule}"
        ))? {
            Step::Deduce(rule) => {
                let back = DeductiveRule::read(&rule.encode())?;
                let body = back
                    .definition()
                    .ok_or_else(|| anyhow!("a rule of writes"))?;
                let body = body.deduce;
                let (when, unless) = (&body.when, &body.unless);
                let shown = engine::shown(Kind::Deduce, when, unless, &body.assert, &[])?;
                (shown.form().to_string(), rule.this())
            }
            Step::Induce(rule) => {
                let body = InductiveRule::read(&rule.encode())?.descriptor().induce;
                let (when, unless) = (&body.when, &body.unless);
                let (assert, retract) = (&body.assert, &body.retract);
                let shown = engine::shown(Kind::Induce, when, unless, assert, retract)?;
                (shown.form().to_string(), rule.this())
            }
            step => return Err(anyhow!("{step:?} is no rule")),
        };
        let again = match compiled(&shown)? {
            Step::Deduce(rule) => rule.this(),
            Step::Induce(rule) => rule.this(),
            step => return Err(anyhow!("{step:?} is no rule")),
        };
        assert_eq!(again, entity, "{rule}\nshown as {shown}");
    }
    Ok(())
}
