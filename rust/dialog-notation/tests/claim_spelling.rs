//! older-words: some are written here on purpose.
//!
//! A relation is declared by `concept`, which names its parts, `(concept
//! :todo/tag :the app.todo/tag :as text)`: the short name, the attribute its
//! facts are kept under and the type of its value. The words and the spellings
//! before it (#2130) are no words of the notation.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, ensure};
use dialog_notation::compiler::check;
use dialog_notation::phase::{self, Claim};
use dialog_notation::{Analyzer, Error, syntax_rules};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The one claim `text` says.
fn claim(text: &str) -> Result<Claim> {
    let trees = phase::read(text)?;
    let [tree] = trees.as_slice() else {
        anyhow::bail!("one claim: {text}");
    };
    Claim::read(tree).map_err(|(_, error)| anyhow::anyhow!("{text}: {error}"))
}

/// What refuses the claim `text`, and the text it is refused at.
fn refused(text: &str) -> Result<(String, String)> {
    let checked = check(&Analyzer::new()?, text);
    let refusal = checked
        .refusals()
        .next()
        .with_context(|| format!("{text} is accepted"))?;
    let at = (refusal.span)
        .and_then(|span| span.text(text))
        .unwrap_or_default();
    Ok((refusal.message.clone(), at.to_string()))
}

/// What follows the name is said in any order, a description among it.
#[dialog_common::test]
fn it_reads_the_parts_in_any_order() -> Result<()> {
    let first = claim("(concept :todo/title :the app.todo/title :as text)")?;
    for text in ["(concept :todo/title :as text :the app.todo/title)"] {
        assert_eq!(claim(text)?, first, "{text}");
    }
    assert_eq!(
        claim("(concept :todo/title :as text :description \"Its name.\" :the app.todo/title)")?,
        claim("; Its name.\n(concept :todo/title :the app.todo/title :as text)")?
    );
    Ok(())
}

/// Each refusal is told at the part that is wrong, with the claim shown in
/// the spelling to write.
#[dialog_common::test]
fn it_refuses_a_claim_at_the_part_that_is_wrong() -> Result<()> {
    for (text, says, at) in [
        (
            "(concept :t/x :the xyz.t/x)",
            "says no `:as`",
            "(concept :t/x :the xyz.t/x)",
        ),
        (
            "(concept :t/x :as text)",
            "says no `:the`",
            "(concept :t/x :as text)",
        ),
        ("(concept :t/x :the xyz.t/x :as)", "says nothing", ":as"),
        (
            "(concept :t/x :the xyz.t/x :as text :as any)",
            "says `:as` twice",
            ":as",
        ),
        (
            "(concept :t/x :the xyz.t/x :as text :of any)",
            "says :of",
            ":of",
        ),
        (
            "(concept :t/x :the xyz.t/x :as text :cardinality :one)",
            "says :cardinality",
            ":cardinality",
        ),
        (
            "(concept :t/x :the text :as text)",
            "keeps its facts under",
            "text",
        ),
        (
            "(concept :t/x :the xyz.t/x :as nonsense)",
            "nonsense",
            "nonsense",
        ),
        ("(concept :t/x! :the xyz.t/x :as text)", "`!`", ":t/x!"),
        (
            "(concept :t/x :the xyz.t/x :as {text entity})",
            "(concept :t/x :the xyz.t/x :as {text entity})",
            "xyz.t/x",
        ),
        (
            "(concept :t/x :the xyz.t :as text)",
            "(concept :t/x :the xyz.t :as text)",
            "xyz.t",
        ),
        (
            "(concept :xyz.t/x :the xyz.t/x :as text)",
            "`(concept :t/x :the xyz.t/x :as text)`",
            ":xyz.t/x",
        ),
    ] {
        let (message, place) = refused(text)?;
        ensure!(message.contains(says), "{text}: {message}");
        assert_eq!(place, at, "{text}: {message}");
    }
    Ok(())
}

/// A claim says no layer in this spelling either.
#[dialog_common::test]
fn it_refuses_a_layer() -> Result<()> {
    let text = "(concept :t/x :the xyz.t/x :as text :in :session)";
    let checked = check(&Analyzer::new()?, text);
    let refusal = checked.refusals().next().context("accepted")?;
    ensure!(
        matches!(refusal.refusal, Some(Error::ClaimLayer(..))),
        "{refusal:?}"
    );
    let at = refusal.span.and_then(|span| span.text(text));
    assert_eq!(at, Some(":session"));
    Ok(())
}

/// A macro's author claims the names its template writes in this spelling,
/// and a document that uses the macro needs no claim of them.
#[dialog_common::test]
async fn it_claims_what_a_macro_writes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let text = "(concept :app/greeting :the demo.app/greeting :as text)\n\
                (rule (deduce (?form :syntax-expansion* `(assert (?who :app/greeting ?text))))\n  \
                  (?form :syntax-form `(app/greet ?who ?text)))\n\
                (app/greet person:ada \"Hello\")";
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    let text = "(select (person:ada :app/greeting ?text))";
    let (rows, _) = notebook.submit(text).await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// A macro may claim a relation it is given the name of, naming the parts of
/// the claim in its template.
#[dialog_common::test]
async fn it_reads_a_claim_a_macro_writes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let text = "(rule (deduce (?form :syntax-expansion* `(concept ?name :the ?the :as text)))\n  \
                  (?form :syntax-form `(app/texts ?name ?the)))";
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    let text = "(app/texts :g/name demo.g/name)\n\
                (assert (item:1 :g/name \"Oat milk\"))\n\
                (select (item:1 :g/name ?n))";
    let (rows, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// A relation is declared under its short name: one named in full is refused,
/// and what it is told to write is accepted.
#[dialog_common::test]
fn it_refuses_a_claim_of_a_name_in_full() -> Result<()> {
    let text = "(concept :app.do/part :the app.do.form/part :as any)";
    let now = "(concept :do/part :the app.do.form/part :as any)";
    let (message, _) = refused(text)?;
    assert!(message.contains(now), "{message}");
    assert!(check(&Analyzer::new()?, now).diagnostics().is_empty());
    Ok(())
}

/// The words and spellings of before #2130, each beside the one that took its
/// place.
const OLDER: [(&str, &str); 14] = [
    (
        "(effect (_ :g/buy! {:item ?i}) (assert (?i :g/done true)))",
        "(rule (_ :g/buy! {:item ?i}) (assert (?i :g/done true)))",
    ),
    (
        "(retract (effect :g/buy! @name :app.g/buys))",
        "(retract (rule :g/buy! @name :app.g/buys))",
    ),
    ("(claim :g/tag :the demo.g/tag :as text)", TAG),
    ("(claim (:g/tag text) :demo.g/tag)", TAG),
    ("(concept (:g/tag text) :demo.g/tag)", TAG),
    ("(concept (:g/tag text) {:the :demo.g/tag})", TAG),
    ("(concept (entity :g/tag text) {:the :demo.g/tag})", TAG),
    ("(concept :g/tag* :the demo.g/tag :as text)", TAG),
    ("(concept :g/tag :the :demo.g/tag :as text)", TAG),
    (
        "(concept (?i :g/open ?n) (?i :g/name ?n))",
        "(rule (deduce (?i :g/open ?n)) (?i :g/name ?n))",
    ),
    (
        "(assert (?i :g/open ?n) (?i :g/name ?n))",
        "(rule (deduce (?i :g/open ?n)) (?i :g/name ?n))",
    ),
    (
        "(concept (?i :g/open ?n) @name :g/shown (?i :g/name ?n))",
        "(rule (deduce (?i :g/open ?n)) @name :g/shown (?i :g/name ?n))",
    ),
    (
        "(concept (g:1 :g/name \"milk\"))",
        "(assert (g:1 :g/name \"milk\"))",
    ),
    (
        "(rule (deduce (?f :syntax-claim* `(concept ?n :the demo.g/x :as text))) (?f :syntax-form `(app/x ?n)))",
        "(rule (deduce (?f :syntax-concept* `(concept ?n :the demo.g/x :as text))) (?f :syntax-form `(app/x ?n)))",
    ),
];

const TAG: &str = "(concept :g/tag :the demo.g/tag :as text)";

/// The relations the forms of [`OLDER`] use.
const USED: &str = "(concept :g/name :the demo.g/name :as text)
    (concept :g/open :the demo.g/open :as text)
    (concept :g/done :the demo.g/done :as boolean)
    (concept :g/buy :the demo.g/buy :as {:item entity})";

/// An older word is refused as any other word that is none is: it declares
/// nothing, installs nothing and stores nothing, and nothing is said of what it
/// once was. What took its place is accepted.
#[dialog_common::test]
async fn it_reads_no_older_word() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let used = syntax_rules::check(&analyzer, &branch, USED, &operator).await?;
    assert!(used.diagnostics().is_empty(), "{:?}", used.diagnostics());
    analyzer.applied(&used);
    for (older, now) in OLDER {
        let checked = syntax_rules::check(&analyzer, &branch, older, &operator).await?;
        assert!(checked.refusals().next().is_some(), "{older} is accepted");
        assert_eq!(checked.steps().len(), 0, "{older}");
        assert_eq!(checked.declarations().len(), 0, "{older}");
        for said in checked.diagnostics() {
            ensure!(!said.message.contains("older"), "{older}: {}", said.message);
        }
        let checked = syntax_rules::check(&analyzer, &branch, now, &operator).await?;
        assert_eq!(
            checked.refusals().count(),
            0,
            "{now}: {:?}",
            checked.diagnostics()
        );
    }
    Ok(())
}

/// A template that writes an older word makes a form that is none, so a use of
/// the macro is refused and stores nothing.
#[dialog_common::test]
async fn it_refuses_the_use_of_a_macro_that_writes_an_older_word() -> Result<()> {
    for template in [
        "(claim ?n :the ?the :as text)",
        "(concept (?n text) ?the)",
        "(concept ?n* :the ?the :as text)",
    ] {
        let mut notebook = Notebook::open().await?;
        let rule = format!(
            "(rule (deduce (?f :syntax-expansion* `{template})) (?f :syntax-form `(app/texts ?n ?the)))"
        );
        if notebook.submit(&rule).await.is_err() {
            continue;
        }
        let used = notebook.submit("(app/texts :g/name demo.g/name)").await;
        assert!(used.is_err(), "{template}: {:?}", used?);
        let (rows, _) = notebook
            .submit("(select (?name :syntax-form _))")
            .await
            .unwrap_or_default();
        assert!(rows.is_empty(), "{template}: {rows:?}");
    }
    Ok(())
}
