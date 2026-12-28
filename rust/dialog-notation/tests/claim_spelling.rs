//! older-claim-spelling: both are written here on purpose.
//!
//! A claim that names its parts, `(concept :todo/tag :the app.todo/tag :as
//! text)`: the short name, the attribute its facts are kept under and the
//! type of its value. The older spelling, whose head is the name applied
//! to the type, is read beside it and is the same claim.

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

/// Each pair is one claim: the same name, attribute, type and form, so the
/// same reference and the same stored bytes wherever a claim is stored.
#[dialog_common::test]
fn it_reads_one_claim_in_either_spelling() -> Result<()> {
    for (named, applied) in [
        (
            "(concept :todo/title :the app.todo/title :as text)",
            "(claim (:todo/title text) :app.todo/title)",
        ),
        (
            "(concept :todo/title :the app.todo/title :as text)",
            "(claim (:todo/title text) {:the :app.todo/title})",
        ),
        (
            "(concept :todo/tag* :the app.todo/tag :as text)",
            "(claim (:todo/tag* text) :app.todo/tag)",
        ),
        (
            "(concept :todo/due :the app.todo/due :as (option text))",
            "(claim (:todo/due (option text)) :app.todo/due)",
        ),
        // A record whose only member is `:of` is that record, here as in the
        // fact it is a claim of, `(:todo/drop! {:of ?t})`.
        (
            "(concept :todo/drop :the app.todo/drop :as {:of entity})",
            "(claim (:todo/drop {:of entity}) :app.todo/drop)",
        ),
        (
            "(concept :todo/move :the app.todo/move :as {:of entity :to text})",
            "(claim (:todo/move {:of entity :to text}) :app.todo/move)",
        ),
        (
            "(concept :todo/status :the app.todo/status :as [:todo :done])",
            "(claim (:todo/status [:todo :done]) :app.todo/status)",
        ),
        (
            "(concept :todo/create :the app.todo/create :as {:title text :due (option text)})",
            "(claim (:todo/create {:title text :due (option text)}) :app.todo/create)",
        ),
        (
            "(concept :list/name :the app.list.name :as {text entity})",
            "(claim (:list/name {text entity}) :app.list.name)",
        ),
        (
            "(concept :list/item* :the app.list.item :as {position entity})",
            "(claim (:list/item* {position entity}) :app.list.item)",
        ),
        (
            "(concept :todo/any :the app.todo/any :as any)",
            "(claim (:todo/any any) :app.todo/any)",
        ),
        (
            "; What it is called.\n(concept :todo/title :the app.todo/title :as text)",
            "; What it is called.\n(claim (:todo/title text) :app.todo/title)",
        ),
    ] {
        let (named_claim, applied_claim) = (claim(named)?, claim(applied)?);
        assert_eq!(named_claim, applied_claim, "{named}");
        assert_eq!(
            named_claim.form.reference()?,
            applied_claim.form.reference()?,
            "{named}"
        );
    }
    Ok(())
}

/// What follows the name is said in any order, a description among it, and
/// the attribute may be the keyword it is elsewhere.
#[dialog_common::test]
fn it_reads_the_parts_in_any_order() -> Result<()> {
    let first = claim("(concept :todo/title :the app.todo/title :as text)")?;
    for text in [
        "(concept :todo/title :as text :the app.todo/title)",
        "(concept :todo/title :the :app.todo/title :as text)",
    ] {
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

/// Facts written under one spelling are read under the other: declaring the
/// claim again in the other spelling replaces nothing.
#[dialog_common::test]
async fn it_reads_facts_written_under_the_other_spelling() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let text = "(claim (:g/name text) :demo.g/name)\n\
                (claim (:g/tag* text) :demo.g/tag)\n\
                (assert (item:1 :g/name \"Oat milk\"))\n\
                (assert (item:1 :g/tag* \"dairy\"))\n\
                (assert (item:1 :g/tag* \"organic\"))";
    notebook.submit(text).await?;
    let text = "(concept :g/name :the demo.g/name :as text)\n\
                (concept :g/tag :the demo.g/tag :as text)\n\
                (concept :g/label :the demo.g/label :as {:name text :tag text})\n\
                (rule (deduce (?i :g/label* {:name ?n :tag ?t}))\n  \
                  (?i :g/name ?n :g/tag* ?t))";
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    let (rows, _) = notebook
        .submit("(select (item:1 :g/label* {:name ?n :tag ?t}))")
        .await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    ensure!(rows.iter().all(|row| row.contains("Oat milk")), "{rows:?}");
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
    let text = "(app/texts :g/name :demo.g/name)\n\
                (assert (item:1 :g/name \"Oat milk\"))\n\
                (select (item:1 :g/name ?n))";
    let (rows, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// What stands before `:the` in the claim to write in place of `text`.
fn described(text: &str) -> &str {
    match text.contains(":description") {
        true => " :description \"One.\" :the",
        false => " :the",
    }
}

/// Each older way to write a claim is read, and the check warns of it with
/// the claim to write. A claim that names its parts is told nothing.
#[dialog_common::test]
fn it_warns_of_a_claim_written_in_an_older_way() -> Result<()> {
    let warned = |text: &str| -> Result<Vec<String>> {
        let checked = check(&Analyzer::new()?, text);
        assert_eq!(checked.refusals().count(), 0, "{text}");
        let warned = checked.diagnostics().iter();
        Ok(warned.map(|warned| warned.message.clone()).collect())
    };
    let now = "(concept :todo/tag :the app.todo/tag :as text)";
    for text in [
        "(claim (:todo/tag text) :app.todo/tag)",
        "(claim (:todo/tag text) {:the :app.todo/tag :cardinality :one})",
        "(claim (:todo/tag* text) :app.todo/tag)",
        "(claim (:todo/tag* text) {:the :app.todo/tag :cardinality :many})",
        "(concept :todo/tag* :the app.todo/tag :as text)",
        "(concept :todo/tag :the :app.todo/tag :as text)",
        "(concept :todo/tag :as text :the :app.todo/tag)",
        "(claim (:todo/tag text) :description \"One.\" :app.todo/tag)",
        "(claim (:todo/tag text) :app.todo/tag :description \"One.\")",
        "(claim (:todo/tag text) {:the :app.todo/tag} :description \"One.\")",
        "(concept :todo/tag* :description \"One.\" :the app.todo/tag :as text)",
    ] {
        let said = warned(text)?;
        assert_eq!(said.len(), 1, "{text}: {said:?}");
        assert!(
            said[0].contains(&format!(
                "write `{}`",
                now.replace(" :the", described(text))
            )),
            "{text}: {said:?}"
        );
    }
    // One that is a value is what it is written as.
    for text in [
        "(concept :x/v :the app.x/v :as any) (assert (x:1 :x/v '(claim (:p/tag text) :demo.p/tag)))",
        "(concept :x/v :the app.x/v :as any) (assert (x:1 :x/v `(claim (:p/tag text) :demo.p/tag)))",
    ] {
        assert_eq!(warned(text)?, Vec::<String>::new(), "{text}");
    }
    for text in [
        now,
        "(concept :todo/tag :as text :the app.todo/tag)",
        "(concept :todo/tag :as text :description \"One.\" :the app.todo/tag)",
        "; One.\n(concept :todo/note :the app.todo/note :as {:tags text})",
    ] {
        assert_eq!(warned(text)?, Vec::<String>::new(), "{text}");
    }
    Ok(())
}

/// A claim names a short relation, with a star or without: one that names it
/// in full is refused, and the claim it is told to write is accepted.
#[dialog_common::test]
fn it_refuses_a_claim_of_a_name_in_full_with_a_star() -> Result<()> {
    for text in [
        "(concept :app.do/part* :the app.do.form/part :as any)",
        "(concept :app.do/part :the app.do.form/part :as any)",
        "(claim (:app.do/part* any) :app.do.form/part)",
    ] {
        let checked = check(&Analyzer::new()?, text);
        let refusals: Vec<_> = checked.refusals().map(|refusal| &refusal.refusal).collect();
        assert!(
            matches!(refusals.as_slice(), [Some(Error::Refused(_))]),
            "{text}: {refusals:?}"
        );
        // It is told the one thing, and no older spelling beside it.
        assert_eq!(checked.diagnostics().len(), 1, "{text}");
        let now = "(concept :do/part :the app.do.form/part :as any)";
        let (message, _) = refused(text)?;
        assert!(message.contains(now), "{text}: {message}");
        assert!(check(&Analyzer::new()?, now).diagnostics().is_empty());
    }
    Ok(())
}

/// The author of a macro is told of the claim its template writes, and not
/// of one it reads a form by, which is the form it takes.
#[dialog_common::test]
async fn it_warns_of_an_older_claim_a_template_writes() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let analyzer = Analyzer::new()?;
    let warned = async |text: String| -> Result<Vec<String>> {
        let checked = syntax_rules::check(&analyzer, &branch, &text, &operator).await?;
        let refused: Vec<_> = checked.refusals().map(|said| &said.message).collect();
        assert!(refused.is_empty(), "{text}: {refused:?}");
        let warned = checked.diagnostics().iter();
        Ok(warned.map(|warned| warned.message.clone()).collect())
    };
    let rule = |template: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `{template})) (?f :syntax-form `(x/f ?n ?the ?t)))"
        )
    };
    for (template, now) in [
        ("(claim (?n ?t) ?the)", "(concept ?n :the ?the :as ?t)"),
        (
            "(claim (?n ?t) {:the ?the})",
            "(concept ?n :the ?the :as ?t)",
        ),
        (
            "(concept ?n :the :demo.p/tag :as ?t)",
            "(concept ?n :the demo.p/tag :as ?t)",
        ),
    ] {
        let said = warned(rule(template)).await?;
        assert!(
            matches!(said.as_slice(), [one] if one.contains(&format!("write `{now}`"))),
            "{template}: {said:?}"
        );
    }
    for text in [
        rule("(concept ?n :the ?the :as ?t)"),
        "(concept :x/v :the app.x/v :as any)
         (rule (deduce (?f :syntax-expansion* `(assert (?x :x/v `(claim (:p/tag text) :demo.p/tag)))))
           (?f :syntax-form `(x/f ?x)))"
            .to_string(),
        "(rule (deduce (?f :syntax-expansion* `(concept ?n :the demo.p/tag :as ?t)))
           (?f :syntax-form `(x/f (claim (?n ?t) :demo.p/tag))))"
            .to_string(),
    ] {
        assert_eq!(warned(text.clone()).await?, Vec::<String>::new(), "{text}");
    }
    Ok(())
}
