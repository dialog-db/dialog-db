//! `(rule (deduce HEAD) premise…)` concludes its head while its premises hold, and
//! `(assert FACT)` stores the fact until it is retracted.
//!
//! older-words: some are written here on purpose.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Checked, Error, Severity, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
(concept :grocery/name :the app.grocery/name :as text)
(concept :grocery/done :the app.grocery/done :as boolean)
(concept :grocery/open :the app.grocery/open :as text)
(concept :grocery/tag :the app.grocery/tag :as natural)
(concept :grocery/card :the app.grocery/card :as {:name text})
(concept :grocery/page :the app.grocery/page :as {:html any})
(concept :grocery/top :the app.grocery/top :as {:tag natural})
(concept :grocery/buy :the app.grocery/buy :as {:item entity})
(concept :grocery/pick :the app.grocery/pick :as entity)";

const OPEN: &str = "(rule (deduce (?item :grocery/open ?name))
  (?item :grocery/name ?name)
  (unless (?item :grocery/done true)))";

/// `text` checked after [`CLAIMS`].
fn checked(text: &str) -> Result<Checked> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    analyzer.applied(&check(&analyzer, CLAIMS));
    Ok(check(&analyzer, text))
}

/// What refuses `text`.
fn refused(text: &str) -> Result<Error> {
    checked(text)?
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone())
        .with_context(|| format!("{text} is accepted"))
}

/// The entities of the rules `text` installs.
fn rules(text: &str) -> Result<Vec<String>> {
    let checked = checked(text)?;
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text}: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect())
}

/// What `text` is warned of.
fn warnings(text: &str) -> Result<Vec<String>> {
    let checked = checked(text)?;
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text}: {}", refused.message);
    }
    Ok(checked
        .diagnostics()
        .iter()
        .filter(|said| said.severity() == Severity::Warning)
        .map(|said| said.message.clone())
        .collect())
}

async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// What is concluded holds while the premises do, and comes back with them.
#[dialog_common::test]
async fn it_holds_while_its_premises_do() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(OPEN).await?;
    let open = "(select (?item :grocery/open ?name))";
    let milk = ["(item:1 :grocery/open \"milk\")"];
    assert!(rows(&mut notebook, open).await?.is_empty());
    notebook
        .submit("(assert (item:1 :grocery/name \"milk\"))")
        .await?;
    assert_eq!(rows(&mut notebook, open).await?, milk);
    notebook
        .submit("(assert (item:1 :grocery/done true))")
        .await?;
    assert!(rows(&mut notebook, open).await?.is_empty());
    notebook
        .submit("(retract (item:1 :grocery/done true))")
        .await?;
    assert_eq!(rows(&mut notebook, open).await?, milk);
    Ok(())
}

/// An `assert` with no premise makes no rule, and its fact stays until it is
/// retracted. One that leaves its entity open is refused.
#[dialog_common::test]
async fn it_stores_a_fact_with_no_premise() -> Result<()> {
    let fact = "(assert (item:1 :grocery/open \"milk\"))";
    assert!(rules(fact)?.is_empty());
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(fact).await?;
    let open = "(select (?item :grocery/open ?name))";
    assert_eq!(rows(&mut notebook, open).await?.len(), 1);
    notebook
        .submit("(retract (item:1 :grocery/open \"milk\"))")
        .await?;
    assert!(rows(&mut notebook, open).await?.is_empty());

    let open = refused("(assert (?item :grocery/open \"milk\"))")?;
    assert!(
        matches!(&open, Error::Refused(why) if why.contains("add the premises")),
        "{open:?}"
    );
    Ok(())
}

/// A rule whose premises are equalities alone stays a rule, also with an
/// attribute after its head: put in its place, `milk` leaves no premise, and
/// the fact would be stored.
#[dialog_common::test]
fn it_is_a_rule_where_only_an_equality_must_hold() -> Result<()> {
    for rule in [
        "(rule (deduce (item:1 :grocery/open ?name)) (?name = \"milk\"))",
        "(rule (deduce (item:1 :grocery/open ?name)) :description \"To buy.\" (?name = \"milk\"))",
    ] {
        assert_eq!(rules(rule)?.len(), 1, "{rule}");
    }
    Ok(())
}

/// A rule concludes through the claim of its relation, whatever type its
/// premises give the value, and an entry into a keyed claim. What the claim
/// cannot hold is refused as any write of it is, by what is wrong.
#[dialog_common::test]
async fn it_concludes_through_the_claim_of_its_relation() -> Result<()> {
    const MORE: &str = "
(concept :grocery/aisle :the app.grocery.aisle :as {text text})
(concept :grocery/count :the app.grocery/count :as integer)
(concept :grocery/weight :the app.grocery/weight :as float)";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(MORE).await?;
    notebook
        .submit(
            "(rule (deduce (?item :grocery/aisle* {?name \"dairy\"})) (?item :grocery/name ?name))
             (assert (item:1 :grocery/name \"milk\"))",
        )
        .await?;
    let entries = rows(
        &mut notebook,
        "(select (?item :grocery/aisle* {?name ?aisle}))",
    )
    .await?;
    assert_eq!(entries.len(), 1, "{entries:?}");
    let weight = "(rule (deduce (?item :grocery/weight ?count)) (?item :grocery/count ?count))";
    let error = refused(&format!("{MORE} {weight}"))?;
    assert!(
        matches!(&error, Error::Mistyped(said) if said.declared == "float"),
        "{error:?}"
    );
    let error =
        refused("(rule (deduce (?item :grocery/top {:name ?n})) (?item :grocery/name ?n))")?;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("no concept of `:grocery/top` with its record")),
        "{error:?}"
    );
    Ok(())
}

/// An `assert` stores its fact, so one with premises is refused with the rule
/// it was, wherever it stands: with an attribute, of facts alone, in a
/// template, and as what a template gives. The rule it shows is accepted.
#[dialog_common::test]
fn it_refuses_an_assert_with_premises() -> Result<()> {
    for (parts, given) in [
        ("(?item :grocery/done true)", "(?item :grocery/tag* 1)"),
        (
            "(?item :grocery/done true)",
            ":description \"Done.\" (?item :grocery/tag* 1)",
        ),
        (
            "(item:1 :grocery/done true)",
            "(item:1 :grocery/name \"milk\")",
        ),
    ] {
        let error = refused(&format!("(assert {parts} {given})"))?;
        let rule = format!("(rule (deduce {parts}) {given})");
        assert!(
            matches!(&error, Error::Retired(old, now)
                if old == "`(assert HEAD premise…)`" && now.contains(&rule)),
            "{error:?}"
        );
        assert_eq!(rules(&rule)?.len(), 1, "{rule}");
    }
    Ok(())
}

/// A rule of several `deduce` is as many rules, but it is one form of its
/// document: what is said of it is said once, of the part as it is written,
/// nothing of it is kept where a part is refused, and the forms after it are
/// said where they stand.
#[dialog_common::test]
fn it_says_of_a_rule_of_several_deduces_where_it_is_written() -> Result<()> {
    let done = "(deduce (?i :grocery/done true))";
    for (text, meant) in [
        (
            format!("(rule {done} (deduce (?i :grocery/tag* \"x\")) (?i :grocery/name _))"),
            "\"x\"",
        ),
        (
            "(rule (deduce (?i :grocery/done true :grocery/tag* \"x\")) (?i :grocery/name _))"
                .to_string(),
            "\"x\"",
        ),
        (
            "(rule (deduce (?i :grocery/done true :grocery/nome 1)) (?i :grocery/name _))"
                .to_string(),
            ":grocery/nome",
        ),
        (
            format!("(rule {done} (deduce (?i :grocery/tag* 1)) (?i :grocery/nome _))"),
            ":grocery/nome",
        ),
        (
            format!(
                "(rule {done} (deduce (?i :grocery/tag* 1)) (?i :grocery/name _)) \
                 (assert (item:1 :grocery/done 5))"
            ),
            "5",
        ),
    ] {
        let checked = checked(&text)?;
        let said: Vec<_> = checked.refusals().collect();
        assert_eq!(said.len(), 1, "{text}: {said:?}");
        let at = said[0].span.as_ref().and_then(|span| span.text(&text));
        let at = at.with_context(|| format!("{text}: no place"))?;
        assert!(at.contains(meant), "{text}: said of {at}");
        assert_eq!(
            said[0].path.first(),
            Some(&dialog_notation::Segment::Item(usize::from(meant == "5"))),
            "{text}"
        );
        assert!(checked.steps().is_empty(), "{text}");
        // By form, only the form refused is left out, and it whole.
        let mut analyzer = Analyzer::new()?;
        analyzer.applied(&check(&analyzer, CLAIMS));
        let by_form = check_forms(&analyzer, &text);
        let again: Vec<_> = by_form.refusals().map(|said| &said.path).collect();
        assert_eq!(again, [&said[0].path], "{text}");
        assert_eq!(
            by_form.steps().len(),
            if meant == "5" { 2 } else { 0 },
            "{text}"
        );
    }
    Ok(())
}

/// What a macro in such a rule says is said once, though each of the rules
/// uses it.
#[dialog_common::test]
async fn it_says_once_what_a_macro_says_in_a_rule_of_several_deduces() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(?i :grocery/name ?n)))
                   (deduce (?f :syntax-warning* \"soon gone\"))
               (?f :syntax-form `(app/named ?i ?n)))",
        )
        .await?;
    let (_, said) = notebook
        .submit(
            "(rule (deduce (?i :grocery/done true)) (deduce (?i :grocery/tag* 1))
               (app/named ?i \"milk\"))",
        )
        .await?;
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].message.contains("soon gone"), "{said:?}");
    Ok(())
}

/// A `deduce` alone, and one in a `retract`, are told what to write.
#[dialog_common::test]
fn it_says_what_to_write_for_a_deduce_out_of_place() -> Result<()> {
    let error = refused("(deduce (item:1 :grocery/done true))")?;
    assert!(
        matches!(&error, Error::Refused(why)
            if why.contains("`(assert (item:1 :grocery/done true))`")),
        "{error:?}"
    );
    for text in [
        "(retract (rule (deduce (?i :grocery/done true)) (?i :grocery/tag* 1)))",
        "(retract (rule :grocery/done @name :app/two))",
    ] {
        let error = refused(text)?;
        assert!(matches!(&error, Error::Uninstalls(_)), "{text}: {error:?}");
    }
    Ok(())
}

/// Each conclusion of a rule holds while the conditions do, and goes with
/// them.
#[dialog_common::test]
async fn it_concludes_each_of_several() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(rule (deduce (?i :grocery/done true)) (deduce (?i :grocery/tag* 1))
               (?i :grocery/name \"milk\"))
             (assert (item:1 :grocery/name \"milk\"))",
        )
        .await?;
    let done = "(select (?i :grocery/done ?d))";
    let tag = "(select (?i :grocery/tag* ?t))";
    assert_eq!(
        rows(&mut notebook, done).await?,
        ["(item:1 :grocery/done true)"]
    );
    assert_eq!(
        rows(&mut notebook, tag).await?,
        ["(item:1 :grocery/tag* 1)"]
    );
    notebook
        .submit("(assert (item:1 :grocery/name \"oats\"))")
        .await?;
    assert!(rows(&mut notebook, done).await?.is_empty());
    assert!(rows(&mut notebook, tag).await?.is_empty());
    Ok(())
}

/// Several relations in one `deduce` are concluded as in one each, also where a
/// macro writes the rule, and a macro's relations may be its own variables.
#[dialog_common::test]
async fn it_concludes_each_relation_of_a_row() -> Result<()> {
    let row = "(rule (deduce (?i :grocery/done true :grocery/tag* 1)) (?i :grocery/name \"milk\"))";
    let both = "(rule (deduce (?i :grocery/done true :grocery/tag* 1)) (?i :grocery/name ?name))";
    let named = "(rule (deduce (?i ?one ?a ?other ?b)) (?i :grocery/name ?name))";
    for (define, text) in [
        (String::new(), row),
        (
            format!(
                "(rule (deduce (?f :syntax-expansion* `{both})) (?f :syntax-form `(app/tag ?name)))"
            ),
            "(app/tag \"milk\")",
        ),
        (
            format!(
                "(rule (deduce (?f :syntax-expansion* `{named}))
                   (?f :syntax-form `(app/tag ?name ?one ?a ?other ?b)))"
            ),
            "(app/tag \"milk\" :grocery/done true :grocery/tag* 1)",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        if !define.is_empty() {
            notebook.submit(&define).await?;
        }
        notebook.submit(text).await?;
        notebook
            .submit("(assert (item:1 :grocery/name \"milk\"))")
            .await?;
        let done = "(select (?i :grocery/done ?d))";
        let tag = "(select (?i :grocery/tag* ?t))";
        assert_eq!(
            rows(&mut notebook, done).await?,
            ["(item:1 :grocery/done true)"],
            "{define} {text}"
        );
        assert_eq!(
            rows(&mut notebook, tag).await?,
            ["(item:1 :grocery/tag* 1)"],
            "{define} {text}"
        );
    }
    Ok(())
}

/// A rule about syntax may conclude twice too, two expansions of two forms.
#[dialog_common::test]
async fn it_reads_a_rule_about_syntax_of_several_deduces() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let (_, said) = notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(assert (?i :grocery/done true))))
                   (deduce (?f :syntax-warning* \"soon gone\"))
               (?f :syntax-form `(app/done ?i)))",
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let (_, said) = notebook.submit("(app/done item:1)").await?;
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].message.contains("soon gone"), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        ["(item:1 :grocery/done true)"]
    );
    Ok(())
}

/// A template that would write one is refused where it is defined.
#[dialog_common::test]
async fn it_refuses_a_template_of_an_assert_with_premises() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let template = notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(assert (?i :grocery/done true) ... ?when)))
               (?f :syntax-form `(app/done ?i ... ?when)))",
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&template, Err(Ok(Error::Retired(..)))),
        "{template:?}"
    );
    Ok(())
}

/// A rule holds what it concludes while something else holds, or writes when
/// it comes to, and never both. It has a conclusion of the one kind or the
/// other, one fact a `deduce`, and a condition.
#[dialog_common::test]
fn it_refuses_a_rule_that_is_no_rule() -> Result<()> {
    for (rule, why) in [
        (
            "(rule (deduce (?i :grocery/done true)) (assert (?i :grocery/tag* 1)) (?i :grocery/name _))",
            "both deduces and writes",
        ),
        (
            "(rule (deduce (?i :grocery/done true)) (retract (?i :grocery/tag* 1)) (?i :grocery/name _))",
            "both deduces and writes",
        ),
        ("(rule (?i :grocery/name _))", "concludes nothing"),
        (
            "(rule (deduce (item:1 :grocery/done true)))",
            "`(assert (item:1 :grocery/done true))`",
        ),
        (
            "(rule (deduce (?i :grocery/done true) (?i :grocery/tag* 1)) (?i :grocery/name _))",
            "is no one conclusion",
        ),
        (
            "(rule (deduce) (?i :grocery/name _))",
            "is no one conclusion",
        ),
        (
            "(rule (deduce #{(?i :grocery/done true) (?i :grocery/tag* 1)}) (?i :grocery/name _))",
            "is no fact a rule concludes",
        ),
        (
            "(rule (deduce (?i :grocery/done true :grocery/tag*)) (?i :grocery/name _))",
            "is no fact a rule concludes",
        ),
        (
            "(rule (deduce (?i :grocery/done true :grocery/tag* 1 :in :session)) (?i :grocery/name _))",
            "names a layer beside several relations",
        ),
    ] {
        let error = refused(rule)?;
        assert!(
            matches!(&error, Error::Refused(said) if said.contains(why)),
            "{rule}: {error:?}"
        );
    }
    Ok(())
}

/// Where the `deduce` stands among the parts says nothing, and several are
/// as many rules, each the one it is written alone.
#[dialog_common::test]
fn it_is_one_rule_a_deduce_wherever_it_stands() -> Result<()> {
    let done = "(deduce (?i :grocery/done true))";
    let tagged = "(deduce (?i :grocery/tag* 1))";
    let when = "(?i :grocery/name \"milk\")";
    let one = rules(&format!("(rule {done} {when})"))?;
    assert_eq!(one.len(), 1);
    assert_eq!(rules(&format!("(rule {when} {done})"))?, one);
    let other = rules(&format!("(rule {tagged} {when})"))?;
    let both = [one, other].concat();
    assert_eq!(rules(&format!("(rule {done} {tagged} {when})"))?, both);
    assert_eq!(rules(&format!("(rule {done} {when} {tagged})"))?, both);
    let named = checked(&format!(
        "(rule {done} {tagged} {when} @name :app.grocery/milk)"
    ))?;
    assert!(named.refusals().next().is_none());
    Ok(())
}

/// A rule may have a command among its conditions, and holds for the turn of
/// it. Nothing is warned of, whichever way the command is written.
#[dialog_common::test]
fn it_takes_a_rule_that_reads_a_command() -> Result<()> {
    for command in [
        "(_ :grocery/buy! {:item ?item})",
        "(:grocery/buy! {:item ?item})",
        "(_ :grocery/buy {:item ?item} :in :channel)",
        "(_ :grocery/buy {:item ?item} :in channel:outbox)",
        "(?item :grocery/name _) (unless (_ :grocery/pick! ?item))",
    ] {
        let text = format!("(rule (deduce (?item :grocery/done true)) {command})");
        assert_eq!(warnings(&text)?, Vec::<String>::new(), "{text}");
    }
    Ok(())
}

/// A rule takes nothing back, so a `retract` with premises is refused, and
/// what an effect asserts has no premises of its own.
#[dialog_common::test]
fn it_refuses_premises_where_nothing_is_concluded() -> Result<()> {
    let retract = refused("(retract (?item :grocery/done true) (?item :grocery/name \"milk\"))")?;
    assert!(
        matches!(&retract, Error::PremisedWrite(form) if form.starts_with("(retract ")),
        "{retract:?}"
    );
    let effect = refused(
        "(rule (_ :grocery/buy! {:item ?item})
           (assert (?item :grocery/done true) (?item :grocery/name _)))",
    )?;
    assert!(
        matches!(&effect, Error::Refused(why) if why.contains("a rule writes one fact")),
        "{effect:?}"
    );
    Ok(())
}

/// A macro gives a rule, and a use that gives it no condition is refused:
/// what always holds is stored.
#[dialog_common::test]
async fn a_macro_gives_a_rule() -> Result<()> {
    let open = "(select (?item :grocery/open \"yes\"))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(assert (item:1 :grocery/name \"milk\"))
             (rule (deduce (?f :syntax-expansion*
                 `(rule (deduce (?item :grocery/open \"yes\")) ... ?when)))
               (?f :syntax-form `(app/open ?item ... ?when)))",
        )
        .await?;
    let bare = notebook.submit("(app/open item:1)").await;
    assert!(
        matches!(&bare, Err(why) if format!("{why:#}").contains("has no condition")),
        "{bare:?}"
    );
    notebook
        .submit("(app/open ?i (?i :grocery/name \"milk\"))")
        .await?;
    let found = ["(item:1 :grocery/open \"yes\")"];
    assert_eq!(rows(&mut notebook, open).await?, found);
    notebook
        .submit("(retract (item:1 :grocery/name \"milk\"))")
        .await?;
    assert!(rows(&mut notebook, open).await?.is_empty());
    Ok(())
}
