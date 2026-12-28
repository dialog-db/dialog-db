//! older-rule-word: both words are written here on purpose.
//!
//! `(rule (deduce HEAD) premise…)` concludes its head while its premises hold, and
//! `(assert FACT)` stores the fact until it is retracted. The older word of
//! the first, `concept`, is the same rule.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::check;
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

/// Both words are one rule, stored under one entity: a relation of one
/// value, a record, an election, a relation written in full, and a value
/// bound to a list.
#[dialog_common::test]
fn it_is_one_rule_under_either_word() -> Result<()> {
    for rule in [
        OPEN,
        "(rule (deduce (?item :grocery/open ?name)) :description \"To buy.\"
           (?item :grocery/name ?name))",
        "(rule (deduce (?item :grocery/card {:name ?name})) (?item :grocery/name ?name))",
        "(rule (deduce (?item :grocery/top {:tag (max ?tag)})) (?item :grocery/tag* ?tag))",
        "(rule (deduce (?item :app.shelf/label ?name)) (?item :grocery/name ?name))",
        "(rule (deduce (?item :grocery/page {:html ?page}))
           (?item :grocery/name ?name)
           (?page = [:p ?name]))",
    ] {
        let older = rule.replacen("(assert ", "(concept ", 1);
        assert!(older.starts_with("(concept "));
        assert_eq!(rules(rule)?, rules(&older)?, "{rule}");
    }
    assert!(!rules(OPEN)?.is_empty());
    Ok(())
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
        matches!(&error, Error::Refused(why) if why.contains("no claim of `:grocery/top` with its record")),
        "{error:?}"
    );
    Ok(())
}

/// `concept` is warned of, once a form, where it is written on its own and in
/// the template of a macro. `assert` is not.
#[dialog_common::test]
async fn it_warns_of_the_older_word() -> Result<()> {
    let template = "(rule (deduce (?f :syntax-expansion* `(rule (deduce (?i :grocery/open ?n))
                      (?i :grocery/name ?n))))
                    (?f :syntax-form `(app/open)))";
    for (text, older) in [
        (OPEN.to_string(), false),
        (template.to_string(), false),
        (OPEN.replace("(assert ", "(concept "), true),
        (template.replace("`(assert ", "`(concept "), true),
        (template.replace("(assert ", "(concept "), true),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let (_, said) = notebook.submit(&text).await?;
        let said: Vec<&str> = said.iter().map(|said| said.message.as_str()).collect();
        match older {
            false => assert!(said.is_empty(), "{text}: {said:?}"),
            true => assert!(
                matches!(said.as_slice(), [one] if one.starts_with("`concept` is the older word")),
                "{text}: {said:?}"
            ),
        }
    }
    Ok(())
}

/// A stored macro whose template writes `concept` is not warned of where it is
/// used: whoever uses it did not write it.
#[dialog_common::test]
async fn it_warns_of_the_older_word_where_it_is_written() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let (_, said) = notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(concept (?i :grocery/open ?n)
                             (?i :grocery/name ?n))))
               (?f :syntax-form `(app/open)))",
        )
        .await?;
    assert_eq!(said.len(), 1, "{said:?}");
    let (_, said) = notebook.submit("(app/open)").await?;
    assert!(said.is_empty(), "{said:?}");
    Ok(())
}

/// Two facts in one `assert` read as two writes and are a rule, which stores
/// nothing: it is warned of. A rule with a variable is not.
#[dialog_common::test]
fn it_warns_of_a_rule_that_reads_as_two_writes() -> Result<()> {
    let said =
        warnings("(rule (deduce (item:1 :grocery/name \"milk\")) (item:1 :grocery/done false))")?;
    assert!(
        matches!(said.as_slice(), [one] if one.contains("write each in its own `(assert …)`")),
        "{said:?}"
    );
    for text in [
        "(rule (deduce (item:1 :grocery/done true)) (item:1 :grocery/name _))",
        "(rule (deduce (item:1 :grocery/done true)) (?any :grocery/name \"milk\"))",
    ] {
        assert_eq!(warnings(text)?, Vec::<String>::new(), "{text}");
    }
    Ok(())
}

/// A command is there for one turn, so a rule that needs one holds no longer.
/// It is warned of, with the effect that stores the fact, and that effect is
/// accepted. A rule that needs there to be no command is not warned of.
#[dialog_common::test]
fn it_warns_of_a_rule_that_needs_a_command() -> Result<()> {
    for command in [
        "(_ :grocery/buy! {:item ?item})",
        "(:grocery/buy! {:item ?item})",
        "(_ :grocery/buy {:item ?item} :in :channel)",
        "(_ :grocery/buy {:item ?item} :in channel:outbox)",
    ] {
        let text = format!("(rule (deduce (?item :grocery/done true)) {command})");
        let said = warnings(&text)?;
        let effect = format!("(rule {command} (assert (?item :grocery/done true)))");
        assert!(
            matches!(said.as_slice(), [one] if one.contains(&effect)),
            "{text}: {said:?}"
        );
        assert_eq!(warnings(&effect)?, Vec::<String>::new(), "{effect}");
    }
    let text = "(rule (deduce (?item :grocery/done false))
  (?item :grocery/name _)
  (unless (_ :grocery/pick! ?item)))";
    assert_eq!(warnings(text)?, Vec::<String>::new(), "{text}");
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
           (rule (deduce (?item :grocery/done true)) (?item :grocery/name _)))",
    )?;
    assert!(
        matches!(&effect, Error::Refused(why) if why.contains("an effect writes one fact")),
        "{effect:?}"
    );
    Ok(())
}

/// A macro gives a rule by an `assert` with premises. Where a use gives it
/// none, the same template gives a write.
#[dialog_common::test]
async fn a_macro_gives_a_rule_or_a_write() -> Result<()> {
    let open = "(select (?item :grocery/open \"yes\"))";
    for (used, premised) in [
        ("(app/open ?i (?i :grocery/name \"milk\"))", true),
        ("(app/open item:1)", false),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(
                "(assert (item:1 :grocery/name \"milk\"))
                 (rule (deduce (?f :syntax-expansion* `(rule (deduce (?item :grocery/open \"yes\")) ... ?when)))
                   (?f :syntax-form `(app/open ?item ... ?when)))",
            )
            .await?;
        notebook.submit(used).await?;
        let found = ["(item:1 :grocery/open \"yes\")"];
        assert_eq!(rows(&mut notebook, open).await?, found, "{used}");
        notebook
            .submit("(retract (item:1 :grocery/name \"milk\"))")
            .await?;
        assert_eq!(
            rows(&mut notebook, open).await?.is_empty(),
            premised,
            "{used}"
        );
    }
    Ok(())
}
