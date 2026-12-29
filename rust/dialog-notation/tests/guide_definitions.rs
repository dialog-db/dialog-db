//! The examples of "Expanding" and "What may be missing" in the guide's
//! chapter on definitions (`guide/src/definitions.md`), each written here as
//! it is there, and what the sections say of it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::{Analyzer, Error, Severity};

#[path = "support/driven.rs"]
mod driven;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "\
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/quantity :the demo.grocery/quantity :as (option natural))
(concept :grocery/note :the demo.grocery/note :as text)
(concept :grocery/order :the demo.grocery/order :as {:item entity :note (option text)})";

/// Oat milk has a quantity and eggs have none.
const LIST: &str = r#"
(assert (item:1 :grocery/name "Oat milk" :grocery/quantity 2))
(assert (item:2 :grocery/name "Eggs"))"#;

async fn grocery() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(LIST).await?;
    Ok(notebook)
}

/// The refusal of `text`.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    let error = notebook
        .submit(text)
        .await
        .err()
        .with_context(|| format!("{text} is accepted"))?;
    error
        .downcast::<Error>()
        .map_err(|error| anyhow::anyhow!("{text}: {error:#}"))
}

/// Each select of the section answers with the items it says.
#[dialog_common::test]
async fn it_selects_the_items_the_section_says() -> Result<()> {
    let mut notebook = grocery().await?;
    let both = "(select (?item :grocery/name _ :grocery/quantity (option ?n)))";
    assert_eq!(
        notebook.submit(both).await?.0,
        [
            r#"(item:1 :grocery/name "Oat milk" :grocery/quantity 2)"#,
            r#"(item:2 :grocery/name "Eggs")"#,
        ]
    );
    for (text, item) in [
        (
            "(select (?item :grocery/name _ :grocery/quantity (option ?n)) (natural ?n))",
            "item:1",
        ),
        (
            "(select (?item :grocery/name _) (?item :grocery/quantity _))",
            "item:1",
        ),
        (
            "(select (?item :grocery/name _) (unless (?item :grocery/quantity _)))",
            "item:2",
        ),
        (
            "(select (?item :grocery/name _) (?item :grocery/quantity 2))",
            "item:1",
        ),
    ] {
        let rows = notebook.submit(text).await.context(text)?.0;
        assert!(
            !rows.is_empty() && rows.iter().all(|row| row.contains(item)),
            "{text}: {rows:?}"
        );
    }
    Ok(())
}

/// What the section says is refused: a plain variable, an optional premise
/// alone, a value that may be missing written where one always is, and a
/// plain variable at an optional member of a record.
#[dialog_common::test]
async fn it_refuses_what_the_section_says_is_refused() -> Result<()> {
    let mut notebook = grocery().await?;
    for text in [
        "(select (?item :grocery/name _) (?item :grocery/quantity ?n))",
        "(select (?o :grocery/order {:item ?item :note ?note}))",
    ] {
        let error = refusal(&mut notebook, text).await?;
        assert!(matches!(error, Error::ReadUnmarked(_)), "{text}: {error:?}");
    }
    let alone = "(select (?item :grocery/quantity (option ?n)))";
    let error = refusal(&mut notebook, alone).await?;
    assert!(matches!(error, Error::OnlyOptional(..)), "{error:?}");
    let written = "(rule (_ :grocery/order! {:item ?item :note (option ?note)}) @name :demo/note \
                   (assert (?item :grocery/note (option ?note))))";
    let error = refusal(&mut notebook, written).await?;
    assert!(matches!(error, Error::WritesOptional(..)), "{error:?}");
    Ok(())
}

/// What the section on what only rules give says: the count is read and not
/// written, and a member of a record cannot have the mark yet.
#[dialog_common::test]
async fn it_counts_into_what_only_rules_give() -> Result<()> {
    let mut notebook = grocery().await?;
    let counted = "(concept :grocery/shop :the demo.grocery/shop :as entity)
        (concept :shop/left :the demo.shop/left :as (virtual natural))
        (rule (deduce (?shop :shop/left (count ?item))) (?item :grocery/shop ?shop))";
    notebook.submit(counted).await?;
    notebook
        .submit("(assert (item:1 :grocery/shop shop:bakery))")
        .await?;
    assert_eq!(
        notebook.submit("(select (?shop :shop/left ?n))").await?.0,
        ["(shop:bakery :shop/left 1)"]
    );
    for text in [
        "(assert (shop:bakery :shop/left 3))",
        "(rule (?item :grocery/shop ?shop) (assert (?shop :shop/left 3)))",
    ] {
        let error = refusal(&mut notebook, text).await?;
        assert!(matches!(error, Error::Virtual(..)), "{text}: {error:?}");
    }
    let member =
        "(concept :shop/card :the demo.shop/card :as {:name text :left (virtual natural)})";
    let error = refusal(&mut notebook, member).await?;
    assert!(matches!(error, Error::VirtualMember(..)), "{error:?}");
    let warned = notebook
        .submit("(retract (shop:bakery :shop/left 3))")
        .await?
        .1;
    assert_eq!(warned.len(), 1, "{warned:?}");
    Ok(())
}

/// The rule of the section sends its command for the eggs too, which have no
/// quantity, and is refused with a plain `?n` in it.
#[dialog_common::test]
async fn it_sends_a_command_that_says_what_may_be_missing() -> Result<()> {
    let mut notebook = grocery().await?;
    notebook
        .submit(
            "(concept :grocery/print :the demo.grocery/print \
             :as {:name text :quantity (option natural)})
             (concept :grocery/printed :the demo.grocery/printed :as text)
             (rule (_ :grocery/print! {:name ?name :quantity (option ?n)})
               (?item :grocery/name ?name) (assert (?item :grocery/printed ?name)))",
        )
        .await?;
    let rule = "(rule (_ :grocery/order! {:item ?item})
  (?item :grocery/name ?name :grocery/quantity (option ?n))
  (assert (:grocery/print! {:name ?name :quantity (option ?n)})))";
    let plain = rule.replace(":quantity (option ?n)}", ":quantity ?n}");
    let error = refusal(&mut notebook, &plain).await?;
    assert!(matches!(error, Error::WritesUnmarked(_)), "{error:?}");
    notebook.submit(rule).await?;
    notebook.submit("(:grocery/order! {:item item:2})").await?;
    assert_eq!(
        notebook
            .submit("(select (?item :grocery/printed ?name))")
            .await?
            .0,
        [r#"(item:2 :grocery/printed "Eggs")"#]
    );
    Ok(())
}

/// Two rules for one form, one that greets and one that notes who was
/// greeted, are both in force, with one warning.
#[dialog_common::test]
async fn it_keeps_both_rules_for_one_form_and_warns() -> Result<()> {
    let greeting = r#"
(concept :app/greeting :the demo.app/greeting :as text)
(rule (deduce (?form :syntax-expansion* `(assert (?who :app/greeting ?text))))
  (?form :syntax-form `(app/greet ?who ?text)))"#;
    let greeted = r#"
(concept :app/greeted :the demo.app/greeted :as text)
(rule (deduce (?form :syntax-expansion* `(assert (?who :app/greeted ?text))))
  (?form :syntax-form `(app/greet ?who ?text)))"#;
    let form = r#"(app/greet person:ada "Hello")"#;
    let expanded = driven::expanded(&[greeting, greeted], form).await??;
    let mut forms: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
    forms.sort();
    assert_eq!(
        forms,
        [
            r#"(assert (person:ada :app/greeted "Hello"))"#,
            r#"(assert (person:ada :app/greeting "Hello"))"#,
        ]
    );
    let text = format!("{greeting} {greeted} {form}");
    let checked = driven::check(&Analyzer::new()?, &text).await?;
    assert_eq!(checked.refusals().count(), 0);
    let warnings = (checked.diagnostics().iter())
        .filter(|said| said.severity() == Severity::Warning)
        .count();
    assert_eq!(warnings, 1);
    Ok(())
}
