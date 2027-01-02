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
            "(select {:item ?item :n ?n} (?item :grocery/name _ :grocery/quantity (option ?n)) (natural ?n))",
            "item:1",
        ),
        (
            "(select {:item ?item} (?item :grocery/name _) (?item :grocery/quantity _))",
            "item:1",
        ),
        (
            "(select {:item ?item} (?item :grocery/name _) (unless (?item :grocery/quantity _)))",
            "item:2",
        ),
        (
            "(select {:item ?item} (?item :grocery/name _) (?item :grocery/quantity 2))",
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
        "(select {:item ?item} (?item :grocery/name _) (?item :grocery/quantity ?n))",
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

/// The list of the section ends before a quantity that is missing, and takes the
/// mark on its last part alone.
#[dialog_common::test]
async fn it_ends_a_list_before_what_may_be_missing() -> Result<()> {
    let mut notebook = grocery().await?;
    notebook
        .submit("(concept :grocery/line :the demo.grocery/line :as any)")
        .await?;
    let rule = "(rule (deduce (?item :grocery/line [?name (option ?n)]))
  (?item :grocery/name ?name :grocery/quantity (option ?n)))";
    let turned = rule.replace("[?name (option ?n)]", "[(option ?n) ?name]");
    let error = refusal(&mut notebook, &turned).await?;
    assert!(
        matches!(&error, Error::PartMissing(_, _, record)
            if record.as_deref() == Some("{:n (option ?n) :name ?name}")),
        "{error:?}"
    );
    notebook.submit(rule).await?;
    assert_eq!(
        notebook
            .submit("(select (?item :grocery/line ?line))")
            .await?
            .0,
        [
            r#"(item:1 :grocery/line ["Oat milk" 2])"#,
            r#"(item:2 :grocery/line ["Eggs"])"#
        ]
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

/// A rule that writes what it reads with a star writes it with one: every tag
/// comes along, and without the star it is refused, as two constants are.
#[dialog_common::test]
async fn it_writes_with_a_star_what_it_reads_with_one() -> Result<()> {
    let mut notebook = grocery().await?;
    let claims = "(concept :grocery/copy :the demo.grocery/copy :as {:from entity :to entity})
        (concept :grocery/label :the demo.grocery/label :as text)
        (concept :grocery/tag :the demo.grocery/tag :as text)";
    notebook.submit(claims).await?;
    let rule = "(rule (_ :grocery/copy! {:from ?from :to ?to})
  (?from :grocery/tag* ?tag)
  (assert (?to :grocery/tag* ?tag)))";
    let plain = rule.replace("(assert (?to :grocery/tag* ", "(assert (?to :grocery/tag ");
    let error = refusal(&mut notebook, &plain).await?;
    assert!(
        matches!(&error, Error::SeveralWritten(name, ..) if name == ":grocery/tag"),
        "{error:?}"
    );
    // Each item of the shop has a name.
    let claims = "(concept :shop/list :the demo.shop/list :as {:shop entity})
        (concept :shop/stock :the demo.shop/stock :as text)
        (concept :grocery/shop :the demo.grocery/shop :as entity)
        (concept :grocery/name :the demo.grocery/name :as text)";
    notebook.submit(claims).await?;
    let stock = "(rule (_ :shop/list! {:shop ?shop})
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name)
  (assert (?shop :shop/stock ?name)))";
    let error = refusal(&mut notebook, stock).await?;
    assert!(
        matches!(&error, Error::SeveralWritten(name, ..) if name == ":shop/stock"),
        "{error:?}"
    );
    notebook
        .submit(&stock.replace("?shop :shop/stock ", "?shop :shop/stock* "))
        .await?;
    for word in ["assert", "deduce"] {
        let two = format!(
            "(rule ({word} (?item :grocery/label \"new\" :grocery/label \"sale\"))
               (?item :grocery/tag _))"
        );
        let error = refusal(&mut notebook, &two).await?;
        assert!(matches!(error, Error::TwoWritten(..)), "{error:?}");
    }
    notebook.submit(rule).await?;
    for tag in ["old", "blue"] {
        let tagged = format!("(assert (item:8 :grocery/tag* \"{tag}\"))");
        notebook.submit(&tagged).await?;
    }
    notebook
        .submit("(:grocery/copy! {:from item:8 :to item:9})")
        .await?;
    let copied = notebook
        .submit("(select (item:9 :grocery/tag* ?t))")
        .await?
        .0;
    assert_eq!(copied.len(), 2, "{copied:?}");
    Ok(())
}
