//! R39: nothing an application or a rule writes names a `dialog.`
//! relation. A document's `assert`, a rule's conclusion and a command's
//! rule writing a name the engine keeps (a rule's storage, a concept's
//! marker, a layer's pointer, a command's or a provider's row, a durable
//! layer's pointer) are each refused at the check, `Error::DialogOwned`,
//! and refused alike when the document is submitted, before anything of
//! it is written: a write beside it lands nowhere. A read of one is
//! taken.
//!
//! Three names under `dialog.` are still an application's to write until
//! each moves to a command the engine answers (the decisions of
//! 2026-12-19, `design/notation-handoff/2026-12-19-m1.2-prefixes/`):
//! `dialog.layer/type`, `dialog.command/status` and
//! `dialog.site.param/*`; the last test pins that they stay accepted.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A name under each `dialog.` prefix an application wrote before, each
/// now the engine's alone.
const KEPT: [&str; 8] = [
    "dialog.rule/conclusion",
    "dialog.rule/invalid",
    "dialog.concept/transient",
    "dialog.layer/revision",
    "dialog.layer/branch",
    "dialog.command/invoked",
    "dialog.provider/command",
    "dialog.branch/revision",
];

/// The claims every document below writes through.
fn claims(attribute: &str) -> String {
    format!(
        "(concept :t/n :the xyz.t/n :as text)
         (concept :kept/v :the {attribute} :as text)
         (concept :t/go :the xyz.t/go :as {{:n text}})"
    )
}

/// The three writes the requirement names: a document's `assert`, a
/// rule's conclusion, a command's rule.
fn writes() -> [(&'static str, &'static str); 3] {
    [
        ("an assert", r#"(assert (x:1 :kept/v "v"))"#),
        (
            "a rule's conclusion",
            "(rule (deduce (?t :kept/v ?n)) (?t :t/n ?n))",
        ),
        (
            "a command's rule",
            "(induce {:when   #{(?t :t/go! {:n ?n})}
                      :assert #{(?t :kept/v ?n)}})",
        ),
    ]
}

/// What `notebook` holds of `:t/n` and of the kept name.
async fn held(notebook: &mut Notebook, attribute: &str) -> Result<(Vec<String>, Vec<String>)> {
    let claims =
        format!("(concept :t/n :the xyz.t/n :as text) (concept :kept/v :the {attribute} :as text)");
    Ok((
        notebook
            .submit(&format!("{claims} (select (?t :t/n ?n))"))
            .await?
            .0,
        notebook
            .submit(&format!("{claims} (select (?t :kept/v ?n))"))
            .await?
            .0,
    ))
}

/// Each write of each kept name is refused at the check with the name,
/// and the document submitted is refused the same, writing nothing, the
/// write beside it included.
#[dialog_common::test]
async fn it_refuses_every_write_of_a_name_the_engine_keeps() -> Result<()> {
    for attribute in KEPT {
        for (what, write) in writes() {
            let document = format!("{} {write}", claims(attribute));
            let checked = dialog_notation::compiler::check(
                &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
                &document,
            );
            let refusals: Vec<_> = checked.refusals().collect();
            assert!(
                matches!(refusals.as_slice(), [refused]
                    if matches!(&refused.refusal, Some(Error::DialogOwned(said)) if said == attribute)),
                "{attribute}, {what}: {:?}",
                checked.diagnostics()
            );
            let mut notebook = Notebook::open().await?;
            let refused = notebook
                .submit(&format!(r#"{document} (assert (x:2 :t/n "kept"))"#))
                .await
                .map_err(|error| error.downcast::<Error>());
            assert!(
                matches!(&refused, Err(Ok(Error::DialogOwned(said))) if said == attribute),
                "{attribute}, {what}: {refused:?}"
            );
            assert_eq!(
                held(&mut notebook, attribute).await?,
                (Vec::new(), Vec::new()),
                "{attribute}, {what}: nothing is written"
            );
        }
    }
    Ok(())
}

/// A kept name is read as any other: a document selects it.
#[dialog_common::test]
fn it_reads_a_name_the_engine_keeps() -> Result<()> {
    for attribute in KEPT {
        let read = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!("(concept :kept/v :the {attribute} :as text) (select (?r :kept/v ?v))"),
        );
        assert!(
            read.refusals().next().is_none(),
            "{attribute}: {:?}",
            read.diagnostics()
        );
    }
    Ok(())
}

/// The three declarations an application still writes, until each moves
/// to a command, are accepted at the check and by the commit.
#[dialog_common::test]
async fn it_takes_the_declarations_an_application_still_writes() -> Result<()> {
    for (attribute, kind, of, value) in [
        ("dialog.layer/type", "entity", "memory:kept", ":branch"),
        ("dialog.command/status", "text", "cmd:1", r#""done""#),
        ("dialog.site.param/todo", "text", "site:1", r#""milk""#),
    ] {
        let mut notebook = Notebook::open().await?;
        let claim = format!("(concept :kept/v :the {attribute} :as {kind})");
        notebook
            .submit(&format!("{claim} (assert ({of} :kept/v {value}))"))
            .await?;
        assert_eq!(
            notebook
                .submit(&format!("{claim} (select (?t :kept/v ?n))"))
                .await?
                .0
                .len(),
            1,
            "{attribute}"
        );
    }
    Ok(())
}

/// The name an author gives a relation has a namespace, and one that is not
/// `dialog/`: every other is Dialog's, for a name with no slash is short for
/// the same name under `dialog/`. A claim and a concept of one is refused,
/// `Error::DialogName`, and what stands beside it is not written.
#[dialog_common::test]
async fn it_refuses_a_claim_and_a_concept_of_a_name_that_is_dialogs() -> Result<()> {
    for name in ["title", "title*", "dialog/title"] {
        for document in [
            format!("(concept :{name} :the xyz.t/title :as text)"),
            format!("(rule (deduce (?t :{name} {{:n ?n}})) (?t :t/n ?n))"),
        ] {
            let mut notebook = Notebook::open().await?;
            let refused = notebook
                .submit(&format!(
                    "(concept :t/n :the xyz.t/n :as text) {document} (assert (x:1 :t/n \"beside\"))"
                ))
                .await
                .map_err(|error| error.downcast::<Error>());
            assert!(
                matches!(&refused, Err(Ok(Error::DialogName(said))) if *said == format!(":{name}")),
                "{document}: {refused:?}"
            );
            let (facts, _) = held(&mut notebook, "xyz.t/n").await?;
            assert!(facts.is_empty(), "{document}: {facts:?}");
        }
    }
    Ok(())
}
