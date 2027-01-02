//! Review probes for port A, fix rounds 7 and 8 (`wip/m1-port-a-cloud`,
//! 950d3b614..5e8136a1e).
//!
//! - e74d078f3: a read's warning that a peer's rule was left out names no
//!   relation under `dialog.n`, and `LeftOut::Rule::laid` says whether it
//!   was left out for concluding a relation only the notation lays: true
//!   for every laid family, false for a rule left out for another reason.
//! - 5e8136a1e: every way a document writes `dialog.rule/source` is
//!   refused at the check, `Error::DialogOwned("dialog.rule/source")`,
//!   with a message pointing to `deduce`, whatever the value (a valid
//!   rule as its JSON text, and a stored rule's body copied as bytes,
//!   included), and nothing of the document is written. A claim over the
//!   relation and a read of it are taken.

use anyhow::Result;
use dialog_corpus::Statement as _;
use dialog_notation::{Error, LeftOut};

#[path = "support/session.rs"]
mod session;
use session::{Notebook, leaks};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (assert (x:1 :t/name "A"))
    (assert (x:2 :t/name "C"))"#;

/// A deduction concluding each of `attributes` from `xyz.t/name`.
fn deducing(attributes: &[&str]) -> Result<dialog_query::DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut with = serde_json::Map::new();
    let mut when = Vec::new();
    for (at, attribute) in attributes.iter().enumerate() {
        let name = format!("text{at}");
        with.insert(
            name.clone(),
            serde_json::json!({ "the": attribute, "as": "text:" }),
        );
        when.push(serde_json::json!({
            "assert": { "with": { "title": { "the": "xyz.t/name", "as": "text:" } } },
            "where": { "this": var("this"), "title": var(&name) }
        }));
    }
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": with },
        "when": when
    }))?)
}

/// The left-out warnings `(select (?x :t/name ?a))` gives once a peer's
/// rule concluding `xyz.t/name` and `beside` arrived: each warning's
/// `laid` and message, and whether the select answers as before.
async fn left_out(beside: &str) -> Result<(Vec<(bool, String)>, bool)> {
    let select = "(select (?x :t/name ?a))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let (before, _) = notebook.submitted(select).await?;
    let mut changes = dialog_corpus::Changes::new();
    deducing(&["xyz.t/name", beside])?.assert(&mut changes);
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let (rows, diagnostics) = notebook.submitted(select).await?;
    let warnings = diagnostics
        .iter()
        .filter_map(|diagnostic| match &diagnostic.left_out {
            Some(LeftOut::Rule { laid, .. }) => Some((*laid, diagnostic.message.clone())),
            _ => None,
        })
        .collect();
    Ok((warnings, rows == before))
}

/// A peer's rule concluding a relation of each laid family beside the
/// one the select reads is said with `laid` set and names nothing under
/// `dialog.n`; one concluding beside it an attribute Dialog-DB keeps,
/// `dialog.rule/invalid`, is left out for another reason, `laid` unset,
/// and its warning names nothing under `dialog.n` either.
#[dialog_common::test]
async fn a_left_out_rule_is_laid_exactly_when_it_concludes_a_laid_relation() -> Result<()> {
    let mut failures = Vec::new();
    for (beside, laid) in [
        ("dialog.n.report.qabc123/c0", true),
        ("dialog.n.query.row/c0", true),
        ("dialog.n.live/holder", true),
        ("dialog.n/x", true),
        ("dialog.n.zzz/x", true),
        ("dialog.rule/invalid", false),
    ] {
        let (warnings, unchanged) = left_out(beside).await?;
        if !unchanged {
            failures.push(format!("{beside}: the select answers otherwise"));
        }
        match warnings.as_slice() {
            [(said_laid, message)] => {
                if *said_laid != laid {
                    failures.push(format!("{beside}: laid is {said_laid}, not {laid}"));
                }
                let leaked = leaks(message);
                if !leaked.is_empty() {
                    failures.push(format!("{beside}: {message:?} names {leaked:?}"));
                }
            }
            other => failures.push(format!("{beside}: warnings {other:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

const BODY_CLAIMS: &str = "(concept :t/n :the xyz.t/n :as text)
    (concept :t/copy :the xyz.t/copy :as text)
    (concept :rule/source :the dialog.rule/source :as any)";

/// The rule `(rule (deduce (?t :t/copy ?n)) (?t :t/n ?n))` as the JSON text a
/// rule is written as: valid rule text.
fn rule_text() -> Result<String> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let rule: dialog_query::DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "xyz.t/copy", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "xyz.t/n", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("text") }
        }]
    }))?;
    Ok(serde_json::to_string(&rule)?)
}

/// Each spelling of a document's write of `dialog.rule/source` that the
/// round's own test does not try is refused at the check as
/// `Error::DialogOwned("dialog.rule/source")` pointing to `deduce`, and
/// submitting it writes nothing, the write beside it included.
#[dialog_common::test]
async fn every_further_spelling_of_a_rules_body_write_is_refused_at_the_check() -> Result<()> {
    let quoted = serde_json::to_string(&rule_text()?)?;
    let mut failures = Vec::new();
    for text in [
        // A valid rule, as its JSON text.
        format!("(assert (rule:1 :rule/source {quoted}))"),
        // A stored rule's body, bytes, copied from it.
        "(rule (deduce (?t :t/copy ?n)) (?t :t/n ?n))
         (induce {:when   #{(rule:1 :rule/source ?b)}
                  :assert #{(rule:2 :rule/source ?b)}})"
            .to_string(),
        // A retraction of every value.
        "(retract (rule:1 :rule/source _))".to_string(),
    ] {
        let document = format!("{BODY_CLAIMS} {text}");
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &document,
        );
        let refusals: Vec<_> = checked.refusals().collect();
        let owned = matches!(refusals.as_slice(), [refused]
            if matches!(&refused.refusal, Some(Error::DialogOwned(said)) if said == "dialog.rule/source")
                && refused.message.contains("`deduce`"));
        if !owned {
            failures.push(format!(
                "{text}: checked as {:?}",
                refusals
                    .iter()
                    .map(|refused| (&refused.refusal, &refused.message))
                    .collect::<Vec<_>>()
            ));
        }
        let mut notebook = Notebook::open().await?;
        let submitted = notebook
            .submitted(&format!(r#"{document} (assert (x:2 :t/n "kept"))"#))
            .await;
        if submitted.is_ok() {
            failures.push(format!("{text}: submitted"));
        }
        notebook.submitted(BODY_CLAIMS).await?;
        let (rows, _) = notebook.submitted("(select (?t :t/n ?n))").await?;
        if !rows.is_empty() {
            failures.push(format!("{text}: wrote {rows:?}"));
        }
        for of in ["rule:1", "rule:2"] {
            let (rows, _) = notebook
                .submitted(&format!("(select ({of} :rule/source ?s))"))
                .await?;
            if !rows.is_empty() {
                failures.push(format!("{text}: wrote a body under {of}: {rows:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A claim over `dialog.rule/source` and a read of it are taken: the read
/// answers the body of the rule a document installed with `deduce`.
#[dialog_common::test]
async fn a_claim_and_a_read_of_a_rules_body_are_taken() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{BODY_CLAIMS} (rule (deduce (?t :t/copy ?n)) (?t :t/n ?n))"
        ))
        .await?;
    let (rows, diagnostics) = notebook.submitted("(select (?r :rule/source ?s))").await?;
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(rows.len(), 1, "the installed rule's body: {rows:?}");
    Ok(())
}
