//! Review probes for port A, fix round 6 (`wip/m1-port-a-cloud`,
//! 402c5cadf..af484046f): a peer's stored rule concluding a relation only
//! the notation lays, arrived past the commit's check, is a warning at
//! the select that reaches it, said in the author's terms, with no name
//! under `dialog.n` and no rule's identity.
//!
//! The first probe passes at af484046f; at 402c5cadf no warning is given,
//! and with `said`'s `is_laid_only` branch disabled the warning names the
//! report. The second fails at af484046f and at 402c5cadf alike: where
//! the select reads a relation the rule concludes beside the report, the
//! warning quotes the store's reason, `reserved: the rule concludes
//! dialog.n.report.qabc123/c0, …`.

use anyhow::Result;
use dialog_corpus::Statement as _;
use dialog_notation::{LeftOut, Step};

#[path = "support/session.rs"]
mod session;
use session::{Notebook, leaks};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (concept :t/num :the xyz.t/num :as integer)
    (assert (x:1 :t/name "A"))
    (assert (x:2 :t/name "C"))
    (assert (x:1 :t/num 7))
    (assert (x:2 :t/num 8))"#;

/// The relations `select` derives its report in.
fn reported(document: &str) -> Result<Vec<String>> {
    let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::compiler::check(&analyzer, document);
    let mut found = Vec::new();
    for step in checked.steps() {
        if let Step::Query(query) = step
            && let Some(rule) = &query.rule
        {
            for (_, field) in rule.conclusion().with().iter() {
                found.push(field.the().to_string());
            }
        }
    }
    Ok(found)
}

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

/// `rule`, arrived on the notebook's branch as a peer's would.
async fn arrived(notebook: &Notebook, rule: &dialog_query::DeductiveRule) -> Result<()> {
    let mut changes = dialog_corpus::Changes::new();
    rule.assert(&mut changes);
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// What `select` warns of what its read left out, after `concluding`, a
/// peer's rule, arrived: the rows, and each warning's message.
async fn warned(select: &str, concluding: &[&str]) -> Result<(Vec<String>, Vec<String>)> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let (before, _) = notebook.submit(select).await?;
    let mut relations: Vec<String> = concluding.iter().map(ToString::to_string).collect();
    if relations.is_empty() {
        relations = reported(&format!("{CLAIMS} {select}"))?;
        assert!(!relations.is_empty(), "{select} derives a report");
        relations.truncate(1);
    }
    let relations: Vec<&str> = relations.iter().map(String::as_str).collect();
    arrived(&notebook, &deducing(&relations)?).await?;
    let (rows, diagnostics) = notebook.submitted(select).await?;
    assert_eq!(rows, before, "{select} answers as before");
    let warnings = diagnostics
        .iter()
        .filter(|diagnostic| matches!(diagnostic.left_out, Some(LeftOut::Rule { .. })))
        .map(|diagnostic| diagnostic.message.clone())
        .collect();
    Ok((rows, warnings))
}

/// Whether `message` names what the author did not write: a name under
/// `dialog.n`, an `on:` index, or a rule's identity.
fn unwritten(select: &str, message: &str) -> Vec<String> {
    let mut found: Vec<String> = leaks(message)
        .into_iter()
        .filter(|leak| !select.contains(leak.as_str()))
        .collect();
    if message.contains("on:") {
        found.push("on:".into());
    }
    found
}

/// A peer's rule concluding the select's own report alone: the select
/// warns once that it left it out, in the author's terms.
#[dialog_common::test]
async fn a_peers_rule_concluding_a_selects_report_is_said_in_the_authors_terms() -> Result<()> {
    let select = "(select (?x :t/name ?a :t/num ?n))";
    let (_, warnings) = warned(select, &[]).await?;
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let leaked = unwritten(select, &warnings[0]);
    assert!(leaked.is_empty(), "{:?} names {leaked:?}", warnings[0]);
    Ok(())
}

/// A peer's rule concluding a relation the select reads beside a
/// select's report: the select warns that it left it out, and names no
/// relation under `dialog.n`.
#[dialog_common::test]
async fn a_peers_rule_concluding_a_report_beside_a_read_relation_is_said_in_the_authors_terms()
-> Result<()> {
    let select = "(select (?x :t/name ?a))";
    let (_, warnings) = warned(select, &["xyz.t/name", "dialog.n.report.qabc123/c0"]).await?;
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let leaked = unwritten(select, &warnings[0]);
    assert!(leaked.is_empty(), "{:?} names {leaked:?}", warnings[0]);
    Ok(())
}
