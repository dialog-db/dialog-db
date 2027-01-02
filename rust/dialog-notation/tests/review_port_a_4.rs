//! Review probes for port A, fix round 5 (`wip/m1-port-a-cloud`,
//! 4981dbaf6..85a95c0b7): a peer's facts under the relations only the
//! notation lays, arriving past the commit's check, change nothing a
//! select, a select with `unless`, or a view kept live answers.
//!
//! With the round's read-side fix disabled (the `is_laid_only` return in
//! `select_ordered`), the constrained and `unless` probe fails: the
//! select of `x:1` answers the forged `"Z"` and `9`.

use anyhow::Result;
use dialog_corpus::Statement as _;
use dialog_notation::Step;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (concept :t/num :the xyz.t/num :as integer)
    (assert (x:1 :t/name "A"))
    (assert (x:2 :t/name "C"))
    (assert (x:1 :t/num 7))
    (assert (x:2 :t/num 8))"#;

/// The relations `select` derives its report in, each with the value a
/// forged fact under it holds: the select's own steps' conclusions.
fn reported(document: &str) -> Result<Vec<(String, dialog_corpus::Value)>> {
    let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::compiler::check(&analyzer, document);
    let mut found = Vec::new();
    for step in checked.steps() {
        if let Step::Query(query) = step
            && let Some(rule) = &query.rule
        {
            for (name, field) in rule.conclusion().with().iter() {
                let is = match &*name.to_string() {
                    name if name.ends_with('0') => dialog_corpus::Value::String("Z".into()),
                    _ => dialog_corpus::Value::SignedInt(9),
                };
                found.push((field.the().to_string(), is));
            }
        }
    }
    Ok(found)
}

/// Facts of each of `subjects` under each of `relations`, arrived on the
/// notebook's branch as a peer's would.
async fn forge(
    notebook: &Notebook,
    subjects: &[&str],
    relations: &[(String, dialog_corpus::Value)],
) -> Result<()> {
    let mut changes = dialog_corpus::Changes::new();
    for subject in subjects {
        let of: dialog_corpus::Entity = subject.parse()?;
        for (the, is) in relations {
            dialog_query::AttributeStatement {
                the: the.parse::<dialog_query::Relation>()?,
                of: of.clone(),
                is: is.clone(),
                cardinality: Some(dialog_query::Cardinality::Many),
            }
            .assert(&mut changes);
        }
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// A constrained select and a select with `unless`, each with a peer's
/// facts under its own report, of the subject it reads and of one it
/// does not: each answers as before.
#[dialog_common::test]
async fn a_peers_report_facts_change_no_constrained_or_unless_select() -> Result<()> {
    let selects = [
        (
            r#"(select (x:1 :t/name ?a :t/num ?n))"#,
            vec![r#"(x:1 :t/name "A" :t/num 7)"#],
        ),
        (
            r#"(select {:x ?x :a ?a} (?x :t/name ?a) (unless (?x :t/num 7)))"#,
            vec![r#"{:x x:2 :a "C"}"#],
        ),
        (
            r#"(select (?x :t/name "A" :t/num ?n))"#,
            vec![r#"(x:1 :t/name "A" :t/num 7)"#],
        ),
    ];
    let mut failures = Vec::new();
    for (select, expected) in selects {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let (rows, _) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select} before");
        let relations = reported(&format!("{CLAIMS} {select}"))?;
        assert!(!relations.is_empty(), "{select} derives a report");
        forge(&notebook, &["x:1", "x:2", "x:9"], &relations).await?;
        match notebook.submit(select).await {
            Ok((rows, _)) if rows == expected => {}
            other => failures.push(format!("{select} after {relations:?}: {other:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

const BLOCKS: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :blk/name :the app.blk/name :as text)
(concept :app/blocks :the app.app/blocks :as {:html any})
(assert (app:main :app/name "main"))
(assert (blk:1 :blk/name "one"))
(assert (blk:2 :blk/name "two"))
(view/html (app:main :app/blocks ?h)
  (app:main :app/name _)
  (?b :blk/name ?l)
  (?h = [:ul ... (distinct [:li ?l])]))"#;

/// A view drawn on a page, kept live: a peer's facts under the select's
/// report, the view layer's rows and `Live`'s own relations, of the
/// subjects the view reads and of others, draw no edit, and the select
/// answers as before. A regression check, not a discriminating one: it
/// passes with the round's read-side fix disabled too, since the forged
/// view rows are text where the view's rows are records, and this select
/// of one relation derives no report.
#[dialog_common::test]
async fn a_peers_facts_under_a_views_relations_change_no_page() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(BLOCKS).await?;
    assert!(said.is_empty(), "{said:?}");
    let select = "(select (app:main :app/blocks {:html ?h}))";
    let expected = vec![r#"(app:main :app/blocks {:html [:ul [:li "one"] [:li "two"]]})"#];
    let (answer, _) = notebook.submit(select).await?;
    assert_eq!(answer, expected);
    let mut page = notebook
        .page(select, dialog_html::StringHost::default())
        .await?;
    notebook.frame(&mut page).await?;
    let html = "<ul><li>one</li><li>two</li></ul>";
    assert_eq!(page.html.host().html(), html);

    let mut relations = reported(&format!("{BLOCKS} {select}"))?;
    for the in [
        "dialog.n.view.layer/row",
        "dialog.n.view.layer/c0",
        "dialog.n.query.row/c0",
        "dialog.n.live/holder",
        "dialog.n.live/laid",
        "dialog.n.live/derives",
    ] {
        relations.push((the.to_string(), dialog_corpus::Value::String("Z".into())));
    }
    forge(&notebook, &["app:main", "blk:1", "blk:9"], &relations).await?;
    let edits = notebook.frame(&mut page).await?;
    assert!(edits.is_empty(), "{edits:?}");
    assert_eq!(page.html.host().html(), html);
    let (answer, _) = notebook.submit(select).await?;
    assert_eq!(answer, expected, "after {relations:?}");
    Ok(())
}

/// A select with its relation unbound, were the notation to accept one,
/// answers no peer's fact under a select's report: each is refused, or
/// answers no relation under `dialog.n`.
#[dialog_common::test]
async fn no_select_with_an_unbound_relation_answers_a_peers_report_fact() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let report = "(select (?x :t/name ?a :t/num ?n))";
    let relations = reported(&format!("{CLAIMS} {report}"))?;
    forge(&notebook, &["x:9"], &relations).await?;
    let mut leaked = Vec::new();
    for select in [
        "(select (x:9 ?a ?v))",
        "(select (?x ?a \"Z\"))",
        "(select (x:9 ?a _))",
    ] {
        if let Ok((rows, _)) = notebook.submitted(select).await
            && rows.iter().any(|row| row.contains("dialog.n"))
        {
            leaked.push(format!("{select}: {rows:?}"));
        }
    }
    assert!(leaked.is_empty(), "{}", leaked.join("\n"));
    Ok(())
}

/// A command or a claim naming a relation under `dialog.n` is refused
/// where it is written: no document's send writes one.
#[dialog_common::test]
async fn no_document_names_a_laid_relation_for_a_command_or_a_claim() -> Result<()> {
    let mut accepted = Vec::new();
    for document in [
        "(concept :t/evil :the dialog.n.report.qabc123/c0 :as {:a text})",
        "(concept :t/evil :the dialog.n.view.layer/row :as {:a text})",
        "(concept :t/evil :the dialog.n.report.qabc123/c0 :as text)",
        "(concept :t/evil :the dialog.n.live/holder :as text)",
    ] {
        let mut notebook = Notebook::open().await?;
        if let Ok(said) = notebook.submitted(document).await {
            accepted.push(format!("{document}: {said:?}"));
        }
    }
    assert!(accepted.is_empty(), "{}", accepted.join("\n"));
    Ok(())
}
