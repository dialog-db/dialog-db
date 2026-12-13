//! Each level of each fixture view, its premises asked with no rule,
//! answers the rows the view holds at that level
//! ([`dialog_notation::view::lower::keyed_level_query`]): what a view's
//! subscription keeps is what the compiler made of its premises, not a
//! second derivation.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::live::Live;
use dialog_notation::store::Read;
use dialog_notation::view::lower::{column, grouped, keyed_level_query};
use dialog_notation::view::mount::{Broadcast, LevelRow};
use dialog_notation::{Analyzer, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CORE: &str = include_str!("fixtures/core.clj");
const NOTEBOOK: &str = include_str!("fixtures/notebook.clj");
const NOTEBOOK_VIEWS: &str = include_str!("fixtures/notebook-views.clj");
const TABLE: &str = include_str!("fixtures/table.clj");
const TABLE_VIEWS: &str = include_str!("fixtures/table-views.clj");

/// A notebook with blocks, a site on its index route and one on its
/// page, beside the scratch notebook the sketch seeds.
const NOTEBOOK_ROWS: &str = r#"
    (assert (notebook/named notebook:1 title: "Plan"))
    (assert (notebook/blocks notebook:1 key: "N5" block: block:b))
    (assert (notebook/blocks notebook:1 key: "N1" block: block:a))
    (assert (notebook/block block:b notebook: notebook:1 source: "Second"))
    (assert (notebook/block block:a notebook: notebook:1 source: "First"))
    (assert (notebook/index-route site:1 repo: "home" branch: "main"))
    (assert (notebook/route site:2 entity: notebook:1 repo: "home" branch: "main"))"#;

/// The relation of each `(view …)` of `text`: `:notebook/ui` of `(view
/// (?n :notebook/ui {:html ?ui}) …)`.
fn relations(text: &str) -> Result<Vec<String>> {
    Ok(dialog_notation::parse(text)?
        .iter()
        .filter(|form| form.applies() == Some("view"))
        .filter_map(|form| {
            let head = form.operand()?.items.first()?;
            let relation = head.operand()?.items.first()?;
            Some(relation.to_string())
        })
        .collect())
}

/// A row's key values from the root down, each field once, in the order
/// its levels name them.
fn path(rows: &[(&str, Option<Value>)]) -> Vec<String> {
    let mut seen = Vec::new();
    let mut values = Vec::new();
    for (field, value) in rows {
        if !seen.contains(field) {
            seen.push(*field);
            values.push(format!("{value:?}"));
        }
    }
    values
}

/// The key paths a snapshot holds at `depth`, under `above`.
fn held<'a>(
    rows: &'a [LevelRow],
    depth: usize,
    above: &mut Vec<(&'a str, Option<Value>)>,
    into: &mut BTreeSet<Vec<String>>,
) {
    for row in rows {
        let at = above.len();
        above.extend(
            row.key
                .values()
                .iter()
                .map(|(field, value)| (field.as_str(), value.clone())),
        );
        match depth {
            0 => {
                into.insert(path(above));
            }
            _ => held(&row.children, depth - 1, above, into),
        }
        above.truncate(at);
    }
}

/// For each view of the notebook's and the table's, every level of each
/// of its chains: the rows its premises answer, asked with no rule, are
/// the rows the view's subscription holds at that level, told apart by
/// the keys of the level and of every level above it.
#[dialog_common::test]
async fn it_answers_each_fixture_query_through_its_premises() -> Result<()> {
    let mut compared = 0;
    let mut rows = 0;
    for (definitions, views, writes) in [
        (format!("{CORE}\n{NOTEBOOK}"), NOTEBOOK_VIEWS, NOTEBOOK_ROWS),
        (format!("{CORE}\n{TABLE}"), TABLE_VIEWS, ""),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{definitions}\n{views}")).await?;
        if !writes.is_empty() {
            notebook.submit(writes).await?;
        }
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&mut analyzer, &format!("{definitions}\n{views}"));
        anyhow::ensure!(
            checked.refusals().next().is_none(),
            "{:?}",
            checked.diagnostics()
        );
        for relation in relations(views)? {
            let select = format!("(select (?subject {relation} {{:html ?html}}))");
            let checked = check(&mut analyzer, &select);
            let subscription = checked
                .steps()
                .iter()
                .find_map(|step| match step {
                    Step::Subscribed(subscription) => Some((**subscription).clone()),
                    _ => None,
                })
                .ok_or_else(|| anyhow::anyhow!("{select}: {:?}", checked.diagnostics()))?;
            let (_, frame) = Live::new(notebook.branch.clone())
                .once(&subscription, &dialog_html::policies(), &notebook.operator)
                .await?;
            for (line, broadcast) in subscription.shaped.lines().iter().zip(&frame) {
                let Broadcast::Snapshot(snapshot) = broadcast else {
                    anyhow::bail!("{select}: a first frame of snapshots: {frame:?}");
                };
                for depth in 0..line.levels.len() {
                    // A root that stands once, of a constant subject, is
                    // told apart by nothing and read by no premise.
                    if line.levels[..=depth]
                        .iter()
                        .all(|level| level.key.is_empty())
                    {
                        continue;
                    }
                    let mut kept = BTreeSet::new();
                    held(&snapshot.rows, depth, &mut Vec::new(), &mut kept);
                    let query = keyed_level_query(
                        subscription.shaped.layered(),
                        &line.levels,
                        depth,
                        None,
                    )?;
                    let fields = grouped(&line.levels, depth);
                    let subject = column(&subscription.shaped.entity);
                    let answered: BTreeSet<Vec<String>> = notebook
                        .branch
                        .read(query, &[], &notebook.operator)
                        .await?
                        .rows
                        .iter()
                        .map(|found| {
                            fields
                                .iter()
                                .map(|field| {
                                    // The subject, where the level's query
                                    // does not select it, is the row's
                                    // entity, which the query is about.
                                    let value = found.get(field).cloned().or_else(|| {
                                        (*field == subject).then(|| {
                                            found
                                                .entity()
                                                .map(|entity| Value::Entity(entity.clone()))
                                        })?
                                    });
                                    format!("{value:?}")
                                })
                                .collect()
                        })
                        .collect();
                    assert_eq!(
                        answered, kept,
                        "{select}, chain {}, level {depth}",
                        line.chain.id
                    );
                    rows += kept.len();
                    compared += 1;
                }
            }
        }
    }
    assert!(compared >= 10, "{compared} levels compared");
    assert!(rows > 0, "the fixtures answer rows");
    Ok(())
}
