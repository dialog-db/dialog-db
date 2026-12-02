//! The notebook fixture's position rules, as tonk's notebook.yaml has
//! them since tonk-labs/tonk#1393: an inserted block's position is a
//! concept of its own, `block/inserted-position`, so the recursion over a
//! run of new blocks recurses through the new blocks alone, and no rule
//! concluding `block/position` reads a position. And what the notebook
//! does with an insert, read through them.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Syntax, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CORE: &str = include_str!("fixtures/core.clj");
const NOTEBOOK: &str = include_str!("fixtures/notebook.clj");

/// Each rule of the fixture, as its head's name and the names its
/// premises apply, `unless` among them.
fn rules() -> Result<Vec<(String, Vec<String>)>> {
    fn applied(tree: &Syntax, into: &mut Vec<String>) {
        if let Some(name) = tree.applies() {
            into.push(name.to_string());
        }
        if let Syntax::Application(_, operand) = tree {
            for part in operand.items.iter().chain(operand.terms.values()) {
                applied(part, into);
            }
        }
    }
    let mut rules = Vec::new();
    for form in parse(NOTEBOOK)? {
        let (Some("rule"), Some(operand)) = (form.applies(), form.operand()) else {
            continue;
        };
        let Some((head, premises)) = operand.items.split_first() else {
            continue;
        };
        let Some(concluded) = head.applies() else {
            continue;
        };
        let mut read = Vec::new();
        for premise in premises {
            applied(premise, &mut read);
        }
        rules.push((concluded.to_string(), read));
    }
    Ok(rules)
}

#[dialog_common::test]
fn it_reads_no_position_in_a_rule_concluding_a_position() -> Result<()> {
    let rules = rules()?;
    let concluding: Vec<&Vec<String>> = rules
        .iter()
        .filter(|(head, _)| head == "block/position")
        .map(|(_, read)| read)
        .collect();
    assert_eq!(concluding.len(), 1, "the placed rule alone: {concluding:?}");
    for read in concluding {
        assert!(
            !read
                .iter()
                .any(|name| name == "block/position" || name == "block/inserted-position"),
            "{read:?}"
        );
    }
    let inserted = rules
        .iter()
        .filter(|(head, _)| head == "block/inserted-position")
        .count();
    assert_eq!(inserted, 6, "two tail rules and four chain rules");
    Ok(())
}

/// A notebook holding the core library and the notebook fixture, and an
/// empty notebook `nb:empty` beside the fixture's scratch notebook.
async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(&format!("{CORE}\n{NOTEBOOK}")).await?;
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.refusal.is_none()),
        "{diagnostics:?}"
    );
    Ok(notebook)
}

/// The entries of `notebook`, as `(key, block)`, in key order: each row
/// a select answers is the notebook with its entries, `key: block`.
async fn entries(notebook: &mut Notebook, of: &str) -> Result<Vec<(String, String)>> {
    let rows = notebook
        .submit(&format!(
            "(select (notebook/blocks {of} key: ?k block: ?b))"
        ))
        .await?
        .0;
    let mut entries = Vec::new();
    for row in rows {
        for tree in parse(&row)? {
            let operand = tree
                .operand()
                .ok_or_else(|| anyhow::anyhow!("an entry: {row}"))?;
            for (key, block) in &operand.terms {
                entries.push((key.clone(), block.to_string()));
            }
        }
    }
    entries.sort();
    Ok(entries)
}

#[dialog_common::test]
async fn it_inserts_into_an_empty_notebook() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(assert (block/insert notebook: nb:empty source: "first" next: case:none prev: tonk:notebook/edge))"#,
        )
        .await?;
    let entries = entries(&mut notebook, "nb:empty").await?;
    assert_eq!(entries.len(), 1, "{entries:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_inserts_between_two_placed_blocks() -> Result<()> {
    let mut notebook = notebook().await?;
    let scratch = "id:notebook/scratch";
    notebook
        .submit(&format!(
            r#"(assert (block/insert notebook: {scratch} source: "between" next: {scratch}/3 prev: {scratch}/2))"#
        ))
        .await?;
    let entries = entries(&mut notebook, scratch).await?;
    assert_eq!(entries.len(), 4, "{entries:?}");
    let at = |block: &str| {
        entries
            .iter()
            .position(|(_, held)| held == block)
            .ok_or_else(|| anyhow::anyhow!("{block} in {entries:?}"))
    };
    let new = entries
        .iter()
        .position(|(_, block)| !block.starts_with(scratch))
        .ok_or_else(|| anyhow::anyhow!("the new block in {entries:?}"))?;
    assert!(
        at(&format!("{scratch}/2"))? < new && new < at(&format!("{scratch}/3"))?,
        "{entries:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_changes_nothing_with_the_same_insert_twice() -> Result<()> {
    let mut notebook = notebook().await?;
    let insert = r#"(assert (block/insert notebook: nb:empty source: "once" next: case:none prev: tonk:notebook/edge))"#;
    notebook.submit(insert).await?;
    let once = entries(&mut notebook, "nb:empty").await?;
    notebook.submit(insert).await?;
    assert_eq!(entries(&mut notebook, "nb:empty").await?, once);
    Ok(())
}
