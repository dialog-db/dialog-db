//! The notebook fixture's position rules, as tonk's notebook.yaml has
//! them since tonk-labs/tonk#1393: an inserted block's position is a
//! relation of its own, `:block/inserted-at*`, so the recursion over a
//! run of new blocks recurses through the new blocks alone, and no rule
//! concluding a placed block's position, `:block/at*`, reads a position. And what the notebook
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

/// Each deduction of the fixture, as the relation its head concludes and
/// the relations its premises read, `unless` among them.
fn rules() -> Result<Vec<(String, Vec<String>)>> {
    fn relations(tree: &Syntax) -> Vec<String> {
        tree.to_string()
            .split(|c: char| c.is_whitespace() || "(){}[]".contains(c))
            .filter(|token| token.starts_with(':') && token.contains('/'))
            .map(str::to_string)
            .collect()
    }
    let mut rules = Vec::new();
    for form in parse(NOTEBOOK)? {
        let (Some("assert" | "deduce"), Some(operand)) = (form.applies(), form.operand()) else {
            continue;
        };
        let (concluded, read) = match operand.items.as_slice() {
            // A rule written as a map, what it concludes under `:assert`.
            [Syntax::Map(entries)] => {
                let of = |part: &str| -> Vec<String> {
                    entries
                        .iter()
                        .filter(|(key, _)| key.as_label() == Some(part))
                        .flat_map(|(_, value)| relations(value))
                        .collect()
                };
                (of("assert"), of("when"))
            }
            // With no premise it writes a fact, and is no rule.
            [_] | [] => continue,
            [head, premises @ ..] => (
                relations(head),
                premises.iter().flat_map(relations).collect(),
            ),
        };
        if let Some(concluded) = concluded.into_iter().next() {
            rules.push((concluded, read));
        }
    }
    Ok(rules)
}

#[dialog_common::test]
fn it_reads_no_position_in_a_rule_concluding_a_position() -> Result<()> {
    let rules = rules()?;
    let concluding: Vec<&Vec<String>> = rules
        .iter()
        .filter(|(head, _)| head == ":block/at*")
        .map(|(_, read)| read)
        .collect();
    assert_eq!(concluding.len(), 1, "the placed rule alone: {concluding:?}");
    for read in concluding {
        assert!(
            !read
                .iter()
                .any(|name| name == ":block/at*" || name == ":block/inserted-at*"),
            "{read:?}"
        );
    }
    let inserted = rules
        .iter()
        .filter(|(head, _)| head == ":block/inserted-at*")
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
/// a select answers is the notebook with an entry, `{"key" block}`.
async fn entries(notebook: &mut Notebook, of: &str) -> Result<Vec<(String, String)>> {
    let rows = notebook
        .submit(&format!("(select ({of} :notebook/at* {{?k ?b}}))"))
        .await?
        .0;
    let mut entries = Vec::new();
    for row in rows {
        for tree in parse(&row)? {
            let operand = tree
                .operand()
                .ok_or_else(|| anyhow::anyhow!("an entry: {row}"))?;
            // `(nb:1 :notebook/at* {"N1" block:a})`, the fact read back.
            let Some(dialog_notation::Syntax::Map(pairs)) = operand.items.get(1) else {
                anyhow::bail!("an entry: {row}");
            };
            for (key, block) in pairs {
                let key = match key {
                    dialog_notation::Syntax::Constant(dialog_corpus::Value::String(key)) => {
                        key.clone()
                    }
                    other => other.to_string(),
                };
                entries.push((key, block.to_string()));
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
            r#"(:block/insert! {:notebook nb:empty :source "first" :next case:none :prev tonk:notebook/edge})"#,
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
            r#"(:block/insert! {{:notebook {scratch} :source "between" :next {scratch}/3 :prev {scratch}/2}})"#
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
    let insert = r#"(:block/insert! {:notebook nb:empty :source "once" :next case:none :prev tonk:notebook/edge})"#;
    notebook.submit(insert).await?;
    let once = entries(&mut notebook, "nb:empty").await?;
    notebook.submit(insert).await?;
    assert_eq!(entries(&mut notebook, "nb:empty").await?, once);
    Ok(())
}
