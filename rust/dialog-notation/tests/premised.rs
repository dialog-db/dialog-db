//! Each fixture query's premises, asked with no rule, answer the rows the
//! query answers ([`dialog_notation::Query::premised`]): what a view lowers
//! onto is what the compiler made of the query, not a second derivation.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/premised.rs"]
mod premised;

const CORE: &str = include_str!("fixtures/core.clj");
const NOTEBOOK: &str = include_str!("fixtures/notebook.clj");
const NOTEBOOK_VIEWS: &str = include_str!("fixtures/notebook-views.clj");
const TABLE: &str = include_str!("fixtures/table.clj");
const TABLE_VIEWS: &str = include_str!("fixtures/table-views.clj");

/// The head of each `(query …)` of `text`: its name, whether it names an
/// entity, and its parameter names.
fn heads(text: &str) -> Vec<(String, bool, Vec<String>)> {
    let mut heads = Vec::new();
    for (at, _) in text.match_indices("(query (") {
        let head = &text[at + "(query (".len()..];
        let mut depth = 0usize;
        let mut end = head.len();
        for (offset, character) in head.char_indices() {
            match character {
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' if depth == 0 => {
                    end = offset;
                    break;
                }
                ')' | ']' | '}' => depth -= 1,
                _ => {}
            }
        }
        let mut tokens = head[..end].split_whitespace();
        let Some(name) = tokens.next() else {
            continue;
        };
        let rest: Vec<&str> = tokens.collect();
        let entity = rest.first().is_some_and(|token| !token.ends_with(':'));
        let labels = rest
            .iter()
            .filter(|token| token.ends_with(':'))
            .map(|token| token.trim_end_matches(':').to_string())
            .collect();
        heads.push((name.to_string(), entity, labels));
    }
    heads
}

/// A select of every field of a query's head.
fn select((name, entity, labels): &(String, bool, Vec<String>)) -> String {
    let mut select = format!("(select ({name}");
    if *entity {
        select.push_str(" ?entity");
    }
    for (at, label) in labels.iter().enumerate() {
        select.push_str(&format!(" {label}: ?v{at}"));
    }
    select.push_str("))");
    select
}

/// For each query of the notebook's and the table's views, every Dialog-DB
/// query a select of its whole head needs, each layer's of a view's,
/// answers through its premises what it answers through its rule or its
/// select.
#[dialog_common::test]
async fn it_answers_each_fixture_query_through_its_premises() -> Result<()> {
    let mut compared = 0;
    let mut rows = 0;
    for (definitions, views) in [
        (format!("{CORE}\n{NOTEBOOK}"), NOTEBOOK_VIEWS),
        (format!("{CORE}\n{TABLE}"), TABLE_VIEWS),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{definitions}\n{views}")).await?;
        for head in heads(views) {
            let text = format!("{definitions}\n{views}\n{}", select(&head));
            let checked = dialog_notation::check(
                &mut Analyzer::new()?.with_policies(dialog_html::policies()),
                &text,
            );
            // A select of a query is the Dialog-DB queries it needs; of a
            // query whose answer is markup, the plan of its view, each
            // layer's query compiled as a view maintains it.
            let mut queries = Vec::new();
            match checked.steps().last() {
                Some(Step::Select(selection)) => queries.extend(selection.queries.iter().cloned()),
                Some(Step::View(plan)) => {
                    for layer in 0..plan.layers.len() {
                        if let Ok(query) = plan.query(layer, None) {
                            queries.push(query);
                        }
                    }
                }
                other => panic!("{}: {other:?}, {:?}", select(&head), checked.diagnostics()),
            }
            for query in &queries {
                rows += premised::agree(&notebook.branch, query, &notebook.operator).await?;
                compared += 1;
            }
        }
    }
    assert!(compared >= 10, "{compared} queries compared");
    assert!(rows > 0, "the fixtures answer rows");
    Ok(())
}
