//! A view shows a list. Its rows are derived data, a deduction whose
//! write folds every row of a list into one value, `(list ?row by:
//! ?position)`, ordered by the position each todo sits at in the list's
//! keyed collection; the view reads that value and puts it in its
//! markup, which `dialog-html` draws as the rows, in order. The haiku
//! todo list's tasks are shown so, and creating, completing and removing
//! a task moves the list.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The haiku todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// The list's view: each todo a row, `[:li [:span status] title]`, the
/// rows listed by position, the view a `[:ul …]` of them.
const LISTED: &str = include_str!("fixtures/haiku-list.clj");

/// What the view of list:home shows.
async fn shown(notebook: &mut Notebook) -> Result<Vec<String>> {
    Ok(notebook
        .submit("(select (list:home :list/view {:html ?h}))")
        .await?
        .0)
}

/// The todo at `position` of list:home.
async fn at(notebook: &mut Notebook, position: &str) -> Result<String> {
    let found = notebook
        .submit(&format!(
            "(select (list:home :list/item {{\"{position}\" ?t}}))"
        ))
        .await?
        .0;
    let [row] = found.as_slice() else {
        anyhow::bail!("{found:?}");
    };
    row.split(|c: char| c.is_whitespace() || c == '}' || c == ')')
        .find(|word| word.starts_with("id:"))
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("no todo in {row}"))
}

/// The view of list:home with these rows, each `(status title)`.
fn view(rows: &[(&str, &str)]) -> Vec<String> {
    let rows: Vec<String> = rows
        .iter()
        .map(|(status, title)| format!("[:li [:span :{status}] \"{title}\"]"))
        .collect();
    vec![format!(
        "(app.list list:home view: {{:html [:ul [{}]]}})",
        rows.join(" ")
    )]
}

/// The tasks of list:home are shown in the order of their positions,
/// each with its status; a task created between two shows between them,
/// a task completed shows done, and a task removed is no longer shown.
#[dialog_common::test]
async fn it_shows_a_lists_tasks_in_order_and_moves_as_they_change() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(TODO).await?;
    assert!(said.is_empty(), "{said:?}");
    let (_, said) = notebook.submit(LISTED).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        shown(&mut notebook).await?,
        view(&[("todo", "Buy milk"), ("todo", "Call the plumber")])
    );

    notebook
        .submit(r#"(:todo/create {:list list:home :title "Water the plants" :position "ab"})"#)
        .await?;
    assert_eq!(
        shown(&mut notebook).await?,
        view(&[
            ("todo", "Buy milk"),
            ("todo", "Water the plants"),
            ("todo", "Call the plumber")
        ])
    );

    let milk = at(&mut notebook, "a").await?;
    notebook
        .submit(&format!("(:todo/complete {{:todo {milk}}})"))
        .await?;
    assert_eq!(
        shown(&mut notebook).await?,
        view(&[
            ("done", "Buy milk"),
            ("todo", "Water the plants"),
            ("todo", "Call the plumber")
        ])
    );

    notebook
        .submit(r#"(:todo/remove {:list list:home :position "b"})"#)
        .await?;
    assert_eq!(
        shown(&mut notebook).await?,
        view(&[("done", "Buy milk"), ("todo", "Water the plants")])
    );
    Ok(())
}
