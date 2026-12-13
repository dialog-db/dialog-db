//! A view is read under the page's policy, `ui`, alone. A display was a
//! term of the head of a query whose answer was markup, `display: :tui`,
//! which chose among definitions of one name; a `view` has no such term,
//! so what is left of the displays is that the page's policy reads every
//! view: an element it accepts is drawn, and one it refuses, a terminal's
//! `[:line …]`, is refused where the view is defined, even where the
//! analyzer has a terminal's policy beside the page's.

use anyhow::Result;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const TODOS: &str = r#"
    (concept (list ?l name: ?name)
      (xyz.list/name of: ?l is: ?name as: :text cardinality: :one))
    (concept (todo ?t list: ?l title: ?title)
      (xyz.todo/list of: ?t is: ?l as: :entity cardinality: :one)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (claim (:list/name text) :xyz.list/name)
    (claim (:todo/list entity) :xyz.todo/list)
    (claim (:todo/title text) :xyz.todo/title)"#;

/// The list, its name and a row of each of its to-dos, written in
/// `element`: `li` for the page, `line` for a terminal.
fn list(element: &str) -> String {
    format!(
        r#"
    (claim (:todo/list-page {{:html any}}) :app.todo/list-page)
    (view/html (?l :todo/list-page {{:html ?page}})
      (?l :list/name ?name)
      (?t :todo/list ?l :todo/title ?title)
      (?page = [:ol {{:title ?name}} ... #{{[:{element} ?title]}}]))"#
    )
}

/// The page's list, of `li`s, is drawn as the page's policy reads it.
#[dialog_common::test]
async fn it_draws_the_list_under_the_page_policy() -> Result<()> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    let (_, diagnostics) = notebook.submit(&format!("{TODOS}\n{}", list("li"))).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let (_, diagnostics) = notebook
        .submit(
            r#"(assert (list list:1 name: "Errands"))
               (assert (todo todo:1 list: list:1 title: "Buy milk"))
               (assert (todo todo:2 list: list:1 title: "Ship it"))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let (ui, diagnostics) = notebook
        .submit("(select (list:1 :todo/list-page {:html ?page}))")
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        ui,
        [
            r#"(app.todo list:1 list-page: {:html [:ol {:title "Errands"} [:li "Buy milk"] [:li "Ship it"]]})"#
        ]
    );
    Ok(())
}

/// A terminal's row, `[:line …]`, which the page's policy refuses, is
/// refused where the view is defined, naming the element: a view is
/// read under `ui` alone, whatever other displays' policies the analyzer
/// has.
#[dialog_common::test]
fn it_refuses_a_view_the_page_policy_refuses() -> Result<()> {
    let text = format!("{TODOS}\n{}", list("line"));
    let checked = check(
        &mut Analyzer::new()?.with_policies(session::renderers()),
        &text,
    );
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect();
    assert!(
        refused.iter().any(|error| matches!(error,
            Error::Shape(ShapeError::Template(why)) if why.contains("line"))),
        "{refused:?}"
    );
    Ok(())
}
