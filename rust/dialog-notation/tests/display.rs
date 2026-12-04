//! A view per display, by the general rule: a query has one body, and
//! its head's constants are part of its signature, so a view per display
//! under one name is a view each (the maintainer, 2026-12-02). An ask's
//! constants are put into the query. A view is laid out from the one
//! definition the ask fits, and a collected view from the one its
//! caller's call fits; a call that leaves the choice open fits both and
//! is refused as `Error::Several`, naming the constant that would choose.

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Plan, Step, compile_with, parse};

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
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))"#;

/// The rows of the maintainer's shape: one name, a definition per
/// display told apart by a constant in the head. The terminal's row is
/// `line`, which the HTML renderer's policy refuses and the terminal's
/// accepts: each definition is read under its own display's.
///
/// The list is his, written once: `display: ?d` is a head term only the
/// collecting read names, so it is a parameter the ask gives, and the
/// rows are laid out from the definition that display chooses. The rows
/// take the list as a field, as `todo/item` does in `tests/view.rs`: a
/// list that binds `?t` in its own conditions shows one row of its
/// instance, whatever the display.
const VIEWS: &str = r#"
    (query (todo/row ?t list: ?l is: ?row display: :ui)
      (todo ?t list: ?l title: ?title)
      (view ?row [:li ?title]))
    (query (todo/row ?t list: ?l is: ?row display: :tui)
      (todo ?t list: ?l title: ?title)
      (view ?row [:line ?title]))
    (query (todo/list ?l is: ?page display: ?d)
      (list ?l name: ?name)
      (todo/row _ list: ?l is: (distinct ?rows) display: ?d)
      (view ?page [:ol {:title ?name} ?rows]))
    (query (todo/any ?l is: ?page)
      (list ?l name: ?name)
      (todo/row _ list: ?l is: (distinct ?rows) display: _)
      (view ?page [:ol {:title ?name} ?rows]))"#;

async fn opened() -> Result<Notebook> {
    let mut notebook = Notebook::open_with(policies()).await?;
    let (_, diagnostics) = notebook.submit(&format!("{TODOS}\n{VIEWS}")).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let (_, diagnostics) = notebook
        .submit(
            r#"(assert (list list:1 name: "Errands"))
               (assert (todo todo:1 list: list:1 title: "Buy milk"))
               (assert (todo todo:2 list: list:1 title: "Ship it"))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(notebook)
}

/// The policies of the two renderers: the page's, and a terminal's that
/// accepts `[:line …]`.
fn policies() -> dialog_notation::view::policy::Policies {
    session::renderers()
}

/// The plan `asked` compiles to, or why it does not.
fn plan_of(asked: &str) -> Result<Result<Plan, Error>> {
    let analysis = Analyzer::new()?
        .with_policies(policies())
        .analyze(&parse(&format!("{TODOS}\n{VIEWS}\n{asked}"))?);
    if let Some(refused) = analysis
        .diagnostics
        .iter()
        .find_map(|diagnostic| diagnostic.refusal.clone())
    {
        return Ok(Err(refused));
    }
    for tree in &analysis.analyzed {
        match compile_with(tree, &policies()) {
            Ok(steps) => {
                if let [Step::View(plan)] = steps.as_slice() {
                    return Ok(Ok((**plan).clone()));
                }
            }
            Err(error) => return Ok(Err(error)),
        }
    }
    Err(anyhow::anyhow!(
        "{asked} is no query whose answer is markup"
    ))
}

/// The list asked for a display threads it to its rows, which are laid
/// out from the rows' definition whose head says that display.
#[dialog_common::test]
async fn it_draws_the_list_by_the_display_asked() -> Result<()> {
    let mut notebook = opened().await?;
    let (tui, diagnostics) = notebook
        .submit("(select (todo/list list:1 is: ?page display: :tui))")
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        tui,
        [r#"[:ol {:title "Errands"} [:line "Buy milk"] [:line "Ship it"]]"#]
    );
    let (ui, diagnostics) = notebook
        .submit("(select (todo/list list:1 is: ?page display: :ui))")
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        ui,
        [r#"[:ol {:title "Errands"} [:li "Buy milk"] [:li "Ship it"]]"#]
    );
    Ok(())
}

/// A row asked alone, for one display, is laid out from the definition
/// whose head says that display.
#[dialog_common::test]
async fn it_draws_a_row_by_the_definition_of_its_display() -> Result<()> {
    let mut notebook = opened().await?;
    let (tui, diagnostics) = notebook
        .submit("(select (todo/row todo:1 list: ?l is: ?row display: :tui))")
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(tui, [r#"[:line "Buy milk"]"#]);
    Ok(())
}

/// An ask that does not say its display fits both views of the rows:
/// refused, naming each display. The list threads its display, so asked
/// without one it is refused where it is checked, as a parameter the ask
/// gives; the rows asked alone, and a list whose call leaves the display
/// `_`, fit both and are refused where the ask is analyzed.
#[dialog_common::test]
fn it_refuses_an_ask_that_leaves_the_display_open() -> Result<()> {
    let refused = plan_of("(select (todo/list list:1 is: ?page))")?;
    assert!(
        matches!(&refused, Err(Error::Refused(why)) if why.contains("ask with `display:` bound")),
        "{refused:?}"
    );
    let fits_both = |refused: &Result<Plan, Error>| {
        matches!(refused, Err(Error::Several(call, heads, write))
            if call.starts_with("(todo/row")
                && heads.len() == 2
                && write.contains("`display: :ui`")
                && write.contains("`display: :tui`"))
    };
    let refused = plan_of("(select (todo/row todo:1 list: ?l is: ?row))")?;
    assert!(fits_both(&refused), "{refused:?}");
    // A collected view whose caller leaves the display open, `_`, is
    // refused the same way.
    let refused = plan_of("(select (todo/any list:1 is: ?page))")?;
    assert!(fits_both(&refused), "{refused:?}");
    Ok(())
}

/// A display no definition's head says is refused, naming what was
/// asked.
#[dialog_common::test]
fn it_refuses_a_display_no_definition_answers() -> Result<()> {
    let refused = plan_of("(select (todo/row todo:1 list: ?l is: ?row display: :speech))")?;
    assert!(
        matches!(&refused, Err(Error::Unknown(asked)) if asked.contains(":speech")),
        "{refused:?}"
    );
    Ok(())
}
