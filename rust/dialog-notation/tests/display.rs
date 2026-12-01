//! A view per display, by the general rule: a query is the union of its
//! definitions, each matched by its own head, and an ask's constants are
//! put into the query. A view is laid out from the one definition whose
//! head answers the ask, and a collected view from the one whose head
//! answers its caller's call; a place holds one template, so an ask that
//! leaves the choice open is refused, naming the term that would choose.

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
/// `line`, which the HTML renderer's policy refuses and no `tui` policy is
/// given for: each definition is read under its own display's.
///
/// His list, `(query (todo/list ?l is: ?page display: ?d) … (todo/row
/// ?t is: (distinct ?rows) display: ?d) …)`, which threads its display
/// to the rows, is refused where it is defined today: a read that
/// collects binds nothing, and `?d` is bound by no other condition. The
/// ask's constant reaching a head parameter is the analyzer's to admit;
/// once it does, the plan below lays out the rows of the display it
/// threads, as it does for the list written per display here. The rows
/// take the list as a field, as `todo/item` does in `tests/view.rs`:
/// a list that binds `?t` in its own conditions shows one row of its
/// instance, whatever the display.
const VIEWS: &str = r#"
    (query (todo/row ?t list: ?l is: ?row display: :ui)
      (todo ?t list: ?l title: ?title)
      (view ?row [:li ?title]))
    (query (todo/row ?t list: ?l is: ?row display: :tui)
      (todo ?t list: ?l title: ?title)
      (view ?row [:line ?title]))
    (query (todo/list ?l is: ?page display: :tui)
      (list ?l name: ?name)
      (todo/row _ list: ?l is: (distinct ?rows) display: :tui)
      (view ?page [:ol {:title ?name} ?rows]))
    (query (todo/list ?l is: ?page display: :ui)
      (list ?l name: ?name)
      (todo/row _ list: ?l is: (distinct ?rows) display: :ui)
      (view ?page [:ol {:title ?name} ?rows]))
    (query (todo/any ?l is: ?page)
      (list ?l name: ?name)
      (todo/row _ list: ?l is: (distinct ?rows) display: _)
      (view ?page [:ol {:title ?name} ?rows]))"#;

async fn opened() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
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

/// The plan `asked` compiles to, or why it does not.
fn plan_of(asked: &str) -> Result<Result<Plan, Error>> {
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(&format!("{TODOS}\n{VIEWS}\n{asked}"))?);
    if let Some(refused) = analysis
        .diagnostics
        .iter()
        .find_map(|diagnostic| diagnostic.refusal.clone())
    {
        return Ok(Err(refused));
    }
    for tree in &analysis.analyzed {
        match compile_with(tree, &dialog_html::policies()) {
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

/// The list asked for a display is laid out from the list's definition
/// for that display, and its rows from the rows' definition the list's
/// call answers: one name each, chosen by the head's constant.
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

/// An ask that does not say its display leaves two definitions of the
/// rows open, and a place holds one template: refused, naming `display`.
#[dialog_common::test]
fn it_refuses_an_ask_that_leaves_the_display_open() -> Result<()> {
    let refused = plan_of("(select (todo/list list:1 is: ?page))")?;
    assert!(
        matches!(&refused, Err(Error::Ambiguous(_, why)) if why.contains("display:")),
        "{refused:?}"
    );
    let refused = plan_of("(select (todo/row todo:1 list: ?l is: ?row))")?;
    assert!(
        matches!(&refused, Err(Error::Ambiguous(_, why)) if why.contains("display:")),
        "{refused:?}"
    );
    // A collected view whose caller leaves the display open, `_`, is
    // refused the same way.
    let refused = plan_of("(select (todo/any list:1 is: ?page))")?;
    assert!(
        matches!(&refused, Err(Error::Ambiguous(_, why)) if why.contains("display:")),
        "{refused:?}"
    );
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
