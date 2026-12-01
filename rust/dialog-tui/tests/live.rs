//! A stand-alone terminal query over the notation's paged to-do fixture.

use anyhow::{Context, Result, ensure};
use dialog_corpus::Value;
use dialog_notation::live::Live;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Plan, Step, apply, check, compile_with, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_tui::TerminalMount;
use dialog_tui::layout::Rect;
use dialog_tui::mount::Mount;
use dialog_tui::semantic::HiccupView;
use dialog_tui::theme::{Capability, Theme};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("../../dialog-notation/tests/fixtures/paged-query.clj");
const LISTS: &str = include_str!("../../dialog-notation/tests/fixtures/paged-query-lists.clj");

// The to-do view is collected by an ordinary query. The renderer receives
// its placement and values without resolving list item names itself.
const VIEWS: &str = r#"
    (query (terminal/todo-row ?t is: {?k ?row} display: :tui window: ?w)
      (window ?w list: ?l from: ?lo to: ?hi)
      (list/item ?t list: ?l key: ?k view: "todo/row")
      (todo ?t title: ?title)
      (<= ?lo : ?k)
      (< ?k : ?hi)
      (view ?row [:line ?title]))
    (query (terminal/page ?w is: ?page display: :tui)
      (window ?w list: ?l ...)
      (terminal/todo-row _ window: ?w is: (distinct ?rows) display: :tui)
      (view ?page [:column [:line "To do"] [:numbered-list ?rows] [:line "End"]]))"#;

fn plan_of(text: &str) -> Result<Plan> {
    let policies = dialog_html::policies().with("tui", dialog_tui::Terminal);
    let analysis = Analyzer::new()?
        .with_policies(policies.clone())
        .analyze(&parse(text)?);
    for diagnostic in &analysis.diagnostics {
        if let Some(error) = &diagnostic.refusal {
            return Err(error.clone().into());
        }
    }
    for form in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(form, &policies)?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    anyhow::bail!("no terminal view plan")
}

fn entity(uri: &str) -> Result<Value> {
    match parse(uri)?.as_slice() {
        [dialog_notation::Syntax::Constant(value)] => Ok(value.clone()),
        _ => anyhow::bail!("expected an entity: {uri}"),
    }
}

#[test]
fn it_refuses_a_plan_checked_for_html() -> Result<()> {
    let plan = plan_of(&format!(
        "{PAGED}\n{LISTS}\n(select (list/page ?w is: ?page))"
    ))?;
    assert!(HiccupView::new(Places::of(&plan)?).is_err());
    Ok(())
}

#[dialog_common::test]
async fn it_draws_live_window_changes_and_keeps_the_row_still_visible() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer =
        Analyzer::new()?.with_policies(dialog_html::policies().with("tui", dialog_tui::Terminal));
    let views = format!("{PAGED}\n{LISTS}\n{VIEWS}");
    let checked = check(&mut analyzer, &views);
    let applied = apply(&branch, &checked, &operator).await?;
    ensure!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);
    let checked = check(
        &mut analyzer,
        r#"
        (assert (todo todo:a title: "a"))
        (assert (todo todo:z title: "b"))
        (assert (todo todo:y title: "c"))
        (assert (todo todo:x title: "d"))
        (assert (window window:1 list: list:todos from: "b" to: "d"))"#,
    );
    let applied = apply(&branch, &checked, &operator).await?;
    ensure!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);

    let plan = plan_of(&format!(
        "{views}\n(select (terminal/page ?w is: ?page display: :tui))"
    ))?;
    let places = Places::of(&plan)?;
    let mut mount = Mount::new(places.chains().to_vec())?;
    let mut terminal = TerminalMount::new(HiccupView::new(places)?);
    let mut watched = Live::new(branch.clone()).watch(plan, Some(entity("window:1")?))?;
    terminal.apply(&mount.apply(watched.frame(&operator).await?)?)?;
    let theme = Theme::new(Capability::None);
    let viewport = Rect::new(0, 0, 16, 4);
    assert_eq!(
        terminal.frame(viewport, &theme, false, true),
        "To do\n1. b\n2. c\nEnd\n"
    );
    let todo = Some(entity("todo:y")?);
    let c = terminal
        .retained()
        .rows()
        .find(|row| {
            row.path
                .last()
                .is_some_and(|step| step.key.values().iter().any(|(_, value)| value == &todo))
        })
        .context("c should be visible")?;
    let (path, id) = (c.path.to_vec(), c.id);

    let checked = check(
        &mut analyzer,
        r#"(assert (window window:1 list: list:todos from: "c" to: "e"))"#,
    );
    let applied = apply(&branch, &checked, &operator).await?;
    ensure!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);
    terminal.apply(&mount.apply(watched.frame(&operator).await?)?)?;
    assert_eq!(
        terminal.frame(viewport, &theme, false, true),
        "To do\n1. c\n2. d\nEnd\n"
    );
    assert_eq!(
        terminal
            .retained()
            .row(&path)
            .context("c should still be visible")?
            .id,
        id
    );
    Ok(())
}
