//! A stand-alone terminal query over the notation's paged to-do fixture.

use anyhow::{Context, Result, ensure};
use dialog_corpus::{Changes, Value};
use dialog_notation::live::Live;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Plan, Step, apply, check, compile_with, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_tui::TerminalMount;
use dialog_tui::discovery::{Catalog, DiscoveryError};
use dialog_tui::input::{Input, InputState};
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
    (concept (terminal/open todo: ?t)
      (cmd.terminal.open/todo of: ?event is: ?t as: :entity in: :control cardinality: :one))
    (concept (terminal/key todo: ?t key: ?key)
      (cmd.terminal.key/todo of: ?event is: ?t as: :entity in: :control cardinality: :one)
      (cmd.terminal.key/key of: ?event is: ?key as: :text in: :control cardinality: :one))
    (concept (terminal/scroll window: ?w direction: ?d)
      (cmd.terminal.scroll/window of: ?event is: ?w as: :entity in: :control cardinality: :one)
      (cmd.terminal.scroll/direction of: ?event is: ?d as: :text in: :control cardinality: :one))
    (concept (terminal/activation ?event todo: ?t binding: ?binding)
      (view.terminal.arg/todo of: ?event is: ?t as: :entity in: :view cardinality: :one)
      (view.terminal/binding of: ?event is: ?binding as: :text in: :view cardinality: :one))
    (concept (terminal/scroll-event ?event window: ?w direction: ?d binding: ?binding)
      (view.terminal.arg/window of: ?event is: ?w as: :entity in: :view cardinality: :one)
      (view.terminal.arg/direction of: ?event is: ?d as: :text in: :view cardinality: :one)
      (view.terminal/binding of: ?event is: ?binding as: :text in: :view cardinality: :one))
    (rule (assert (terminal/open todo: ?t))
      (terminal/activation ?event todo: ?t binding: "terminal/open"))
    (rule (assert (terminal/scroll window: ?w direction: ?d))
      (terminal/scroll-event ?event window: ?w direction: ?d binding: "terminal/scroll"))
    (query (terminal/todo-row ?t is: {?k ?row} display: :tui window: ?w)
      (window ?w list: ?l from: ?lo to: ?hi)
      (list/item ?t list: ?l key: ?k view: "todo/row")
      (todo ?t title: ?title)
      (<= ?lo : ?k)
      (< ?k : ?hi)
      (view ?row [:line {:on/activate (terminal/open todo: ?t)
                         :on/key (terminal/key todo: ?t key: .key)} ?title]))
    (query (terminal/page ?w is: ?page display: :tui)
      (window ?w list: ?l ...)
      (terminal/todo-row _ window: ?w is: (distinct ?rows) display: :tui)
      (view ?page [:column {:data-list ?l
                           :on/scroll (terminal/scroll window: ?w direction: .detail.direction)}
                   [:line "To do"] [:numbered-list ?rows] [:line "End"]]))"#;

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

#[test]
fn it_lists_terminal_queries_by_concept_and_reports_ambiguity() -> Result<()> {
    let other = r#"(query (terminal/another ?t is: ?row display: :tui)
        (todo ?t title: ?title)
        (view ?row [:line ?title]))
      (query (terminal/simple ?t is: ?row display: :tui)
        (todo ?t title: ?title)
        (view ?row [:line ?title]))"#;
    let catalog = Catalog::read(&[PAGED, LISTS, VIEWS, other])?;
    assert_eq!(catalog.choose(Some("window"), None)?, "terminal/page");
    assert_eq!(
        catalog.choose(Some("todo"), Some("terminal/another"))?,
        "terminal/another"
    );
    assert!(
        matches!(catalog.choose(Some("todo"), None), Err(DiscoveryError::Ambiguous(names))
        if names == ["terminal/another", "terminal/simple"])
    );
    assert!(
        catalog
            .views()
            .iter()
            .any(|entry| entry.name == "terminal/todo-row" && entry.concept.is_none())
    );
    assert!(matches!(
        catalog.choose(None, Some("list/page")),
        Err(DiscoveryError::Missing { .. })
    ));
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
    // The host observes the control commands instead of installing providers.
    ensure!(
        applied
            .diagnostics
            .iter()
            .all(|diagnostic| diagnostic.refusal.is_none()),
        "{:?}",
        applied.diagnostics
    );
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

    let catalog = Catalog::read(&[PAGED, LISTS, VIEWS])?;
    let view = catalog.choose(Some("window"), None)?;
    let plan = catalog.plan(
        view,
        Some(entity("window:1")?),
        Default::default(),
        dialog_html::policies(),
    )?;
    let places = Places::of(&plan)?;
    let mut mount = Mount::new(places.chains().to_vec())?;
    let mut terminal = TerminalMount::new(HiccupView::new(places)?);
    let given = plan.given.clone();
    let mut watched = Live::new(branch.clone()).watch(plan, given)?;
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
    let mut input = InputState::default();
    let frame = terminal.input_frame(viewport);
    assert!(
        input
            .handle(&frame, Input::Traverse { backwards: false })
            .is_empty()
    );
    let first = input.handle(&frame, key("enter", None));
    assert_eq!(first[0].fields["todo"], entity("todo:z")?);
    let clicked = input.handle(&frame, Input::Click { x: 3, y: 2 });
    let [clicked] = clicked.as_slice() else {
        anyhow::bail!("click should activate c");
    };
    assert_eq!(clicked.fields["todo"], entity("todo:y")?);
    assert_eq!(clicked.row, id);
    let typed = input.handle(&frame, key("x", Some('x')));
    assert_eq!(typed[0].fields["key"], Value::String("x".into()));
    let wheel = input.handle(
        &frame,
        Input::Wheel {
            x: 3,
            y: 2,
            lines: 1,
        },
    );
    assert_eq!(wheel[0].fields["direction"], Value::String("down".into()));
    let arrow = input.handle(&frame, key("up", None));
    assert_eq!(arrow[0].fields["direction"], Value::String("up".into()));
    assert!(
        input
            .handle(
                &frame,
                Input::Wheel {
                    x: 17,
                    y: 2,
                    lines: 1
                }
            )
            .is_empty()
    );

    let stack = branch.stack().perform(&operator).await?;
    let channel = stack.channel(&"view:".parse()?)?;
    let mut commands = stack
        .arrivals_rows(&"control:".parse()?)
        .context("no control channel")?;
    let before = branch.revision();
    channel.send_changes(clicked.changes("screen:todos".parse()?, "event:click".parse()?)?);
    stack.assert(Changes::new()).perform(&operator).await?;
    assert!(
        commands
            .rows()
            .iter()
            .any(|fact| fact.the.to_string() == "cmd.terminal.open/todo"
                && Some(&fact.is) == todo.as_ref())
    );
    assert_eq!(branch.revision(), before);

    let [scroll] = wheel.as_slice() else {
        anyhow::bail!("wheel should issue one scroll");
    };
    channel.send_changes(scroll.changes("screen:todos".parse()?, "event:wheel".parse()?)?);
    stack.assert(Changes::new()).perform(&operator).await?;
    assert!(commands.rows().iter().any(|fact| fact.the.to_string()
        == "cmd.terminal.scroll/direction"
        && fact.is == Value::String("down".into())));
    assert_eq!(branch.revision(), before);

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
    let activated = input.handle(&terminal.input_frame(viewport), key("enter", None));
    assert_eq!(activated[0].row, id);
    Ok(())
}

fn key(code: &str, text: Option<char>) -> Input {
    Input::Key {
        code: code.into(),
        text,
    }
}

#[dialog_common::test]
async fn it_edits_terminal_drafts_and_dispatches_checked_commands() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let document = r#"
      (concept (todo ?t title: ?title)
        (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
      (concept (terminal/save value: ?value)
        (cmd.terminal.saved/value of: ?event is: ?value as: :text in: :control cardinality: :one))
      (concept (terminal/accepted ?record value: ?value)
        (xyz.terminal.accepted/value of: ?record is: ?value as: :text cardinality: :one))
      (rule (assert (terminal/accepted accepted:1 value: ?value))
        (terminal/save value: ?value))
      (query (terminal/edit ?t is: ?row display: :tui)
        (todo ?t title: ?title)
        (view ?row [:column
          [:input {:value ?title :on/submit (terminal/save value: .target.value)}]
          [:textarea {:rows 2 :on/submit (terminal/save value: .target.value)}]]))
      (assert (todo todo:1 title: "café日"))"#;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_tui::policies());
    let checked = check(&mut analyzer, document);
    apply(&branch, &checked, &operator).await?;
    let plan = Catalog::read(&[document])?.plan(
        "terminal/edit",
        Some(entity("todo:1")?),
        Default::default(),
        dialog_tui::policies(),
    )?;
    let places = Places::of(&plan)?;
    let mut mount = Mount::new(places.chains().to_vec())?;
    let mut terminal = TerminalMount::new(HiccupView::new(places)?);
    let given = plan.given.clone();
    let mut watched = Live::new(branch.clone()).watch(plan, given)?;
    terminal.apply(&mount.apply(watched.frame(&operator).await?)?)?;
    let viewport = Rect::new(0, 0, 18, 7);
    let frame = terminal.input_frame(viewport);
    let mut input = InputState::default();
    let before = branch.revision();
    for action in [
        Input::Traverse { backwards: false },
        key("shift+left", None),
        key("backspace", None),
        key("backspace", None),
        Input::Paste("é🌱".into()),
    ] {
        assert!(input.handle(&frame, action).is_empty());
    }
    let mut buffer = ratatui::buffer::Buffer::empty(ratatui::layout::Rect::new(0, 0, 18, 7));
    input.draw(&frame, &mut buffer, &Theme::new(Capability::None));
    assert_eq!(buffer[(4, 1)].symbol(), "é");
    assert_eq!(buffer[(5, 1)].symbol(), "🌱");
    assert!(
        buffer[(7, 1)]
            .modifier
            .contains(ratatui::style::Modifier::REVERSED)
    );
    assert_eq!(branch.revision(), before);

    let posted = input.handle(&frame, key("enter", None));
    let [posted] = posted.as_slice() else {
        anyhow::bail!("Enter should submit the input exactly once");
    };
    assert_eq!(posted.fields["value"], Value::String("café🌱".into()));
    let text = format!(
        "{}\n(select (terminal/accepted accepted:1 value: ?value))",
        posted.assertion().printed()?
    );
    let checked = check(&mut analyzer, &text);
    let applied = apply(&branch, &checked, &operator).await?;
    let Ok(dialog_notation::Answer::Rows(rows)) = &applied.answers.forms[0].answered else {
        anyhow::bail!("expected command rule's persisted value");
    };
    assert!(rows.iter().any(|row| row.to_string().contains("café🌱")));

    for action in [
        Input::Traverse { backwards: false },
        key("a", Some('a')),
        key("enter", None),
        Input::Paste("b\r\nc".into()),
        key("shift+home", None),
        key("delete", None),
    ] {
        assert!(input.handle(&frame, action).is_empty());
    }
    let posted = input.handle(&frame, key("f2", None));
    assert_eq!(posted[0].fields["value"], Value::String("a\nb\n".into()));
    assert!(input.handle(&frame, key("escape", None)).is_empty());
    let posted = input.handle(&frame, key("f2", None));
    assert_eq!(posted[0].fields["value"], Value::String(String::new()));

    let checked = check(&mut analyzer, r#"(assert (todo todo:1 title: "remote"))"#);
    apply(&branch, &checked, &operator).await?;
    terminal.apply(&mount.apply(watched.frame(&operator).await?)?)?;
    let frame = terminal.input_frame(viewport);
    input.refresh(&frame);
    assert!(input.handle(&frame, Input::Click { x: 1, y: 1 }).is_empty());
    assert!(input.handle(&frame, key("x", Some('x'))).is_empty());
    let posted = input.handle(&frame, key("enter", None));
    assert_eq!(posted[0].fields["value"], Value::String("xremote".into()));
    Ok(())
}
