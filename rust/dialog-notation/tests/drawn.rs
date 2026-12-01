//! A row that names a view is drawn by that view: the list's row is
//! mounted with the named view, opened for the row's subject, under it.
//! The renderer of the paged spike drew each row by hand
//! (`it_draws_each_row_by_the_view_its_list_names`); here the producer
//! does, and an applier sees the row's own markup under the list row
//! through the same frames.

use std::collections::BTreeMap;

use anyhow::Result;
use dialog_notation::live::{Drawn, Live};
use dialog_notation::view::mount::{Edit, Mount, TextLog, ViewError};
use dialog_notation::{Analyzer, Plan, Step, compile, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// A note joins the to-dos' list with a view no document defines.
const NOTES: &str = r#"
(concept (note ?n text: ?text)
  (xyz.note/text of: ?n is: ?text as: :text cardinality: :one))
(rule (list/item ?n list: list:todos key: ?text view: "note/row")
  (note ?n text: ?text))
"#;

const ROWS: &str = r#"
(assert (todo todo:a title: "a"))
(assert (todo todo:b title: "b"))
(assert (todo todo:c title: "c"))
(assert (todo todo:d title: "d"))
(assert (message message:1 at: 10 body: "one"))
(assert (message message:2 at: 20 body: "two"))
(assert (message message:3 at: 30 body: "three"))
(assert (window window:1 list: list:todos from: "b" to: "d"))
(assert (window window:2 list: list:messages from: 15 to: 100))
"#;

fn plan_of(documents: &str, asked: &str) -> Result<Plan> {
    let analysis = Analyzer::new()?.analyze(&parse(&format!("{documents}\n{asked}"))?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile(tree)?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!(
        "{asked} is no query whose answer is markup"
    ))
}

fn entity(uri: &str) -> Result<dialog_corpus::Value> {
    match parse(uri)?.as_slice() {
        [dialog_notation::Syntax::Constant(value)] => Ok(value.clone()),
        other => Err(anyhow::anyhow!("{other:?} is no entity")),
    }
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

async fn opened(documents: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, documents).await?;
    write(&mut notebook, ROWS).await?;
    Ok(notebook)
}

/// The views a row may name, each a plan asked for whatever entity it
/// is opened for: what the resolver of the test knows.
fn views(documents: &str) -> Result<BTreeMap<String, Plan>> {
    let mut views = BTreeMap::new();
    for name in ["todo/row", "message/row"] {
        views.insert(
            name.to_string(),
            plan_of(documents, &format!("(select ({name} ?x is: ?row))"))?,
        );
    }
    Ok(views)
}

/// The page of `window`, each row drawn by the view it names.
fn drawn(notebook: &Notebook, documents: &str, window: &str) -> Result<Drawn> {
    let views = views(documents)?;
    let live = Live::new(notebook.branch.clone());
    let page = plan_of(documents, "(select (list/page ?w is: ?p))")?;
    Ok(Drawn::new(
        live,
        page,
        Some(entity(window)?),
        Box::new(move |name: &str| {
            views
                .get(name)
                .cloned()
                .ok_or_else(|| ViewError::Unknown(name.to_string()))
        }),
    )?)
}

/// A receiver: a mount and the rows it holds as text.
struct Receiver {
    mount: Mount,
    log: TextLog,
}

impl Receiver {
    fn new(drawn: &mut Drawn) -> Result<Self> {
        Ok(Self {
            mount: Mount::new(drawn.chains()?.to_vec())?,
            log: TextLog::default(),
        })
    }

    async fn step(&mut self, drawn: &mut Drawn, notebook: &Notebook) -> Result<Vec<Edit>> {
        let frame = drawn.poll(&notebook.operator).await?;
        let edits = self.mount.apply(frame)?;
        self.log.apply(&edits)?;
        Ok(edits)
    }
}

/// The rows of the views drawn under the list's rows: the lines indented
/// past the list rows.
fn drawn_rows(log: &TextLog) -> Vec<String> {
    log.render()
        .lines()
        .filter(|line| line.starts_with("    "))
        .map(|line| line.trim().to_string())
        .collect()
}

/// Two lists, each row drawn by the view its list names: the to-dos by
/// `todo/row`, the messages by `message/row`, each under its list row.
#[dialog_common::test]
async fn it_draws_each_list_row_by_the_view_it_names() -> Result<()> {
    let documents = format!("{PAGED}\n{LISTS}");
    let notebook = opened(&documents).await?;
    let mut todos = drawn(&notebook, &documents, "window:1")?;
    let mut receiver = Receiver::new(&mut todos)?;
    receiver.step(&mut todos, &notebook).await?;
    assert_eq!(
        drawn_rows(&receiver.log),
        ["todo:b {title: b}", "todo:c {title: c}"],
        "{}",
        receiver.log.render()
    );
    assert_eq!(todos.opened(), 2);

    let mut messages = drawn(&notebook, &documents, "window:2")?;
    let mut receiver = Receiver::new(&mut messages)?;
    receiver.step(&mut messages, &notebook).await?;
    assert_eq!(
        drawn_rows(&receiver.log),
        [
            "message:2 {at: UnsignedInt(20), body: two}",
            "message:3 {at: UnsignedInt(30), body: three}"
        ],
        "{}",
        receiver.log.render()
    );
    Ok(())
}

/// A member entering the window is drawn by its view, opened then; one
/// leaving is taken away with its view, and the view's subscription is
/// dropped. A to-do renamed changes its order key, so its list row is
/// another: the to-do's own row moves under the new one, keeping its
/// node, and is set to the new title.
#[dialog_common::test]
async fn it_opens_a_row_view_entering_and_drops_one_leaving() -> Result<()> {
    let documents = format!("{PAGED}\n{LISTS}");
    let mut notebook = opened(&documents).await?;
    let mut todos = drawn(&notebook, &documents, "window:1")?;
    let mut receiver = Receiver::new(&mut todos)?;
    receiver.step(&mut todos, &notebook).await?;

    write(
        &mut notebook,
        r#"(assert (window window:1 list: list:todos from: "c" to: "e"))"#,
    )
    .await?;
    receiver.step(&mut todos, &notebook).await?;
    assert_eq!(
        drawn_rows(&receiver.log),
        ["todo:c {title: c}", "todo:d {title: d}"],
        "{}",
        receiver.log.render()
    );
    assert_eq!(todos.opened(), 2, "b's view is dropped, d's opened");

    write(&mut notebook, r#"(assert (todo todo:c title: "cc"))"#).await?;
    let edits = receiver.step(&mut todos, &notebook).await?;
    assert!(
        edits
            .iter()
            .any(|edit| matches!(edit, Edit::Move { to, .. } if to.len() == 3)),
        "the to-do's own row moves: {edits:?}"
    );
    assert!(
        edits
            .iter()
            .any(|edit| matches!(edit, Edit::Set { path, .. } if path.len() == 3)),
        "and is set: {edits:?}"
    );
    assert!(
        drawn_rows(&receiver.log).contains(&"todo:c {title: cc}".to_string()),
        "{}",
        receiver.log.render()
    );
    Ok(())
}

/// A member's change that leaves its list row as it was reaches the
/// row through its view alone: the message's body set, nothing of the
/// list said.
#[dialog_common::test]
async fn it_says_a_members_change_through_its_view() -> Result<()> {
    let documents = format!("{PAGED}\n{LISTS}");
    let mut notebook = opened(&documents).await?;
    let mut messages = drawn(&notebook, &documents, "window:2")?;
    let mut receiver = Receiver::new(&mut messages)?;
    receiver.step(&mut messages, &notebook).await?;
    write(
        &mut notebook,
        r#"(assert (message message:2 at: 20 body: "second"))"#,
    )
    .await?;
    let edits = receiver.step(&mut messages, &notebook).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Set { path, .. }] if path.len() == 3),
        "{edits:?}"
    );
    assert!(
        drawn_rows(&receiver.log)
            .contains(&"message:2 {at: UnsignedInt(20), body: second}".to_string()),
        "{}",
        receiver.log.render()
    );
    Ok(())
}

/// A row that names a view no document defines is said as unresolved,
/// for that row alone: the list and its other rows are drawn.
#[dialog_common::test]
async fn it_says_a_row_whose_view_is_unknown_and_draws_the_rest() -> Result<()> {
    let documents = format!("{PAGED}\n{LISTS}\n{NOTES}");
    let mut notebook = opened(&documents).await?;
    write(&mut notebook, r#"(assert (note note:1 text: "bb"))"#).await?;
    let mut todos = drawn(&notebook, &documents, "window:1")?;
    let mut receiver = Receiver::new(&mut todos)?;
    let edits = receiver.step(&mut todos, &notebook).await?;
    let unresolved: Vec<&Edit> = edits
        .iter()
        .filter(|edit| matches!(edit, Edit::Unresolved { .. }))
        .collect();
    assert!(
        matches!(unresolved.as_slice(), [Edit::Unresolved { path, error: ViewError::Unknown(name) }]
            if name == "note/row" && path.len() == 2),
        "{edits:?}"
    );
    assert_eq!(
        drawn_rows(&receiver.log),
        ["todo:b {title: b}", "todo:c {title: c}"],
        "{}",
        receiver.log.render()
    );
    assert_eq!(todos.opened(), 2);
    Ok(())
}
