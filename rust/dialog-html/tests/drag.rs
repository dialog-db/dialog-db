//! The layered todo's sidebar dragged in a real page: the notebook
//! (`dialog-notation/tests/fixtures/layered-todo.clj`) kept on a branch,
//! drawn into the DOM with its stylesheet, and driven by `DragEvent`s
//! dispatched where the browser would: at the element the pointer is
//! over, as `elementFromPoint` hit-tests it, so the stylesheet's
//! `pointer-events` decide the target as they do for a person.
//!
//! Browser only: it needs a DOM and layout.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use dialog_html::{BrowserHost, HtmlMount};
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Step, check, stage};
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::{Document, DragEvent, DragEventInit, Element, HtmlElement};

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

const NOTEBOOK: &str = include_str!("../../dialog-notation/tests/fixtures/layered-todo.clj");
const STYLESHEET: &str = include_str!("../../dialog-notation/tests/fixtures/layered-todo.css");

type Operator =
    dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

fn failed(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}

/// The notebook's page in the document, kept on a branch.
struct Notebook {
    analyzer: Analyzer,
    operator: Operator,
    _peer: dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace>,
    branch: dialog_repository::Branch,
    /// The stack the page is kept on, whose `session:` the drag is in.
    stack: dialog_repository::Stack,
    leveled: Leveled,
    mount: Mount,
    page: HtmlMount<BrowserHost>,
    root: Element,
    /// How many commits the page's events made.
    commits: usize,
    /// Every edit each step folded in, by step.
    edits: Vec<Vec<Edit>>,
}

impl Notebook {
    async fn open(document: &Document) -> Result<Self, JsValue> {
        let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
        let repository = dialog_peer::helpers::test_repo(&operator, &peer).await;
        let branch = repository
            .branch("main")
            .open()
            .perform(&operator)
            .await
            .map_err(failed)?;
        let mut analyzer = Analyzer::new()
            .map_err(failed)?
            .with_policies(dialog_html::policies());
        let checked = check(&analyzer, &branch, NOTEBOOK, &operator)
            .await
            .map_err(failed)?;
        if let Some(refused) = checked.refusals().next() {
            return Err(failed(&refused.message));
        }
        dialog_notation::apply(&mut analyzer, &branch, &checked, &operator)
            .await
            .map_err(failed)?;
        let subscription: Subscription = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or("the page is subscribed")?;
        let places =
            Places::shaped(&subscription.shaped, &dialog_html::policies()).map_err(failed)?;
        let stack = branch.stack().perform(&operator).await.map_err(failed)?;
        let leveled = Live::over(stack.clone())
            .watch(&subscription)
            .map_err(failed)?;
        let mount = Mount::new(leveled.chains().to_vec()).map_err(failed)?;
        let style = document.create_element("style")?;
        style.set_text_content(Some(STYLESHEET));
        document.head().ok_or("a head")?.append_child(&style)?;
        let root = document.create_element("div")?;
        document.body().ok_or("a body")?.append_child(&root)?;
        let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
        let page = HtmlMount::new(host, places).map_err(failed)?;
        let mut notebook = Notebook {
            analyzer,
            operator,
            _peer: peer,
            branch,
            stack,
            leveled,
            mount,
            page,
            root,
            commits: 0,
            edits: Vec::new(),
        };
        notebook.step().await?;
        Ok(notebook)
    }

    /// The edits of what changed, drawn.
    async fn step(&mut self) -> Result<Vec<Edit>, JsValue> {
        let frame = self.leveled.poll(&self.operator).await.map_err(failed)?;
        let edits = self.mount.apply(frame).map_err(failed)?;
        self.page.apply(&edits).map_err(failed)?;
        self.edits.push(edits.clone());
        Ok(edits)
    }

    /// `text`, a command, committed through the stack, and drawn.
    async fn send(&mut self, text: &str) -> Result<Vec<Edit>, JsValue> {
        let checked = check(&self.analyzer, &self.branch, text, &self.operator)
            .await
            .map_err(failed)?;
        if let Some(refused) = checked.refusals().next() {
            return Err(failed(format!("{text}: {}", refused.message)));
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await
        .map_err(failed)?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await
            .map_err(failed)?;
        self.branch.refresh(&self.operator).await.map_err(failed)?;
        self.commits += 1;
        self.step().await
    }

    /// Every event the page fired since, posted as the host posts it,
    /// one commit each; the edits of the last.
    async fn settle(&mut self) -> Result<Vec<Edit>, JsValue> {
        let mut edits = Vec::new();
        for fired in self.page.host_mut().take_fired() {
            let command = self.page.fired(&fired).map_err(failed)?;
            let text = command.text().map_err(failed)?;
            edits = self.send(&text).await?;
        }
        Ok(edits)
    }

    /// The sidebar row of `layer`.
    fn row(&self, layer: &str) -> Result<HtmlElement, JsValue> {
        Ok(self
            .root
            .query_selector(&format!("li.layer[data-layer=\"{layer}\"]"))?
            .ok_or_else(|| failed(format!("a row of {layer}")))?
            .dyn_into()?)
    }

    /// The labels of the sidebar, in document order.
    fn labels(&self) -> Result<Vec<String>, JsValue> {
        let found = self.root.query_selector_all("li.layer .label")?;
        Ok((0..found.length())
            .filter_map(|at| found.get(at).and_then(|node| node.text_content()))
            .collect())
    }

    /// The layers marked with `attribute`.
    fn marked(&self, attribute: &str) -> Result<Vec<String>, JsValue> {
        let found = self
            .root
            .query_selector_all(&format!("li.layer[{attribute}=\"true\"]"))?;
        Ok((0..found.length())
            .filter_map(|at| found.get(at))
            .filter_map(|node| node.dyn_into::<Element>().ok())
            .filter_map(|row| row.get_attribute("data-layer"))
            .collect())
    }
}

/// The element the pointer is over at the centre of `element`, as the
/// browser hit-tests it.
fn under(document: &Document, element: &Element) -> Result<Element, JsValue> {
    let rect = element.get_bounding_client_rect();
    document
        .element_from_point(
            (rect.left() + rect.width() / 2.0) as f32,
            (rect.top() + rect.height() / 2.0) as f32,
        )
        .ok_or_else(|| failed("nothing under the pointer"))
}

/// A `DragEvent` of `kind` dispatched on `target`, bubbling and
/// cancelable as the browser's are; whether its default was prevented.
fn drag(target: &Element, kind: &str) -> Result<bool, JsValue> {
    let init = DragEventInit::new();
    init.set_bubbles(true);
    init.set_cancelable(true);
    let event = DragEvent::new_with_event_init_dict(kind, &init)?;
    target.dispatch_event(&event)?;
    Ok(event.default_prevented())
}

/// Review dragged over draft's row, across its label, its checkbox and
/// its buttons, then over Base's, and dropped there. While review is
/// dragged, a row's children take no pointer (`layered-todo.css`), so
/// the pointer over any part of a row is over the row: `dragenter` and
/// `dragleave` fire once a row crossed, and the mark of the row under
/// the pointer stays while it moves inside it. `dragover` only prevents
/// the default and posts nothing. The commits are one a posting event:
/// the start, an enter and a leave a row crossed, the drop and the end.
/// The drop is one `move` of review's row, the element it was, which
/// keeps the focus a person left in it.
#[wasm_bindgen_test]
async fn it_drags_a_layer_across_rows_keeping_the_mark_and_moves_it_once() -> Result<(), JsValue> {
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let mut notebook = Notebook::open(&document).await?;
    notebook
        .send(r#"(:todo/create-layer! {:name "draft"})"#)
        .await?;
    notebook
        .send(r#"(:todo/create-layer! {:name "review"})"#)
        .await?;
    assert_eq!(notebook.labels()?, ["Base", "draft", "review"]);
    let before = notebook.commits;

    let review = notebook.row("memory:review")?;
    let draft = notebook.row("memory:draft")?;
    let base = notebook.row("memory")?;
    let edit: HtmlElement = review
        .query_selector("button.edit")?
        .ok_or("review's edit button")?
        .dyn_into()?;
    edit.focus()?;

    drag(&review, "dragstart")?;
    drag(&review, "dragenter")?;
    notebook.settle().await?;
    assert_eq!(
        notebook.marked("data-dragging")?,
        ["memory:review"],
        "{} commits: {}",
        notebook.commits - before,
        notebook.row("memory:review")?.outer_html()
    );

    // Over draft: the pointer over any child of the row is over the row.
    let mut previous: Element = review.clone().into();
    for part in [".label", "input.visible", "button.edit", "button.lower"] {
        let child = draft.query_selector(part)?.ok_or(part)?;
        let target = under(&document, &child)?;
        assert!(
            target.is_same_node(Some(&draft)),
            "{part} takes no pointer while dragging: {}",
            target.outer_html()
        );
        if !target.is_same_node(Some(&previous)) {
            drag(&target, "dragenter")?;
            drag(&previous, "dragleave")?;
            previous = target.clone();
        }
        assert!(
            drag(&target, "dragover")?,
            "dragover's default is prevented"
        );
        notebook.settle().await?;
        assert_eq!(
            notebook.marked("data-over")?,
            ["memory:draft"],
            "the mark stays on draft over its {part}"
        );
    }

    // Over Base, and dropped there.
    let target = under(
        &document,
        &base.query_selector(".label")?.ok_or("Base's label")?,
    )?;
    assert!(target.is_same_node(Some(&base)));
    drag(&target, "dragenter")?;
    drag(&previous, "dragleave")?;
    assert!(drag(&target, "dragover")?);
    notebook.settle().await?;
    assert_eq!(notebook.marked("data-over")?, ["memory"]);
    assert!(drag(&target, "drop")?, "the drop's default is prevented");
    let dropped = notebook.settle().await?;
    drag(&review, "dragend")?;
    notebook.settle().await?;

    let moves = dropped
        .iter()
        .filter(|edit| matches!(edit, Edit::Move { .. }))
        .count();
    assert_eq!(moves, 1, "one move: {dropped:?}");
    assert!(
        dropped
            .iter()
            .all(|edit| matches!(edit, Edit::Move { .. } | Edit::Set { .. })),
        "nothing made or removed: {dropped:?}"
    );
    assert_eq!(notebook.labels()?, ["Base", "review", "draft"]);
    assert!(
        notebook.row("memory:review")?.is_same_node(Some(&review)),
        "the row is the element it was"
    );
    let focused = document.active_element().ok_or("a focused element")?;
    assert!(
        focused.is_same_node(Some(&edit)),
        "the focus stays in the row"
    );
    assert!(notebook.marked("data-dragging")?.is_empty());
    assert!(notebook.marked("data-over")?.is_empty());
    // start, enter review; enter draft, leave review; enter Base, leave
    // draft; drop; end.
    assert_eq!(notebook.commits - before, 8, "one commit a posting event");
    notebook.root.remove();
    Ok(())
}
