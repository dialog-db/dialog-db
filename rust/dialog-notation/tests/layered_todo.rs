//! The layered todo notebook (`tests/fixtures/layered-todo.clj`), driven
//! through every row of milestone 1's interaction table
//! (`design/notation-integration.md`, "Milestone 1 — top visible layer
//! wins") and milestone 2's row (criterion 2 of
//! `design/notation-handoff/2026-12-19-m2/criteria.md`) on the volatile
//! provider and, natively, on the filesystem one.
//!
//! The notebook is kept by the example's host
//! (`examples/layered_todo/host.rs`), the code the browser page talks
//! to, and the page is a replica of the one the browser holds: it applies
//! the host's ops as the browser's applier does, from the `Begin` of the
//! stream and then only the ops after the last it applied. Each step is
//! taken by firing a control's binding in that page, with what the
//! browser reads off the event (the text typed, the time), and each
//! step's ops are checked to touch only what the step changed: nothing is
//! drawn again.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail, ensure};
use dialog_html::wire::WireOp;
use dialog_html::{Binding, Datum, Fired, HtmlNode, Property, Read, Refused};
use dialog_notation::apply::Writer;
use dialog_repository::Branch;

#[path = "../examples/layered_todo/host.rs"]
mod host;
use host::{Host, HostError, Since};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NOTEBOOK: &str = include_str!("fixtures/layered-todo.clj");

/// A page as the browser holds it: the nodes the host's ops made, and
/// where in the stream it is.
#[derive(Debug, Default)]
struct Page {
    nonce: u64,
    after: usize,
    nodes: BTreeMap<u32, HtmlNode>,
    children: BTreeMap<Option<u32>, Vec<u32>>,
    parents: BTreeMap<u32, Option<u32>>,
    /// What a person typed into a control, by its node, as the page's
    /// live `value` holds it: kept until the page applies a `Set` of
    /// the control, which the applier applies whole after the control's
    /// event was sent (`dialog_html::wire`).
    typed: BTreeMap<u32, String>,
}

impl Page {
    /// Apply `since` as the applier does: from its start where it starts
    /// with `Begin`, after the last op applied otherwise.
    fn take(&mut self, since: &Since) -> Result<()> {
        if since.from != 0 {
            ensure!(
                since.nonce == self.nonce && since.from == self.after,
                "ops of {}@{} given to a page at {}@{}",
                since.nonce,
                since.from,
                self.nonce,
                self.after
            );
        }
        for op in &since.ops {
            self.op(op)?;
        }
        self.nonce = since.nonce;
        self.after = since.from + since.ops.len();
        Ok(())
    }

    fn unplace(&mut self, id: u32) {
        if let Some(parent) = self.parents.remove(&id)
            && let Some(siblings) = self.children.get_mut(&parent)
        {
            siblings.retain(|sibling| *sibling != id);
        }
    }

    fn op(&mut self, op: &WireOp) -> Result<()> {
        match op {
            WireOp::Begin { .. } => *self = Page::default(),
            WireOp::Create { id, node, .. } => {
                ensure!(
                    self.nodes.insert(*id, node.clone()).is_none(),
                    "node {id} made twice"
                );
            }
            WireOp::Set { id, node } => {
                let held = self.nodes.get_mut(id).with_context(|| format!("no {id}"))?;
                *held = node.clone();
                self.typed.remove(id);
            }
            WireOp::Place { id, parent, before } => {
                self.unplace(*id);
                let siblings = self.children.entry(*parent).or_default();
                let at = match before {
                    Some(before) => siblings
                        .iter()
                        .position(|sibling| sibling == before)
                        .with_context(|| format!("{before} is not under {parent:?}"))?,
                    None => siblings.len(),
                };
                siblings.insert(at, *id);
                self.parents.insert(*id, *parent);
            }
            WireOp::Remove { id, dropped } => {
                self.unplace(*id);
                for gone in dropped {
                    self.nodes.remove(gone);
                    self.children.remove(&Some(*gone));
                    self.parents.remove(gone);
                }
            }
        }
        Ok(())
    }

    /// Where the page stands in the stream.
    fn at(&self) -> host::At {
        host::At {
            nonce: self.nonce,
            after: self.after,
            leaving: false,
        }
    }

    /// What the control `id` shows: what was typed into it, or else its
    /// `value`.
    fn value(&self, id: u32) -> Option<&str> {
        self.typed
            .get(&id)
            .map(String::as_str)
            .or_else(|| self.attribute(id, "value"))
    }

    /// Catch up with `host`; the ops applied.
    fn sync(&mut self, host: &Host) -> Result<Vec<WireOp>> {
        let since = host.since(self.nonce, self.after);
        self.take(&since)?;
        Ok(since.ops)
    }

    /// The nodes under `id`, `id` first, in document order.
    fn under(&self, id: Option<u32>) -> Vec<u32> {
        let mut all = Vec::new();
        let mut stack: Vec<u32> = self
            .children
            .get(&id)
            .map(|c| c.iter().rev().copied().collect())
            .unwrap_or_default();
        if let Some(id) = id {
            all.push(id);
        }
        while let Some(next) = stack.pop() {
            all.push(next);
            if let Some(children) = self.children.get(&Some(next)) {
                stack.extend(children.iter().rev());
            }
        }
        all
    }

    fn attribute(&self, id: u32, name: &str) -> Option<&str> {
        match self.nodes.get(&id)? {
            HtmlNode::Element { attributes, .. } => attributes
                .iter()
                .find(|(key, _)| key == name)
                .and_then(|(_, value)| value.as_deref()),
            HtmlNode::Text(_) => None,
        }
    }

    fn has(&self, id: u32, class: &str) -> bool {
        self.attribute(id, "class")
            .is_some_and(|classes| classes.split(' ').any(|c| c == class))
    }

    fn text(&self, id: u32) -> String {
        self.under(Some(id))
            .into_iter()
            .filter_map(|node| match self.nodes.get(&node)? {
                HtmlNode::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Every element of `class` on the page, in document order.
    fn all(&self, class: &str) -> Vec<u32> {
        self.under(None)
            .into_iter()
            .filter(|id| self.has(*id, class))
            .collect()
    }

    /// The first element of `class` under `id`.
    fn find(&self, id: Option<u32>, class: &str) -> Result<u32> {
        self.under(id)
            .into_iter()
            .find(|node| self.has(*node, class))
            .with_context(|| format!("no {class} under {id:?}"))
    }

    /// The row of `class` whose `attribute` is `value`.
    fn row(&self, class: &str, attribute: &str, value: &str) -> Result<u32> {
        self.all(class)
            .into_iter()
            .find(|id| self.attribute(*id, attribute) == Some(value))
            .with_context(|| format!("no {class} with {attribute}={value}"))
    }

    /// The event of `kind` that `id` binds.
    fn bound(&self, id: u32, kind: &str) -> Result<Binding> {
        match self.nodes.get(&id) {
            Some(HtmlNode::Element { events, .. }) => events
                .iter()
                .find(|event| event.kind == kind)
                .cloned()
                .with_context(|| format!("{id} binds no {kind}: {events:?}")),
            other => bail!("{id} is no element: {other:?}"),
        }
    }

    /// The one event `id` binds.
    fn binding(&self, id: u32) -> Result<Binding> {
        match self.nodes.get(&id) {
            Some(HtmlNode::Element { events, .. }) if events.len() == 1 => Ok(events[0].clone()),
            other => bail!("{id} binds no one event: {other:?}"),
        }
    }
}

/// What the browser reads off an event: the text typed into the control,
/// or into the form's control of that name, and when it happened.
#[derive(Debug, Default, Clone)]
struct Typed {
    value: Option<String>,
    controls: Vec<(String, String)>,
    time: Option<f64>,
}

impl Typed {
    fn value(text: &str) -> Self {
        Typed {
            value: Some(text.into()),
            ..Typed::default()
        }
    }

    fn control(name: &str, text: &str, time: f64) -> Self {
        Typed {
            controls: vec![(name.into(), text.into())],
            time: Some(time),
            ..Typed::default()
        }
    }

    fn read(&self, read: &Read) -> Datum {
        let text = |text: Option<&String>| match text {
            Some(text) => Datum::Text(text.clone()),
            None => Datum::Absent,
        };
        match read {
            Read::Target(Property::Value) | Read::Current(Property::Value) => {
                text(self.value.as_ref())
            }
            Read::Control(name) => text(
                self.controls
                    .iter()
                    .find(|(control, _)| control == name)
                    .map(|(_, value)| value),
            ),
            Read::Time => self.time.map_or(Datum::Absent, Datum::Number),
            _ => Datum::Absent,
        }
    }
}

/// What one step's ops did, by kind.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Count {
    begin: usize,
    create: usize,
    set: usize,
    place: usize,
    remove: usize,
}

impl std::fmt::Display for Count {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} Begin, {} Create, {} Set, {} Place, {} Remove",
            self.begin, self.create, self.set, self.place, self.remove
        )
    }
}

fn count(ops: &[WireOp]) -> Count {
    let mut count = Count::default();
    for op in ops {
        match op {
            WireOp::Begin { .. } => count.begin += 1,
            WireOp::Create { .. } => count.create += 1,
            WireOp::Set { .. } => count.set += 1,
            WireOp::Place { .. } => count.place += 1,
            WireOp::Remove { .. } => count.remove += 1,
        }
    }
    count
}

/// The node each op is about.
fn touched(ops: &[WireOp]) -> BTreeSet<u32> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Begin { .. } => None,
            WireOp::Create { id, .. }
            | WireOp::Set { id, .. }
            | WireOp::Place { id, .. }
            | WireOp::Remove { id, .. } => Some(*id),
        })
        .collect()
}

/// One todo as the page shows it.
#[derive(Debug, Clone, PartialEq)]
struct Todo {
    item: String,
    title: String,
    source: String,
    done: bool,
}

/// One layer as the sidebar shows it.
#[derive(Debug, Clone, PartialEq)]
struct Layer {
    layer: String,
    label: String,
    visible: bool,
    editing: bool,
}

/// The notebook, its page, and the log of what each step sent.
struct Session<'a, E> {
    host: Host,
    page: Page,
    env: &'a E,
    /// Each step and what its ops did.
    log: Vec<(String, Count)>,
}

impl<'a, E: Writer> Session<'a, E> {
    async fn open(branch: Branch, install: bool, env: &'a E) -> Result<Self> {
        let host = Host::open(branch, NOTEBOOK, install, env).await?;
        let mut page = Page::default();
        let ops = page.sync(&host)?;
        ensure!(
            matches!(ops.first(), Some(WireOp::Begin { .. })),
            "a new page is sent the stream from its Begin"
        );
        Ok(Session {
            host,
            page,
            env,
            log: Vec::new(),
        })
    }

    /// Fire the event `id` binds, read as `typed`; the ops it sent the
    /// page, after checking the page is sent them since what it applied,
    /// with no `Begin`.
    async fn fire(&mut self, step: &str, id: u32, typed: &Typed) -> Result<Vec<WireOp>> {
        let binding = self.page.binding(id)?;
        self.fire_bound(step, id, binding, typed).await
    }

    /// Fire `binding` of the element `id`, read as `typed`: what
    /// [`fire`](Self::fire) does for an element of one event.
    async fn fire_bound(
        &mut self,
        step: &str,
        id: u32,
        binding: Binding,
        typed: &Typed,
    ) -> Result<Vec<WireOp>> {
        ensure!(binding.posts, "{step}: the page sends {binding:?} back");
        let fired = Fired {
            binding: binding.binding,
            data: binding.reads.iter().map(|read| typed.read(read)).collect(),
            command: binding.command.clone(),
        };
        if let Some(value) = &typed.value {
            self.page.typed.insert(id, value.clone());
        }
        let sent = self
            .host
            .fire(self.page.at(), &fired, self.env)
            .await
            .with_context(|| step.to_string())?;
        let ops = self.page.sync(&self.host)?;
        ensure!(ops == sent, "{step}: the page is sent what the step made");
        ensure!(count(&ops).begin == 0, "{step}: nothing drawn again");
        self.log.push((step.to_string(), count(&ops)));
        Ok(ops)
    }

    /// Fire the control of `class` in the sidebar row of `layer`.
    async fn on_layer(&mut self, layer: &str, class: &str) -> Result<Vec<WireOp>> {
        let row = self.page.row("layer", "data-layer", layer)?;
        let control = self.page.find(Some(row), class)?;
        self.fire(&format!("{class} {layer}"), control, &Typed::default())
            .await
    }

    /// Fire the event of `kind` the sidebar row of `layer` binds, as a
    /// drag does.
    async fn drag(&mut self, layer: &str, kind: &str) -> Result<Vec<WireOp>> {
        let row = self.page.row("layer", "data-layer", layer)?;
        let binding = self.page.bound(row, kind)?;
        self.fire_bound(&format!("{kind} {layer}"), row, binding, &Typed::default())
            .await
    }

    /// The layers the sidebar marks as dragged, and as under the pointer.
    fn dragging(&self) -> (Vec<String>, Vec<String>) {
        let marked = |attribute: &str| {
            self.page
                .all("layer")
                .into_iter()
                .filter(|row| self.page.attribute(*row, attribute) == Some("true"))
                .filter_map(|row| self.page.attribute(row, "data-layer").map(String::from))
                .collect()
        };
        (marked("data-dragging"), marked("data-over"))
    }

    /// The revision of the primary and of every durable layer the stack
    /// holds, by layer: what a write to any of them moves.
    fn durable(&self) -> Vec<(String, Option<String>)> {
        let stack = self.host.stack();
        let mut held = vec![(
            "primary".to_string(),
            self.host.branch().revision().map(|r| format!("{r:?}")),
        )];
        for layer in stack.layers() {
            if let Some(dialog_repository::Layer::Durable(durable)) = stack.layer(&layer) {
                held.push((
                    layer.to_string(),
                    durable.revision().map(|r| format!("{r:?}")),
                ));
            }
        }
        held
    }

    /// What `session:` holds of a drag: the layer dragged and the one
    /// under the pointer.
    async fn drag_state(&mut self) -> Result<Vec<String>> {
        let mut held = self
            .rows("(select (cfg:sidebar :sidebar/dragging ?layer :in :session))")
            .await?;
        held.extend(
            self.rows("(select (cfg:sidebar :sidebar/over ?layer :in :session))")
                .await?,
        );
        Ok(held)
    }

    /// Fire the control of `class` in the row of the todo `item`.
    async fn on_todo(&mut self, item: &str, class: &str, typed: &Typed) -> Result<Vec<WireOp>> {
        let row = self.page.row("todo", "data-item", item)?;
        let control = self.page.find(Some(row), class)?;
        self.fire(&format!("{class} {item}"), control, typed).await
    }

    /// Add a todo through the add form, typed `title` at `time`; the new
    /// todo's entity.
    /// What the add form fires with `title` typed at `time`, unsent.
    fn add_fired(&self, title: &str, time: f64) -> Result<Fired> {
        let binding = self.page.binding(self.page.find(None, "add")?)?;
        Ok(Fired {
            binding: binding.binding,
            data: binding
                .reads
                .iter()
                .map(|read| Typed::control("title", title, time).read(read))
                .collect(),
            command: None,
        })
    }

    async fn add(&mut self, title: &str, time: f64) -> Result<String> {
        let before: BTreeSet<String> = self.todos()?.into_iter().map(|t| t.item).collect();
        let form = self.page.find(None, "add")?;
        let ops = self
            .fire(
                &format!("add {title}"),
                form,
                &Typed::control("title", title, time),
            )
            .await?;
        let added: Vec<Todo> = self
            .todos()?
            .into_iter()
            .filter(|t| !before.contains(&t.item))
            .collect();
        let [todo] = added.as_slice() else {
            bail!("adding {title} added {added:?}");
        };
        ensure!(todo.title == title, "{todo:?}");
        // Creates for one row: every node made is in the new row.
        let row = self.page.row("todo", "data-item", &todo.item)?;
        let rows: BTreeSet<u32> = self.page.under(Some(row)).into_iter().collect();
        for op in &ops {
            if let WireOp::Create { id, .. } = op {
                ensure!(rows.contains(id), "adding {title} made {id} out of its row");
            }
        }
        Ok(todo.item.clone())
    }

    /// The todos the page shows, in the order shown.
    fn todo_order(&self) -> Result<Vec<String>> {
        self.page
            .all("todo")
            .into_iter()
            .map(|row| {
                Ok(self
                    .page
                    .attribute(row, "data-item")
                    .context("data-item")?
                    .to_string())
            })
            .collect()
    }

    /// Drag the todo `item` onto the todo `onto`, through the events a
    /// browser fires: the drag's start on its row, the drop on the other.
    async fn drop_todo(&mut self, item: &str, onto: &str) -> Result<Vec<WireOp>> {
        let row = self.page.row("todo", "data-item", item)?;
        let start = self.page.bound(row, "dragstart")?;
        self.fire_bound(&format!("dragstart {item}"), row, start, &Typed::default())
            .await?;
        let row = self.page.row("todo", "data-item", onto)?;
        let drop = self.page.bound(row, "drop")?;
        self.fire_bound(&format!("drop {onto}"), row, drop, &Typed::default())
            .await
    }

    /// The position each todo holds, by todo: read from the data, not the
    /// page. A todo's position is one value a todo.
    async fn places(&mut self) -> Result<Vec<String>> {
        let mut held = self.rows("(select (?todo :todo/position ?at))").await?;
        held.sort();
        Ok(held)
    }

    /// Type `title` into the title of `item`.
    async fn rename(&mut self, item: &str, title: &str) -> Result<Vec<WireOp>> {
        self.on_todo(item, "title", &Typed::value(title)).await
    }

    /// Create the layer `name` through the sidebar's form.
    async fn create(&mut self, name: &str, time: f64) -> Result<Vec<WireOp>> {
        let form = self.page.find(None, "create-layer")?;
        self.fire(
            &format!("create {name}"),
            form,
            &Typed::control("name", name, time),
        )
        .await
    }

    /// The todos the page shows, by their entity.
    fn todos(&self) -> Result<Vec<Todo>> {
        let page = &self.page;
        let mut shown: Vec<Todo> = page
            .all("todo")
            .into_iter()
            .map(|row| {
                Ok(Todo {
                    item: page
                        .attribute(row, "data-item")
                        .context("data-item")?
                        .into(),
                    title: page
                        .value(page.find(Some(row), "title")?)
                        .unwrap_or_default()
                        .into(),
                    source: page.text(page.find(Some(row), "source")?),
                    done: page.attribute(row, "data-done") == Some("true"),
                })
            })
            .collect::<Result<_>>()?;
        shown.sort_by(|a, b| a.item.cmp(&b.item));
        Ok(shown)
    }

    /// The titles shown, each with the label of its layer, by entity.
    fn titles(&self) -> Result<Vec<(String, String)>> {
        Ok(self
            .todos()?
            .into_iter()
            .map(|todo| (todo.title, todo.source))
            .collect())
    }

    /// The layers the sidebar shows, in the order shown.
    fn layers(&self) -> Result<Vec<Layer>> {
        let page = &self.page;
        page.all("layer")
            .into_iter()
            .map(|row| {
                Ok(Layer {
                    layer: page
                        .attribute(row, "data-layer")
                        .context("data-layer")?
                        .into(),
                    label: page.text(page.find(Some(row), "label")?),
                    visible: page.attribute(row, "data-visible") == Some("true"),
                    editing: page.attribute(row, "data-editing") == Some("true"),
                })
            })
            .collect()
    }

    fn labels(&self) -> Result<Vec<String>> {
        Ok(self.layers()?.into_iter().map(|l| l.label).collect())
    }

    /// The nodes of the todo `item`'s row.
    fn todo_nodes(&self, item: &str) -> Result<BTreeSet<u32>> {
        let row = self.page.row("todo", "data-item", item)?;
        Ok(self.page.under(Some(row)).into_iter().collect())
    }

    /// The nodes of the sidebar row of `layer`.
    fn layer_nodes(&self, layer: &str) -> Result<BTreeSet<u32>> {
        let row = self.page.row("layer", "data-layer", layer)?;
        Ok(self.page.under(Some(row)).into_iter().collect())
    }

    async fn rows(&mut self, text: &str) -> Result<Vec<String>> {
        self.host.rows(text, self.env).await
    }

    /// The layers the sidebar holds, each with the position it holds, in
    /// the order of their positions: read from the data, not the page.
    /// A layer's position is one value a layer, so each stands once.
    async fn ranks(&mut self) -> Result<Vec<(String, String)>> {
        let held = self.rows("(select (?layer :layer/position ?at))").await?;
        let mut ranked = Vec::new();
        for row in held {
            // `(memory:review :layer/position "N1")`
            let (layer, at) = row
                .strip_prefix('(')
                .and_then(|row| row.strip_suffix("\")"))
                .and_then(|row| row.split_once(" :layer/position \""))
                .with_context(|| format!("a layer and its position in {row}"))?;
            ranked.push((at.to_string(), layer.to_string()));
        }
        ranked.sort();
        Ok(ranked)
    }

    /// The rank each layer is elected, `:layer/rank`, the position it
    /// holds: what the sidebar and title precedence order by.
    async fn rank(&mut self) -> Result<Vec<String>> {
        let mut held = self.rows("(select (?layer :layer/rank {:at ?at}))").await?;
        held.sort();
        Ok(held)
    }

    /// The layers in the order of their positions.
    async fn ranked(&mut self) -> Result<Vec<String>> {
        Ok(self.ranks().await?.into_iter().map(|(_, l)| l).collect())
    }

    /// The title of `item` one layer holds, read from that layer alone.
    async fn title_in(&mut self, layer: &str, item: &str) -> Result<Vec<String>> {
        self.rows(&format!(
            "(select ({layer} claim-one {{:the :app.todo/title :of {item} :is ?title}}))"
        ))
        .await
    }

    /// `item`'s title in Base, draft and review, each read alone.
    async fn titles_in_each(&mut self, item: &str) -> Result<Vec<Vec<String>>> {
        let mut read = Vec::new();
        for layer in [":memory", "memory:draft", "memory:review"] {
            read.push(self.title_in(layer, item).await?);
        }
        Ok(read)
    }

    /// What `session:` holds: which layers are hidden, and where edits go.
    async fn session(&mut self) -> Result<Vec<String>> {
        let mut held = self
            .rows("(select (?layer :layer/hidden ?hidden :in :session))")
            .await?;
        held.extend(
            self.rows("(select (cfg:sidebar :sidebar/destination ?layer :in :session))")
                .await?,
        );
        Ok(held)
    }
}

/// A single-layer read of `item`'s title, as the select answers it.
fn titled(item: &str, title: &str) -> Vec<String> {
    vec![format!(r#"(app.todo {{:of {item} :title "{title}"}})"#)]
}

fn pair(title: &str, source: &str) -> (String, String) {
    (title.to_string(), source.to_string())
}

/// Every op of `ops` is about a node of `nodes`.
fn within(ops: &[WireOp], nodes: &BTreeSet<u32>, step: &str) -> Result<()> {
    let out: Vec<u32> = touched(ops).difference(nodes).copied().collect();
    ensure!(
        out.is_empty(),
        "{step} touched {out:?} out of {nodes:?}: {ops:?}"
    );
    Ok(())
}

/// The ids a run of the table minted, to read layers by after: by the
/// filesystem test alone, which is native.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
struct Table {
    milk: String,
    bread: String,
}

/// Rows 1 to 5 of the table, reordering and milestone 2's row, on the
/// session's branch, each step's ops checked to touch what it changed
/// and nothing else.
async fn interaction_table<E: Writer>(at: &mut Session<'_, E>) -> Result<Table> {
    ensure!(at.todos()?.is_empty(), "the notebook starts empty");
    assert_eq!(
        at.layers()?,
        [Layer {
            layer: "memory".into(),
            label: "Base".into(),
            visible: true,
            editing: true,
        }],
        "Base alone, shown, edits going to it"
    );

    // Row 1. Base holds T = "Milk", open: its status ticked and unticked
    // in Base. Create draft above Base and select it.
    let t = at.add("Milk", 1.0).await?;
    let row = at.todo_nodes(&t)?;
    let ops = at.on_todo(&t, "done", &Typed::default()).await?;
    within(&ops, &row, "checking T")?;
    let counted = count(&ops);
    ensure!(
        counted.create == 0 && counted.remove == 0 && counted.set > 0,
        "checking T sets its row's nodes: {counted}"
    );
    assert!(at.todos()?[0].done);
    at.on_todo(&t, "done", &Typed::default()).await?;
    assert_eq!(
        at.rows(&format!(
            "(select (:memory claim-one {{:the :app.todo/done :of {t} :is ?done}}))"
        ))
        .await?,
        [format!("(app.todo {{:of {t} :done false}})")],
        "Base holds T open"
    );
    at.create("draft", 2.0).await?;
    let before = at.todos()?;
    at.on_layer("memory:draft", "edit").await?;
    assert_eq!(at.todos()?, before, "selecting changes nothing shown");
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.editing))
            .collect::<Vec<_>>(),
        [("Base", false), ("draft", true)],
        "the sidebar shows both, draft above Base and selected"
    );
    assert!(
        at.title_in("memory:draft", &t).await?.is_empty(),
        "draft alone has no title for T"
    );

    // Row 2. Rename T to "Oat milk" and add U = "Bread".
    let row = at.todo_nodes(&t)?;
    let ops = at.rename(&t, "Oat milk").await?;
    within(&ops, &row, "renaming T")?;
    let counted = count(&ops);
    ensure!(
        counted
            == Count {
                set: counted.set,
                ..Count::default()
            }
            && counted.set > 0,
        "renaming sets and does nothing else: {counted}"
    );
    let u = at.add("Bread", 3.0).await?;
    let mut expected = vec![
        Todo {
            item: t.clone(),
            title: "Oat milk".into(),
            source: "draft".into(),
            done: false,
        },
        Todo {
            item: u.clone(),
            title: "Bread".into(),
            source: "draft".into(),
            done: false,
        },
    ];
    expected.sort_by(|a, b| a.item.cmp(&b.item));
    assert_eq!(
        at.todos()?,
        expected,
        "T once, draft's title beside Base's status; U appears"
    );
    assert_eq!(
        at.title_in(":memory", &t).await?,
        titled(&t, "Milk"),
        "Base still holds Milk"
    );
    assert!(
        at.title_in(":memory", &u).await?.is_empty(),
        "Base has no U"
    );
    let by = |pairs: [(&String, (String, String)); 2]| {
        let mut pairs = pairs.to_vec();
        pairs.sort_by(|a, b| a.0.cmp(b.0));
        pairs.into_iter().map(|(_, p)| p).collect::<Vec<_>>()
    };

    // Row 3. Create review above draft, select it and rename T to "Tea".
    at.create("review", 4.0).await?;
    at.on_layer("memory:review", "edit").await?;
    at.rename(&t, "Tea").await?;
    assert_eq!(
        at.titles()?,
        by([(&t, pair("Tea", "review")), (&u, pair("Bread", "draft"))]),
        "Tea from review; U still from draft"
    );

    // Row 4. Hide review, then draft, then show review while draft stays
    // hidden; then show draft again. Hiding touches the layer's sidebar
    // row and the rows of the todos it decides, nothing else.
    let mut decided = at.layer_nodes("memory:review")?;
    decided.extend(at.todo_nodes(&t)?);
    let ops = at.on_layer("memory:review", "visible").await?;
    within(&ops, &decided, "hiding review")?;
    assert_eq!(
        at.titles()?,
        by([
            (&t, pair("Oat milk", "draft")),
            (&u, pair("Bread", "draft"))
        ])
    );
    let mut decided = at.layer_nodes("memory:draft")?;
    decided.extend(at.todo_nodes(&t)?);
    decided.extend(at.todo_nodes(&u)?);
    let ops = at.on_layer("memory:draft", "visible").await?;
    within(&ops, &decided, "hiding draft")?;
    ensure!(count(&ops).remove == 1, "U's row goes: {}", count(&ops));
    assert_eq!(at.titles()?, [pair("Milk", "Base")], "U goes with draft");
    at.on_layer("memory:review", "visible").await?;
    assert_eq!(at.titles()?, [pair("Tea", "review")]);
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.visible))
            .collect::<Vec<_>>(),
        [("Base", true), ("draft", false), ("review", true)],
        "a hidden layer stays in the sidebar"
    );
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(
        at.titles()?,
        by([(&t, pair("Tea", "review")), (&u, pair("Bread", "draft"))]),
        "showing draft restores U and leaves Tea on top"
    );

    // Row 5. All three shown, select Base and rename T to "Coffee".
    let before = at.titles()?;
    at.on_layer("memory", "edit").await?;
    assert_eq!(at.titles()?, before, "selection alone changes no title");
    let title = at
        .page
        .find(Some(at.page.row("todo", "data-item", &t)?), "title")?;
    let ops = at.rename(&t, "Coffee").await?;
    ensure!(
        matches!(ops.as_slice(), [WireOp::Set { id, .. }] if *id == title),
        "a title under review's changes nothing shown: the title's input alone is set back \
         to what the data says: {ops:?}"
    );
    assert_eq!(
        at.page.value(title),
        Some("Tea"),
        "the input shows the elected title, not what was typed"
    );
    assert_eq!(
        at.titles_in_each(&t).await?,
        [
            titled(&t, "Coffee"),
            titled(&t, "Oat milk"),
            titled(&t, "Tea")
        ],
        "the rename wrote Base and nothing else"
    );
    assert_eq!(at.titles()?, before, "the composed title stays Tea");
    at.on_layer("memory:review", "visible").await?;
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(at.titles()?, [pair("Coffee", "Base")]);
    at.on_layer("memory:review", "visible").await?;
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(at.titles()?, before);

    // Reordering: review moved below draft takes a position between
    // Base's and draft's in the sidebar's positional relation, and
    // draft's title wins T; moved up again, review's does. A layer's row
    // is told apart by the layer it reads and stands at its entry's
    // position, so a new position moves a row, which stays the row it
    // was: a row is placed again, its position is set, and T's row is
    // set to the title elected now. Nothing is made or removed, and
    // nothing else is touched.
    let review = at.layer_nodes("memory:review")?;
    let draft = at.layer_nodes("memory:draft")?;
    let mut moved = review.clone();
    moved.extend(draft.iter().copied());
    moved.extend(at.todo_nodes(&t)?);
    let ops = at.on_layer("memory:review", "lower").await?;
    within(&ops, &moved, "lowering review")?;
    let counted = count(&ops);
    ensure!(
        counted
            == Count {
                set: counted.set,
                place: counted.place,
                ..Count::default()
            }
            && counted.set > 0
            && counted.place > 0,
        "lowering moves a row and sets the two: {counted}"
    );
    assert_eq!(at.labels()?, ["Base", "review", "draft"]);
    assert_eq!(
        (
            at.layer_nodes("memory:review")?,
            at.layer_nodes("memory:draft")?
        ),
        (review.clone(), draft.clone()),
        "each layer keeps its row's nodes through the move"
    );
    assert_eq!(
        at.ranked().await?,
        [":memory", "memory:review", "memory:draft"],
        "review stands below draft, each layer at one position"
    );
    assert_eq!(
        at.titles()?,
        by([
            (&t, pair("Oat milk", "draft")),
            (&u, pair("Bread", "draft"))
        ])
    );
    let ops = at.on_layer("memory:review", "raise").await?;
    within(&ops, &moved, "raising review")?;
    let counted = count(&ops);
    ensure!(
        counted
            == Count {
                set: counted.set,
                place: counted.place,
                ..Count::default()
            }
            && counted.set > 0
            && counted.place > 0,
        "raising moves a row and sets the two: {counted}"
    );
    assert_eq!(
        (
            at.layer_nodes("memory:review")?,
            at.layer_nodes("memory:draft")?
        ),
        (review, draft),
        "each layer keeps its row's nodes through the move back"
    );
    assert_eq!(
        at.titles()?,
        by([(&t, pair("Tea", "review")), (&u, pair("Bread", "draft"))])
    );
    // The top layer raised, and the bottom one lowered, stay put.
    let ops = at.on_layer("memory:review", "raise").await?;
    ensure!(ops.is_empty(), "raising the top layer sends nothing");
    let ops = at.on_layer("memory", "lower").await?;
    ensure!(ops.is_empty(), "lowering the bottom layer sends nothing");
    assert_eq!(at.labels()?, ["Base", "draft", "review"]);

    // Completion is elected apart from the title: ticked in review, T is
    // done while review is shown, and its title and status both fall to
    // the layers below when review is hidden.
    at.on_layer("memory:review", "edit").await?;
    at.on_todo(&t, "done", &Typed::default()).await?;
    let shown = at.todos()?;
    let shown_t = shown.iter().find(|todo| todo.item == t).context("T")?;
    assert_eq!((shown_t.title.as_str(), shown_t.done), ("Tea", true));
    at.on_layer("memory:review", "visible").await?;
    let shown = at.todos()?;
    let shown_t = shown.iter().find(|todo| todo.item == t).context("T")?;
    assert_eq!((shown_t.title.as_str(), shown_t.done), ("Oat milk", false));
    at.on_layer("memory:review", "visible").await?;

    // Milestone 2's row (its criterion 2). Draft, a layer below review that
    // holds a title of T, is given a newer one, "Kale", while review is
    // shown: the list keeps review's "Tea". Then, with draft hidden, T is
    // renamed in review to "Juice", and draft is
    // shown again. The list shows the top shown layer's "Juice", and
    // draft still holds "Kale": a lower layer's value does not take the
    // top, whether written after the top's ("Kale" over "Tea") or before
    // it ("Kale" under "Juice"). The criterion hides Base; T is listed
    // in Base alone (the list lives in the layer edits go to), so hiding
    // Base takes T off the page, and draft stands in as the lower layer.
    at.on_layer("memory:draft", "edit").await?;
    at.rename(&t, "Kale").await?;
    assert_eq!(
        at.titles()?,
        by([(&t, pair("Tea", "review")), (&u, pair("Bread", "draft"))]),
        "draft's newer title stays under review's"
    );
    at.on_layer("memory:review", "edit").await?;
    at.on_layer("memory:draft", "visible").await?;
    at.rename(&t, "Juice").await?;
    assert_eq!(
        at.titles()?,
        [pair("Juice", "review")],
        "Juice from review while draft is hidden"
    );
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(
        at.titles()?,
        by([(&t, pair("Juice", "review")), (&u, pair("Bread", "draft"))]),
        "draft shown again under review: the top shown layer's title"
    );
    assert_eq!(
        at.titles_in_each(&t).await?,
        [
            titled(&t, "Coffee"),
            titled(&t, "Kale"),
            titled(&t, "Juice")
        ],
        "each rename wrote the layer edits went to alone"
    );
    Ok(Table { milk: t, bread: u })
}

/// Each step of the table and what its ops did, printed for the record.
fn report<E>(at: &Session<'_, E>) {
    for (step, counted) in &at.log {
        println!("{step}: {counted}");
    }
}

#[dialog_common::test]
async fn it_runs_the_interaction_table_on_a_volatile_stack() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    interaction_table(&mut at).await?;
    report(&at);
    Ok(())
}

/// A second display's view of the todos beside the page's, and its
/// select: what a `view/tui` would expand to, a concept whose value is
/// the markup of its display under `:tui`.
const SECOND_DISPLAY: &str = r#"
(concept :tui/list :the demo.tui/list :as {:tui any})
(rule (deduce (cfg:sidebar :tui/list {:tui [:list ... (list [:line ?title] :by ?at)]}))
  (cfg:sidebar :todo/item* ?todo)
  (?todo :todo/position ?at)
  (?todo :todo/visible-title {:layer ?layer :title ?title}))
(select (?screen :tui/list {:tui ?tui}))"#;

/// The host draws the select of its own display's view, the one whose
/// value holds `{:html …}`, and leaves a second display's select to
/// that display's host, written before or after its own (C19 F). Two
/// selects of its own display are still refused, `HostError::Views`.
#[dialog_common::test]
async fn it_draws_its_displays_view_and_leaves_another_displays() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    for (name, document) in [
        ("after", format!("{NOTEBOOK}\n{SECOND_DISPLAY}")),
        ("before", format!("{SECOND_DISPLAY}\n{NOTEBOOK}")),
    ] {
        let branch = repo.branch(name).open().perform(&env).await?;
        let host = Host::open(branch, &document, true, &env).await?;
        let mut page = Page::default();
        let ops = page.sync(&host)?;
        ensure!(
            matches!(ops.first(), Some(WireOp::Begin { .. })),
            "{name}: the page is sent its stream from its Begin"
        );
        ensure!(
            page.all("notebook").len() == 1 && page.all("todos").len() == 1,
            "{name}: the page drawn is the html view's"
        );
    }
    let branch = repo.branch("two").open().perform(&env).await?;
    let two = format!("{NOTEBOOK}\n(select (?list :todo/list {{:html ?html}}))");
    let refused = Host::open(branch, &two, true, &env).await.err();
    ensure!(
        matches!(
            refused
                .as_ref()
                .and_then(|error| error.downcast_ref::<HostError>()),
            Some(HostError::Views(2))
        ),
        "two selects of the page's display: {refused:?}"
    );
    Ok(())
}

/// The environment of a replica of the tests, which pulls.
type Replica =
    dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

/// `at`'s branch pulls `from`'s, and its page is sent what changed.
async fn pull(at: &mut Session<'_, Replica>, from: &Session<'_, Replica>) -> Result<()> {
    let branch = at.host.branch();
    branch
        .set_upstream(from.host.branch())
        .perform(at.env)
        .await?;
    branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(at.env)
        .await?;
    branch.refresh(at.env).await?;
    at.host.step(at.env).await?;
    at.page.sync(&at.host)?;
    Ok(())
}

/// Two sessions of the notebook, each on its own branch of one
/// repository, `here` and `there`, as two replicas are.
async fn replicas<'a>(
    repo: &dialog_repository::Repository,
    env: &'a Replica,
) -> Result<(Session<'a, Replica>, Session<'a, Replica>)> {
    let here = repo.branch("here").open().perform(env).await?;
    let there = repo.branch("there").open().perform(env).await?;
    Ok((
        Session::open(here, true, env).await?,
        Session::open(there, true, env).await?,
    ))
}

/// `here` and `there` sync, `there` pulling first where `there_first`
/// says, and converge: one order shown on both, one set of positions and
/// one elected rank, and the same again on each branch of `repo` opened
/// anew, cold. The order shown.
async fn converged(
    repo: &dialog_repository::Repository,
    env: &Replica,
    here: &mut Session<'_, Replica>,
    there: &mut Session<'_, Replica>,
    there_first: bool,
) -> Result<Vec<(String, String)>> {
    match there_first {
        true => {
            pull(there, here).await?;
            pull(here, there).await?;
        }
        false => {
            pull(here, there).await?;
            pull(there, here).await?;
        }
    }
    let order = shown(here)?;
    assert_eq!(shown(there)?, order, "one order on both");
    let ranks = here.ranks().await?;
    assert_eq!(there.ranks().await?, ranks, "one set of positions on both");
    let rank = here.rank().await?;
    assert_eq!(there.rank().await?, rank, "one rank elected on both");
    for name in ["here", "there"] {
        let branch = repo.branch(name).open().perform(env).await?;
        let mut reopened = Session::open(branch, false, env).await?;
        assert_eq!(shown(&reopened)?, order, "{name} opened again");
        assert_eq!(reopened.ranks().await?, ranks, "{name} opened again");
        assert_eq!(reopened.rank().await?, rank, "{name} opened again");
    }
    Ok(order)
}

/// The labels a session shows, each with the layer of its row: what the
/// sidebar shows, in the order shown.
fn shown_of<E: Writer>(at: &Session<'_, E>) -> Result<Vec<(String, String)>> {
    shown(at)
}

/// The labels a session shows, each with the layer of its row: what the
/// sidebar shows, in the order shown.
fn shown<E: Writer>(at: &Session<'_, E>) -> Result<Vec<(String, String)>> {
    Ok(at
        .layers()?
        .into_iter()
        .map(|layer| (layer.layer, layer.label))
        .collect())
}

/// Two replicas create a layer each at once, draft here and review there,
/// and sync, the one that pulls first chosen by `there_first`. Both
/// layers appear on both, once each, in one order, which a cold reopen of
/// either branch shows again; the order shown.
async fn created_at_once(there_first: bool) -> Result<Vec<(String, String)>> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let (mut here, mut there) = replicas(&repo, &env).await?;
    here.create("draft", 1.0).await?;
    there.create("review", 2.0).await?;
    match there_first {
        true => {
            pull(&mut there, &here).await?;
            pull(&mut here, &there).await?;
        }
        false => {
            pull(&mut here, &there).await?;
            pull(&mut there, &here).await?;
        }
    }
    let order = shown(&here)?;
    let mut labels: Vec<&str> = order.iter().map(|(_, label)| label.as_str()).collect();
    labels.sort();
    assert_eq!(
        labels,
        ["Base", "draft", "review"],
        "both layers, once each"
    );
    assert_eq!(shown(&there)?, order, "one order on both");
    assert_eq!(here.ranks().await?, there.ranks().await?);
    for name in ["here", "there"] {
        let branch = repo.branch(name).open().perform(&env).await?;
        let reopened = Session::open(branch, false, &env).await?;
        assert_eq!(shown(&reopened)?, order, "{name} opened again");
    }
    Ok(order)
}

/// Layers two replicas create at once both appear on both, in one order
/// whichever pulls first, and again once each branch is opened anew.
#[dialog_common::test]
async fn it_shows_layers_two_replicas_create_at_once_in_one_order() -> Result<()> {
    let here_first = created_at_once(false).await?;
    let there_first = created_at_once(true).await?;
    assert_eq!(
        here_first, there_first,
        "the order is the delivery's in neither"
    );
    Ok(())
}

/// Two replicas that reorder the sidebar at once, each moving another
/// layer, delivered in the order `there_first` says, converge once they
/// sync ([`converged`]): each layer at one position. The order shown.
async fn reordered_at_once(there_first: bool) -> Result<Vec<(String, String)>> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let (mut here, mut there) = replicas(&repo, &env).await?;
    here.create("draft", 1.0).await?;
    here.create("review", 2.0).await?;
    pull(&mut there, &here).await?;
    assert_eq!(there.labels()?, ["Base", "draft", "review"]);
    here.on_layer("memory:review", "lower").await?;
    there.on_layer("memory:draft", "lower").await?;
    assert_eq!(here.labels()?, ["Base", "review", "draft"]);
    assert_eq!(there.labels()?, ["draft", "Base", "review"]);
    let order = converged(&repo, &env, &mut here, &mut there, there_first).await?;
    assert_eq!(here.labels()?, ["draft", "Base", "review"]);
    let ranks = here.ranks().await?;
    assert_eq!(ranks.len(), 3, "each layer at one position: {ranks:?}");
    Ok(order)
}

#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[path = "support/s3.rs"]
mod s3;

/// `at` pushes its branch to the repository on the S3 server.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
async fn pushed(at: &Session<'_, Replica>) -> Result<()> {
    at.host.branch().push().perform(at.env).await?;
    Ok(())
}

/// `at` pulls the repository on the S3 server, and its page is sent what
/// changed.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
async fn fetched(at: &mut Session<'_, Replica>) -> Result<()> {
    let branch = at.host.branch();
    branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(at.env)
        .await?;
    branch.refresh(at.env).await?;
    at.host.step(at.env).await?;
    at.page.sync(&at.host)?;
    Ok(())
}

/// [`reordered_at_once`] between two peers, each with a repository and a
/// store of its own, syncing through an S3 server rather than as two
/// branches of one repository, delivered in the order `there_first` says:
/// one order shown on both, one set of positions and one rank, and the
/// same again on each peer's notebook opened anew. The order shown.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
async fn reordered_by_two_peers(
    s3: &dialog_remote_s3::helpers::S3Address,
    there_first: bool,
) -> Result<Vec<(String, String)>> {
    let (writer, mine, subject) = s3::joined(s3, None).await?;
    let (reader, theirs, _) = s3::joined(s3, Some(subject)).await?;
    let mut here = Session::open(mine.clone(), true, &writer).await?;
    let mut there = Session::open(theirs.clone(), true, &reader).await?;
    here.create("draft", 1.0).await?;
    here.create("review", 2.0).await?;
    pushed(&here).await?;
    fetched(&mut there).await?;
    assert_eq!(there.labels()?, ["Base", "draft", "review"]);
    here.on_layer("memory:review", "lower").await?;
    there.on_layer("memory:draft", "lower").await?;
    let (first, second) = match there_first {
        true => (&mut there, &mut here),
        false => (&mut here, &mut there),
    };
    pushed(first).await?;
    fetched(second).await?;
    pushed(second).await?;
    fetched(first).await?;
    let order = shown(&here)?;
    assert_eq!(shown(&there)?, order, "one order on both");
    assert_eq!(here.labels()?, ["draft", "Base", "review"]);
    let ranks = here.ranks().await?;
    assert_eq!(ranks.len(), 3, "each layer at one position: {ranks:?}");
    assert_eq!(there.ranks().await?, ranks, "one set of positions on both");
    let rank = here.rank().await?;
    assert_eq!(there.rank().await?, rank, "one rank elected on both");
    for (name, branch, env) in [("here", &mine, &writer), ("there", &theirs, &reader)] {
        let mut reopened = Session::open(branch.clone(), false, env).await?;
        assert_eq!(shown(&reopened)?, order, "{name} opened again");
        assert_eq!(reopened.ranks().await?, ranks, "{name} opened again");
        assert_eq!(reopened.rank().await?, rank, "{name} opened again");
    }
    Ok(order)
}

/// [`reordered_by_two_peers`] in both delivery orders, which show one
/// order, the one two branches of one repository show.
///
/// Native and behind `integration-tests` only: the S3 server is
/// provisioned natively, and this crate declares no
/// `web-integration-tests`, so no web run covers two peers.
/// `it_converges_when_two_replicas_reorder_at_once` covers the same
/// reorder on the web, between two branches of one repository.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[dialog_common::test]
async fn it_converges_when_two_peers_reorder_at_once(
    s3: dialog_remote_s3::helpers::S3Address,
) -> Result<()> {
    let here_first = reordered_by_two_peers(&s3, false).await?;
    assert_eq!(
        reordered_by_two_peers(&s3, true).await?,
        here_first,
        "the order is the delivery's in neither"
    );
    assert_eq!(here_first, reordered_at_once(false).await?);
    Ok(())
}

/// [`reordered_at_once`] in both delivery orders, which show one order.
#[dialog_common::test]
async fn it_converges_when_two_replicas_reorder_at_once() -> Result<()> {
    assert_eq!(
        reordered_at_once(false).await?,
        reordered_at_once(true).await?,
        "the order is the delivery's in neither"
    );
    Ok(())
}

/// The layer `layer` stands at in what `at` holds: the one position it
/// holds, read from the data.
async fn place_of<E: Writer>(at: &mut Session<'_, E>, layer: &str) -> Result<Vec<String>> {
    Ok(at
        .ranks()
        .await?
        .into_iter()
        .filter(|(_, held)| held == layer)
        .map(|(at, _)| at)
        .collect())
}

/// A layer two replicas move at once to two places, lowered here and
/// raised there, delivered in the order `there_first` says. A move
/// writes the layer's position and nothing else, so once they sync it
/// holds one position, the one the ordinary election keeps, on both
/// replicas and on each branch opened again: the sidebar shows it once,
/// where it stands on both; the title that wins follows that order; and
/// Down and Up move it from where it is shown, to one position again.
async fn moved_to_two_places(there_first: bool) -> Result<Vec<(String, String)>> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let (mut here, mut there) = replicas(&repo, &env).await?;
    let t = here.add("Milk", 1.0).await?;
    here.create("draft", 2.0).await?;
    here.create("review", 3.0).await?;
    for (layer, title) in [("memory:draft", "Draft"), ("memory:review", "Review")] {
        here.on_layer(layer, "edit").await?;
        here.rename(&t, title).await?;
    }
    assert_eq!(here.titles()?, [pair("Review", "review")]);
    pull(&mut there, &here).await?;
    // There, a layer here has not seen goes on top, and review is raised
    // above it; here, review is lowered below draft.
    there.create("final", 4.0).await?;
    there.on_layer("memory:review", "raise").await?;
    assert_eq!(there.labels()?, ["Base", "draft", "final", "review"]);
    here.on_layer("memory:review", "lower").await?;
    assert_eq!(here.labels()?, ["Base", "review", "draft"]);
    let lowered = place_of(&mut here, "memory:review").await?;
    let raised = place_of(&mut there, "memory:review").await?;
    converged(&repo, &env, &mut here, &mut there, there_first).await?;
    let at = place_of(&mut here, "memory:review").await?;
    assert_eq!(at.len(), 1, "review holds one position: {at:?}");
    assert!(
        at == lowered || at == raised,
        "review stands where one of the moves put it: {at:?}"
    );
    let shown = match at == lowered {
        true => ["Base", "review", "draft", "final"],
        false => ["Base", "draft", "final", "review"],
    };
    // Of draft and review, the one shown higher wins the title.
    let wins = match at == lowered {
        true => pair("Draft", "draft"),
        false => pair("Review", "review"),
    };
    for (name, session) in [("here", &here), ("there", &there)] {
        assert_eq!(session.labels()?, shown, "{name} shows review once");
        let row = session.page.row("layer", "data-layer", "memory:review")?;
        assert_eq!(
            session.page.attribute(row, "data-at"),
            Some(at[0].as_str()),
            "{name} shows review at the position it holds"
        );
        assert_eq!(
            session.titles()?,
            std::slice::from_ref(&wins),
            "{name}: the layer shown higher wins"
        );
    }
    for name in ["here", "there"] {
        let branch = repo.branch(name).open().perform(&env).await?;
        let reopened = Session::open(branch, false, &env).await?;
        assert_eq!(reopened.labels()?, shown, "{name} opened again");
        assert_eq!(reopened.titles()?, std::slice::from_ref(&wins));
    }
    let order = shown_of(&here)?;
    // Down here and Up there, each from where review is shown, each to
    // one position.
    let index = |labels: Vec<String>| labels.iter().position(|label| label == "review");
    let before = index(here.labels()?);
    here.on_layer("memory:review", "lower").await?;
    assert_eq!(
        index(here.labels()?),
        before.map(|at| at - 1),
        "Down moves review one place down from where it is shown"
    );
    there.on_layer("memory:review", "raise").await?;
    for session in [&mut here, &mut there] {
        let at = place_of(session, "memory:review").await?;
        assert_eq!(at.len(), 1, "the move leaves review at one position");
    }
    Ok(order)
}

/// [`moved_to_two_places`] in both delivery orders, which show one order.
#[dialog_common::test]
async fn it_shows_a_layer_moved_to_two_places_at_once_once_at_the_elected_position() -> Result<()> {
    assert_eq!(
        moved_to_two_places(false).await?,
        moved_to_two_places(true).await?
    );
    Ok(())
}

/// Base, draft and review, in that order, in a session of its own.
async fn three_layers<'a, E: Writer>(at: &mut Session<'a, E>) -> Result<()> {
    at.create("draft", 1.0).await?;
    at.create("review", 2.0).await?;
    assert_eq!(at.labels()?, ["Base", "draft", "review"]);
    Ok(())
}

/// A drag of review onto Base, through the events a browser fires: the
/// rows mark the layer dragged and the one under the pointer, `dragover`
/// only prevents the default, which lets the drop land, and posts
/// nothing, and the drop sends one command that moves review to just
/// above Base: one `Place` of its row, which keeps its nodes, no row made
/// or removed. The drag's state is gone from `session:` and the page.
#[dialog_common::test]
async fn it_moves_a_layer_dropped_on_another_in_one_place() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    three_layers(&mut at).await?;
    let review = at.layer_nodes("memory:review")?;
    at.drag("memory:review", "dragstart").await?;
    at.drag("memory", "dragenter").await?;
    assert_eq!(
        at.dragging(),
        (
            vec!["memory:review".to_string()],
            vec!["memory".to_string()]
        )
    );
    let base = at.page.row("layer", "data-layer", "memory")?;
    let over = at.page.bound(base, "dragover")?;
    ensure!(
        !over.posts && over.prevent_default && over.reads.is_empty(),
        "dragover prevents the default and posts nothing: {over:?}"
    );
    let ops = at.drag("memory", "drop").await?;
    let counted = count(&ops);
    ensure!(
        counted.place == 1 && counted.create == 0 && counted.remove == 0,
        "the drop places one row: {counted}"
    );
    assert_eq!(at.labels()?, ["Base", "review", "draft"]);
    assert_eq!(at.layer_nodes("memory:review")?, review, "the row it was");
    let ranks = at.ranks().await?;
    assert_eq!(ranks.len(), 3, "each layer at one position: {ranks:?}");
    assert_eq!(at.dragging(), (Vec::new(), Vec::new()));
    assert!(at.drag_state().await?.is_empty(), "session: holds no drag");
    Ok(())
}

/// A drop on the dragged layer itself, or on the layer just below it,
/// is where the layer would go: no row moves, and nothing is written to
/// any durable layer, the primary's revision and every memory layer's
/// as they were; only the drag's marks in `session:` are cleared, as for
/// any drop. A drag ended with no drop, a cancel, moves nothing and
/// clears them too.
#[dialog_common::test]
async fn it_moves_nothing_for_a_drop_where_the_layer_stands_or_a_cancel() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    three_layers(&mut at).await?;
    let ranks = at.ranks().await?;
    for onto in ["memory:review", "memory:draft"] {
        at.drag("memory:review", "dragstart").await?;
        let durable = at.durable();
        ensure!(
            durable.len() >= 3,
            "the primary and two memory layers: {durable:?}"
        );
        let ops = at.drag(onto, "drop").await?;
        assert_eq!(
            at.durable(),
            durable,
            "dropped on {onto}, nothing durable written"
        );
        let counted = count(&ops);
        ensure!(
            counted.place == 0 && counted.create == 0 && counted.remove == 0,
            "dropped on {onto}, nothing moves: {counted}"
        );
        assert_eq!(at.ranks().await?, ranks, "dropped on {onto}");
        assert_eq!(at.dragging(), (Vec::new(), Vec::new()));
        assert!(at.drag_state().await?.is_empty());
    }
    at.drag("memory:draft", "dragstart").await?;
    at.drag("memory", "dragenter").await?;
    let ops = at.drag("memory:draft", "dragend").await?;
    ensure!(count(&ops).place == 0, "a cancel moves nothing");
    assert_eq!(at.ranks().await?, ranks);
    assert_eq!(at.dragging(), (Vec::new(), Vec::new()));
    assert!(at.drag_state().await?.is_empty(), "session: holds no drag");
    Ok(())
}

/// A page loaded again in the middle of a drag fires no `dragend`. The
/// host sends it the stream from `Begin`, and posts `:page/begun!` first
/// (`Host::begin`), whose rules clear the drag's state: `session:` holds
/// none and the page shows no row dragged. A page on the stream asking
/// for its ops posts nothing.
#[dialog_common::test]
async fn it_clears_a_drag_when_a_page_is_sent_its_stream_from_begin() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    three_layers(&mut at).await?;
    at.drag("memory:review", "dragstart").await?;
    at.drag("memory:draft", "dragenter").await?;
    let revision = at.host.branch().revision();
    ensure!(
        at.host.begin(at.page.at(), &env).await?.is_empty(),
        "a page on the stream posts nothing"
    );
    assert_eq!(at.host.branch().revision(), revision, "nothing written");
    assert_eq!(at.drag_state().await?.len(), 2, "the drag is under way");
    let mut loaded = Page::default();
    at.host.begin(loaded.at(), &env).await?;
    let ops = loaded.sync(&at.host)?;
    ensure!(
        matches!(ops.first(), Some(WireOp::Begin { .. })),
        "the page loaded again is sent the stream from its Begin"
    );
    assert!(at.drag_state().await?.is_empty(), "session: holds no drag");
    at.page = loaded;
    assert_eq!(at.dragging(), (Vec::new(), Vec::new()));
    assert_eq!(at.labels()?, ["Base", "draft", "review"]);
    Ok(())
}

/// Two replicas drag one layer to two places at once: here review is
/// dropped on Base, there on draft, delivered in the order `there_first`
/// says. Each drop writes review's position and nothing else, so once
/// they sync ([`converged`]) review holds one position, the one the
/// ordinary election keeps, and both show it once, there. The order
/// shown.
async fn dragged_at_once(there_first: bool) -> Result<Vec<(String, String)>> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let (mut here, mut there) = replicas(&repo, &env).await?;
    here.create("draft", 1.0).await?;
    here.create("final", 2.0).await?;
    here.create("review", 3.0).await?;
    pull(&mut there, &here).await?;
    here.drag("memory:review", "dragstart").await?;
    here.drag("memory", "drop").await?;
    there.drag("memory:review", "dragstart").await?;
    there.drag("memory:draft", "drop").await?;
    assert_eq!(here.labels()?, ["Base", "review", "draft", "final"]);
    assert_eq!(there.labels()?, ["Base", "draft", "review", "final"]);
    let order = converged(&repo, &env, &mut here, &mut there, there_first).await?;
    let labels = here.labels()?;
    assert!(
        labels == ["Base", "review", "draft", "final"]
            || labels == ["Base", "draft", "review", "final"],
        "review once, where one of the drops put it: {labels:?}"
    );
    let review = place_of(&mut here, "memory:review").await?;
    assert_eq!(review.len(), 1, "review holds one position: {review:?}");
    Ok(order)
}

/// [`dragged_at_once`] in both delivery orders, which show one order.
#[dialog_common::test]
async fn it_converges_when_two_replicas_drag_one_layer_at_once() -> Result<()> {
    assert_eq!(
        dragged_at_once(false).await?,
        dragged_at_once(true).await?,
        "the order is the delivery's in neither"
    );
    Ok(())
}

/// A todo dragged onto another moves to just above it: the drop writes
/// its position and nothing else, the page gets one `Place` of its row,
/// which keeps its nodes, and `session:` holds no drag after. Dropped on
/// itself, or on the todo just below it, it is where it would go: nothing
/// moves and nothing durable is written. A remove takes a todo off the
/// list.
#[dialog_common::test]
async fn it_moves_a_todo_dropped_on_another_in_one_place() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let a = at.add("A", 1.0).await?;
    let b = at.add("B", 2.0).await?;
    let c = at.add("C", 3.0).await?;
    let places = at.places().await?;
    for (item, onto) in [(&c, &c), (&b, &c)] {
        let row = at.page.row("todo", "data-item", item)?;
        let start = at.page.bound(row, "dragstart")?;
        at.fire_bound("dragstart", row, start, &Typed::default())
            .await?;
        let durable = at.durable();
        let row = at.page.row("todo", "data-item", onto)?;
        let drop = at.page.bound(row, "drop")?;
        let ops = at.fire_bound("drop", row, drop, &Typed::default()).await?;
        assert_eq!(at.durable(), durable, "dropped on {onto}, nothing written");
        let counted = count(&ops);
        ensure!(
            counted.place == 0 && counted.create == 0 && counted.remove == 0,
            "dropped on {onto}, nothing moves: {counted}"
        );
        assert_eq!(at.places().await?, places);
    }
    let nodes = at.todo_nodes(&c)?;
    let ops = at.drop_todo(&c, &a).await?;
    let counted = count(&ops);
    ensure!(
        counted.place == 1 && counted.create == 0 && counted.remove == 0,
        "the drop places one row: {counted}"
    );
    assert_eq!(at.todo_order()?, [c.clone(), a.clone(), b.clone()]);
    assert_eq!(at.todo_nodes(&c)?, nodes, "the row it was");
    assert_eq!(at.places().await?.len(), 3, "each todo at one position");
    assert!(
        at.rows("(select (cfg:sidebar :list/dragging ?todo :in :session))")
            .await?
            .is_empty(),
        "session: holds no drag"
    );
    at.on_todo(&a, "remove", &Typed::default()).await?;
    assert_eq!(at.todo_order()?, [c.clone(), b.clone()]);
    Ok(())
}

/// A way two sessions of the notebook, each on a branch of one
/// repository, sync: `at` pulls `from`, and its page is sent what
/// changed.
trait Replicates: Writer + Sized {
    async fn pull_from(at: &mut Session<'_, Self>, from: &Session<'_, Self>) -> Result<()>;
}

impl Replicates for Replica {
    async fn pull_from(at: &mut Session<'_, Self>, from: &Session<'_, Self>) -> Result<()> {
        pull(at, from).await
    }
}

/// The environment of a notebook kept on the filesystem.
#[cfg(not(target_arch = "wasm32"))]
type Native =
    dialog_peer::Peer<dialog_storage::provider::storage::NativeSpace, dialog_peer::Session>;

#[cfg(not(target_arch = "wasm32"))]
impl Replicates for Native {
    async fn pull_from(at: &mut Session<'_, Self>, from: &Session<'_, Self>) -> Result<()> {
        let branch = at.host.branch();
        branch
            .set_upstream(from.host.branch())
            .perform(at.env)
            .await?;
        branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(at.env)
            .await?;
        branch.refresh(at.env).await?;
        at.host.step(at.env).await?;
        at.page.sync(&at.host)?;
        Ok(())
    }
}

/// How two replicas change the todo list at once.
#[derive(Clone, Copy, Debug)]
enum AtOnce {
    /// Both drag the last todo, here onto the first, there onto the
    /// second.
    SameTodo,
    /// Here drags the last onto the first, there the second onto the
    /// first.
    TwoTodos,
    /// Here drags the last onto the first, there removes it.
    MovedAndRemoved,
}

/// The todos A, B and C added here and pulled there, then changed on
/// both at once as `change` says, and synced, `there` pulling first where
/// `there_first` says. Both show one order, each todo in it once, and
/// hold one position for each todo; the order shown, by title.
async fn todos_at_once<E: Replicates>(
    here: &mut Session<'_, E>,
    there: &mut Session<'_, E>,
    change: AtOnce,
    there_first: bool,
) -> Result<Vec<String>> {
    let a = here.add("A", 1.0).await?;
    let b = here.add("B", 2.0).await?;
    let c = here.add("C", 3.0).await?;
    E::pull_from(there, here).await?;
    assert_eq!(there.todo_order()?, [a.clone(), b.clone(), c.clone()]);
    here.drop_todo(&c, &a).await?;
    assert_eq!(here.todo_order()?, [c.clone(), a.clone(), b.clone()]);
    match change {
        AtOnce::SameTodo => {
            there.drop_todo(&c, &b).await?;
            assert_eq!(there.todo_order()?, [a.clone(), c.clone(), b.clone()]);
        }
        AtOnce::TwoTodos => {
            there.drop_todo(&b, &a).await?;
            assert_eq!(there.todo_order()?, [b.clone(), a.clone(), c.clone()]);
        }
        AtOnce::MovedAndRemoved => {
            there.on_todo(&c, "remove", &Typed::default()).await?;
            assert_eq!(there.todo_order()?, [a.clone(), b.clone()]);
        }
    }
    match there_first {
        true => {
            E::pull_from(there, here).await?;
            E::pull_from(here, there).await?;
        }
        false => {
            E::pull_from(here, there).await?;
            E::pull_from(there, here).await?;
        }
    }
    let order = here.todo_order()?;
    assert_eq!(there.todo_order()?, order, "one order on both");
    let places = here.places().await?;
    assert_eq!(there.places().await?, places, "one position each on both");
    assert_eq!(places.len(), 3, "each todo at one position: {places:?}");
    let title = |item: &String| match item {
        item if *item == a => "A",
        item if *item == b => "B",
        item if *item == c => "C",
        _ => "?",
    };
    let titles: Vec<String> = order.iter().map(|item| title(item).to_string()).collect();
    match change {
        AtOnce::SameTodo => assert!(
            titles == ["C", "A", "B"] || titles == ["A", "C", "B"],
            "C once, where one of the drops put it: {titles:?}"
        ),
        AtOnce::TwoTodos => {
            assert_eq!(titles.last().map(String::as_str), Some("A"), "{titles:?}");
            let mut sorted = titles.clone();
            sorted.sort();
            assert_eq!(sorted, ["A", "B", "C"], "each once: {titles:?}");
        }
        AtOnce::MovedAndRemoved => {
            assert_eq!(titles, ["A", "B"], "C removed, its move shows nothing");
        }
    }
    Ok(titles)
}

/// [`todos_at_once`] between two branches of one repository on the
/// volatile provider, in the order `there_first` says; each branch opened
/// anew shows the same. The order shown, by title.
async fn todos_at_once_volatile(change: AtOnce, there_first: bool) -> Result<Vec<String>> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let (mut here, mut there) = replicas(&repo, &env).await?;
    let titles = todos_at_once(&mut here, &mut there, change, there_first).await?;
    let order = here.todo_order()?;
    for name in ["here", "there"] {
        let branch = repo.branch(name).open().perform(&env).await?;
        let reopened = Session::open(branch, false, &env).await?;
        assert_eq!(reopened.todo_order()?, order, "{name} opened again");
    }
    Ok(titles)
}

/// Two replicas drag one todo to two places at once. Each drop writes
/// its position and nothing else, so after sync both show it once, at
/// the position the ordinary election keeps, whichever pulls first.
#[dialog_common::test]
async fn it_shows_a_todo_two_replicas_move_at_once_once() -> Result<()> {
    assert_eq!(
        todos_at_once_volatile(AtOnce::SameTodo, false).await?,
        todos_at_once_volatile(AtOnce::SameTodo, true).await?,
        "the order is the delivery's in neither"
    );
    Ok(())
}

/// Two replicas each drag another todo at once: both moves stand, each
/// todo once, in one order whichever pulls first.
#[dialog_common::test]
async fn it_keeps_both_moves_of_two_todos_two_replicas_move_at_once() -> Result<()> {
    assert_eq!(
        todos_at_once_volatile(AtOnce::TwoTodos, false).await?,
        todos_at_once_volatile(AtOnce::TwoTodos, true).await?,
        "the order is the delivery's in neither"
    );
    Ok(())
}

/// A todo one replica moves while another removes it is gone from both
/// after sync: the move writes its position only, not its place in the
/// list.
#[dialog_common::test]
async fn it_removes_a_todo_one_replica_moves_while_another_removes_it() -> Result<()> {
    assert_eq!(
        todos_at_once_volatile(AtOnce::MovedAndRemoved, false).await?,
        todos_at_once_volatile(AtOnce::MovedAndRemoved, true).await?,
    );
    Ok(())
}

/// Milestone 2's criterion 1 across two replicas, each receiving the
/// other's write after its own (criterion 3). `here` holds T, "Milk" in
/// Base, and the layer review above it, where T is "Tea"; `there` pulls
/// them. Then, at once, `there` renames T in review to "Juice", and
/// `here`, after it, renames T in Base to "Coffee" and still shows
/// "Tea". They sync: `here` applies "Coffee" then "Juice", `there`
/// "Juice" then "Coffee", the two orders opposite; `there_first` says
/// which side pulls, and so merges, first. Both show T once with
/// review's "Juice", the top shown layer's, and each layer read alone
/// holds its own write. The two renames are concurrent: what catches an
/// engine where the latest write wins across layers is `here` before the
/// sync, where "Coffee" is written after "Tea" and "Tea" stays shown.
/// Which layers are hidden is a replica's own (`session:`), never
/// synced, so criterion 2's list on a second replica rests on these
/// writes alone. T, the titles shown, and T's title in Base and in
/// review.
async fn top_layer_at_once<E: Replicates>(
    here: &mut Session<'_, E>,
    there: &mut Session<'_, E>,
    there_first: bool,
) -> Result<TopLayer> {
    let t = here.add("Milk", 1.0).await?;
    here.create("review", 2.0).await?;
    here.on_layer("memory:review", "edit").await?;
    here.rename(&t, "Tea").await?;
    here.on_layer("memory", "edit").await?;
    E::pull_from(there, here).await?;
    assert_eq!(there.titles()?, [pair("Tea", "review")]);
    there.on_layer("memory:review", "edit").await?;
    there.rename(&t, "Juice").await?;
    assert_eq!(there.titles()?, [pair("Juice", "review")]);
    here.rename(&t, "Coffee").await?;
    assert_eq!(
        here.titles()?,
        [pair("Tea", "review")],
        "an edit of Base under review changes nothing shown"
    );
    match there_first {
        true => {
            E::pull_from(there, here).await?;
            E::pull_from(here, there).await?;
        }
        false => {
            E::pull_from(here, there).await?;
            E::pull_from(there, here).await?;
        }
    }
    let shown = here.titles()?;
    assert_eq!(shown, [pair("Juice", "review")], "the top shown layer's");
    assert_eq!(there.titles()?, shown, "one title on both");
    let held = held_in_each(here, &t).await?;
    assert_eq!(held_in_each(there, &t).await?, held, "each layer on both");
    assert_eq!(
        held,
        [titled(&t, "Coffee"), titled(&t, "Juice")],
        "each layer holds its own write"
    );
    Ok(TopLayer {
        item: t,
        shown,
        held,
    })
}

/// What [`top_layer_at_once`] leaves: T, the titles shown, and T's
/// title in Base and in review.
#[derive(Debug, PartialEq)]
struct TopLayer {
    item: String,
    shown: Vec<(String, String)>,
    held: Vec<Vec<String>>,
}

/// `item`'s title in Base and in review, each read alone.
async fn held_in_each<E: Writer>(at: &mut Session<'_, E>, item: &str) -> Result<Vec<Vec<String>>> {
    let mut held = Vec::new();
    for layer in [":memory", "memory:review"] {
        held.push(at.title_in(layer, item).await?);
    }
    Ok(held)
}

/// [`top_layer_at_once`] on the volatile provider, in both delivery
/// orders; each branch opened anew, cold, shows the same title, and each
/// layer holds its own write.
#[dialog_common::test]
async fn it_shows_the_top_shown_layers_title_whichever_write_arrives_first() -> Result<()> {
    for there_first in [false, true] {
        let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
        let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
        let (mut here, mut there) = replicas(&repo, &env).await?;
        let top = top_layer_at_once(&mut here, &mut there, there_first).await?;
        for name in ["here", "there"] {
            let branch = repo.branch(name).open().perform(&env).await?;
            let mut reopened = Session::open(branch, false, &env).await?;
            assert_eq!(reopened.titles()?, top.shown, "{name} opened again");
            assert_eq!(
                held_in_each(&mut reopened, &top.item).await?,
                top.held,
                "{name} opened again: each layer's own"
            );
        }
    }
    Ok(())
}

/// [`top_layer_at_once`] between two branches of one repository kept on
/// the filesystem, in both delivery orders; each branch opened again
/// from the directory, cold, shows the same title, and each layer holds
/// its own write. Native only: the filesystem provider is the native
/// one; `it_shows_the_top_shown_layers_title_whichever_write_arrives_first`
/// runs the same in the browser on the volatile provider.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_shows_the_top_shown_layers_title_on_a_filesystem_stack() -> Result<()> {
    for there_first in [false, true] {
        let root = tempfile::tempdir()?;
        let (env, repo) = store::repository(root.path()).await?;
        let here = repo.branch("here").open().perform(&env).await?;
        let there = repo.branch("there").open().perform(&env).await?;
        let mut here = Session::open(here, true, &env).await?;
        let mut there = Session::open(there, true, &env).await?;
        let top = top_layer_at_once(&mut here, &mut there, there_first).await?;
        drop((here, there, repo));
        drop(env);
        let (env, repo) = store::repository(root.path()).await?;
        for name in ["here", "there"] {
            let branch = repo.branch(name).open().perform(&env).await?;
            let mut reopened = Session::open(branch, false, &env).await?;
            assert_eq!(reopened.titles()?, top.shown, "{name} opened again");
            assert_eq!(
                held_in_each(&mut reopened, &top.item).await?,
                top.held,
                "{name} opened again: each layer's own"
            );
        }
    }
    Ok(())
}

/// [`todos_at_once`] between two branches of one repository kept on the
/// filesystem, each change and delivery order, and each branch opened
/// again from the directory shows the same: the orders shown, which are
/// the volatile provider's. Native only: the filesystem provider is the
/// native one; the volatile tests above run the same changes in the
/// browser too.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_converges_todos_two_replicas_change_at_once_on_a_filesystem_stack() -> Result<()> {
    for change in [AtOnce::SameTodo, AtOnce::TwoTodos, AtOnce::MovedAndRemoved] {
        let mut shown = Vec::new();
        for there_first in [false, true] {
            let root = tempfile::tempdir()?;
            let (env, repo) = store::repository(root.path()).await?;
            let here = repo.branch("here").open().perform(&env).await?;
            let there = repo.branch("there").open().perform(&env).await?;
            let mut here = Session::open(here, true, &env).await?;
            let mut there = Session::open(there, true, &env).await?;
            let titles = todos_at_once(&mut here, &mut there, change, there_first).await?;
            let order = here.todo_order()?;
            drop((here, there, repo));
            drop(env);
            let (env, repo) = store::repository(root.path()).await?;
            for name in ["here", "there"] {
                let branch = repo.branch(name).open().perform(&env).await?;
                let reopened = Session::open(branch, false, &env).await?;
                assert_eq!(
                    reopened.todo_order()?,
                    order,
                    "{change:?}: {name} opened again"
                );
            }
            shown.push(titles);
        }
        assert_eq!(
            shown[0], shown[1],
            "{change:?}: the delivery's order in neither"
        );
        assert_eq!(
            shown[0],
            todos_at_once_volatile(change, false).await?,
            "{change:?}: the volatile provider's order"
        );
    }
    Ok(())
}

/// Demo step 3: the layer edits go to is the target of every change to
/// the list. Adding a todo lists it there; removing one takes it off that
/// layer alone, so a todo another shown layer lists stays until that
/// layer is hidden, and one the selected layer does not list is not
/// touched.
#[dialog_common::test]
async fn it_adds_and_removes_a_todo_in_the_layer_edits_go_to() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let milk = at.add("Milk", 1.0).await?;
    at.create("draft", 2.0).await?;
    at.on_layer("memory:draft", "edit").await?;
    let bread = at.add("Bread", 3.0).await?;
    let listed = |layer: &str| format!("(select (cfg:sidebar :todo/item* ?todo :in {layer}))");
    let base = at.rows(&listed(":memory")).await?;
    ensure!(
        base.len() == 1 && base[0].contains(&milk),
        "Base lists Milk alone: {base:?}"
    );
    let draft = at.rows(&listed("memory:draft")).await?;
    ensure!(
        draft.len() == 1 && draft[0].contains(&bread),
        "draft lists Bread, added while it was selected: {draft:?}"
    );
    let shown = |at: &Session<'_, _>| -> Result<Vec<String>> {
        let mut titles: Vec<String> = at.titles()?.into_iter().map(|(title, _)| title).collect();
        titles.sort();
        Ok(titles)
    };
    let placed = |layer: &str| format!("(select (?todo :todo/position ?at :in {layer}))");
    let base = at.rows(&placed(":memory")).await?;
    ensure!(
        base.len() == 1 && base[0].contains(&milk),
        "Base places Milk alone: {base:?}"
    );
    let draft = at.rows(&placed("memory:draft")).await?;
    ensure!(
        draft.len() == 1 && draft[0].contains(&bread),
        "draft places Bread, added while it was selected: {draft:?}"
    );
    assert_eq!(shown(&at)?, ["Bread", "Milk"]);

    // draft does not list Milk: removing it there changes nothing.
    at.on_todo(&milk, "remove", &Typed::default()).await?;
    assert_eq!(
        shown(&at)?,
        ["Bread", "Milk"],
        "draft holds no Milk to remove"
    );

    // A peer lists and places Bread in Base too, as the app writes both:
    // removed from draft, the layer edits go to, Base still lists it, until
    // Base is hidden.
    let sidebar = "cfg:sidebar".parse::<dialog_query::Entity>()?;
    let item = bread.parse::<dialog_query::Entity>()?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        dialog_query::the!("app.todo/item")
            .of(sidebar)
            .is(item.clone())
            .assert(&mut changes);
        dialog_query::the!("app.todo/position")
            .of(item)
            .is("N".to_string())
            .assert(&mut changes);
    }
    dialog_repository::arrive(at.host.branch(), &env, changes).await?;
    at.host.branch().refresh(&env).await?;
    at.host.step(&env).await?;
    at.page.sync(&at.host)?;
    ensure!(
        at.rows(&listed(":memory")).await?.len() == 2,
        "Base lists both"
    );
    at.on_todo(&bread, "remove", &Typed::default()).await?;
    assert_eq!(shown(&at)?, ["Bread", "Milk"], "Base still lists Bread");
    assert!(
        at.rows(&listed("memory:draft")).await?.is_empty(),
        "draft lists nothing"
    );
    at.on_layer("memory", "visible").await?;
    assert!(
        shown(&at)?.is_empty(),
        "with Base hidden, nothing lists either"
    );
    at.on_layer("memory", "visible").await?;
    assert_eq!(shown(&at)?, ["Bread", "Milk"], "shown again");

    // Removed from Base, the last layer listing each, both go.
    at.on_layer("memory", "edit").await?;
    at.on_todo(&milk, "remove", &Typed::default()).await?;
    at.on_todo(&bread, "remove", &Typed::default()).await?;
    assert!(shown(&at)?.is_empty(), "no shown layer lists either");
    assert_eq!(
        at.title_in(":memory", &milk).await?.len(),
        1,
        "what Base holds of Milk's title stays"
    );
    Ok(())
}

/// Creating a layer that is one already creates nothing, sent twice or
/// named for Base, whose name is empty: no second position, no move in the
/// sidebar.
#[dialog_common::test]
async fn it_creates_a_layer_once() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    at.create("draft", 1.0).await?;
    let ranks = at.ranks().await?;
    let ops = at.create("draft", 2.0).await?;
    ensure!(ops.is_empty(), "draft again changes nothing: {ops:?}");
    let ops = at.create("", 3.0).await?;
    ensure!(ops.is_empty(), "Base again changes nothing: {ops:?}");
    assert_eq!(at.ranks().await?, ranks);
    assert_eq!(at.labels()?, ["Base", "draft"]);
    Ok(())
}

/// An event the host cannot build a command from is refused, typed, and
/// nothing is written: one whose element is gone, one from a page of
/// another stream, one read other than its binding asks, and one of a
/// binding that posts nothing, `dragover` (`Refused::Silent`), which
/// writes neither the primary nor any memory layer nor `session:`.
#[dialog_common::test]
async fn it_refuses_an_event_it_builds_nothing_from_and_writes_nothing() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    at.create("draft", 1.0).await?;
    at.on_layer("memory:draft", "edit").await?;
    let u = at.add("Bread", 2.0).await?;
    // U's checkbox, then U's row gone with draft hidden.
    let row = at.page.row("todo", "data-item", &u)?;
    let checkbox = at.page.binding(at.page.find(Some(row), "done")?)?;
    at.on_layer("memory:draft", "visible").await?;
    ensure!(at.page.row("todo", "data-item", &u).is_err(), "U is gone");

    let revision = at.host.branch().revision();
    let session = at.session().await?;
    let len = at.host.len();

    let gone = Fired {
        binding: checkbox.binding,
        data: Vec::new(),
        command: None,
    };
    let refused = at.host.fire(at.page.at(), &gone, &env).await;
    let error = refused.expect_err("an event of a gone element");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Event(Refused::Stale(id))) if *id == checkbox.binding
        ),
        "{error}"
    );

    let edit = at.page.binding(at.page.find(
        Some(at.page.row("layer", "data-layer", "memory:draft")?),
        "edit",
    )?)?;
    let elsewhere = Fired {
        binding: edit.binding,
        data: Vec::new(),
        command: None,
    };
    let error = at
        .host
        .fire(
            host::At {
                nonce: at.page.nonce.wrapping_add(1),
                ..at.page.at()
            },
            &elsewhere,
            &env,
        )
        .await
        .expect_err("an event of another stream");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Stream { .. })
        ),
        "{error}"
    );

    let read = Fired {
        binding: edit.binding,
        data: vec![Datum::Text("memory:review".into())],
        command: None,
    };
    let error = at
        .host
        .fire(at.page.at(), &read, &env)
        .await
        .expect_err("an event read other than its binding asks");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Event(Refused::Shape {
                reads: 0,
                sent: 1,
                ..
            }))
        ),
        "{error}"
    );

    // A `Fired` of a binding that posts nothing, the row's `dragover`,
    // which a page never sends: refused as silent, nothing built from it.
    let over = at.page.bound(
        at.page.row("layer", "data-layer", "memory:draft")?,
        "dragover",
    )?;
    ensure!(!over.posts, "dragover posts nothing: {over:?}");
    let durable = at.durable();
    let drag = at.drag_state().await?;
    let silent = Fired {
        binding: over.binding,
        data: Vec::new(),
        command: None,
    };
    let error = at
        .host
        .fire(at.page.at(), &silent, &env)
        .await
        .expect_err("an event of a binding that posts nothing");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Event(Refused::Silent(id))) if *id == over.binding
        ),
        "{error}"
    );
    assert_eq!(at.durable(), durable, "no durable layer written");
    assert_eq!(at.drag_state().await?, drag, "session: holds no drag");

    assert_eq!(at.host.branch().revision(), revision, "nothing committed");
    assert_eq!(at.session().await?, session, "session: holds the same");
    assert_eq!(at.host.len(), len, "no op sent");
    Ok(())
}

/// A page that is new, or holds another stream, or more ops than the
/// stream has, is sent the stream from its `Begin`; one that is current
/// is sent the ops after the last it applied.
#[dialog_common::test]
async fn it_sends_a_page_the_ops_since_what_it_applied() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    ensure!(!at.host.is_empty(), "a stream starts with Begin");
    let held = at.host.len();
    at.add("Milk", 1.0).await?;
    let since = at.host.since(at.host.nonce(), held);
    ensure!(since.from == held && !since.ops.is_empty());
    ensure!(!matches!(since.ops[0], WireOp::Begin { .. }));
    for (nonce, after) in [
        (0, 0),
        (at.host.nonce().wrapping_add(1), held),
        (at.host.nonce(), at.host.len() + 1),
    ] {
        let since = at.host.since(nonce, after);
        ensure!(since.from == 0, "{nonce}@{after}");
        ensure!(matches!(since.ops.first(), Some(WireOp::Begin { .. })));
        let mut fresh = Page::default();
        fresh.take(&since)?;
        ensure!(
            fresh.under(None).len() == at.page.under(None).len(),
            "the stream from Begin draws the page as it stands"
        );
    }
    Ok(())
}

/// The nonce a page is sent comes back from it as it was, whatever it
/// is: it crosses as text. A nonce of the clock in nanoseconds is past
/// 2^53, and one that is not a multiple of 1000 would come back as
/// another as a JSON number, which a page holds as a double. A number a
/// page cannot hold exactly is read as no nonce: the page is sent the
/// stream from its start, and an event from it is refused as of another
/// stream.
#[test]
fn it_takes_a_nonce_to_a_page_and_back_as_it_was() -> Result<()> {
    ensure!(
        (1_800_000_000_000_000_123_u64 as f64) as u64 != 1_800_000_000_000_000_123,
        "a double holds a nanosecond nonce as another"
    );
    for nonce in [1_800_000_000_000_000_123_u64, u64::MAX, 7] {
        let sent = Since {
            nonce,
            from: 0,
            ops: Vec::new(),
        }
        .json()
        .to_string();
        let read: serde_json::Value = serde_json::from_str(&sent)?;
        ensure!(read["nonce"].is_string(), "{sent}: the nonce is text");
        // The page sends back what it read.
        let back = serde_json::json!({ "nonce": read["nonce"], "after": 3 }).to_string();
        let back: serde_json::Value = serde_json::from_str(&back)?;
        assert_eq!(
            host::At::of(back.get("nonce"), back.get("after")),
            host::At {
                nonce,
                after: 3,
                leaving: false
            }
        );
        // As a number, past what a page holds exactly, it is no nonce.
        if nonce > dialog_html::wire::nonce::EXACT {
            let number = serde_json::json!(nonce);
            assert_eq!(host::At::of(Some(&number), None), host::At::default());
        }
    }
    Ok(())
}

/// Whatever a person types is the value of the field it is read into,
/// and nothing else: a quote, a backslash, a newline, a parenthesis, a
/// semicolon, text that looks like a send. The send is checked as a tree,
/// so nothing typed is read as notation: no other command, no other form,
/// no other todo.
#[dialog_common::test]
async fn it_takes_typed_text_as_a_value_and_never_as_notation() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let t = at.add("Milk", 1.0).await?;
    let hostile = [
        r#"say "hi""#,
        r"back\slash",
        "two\nlines",
        r#"")"#,
        "a; (:todo/add! {:title \"x\" :at 1})",
        "x\n(:todo/add! {:title \"y\" :at 2})",
        r#"(:todo/rename! {:item todo:other :title "z"})"#,
        "})]",
    ];
    for typed in hostile {
        at.rename(&t, typed).await?;
        assert_eq!(
            at.title_in(":memory", &t).await?,
            [format!(
                "(app.todo {{:of {t} :title {}}})",
                dialog_notation::Syntax::Constant(dialog_corpus::Value::String(typed.into()))
            )],
            "{typed:?} is the title"
        );
        assert_eq!(at.todos()?.len(), 1, "{typed:?} added no todo");
    }
    // Added as a new todo's title, each is that title alone.
    for (time, typed) in hostile.iter().enumerate() {
        let item = at.add(typed, 10.0 + time as f64).await?;
        assert_eq!(
            at.todos()?
                .into_iter()
                .find(|todo| todo.item == item)
                .map(|todo| todo.title),
            Some(typed.to_string())
        );
    }
    assert_eq!(at.todos()?.len(), 1 + hostile.len(), "one todo per add");
    // Notation a person types into the page's field is read as notation,
    // and checked as any send is.
    at.host
        .send(
            &format!(r#"(:todo/rename! {{:item {t} :title "plain"}})"#),
            &env,
        )
        .await?;
    at.page.sync(&at.host)?;
    assert_eq!(at.title_in(":memory", &t).await?, titled(&t, "plain"));
    // A todo whose entity the notation cannot write as text, `x:a;`, is
    // renamed through the page all the same: the entity is a value of the
    // tree the host sends. A host that wrote the send as text and read it
    // again would be refused here (`Command::text`, `Unwritable`). It
    // is put in the list as a member of `:todo/item*` at the origin, `N`,
    // its `:todo/position`, beside its title.
    let odd = "x:a;";
    let entity = odd.parse::<dialog_query::Entity>()?;
    let sidebar = "cfg:sidebar".parse::<dialog_query::Entity>()?;
    at.host
        .branch()
        .transact(|transaction| {
            let entity = entity.clone();
            let sidebar = sidebar.clone();
            async move {
                Ok::<_, dialog_repository::CommitError>(
                    transaction
                        .assert(
                            dialog_query::the!("app.todo/title")
                                .of(entity.clone())
                                .is("Odd".to_string()),
                        )
                        .assert(
                            dialog_query::the!("app.todo/position")
                                .of(entity.clone())
                                .is("N".to_string()),
                        )
                        .assert(dialog_query::the!("app.todo/item").of(sidebar).is(entity)),
                )
            }
        })
        .perform(&env)
        .await?;
    at.host.branch().refresh(&env).await?;
    at.host.step(&env).await?;
    at.page.sync(&at.host)?;
    at.rename(odd, "Even").await?;
    assert_eq!(
        at.todos()?
            .into_iter()
            .find(|todo| todo.item == odd)
            .map(|todo| todo.title),
        Some("Even".to_string()),
        "renamed through the tree"
    );
    Ok(())
}

/// A fired event whose reads do not fit its command's claim is refused
/// at the check the host runs on the send it builds, `Error::Refused`
/// saying which value is no value of its field's type (a constant that
/// fits no claim of its relation, `Relations::fitting`) or which field is
/// missing (`resolve::written`), and nothing is written: the add form's time read as text where `:todo/add!` declares
/// `:at` a float, its title read as a number where it declares `:title`
/// text, and its time read as nothing, which leaves the field out of the
/// send (`dialog_html::Command::send`). A page sends what it reads,
/// and a page that is not this host's applier can send anything, so the
/// check on the posted send, not the display's check of the view, is
/// what keeps such a payload out of the data.
#[dialog_common::test]
async fn it_refuses_a_fired_event_whose_reads_do_not_fit_the_claim_and_writes_nothing() -> Result<()>
{
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let revision = at.host.branch().revision();
    let session = at.session().await?;
    let durable = at.durable();
    // What an add writes, read from the data in every layer, `session:`
    // and memory layers included, not from the page.
    let written = [
        "(select (?todo :todo/title ?title :in ?layer))",
        "(select (cfg:sidebar :todo/item* ?todo :in ?layer))",
        "(select (?todo :todo/position ?at :in ?layer))",
    ];
    let mut held = Vec::new();
    for read in written {
        held.push(at.rows(read).await?);
    }
    let len = at.host.len();
    let add = at.page.binding(at.page.find(None, "add")?)?;
    let fits = at.add_fired("Milk", 1.0)?;

    for (field, misread, why) in [
        (
            Read::Time,
            Datum::Text("noon".into()),
            "`\"noon\"` is no float",
        ),
        (
            Read::Control("title".into()),
            Datum::Number(7.0),
            "`7` is no text",
        ),
        (
            Read::Time,
            Datum::Absent,
            "with no `:at`, and only a member typed `(option …)` may be left out",
        ),
    ] {
        let at_read = add
            .reads
            .iter()
            .position(|read| *read == field)
            .with_context(|| format!("the add form reads {field:?}"))?;
        let mut fired = fits.clone();
        fired.data[at_read] = misread.clone();
        let error = at
            .host
            .fire(at.page.at(), &fired, &env)
            .await
            .expect_err("a read that does not fit its field");
        ensure!(
            matches!(
                error.downcast_ref::<HostError>(),
                Some(HostError::Refused {
                    refusal: Some(dialog_notation::Error::Refused(said)),
                    ..
                }) if said.ends_with(why)
            ),
            "{misread:?} read for {field:?}: {error:?}"
        );
    }

    assert_eq!(at.host.branch().revision(), revision, "nothing committed");
    assert_eq!(at.session().await?, session, "nothing in session:");
    assert_eq!(at.durable(), durable, "no layer written");
    for (read, before) in written.iter().zip(&held) {
        assert_eq!(&at.rows(read).await?, before, "nothing written: {read}");
    }
    // A refused event's control is put back by ops of the stream
    // (`Host::put_back`); the add form holds nothing the data draws, so
    // there is nothing to put back and the stream holds no new op.
    assert_eq!(at.host.len(), len, "no op sent");
    Ok(())
}

/// A write that landed is never answered as refused, whatever fails after
/// it. Where the view's step fails, the stream is started again and the
/// page sent it from its `Begin`. Where the start fails too, the host
/// answers [`HostError::Unkept`], which is no refusal: the write stands.
/// The stream is then stopped: its nonce moved on, every event is refused
/// as [`HostError::Stopped`] while a start fails, and none is built from
/// rows the data may no longer hold. Once a start succeeds, the page is
/// sent the new stream and its events are taken again.
#[dialog_common::test]
async fn it_never_refuses_a_landed_write_and_stops_a_stream_it_cannot_start() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    // The step after the commit fails: started again, answered as kept.
    let first = at.host.nonce();
    at.host.fail(host::Faults {
        step: 1,
        ..Default::default()
    });
    let held = at.page.at();
    let fired = at.add_fired("Milk", 1.0)?;
    let done = at.host.fire(held, &fired, &env).await;
    ensure!(done.is_ok(), "kept after a start: {done:?}");
    let (answered, refused) = at.host.answer(held, &done);
    ensure!(refused.is_none(), "a landed write is no refusal");
    ensure!(at.host.nonce() != first && answered.from == 0);
    at.page.take(&answered)?;
    ensure!(at.todos()?.len() == 1, "the new stream draws Milk");

    // The step and the start both fail (the step's start, then the
    // commit's), and the start the next request tries: unkept, and
    // stopped.
    at.host.fail(host::Faults {
        step: 1,
        restart: 3,
        ..Default::default()
    });
    let held = at.page.at();
    let fired = at.add_fired("Bread", 2.0)?;
    let done = at.host.fire(held, &fired, &env).await;
    let error = done.as_ref().expect_err("unkept");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Unkept(_))
        ),
        "{error}"
    );
    let (_, refused) = at.host.answer(held, &done);
    ensure!(refused.is_none(), "an unkept write is no refusal");
    ensure!(at.host.stopped().is_some(), "the stream is stopped");
    ensure!(at.host.nonce() != held.nonce, "its nonce moved on");
    ensure!(
        at.rows("(select (?t :todo/title \"Bread\"))").await?.len() == 1,
        "Bread was written"
    );
    // A start fails again: the next event is refused as stopped.
    let error = at.host.fire(held, &fired, &env).await.expect_err("stopped");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Stopped(_))
        ),
        "{error}"
    );
    // A start succeeds: the page is sent the new stream, which shows both.
    ensure!(at.host.step(&env).await.is_ok());
    ensure!(at.host.stopped().is_none(), "started again");
    let since = at.host.since(held.nonce, held.after);
    ensure!(since.from == 0);
    at.page.take(&since)?;
    ensure!(at.todos()?.len() == 2, "Milk and Bread");
    Ok(())
}

/// A control that cannot be put back after a write landed starts the
/// stream again: the write is never answered as refused.
#[dialog_common::test]
async fn it_starts_the_stream_again_where_a_control_cannot_be_put_back() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let t = at.add("Milk", 1.0).await?;
    at.create("draft", 2.0).await?;
    at.on_layer("memory:draft", "edit").await?;
    at.on_todo(&t, "done", &Typed::default()).await?;
    at.on_layer("memory", "edit").await?;
    // Unticked in Base, draft still says done: the box is put back, and
    // the putting back fails.
    let first = at.host.nonce();
    at.host.fail(host::Faults {
        restore: 1,
        ..Default::default()
    });
    let row = at.page.row("todo", "data-item", &t)?;
    let checkbox = at.page.find(Some(row), "done")?;
    let binding = at.page.binding(checkbox)?;
    let held = at.page.at();
    let done = at
        .host
        .fire(
            held,
            &Fired {
                binding: binding.binding,
                data: Vec::new(),
                command: None,
            },
            &env,
        )
        .await;
    ensure!(done.is_ok(), "a landed write: {done:?}");
    let (answered, refused) = at.host.answer(held, &done);
    ensure!(refused.is_none());
    ensure!(
        at.host.nonce() != first && answered.from == 0,
        "started again"
    );
    at.page.take(&answered)?;
    ensure!(at.todos()?[0].done, "the box shows T done, as draft says");
    Ok(())
}

/// A page that has not applied every op of the stream is behind: what it
/// showed when the event fired may not be what the row holds now, as
/// another tab hid a layer it shows as shown, so the event is refused as
/// [`HostError::Behind`], typed, nothing is written, and the page is sent
/// the ops it missed. Caught up, the same event is taken.
#[dialog_common::test]
async fn it_refuses_an_event_from_a_page_that_is_behind() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    at.create("draft", 1.0).await?;
    // A second tab, as current as the first.
    let mut other = Page::default();
    other.sync(&at.host)?;
    // The first hides draft; the second still shows it shown.
    at.on_layer("memory:draft", "visible").await?;
    let row = other.row("layer", "data-layer", "memory:draft")?;
    ensure!(other.attribute(row, "data-visible") == Some("true"));
    let toggle = other.binding(other.find(Some(row), "visible")?)?;
    let fired = Fired {
        binding: toggle.binding,
        data: Vec::new(),
        command: None,
    };
    let revision = at.host.branch().revision();
    let session = at.session().await?;
    let len = at.host.len();
    let done = at.host.fire(other.at(), &fired, &env).await;
    let error = done.as_ref().expect_err("an event of a page behind");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Behind { held, now }) if *held == other.after && *now == len
        ),
        "{error}"
    );
    assert_eq!(at.host.branch().revision(), revision, "nothing committed");
    assert_eq!(at.session().await?, session, "session: holds the same");
    ensure!(
        at.host
            .log_after(len)
            .iter()
            .all(|op| matches!(op, WireOp::Set { .. })),
        "no op made but the toggle set back: {:?}",
        at.host.log_after(len)
    );
    // It is answered with the ops it missed, from where it stands: never
    // the stream from its `Begin`, which would draw the page again.
    let (answered, refused) = at.host.answer(other.at(), &done);
    ensure!(refused.is_some(), "the event is refused");
    ensure!(
        answered.from == other.after
            && !answered
                .ops
                .iter()
                .any(|op| matches!(op, WireOp::Begin { .. })),
        "the missed ops, not a Begin: {answered:?}"
    );
    // Caught up, it shows draft hidden, and its toggle shows it again.
    other.take(&answered)?;
    ensure!(other.after == at.host.len(), "the page holds every op");
    let row = other.row("layer", "data-layer", "memory:draft")?;
    ensure!(other.attribute(row, "data-visible") == Some("false"));
    at.host.fire(other.at(), &fired, &env).await?;
    at.page.sync(&at.host)?;
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.visible))
            .collect::<Vec<_>>(),
        [("Base", true), ("draft", true)]
    );
    Ok(())
}

/// A tick the data does not take, on a todo whose completion a higher
/// layer decides, is put back: the box shows what the notebook shows,
/// not what was ticked.
#[dialog_common::test]
async fn it_puts_a_control_back_where_its_event_changed_nothing_shown() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let t = at.add("Milk", 1.0).await?;
    at.create("draft", 2.0).await?;
    at.on_layer("memory:draft", "edit").await?;
    at.on_todo(&t, "done", &Typed::default()).await?;
    ensure!(at.todos()?[0].done, "draft ticks T");
    // Untick it in Base: draft still says done.
    at.on_layer("memory", "edit").await?;
    let row = at.page.row("todo", "data-item", &t)?;
    let checkbox = at.page.find(Some(row), "done")?;
    let ops = at.on_todo(&t, "done", &Typed::default()).await?;
    ensure!(
        matches!(ops.as_slice(), [WireOp::Set { id, .. }] if *id == checkbox),
        "the box alone is set back: {ops:?}"
    );
    ensure!(
        at.page.attribute(checkbox, "checked").is_some(),
        "the box shows T done, as draft says"
    );
    Ok(())
}

/// A stream past its limit is started again, once, under a new nonce,
/// from the view as it stands: a page of the old stream is sent the new
/// one from its `Begin` (what the server answers a refused event with,
/// a 409), and an event from it is refused as of another stream. The
/// first drawing does not count toward the limit, so a view whose
/// drawing alone is past it is not started again on every step.
#[dialog_common::test]
async fn it_starts_a_stream_again_past_its_limit_once() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let host = Host::open(branch, NOTEBOOK, true, &env)
        .await?
        .with_limit(5);
    let mut at = Session {
        host,
        page: Page::default(),
        env: &env,
        log: Vec::new(),
    };
    at.page.sync(&at.host)?;
    let first = at.host.nonce();
    // Nothing changed: no op, no restart, though the drawing alone is
    // past the limit.
    ensure!(at.host.len() > 5, "the drawing is past the limit");
    ensure!(at.host.step(&env).await?.is_empty());
    ensure!(
        at.host.nonce() == first,
        "not started again for its drawing"
    );
    // A todo added is more ops than the limit: started again.
    let held = at.page.at();
    let form = at.page.find(None, "add")?;
    let binding = at.page.binding(form)?;
    let fired = Fired {
        binding: binding.binding,
        data: binding
            .reads
            .iter()
            .map(|read| Typed::control("title", "Milk", 1.0).read(read))
            .collect(),
        command: None,
    };
    at.host.fire(held, &fired, &env).await?;
    let second = at.host.nonce();
    ensure!(second != first, "started again under a new nonce");
    let since = at.host.since(held.nonce, held.after);
    ensure!(since.from == 0 && since.nonce == second);
    ensure!(matches!(since.ops.first(), Some(WireOp::Begin { .. })));
    let error = at
        .host
        .fire(held, &fired, &env)
        .await
        .expect_err("an event of the old stream");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Stream { held: h, now }) if *h == first && *now == second
        ),
        "{error}"
    );
    // The page re-syncs from the new Begin and shows the todo.
    at.page.take(&since)?;
    ensure!(at.todos()?.len() == 1, "the new stream draws the todo");
    ensure!(at.host.step(&env).await?.is_empty());
    ensure!(at.host.nonce() == second, "started again once");
    Ok(())
}

/// A host that stopped, as a browser stops an idle worker, and one that
/// starts in its place under another stream: an edit the page fires before it
/// heard of that is made once, to its own record, though every binding has
/// another number by then. One of a record that is gone, and one that says
/// only its number, are refused as of another stream, and nothing is written.
#[dialog_common::test]
async fn it_takes_an_edit_fired_while_its_host_was_stopped() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let gone = at.add("Bread", 1.0).await?;
    let milk = at.add("Milk", 2.0).await?;
    let eggs = at.add("Eggs", 3.0).await?;
    let held = at.page.at();
    let typed = |at: &Session<'_, _>, item: &str, title: &str| -> Result<Fired> {
        let row = at.page.row("todo", "data-item", item)?;
        let binding = at.page.binding(at.page.find(Some(row), "title")?)?;
        Ok(Fired {
            binding: binding.binding,
            data: vec![Datum::Text(title.into())],
            command: binding.command,
        })
    };
    let to_milk = typed(&at, &milk, "Oat milk")?;
    let to_gone = typed(&at, &gone, "Rye bread")?;
    let unsaid = Fired {
        command: None,
        ..to_milk.clone()
    };

    // The bread is removed, the host stops, and another one draws the rest.
    at.on_todo(&gone, "remove", &Typed::default()).await?;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, false, &env).await?;
    ensure!(at.host.nonce() != held.nonce, "another stream");
    let row = at.page.row("todo", "data-item", &milk)?;
    let now = at.page.binding(at.page.find(Some(row), "title")?)?;
    ensure!(now.binding != to_milk.binding, "under another number");

    for refused in [&to_gone, &unsaid] {
        let revision = at.host.branch().revision();
        let done = at.host.fire(held, refused, &env).await;
        let error = done.as_ref().expect_err("refused");
        ensure!(
            matches!(
                error.downcast_ref::<HostError>(),
                Some(HostError::Stream { .. })
            ),
            "{error}"
        );
        ensure!(at.host.branch().revision() == revision, "nothing written");
    }

    let done = at.host.fire(held, &to_milk, &env).await;
    ensure!(done.is_ok(), "{done:?}");
    let (answered, refused) = at.host.answer(held, &done);
    ensure!(refused.is_none() && answered.from == 0, "the whole stream");
    at.page.take(&answered)?;
    let titles: BTreeMap<_, _> = at
        .todos()?
        .into_iter()
        .map(|todo| (todo.item, todo.title))
        .collect();
    assert_eq!(
        titles,
        BTreeMap::from([(milk, "Oat milk".into()), (eggs, "Eggs".into())])
    );
    Ok(())
}

/// A page that goes sends what still waited, from where it stood before the
/// answer to its first event: each is taken by what it posts. The same from a
/// page that stays is refused as behind, and written nowhere.
#[dialog_common::test]
async fn it_takes_what_a_page_sends_as_it_goes() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let milk = at.add("Milk", 1.0).await?;
    let eggs = at.add("Eggs", 2.0).await?;
    let held = at.page.at();
    let row = at.page.row("todo", "data-item", &eggs)?;
    let binding = at.page.binding(at.page.find(Some(row), "title")?)?;
    let fired = Fired {
        binding: binding.binding,
        data: vec![Datum::Text("Six eggs".into())],
        command: binding.command,
    };
    at.rename(&milk, "Oat milk").await?;

    let done = at.host.fire(held, &fired, &env).await;
    let error = done.as_ref().expect_err("an event of a page behind");
    ensure!(
        matches!(
            error.downcast_ref::<HostError>(),
            Some(HostError::Behind { .. })
        ),
        "{error}"
    );
    at.page.sync(&at.host)?;
    ensure!(at.todos()?.iter().all(|todo| todo.title != "Six eggs"));

    let leaving = host::At {
        leaving: true,
        ..held
    };
    at.host.fire(leaving, &fired, &env).await?;
    at.page.sync(&at.host)?;
    let titles: BTreeSet<_> = at.todos()?.into_iter().map(|todo| todo.title).collect();
    assert_eq!(
        titles,
        BTreeSet::from(["Oat milk".into(), "Six eggs".into()])
    );
    Ok(())
}

/// A todo is added whatever the browser's `.timeStamp` is: a whole
/// number, which the send writes as an integer, or a fraction, which it
/// writes as a float. Two adds of one title are two todos.
#[dialog_common::test]
async fn it_adds_a_todo_at_a_whole_or_a_fractional_time() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let whole = at.add("Milk", 1200.0).await?;
    let fraction = at.add("Milk", 1234.5678).await?;
    ensure!(whole != fraction, "two adds, two todos");
    assert_eq!(
        at.titles()?,
        [pair("Milk", "Base"), pair("Milk", "Base")],
        "both added to Base"
    );
    Ok(())
}

/// Writes `value` as the position of `of` under `the`, as a peer's data
/// arrives: with no check of the notation's.
async fn arrives_at<E: Writer>(
    at: &mut Session<'_, E>,
    env: &E,
    the: &str,
    of: &str,
    value: &str,
) -> Result<()> {
    use dialog_corpus::Statement as _;
    let mut changes = dialog_corpus::Changes::new();
    let the = dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
        the.to_string(),
    )?);
    the.of(of.parse::<dialog_query::Entity>()?)
        .is(value.to_string())
        .assert(&mut changes);
    dialog_repository::arrive(at.host.branch(), env, changes).await?;
    at.host.branch().refresh(env).await?;
    at.host.step(env).await?;
    at.page.sync(&at.host)?;
    Ok(())
}

/// A text a peer wrote as a todo's position that is none, `"zzz"`, is not
/// the last position of the list: each todo added goes after the last
/// valid one, in the order added, and the peer's stays where its text
/// sorts.
#[dialog_common::test]
async fn it_adds_a_todo_after_a_position_a_peer_wrote_that_does_not_parse() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let milk = at.add("Milk", 1200.0).await?;
    let eggs = at.add("Eggs", 1250.0).await?;
    arrives_at(&mut at, &env, "app.todo/position", &eggs, "zzz").await?;
    let mut order = vec![milk];
    for (title, time) in [("Bread", 1300.0), ("Tea", 1400.0), ("Jam", 1500.0)] {
        order.push(at.add(title, time).await?);
    }
    order.push(eggs);
    assert_eq!(at.todo_order()?, order);
    Ok(())
}

/// Where a peer's text is the only position of the list, the todos added
/// are listed in the order added all the same.
#[dialog_common::test]
async fn it_adds_todos_beside_only_a_position_that_does_not_parse() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let milk = at.add("Milk", 1200.0).await?;
    arrives_at(&mut at, &env, "app.todo/position", &milk, "zzz").await?;
    let mut order = Vec::new();
    for (title, time) in [("Bread", 1300.0), ("Tea", 1400.0), ("Jam", 1500.0)] {
        order.push(at.add(title, time).await?);
    }
    order.push(milk);
    assert_eq!(at.todo_order()?, order);
    Ok(())
}

/// The same of the sidebar's layers: each layer created goes above the
/// last valid position, in the order created, whether a peer's text is
/// one of the positions or the only one.
#[dialog_common::test]
async fn it_creates_layers_beside_a_position_that_does_not_parse() -> Result<()> {
    for first in ["draft", ""] {
        let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
        let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut at = Session::open(branch, true, &env).await?;
        let of = match first {
            "" => "memory:".to_string(),
            name => {
                at.create(name, 100.0).await?;
                format!("memory:{name}")
            }
        };
        arrives_at(&mut at, &env, "app.layer/position", &of, "zzz").await?;
        for (time, name) in ["one", "two", "three"].into_iter().enumerate() {
            at.create(name, 200.0 + time as f64).await?;
        }
        let mut order: Vec<String> = at.ranks().await?.into_iter().map(|(_, l)| l).collect();
        let last = order.pop();
        assert_eq!(
            last.as_deref().map(|layer| layer.trim_start_matches(':')),
            Some(of.trim_end_matches(':')),
            "{of}"
        );
        let created: Vec<&str> = order
            .iter()
            .map(String::as_str)
            .filter(|layer| *layer != ":memory")
            .collect();
        assert_eq!(
            created,
            ["memory:one", "memory:two", "memory:three"],
            "{of}"
        );
    }
    Ok(())
}

/// The names no layer can have (`layer-memory`): empty, which is Base's,
/// with a space, shaped like a path, or holding a `:`.
const NO_LAYER: [&str; 6] = ["", "my draft", "../x", "a/b", "..", "a:b"];

/// Each name of [`NO_LAYER`] typed into the create form creates nothing
/// and writes nothing: no op, no position, no declaration, the branch where
/// it was.
async fn creates_no_layer<E: Writer>(at: &mut Session<'_, E>) -> Result<()> {
    let revision = at.host.branch().revision();
    let declared = at.rows("(select (?layer :layer/type ?type))").await?;
    for (time, name) in NO_LAYER.iter().enumerate() {
        let ops = at.create(name, time as f64).await?;
        ensure!(ops.is_empty(), "{name:?} changes nothing shown: {ops:?}");
    }
    assert_eq!(at.labels()?, ["Base"]);
    assert_eq!(
        at.ranks().await?,
        [("N".to_string(), ":memory".to_string())]
    );
    assert_eq!(
        at.rows("(select (?layer :layer/type ?type))").await?,
        declared,
        "no layer declared"
    );
    assert_eq!(at.host.branch().revision(), revision, "nothing written");
    Ok(())
}

#[dialog_common::test]
async fn it_creates_no_layer_of_a_name_no_layer_can_have() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    creates_no_layer(&mut at).await
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "../examples/layered_todo/store.rs"]
mod store;

/// [`creates_no_layer`] on the filesystem provider, where a name shaped
/// like a path would be one: nothing is written beside the notebook's
/// directory, and the notebook opens again, Base alone. Native only: the
/// filesystem provider is the native one; the volatile provider, which
/// keys by the raw string, runs the same names in
/// `it_creates_no_layer_of_a_name_no_layer_can_have`, in the browser too.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_creates_no_layer_of_a_name_no_layer_can_have_on_a_filesystem_stack() -> Result<()> {
    let outer = tempfile::tempdir()?;
    let root = outer.path().join("notebook");
    std::fs::create_dir(&root)?;
    let (env, branch) = store::open(&root).await?;
    let mut at = Session::open(branch, true, &env).await?;
    creates_no_layer(&mut at).await?;
    let beside: Vec<_> = std::fs::read_dir(outer.path())?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    assert_eq!(beside, ["notebook"], "nothing written beside the notebook");
    drop(at);
    drop(env);
    let (env, branch) = store::open(&root).await?;
    let at = Session::open(branch, false, &env).await?;
    assert_eq!(at.labels()?, ["Base"], "the notebook opens again");
    Ok(())
}

/// The table on the filesystem provider, then row 6: the notebook closed
/// with draft hidden and edits going to review, and opened again from its
/// directory, holds the same layers, contents and identities, and opening
/// writes nothing: no document applied again, no rule installed, no layer
/// list rebuilt by the host. What `session:` held, which layers were
/// hidden and where edits went, is a run's own and starts over: every
/// layer shown, edits going to Base. Native only: the filesystem provider
/// is the native one; the web run of the volatile test,
/// `it_runs_the_interaction_table_on_a_volatile_stack`, covers rows 1 to
/// 5 and milestone 2's row in the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_the_interaction_table_and_reopens_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = store::open(root.path()).await?;
    let mut at = Session::open(branch, true, &env).await?;
    let table = interaction_table(&mut at).await?;
    report(&at);
    let catalog = at.rows("(select (?layer :layer/label ?label))").await?;
    let held = at.titles_in_each(&table.milk).await?;
    at.on_layer("memory:draft", "visible").await?;
    at.on_layer("memory:review", "edit").await?;
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.visible, l.editing))
            .collect::<Vec<_>>(),
        [
            ("Base", true, false),
            ("draft", false, false),
            ("review", true, true)
        ],
        "closed with draft hidden and edits going to review"
    );
    drop(at);
    drop(env);

    let (env, branch) = store::open(root.path()).await?;
    let revision = branch.revision();
    ensure!(revision.is_some(), "the branch is there again");
    let mut at = Session::open(branch.clone(), false, &env).await?;
    assert_eq!(branch.revision(), revision, "opening wrote nothing");
    assert_eq!(
        at.rows("(select (?layer :layer/label ?label))").await?,
        catalog
    );
    assert_eq!(at.titles_in_each(&table.milk).await?, held);
    assert_eq!(
        at.titles()?
            .into_iter()
            .find(|(_, source)| source == "review"),
        Some(pair("Juice", "review")),
        "every layer shown again: milestone 2's row's title from review"
    );
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.visible, l.editing))
            .collect::<Vec<_>>(),
        [
            ("Base", true, true),
            ("draft", true, false),
            ("review", true, false)
        ],
        "every layer shown again, edits going to Base"
    );
    // The layers opened again take writes as before, and an edit goes to
    // Base.
    at.rename(&table.bread, "Rye bread").await?;
    assert_eq!(
        at.title_in(":memory", &table.bread).await?,
        titled(&table.bread, "Rye bread")
    );
    at.on_layer("memory:draft", "edit").await?;
    at.rename(&table.bread, "Sourdough").await?;
    assert_eq!(
        at.title_in("memory:draft", &table.bread).await?,
        titled(&table.bread, "Sourdough")
    );
    Ok(())
}

/// Milestone 1's demo (`design/notation-requirements.md`, "Milestone 1",
/// "**Demo.**"), run by CI in place of a person running the example and
/// reporting: steps 1 to 6 in order in one notebook, on the filesystem
/// provider the example keeps its notebook on, driven through the
/// example's own host and the controls its page draws, each step checked
/// for what the demo says to see. Step 7, running this file, is CI's.
///
/// Step 5's other half, that the title's input keeps its focus and caret
/// while the page applies the rename's `Set`, is the applier's, and is
/// tested in a browser by `dialog-html`'s `tests/browser.rs`,
/// `it_keeps_an_inputs_focus_and_selection_through_the_answer_to_its_change`.
///
/// Native only: the filesystem provider is the native one, and step 4
/// stops and starts it again. In the browser the volatile provider runs
/// the table's rows a to e, `it_runs_the_interaction_table_on_a_volatile_stack`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_the_milestone_1_demo() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = store::open(root.path()).await?;

    // Step 1. A fresh start: a sidebar with Base, an empty todo list, a
    // form under each.
    let mut at = Session::open(branch, true, &env).await?;
    assert_eq!(
        at.layers()?,
        [Layer {
            layer: "memory".into(),
            label: "Base".into(),
            visible: true,
            editing: true,
        }],
        "step 1: the sidebar shows Base alone, shown, edits going to it"
    );
    ensure!(at.todos()?.is_empty(), "step 1: the todo list is empty");
    let tag = |id: u32| match at.page.nodes.get(&id) {
        Some(HtmlNode::Element { tag, .. }) => tag.clone(),
        _ => String::new(),
    };
    let sidebar = at.page.find(None, "layers")?;
    let list = at.page.find(None, "todos")?;
    assert_eq!(
        (
            tag(at.page.find(Some(sidebar), "create-layer")?),
            tag(at.page.find(Some(list), "add")?)
        ),
        ("form".to_string(), "form".to_string()),
        "step 1: a form under the sidebar and one under the list"
    );

    // Step 2, row a. Base holds T = "Milk", open; create draft above
    // Base and select it.
    let t = at.add("Milk", 1.0).await?;
    at.on_todo(&t, "done", &Typed::default()).await?;
    at.on_todo(&t, "done", &Typed::default()).await?;
    at.create("draft", 2.0).await?;
    at.on_layer("memory:draft", "edit").await?;
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.editing))
            .collect::<Vec<_>>(),
        [("Base", false), ("draft", true)],
        "row a: the sidebar shows both, draft selected"
    );
    ensure!(
        at.title_in("memory:draft", &t).await?.is_empty(),
        "row a: draft alone has no title for T"
    );

    // Row b. Rename T to "Oat milk" and add U = "Bread".
    at.rename(&t, "Oat milk").await?;
    let u = at.add("Bread", 3.0).await?;
    let shown = |at: &Session<'_, _>, item: &str| -> Result<Todo> {
        at.todos()?
            .into_iter()
            .find(|todo| todo.item == item)
            .with_context(|| format!("{item} is not shown"))
    };
    let todo = |item: &str, title: &str, source: &str, done: bool| Todo {
        item: item.into(),
        title: title.into(),
        source: source.into(),
        done,
    };
    let by_item = |mut todos: Vec<Todo>| {
        todos.sort_by(|a, b| a.item.cmp(&b.item));
        todos
    };
    assert_eq!(
        at.todos()?,
        by_item(vec![
            todo(&t, "Oat milk", "draft", false),
            todo(&u, "Bread", "draft", false)
        ]),
        "row b: T once, its title from draft; U appears"
    );
    let done_in = |layer: &str| {
        format!("(select ({layer} claim-one {{:the :app.todo/done :of {t} :is ?done}}))")
    };
    assert_eq!(
        (
            at.rows(&done_in(":memory")).await?,
            at.rows(&done_in("memory:draft")).await?
        ),
        (
            vec![format!("(app.todo {{:of {t} :done false}})")],
            Vec::new()
        ),
        "row b: T's status is Base's; draft holds none"
    );
    assert_eq!(
        at.title_in(":memory", &t).await?,
        titled(&t, "Milk"),
        "row b: Base alone still reads Milk"
    );
    ensure!(
        at.title_in(":memory", &u).await?.is_empty(),
        "row b: Base has no U"
    );

    // Row c. Create review above draft, select it, rename T to "Tea".
    at.create("review", 4.0).await?;
    at.on_layer("memory:review", "edit").await?;
    at.rename(&t, "Tea").await?;
    let tea = by_item(vec![
        todo(&t, "Tea", "review", false),
        todo(&u, "Bread", "draft", false),
    ]);
    assert_eq!(
        at.todos()?,
        tea,
        "row c: title and source are Tea from review; U still from draft"
    );
    // Read with its layer left open, a title is one value a layer: T has
    // one in each of the three layers, U one in draft.
    let mut held = at
        .rows("(select (?todo :todo/title ?title :in ?layer))")
        .await?;
    held.retain(|row| row.contains(&t));
    ensure!(
        held.len() == 3
            && ["Milk", "Oat milk", "Tea"]
                .iter()
                .all(|title| held.iter().any(|row| row.contains(&format!("\"{title}\"")))),
        "row c: T's title read in each layer, one row a layer: {held:?}"
    );

    // Row d. Hide review, hide draft, show review with draft hidden, then
    // show draft.
    at.on_layer("memory:review", "visible").await?;
    assert_eq!(shown(&at, &t)?.title, "Oat milk", "row d: review hidden");
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(
        at.todos()?,
        [todo(&t, "Milk", "Base", false)],
        "row d: draft hidden too, U goes with it"
    );
    at.on_layer("memory:review", "visible").await?;
    assert_eq!(
        at.todos()?,
        [todo(&t, "Tea", "review", false)],
        "row d: review shown, draft hidden"
    );
    assert_eq!(
        at.layers()?
            .iter()
            .map(|l| (l.label.as_str(), l.visible))
            .collect::<Vec<_>>(),
        [("Base", true), ("draft", false), ("review", true)],
        "row d: a hidden layer stays in the sidebar"
    );
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(
        at.todos()?,
        tea,
        "row d: showing draft restores U, Tea stays on top"
    );

    // Row e. All three shown, select Base and rename T to "Coffee".
    at.on_layer("memory", "edit").await?;
    assert_eq!(at.todos()?, tea, "row e: selecting changed no title");
    at.rename(&t, "Coffee").await?;
    assert_eq!(
        at.titles_in_each(&t).await?,
        [
            titled(&t, "Coffee"),
            titled(&t, "Oat milk"),
            titled(&t, "Tea")
        ],
        "row e: Base alone reads Coffee"
    );
    assert_eq!(at.todos()?, tea, "row e: the list still says Tea");
    at.on_layer("memory:review", "visible").await?;
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(
        at.todos()?,
        [todo(&t, "Coffee", "Base", false)],
        "row e: hiding review and draft shows Coffee"
    );
    at.on_layer("memory:review", "visible").await?;
    at.on_layer("memory:draft", "visible").await?;
    assert_eq!(at.todos()?, tea);

    // Step 3. Move a layer with Down and Up: the row moves and the list
    // re-elects T's title, which the order decides; U's, which one layer
    // holds, stays.
    at.on_layer("memory:review", "lower").await?;
    assert_eq!(at.labels()?, ["Base", "review", "draft"], "step 3: Down");
    assert_eq!(
        at.todos()?,
        by_item(vec![
            todo(&t, "Oat milk", "draft", false),
            todo(&u, "Bread", "draft", false)
        ]),
        "step 3: draft above review wins T"
    );
    at.on_layer("memory:review", "raise").await?;
    assert_eq!(at.labels()?, ["Base", "draft", "review"], "step 3: Up");
    assert_eq!(at.todos()?, tea, "step 3: review wins T again");

    // Tick T with draft selected: draft holds it done and no other layer
    // changes; draft is above Base, so T shows done.
    at.on_layer("memory:draft", "edit").await?;
    let durable = at.durable();
    at.on_todo(&t, "done", &Typed::default()).await?;
    let moved: Vec<String> = at
        .durable()
        .into_iter()
        .zip(durable)
        .filter(|(now, was)| now != was)
        .map(|(now, _)| now.0)
        .collect();
    // The primary is Base, `memory:`, and holds each durable layer's
    // pointer, so a write to draft moves it with draft's new head; what
    // Base holds of T is read below. Review does not move.
    assert_eq!(
        moved,
        ["primary", "memory:", "memory:draft"],
        "step 3: the tick writes draft and its pointer, and no other layer"
    );
    assert_eq!(
        (
            at.rows(&done_in(":memory")).await?,
            at.rows(&done_in("memory:draft")).await?,
            at.rows(&done_in("memory:review")).await?,
        ),
        (
            vec![format!("(app.todo {{:of {t} :done false}})")],
            vec![format!("(app.todo {{:of {t} :done true}})")],
            Vec::new(),
        ),
        "step 3: the tick lands in draft alone"
    );
    assert!(shown(&at, &t)?.done, "step 3: T shows done");

    // Remove T, then U, with draft selected. Base lists T and draft does
    // not, so T stays shown; draft alone lists U, so U goes. No other
    // layer's list changes.
    let listed = |layer: &str| format!("(select (cfg:sidebar :todo/item* ?todo :in {layer}))");
    let lists = async |at: &mut Session<'_, _>| -> Result<Vec<Vec<String>>> {
        let mut held = Vec::new();
        for layer in [":memory", "memory:draft", "memory:review"] {
            held.push(at.rows(&listed(layer)).await?);
        }
        Ok(held)
    };
    let before = lists(&mut at).await?;
    ensure!(
        before[0].len() == 1 && before[0][0].contains(&t),
        "Base lists T: {before:?}"
    );
    ensure!(
        before[1].len() == 1 && before[1][0].contains(&u),
        "draft lists U: {before:?}"
    );
    at.on_todo(&t, "remove", &Typed::default()).await?;
    assert_eq!(
        lists(&mut at).await?,
        before,
        "step 3: draft holds no T to remove, and Base's list is left"
    );
    assert_eq!(
        shown(&at, &t)?.title,
        "Tea",
        "step 3: T stays shown while Base lists it"
    );
    at.on_layer("memory", "visible").await?;
    ensure!(
        !at.todos()?.iter().any(|todo| todo.item == t),
        "step 3: with Base hidden, no shown layer lists T, and T is not shown"
    );
    at.on_layer("memory", "visible").await?;
    assert_eq!(
        shown(&at, &t)?.title,
        "Tea",
        "step 3: Base shown again lists T again"
    );
    at.on_todo(&u, "remove", &Typed::default()).await?;
    assert_eq!(
        lists(&mut at).await?,
        [before[0].clone(), Vec::new(), before[2].clone()],
        "step 3: U is taken off draft alone"
    );
    assert_eq!(
        at.todos()?,
        [todo(&t, "Tea", "review", true)],
        "step 3: U goes, no shown layer lists it"
    );

    // Step 4. Stop and start again, without a fresh notebook: row f.
    let labels = at.rows("(select (?layer :layer/label ?label))").await?;
    let ranks = at.ranks().await?;
    let titles = at.titles_in_each(&t).await?;
    let lists_held = lists(&mut at).await?;
    let todos = at.todos()?;
    drop(at);
    drop(env);
    let (env, branch) = store::open(root.path()).await?;
    let revision = branch.revision();
    ensure!(revision.is_some(), "step 4: the branch is there again");
    let mut at = Session::open(branch.clone(), false, &env).await?;
    assert_eq!(
        branch.revision(),
        revision,
        "step 4: opening wrote nothing, no document sent again"
    );
    assert_eq!(
        at.labels()?,
        ["Base", "draft", "review"],
        "step 4: the three layers are back"
    );
    assert_eq!(
        (
            at.rows("(select (?layer :layer/label ?label))").await?,
            at.ranks().await?
        ),
        (labels, ranks),
        "step 4: the same layers, at the same positions"
    );
    assert_eq!(
        (at.titles_in_each(&t).await?, lists(&mut at).await?),
        (titles, lists_held),
        "step 4: each layer's contents are back"
    );
    assert_eq!(at.todos()?, todos, "step 4: the same todo, as it was shown");

    // Step 5. Rename T where its title is elected from: the response is
    // one `Set`, of T's title input, now showing the new title.
    at.on_layer("memory:review", "edit").await?;
    let title = at
        .page
        .find(Some(at.page.row("todo", "data-item", &t)?), "title")?;
    let ops = at.rename(&t, "Green tea").await?;
    ensure!(
        matches!(ops.as_slice(), [WireOp::Set { id, .. }] if *id == title),
        "step 5: the rename sends one Set, of T's title: {ops:?}"
    );
    assert_eq!(at.page.value(title), Some("Green tea"));
    assert_eq!(
        at.title_in("memory:review", &t).await?,
        titled(&t, "Green tea")
    );

    // Step 6. Notation sent from the page's field: `(query …)` is refused
    // as `(frobnicate …)` is, as a form nothing says what it is, and
    // neither writes. The page is shown the refusal's message; the check
    // the host runs, on the notebook's analyzer, gives the variant.
    let revision = at.host.branch().revision();
    let len = at.host.len();
    let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    ensure!(
        dialog_notation::compiler::check(&analyzer, NOTEBOOK)
            .refusals()
            .next()
            .is_none(),
        "the notebook checks"
    );
    for text in ["(query (?t :todo/title ?x))", "(frobnicate 1)"] {
        let checked = dialog_notation::compiler::check(&analyzer, text);
        let refusals: Vec<_> = checked
            .refusals()
            .filter_map(|refused| refused.refusal.clone())
            .collect();
        ensure!(
            matches!(
                refusals.as_slice(),
                [dialog_notation::Error::Unknown(form)] if form == text
            ),
            "step 6: {text} is a form nothing says what it is: {refusals:?}"
        );
        let error = at.host.send(text, &env).await.expect_err("step 6: refused");
        let word = text.trim_start_matches('(').split(' ').next();
        let unknown = format!("nothing defines `{}`", word.unwrap_or_default());
        ensure!(
            matches!(
                error.downcast_ref::<HostError>(),
                Some(HostError::Refused { said, .. }) if *said == unknown
            ),
            "step 6: the page is told {unknown:?}: {error:#}"
        );
        let (_, shown) = at.host.answer(at.page.at(), &Err::<(), _>(error));
        assert_eq!(shown, Some(unknown), "step 6: the page's answer");
    }
    assert_eq!(
        at.host.branch().revision(),
        revision,
        "step 6: nothing written"
    );
    assert_eq!(at.host.len(), len, "step 6: no op sent");
    Ok(())
}
