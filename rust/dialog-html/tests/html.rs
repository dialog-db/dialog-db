//! The HTML applier over the mount layer: a watched view's frames, applied
//! by a mount, then by `HtmlMount` to a host that keeps a tree as a page
//! does. Each row is drawn from its repeat's markup, stands where its
//! repeat stands in the row above it, in key order, and a move places
//! the node the host already holds.

use anyhow::Result;
use dialog_html::{HtmlError, HtmlHost, HtmlMount, HtmlNode};
use dialog_notation::live::{Live, Watched};
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Plan, Step, compile_with, parse};

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const AUTHORED: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (todo/author ?t name: ?name)
      (xyz.todo/author of: ?t is: ?name as: :text cardinality: :many))
    (query (todo/byline ?t is: ?line)
      (todo ?t title: ?title)
      (todo/author ?t name: ?name)
      (view ?line [:li ?title [:span ?name]]))
    (query (todo/apart ?t is: ?line)
      (todo ?t title: ?title)
      (todo/author ?t name: ?name)
      (view ?line [:li {:title ?title} [:b ?name] [:i ?name] [:hr]]))"#;

/// Notebooks, each a section of its cards.
const NOTEBOOKS: &str = r#"
    (concept (notebook ?n name: ?name)
      (xyz.notebook/name of: ?n is: ?name as: :text cardinality: :one))
    (concept (card ?c notebook: ?n title: ?title)
      (xyz.card/notebook of: ?c is: ?n as: :entity cardinality: :one)
      (xyz.card/title of: ?c is: ?title as: :text cardinality: :one))
    (query (card/item ?c notebook: ?n is: ?item)
      (card ?c notebook: ?n title: ?title)
      (view ?item [:li ?title]))
    (query (notebook/cards ?n is: ?view)
      (notebook ?n name: ?name)
      (card/item _ notebook: ?n is: (distinct ?items))
      (view ?view [:section [:h2 ?name] [:ul ?items]]))"#;

/// A host that keeps a tree as a page does: each node's children in
/// order, a node placed again moved, not copied.
#[derive(Default)]
struct Page {
    nodes: Vec<(HtmlNode, Vec<usize>)>,
    roots: Vec<usize>,
}

impl Page {
    fn detach(&mut self, node: usize) {
        self.roots.retain(|held| *held != node);
        for (_, children) in &mut self.nodes {
            children.retain(|held| *held != node);
        }
    }

    fn html(&self, node: usize) -> String {
        let (value, children) = &self.nodes[node];
        match value {
            HtmlNode::Text(text) => text.clone(),
            HtmlNode::Element {
                tag, attributes, ..
            } => {
                let attributes: String = attributes
                    .iter()
                    .filter_map(|(name, value)| {
                        value.as_ref().map(|value| format!(" {name}=\"{value}\""))
                    })
                    .collect();
                let inner: String = children.iter().map(|child| self.html(*child)).collect();
                format!("<{tag}{attributes}>{inner}</{tag}>")
            }
        }
    }

    fn render(&self) -> String {
        self.roots.iter().map(|root| self.html(*root)).collect()
    }
}

impl HtmlHost for Page {
    type Node = usize;

    fn create(&mut self, value: HtmlNode) -> Result<usize, HtmlError> {
        self.nodes.push((value, Vec::new()));
        Ok(self.nodes.len() - 1)
    }

    fn set(&mut self, node: &usize, value: HtmlNode) -> Result<(), HtmlError> {
        self.nodes
            .get_mut(*node)
            .ok_or_else(|| HtmlError::Host("set a node it does not hold".into()))?
            .0 = value;
        Ok(())
    }

    fn place(
        &mut self,
        node: &usize,
        parent: Option<&usize>,
        before: Option<&usize>,
    ) -> Result<(), HtmlError> {
        self.detach(*node);
        let siblings = match parent {
            Some(parent) => {
                &mut self
                    .nodes
                    .get_mut(*parent)
                    .ok_or_else(|| HtmlError::Host("place under a node it does not hold".into()))?
                    .1
            }
            None => &mut self.roots,
        };
        let at = match before {
            Some(before) => siblings
                .iter()
                .position(|held| held == before)
                .ok_or_else(|| {
                    HtmlError::Host("place before a node not under that parent".into())
                })?,
            None => siblings.len(),
        };
        siblings.insert(at, *node);
        Ok(())
    }

    fn remove(&mut self, node: &usize) -> Result<(), HtmlError> {
        self.detach(*node);
        Ok(())
    }
}

fn plan_of(documents: &str, asked: &str) -> Result<Plan> {
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(&format!("{documents}\n{asked}"))?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!(
        "{asked} is no query whose answer is markup"
    ))
}

fn concepts(text: &str) -> Result<String> {
    Ok(dialog_notation::read(text)?
        .iter()
        .filter(|form| form.head() == Some("concept"))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// A page drawing one watched view.
struct Drawing {
    watched: Watched,
    mount: Mount,
    html: HtmlMount<Page>,
}

impl Drawing {
    fn new(notebook: &Notebook, plan: Plan) -> Result<Self> {
        let places = Places::of(&plan)?;
        let live = Live::new(notebook.branch.clone());
        let mut watched = live.watch(plan, None)?;
        Ok(Self {
            mount: Mount::new(watched.chains()?.to_vec())?,
            html: HtmlMount::new(Page::default(), places)?,
            watched,
        })
    }

    async fn step(&mut self, notebook: &Notebook) -> Result<Vec<Edit>> {
        self.watched.poll(&notebook.operator).await?;
        let edits = self
            .mount
            .apply(self.watched.frame(&notebook.operator).await?)?;
        self.html.apply(&edits)?;
        Ok(edits)
    }

    fn page(&self) -> &Page {
        self.html.host()
    }
}

async fn authored(authors: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(AUTHORED)?).await?;
    write(&mut notebook, r#"(assert (todo todo:1 title: "Buy milk"))"#).await?;
    for author in authors {
        write(
            &mut notebook,
            &format!(r#"(assert (todo/author todo:1 name: "{author}"))"#),
        )
        .await?;
    }
    Ok(notebook)
}

/// A view drawn, then kept: an author gone is its `span` removed, and
/// the title renamed is the text set in place, nothing drawn again.
#[dialog_common::test]
async fn it_draws_a_view_and_keeps_it() -> Result<()> {
    let mut notebook = authored(&["Bo", "Ann"]).await?;
    let plan = plan_of(AUTHORED, "(select (todo/byline ?t is: ?line))")?;
    let mut drawing = Drawing::new(&notebook, plan)?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        "<li>Buy milk<span>Ann</span><span>Bo</span></li>"
    );
    write(
        &mut notebook,
        r#"(retract (todo/author todo:1 name: "Bo"))"#,
    )
    .await?;
    drawing.step(&notebook).await?;
    assert_eq!(drawing.page().render(), "<li>Buy milk<span>Ann</span></li>");
    let created = drawing.page().nodes.len();
    write(
        &mut notebook,
        r#"(assert (todo todo:1 title: "Buy oat milk"))"#,
    )
    .await?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        "<li>Buy oat milk<span>Ann</span></li>"
    );
    assert_eq!(drawing.page().nodes.len(), created, "nothing drawn again");
    Ok(())
}

/// Two repeats under one `li`, then a static `hr`: each author's `b`
/// stands among the `b`s, its `i` among the `i`s, before the `hr`,
/// whichever order they come in. The title is an attribute, set in
/// place.
#[dialog_common::test]
async fn it_puts_each_repeat_in_its_slot() -> Result<()> {
    let mut notebook = authored(&["Bo"]).await?;
    let plan = plan_of(AUTHORED, "(select (todo/apart ?t is: ?line))")?;
    let mut drawing = Drawing::new(&notebook, plan)?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        r#"<li title="Buy milk"><b>Bo</b><i>Bo</i><hr></hr></li>"#
    );
    write(
        &mut notebook,
        r#"(assert (todo/author todo:1 name: "Ann"))"#,
    )
    .await?;
    write(&mut notebook, r#"(assert (todo/author todo:1 name: "Cy"))"#).await?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        r#"<li title="Buy milk"><b>Ann</b><b>Bo</b><b>Cy</b><i>Ann</i><i>Bo</i><i>Cy</i><hr></hr></li>"#
    );
    write(
        &mut notebook,
        r#"(assert (todo todo:1 title: "Buy bread"))"#,
    )
    .await?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        r#"<li title="Buy bread"><b>Ann</b><b>Bo</b><b>Cy</b><i>Ann</i><i>Bo</i><i>Cy</i><hr></hr></li>"#
    );
    Ok(())
}

/// A card moved to another notebook in one commit is one move: the host
/// places the `li` it holds under the other section's list, and creates
/// nothing.
#[dialog_common::test]
async fn it_moves_a_card_keeping_its_node() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(NOTEBOOKS)?).await?;
    write(
        &mut notebook,
        r#"
        (assert (notebook notebook:1 name: "Home"))
        (assert (notebook notebook:2 name: "Work"))
        (assert (card card:1 notebook: notebook:1 title: "Buy milk"))
        (assert (card card:2 notebook: notebook:2 title: "Ship it"))"#,
    )
    .await?;
    let plan = plan_of(NOTEBOOKS, "(select (notebook/cards ?n is: ?view))")?;
    let mut drawing = Drawing::new(&notebook, plan)?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        "<section><h2>Home</h2><ul><li>Buy milk</li></ul></section>\
         <section><h2>Work</h2><ul><li>Ship it</li></ul></section>"
    );
    let created = drawing.page().nodes.len();
    write(
        &mut notebook,
        r#"(assert (card card:1 notebook: notebook:2 title: "Buy milk"))"#,
    )
    .await?;
    let edits = drawing.step(&notebook).await?;
    assert!(
        edits.iter().any(|edit| matches!(edit, Edit::Move { .. })),
        "{edits:?}"
    );
    assert_eq!(
        drawing.page().render(),
        "<section><h2>Home</h2><ul></ul></section>\
         <section><h2>Work</h2><ul><li>Buy milk</li><li>Ship it</li></ul></section>"
    );
    assert_eq!(
        drawing.page().nodes.len(),
        created,
        "the li is placed, not drawn"
    );
    Ok(())
}

/// A value written after a URL's fixed start stays in the component it
/// was written into: `/evil.example/x` after `/` is one path segment,
/// never `//evil.example/x`, another origin, and a `?` or `#` in a value
/// starts no query or fragment. The DOM's value is checked.
#[dialog_common::test]
async fn it_keeps_a_value_inside_the_url_component_it_is_written_into() -> Result<()> {
    const LINKS: &str = r#"
        (concept (link ?l path: ?path)
          (xyz.link/path of: ?l is: ?path as: :text cardinality: :one))
        (query (link/item ?l is: ?item)
          (link ?l path: ?path)
          (view ?item [:a {:href ["/" ?path] :title ?path}]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(LINKS)?).await?;
    write(
        &mut notebook,
        r#"(assert (link link:1 path: "/evil.example/x"))"#,
    )
    .await?;
    let plan = plan_of(LINKS, "(select (link/item ?l is: ?item))")?;
    let mut drawing = Drawing::new(&notebook, plan)?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        r#"<a href="/%2Fevil.example%2Fx" title="/evil.example/x"></a>"#
    );
    write(&mut notebook, r#"(assert (link link:1 path: "a b?c=1#d"))"#).await?;
    drawing.step(&notebook).await?;
    assert_eq!(
        drawing.page().render(),
        r#"<a href="/a%20b%3Fc%3D1%23d" title="a b?c=1#d"></a>"#
    );
    Ok(())
}

/// A page draws only a view its own policy read: one whose template was
/// read under a terminal's policy, which took `[:script …]`, is refused
/// where it is mounted, and nothing is drawn.
#[dialog_common::test]
fn it_refuses_to_mount_a_view_read_under_another_policy() -> Result<()> {
    let text = r#"
        (concept (todo ?t title: ?title)
          (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
        (query (todo/line ?t is: ?line display: :tui)
          (todo ?t title: ?title)
          (view ?line [:script ?title]))
        (select (todo/line ?t is: ?line display: :tui))"#;
    let policies = session::renderers();
    let analysis = Analyzer::new()?
        .with_policies(policies.clone())
        .analyze(&parse(text)?);
    let mut plan = None;
    for tree in &analysis.analyzed {
        if let [Step::View(found)] = compile_with(tree, &policies)?.as_slice() {
            plan = Some((**found).clone());
        }
    }
    let plan = plan.ok_or_else(|| anyhow::anyhow!("no plan"))?;
    assert_eq!(
        plan.displays.iter().map(String::as_str).collect::<Vec<_>>(),
        ["tui"]
    );
    let refused = HtmlMount::new(Page::default(), Places::of(&plan)?);
    assert!(
        matches!(&refused, Err(HtmlError::Unchecked(displays)) if displays.contains("tui")),
        "{:?}",
        refused.as_ref().map(|_| ())
    );
    Ok(())
}

/// A view drawn once, as text: the first frame of its chains, mounted
/// and drawn as a page draws it, a value written after a URL's fixed start
/// encoded and every text escaped. Nothing of it is laid on the branch,
/// and nothing of it stands after.
#[dialog_common::test]
async fn it_draws_a_view_once_as_a_page_draws_it() -> Result<()> {
    const LINKS: &str = r#"
        (concept (link ?l path: ?path)
          (xyz.link/path of: ?l is: ?path as: :text cardinality: :one))
        (query (link/item ?l is: ?item)
          (link ?l path: ?path)
          (view ?item [:a {:href ["/" ?path] :title ?path} ?path]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(LINKS)?).await?;
    write(
        &mut notebook,
        r#"(assert (link link:1 path: "/evil.example/<b>\"x\""))"#,
    )
    .await?;
    let plan = plan_of(LINKS, "(select (link/item ?l is: ?item))")?;
    let overlay = notebook.branch.overlay().revision().sequence;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live.once(&plan, None, &notebook.operator).await?;
    assert_eq!(
        dialog_html::render(places, frame)?,
        concat!(
            r#"<a href="/%2Fevil.example%2F%3Cb%3E%22x%22" "#,
            r#"title="/evil.example/&lt;b&gt;&quot;x&quot;">"#,
            r#"/evil.example/&lt;b&gt;&quot;x&quot;</a>"#
        )
    );
    assert_eq!(
        notebook.branch.overlay().revision().sequence,
        overlay,
        "nothing is laid on the branch"
    );
    Ok(())
}

/// The elements a page parses with no end tag, `br`, `img` and `input`,
/// are written with none: `</br>` is read as a second `<br>`, and an end
/// tag of the others is a parse error. A browser's parse of the text is
/// checked in `tests/browser.rs`.
#[dialog_common::test]
async fn it_writes_a_void_element_with_no_end_tag() -> Result<()> {
    const VOID: &str = r#"
        (concept (note ?n text: ?text)
          (xyz.note/text of: ?n is: ?text as: :text cardinality: :one))
        (query (note/item ?n is: ?item)
          (note ?n text: ?text)
          (view ?item [:p ?text [:br] [:img {:src "/a.png" :alt ?text}] [:input {:value ?text}] "end"]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(VOID)?).await?;
    write(&mut notebook, r#"(assert (note note:1 text: "hi"))"#).await?;
    let plan = plan_of(VOID, "(select (note/item ?n is: ?item))")?;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live.once(&plan, None, &notebook.operator).await?;
    assert_eq!(
        dialog_html::render(places, frame)?,
        r#"<p>hi<br><img src="/a.png" alt="hi"><input value="hi">end</p>"#
    );
    Ok(())
}

/// An attribute a variable writes whole stands as its value says: `true`
/// present with no value, as `:draft true` is, and `false`, or no value,
/// not there, as an attribute a template leaves out is. `checked="false"`
/// would be taken as checked.
#[dialog_common::test]
async fn it_leaves_out_an_attribute_whose_value_is_false() -> Result<()> {
    const DONE: &str = r#"
        (concept (todo ?t title: ?title done: ?done)
          (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one)
          (xyz.todo/done of: ?t is: ?done as: :boolean cardinality: :one))
        (query (todo/item ?t is: ?item)
          (todo ?t title: ?title done: ?done)
          (view ?item [:input {:type "checkbox" :checked ?done :title ?title}]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(DONE)?).await?;
    write(
        &mut notebook,
        r#"(assert (todo todo:1 title: "Buy milk" done: false))
           (assert (todo todo:2 title: "Call mum" done: true))"#,
    )
    .await?;
    let plan = plan_of(DONE, "(select (todo/item ?t is: ?item))")?;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live.once(&plan, None, &notebook.operator).await?;
    assert_eq!(
        dialog_html::render(places, frame)?,
        concat!(
            r#"<input type="checkbox" title="Buy milk">"#,
            r#"<input type="checkbox" checked="" title="Call mum">"#
        )
    );
    Ok(())
}

/// An `aria-` or `data-` attribute reads `"false"` apart from absent:
/// `aria-pressed="false"` marks a toggle that is off. A boolean written
/// into one is its text, `true` or `false`, never left out for being
/// false; no value at all still leaves it out.
#[dialog_common::test]
async fn it_writes_a_boolean_into_an_aria_or_data_attribute_as_text() -> Result<()> {
    const PRESSED: &str = r#"
        (concept (toggle ?t title: ?title on: ?on)
          (xyz.toggle/title of: ?t is: ?title as: :text cardinality: :one)
          (xyz.toggle/on of: ?t is: ?on as: :boolean cardinality: :one))
        (query (toggle/item ?t is: ?item)
          (toggle ?t title: ?title on: ?on)
          (view ?item [:button {:aria-pressed ?on :data-active ?on :hidden ?on} ?title]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(PRESSED)?).await?;
    write(
        &mut notebook,
        r#"(assert (toggle toggle:1 title: "Bold" on: false))
           (assert (toggle toggle:2 title: "Italic" on: true))"#,
    )
    .await?;
    let plan = plan_of(PRESSED, "(select (toggle/item ?t is: ?item))")?;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live.once(&plan, None, &notebook.operator).await?;
    assert_eq!(
        dialog_html::render(places, frame)?,
        concat!(
            r#"<button aria-pressed="false" data-active="false">Bold</button>"#,
            r#"<button aria-pressed="true" data-active="true" hidden="">Italic</button>"#
        )
    );
    Ok(())
}

/// An optional field with no value draws as nothing: empty text, and an
/// attribute it writes whole left out. The row stays.
#[dialog_common::test]
async fn it_draws_an_absent_optional_field_as_nothing() -> Result<()> {
    const ACCOUNTS: &str = r#"
        (concept (account ?a name: ?n retired-at: ?r)
          (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)
          (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true))
        (query (account/row ?a is: ?row)
          (account ?a name: ?n retired-at: ?r)
          (view ?row [:li {:title ?r} ?n [:span ?r]]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(ACCOUNTS)?).await?;
    write(
        &mut notebook,
        r#"(assert (account account:ann name: "ann" retired-at: "2026"))
           (assert (account account:bob name: "bob"))"#,
    )
    .await?;
    let plan = plan_of(ACCOUNTS, "(select (account/row ?a is: ?row))")?;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live.once(&plan, None, &notebook.operator).await?;
    let drawn = dialog_html::render(places, frame)?;
    assert!(
        drawn.contains(r#"<li title="2026">ann<span>2026</span></li>"#),
        "{drawn}"
    );
    assert!(drawn.contains("<li>bob<span></span></li>"), "{drawn}");
    Ok(())
}

/// An optional field holding empty text is there: it draws an empty
/// attribute and empty text, where an absent one leaves the attribute
/// out.
#[dialog_common::test]
async fn it_draws_an_empty_optional_field_as_there() -> Result<()> {
    const ACCOUNTS: &str = r#"
        (concept (account ?a name: ?n retired-at: ?r)
          (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)
          (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true))
        (query (account/row ?a is: ?row)
          (account ?a name: ?n retired-at: ?r)
          (view ?row [:li {:title ?r} ?n [:span ?r]]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(ACCOUNTS)?).await?;
    write(
        &mut notebook,
        r#"(assert (account account:ann name: "ann" retired-at: ""))
           (assert (account account:bob name: "bob"))"#,
    )
    .await?;
    let plan = plan_of(ACCOUNTS, "(select (account/row ?a is: ?row))")?;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live.once(&plan, None, &notebook.operator).await?;
    let drawn = dialog_html::render(places, frame)?;
    assert!(
        drawn.contains(r#"<li title="">ann<span></span></li>"#),
        "{drawn}"
    );
    assert!(drawn.contains("<li>bob<span></span></li>"), "{drawn}");
    Ok(())
}
