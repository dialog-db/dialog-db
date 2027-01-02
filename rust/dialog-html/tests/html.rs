//! The HTML applier over the mount layer: a watched view's frames, applied
//! by a mount, then by `HtmlMount` to a host that keeps a tree as a page
//! does. Each row is drawn from its repeat's markup, stands where its
//! repeat stands in the row above it, in key order, and a move places
//! the node the host already holds.

use anyhow::Result;
use dialog_html::{HtmlError, HtmlHost, HtmlNode};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Edit;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Step};

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A todo's title and its authors, a todo of many, and two views of
/// them: a byline, an author's `span` repeated after the title, and one
/// with two repeats of the authors under one `li` before a static `hr`.
const AUTHORED: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/author :the xyz.todo/author :as text)
    (concept :todo/byline :the xyz.todo/byline :as {:html any})
    (concept :todo/apart :the xyz.todo/apart :as {:html any})
    (view/html (?t :todo/byline ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li ?title ... (distinct [:span ?name])]))
    (view/html (?t :todo/apart ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li {:title ?title} ... (distinct [:b ?name]) ... (distinct [:i ?name]) [:hr]]))"#;

/// Notebooks, each a section of its cards.
const NOTEBOOKS: &str = r#"
    (concept :notebook/name :the xyz.notebook/name :as text)
    (concept :card/notebook :the xyz.card/notebook :as entity)
    (concept :card/title :the xyz.card/title :as text)
    (concept :card/item :the xyz.card/item :as {:html any})
    (concept :notebook/cards :the xyz.notebook/cards :as {:html any})
    (view/html (?c :card/item ?item)
      (?c :card/title ?title)
      (?item = [:li ?title]))
    (view/html (?n :notebook/cards ?view)
      (?n :notebook/name ?name)
      (?c :card/notebook ?n)
      (?c :card/item {:html ?item})
      (?view = [:section [:h2 ?name] [:ul ... (distinct ?item)]]))"#;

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

/// The subscription of the view `select` selects, checked by
/// `documents`.
fn subscription(documents: &str, select: &str) -> Result<Subscription> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for text in [documents, select] {
        let checked = check(&analyzer, text);
        analyzer.applied(&checked);
        let refused: Vec<String> = checked
            .refusals()
            .map(|refused| refused.message.clone())
            .collect();
        anyhow::ensure!(refused.is_empty(), "{refused:?}");
        if let Some(subscription) = checked.steps().iter().find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        }) {
            return Ok(subscription);
        }
    }
    Err(anyhow::anyhow!(
        "{select} is no select of a view whose value is markup"
    ))
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// A page drawing one watched view.
type Drawing = session::Page<Page>;

/// The view `select` selects, kept on `notebook`'s branch and drawn on a
/// page holding nothing until its first frame.
async fn drawing(notebook: &mut Notebook, select: &str) -> Result<Drawing> {
    notebook.page(select, Page::default()).await
}

/// The view `select` selects, checked by `documents`, drawn once from
/// `notebook`'s branch as text.
async fn once(notebook: &Notebook, documents: &str, select: &str) -> Result<String> {
    let subscription = subscription(documents, select)?;
    let live = Live::new(notebook.branch.clone());
    let (places, frame) = live
        .once(&subscription, &dialog_html::policies(), &notebook.operator)
        .await?;
    Ok(dialog_html::render(places, frame)?)
}

async fn authored(authors: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, AUTHORED).await?;
    write(&mut notebook, r#"(assert (todo:1 :todo/title "Buy milk"))"#).await?;
    for author in authors {
        write(
            &mut notebook,
            &format!(r#"(assert (todo:1 :todo/author* "{author}"))"#),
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
    let mut drawing = drawing(&mut notebook, "(select (?t :todo/byline {:html ?line}))").await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        "<li>Buy milk<span>Ann</span><span>Bo</span></li>"
    );
    write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        "<li>Buy milk<span>Ann</span></li>"
    );
    let created = drawing.html.host().nodes.len();
    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/title "Buy oat milk"))"#,
    )
    .await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        "<li>Buy oat milk<span>Ann</span></li>"
    );
    assert_eq!(
        drawing.html.host().nodes.len(),
        created,
        "nothing drawn again"
    );
    Ok(())
}

/// Two repeats under one `li`, then a static `hr`: each author's `b`
/// stands among the `b`s, its `i` among the `i`s, before the `hr`,
/// whichever order they come in. The title is an attribute, set in
/// place.
#[dialog_common::test]
async fn it_puts_each_repeat_in_its_slot() -> Result<()> {
    let mut notebook = authored(&["Bo"]).await?;
    let mut drawing = drawing(&mut notebook, "(select (?t :todo/apart {:html ?line}))").await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        r#"<li title="Buy milk"><b>Bo</b><i>Bo</i><hr></hr></li>"#
    );
    write(&mut notebook, r#"(assert (todo:1 :todo/author* "Ann"))"#).await?;
    write(&mut notebook, r#"(assert (todo:1 :todo/author* "Cy"))"#).await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        r#"<li title="Buy milk"><b>Ann</b><b>Bo</b><b>Cy</b><i>Ann</i><i>Bo</i><i>Cy</i><hr></hr></li>"#
    );
    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/title "Buy bread"))"#,
    )
    .await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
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
    write(&mut notebook, NOTEBOOKS).await?;
    write(
        &mut notebook,
        r#"
        (assert (notebook:1 :notebook/name "Home"))
        (assert (notebook:2 :notebook/name "Work"))
        (assert (card:1 :card/notebook notebook:1 :card/title "Buy milk"))
        (assert (card:2 :card/notebook notebook:2 :card/title "Ship it"))"#,
    )
    .await?;
    let mut drawing = drawing(&mut notebook, "(select (?n :notebook/cards {:html ?view}))").await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        "<section><h2>Home</h2><ul><li>Buy milk</li></ul></section>\
         <section><h2>Work</h2><ul><li>Ship it</li></ul></section>"
    );
    let created = drawing.html.host().nodes.len();
    write(
        &mut notebook,
        r#"(assert (card:1 :card/notebook notebook:2))"#,
    )
    .await?;
    let edits = notebook.frame(&mut drawing).await?;
    assert!(
        edits.iter().any(|edit| matches!(edit, Edit::Move { .. })),
        "{edits:?}"
    );
    assert_eq!(
        drawing.html.host().render(),
        "<section><h2>Home</h2><ul></ul></section>\
         <section><h2>Work</h2><ul><li>Buy milk</li><li>Ship it</li></ul></section>"
    );
    assert_eq!(
        drawing.html.host().nodes.len(),
        created,
        "the li is placed, not drawn"
    );
    Ok(())
}

/// Links, each an anchor to the path it holds, written after a fixed `/`,
/// with the path as its title and, where `text` says, as its text.
fn links(text: bool) -> String {
    let text = if text { " ?path" } else { "" };
    format!(
        r#"
        (concept :link/path :the xyz.link/path :as text)
        (concept :link/item :the xyz.link/item :as {{:html any}})
        (view/html (?l :link/item ?item)
          (?l :link/path ?path)
          (?item = [:a {{:href ["/" ?path] :title ?path}}{text}]))"#
    )
}

/// A value written after a URL's fixed start stays in the component it
/// was written into: `/evil.example/x` after `/` is one path segment,
/// never `//evil.example/x`, another origin, and a `?` or `#` in a value
/// starts no query or fragment. The DOM's value is checked.
#[dialog_common::test]
async fn it_keeps_a_value_inside_the_url_component_it_is_written_into() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &links(false)).await?;
    write(
        &mut notebook,
        r#"(assert (link:1 :link/path "/evil.example/x"))"#,
    )
    .await?;
    let mut drawing = drawing(&mut notebook, "(select (?l :link/item {:html ?item}))").await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        r#"<a href="/%2Fevil.example%2Fx" title="/evil.example/x"></a>"#
    );
    write(&mut notebook, r#"(assert (link:1 :link/path "a b?c=1#d"))"#).await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        r#"<a href="/a%20b%3Fc%3D1%23d" title="a b?c=1#d"></a>"#
    );
    Ok(())
}

/// A view drawn once, as text: the first frame of its chains, mounted
/// and drawn as a page draws it, a value written after a URL's fixed start
/// encoded and every text escaped. Nothing of it is laid on the branch,
/// and nothing of it stands after.
#[dialog_common::test]
async fn it_draws_a_view_once_as_a_page_draws_it() -> Result<()> {
    let links = links(true);
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &links).await?;
    write(
        &mut notebook,
        r#"(assert (link:1 :link/path "/evil.example/<b>\"x\""))"#,
    )
    .await?;
    let overlay = notebook.branch.overlay().revision().sequence;
    assert_eq!(
        once(&notebook, &links, "(select (?l :link/item {:html ?item}))").await?,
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

/// A thing of a kind, drawn by one element that takes the kind from the
/// row and one keyword from the template: as an attribute, as a part of
/// one, as a part of a URL and as text.
const KINDS: &str = r#"
    (concept :thing/kind :the xyz.thing/kind :as keyword)
    (concept :thing/size :the xyz.thing/size :as float)
    (concept :thing/item :the xyz.thing/item :as {:html any})
    (view/html (?t :thing/item ?item)
      (?t :thing/kind ?kind)
      (?t :thing/size ?size)
      (?item = [:p {:data-a :xyz.tonk/x :data-b ?kind
                    :title ["is " :xyz.tonk/x " or " ?kind]}
                 [:a {:href ["/k/" :xyz.tonk/x "/" ?kind]} :xyz.tonk/x " " ?kind]
                 [:i 1.0 " " ?size]]))"#;

/// A constant of the template is drawn as the text the same value draws
/// from a row, a keyword without its colon, in each place a template
/// takes one: first drawn, after an update, and drawn once as text.
#[dialog_common::test]
async fn it_draws_a_constant_as_the_same_value_of_a_row() -> Result<()> {
    let page = |kind: &str, encoded: &str, size: &str| {
        format!(
            "<p data-a=\"xyz.tonk/x\" data-b=\"{kind}\" title=\"is xyz.tonk/x or {kind}\">\
             <a href=\"/k/xyz.tonk%2Fx/{encoded}\">xyz.tonk/x {kind}</a>\
             <i>1 {size}</i></p>"
        )
    };
    let select = "(select (?t :thing/item {:html ?item}))";
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, KINDS).await?;
    write(
        &mut notebook,
        "(assert (thing:1 :thing/kind :xyz.tonk/x :thing/size 1.0))",
    )
    .await?;
    let mut drawing = drawing(&mut notebook, select).await?;
    notebook.frame(&mut drawing).await?;
    let same = page("xyz.tonk/x", "xyz.tonk%2Fx", "1");
    assert_eq!(drawing.html.host().render(), same);
    assert_eq!(once(&notebook, KINDS, select).await?, same);

    write(
        &mut notebook,
        "(assert (thing:1 :thing/kind :open :thing/size 2.5))",
    )
    .await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        page("open", "open", "2.5"),
        "the element drawn again keeps the constant's text"
    );
    Ok(())
}

/// `true` and `false` written in the template are what a row's are in the
/// same attribute: the text in one that reads a boolean as text,
/// `aria-pressed`, where an empty one says nothing and one not there says
/// something else than `false`; and in any other the attribute there with no
/// value, or not there.
#[dialog_common::test]
async fn it_draws_a_boolean_as_a_rows_in_the_same_attribute() -> Result<()> {
    const PRESSED: &str = r#"
        (concept :thing/on :the xyz.thing/on :as boolean)
        (concept :thing/item :the xyz.thing/item :as {:html any})
        (view/html (?t :thing/item ?item)
          (?t :thing/on ?on)
          (?item = [:p [:b {:aria-pressed true :data-lit true :hidden true}]
                       [:b {:aria-pressed false :data-lit false :hidden false}]
                       [:b {:aria-pressed ?on :data-lit ?on :hidden ?on}]]))"#;
    let select = "(select (?t :thing/item {:html ?item}))";
    let on = r#"<b aria-pressed="true" data-lit="true" hidden=""></b>"#;
    let off = r#"<b aria-pressed="false" data-lit="false"></b>"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, PRESSED).await?;
    write(&mut notebook, "(assert (thing:1 :thing/on true))").await?;
    let mut drawing = drawing(&mut notebook, select).await?;
    notebook.frame(&mut drawing).await?;
    let page = format!("<p>{on}{off}{on}</p>");
    assert_eq!(drawing.html.host().render(), page);
    assert_eq!(once(&notebook, PRESSED, select).await?, page);
    write(&mut notebook, "(assert (thing:1 :thing/on false))").await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(
        drawing.html.host().render(),
        format!("<p>{on}{off}{off}</p>")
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
        (concept :note/text :the xyz.note/text :as text)
        (concept :note/item :the xyz.note/item :as {:html any})
        (view/html (?n :note/item ?item)
          (?n :note/text ?text)
          (?item = [:p ?text [:br] [:img {:src "/a.png" :alt ?text}] [:input {:value ?text}] "end"]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, VOID).await?;
    write(&mut notebook, r#"(assert (note:1 :note/text "hi"))"#).await?;
    assert_eq!(
        once(&notebook, VOID, "(select (?n :note/item {:html ?item}))").await?,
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
        (concept :todo/title :the xyz.todo/title :as text)
        (concept :todo/done :the xyz.todo/done :as boolean)
        (concept :todo/item :the xyz.todo/item :as {:html any})
        (view/html (?t :todo/item ?item)
          (?t :todo/title ?title :todo/done ?done)
          (?item = [:input {:type "checkbox" :checked ?done :title ?title}]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, DONE).await?;
    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/title "Buy milk" :todo/done false))
           (assert (todo:2 :todo/title "Call mum" :todo/done true))"#,
    )
    .await?;
    assert_eq!(
        once(&notebook, DONE, "(select (?t :todo/item {:html ?item}))").await?,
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
        (concept :toggle/title :the xyz.toggle/title :as text)
        (concept :toggle/on :the xyz.toggle/on :as boolean)
        (concept :toggle/item :the xyz.toggle/item :as {:html any})
        (view/html (?t :toggle/item ?item)
          (?t :toggle/title ?title :toggle/on ?on)
          (?item = [:button {:aria-pressed ?on :data-active ?on :hidden ?on} ?title]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, PRESSED).await?;
    write(
        &mut notebook,
        r#"(assert (toggle:1 :toggle/title "Bold" :toggle/on false))
           (assert (toggle:2 :toggle/title "Italic" :toggle/on true))"#,
    )
    .await?;
    assert_eq!(
        once(
            &notebook,
            PRESSED,
            "(select (?t :toggle/item {:html ?item}))"
        )
        .await?,
        concat!(
            r#"<button aria-pressed="false" data-active="false">Bold</button>"#,
            r#"<button aria-pressed="true" data-active="true" hidden="">Italic</button>"#
        )
    );
    Ok(())
}

/// Accounts, each a name and a `retired-at` it may not have, each a row
/// of its name and a `span` that mentions the `retired-at`, repeated
/// once where it has one and not at all where it has none, as the
/// element of a `:many` field is.
const ACCOUNTS: &str = r#"
    (concept :account/name :the xyz.account/name :as text)
    (concept :account/retired-at :the xyz.account/retired-at :as text)
    (concept :account/row :the xyz.account/row :as {:html any})
    (view/html (?a :account/row ?row)
      (?a :account/name ?n)
      (?a :account/retired-at ?r)
      (?row = [:li ?n ... (distinct [:span {:title ?r} ?r])]))"#;

/// A field an account may not have, with no value, draws as nothing:
/// the element that mentions it, in its text or an attribute, repeated
/// by it, is left out whole, as an element that mentions a `:many` field
/// with no value is. The row stays.
#[dialog_common::test]
async fn it_draws_an_absent_optional_field_as_nothing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, ACCOUNTS).await?;
    write(
        &mut notebook,
        r#"(assert (account:ann :account/name "ann" :account/retired-at "2026"))
           (assert (account:bob :account/name "bob"))"#,
    )
    .await?;
    assert_eq!(
        once(
            &notebook,
            ACCOUNTS,
            "(select (?a :account/row {:html ?row}))"
        )
        .await?,
        r#"<li>ann<span title="2026">2026</span></li><li>bob</li>"#
    );
    Ok(())
}

/// What is marked `(option …)` in markup draws nothing where it has no
/// value, and as it is written where the value is empty text: an
/// element, text, an attribute and an attribute of several parts.
#[dialog_common::test]
async fn it_draws_what_is_marked_only_where_it_has_a_value() -> Result<()> {
    let marked = r#"
        (concept :account/name :the xyz.account/name :as text)
        (concept :account/note :the xyz.account/note :as (option any))
        (concept :account/line :the xyz.account/line :as {:html any})
        (view/html (?a :account/line
            [:li {:title (option ?r) :data-note (option ["n:" ?r])}
              ?n (option [:b ?r]) [:i (option ?r)]])
          (?a :account/name ?n)
          (?a :account/note (option ?r)))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, marked).await?;
    write(
        &mut notebook,
        r#"(assert (account:ann :account/name "ann" :account/note "late"))
           (assert (account:bob :account/name "bob"))
           (assert (account:cat :account/name "cat" :account/note ""))"#,
    )
    .await?;
    assert_eq!(
        once(
            &notebook,
            marked,
            "(select (?a :account/line {:html ?line}))"
        )
        .await?,
        concat!(
            r#"<li title="late" data-note="n:late">ann<b>late</b><i>late</i></li>"#,
            r#"<li>bob<i></i></li>"#,
            r#"<li title="" data-note="n:">cat<b></b><i></i></li>"#
        )
    );
    Ok(())
}

/// A field an account may not have, holding empty text, is there: it
/// draws the element that mentions it, with an empty attribute and empty
/// text, where an absent one leaves the element out.
#[dialog_common::test]
async fn it_draws_an_empty_optional_field_as_there() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, ACCOUNTS).await?;
    write(
        &mut notebook,
        r#"(assert (account:ann :account/name "ann" :account/retired-at ""))
           (assert (account:bob :account/name "bob"))"#,
    )
    .await?;
    assert_eq!(
        once(
            &notebook,
            ACCOUNTS,
            "(select (?a :account/row {:html ?row}))"
        )
        .await?,
        r#"<li>ann<span title=""></span></li><li>bob</li>"#
    );
    Ok(())
}

/// Tonk's logo and a fold's chevron, as its views write them, beside what
/// rows say: a bar's height and its paint.
const DRAWN: &str = r#"
    (concept :bar/of :the xyz.bar/of :as entity)
    (concept :bar/high :the xyz.bar/high :as natural)
    (concept :bar/paint :the xyz.bar/paint :as text)
    (concept :bar/item :the xyz.bar/item :as {:html any})
    (concept :fold/title :the xyz.fold/title :as text)
    (concept :fold/open :the xyz.fold/open :as text)
    (concept :fold/toggle :the xyz.fold/toggle :as {:fold entity})
    (concept :fold/item :the xyz.fold/item :as {:html any})
    (view/html (?b :bar/item ?item)
      (?b :bar/high ?high)
      (?b :bar/paint ?paint)
      (?item = [:rect {:xmlns "http://www.w3.org/2000/svg" :id ?b :height ?high :fill ?paint}]))
    (view/html (?f :fold/item ?item)
      (?f :fold/title ?title)
      (?f :fold/open ?class)
      (?b :bar/of ?f)
      (?b :bar/item {:html ?bar})
      (?item = [:div
        [:svg {:viewBox "0 0 202 54" :fill "currentColor" :role "img" :aria-label "Tonk"}
          [:path {:d "M0 0h9"}] [:path {:d "M20 0h9"}] [:path {:d "M40 0h9"}]]
        [:svg {:viewBox "0 0 16 16" :aria-hidden "true" :class ?class :onclick (:fold/toggle! {:fold ?f})}
          [:path {:d "M4 6l4 4 4-4"}]]
        [:h2 ?title]
        [:svg {:viewBox "0 0 9 9"} ... (distinct ?bar)]]))"#;

/// A page draws a view's drawings, a click on one invokes its command, and
/// an edit beside them leaves them: a title renamed and a bar grown are each
/// set in place, and nothing is made again. The bar shows its entity: a row of
/// a set is told apart by what it shows, so one that showed its height alone
/// would be another row once it grew.
#[dialog_common::test]
async fn it_draws_drawings_and_leaves_them_as_they_are() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, DRAWN).await?;
    write(
        &mut notebook,
        r#"(assert (f:1 :fold/title "Sales" :fold/open "down"))
           (assert (b:1 :bar/of f:1 :bar/high 3 :bar/paint "teal"))"#,
    )
    .await?;
    let select = "(select (?f :fold/item {:html ?item}))";
    let page = |title: &str, high: u32| {
        format!(
            "<div><svg viewBox=\"0 0 202 54\" fill=\"currentColor\" role=\"img\" \
             aria-label=\"Tonk\"><path d=\"M0 0h9\"></path><path d=\"M20 0h9\"></path>\
             <path d=\"M40 0h9\"></path></svg><svg viewBox=\"0 0 16 16\" aria-hidden=\"true\" \
             class=\"down\"><path d=\"M4 6l4 4 4-4\"></path></svg><h2>{title}</h2>\
             <svg viewBox=\"0 0 9 9\"><rect id=\"b:1\" height=\"{high}\" fill=\"teal\"></rect></svg></div>"
        )
    };
    assert_eq!(once(&notebook, DRAWN, select).await?, page("Sales", 3));
    let mut drawing = drawing(&mut notebook, select).await?;
    notebook.frame(&mut drawing).await?;
    let nodes = &drawing.html.host().nodes;
    let created = nodes.len();
    for (node, _) in nodes {
        if let HtmlNode::Element {
            tag,
            namespace,
            events,
            ..
        } = node
        {
            let svg = matches!(tag.as_str(), "svg" | "path" | "rect");
            assert_eq!(*namespace == dialog_html::Namespace::Svg, svg, "{tag}");
            assert!(events.is_empty() || tag == "svg", "{tag}: {events:?}");
        }
    }
    let clicks = nodes.iter().filter(|(node, _)| {
        matches!(node, HtmlNode::Element { events, .. }
            if events.iter().any(|event| event.kind == "click" && event.posts))
    });
    assert_eq!(clicks.count(), 1, "the chevron's click invokes its command");
    write(&mut notebook, r#"(assert (f:1 :fold/title "Costs"))"#).await?;
    write(&mut notebook, "(assert (b:1 :bar/high 5))").await?;
    notebook.frame(&mut drawing).await?;
    assert_eq!(once(&notebook, DRAWN, select).await?, page("Costs", 5));
    assert_eq!(
        drawing.html.host().nodes.len(),
        created,
        "nothing made again"
    );
    Ok(())
}

/// What paints a drawing is a row's, which a peer may have written: one that
/// names an image or a document is left out and the rest is drawn, first and
/// after an update alike. The page says which it left out for as long as it
/// stands, and no more of a value than a line holds.
#[dialog_common::test]
async fn it_leaves_out_a_rows_paint_that_would_load() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, DRAWN).await?;
    let select = "(select (?b :bar/item {:html ?item}))";
    let long = format!("url(https://example.org/{})", "é".repeat(1000));
    let mut kept: Option<Drawing> = None;
    for (paint, drawn) in [
        ("teal", Some("teal")),
        ("url(https://example.org/seen)", None),
        ("url(#sky)", Some("url(#sky)")),
        ("image-set('//example.org/seen' 1x)", None),
        (long.as_str(), None),
        ("teal", Some("teal")),
    ] {
        write(
            &mut notebook,
            &format!("(assert (b:1 :bar/high 3 :bar/paint \"{paint}\"))"),
        )
        .await?;
        let fill = drawn.map_or(String::new(), |paint| format!(" fill=\"{paint}\""));
        let shown = format!("<rect id=\"b:1\" height=\"3\"{fill}></rect>");
        assert_eq!(once(&notebook, DRAWN, select).await?, shown, "{paint}");

        let mut page = match kept.take() {
            Some(page) => page,
            None => drawing(&mut notebook, select).await?,
        };
        notebook.frame(&mut page).await?;
        assert_eq!(page.html.host().render(), shown, "{paint}");
        let left_out = page.html.left_out()?;
        match (drawn, left_out.as_slice()) {
            (Some(_), []) => {}
            (None, [left]) => {
                assert_eq!(
                    (
                        left.tag.as_str(),
                        left.attribute.as_str(),
                        left.value.as_str()
                    ),
                    ("rect", "fill", paint)
                );
                let said = left.to_string();
                assert!(said.contains("`:fill` of `[:rect …]`"), "{said}");
                assert!(said.chars().count() < 300, "{said}");
            }
            (_, left_out) => anyhow::bail!("{paint}: {left_out:?}"),
        }
        kept = Some(page);
    }
    Ok(())
}

/// A clip that comes from a fact is `none` or one element of the page. The page
/// says which rows it draws without theirs as rows come, change, move and go,
/// rows inside another view's among them.
#[dialog_common::test]
async fn it_says_which_rows_are_drawn_without_their_clip() -> Result<()> {
    const CLIPPED: &str = r#"
    (concept :bar/of :the xyz.bar/of :as entity)
    (concept :bar/clip :the xyz.bar/clip :as text)
    (concept :bar/item :the xyz.bar/item :as {:html any})
    (concept :chart/title :the xyz.chart/title :as text)
    (concept :chart/view :the xyz.chart/view :as {:html any})
    (view/html (?b :bar/item [:g {:xmlns "http://www.w3.org/2000/svg"} [:rect {:clip-path ?clip}]])
      (?b :bar/clip ?clip))
    (view/html (?c :chart/view [:div [:h2 ?title] [:svg ... (distinct ?bar)]])
      (?c :chart/title ?title) (?b :bar/of ?c) (?b :bar/item {:html ?bar}))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CLIPPED).await?;
    write(
        &mut notebook,
        r##"(assert (c:1 :chart/title "One"))
            (assert (b:1 :bar/of c:1 :bar/clip "url(#a) red"))
            (assert (b:2 :bar/of c:1 :bar/clip "url(#a)"))"##,
    )
    .await?;
    let select = "(select (?c :chart/view {:html ?view}))";
    let mut page = drawing(&mut notebook, select).await?;
    for (text, expected) in [
        ("", vec!["url(#a) red"]),
        (
            r#"(assert (b:3 :bar/of c:1 :bar/clip "red"))"#,
            vec!["red", "url(#a) red"],
        ),
        (
            r#"(assert (c:1 :chart/title "Two"))"#,
            vec!["red", "url(#a) red"],
        ),
        (r#"(assert (b:1 :bar/clip "none"))"#, vec!["red"]),
        (
            r##"(assert (b:2 :bar/clip "url(#a) url(#b)"))"##,
            vec!["red", "url(#a) url(#b)"],
        ),
        ("(retract (b:3 :bar/of c:1))", vec!["url(#a) url(#b)"]),
        (r#"(assert (b:2 :bar/clip "none"))"#, vec![]),
    ] {
        if !text.is_empty() {
            write(&mut notebook, text).await?;
        }
        notebook.frame(&mut page).await?;
        let left_out = page.html.left_out()?;
        let mut values: Vec<&str> = left_out.iter().map(|left| left.value.as_str()).collect();
        values.sort_unstable();
        assert_eq!(values, expected, "{text}");
        for left in &left_out {
            assert_eq!((left.tag.as_str(), left.path.len()), ("rect", 2));
            let said = left.to_string();
            assert!(said.contains("`none` there"), "{said}");
        }
        let shown = page.html.host().render();
        assert_eq!(shown, once(&notebook, CLIPPED, select).await?, "{text}");
        assert!(!shown.contains("red"), "{shown}");
    }
    Ok(())
}

/// A row of HTML is refused inside a drawing though it names its namespace:
/// a page would show it nowhere. So is a shape outside one.
#[dialog_common::test]
fn it_refuses_a_row_where_a_page_would_not_show_it() {
    for (row, holder, why) in [
        (
            r#"[:p {:xmlns "http://www.w3.org/1999/xhtml"} ?t]"#,
            ":svg",
            "in a drawing",
        ),
        (
            r#"[:text {:xmlns "http://www.w3.org/2000/svg"} ?t]"#,
            ":div",
            "outside a drawing",
        ),
    ] {
        let text = format!(
            "(concept :row/title :the xyz.row/title :as text)
             (concept :row/of :the xyz.row/of :as entity)
             (concept :row/item :the xyz.row/item :as {{:html any}})
             (concept :all/name :the xyz.all/name :as text)
             (concept :all/view :the xyz.all/view :as {{:html any}})
             (view/html (?r :row/item {row}) (?r :row/title ?t))
             (view/html (?a :all/view [{holder} ... (distinct ?row)])
               (?a :all/name _) (?r :row/of ?a) (?r :row/item {{:html ?row}}))"
        );
        let refused = subscription(&text, "(select (?a :all/view {:html ?v}))").map(|_| ());
        assert!(
            matches!(&refused, Err(error) if error.to_string().contains(why)),
            "{row}: {refused:?}"
        );
    }
}

/// A list with columns, each as wide and of the tone its facts say.
const COLUMNS: &str = r#"
    (concept :column/title :the xyz.column/title :as text)
    (concept :column/wide :the xyz.column/wide :as natural)
    (concept :column/tone :the xyz.column/tone :as (option text))
    (concept :column/item :the xyz.column/item :as {:html any})
    (view/html (?c :column/item ?item)
      (?c :column/title ?title)
      (?c :column/wide ?wide)
      (?c :column/tone (option ?tone))
      (?item = [:section {:style {:width "var(--col-w)" :--col-w [?wide "px"]
                                  :--tone (option ?tone) :order 2}} ?title]))"#;

/// A style written as a record takes its values from facts: each property is
/// set in place when its fact changes, and one with no value is not there. What
/// a peer wrote that could load something, or that would begin another
/// property, is left out alone, and the page says so for as long as it stands.
#[dialog_common::test]
async fn it_writes_a_style_from_facts() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, COLUMNS).await?;
    write(
        &mut notebook,
        r#"(assert (c:1 :column/title "Inbox" :column/wide 240))"#,
    )
    .await?;
    let select = "(select (?c :column/item {:html ?item}))";
    let shown = |wide: u32, tone: &str| {
        format!(
            "<section style=\"--col-w: {wide}px;{tone} order: 2; width: var(--col-w)\">Inbox</section>"
        )
    };
    let mut page = drawing(&mut notebook, select).await?;
    notebook.frame(&mut page).await?;
    assert_eq!(page.html.host().render(), shown(240, ""));
    let created = page.html.host().nodes.len();

    write(&mut notebook, "(assert (c:1 :column/wide 300))").await?;
    for (tone, drawn) in [
        ("teal", true),
        ("url(https://example.org/seen)", false),
        ("red; position: fixed", false),
        ("rgb(1, 2, 3)", true),
    ] {
        write(
            &mut notebook,
            &format!("(assert (c:1 :column/tone \"{tone}\"))"),
        )
        .await?;
        notebook.frame(&mut page).await?;
        let there = if drawn {
            format!(" --tone: {tone};")
        } else {
            String::new()
        };
        let expected = shown(300, &there);
        assert_eq!(page.html.host().render(), expected, "{tone}");
        assert_eq!(once(&notebook, COLUMNS, select).await?, expected, "{tone}");
        let left_out = page.html.left_out()?;
        match (drawn, left_out.as_slice()) {
            (true, []) => {}
            (false, [left]) => {
                assert_eq!(
                    (left.tag.as_str(), left.attribute.as_str()),
                    ("section", "style")
                );
                assert_eq!(left.value, format!("--tone: {tone}"));
                let said = left.to_string();
                assert!(said.contains("`:style` of `[:section …]`"), "{said}");
            }
            (_, left_out) => anyhow::bail!("{tone}: {left_out:?}"),
        }
    }
    assert_eq!(
        page.html.host().nodes.len(),
        created,
        "each is set in place"
    );
    Ok(())
}

/// A property that is also the name of an attribute that takes a URL,
/// `background`, is written as its facts have it, in a list as alone, and not
/// percent-encoded as a part of an address is.
#[dialog_common::test]
async fn it_writes_a_background_from_facts_as_it_is() -> Result<()> {
    for (style, tone, drawn) in [
        ("?tone", "rgb(1, 2, 3)", "rgb(1, 2, 3)"),
        ("[?tone]", "#0a0b0c", "#0a0b0c"),
        (r#"[?tone " none"]"#, "rgb(1, 2, 3)", "rgb(1, 2, 3) none"),
        (
            r#"["linear-gradient(" ?tone ")"]"#,
            "red, blue",
            "linear-gradient(red, blue)",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        let document = format!(
            r#"
            (concept :panel/tone :the xyz.panel/tone :as text)
            (concept :panel/item :the xyz.panel/item :as {{:html any}})
            (view/html (?p :panel/item ?item)
              (?p :panel/tone ?tone)
              (?item = [:section {{:style {{:background {style}}}}} "Inbox"]))"#
        );
        write(&mut notebook, &document).await?;
        write(
            &mut notebook,
            &format!("(assert (p:1 :panel/tone \"{tone}\"))"),
        )
        .await?;
        let select = "(select (?p :panel/item {:html ?item}))";
        let mut page = drawing(&mut notebook, select).await?;
        notebook.frame(&mut page).await?;
        let expected = format!("<section style=\"background: {drawn}\">Inbox</section>");
        assert_eq!(page.html.host().render(), expected, "{style}");
        assert_eq!(
            once(&notebook, &document, select).await?,
            expected,
            "{style}"
        );
        assert!(page.html.left_out()?.is_empty(), "{style}");
    }
    Ok(())
}

/// What `select` is to a page that has just started: it is told of no
/// document, and reads the view the branch holds.
async fn arrived(notebook: &Notebook, select: &str) -> Result<dialog_notation::Checked> {
    let reader = Analyzer::new()?.with_policies(dialog_html::policies());
    let (branch, env) = (&notebook.branch, &notebook.operator);
    Ok(dialog_notation::check_on(&reader, branch, select, env).await?)
}

/// A view that arrives with a style of facts is drawn as its author's page
/// draws it. One whose author let a style load something, which a page refuses
/// at the check, is not drawn, and the reader is told why.
#[dialog_common::test]
async fn it_draws_a_style_of_facts_that_a_peer_wrote() -> Result<()> {
    let row = r#"(assert (c:1 :column/title "Inbox" :column/wide 240 :column/tone "teal"))"#;
    let select = "(select (?c :column/item {:html ?item}))";

    let mut notebook = Notebook::open().await?;
    write(&mut notebook, COLUMNS).await?;
    write(&mut notebook, row).await?;
    let checked = arrived(&notebook, select).await?;
    let held = checked.steps().iter().find_map(|step| match step {
        Step::Subscribed(subscription) => Some(subscription),
        _ => None,
    });
    let held = held.ok_or_else(|| anyhow::anyhow!("{:?}", checked.diagnostics()))?;
    let live = Live::new(notebook.branch.clone());
    let policies = dialog_html::policies();
    let (places, frame) = live.once(held, &policies, &notebook.operator).await?;
    assert_eq!(
        dialog_html::render(places, frame)?,
        once(&notebook, COLUMNS, select).await?
    );

    let lenient = dialog_html::policies().with("ui", session::AcceptsEveryName);
    let mut author = Notebook::open_with(lenient).await?;
    let loads = COLUMNS.replace(":order 2", ":background \"url(https://example.org/seen)\"");
    write(&mut author, &loads).await?;
    write(&mut author, row).await?;
    let checked = arrived(&author, select).await?;
    let drawn = |step: &Step| matches!(step, Step::Subscribed(_));
    assert!(!checked.steps().iter().any(drawn));
    let said = format!("{:?}", checked.diagnostics());
    assert!(said.contains(":background"), "{said}");
    Ok(())
}

/// What a style may hold is said where the view is written: a value that could
/// load something or end its property, text that a value is written into, a
/// name that is no property's, and a plain value that may be missing.
#[dialog_common::test]
async fn it_refuses_a_style_where_its_view_is_written() -> Result<()> {
    for (style, says) in [
        (
            r#"{:background "url(https://example.org/seen)"}"#,
            ":background",
        ),
        (r#"{:--tone ["src(" ?title ")"]}"#, ":--tone"),
        (r#"{:color "red; position: fixed"}"#, ":color"),
        (r#"{:Color "red"}"#, ":Color"),
        (r#"{:hidden true}"#, ":hidden"),
        (
            r#"["--col-w: " ?wide "px"]"#,
            "write the property it is for",
        ),
        (r#"{:--tone ?tone}"#, "(option ?tone)"),
    ] {
        let mut notebook = Notebook::open().await?;
        let view = format!(
            "(concept :column/title :the xyz.column/title :as text)
             (concept :column/wide :the xyz.column/wide :as natural)
             (concept :column/tone :the xyz.column/tone :as (option text))
             (view/html (?c :column/item ?item)
               (?c :column/title ?title)
               (?c :column/wide ?wide)
               (?c :column/tone (option ?tone))
               (?item = [:section {{:style {style}}} ?title]))"
        );
        let Err(refused) = notebook.submit(&view).await else {
            anyhow::bail!("{style} is taken");
        };
        let said = format!("{refused:#}");
        assert!(said.contains(says), "{style}: {said}");
    }
    Ok(())
}
